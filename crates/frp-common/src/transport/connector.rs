use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::Mutex;
use anyhow::Result;

use super::quic::QuicConnector;

/// Trait alias for async read + write streams.
pub trait AsyncStream: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncStream for T {}

/// Enum-based connector for different transport protocols.
#[derive(Debug, Clone)]
pub enum Connector {
    Tcp(TcpConnector),
    Tls(TlsConnector),
    Quic(QuicConnector),
    Yamux(YamuxConnector),
}

impl Connector {
    /// Connect to the target address.
    ///
    /// # Errors
    /// Returns error if connection fails.
    #[must_use]
    pub fn connect<'a>(&'a self, addr: &'a str) -> Pin<Box<dyn Future<Output = Result<Box<dyn AsyncStream>>> + Send + 'a>> {
        match self {
            Connector::Tcp(c) => Box::pin(c.connect(addr)),
            Connector::Tls(c) => Box::pin(c.connect(addr)),
            Connector::Quic(c) => Box::pin(c.connect(addr)),
            Connector::Yamux(c) => Box::pin(c.connect(addr)),
        }
    }

    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Connector::Tcp(c) => c.name(),
            Connector::Tls(c) => c.name(),
            Connector::Quic(c) => c.name(),
            Connector::Yamux(c) => c.name(),
        }
    }

    /// Close the connector and release resources.
    pub async fn close(&self) {
        match self {
            Connector::Tcp(_) | Connector::Tls(_) => {},
            Connector::Quic(c) => c.close().await,
            Connector::Yamux(c) => c.close().await,
        }
    }

    #[must_use]
    pub fn into_yamux(self, keepalive_secs: u64) -> Self {
        Self::Yamux(YamuxConnector::new(self, keepalive_secs))
    }
}

/// TCP connector implementation.
#[derive(Debug, Clone)]
pub struct TcpConnector {
    name: String,
}

impl Default for TcpConnector {
    fn default() -> Self {
        Self::new()
    }
}

impl TcpConnector {
    #[must_use]
    pub fn new() -> Self {
        Self { name: "tcp".into() }
    }

    /// Connect to the target address.
    ///
    /// # Errors
    /// Returns error if connection fails.
    pub async fn connect(&self, addr: &str) -> Result<Box<dyn AsyncStream>> {
        let stream = TcpStream::connect(addr).await?;
        Ok(Box::new(stream))
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// TLS connector implementation.
#[derive(Debug, Clone)]
pub struct TlsConnector {
    name: String,
    server_name: String,
    cert_path: Option<String>,
    key_path: Option<String>,
    ca_path: Option<String>,
}

impl TlsConnector {
    #[must_use]
    pub fn new(
        server_name: String,
        cert_path: Option<String>,
        key_path: Option<String>,
        ca_path: Option<String>,
    ) -> Self {
        Self {
            name: "tls".into(),
            server_name,
            cert_path,
            key_path,
            ca_path,
        }
    }

    /// Connect to the target address with TLS.
    ///
    /// Writes the Go-frp TLS first-byte marker (`0x17`) before the TLS
    /// handshake so that the server can distinguish TLS connections from
    /// plain TCP.
    ///
    /// # Errors
    /// Returns error if connection or TLS handshake fails.
    pub async fn connect(&self, addr: &str) -> Result<Box<dyn AsyncStream>> {
        let mut tcp_stream = TcpStream::connect(addr).await?;

        // Go frp requires a single `0x17` byte before the TLS handshake.
        super::tls::write_tls_first_byte(&mut tcp_stream).await
            .map_err(|e| anyhow::anyhow!(e))?;

        let config = super::tls::new_client_tls_config(
            self.cert_path.as_deref(),
            self.key_path.as_deref(),
            self.ca_path.as_deref(),
            &self.server_name,
        ).map_err(|e| anyhow::anyhow!(e))?;

        let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
        let domain = rustls::pki_types::ServerName::try_from(self.server_name.as_str())
            .map_err(|e| anyhow::anyhow!("invalid server name: {e}"))?;

        let tls_stream = connector.connect(domain.to_owned(), tcp_stream).await?;
        Ok(Box::new(tls_stream))
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
}

struct ActiveMuxSession {
    control: tokio_yamux::Control,
    _join: tokio::task::JoinHandle<()>,
}

enum YamuxSessionState {
    Uninitialized,
    Active(ActiveMuxSession),
    Closed,
}

#[derive(Clone)]
pub struct YamuxConnector {
    inner: Arc<Mutex<YamuxSessionState>>,
    base: Arc<Connector>,
    keepalive_secs: u64,
}

impl YamuxConnector {
    #[must_use]
    pub fn new(base: Connector, keepalive_secs: u64) -> Self {
        Self {
            inner: Arc::new(Mutex::new(YamuxSessionState::Uninitialized)),
            base: Arc::new(base),
            keepalive_secs,
        }
    }

    /// Connect by opening a new yamux sub-stream (initializing session if needed).
    ///
    /// A background task is spawned to drive the yamux session (flush frames,
    /// process incoming data, handle keepalives). Sub-streams are opened via
    /// the [`tokio_yamux::Control`] handle which communicates with the
    /// background task through an internal command channel.
    ///
    /// # Errors
    /// Returns error if the session is closed, or connection/stream open fails.
    pub async fn connect(&self, addr: &str) -> Result<Box<dyn AsyncStream>> {
        let mut guard = self.inner.lock().await;

        match &mut *guard {
            YamuxSessionState::Closed => {
                anyhow::bail!("yamux session is closed");
            }
            YamuxSessionState::Active(active) => {
                let stream = active
                    .control
                    .open_stream()
                    .await
                    .map_err(|e| anyhow::anyhow!("yamux open_stream: {e}"))?;
                Ok(Box::new(stream) as Box<dyn AsyncStream>)
            }
            YamuxSessionState::Uninitialized => {
                let stream = self.base.connect(addr).await?;

                let config = tokio_yamux::Config {
                    max_stream_window_size: 6 * 1024 * 1024,
                    enable_keepalive: true,
                    keepalive_interval: std::time::Duration::from_secs(self.keepalive_secs),
                    ..Default::default()
                };

                let session = tokio_yamux::Session::new_client(stream, config);
                let control = session.control();

                // Spawn a background task to continuously poll the yamux session.
                // This is required to drive the yamux protocol: flushing outgoing
                // frames, processing incoming frames, handling keepalives, and
                // delivering ACKs for SYN (open_stream) requests.
                let join = tokio::spawn(async move {
                    use futures_util::StreamExt;
                    let mut session = session;
                    while session.next().await.is_some() {}
                });

                *guard = YamuxSessionState::Active(ActiveMuxSession {
                    control,
                    _join: join,
                });
                drop(guard);

                // Now that the background task is running, open the first sub-stream.
                let mut guard = self.inner.lock().await;
                let YamuxSessionState::Active(ref mut active) = *guard else {
                    anyhow::bail!("yamux session state changed unexpectedly");
                };
                let sub = active
                    .control
                    .open_stream()
                    .await
                    .map_err(|e| anyhow::anyhow!("yamux open_stream: {e}"))?;
                Ok(Box::new(sub) as Box<dyn AsyncStream>)
            }
        }
    }

    #[must_use]
    pub fn name(&self) -> &'static str {
        "yamux"
    }

    pub async fn close(&self) {
        let mut guard = self.inner.lock().await;
        *guard = YamuxSessionState::Closed;
    }
}

impl std::fmt::Debug for YamuxConnector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("YamuxConnector").finish()
    }
}

/// Connector factory for creating connectors based on protocol.
pub struct ConnectorFactory;

impl ConnectorFactory {
    /// Create a connector for the given protocol.
    ///
    /// # Errors
    /// Returns error if protocol is not supported.
    pub fn create(protocol: &str) -> Result<Connector> {
        match protocol {
            "tcp" => Ok(Connector::Tcp(TcpConnector::new())),
            "tls" | "https" => {
                Ok(Connector::Tls(TlsConnector::new(
                    "localhost".into(),
                    None,
                    None,
                    None,
                )))
            }
            "quic" => Ok(Connector::Quic(QuicConnector::new(
                "localhost".into(),
                0,
                "localhost".into(),
                false,
                None,
                None,
                None,
                crate::config::common::QuicOptions::default(),
            ))),
            "kcp" => Err(anyhow::anyhow!(
                "KCP protocol is not yet supported in frp-rs. \
                 Supported protocols: tcp, tls, quic"
            )),
            _ => Err(anyhow::anyhow!("unsupported protocol: {protocol}")),
        }
    }

    #[must_use]
    pub fn create_tls(
        server_name: String,
        cert_path: Option<String>,
        key_path: Option<String>,
        ca_path: Option<String>,
    ) -> Connector {
        Connector::Tls(TlsConnector::new(server_name, cert_path, key_path, ca_path))
    }

    #[must_use]
    pub fn create_quic(
        server_addr: String,
        server_port: u16,
        server_name: String,
        cert_path: Option<String>,
        key_path: Option<String>,
        ca_path: Option<String>,
        tls_enable: bool,
        quic_options: crate::config::common::QuicOptions,
    ) -> Connector {
        Connector::Quic(QuicConnector::new(
            server_addr,
            server_port,
            server_name,
            tls_enable,
            cert_path,
            key_path,
            ca_path,
            quic_options,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tcp_connector_name() {
        let connector = TcpConnector::new();
        assert_eq!(connector.name(), "tcp");
    }

    #[test]
    fn test_connector_factory_tcp() {
        let connector = ConnectorFactory::create("tcp").unwrap();
        assert_eq!(connector.name(), "tcp");
    }

    #[test]
    fn test_connector_factory_tls() {
        let connector = ConnectorFactory::create("tls").unwrap();
        assert_eq!(connector.name(), "tls");
    }

    #[test]
    fn test_connector_factory_unsupported() {
        assert!(ConnectorFactory::create("unknown").is_err());
    }

    #[test]
    fn test_connector_factory_quic() {
        let connector = ConnectorFactory::create("quic").unwrap();
        assert_eq!(connector.name(), "quic");
    }

    #[test]
    fn test_connector_factory_rejects_kcp() {
        let result = ConnectorFactory::create("kcp");
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("KCP"));
        assert!(err.contains("not yet supported"));
    }
}
