use std::sync::atomic::{AtomicBool, Ordering};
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
    /// Uses an `async fn` form so the compiler stores the returned future on
    /// the stack of the awaiting task — eliminating the per-call
    /// `Box<dyn Future>` allocation that the previous explicit
    /// `Pin<Box<dyn Future + Send>>` signature required.
    ///
    /// # Errors
    /// Returns error if connection fails.
    pub async fn connect(&self, addr: &str) -> Result<Box<dyn AsyncStream>> {
        match self {
            Connector::Tcp(c) => c.connect(addr).await,
            Connector::Tls(c) => c.connect(addr).await,
            Connector::Quic(c) => c.connect(addr).await,
            Connector::Yamux(c) => c.connect(addr).await,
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
            Connector::Yamux(c) => c.close(),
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
        stream.set_nodelay(true)?;
        Ok(Box::new(stream))
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// TLS connector implementation.
///
/// `cached_connector` lazily builds the `tokio_rustls::TlsConnector` (which
/// internally holds `Arc<rustls::ClientConfig>`) on the first `connect()`
/// call and reuses it for every subsequent connection.  Without this cache,
/// each call would re-parse PEM cert/CA files and rebuild the entire
/// `ClientConfig` from scratch — pinned to ~1ms of work per handshake plus
/// disabling rustls' built-in session resumption (the `Resumption` cache
/// lives inside `ClientConfig`, so a fresh config = a fresh empty cache).
#[derive(Clone)]
pub struct TlsConnector {
    name: String,
    server_name: String,
    cert_path: Option<String>,
    key_path: Option<String>,
    ca_path: Option<String>,
    disable_custom_tls_first_byte: bool,
    cached_connector: Arc<std::sync::OnceLock<tokio_rustls::TlsConnector>>,
}

impl std::fmt::Debug for TlsConnector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TlsConnector")
            .field("name", &self.name)
            .field("server_name", &self.server_name)
            .field("cert_path", &self.cert_path)
            .field("key_path", &self.key_path)
            .field("ca_path", &self.ca_path)
            .field("disable_custom_tls_first_byte", &self.disable_custom_tls_first_byte)
            .finish_non_exhaustive()
    }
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
            disable_custom_tls_first_byte: false,
            cached_connector: Arc::new(std::sync::OnceLock::new()),
        }
    }

    #[must_use]
    pub fn new_with_options(
        server_name: String,
        cert_path: Option<String>,
        key_path: Option<String>,
        ca_path: Option<String>,
        disable_custom_tls_first_byte: bool,
    ) -> Self {
        Self {
            name: "tls".into(),
            server_name,
            cert_path,
            key_path,
            ca_path,
            disable_custom_tls_first_byte,
            cached_connector: Arc::new(std::sync::OnceLock::new()),
        }
    }

    fn get_or_init_connector(&self) -> Result<tokio_rustls::TlsConnector> {
        if let Some(c) = self.cached_connector.get() {
            return Ok(c.clone());
        }
        let config = super::tls::new_client_tls_config(
            self.cert_path.as_deref(),
            self.key_path.as_deref(),
            self.ca_path.as_deref(),
            &self.server_name,
        )
        .map_err(|e| anyhow::anyhow!(e))?;
        let new_connector = tokio_rustls::TlsConnector::from(Arc::new(config));
        // If another thread initialized first, set() fails — just use their value.
        self.cached_connector.set(new_connector).ok();
        Ok(self.cached_connector.get().cloned().unwrap_or_else(|| {
            // SAFETY: we called set() (potentially won the race) or another
            // thread did. In either case, OnceLock is populated.
            unreachable!("OnceLock must be populated after set or a racing set")
        }))
    }

    /// Connect to the target address with TLS.
    ///
    /// When `disable_custom_tls_first_byte` is `false` (default), writes the
    /// Go-frp TLS first-byte marker (`0x17`) before the TLS handshake so that
    /// the server can distinguish TLS connections from plain TCP.
    /// When `true`, skips the marker and starts the TLS handshake directly
    /// (standard TLS `ClientHello`).
    ///
    /// # Errors
    /// Returns error if connection or TLS handshake fails.
    pub async fn connect(&self, addr: &str) -> Result<Box<dyn AsyncStream>> {
        let mut tcp_stream = TcpStream::connect(addr).await?;
        tcp_stream.set_nodelay(true)?;

        if !self.disable_custom_tls_first_byte {
            super::tls::write_tls_first_byte(&mut tcp_stream).await
                .map_err(|e| anyhow::anyhow!(e))?;
        }

        let connector = self.get_or_init_connector()?;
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

/// Lock-free Yamux connector.
///
/// After the first successful connection, `session` is populated in an
/// `OnceLock`.  All subsequent `connect()` calls skip the Mutex entirely
/// (fast path: atomic load + clone `Control` + `open_stream()`).
/// `Control` is `Clone` (cheap — just an `Arc` bump), and internally it is
/// a channel sender (`mpsc::Sender<Command>`) — already lock-free.
///
/// The `init_lock` Mutex is used **only** during the one-time lazy
/// initialization — once `session` is set, the Mutex is never touched again.
#[derive(Clone)]
pub struct YamuxConnector {
    base: Arc<Connector>,
    keepalive_secs: u64,
    session: Arc<std::sync::OnceLock<ActiveMuxSession>>,
    closed: Arc<AtomicBool>,
    init_lock: Arc<Mutex<bool>>,
}

impl YamuxConnector {
    #[must_use]
    pub fn new(base: Connector, keepalive_secs: u64) -> Self {
        Self {
            base: Arc::new(base),
            keepalive_secs,
            session: Arc::new(std::sync::OnceLock::new()),
            closed: Arc::new(AtomicBool::new(false)),
            init_lock: Arc::new(Mutex::new(false)),
        }
    }

    /// Connect by opening a new yamux sub-stream (initializing session if needed).
    ///
    /// **Fast path** (after first init — no Mutex): atomically checks `closed` and
    /// `session.get()`, then calls `control.open_stream()` directly.  The
    /// `tokio_yamux::Control` is internally a channel sender — already lock-free.
    ///
    /// **Slow path** (first call — takes `init_lock` Mutex once): establishes the
    /// base TCP connection, spawns the yamux background driver, populates
    /// `session` in the `OnceLock`, then opens the first sub-stream.
    ///
    /// # Errors
    /// Returns error if the session is closed, or connection/stream open fails.
    pub async fn connect(&self, addr: &str) -> Result<Box<dyn AsyncStream>> {
        if let Some(session) = self.session.get() {
            let mut ctrl = session.control.clone();
            let sub = ctrl
                .open_stream()
                .await
                .map_err(|e| anyhow::anyhow!("yamux open_stream: {e}"))?;
            return Ok(Box::new(sub) as Box<dyn AsyncStream>);
        }

        let _guard = self.init_lock.lock().await;

        if let Some(session) = self.session.get() {
            let mut ctrl = session.control.clone();
            let sub = ctrl
                .open_stream()
                .await
                .map_err(|e| anyhow::anyhow!("yamux open_stream: {e}"))?;
            return Ok(Box::new(sub) as Box<dyn AsyncStream>);
        }

        if self.closed.load(Ordering::Acquire) {
            anyhow::bail!("yamux session is closed");
        }

        // `self.base.connect` is also an `async fn` — and Connector::Yamux
        // dispatches back to YamuxConnector::connect, which makes the future
        // type recursive.  Box only this one inner future so the outer
        // Connector::connect path stays Box-free for the common Tcp/Tls/Quic
        // cases.  This Box only fires on the *first* connection that
        // initializes the yamux session; subsequent stream opens go through
        // the lock-free fast path above.
        let stream = Box::pin(self.base.connect(addr)).await?;

        let mut config = super::yamux::new_config();
        config.enable_keepalive = true;
        config.keepalive_interval = std::time::Duration::from_secs(self.keepalive_secs);

        let yamux_session = tokio_yamux::Session::new_client(stream, config);
        let control = yamux_session.control();

        let join = tokio::spawn(async move {
            use futures_util::StreamExt;
            let mut session = yamux_session;
            while session.next().await.is_some() {}
        });

        let active = ActiveMuxSession {
            control,
            _join: join,
        };

        let _ = self.session.set(active);

        match self.session.get() {
            Some(session) => {
                let mut ctrl = session.control.clone();
                let sub = ctrl
                    .open_stream()
                    .await
                    .map_err(|e| anyhow::anyhow!("yamux open_stream: {e}"))?;
                Ok(Box::new(sub) as Box<dyn AsyncStream>)
            }
            None => anyhow::bail!("yamux session state changed unexpectedly"),
        }
    }

    #[must_use]
    pub fn name(&self) -> &'static str {
        "yamux"
    }

    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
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
    pub fn create_tls_with_options(
        server_name: String,
        cert_path: Option<String>,
        key_path: Option<String>,
        ca_path: Option<String>,
        disable_custom_tls_first_byte: bool,
    ) -> Connector {
        Connector::Tls(TlsConnector::new_with_options(
            server_name, cert_path, key_path, ca_path, disable_custom_tls_first_byte,
        ))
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
