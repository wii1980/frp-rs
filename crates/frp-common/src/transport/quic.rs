use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use rustls::pki_types::CertificateDer;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::Mutex as TokioMutex;
use quinn::VarInt;

use crate::config::common::QuicOptions;

const ALPN_PROTOCOL: &[u8] = b"frp";

pub struct QuicBiStream {
    send: quinn::SendStream,
    recv: quinn::RecvStream,
    _conn: quinn::Connection,
}

impl QuicBiStream {
    #[must_use]
    pub fn new(
        send: quinn::SendStream,
        recv: quinn::RecvStream,
        conn: quinn::Connection,
    ) -> Self {
        Self {
            send,
            recv,
            _conn: conn,
        }
    }
}

impl AsyncRead for QuicBiStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<Result<(), std::io::Error>> {
        let recv = std::pin::Pin::new(&mut self.recv);
        recv.poll_read(cx, buf)
    }
}

impl AsyncWrite for QuicBiStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<Result<usize, std::io::Error>> {
        let send = std::pin::Pin::new(&mut self.send);
        send.poll_write(cx, buf).map_err(std::io::Error::other)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), std::io::Error>> {
        let send = std::pin::Pin::new(&mut self.send);
        send.poll_flush(cx).map_err(std::io::Error::other)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), std::io::Error>> {
        let send = std::pin::Pin::new(&mut self.send);
        send.poll_shutdown(cx).map_err(std::io::Error::other)
    }
}

unsafe impl Send for QuicBiStream {}

pub struct QuicConnector {
    name: String,
    server_addr: String,
    server_port: u16,
    server_name: String,
    tls_enable: bool,
    cert_path: Option<String>,
    key_path: Option<String>,
    ca_path: Option<String>,
    quic_options: QuicOptions,
    state: Arc<TokioMutex<QuicConnectorState>>,
}

struct QuicConnectorState {
    connection: Option<quinn::Connection>,
    endpoint: Option<quinn::Endpoint>,
}

impl QuicConnector {
    #[must_use]
    pub fn new(
        server_addr: String,
        server_port: u16,
        server_name: String,
        tls_enable: bool,
        cert_path: Option<String>,
        key_path: Option<String>,
        ca_path: Option<String>,
        quic_options: QuicOptions,
    ) -> Self {
        Self {
            name: "quic".into(),
            server_addr,
            server_port,
            server_name,
            tls_enable,
            cert_path,
            key_path,
            ca_path,
            quic_options,
            state: Arc::new(TokioMutex::new(QuicConnectorState {
                connection: None,
                endpoint: None,
            })),
        }
    }

    /// Connect to the QUIC server and return a new bidirectional stream.
    ///
    /// The connection is cached and reused for multiplexing.
    ///
    /// # Errors
    /// Returns error if address parsing, TLS config, connection, or stream open fails.
    pub async fn connect(&self, _addr: &str) -> Result<Box<dyn crate::transport::connector::AsyncStream>> {
        let mut state = self.state.lock().await;

        if state.connection.is_none() {
            let addr = format!("{}:{}", self.server_addr, self.server_port);
            let server_addr: SocketAddr = addr.parse()
                .map_err(|e| anyhow::anyhow!("invalid server address {addr}: {e}"))?;

            let tls_config = build_client_tls_config(
                self.tls_enable,
                self.cert_path.as_deref(),
                self.key_path.as_deref(),
                self.ca_path.as_deref(),
                &self.server_name,
            ).map_err(|e| anyhow::anyhow!("{e}"))?;

            let quic_client_config = quinn::crypto::rustls::QuicClientConfig::try_from(tls_config)
                .map_err(|e| anyhow::anyhow!("failed to create QUIC client config: {e}"))?;

            let mut client_config = quinn::ClientConfig::new(Arc::new(quic_client_config));

            let transport_config = build_quinn_transport_config(&self.quic_options);
            client_config.transport_config(Arc::new(transport_config));

            let addr: SocketAddr = "0.0.0.0:0".parse()
                .map_err(|e| anyhow::anyhow!("invalid client endpoint address: {e}"))?;
            let mut endpoint = quinn::Endpoint::client(addr)?;

            endpoint.set_default_client_config(client_config);

            let connection = endpoint
                .connect(server_addr, &self.server_name)?
                .await
                .map_err(|e| anyhow::anyhow!("QUIC connection failed: {e}"))?;

            state.endpoint = Some(endpoint);
            state.connection = Some(connection);
        }

        let connection = state.connection.as_ref()
            .ok_or_else(|| anyhow::anyhow!("no connection available"))?;

        let (send, recv) = connection.open_bi().await
            .map_err(|e| anyhow::anyhow!("failed to open QUIC stream: {e}"))?;

        let conn = state.connection.as_ref()
            .ok_or_else(|| anyhow::anyhow!("no connection available"))?
            .clone();

        let stream = QuicBiStream::new(send, recv, conn);
        Ok(Box::new(stream))
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    pub async fn close(&self) {
        let mut state = self.state.lock().await;
        if let Some(conn) = state.connection.take() {
            conn.close(VarInt::from_u32(0), b"closed by client");
        }
        if let Some(ep) = state.endpoint.take() {
            ep.close(VarInt::from_u32(0), b"");
        }
    }
}

pub struct QuicListener {
    endpoint: quinn::Endpoint,
    _server_config: quinn::ServerConfig,
}

impl QuicListener {
    /// Create a new QUIC listener bound to `addr`.
    ///
    /// If no cert/key provided, auto-generates a self-signed certificate.
    ///
    /// # Errors
    /// Returns error if address parsing, TLS config, or endpoint creation fails.
    pub fn new(
        addr: &str,
        _server_name: &str,
        cert_path: Option<&str>,
        key_path: Option<&str>,
        ca_path: Option<&str>,
        _quic_options: &QuicOptions,
    ) -> Result<Self> {
        let addr: SocketAddr = addr.parse()
            .map_err(|e| anyhow::anyhow!("invalid listen address {addr}: {e}"))?;

        let tls_config = build_server_tls_config(cert_path, key_path, ca_path)
            .map_err(|e| anyhow::anyhow!("{e}"))?;

        let quic_server_config = quinn::crypto::rustls::QuicServerConfig::try_from(tls_config)
            .map_err(|e| anyhow::anyhow!("failed to create QUIC server config: {e}"))?;

        let server_config = quinn::ServerConfig::with_crypto(Arc::new(quic_server_config));

        let endpoint = quinn::Endpoint::server(server_config.clone(), addr)
            .map_err(|e| anyhow::anyhow!("failed to create QUIC endpoint: {e}"))?;

        Ok(Self {
            endpoint,
            _server_config: server_config,
        })
    }

    /// Accept a new QUIC stream from an incoming connection.
    ///
    /// # Errors
    /// Returns error if no incoming connection or stream acceptance fails.
    pub async fn accept(&self) -> Result<QuicBiStream> {
        loop {
            let incoming = self.endpoint.accept().await
                .ok_or_else(|| anyhow::anyhow!("no incoming connection"))?;
            let connection = incoming.await
                .map_err(|e| anyhow::anyhow!("failed to accept connection: {e}"))?;

            match connection.accept_bi().await {
                Ok((send, recv)) => {
                    return Ok(QuicBiStream::new(send, recv, connection));
                }
                Err(e) => {
                    tracing::warn!(error = %e, "failed to accept stream, waiting for next connection");
                }
            }
        }
    }

    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.endpoint.local_addr().expect("endpoint should be bound")
    }
}

/// Build a client TLS config for QUIC with ALPN "frp".
///
/// # Errors
/// Returns error if cert/key/CA files cannot be read or parsed.
pub fn build_client_tls_config(
    _tls_enable: bool,
    cert_path: Option<&str>,
    key_path: Option<&str>,
    ca_path: Option<&str>,
    _server_name: &str,
) -> Result<rustls::ClientConfig, String> {
    let mut root_store = rustls::RootCertStore::empty();

    if let Some(ca) = ca_path {
        let ca_certs = load_certs(Some(ca))?;
        for cert in ca_certs {
            root_store.add(cert).map_err(|e| e.to_string())?;
        }
    } else {
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }

    let builder = rustls::ClientConfig::builder().with_root_certificates(root_store);

    if let (Some(cp), Some(kp)) = (cert_path, key_path) {
        let certs = load_certs(Some(cp))?;
        let key = load_key(Some(kp))?;
        let mut config = builder
            .with_client_auth_cert(certs, key)
            .map_err(|e| e.to_string())?;
        config.alpn_protocols = vec![ALPN_PROTOCOL.to_vec()];
        Ok(config)
    } else {
        let mut config = builder.with_no_client_auth();
        config.alpn_protocols = vec![ALPN_PROTOCOL.to_vec()];
        Ok(config)
    }
}

/// Build a server TLS config for QUIC with ALPN "frp".
///
/// If no cert/key provided, auto-generates a self-signed certificate.
///
/// # Errors
/// Returns error if cert/key/CA files cannot be read or parsed.
pub fn build_server_tls_config(
    cert_path: Option<&str>,
    key_path: Option<&str>,
    ca_path: Option<&str>,
) -> Result<rustls::ServerConfig, String> {
    let (certs, key) = if let (Some(cp), Some(kp)) = (cert_path, key_path) {
        let certs = load_certs(Some(cp))?;
        let key = load_key(Some(kp))?;
        (certs, key)
    } else {
        let (cert_der, key_der) = crate::transport::tls::new_random_self_signed_cert()?;
        let cert = CertificateDer::from(cert_der);
        let key = rustls::pki_types::PrivateKeyDer::from(
            rustls::pki_types::PrivatePkcs8KeyDer::from(key_der)
        );
        (vec![cert], key)
    };

    let client_verifier = if let Some(ca) = ca_path {
        let mut root_store = rustls::RootCertStore::empty();
        for cert in load_certs(Some(ca))? {
            root_store.add(cert).map_err(|e| e.to_string())?;
        }
        rustls::server::WebPkiClientVerifier::builder(Arc::new(root_store))
            .build()
            .map_err(|e| e.to_string())?
    } else {
        Arc::new(rustls::server::NoClientAuth)
    };

    let mut config = rustls::ServerConfig::builder()
        .with_client_cert_verifier(client_verifier)
        .with_single_cert(certs, key)
        .map_err(|e| e.to_string())?;

    config.alpn_protocols = vec![ALPN_PROTOCOL.to_vec()];

    Ok(config)
}

#[must_use]
pub fn build_quinn_transport_config(opts: &QuicOptions) -> quinn::TransportConfig {
    let mut transport = quinn::TransportConfig::default();

    if opts.keepalive_period > 0 {
        transport.keep_alive_interval(Some(Duration::from_secs(
            opts.keepalive_period.unsigned_abs(),
        )));
    }

    if opts.max_incoming_streams > 0 {
        transport.max_concurrent_bidi_streams(
            VarInt::from_u64(opts.max_incoming_streams.unsigned_abs()).unwrap_or(VarInt::MAX),
        );
    }

    transport
}

fn load_certs(
    path: Option<&str>,
) -> Result<Vec<CertificateDer<'static>>, String> {
    let path = path.ok_or_else(|| "cert path required".to_string())?;
    let data = std::fs::read(path).map_err(|e| format!("read {path}: {e}"))?;
    rustls_pemfile::certs(&mut data.as_slice())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())
}

fn load_key(path: Option<&str>) -> Result<rustls::pki_types::PrivateKeyDer<'static>, String> {
    let path = path.ok_or_else(|| "key path required".to_string())?;
    let data = std::fs::read(path).map_err(|e| format!("read {path}: {e}"))?;
    rustls_pemfile::private_key(&mut data.as_slice())
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "no private key found".to_string())
}

mod danger {
    use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
    use rustls::{DigitallySignedStruct, SignatureScheme};

    #[derive(Debug)]
    pub struct SkipServerVerification;

    impl rustls::client::danger::ServerCertVerifier for SkipServerVerification {
        fn verify_server_cert(
            &self,
            _end_entity: &CertificateDer<'_>,
            _intermediates: &[CertificateDer<'_>],
            _server_name: &ServerName<'_>,
            _ocsp_response: &[u8],
            _now: UnixTime,
        ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
            Ok(rustls::client::danger::ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            _message: &[u8],
            _cert: &CertificateDer<'_>,
            _dss: &DigitallySignedStruct,
        ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }

        fn verify_tls13_signature(
            &self,
            _message: &[u8],
            _cert: &CertificateDer<'_>,
            _dss: &DigitallySignedStruct,
        ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
            Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            vec![
                SignatureScheme::RSA_PKCS1_SHA256,
                SignatureScheme::RSA_PKCS1_SHA384,
                SignatureScheme::RSA_PKCS1_SHA512,
                SignatureScheme::ECDSA_NISTP256_SHA256,
                SignatureScheme::ECDSA_NISTP384_SHA384,
                SignatureScheme::ECDSA_NISTP521_SHA512,
                SignatureScheme::RSA_PSS_SHA256,
                SignatureScheme::RSA_PSS_SHA384,
                SignatureScheme::RSA_PSS_SHA512,
                SignatureScheme::ED25519,
            ]
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_quinn_transport_config_defaults() {
        let opts = QuicOptions::default();
        let _config = build_quinn_transport_config(&opts);
    }

    #[test]
    fn test_quinn_transport_config_custom() {
        let opts = QuicOptions {
            keepalive_period: 20,
            max_idle_timeout: 60,
            max_incoming_streams: 50000,
        };
        let _config = build_quinn_transport_config(&opts);
    }

    #[test]
    fn test_build_client_tls_config_with_defaults() {
        let config = build_client_tls_config(
            true,
            None,
            None,
            None,
            "localhost",
        ).unwrap();

        assert!(config.alpn_protocols.iter().any(|p| p == ALPN_PROTOCOL));
    }

    #[test]
    fn test_build_server_tls_config_auto_generated_cert() {
        let config = build_server_tls_config(
            None,
            None,
            None,
        ).unwrap();

        assert!(config.alpn_protocols.iter().any(|p| p == ALPN_PROTOCOL));
    }
}
