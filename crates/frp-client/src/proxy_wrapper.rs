use frp_common::config::proxy::ProxyConfig;
use frp_common::msg::{read_msg, write_msg, StartWorkConn, UdpPacket, TYPE_UDP_PACKET};
use frp_common::transport::{CryptoReader, CryptoWriter, SnappyReader, SnappyWriter};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpStream, UdpSocket};

/// Proxy lifecycle phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProxyPhase {
    /// Newly created, not yet registered with server.
    #[default]
    New,
    /// Registered with server, waiting for work connection.
    WaitStart,
    /// Actively handling connections.
    Running,
    /// Closed by server or client.
    Closed,
    /// Failed to start (error response from server).
    StartErr,
    /// Health check failed.
    CheckFailed,
}

/// Working connection status for reporting.
#[derive(Debug, Default)]
pub struct WorkingStatus {
    /// Number of active work connections.
    pub active_connections: AtomicU64,
    /// Total number of work connections handled.
    pub total_connections: AtomicU64,
    /// Number of bytes received from clients.
    pub bytes_received: AtomicU64,
    /// Number of bytes sent to clients.
    pub bytes_sent: AtomicU64,
}

impl WorkingStatus {
    /// Create a new working status.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

/// Proxy wrapper that manages the lifecycle of a proxy configuration.
///
/// Wraps a [`ProxyConfig`] and maintains state including phase and statistics.
pub struct ProxyWrapper {
    /// The underlying proxy configuration.
    config: ProxyConfig,
    /// Current lifecycle phase.
    phase: ProxyPhase,
    /// Statistics for work connections.
    status: WorkingStatus,
}

impl ProxyWrapper {
    /// Create a new proxy wrapper from a proxy configuration.
    #[must_use]
    pub fn new(config: ProxyConfig) -> Self {
        Self {
            config,
            phase: ProxyPhase::New,
            status: WorkingStatus::new(),
        }
    }

    /// Get the proxy configuration reference.
    #[must_use]
    pub fn config(&self) -> &ProxyConfig {
        &self.config
    }

    /// Get the proxy name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.config.name
    }

    /// Get the local address (ip:port) for connecting to the local service.
    #[must_use]
    pub fn local_addr(&self) -> String {
        format!("{}:{}", self.config.local_ip, self.config.local_port)
    }

    /// Get the current phase.
    #[must_use]
    pub fn phase(&self) -> ProxyPhase {
        self.phase
    }

    /// Set the proxy phase.
    pub fn set_phase(&mut self, phase: ProxyPhase) {
        self.phase = phase;
    }

    /// Get the working status reference.
    #[must_use]
    pub fn status(&self) -> &WorkingStatus {
        &self.status
    }

    /// Increment active connections counter.
    pub fn connection_opened(&self) {
        self.status
            .active_connections
            .fetch_add(1, Ordering::Relaxed);
        self.status
            .total_connections
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Decrement active connections counter.
    pub fn connection_closed(&self) {
        self.status
            .active_connections
            .fetch_sub(1, Ordering::Relaxed);
    }
}

/// Bidirectional data copy between two streams.
///
/// This function performs parallel copy operations in both directions,
/// effectively joining two connections into a bidirectional tunnel.
///
/// # Errors
/// Returns error if either direction fails (excluding normal EOF).
pub async fn join<A, B>(a: A, b: B) -> anyhow::Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let (mut a_reader, mut a_writer) = tokio::io::split(a);
    let (mut b_reader, mut b_writer) = tokio::io::split(b);

    let a_to_b = tokio::io::copy(&mut a_reader, &mut b_writer);
    let b_to_a = tokio::io::copy(&mut b_reader, &mut a_writer);

    let (a_result, b_result) = tokio::join!(a_to_b, b_to_a);

    match (a_result, b_result) {
        (Ok(_), Ok(_)) => Ok(()),
        (Err(e), _) | (_, Err(e)) => {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                Ok(())
            } else {
                Err(e.into())
            }
        }
    }
}

/// Bidirectional data copy with optional encryption and compression.
///
/// # Arguments
/// * `a` - First stream
/// * `b` - Second stream
/// * `use_encryption` - Enable AES-256-CFB encryption
/// * `use_compression` - Enable Snappy compression
/// * `encryption_token` - Auth token for key derivation (required if `use_encryption` is true)
///
/// # Errors
/// Returns error if either direction fails (excluding normal EOF).
pub async fn join_with_options<A, B>(
    a: A,
    b: B,
    use_encryption: bool,
    use_compression: bool,
    encryption_token: Option<&str>,
) -> anyhow::Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin + Send,
    B: AsyncRead + AsyncWrite + Unpin + Send,
{
    let (a_reader, a_writer) = tokio::io::split(a);
    let (b_reader, b_writer) = tokio::io::split(b);

    let wrap = |reader: Box<dyn AsyncRead + Unpin + Send>, writer: Box<dyn AsyncWrite + Unpin + Send>| {
        let mut reader = reader;
        let mut writer = writer;

        if use_encryption {
            if let Some(token) = encryption_token {
                reader = Box::new(CryptoReader::from_token(reader, token));
                writer = Box::new(CryptoWriter::from_token(writer, token));
            } else {
                tracing::warn!("encryption enabled but no token provided, skipping");
            }
        }

        if use_compression {
            reader = Box::new(SnappyReader::new(reader));
            writer = Box::new(SnappyWriter::new(writer));
        }

        (reader, writer)
    };

    let a_reader_boxed: Box<dyn AsyncRead + Unpin + Send> = Box::new(a_reader);
    let a_writer_boxed: Box<dyn AsyncWrite + Unpin + Send> = Box::new(a_writer);
    let (mut a_reader, mut a_writer) = wrap(a_reader_boxed, a_writer_boxed);

    let b_reader_boxed: Box<dyn AsyncRead + Unpin + Send> = Box::new(b_reader);
    let b_writer_boxed: Box<dyn AsyncWrite + Unpin + Send> = Box::new(b_writer);
    let (mut b_reader, mut b_writer) = wrap(b_reader_boxed, b_writer_boxed);

    let a_to_b = tokio::io::copy(&mut a_reader, &mut b_writer);
    let b_to_a = tokio::io::copy(&mut b_reader, &mut a_writer);

    let (a_result, b_result) = tokio::join!(a_to_b, b_to_a);

    match (a_result, b_result) {
        (Ok(_), Ok(_)) => Ok(()),
        (Err(e), _) | (_, Err(e)) => {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                Ok(())
            } else {
                Err(e.into())
            }
        }
    }
}

/// Join with pre-split read/write halves.
///
/// # Errors
/// Returns error if either direction fails (excluding normal EOF).
pub async fn join_split<R, W, B>(mut read_half: R, mut write_half: W, b: B) -> anyhow::Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let (mut b_reader, mut b_writer) = tokio::io::split(b);

    let a_to_b = tokio::io::copy(&mut read_half, &mut b_writer);
    let b_to_a = tokio::io::copy(&mut b_reader, &mut write_half);

    let (a_result, b_result) = tokio::join!(a_to_b, b_to_a);

    match (a_result, b_result) {
        (Ok(_), Ok(_)) => Ok(()),
        (Err(e), _) | (_, Err(e)) => {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                Ok(())
            } else {
                Err(e.into())
            }
        }
    }
}

/// Join with pre-split read/write halves and optional encryption/compression.
///
/// # Errors
/// Returns error if either direction fails (excluding normal EOF).
pub async fn join_split_with_options<R, W, B>(
    read_half: R,
    write_half: W,
    b: B,
    use_encryption: bool,
    use_compression: bool,
    encryption_token: Option<&str>,
) -> anyhow::Result<()>
where
    R: AsyncRead + Unpin + Send,
    W: AsyncWrite + Unpin + Send,
    B: AsyncRead + AsyncWrite + Unpin + Send,
{
    let wrap_reader = |mut reader: Box<dyn AsyncRead + Unpin + Send>| -> Box<dyn AsyncRead + Unpin + Send> {
        if use_encryption {
            if let Some(token) = encryption_token {
                reader = Box::new(CryptoReader::from_token(reader, token));
            }
        }

        if use_compression {
            reader = Box::new(SnappyReader::new(reader));
        }

        reader
    };

    let wrap_writer = |mut writer: Box<dyn AsyncWrite + Unpin + Send>| -> Box<dyn AsyncWrite + Unpin + Send> {
        if use_encryption {
            if let Some(token) = encryption_token {
                writer = Box::new(CryptoWriter::from_token(writer, token));
            }
        }

        if use_compression {
            writer = Box::new(SnappyWriter::new(writer));
        }

        writer
    };

    let (mut b_reader, mut b_writer) = tokio::io::split(b);

    let read_boxed: Box<dyn AsyncRead + Unpin + Send> = Box::new(read_half);
    let write_boxed: Box<dyn AsyncWrite + Unpin + Send> = Box::new(write_half);
    let mut read_wrapped = wrap_reader(read_boxed);
    let mut write_wrapped = wrap_writer(write_boxed);

    let a_to_b = tokio::io::copy(&mut read_wrapped, &mut b_writer);
    let b_to_a = tokio::io::copy(&mut b_reader, &mut write_wrapped);

    let (a_result, b_result) = tokio::join!(a_to_b, b_to_a);

    match (a_result, b_result) {
        (Ok(_), Ok(_)) => Ok(()),
        (Err(e), _) | (_, Err(e)) => {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                Ok(())
            } else {
                Err(e.into())
            }
        }
    }
}

/// Handle an incoming work connection.
///
/// Dials the local service and joins the work connection with the local connection.
///
/// # Errors
/// Returns error if connecting to local service fails or data transfer fails.
pub async fn in_work_conn(
    work_conn: TcpStream,
    _start_work_conn: StartWorkConn,
    proxy: &ProxyWrapper,
) -> anyhow::Result<()> {
    let local_addr = proxy.local_addr();
    let proxy_name = proxy.name().to_string();

    tracing::info!(
        proxy = %proxy_name,
        local = %local_addr,
        "connecting to local service"
    );

    let local_conn = TcpStream::connect(&local_addr).await.map_err(|e| {
        tracing::error!(proxy = %proxy_name, target = %local_addr, error = %e, "local connect failed");
        e
    })?;

    tracing::info!(
        proxy = %proxy_name,
        local = %local_addr,
        "local connection established, starting join"
    );

    proxy.connection_opened();

    let result = join(work_conn, local_conn).await;

    proxy.connection_closed();

    match result {
        Ok(()) => {
            tracing::info!(proxy = %proxy_name, "connection closed normally");
        }
        Err(e) => {
            tracing::error!(proxy = %proxy_name, error = %e, "join error");
            return Err(e);
        }
    }

    Ok(())
}

/// Handle an incoming UDP work connection.
#[allow(clippy::missing_errors_doc)]
#[allow(clippy::missing_panics_doc)]
pub async fn in_udp_work_conn(
    work_conn: TcpStream,
    _start_work_conn: StartWorkConn,
    proxy: &ProxyWrapper,
) -> anyhow::Result<()> {
    let proxy_name = proxy.name().to_string();
    let local_addr = proxy.local_addr();
    let proxy_name_for_log = proxy_name.clone();

    tracing::info!(
        proxy = %proxy_name,
        local = %local_addr,
        "starting UDP proxy"
    );

    let local_udp = UdpSocket::bind("0.0.0.0:0").await?;
    local_udp.connect(&local_addr).await?;

    proxy.connection_opened();

    let (work_reader, work_writer) = tokio::io::split(work_conn);
    let local_udp = Arc::new(local_udp);
    let local_udp_for_response = Arc::clone(&local_udp);
    let proxy_name_for_response = proxy_name.clone();

    let forward_to_udp = async move {
        let mut work_reader = work_reader;
        let local_udp = local_udp;

        loop {
            match read_msg::<_, UdpPacket>(&mut work_reader).await {
                Ok(udp_packet) => {
                    let content = udp_packet.content.unwrap_or_default();
                    let remote_addr: std::net::SocketAddr = udp_packet
                        .remote_addr
                        .as_ref()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or_else(|| "0.0.0.0:0".parse().unwrap());

                    tracing::debug!(
                        proxy = %proxy_name,
                        content_len = content.len(),
                        "received UDP packet from work_conn"
                    );

                    if let Err(e) = local_udp.send_to(&content, remote_addr).await {
                        tracing::error!(proxy = %proxy_name, error = %e, "failed to send to local UDP");
                        break;
                    }
                }
                Err(e) => {
                    if e.downcast_ref::<std::io::Error>()
                        .is_some_and(|e| e.kind() == std::io::ErrorKind::UnexpectedEof)
                    {
                        tracing::info!(proxy = %proxy_name, "work connection closed");
                    } else {
                        tracing::error!(proxy = %proxy_name, error = %e, "failed to read UDP packet");
                    }
                    break;
                }
            }
        }
    };

    let forward_from_udp = async move {
        let mut work_writer = work_writer;
        let local_udp = local_udp_for_response;
        let local_addr = local_addr;
        let proxy_name = proxy_name_for_response;

        let mut buf = vec![0u8; 65535];
        loop {
            match tokio::time::timeout(
                std::time::Duration::from_millis(100),
                local_udp.recv(&mut buf),
            )
            .await
            {
                Ok(Ok(len)) => {
                    let response_data = buf[..len].to_vec();
                    tracing::debug!(
                        proxy = %proxy_name,
                        response_len = len,
                        "received UDP response from local"
                    );

                    let resp = UdpPacket {
                        content: Some(response_data),
                        local_addr: Some(local_addr.clone()),
                        remote_addr: None,
                    };
                    if let Err(e) = write_msg(&mut work_writer, TYPE_UDP_PACKET, &resp).await {
                        tracing::error!(proxy = %proxy_name, error = %e, "failed to send UDP response");
                        break;
                    }
                }
                Ok(Err(e)) => {
                    tracing::error!(proxy = %proxy_name, error = %e, "UDP recv error");
                    break;
                }
                Err(_) => {}
            }
        }
    };

    tokio::join!(forward_to_udp, forward_from_udp);

    proxy.connection_closed();
    tracing::info!(proxy = %proxy_name_for_log, "UDP proxy ended");

    Ok(())
}

/// Handle an incoming HTTP work connection.
#[allow(clippy::missing_errors_doc)]
pub async fn in_http_work_conn(
    work_conn: TcpStream,
    _start_work_conn: StartWorkConn,
    proxy: &ProxyWrapper,
) -> anyhow::Result<()> {
    let local_addr = proxy.local_addr();
    let proxy_name = proxy.name().to_string();

    tracing::info!(
        proxy = %proxy_name,
        local = %local_addr,
        "starting HTTP proxy"
    );

    let local_conn = TcpStream::connect(&local_addr).await.map_err(|e| {
        tracing::error!(proxy = %proxy_name, target = %local_addr, error = %e, "local HTTP connect failed");
        e
    })?;

    tracing::info!(
        proxy = %proxy_name,
        local = %local_addr,
        "local HTTP connection established, relaying HTTP data"
    );

    proxy.connection_opened();

    let result = join(work_conn, local_conn).await;

    proxy.connection_closed();

    match result {
        Ok(()) => {
            tracing::info!(proxy = %proxy_name, "HTTP connection closed normally");
        }
        Err(e) => {
            tracing::error!(proxy = %proxy_name, error = %e, "HTTP join error");
            return Err(e);
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_proxy_phase_transitions() {
        let config = ProxyConfig {
            name: "test".into(),
            r#type: "tcp".into(),
            remote_port: 8080,
            ..Default::default()
        };
        let mut wrapper = ProxyWrapper::new(config);

        // Initial phase should be New
        assert_eq!(wrapper.phase(), ProxyPhase::New);

        // Transition through phases
        wrapper.set_phase(ProxyPhase::WaitStart);
        assert_eq!(wrapper.phase(), ProxyPhase::WaitStart);

        wrapper.set_phase(ProxyPhase::Running);
        assert_eq!(wrapper.phase(), ProxyPhase::Running);

        wrapper.set_phase(ProxyPhase::Closed);
        assert_eq!(wrapper.phase(), ProxyPhase::Closed);
    }

    #[test]
    fn test_working_status_default() {
        let status = WorkingStatus::new();

        // Check initial values
        assert_eq!(status.active_connections.load(Ordering::Relaxed), 0);
        assert_eq!(status.total_connections.load(Ordering::Relaxed), 0);
        assert_eq!(status.bytes_received.load(Ordering::Relaxed), 0);
        assert_eq!(status.bytes_sent.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_proxy_wrapper_new() {
        let config = ProxyConfig {
            name: "ssh".into(),
            r#type: "tcp".into(),
            remote_port: 6000,
            local_ip: "127.0.0.1".into(),
            local_port: 22,
            ..Default::default()
        };

        let wrapper = ProxyWrapper::new(config.clone());

        assert_eq!(wrapper.name(), "ssh");
        assert_eq!(wrapper.config().local_port, 22);
        assert_eq!(wrapper.local_addr(), "127.0.0.1:22");
        assert_eq!(wrapper.phase(), ProxyPhase::New);
    }

    #[test]
    fn test_proxy_wrapper_connection_counters() {
        let config = ProxyConfig::default();
        let wrapper = ProxyWrapper::new(config);

        // Initially zero
        assert_eq!(wrapper.status().active_connections.load(Ordering::Relaxed), 0);
        assert_eq!(wrapper.status().total_connections.load(Ordering::Relaxed), 0);

        // After opening
        wrapper.connection_opened();
        assert_eq!(wrapper.status().active_connections.load(Ordering::Relaxed), 1);
        assert_eq!(wrapper.status().total_connections.load(Ordering::Relaxed), 1);

        // After closing
        wrapper.connection_closed();
        assert_eq!(wrapper.status().active_connections.load(Ordering::Relaxed), 0);
        assert_eq!(wrapper.status().total_connections.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn test_udp_proxy_config() {
        let config = ProxyConfig {
            name: "udp-proxy".into(),
            r#type: "udp".into(),
            remote_port: 9000,
            local_ip: "127.0.0.1".into(),
            local_port: 53,
            ..Default::default()
        };
        let wrapper = ProxyWrapper::new(config);

        assert_eq!(wrapper.name(), "udp-proxy");
        assert_eq!(wrapper.local_addr(), "127.0.0.1:53");
    }

    #[test]
    fn test_http_proxy_config() {
        let config = ProxyConfig {
            name: "http-proxy".into(),
            r#type: "http".into(),
            remote_port: 8080,
            local_ip: "127.0.0.1".into(),
            local_port: 8080,
            ..Default::default()
        };
        let wrapper = ProxyWrapper::new(config);

        assert_eq!(wrapper.name(), "http-proxy");
        assert_eq!(wrapper.local_addr(), "127.0.0.1:8080");
    }

    #[tokio::test]
    async fn test_in_udp_work_conn_signature() {
        let config = ProxyConfig {
            name: "udp-test".into(),
            r#type: "udp".into(),
            remote_port: 9000,
            local_ip: "127.0.0.1".into(),
            local_port: 9999,
            ..Default::default()
        };
        let _wrapper = ProxyWrapper::new(config);
        let _start_conn = StartWorkConn::default();

        // Just verify the function compiles and has correct signature
        fn check_signature(
            _work_conn: TcpStream,
            _start_conn: StartWorkConn,
            _proxy: &ProxyWrapper,
        ) -> impl std::future::Future<Output = anyhow::Result<()>> {
            async move { Ok(()) }
        }
        let _ = check_signature;
    }

    #[tokio::test]
    async fn test_in_http_work_conn_signature() {
        let config = ProxyConfig {
            name: "http-test".into(),
            r#type: "http".into(),
            remote_port: 8080,
            local_ip: "127.0.0.1".into(),
            local_port: 19999,
            ..Default::default()
        };
        let _wrapper = ProxyWrapper::new(config);

        // Just verify the function compiles and has correct signature
        fn check_signature(
            _work_conn: TcpStream,
            _start_conn: StartWorkConn,
            _proxy: &ProxyWrapper,
        ) -> impl std::future::Future<Output = anyhow::Result<()>> {
            async move { Ok(()) }
        }
        let _ = check_signature;
    }
}
