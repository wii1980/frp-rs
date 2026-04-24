use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::{AsyncRead, AsyncWrite, BufReader, BufWriter};
use tokio::sync::broadcast;

use frp_common::transport::{GoCompatCryptoReader, GoCompatCryptoWriter, SnappyReader, SnappyWriter};

const BUF_CAPACITY: usize = 256 * 1024;  // 256KB buffer capacity
const COPY_BUF_SIZE: usize = 256 * 1024;  // 256KB copy buffer size

/// Bidirectional data copy between two streams.
///
/// Uses [`tokio::io::copy_bidirectional`] so that when one side sees EOF the
/// opposite write half is shut down and the remaining direction can finish
/// promptly. Avoids the `tokio::join!(copy, copy)` deadlock where both copies
/// would otherwise wait forever if only one direction closes.
///
/// # Errors
/// Returns error if either direction fails (excluding normal EOF).
pub async fn join<A, B>(a: A, b: B) -> anyhow::Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let mut a = a;
    let mut b = b;
    match tokio::io::copy_bidirectional_with_sizes(&mut a, &mut b, COPY_BUF_SIZE, COPY_BUF_SIZE).await {
        Ok(_) => Ok(()),
        Err(e) if matches!(
            e.kind(),
            std::io::ErrorKind::UnexpectedEof
                | std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::ConnectionAborted
                | std::io::ErrorKind::NotConnected
        ) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// Bidirectional data copy with optional encryption and compression on one side.
///
/// In frp's proxy model, encryption/compression is applied **only** to the work
/// connection side (stream B). The user connection side (stream A) remains
/// plaintext so external users are unaware of the encryption layer.
///
/// Data flow:
/// ```text
/// user_conn (plaintext) ──► server ◄──► work_conn (encrypted/compressed) ──► client ◄──► local service (plaintext)
/// ```
///
/// # Arguments
/// * `a` - First stream (user connection — stays plaintext)
/// * `b` - Second stream (work connection — gets encrypted/compressed)
/// * `use_encryption` - Enable AES-128-CFB encryption (Go-compatible, PBKDF2 key derivation)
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
    // Stream A (user connection) stays plaintext — no wrapping.
    let (a_reader, a_writer) = tokio::io::split(a);
    let mut a_joined = tokio::io::join(a_reader, a_writer);

    let (b_reader, b_writer) = tokio::io::split(b);

    let b_reader: Box<dyn AsyncRead + Unpin + Send> = if use_compression {
        let mut br: Box<dyn AsyncRead + Unpin + Send> = Box::new(BufReader::with_capacity(BUF_CAPACITY, b_reader));
        if use_encryption {
            if let Some(token) = encryption_token {
                br = Box::new(GoCompatCryptoReader::new(br, token));
            } else {
                tracing::warn!("encryption enabled but no token provided, skipping");
            }
        }
        Box::new(SnappyReader::new(br))
    } else {
        let mut br: Box<dyn AsyncRead + Unpin + Send> = Box::new(BufReader::with_capacity(BUF_CAPACITY, b_reader));
        if use_encryption {
            if let Some(token) = encryption_token {
                br = Box::new(GoCompatCryptoReader::new(br, token));
            } else {
                tracing::warn!("encryption enabled but no token provided, skipping");
            }
        }
        br
    };

    let b_writer: Box<dyn AsyncWrite + Unpin + Send> = if use_compression {
        let mut bw: Box<dyn AsyncWrite + Unpin + Send> = Box::new(BufWriter::with_capacity(BUF_CAPACITY, b_writer));
        if use_encryption {
            if let Some(token) = encryption_token {
                bw = Box::new(GoCompatCryptoWriter::new(bw, token));
            } else {
                tracing::warn!("encryption enabled but no token provided, skipping");
            }
        }
        Box::new(SnappyWriter::new(bw))
    } else {
        let mut bw: Box<dyn AsyncWrite + Unpin + Send> = Box::new(BufWriter::with_capacity(BUF_CAPACITY, b_writer));
        if use_encryption {
            if let Some(token) = encryption_token {
                bw = Box::new(GoCompatCryptoWriter::new(bw, token));
            } else {
                tracing::warn!("encryption enabled but no token provided, skipping");
            }
        }
        bw
    };

    let mut b_joined = tokio::io::join(b_reader, b_writer);

    match tokio::io::copy_bidirectional_with_sizes(&mut a_joined, &mut b_joined, COPY_BUF_SIZE, COPY_BUF_SIZE).await {
        Ok(_) => Ok(()),
        Err(e) if matches!(
            e.kind(),
            std::io::ErrorKind::UnexpectedEof
                | std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::ConnectionAborted
                | std::io::ErrorKind::NotConnected
        ) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// Proxy statistics.
#[derive(Debug, Default)]
pub struct ProxyStats {
    pub active_connections: AtomicU64,
    pub total_connections: AtomicU64,
    pub bytes_received: AtomicU64,
    pub bytes_sent: AtomicU64,
}

/// TCP proxy that listens on a port and forwards connections.
pub struct TcpProxy {
    local_ip: String,
    local_port: i32,
    remote_port: i32,
    name: String,
    stats: Arc<ProxyStats>,
    shutdown_tx: broadcast::Sender<()>,
}

impl TcpProxy {
    #[must_use]
    pub fn new(name: String, local_ip: String, local_port: i32, remote_port: i32) -> Self {
        let (shutdown_tx, _) = broadcast::channel(1);
        Self {
            local_ip,
            local_port,
            remote_port,
            name,
            stats: Arc::new(ProxyStats::default()),
            shutdown_tx,
        }
    }

    /// Get proxy statistics.
    #[must_use]
    pub fn stats(&self) -> &Arc<ProxyStats> {
        &self.stats
    }

    /// Get proxy name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Get local address.
    #[must_use]
    pub fn local_addr(&self) -> String {
        format!("{}:{}", self.local_ip, self.local_port)
    }

    /// Get remote port.
    #[must_use]
    pub fn remote_port(&self) -> i32 {
        self.remote_port
    }

    /// Shutdown the proxy gracefully.
    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(());
    }

    /// Start listening on the remote port and forwarding to local service.
    ///
    /// # Errors
    /// Returns error if bind fails.
    pub async fn run(&self) -> anyhow::Result<()> {
        let listen_addr = format!("0.0.0.0:{}", self.remote_port);
        let listener = tokio::net::TcpListener::bind(&listen_addr).await?;
        let mut shutdown_rx = self.shutdown_tx.subscribe();

        tracing::info!(
            proxy = %self.name,
            listen = %listen_addr,
            target = self.local_addr(),
            "tcp proxy listening"
        );

        loop {
            tokio::select! {
                result = listener.accept() => {
                    match result {
                        Ok((client_conn, peer_addr)) => {
                            tracing::info!(proxy = %self.name, peer = %peer_addr, "accepted");

                            let target_addr = self.local_addr();
                            let proxy_name = self.name.clone();
                            let stats = self.stats.clone();

                            stats.active_connections.fetch_add(1, Ordering::Relaxed);
                            stats.total_connections.fetch_add(1, Ordering::Relaxed);

                            tokio::spawn(async move {
                                let result = tokio::net::TcpStream::connect(&target_addr).await;
                                match result {
                                    Ok(local_conn) => {
                                        if let Err(e) = join(client_conn, local_conn).await {
                                            tracing::error!(proxy = %proxy_name, error = %e, "join error");
                                        }
                                    }
                                    Err(e) => {
                                        tracing::error!(proxy = %proxy_name, target = %target_addr, error = %e, "connect failed");
                                    }
                                }
                                stats.active_connections.fetch_sub(1, Ordering::Relaxed);
                            });
                        }
                        Err(e) => {
                            tracing::error!(proxy = %self.name, error = %e, "accept failed");
                        }
                    }
                }
                _ = shutdown_rx.recv() => {
                    tracing::info!(proxy = %self.name, "shutdown signal received");
                    break;
                }
            }
        }

        tracing::info!(proxy = %self.name, "tcp proxy stopped");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn test_tcp_proxy_new() {
        let proxy = TcpProxy::new("ssh".into(), "127.0.0.1".into(), 22, 6000);
        assert_eq!(proxy.name(), "ssh");
        assert_eq!(proxy.local_addr(), "127.0.0.1:22");
        assert_eq!(proxy.remote_port(), 6000);
    }

    #[test]
    fn test_udp_proxy_new() {
        let proxy = UdpProxy::new("dns".into(), "8.8.8.8".into(), 53, 6053);
        assert_eq!(proxy.name(), "dns");
        assert_eq!(proxy.local_addr(), "8.8.8.8:53");
        assert_eq!(proxy.remote_port(), 6053);
    }

    #[tokio::test]
    async fn test_server_join_with_options_encryption() {
        let (mut a_client, a_server) = tokio::io::duplex(8192);
        let (mut b_client, b_server) = tokio::io::duplex(8192);

        let relay = tokio::spawn(async move {
            join_with_options(a_server, b_server, true, false, Some("test-token")).await
        });

        // Write plaintext to A (user side); B's writer encrypts, so b_client receives ciphertext.
        a_client.write_all(b"hello encrypted").await.unwrap();
        a_client.shutdown().await.unwrap();

        let mut buf = vec![0u8; 4096];
        let n = b_client.read(&mut buf).await.unwrap();
        assert!(n > 0, "should receive data on B side");
        assert_ne!(
            &buf[..n],
            b"hello encrypted",
            "data should be encrypted, not plaintext"
        );

        drop(a_client);
        drop(b_client);
        relay.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_server_join_with_options_compression() {
        let (mut a_client, a_server) = tokio::io::duplex(8192);
        let (mut b_client, b_server) = tokio::io::duplex(8192);

        let relay = tokio::spawn(async move {
            join_with_options(a_server, b_server, false, true, None).await
        });

        // Write plaintext to A; B's writer compresses with Snappy framing.
        a_client.write_all(b"hello compressed").await.unwrap();
        a_client.shutdown().await.unwrap();

        let mut buf = vec![0u8; 4096];
        let n = b_client.read(&mut buf).await.unwrap();
        assert!(n > 0, "should receive data on B side");
        assert_ne!(
            &buf[..n],
            b"hello compressed",
            "data should be compressed, not plaintext"
        );

        drop(a_client);
        drop(b_client);
        relay.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_server_join_with_options_encryption_and_compression() {
        let (mut a_client, a_server) = tokio::io::duplex(8192);
        let (mut b_client, b_server) = tokio::io::duplex(8192);

        let relay = tokio::spawn(async move {
            join_with_options(a_server, b_server, true, true, Some("test-token")).await
        });

        // Write plaintext to A; B's writer compresses then encrypts.
        a_client
            .write_all(b"hello encrypted and compressed")
            .await
            .unwrap();
        a_client.shutdown().await.unwrap();

        let mut buf = vec![0u8; 4096];
        let n = b_client.read(&mut buf).await.unwrap();
        assert!(n > 0, "should receive data on B side");
        assert_ne!(
            &buf[..n],
            b"hello encrypted and compressed",
            "data should be compressed+encrypted, not plaintext"
        );

        drop(a_client);
        drop(b_client);
        relay.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_server_join_with_options_encryption_no_token_logs_warning() {
        let (mut a_client, a_server) = tokio::io::duplex(8192);
        let (mut b_client, b_server) = tokio::io::duplex(8192);

        // encryption=true but token=None → should behave like plaintext (encryption skipped).
        let relay = tokio::spawn(async move {
            join_with_options(a_server, b_server, true, false, None).await
        });

        a_client
            .write_all(b"no token plaintext")
            .await
            .unwrap();
        a_client.shutdown().await.unwrap();

        let mut buf = vec![0u8; 4096];
        let n = b_client.read(&mut buf).await.unwrap();
        assert_eq!(
            &buf[..n],
            b"no token plaintext",
            "without a token, encryption is skipped and data should be plaintext"
        );

        drop(a_client);
        drop(b_client);
        relay.await.unwrap().unwrap();
    }
}

/// UDP proxy that listens on a port and forwards packets.
pub struct UdpProxy {
    local_ip: String,
    local_port: i32,
    remote_port: i32,
    name: String,
    stats: Arc<ProxyStats>,
    shutdown_tx: broadcast::Sender<()>,
}

impl UdpProxy {
    #[must_use]
    pub fn new(name: String, local_ip: String, local_port: i32, remote_port: i32) -> Self {
        let (shutdown_tx, _) = broadcast::channel(1);
        Self {
            local_ip,
            local_port,
            remote_port,
            name,
            stats: Arc::new(ProxyStats::default()),
            shutdown_tx,
        }
    }

    #[must_use]
    pub fn stats(&self) -> &Arc<ProxyStats> {
        &self.stats
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    #[must_use]
    pub fn local_addr(&self) -> String {
        format!("{}:{}", self.local_ip, self.local_port)
    }

    #[must_use]
    pub fn remote_port(&self) -> i32 {
        self.remote_port
    }

    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(());
    }

    /// Start listening on the remote port and forwarding UDP packets.
    ///
    /// # Errors
    /// Returns error if bind fails.
    pub async fn run(&self) -> anyhow::Result<()> {
        let listen_addr = format!("0.0.0.0:{}", self.remote_port);
        let socket = {
            let bind_addr: std::net::SocketAddr = listen_addr.parse()
                .map_err(|e| anyhow::anyhow!("invalid bind address {listen_addr}: {e}"))?;
            let sock = socket2::Socket::new(
                socket2::Domain::IPV4,
                socket2::Type::DGRAM,
                Some(socket2::Protocol::UDP),
            )?;
            sock.set_recv_buffer_size(4 * 1024 * 1024).ok();
            sock.set_send_buffer_size(4 * 1024 * 1024).ok();
            sock.bind(&bind_addr.into())?;
            sock.set_nonblocking(true)?;
            tokio::net::UdpSocket::from_std(sock.into())?
        };
        let mut shutdown_rx = self.shutdown_tx.subscribe();

        tracing::info!(
            proxy = %self.name,
            listen = %listen_addr,
            target = self.local_addr(),
            "udp proxy listening"
        );

        let local_addr = self.local_addr();
        let local_socket = {
            let sock = socket2::Socket::new(
                socket2::Domain::IPV4,
                socket2::Type::DGRAM,
                Some(socket2::Protocol::UDP),
            )?;
            sock.set_recv_buffer_size(4 * 1024 * 1024).ok();
            sock.set_send_buffer_size(4 * 1024 * 1024).ok();
            sock.set_nonblocking(true)?;
            tokio::net::UdpSocket::from_std(sock.into())?
        };
        local_socket.connect(&local_addr).await?;

        let mut client_buf = vec![0u8; 65535];
        let mut local_buf = vec![0u8; 65535];
        let mut client_addr: Option<std::net::SocketAddr> = None;

        loop {
            tokio::select! {
                result = socket.recv_from(&mut client_buf) => {
                    match result {
                        Ok((len, peer_addr)) => {
                            client_addr = Some(peer_addr);
                            self.stats.bytes_received.fetch_add(len as u64, Ordering::Relaxed);

                            if let Err(e) = local_socket.send(&client_buf[..len]).await {
                                tracing::error!(proxy = %self.name, error = %e, "send to local failed");
                            }
                        }
                        Err(e) => {
                            tracing::error!(proxy = %self.name, error = %e, "recv failed");
                        }
                    }
                }
                result = local_socket.recv(&mut local_buf) => {
                    match result {
                        Ok(len) => {
                            self.stats.bytes_sent.fetch_add(len as u64, Ordering::Relaxed);

                            if let Some(addr) = client_addr {
                                if let Err(e) = socket.send_to(&local_buf[..len], addr).await {
                                    tracing::error!(proxy = %self.name, error = %e, "send to client failed");
                                }
                            }
                        }
                        Err(e) => {
                            tracing::error!(proxy = %self.name, error = %e, "recv from local failed");
                        }
                    }
                }
                _ = shutdown_rx.recv() => {
                    tracing::info!(proxy = %self.name, "shutdown signal received");
                    break;
                }
            }
        }

        tracing::info!(proxy = %self.name, "udp proxy stopped");
        Ok(())
    }
}
