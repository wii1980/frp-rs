use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::{AsyncRead, AsyncWrite, BufReader, BufWriter};
use tokio::sync::broadcast;

use frp_common::transport::{GoCompatCryptoReader, GoCompatCryptoWriter, SnappyReader, SnappyWriter};

const BUF_CAPACITY: usize = 256 * 1024;  // 256KB buffer capacity
const COPY_BUF_SIZE_LARGE: usize = 256 * 1024;  // 256KB for data channels
const COPY_BUF_SIZE_SMALL: usize = 8 * 1024;    // 8KB for control/short-lived connections

/// Concurrent bidirectional copy with adaptive buffer sizing.
///
/// Uses a smaller buffer (8KB) by default — suitable for control channels and
/// health probes. Callers expecting sustained high-throughput transfers should
/// use [`copy_bidirectional_large`] (256KB).
async fn copy_bidirectional_concurrent<A, B>(a: &mut A, b: &mut B) -> std::io::Result<u64>
where
    A: AsyncRead + AsyncWrite + Unpin + ?Sized,
    B: AsyncRead + AsyncWrite + Unpin + ?Sized,
{
    copy_bidirectional_sized(a, b, COPY_BUF_SIZE_SMALL, COPY_BUF_SIZE_SMALL).await
}

/// High-throughput variant with 256KB buffers for data channels.
async fn copy_bidirectional_large<A, B>(a: &mut A, b: &mut B) -> std::io::Result<u64>
where
    A: AsyncRead + AsyncWrite + Unpin + ?Sized,
    B: AsyncRead + AsyncWrite + Unpin + ?Sized,
{
    copy_bidirectional_sized(a, b, COPY_BUF_SIZE_LARGE, COPY_BUF_SIZE_LARGE).await
}

async fn copy_bidirectional_sized<A, B>(
    a: &mut A,
    b: &mut B,
    read_buf_size: usize,
    write_buf_size: usize,
) -> std::io::Result<u64>
where
    A: AsyncRead + AsyncWrite + Unpin + ?Sized,
    B: AsyncRead + AsyncWrite + Unpin + ?Sized,
{
    let (n_a, n_b) =
        tokio::io::copy_bidirectional_with_sizes(a, b, read_buf_size, write_buf_size).await?;
    Ok(n_a + n_b)
}

/// Bidirectional data copy with large 256KB buffers for high-throughput data
/// channels. Use [`join`] for control/short-lived connections (8KB).
///
/// # Errors
/// Returns error if either direction fails (excluding normal EOF).
pub async fn join_large<A, B>(a: A, b: B) -> anyhow::Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let mut a = a;
    let mut b = b;
    match copy_bidirectional_large(&mut a, &mut b).await {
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

/// Bidirectional data copy between two streams.
///
/// Uses [`tokio::io::copy_bidirectional`] so that when one side sees EOF the
/// opposite write half is shut down and the remaining direction can finish
/// promptly. Avoids the `tokio::join!(copy, copy)` deadlock where both copies
/// would otherwise wait forever if only one direction closes.
///
/// Uses 8KB buffers — suitable for control channels and short-lived
/// connections. For sustained high-throughput data channels, use
/// [`join_large`] (256KB).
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
    match copy_bidirectional_concurrent(&mut a, &mut b).await {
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
/// plaintext.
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
    let (a_reader, a_writer) = tokio::io::split(a);
    let mut a_joined = tokio::io::join(a_reader, a_writer);

    let (b_reader, b_writer) = tokio::io::split(b);

    // Use enum dispatch instead of Box<dyn> to eliminate vtable overhead
    // and enable full monomorphization for each (encryption, compression) combo.
    let b_reader = make_reader(b_reader, use_encryption, use_compression, encryption_token);
    let b_writer = make_writer(b_writer, use_encryption, use_compression, encryption_token);

    let mut b_joined = tokio::io::join(b_reader, b_writer);

    match tokio::io::copy_bidirectional_with_sizes(&mut a_joined, &mut b_joined, COPY_BUF_SIZE_LARGE, COPY_BUF_SIZE_LARGE).await {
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

// ---------------------------------------------------------------------------
// Enum-dispatch helpers that replace Box<dyn AsyncRead/AsyncWrite>
// ---------------------------------------------------------------------------

type BufR<R> = BufReader<R>;
type CryptR<R> = GoCompatCryptoReader<R>;
type CompR<R> = SnappyReader<R>;
type BufW<R> = BufWriter<R>;
type CryptW<R> = GoCompatCryptoWriter<R>;
type CompW<R> = SnappyWriter<R>;

// Four reader layouts — each fully monomorphized.
enum ReaderStack<R>
where
    R: AsyncRead + Unpin + Send,
{
    Plain(BufR<R>),
    Encrypted(CryptR<BufR<R>>),
    Compressed(CompR<BufR<R>>),
    Both(CompR<CryptR<BufR<R>>>),
}

impl<R: AsyncRead + Unpin + Send> AsyncRead for ReaderStack<R> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(r) => std::pin::Pin::new(r).poll_read(cx, buf),
            Self::Encrypted(r) => std::pin::Pin::new(r).poll_read(cx, buf),
            Self::Compressed(r) => std::pin::Pin::new(r).poll_read(cx, buf),
            Self::Both(r) => std::pin::Pin::new(r).poll_read(cx, buf),
        }
    }
}

fn make_reader<R>(
    reader: R,
    use_encryption: bool,
    use_compression: bool,
    encryption_token: Option<&str>,
) -> ReaderStack<R>
where
    R: AsyncRead + Unpin + Send,
{
    match (use_compression, use_encryption, encryption_token) {
        (false, false, _) => ReaderStack::Plain(BufReader::with_capacity(BUF_CAPACITY, reader)),
        (false, true, Some(token)) => ReaderStack::Encrypted(GoCompatCryptoReader::new(
            BufReader::with_capacity(BUF_CAPACITY, reader),
            token,
        )),
        (false, true, None) => {
            tracing::warn!("encryption enabled but no token provided, skipping");
            ReaderStack::Plain(BufReader::with_capacity(BUF_CAPACITY, reader))
        }
        (true, false, _) => ReaderStack::Compressed(SnappyReader::new(
            BufReader::with_capacity(BUF_CAPACITY, reader),
        )),
        (true, true, Some(token)) => ReaderStack::Both(SnappyReader::new(GoCompatCryptoReader::new(
            BufReader::with_capacity(BUF_CAPACITY, reader),
            token,
        ))),
        (true, true, None) => {
            tracing::warn!("encryption enabled but no token provided, skipping");
            ReaderStack::Compressed(SnappyReader::new(
                BufReader::with_capacity(BUF_CAPACITY, reader),
            ))
        }
    }
}

#[allow(clippy::large_enum_variant)]
// Four writer layouts — each fully monomorphized.
enum WriterStack<R>
where
    R: AsyncWrite + Unpin + Send,
{
    Plain(BufW<R>),
    Encrypted(CryptW<BufW<R>>),
    Compressed(CompW<BufW<R>>),
    Both(Box<CompW<CryptW<BufW<R>>>>),
}

impl<R: AsyncWrite + Unpin + Send> AsyncWrite for WriterStack<R> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(w) => std::pin::Pin::new(w).poll_write(cx, buf),
            Self::Encrypted(w) => std::pin::Pin::new(w).poll_write(cx, buf),
            Self::Compressed(w) => std::pin::Pin::new(w).poll_write(cx, buf),
            Self::Both(w) => std::pin::Pin::new(w).poll_write(cx, buf),
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(w) => std::pin::Pin::new(w).poll_flush(cx),
            Self::Encrypted(w) => std::pin::Pin::new(w).poll_flush(cx),
            Self::Compressed(w) => std::pin::Pin::new(w).poll_flush(cx),
            Self::Both(w) => std::pin::Pin::new(w).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(w) => std::pin::Pin::new(w).poll_shutdown(cx),
            Self::Encrypted(w) => std::pin::Pin::new(w).poll_shutdown(cx),
            Self::Compressed(w) => std::pin::Pin::new(w).poll_shutdown(cx),
            Self::Both(w) => std::pin::Pin::new(w).poll_shutdown(cx),
        }
    }
}

fn make_writer<R>(
    writer: R,
    use_encryption: bool,
    use_compression: bool,
    encryption_token: Option<&str>,
) -> WriterStack<R>
where
    R: AsyncWrite + Unpin + Send,
{
    match (use_compression, use_encryption, encryption_token) {
        (false, false, _) => WriterStack::Plain(BufWriter::with_capacity(BUF_CAPACITY, writer)),
        (false, true, Some(token)) => WriterStack::Encrypted(GoCompatCryptoWriter::new(
            BufWriter::with_capacity(BUF_CAPACITY, writer),
            token,
        )),
        (false, true, None) => {
            tracing::warn!("encryption enabled but no token provided, skipping");
            WriterStack::Plain(BufWriter::with_capacity(BUF_CAPACITY, writer))
        }
        (true, false, _) => WriterStack::Compressed(SnappyWriter::new(
            BufWriter::with_capacity(BUF_CAPACITY, writer),
        )),
        (true, true, Some(token)) => WriterStack::Both(Box::new(SnappyWriter::new(GoCompatCryptoWriter::new(
            BufWriter::with_capacity(BUF_CAPACITY, writer),
            token,
        )))),
        (true, true, None) => {
            tracing::warn!("encryption enabled but no token provided, skipping");
            WriterStack::Compressed(SnappyWriter::new(
                BufWriter::with_capacity(BUF_CAPACITY, writer),
            ))
        }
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
                            // TCP_NODELAY: small writes (especially the
                            // 8KB-aligned encrypted frames or bench probe
                            // requests) shouldn't be Nagle-delayed.
                            let _ = client_conn.set_nodelay(true);

                            let target_addr = self.local_addr();
                            let proxy_name = self.name.clone();
                            let stats = self.stats.clone();

                            stats.active_connections.fetch_add(1, Ordering::Relaxed);
                            stats.total_connections.fetch_add(1, Ordering::Relaxed);

                            tokio::spawn(async move {
                                let result = tokio::net::TcpStream::connect(&target_addr).await;
                                match result {
                                    Ok(local_conn) => {
                                        let _ = local_conn.set_nodelay(true);
                                        if let Err(e) = join_large(client_conn, local_conn).await {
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
            sock.set_recv_buffer_size(8 * 1024 * 1024).ok();
            sock.set_send_buffer_size(8 * 1024 * 1024).ok();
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
            sock.set_recv_buffer_size(8 * 1024 * 1024).ok();
            sock.set_send_buffer_size(8 * 1024 * 1024).ok();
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
