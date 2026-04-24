#![allow(dead_code)]

use std::collections::HashSet;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::Duration;

pub fn project_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

pub fn bin_path(name: &str) -> PathBuf {
    // Honor CARGO_TARGET_DIR so the tests pick up the binaries that cargo
    // just built instead of a stale copy under <repo>/target/debug.
    let target_dir = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| project_root().join("target"));
    target_dir.join("debug").join(name)
}

// Process-wide registry of ports already handed out by `allocate_port`, used to
// avoid the TOCTOU race where two concurrent callers can receive the same port
// from the kernel in rapid succession (the kernel may reuse a port we just
// dropped since the socket was never actually in LISTEN state long enough to
// stay reserved).
static ALLOCATED_PORTS: Mutex<Option<HashSet<u16>>> = Mutex::new(None);

pub fn allocate_port() -> u16 {
    let mut guard = ALLOCATED_PORTS.lock().expect("allocated_ports mutex poisoned");
    let allocated = guard.get_or_insert_with(HashSet::new);
    // Try a bounded number of times to get a port we haven't already returned.
    for _ in 0..64 {
        let listener = TcpListener::bind("127.0.0.1:0").expect("failed to allocate port");
        let port = listener
            .local_addr()
            .expect("failed to get local addr")
            .port();
        drop(listener);
        if allocated.insert(port) {
            return port;
        }
    }
    panic!("allocate_port: could not find a unique unused port after 64 attempts");
}

/// Tracks zero or more temporary files and removes them all on drop.
pub struct TempFiles {
    paths: Vec<PathBuf>,
}

impl TempFiles {
    pub fn new() -> Self {
        Self { paths: Vec::new() }
    }

    /// Register a path for later cleanup.  Returns the same path for convenient chaining.
    pub fn track(&mut self, path: PathBuf) -> PathBuf {
        self.paths.push(path.clone());
        path
    }
}

impl Drop for TempFiles {
    fn drop(&mut self) {
        for p in &self.paths {
            let _ = std::fs::remove_file(p);
        }
    }
}

/// Wait until a TCP port is accepting connections.
pub async fn wait_for_port(port: u16) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if tokio::net::TcpStream::connect(format!("127.0.0.1:{port}"))
            .await
            .is_ok()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("port {port} not ready after 5s");
}

/// Wait for a TCP proxy to become fully ready by attempting a round-trip
/// probe. Unlike `wait_for_port`, this actually sends data and waits for
/// a response, ensuring the full proxy chain is operational.
///
/// `probe_data` should end with `\n` so the echo server responds.
/// Retries until `timeout_secs` elapses.
pub async fn wait_for_proxy_ready(proxy_port: u16, probe_data: &str, timeout_secs: u64) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs);
    while tokio::time::Instant::now() < deadline {
        if let Ok(mut stream) = tokio::net::TcpStream::connect(format!("127.0.0.1:{proxy_port}")).await {
            let _ = stream.write_all(probe_data.as_bytes()).await;
            let mut buf = [0u8; 64];
            match tokio::time::timeout(Duration::from_secs(1), stream.read(&mut buf)).await {
                Ok(Ok(n)) if n > 0 => {
                    return;
                }
                _ => {}
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("proxy on port {proxy_port} not ready after {timeout_secs}s");
}

/// Connect to a TCP proxy, send a message, and read the response.
/// On I/O errors (e.g. connection reset) the caller will typically retry.
pub async fn try_send_recv(proxy_port: u16, msg: &str) -> Result<String, anyhow::Error> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio::time::timeout;

    let mut stream = timeout(
        Duration::from_secs(5),
        TcpStream::connect(format!("127.0.0.1:{proxy_port}")),
    )
    .await
    .map_err(|_| anyhow::anyhow!("connect timeout"))?
    .map_err(|e| anyhow::anyhow!("connect failed: {e}"))?;

    stream
        .write_all(format!("{msg}\n").as_bytes())
        .await
        .map_err(|e| anyhow::anyhow!("write failed: {e}"))?;

    let mut buf = vec![0u8; 256];
    let n = timeout(Duration::from_secs(5), stream.read(&mut buf))
        .await
        .map_err(|_| anyhow::anyhow!("read timeout"))?
        .map_err(|e| anyhow::anyhow!("read failed: {e}"))?;

    Ok(String::from_utf8_lossy(&buf[..n]).trim().to_string())
}

/// Connect to a TCP proxy, send a message with a trailing newline, and read
/// all data back. Returns the raw bytes (excluding the trailing newline from
/// the echoed response, if present).
pub async fn try_send_recv_large(proxy_port: u16, data: &[u8]) -> Result<Vec<u8>, anyhow::Error> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio::time::timeout;

    let mut stream = timeout(
        Duration::from_secs(5),
        TcpStream::connect(format!("127.0.0.1:{proxy_port}")),
    )
    .await
    .map_err(|_| anyhow::anyhow!("connect timeout"))?
    .map_err(|e| anyhow::anyhow!("connect failed: {e}"))?;

    let mut send_data = data.to_vec();
    send_data.push(b'\n');
    stream
        .write_all(&send_data)
        .await
        .map_err(|e| anyhow::anyhow!("write failed: {e}"))?;

    let expected = data.len() + 1;
    let mut received = Vec::with_capacity(expected);
    let mut buf = vec![0u8; 8192];
    loop {
        let n = timeout(Duration::from_secs(15), stream.read(&mut buf))
            .await
            .map_err(|_| anyhow::anyhow!("read timeout"))?
            .map_err(|e| anyhow::anyhow!("read failed: {e}"))?;
        if n == 0 {
            break;
        }
        received.extend_from_slice(&buf[..n]);
        if received.len() >= expected {
            break;
        }
    }

    if received.is_empty() {
        return Err(anyhow::anyhow!("received 0 bytes"));
    }

    // Strip trailing newline
    if received.last() == Some(&b'\n') {
        received.truncate(received.len() - 1);
    }

    Ok(received)
}

/// Send large data to a TCP proxy and read all data back, retrying up to
/// `max_attempts` times on transient I/O errors.
pub async fn send_and_receive_large_with_retry(
    proxy_port: u16,
    data: &[u8],
    max_attempts: usize,
) -> Vec<u8> {
    let mut last_err: Option<anyhow::Error> = None;
    for attempt in 0..max_attempts {
        match try_send_recv_large(proxy_port, data).await {
            Ok(resp) => return resp,
            Err(e) => {
                tracing::warn!(
                    attempt,
                    port = proxy_port,
                    error = %e,
                    "send_and_receive_large_with_retry retrying",
                );
                last_err = Some(e);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
    panic!(
        "send_and_receive_large_with_retry failed after {max_attempts} attempts, last error: {:?}",
        last_err,
    );
}

/// Send data to a TCP proxy and read the response, retrying up to
/// `max_attempts` times on transient I/O errors (e.g. `ConnectionReset`
/// when the server's work-conn pool has not finished draining yet).
pub async fn send_and_receive_with_retry(
    proxy_port: u16,
    msg: &str,
    max_attempts: usize,
) -> String {
    let mut last_err: Option<anyhow::Error> = None;
    for attempt in 0..max_attempts {
        match try_send_recv(proxy_port, msg).await {
            Ok(resp) => return resp,
            Err(e) => {
                tracing::warn!(
                    attempt,
                    port = proxy_port,
                    error = %e,
                    "send_and_receive_with_retry retrying",
                );
                last_err = Some(e);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
    panic!(
        "send_and_receive_with_retry failed after {max_attempts} attempts, last error: {:?}",
        last_err,
    );
}

pub async fn start_echo_server(echo_port: u16) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    let addr: std::net::SocketAddr = format!("127.0.0.1:{echo_port}").parse()?;

    let handle = tokio::spawn(async move {
        let listener = TcpListener::bind(addr).await.unwrap();
        tracing::info!(echo_server = %addr, "echo server started");

        loop {
            if let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    tracing::info!("echo server: client connected");
                    let (reader, mut writer) = stream.split();
                    let mut reader = BufReader::new(reader);

                    loop {
                        let mut line = String::new();
                        match reader.read_line(&mut line).await {
                            Ok(0) => {
                                tracing::info!("echo server: connection closed");
                                break;
                            }
                            Ok(_) => {
                                tracing::debug!(received = %line.trim(), "echo server received");
                                writer.write_all(line.as_bytes()).await.unwrap();
                                writer.flush().await.unwrap();
                            }
                            Err(e) => {
                                tracing::error!(error = %e, "echo server read error");
                                break;
                            }
                        }
                    }
                });
            }
        }
    });

    wait_for_port(echo_port).await;
    Ok(handle)
}

/// Wait for an HTTP proxy (vhost) to become fully ready by sending an HTTP
/// request with the given `domain` as the `Host` header.
pub async fn wait_for_http_proxy_ready(vhost_port: u16, domain: &str) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if let Ok(mut stream) = tokio::net::TcpStream::connect(format!("127.0.0.1:{vhost_port}")).await {
            let request = format!("GET /__ready HTTP/1.1\r\nHost: {domain}\r\nConnection: close\r\n\r\n");
            if stream.write_all(request.as_bytes()).await.is_ok() {
                let mut buf = vec![0u8; 256];
                if let Ok(Ok(n)) = tokio::time::timeout(Duration::from_millis(500), stream.read(&mut buf)).await {
                    if n > 0 {
                        return;
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("HTTP proxy not ready after 5s (vhost={vhost_port}, domain={domain})");
}
