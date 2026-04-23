mod common;

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UdpSocket};
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;
use tokio::time::timeout;

use common::{
    allocate_port, bin_path, start_echo_server, wait_for_port, wait_for_proxy_ready, TempFiles,
};

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct Ports {
    frps: u16,
    proxy: u16,
    echo: u16,
}

impl Ports {
    fn allocate() -> Self {
        Self {
            frps: allocate_port(),
            proxy: allocate_port(),
            echo: allocate_port(),
        }
    }
}

/// Ports for STCP tests (no proxy port — visitors bind locally).
#[derive(Debug)]
struct StcpPorts {
    frps: u16,
    echo: u16,
    visitor_port: u16,
}

impl StcpPorts {
    fn allocate() -> Self {
        Self {
            frps: allocate_port(),
            echo: allocate_port(),
            visitor_port: allocate_port(),
        }
    }
}

fn config_path(tag: &str, name: &str) -> std::path::PathBuf {
    common::project_root().join(format!("{name}_{tag}.toml"))
}

async fn start_udp_echo_server(port: u16) -> JoinHandle<()> {
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        let socket = UdpSocket::bind(format!("127.0.0.1:{port}"))
            .await
            .unwrap();
        tracing::info!(port, "UDP echo server started");
        tx.send(()).unwrap();

        let mut buf = [0u8; 65535];
        loop {
            if let Ok((n, src)) = socket.recv_from(&mut buf).await {
                socket.send_to(&buf[..n], src).await.ok();
            }
        }
    });
    rx.await.expect("UDP echo server failed to start");
    handle
}

/// Build a masked WebSocket text frame (opcode 0x01).
/// Uses a zero mask key so payload bytes are unchanged.
fn build_ws_text_frame(payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(2 + 4 + payload.len());
    // FIN=1, opcode=1 (text)
    frame.push(0x81);
    // MASK=1, length
    frame.push(0x80 | payload.len() as u8);
    // Mask key: 4 zero bytes (XOR with zero = identity)
    frame.extend_from_slice(&[0x00, 0x00, 0x00, 0x00]);
    // Payload (unchanged because mask is all zeros)
    frame.extend_from_slice(payload);
    frame
}

/// Read a WebSocket frame payload from the stream.
/// Returns (opcode, payload). Handles short lengths (<126) only.
async fn read_ws_frame(
    stream: &mut TcpStream,
    buf: &mut Vec<u8>,
) -> anyhow::Result<(u8, Vec<u8>)> {
    buf.clear();
    buf.resize(2, 0u8);
    timeout(Duration::from_secs(5), stream.read_exact(buf)).await??;

    let opcode = buf[0] & 0x0F;
    let masked = (buf[1] & 0x80) != 0;
    let mut len = (buf[1] & 0x7F) as usize;

    if len == 126 {
        buf.resize(2, 0u8);
        timeout(Duration::from_secs(5), stream.read_exact(buf)).await??;
        len = u16::from_be_bytes([buf[0], buf[1]]) as usize;
    }

    // Skip mask key if present (server frames should NOT be masked per RFC 6455)
    if masked {
        buf.resize(4, 0u8);
        timeout(Duration::from_secs(5), stream.read_exact(buf)).await??;
    }

    let mut payload = vec![0u8; len];
    if len > 0 {
        timeout(Duration::from_secs(5), stream.read_exact(&mut payload)).await??;
    }

    Ok((opcode, payload))
}

/// Generate a 100 KB test pattern by repeating `b"ABCDEFGH"`.
fn generate_large_data() -> Vec<u8> {
    const SIZE: usize = 100 * 1024; // 100 KB
    let pattern = b"ABCDEFGH";
    let repeat = SIZE / pattern.len();
    let mut data = pattern.repeat(repeat);
    // Fill remainder
    let remainder = SIZE - data.len();
    data.extend_from_slice(&pattern[..remainder]);
    data
}

// ===========================================================================
// P0-3: Basic data correctness — encryption & compression
// ===========================================================================

// ---- test_tcp_proxy_encryption ----

async fn start_frps_encryption(tag: &str, ports: &Ports, tmp: &mut TempFiles) -> anyhow::Result<Child> {
    let config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps}
proxy_bind_addr = "127.0.0.1"
transport.tcp_mux = false
log.level = "debug"
"#,
        frps = ports.frps,
    );
    let path = config_path(tag, "frps");
    tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frps"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(ports.frps).await;
    Ok(child)
}

async fn start_frpc_encryption(tag: &str, ports: &Ports, tmp: &mut TempFiles) -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "test-tcp-enc"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo}
remote_port = {proxy}
transport.use_encryption = true
"#,
        frps = ports.frps,
        echo = ports.echo,
        proxy = ports.proxy,
    );
    let path = config_path(tag, "frpc");
    tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(ports.proxy).await;
    wait_for_proxy_ready(ports.proxy, "PROBE\r\n", 10).await;
    Ok(child)
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with cargo test -- --ignored
async fn test_tcp_proxy_encryption() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let tag = "tcp_enc";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting TCP proxy encryption test");

    let mut frps = start_frps_encryption(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_echo_server(ports.echo)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_frpc_encryption(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frpc");

    let proxy_addr = format!("127.0.0.1:{}", ports.proxy);
    let mut stream = match timeout(Duration::from_secs(5), TcpStream::connect(&proxy_addr)).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("failed to connect to proxy: {e}");
        }
        Err(_) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("connection timeout");
        }
    };

    let test_data = "Hello encryption E2E\r\n";
    stream
        .write_all(test_data.as_bytes())
        .await
        .expect("failed to send data");

    let mut buf = vec![0u8; 4096];
    match timeout(Duration::from_secs(5), stream.read(&mut buf)).await {
        Ok(Ok(n)) if n > 0 => {
            let response = String::from_utf8_lossy(&buf[..n]);
            assert_eq!(
                response.trim(),
                test_data.trim(),
                "encrypted response mismatch"
            );
        }
        Ok(Ok(_)) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("received 0 bytes");
        }
        Ok(Err(e)) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("read error: {e}");
        }
        Err(_) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("response timeout");
        }
    }

    tracing::info!("TCP proxy encryption test passed!");
    drop(stream);
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
}

// ---- test_tcp_proxy_compression ----

async fn start_frpc_compression(tag: &str, ports: &Ports, tmp: &mut TempFiles) -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "test-tcp-comp"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo}
remote_port = {proxy}
transport.use_compression = true
"#,
        frps = ports.frps,
        echo = ports.echo,
        proxy = ports.proxy,
    );
    let path = config_path(tag, "frpc");
    tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(ports.proxy).await;
    wait_for_proxy_ready(ports.proxy, "PROBE\r\n", 10).await;
    Ok(child)
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with cargo test -- --ignored
async fn test_tcp_proxy_compression() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let tag = "tcp_comp";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting TCP proxy compression test");

    let mut frps = start_frps_encryption(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_echo_server(ports.echo)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_frpc_compression(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frpc");

    let proxy_addr = format!("127.0.0.1:{}", ports.proxy);
    let mut stream = match timeout(Duration::from_secs(5), TcpStream::connect(&proxy_addr)).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("failed to connect to proxy: {e}");
        }
        Err(_) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("connection timeout");
        }
    };

    let test_data = "Hello compression E2E\r\n";
    stream
        .write_all(test_data.as_bytes())
        .await
        .expect("failed to send data");

    let mut buf = vec![0u8; 4096];
    match timeout(Duration::from_secs(5), stream.read(&mut buf)).await {
        Ok(Ok(n)) if n > 0 => {
            let response = String::from_utf8_lossy(&buf[..n]);
            assert_eq!(
                response.trim(),
                test_data.trim(),
                "compressed response mismatch"
            );
        }
        Ok(Ok(_)) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("received 0 bytes");
        }
        Ok(Err(e)) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("read error: {e}");
        }
        Err(_) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("response timeout");
        }
    }

    tracing::info!("TCP proxy compression test passed!");
    drop(stream);
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
}

// ---- test_tcp_proxy_encryption_and_compression ----

async fn start_frpc_enc_comp(tag: &str, ports: &Ports, tmp: &mut TempFiles) -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "test-tcp-enc-comp"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo}
remote_port = {proxy}
transport.use_encryption = true
transport.use_compression = true
"#,
        frps = ports.frps,
        echo = ports.echo,
        proxy = ports.proxy,
    );
    let path = config_path(tag, "frpc");
    tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(ports.proxy).await;
    wait_for_proxy_ready(ports.proxy, "PROBE\r\n", 10).await;
    Ok(child)
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with cargo test -- --ignored
async fn test_tcp_proxy_encryption_and_compression() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let tag = "tcp_enc_comp";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting TCP proxy encryption+compression test");

    let mut frps = start_frps_encryption(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_echo_server(ports.echo)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_frpc_enc_comp(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frpc");

    let proxy_addr = format!("127.0.0.1:{}", ports.proxy);
    let mut stream = match timeout(Duration::from_secs(5), TcpStream::connect(&proxy_addr)).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("failed to connect to proxy: {e}");
        }
        Err(_) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("connection timeout");
        }
    };

    let test_data = "Hello encryption+compression E2E\r\n";
    stream
        .write_all(test_data.as_bytes())
        .await
        .expect("failed to send data");

    let mut buf = vec![0u8; 4096];
    match timeout(Duration::from_secs(5), stream.read(&mut buf)).await {
        Ok(Ok(n)) if n > 0 => {
            let response = String::from_utf8_lossy(&buf[..n]);
            assert_eq!(
                response.trim(),
                test_data.trim(),
                "encrypted+compressed response mismatch"
            );
        }
        Ok(Ok(_)) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("received 0 bytes");
        }
        Ok(Err(e)) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("read error: {e}");
        }
        Err(_) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("response timeout");
        }
    }

    tracing::info!("TCP proxy encryption+compression test passed!");
    drop(stream);
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
}

// ===========================================================================
// P1-1: Token mismatch
// ===========================================================================

async fn start_frps_with_token(tag: &str, ports: &Ports, token: &str, tmp: &mut TempFiles) -> anyhow::Result<Child> {
    let config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps}
proxy_bind_addr = "127.0.0.1"
transport.tcp_mux = false
log.level = "debug"
auth.token = "{token}"
"#,
        frps = ports.frps,
        token = token,
    );
    let path = config_path(tag, "frps");
    tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frps"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(ports.frps).await;
    Ok(child)
}

async fn start_frpc_with_token_encryption(
    tag: &str,
    ports: &Ports,
    token: &str,
    tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"
auth.token = "{token}"

[[proxies]]
name = "test-tcp-token-mismatch"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo}
remote_port = {proxy}
transport.use_encryption = true
"#,
        frps = ports.frps,
        echo = ports.echo,
        proxy = ports.proxy,
        token = token,
    );
    let path = config_path(tag, "frpc");
    tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    // Don't wait for proxy port — with wrong token the proxy may never come up.
    // Give frpc some time to attempt registration, then proceed.
    tokio::time::sleep(Duration::from_secs(2)).await;
    Ok(child)
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with cargo test -- --ignored
async fn test_tcp_proxy_encryption_token_mismatch() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let tag = "tcp_token_mismatch";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting token mismatch test");

    // Server expects "correct-token"
    let mut frps = start_frps_with_token(tag, &ports, "correct-token", &mut tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_echo_server(ports.echo)
        .await
        .expect("failed to start echo server");
    // Client sends "wrong-token"
    let mut frpc = start_frpc_with_token_encryption(tag, &ports, "wrong-token", &mut tmp)
        .await
        .expect("failed to start frpc");

    // Try to connect to the proxy — it should either refuse or return garbled data
    let proxy_addr = format!("127.0.0.1:{}", ports.proxy);
    let connect_result = timeout(Duration::from_secs(3), TcpStream::connect(&proxy_addr)).await;

    let passed = match connect_result {
        // Connection succeeded — check if data is correct (it should NOT be)
        Ok(Ok(mut stream)) => {
            let test_data = "This should NOT work\r\n";
            let _ = stream.write_all(test_data.as_bytes()).await;

            let mut buf = vec![0u8; 4096];
            let read_result = timeout(Duration::from_secs(3), stream.read(&mut buf)).await;

            match read_result {
                Ok(Ok(n)) if n > 0 => {
                    let response = String::from_utf8_lossy(&buf[..n]);
                    // If data matches, that's a security failure
                    response.trim() != test_data.trim()
                }
                // Read error, 0 bytes, or timeout — all acceptable (connection failed)
                _ => true,
            }
        }
        // Connection refused or timeout — acceptable
        Ok(Err(_)) | Err(_) => true,
    };

    assert!(
        passed,
        "Token mismatch test failed: connection succeeded AND data was correctly echoed — \
         this should NOT happen with mismatched auth tokens"
    );

    tracing::info!("Token mismatch test passed — connection correctly rejected or data garbled");
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
}

// ===========================================================================
// P1-2: Large data + encryption/compression
// ===========================================================================

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with cargo test -- --ignored
async fn test_tcp_proxy_encryption_large_data() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let tag = "tcp_enc_large";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting TCP encryption large data test");

    let mut frps = start_frps_encryption(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_echo_server(ports.echo)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_frpc_encryption(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frpc");

    let proxy_addr = format!("127.0.0.1:{}", ports.proxy);
    let mut stream = match timeout(Duration::from_secs(5), TcpStream::connect(&proxy_addr)).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("failed to connect to proxy: {e}");
        }
        Err(_) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("connection timeout");
        }
    };

    let data = generate_large_data();
    tracing::info!(size = data.len(), "sending large encrypted data");

    // Send data in one line with \n so the echo server responds
    // Append newline so echo server flushes
    let mut send_data = data.clone();
    send_data.push(b'\n');
    stream
        .write_all(&send_data)
        .await
        .expect("failed to send large data");

    // Read back all echoed data (data + newline)
    let mut received = Vec::with_capacity(data.len() + 1);
    let mut buf = vec![0u8; 8192];
    loop {
        match timeout(Duration::from_secs(15), stream.read(&mut buf)).await {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => {
                received.extend_from_slice(&buf[..n]);
                if received.len() >= data.len() + 1 {
                    break;
                }
            }
            Ok(Err(e)) => {
                frps.kill().await.ok();
                frpc.kill().await.ok();
                echo_handle.abort();
                panic!("read error: {e}");
            }
            Err(_) => {
                frps.kill().await.ok();
                frpc.kill().await.ok();
                echo_handle.abort();
                panic!("large data read timeout");
            }
        }
    }

    // Strip the trailing newline from echoed data
    let echoed = if received.last() == Some(&b'\n') {
        &received[..received.len() - 1]
    } else {
        &received[..]
    };

    assert_eq!(
        echoed.len(),
        data.len(),
        "large data length mismatch: expected {}, got {}",
        data.len(),
        echoed.len()
    );
    assert_eq!(echoed, &data[..], "large encrypted data content mismatch");

    tracing::info!("TCP encryption large data test passed!");
    drop(stream);
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with cargo test -- --ignored
async fn test_tcp_proxy_compression_large_data() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let tag = "tcp_comp_large";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting TCP compression large data test");

    let mut frps = start_frps_encryption(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_echo_server(ports.echo)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_frpc_compression(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frpc");

    let proxy_addr = format!("127.0.0.1:{}", ports.proxy);
    let mut stream = match timeout(Duration::from_secs(5), TcpStream::connect(&proxy_addr)).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("failed to connect to proxy: {e}");
        }
        Err(_) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("connection timeout");
        }
    };

    let data = generate_large_data();
    tracing::info!(size = data.len(), "sending large compressed data");

    let mut send_data = data.clone();
    send_data.push(b'\n');
    stream
        .write_all(&send_data)
        .await
        .expect("failed to send large data");

    let mut received = Vec::with_capacity(data.len() + 1);
    let mut buf = vec![0u8; 8192];
    loop {
        match timeout(Duration::from_secs(15), stream.read(&mut buf)).await {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => {
                received.extend_from_slice(&buf[..n]);
                if received.len() >= data.len() + 1 {
                    break;
                }
            }
            Ok(Err(e)) => {
                frps.kill().await.ok();
                frpc.kill().await.ok();
                echo_handle.abort();
                panic!("read error: {e}");
            }
            Err(_) => {
                frps.kill().await.ok();
                frpc.kill().await.ok();
                echo_handle.abort();
                panic!("large data read timeout");
            }
        }
    }

    let echoed = if received.last() == Some(&b'\n') {
        &received[..received.len() - 1]
    } else {
        &received[..]
    };

    assert_eq!(
        echoed.len(),
        data.len(),
        "large data length mismatch: expected {}, got {}",
        data.len(),
        echoed.len()
    );
    assert_eq!(echoed, &data[..], "large compressed data content mismatch");

    tracing::info!("TCP compression large data test passed!");
    drop(stream);
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
}

// ===========================================================================
// P1-3: Other proxy types with encryption
// ===========================================================================

// ---- test_udp_proxy_encryption ----

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with cargo test -- --ignored
async fn test_udp_proxy_encryption() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let tag = "udp_enc";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting UDP proxy encryption test");

    // frps
    let frps_config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps}
transport.tcp_mux = false
log.level = "debug"
"#,
        frps = ports.frps,
    );
    let frps_path = config_path(tag, "frps");
    tmp.track(frps_path.clone());
    tokio::fs::write(&frps_path, &frps_config).await.expect("write frps config failed");
    let mut frps = Command::new(bin_path("frps"))
        .args(["-c", frps_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn().expect("spawn frps failed");
    wait_for_port(ports.frps).await;

    let echo_handle = start_udp_echo_server(ports.echo).await;

    // frpc
    let frpc_config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "test-udp-enc"
type = "udp"
local_ip = "127.0.0.1"
local_port = {echo}
remote_port = {proxy}
transport.use_encryption = true
"#,
        frps = ports.frps,
        echo = ports.echo,
        proxy = ports.proxy,
    );
    let frpc_path = config_path(tag, "frpc");
    tmp.track(frpc_path.clone());
    tokio::fs::write(&frpc_path, &frpc_config).await.expect("write frpc config failed");
    let mut frpc = Command::new(bin_path("frpc"))
        .args(["-c", frpc_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn().expect("spawn frpc failed");
    // UDP proxy doesn't listen like TCP — give frpc time to register
    tokio::time::sleep(Duration::from_millis(500)).await;

    let socket = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("failed to bind client socket");
    let proxy_addr = format!("127.0.0.1:{}", ports.proxy);

    let test_data = b"Hello UDP encryption E2E";
    socket
        .send_to(test_data, &proxy_addr)
        .await
        .expect("failed to send data");

    let mut buf = [0u8; 4096];
    match timeout(Duration::from_secs(5), socket.recv(&mut buf)).await {
        Ok(Ok(n)) if n > 0 => {
            let response = &buf[..n];
            assert_eq!(
                response,
                test_data,
                "UDP encrypted response mismatch: expected '{}', got '{}'",
                String::from_utf8_lossy(test_data),
                String::from_utf8_lossy(response)
            );
        }
        Ok(Ok(_)) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("received 0 bytes");
        }
        Ok(Err(e)) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("read error: {e}");
        }
        Err(_) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("response timeout");
        }
    }

    tracing::info!("UDP proxy encryption test passed!");
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
}

// ---- test_stcp_proxy_encryption ----

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with cargo test -- --ignored
async fn test_stcp_proxy_encryption() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let tag = "stcp_enc";
    let ports = StcpPorts::allocate();
    tracing::info!(?ports, "Starting STCP proxy encryption test");

    // frps
    let frps_config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps}
transport.tcp_mux = false
log.level = "debug"
"#,
        frps = ports.frps,
    );
    let frps_path = config_path(tag, "frps");
    tmp.track(frps_path.clone());
    tokio::fs::write(&frps_path, &frps_config).await.expect("write frps config failed");
    let mut frps = Command::new(bin_path("frps"))
        .args(["-c", frps_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn().expect("spawn frps failed");
    wait_for_port(ports.frps).await;

    let echo_handle = start_echo_server(ports.echo)
        .await
        .expect("failed to start echo server");

    // frpc server (exports the STCP proxy)
    let frpc_server_config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "secret-tcp-enc"
type = "stcp"
secret_key = "test-secret-key"
local_ip = "127.0.0.1"
local_port = {echo}
transport.use_encryption = true
"#,
        frps = ports.frps,
        echo = ports.echo,
    );
    let frpc_server_path = config_path(tag, "frpc_server");
    tmp.track(frpc_server_path.clone());
    tokio::fs::write(&frpc_server_path, &frpc_server_config).await.expect("write frpc_server config failed");
    let mut frpc_server = Command::new(bin_path("frpc"))
        .args(["-c", frpc_server_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn().expect("spawn frpc_server failed");
    tokio::time::sleep(Duration::from_secs(2)).await;

    // frpc visitor (connects to the STCP proxy)
    let frpc_visitor_config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[visitors]]
name = "visit-secret-tcp-enc"
type = "stcp"
server_name = "secret-tcp-enc"
secret_key = "test-secret-key"
bind_addr = "127.0.0.1"
bind_port = {visitor_port}
transport.use_encryption = true
"#,
        frps = ports.frps,
        visitor_port = ports.visitor_port,
    );
    let frpc_visitor_path = config_path(tag, "frpc_visitor");
    tmp.track(frpc_visitor_path.clone());
    tokio::fs::write(&frpc_visitor_path, &frpc_visitor_config).await.expect("write frpc_visitor config failed");
    let mut frpc_visitor = Command::new(bin_path("frpc"))
        .args(["-c", frpc_visitor_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn().expect("spawn frpc_visitor failed");
    wait_for_port(ports.visitor_port).await;
    wait_for_proxy_ready(ports.visitor_port, "PROBE\r\n", 10).await;

    let visitor_addr = format!("127.0.0.1:{}", ports.visitor_port);
    let mut stream = match timeout(Duration::from_secs(5), TcpStream::connect(&visitor_addr)).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            frps.kill().await.ok();
            frpc_server.kill().await.ok();
            frpc_visitor.kill().await.ok();
            echo_handle.abort();
            panic!("failed to connect to visitor: {e}");
        }
        Err(_) => {
            frps.kill().await.ok();
            frpc_server.kill().await.ok();
            frpc_visitor.kill().await.ok();
            echo_handle.abort();
            panic!("connection timeout");
        }
    };

    let test_data = "Hello STCP encryption E2E\r\n";
    stream
        .write_all(test_data.as_bytes())
        .await
        .expect("failed to send data");

    let mut buf = vec![0u8; 4096];
    match timeout(Duration::from_secs(5), stream.read(&mut buf)).await {
        Ok(Ok(n)) if n > 0 => {
            let response = String::from_utf8_lossy(&buf[..n]);
            assert_eq!(
                response.trim(),
                test_data.trim(),
                "STCP encrypted response mismatch"
            );
        }
        Ok(Ok(_)) => {
            frps.kill().await.ok();
            frpc_server.kill().await.ok();
            frpc_visitor.kill().await.ok();
            echo_handle.abort();
            panic!("received 0 bytes");
        }
        Ok(Err(e)) => {
            frps.kill().await.ok();
            frpc_server.kill().await.ok();
            frpc_visitor.kill().await.ok();
            echo_handle.abort();
            panic!("read error: {e}");
        }
        Err(_) => {
            frps.kill().await.ok();
            frpc_server.kill().await.ok();
            frpc_visitor.kill().await.ok();
            echo_handle.abort();
            panic!("response timeout");
        }
    }

    tracing::info!("STCP proxy encryption test passed!");
    drop(stream);
    frpc_visitor.kill().await.ok();
    frpc_server.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
}

// ---- test_websocket_proxy_encryption ----

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with cargo test -- --ignored
async fn test_websocket_proxy_encryption() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let tag = "ws_enc";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting WebSocket proxy encryption test");

    // frps
    let frps_config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps}
proxy_bind_addr = "127.0.0.1"
transport.tcp_mux = false
log.level = "debug"
"#,
        frps = ports.frps,
    );
    let frps_path = config_path(tag, "frps");
    tmp.track(frps_path.clone());
    tokio::fs::write(&frps_path, &frps_config).await.expect("write frps config failed");
    let mut frps = Command::new(bin_path("frps"))
        .args(["-c", frps_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn().expect("spawn frps failed");
    wait_for_port(ports.frps).await;

    let echo_handle = start_echo_server(ports.echo)
        .await
        .expect("failed to start echo server");

    // frpc with encryption
    let frpc_config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "test-ws-enc"
type = "websocket"
local_ip = "127.0.0.1"
local_port = {echo}
remote_port = {ws}
transport.use_encryption = true
"#,
        frps = ports.frps,
        echo = ports.echo,
        ws = ports.proxy,
    );
    let frpc_path = config_path(tag, "frpc");
    tmp.track(frpc_path.clone());
    tokio::fs::write(&frpc_path, &frpc_config).await.expect("write frpc config failed");
    let mut frpc = Command::new(bin_path("frpc"))
        .args(["-c", frpc_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn().expect("spawn frpc failed");
    wait_for_port(ports.proxy).await;

    let ws_addr = format!("127.0.0.1:{}", ports.proxy);
    let mut stream = match timeout(Duration::from_secs(5), TcpStream::connect(&ws_addr)).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("failed to connect to WS proxy: {e}");
        }
        Err(_) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("connection timeout");
        }
    };

    // WS handshake
    let handshake = format!(
        "GET / HTTP/1.1\r\n\
         Host: 127.0.0.1:{ws_port}\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         Sec-WebSocket-Version: 13\r\n\
         \r\n",
        ws_port = ports.proxy,
    );
    stream
        .write_all(handshake.as_bytes())
        .await
        .expect("failed to send handshake");

    let mut response_buf = vec![0u8; 4096];
    let n = match timeout(Duration::from_secs(5), stream.read(&mut response_buf)).await {
        Ok(Ok(n)) => n,
        Ok(Err(e)) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("failed to read upgrade response: {e}");
        }
        Err(_) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("upgrade response timeout");
        }
    };

    let response_str = String::from_utf8_lossy(&response_buf[..n]);
    assert!(
        response_str.contains("101"),
        "expected HTTP 101 Switching Protocols, got: {response_str}"
    );

    // Send WS text frame
    let test_message = "Hello WS encryption E2E\r\n";
    let ws_frame = build_ws_text_frame(test_message.as_bytes());
    stream
        .write_all(&ws_frame)
        .await
        .expect("failed to send WS frame");

    let mut read_buf = Vec::new();
    let (opcode, payload) = match read_ws_frame(&mut stream, &mut read_buf).await {
        Ok(result) => result,
        Err(e) => {
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("failed to read WS response frame: {e}");
        }
    };

    // The server wraps echo response in a binary frame (opcode 2)
    assert_eq!(
        opcode, 2,
        "expected binary frame (opcode 2), got opcode {opcode}"
    );

    let echoed = String::from_utf8_lossy(&payload);
    assert_eq!(
        echoed.trim(),
        test_message.trim(),
        "WS encrypted response mismatch: expected '{}', got '{}'",
        test_message.trim(),
        echoed.trim()
    );

    tracing::info!("WebSocket proxy encryption test passed!");
    drop(stream);
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
}
