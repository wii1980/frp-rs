mod common;

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::time::timeout;

use common::{allocate_port, bin_path, start_echo_server, wait_for_port, TempFiles};

#[derive(Debug)]
struct Ports {
    frps: u16,
    ws: u16,
    echo: u16,
}

impl Ports {
    fn allocate() -> Self {
        Self {
            frps: allocate_port(),
            ws: allocate_port(),
            echo: allocate_port(),
        }
    }
}

fn config_path(tag: &str, name: &str) -> std::path::PathBuf {
    common::project_root().join(format!("{name}_{tag}.toml"))
}

async fn start_frps(tag: &str, ports: &Ports, tmp: &mut TempFiles) -> anyhow::Result<Child> {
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

async fn start_frpc(tag: &str, ports: &Ports, tmp: &mut TempFiles) -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "test-ws"
type = "websocket"
local_ip = "127.0.0.1"
local_port = {echo}
remote_port = {ws}
"#,
        frps = ports.frps,
        echo = ports.echo,
        ws = ports.ws,
    );
    let path = config_path(tag, "frpc");
    tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(ports.ws).await;
    Ok(child)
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

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_websocket_proxy_e2e() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let tag = "ws_proxy_e2e";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting E2E WebSocket proxy test");

    let mut frps = start_frps(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_echo_server(ports.echo)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_frpc(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frpc");

    let ws_addr = format!("127.0.0.1:{}", ports.ws);
    tracing::info!(ws_addr = %ws_addr, "connecting to WS proxy");

    let mut stream = match timeout(Duration::from_secs(5), TcpStream::connect(&ws_addr)).await {
        Ok(Ok(s)) => {
            tracing::info!("connected to WS proxy");
            s
        }
        Ok(Err(e)) => {
            tracing::error!(error = %e, "failed to connect to WS proxy");
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("failed to connect to WS proxy: {e}");
        }
        Err(_) => {
            tracing::error!("connection timeout");
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("connection timeout");
        }
    };

    let handshake = format!(
        "GET / HTTP/1.1\r\n\
         Host: 127.0.0.1:{ws_port}\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         Sec-WebSocket-Version: 13\r\n\
         \r\n",
        ws_port = ports.ws,
    );
    tracing::info!("sending WS upgrade handshake");
    stream.write_all(handshake.as_bytes()).await.expect("failed to send handshake");

    // Wait for HTTP 101 Switching Protocols response (protocol requirement)
    let mut response_buf = vec![0u8; 4096];
    let n = match timeout(Duration::from_secs(5), stream.read(&mut response_buf)).await {
        Ok(Ok(n)) => n,
        Ok(Err(e)) => {
            tracing::error!(error = %e, "failed to read upgrade response");
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("failed to read upgrade response: {e}");
        }
        Err(_) => {
            tracing::error!("upgrade response timeout");
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("upgrade response timeout");
        }
    };

    let response_str = String::from_utf8_lossy(&response_buf[..n]);
    tracing::info!(response = %response_str.trim(), "received upgrade response");
    assert!(
        response_str.contains("101"),
        "expected HTTP 101 Switching Protocols, got: {response_str}"
    );

    let test_message = "Hello from WS E2E test\r\n";
    let ws_frame = build_ws_text_frame(test_message.as_bytes());
    tracing::info!(data = %test_message.trim(), "sending WS text frame");
    stream
        .write_all(&ws_frame)
        .await
        .expect("failed to send WS frame");

    let mut read_buf = Vec::new();
    let (opcode, payload) = match read_ws_frame(&mut stream, &mut read_buf).await {
        Ok(result) => result,
        Err(e) => {
            tracing::error!(error = %e, "failed to read WS response frame");
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("failed to read WS response frame: {e}");
        }
    };

    tracing::info!(
        opcode = opcode,
        payload_len = payload.len(),
        "received WS frame"
    );

    // The server wraps echo response in a binary frame (opcode 2)
    assert_eq!(
        opcode, 2,
        "expected binary frame (opcode 2), got opcode {opcode}"
    );

    let echoed = String::from_utf8_lossy(&payload);
    tracing::info!(echoed = %echoed.trim(), "received echoed data");
    assert_eq!(
        echoed.trim(),
        test_message.trim(),
        "response mismatch: expected '{}', got '{}'",
        test_message.trim(),
        echoed.trim()
    );

    tracing::info!("E2E WebSocket proxy test passed!");

    tracing::info!("cleaning up processes");
    drop(stream);
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();

    tracing::info!("E2E WebSocket proxy test completed successfully");
}
