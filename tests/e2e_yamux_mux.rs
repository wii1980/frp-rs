mod common;

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::time::timeout;

use common::{allocate_port, bin_path, wait_for_port, wait_for_proxy_ready, TempFiles};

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

/// Ports variant for concurrent-proxies test (2 proxy ports).
#[derive(Debug)]
struct PortsConcurrent {
    frps: u16,
    proxy1: u16,
    proxy2: u16,
    echo: u16,
}

impl PortsConcurrent {
    fn allocate() -> Self {
        Self {
            frps: allocate_port(),
            proxy1: allocate_port(),
            proxy2: allocate_port(),
            echo: allocate_port(),
        }
    }
}

fn config_path(tag: &str, name: &str) -> std::path::PathBuf {
    common::project_root().join(format!("{name}_{tag}.toml"))
}

async fn start_frps(tag: &str, frps_port: u16, tmp: &mut TempFiles) -> anyhow::Result<Child> {
    let config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps_port}
proxy_bind_addr = "127.0.0.1"
transport.tcp_mux = true
log.level = "debug"
"#,
    );
    let path = config_path(tag, "frps");
    tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frps"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(frps_port).await;
    Ok(child)
}

async fn start_frpc_single(
    tag: &str,
    ports: &Ports,
    tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = true
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "test-mux"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo}
remote_port = {proxy}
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

async fn start_frpc_concurrent(
    tag: &str,
    ports: &PortsConcurrent,
    tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = true
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "test-mux-1"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo}
remote_port = {proxy1}

[[proxies]]
name = "test-mux-2"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo}
remote_port = {proxy2}
"#,
        frps = ports.frps,
        echo = ports.echo,
        proxy1 = ports.proxy1,
        proxy2 = ports.proxy2,
    );
    let path = config_path(tag, "frpc");
    tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(ports.proxy1).await;
    wait_for_proxy_ready(ports.proxy1, "PROBE\r\n", 10).await;
    wait_for_port(ports.proxy2).await;
    wait_for_proxy_ready(ports.proxy2, "PROBE\r\n", 10).await;
    Ok(child)
}

async fn start_echo_server(echo_port: u16) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let addr: SocketAddr = format!("127.0.0.1:{echo_port}").parse()?;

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

/// Send a line to `proxy_port`, read the echoed response, and assert it matches.
async fn assert_echo(proxy_port: u16, message: &str) {
    let addr = format!("127.0.0.1:{proxy_port}");
    let mut stream = timeout(Duration::from_secs(5), TcpStream::connect(&addr))
        .await
        .unwrap_or_else(|_| panic!("timeout connecting to proxy on port {proxy_port}"))
        .unwrap_or_else(|e| panic!("failed to connect to proxy on port {proxy_port}: {e}"));

    let data = format!("{message}\r\n");
    stream
        .write_all(data.as_bytes())
        .await
        .unwrap_or_else(|e| panic!("failed to write to proxy on port {proxy_port}: {e}"));

    let mut buf = vec![0u8; 4096];
    let n = timeout(Duration::from_secs(5), stream.read(&mut buf))
        .await
        .unwrap_or_else(|_| panic!("timeout reading from proxy on port {proxy_port}"))
        .unwrap_or_else(|e| panic!("failed to read from proxy on port {proxy_port}: {e}"));

    assert!(n > 0, "received 0 bytes from proxy on port {proxy_port}");

    let response = String::from_utf8_lossy(&buf[..n]);
    assert_eq!(
        response.trim(),
        message,
        "response mismatch on port {proxy_port}: expected '{message}', got '{}'",
        response.trim()
    );
}

// ---------------------------------------------------------------------------
// Test 1: Single TCP proxy with tcp_mux=true
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_tcp_mux_proxy_e2e() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let tag = "tcp_mux_e2e";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting E2E Yamux tcp_mux proxy test");

    let mut frps = start_frps(tag, ports.frps, &mut tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_echo_server(ports.echo)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_frpc_single(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frpc");

    // Verify round-trip through the muxed connection.
    assert_echo(ports.proxy, "Hello from Yamux E2E test").await;

    tracing::info!("cleaning up processes");
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    tracing::info!("E2E Yamux tcp_mux proxy test completed successfully");
}

// ---------------------------------------------------------------------------
// Test 2: Multiple proxies concurrent over the same muxed connection
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn test_tcp_mux_concurrent_proxies() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let tag = "tcp_mux_concurrent";
    let ports = PortsConcurrent::allocate();
    tracing::info!(?ports, "Starting E2E Yamux concurrent proxies test");

    let mut frps = start_frps(tag, ports.frps, &mut tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_echo_server(ports.echo)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_frpc_concurrent(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frpc");

    // Verify BOTH proxy ports work concurrently.
    let (r1, r2) = tokio::join!(
        tokio::spawn(assert_echo(ports.proxy1, "Hello from proxy 1")),
        tokio::spawn(assert_echo(ports.proxy2, "Hello from proxy 2")),
    );
    r1.expect("proxy 1 echo task panicked");
    r2.expect("proxy 2 echo task panicked");

    tracing::info!("cleaning up processes");
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    tracing::info!("E2E Yamux concurrent proxies test completed successfully");
}
