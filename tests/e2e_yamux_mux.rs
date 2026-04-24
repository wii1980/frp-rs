mod common;

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::time::timeout;

use common::{
    allocate_port, bin_path, send_and_receive_with_retry, start_echo_server, wait_for_port,
    wait_for_proxy_ready, TempFiles,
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

/// Send a line to `proxy_port`, read the echoed response, and assert it matches.
/// Retries up to `max_attempts` on transient I/O errors.
async fn assert_echo_retry(proxy_port: u16, message: &str, max_attempts: usize) {
    let mut last_err: Option<String> = None;
    for attempt in 0..max_attempts {
        let addr = format!("127.0.0.1:{proxy_port}");
        let result: Result<(), String> = async {
            let mut stream = timeout(Duration::from_secs(5), TcpStream::connect(&addr))
                .await
                .map_err(|_| format!("timeout"))?
                .map_err(|e| format!("{e}"))?;

            let data = format!("{message}\r\n");
            stream
                .write_all(data.as_bytes())
                .await
                .map_err(|e| format!("write: {e}"))?;

            let mut buf = vec![0u8; 4096];
            let n = timeout(Duration::from_secs(5), stream.read(&mut buf))
                .await
                .map_err(|_| format!("timeout"))?
                .map_err(|e| format!("{e}"))?;

            if n == 0 {
                return Err("0 bytes".to_string());
            }

            let response = String::from_utf8_lossy(&buf[..n]);
            if response.trim() == message {
                Ok(())
            } else {
                Err(format!(
                    "mismatch: expected '{message}', got '{}'",
                    response.trim()
                ))
            }
        }
        .await;

        match result {
            Ok(()) => return,
            Err(e) => {
                tracing::warn!(attempt, port = proxy_port, error = %e, "assert_echo_retry retrying");
                last_err = Some(e);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
    panic!(
        "assert_echo_retry failed after {max_attempts} attempts, last error: {:?}",
        last_err,
    );
}

// ---------------------------------------------------------------------------
// Test 1: Single TCP proxy with tcp_mux=true
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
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
    assert_echo_retry(ports.proxy, "Hello from Yamux E2E test", 5).await;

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
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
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
        tokio::spawn(assert_echo_retry(ports.proxy1, "Hello from proxy 1", 5)),
        tokio::spawn(assert_echo_retry(ports.proxy2, "Hello from proxy 2", 5)),
    );
    r1.expect("proxy 1 echo task panicked");
    r2.expect("proxy 2 echo task panicked");

    tracing::info!("cleaning up processes");
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    tracing::info!("E2E Yamux concurrent proxies test completed successfully");
}
