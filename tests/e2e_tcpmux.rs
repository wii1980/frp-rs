mod common;

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::time::timeout;

use common::{allocate_port, bin_path, wait_for_port, TempFiles};

struct Ports {
    frps: u16,
    tcpmux: u16,
    echo: u16,
}

impl Ports {
    fn allocate() -> Self {
        Self {
            frps: allocate_port(),
            tcpmux: allocate_port(),
            echo: allocate_port(),
        }
    }
}

fn config_path(tag: &str, name: &str) -> std::path::PathBuf {
    common::project_root().join(format!("{name}_{tag}.toml"))
}

async fn start_frps(tag: &str, ports: &Ports, _tmp: &mut TempFiles) -> anyhow::Result<Child> {
    let config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps}
tcpmux_http_connect_port = {tcpmux}
transport.tcp_mux = false
log.level = "debug"
"#,
        frps = ports.frps,
        tcpmux = ports.tcpmux,
    );

    let path = config_path(tag, "frps");
    _tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frps"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(ports.frps).await;
    wait_for_port(ports.tcpmux).await;
    Ok(child)
}

async fn start_frpc(
    tag: &str,
    proxy_name: &str,
    domain: &str,
    ports: &Ports,
    _tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "{proxy_name}"
type = "tcpmux"
multiplexer = "httpconnect"
custom_domains = ["{domain}"]
local_ip = "127.0.0.1"
local_port = {echo}
"#,
        frps = ports.frps,
        echo = ports.echo,
        proxy_name = proxy_name,
        domain = domain,
    );
    let path = config_path(tag, "frpc");
    _tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_tcpmux_httpconnect() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    tracing::info!("Starting TCPMux HTTP Connect test");

    let mut _tmp = TempFiles::new();
    let tag = "tcpmux_basic";
    let ports = Ports::allocate();
    let mut frps = start_frps(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let mut frpc = start_frpc(tag, "test-tcpmux", "tcpmux.example.com", &ports, &mut _tmp)
        .await
        .expect("failed to start frpc");

    let proxy_addr = format!("127.0.0.1:{}", ports.tcpmux);
    tracing::info!(addr = %proxy_addr, "connecting via HTTP CONNECT");

    let result = timeout(Duration::from_secs(5), TcpStream::connect(&proxy_addr)).await;

    let mut stream = result
        .expect("TCP connection to tcpmux port timed out")
        .expect("TCP connection to tcpmux port failed");
    tracing::info!("TCP connection succeeded");

    let connect_request =
        format!("CONNECT tcpmux.example.com HTTP/1.1\r\nHost: tcpmux.example.com\r\n\r\n");
    stream
        .write_all(connect_request.as_bytes())
        .await
        .expect("failed to write CONNECT request");

    let mut response = vec![0u8; 1024];
    let n = timeout(Duration::from_secs(2), stream.read(&mut response))
        .await
        .expect("timed out reading HTTP CONNECT response")
        .expect("failed to read HTTP CONNECT response");

    let response_str = String::from_utf8_lossy(&response[..n]);
    tracing::info!(response = %response_str, "HTTP CONNECT response");
    assert!(
        response_str.contains("HTTP/"),
        "expected HTTP response, got: {response_str}"
    );

    frps.kill().await.ok();
    frpc.kill().await.ok();
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_tcpmux_multiple_proxies_same_port() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    tracing::info!("Testing multiple proxies on same port");

    let mut _tmp = TempFiles::new();
    let tag = "tcpmux_multi";
    let ports = Ports::allocate();
    let mut frps = start_frps(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");

    let mut frpc1 = start_frpc(
        "tcpmux_m1",
        "test-tcpmux-1",
        "machine-a.example.com",
        &ports,
        &mut _tmp,
    )
    .await
    .expect("failed to start frpc1");
    let mut frpc2 = start_frpc(
        "tcpmux_m2",
        "test-tcpmux-2",
        "machine-b.example.com",
        &ports,
        &mut _tmp,
    )
    .await
    .expect("failed to start frpc2");

    tracing::info!("Testing proxy routing by domain");

    let proxy_addr = format!("127.0.0.1:{}", ports.tcpmux);

    for domain in &["machine-a.example.com", "machine-b.example.com"] {
        let result = timeout(Duration::from_secs(3), TcpStream::connect(&proxy_addr)).await;

        let mut stream = result
            .unwrap_or_else(|_| panic!("TCP connection timed out for domain {domain}"))
            .unwrap_or_else(|e| panic!("TCP connection failed for domain {domain}: {e}"));

        let connect_request = format!("CONNECT {} HTTP/1.1\r\nHost: {}\r\n\r\n", domain, domain);
        stream
            .write_all(connect_request.as_bytes())
            .await
            .expect("failed to write CONNECT request");
        tracing::info!(domain = %domain, "sent CONNECT for domain");

        let mut response = vec![0u8; 1024];
        let n = timeout(Duration::from_secs(2), stream.read(&mut response))
            .await
            .unwrap_or_else(|_| panic!("timed out reading CONNECT response for domain {domain}"))
            .unwrap_or_else(|e| panic!("failed to read CONNECT response for domain {domain}: {e}"));

        let response_str = String::from_utf8_lossy(&response[..n]);
        tracing::info!(domain = %domain, response = %response_str, "CONNECT response");
        assert!(
            response_str.contains("HTTP/"),
            "expected HTTP response for domain {domain}, got: {response_str}"
        );
    }

    frps.kill().await.ok();
    frpc1.kill().await.ok();
    frpc2.kill().await.ok();
}
