mod common;

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::time::timeout;

use common::{
    allocate_port, bin_path, wait_for_http_proxy_ready, wait_for_port, TempFiles,
};

struct Ports {
    frps: u16,
    vhost: u16,
    echo: u16,
}

impl Ports {
    fn allocate() -> Self {
        Self {
            frps: allocate_port(),
            vhost: allocate_port(),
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
vhost_http_port = {vhost}
transport.tcp_mux = false
log.level = "debug"
"#,
        frps = ports.frps,
        vhost = ports.vhost,
    );
    let path = config_path(tag, "frps");
    _tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frps"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(ports.frps).await;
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
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "{proxy_name}"
type = "http"
local_ip = "127.0.0.1"
local_port = {echo}
custom_domains = ["{domain}"]
"#,
        frps = ports.frps,
        echo = ports.echo,
    );
    let path = config_path(tag, "frpc");
    _tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_http_proxy_ready(ports.vhost, domain).await;
    Ok(child)
}

async fn start_http_server(echo_port: u16) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    start_http_server_with_body(echo_port, "OK").await
}

async fn start_http_server_with_body(
    echo_port: u16,
    body: &'static str,
) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let addr: SocketAddr = format!("127.0.0.1:{echo_port}").parse()?;

    let handle = tokio::spawn(async move {
        let listener = TcpListener::bind(addr).await.unwrap();
        tracing::info!(http_server = %addr, body = body, "HTTP test server started");

        loop {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                if let Ok(n) = stream.read(&mut buf).await {
                    let request = String::from_utf8_lossy(&buf[..n]);
                    tracing::debug!(request = %request, "received HTTP request");

                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    stream.write_all(response.as_bytes()).await.ok();
                }
            }
        }
    });

    wait_for_port(echo_port).await;
    Ok(handle)
}

async fn http_get(vhost_port: u16, host: &str) -> String {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{vhost_port}"))
        .await
        .unwrap_or_else(|e| panic!("failed to connect to vhost for {host}: {e}"));
    let request = format!("GET / HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = vec![0u8; 4096];
    let n = timeout(Duration::from_secs(3), stream.read(&mut response))
        .await
        .unwrap()
        .unwrap();
    String::from_utf8_lossy(&response[..n]).to_string()
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_http_proxy_basic() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    tracing::info!("Starting HTTP proxy E2E test");

    let mut _tmp = TempFiles::new();
    let tag = "http_basic";
    let ports = Ports::allocate();
    let mut frps = start_frps(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let http_handle = start_http_server(ports.echo)
        .await
        .expect("failed to start HTTP server");
    let mut frpc = start_frpc(tag, "test-http", "test.example.com", &ports, &mut _tmp)
        .await
        .expect("failed to start frpc");

    let request = "GET / HTTP/1.1\r\nHost: test.example.com\r\nConnection: close\r\n\r\n";
    let response_str = http_get_with_retry(ports.vhost, request, 5).await;
    assert!(
        response_str.contains("200 OK"),
        "expected 200 OK, got: {response_str}"
    );
    assert!(
        response_str.contains("\r\n\r\nOK"),
        "expected body 'OK', got: {response_str}"
    );

    frps.kill().await.ok();
    frpc.kill().await.ok();
    http_handle.abort();
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_http_proxy_multiple_domains() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let mut _tmp = TempFiles::new();
    let ports_a = allocate_port();
    let ports_b = allocate_port();
    let frps_port = allocate_port();
    let vhost_port = allocate_port();

    let frps_config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps}
vhost_http_port = {vhost}
transport.tcp_mux = false
log.level = "debug"
"#,
        frps = frps_port,
        vhost = vhost_port,
    );
    let frps_path = config_path("http_multi", "frps");
    _tmp.track(frps_path.clone());
    tokio::fs::write(&frps_path, &frps_config).await.unwrap();
    let mut frps = Command::new(bin_path("frps"))
        .args(["-c", frps_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()
        .expect("failed to start frps");
    wait_for_port(frps_port).await;

    let http_a = start_http_server_with_body(ports_a, "A")
        .await
        .expect("failed to start HTTP server A");
    let http_b = start_http_server_with_body(ports_b, "B")
        .await
        .expect("failed to start HTTP server B");

    let frpc_a_config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "test-http-a"
type = "http"
local_ip = "127.0.0.1"
local_port = {echo}
custom_domains = ["a.example.com"]
"#,
        frps = frps_port,
        echo = ports_a,
    );
    let frpc_a_path = config_path("http_multi_a", "frpc");
    _tmp.track(frpc_a_path.clone());
    tokio::fs::write(&frpc_a_path, &frpc_a_config).await.unwrap();
    let mut frpc_a = Command::new(bin_path("frpc"))
        .args(["-c", frpc_a_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()
        .expect("failed to start frpc_a");

    let frpc_b_config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "test-http-b"
type = "http"
local_ip = "127.0.0.1"
local_port = {echo}
custom_domains = ["b.example.com"]
"#,
        frps = frps_port,
        echo = ports_b,
    );
    let frpc_b_path = config_path("http_multi_b", "frpc");
    _tmp.track(frpc_b_path.clone());
    tokio::fs::write(&frpc_b_path, &frpc_b_config).await.unwrap();
    let mut frpc_b = Command::new(bin_path("frpc"))
        .args(["-c", frpc_b_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()
        .expect("failed to start frpc_b");

    wait_for_http_proxy_ready(vhost_port, "a.example.com").await;
    wait_for_http_proxy_ready(vhost_port, "b.example.com").await;

    let request_a = "GET / HTTP/1.1\r\nHost: a.example.com\r\nConnection: close\r\n\r\n";
    let response_a = http_get_with_retry(vhost_port, request_a, 5).await;
    assert!(
        response_a.contains("200 OK"),
        "expected 200 OK for a.example.com, got: {response_a}"
    );
    assert!(
        response_a.contains("\r\n\r\nA"),
        "expected body 'A' for a.example.com, got: {response_a}"
    );

    let request_b = "GET / HTTP/1.1\r\nHost: b.example.com\r\nConnection: close\r\n\r\n";
    let response_b = http_get_with_retry(vhost_port, request_b, 5).await;
    assert!(
        response_b.contains("200 OK"),
        "expected 200 OK for b.example.com, got: {response_b}"
    );
    assert!(
        response_b.contains("\r\n\r\nB"),
        "expected body 'B' for b.example.com, got: {response_b}"
    );

    frps.kill().await.ok();
    frpc_a.kill().await.ok();
    frpc_b.kill().await.ok();
    http_a.abort();
    http_b.abort();
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_http_proxy_with_custom_headers() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let mut _tmp = TempFiles::new();
    let tag = "http_headers";
    let ports = Ports::allocate();
    let mut frps = start_frps(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let http_handle = start_http_server(ports.echo)
        .await
        .expect("failed to start HTTP server");
    let mut frpc = start_frpc(
        tag,
        "test-http-headers",
        "header.test.com",
        &ports,
        &mut _tmp,
    )
    .await
    .expect("failed to start frpc");

    let request = "GET / HTTP/1.1\r\nHost: header.test.com\r\nX-Custom-Header: test-value\r\nConnection: close\r\n\r\n";
    let response_str = http_get_with_retry(ports.vhost, request, 5).await;
    assert!(
        response_str.contains("200 OK"),
        "expected 200 OK, got: {response_str}"
    );
    assert!(
        response_str.contains("\r\n\r\nOK"),
        "expected body 'OK', got: {response_str}"
    );

    frps.kill().await.ok();
    frpc.kill().await.ok();
    http_handle.abort();
}

async fn http_get_with_retry(vhost_port: u16, request: &str, max_attempts: usize) -> String {
    for attempt in 0..max_attempts {
        if let Ok(mut stream) = TcpStream::connect(format!("127.0.0.1:{vhost_port}")).await {
            if stream.write_all(request.as_bytes()).await.is_ok() {
                let mut response = vec![0u8; 4096];
                match timeout(Duration::from_secs(3), stream.read(&mut response)).await {
                    Ok(Ok(n)) if n > 0 => {
                        return String::from_utf8_lossy(&response[..n]).to_string();
                    }
                    _ => {}
                }
            }
        }
        tracing::warn!(attempt, vhost_port, "http_get_with_retry retrying");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!(
        "http_get_with_retry failed after {max_attempts} attempts for request on port {vhost_port}",
    );
}
