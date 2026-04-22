mod common;

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::time::timeout;

use common::{allocate_port, bin_path, wait_for_http_proxy_ready, wait_for_port, TempFiles};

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
    let addr: SocketAddr = format!("127.0.0.1:{echo_port}").parse()?;

    let handle = tokio::spawn(async move {
        let listener = TcpListener::bind(addr).await.unwrap();
        tracing::info!(http_server = %addr, "HTTP test server started");

        loop {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                if let Ok(n) = stream.read(&mut buf).await {
                    let request = String::from_utf8_lossy(&buf[..n]);
                    tracing::debug!(request = %request, "received HTTP request");

                    let response = "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 2\r\n\r\nOK";
                    stream.write_all(response.as_bytes()).await.ok();
                }
            }
        }
    });

    wait_for_port(echo_port).await;
    Ok(handle)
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

    let mut stream = TcpStream::connect(format!("127.0.0.1:{}", ports.vhost))
        .await
        .expect("failed to connect to vhost port");
    let request = "GET / HTTP/1.1\r\nHost: test.example.com\r\nConnection: close\r\n\r\n";
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = vec![0u8; 4096];
    let n = timeout(Duration::from_secs(3), stream.read(&mut response))
        .await
        .unwrap()
        .unwrap();
    let response_str = String::from_utf8_lossy(&response[..n]);
    assert!(
        response_str.contains("HTTP/"),
        "expected HTTP response, got: {response_str}"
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
    let tag = "http_multi";
    let ports = Ports::allocate();
    let mut frps = start_frps(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let http_handle = start_http_server(ports.echo)
        .await
        .expect("failed to start HTTP server");

    let mut frpc1 = start_frpc(
        "http_multi_a",
        "test-http-1",
        "a.example.com",
        &ports,
        &mut _tmp,
    )
    .await
    .expect("failed to start frpc1");
    let mut frpc2 = start_frpc(
        "http_multi_b",
        "test-http-2",
        "b.example.com",
        &ports,
        &mut _tmp,
    )
    .await
    .expect("failed to start frpc2");

    tracing::info!("Testing multiple domain routing");

    let mut stream1 = TcpStream::connect(format!("127.0.0.1:{}", ports.vhost))
        .await
        .expect("failed to connect to vhost port for domain a");
    let request1 = "GET / HTTP/1.1\r\nHost: a.example.com\r\nConnection: close\r\n\r\n";
    stream1.write_all(request1.as_bytes()).await.unwrap();
    let mut response1 = vec![0u8; 4096];
    let n1 = timeout(Duration::from_secs(3), stream1.read(&mut response1))
        .await
        .unwrap()
        .unwrap();
    let response_str1 = String::from_utf8_lossy(&response1[..n1]);
    assert!(
        response_str1.contains("HTTP/"),
        "expected HTTP response for a.example.com, got: {response_str1}"
    );

    let mut stream2 = TcpStream::connect(format!("127.0.0.1:{}", ports.vhost))
        .await
        .expect("failed to connect to vhost port for domain b");
    let request2 = "GET / HTTP/1.1\r\nHost: b.example.com\r\nConnection: close\r\n\r\n";
    stream2.write_all(request2.as_bytes()).await.unwrap();
    let mut response2 = vec![0u8; 4096];
    let n2 = timeout(Duration::from_secs(3), stream2.read(&mut response2))
        .await
        .unwrap()
        .unwrap();
    let response_str2 = String::from_utf8_lossy(&response2[..n2]);
    assert!(
        response_str2.contains("HTTP/"),
        "expected HTTP response for b.example.com, got: {response_str2}"
    );

    tracing::info!("Multiple domain test completed");

    frps.kill().await.ok();
    frpc1.kill().await.ok();
    frpc2.kill().await.ok();
    http_handle.abort();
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

    let mut stream = TcpStream::connect(format!("127.0.0.1:{}", ports.vhost))
        .await
        .expect("failed to connect to vhost port");
    let request = "GET / HTTP/1.1\r\nHost: header.test.com\r\nX-Custom-Header: test-value\r\nConnection: close\r\n\r\n";
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = vec![0u8; 4096];
    let n = timeout(Duration::from_secs(3), stream.read(&mut response))
        .await
        .unwrap()
        .unwrap();
    let response_str = String::from_utf8_lossy(&response[..n]);
    assert!(
        response_str.contains("HTTP/"),
        "expected HTTP response, got: {response_str}"
    );

    frps.kill().await.ok();
    frpc.kill().await.ok();
    http_handle.abort();
}
