use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::time::timeout;

const FRPS_PORT: u16 = 17100;
const VHOST_HTTP_PORT: u16 = 17180;
const ECHO_PORT: u16 = 18090;

fn project_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn bin_path(name: &str) -> PathBuf {
    let root = project_root();
    root.join("target").join("debug").join(name)
}

async fn wait_for_port(port: u16) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if tokio::net::TcpStream::connect(format!("127.0.0.1:{port}")).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("port {port} not ready after 5s");
}

async fn start_frps() -> anyhow::Result<Child> {
    let config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {FRPS_PORT}
vhost_http_port = {VHOST_HTTP_PORT}
log.level = "debug"
"#
    );

    let config_path = project_root().join("frps_http_test.toml");
    tokio::fs::write(&config_path, &config).await?;

    let child = Command::new(bin_path("frps"))
        .args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(FRPS_PORT).await;
    Ok(child)
}

async fn start_frpc(proxy_name: &str, domain: &str) -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {FRPS_PORT}
log.level = "debug"

[[proxies]]
name = "{proxy_name}"
type = "http"
local_ip = "127.0.0.1"
local_port = {ECHO_PORT}
custom_domains = ["{domain}"]
"#
    );

    let config_path = project_root().join("frpc_http_test.toml");
    tokio::fs::write(&config_path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

async fn start_http_server() -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let addr: SocketAddr = format!("127.0.0.1:{}", ECHO_PORT).parse()?;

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

    tokio::time::sleep(Duration::from_millis(100)).await;
    Ok(handle)
}

async fn cleanup() {
    let _ = tokio::fs::remove_file(project_root().join("frps_http_test.toml")).await;
    let _ = tokio::fs::remove_file(project_root().join("frpc_http_test.toml")).await;
}

#[tokio::test]
#[ignore]
async fn test_http_proxy_basic() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Starting HTTP proxy E2E test");

    let mut frps = start_frps().await.expect("failed to start frps");
    let http_handle = start_http_server().await.expect("failed to start HTTP server");
    let mut frpc = start_frpc("test-http", "test.example.com")
        .await
        .expect("failed to start frpc");

    wait_for_port(VHOST_HTTP_PORT).await;

    let mut stream = TcpStream::connect(format!("127.0.0.1:{VHOST_HTTP_PORT}"))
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
    cleanup().await;
}

#[tokio::test]
#[ignore]
async fn test_http_proxy_multiple_domains() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut frps = start_frps().await.expect("failed to start frps");
    let http_handle = start_http_server().await.expect("failed to start HTTP server");

    let mut frpc1 = start_frpc("test-http-1", "a.example.com")
        .await
        .expect("failed to start frpc1");
    let mut frpc2 = start_frpc("test-http-2", "b.example.com")
        .await
        .expect("failed to start frpc2");

    wait_for_port(VHOST_HTTP_PORT).await;

    tracing::info!("Testing multiple domain routing");

    let mut stream1 = TcpStream::connect(format!("127.0.0.1:{VHOST_HTTP_PORT}"))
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

    let mut stream2 = TcpStream::connect(format!("127.0.0.1:{VHOST_HTTP_PORT}"))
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
    cleanup().await;
}

#[tokio::test]
#[ignore]
async fn test_http_proxy_with_custom_headers() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut frps = start_frps().await.expect("failed to start frps");
    let http_handle = start_http_server().await.expect("failed to start HTTP server");
    let mut frpc = start_frpc("test-http-headers", "header.test.com")
        .await
        .expect("failed to start frpc");

    wait_for_port(VHOST_HTTP_PORT).await;

    let mut stream = TcpStream::connect(format!("127.0.0.1:{VHOST_HTTP_PORT}"))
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
    cleanup().await;
}
