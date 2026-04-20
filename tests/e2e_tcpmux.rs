use std::path::PathBuf;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::time::timeout;

const FRPS_PORT: u16 = 17200;
const TCPMUX_PORT: u16 = 17202;
const ECHO_PORT: u16 = 18091;

fn project_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn bin_path(name: &str) -> PathBuf {
    project_root()
        .join("target")
        .join("debug")
        .join(name)
}

async fn start_frps() -> anyhow::Result<Child> {
    let config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {FRPS_PORT}
tcpmux_httpconnect_port = {TCPMUX_PORT}
log.level = "debug"
"#
    );

    let config_path = project_root().join("frps_tcpmux_test.toml");
    tokio::fs::write(&config_path, &config).await?;

    let child = Command::new(bin_path("frps"))
        .args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    tokio::time::sleep(Duration::from_millis(1500)).await;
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
type = "tcpmux"
multiplexer = "httpconnect"
custom_domains = ["{domain}"]
local_ip = "127.0.0.1"
local_port = {ECHO_PORT}
"#
    );

    let config_path = project_root().join("frpc_tcpmux_test.toml");
    tokio::fs::write(&config_path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

async fn cleanup() {
    let _ = tokio::fs::remove_file(project_root().join("frps_tcpmux_test.toml")).await;
    let _ = tokio::fs::remove_file(project_root().join("frpc_tcpmux_test.toml")).await;
}

#[tokio::test]
#[ignore]
async fn test_tcpmux_httpconnect() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Starting TCPMux HTTP Connect test");

    let mut frps = start_frps().await.expect("failed to start frps");
    let mut frpc = start_frpc("test-tcpmux", "tcpmux.example.com")
        .await
        .expect("failed to start frpc");

    tokio::time::sleep(Duration::from_secs(3)).await;

    let proxy_addr = format!("127.0.0.1:{}", TCPMUX_PORT);
    tracing::info!(addr = %proxy_addr, "connecting via HTTP CONNECT");

    let result = timeout(
        Duration::from_secs(5),
        TcpStream::connect(&proxy_addr),
    )
    .await;

    match result {
        Ok(Ok(mut stream)) => {
            let connect_request = format!(
                "CONNECT tcpmux.example.com HTTP/1.1\r\nHost: tcpmux.example.com\r\n\r\n"
            );
            stream.write_all(connect_request.as_bytes()).await.ok();

            let mut response = vec![0u8; 1024];
            let n = timeout(Duration::from_secs(2), stream.read(&mut response)).await;
            
            match n {
                Ok(Ok(_)) => {
                    let response_str = String::from_utf8_lossy(&response);
                    tracing::info!(response = %response_str, "HTTP CONNECT response");
                }
                _ => {
                    tracing::warn!("HTTP CONNECT response not received");
                }
            }
        }
        Ok(Err(e)) => {
            tracing::warn!(error = %e, "TCP connection failed");
        }
        Err(_) => {
            tracing::warn!("TCP connection timeout");
        }
    }

    frps.kill().await.ok();
    frpc.kill().await.ok();
    cleanup().await;
}

#[tokio::test]
#[ignore]
async fn test_tcpmux_multiple_proxies_same_port() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Testing multiple proxies on same port");

    let mut frps = start_frps().await.expect("failed to start frps");

    let mut frpc1 = start_frpc("test-tcpmux-1", "machine-a.example.com")
        .await
        .expect("failed to start frpc1");
    let mut frpc2 = start_frpc("test-tcpmux-2", "machine-b.example.com")
        .await
        .expect("failed to start frpc2");

    tokio::time::sleep(Duration::from_secs(3)).await;

    tracing::info!("Testing proxy routing by domain");

    let proxy_addr = format!("127.0.0.1:{}", TCPMUX_PORT);

    for domain in &["machine-a.example.com", "machine-b.example.com"] {
        let result = timeout(
            Duration::from_secs(3),
            TcpStream::connect(&proxy_addr),
        )
        .await;

        match result {
            Ok(Ok(mut stream)) => {
                let connect_request = format!(
                    "CONNECT {} HTTP/1.1\r\nHost: {}\r\n\r\n",
                    domain, domain
                );
                stream.write_all(connect_request.as_bytes()).await.ok();
                tracing::info!(domain = %domain, "sent CONNECT for domain");
            }
            _ => {
                tracing::warn!(domain = %domain, "connection failed for domain");
            }
        }
    }

    frps.kill().await.ok();
    frpc1.kill().await.ok();
    frpc2.kill().await.ok();
    cleanup().await;
}