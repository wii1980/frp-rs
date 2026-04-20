use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::time::timeout;

const FRPS_PORT: u16 = 7000;
const PROXY_PORT: u16 = 7001;
const ECHO_PORT: u16 = 18080;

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

async fn wait_for_port(port: u16) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if TcpStream::connect(format!("127.0.0.1:{port}")).await.is_ok() {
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
proxy_bind_addr = "127.0.0.1"
transport.tcp_mux = false
log.level = "debug"
"#
    );

    let config_path = project_root().join("frps_test.toml");
    tokio::fs::write(&config_path, &config).await?;

    let child = Command::new(bin_path("frps"))
        .args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(FRPS_PORT).await;

    Ok(child)
}

async fn start_frpc() -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {FRPS_PORT}
transport.tcp_mux = false
log.level = "debug"

[[proxies]]
name = "test-tcp"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {ECHO_PORT}
remote_port = {PROXY_PORT}
"#
    );

    let config_path = project_root().join("frpc_test.toml");
    tokio::fs::write(&config_path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    tokio::time::sleep(Duration::from_millis(500)).await;

    Ok(child)
}

async fn start_echo_server() -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let addr: SocketAddr = format!("127.0.0.1:{}", ECHO_PORT).parse()?;

    let handle = tokio::spawn(async move {
        let listener = TcpListener::bind(addr).await.unwrap();
        tracing::info!(echo_server = %addr, "echo server started");

        if let Ok((mut stream, _)) = listener.accept().await {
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
        }
    });

    tokio::time::sleep(Duration::from_millis(100)).await;

    Ok(handle)
}

async fn cleanup_config_files() {
    let _ = tokio::fs::remove_file(project_root().join("frps_test.toml")).await;
    let _ = tokio::fs::remove_file(project_root().join("frpc_test.toml")).await;
}

#[tokio::test]
#[ignore]
async fn test_tcp_proxy_e2e() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Starting E2E TCP proxy test");

    tracing::info!("Starting frps server on port {}", FRPS_PORT);
    let mut frps = start_frps().await.expect("failed to start frps");
    tracing::info!("frps started");

    tracing::info!("Starting echo server on port {}", ECHO_PORT);
    let echo_handle = start_echo_server().await.expect("failed to start echo server");
    tracing::info!("echo server started");

    tracing::info!("Starting frpc client");
    let mut frpc = start_frpc().await.expect("failed to start frpc");
    tracing::info!("frpc started");

    tracing::info!("Waiting for proxy to be ready");
    wait_for_port(PROXY_PORT).await;

    let proxy_addr = format!("127.0.0.1:{}", PROXY_PORT);
    tracing::info!(proxy_addr = %proxy_addr, "connecting to proxy");

    let result = timeout(
        Duration::from_secs(5),
        TcpStream::connect(&proxy_addr),
    )
    .await;

    let mut stream = match result {
        Ok(Ok(stream)) => {
            tracing::info!("connected to proxy");
            stream
        }
        Ok(Err(e)) => {
            tracing::error!(error = %e, "failed to connect to proxy");
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            cleanup_config_files().await;
            panic!("failed to connect to proxy: {}", e);
        }
        Err(_) => {
            tracing::error!("connection timeout");
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            cleanup_config_files().await;
            panic!("connection timeout");
        }
    };

    let test_data = "Hello from E2E test\r\n";
    tracing::info!(data = %test_data.trim(), "sending data");

    stream
        .write_all(test_data.as_bytes())
        .await
        .expect("failed to send data");

    let mut buf = vec![0u8; 4096];
    let result = timeout(Duration::from_secs(5), stream.read(&mut buf)).await;

    match result {
        Ok(Ok(n)) if n > 0 => {
            let response_str = String::from_utf8_lossy(&buf[..n]);
            tracing::info!(response = %response_str.trim(), "received response");

            assert_eq!(
                response_str.trim(),
                test_data.trim(),
                "response mismatch: expected '{}', got '{}'",
                test_data.trim(),
                response_str.trim()
            );
            tracing::info!("E2E test passed!");
        }
        Ok(Ok(_)) => {
            tracing::error!("received 0 bytes");
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            cleanup_config_files().await;
            panic!("received 0 bytes from proxy");
        }
        Ok(Err(e)) => {
            tracing::error!(error = %e, "failed to read response");
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            cleanup_config_files().await;
            panic!("failed to read response: {}", e);
        }
        Err(_) => {
            tracing::error!("response timeout");
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            cleanup_config_files().await;
            panic!("response timeout");
        }
    }

    tracing::info!("cleaning up processes");
    drop(stream);
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files().await;

    tracing::info!("E2E TCP proxy test completed successfully");
}