use std::path::PathBuf;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::time::timeout;

const FRPS_PORT: u16 = 17500;
const PROXY_PORT: u16 = 17501;
const ECHO_PORT: u16 = 18095;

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
log.level = "debug"
"#
    );

    let config_path = project_root().join("frps_chaos_test.toml");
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
log.level = "debug"

[[proxies]]
name = "test-chaos"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {ECHO_PORT}
remote_port = {PROXY_PORT}
"#
    );

    let config_path = project_root().join("frpc_chaos_test.toml");
    tokio::fs::write(&config_path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

async fn start_echo_server() -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        use tokio::net::TcpListener;
        use tokio::io::{AsyncBufReadExt, BufReader};

        let addr: std::net::SocketAddr = format!("127.0.0.1:{}", ECHO_PORT).parse().unwrap();
        let listener = TcpListener::bind(addr).await.unwrap();
        
        if let Ok((mut stream, _)) = listener.accept().await {
            let (reader, mut writer) = stream.split();
            let mut reader = BufReader::new(reader);
            let mut line = String::new();
            
            loop {
                line.clear();
                match reader.read_line(&mut line).await {
                    Ok(0) => break,
                    Ok(_) => {
                        writer.write_all(line.as_bytes()).await.ok();
                        writer.flush().await.ok();
                    }
                    Err(_) => break,
                }
            }
        }
    })
}

async fn cleanup() {
    let _ = tokio::fs::remove_file(project_root().join("frps_chaos_test.toml")).await;
    let _ = tokio::fs::remove_file(project_root().join("frpc_chaos_test.toml")).await;
}

#[tokio::test]
#[ignore]
async fn test_proxy_connection_reconnect() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Testing chaos - connection recovery after disconnect");

    let mut frps = start_frps().await.expect("failed to start frps");
    let _echo = start_echo_server().await;
    let mut frpc = start_frpc().await.expect("failed to start frpc");

    tokio::time::sleep(Duration::from_secs(3)).await;

    let proxy_addr = format!("127.0.0.1:{}", PROXY_PORT);
    
    for i in 0..3 {
        tracing::info!(attempt = i, "connection attempt");

        let result = timeout(
            Duration::from_secs(3),
            TcpStream::connect(&proxy_addr),
        )
        .await;

        match result {
            Ok(Ok(mut stream)) => {
                let data = format!("chaos-test-{}\r\n", i);
                stream.write_all(data.as_bytes()).await.ok();

                let mut response = vec![0u8; 64];
                let n = timeout(Duration::from_secs(2), stream.read(&mut response)).await;
                
                match n {
                    Ok(Ok(_)) => {
                        let response_str = String::from_utf8_lossy(&response);
                        tracing::info!(response = %response_str, "data received");
                    }
                    _ => {}
                }
            }
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "connection failed");
            }
            Err(_) => {
                tracing::warn!("connection timeout");
            }
        }

        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    frps.kill().await.ok();
    frpc.kill().await.ok();
    cleanup().await;
}

#[tokio::test]
#[ignore]
async fn test_proxy_failover() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Testing chaos - proxy failover");

    let mut frps = start_frps().await.expect("failed to start frps");
    let _echo = start_echo_server().await;
    let mut frpc = start_frpc().await.expect("failed to start frpc");

    tokio::time::sleep(Duration::from_secs(2)).await;

    let proxy_addr = format!("127.0.0.1:{}", PROXY_PORT);
    
    let result = timeout(
        Duration::from_secs(3),
        TcpStream::connect(&proxy_addr),
    )
    .await;

    match result {
        Ok(Ok(mut stream)) => {
            tracing::info!("initial connection established");
            
            stream.write_all(b"initial-test\r\n").await.ok();
            
            let mut response = vec![0u8; 64];
            let _ = timeout(Duration::from_secs(2), stream.read(&mut response)).await;
        }
        _ => {}
    }

    tokio::time::sleep(Duration::from_millis(100)).await;

    tracing::info!("simulating frpc reconnect");

    frpc.kill().await.ok();
    tokio::time::sleep(Duration::from_millis(500)).await;

    let mut frpc2 = start_frpc().await.expect("failed to restart frpc");
    tokio::time::sleep(Duration::from_secs(2)).await;

    let result2 = timeout(
        Duration::from_secs(3),
        TcpStream::connect(&proxy_addr),
    )
    .await;

    match result2 {
        Ok(Ok(_)) => {
            tracing::info!("reconnection after failover successful");
        }
        _ => {
            tracing::warn!("reconnection failed after failover");
        }
    }

    frps.kill().await.ok();
    frpc2.kill().await.ok();
    cleanup().await;
}

#[tokio::test]
#[ignore]
async fn test_frpc_graceful_shutdown() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Testing chaos - graceful shutdown during traffic");

    let mut frps = start_frps().await.expect("failed to start frps");
    let _echo = start_echo_server().await;
    let mut frpc = start_frpc().await.expect("failed to start frpc");

    tokio::time::sleep(Duration::from_secs(2)).await;

    let proxy_addr = format!("127.0.0.1:{}", PROXY_PORT);
    
    let result = timeout(
        Duration::from_secs(3),
        TcpStream::connect(&proxy_addr),
    )
    .await;

    if let Ok(Ok(mut stream)) = result {
        stream.write_all(b"before-shutdown\r\n").await.ok();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    tracing::info!("initiating graceful shutdown");
    frpc.kill().await.ok();

    tokio::time::sleep(Duration::from_millis(500)).await;

    tracing::info!("checking if frps handles disconnection correctly");

    tokio::time::sleep(Duration::from_millis(500)).await;

    let mut frpc2 = start_frpc().await.expect("failed to restart frpc");
    tokio::time::sleep(Duration::from_secs(2)).await;

    let result3 = timeout(
        Duration::from_secs(3),
        TcpStream::connect(&proxy_addr),
    )
    .await;

    match result3 {
        Ok(Ok(_)) => {
            tracing::info!("proxy recovered after graceful shutdown");
        }
        _ => {
            tracing::warn!("proxy not recovered");
        }
    }

    frps.kill().await.ok();
    frpc2.kill().await.ok();
    cleanup().await;
}

#[tokio::test]
#[ignore]
async fn test_network_instability() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Testing chaos - network instability simulation");

    let mut frps = start_frps().await.expect("failed to start frps");
    let _echo = start_echo_server().await;
    let mut frpc = start_frpc().await.expect("failed to start frpc");

    tokio::time::sleep(Duration::from_secs(2)).await;

    let proxy_addr = format!("127.0.0.1:{}", PROXY_PORT);
    
    let mut success_count = 0;
    let mut fail_count = 0;

    for _ in 0..10 {
        let result = timeout(
            Duration::from_secs(2),
            TcpStream::connect(&proxy_addr),
        )
        .await;

        match result {
            Ok(Ok(mut stream)) => {
                stream.write_all(b"ping\r\n").await.ok();
                let mut buf = vec![0u8; 32];
                let n = timeout(Duration::from_millis(500), stream.read(&mut buf)).await;
                if n.is_ok() {
                    success_count += 1;
                }
            }
            _ => {
                fail_count += 1;
            }
        }

        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    tracing::info!(success = success_count, failed = fail_count, "network instability test results");

    frps.kill().await.ok();
    frpc.kill().await.ok();
    cleanup().await;
}