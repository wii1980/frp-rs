//! Go Compatibility Test Framework
//!
//! Verifies compatibility between Rust and Go frp implementations.
//! Run with: `cargo test --test go_compat -- --ignored`

use std::path::PathBuf;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::time::timeout;

const FRPS_PORT: u16 = 17000;
const PROXY_PORT: u16 = 17001;
const ECHO_PORT: u16 = 18080;
const AUTH_PORT: u16 = 17002;
const TEST_AUTH_TOKEN: &str = "test_token_12345";

fn project_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn rust_bin_path(name: &str) -> PathBuf {
    project_root()
        .join("target")
        .join("debug")
        .join(name)
}

fn go_bin_path(name: &str) -> PathBuf {
    let locations = [
        project_root().join("bin").join(name),
        project_root().join("..").join("frp").join("bin").join(name),
        PathBuf::from("/usr/local/bin").join(name),
        PathBuf::from("/usr/bin").join(name),
    ];

    for path in &locations {
        if path.exists() {
            return path.clone();
        }
    }

    PathBuf::from(name)
}

async fn check_go_binary(name: &str) -> bool {
    let path = go_bin_path(name);
    if path.exists() {
        return true;
    }

    Command::new("which")
        .arg(name)
        .output()
        .await
        .map(|o| o.status.success())
        .unwrap_or(false)
}

fn generate_rust_server_config(auth_token: Option<&str>) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {FRPS_PORT}
proxy_bind_addr = "127.0.0.1"
transport.tcp_mux = false
transport.tcp_mux_pipelining = false
{token_line}
log.level = "info"
"#
    )
}

fn generate_rust_client_config(
    server_addr: &str,
    server_port: u16,
    proxy_name: &str,
    remote_port: u16,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
server_addr = "{server_addr}"
server_port = {server_port}
transport.tcp_mux = false
transport.tcp_mux_pipelining = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {ECHO_PORT}
remote_port = {remote_port}
"#
    )
}

fn generate_go_server_config(auth_token: Option<&str>) -> String {
    let token_line = auth_token
        .map(|t| format!("token = {}\n", t))
        .unwrap_or_default();

    format!(
        r#"
[common]
bind_addr = 127.0.0.1
bind_port = {FRPS_PORT}
proxy_bind_addr = 127.0.0.1
{token_line}
log_level = info
"#
    )
}

fn generate_go_client_config(
    server_addr: &str,
    server_port: u16,
    proxy_name: &str,
    remote_port: u16,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("token = {}\n", t))
        .unwrap_or_default();

    format!(
        r#"
[common]
server_addr = {server_addr}
server_port = {server_port}
{token_line}
log_level = info

[test-{proxy_name}]
type = tcp
local_ip = 127.0.0.1
local_port = {ECHO_PORT}
remote_port = {remote_port}
"#
    )
}

async fn start_rust_server(auth_token: Option<&str>) -> anyhow::Result<Child> {
    let config = generate_rust_server_config(auth_token);
    let config_path = project_root().join("go_compat_frps_rust.toml");
    tokio::fs::write(&config_path, &config).await?;

    let child = Command::new(rust_bin_path("frps"))
        .args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    tokio::time::sleep(Duration::from_millis(1500)).await;
    Ok(child)
}

async fn start_rust_client(
    proxy_name: &str,
    remote_port: u16,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_rust_client_config(
        "127.0.0.1",
        FRPS_PORT,
        proxy_name,
        remote_port,
        auth_token,
    );
    let config_path = project_root().join("go_compat_frpc_rust.toml");
    tokio::fs::write(&config_path, &config).await?;

    let child = Command::new(rust_bin_path("frpc"))
        .args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

async fn start_go_server(auth_token: Option<&str>) -> anyhow::Result<Child> {
    let config = generate_go_server_config(auth_token);
    let config_path = project_root().join("go_compat_frps_go.toml");
    tokio::fs::write(&config_path, &config).await?;

    let child = Command::new(go_bin_path("frps"))
        .args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    tokio::time::sleep(Duration::from_millis(1500)).await;
    Ok(child)
}

async fn start_go_client(
    proxy_name: &str,
    remote_port: u16,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_go_client_config(
        "127.0.0.1",
        FRPS_PORT,
        proxy_name,
        remote_port,
        auth_token,
    );
    let config_path = project_root().join("go_compat_frpc_go.toml");
    tokio::fs::write(&config_path, &config).await?;

    let child = Command::new(go_bin_path("frpc"))
        .args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

async fn start_echo_server() -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let addr: std::net::SocketAddr = format!("127.0.0.1:{}", ECHO_PORT).parse()?;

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
    let _ = tokio::fs::remove_file(project_root().join("go_compat_frps_rust.toml")).await;
    let _ = tokio::fs::remove_file(project_root().join("go_compat_frpc_rust.toml")).await;
    let _ = tokio::fs::remove_file(project_root().join("go_compat_frps_go.toml")).await;
    let _ = tokio::fs::remove_file(project_root().join("go_compat_frpc_go.toml")).await;
}

async fn test_proxy_data(roundtrip: u16) -> anyhow::Result<()> {
    let proxy_addr = format!("127.0.0.1:{}", roundtrip);
    let mut stream = TcpStream::connect(&proxy_addr).await?;

    let test_data = "Go compat test data\r\n";
    stream.write_all(test_data.as_bytes()).await?;

    let mut response = Vec::new();
    let result = timeout(Duration::from_secs(3), stream.read_to_end(&mut response)).await?;

    result?;
    let response_str = String::from_utf8_lossy(&response);
    assert_eq!(
        response_str.trim(),
        test_data.trim(),
        "response mismatch: expected '{}', got '{}'",
        test_data.trim(),
        response_str.trim()
    );

    Ok(())
}

#[tokio::test]
#[ignore]
async fn test_rust_server_go_client_tcp() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    if !check_go_binary("frpc").await {
        tracing::warn!("Go frpc binary not found, skipping test");
        return;
    }

    tracing::info!("Starting Rust server with Go client TCP test");

    let mut frps = start_rust_server(None).await.expect("failed to start Rust frps");
    tracing::info!("Rust server started");

    let echo_handle = start_echo_server().await.expect("failed to start echo server");
    tracing::info!("Echo server started");

    let mut frpc = start_go_client("test-tcp", PROXY_PORT, None)
        .await
        .expect("failed to start Go frpc");
    tracing::info!("Go client started");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(PROXY_PORT).await.expect("proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files().await;

    tracing::info!("Rust server + Go client TCP test passed");
}

#[tokio::test]
#[ignore]
async fn test_rust_server_go_client_auth() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    if !check_go_binary("frpc").await {
        tracing::warn!("Go frpc binary not found, skipping test");
        return;
    }

    tracing::info!("Starting Rust server with Go client auth test");

    let mut frps = start_rust_server(Some(TEST_AUTH_TOKEN))
        .await
        .expect("failed to start Rust frps");
    tracing::info!("Rust server with auth started");

    let echo_handle = start_echo_server().await.expect("failed to start echo server");
    tracing::info!("Echo server started");

    let mut frpc = start_go_client("test-auth", PROXY_PORT + 10, Some(TEST_AUTH_TOKEN))
        .await
        .expect("failed to start Go frpc");
    tracing::info!("Go client with auth started");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(PROXY_PORT + 10)
        .await
        .expect("proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files().await;

    tracing::info!("Rust server + Go client auth test passed");
}

#[tokio::test]
#[ignore]
async fn test_go_server_rust_client_tcp() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    if !check_go_binary("frps").await {
        tracing::warn!("Go frps binary not found, skipping test");
        return;
    }

    tracing::info!("Starting Go server with Rust client TCP test");

    let mut frps = start_go_server(None).await.expect("failed to start Go frps");
    tracing::info!("Go server started");

    let echo_handle = start_echo_server().await.expect("failed to start echo server");
    tracing::info!("Echo server started");

    let mut frpc = start_rust_client("test-tcp", PROXY_PORT, None)
        .await
        .expect("failed to start Rust frpc");
    tracing::info!("Rust client started");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(PROXY_PORT).await.expect("proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files().await;

    tracing::info!("Go server + Rust client TCP test passed");
}

#[tokio::test]
#[ignore]
async fn test_go_server_rust_client_auth() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    if !check_go_binary("frps").await {
        tracing::warn!("Go frps binary not found, skipping test");
        return;
    }

    tracing::info!("Starting Go server with Rust client auth test");

    let mut frps = start_go_server(Some(TEST_AUTH_TOKEN))
        .await
        .expect("failed to start Go frps");
    tracing::info!("Go server with auth started");

    let echo_handle = start_echo_server().await.expect("failed to start echo server");
    tracing::info!("Echo server started");

    let mut frpc = start_rust_client("test-auth", PROXY_PORT + 10, Some(TEST_AUTH_TOKEN))
        .await
        .expect("failed to start Rust frpc");
    tracing::info!("Rust client with auth started");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(PROXY_PORT + 10)
        .await
        .expect("proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files().await;

    tracing::info!("Go server + Rust client auth test passed");
}

#[tokio::test]
#[ignore]
async fn test_protocol_message_compatibility() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let has_go_frps = check_go_binary("frps").await;
    let has_go_frpc = check_go_binary("frpc").await;

    if !has_go_frps || !has_go_frpc {
        tracing::warn!("Go frp binaries not found, skipping protocol test");
        return;
    }

    tracing::info!("Starting protocol message compatibility test");

    tracing::info!("Testing Go server understanding Rust client");

    let mut frps = start_go_server(None).await.expect("failed to start Go frps");
    let echo_handle = start_echo_server().await.expect("failed to start echo server");
    let mut frpc = start_rust_client("test-proto", AUTH_PORT, None)
        .await
        .expect("failed to start Rust frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;
    test_proxy_data(AUTH_PORT).await.expect("protocol test 1 failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();

    tracing::info!("Testing Rust server understanding Go client");

    let mut frps = start_rust_server(None).await.expect("failed to start Rust frps");
    let echo_handle = start_echo_server().await.expect("failed to start echo server");
    let mut frpc = start_go_client("test-proto", AUTH_PORT, None)
        .await
        .expect("failed to start Go frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;
    test_proxy_data(AUTH_PORT).await.expect("protocol test 2 failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files().await;

    tracing::info!("Protocol message compatibility test passed");
}

#[tokio::test]
#[ignore]
async fn test_data_integrity_through_proxy_chain() -> anyhow::Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let has_go = check_go_binary("frps").await && check_go_binary("frpc").await;

    if !has_go {
        tracing::warn!("Go binaries not found, skipping data integrity test");
        return Ok(());
    }

    tracing::info!("Starting data integrity test");

    let mut frps = start_rust_server(None).await.expect("failed to start Rust frps");
    let echo_handle = start_echo_server().await.expect("failed to start echo server");
    let mut frpc = start_go_client("test-integrity", PROXY_PORT, None)
        .await
        .expect("failed to start Go frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;

    let test_cases = [
        "Hello World\r\n",
        "1234567890\r\n",
        "!@#$%^&*()\r\n",
        "Multi\nLine\nData\r\n",
        "Unicode: 中文测试\r\n",
    ];

    for (i, test_data) in test_cases.iter().enumerate() {
        let proxy_addr = format!("127.0.0.1:{}", PROXY_PORT);
        let mut stream = TcpStream::connect(&proxy_addr).await?;

        stream.write_all(test_data.as_bytes()).await?;

        let mut response = Vec::new();
        let result = timeout(Duration::from_secs(3), stream.read_to_end(&mut response)).await?;

        result?;
        let response_str = String::from_utf8_lossy(&response);

        assert_eq!(
            response_str.trim(),
            test_data.trim(),
            "test case {} failed: expected '{}', got '{}'",
            i,
            test_data.trim(),
            response_str.trim()
        );

        tracing::info!(case = i, "test case passed");
    }

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files().await;

    tracing::info!("Data integrity test passed");

    Ok(())
}