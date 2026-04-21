//! Go Compatibility Test Framework
//!
//! Verifies compatibility between Rust and Go frp implementations.
//! Run with: `cargo test --test go_compat -- --ignored`

use std::path::PathBuf;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::time::timeout;

const TEST_AUTH_TOKEN: &str = "test_token_12345";

/// Per-test port assignments to avoid conflicts when tests run in parallel.
struct TestPorts {
    frps_port: u16,
    proxy_port: u16,
    echo_port: u16,
}

// Each test gets a unique port range to avoid conflicts.
const PORTS_RUST_SERVER_GO_CLIENT_TCP: TestPorts = TestPorts {
    frps_port: 17000,
    proxy_port: 17001,
    echo_port: 18080,
};

const PORTS_RUST_SERVER_GO_CLIENT_AUTH: TestPorts = TestPorts {
    frps_port: 17100,
    proxy_port: 17101,
    echo_port: 18180,
};

const PORTS_GO_SERVER_RUST_CLIENT_TCP: TestPorts = TestPorts {
    frps_port: 17200,
    proxy_port: 17201,
    echo_port: 18280,
};

const PORTS_GO_SERVER_RUST_CLIENT_AUTH: TestPorts = TestPorts {
    frps_port: 17300,
    proxy_port: 17301,
    echo_port: 18380,
};

const PORTS_PROTOCOL_COMPAT: TestPorts = TestPorts {
    frps_port: 17400,
    proxy_port: 17401,
    echo_port: 18480,
};

const PORTS_DATA_INTEGRITY: TestPorts = TestPorts {
    frps_port: 17500,
    proxy_port: 17501,
    echo_port: 18580,
};

fn project_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

/// Strip HTTP/SOCKS proxy env vars so Go frpc/frps directly talk to 127.0.0.1.
///
/// Some sandboxes (including Cursor's) set `HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY`,
/// which Go's frp will honor when dialing the server, breaking loopback tests.
fn clear_proxy_env(cmd: &mut Command) {
    for key in [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
        "SOCKS_PROXY",
        "SOCKS5_PROXY",
        "socks_proxy",
        "socks5_proxy",
    ] {
        cmd.env_remove(key);
    }
}

fn rust_bin_path(name: &str) -> PathBuf {
    ensure_rust_binaries_built();
    // Honor CARGO_TARGET_DIR if set (sandboxed builds may redirect the target dir).
    if let Ok(target_dir) = std::env::var("CARGO_TARGET_DIR") {
        let candidate = PathBuf::from(target_dir).join("debug").join(name);
        if candidate.exists() {
            return candidate;
        }
    }
    project_root()
        .join("target")
        .join("debug")
        .join(name)
}

/// Build the `frps`/`frpc` binaries the tests rely on.
///
/// `cargo test --test go_compat` by itself does NOT rebuild these bin targets;
/// it only recompiles the test binary. If the sources for frp-server or
/// frp-client were changed after the last `cargo build`, the tests would pick
/// up stale binaries and silently exercise outdated protocol behavior, which
/// is extremely confusing to debug (it looks like intermittent interop bugs).
/// To avoid that, run a single synchronous `cargo build` the first time any
/// test needs a Rust binary and cache the outcome for the rest of the run.
fn ensure_rust_binaries_built() {
    use std::sync::Once;
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        tracing::info!("building rust frps/frpc binaries before go_compat tests");
        let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
        let status = std::process::Command::new(cargo)
            .args(["build", "--bin", "frps", "--bin", "frpc"])
            .current_dir(project_root())
            .status();
        match status {
            Ok(s) if s.success() => {}
            Ok(s) => panic!("cargo build frps/frpc failed with status {s}"),
            Err(e) => panic!("failed to invoke cargo build: {e}"),
        }
    });
}

fn go_bin_path(name: &str) -> PathBuf {
    let locations = [
        project_root().join("bin").join(name),
        project_root()
            .join("..")
            .join("frp-go")
            .join("bin")
            .join(name),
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

fn generate_rust_server_config(ports: &TestPorts, auth_token: Option<&str>) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps_port}
proxy_bind_addr = "127.0.0.1"
transport.tcp_mux = false
{token_line}
log.level = "info"
"#,
        frps_port = ports.frps_port,
    )
}

fn generate_rust_client_config(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo_port}
remote_port = {proxy_port}
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
        proxy_port = ports.proxy_port,
    )
}

fn generate_go_server_config(ports: &TestPorts, auth_token: Option<&str>) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
bindAddr = "127.0.0.1"
bindPort = {frps_port}
proxyBindAddr = "127.0.0.1"
transport.tcpMux = false
{token_line}
log.level = "info"
"#,
        frps_port = ports.frps_port,
    )
}

fn generate_go_client_config(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> String {
    let token_line = auth_token
        .map(|t| format!("auth.token = \"{}\"\n", t))
        .unwrap_or_default();

    format!(
        r#"
serverAddr = "127.0.0.1"
serverPort = {server_port}
transport.tcpMux = false
transport.tls.enable = false
{token_line}
log.level = "info"

[[proxies]]
name = "{proxy_name}"
type = "tcp"
localIP = "127.0.0.1"
localPort = {echo_port}
remotePort = {proxy_port}
"#,
        server_port = ports.frps_port,
        echo_port = ports.echo_port,
        proxy_port = ports.proxy_port,
    )
}

fn config_file_tag(ports: &TestPorts) -> String {
    format!("p{}", ports.frps_port)
}

async fn start_rust_server(ports: &TestPorts, auth_token: Option<&str>) -> anyhow::Result<Child> {
    let config = generate_rust_server_config(ports, auth_token);
    let tag = config_file_tag(ports);
    let config_path = project_root().join(format!("go_compat_frps_rust_{tag}.toml"));
    tokio::fs::write(&config_path, &config).await?;

    let mut cmd = Command::new(rust_bin_path("frps"));
    cmd.args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true)
        .env("RUST_LOG", "info");
    clear_proxy_env(&mut cmd);
    let child = cmd.spawn()?;

    tokio::time::sleep(Duration::from_millis(1500)).await;
    Ok(child)
}

async fn start_rust_client(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_rust_client_config(ports, proxy_name, auth_token);
    let tag = config_file_tag(ports);
    let config_path = project_root().join(format!("go_compat_frpc_rust_{tag}.toml"));
    tokio::fs::write(&config_path, &config).await?;

    let mut cmd = Command::new(rust_bin_path("frpc"));
    cmd.args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true)
        .env("RUST_LOG", "info");
    clear_proxy_env(&mut cmd);
    let child = cmd.spawn()?;

    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

async fn start_go_server(ports: &TestPorts, auth_token: Option<&str>) -> anyhow::Result<Child> {
    let config = generate_go_server_config(ports, auth_token);
    let tag = config_file_tag(ports);
    let config_path = project_root().join(format!("go_compat_frps_go_{tag}.toml"));
    tokio::fs::write(&config_path, &config).await?;

    let mut cmd = Command::new(go_bin_path("frps"));
    cmd.args(["-c", config_path.to_str().unwrap()]).kill_on_drop(true);
    clear_proxy_env(&mut cmd);
    let child = cmd.spawn()?;

    tokio::time::sleep(Duration::from_millis(1500)).await;
    Ok(child)
}

async fn start_go_client(
    ports: &TestPorts,
    proxy_name: &str,
    auth_token: Option<&str>,
) -> anyhow::Result<Child> {
    let config = generate_go_client_config(ports, proxy_name, auth_token);
    let tag = config_file_tag(ports);
    let config_path = project_root().join(format!("go_compat_frpc_go_{tag}.toml"));
    tokio::fs::write(&config_path, &config).await?;

    let mut cmd = Command::new(go_bin_path("frpc"));
    cmd.args(["-c", config_path.to_str().unwrap()]).kill_on_drop(true);
    clear_proxy_env(&mut cmd);
    let child = cmd.spawn()?;

    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

async fn start_echo_server(echo_port: u16) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let addr: std::net::SocketAddr = format!("127.0.0.1:{echo_port}").parse()?;

    let handle = tokio::spawn(async move {
        let listener = TcpListener::bind(addr).await.unwrap();
        tracing::info!(echo_server = %addr, "echo server started");

        loop {
            if let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let (reader, mut writer) = stream.split();
                    let mut reader = BufReader::new(reader);

                    loop {
                        let mut buf = vec![0u8; 4096];
                        match reader.read(&mut buf).await {
                            Ok(0) => break,
                            Ok(n) => {
                                if writer.write_all(&buf[..n]).await.is_err() {
                                    break;
                                }
                                if writer.flush().await.is_err() {
                                    break;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                });
            }
        }
    });

    tokio::time::sleep(Duration::from_millis(100)).await;
    Ok(handle)
}

async fn cleanup_config_files(ports: &TestPorts) {
    let tag = config_file_tag(ports);
    let root = project_root();
    let _ = tokio::fs::remove_file(root.join(format!("go_compat_frps_rust_{tag}.toml"))).await;
    let _ = tokio::fs::remove_file(root.join(format!("go_compat_frpc_rust_{tag}.toml"))).await;
    let _ = tokio::fs::remove_file(root.join(format!("go_compat_frps_go_{tag}.toml"))).await;
    let _ = tokio::fs::remove_file(root.join(format!("go_compat_frpc_go_{tag}.toml"))).await;
}

async fn test_proxy_data(proxy_port: u16) -> anyhow::Result<()> {
    let proxy_addr = format!("127.0.0.1:{proxy_port}");
    let mut stream = TcpStream::connect(&proxy_addr).await?;

    let test_data = "Go compat test data\r\n";
    stream.write_all(test_data.as_bytes()).await?;

    let mut response = vec![0u8; 1024];
    let result = timeout(Duration::from_secs(5), stream.read(&mut response)).await?;

    let n = result?;
    let response_str = String::from_utf8_lossy(&response[..n]);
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

    let ports = PORTS_RUST_SERVER_GO_CLIENT_TCP;
    tracing::info!("Starting Rust server with Go client TCP test");

    let mut frps = start_rust_server(&ports, None)
        .await
        .expect("failed to start Rust frps");
    tracing::info!("Rust server started");

    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    tracing::info!("Echo server started");

    let mut frpc = start_go_client(&ports, "test-tcp", None)
        .await
        .expect("failed to start Go frpc");
    tracing::info!("Go client started");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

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

    let ports = PORTS_RUST_SERVER_GO_CLIENT_AUTH;
    tracing::info!("Starting Rust server with Go client auth test");

    let mut frps = start_rust_server(&ports, Some(TEST_AUTH_TOKEN))
        .await
        .expect("failed to start Rust frps");
    tracing::info!("Rust server with auth started");

    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    tracing::info!("Echo server started");

    let mut frpc = start_go_client(&ports, "test-auth", Some(TEST_AUTH_TOKEN))
        .await
        .expect("failed to start Go frpc");
    tracing::info!("Go client with auth started");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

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

    let ports = PORTS_GO_SERVER_RUST_CLIENT_TCP;
    tracing::info!("Starting Go server with Rust client TCP test");

    let mut frps = start_go_server(&ports, None)
        .await
        .expect("failed to start Go frps");
    tracing::info!("Go server started");

    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    tracing::info!("Echo server started");

    let mut frpc = start_rust_client(&ports, "test-tcp", None)
        .await
        .expect("failed to start Rust frpc");
    tracing::info!("Rust client started");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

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

    let ports = PORTS_GO_SERVER_RUST_CLIENT_AUTH;
    tracing::info!("Starting Go server with Rust client auth test");

    let mut frps = start_go_server(&ports, Some(TEST_AUTH_TOKEN))
        .await
        .expect("failed to start Go frps");
    tracing::info!("Go server with auth started");

    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    tracing::info!("Echo server started");

    let mut frpc = start_rust_client(&ports, "test-auth", Some(TEST_AUTH_TOKEN))
        .await
        .expect("failed to start Rust frpc");
    tracing::info!("Rust client with auth started");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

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

    let ports = PORTS_PROTOCOL_COMPAT;
    tracing::info!("Starting protocol message compatibility test");

    tracing::info!("Testing Go server understanding Rust client");

    let mut frps = start_go_server(&ports, None)
        .await
        .expect("failed to start Go frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_rust_client(&ports, "test-proto", None)
        .await
        .expect("failed to start Rust frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;
    test_proxy_data(ports.proxy_port)
        .await
        .expect("protocol test 1 failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();

    tracing::info!("Testing Rust server understanding Go client");

    let mut frps = start_rust_server(&ports, None)
        .await
        .expect("failed to start Rust frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_go_client(&ports, "test-proto", None)
        .await
        .expect("failed to start Go frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;
    test_proxy_data(ports.proxy_port)
        .await
        .expect("protocol test 2 failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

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

    let ports = PORTS_DATA_INTEGRITY;
    tracing::info!("Starting data integrity test");

    let mut frps = start_rust_server(&ports, None)
        .await
        .expect("failed to start Rust frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_go_client(&ports, "test-integrity", None)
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
        let proxy_addr = format!("127.0.0.1:{}", ports.proxy_port);
        let mut stream = TcpStream::connect(&proxy_addr).await?;

        stream.write_all(test_data.as_bytes()).await?;

        let mut response = vec![0u8; 4096];
        let result = timeout(Duration::from_secs(5), stream.read(&mut response)).await?;

        let n = result?;
        let response_str = String::from_utf8_lossy(&response[..n]);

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
    cleanup_config_files(&ports).await;

    tracing::info!("Data integrity test passed");

    Ok(())
}
