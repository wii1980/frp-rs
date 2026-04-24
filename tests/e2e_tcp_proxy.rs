mod common;

use tokio::process::{Child, Command};

use common::{
    allocate_port, bin_path, send_and_receive_with_retry, start_echo_server, wait_for_port,
    wait_for_proxy_ready, TempFiles,
};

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

fn config_path(tag: &str, name: &str) -> std::path::PathBuf {
    common::project_root().join(format!("{name}_{tag}.toml"))
}

async fn start_frps(tag: &str, ports: &Ports, _tmp: &mut TempFiles) -> anyhow::Result<Child> {
    let config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps}
proxy_bind_addr = "127.0.0.1"
transport.tcp_mux = false
log.level = "debug"
"#,
        frps = ports.frps,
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

async fn start_frpc(tag: &str, ports: &Ports, _tmp: &mut TempFiles) -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "test-tcp"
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
    _tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(ports.proxy).await;
    wait_for_proxy_ready(ports.proxy, "PROBE\r\n", 10).await;
    Ok(child)
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_tcp_proxy_e2e() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut _tmp = TempFiles::new();
    let tag = "tcp_proxy_e2e";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting E2E TCP proxy test");

    let mut frps = start_frps(tag, &ports, &mut _tmp).await.expect("failed to start frps");
    let echo_handle = start_echo_server(ports.echo).await.expect("failed to start echo server");
    let mut frpc = start_frpc(tag, &ports, &mut _tmp).await.expect("failed to start frpc");

    let test_data = "Hello from E2E test";
    let response = send_and_receive_with_retry(ports.proxy, test_data, 5).await;

    assert_eq!(
        response,
        test_data,
        "response mismatch: expected '{}', got '{}'",
        test_data,
        response,
    );
    tracing::info!("E2E TCP proxy test completed successfully!");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
}
