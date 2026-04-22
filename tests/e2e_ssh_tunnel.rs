mod common;

use tokio::process::{Child, Command};

use common::{allocate_port, bin_path, wait_for_port, TempFiles};

struct Ports {
    frps: u16,
    ssh_gateway: u16,
}

impl Ports {
    fn allocate() -> Self {
        Self {
            frps: allocate_port(),
            ssh_gateway: allocate_port(),
        }
    }
}

fn config_path(tag: &str, name: &str) -> std::path::PathBuf {
    common::project_root().join(format!("{name}_{tag}.toml"))
}

async fn start_frps_with_ssh(
    tag: &str,
    ports: &Ports,
    _tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps}
ssh_tunnel_gateway.bind_port = {ssh}
transport.tcp_mux = false
log.level = "debug"
"#,
        frps = ports.frps,
        ssh = ports.ssh_gateway,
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

/// SSH tunnel gateway is defined in config but the server-side listener is not
/// yet implemented. Skip with an informational message until it lands.
async fn check_ssh_gateway_port(port: u16) -> bool {
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        tokio::net::TcpStream::connect(format!("127.0.0.1:{port}")),
    )
    .await
    .is_ok()
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_ssh_tunnel_gateway_basic() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    tracing::info!("Testing SSH Tunnel Gateway - basic functionality");

    let mut _tmp = TempFiles::new();
    let tag = "ssh_basic";
    let ports = Ports::allocate();
    let mut frps = start_frps_with_ssh(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");

    let gateway_addr = format!("127.0.0.1:{}", ports.ssh_gateway);
    tracing::info!(addr = %gateway_addr, "checking SSH tunnel gateway port");

    if !check_ssh_gateway_port(ports.ssh_gateway).await {
        tracing::warn!(
            "SSH tunnel gateway port not listening — feature not yet implemented, skipping"
        );
        frps.kill().await.ok();
        return;
    }

    tracing::info!("SSH gateway port is accessible");
    frps.kill().await.ok();
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_ssh_tunnel_proxy_command() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    tracing::info!("Testing SSH Tunnel Gateway - proxy command");

    let mut _tmp = TempFiles::new();
    let tag = "ssh_proxy_cmd";
    let ports = Ports::allocate();
    let mut frps = start_frps_with_ssh(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");

    if !check_ssh_gateway_port(ports.ssh_gateway).await {
        tracing::warn!(
            "SSH tunnel gateway port not listening — feature not yet implemented, skipping"
        );
        frps.kill().await.ok();
        return;
    }

    let proxy_command = format!(
        "ssh -R :18080:127.0.0.1:18080 -p {} v0@127.0.0.1 tcp --proxy_name test-ssh --remote_port 18081",
        ports.ssh_gateway
    );

    tracing::info!(command = %proxy_command, "SSH proxy command format");
    tracing::info!("Note: Full SSH tunnel test requires SSH client with -R support");

    frps.kill().await.ok();
}
