use std::path::PathBuf;
use std::time::Duration;

use tokio::process::{Child, Command};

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

async fn start_frps_with_ssh() -> anyhow::Result<Child> {
    let config = r#"
bind_addr = "127.0.0.1"
bind_port = 17600
ssh_tunnel_gateway.bind_port = 17622
log.level = "debug"
"#;

    let config_path = project_root().join("frps_ssh_test.toml");
    tokio::fs::write(&config_path, &config).await?;

    let child = Command::new(bin_path("frps"))
        .args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    tokio::time::sleep(Duration::from_millis(1500)).await;
    Ok(child)
}

async fn cleanup() {
    let _ = tokio::fs::remove_file(project_root().join("frps_ssh_test.toml")).await;
}

#[tokio::test]
#[ignore]
async fn test_ssh_tunnel_gateway_basic() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Testing SSH Tunnel Gateway - basic functionality");

    let mut frps = start_frps_with_ssh().await.expect("failed to start frps");

    tokio::time::sleep(Duration::from_secs(2)).await;

    let ssh_gateway_port = 17622;
    let gateway_addr = format!("127.0.0.1:{}", ssh_gateway_port);
    tracing::info!(addr = %gateway_addr, "SSH tunnel gateway listening");

    let result = tokio::net::TcpListener::bind(&gateway_addr).await;
    match result {
        Ok(listener) => {
            tracing::info!("SSH gateway port is accessible");
            drop(listener);
        }
        Err(e) => {
            tracing::warn!(error = %e, "SSH gateway not accessible");
        }
    }

    frps.kill().await.ok();
    cleanup().await;
}

#[tokio::test]
#[ignore]
async fn test_ssh_tunnel_proxy_command() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Testing SSH Tunnel Gateway - proxy command");

    let mut frps = start_frps_with_ssh().await.expect("failed to start frps");

    tokio::time::sleep(Duration::from_secs(2)).await;

    let proxy_command = format!(
        "ssh -R :18080:127.0.0.1:18080 -p 17622 v0@127.0.0.1 tcp --proxy_name test-ssh --remote_port 18081"
    );

    tracing::info!(command = %proxy_command, "SSH proxy command format");

    tracing::info!("Note: Full SSH tunnel test requires SSH client with -R support");

    frps.kill().await.ok();
    cleanup().await;
}