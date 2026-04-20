use std::path::PathBuf;
use std::time::Duration;

use tokio::process::{Child, Command};
use tokio::time::timeout;

const FRPS_PORT: u16 = 17300;
const ADMIN_PORT: u16 = 17400;
const FRPC_ADMIN_PORT: u16 = 17401;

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
        if tokio::net::TcpStream::connect(format!("127.0.0.1:{port}")).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("port {port} not ready after 5s");
}

async fn start_frps_with_admin() -> anyhow::Result<Child> {
    let config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {FRPS_PORT}
web_server.addr = "127.0.0.1"
web_server.port = {ADMIN_PORT}
log.level = "debug"
"#
    );

    let config_path = project_root().join("frps_store_test.toml");
    tokio::fs::write(&config_path, &config).await?;

    let child = Command::new(bin_path("frps"))
        .args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    Ok(child)
}

async fn start_frpc_with_store() -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {FRPS_PORT}
web_server.addr = "127.0.0.1"
web_server.port = {FRPC_ADMIN_PORT}
store.path = "./frpc_store.json"
log.level = "debug"
"#
    );

    let config_path = project_root().join("frpc_store_test.toml");
    tokio::fs::write(&config_path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

async fn cleanup() {
    let _ = tokio::fs::remove_file(project_root().join("frps_store_test.toml")).await;
    let _ = tokio::fs::remove_file(project_root().join("frpc_store_test.toml")).await;
    let _ = tokio::fs::remove_file(project_root().join("frpc_store.json")).await;
}

#[tokio::test]
#[ignore]
async fn test_frps_admin_api_list_proxies() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Testing FRPS admin API - list proxies");

    let mut frps = start_frps_with_admin().await.expect("failed to start frps");
    wait_for_port(FRPS_PORT).await;

    let api_url = format!("http://127.0.0.1:{}/api/proxies", ADMIN_PORT);
    tracing::info!(url = %api_url, "fetching proxies list");

    let result = timeout(
        Duration::from_secs(5),
        reqwest::get(&api_url),
    )
    .await;

    match result {
        Ok(Ok(resp)) => {
            tracing::info!(status = %resp.status(), "admin API response");
            if let Ok(body) = resp.text().await {
                tracing::debug!(body = %body, "response body");
            }
        }
        Ok(Err(e)) => {
            panic!("admin API request failed: {e}");
        }
        Err(_) => {
            panic!("admin API request timeout");
        }
    }

    frps.kill().await.ok();
    cleanup().await;
}

#[tokio::test]
#[ignore]
async fn test_frps_admin_api_reload() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Testing FRPS admin API - reload config");

    let mut frps = start_frps_with_admin().await.expect("failed to start frps");
    wait_for_port(FRPS_PORT).await;

    let api_url = format!("http://127.0.0.1:{}/api/reload", ADMIN_PORT);
    let client = reqwest::Client::new();

    let result = timeout(
        Duration::from_secs(5),
        client.post(&api_url).send(),
    )
    .await;

    match result {
        Ok(Ok(resp)) => {
            tracing::info!(status = %resp.status(), "reload API response");
        }
        Ok(Err(e)) => {
            panic!("reload API request failed: {e}");
        }
        Err(_) => {
            panic!("reload API request timeout");
        }
    }

    frps.kill().await.ok();
    cleanup().await;
}

#[tokio::test]
#[ignore]
async fn test_frpc_store_api() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Testing FRPC Store API - dynamic proxy management");

    let mut frpc = start_frpc_with_store().await.expect("failed to start frpc");
    wait_for_port(FRPC_ADMIN_PORT).await;

    let api_url = format!("http://127.0.0.1:{FRPC_ADMIN_PORT}/api/proxies");
    tracing::info!(url = %api_url, "fetching FRPC proxies list");

    let result = timeout(
        Duration::from_secs(5),
        reqwest::get(&api_url),
    )
    .await;

    match result {
        Ok(Ok(resp)) => {
            tracing::info!(status = %resp.status(), "store API response");
            if let Ok(body) = resp.text().await {
                tracing::debug!(body = %body, "response body");
            }
        }
        Ok(Err(e)) => {
            panic!("store API request failed: {e}");
        }
        Err(_) => {
            panic!("store API request timeout");
        }
    }

    frpc.kill().await.ok();
    cleanup().await;
}

#[tokio::test]
#[ignore]
async fn test_frpc_store_reload() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Testing FRPC Store - reload configuration");

    let mut frpc = start_frpc_with_store().await.expect("failed to start frpc");
    wait_for_port(FRPC_ADMIN_PORT).await;

    let reload_url = format!("http://127.0.0.1:{FRPC_ADMIN_PORT}/api/reload");
    let client = reqwest::Client::new();

    let result = timeout(
        Duration::from_secs(5),
        client.post(&reload_url).send(),
    )
    .await;

    match result {
        Ok(Ok(resp)) => {
            tracing::info!(status = %resp.status(), "reload response");
        }
        Ok(Err(e)) => {
            panic!("reload request failed: {e}");
        }
        Err(_) => {
            panic!("reload request timeout");
        }
    }

    frpc.kill().await.ok();
    cleanup().await;
}

#[tokio::test]
#[ignore]
async fn test_frpc_store_persistence() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Testing FRPC Store - persistence across restarts");

    let mut frpc = start_frpc_with_store().await.expect("failed to start frpc");
    wait_for_port(FRPC_ADMIN_PORT).await;

    let store_file = project_root().join("frpc_store.json");

    if store_file.exists() {
        if let Ok(content) = tokio::fs::read_to_string(&store_file).await {
            tracing::info!(content_len = content.len(), "store file exists and has content");
        }
    } else {
        tracing::warn!("store file not created");
    }

    frpc.kill().await.ok();

    let mut frpc2 = start_frpc_with_store().await.expect("failed to restart frpc");
    wait_for_port(FRPC_ADMIN_PORT).await;

    tracing::info!("FRPC restarted, checking if proxies restored");

    let api_url = format!("http://127.0.0.1:{FRPC_ADMIN_PORT}/api/proxies");
    let result = timeout(Duration::from_secs(5), reqwest::get(&api_url)).await;

    match result {
        Ok(Ok(resp)) => {
            tracing::info!(status = %resp.status(), "proxies API response after restart");
        }
        Ok(Err(e)) => {
            panic!("proxies API request failed after restart: {e}");
        }
        Err(_) => {
            panic!("proxies API request timeout after restart");
        }
    }

    frpc2.kill().await.ok();
    cleanup().await;
}
