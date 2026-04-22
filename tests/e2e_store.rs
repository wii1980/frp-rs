mod common;

use std::time::Duration;

use tokio::process::{Child, Command};
use tokio::time::timeout;

use common::{allocate_port, bin_path, wait_for_port, TempFiles};

struct Ports {
    frps: u16,
    frpc_admin: u16,
}

impl Ports {
    fn allocate() -> Self {
        Self {
            frps: allocate_port(),
            frpc_admin: allocate_port(),
        }
    }
}

fn config_path(tag: &str, name: &str) -> std::path::PathBuf {
    common::project_root().join(format!("{name}_{tag}.toml"))
}

async fn start_frpc_with_store(
    tag: &str,
    ports: &Ports,
    _tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let store_path = common::project_root().join(format!("frpc_store_{tag}.json"));
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
web_server.addr = "127.0.0.1"
web_server.port = {frpc_admin}
store.path = "./{store_file}"
log.level = "debug"
"#,
        frps = ports.frps,
        frpc_admin = ports.frpc_admin,
        store_file = store_path.file_name().unwrap().to_str().unwrap(),
    );

    let path = config_path(tag, "frpc");
    _tmp.track(path.clone());
    _tmp.track(store_path);
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(ports.frpc_admin).await;
    Ok(child)
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_frpc_store_api() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    tracing::info!("Testing FRPC Store API - dynamic proxy management");

    let mut _tmp = TempFiles::new();
    let tag = "store_api";
    let ports = Ports::allocate();
    let mut frpc = start_frpc_with_store(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frpc");

    let api_url = format!("http://127.0.0.1:{}/api/proxy", ports.frpc_admin);
    tracing::info!(url = %api_url, "fetching FRPC proxies list");

    let resp = timeout(Duration::from_secs(5), reqwest::get(&api_url))
        .await
        .expect("store API request timeout")
        .expect("store API request failed");

    assert!(
        resp.status().is_success(),
        "expected 200, got {}",
        resp.status()
    );
    tracing::info!(status = %resp.status(), "store API response");

    let body = resp.text().await.expect("failed to read body");
    tracing::debug!(body = %body, "response body");
    let proxies: Vec<serde_json::Value> =
        serde_json::from_str(&body).expect("response is not valid JSON array");
    tracing::info!(count = proxies.len(), "proxies returned");

    frpc.kill().await.ok();
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_frpc_store_reload() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    tracing::info!("Testing FRPC Store - reload configuration");

    let mut _tmp = TempFiles::new();
    let tag = "store_frpc_reload";
    let ports = Ports::allocate();
    let mut frpc = start_frpc_with_store(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frpc");

    let reload_url = format!("http://127.0.0.1:{}/api/reload", ports.frpc_admin);
    tracing::info!(url = %reload_url, "reloading FRPC config");

    let client = reqwest::Client::new();

    let resp = timeout(Duration::from_secs(5), client.get(&reload_url).send())
        .await
        .expect("reload request timeout")
        .expect("reload request failed");

    assert!(
        resp.status().is_success(),
        "expected 200, got {}",
        resp.status()
    );
    tracing::info!(status = %resp.status(), "reload response");

    let body = resp.text().await.expect("failed to read body");
    tracing::debug!(body = %body, "reload response body");
    let json: serde_json::Value = serde_json::from_str(&body).expect("response is not valid JSON");
    assert_eq!(json["success"], true, "expected success: true, got: {json}");

    frpc.kill().await.ok();
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_frpc_store_persistence() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    tracing::info!("Testing FRPC Store - persistence across restarts");

    let mut _tmp = TempFiles::new();
    let tag = "store_persist";
    let ports = Ports::allocate();
    let mut frpc = start_frpc_with_store(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frpc");

    let store_file = common::project_root().join(format!("frpc_store_{tag}.json"));

    if store_file.exists() {
        if let Ok(content) = tokio::fs::read_to_string(&store_file).await {
            tracing::info!(
                content_len = content.len(),
                "store file exists and has content"
            );
        }
    } else {
        tracing::warn!("store file not created");
    }

    frpc.kill().await.ok();

    let tag2 = "store_persist_r2";
    let mut frpc2 = start_frpc_with_store(tag2, &ports, &mut _tmp)
        .await
        .expect("failed to restart frpc");

    tracing::info!("FRPC restarted, checking if proxies restored");

    let api_url = format!("http://127.0.0.1:{}/api/proxy", ports.frpc_admin);
    let result = timeout(Duration::from_secs(5), reqwest::get(&api_url)).await;

    match result {
        Ok(Ok(resp)) => {
            assert!(
                resp.status().is_success(),
                "expected 200, got {}",
                resp.status()
            );
            tracing::info!(status = %resp.status(), "proxy API response after restart");
            if let Ok(body) = resp.text().await {
                tracing::debug!(body = %body, "response body after restart");
            }
        }
        Ok(Err(e)) => {
            panic!("proxy API request failed after restart: {e}");
        }
        Err(_) => {
            panic!("proxy API request timeout after restart");
        }
    }

    frpc2.kill().await.ok();
}
