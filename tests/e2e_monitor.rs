use std::path::PathBuf;
use std::time::Duration;

use tokio::process::{Child, Command};
use tokio::time::timeout;

const FRPS_PORT: u16 = 17700;
const ADMIN_PORT: u16 = 17750;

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

async fn start_frps_with_monitor() -> anyhow::Result<Child> {
    let config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {FRPS_PORT}
web_server.addr = "127.0.0.1"
web_server.port = {ADMIN_PORT}
enable_prometheus = true
log.level = "debug"
"#
    );

    let config_path = project_root().join("frps_monitor_test.toml");
    tokio::fs::write(&config_path, &config).await?;

    let child = Command::new(bin_path("frps"))
        .args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    Ok(child)
}

async fn start_frpc() -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {FRPS_PORT}
log.level = "debug"

[[proxies]]
name = "test-monitor"
type = "tcp"
local_ip = "127.0.0.1"
local_port = 18080
remote_port = 17781
"#
    );

    let config_path = project_root().join("frpc_monitor_test.toml");
    tokio::fs::write(&config_path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", config_path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

async fn cleanup() {
    let _ = tokio::fs::remove_file(project_root().join("frps_monitor_test.toml")).await;
    let _ = tokio::fs::remove_file(project_root().join("frpc_monitor_test.toml")).await;
}

#[tokio::test]
#[ignore]
async fn test_prometheus_metrics_enabled() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Testing Monitor - Prometheus metrics endpoint");

    let mut frps = start_frps_with_monitor().await.expect("failed to start frps");
    wait_for_port(FRPS_PORT).await;

    let metrics_url = format!("http://127.0.0.1:{}/metrics", ADMIN_PORT);
    tracing::info!(url = %metrics_url, "fetching Prometheus metrics");

    let result = timeout(
        Duration::from_secs(5),
        reqwest::get(&metrics_url),
    )
    .await;

    match result {
        Ok(Ok(resp)) => {
            tracing::info!(status = %resp.status(), "metrics endpoint response");
            if let Ok(body) = resp.text().await {
                let line_count = body.lines().count();
                tracing::info!(lines = line_count, "metrics content");

                if body.contains("frp_") {
                    tracing::info!("FRP metrics found in Prometheus format");
                }
            }
        }
        Ok(Err(e)) => {
            panic!("metrics request failed: {e}");
        }
        Err(_) => {
            panic!("metrics request timeout");
        }
    }

    frps.kill().await.ok();
    cleanup().await;
}

#[tokio::test]
#[ignore]
async fn test_server_info_endpoint() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Testing Monitor - server info endpoint");

    let mut frps = start_frps_with_monitor().await.expect("failed to start frps");
    wait_for_port(FRPS_PORT).await;

    let info_url = format!("http://127.0.0.1:{}/api/server_info", ADMIN_PORT);
    let result = timeout(
        Duration::from_secs(5),
        reqwest::get(&info_url),
    )
    .await;

    match result {
        Ok(Ok(resp)) => {
            tracing::info!(status = %resp.status(), "server info response");
            let _body = resp.text().await;
        }
        Ok(Err(e)) => {
            panic!("server info request failed: {e}");
        }
        Err(_) => {
            panic!("server info request timeout");
        }
    }

    frps.kill().await.ok();
    cleanup().await;
}

#[tokio::test]
#[ignore]
async fn test_proxy_stats_endpoint() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Testing Monitor - proxy stats endpoint");

    let mut frps = start_frps_with_monitor().await.expect("failed to start frps");
    let mut frpc = start_frpc().await.expect("failed to start frpc");
    wait_for_port(FRPS_PORT).await;
    wait_for_port(17781).await;

    let stats_url = format!("http://127.0.0.1:{}/api/proxies", ADMIN_PORT);
    let result = timeout(
        Duration::from_secs(5),
        reqwest::get(&stats_url),
    )
    .await;

    match result {
        Ok(Ok(resp)) => {
            tracing::info!(status = %resp.status(), "proxies stats response");
            if let Ok(body) = resp.text().await {
                tracing::debug!(body_len = body.len(), "proxies data");
            }
        }
        Ok(Err(e)) => {
            panic!("proxies stats request failed: {e}");
        }
        Err(_) => {
            panic!("proxies stats request timeout");
        }
    }

    frps.kill().await.ok();
    frpc.kill().await.ok();
    cleanup().await;
}

#[tokio::test]
#[ignore]
async fn test_traffic_statistics() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Testing Monitor - traffic statistics");

    let mut frps = start_frps_with_monitor().await.expect("failed to start frps");
    let _frpc = start_frpc().await.expect("failed to start frpc");
    wait_for_port(FRPS_PORT).await;
    wait_for_port(17781).await;

    let metrics_url = format!("http://127.0.0.1:{}/metrics", ADMIN_PORT);

    let result = timeout(
        Duration::from_secs(5),
        reqwest::get(&metrics_url),
    )
    .await;

    match result {
        Ok(Ok(resp)) => {
            if let Ok(body) = resp.text().await {
                let has_traffic_metrics = body.contains("proxy") || body.contains("traffic") || body.contains("bytes");
                tracing::info!(has_traffic = has_traffic_metrics, "traffic metrics present");
            }
        }
        Ok(Err(e)) => {
            panic!("traffic statistics request failed: {e}");
        }
        Err(_) => {
            panic!("traffic statistics request timeout");
        }
    }

    frps.kill().await.ok();
    cleanup().await;
}

#[tokio::test]
#[ignore]
async fn test_health_check_endpoint() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Testing Monitor - health check endpoint");

    let mut frps = start_frps_with_monitor().await.expect("failed to start frps");
    wait_for_port(FRPS_PORT).await;

    let health_url = format!("http://127.0.0.1:{}/health", ADMIN_PORT);
    let result = timeout(
        Duration::from_secs(5),
        reqwest::get(&health_url),
    )
    .await;

    match result {
        Ok(Ok(resp)) => {
            tracing::info!(status = %resp.status(), "health check response");
        }
        Ok(Err(e)) => {
            panic!("health check request failed: {e}");
        }
        Err(_) => {
            panic!("health check request timeout");
        }
    }

    frps.kill().await.ok();
    cleanup().await;
}

#[tokio::test]
#[ignore]
async fn test_dashboard_access() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Testing Monitor - web dashboard");

    let mut frps = start_frps_with_monitor().await.expect("failed to start frps");
    wait_for_port(FRPS_PORT).await;

    let dashboard_url = format!("http://127.0.0.1:{}", ADMIN_PORT);
    let result = timeout(
        Duration::from_secs(5),
        reqwest::get(&dashboard_url),
    )
    .await;

    match result {
        Ok(Ok(resp)) => {
            tracing::info!(status = %resp.status(), "dashboard response");
            if let Ok(body) = resp.text().await {
                let is_html = body.contains("<html") || body.contains("<!DOCTYPE");
                tracing::info!(is_html = is_html, "dashboard is HTML");
            }
        }
        Ok(Err(e)) => {
            panic!("dashboard access failed: server not responding: {e}");
        }
        Err(_) => {
            panic!("dashboard access failed: server not responding (timeout)");
        }
    }

    frps.kill().await.ok();
    cleanup().await;
}
