mod common;

use std::time::Duration;

use tokio::process::{Child, Command};
use tokio::time::timeout;

use common::{allocate_port, bin_path, wait_for_port, TempFiles};

struct Ports {
    frps: u16,
    admin: u16,
    proxy_remote: u16,
}

impl Ports {
    fn allocate() -> Self {
        Self {
            frps: allocate_port(),
            admin: allocate_port(),
            proxy_remote: allocate_port(),
        }
    }
}

fn config_path(tag: &str, name: &str) -> std::path::PathBuf {
    common::project_root().join(format!("{name}_{tag}.toml"))
}

fn admin_client() -> reqwest::Client {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        reqwest::header::AUTHORIZATION,
        "Basic YWRtaW46YWRtaW4=".parse().unwrap(),
    );
    reqwest::Client::builder()
        .default_headers(headers)
        .build()
        .unwrap()
}

async fn start_frps_with_monitor(
    tag: &str,
    ports: &Ports,
    _tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps}
transport.tcp_mux = false
web_server.addr = "127.0.0.1"
web_server.port = {admin}
web_server.user = "admin"
web_server.password = "admin"
enable_prometheus = true
log.level = "debug"
"#,
        frps = ports.frps,
        admin = ports.admin,
    );

    let path = config_path(tag, "frps");
    _tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frps"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(ports.frps).await;
    wait_for_port(ports.admin).await;
    Ok(child)
}

async fn start_frpc(
    tag: &str,
    ports: &Ports,
    echo_port: u16,
    _tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "test-monitor"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo}
remote_port = {proxy}
"#,
        frps = ports.frps,
        echo = echo_port,
        proxy = ports.proxy_remote,
    );

    let path = config_path(tag, "frpc");
    _tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(ports.proxy_remote).await;
    Ok(child)
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_prometheus_metrics() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let mut _tmp = TempFiles::new();
    let tag = "mon_prom";
    let ports = Ports::allocate();
    let mut frps = start_frps_with_monitor(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");

    let client = admin_client();
    let resp = timeout(
        Duration::from_secs(5),
        client
            .get(format!("http://127.0.0.1:{}/metrics", ports.admin))
            .send(),
    )
    .await
    .expect("metrics request timeout")
    .expect("metrics request failed");

    assert!(
        resp.status().is_success(),
        "expected 200, got {}",
        resp.status()
    );

    let body = resp.text().await.expect("failed to read metrics body");
    assert!(
        body.contains("frps_proxies_total"),
        "expected frps_proxies_total metric, got:\n{body}"
    );

    frps.kill().await.ok();
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_server_info_endpoint() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let mut _tmp = TempFiles::new();
    let tag = "mon_info";
    let ports = Ports::allocate();
    let mut frps = start_frps_with_monitor(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");

    let client = admin_client();
    let resp = timeout(
        Duration::from_secs(5),
        client
            .get(format!("http://127.0.0.1:{}/api/serverinfo", ports.admin))
            .send(),
    )
    .await
    .expect("server info request timeout")
    .expect("server info request failed");

    assert!(
        resp.status().is_success(),
        "expected 200, got {}",
        resp.status()
    );

    let body = resp.text().await.expect("failed to read body");
    let json: serde_json::Value = serde_json::from_str(&body).expect("response is not valid JSON");
    assert!(json["version"].is_string(), "expected version field");
    assert_eq!(json["bind_port"], ports.frps);

    frps.kill().await.ok();
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_proxy_stats_endpoint() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let mut _tmp = TempFiles::new();
    let tag = "mon_stats";
    let ports = Ports::allocate();
    let echo_port = allocate_port();
    let mut frps = start_frps_with_monitor(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let mut frpc = start_frpc(tag, &ports, echo_port, &mut _tmp)
        .await
        .expect("failed to start frpc");

    let client = admin_client();
    let resp = timeout(
        Duration::from_secs(5),
        client
            .get(format!("http://127.0.0.1:{}/api/proxy/tcp", ports.admin))
            .send(),
    )
    .await
    .expect("proxy stats request timeout")
    .expect("proxy stats request failed");

    assert!(
        resp.status().is_success(),
        "expected 200, got {}",
        resp.status()
    );

    let body = resp.text().await.expect("failed to read body");
    let proxies: Vec<serde_json::Value> =
        serde_json::from_str(&body).expect("response is not valid JSON array");
    let names: Vec<&str> = proxies.iter().filter_map(|p| p["name"].as_str()).collect();
    assert!(
        names.contains(&"test-monitor"),
        "expected proxy 'test-monitor', got: {names:?}"
    );

    frps.kill().await.ok();
    frpc.kill().await.ok();
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_traffic_statistics() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let mut _tmp = TempFiles::new();
    let tag = "mon_traffic";
    let ports = Ports::allocate();
    let echo_port = allocate_port();
    let mut frps = start_frps_with_monitor(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let _frpc = start_frpc(tag, &ports, echo_port, &mut _tmp)
        .await
        .expect("failed to start frpc");

    let client = admin_client();
    let resp = timeout(
        Duration::from_secs(5),
        client
            .get(format!("http://127.0.0.1:{}/metrics", ports.admin))
            .send(),
    )
    .await
    .expect("traffic stats request timeout")
    .expect("traffic stats request failed");

    assert!(
        resp.status().is_success(),
        "expected 200, got {}",
        resp.status()
    );

    let body = resp.text().await.expect("failed to read metrics body");
    assert!(
        body.contains("frps_traffic_bytes_total"),
        "expected frps_traffic_bytes_total metric, got:\n{body}"
    );

    frps.kill().await.ok();
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_health_check_endpoint() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let mut _tmp = TempFiles::new();
    let tag = "mon_health";
    let ports = Ports::allocate();
    let mut frps = start_frps_with_monitor(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");

    let client = admin_client();
    let resp = timeout(
        Duration::from_secs(5),
        client
            .get(format!("http://127.0.0.1:{}/api/health", ports.admin))
            .send(),
    )
    .await
    .expect("health check request timeout")
    .expect("health check request failed");

    assert!(
        resp.status().is_success(),
        "expected 200, got {}",
        resp.status()
    );

    let body = resp.text().await.expect("failed to read body");
    let json: serde_json::Value = serde_json::from_str(&body).expect("response is not valid JSON");
    assert!(json["version"].is_string(), "expected version field");

    frps.kill().await.ok();
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_unauthenticated_request_rejected() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let mut _tmp = TempFiles::new();
    let tag = "mon_auth";
    let ports = Ports::allocate();
    let mut frps = start_frps_with_monitor(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");

    let resp = timeout(
        Duration::from_secs(5),
        reqwest::get(format!("http://127.0.0.1:{}/api/health", ports.admin)),
    )
    .await
    .expect("request timeout")
    .expect("request failed");

    assert_eq!(
        resp.status(),
        reqwest::StatusCode::UNAUTHORIZED,
        "expected 401 for unauthenticated request, got {}",
        resp.status()
    );

    frps.kill().await.ok();
}
