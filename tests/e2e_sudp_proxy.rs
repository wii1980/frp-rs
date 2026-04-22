mod common;

use std::time::Duration;

use tokio::net::UdpSocket;
use tokio::process::{Child, Command};
use tokio::time::timeout;

use common::{allocate_port, bin_path, TempFiles};

#[derive(Debug)]
struct Ports {
    frps: u16,
    echo: u16,
    visitor_port: u16,
}

impl Ports {
    fn allocate() -> Self {
        Self {
            frps: allocate_port(),
            echo: allocate_port(),
            visitor_port: allocate_port(),
        }
    }
}

fn config_path(tag: &str, name: &str) -> std::path::PathBuf {
    common::project_root().join(format!("{name}_{tag}.toml"))
}

async fn start_frps(tag: &str, ports: &Ports, tmp: &mut TempFiles) -> anyhow::Result<Child> {
    let config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps}
transport.tcp_mux = false
log.level = "debug"
"#,
        frps = ports.frps,
    );
    let path = config_path(tag, "frps");
    tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frps"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    common::wait_for_port(ports.frps).await;
    Ok(child)
}

async fn start_frpc_server(
    tag: &str,
    ports: &Ports,
    tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "secret-udp"
type = "sudp"
secret_key = "test-sudp-secret"
local_ip = "127.0.0.1"
local_port = {echo}
"#,
        frps = ports.frps,
        echo = ports.echo,
    );
    let path = config_path(tag, "frpc_server");
    tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    // Wait for frpc_server to register the proxy with frps
    tokio::time::sleep(Duration::from_secs(2)).await;
    Ok(child)
}

async fn start_frpc_visitor(
    tag: &str,
    ports: &Ports,
    tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[visitors]]
name = "visit-secret-udp"
type = "sudp"
server_name = "secret-udp"
secret_key = "test-sudp-secret"
bind_addr = "127.0.0.1"
bind_port = {visitor_port}
"#,
        frps = ports.frps,
        visitor_port = ports.visitor_port,
    );
    let path = config_path(tag, "frpc_visitor");
    tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    // Wait for visitor to register with frps and bind the local UDP port
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(child)
}

async fn start_udp_echo_server(port: u16) -> tokio::task::JoinHandle<()> {
    let handle = tokio::spawn(async move {
        let socket = UdpSocket::bind(format!("127.0.0.1:{port}"))
            .await
            .unwrap();
        tracing::info!(%port, "UDP echo server started");
        let mut buf = [0u8; 4096];
        loop {
            if let Ok((n, src)) = socket.recv_from(&mut buf).await {
                let _ = socket.send_to(&buf[..n], src).await;
            }
        }
    });
    // Give the socket time to bind
    tokio::time::sleep(Duration::from_millis(100)).await;
    handle
}

async fn udp_roundtrip(visitor_port: u16, payload: &[u8]) -> Vec<u8> {
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    socket
        .send_to(payload, format!("127.0.0.1:{visitor_port}"))
        .await
        .unwrap();

    let mut buf = [0u8; 4096];
    let n = timeout(Duration::from_secs(5), socket.recv(&mut buf))
        .await
        .expect("UDP recv timeout")
        .expect("UDP recv error");
    buf[..n].to_vec()
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_sudp_proxy_e2e() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let tag = "sudp_proxy_e2e";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting E2E SUDP proxy test");

    let mut frps = start_frps(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_udp_echo_server(ports.echo).await;
    let mut frpc_server = start_frpc_server(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frpc_server");
    let mut frpc_visitor = start_frpc_visitor(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frpc_visitor");

    let payload = b"Hello SUDP!";
    tracing::info!(?payload, "sending UDP packet through SUDP tunnel");

    let response = udp_roundtrip(ports.visitor_port, payload).await;

    assert_eq!(
        response.as_slice(),
        payload,
        "response mismatch: expected '{}', got '{}'",
        String::from_utf8_lossy(payload),
        String::from_utf8_lossy(&response),
    );
    tracing::info!("E2E SUDP proxy test passed!");

    // Cleanup
    frpc_visitor.kill().await.ok();
    frpc_server.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();

    tracing::info!("E2E SUDP proxy test completed successfully");
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_sudp_multiple_packets() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let tag = "sudp_multi_packets";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting E2E SUDP multiple packets test");

    let mut frps = start_frps(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_udp_echo_server(ports.echo).await;
    let mut frpc_server = start_frpc_server(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frpc_server");
    let mut frpc_visitor = start_frpc_visitor(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frpc_visitor");

    let packets: &[&[u8]] = &[
        b"packet one",
        b"packet two: more data here",
        b"short",
        b"final packet with numbers 1234567890",
    ];

    for (i, payload) in packets.iter().enumerate() {
        tracing::info!(i, len = payload.len(), "sending UDP packet");

        let response = udp_roundtrip(ports.visitor_port, payload).await;

        assert_eq!(
            response.as_slice(),
            *payload,
            "packet {}: response mismatch: expected '{}', got '{}'",
            i,
            String::from_utf8_lossy(payload),
            String::from_utf8_lossy(&response),
        );
    }

    tracing::info!("All {} packets echoed correctly", packets.len());

    // Cleanup
    frpc_visitor.kill().await.ok();
    frpc_server.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();

    tracing::info!("E2E SUDP multiple packets test completed successfully");
}
