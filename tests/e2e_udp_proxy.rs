mod common;

use std::time::Duration;

use tokio::net::UdpSocket;
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;
use tokio::time::timeout;

use common::{allocate_port, bin_path, wait_for_port, TempFiles};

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
name = "test-udp"
type = "udp"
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

    // UDP proxy port doesn't "listen" like TCP, so give frpc time to register.
    tokio::time::sleep(Duration::from_millis(500)).await;
    Ok(child)
}

async fn start_udp_echo_server(port: u16) -> JoinHandle<()> {
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        let socket = UdpSocket::bind(format!("127.0.0.1:{port}"))
            .await
            .unwrap();
        tracing::info!(port, "UDP echo server started");
        tx.send(()).unwrap();

        let mut buf = [0u8; 4096];
        loop {
            if let Ok((n, src)) = socket.recv_from(&mut buf).await {
                socket.send_to(&buf[..n], src).await.ok();
            }
        }
    });
    rx.await.expect("UDP echo server failed to start");
    handle
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_udp_proxy_e2e() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut _tmp = TempFiles::new();
    let tag = "udp_proxy_e2e";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting E2E UDP proxy test");

    let mut frps = start_frps(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_udp_echo_server(ports.echo).await;
    let mut frpc = start_frpc(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frpc");

    let socket = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("failed to bind client socket");
    let proxy_addr = format!("127.0.0.1:{}", ports.proxy);
    tracing::info!(proxy_addr = %proxy_addr, "sending UDP packet to proxy");

    let test_data = b"Hello from E2E UDP test";
    socket
        .send_to(test_data, &proxy_addr)
        .await
        .expect("failed to send data");

    let mut buf = [0u8; 4096];
    let result = timeout(Duration::from_secs(5), socket.recv(&mut buf)).await;

    match result {
        Ok(Ok(n)) if n > 0 => {
            let response = &buf[..n];
            tracing::info!(
                response = %String::from_utf8_lossy(response),
                "received response"
            );
            assert_eq!(
                response,
                test_data,
                "response mismatch: expected '{}', got '{}'",
                String::from_utf8_lossy(test_data),
                String::from_utf8_lossy(response)
            );
            tracing::info!("E2E UDP test passed!");
        }
        Ok(Ok(_)) => {
            tracing::error!("received 0 bytes");
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("received 0 bytes from proxy");
        }
        Ok(Err(e)) => {
            tracing::error!(error = %e, "failed to read response");
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("failed to read response: {}", e);
        }
        Err(_) => {
            tracing::error!("response timeout");
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("response timeout");
        }
    }

    tracing::info!("cleaning up processes");
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();

    tracing::info!("E2E UDP proxy test completed successfully");
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_udp_proxy_multiple_packets() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut _tmp = TempFiles::new();
    let tag = "udp_proxy_multi";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting E2E UDP multi-packet test");

    let mut frps = start_frps(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_udp_echo_server(ports.echo).await;
    let mut frpc = start_frpc(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frpc");

    let socket = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("failed to bind client socket");
    let proxy_addr = format!("127.0.0.1:{}", ports.proxy);

    let test_packets: &[&[u8]] = &[
        b"packet one",
        b"packet two with more data than the first",
        b"short",
        b"final packet of the test sequence",
    ];

    for (i, &packet) in test_packets.iter().enumerate() {
        tracing::info!(packet_index = i, "sending packet");

        socket
            .send_to(packet, &proxy_addr)
            .await
            .expect("failed to send data");

        let mut buf = [0u8; 4096];
        let result = timeout(Duration::from_secs(5), socket.recv(&mut buf)).await;

        match result {
            Ok(Ok(n)) if n > 0 => {
                let response = &buf[..n];
                tracing::info!(
                    packet_index = i,
                    response = %String::from_utf8_lossy(response),
                    "received response"
                );
                assert_eq!(
                    response,
                    packet,
                    "packet {}: response mismatch: expected '{}', got '{}'",
                    i,
                    String::from_utf8_lossy(packet),
                    String::from_utf8_lossy(response)
                );
            }
            Ok(Ok(_)) => {
                tracing::error!(packet_index = i, "received 0 bytes");
                frps.kill().await.ok();
                frpc.kill().await.ok();
                echo_handle.abort();
                panic!("packet {}: received 0 bytes from proxy", i);
            }
            Ok(Err(e)) => {
                tracing::error!(packet_index = i, error = %e, "failed to read response");
                frps.kill().await.ok();
                frpc.kill().await.ok();
                echo_handle.abort();
                panic!("packet {}: failed to read response: {}", i, e);
            }
            Err(_) => {
                tracing::error!(packet_index = i, "response timeout");
                frps.kill().await.ok();
                frpc.kill().await.ok();
                echo_handle.abort();
                panic!("packet {}: response timeout", i);
            }
        }
    }

    tracing::info!("all {} packets verified", test_packets.len());

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();

    tracing::info!("E2E UDP multi-packet test completed successfully");
}
