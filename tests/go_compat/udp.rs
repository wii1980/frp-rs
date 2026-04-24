use std::time::Duration;

use super::common::*;

#[tokio::test]
#[ignore]
async fn test_udp_rust_server_go_client() {
    init_tracing();

    if !check_go_binary("frpc").await {
        tracing::warn!("Go frpc binary not found, skipping UDP test");
        return;
    }

    let ports = PORTS_UDP_RUST_SERVER_GO_CLIENT;
    tracing::info!("Starting Rust server + Go client UDP test");

    let mut frps = start_rust_server(&ports, None)
        .await
        .expect("failed to start Rust frps");
    let udp_echo = start_udp_echo_server(ports.echo_port)
        .await
        .expect("failed to start UDP echo server");
    let mut frpc = start_go_client_udp(&ports, "test-udp", None)
        .await
        .expect("failed to start Go frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;

    for i in 0..3 {
        test_udp_proxy_data_with_retry(ports.proxy_port, 5)
            .await
            .unwrap_or_else(|e| panic!("UDP proxy test {i} failed: {e}"));
        tracing::info!(case = i, "UDP test case passed");
    }

    frpc.kill().await.ok();
    frps.kill().await.ok();
    udp_echo.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Rust server + Go client UDP test passed");
}

#[tokio::test]
#[ignore]
async fn test_udp_go_server_rust_client() {
    init_tracing();

    if !check_go_binary("frps").await {
        tracing::warn!("Go frps binary not found, skipping UDP test");
        return;
    }

    let ports = PORTS_UDP_GO_SERVER_RUST_CLIENT;
    tracing::info!("Starting Go server + Rust client UDP test");

    let mut frps = start_go_server(&ports, None)
        .await
        .expect("failed to start Go frps");
    let udp_echo = start_udp_echo_server(ports.echo_port)
        .await
        .expect("failed to start UDP echo server");
    let mut frpc = start_rust_client_udp(&ports, "test-udp", None)
        .await
        .expect("failed to start Rust frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;

    for i in 0..3 {
        test_udp_proxy_data(ports.proxy_port)
            .await
            .unwrap_or_else(|e| panic!("UDP proxy test {i} failed: {e}"));
        tracing::info!(case = i, "UDP test case passed");
    }

    frpc.kill().await.ok();
    frps.kill().await.ok();
    udp_echo.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Go server + Rust client UDP test passed");
}
