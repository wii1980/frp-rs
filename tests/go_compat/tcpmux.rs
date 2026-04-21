use std::time::Duration;

use super::common::*;

#[tokio::test]
#[ignore]
async fn test_tcpmux_rust_server_go_client() {
    init_tracing();

    if !check_go_binary("frpc").await {
        tracing::warn!("Go frpc binary not found, skipping TCPMux test");
        return;
    }

    let ports = PORTS_TCPMUX_RUST_SERVER_GO_CLIENT;
    tracing::info!("Starting Rust server + Go client TCPMux test");

    let mut frps = start_rust_server_tcpmux(&ports, None)
        .await
        .expect("failed to start Rust frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_go_client_tcpmux(&ports, "test-tcpmux", None)
        .await
        .expect("failed to start Go frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("TCPMux proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Rust server + Go client TCPMux test passed");
}

#[tokio::test]
#[ignore]
async fn test_tcpmux_go_server_rust_client() {
    init_tracing();

    if !check_go_binary("frps").await {
        tracing::warn!("Go frps binary not found, skipping TCPMux test");
        return;
    }

    let ports = PORTS_TCPMUX_GO_SERVER_RUST_CLIENT;
    tracing::info!("Starting Go server + Rust client TCPMux test");

    let mut frps = start_go_server_tcpmux(&ports, None)
        .await
        .expect("failed to start Go frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_rust_client_tcpmux(&ports, "test-tcpmux", None)
        .await
        .expect("failed to start Rust frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("TCPMux proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Go server + Rust client TCPMux test passed");
}
