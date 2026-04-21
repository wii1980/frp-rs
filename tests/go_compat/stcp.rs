use std::time::Duration;

use super::common::*;

#[tokio::test]
#[ignore]
async fn test_stcp_rust_server_go_visitor() {
    init_tracing();

    if !check_go_binary("frpc").await {
        tracing::warn!("Go frpc binary not found, skipping STCP test");
        return;
    }

    let ports = PORTS_STCP_RUST_SERVER_GO_VISITOR;
    tracing::info!("Starting Rust server + Go STCP proxy/visitor test");

    let mut frps = start_rust_server(&ports, None)
        .await
        .expect("failed to start Rust frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");

    let mut frpc_proxy = start_go_stcp_proxy_client(&ports, "stcp-test", TEST_STCP_SECRET, None)
        .await
        .expect("failed to start Go STCP proxy client");

    tokio::time::sleep(Duration::from_secs(2)).await;

    let mut frpc_visitor = start_go_stcp_visitor_client(
        &ports,
        "stcp-visitor",
        "stcp-test",
        TEST_STCP_SECRET,
        ports.proxy_port,
        None,
    )
    .await
    .expect("failed to start Go STCP visitor client");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("STCP proxy test failed");

    frpc_visitor.kill().await.ok();
    frpc_proxy.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Rust server + Go STCP proxy/visitor test passed");
}

#[tokio::test]
#[ignore]
async fn test_stcp_go_server_rust_visitor() {
    init_tracing();

    if !check_go_binary("frps").await {
        tracing::warn!("Go frps binary not found, skipping STCP test");
        return;
    }

    let ports = PORTS_STCP_GO_SERVER_RUST_VISITOR;
    tracing::info!("Starting Go server + Rust STCP proxy/visitor test");

    let mut frps = start_go_server(&ports, None)
        .await
        .expect("failed to start Go frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");

    let mut frpc_proxy = start_rust_stcp_proxy_client(&ports, "stcp-test", TEST_STCP_SECRET, None)
        .await
        .expect("failed to start Rust STCP proxy client");

    tokio::time::sleep(Duration::from_secs(2)).await;

    let mut frpc_visitor = start_rust_stcp_visitor_client(
        &ports,
        "stcp-visitor",
        "stcp-test",
        TEST_STCP_SECRET,
        ports.proxy_port,
        None,
    )
    .await
    .expect("failed to start Rust STCP visitor client");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("STCP proxy test failed");

    frpc_visitor.kill().await.ok();
    frpc_proxy.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Go server + Rust STCP proxy/visitor test passed");
}
