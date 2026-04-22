use std::time::Duration;

use super::common::*;

#[tokio::test]
#[ignore]
async fn test_http_proxy_rust_server_go_client() {
    init_tracing();

    if !check_go_binary("frpc").await {
        tracing::warn!("Go frpc binary not found, skipping HTTP proxy test");
        return;
    }

    let ports = PORTS_HTTP_RUST_SERVER_GO_CLIENT;
    let custom_domain = "go-compat-http-test.local";
    tracing::info!("Starting Rust server + Go client HTTP proxy test");

    let mut frps = start_rust_server_with_vhost(&ports, ports.proxy_port, None)
        .await
        .expect("failed to start Rust frps with vhost");
    let echo_handle = start_http_echo_server(ports.echo_port)
        .await
        .expect("failed to start HTTP echo server");
    let mut frpc = start_go_client_http(&ports, "test-http", custom_domain, None)
        .await
        .expect("failed to start Go frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_http_proxy_data(ports.proxy_port, custom_domain)
        .await
        .expect("HTTP proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Rust server + Go client HTTP proxy test passed");
}

#[tokio::test]
#[ignore]
async fn test_http_proxy_go_server_rust_client() {
    init_tracing();

    if !check_go_binary("frps").await {
        tracing::warn!("Go frps binary not found, skipping HTTP proxy test");
        return;
    }

    let ports = PORTS_HTTP_GO_SERVER_RUST_CLIENT;
    let custom_domain = "go-compat-http-test.local";
    tracing::info!("Starting Go server + Rust client HTTP proxy test");

    let mut frps = start_go_server_with_vhost(&ports, ports.proxy_port, None)
        .await
        .expect("failed to start Go frps with vhost");
    let echo_handle = start_http_echo_server(ports.echo_port)
        .await
        .expect("failed to start HTTP echo server");
    let mut frpc = start_rust_client_http(&ports, "test-http", custom_domain, None)
        .await
        .expect("failed to start Rust frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_http_proxy_data(ports.proxy_port, custom_domain)
        .await
        .expect("HTTP proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Go server + Rust client HTTP proxy test passed");
}
