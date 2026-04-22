use std::time::Duration;

use super::common::*;

#[tokio::test]
#[ignore]
async fn test_auth_with_tcpmux() {
    init_tracing();

    if !check_go_binary("frpc").await {
        tracing::warn!("Go frpc binary not found, skipping auth+tcpmux test");
        return;
    }

    let ports = PORTS_AUTH_TCPMUX;
    tracing::info!("Starting auth + TCPMux combined test");

    let mut frps = start_rust_server_tcpmux(&ports, Some(TEST_AUTH_TOKEN))
        .await
        .expect("failed to start Rust frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_go_client_tcpmux(&ports, "test-auth-mux", Some(TEST_AUTH_TOKEN))
        .await
        .expect("failed to start Go frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("auth+tcpmux proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Auth + TCPMux combined test passed");
}

#[tokio::test]
#[ignore]
async fn test_multi_proxy_single_client() {
    init_tracing();

    let has_go = check_go_binary("frps").await && check_go_binary("frpc").await;
    if !has_go {
        tracing::warn!("Go binaries not found, skipping multi-proxy test");
        return;
    }

    let ports = PORTS_MULTI_PROXY;
    tracing::info!("Starting multi-proxy single client test");

    let mut frps = start_rust_server(&ports, None)
        .await
        .expect("failed to start Rust frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_go_client_multi_proxy(&ports, None)
        .await
        .expect("failed to start Go frpc");

    tokio::time::sleep(Duration::from_secs(5)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("multi-proxy port 1 test failed");
    tracing::info!("multi-proxy port 1 passed");

    test_proxy_data(ports.proxy_port + 1)
        .await
        .expect("multi-proxy port 2 test failed");
    tracing::info!("multi-proxy port 2 passed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Multi-proxy single client test passed");
}

#[tokio::test]
#[ignore]
async fn test_concurrent_connections() {
    init_tracing();

    let has_go = check_go_binary("frps").await && check_go_binary("frpc").await;
    if !has_go {
        tracing::warn!("Go binaries not found, skipping concurrent test");
        return;
    }

    let ports = PORTS_CONCURRENT;
    tracing::info!("Starting concurrent connections test");

    let mut frps = start_rust_server(&ports, None)
        .await
        .expect("failed to start Rust frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_go_client(&ports, "test-concurrent", None)
        .await
        .expect("failed to start Go frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;

    super::common::test_concurrent_connections(ports.proxy_port, 10)
        .await
        .expect("concurrent connections test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Concurrent connections test passed");
}

#[tokio::test]
#[ignore]
async fn test_large_data_transfer() {
    init_tracing();

    let has_go = check_go_binary("frps").await && check_go_binary("frpc").await;
    if !has_go {
        tracing::warn!("Go binaries not found, skipping large data test");
        return;
    }

    let ports = PORTS_LARGE_DATA;
    tracing::info!("Starting large data transfer test");

    let mut frps = start_rust_server(&ports, None)
        .await
        .expect("failed to start Rust frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_go_client(&ports, "test-large", None)
        .await
        .expect("failed to start Go frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;

    super::common::test_large_data_transfer(ports.proxy_port, 100 * 1024)
        .await
        .expect("100KB data transfer failed");
    tracing::info!("100KB transfer passed");

    super::common::test_large_data_transfer(ports.proxy_port, 1024 * 1024)
        .await
        .expect("1MB data transfer failed");
    tracing::info!("1MB transfer passed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Large data transfer test passed");
}

#[tokio::test]
#[ignore]
async fn test_binary_data_transfer() {
    init_tracing();

    let has_go = check_go_binary("frps").await && check_go_binary("frpc").await;
    if !has_go {
        tracing::warn!("Go binaries not found, skipping binary data test");
        return;
    }

    let ports = PORTS_BINARY_DATA;
    tracing::info!("Starting binary data transfer test");

    let mut frps = start_rust_server(&ports, None)
        .await
        .expect("failed to start Rust frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_go_client(&ports, "test-binary", None)
        .await
        .expect("failed to start Go frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;

    super::common::test_binary_data_transfer(ports.proxy_port)
        .await
        .expect("binary data transfer failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Binary data transfer test passed");
}
