use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

use super::common::*;

#[tokio::test]
#[ignore]
async fn test_rust_server_go_client_tcp() {
    init_tracing();

    if !check_go_binary("frpc").await {
        tracing::warn!("Go frpc binary not found, skipping test");
        return;
    }

    let ports = PORTS_RUST_SERVER_GO_CLIENT_TCP;
    tracing::info!("Starting Rust server with Go client TCP test");

    let mut frps = start_rust_server(&ports, None)
        .await
        .expect("failed to start Rust frps");
    tracing::info!("Rust server started");

    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    tracing::info!("Echo server started");

    let mut frpc = start_go_client(&ports, "test-tcp", None)
        .await
        .expect("failed to start Go frpc");
    tracing::info!("Go client started");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Rust server + Go client TCP test passed");
}

#[tokio::test]
#[ignore]
async fn test_rust_server_go_client_auth() {
    init_tracing();

    if !check_go_binary("frpc").await {
        tracing::warn!("Go frpc binary not found, skipping test");
        return;
    }

    let ports = PORTS_RUST_SERVER_GO_CLIENT_AUTH;
    tracing::info!("Starting Rust server with Go client auth test");

    let mut frps = start_rust_server(&ports, Some(TEST_AUTH_TOKEN))
        .await
        .expect("failed to start Rust frps");
    tracing::info!("Rust server with auth started");

    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    tracing::info!("Echo server started");

    let mut frpc = start_go_client(&ports, "test-auth", Some(TEST_AUTH_TOKEN))
        .await
        .expect("failed to start Go frpc");
    tracing::info!("Go client with auth started");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Rust server + Go client auth test passed");
}

#[tokio::test]
#[ignore]
async fn test_go_server_rust_client_tcp() {
    init_tracing();

    if !check_go_binary("frps").await {
        tracing::warn!("Go frps binary not found, skipping test");
        return;
    }

    let ports = PORTS_GO_SERVER_RUST_CLIENT_TCP;
    tracing::info!("Starting Go server with Rust client TCP test");

    let mut frps = start_go_server(&ports, None)
        .await
        .expect("failed to start Go frps");
    tracing::info!("Go server started");

    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    tracing::info!("Echo server started");

    let mut frpc = start_rust_client(&ports, "test-tcp", None)
        .await
        .expect("failed to start Rust frpc");
    tracing::info!("Rust client started");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Go server + Rust client TCP test passed");
}

#[tokio::test]
#[ignore]
async fn test_go_server_rust_client_auth() {
    init_tracing();

    if !check_go_binary("frps").await {
        tracing::warn!("Go frps binary not found, skipping test");
        return;
    }

    let ports = PORTS_GO_SERVER_RUST_CLIENT_AUTH;
    tracing::info!("Starting Go server with Rust client auth test");

    let mut frps = start_go_server(&ports, Some(TEST_AUTH_TOKEN))
        .await
        .expect("failed to start Go frps");
    tracing::info!("Go server with auth started");

    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    tracing::info!("Echo server started");

    let mut frpc = start_rust_client(&ports, "test-auth", Some(TEST_AUTH_TOKEN))
        .await
        .expect("failed to start Rust frpc");
    tracing::info!("Rust client with auth started");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Go server + Rust client auth test passed");
}

#[tokio::test]
#[ignore]
async fn test_protocol_message_compatibility() {
    init_tracing();

    let has_go_frps = check_go_binary("frps").await;
    let has_go_frpc = check_go_binary("frpc").await;

    if !has_go_frps || !has_go_frpc {
        tracing::warn!("Go frp binaries not found, skipping protocol test");
        return;
    }

    let ports = PORTS_PROTOCOL_COMPAT;
    tracing::info!("Starting protocol message compatibility test");

    tracing::info!("Testing Go server understanding Rust client");

    let mut frps = start_go_server(&ports, None)
        .await
        .expect("failed to start Go frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_rust_client(&ports, "test-proto", None)
        .await
        .expect("failed to start Rust frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;
    test_proxy_data(ports.proxy_port)
        .await
        .expect("protocol test 1 failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();

    tracing::info!("Testing Rust server understanding Go client");

    let mut frps = start_rust_server(&ports, None)
        .await
        .expect("failed to start Rust frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_go_client(&ports, "test-proto", None)
        .await
        .expect("failed to start Go frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;
    test_proxy_data(ports.proxy_port)
        .await
        .expect("protocol test 2 failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Protocol message compatibility test passed");
}

#[tokio::test]
#[ignore]
async fn test_data_integrity_through_proxy_chain() -> anyhow::Result<()> {
    init_tracing();

    let has_go = check_go_binary("frps").await && check_go_binary("frpc").await;

    if !has_go {
        tracing::warn!("Go binaries not found, skipping data integrity test");
        return Ok(());
    }

    let ports = PORTS_DATA_INTEGRITY;
    tracing::info!("Starting data integrity test");

    let mut frps = start_rust_server(&ports, None)
        .await
        .expect("failed to start Rust frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_go_client(&ports, "test-integrity", None)
        .await
        .expect("failed to start Go frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;

    let test_cases = [
        "Hello World\r\n",
        "1234567890\r\n",
        "!@#$%^&*()\r\n",
        "Multi\nLine\nData\r\n",
        "Unicode: 中文测试\r\n",
    ];

    for (i, test_data) in test_cases.iter().enumerate() {
        let proxy_addr = format!("127.0.0.1:{}", ports.proxy_port);
        let mut stream = TcpStream::connect(&proxy_addr).await?;

        stream.write_all(test_data.as_bytes()).await?;

        let mut response = vec![0u8; 4096];
        let result = timeout(Duration::from_secs(5), stream.read(&mut response)).await?;

        let n = result?;
        let response_str = String::from_utf8_lossy(&response[..n]);

        assert_eq!(
            response_str.trim(),
            test_data.trim(),
            "test case {} failed: expected '{}', got '{}'",
            i,
            test_data.trim(),
            response_str.trim()
        );

        tracing::info!(case = i, "test case passed");
    }

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Data integrity test passed");

    Ok(())
}
