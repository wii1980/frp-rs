use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

use super::common::*;

#[tokio::test]
#[ignore]
async fn test_encryption_rust_server_go_client() {
    init_tracing();

    if !check_go_binary("frpc").await {
        tracing::warn!("Go frpc binary not found, skipping encryption test");
        return;
    }

    let ports = PORTS_ENCRYPTION_RUST_SERVER_GO_CLIENT;
    tracing::info!("Starting Rust server + Go client encryption test");

    let mut frps = start_rust_server(&ports, None)
        .await
        .expect("failed to start Rust frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_go_client_encryption(&ports, "test-encrypt", None)
        .await
        .expect("failed to start Go frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("encryption proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Rust server + Go client encryption test passed");
}

#[tokio::test]
#[ignore]
async fn test_encryption_go_server_rust_client() {
    init_tracing();

    if !check_go_binary("frps").await {
        tracing::warn!("Go frps binary not found, skipping encryption test");
        return;
    }

    let ports = PORTS_ENCRYPTION_GO_SERVER_RUST_CLIENT;
    tracing::info!("Starting Go server + Rust client encryption test");

    let mut frps = start_go_server(&ports, None)
        .await
        .expect("failed to start Go frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_rust_client_encryption(&ports, "test-encrypt", None)
        .await
        .expect("failed to start Rust frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("encryption proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Go server + Rust client encryption test passed");
}

#[tokio::test]
#[ignore]
async fn test_compression_rust_server_go_client() {
    init_tracing();

    if !check_go_binary("frpc").await {
        tracing::warn!("Go frpc binary not found, skipping compression test");
        return;
    }

    let ports = PORTS_COMPRESSION_RUST_SERVER_GO_CLIENT;
    tracing::info!("Starting Rust server + Go client compression test");

    let mut frps = start_rust_server(&ports, None)
        .await
        .expect("failed to start Rust frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_go_client_compression(&ports, "test-compress", None)
        .await
        .expect("failed to start Go frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("compression proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Rust server + Go client compression test passed");
}

#[tokio::test]
#[ignore]
async fn test_compression_go_server_rust_client() {
    init_tracing();

    if !check_go_binary("frps").await {
        tracing::warn!("Go frps binary not found, skipping compression test");
        return;
    }

    let ports = PORTS_COMPRESSION_GO_SERVER_RUST_CLIENT;
    tracing::info!("Starting Go server + Rust client compression test");

    let mut frps = start_go_server(&ports, None)
        .await
        .expect("failed to start Go frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_rust_client_compression(&ports, "test-compress", None)
        .await
        .expect("failed to start Rust frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("compression proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Go server + Rust client compression test passed");
}

#[tokio::test]
#[ignore]
async fn test_encryption_compression_combined() {
    init_tracing();

    let has_go = check_go_binary("frps").await && check_go_binary("frpc").await;
    if !has_go {
        tracing::warn!("Go binaries not found, skipping combined test");
        return;
    }

    let ports = PORTS_ENCRYPT_COMPRESS_COMBINED;
    tracing::info!("Starting encryption + compression combined test");

    let mut frps = start_rust_server(&ports, None)
        .await
        .expect("failed to start Rust frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_go_client_encrypt_compress(&ports, "test-enc-comp", None)
        .await
        .expect("failed to start Go frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;

    let test_cases = [
        "Hello encrypted compressed world\r\n",
        "1234567890abcdef\r\n",
        "Short\n",
        "A longer message: !@#$%^&*()_+-=[]{}|;':\",./<>?\r\n",
    ];

    for (i, test_data) in test_cases.iter().enumerate() {
        let proxy_addr = format!("127.0.0.1:{}", ports.proxy_port);
        let mut stream = TcpStream::connect(&proxy_addr).await.unwrap();
        stream.write_all(test_data.as_bytes()).await.unwrap();

        let mut response = vec![0u8; 4096];
        let result = timeout(Duration::from_secs(5), stream.read(&mut response))
            .await
            .unwrap();
        let n = result.unwrap();
        let response_str = String::from_utf8_lossy(&response[..n]);

        assert_eq!(
            response_str.trim(),
            test_data.trim(),
            "combined test case {i} failed"
        );
        tracing::info!(case = i, "combined test case passed");
    }

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Encryption + compression combined test passed");
}

#[tokio::test]
#[ignore]
async fn test_auth_with_encryption() {
    init_tracing();

    if !check_go_binary("frpc").await {
        tracing::warn!("Go frpc binary not found, skipping auth+encryption test");
        return;
    }

    let ports = PORTS_AUTH_ENCRYPTION;
    tracing::info!("Starting auth + encryption combined test");

    let mut frps = start_rust_server(&ports, Some(TEST_AUTH_TOKEN))
        .await
        .expect("failed to start Rust frps");
    let echo_handle = start_echo_server(ports.echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_go_client_encryption(
        &ports,
        "test-auth-encrypt",
        Some(TEST_AUTH_TOKEN),
    )
    .await
    .expect("failed to start Go frpc");

    tokio::time::sleep(Duration::from_secs(4)).await;

    test_proxy_data(ports.proxy_port)
        .await
        .expect("auth+encryption proxy test failed");

    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
    cleanup_config_files(&ports).await;

    tracing::info!("Auth + encryption combined test passed");
}
