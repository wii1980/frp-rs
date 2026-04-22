mod common;

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::time::timeout;

use common::{allocate_port, bin_path, wait_for_port, wait_for_proxy_ready, TempFiles};

fn config_path(tag: &str, name: &str) -> std::path::PathBuf {
    common::project_root().join(format!("{name}_{tag}.toml"))
}

async fn start_frps_with_allow_ports(
    tag: &str,
    frps_port: u16,
    allowed_port: u16,
    tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps_port}
proxy_bind_addr = "127.0.0.1"
transport.tcp_mux = false
allow_ports = [
    {{ single = {allowed_port} }}
]
log.level = "debug"
"#,
    );
    let path = config_path(tag, "frps");
    tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frps"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(frps_port).await;
    Ok(child)
}

async fn start_frpc_with_port(
    tag: &str,
    frps_port: u16,
    echo_port: u16,
    remote_port: u16,
    tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps_port}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "test-tcp"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo_port}
remote_port = {remote_port}
"#,
    );
    let path = config_path(tag, "frpc");
    tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    Ok(child)
}

async fn start_echo_server(echo_port: u16) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let addr: SocketAddr = format!("127.0.0.1:{echo_port}").parse()?;

    let handle = tokio::spawn(async move {
        let listener = TcpListener::bind(addr).await.unwrap();
        tracing::info!(echo_server = %addr, "echo server started");

        loop {
            if let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    tracing::info!("echo server: client connected");
                    let (reader, mut writer) = stream.split();
                    let mut reader = BufReader::new(reader);

                    loop {
                        let mut line = String::new();
                        match reader.read_line(&mut line).await {
                            Ok(0) => {
                                tracing::info!("echo server: connection closed");
                                break;
                            }
                            Ok(_) => {
                                tracing::debug!(received = %line.trim(), "echo server received");
                                writer.write_all(line.as_bytes()).await.unwrap();
                                writer.flush().await.unwrap();
                            }
                            Err(e) => {
                                tracing::error!(error = %e, "echo server read error");
                                break;
                            }
                        }
                    }
                });
            }
        }
    });

    wait_for_port(echo_port).await;
    Ok(handle)
}

/// Proxy with a remote_port that IS in the server's allow_ports list succeeds.
#[tokio::test]
#[ignore]
async fn test_allow_ports_in_range() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let frps_port = allocate_port();
    let proxy_port = allocate_port();
    let echo_port = allocate_port();

    tracing::info!(
        frps_port,
        proxy_port,
        echo_port,
        "Starting allow_ports IN range test"
    );

    let mut frps = start_frps_with_allow_ports("ap_in", frps_port, proxy_port, &mut tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_echo_server(echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_frpc_with_port("ap_in", frps_port, echo_port, proxy_port, &mut tmp)
        .await
        .expect("failed to start frpc");

    // Wait for proxy to become fully ready (port listen + round-trip probe)
    wait_for_port(proxy_port).await;
    wait_for_proxy_ready(proxy_port, "PROBE\r\n", 10).await;

    // Connect and verify echo works
    let mut stream = timeout(
        Duration::from_secs(5),
        TcpStream::connect(format!("127.0.0.1:{proxy_port}")),
    )
    .await
    .expect("connection timeout")
    .expect("failed to connect to proxy");

    let test_data = "Hello allow_ports in range\r\n";
    stream
        .write_all(test_data.as_bytes())
        .await
        .expect("failed to send data");

    let mut buf = vec![0u8; 4096];
    let n = timeout(Duration::from_secs(5), stream.read(&mut buf))
        .await
        .expect("read timeout")
        .expect("failed to read response");

    assert!(n > 0, "received 0 bytes from proxy");
    let response = String::from_utf8_lossy(&buf[..n]);
    assert_eq!(response.trim(), test_data.trim(), "response mismatch");
    tracing::info!("allow_ports IN range test passed!");

    // Cleanup
    drop(stream);
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
}

/// Proxy with a remote_port that is NOT in the server's allow_ports list is rejected.
#[tokio::test]
#[ignore]
async fn test_allow_ports_out_of_range() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let frps_port = allocate_port();
    let allowed_port = allocate_port();
    let blocked_port = allocate_port();
    let echo_port = allocate_port();

    // Make sure blocked_port != allowed_port
    assert_ne!(
        blocked_port, allowed_port,
        "blocked_port must differ from allowed_port"
    );

    tracing::info!(
        frps_port,
        allowed_port,
        blocked_port,
        echo_port,
        "Starting allow_ports OUT OF range test"
    );

    let mut frps = start_frps_with_allow_ports("ap_out", frps_port, allowed_port, &mut tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_echo_server(echo_port)
        .await
        .expect("failed to start echo server");
    let mut frpc =
        start_frpc_with_port("ap_out", frps_port, echo_port, blocked_port, &mut tmp)
            .await
            .expect("failed to start frpc");

    // Give frpc time to attempt registration (which should fail server-side)
    tokio::time::sleep(Duration::from_millis(500)).await;

    // The proxy port should NOT be listening since the server rejected it
    let connect_result = timeout(
        Duration::from_secs(2),
        TcpStream::connect(format!("127.0.0.1:{blocked_port}")),
    )
    .await;

    assert!(
        connect_result.is_err() || connect_result.unwrap().is_err(),
        "expected connection to blocked_port to fail, but it succeeded — proxy should have been rejected"
    );
    tracing::info!("allow_ports OUT OF range test passed!");

    // Cleanup
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
}
