mod common;

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::time::timeout;

use common::{allocate_port, bin_path, wait_for_port, wait_for_proxy_ready, TempFiles};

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

    wait_for_port(ports.frps).await;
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
name = "secret-tcp"
type = "stcp"
secret_key = "test-secret-key"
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

    tokio::time::sleep(Duration::from_secs(2)).await;
    Ok(child)
}

async fn start_frpc_visitor(
    tag: &str,
    ports: &Ports,
    secret_key: &str,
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
name = "visit-secret-tcp"
type = "stcp"
proxy_name = "secret-tcp"
secret_key = "{secret_key}"
bind_addr = "127.0.0.1"
bind_port = {visitor_port}
"#,
        frps = ports.frps,
        visitor_port = ports.visitor_port,
        secret_key = secret_key,
    );
    let path = config_path(tag, "frpc_visitor");
    tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(ports.visitor_port).await;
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

#[tokio::test]
#[ignore]
async fn test_stcp_proxy_e2e() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let tag = "stcp_proxy_e2e";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting E2E STCP proxy test");

    let mut frps = start_frps(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_echo_server(ports.echo)
        .await
        .expect("failed to start echo server");
    let mut frpc_server = start_frpc_server(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frpc_server");
    let mut frpc_visitor =
        start_frpc_visitor(tag, &ports, "test-secret-key", &mut tmp)
            .await
            .expect("failed to start frpc_visitor");

    wait_for_port(ports.visitor_port).await;
    wait_for_proxy_ready(ports.visitor_port, "PROBE\r\n", 10).await;

    let visitor_addr = format!("127.0.0.1:{}", ports.visitor_port);
    tracing::info!(visitor_addr = %visitor_addr, "connecting to visitor");

    let result = timeout(
        Duration::from_secs(5),
        TcpStream::connect(&visitor_addr),
    )
    .await;

    let mut stream = match result {
        Ok(Ok(stream)) => {
            tracing::info!("connected to visitor");
            stream
        }
        Ok(Err(e)) => {
            tracing::error!(error = %e, "failed to connect to visitor");
            frps.kill().await.ok();
            frpc_server.kill().await.ok();
            frpc_visitor.kill().await.ok();
            echo_handle.abort();
            panic!("failed to connect to visitor: {}", e);
        }
        Err(_) => {
            tracing::error!("connection timeout");
            frps.kill().await.ok();
            frpc_server.kill().await.ok();
            frpc_visitor.kill().await.ok();
            echo_handle.abort();
            panic!("connection timeout");
        }
    };

    let test_data = "Hello from STCP E2E test\r\n";
    tracing::info!(data = %test_data.trim(), "sending data");

    stream
        .write_all(test_data.as_bytes())
        .await
        .expect("failed to send data");

    let mut buf = vec![0u8; 4096];
    let result = timeout(Duration::from_secs(5), stream.read(&mut buf)).await;

    match result {
        Ok(Ok(n)) if n > 0 => {
            let response_str = String::from_utf8_lossy(&buf[..n]);
            tracing::info!(response = %response_str.trim(), "received response");

            assert_eq!(
                response_str.trim(),
                test_data.trim(),
                "response mismatch: expected '{}', got '{}'",
                test_data.trim(),
                response_str.trim()
            );
            tracing::info!("STCP E2E test passed!");
        }
        Ok(Ok(_)) => {
            tracing::error!("received 0 bytes");
            frps.kill().await.ok();
            frpc_server.kill().await.ok();
            frpc_visitor.kill().await.ok();
            echo_handle.abort();
            panic!("received 0 bytes from visitor");
        }
        Ok(Err(e)) => {
            tracing::error!(error = %e, "failed to read response");
            frps.kill().await.ok();
            frpc_server.kill().await.ok();
            frpc_visitor.kill().await.ok();
            echo_handle.abort();
            panic!("failed to read response: {}", e);
        }
        Err(_) => {
            tracing::error!("response timeout");
            frps.kill().await.ok();
            frpc_server.kill().await.ok();
            frpc_visitor.kill().await.ok();
            echo_handle.abort();
            panic!("response timeout");
        }
    }

    tracing::info!("cleaning up processes");
    drop(stream);
    frpc_visitor.kill().await.ok();
    frpc_server.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();

    tracing::info!("E2E STCP proxy test completed successfully");
}

#[tokio::test]
#[ignore]
async fn test_stcp_wrong_key_rejected() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let tag = "stcp_wrong_key";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting STCP wrong key test");

    let mut frps = start_frps(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_echo_server(ports.echo)
        .await
        .expect("failed to start echo server");
    let mut frpc_server = start_frpc_server(tag, &ports, &mut tmp)
        .await
        .expect("failed to start frpc_server");
    let mut frpc_visitor =
        start_frpc_visitor(tag, &ports, "wrong-secret-key", &mut tmp)
            .await
            .expect("failed to start frpc_visitor");

    let visitor_addr = format!("127.0.0.1:{}", ports.visitor_port);
    tracing::info!(visitor_addr = %visitor_addr, "connecting to visitor with wrong key");

    wait_for_port(ports.visitor_port).await;

    let connect_result = timeout(
        Duration::from_secs(3),
        TcpStream::connect(&visitor_addr),
    )
    .await;

    match connect_result {
        Ok(Ok(mut stream)) => {
            let test_data = "This should not be echoed\r\n";
            let _ = stream.write_all(test_data.as_bytes()).await;

            let mut buf = vec![0u8; 4096];
            let read_result = timeout(Duration::from_secs(3), stream.read(&mut buf)).await;

            match read_result {
                Ok(Ok(n)) if n > 0 => {
                    let response_str = String::from_utf8_lossy(&buf[..n]);
                    let got_echo = response_str.trim() == test_data.trim();
                    if got_echo {
                        frps.kill().await.ok();
                        frpc_server.kill().await.ok();
                        frpc_visitor.kill().await.ok();
                        echo_handle.abort();
                        panic!(
                            "Expected echo to fail with wrong secret_key, but got response: '{}'",
                            response_str.trim()
                        );
                    }
                    tracing::info!(
                        response = %response_str.trim(),
                        "got non-echo response (expected failure)"
                    );
                }
                Ok(Ok(_)) => {
                    tracing::info!("no response data (connection closed) — wrong key rejected");
                }
                Ok(Err(e)) => {
                    tracing::info!(error = %e, "read error — wrong key rejected");
                }
                Err(_) => {
                    tracing::info!("read timeout — wrong key rejected");
                }
            }
        }
        Ok(Err(e)) => {
            tracing::info!(error = %e, "connection failed — wrong key rejected");
        }
        Err(_) => {
            tracing::info!("connection timeout — wrong key rejected");
        }
    }

    tracing::info!("cleaning up processes");
    frpc_visitor.kill().await.ok();
    frpc_server.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();

    tracing::info!("STCP wrong key test completed successfully");
}
