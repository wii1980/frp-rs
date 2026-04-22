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

async fn start_frps(
    tag: &str,
    ports: &Ports,
    tcp_mux: bool,
    _tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let certs_dir = common::project_root().join("tests/certs");
    let server_cert = certs_dir.join("server.crt").to_str().unwrap().to_string();
    let server_key = certs_dir.join("server.key").to_str().unwrap().to_string();

    let config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps}
proxy_bind_addr = "127.0.0.1"
transport.tcp_mux = {tcp_mux}
transport.tls.force = true
transport.tls.cert_file = "{server_cert}"
transport.tls.key_file = "{server_key}"
log.level = "debug"
"#,
        frps = ports.frps,
        tcp_mux = tcp_mux,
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

async fn start_frpc(
    tag: &str,
    ports: &Ports,
    tcp_mux: bool,
    _tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let certs_dir = common::project_root().join("tests/certs");
    let ca_cert = certs_dir.join("ca.crt").to_str().unwrap().to_string();

    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = {tcp_mux}
transport.tls.enable = true
transport.tls.disable_custom_tls_first_byte = true
transport.tls.trusted_ca_file = "{ca_cert}"
log.level = "debug"

[[proxies]]
name = "test-tcp"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo}
remote_port = {proxy}
"#,
        frps = ports.frps,
        tcp_mux = tcp_mux,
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

    wait_for_port(ports.proxy).await;
    wait_for_proxy_ready(ports.proxy, "PROBE\r\n", 15).await;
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

async fn run_tls_transport_test(tag: &str, tcp_mux: bool) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut _tmp = TempFiles::new();
    let ports = Ports::allocate();
    tracing::info!(?ports, %tcp_mux, tag, "Starting TLS transport E2E test");

    let mut frps = start_frps(tag, &ports, tcp_mux, &mut _tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_echo_server(ports.echo)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_frpc(tag, &ports, tcp_mux, &mut _tmp)
        .await
        .expect("failed to start frpc");

    let proxy_addr = format!("127.0.0.1:{}", ports.proxy);
    tracing::info!(proxy_addr = %proxy_addr, "connecting to proxy");

    let result = timeout(
        Duration::from_secs(5),
        TcpStream::connect(&proxy_addr),
    )
    .await;

    let mut stream = match result {
        Ok(Ok(stream)) => {
            tracing::info!("connected to proxy");
            stream
        }
        Ok(Err(e)) => {
            tracing::error!(error = %e, "failed to connect to proxy");
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("failed to connect to proxy: {}", e);
        }
        Err(_) => {
            tracing::error!("connection timeout");
            frps.kill().await.ok();
            frpc.kill().await.ok();
            echo_handle.abort();
            panic!("connection timeout");
        }
    };

    let test_data = "Hello from TLS transport E2E test\r\n";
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
            tracing::info!("TLS transport E2E test passed!");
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
    drop(stream);
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();

    tracing::info!("TLS transport E2E test completed successfully");
}

#[tokio::test]
#[ignore]
async fn test_tls_transport_e2e() {
    run_tls_transport_test("tls_transport_no_mux", false).await;
}

#[tokio::test]
#[ignore]
async fn test_tls_transport_with_mux() {
    run_tls_transport_test("tls_transport_with_mux", true).await;
}
