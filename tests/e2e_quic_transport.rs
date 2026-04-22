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
    quic: u16,
    proxy: u16,
    echo: u16,
}

impl Ports {
    fn allocate() -> Self {
        Self {
            frps: allocate_port(),
            quic: allocate_port(),
            proxy: allocate_port(),
            echo: allocate_port(),
        }
    }
}

fn config_path(tag: &str, name: &str) -> std::path::PathBuf {
    common::project_root().join(format!("{name}_{tag}.toml"))
}

fn certs_dir() -> std::path::PathBuf {
    common::project_root().join("tests/certs")
}

async fn start_frps(
    tag: &str,
    ports: &Ports,
    _tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let server_cert = certs_dir().join("server.crt").to_str().unwrap().to_string();
    let server_key = certs_dir().join("server.key").to_str().unwrap().to_string();

    let config = format!(
        r#"
bind_addr = "127.0.0.1"
bind_port = {frps}
quic_bind_port = {quic}
proxy_bind_addr = "127.0.0.1"
transport.tls.cert_file = "{server_cert}"
transport.tls.key_file = "{server_key}"
transport.tcp_mux = false
log.level = "debug"
"#,
        frps = ports.frps,
        quic = ports.quic,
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
    _tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let ca_cert = certs_dir().join("ca.crt").to_str().unwrap().to_string();

    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.protocol = "quic"
transport.quic.keepalive_period = 10
transport.quic.max_idle_timeout = 30
transport.tls.enable = true
transport.tls.trusted_ca_file = "{ca_cert}"
transport.tls.disable_custom_tls_first_byte = true
transport.tcp_mux = false
log.level = "debug"

[[proxies]]
name = "test-tcp-quic"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo}
remote_port = {proxy}
"#,
        frps = ports.frps,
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
                    let (reader, mut writer) = stream.split();
                    let mut reader = BufReader::new(reader);

                    loop {
                        let mut line = String::new();
                        match reader.read_line(&mut line).await {
                            Ok(0) => break,
                            Ok(_) => {
                                writer.write_all(line.as_bytes()).await.unwrap();
                                writer.flush().await.unwrap();
                            }
                            Err(_) => break,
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
async fn test_quic_transport_e2e() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut _tmp = TempFiles::new();
    let tag = "quic_e2e";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting QUIC transport E2E test");

    let mut frps = start_frps(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_echo_server(ports.echo)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_frpc(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frpc");

    let proxy_addr = format!("127.0.0.1:{}", ports.proxy);

    let mut stream = timeout(
        Duration::from_secs(5),
        TcpStream::connect(&proxy_addr),
    )
    .await
    .expect("connection timeout")
    .expect("failed to connect to proxy");

    let test_data = "Hello from QUIC transport E2E test\r\n";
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
    assert_eq!(
        response.trim(),
        test_data.trim(),
        "response mismatch: expected '{}', got '{}'",
        test_data.trim(),
        response.trim()
    );
    tracing::info!("QUIC transport E2E test passed!");

    drop(stream);
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
}

#[tokio::test]
#[ignore]
async fn test_quic_transport_multiple_roundtrips() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut _tmp = TempFiles::new();
    let tag = "quic_multi";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting QUIC transport multiple round-trips test");

    let mut frps = start_frps(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let echo_handle = start_echo_server(ports.echo)
        .await
        .expect("failed to start echo server");
    let mut frpc = start_frpc(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frpc");

    let proxy_addr = format!("127.0.0.1:{}", ports.proxy);

    for i in 0..4 {
        let mut stream = timeout(
            Duration::from_secs(5),
            TcpStream::connect(&proxy_addr),
        )
        .await
        .expect("connection timeout")
        .expect("failed to connect to proxy");

        let test_data = format!("QUIC round-trip #{i}\r\n");
        stream
            .write_all(test_data.as_bytes())
            .await
            .expect("failed to send data");

        let mut buf = vec![0u8; 4096];
        let n = timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .expect("read timeout")
            .expect("failed to read response");

        let response = String::from_utf8_lossy(&buf[..n]);
        assert_eq!(
            response.trim(),
            test_data.trim(),
            "round {i}: response mismatch"
        );
        tracing::info!(round = i, "round-trip verified");
        drop(stream);
    }

    tracing::info!("QUIC transport multiple round-trips test passed!");
    frpc.kill().await.ok();
    frps.kill().await.ok();
    echo_handle.abort();
}
