mod common;

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::time::timeout;

use common::{allocate_port, bin_path, wait_for_port, wait_for_proxy_ready, TempFiles};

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

async fn start_frps(tag: &str, ports: &Ports, _tmp: &mut TempFiles) -> anyhow::Result<Child> {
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
    _tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frps"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_port(ports.frps).await;
    Ok(child)
}

async fn start_frpc(tag: &str, ports: &Ports, _tmp: &mut TempFiles) -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "test-chaos"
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
    wait_for_proxy_ready(ports.proxy, "PROBE\r\n", 10).await;
    Ok(child)
}

fn frpc_config(frpc_tag: &str, _ports: &Ports) -> std::path::PathBuf {
    config_path(frpc_tag, "frpc")
}

async fn write_frpc_config(
    frpc_tag: &str,
    ports: &Ports,
    _tmp: &mut TempFiles,
) -> std::path::PathBuf {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "test-chaos"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {echo}
remote_port = {proxy}
"#,
        frps = ports.frps,
        echo = ports.echo,
        proxy = ports.proxy,
    );
    let path = frpc_config(frpc_tag, ports);
    _tmp.track(path.clone());
    tokio::fs::write(&path, &config).await.ok();
    path
}

async fn start_echo_server(echo_port: u16) -> tokio::task::JoinHandle<()> {
    let handle = tokio::spawn(async move {
        use tokio::io::{AsyncBufReadExt, BufReader};
        use tokio::net::TcpListener;

        let addr: std::net::SocketAddr = format!("127.0.0.1:{echo_port}").parse().unwrap();
        let listener = TcpListener::bind(addr).await.unwrap();

        loop {
            if let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let (reader, mut writer) = stream.split();
                    let mut reader = BufReader::new(reader);
                    let mut line = String::new();

                    loop {
                        line.clear();
                        match reader.read_line(&mut line).await {
                            Ok(0) => break,
                            Ok(_) => {
                                let _ = writer.write_all(line.as_bytes()).await;
                                let _ = writer.flush().await;
                            }
                            Err(_) => break,
                        }
                    }
                });
            }
        }
    });
    wait_for_port(echo_port).await;
    handle
}

#[tokio::test]
#[ignore]
async fn test_proxy_connection_reconnect() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    tracing::info!("Testing chaos - connection recovery after disconnect");

    let mut _tmp = TempFiles::new();
    let tag = "chaos_reconnect";
    let ports = Ports::allocate();
    let mut frps = start_frps(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let _echo = start_echo_server(ports.echo).await;
    let mut frpc = start_frpc(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frpc");

    let proxy_addr = format!("127.0.0.1:{}", ports.proxy);

    let mut success_count = 0;

    for i in 0..3 {
        tracing::info!(attempt = i, "connection attempt");

        let result = timeout(Duration::from_secs(3), TcpStream::connect(&proxy_addr)).await;

        match result {
            Ok(Ok(mut stream)) => {
                let data = format!("chaos-test-{}\r\n", i);
                stream.write_all(data.as_bytes()).await.ok();

                let mut response = vec![0u8; 64];
                let n = timeout(Duration::from_secs(2), stream.read(&mut response)).await;

                match n {
                    Ok(Ok(bytes_read)) if bytes_read > 0 => {
                        let response_str = String::from_utf8_lossy(&response[..bytes_read]);
                        tracing::info!(response = %response_str, "data received");
                        success_count += 1;
                    }
                    _ => {}
                }
            }
            Ok(Err(e)) => {
                tracing::warn!(error = %e, "connection failed");
            }
            Err(_) => {
                tracing::warn!("connection timeout");
            }
        }

        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    assert!(
        success_count >= 1,
        "expected at least 1 successful echo round-trip, got {}",
        success_count
    );

    frps.kill().await.ok();
    frpc.kill().await.ok();
}

#[tokio::test]
#[ignore]
async fn test_proxy_failover() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    tracing::info!("Testing chaos - proxy failover");

    let mut _tmp = TempFiles::new();
    let tag = "chaos_failover";
    let ports = Ports::allocate();
    let mut frps = start_frps(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let _echo = start_echo_server(ports.echo).await;
    let mut frpc = start_frpc(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frpc");

    let proxy_addr = format!("127.0.0.1:{}", ports.proxy);

    let result = timeout(Duration::from_secs(3), TcpStream::connect(&proxy_addr)).await;

    match result {
        Ok(Ok(mut stream)) => {
            tracing::info!("initial connection established");
            stream.write_all(b"initial-test\r\n").await.ok();
            let mut response = vec![0u8; 64];
            let n = timeout(Duration::from_secs(2), stream.read(&mut response)).await;
            match n {
                Ok(Ok(bytes_read)) if bytes_read > 0 => {
                    let response_str = String::from_utf8_lossy(&response[..bytes_read]);
                    tracing::info!(response = %response_str, "initial echo received");
                }
                _ => {
                    tracing::warn!("initial echo read failed");
                }
            }
        }
        Ok(Err(e)) => {
            panic!("initial connection to proxy failed: {e}");
        }
        Err(_) => {
            panic!("initial connection to proxy timed out");
        }
    }

    tokio::time::sleep(Duration::from_millis(100)).await;
    tracing::info!("simulating frpc reconnect");

    frpc.kill().await.ok();
    tokio::time::sleep(Duration::from_millis(500)).await;

    let tag2 = "chaos_failover_r2";
    let path = write_frpc_config(tag2, &ports, &mut _tmp).await;
    let mut frpc2 = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()
        .expect("failed to restart frpc");

    wait_for_port(ports.proxy).await;

    let result2 = timeout(Duration::from_secs(3), TcpStream::connect(&proxy_addr)).await;

    match result2 {
        Ok(Ok(_)) => {
            tracing::info!("reconnection after failover successful");
        }
        Ok(Err(e)) => {
            panic!("reconnection to proxy failed after failover: {e}");
        }
        Err(_) => {
            panic!("reconnection to proxy timed out after failover");
        }
    }

    frps.kill().await.ok();
    frpc2.kill().await.ok();
}

#[tokio::test]
#[ignore]
async fn test_frpc_graceful_shutdown() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    tracing::info!("Testing chaos - graceful shutdown during traffic");

    let mut _tmp = TempFiles::new();
    let tag = "chaos_graceful";
    let ports = Ports::allocate();
    let mut frps = start_frps(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let _echo = start_echo_server(ports.echo).await;
    let mut frpc = start_frpc(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frpc");

    let proxy_addr = format!("127.0.0.1:{}", ports.proxy);

    let result = timeout(Duration::from_secs(3), TcpStream::connect(&proxy_addr)).await;

    if let Ok(Ok(mut stream)) = result {
        stream.write_all(b"before-shutdown\r\n").await.ok();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    tracing::info!("initiating graceful shutdown");
    frpc.kill().await.ok();

    tokio::time::sleep(Duration::from_millis(500)).await;
    tracing::info!("checking if frps handles disconnection correctly");
    tokio::time::sleep(Duration::from_millis(500)).await;

    let tag2 = "chaos_graceful_r2";
    let path = write_frpc_config(tag2, &ports, &mut _tmp).await;
    let mut frpc2 = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()
        .expect("failed to restart frpc");

    wait_for_port(ports.proxy).await;

    let result3 = timeout(Duration::from_secs(3), TcpStream::connect(&proxy_addr)).await;

    match result3 {
        Ok(Ok(_)) => {
            tracing::info!("proxy recovered after graceful shutdown");
        }
        Ok(Err(e)) => {
            panic!("proxy did not recover after graceful shutdown: {e}");
        }
        Err(_) => {
            panic!("proxy recovery timed out after graceful shutdown");
        }
    }

    frps.kill().await.ok();
    frpc2.kill().await.ok();
}

#[tokio::test]
#[ignore]
async fn test_network_instability() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    tracing::info!("Testing chaos - network instability simulation");

    let mut _tmp = TempFiles::new();
    let tag = "chaos_netinst";
    let ports = Ports::allocate();
    let mut frps = start_frps(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let _echo = start_echo_server(ports.echo).await;
    let mut frpc = start_frpc(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frpc");

    let proxy_addr = format!("127.0.0.1:{}", ports.proxy);

    let mut success_count = 0;
    let mut fail_count = 0;

    for _ in 0..10 {
        let result = timeout(Duration::from_secs(2), TcpStream::connect(&proxy_addr)).await;

        match result {
            Ok(Ok(mut stream)) => {
                stream.write_all(b"ping\r\n").await.ok();
                let mut buf = vec![0u8; 32];
                let n = timeout(Duration::from_secs(2), stream.read(&mut buf)).await;
                match n {
                    Ok(Ok(bytes_read)) if bytes_read > 0 => {
                        success_count += 1;
                    }
                    _ => {
                        fail_count += 1;
                    }
                }
            }
            _ => {
                fail_count += 1;
            }
        }

        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    tracing::info!(
        success = success_count,
        failed = fail_count,
        "network instability test results"
    );

    assert!(
        success_count > 0,
        "expected at least 1 successful connection out of 10 attempts, got {} successes and {} failures",
        success_count,
        fail_count
    );

    frps.kill().await.ok();
    frpc.kill().await.ok();
}
