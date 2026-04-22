mod common;

use std::collections::HashSet;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;
use tokio::time::timeout;

use common::{allocate_port, bin_path, wait_for_port, wait_for_proxy_ready, TempFiles};

#[derive(Debug)]
struct Ports {
    frps: u16,
    proxy: u16,
    echo1: u16,
    echo2: u16,
}

impl Ports {
    fn allocate() -> Self {
        Self {
            frps: allocate_port(),
            proxy: allocate_port(),
            echo1: allocate_port(),
            echo2: allocate_port(),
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

async fn start_frpc_lb(
    tag: &str,
    client_name: &str,
    proxy_name: &str,
    local_port: u16,
    remote_port: u16,
    server_port: u16,
    group: &str,
    group_key: &str,
    tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {server_port}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "{proxy_name}"
type = "tcp"
local_ip = "127.0.0.1"
local_port = {local_port}
remote_port = {remote_port}
load_balancer.group = "{group}"
load_balancer.group_key = "{group_key}"
"#,
        server_port = server_port,
        proxy_name = proxy_name,
        local_port = local_port,
        remote_port = remote_port,
        group = group,
        group_key = group_key,
    );
    let path = config_path(tag, client_name);
    tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    Ok(child)
}

async fn start_identified_echo_server(port: u16, id: &str) -> JoinHandle<()> {
    let id = id.to_string();
    tokio::spawn(async move {
        let listener = TcpListener::bind(format!("127.0.0.1:{port}"))
            .await
            .unwrap();
        loop {
            if let Ok((stream, _)) = listener.accept().await {
                let id = id.clone();
                tokio::spawn(async move {
                    let (reader, mut writer) = stream.into_split();
                    let mut reader = BufReader::new(reader);
                    let mut line = String::new();
                    loop {
                        line.clear();
                        match reader.read_line(&mut line).await {
                            Ok(0) => break,
                            Ok(_) => {
                                let resp = format!("{}-{}\n", id, line.trim());
                                writer.write_all(resp.as_bytes()).await.ok();
                                writer.flush().await.ok();
                            }
                            Err(_) => break,
                        }
                    }
                });
            }
        }
    })
}

async fn send_and_receive(proxy_port: u16, msg: &str) -> String {
    let mut stream = timeout(
        Duration::from_secs(5),
        TcpStream::connect(format!("127.0.0.1:{proxy_port}")),
    )
    .await
    .expect("connect timeout")
    .expect("connect failed");

    stream
        .write_all(format!("{msg}\n").as_bytes())
        .await
        .expect("write failed");

    let mut buf = vec![0u8; 256];
    let n = timeout(Duration::from_secs(5), stream.read(&mut buf))
        .await
        .expect("read timeout")
        .expect("read failed");

    String::from_utf8_lossy(&buf[..n]).trim().to_string()
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_load_balancer_group_e2e() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let tag = "lb_group_e2e";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting load balancer group E2E test");

    let echo1 = start_identified_echo_server(ports.echo1, "backend-1").await;
    wait_for_port(ports.echo1).await;
    let echo2 = start_identified_echo_server(ports.echo2, "backend-2").await;
    wait_for_port(ports.echo2).await;

    let mut frps =
        start_frps(tag, &ports, &mut tmp)
            .await
            .expect("failed to start frps");

    let mut frpc1 = start_frpc_lb(
        tag,
        "frpc1",
        "lb-backend-1",
        ports.echo1,
        ports.proxy,
        ports.frps,
        "test-lb",
        "secret-key",
        &mut tmp,
    )
    .await
    .expect("failed to start frpc1");

    let mut frpc2 = start_frpc_lb(
        tag,
        "frpc2",
        "lb-backend-2",
        ports.echo2,
        ports.proxy,
        ports.frps,
        "test-lb",
        "secret-key",
        &mut tmp,
    )
    .await
    .expect("failed to start frpc2");

    wait_for_proxy_ready(ports.proxy, "PROBE\r\n", 15).await;
    tokio::time::sleep(Duration::from_secs(2)).await;

    let mut backends_hit: HashSet<String> = HashSet::new();
    let num_requests = 8;

    for i in 0..num_requests {
        let resp = send_and_receive(ports.proxy, &format!("req-{i}")).await;
        tracing::info!(request = i, response = %resp, "received response");

        let backend_id = resp.split('-').take(2).collect::<Vec<_>>().join("-");
        backends_hit.insert(backend_id);
    }

    tracing::info!(?backends_hit, "backends hit during test");

    assert!(
        backends_hit.len() >= 2,
        "expected both backends to be hit, but only got: {:?}",
        backends_hit,
    );

    tracing::info!("cleaning up processes");
    frpc1.kill().await.ok();
    frpc2.kill().await.ok();
    frps.kill().await.ok();
    echo1.abort();
    echo2.abort();

    tracing::info!("Load balancer group E2E test completed successfully");
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_load_balancer_group_key_mismatch() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut tmp = TempFiles::new();
    let tag = "lb_key_mismatch";
    let ports = Ports::allocate();
    tracing::info!(?ports, "Starting load balancer group_key mismatch test");

    let echo1 = start_identified_echo_server(ports.echo1, "backend-1").await;
    wait_for_port(ports.echo1).await;
    let echo2 = start_identified_echo_server(ports.echo2, "backend-2").await;
    wait_for_port(ports.echo2).await;

    let mut frps =
        start_frps(tag, &ports, &mut tmp)
            .await
            .expect("failed to start frps");

    let mut frpc1 = start_frpc_lb(
        tag,
        "frpc1",
        "lb-backend-1",
        ports.echo1,
        ports.proxy,
        ports.frps,
        "test-lb",
        "key-a",
        &mut tmp,
    )
    .await
    .expect("failed to start frpc1");

    let mut frpc2 = start_frpc_lb(
        tag,
        "frpc2",
        "lb-backend-2",
        ports.echo2,
        ports.proxy,
        ports.frps,
        "test-lb",
        "key-b",
        &mut tmp,
    )
    .await
    .expect("failed to start frpc2");

    wait_for_proxy_ready(ports.proxy, "PROBE\r\n", 15).await;
    tokio::time::sleep(Duration::from_secs(2)).await;

    let mut backends_hit: HashSet<String> = HashSet::new();
    let num_requests = 6;

    for i in 0..num_requests {
        let resp = send_and_receive(ports.proxy, &format!("req-{i}")).await;
        tracing::info!(request = i, response = %resp, "received response");

        let backend_id = resp.split('-').take(2).collect::<Vec<_>>().join("-");
        backends_hit.insert(backend_id);
    }

    tracing::info!(?backends_hit, "backends hit during test");

    assert!(
        backends_hit.len() == 1,
        "expected only ONE backend to respond (no load balancing with mismatched keys), but got: {:?}",
        backends_hit,
    );

    tracing::info!("cleaning up processes");
    frpc1.kill().await.ok();
    frpc2.kill().await.ok();
    frps.kill().await.ok();
    echo1.abort();
    echo2.abort();

    tracing::info!("Load balancer group_key mismatch test completed successfully");
}
