mod common;

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::process::{Child, Command};
use tokio::time::timeout;

use common::{allocate_port, bin_path, wait_for_port, TempFiles};

struct Ports {
    frps: u16,
    vhost_https: u16,
    echo: u16,
}

impl Ports {
    fn allocate() -> Self {
        Self {
            frps: allocate_port(),
            vhost_https: allocate_port(),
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
vhost_https_port = {vhost_https}
transport.tls.force = true
transport.tls.cert_file = "{server_cert}"
transport.tls.key_file = "{server_key}"
transport.tcp_mux = false
log.level = "debug"
"#,
        frps = ports.frps,
        vhost_https = ports.vhost_https,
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
    proxy_name: &str,
    domain: &str,
    ports: &Ports,
    _tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let ca_cert = certs_dir().join("ca.crt").to_str().unwrap().to_string();

    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = true
transport.tls.disable_custom_tls_first_byte = true
transport.tls.trusted_ca_file = "{ca_cert}"
log.level = "debug"

[[proxies]]
name = "{proxy_name}"
type = "https"
local_ip = "127.0.0.1"
local_port = {echo}
custom_domains = ["{domain}"]
"#,
        frps = ports.frps,
        echo = ports.echo,
    );
    let path = config_path(tag, "frpc");
    _tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_https_proxy_ready(ports.vhost_https, domain).await;
    Ok(child)
}

async fn start_http_server(echo_port: u16) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let addr: SocketAddr = format!("127.0.0.1:{echo_port}").parse()?;

    let handle = tokio::spawn(async move {
        let listener = TcpListener::bind(addr).await.unwrap();
        tracing::info!(http_server = %addr, "HTTP test server started");

        loop {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                if let Ok(n) = stream.read(&mut buf).await {
                    let request = String::from_utf8_lossy(&buf[..n]);
                    tracing::debug!(request = %request, "received HTTP request");

                    let response = "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 2\r\n\r\nOK";
                    stream.write_all(response.as_bytes()).await.ok();
                }
            }
        }
    });

    wait_for_port(echo_port).await;
    Ok(handle)
}

async fn wait_for_https_proxy_ready(vhost_port: u16, domain: &str) {
    let ca_cert_pem = std::fs::read(certs_dir().join("ca.crt")).expect("failed to read CA cert");
    let ca_cert = reqwest::Certificate::from_pem(&ca_cert_pem)
        .expect("failed to parse CA cert");

    let client = reqwest::ClientBuilder::new()
        .add_root_certificate(ca_cert)
        .build()
        .expect("failed to build reqwest client");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while tokio::time::Instant::now() < deadline {
        let url = format!("https://127.0.0.1:{vhost_port}/__ready");
        let result = client
            .get(&url)
            .header("Host", domain)
            .timeout(Duration::from_secs(2))
            .send()
            .await;

        if let Ok(resp) = result {
            if resp.status().is_success() {
                return;
            }
        }

        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!(
        "HTTPS proxy not ready after 10s (vhost={vhost_port}, domain={domain})"
    );
}

fn https_client() -> reqwest::Client {
    let ca_cert_pem = std::fs::read(certs_dir().join("ca.crt")).expect("failed to read CA cert");
    let ca_cert = reqwest::Certificate::from_pem(&ca_cert_pem)
        .expect("failed to parse CA cert");
    reqwest::ClientBuilder::new()
        .add_root_certificate(ca_cert)
        .build()
        .expect("failed to build reqwest client")
}

#[tokio::test]
#[ignore]
async fn test_https_proxy_basic() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Starting HTTPS proxy E2E test");

    let mut _tmp = TempFiles::new();
    let tag = "https_basic";
    let ports = Ports::allocate();

    let mut frps = start_frps(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let http_handle = start_http_server(ports.echo)
        .await
        .expect("failed to start HTTP server");
    let mut frpc = start_frpc(tag, "test-https", "test.example.com", &ports, &mut _tmp)
        .await
        .expect("failed to start frpc");

    let client = https_client();

    let url = format!("https://127.0.0.1:{}/", ports.vhost_https);
    let response = timeout(
        Duration::from_secs(5),
        client.get(&url).header("Host", "test.example.com").send(),
    )
    .await
    .expect("request timed out")
    .expect("request failed");

    let status = response.status();
    let body = response.text().await.expect("failed to read body");

    assert!(
        status.is_success(),
        "expected 200 OK, got {status}, body: {body}"
    );
    assert_eq!(body, "OK", "expected body 'OK', got '{body}'");

    tracing::info!("HTTPS proxy basic test completed successfully");

    frps.kill().await.ok();
    frpc.kill().await.ok();
    http_handle.abort();
}

#[tokio::test]
#[ignore]
async fn test_https_proxy_multiple_domains() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    let mut _tmp = TempFiles::new();
    let tag = "https_multi";
    let ports = Ports::allocate();

    let mut frps = start_frps(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let http_handle = start_http_server(ports.echo)
        .await
        .expect("failed to start HTTP server");

    let mut frpc1 = start_frpc(
        "https_multi_a",
        "test-https-1",
        "a.example.com",
        &ports,
        &mut _tmp,
    )
    .await
    .expect("failed to start frpc1");
    let mut frpc2 = start_frpc(
        "https_multi_b",
        "test-https-2",
        "b.example.com",
        &ports,
        &mut _tmp,
    )
    .await
    .expect("failed to start frpc2");

    let client = https_client();

    tracing::info!("Testing multiple domain routing");

    let url_a = format!("https://127.0.0.1:{}/", ports.vhost_https);
    let response_a = timeout(
        Duration::from_secs(5),
        client.get(&url_a).header("Host", "a.example.com").send(),
    )
    .await
    .expect("request to a.example.com timed out")
    .expect("request to a.example.com failed");

    let status_a = response_a.status();
    let body_a = response_a.text().await.expect("failed to read body");
    assert!(
        status_a.is_success(),
        "a.example.com: expected 200 OK, got {status_a}, body: {body_a}"
    );
    assert_eq!(body_a, "OK", "a.example.com: expected body 'OK', got '{body_a}'");

    let response_b = timeout(
        Duration::from_secs(5),
        client.get(&url_a).header("Host", "b.example.com").send(),
    )
    .await
    .expect("request to b.example.com timed out")
    .expect("request to b.example.com failed");

    let status_b = response_b.status();
    let body_b = response_b.text().await.expect("failed to read body");
    assert!(
        status_b.is_success(),
        "b.example.com: expected 200 OK, got {status_b}, body: {body_b}"
    );
    assert_eq!(body_b, "OK", "b.example.com: expected body 'OK', got '{body_b}'");

    tracing::info!("Multiple domain HTTPS proxy test completed successfully");

    frps.kill().await.ok();
    frpc1.kill().await.ok();
    frpc2.kill().await.ok();
    http_handle.abort();
}
