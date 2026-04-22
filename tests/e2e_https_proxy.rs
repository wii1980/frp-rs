mod common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::process::{Child, Command};
use tokio::time::timeout;

use common::{allocate_port, bin_path, wait_for_port, TempFiles};

#[derive(Debug)]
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

    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while tokio::time::Instant::now() < deadline {
        if let Ok(stream) = tokio::net::TcpStream::connect(format!("127.0.0.1:{vhost_port}")).await {
            let root_store = {
                let mut store = rustls::RootCertStore::empty();
                let mut pem = ca_cert_pem.as_slice();
                for cert in rustls_pemfile::certs(&mut pem)
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap()
                {
                    store.add(cert).unwrap();
                }
                store
            };
            let config = rustls::ClientConfig::builder()
                .with_root_certificates(root_store)
                .with_no_client_auth();
            let connector = tokio_rustls::TlsConnector::from(Arc::new(config));

            let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
            if let Ok(mut tls_stream) = connector.connect(server_name, stream).await {
                let request = format!("GET /__ready HTTP/1.1\r\nHost: {domain}\r\nConnection: close\r\n\r\n");
                if tls_stream.write_all(request.as_bytes()).await.is_err() {
                    continue;
                }
                let mut buf = [0u8; 256];
                match tokio::time::timeout(Duration::from_millis(500), tls_stream.read(&mut buf)).await {
                    Ok(Ok(n)) if n > 0 => {
                        return;
                    }
                    _ => continue,
                }
            }
        }

        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!(
        "HTTPS proxy not ready after 15s (vhost={vhost_port}, domain={domain})"
    );
}

async fn https_get(vhost_port: u16, host: &str) -> (u16, String) {
    let ca_cert_pem = std::fs::read(certs_dir().join("ca.crt")).expect("failed to read CA cert");
    let root_store = {
        let mut store = rustls::RootCertStore::empty();
        for cert in rustls_pemfile::certs(&mut ca_cert_pem.as_slice())
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
        {
            store.add(cert).unwrap();
        }
        store
    };
    let config = rustls::ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(config));

    let stream = tokio::net::TcpStream::connect(format!("127.0.0.1:{vhost_port}"))
        .await
        .expect("TCP connect failed");
    let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let mut tls_stream = connector.connect(server_name, stream)
        .await
        .expect("TLS handshake failed");

    let request = format!("GET / HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
    tls_stream.write_all(request.as_bytes()).await.expect("write failed");
    tls_stream.flush().await.expect("flush failed");

    let mut response = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        match timeout(Duration::from_secs(5), tls_stream.read(&mut buf)).await {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => response.extend_from_slice(&buf[..n]),
            Ok(Err(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Ok(Err(e)) => panic!("read failed: {e}"),
            Err(_) => break,
        }
    }

    let resp_str = String::from_utf8_lossy(&response).to_string();
    let status_code = resp_str
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or(0);
    let body = resp_str.split("\r\n\r\n").nth(1).unwrap_or("").to_string();

    (status_code, body)
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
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

    let (status, body) = https_get(ports.vhost_https, "test.example.com").await;

    assert!(
        status == 200,
        "expected 200 OK, got {status}, body: {body}"
    );
    assert_eq!(body, "OK", "expected body 'OK', got '{body}'");

    tracing::info!("HTTPS proxy basic test completed successfully");

    frps.kill().await.ok();
    frpc.kill().await.ok();
    http_handle.abort();
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_https_proxy_multiple_domains() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("info")
        .try_init();

    tracing::info!("Starting HTTPS proxy E2E test");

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

    tracing::info!("Testing multiple domain routing");

    let (status_a, body_a) = https_get(ports.vhost_https, "a.example.com").await;
    assert!(
        status_a == 200,
        "a.example.com: expected 200 OK, got {status_a}, body: {body_a}"
    );
    assert_eq!(body_a, "OK", "a.example.com: expected body 'OK', got '{body_a}'");

    let (status_b, body_b) = https_get(ports.vhost_https, "b.example.com").await;
    assert!(
        status_b == 200,
        "b.example.com: expected 200 OK, got {status_b}, body: {body_b}"
    );
    assert_eq!(body_b, "OK", "b.example.com: expected body 'OK', got '{body_b}'");

    tracing::info!("Multiple domain HTTPS proxy test completed successfully");

    frps.kill().await.ok();
    frpc1.kill().await.ok();
    frpc2.kill().await.ok();
    http_handle.abort();
}
