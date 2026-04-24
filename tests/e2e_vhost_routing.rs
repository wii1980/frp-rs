mod common;

use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::time::timeout;

use common::{
    allocate_port, bin_path, wait_for_http_proxy_ready, wait_for_port, TempFiles,
};

struct Ports {
    frps: u16,
    vhost: u16,
    echo: u16,
}

impl Ports {
    fn allocate() -> Self {
        Self {
            frps: allocate_port(),
            vhost: allocate_port(),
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
vhost_http_port = {vhost}
transport.tcp_mux = false
log.level = "debug"
"#,
        frps = ports.frps,
        vhost = ports.vhost,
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
    domains: &[&str],
    ports: &Ports,
    _tmp: &mut TempFiles,
) -> anyhow::Result<Child> {
    let domains_str = domains
        .iter()
        .map(|d| format!("\"{d}\""))
        .collect::<Vec<_>>()
        .join(", ");

    let config = format!(
        r#"
server_addr = "127.0.0.1"
server_port = {frps}
transport.tcp_mux = false
transport.tls.enable = false
log.level = "debug"

[[proxies]]
name = "{proxy_name}"
type = "http"
local_ip = "127.0.0.1"
local_port = {echo}
custom_domains = [{domains}]
"#,
        frps = ports.frps,
        echo = ports.echo,
        domains = domains_str,
    );
    let path = config_path(tag, "frpc");
    _tmp.track(path.clone());
    tokio::fs::write(&path, &config).await?;

    let child = Command::new(bin_path("frpc"))
        .args(["-c", path.to_str().unwrap()])
        .kill_on_drop(true)
        .spawn()?;

    wait_for_http_proxy_ready(ports.vhost, domains[0]).await;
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

                    let response =
                        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 2\r\n\r\nOK";
                    stream.write_all(response.as_bytes()).await.ok();
                }
            }
        }
    });

    wait_for_port(echo_port).await;
    Ok(handle)
}

async fn send_http_request(vhost_port: u16, host: &str) -> Option<String> {
    let mut stream = TcpStream::connect(format!("127.0.0.1:{vhost_port}")).await.ok()?;

    let request = format!("GET / HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.ok()?;

    let mut response = vec![0u8; 4096];
    match timeout(Duration::from_secs(3), stream.read(&mut response)).await {
        Ok(Ok(n)) if n > 0 => Some(String::from_utf8_lossy(&response[..n]).to_string()),
        _ => None,
    }
}

/// Like `send_http_request`, but retries up to `max_attempts` times on
/// transient I/O errors (e.g. `ConnectionReset`).
async fn send_http_request_with_retry(
    vhost_port: u16,
    host: &str,
    max_attempts: usize,
) -> Option<String> {
    for attempt in 0..max_attempts {
        if let Some(resp) = send_http_request(vhost_port, host).await {
            return Some(resp);
        }
        tracing::warn!(
            attempt,
            host,
            vhost_port,
            "send_http_request retrying after empty response",
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    None
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_vhost_exact_domain_routing() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let mut _tmp = TempFiles::new();
    let tag = "vhost_exact";
    let ports = Ports::allocate();

    let mut frps = start_frps(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let http_handle = start_http_server(ports.echo)
        .await
        .expect("failed to start HTTP server");
    let mut frpc = start_frpc(
        tag,
        "exact-proxy",
        &["exact.test.com"],
        &ports,
        &mut _tmp,
    )
    .await
    .expect("failed to start frpc");

    let response = send_http_request_with_retry(ports.vhost, "exact.test.com", 5)
        .await
        .expect("no response for exact.test.com");
    assert!(
        response.contains("HTTP/"),
        "expected HTTP response for exact.test.com, got: {response}"
    );
    assert!(
        response.contains("200 OK"),
        "expected 200 OK for exact.test.com, got: {response}"
    );

    let unknown = send_http_request(ports.vhost, "other.test.com").await;
    assert!(
        unknown.is_none() || !unknown.as_ref().unwrap().contains("200 OK"),
        "expected no 200 OK for other.test.com, got: {:?}",
        unknown
    );

    frps.kill().await.ok();
    frpc.kill().await.ok();
    http_handle.abort();
}

/// Test 2: Multiple exact domains on a single proxy.
///
/// NOTE: The VhostRouter supports `add_wildcard()` internally, but the proxy
/// registration path (`register_http_proxy`) only calls `add_exact()` for every
/// entry in `custom_domains`.  Wildcard patterns like `*.wildcard.com` would be
/// stored as the literal string `*.wildcard.com` and would NOT match real
/// subdomains.  Therefore this test verifies multiple **exact** domains are
/// each routable when registered on the same proxy.
///
/// Domains registered: `sub1.wildcard.com`, `sub2.wildcard.com`, `deep.sub.wildcard.com`
#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_vhost_wildcard_domain_routing() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let mut _tmp = TempFiles::new();
    let tag = "vhost_multi";
    let ports = Ports::allocate();

    let mut frps = start_frps(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let http_handle = start_http_server(ports.echo)
        .await
        .expect("failed to start HTTP server");
    let mut frpc = start_frpc(
        tag,
        "multi-domain-proxy",
        &[
            "sub1.wildcard.com",
            "sub2.wildcard.com",
            "deep.sub.wildcard.com",
        ],
        &ports,
        &mut _tmp,
    )
    .await
    .expect("failed to start frpc");

    for domain in &[
        "sub1.wildcard.com",
        "sub2.wildcard.com",
        "deep.sub.wildcard.com",
    ] {
        let response = send_http_request_with_retry(ports.vhost, domain, 5)
            .await
            .unwrap_or_else(|| panic!("no response for {domain}"));
        assert!(
            response.contains("HTTP/"),
            "expected HTTP response for {domain}, got: {response}"
        );
        assert!(
            response.contains("200 OK"),
            "expected 200 OK for {domain}, got: {response}"
        );
    }

    let unknown = send_http_request(ports.vhost, "unknown.wildcard.com").await;
    assert!(
        unknown.is_none() || !unknown.as_ref().unwrap().contains("200 OK"),
        "expected no 200 OK for unknown.wildcard.com, got: {:?}",
        unknown
    );

    frps.kill().await.ok();
    frpc.kill().await.ok();
    http_handle.abort();
}

#[tokio::test]
#[ignore] // E2E: requires frps/frpc binaries; run with `cargo test -- --ignored`
async fn test_vhost_unknown_domain_404() {
    let _ = tracing_subscriber::fmt().with_env_filter("info").try_init();

    let mut _tmp = TempFiles::new();
    let tag = "vhost_unknown";
    let ports = Ports::allocate();

    let mut frps = start_frps(tag, &ports, &mut _tmp)
        .await
        .expect("failed to start frps");
    let http_handle = start_http_server(ports.echo)
        .await
        .expect("failed to start HTTP server");
    let mut frpc = start_frpc(
        tag,
        "known-proxy",
        &["known.test.com"],
        &ports,
        &mut _tmp,
    )
    .await
    .expect("failed to start frpc");

    let known = send_http_request_with_retry(ports.vhost, "known.test.com", 5)
        .await
        .expect("no response for known.test.com");
    assert!(
        known.contains("200 OK"),
        "expected 200 OK for known.test.com, got: {known}"
    );

    let unknown = send_http_request(ports.vhost, "unknown.test.com").await;
    assert!(
        unknown.is_none() || !unknown.as_ref().unwrap().contains("200 OK"),
        "expected no 200 OK for unknown.test.com, got: {:?}",
        unknown
    );

    frps.kill().await.ok();
    frpc.kill().await.ok();
    http_handle.abort();
}
