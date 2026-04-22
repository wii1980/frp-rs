use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncWriteExt, AsyncReadExt};
use tokio::net::TcpListener;
use crate::control_manager::ControlManager;
use crate::proxy::join;
use crate::proxy_registry::ProxyRegistry;
use crate::vhost;
use frp_common::msg;

pub(super) async fn run_vhost_http_listener(
    port: u16,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
    cm: Arc<ControlManager>,
    pr: Arc<ProxyRegistry>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(format!("0.0.0.0:{port}")).await?;

    tracing::info!(port = port, "vhost http listener started");

    loop {
        match listener.accept().await {
            Ok((conn, peer_addr)) => {
                tracing::debug!(peer = %peer_addr, "vhost http connection");

                let routes = http_routes.clone();
                let cm = cm.clone();
                let pr = pr.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_vhost_http_conn(conn, routes, cm, pr).await {
                        tracing::warn!(peer = %peer_addr, error = %e, "vhost http connection closed");
                    }
                });
            }
            Err(e) => {
                tracing::error!(error = %e, "vhost http accept failed");
            }
        }
    }
}

async fn handle_vhost_http_conn<S>(
    mut conn: S,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
    cm: Arc<ControlManager>,
    pr: Arc<ProxyRegistry>,
) -> anyhow::Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let (host, buffer) = vhost::extract_host_from_http_header(&mut conn).await?;

    let (proxy_name, _local_ip, _local_port) = {
        let routes = http_routes.read().await;
        if let Some(route) = routes.route(&host) {
            route
        } else {
            tracing::warn!(host = %host, "no route found");
            return Ok(());
        }
    };

    let run_id = pr.get_proxy_run_id(&proxy_name).ok_or_else(|| {
        anyhow::anyhow!("no run_id for proxy {proxy_name}")
    })?;

    let control = cm.get(&run_id).ok_or_else(|| {
        anyhow::anyhow!("control not found for run_id {run_id}")
    })?;

    let (work_conn_rx, request_result) = {
        let ctrl = control.read().await;
        (ctrl.work_conn_receiver(), ctrl.request_work_conn())
    };
    request_result.map_err(|e| anyhow::anyhow!("failed to request work conn: {e}"))?;

    let mut work_conn = {
        let mut rx = work_conn_rx.lock().await;
        match tokio::time::timeout(Duration::from_secs(10), rx.recv()).await {
            Ok(Some(conn)) => conn,
            Ok(None) => anyhow::bail!("work conn channel closed"),
            Err(_) => anyhow::bail!("timed out waiting for work conn"),
        }
    };

    let start = msg::StartWorkConn {
        proxy_name: Some(proxy_name.clone()),
        src_addr: None,
        dst_addr: None,
        src_port: None,
        dst_port: None,
        error: None,
    };
    msg::write_msg(&mut work_conn, msg::TYPE_START_WORK_CONN, &start).await?;

    work_conn.write_all(&buffer).await?;

    tracing::debug!(proxy = %proxy_name, "bridging HTTP vhost user<->work conn");
    if let Err(e) = join(conn, work_conn).await {
        tracing::debug!(proxy = %proxy_name, error = %e, "HTTP vhost join ended");
    }

    Ok(())
}

pub(super) async fn run_vhost_https_listener(
    port: u16,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
    tls_cert_file: String,
    tls_key_file: String,
    tls_ca_file: String,
    cm: Arc<ControlManager>,
    pr: Arc<ProxyRegistry>,
) -> anyhow::Result<()> {
    use frp_common::transport::tls as tls_transport;

    let server_config = tls_transport::new_server_tls_config(
        if tls_cert_file.is_empty() { None } else { Some(&tls_cert_file) },
        if tls_key_file.is_empty() { None } else { Some(&tls_key_file) },
        if tls_ca_file.is_empty() { None } else { Some(&tls_ca_file) },
    )
    .map_err(|e| anyhow::anyhow!("HTTPS TLS config error: {e}"))?;

    let tls_acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(server_config));
    let listener = TcpListener::bind(format!("0.0.0.0:{port}")).await?;

    tracing::info!(port = port, "vhost HTTPS listener started (TLS)");

    loop {
        match listener.accept().await {
            Ok((conn, peer_addr)) => {
                tracing::debug!(peer = %peer_addr, "vhost HTTPS connection");

                let routes = http_routes.clone();
                let acceptor = tls_acceptor.clone();
                let cm = cm.clone();
                let pr = pr.clone();

                tokio::spawn(async move {
                    match acceptor.accept(conn).await {
                        Ok(tls_stream) => {
                            if let Err(e) = handle_vhost_https_conn(tls_stream, routes, cm, pr).await {
                                tracing::warn!(peer = %peer_addr, error = %e, "vhost HTTPS connection closed");
                            }
                        }
                        Err(e) => {
                            tracing::warn!(peer = %peer_addr, error = %e, "TLS handshake failed");
                        }
                    }
                });
            }
            Err(e) => {
                tracing::error!(error = %e, "vhost HTTPS accept failed");
            }
        }
    }
}

async fn handle_vhost_https_conn(
    mut tls_stream: tokio_rustls::server::TlsStream<tokio::net::TcpStream>,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
    cm: Arc<ControlManager>,
    pr: Arc<ProxyRegistry>,
) -> anyhow::Result<()> {
    let server_name = tls_stream
        .get_ref()
        .1
        .server_name()
        .map(std::string::ToString::to_string)
        .unwrap_or_default();

    tracing::debug!(sni = %server_name, "extracted SNI from HTTPS connection");

    let (host, buffer) = vhost::extract_host_from_http_header(&mut tls_stream).await?;

    let (proxy_name, _local_ip, _local_port) = {
        let routes = http_routes.read().await;
        if let Some(route) = routes.route(&host) {
            route
        } else {
            tracing::warn!(host = %host, sni = %server_name, "no route found for host");
            return Ok(());
        }
    };

    let run_id = pr.get_proxy_run_id(&proxy_name).ok_or_else(|| {
        anyhow::anyhow!("no run_id for proxy {proxy_name}")
    })?;

    let control = cm.get(&run_id).ok_or_else(|| {
        anyhow::anyhow!("control not found for run_id {run_id}")
    })?;

    let (work_conn_rx, request_result) = {
        let ctrl = control.read().await;
        (ctrl.work_conn_receiver(), ctrl.request_work_conn())
    };
    request_result.map_err(|e| anyhow::anyhow!("failed to request work conn: {e}"))?;

    let mut work_conn = {
        let mut rx = work_conn_rx.lock().await;
        match tokio::time::timeout(Duration::from_secs(10), rx.recv()).await {
            Ok(Some(conn)) => conn,
            Ok(None) => anyhow::bail!("work conn channel closed"),
            Err(_) => anyhow::bail!("timed out waiting for work conn"),
        }
    };

    let start = msg::StartWorkConn {
        proxy_name: Some(proxy_name.clone()),
        src_addr: None,
        dst_addr: None,
        src_port: None,
        dst_port: None,
        error: None,
    };
    msg::write_msg(&mut work_conn, msg::TYPE_START_WORK_CONN, &start).await?;

    work_conn.write_all(&buffer).await?;

    tracing::debug!(proxy = %proxy_name, "bridging HTTPS vhost user<->work conn");
    if let Err(e) = join(tls_stream, work_conn).await {
        tracing::debug!(proxy = %proxy_name, error = %e, "HTTPS vhost join ended");
    }

    Ok(())
}

fn parse_connect_host(request: &str) -> anyhow::Result<String> {
    let first_line = request.lines().next().unwrap_or("");
    let parts: Vec<&str> = first_line.split_whitespace().collect();
    if parts.len() < 2 || parts[0].to_uppercase() != "CONNECT" {
        anyhow::bail!("not a valid CONNECT request: {first_line}");
    }
    let host = parts[1];
    Ok(host.split(':').next().unwrap_or(host).to_string())
}

pub(super) async fn run_tcpmux_http_connect_listener(
    port: u16,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
    passthrough: bool,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(format!("0.0.0.0:{port}")).await?;
    tracing::info!(port = port, "tcpmux httpconnect listener started");

    loop {
        match listener.accept().await {
            Ok((conn, peer_addr)) => {
                tracing::debug!(peer = %peer_addr, "tcpmux connection accepted");
                let routes = http_routes.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_tcpmux_http_connect_conn(conn, routes, passthrough).await {
                        tracing::warn!(peer = %peer_addr, error = %e, "tcpmux connection error");
                    }
                });
            }
            Err(e) => {
                tracing::error!(error = %e, "tcpmux accept failed");
            }
        }
    }
}

async fn handle_tcpmux_http_connect_conn<S>(
    mut conn: S,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
    passthrough: bool,
) -> anyhow::Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let mut buf = vec![0u8; 4096];
    let n = conn.read(&mut buf).await?;
    if n == 0 {
        return Ok(());
    }

    let request = String::from_utf8_lossy(&buf[..n]);
    let host = parse_connect_host(&request)?;

    tracing::debug!(host = %host, "tcpmux CONNECT request parsed");

    let local_addr = {
        let routes = http_routes.read().await;
        if let Some((_proxy_name, ip, port)) = routes.route(&host) {
            format!("{ip}:{port}")
        } else {
            tracing::warn!(host = %host, "no tcpmux route found for host");
            conn.write_all(b"HTTP/1.1 404 Not Found\r\n\r\n").await?;
            return Ok(());
        }
    };

    if passthrough {
        let local_conn = tokio::net::TcpStream::connect(&local_addr).await?;
        let mut local_conn_writable = local_conn;
        local_conn_writable.write_all(&buf[..n]).await?;
        crate::proxy::join(conn, local_conn_writable).await?;
    } else {
        conn.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n").await?;
        let local_conn = tokio::net::TcpStream::connect(&local_addr).await?;
        crate::proxy::join(conn, local_conn).await?;
    }

    Ok(())
}
