use std::sync::Arc;

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, AsyncReadExt};
use tokio::sync::broadcast;
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;

use crate::proxy::{join, ProxyStats};
use crate::vhost;

/// Run a TCP proxy server.
pub(super) async fn run_tcp_proxy(
    name: String,
    listen_addr: String,
    local_addr: String,
    shutdown_tx: broadcast::Sender<()>,
    stats: Arc<ProxyStats>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(&listen_addr).await?;
    let mut shutdown_rx = shutdown_tx.subscribe();

    tracing::info!(
        proxy = %name,
        listen = %listen_addr,
        target = %local_addr,
        "tcp proxy listening"
    );

    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((client_conn, peer_addr)) => {
                        tracing::info!(proxy = %name, peer = %peer_addr, "accepted");

                        stats.active_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        stats.total_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

                        let target_addr = local_addr.clone();
                        let proxy_name = name.clone();
                        let stats = stats.clone();

                        tokio::spawn(async move {
                            match tokio::net::TcpStream::connect(&target_addr).await {
                                Ok(local_conn) => {
                                    let result = join(client_conn, local_conn).await;
                                    if let Err(e) = result {
                                        tracing::error!(proxy = %proxy_name, error = %e, "join error");
                                    }
                                }
                                Err(e) => {
                                    tracing::error!(proxy = %proxy_name, target = %target_addr, error = %e, "connect failed");
                                }
                            }
                            stats.active_connections.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                        });
                    }
                    Err(e) => {
                        tracing::error!(proxy = %name, error = %e, "accept failed");
                    }
                }
            }
            _ = shutdown_rx.recv() => {
                tracing::info!(proxy = %name, "shutdown signal received");
                break;
            }
        }
    }

    tracing::info!(proxy = %name, "tcp proxy stopped");
    Ok(())
}

/// Run a UDP proxy server.
pub(super) async fn run_udp_proxy(
    name: String,
    listen_addr: String,
    local_addr: String,
    shutdown_tx: broadcast::Sender<()>,
    stats: Arc<ProxyStats>,
) -> anyhow::Result<()> {
    use std::net::SocketAddr;

    let socket = tokio::net::UdpSocket::bind(&listen_addr).await?;
    let mut shutdown_rx = shutdown_tx.subscribe();

    let local_socket = tokio::net::UdpSocket::bind("0.0.0.0:0").await?;
    local_socket.connect(&local_addr).await?;

    tracing::info!(
        proxy = %name,
        listen = %listen_addr,
        target = %local_addr,
        "udp proxy listening"
    );

    let mut client_buf = vec![0u8; 65535];
    let mut local_buf = vec![0u8; 65535];
    let mut client_addr: Option<SocketAddr> = None;

    loop {
        tokio::select! {
            result = socket.recv_from(&mut client_buf) => {
                match result {
                    Ok((len, peer_addr)) => {
                        client_addr = Some(peer_addr);
                        stats.bytes_received.fetch_add(len as u64, std::sync::atomic::Ordering::Relaxed);

                        if let Err(e) = local_socket.send(&client_buf[..len]).await {
                            tracing::error!(proxy = %name, error = %e, "send to local failed");
                        }
                    }
                    Err(e) => {
                        tracing::error!(proxy = %name, error = %e, "recv failed");
                    }
                }
            }
            result = local_socket.recv(&mut local_buf) => {
                match result {
                    Ok(len) => {
                        stats.bytes_sent.fetch_add(len as u64, std::sync::atomic::Ordering::Relaxed);

                        if let Some(addr) = client_addr {
                            if let Err(e) = socket.send_to(&local_buf[..len], addr).await {
                                tracing::error!(proxy = %name, error = %e, "send to client failed");
                            }
                        }
                    }
                    Err(e) => {
                        tracing::error!(proxy = %name, error = %e, "recv from local failed");
                    }
                }
            }
            _ = shutdown_rx.recv() => {
                tracing::info!(proxy = %name, "shutdown signal received");
                break;
            }
        }
    }

    tracing::info!(proxy = %name, "udp proxy stopped");
    Ok(())
}

/// Run an HTTP proxy server.
#[allow(dead_code)]
pub(super) async fn run_http_proxy(
    name: String,
    listen_addr: String,
    local_addr: String,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
    shutdown_tx: broadcast::Sender<()>,
    stats: Arc<ProxyStats>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(&listen_addr).await?;
    let mut shutdown_rx = shutdown_tx.subscribe();

    tracing::info!(
        proxy = %name,
        listen = %listen_addr,
        target = %local_addr,
        "http proxy listening"
    );

    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((client_conn, peer_addr)) => {
                        tracing::debug!(proxy = %name, peer = %peer_addr, "http connection accepted");

                        stats.active_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        stats.total_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

                        let http_routes = http_routes.clone();
                        let proxy_name = name.clone();
                        let stats = stats.clone();

                        tokio::spawn(async move {
                            if let Err(e) = handle_vhost_http_connection(client_conn, http_routes).await {
                                tracing::error!(proxy = %proxy_name, error = %e, "vhost http proxy error");
                            }
                            stats.active_connections.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                        });
                    }
                    Err(e) => {
                        tracing::error!(proxy = %name, error = %e, "accept failed");
                    }
                }
            }
            _ = shutdown_rx.recv() => {
                tracing::info!(proxy = %name, "shutdown signal received");
                break;
            }
        }
    }

    tracing::info!(proxy = %name, "http proxy stopped");
    Ok(())
}

/// Handle vhost HTTP connection - extract Host header and route to appropriate proxy.
#[allow(dead_code)]
async fn handle_vhost_http_connection<S>(
    mut client_conn: S,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
) -> anyhow::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    // Extract Host header from HTTP request
    let (host, buffer) = vhost::extract_host_from_http_header(&mut client_conn).await?;

    tracing::debug!(host = %host, "extracted host from HTTP request");

    // Route to local address
    let local_addr = {
        let routes = http_routes.read().await;
        if let Some((local_ip, local_port)) = routes.route(&host) {
            format!("{local_ip}:{local_port}")
        } else {
            tracing::warn!(host = %host, "no route found for host");
            return Ok(());
        }
    };

    tracing::debug!(host = %host, local_addr = %local_addr, "routing to local service");

    // Connect to local service
    let mut local_conn = tokio::net::TcpStream::connect(&local_addr).await?;

    // Send the buffered data first (the HTTP request we already read)
    local_conn.write_all(&buffer).await?;

    join(client_conn, local_conn).await
}

/// Run a WebSocket proxy server.
pub(super) async fn run_websocket_proxy(
    name: String,
    listen_addr: String,
    local_addr: String,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
    shutdown_tx: broadcast::Sender<()>,
    stats: Arc<ProxyStats>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(&listen_addr).await?;
    let mut shutdown_rx = shutdown_tx.subscribe();

    tracing::info!(
        proxy = %name,
        listen = %listen_addr,
        target = %local_addr,
        "websocket proxy listening"
    );

    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((stream, peer_addr)) => {
                        tracing::debug!(proxy = %name, peer = %peer_addr, "websocket connection accepted");

                        stats.active_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        stats.total_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

                        let http_routes = http_routes.clone();
                        let proxy_name = name.clone();
                        let stats = stats.clone();
                        let local_addr = local_addr.clone();

                        tokio::spawn(async move {
                            if let Err(e) = handle_websocket_connection(stream, http_routes, local_addr).await {
                                tracing::error!(proxy = %proxy_name, error = %e, "websocket proxy error");
                            }
                            stats.active_connections.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                        });
                    }
                    Err(e) => {
                        tracing::error!(proxy = %name, error = %e, "accept failed");
                    }
                }
            }
            _ = shutdown_rx.recv() => {
                tracing::info!(proxy = %name, "shutdown signal received");
                break;
            }
        }
    }

    tracing::info!(proxy = %name, "websocket proxy stopped");
    Ok(())
}

/// Handle a WebSocket connection - upgrade, extract Host header, route to local service.
async fn handle_websocket_connection<S>(
    stream: S,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
    default_local_addr: String,
) -> anyhow::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    use futures_util::stream::StreamExt;
    use futures_util::sink::SinkExt;
    use tokio_tungstenite::tungstenite::Message;

    let ws_stream = accept_async(stream).await?;
    let (mut ws_sender, mut ws_receiver) = ws_stream.split();

    let (_host, local_addr) = {
        let routes = http_routes.read().await;
        if let Some((local_ip, local_port)) = routes.route("*") {
            (String::new(), format!("{local_ip}:{local_port}"))
        } else {
            (String::new(), default_local_addr.clone())
        }
    };

    let local_conn = tokio::net::TcpStream::connect(&local_addr).await?;
    let (mut local_reader, mut local_writer) = tokio::io::split(local_conn);

    let ws_to_local = async move {
        loop {
            let msg = tokio::select! {
                m = ws_receiver.next() => {
                    match m {
                        Some(Ok(m)) => m,
                        Some(Err(e)) => {
                            tracing::debug!(error = %e, "websocket receive error");
                            break;
                        }
                        None => break,
                    }
                }
                () = tokio::time::sleep(tokio::time::Duration::from_secs(30)) => break,
            };

            match msg {
                Message::Text(text) => {
                    if local_writer.write_all(text.as_bytes()).await.is_err() {
                        break;
                    }
                }
                Message::Binary(data) => {
                    if local_writer.write_all(&data).await.is_err() {
                        break;
                    }
                }
                Message::Close(_) => {
                    break;
                }
                _ => {}
            }
        }
        let _ = local_writer.shutdown().await;
    };

    let local_to_ws = async move {
        let mut buf = vec![0u8; 8192];
        while let Ok(n) = local_reader.read(&mut buf).await {
            if n == 0 {
                break;
            }
            if ws_sender.send(Message::Binary(buf[..n].to_vec().into())).await.is_err() {
                break;
            }
        }
        let _ = ws_sender.close().await;
    };

    let _ = tokio::join!(ws_to_local, local_to_ws);

    Ok(())
}
