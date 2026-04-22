use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, AsyncReadExt};
use tokio::sync::broadcast;
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;

use std::sync::atomic::Ordering;

use frp_common::msg;

use crate::control_manager::ControlManager;
use crate::proxy::{join, join_with_options, ProxyStats};
use crate::proxy_registry::TcpGroup;
use crate::vhost;

/// Run a TCP proxy whose backend is reached through a work connection opened
/// by the remote frp client in response to a `ReqWorkConn`.
///
/// External users connect to `listen_addr`. For each accepted user
/// connection we:
///
/// 1. Ask the control to open a new work conn (sends `ReqWorkConn` to client).
/// 2. Wait for the client to dial back and for the main accept loop to hand
///    the resulting TCP stream to the control's `work_conn` queue.
/// 3. Send a plaintext `StartWorkConn { proxy_name }` so the client knows
///    which proxy to serve.
/// 4. Bi-directionally copy bytes between the user and the work conn.
pub(super) async fn run_tcp_proxy_via_work_conn(
    name: String,
    listen_addr: String,
    run_id: String,
    cm: Arc<ControlManager>,
    shutdown_tx: broadcast::Sender<()>,
    stats: Arc<ProxyStats>,
    use_encryption: bool,
    use_compression: bool,
    auth_token: String,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(&listen_addr).await?;
    let mut shutdown_rx = shutdown_tx.subscribe();

    tracing::info!(proxy = %name, listen = %listen_addr, "tcp proxy listening (work-conn mode)");

    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((user_conn, peer_addr)) => {
                        tracing::info!(proxy = %name, peer = %peer_addr, "accepted");
                        stats.active_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        stats.total_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

                        let proxy_name = name.clone();
                        let run_id = run_id.clone();
                        let cm = cm.clone();
                        let stats = stats.clone();
                        let auth_token = auth_token.clone();

                        tokio::spawn(async move {
                            if let Err(e) = bridge_user_to_work_conn(
                                proxy_name.clone(), run_id, cm, user_conn, peer_addr,
                                use_encryption, use_compression, &auth_token,
                            ).await {
                                tracing::error!(proxy = %proxy_name, error = %e, "work-conn bridge error");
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

/// Run the shared TCP listener for a load-balancer group.  Each incoming
/// connection is dispatched round-robin to one of the currently registered
/// group members.
pub(super) async fn run_tcp_proxy_group(
    group_name: String,
    listen_addr: String,
    cm: Arc<ControlManager>,
    group: Arc<TcpGroup>,
    stats: Arc<ProxyStats>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(&listen_addr).await?;
    let mut shutdown_rx = group.shutdown_tx.subscribe();

    tracing::info!(group = %group_name, listen = %listen_addr, "tcp lb-group proxy listening");

    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((user_conn, peer_addr)) => {
                        let member = {
                            let members = group.members.read().await;
                            if members.is_empty() {
                                tracing::warn!(group = %group_name, "no members in group, dropping connection");
                                drop(user_conn);
                                continue;
                            }
                            let idx = group.next_idx.fetch_add(1, Ordering::Relaxed) % members.len();
                            members[idx].clone()
                        };

                        tracing::info!(
                            group = %group_name,
                            proxy = %member.proxy_name,
                            peer = %peer_addr,
                            "accepted (lb-group dispatch)"
                        );

                        stats.active_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        stats.total_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

                        let cm = cm.clone();
                        let stats = stats.clone();
                        let proxy_name = member.proxy_name.clone();
                        let run_id = member.run_id.clone();
                        let auth_token = member.auth_token.clone();
                        let use_encryption = member.use_encryption;
                        let use_compression = member.use_compression;

                        tokio::spawn(async move {
                            if let Err(e) = bridge_user_to_work_conn(
                                proxy_name.clone(), run_id, cm, user_conn, peer_addr,
                                use_encryption, use_compression, &auth_token,
                            ).await {
                                tracing::error!(proxy = %proxy_name, error = %e, "lb-group work-conn bridge error");
                            }
                            stats.active_connections.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                        });
                    }
                    Err(e) => {
                        tracing::error!(group = %group_name, error = %e, "accept failed");
                    }
                }
            }
            _ = shutdown_rx.recv() => {
                tracing::info!(group = %group_name, "lb-group shutdown signal received");
                break;
            }
        }
    }

    tracing::info!(group = %group_name, "tcp lb-group proxy stopped");
    Ok(())
}

async fn bridge_user_to_work_conn(
    proxy_name: String,
    run_id: String,
    cm: Arc<ControlManager>,
    user_conn: tokio::net::TcpStream,
    peer_addr: std::net::SocketAddr,
    use_encryption: bool,
    use_compression: bool,
    auth_token: &str,
) -> anyhow::Result<()> {
    let control = cm
        .get(&run_id)
        .ok_or_else(|| anyhow::anyhow!("control not found for run_id {run_id}"))?;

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

    let (src_ip, src_port) = (peer_addr.ip().to_string(), peer_addr.port());
    let dst_addr = user_conn
        .local_addr()
        .map_or_else(|_| (String::new(), 0), |a| (a.ip().to_string(), a.port()));

    let start = msg::StartWorkConn {
        proxy_name: Some(proxy_name.clone()),
        src_addr: Some(src_ip),
        dst_addr: Some(dst_addr.0),
        src_port: Some(src_port),
        dst_port: Some(dst_addr.1),
        error: None,
    };
    msg::write_msg(&mut work_conn, msg::TYPE_START_WORK_CONN, &start).await?;

    tracing::debug!(proxy = %proxy_name, use_encryption, use_compression, "bridging user<->work conn");

    if use_encryption || use_compression {
        let encryption_token = if use_encryption { Some(auth_token) } else { None };
        if let Err(e) = join_with_options(user_conn, work_conn, use_encryption, use_compression, encryption_token).await {
            tracing::debug!(proxy = %proxy_name, error = %e, "join_with_options ended");
        }
    } else if let Err(e) = join(user_conn, work_conn).await {
        tracing::debug!(proxy = %proxy_name, error = %e, "join ended");
    }
    Ok(())
}

/// Run a TCP proxy server.
#[allow(dead_code)]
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

struct UdpWorkConnEntry {
    writer: Box<dyn tokio::io::AsyncWrite + Unpin + Send>,
}

pub(super) async fn run_udp_proxy(
    name: String,
    listen_addr: String,
    run_id: String,
    cm: Arc<ControlManager>,
    shutdown_tx: broadcast::Sender<()>,
    stats: Arc<ProxyStats>,
) -> anyhow::Result<()> {
    let socket = Arc::new(tokio::net::UdpSocket::bind(&listen_addr).await?);
    let mut shutdown_rx = shutdown_tx.subscribe();
    let work_conn_map: Arc<tokio::sync::Mutex<HashMap<std::net::SocketAddr, UdpWorkConnEntry>>> =
        Arc::new(tokio::sync::Mutex::new(HashMap::new()));

    tracing::info!(proxy = %name, listen = %listen_addr, "udp proxy listening (work-conn mode)");

    let mut buf = vec![0u8; 65535];

    loop {
        tokio::select! {
            result = socket.recv_from(&mut buf) => {
                match result {
                    Ok((len, peer_addr)) => {
                        stats.bytes_received.fetch_add(len as u64, std::sync::atomic::Ordering::Relaxed);
                        stats.total_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        stats.active_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

                        let udp_data = buf[..len].to_vec();
                        let proxy_name = name.clone();
                        let run_id = run_id.clone();
                        let cm = cm.clone();
                        let stats = stats.clone();
                        let socket = socket.clone();
                        let work_conn_map = work_conn_map.clone();

                        tokio::spawn(async move {
                            if let Err(e) = handle_udp_packet(
                                proxy_name.clone(), run_id, cm, &udp_data, peer_addr,
                                socket, work_conn_map,
                            ).await {
                                tracing::error!(proxy = %proxy_name, error = %e, "udp work-conn error");
                            }
                            stats.active_connections.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                        });
                    }
                    Err(e) => {
                        tracing::error!(proxy = %name, error = %e, "recv failed");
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

async fn handle_udp_packet(
    proxy_name: String,
    run_id: String,
    cm: Arc<ControlManager>,
    udp_data: &[u8],
    peer_addr: std::net::SocketAddr,
    socket: Arc<tokio::net::UdpSocket>,
    work_conn_map: Arc<tokio::sync::Mutex<HashMap<std::net::SocketAddr, UdpWorkConnEntry>>>,
) -> anyhow::Result<()> {
    let mut map = work_conn_map.lock().await;

    if let Some(entry) = map.get_mut(&peer_addr) {
        let udp_packet = msg::UdpPacket {
            content: Some(udp_data.to_vec()),
            local_addr: None,
            remote_addr: Some(peer_addr.to_string()),
        };
        msg::write_msg(&mut entry.writer, msg::TYPE_UDP_PACKET, &udp_packet).await?;
        return Ok(());
    }

    let control = cm.get(&run_id)
        .ok_or_else(|| anyhow::anyhow!("control not found for run_id {run_id}"))?;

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
        src_addr: None, dst_addr: None, src_port: None, dst_port: None, error: None,
    };
    msg::write_msg(&mut work_conn, msg::TYPE_START_WORK_CONN, &start).await?;

    let udp_packet = msg::UdpPacket {
        content: Some(udp_data.to_vec()),
        local_addr: None,
        remote_addr: Some(peer_addr.to_string()),
    };
    msg::write_msg(&mut work_conn, msg::TYPE_UDP_PACKET, &udp_packet).await?;

    let (reader, writer) = tokio::io::split(work_conn);
    map.insert(peer_addr, UdpWorkConnEntry { writer: Box::new(writer) });

    let socket_for_read = socket;
    let proxy_name_for_read = proxy_name;
    let map_for_cleanup = work_conn_map.clone();
    drop(map);

    let mut reader = reader;
    loop {
        match msg::read_msg::<_, msg::UdpPacket>(&mut reader).await {
            Ok(response) => {
                if let Some(data) = response.content {
                    if let Err(e) = socket_for_read.send_to(&data, peer_addr).await {
                        tracing::error!(proxy = %proxy_name_for_read, error = %e, "send to client failed");
                        break;
                    }
                }
            }
            Err(e) => {
                if e.downcast_ref::<std::io::Error>().is_some_and(|e| e.kind() == std::io::ErrorKind::UnexpectedEof) {
                    tracing::debug!(proxy = %proxy_name_for_read, "udp work conn closed");
                } else {
                    tracing::error!(proxy = %proxy_name_for_read, error = %e, "udp work conn read error");
                }
                break;
            }
        }
    }

    let mut map = map_for_cleanup.lock().await;
    map.remove(&peer_addr);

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
        if let Some((_proxy_name, local_ip, local_port)) = routes.route(&host) {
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
        if let Some((_proxy_name, local_ip, local_port)) = routes.route("*") {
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
