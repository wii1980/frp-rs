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
                        let _ = user_conn.set_nodelay(true);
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
                        let _ = user_conn.set_nodelay(true);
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
    let _bridge_start = std::time::Instant::now();
    tracing::debug!(proxy = %proxy_name, "bridge started");

    let control = cm
        .get(&run_id)
        .ok_or_else(|| anyhow::anyhow!("control not found for run_id {run_id}"))?;

    let pool = control.pool().clone();
    if control.pool_count == 0 {
        // Without pool_count, we must explicitly request each work connection.
        control.request_work_conn()
            .map_err(|e| anyhow::anyhow!("failed to request work conn: {e}"))?;
    }
    // When pool_count > 0, the initial prefetch + replenish mechanism
    // keeps the pool warm. No explicit request needed — replenish_pool()
    // below handles it.

    let mut work_conn = pool
        .take(Duration::from_secs(10))
        .await
        .ok_or_else(|| anyhow::anyhow!("timed out waiting for work conn"))?;

    control.replenish_pool();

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

/// Per-peer UDP forwarder state.
///
/// Replaces the old design where every incoming UDP datagram spawned a fresh
/// task and contended on a global `tokio::Mutex` to look up the per-peer
/// writer.  Now, the receive loop only does a `parking_lot::Mutex` lookup and
/// a non-blocking `UnboundedSender::send` — orders of magnitude cheaper.
struct UdpPeerEntry {
    /// Channel that ferries inbound datagrams to the per-peer writer task.
    tx: tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
}

/// Receive-buffer size for the UDP listening socket (8 MiB).  Mirrors the
/// kernel default ceiling on most Linux distros (`net.core.rmem_max`); if the
/// runtime kernel ceiling is lower, the call silently falls back to whatever
/// the kernel allows.  The Go reference frp pumps datagrams into a buffered
/// channel which absorbs bursts; we get the same effect by sizing the kernel
/// socket buffer up so packets aren't dropped before we drain them.
const UDP_SOCKET_BUF_SIZE: usize = 8 * 1024 * 1024;

/// Bind a UDP socket with large recv/send buffers via `socket2`.
///
/// `tokio::net::UdpSocket::bind()` cannot configure the send/recv buffer
/// before bind; the kernel only honours `SO_RCVBUF` set on a fresh socket.
fn bind_udp_with_buffers(listen_addr: &str) -> std::io::Result<tokio::net::UdpSocket> {
    let bind_addr: std::net::SocketAddr = listen_addr.parse()
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, format!("invalid bind address {listen_addr}: {e}")))?;
    let domain = if bind_addr.is_ipv6() {
        socket2::Domain::IPV6
    } else {
        socket2::Domain::IPV4
    };
    let sock = socket2::Socket::new(domain, socket2::Type::DGRAM, Some(socket2::Protocol::UDP))?;
    let _ = sock.set_recv_buffer_size(UDP_SOCKET_BUF_SIZE);
    let _ = sock.set_send_buffer_size(UDP_SOCKET_BUF_SIZE);
    sock.set_nonblocking(true)?;
    sock.bind(&bind_addr.into())?;
    tokio::net::UdpSocket::from_std(sock.into())
}

pub(super) async fn run_udp_proxy(
    name: String,
    listen_addr: String,
    run_id: String,
    cm: Arc<ControlManager>,
    shutdown_tx: broadcast::Sender<()>,
    stats: Arc<ProxyStats>,
) -> anyhow::Result<()> {
    let socket = Arc::new(bind_udp_with_buffers(&listen_addr)?);
    let mut shutdown_rx = shutdown_tx.subscribe();
    let work_conn_map: Arc<parking_lot::Mutex<HashMap<std::net::SocketAddr, UdpPeerEntry>>> =
        Arc::new(parking_lot::Mutex::new(HashMap::new()));

    tracing::info!(
        proxy = %name,
        listen = %listen_addr,
        recv_buf = UDP_SOCKET_BUF_SIZE,
        "udp proxy listening (work-conn mode, large buffers)"
    );

    let mut buf = vec![0u8; 65535];

    loop {
        tokio::select! {
            result = socket.recv_from(&mut buf) => {
                match result {
                    Ok((len, peer_addr)) => {
                        stats.bytes_received.fetch_add(len as u64, std::sync::atomic::Ordering::Relaxed);

                        // Fast path: peer already has a forwarder task.  Push
                        // into its channel without spawning anything; if the
                        // channel is closed (writer task gone), fall through
                        // to the slow path to recreate.
                        let existing_tx = {
                            let map = work_conn_map.lock();
                            map.get(&peer_addr).map(|e| e.tx.clone())
                        };
                        if let Some(tx) = existing_tx {
                            if tx.send(buf[..len].to_vec()).is_ok() {
                                continue;
                            }
                            // Channel closed — drop dead entry; slow path will
                            // re-establish below.
                            work_conn_map.lock().remove(&peer_addr);
                        }

                        // Slow path: first packet from this peer (or peer
                        // recycled).  Set up the forwarder once.
                        stats.total_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        stats.active_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

                        let proxy_name = name.clone();
                        let run_id = run_id.clone();
                        let cm = cm.clone();
                        let stats = stats.clone();
                        let socket = socket.clone();
                        let work_conn_map = work_conn_map.clone();
                        let initial_data = buf[..len].to_vec();

                        tokio::spawn(async move {
                            if let Err(e) = run_udp_peer(
                                proxy_name.clone(), run_id, cm, peer_addr,
                                socket, work_conn_map, initial_data,
                            ).await {
                                tracing::error!(proxy = %proxy_name, error = %e, "udp peer task error");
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

/// Long-running per-peer task that owns one work connection.  It serialises
/// inbound datagrams (received via the channel) into `UdpPacket` messages and
/// delivers them to the remote frp client; concurrently, it reads response
/// `UdpPacket`s from the client and `send_to`s them back to the peer.
async fn run_udp_peer(
    proxy_name: String,
    run_id: String,
    cm: Arc<ControlManager>,
    peer_addr: std::net::SocketAddr,
    socket: Arc<tokio::net::UdpSocket>,
    work_conn_map: Arc<parking_lot::Mutex<HashMap<std::net::SocketAddr, UdpPeerEntry>>>,
    initial_data: Vec<u8>,
) -> anyhow::Result<()> {
    let control = cm.get(&run_id)
        .ok_or_else(|| anyhow::anyhow!("control not found for run_id {run_id}"))?;

    let pool = control.pool().clone();
    if control.pool_count == 0 {
        control.request_work_conn()
            .map_err(|e| anyhow::anyhow!("failed to request work conn: {e}"))?;
    }

    let mut work_conn = pool
        .take(Duration::from_secs(10))
        .await
        .ok_or_else(|| anyhow::anyhow!("timed out waiting for work conn"))?;

    control.replenish_pool();

    let start = msg::StartWorkConn {
        proxy_name: Some(proxy_name.clone()),
        src_addr: None, dst_addr: None, src_port: None, dst_port: None, error: None,
    };
    msg::write_msg(&mut work_conn, msg::TYPE_START_WORK_CONN, &start).await?;

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();

    // Insert into the routing map BEFORE we start the writer task so the
    // dispatcher can already direct concurrent packets to us.
    {
        let mut map = work_conn_map.lock();
        map.insert(peer_addr, UdpPeerEntry { tx: tx.clone() });
    }
    // Send the very first packet through the same channel so the writer
    // task processes it in order with subsequent ones.
    let _ = tx.send(initial_data);
    drop(tx);

    let (mut reader, mut writer) = tokio::io::split(work_conn);

    let writer_task = async move {
        while let Some(data) = rx.recv().await {
            let udp_packet = msg::UdpPacket {
                content: Some(data),
                local_addr: None,
                remote_addr: Some(peer_addr.to_string()),
            };
            if let Err(e) = msg::write_msg(&mut writer, msg::TYPE_UDP_PACKET, &udp_packet).await {
                tracing::debug!(error = %e, peer = %peer_addr, "udp write_msg failed");
                break;
            }
        }
    };

    let socket_for_read = socket;
    let proxy_name_for_read = proxy_name;
    let reader_task = async move {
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
                        tracing::debug!(proxy = %proxy_name_for_read, error = %e, "udp work conn read error");
                    }
                    break;
                }
            }
        }
    };

    tokio::select! {
        () = writer_task => {},
        () = reader_task => {},
    }

    // Either side ended; tear down the routing entry so subsequent packets
    // open a fresh forwarder.
    work_conn_map.lock().remove(&peer_addr);
    Ok(())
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
