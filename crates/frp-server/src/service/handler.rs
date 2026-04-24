use std::sync::Arc;
use std::time::Duration;
use frp_common::config::common::AuthMethod;
use frp_common::auth;
use frp_common::msg;
use frp_common::transport::tls as tls_transport;
use frp_common::transport::QuicListener;
use frp_common::transport::{GoCompatCryptoReader, GoCompatCryptoWriter};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
use crate::control::OutMsg;
use crate::control_manager::ControlManager;
use crate::nat_hole::NatHoleCoordinator;
use crate::port_manager::PortManager;
use crate::proxy::{join, join_with_options};
use crate::proxy_registry::ProxyRegistry;

/// Route a stream based on its first byte (work conn, visitor conn, or control).
///
/// Works for TLS streams, yamux sub-streams, and any other `AsyncRead + AsyncWrite` stream.
///
/// For work connections we use `BufReader` only to peek the first byte and read
/// the `NewWorkConn` message, then extract the raw inner stream via
/// `into_inner()` before delivering to the pool. This avoids passing the
/// `BufReader` wrapper (with its internal buffer) to the bridge, eliminating
/// potential TLS record buffering overhead during the subsequent
/// `StartWorkConn` write → `join` data-copy phase.
pub(super) async fn route_stream<S>(
    stream: S,
    cm: Arc<ControlManager>,
    pm: Arc<PortManager>,
    pr: Arc<ProxyRegistry>,
    verifier: Arc<dyn auth::Verifier + Send + Sync>,
    nat_hole: Arc<NatHoleCoordinator>,
    vhost_http_port: u16,
    vhost_https_port: u16,
    token: String,
) -> anyhow::Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let mut buf_stream = tokio::io::BufReader::new(stream);
    let first_byte = {
        let header = buf_stream.fill_buf().await?;
        if header.is_empty() {
            return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "empty stream").into());
        }
        header[0]
    };

    match first_byte {
        msg::TYPE_NEW_WORK_CONN => {
            tracing::debug!("TLS stream: work connection");
            let (msg_type, payload) = msg::read_raw(&mut buf_stream).await?;
            if msg_type != msg::TYPE_NEW_WORK_CONN {
                anyhow::bail!("expected NewWorkConn, got type {msg_type:#x}");
            }
            let new_work_conn: msg::NewWorkConn = serde_json::from_slice(&payload)?;
            let client_run_id = new_work_conn.run_id.clone().unwrap_or_default();

            tracing::info!(run_id = %client_run_id, "new work connection (TLS)");

            let Some(control) = cm.get(&client_run_id) else {
                tracing::warn!(run_id = %client_run_id, "no control found for work conn");
                return Ok(());
            };

            // Extract raw inner stream (discarding BufReader's internal buffer)
            // so the bridge gets the unwrapped TlsStream, not a BufReader<TlsStream>.
            let pool = control.pool().clone();
            pool.deliver(Box::new(buf_stream.into_inner()));
            Ok(())
        }
        msg::TYPE_NEW_VISITOR_CONN => {
            handle_stcp_visitor_connection_tls(buf_stream, cm, pr).await
        }
        _ => {
            handle_generic_control_connection(
                buf_stream, cm, pm, pr, verifier, nat_hole,
                vhost_http_port, vhost_https_port, token,
            ).await
        }
    }
}

#[allow(clippy::too_many_lines)]
async fn handle_stcp_visitor_connection_tls<S>(
    mut visitor_stream: S,
    cm: Arc<ControlManager>,
    pr: Arc<ProxyRegistry>,
) -> anyhow::Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send,
{
    let (msg_type, payload) = msg::read_raw(&mut visitor_stream).await?;
    if msg_type != msg::TYPE_NEW_VISITOR_CONN {
        let resp = msg::NewVisitorConnResp {
            proxy_name: None,
            error: Some(format!("expected NewVisitorConn, got type {msg_type:#x}")),
        };
        let _ = msg::write_msg(&mut visitor_stream, msg::TYPE_NEW_VISITOR_CONN_RESP, &resp).await;
        anyhow::bail!("expected NewVisitorConn, got type {msg_type:#x}");
    }

    let visitor_conn: msg::NewVisitorConn = serde_json::from_slice(&payload)?;
    let proxy_name = visitor_conn.proxy_name.clone().unwrap_or_default();

    let Some(run_id) = pr.get_proxy_run_id(&proxy_name) else {
        let resp = msg::NewVisitorConnResp {
            proxy_name: Some(proxy_name.clone()),
            error: Some(format!("proxy {proxy_name} not found")),
        };
        let _ = msg::write_msg(&mut visitor_stream, msg::TYPE_NEW_VISITOR_CONN_RESP, &resp).await;
        return Ok(());
    };

    // Validate visitor sign_key against proxy's stored secret_key
    if let Some(proxy) = pr.get(&proxy_name) {
        if !proxy.secret_key.is_empty() {
            let visitor_timestamp = visitor_conn.timestamp.unwrap_or_default();
            let visitor_sign_key = visitor_conn.sign_key.clone().unwrap_or_default();
            let expected_key = auth::get_auth_key(&proxy.secret_key, visitor_timestamp);
            if !auth::constant_time_eq(&visitor_sign_key, &expected_key) {
                let resp = msg::NewVisitorConnResp {
                    proxy_name: Some(proxy_name.clone()),
                    error: Some(format!("visitor connection of [{proxy_name}] auth failed")),
                };
                let _ = msg::write_msg(&mut visitor_stream, msg::TYPE_NEW_VISITOR_CONN_RESP, &resp).await;
                return Ok(());
            }
        }
    }

    let Some(control) = cm.get(&run_id) else {
        let resp = msg::NewVisitorConnResp {
            proxy_name: Some(proxy_name.clone()),
            error: Some("control not found".to_string()),
        };
        let _ = msg::write_msg(&mut visitor_stream, msg::TYPE_NEW_VISITOR_CONN_RESP, &resp).await;
        return Ok(());
    };

    let pool = control.pool().clone();
    if control.pool_count == 0 {
        if let Err(e) = control.request_work_conn() {
            let resp = msg::NewVisitorConnResp {
                proxy_name: Some(proxy_name.clone()),
                error: Some(format!("failed to request work conn: {e}")),
            };
            let _ = msg::write_msg(&mut visitor_stream, msg::TYPE_NEW_VISITOR_CONN_RESP, &resp).await;
            return Ok(());
        }
    }

    let Some(mut work_conn) = pool.take(Duration::from_secs(10)).await else {
        let resp = msg::NewVisitorConnResp {
            proxy_name: Some(proxy_name.clone()),
            error: Some("timed out waiting for work conn".to_string()),
        };
        let _ = msg::write_msg(&mut visitor_stream, msg::TYPE_NEW_VISITOR_CONN_RESP, &resp).await;
        return Ok(());
    };

    control.replenish_pool();

    let resp = msg::NewVisitorConnResp {
        proxy_name: Some(proxy_name.clone()),
        error: None,
    };
    msg::write_msg(&mut visitor_stream, msg::TYPE_NEW_VISITOR_CONN_RESP, &resp).await?;

    let start = msg::StartWorkConn {
        proxy_name: Some(proxy_name.clone()),
        src_addr: None,
        dst_addr: None,
        src_port: None,
        dst_port: None,
        error: None,
    };
    msg::write_msg(&mut work_conn, msg::TYPE_START_WORK_CONN, &start).await?;

    tracing::debug!(proxy = %proxy_name, "bridging TLS STCP visitor<->work conn");

    let (use_enc, use_comp, enc_token) = pr
        .get(&proxy_name)
        .map(|p| (p.use_encryption, p.use_compression, p.auth_token.clone()))
        .unwrap_or_default();

    let bridge_result = if use_enc || use_comp {
        join_with_options(visitor_stream, work_conn, use_enc, use_comp, Some(enc_token.as_str())).await
    } else {
        join(visitor_stream, work_conn).await
    };

    if let Err(e) = bridge_result {
        tracing::debug!(proxy = %proxy_name, error = %e, "TLS STCP visitor join ended");
    }
    Ok(())
}

use frp_common::transport::connector::AsyncStream;

/// Handle a TCP connection with yamux multiplexing enabled.
///
/// Performs optional TLS upgrade, then wraps the stream in a yamux server
/// session. Each accepted yamux sub-stream is routed via [`route_stream`].
#[allow(clippy::too_many_arguments)]
pub(super) async fn handle_muxed_connection(
    stream: tokio::net::TcpStream,
    cm: Arc<ControlManager>,
    pm: Arc<PortManager>,
    pr: Arc<ProxyRegistry>,
    verifier: Arc<dyn auth::Verifier + Send + Sync>,
    disable_custom_tls_first_byte: bool,
    nat_hole: Arc<NatHoleCoordinator>,
    vhost_http_port: u16,
    vhost_https_port: u16,
    token: String,
    tls_acceptor: Option<Arc<tokio_rustls::TlsAcceptor>>,
) -> anyhow::Result<()> {
    let peer_addr = stream.peer_addr().map(|a| a.to_string()).unwrap_or_default();

    let boxed: Box<dyn AsyncStream> = {
        let mut s = stream;
        if !disable_custom_tls_first_byte {
            match tls_transport::peek_tls_first_byte(&mut s).await {
                Ok(true) => {
                    tracing::info!(peer = %peer_addr, "detected TLS first byte on muxed connection");
                    match tls_transport::consume_tls_first_byte(&mut s).await {
                        Ok(true) => {
                            tracing::debug!("0x17 consumed, proceeding with TLS accept");
                        }
                        Ok(false) => {
                            tracing::debug!("standard TLS (0x16) detected, stream intact");
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "failed to consume TLS first byte");
                        }
                    }

                    if let Some(ref acceptor) = tls_acceptor {
                        match acceptor.accept(s).await {
                            Ok(tls_stream) => {
                                tracing::info!(peer = %peer_addr, "TLS handshake completed for muxed connection");
                                return run_yamux_session(
                                    Box::new(tls_stream), cm, pm, pr, verifier, nat_hole,
                                    vhost_http_port, vhost_https_port, token,
                                )
                                .await;
                            }
                            Err(e) => {
                                tracing::warn!(error = %e, peer = %peer_addr, "TLS handshake failed");
                                return Ok(());
                            }
                        }
                    }
                }
                Ok(false) => {
                    tracing::debug!(peer = %peer_addr, "no TLS detected, using raw TCP for yamux");
                }
                Err(e) => {
                    tracing::debug!(error = %e, "failed to peek first byte, using raw TCP for yamux");
                }
            }
        }
        Box::new(s)
    };

    run_yamux_session(
        boxed, cm, pm, pr, verifier, nat_hole, vhost_http_port, vhost_https_port, token,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_yamux_session(
    stream: Box<dyn AsyncStream>,
    cm: Arc<ControlManager>,
    pm: Arc<PortManager>,
    pr: Arc<ProxyRegistry>,
    verifier: Arc<dyn auth::Verifier + Send + Sync>,
    nat_hole: Arc<NatHoleCoordinator>,
    vhost_http_port: u16,
    vhost_https_port: u16,
    token: String,
) -> anyhow::Result<()> {
    let mut session = frp_common::transport::yamux::new_server_session(stream, Some(frp_common::transport::yamux::new_config()));

    tracing::debug!("yamux server session created");

    loop {
        match frp_common::transport::yamux::accept_stream(&mut session).await {
            Ok(stream_handle) => {
                tracing::debug!("accepted yamux sub-stream");

                let cm = cm.clone();
                let pm = pm.clone();
                let pr = pr.clone();
                let verifier = verifier.clone();
                let nat_hole = nat_hole.clone();
                let token = token.clone();

                tokio::spawn(async move {
                    if let Err(e) = route_stream(
                        stream_handle, cm, pm, pr, verifier, nat_hole,
                        vhost_http_port, vhost_https_port, token,
                    )
                    .await
                    {
                        tracing::debug!(error = %e, "yamux sub-stream closed");
                    }
                });
            }
            Err(e) => {
                tracing::debug!(error = %e, "yamux session ended");
                break;
            }
        }
    }

    Ok(())
}

pub(super) async fn handle_control_connection(
    stream: tokio::net::TcpStream,
    cm: Arc<ControlManager>,
    pm: Arc<PortManager>,
    pr: Arc<ProxyRegistry>,
    verifier: Arc<dyn auth::Verifier + Send + Sync>,
    disable_custom_tls_first_byte: bool,
    nat_hole: Arc<NatHoleCoordinator>,
    vhost_http_port: u16,
    vhost_https_port: u16,
    token: String,
    tls_acceptor: Option<Arc<tokio_rustls::TlsAcceptor>>,
) -> anyhow::Result<()> {
    let peer_addr = stream.peer_addr().map(|a| a.to_string()).unwrap_or_default();
    let mut stream = stream;
    if !disable_custom_tls_first_byte {
        match tls_transport::peek_tls_first_byte(&mut stream).await {
            Ok(true) => {
                tracing::info!(peer = %peer_addr, "detected TLS first byte, checking type");
                match tls_transport::consume_tls_first_byte(&mut stream).await {
                    Ok(true) => {
                        tracing::debug!("0x17 consumed, proceeding with TLS accept");
                    }
                    Ok(false) => {
                        tracing::debug!("standard TLS (0x16) detected, stream intact");
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "failed to consume TLS first byte");
                    }
                }

                if let Some(ref acceptor) = tls_acceptor {
                    match acceptor.accept(stream).await {
                        Ok(tls_stream) => {
                            tracing::info!(peer = %peer_addr, "TLS handshake completed");
                            return route_stream(
                                tls_stream, cm, pm, pr, verifier, nat_hole,
                                vhost_http_port, vhost_https_port, token,
                            ).await;
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, peer = %peer_addr, "TLS handshake failed");
                            return Ok(());
                        }
                    }
                }
            }
            Ok(false) => {
                tracing::debug!(peer = %peer_addr, "first byte is not TLS marker, treating as plain TCP");
            }
            Err(e) => {
                tracing::debug!(error = %e, "failed to peek first byte, treating as plain TCP");
            }
        }
    }

    // After TLS consumption, peek the first byte of the FRP message header.
    // A new incoming TCP connection can either start a control session (Login,
    // `b'o'`) or be a work connection the client opens in response to a
    // previously-sent `ReqWorkConn` (NewWorkConn, `b'w'`).
    let first_byte = match peek_first_byte(&stream).await {
        Ok(b) => b,
        Err(e) => {
            tracing::debug!(error = %e, "failed to peek control conn first byte");
            return Ok(());
        }
    };

    match first_byte {
        msg::TYPE_NEW_WORK_CONN => {
            handle_incoming_work_conn(stream, cm).await
        }
        msg::TYPE_NEW_VISITOR_CONN => {
            handle_stcp_visitor_connection(stream, cm, pr).await
        }
        _ => {
            handle_generic_control_connection(
                stream, cm, pm, pr, verifier, nat_hole,
                vhost_http_port, vhost_https_port, token,
            ).await
        }
    }
}

/// Peek a single byte from a TCP stream without consuming it.
async fn peek_first_byte(stream: &tokio::net::TcpStream) -> std::io::Result<u8> {
    let mut buf = [0u8; 1];
    loop {
        stream.readable().await?;
        match stream.peek(&mut buf).await {
            Ok(1) => return Ok(buf[0]),
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "peer closed before sending any data",
                ));
            }
            Ok(_) => {}
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(e) => return Err(e),
        }
    }
}

/// Handle a work connection opened by the client in response to a prior
/// `ReqWorkConn`. The client sends a plaintext [`msg::NewWorkConn`] as the
/// first message, then we hand the raw stream over to the control it belongs
/// to so that a waiting proxy runner can bridge it with an external user conn.
async fn handle_incoming_work_conn(
    mut stream: tokio::net::TcpStream,
    cm: Arc<ControlManager>,
) -> anyhow::Result<()> {
    let (msg_type, payload) = msg::read_raw(&mut stream).await?;
    if msg_type != msg::TYPE_NEW_WORK_CONN {
        anyhow::bail!("expected NewWorkConn, got type {msg_type:#x}");
    }
    let new_work_conn: msg::NewWorkConn = serde_json::from_slice(&payload)?;
    let client_run_id = new_work_conn.run_id.clone().unwrap_or_default();

    tracing::info!(run_id = %client_run_id, "new work connection");

    let Some(control) = cm.get(&client_run_id) else {
        tracing::warn!(run_id = %client_run_id, "no control found for work conn");
        return Ok(());
    };

    let pool = control.pool().clone();
    pool.deliver(Box::new(stream));
    Ok(())
}

/// Handle an STCP visitor connecting on a dedicated TCP connection.
///
/// The visitor sends [`msg::NewVisitorConn`] on a fresh connection. We look
/// up the proxy by name to find the owning control, request a work connection,
/// then bridge the visitor stream with the work connection.
#[allow(clippy::too_many_lines)]
async fn handle_stcp_visitor_connection(
    mut visitor_stream: tokio::net::TcpStream,
    cm: Arc<ControlManager>,
    pr: Arc<ProxyRegistry>,
) -> anyhow::Result<()> {
    let (msg_type, payload) = msg::read_raw(&mut visitor_stream).await?;
    if msg_type != msg::TYPE_NEW_VISITOR_CONN {
        let resp = msg::NewVisitorConnResp {
            proxy_name: None,
            error: Some(format!("expected NewVisitorConn, got type {msg_type:#x}")),
        };
        let _ = msg::write_msg(&mut visitor_stream, msg::TYPE_NEW_VISITOR_CONN_RESP, &resp).await;
        anyhow::bail!("expected NewVisitorConn, got type {msg_type:#x}");
    }

    let visitor_conn: msg::NewVisitorConn = serde_json::from_slice(&payload)?;
    let proxy_name = visitor_conn.proxy_name.clone().unwrap_or_default();

    let Some(run_id) = pr.get_proxy_run_id(&proxy_name) else {
        let resp = msg::NewVisitorConnResp {
            proxy_name: Some(proxy_name.clone()),
            error: Some(format!("proxy {proxy_name} not found")),
        };
        let _ = msg::write_msg(&mut visitor_stream, msg::TYPE_NEW_VISITOR_CONN_RESP, &resp).await;
        return Ok(());
    };

    // Validate visitor sign_key against proxy's stored secret_key
    if let Some(proxy) = pr.get(&proxy_name) {
        if !proxy.secret_key.is_empty() {
            let visitor_timestamp = visitor_conn.timestamp.unwrap_or_default();
            let visitor_sign_key = visitor_conn.sign_key.clone().unwrap_or_default();
            let expected_key = auth::get_auth_key(&proxy.secret_key, visitor_timestamp);
            if !auth::constant_time_eq(&visitor_sign_key, &expected_key) {
                let resp = msg::NewVisitorConnResp {
                    proxy_name: Some(proxy_name.clone()),
                    error: Some(format!("visitor connection of [{proxy_name}] auth failed")),
                };
                let _ = msg::write_msg(&mut visitor_stream, msg::TYPE_NEW_VISITOR_CONN_RESP, &resp).await;
                return Ok(());
            }
        }
    }

    let Some(control) = cm.get(&run_id) else {
        let resp = msg::NewVisitorConnResp {
            proxy_name: Some(proxy_name.clone()),
            error: Some("control not found".to_string()),
        };
        let _ = msg::write_msg(&mut visitor_stream, msg::TYPE_NEW_VISITOR_CONN_RESP, &resp).await;
        return Ok(());
    };

    let pool = control.pool().clone();
    if control.pool_count == 0 {
        if let Err(e) = control.request_work_conn() {
            let resp = msg::NewVisitorConnResp {
                proxy_name: Some(proxy_name.clone()),
                error: Some(format!("failed to request work conn: {e}")),
            };
            let _ = msg::write_msg(&mut visitor_stream, msg::TYPE_NEW_VISITOR_CONN_RESP, &resp).await;
            return Ok(());
        }
    }

    let Some(mut work_conn) = pool.take(Duration::from_secs(10)).await else {
        let resp = msg::NewVisitorConnResp {
            proxy_name: Some(proxy_name.clone()),
            error: Some("timed out waiting for work conn".to_string()),
        };
        let _ = msg::write_msg(&mut visitor_stream, msg::TYPE_NEW_VISITOR_CONN_RESP, &resp).await;
        return Ok(());
    };

    control.replenish_pool();

    let resp = msg::NewVisitorConnResp {
        proxy_name: Some(proxy_name.clone()),
        error: None,
    };
    msg::write_msg(&mut visitor_stream, msg::TYPE_NEW_VISITOR_CONN_RESP, &resp).await?;

    // Use the visitor_stream's peer_addr as src (on the stcp bridged network)
    let src_addr = visitor_stream
        .peer_addr()
        .ok()
        .map(|a| a.ip().to_string());

    let start = msg::StartWorkConn {
        proxy_name: Some(proxy_name.clone()),
        src_addr,
        dst_addr: None,
        src_port: None,
        dst_port: None,
        error: None,
    };
    msg::write_msg(&mut work_conn, msg::TYPE_START_WORK_CONN, &start).await?;

    tracing::debug!(proxy = %proxy_name, "bridging STCP visitor<->work conn");

    let (use_enc, use_comp, enc_token) = pr
        .get(&proxy_name)
        .map(|p| (p.use_encryption, p.use_compression, p.auth_token.clone()))
        .unwrap_or_default();

    let bridge_result = if use_enc || use_comp {
        join_with_options(visitor_stream, work_conn, use_enc, use_comp, Some(enc_token.as_str())).await
    } else {
        join(visitor_stream, work_conn).await
    };

    if let Err(e) = bridge_result {
        tracing::debug!(proxy = %proxy_name, error = %e, "STCP visitor join ended");
    }
    Ok(())
}

/// Handle a generic control connection with full message loop (for both TCP and QUIC).
async fn handle_generic_control_connection<S>(
    stream: S,
    cm: Arc<ControlManager>,
    pm: Arc<PortManager>,
    pr: Arc<ProxyRegistry>,
    verifier: Arc<dyn auth::Verifier + Send + Sync>,
    nat_hole: Arc<NatHoleCoordinator>,
    vhost_http_port: u16,
    vhost_https_port: u16,
    token: String,
) -> anyhow::Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    // Use raw split halves so we do not over-read past LoginResp. After login,
    // the control channel switches to AES-128-CFB (matching Go frps behavior).
    let (mut reader, mut writer) = tokio::io::split(stream);

    let (msg_type, payload) = msg::read_raw(&mut reader).await?;
    if msg_type != msg::TYPE_LOGIN {
        anyhow::bail!("expected Login message, got type {msg_type:#x}");
    }

    let login: msg::Login = serde_json::from_slice(&payload)?;

    if let Err(e) = verifier.verify_login(&login) {
        let resp = msg::LoginResp {
            version: Some("0.1.0".into()),
            run_id: None,
            error: Some(format!("authentication failed: {e}")),
        };
        msg::write_msg(&mut writer, msg::TYPE_LOGIN_RESP, &resp).await?;
        anyhow::bail!("login authentication failed: {e}");
    }

    tracing::info!(
        version = ?login.version,
        user = ?login.user,
        run_id = ?login.run_id,
        "login received and verified"
    );

    let run_id = uuid::Uuid::new_v4().to_string();

    let (msg_tx, mut msg_rx) = tokio::sync::mpsc::unbounded_channel::<OutMsg>();

    let mut control = crate::control::Control::new(
        login.clone(),
        msg_tx.clone(),
    );
    control.run_id = run_id.clone();

    cm.add(control);
    cm.prefetch_pool(&run_id);
    tracing::info!(run_id = %run_id, pool_count = ?login.pool_count, "control registered, prefetched work connections");

    let resp = msg::LoginResp {
        version: Some("0.1.0".into()),
        run_id: Some(run_id.clone()),
        error: None,
    };
    msg::write_msg(&mut writer, msg::TYPE_LOGIN_RESP, &resp).await?;

    // Go frps switches the control connection to AES-128-CFB immediately
    // after sending the plaintext LoginResp (see Go server/control.go). Mirror
    // that behavior here so the Go client can talk to us.
    let mut reader = GoCompatCryptoReader::new(reader, &token);
    // Wrap writer in BufWriter to coalesce the 3 small writes from
    // msg::write_msg (1-byte type + 8-byte length + N-byte payload) into
    // a single TCP segment. Without this, each ReqWorkConn sends 3+ TCP
    // writes, which becomes a serial bottleneck under high concurrency.
    let writer = tokio::io::BufWriter::with_capacity(4096, writer);
    let mut writer = GoCompatCryptoWriter::new(writer, &token);

    // Run a single message_loop that handles both outbound ReqWorkConn (from
    // proxy runners) and inbound messages (from client) via tokio::select!.
    // Merging eliminates the scheduling overhead of a separate writer task on
    // the single-threaded runtime.
    let result = message_loop(
        &mut reader,
        &mut writer,
        &mut msg_rx,
        &run_id,
        &cm,
        &pm,
        &pr,
        &verifier,
        &nat_hole,
        vhost_http_port,
        vhost_https_port,
        &token,
    )
    .await;

    cm.del(&run_id);
    tracing::info!(run_id = %run_id, "control deregistered");

    result
}

/// Run QUIC listener - accepts connections and streams.
pub(super) async fn run_quic_listener(
    listener: QuicListener,
    cm: Arc<ControlManager>,
    pm: Arc<PortManager>,
    pr: Arc<ProxyRegistry>,
    auth_method: AuthMethod,
    additional_scopes: Vec<frp_common::config::common::AuthScope>,
    token: String,
    nat_hole: Arc<NatHoleCoordinator>,
    vhost_http_port: u16,
    vhost_https_port: u16,
) -> anyhow::Result<()> {
    loop {
        let stream = match listener.accept().await {
            Ok(s) => s,
            Err(e) => {
                tracing::error!(error = %e, "QUIC accept error");
                continue;
            }
        };

        let cm = cm.clone();
        let pm = pm.clone();
        let pr = pr.clone();
        let nat_hole = nat_hole.clone();
        let verifier: Arc<dyn auth::Verifier + Send + Sync> = match auth_method {
            AuthMethod::Token => Arc::new(auth::TokenAuth::new(additional_scopes.clone(), token.clone())),
            AuthMethod::Oidc => Arc::new(auth::AlwaysPass),
        };
        let tok = token.clone();

        tokio::spawn(async move {
            if let Err(e) = handle_generic_control_connection(stream, cm, pm, pr, verifier, nat_hole, vhost_http_port, vhost_https_port, tok).await {
                tracing::error!(error = %e, "QUIC stream connection error");
            }
        });
    }
}

/// Combined message loop handling both inbound messages and `ReqWorkConn` requests.
///
/// Merges what was previously separate `writer_task` and `reader_task` into a
/// single `tokio::select!` loop, eliminating task-switching overhead on the
/// single-threaded runtime.
#[allow(clippy::too_many_arguments)]
async fn message_loop(
    reader: &mut (impl tokio::io::AsyncRead + Unpin),
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    msg_rx: &mut tokio::sync::mpsc::UnboundedReceiver<OutMsg>,
    run_id: &str,
    cm: &Arc<ControlManager>,
    pm: &Arc<PortManager>,
    pr: &Arc<ProxyRegistry>,
    verifier: &Arc<dyn auth::Verifier + Send + Sync>,
    nat_hole: &Arc<NatHoleCoordinator>,
    vhost_http_port: u16,
    vhost_https_port: u16,
    token: &str,
) -> anyhow::Result<()> {
    loop {
        tokio::select! {
            biased;
            out = msg_rx.recv() => {
                match out {
                    Some(OutMsg::ReqWorkConn) => {
                        let _span = tracing::debug_span!("write_req_work_conn");
                        let start = std::time::Instant::now();
                        let payload = serde_json::to_vec(&msg::ReqWorkConn {})?;
                        let length = i64::try_from(payload.len())?;

                        msg::write_msg(writer, msg::TYPE_REQ_WORK_CONN, &msg::ReqWorkConn {}).await?;
                        let mut count = 1u32;

                        while let Ok(OutMsg::ReqWorkConn) = msg_rx.try_recv() {
                            writer.write_u8(msg::TYPE_REQ_WORK_CONN).await?;
                            writer.write_all(&length.to_be_bytes()).await?;
                            writer.write_all(&payload).await?;
                            count += 1;
                        }

                        if count > 1 {
                            writer.flush().await?;
                        }

                        let elapsed = start.elapsed();
                        tracing::debug!(count, ?elapsed, "batch wrote ReqWorkConn");
                    }
                    None => {
                        tracing::debug!("message_loop: msg_rx closed");
                        return Ok(());
                    }
                }
            }

            result = msg::read_raw(reader) => {
                let (msg_type, payload) = match result {
                    Ok(v) => v,
                    Err(e) => {
                        if let Some(io_err) = e.downcast_ref::<std::io::Error>() {
                            if io_err.kind() == std::io::ErrorKind::UnexpectedEof {
                                tracing::info!(run_id = %run_id, "connection closed by client");
                                return Ok(());
                            }
                        }
                        return Err(e);
                    }
                };

                match msg_type {
                    msg::TYPE_PING => {
                        handle_ping(&payload, writer, verifier).await?;
                    }
                    msg::TYPE_NEW_PROXY => {
                        handle_new_proxy(&payload, writer, run_id, cm, pm, pr, vhost_http_port, vhost_https_port, token).await?;
                    }
                    msg::TYPE_CLOSE_PROXY => {
                        handle_close_proxy(&payload, writer, run_id, cm, pm, pr)?;
                    }
                    msg::TYPE_NEW_VISITOR_CONN => {
                        handle_new_visitor_conn(&payload, writer, run_id, cm, pr).await?;
                    }
                    msg::TYPE_NAT_HOLE_VISITOR => {
                        handle_nat_hole_visitor(&payload, writer, nat_hole).await?;
                    }
                    msg::TYPE_NAT_HOLE_CLIENT => {
                        handle_nat_hole_client(&payload, writer, nat_hole).await?;
                    }
                    msg::TYPE_NAT_HOLE_REPORT => {
                        handle_nat_hole_report(&payload, writer, nat_hole).await?;
                    }
                    _ => {
                        tracing::warn!(run_id = %run_id, msg_type, "unexpected message type on control channel");
                    }
                }
            }
        }
    }
}

/// Handle Ping message and send Pong response.
async fn handle_ping(
    payload: &[u8],
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    verifier: &Arc<dyn auth::Verifier + Send + Sync>,
) -> anyhow::Result<()> {
    let ping: msg::Ping = serde_json::from_slice(payload)?;
    
    // Verify ping authentication if scoped
    if let Err(e) = verifier.verify_ping(&ping) {
        tracing::warn!(error = %e, "ping authentication failed");
        let pong = msg::Pong {
            error: Some(format!("authentication failed: {e}")),
        };
        msg::write_msg(writer, msg::TYPE_PONG, &pong).await?;
        return Ok(());
    }

    let pong = msg::Pong { error: None };
    msg::write_msg(writer, msg::TYPE_PONG, &pong).await?;
    Ok(())
}

/// Handle `NewProxy` message - register a new proxy.
#[allow(clippy::too_many_lines)]
async fn handle_new_proxy(
    payload: &[u8],
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    run_id: &str,
    cm: &Arc<ControlManager>,
    pm: &Arc<PortManager>,
    pr: &Arc<ProxyRegistry>,
    vhost_http_port: u16,
    vhost_https_port: u16,
    token: &str,
) -> anyhow::Result<()> {
    let new_proxy: msg::NewProxy = serde_json::from_slice(payload)?;
    let proxy_name = new_proxy.proxy_name.clone().unwrap_or_default();
    let proxy_type = new_proxy.proxy_type.clone().unwrap_or_default();
    let use_encryption = new_proxy.use_encryption.unwrap_or(false);
    let use_compression = new_proxy.use_compression.unwrap_or(false);

    tracing::info!(
        run_id = %run_id,
        proxy_name = %proxy_name,
        proxy_type = %proxy_type,
        "new proxy request"
    );

    // Get local address from proxy config
    let local_ip = new_proxy.metas.as_ref().and_then(|m| m.get("local_ip").or_else(|| m.get("localIP")).cloned()).unwrap_or_else(|| "127.0.0.1".to_string());
    let local_port = new_proxy.metas.as_ref()
        .and_then(|m| m.get("local_port").or_else(|| m.get("localPort")))
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let remote_port = new_proxy.remote_port.unwrap_or(0);

    // Validate and acquire port if specified
    if remote_port > 0 {
        if let Ok(port) = u16::try_from(remote_port.unsigned_abs()) {
            match pm.acquire(port) {
                Ok(()) => {
                    tracing::info!(port = remote_port, "port acquired");
                }
                Err(e) => {
                    tracing::warn!(port = remote_port, error = %e, "port acquire failed");
                    let resp = msg::NewProxyResp {
                        proxy_name: Some(proxy_name),
                        remote_addr: None,
                        error: Some(format!("port {remote_port} unavailable: {e}")),
                    };
                    msg::write_msg(writer, msg::TYPE_NEW_PROXY_RESP, &resp).await?;
                    return Ok(());
                }
            }
        } else {
            tracing::warn!(port = remote_port, "invalid port value");
            let resp = msg::NewProxyResp {
                proxy_name: Some(proxy_name),
                remote_addr: None,
                error: Some(format!("invalid port value: {remote_port}")),
            };
            msg::write_msg(writer, msg::TYPE_NEW_PROXY_RESP, &resp).await?;
            return Ok(());
        }
    }

    // Get control and store proxy info
    if cm.get(run_id).is_some() {
        if remote_port > 0 {
            if let Ok(p) = u16::try_from(remote_port.unsigned_abs()) {
                let _ = cm.add_proxy_port(run_id, proxy_name.clone(), p);
            }
        }

        // Register and start proxy based on type
        let result = match proxy_type.as_str() {
            "tcp" if remote_port > 0 => {
                let group = new_proxy.group.clone();
                let group_key = new_proxy.group_key.clone();
                pr.register_tcp_proxy(
                    proxy_name.clone(),
                    local_ip,
                    local_port,
                    remote_port,
                    run_id.to_string(),
                    cm.clone(),
                    use_encryption,
                    use_compression,
                    token.to_string(),
                    group,
                    group_key,
                ).await
            }
            "udp" if remote_port > 0 => {
                pr.register_udp_proxy(
                    proxy_name.clone(),
                    local_ip,
                    local_port,
                    remote_port,
                    run_id.to_string(),
                    cm.clone(),
                ).await
            }
            "http" | "https" => {
                // `http` and `https` proxies share the same route table; the
                // server has two separate vhost listeners (plain HTTP on
                // `vhost_http_port` and TLS-terminating HTTPS on
                // `vhost_https_port`) that both dispatch via `http_routes`,
                // so the distinction only changes which default vhost port
                // we fall back to for logging.
                let default_vhost = if proxy_type == "https" {
                    i32::from(vhost_https_port)
                } else {
                    i32::from(vhost_http_port)
                };
                let vhost_port = new_proxy.metas.as_ref()
                    .and_then(|m| m.get("vhost_port").and_then(|v| v.parse().ok()))
                    .unwrap_or(default_vhost);
                let custom_domains = new_proxy.custom_domains.clone().unwrap_or_default();
                if vhost_port > 0 {
                    pr.register_http_proxy(
                        proxy_name.clone(),
                        local_ip,
                        local_port,
                        remote_port,
                        vhost_port,
                        custom_domains,
                        run_id.to_string(),
                        cm.clone(),
                        use_encryption,
                        use_compression,
                        token.to_string(),
                    ).await
                } else {
                    tracing::warn!(
                        proxy_name = %proxy_name,
                        proxy_type = %proxy_type,
                        "no vhost port configured for http/https proxy"
                    );
                    Ok(())
                }
            }
            "websocket" => {
                let ws_port = new_proxy.metas.as_ref()
                    .and_then(|m| m.get("ws_port").and_then(|v| v.parse().ok()))
                    .unwrap_or(remote_port);
                if ws_port > 0 {
                    pr.register_websocket_proxy(
                        proxy_name.clone(),
                        local_ip,
                        local_port,
                        remote_port,
                        ws_port,
                    ).await
                } else {
                    Ok(())
                }
            }
            "stcp" | "sudp" => {
                let sk = new_proxy.sk.clone().unwrap_or_default();
                pr.register_stcp_proxy(
                    proxy_name.clone(),
                    local_ip,
                    local_port,
                    run_id.to_string(),
                    use_encryption,
                    use_compression,
                    token.to_string(),
                    sk,
                ).await
            }
            "tcpmux" => {
                let custom_domains = new_proxy.custom_domains.clone().unwrap_or_default();
                if custom_domains.is_empty() {
                    tracing::warn!(proxy_name = %proxy_name, "tcpmux proxy requires custom_domains");
                    Ok(())
                } else {
                    pr.register_tcpmux_proxy(
                        proxy_name.clone(),
                        local_ip,
                        local_port,
                        custom_domains,
                    ).await
                }
            }
            _ => {
                tracing::warn!(proxy_type = %proxy_type, "unsupported proxy type");
                Ok(())
            }
        };

        if let Err(e) = result {
            tracing::error!(proxy_name = %proxy_name, error = %e, "failed to start proxy");
        }

        tracing::info!(proxy_name = %proxy_name, "proxy registered");

        let remote_addr = if remote_port > 0 {
            Some(format!("0.0.0.0:{remote_port}"))
        } else {
            None
        };

        let resp = msg::NewProxyResp {
            proxy_name: Some(proxy_name),
            remote_addr,
            error: None,
        };
        msg::write_msg(writer, msg::TYPE_NEW_PROXY_RESP, &resp).await?;
    } else {
        anyhow::bail!("control not found for run_id: {run_id}");
    }

    Ok(())
}

/// Handle `CloseProxy` message - close an existing proxy.
fn handle_close_proxy(
    payload: &[u8],
    _writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    run_id: &str,
    cm: &Arc<ControlManager>,
    pm: &Arc<PortManager>,
    pr: &Arc<ProxyRegistry>,
) -> anyhow::Result<()> {
    let close_proxy: msg::CloseProxy = serde_json::from_slice(payload)?;
    let proxy_name = close_proxy.proxy_name.unwrap_or_default();

    tracing::info!(
        run_id = %run_id,
        proxy_name = %proxy_name,
        "close proxy request"
    );

    if let Some(port) = cm.remove_proxy_port(run_id, &proxy_name) {
        pm.release(port);
        tracing::info!(proxy_name = %proxy_name, port = port, "port released");
    }

    // Unregister and shutdown the proxy
    if let Err(e) = pr.unregister_proxy(&proxy_name) {
        tracing::warn!(proxy_name = %proxy_name, error = %e, "failed to unregister proxy");
    }

    tracing::info!(proxy_name = %proxy_name, "proxy closed");
    Ok(())
}


/// Handle `NewVisitorConn` message.
async fn handle_new_visitor_conn(
    payload: &[u8],
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    run_id: &str,
    cm: &Arc<ControlManager>,
    _pr: &Arc<ProxyRegistry>,
) -> anyhow::Result<()> {
    let visitor_conn: msg::NewVisitorConn = serde_json::from_slice(payload)?;
    let proxy_name = visitor_conn.proxy_name.clone().unwrap_or_default();
    let sign_key = visitor_conn.sign_key.clone().unwrap_or_default();

    tracing::info!(
        run_id = %run_id,
        proxy_name = %proxy_name,
        has_sign_key = !sign_key.is_empty(),
        "new visitor connection"
    );

    if cm.get(run_id).is_none() {
        let resp = msg::NewVisitorConnResp {
            proxy_name: None,
            error: Some("control not found".to_string()),
        };
        msg::write_msg(writer, msg::TYPE_NEW_VISITOR_CONN_RESP, &resp).await?;
        return Ok(());
    }

    let resp = msg::NewVisitorConnResp {
        proxy_name: Some(proxy_name),
        error: None,
    };
    msg::write_msg(writer, msg::TYPE_NEW_VISITOR_CONN_RESP, &resp).await?;
    Ok(())
}

/// Handle `NatHoleVisitor` message.
async fn handle_nat_hole_visitor(
    payload: &[u8],
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    nat_hole: &Arc<NatHoleCoordinator>,
) -> anyhow::Result<()> {
    let m: msg::NatHoleVisitor = serde_json::from_slice(payload)?;
    let resp = nat_hole.handle_visitor(m).await
        .map_err(|e| anyhow::anyhow!("nat hole visitor error: {e}"))?;
    msg::write_msg(writer, msg::TYPE_NAT_HOLE_RESP, &resp).await?;
    Ok(())
}

/// Handle `NatHoleClient` message.
async fn handle_nat_hole_client(
    payload: &[u8],
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    nat_hole: &Arc<NatHoleCoordinator>,
) -> anyhow::Result<()> {
    let m: msg::NatHoleClient = serde_json::from_slice(payload)?;
    let resp = nat_hole.handle_client(m).await
        .map_err(|e| anyhow::anyhow!("nat hole client error: {e}"))?;
    msg::write_msg(writer, msg::TYPE_NAT_HOLE_SID, &resp).await?;
    Ok(())
}

/// Handle `NatHoleReport` message.
async fn handle_nat_hole_report(
    payload: &[u8],
    _writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    nat_hole: &Arc<NatHoleCoordinator>,
) -> anyhow::Result<()> {
    let m: msg::NatHoleReport = serde_json::from_slice(payload)?;
    nat_hole.handle_report(m).await
        .map_err(|e| anyhow::anyhow!("nat hole report error: {e}"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[tokio::test]
    async fn test_handle_ping_success() {
        let verifier: Arc<dyn auth::Verifier + Send + Sync> =
            Arc::new(auth::AlwaysPass);

        let ping = msg::Ping {
            timestamp: Some(chrono::Utc::now().timestamp()),
            privilege_key: None,
        };
        let payload = serde_json::to_vec(&ping).unwrap();

        let mut writer = Vec::new();
        handle_ping(&payload, &mut writer, &verifier).await.unwrap();

        // Verify pong was written
        assert!(!writer.is_empty());
        
        // Parse the response
        let (msg_type, _) = msg::read_raw(&mut std::io::Cursor::new(&writer)).await.unwrap();
        assert_eq!(msg_type, msg::TYPE_PONG);
    }

    #[tokio::test]
    async fn test_handle_new_proxy_success() {
        let cm = Arc::new(ControlManager::new());
        let pm = Arc::new(PortManager::new());
        let pr = Arc::new(ProxyRegistry::new());

        // Register a control first
        let login = msg::Login {
            run_id: Some("test-run-id".into()),
            user: Some("test-user".into()),
            ..Default::default()
        };
        let control = crate::control::Control::new_for_tests(login);
        cm.add(control);

        let new_proxy = msg::NewProxy {
            proxy_name: Some("test-proxy".into()),
            proxy_type: Some("tcp".into()),
            remote_port: Some(8080),
            ..Default::default()
        };
        let payload = serde_json::to_vec(&new_proxy).unwrap();

        let mut writer = Vec::new();
        handle_new_proxy(&payload, &mut writer, "test-run-id", &cm, &pm, &pr, 0, 0, "")
            .await
            .unwrap();

        // Verify response was written
        assert!(!writer.is_empty());

        // Parse the response
        let (msg_type, resp_payload) = msg::read_raw(&mut std::io::Cursor::new(&writer))
            .await
            .unwrap();
        assert_eq!(msg_type, msg::TYPE_NEW_PROXY_RESP);

        let resp: msg::NewProxyResp = serde_json::from_slice(&resp_payload).unwrap();
        assert_eq!(resp.proxy_name, Some("test-proxy".into()));
        assert!(resp.error.is_none());
        assert_eq!(resp.remote_addr, Some("0.0.0.0:8080".into()));
    }

    #[tokio::test]
    async fn test_handle_new_proxy_port_reusable() {
        let cm = Arc::new(ControlManager::new());
        let pm = Arc::new(PortManager::new());
        let pr = Arc::new(ProxyRegistry::new());

        let login = msg::Login {
            run_id: Some("test-run-id".into()),
            ..Default::default()
        };
        let control = crate::control::Control::new_for_tests(login);
        cm.add(control);

        // Acquire the port first (simulates another proxy using same port in LB group)
        pm.acquire(8080).unwrap();

        let new_proxy = msg::NewProxy {
            proxy_name: Some("test-proxy".into()),
            proxy_type: Some("tcp".into()),
            remote_port: Some(8080),
            ..Default::default()
        };
        let payload = serde_json::to_vec(&new_proxy).unwrap();

        let mut writer = Vec::new();
        handle_new_proxy(&payload, &mut writer, "test-run-id", &cm, &pm, &pr, 0, 0, "")
            .await
            .unwrap();

        let (msg_type, resp_payload) = msg::read_raw(&mut std::io::Cursor::new(&writer))
            .await
            .unwrap();
        assert_eq!(msg_type, msg::TYPE_NEW_PROXY_RESP);

        let resp: msg::NewProxyResp = serde_json::from_slice(&resp_payload).unwrap();
        // With ref-counted PortManager, same port can be acquired by multiple proxies (LB groups)
        assert!(resp.error.is_none());
    }

    #[tokio::test]
    async fn test_handle_close_proxy() {
        let cm = Arc::new(ControlManager::new());
        let pm = Arc::new(PortManager::new());
        let pr = Arc::new(ProxyRegistry::new());

        let close_proxy = msg::CloseProxy {
            proxy_name: Some("test-proxy".into()),
        };
        let payload = serde_json::to_vec(&close_proxy).unwrap();

        let mut writer = Vec::new();
        handle_close_proxy(&payload, &mut writer, "test-run-id", &cm, &pm, &pr)
            .unwrap();
    }

    #[tokio::test]
    async fn test_handle_close_proxy_releases_port() {
        let cm = Arc::new(ControlManager::new());
        let pm = Arc::new(PortManager::new());
        let pr = Arc::new(ProxyRegistry::new());

        // Register a control with a proxy port
        let login = msg::Login {
            run_id: Some("test-run-id".into()),
            ..Default::default()
        };
        let mut control = crate::control::Control::new_for_tests(login);
        control.add_proxy_port("test-proxy".into(), 8080);
        cm.add(control);

        // Verify port is acquired
        pm.acquire(8080).unwrap();
        assert!(!pm.is_available(8080));

        // Close the proxy
        let close_proxy = msg::CloseProxy {
            proxy_name: Some("test-proxy".into()),
        };
        let payload = serde_json::to_vec(&close_proxy).unwrap();

        let mut writer = Vec::new();
        handle_close_proxy(&payload, &mut writer, "test-run-id", &cm, &pm, &pr)
            .unwrap();

        // Verify port is released
        assert!(pm.is_available(8080));
    }

    #[tokio::test]
    async fn test_service_new() {
        let cfg = frp_common::config::server::ServerConfig::default();
        let service = super::super::Service::new(cfg);

        assert_eq!(service.control_manager().count(), 0);
    }

    #[tokio::test]
    async fn test_service_shutdown() {
        let cfg = frp_common::config::server::ServerConfig::default();
        let service = super::super::Service::new(cfg);

        // Should not panic
        service.shutdown();
    }
}
