use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio::io::{AsyncWriteExt, AsyncReadExt};
use frp_common::config::server::ServerConfig;
use frp_common::config::common::{AuthMethod, PortsRange};
use frp_common::auth;
use frp_common::msg;
use frp_common::transport::tls as tls_transport;
use frp_common::transport::QuicListener;
use crate::control_manager::ControlManager;
use crate::nat_hole::NatHoleCoordinator;
use crate::port_manager::PortManager;
use crate::proxy_registry::ProxyRegistry;
use crate::vhost;

pub struct Service {
    cfg: ServerConfig,
    control_manager: Arc<ControlManager>,
    port_manager: Arc<PortManager>,
    proxy_registry: Arc<ProxyRegistry>,
    nat_hole: Arc<NatHoleCoordinator>,
    shutdown_tx: broadcast::Sender<()>,
}

impl Service {
    #[must_use]
    pub fn new(cfg: ServerConfig) -> Self {
        let port_manager = PortManager::with_allowed_ranges(
            cfg.allow_ports.iter().map(|p| match p {
                PortsRange::Single { single } => (*single, *single),
                PortsRange::Range { start, end } => (*start, *end),
            }).collect(),
        );

        let (shutdown_tx, _) = broadcast::channel(1);

        Self {
            cfg,
            control_manager: Arc::new(ControlManager::new()),
            port_manager: Arc::new(port_manager),
            proxy_registry: Arc::new(ProxyRegistry::new()),
            nat_hole: Arc::new(NatHoleCoordinator::new()),
            shutdown_tx,
        }
    }

    /// Get control manager reference.
    #[must_use]
    pub fn control_manager(&self) -> &Arc<ControlManager> {
        &self.control_manager
    }

    /// Get port manager reference.
    #[must_use]
    pub fn port_manager(&self) -> &Arc<PortManager> {
        &self.port_manager
    }

    /// Get proxy registry reference.
    #[must_use]
    pub fn proxy_registry(&self) -> &Arc<ProxyRegistry> {
        &self.proxy_registry
    }

    /// Get NAT hole coordinator reference.
    #[must_use]
    pub fn nat_hole(&self) -> &Arc<NatHoleCoordinator> {
        &self.nat_hole
    }

    /// Shutdown the service gracefully.
    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(());
    }

    /// Run the server main loop.
    ///
    /// # Errors
    /// Returns error if bind or accept fails.
    pub async fn run(&self) -> anyhow::Result<()> {
        let addr = format!("{}:{}", self.cfg.bind_addr, self.cfg.bind_port);
        let listener = TcpListener::bind(&addr).await?;
        let mut shutdown_rx = self.shutdown_tx.subscribe();

        tracing::info!(addr = %addr, "frps listening");

        self.spawn_vhost_http_listener();
        self.spawn_vhost_https_listener();
        self.spawn_tcpmux_http_connect_listener();
        self.spawn_quic_listener();
        self.spawn_dashboard();

        loop {
            tokio::select! {
                result = listener.accept() => {
                    match result {
                        Ok((stream, peer_addr)) => {
                            tracing::info!(peer = %peer_addr, "new connection");

                            let cm = self.control_manager.clone();
                            let pm = self.port_manager.clone();
                            let pr = self.proxy_registry.clone();
                            let nat_hole = self.nat_hole.clone();
                            let auth_method = self.cfg.auth.method.clone();
                            let additional_scopes = self.cfg.auth.additional_scopes.clone();
                            let token = self.cfg.auth.token.clone();
                            let disable_custom_tls_first_byte = self.cfg.transport.tls.disable_custom_tls_first_byte;
                            let vhost_http_port = self.cfg.vhost_http_port;
                            let vhost_https_port = self.cfg.vhost_https_port;
                            let mut conn_shutdown_rx = self.shutdown_tx.subscribe();

                            tokio::spawn(async move {
                                let verifier: Arc<dyn auth::Verifier + Send + Sync> = match auth_method {
                                    AuthMethod::Token => Arc::new(auth::TokenAuth::new(additional_scopes, token)),
                                    AuthMethod::Oidc => Arc::new(auth::AlwaysPass),
                                };

                                tokio::select! {
                                    result = handle_control_connection(stream, cm, pm, pr, verifier, disable_custom_tls_first_byte, nat_hole, vhost_http_port, vhost_https_port) => {
                                        if let Err(e) = result {
                                            tracing::warn!(error = %e, "control connection closed");
                                        }
                                    }
                                    _ = conn_shutdown_rx.recv() => {
                                        tracing::info!("connection closed due to shutdown");
                                    }
                                }
                            });
                        }
                        Err(e) => {
                            tracing::error!(error = %e, "accept failed");
                        }
                    }
                }
                _ = shutdown_rx.recv() => {
                    tracing::info!("shutdown signal received");
                    break;
                }
            }
        }

        tracing::info!("server stopped");
        Ok(())
    }

    fn spawn_vhost_http_listener(&self) {
        if self.cfg.vhost_http_port > 0 {
            let http_routes = self.proxy_registry.get_http_routes();
            let port = self.cfg.vhost_http_port;

            tokio::spawn(async move {
                if let Err(e) = run_vhost_http_listener(port, http_routes).await {
                    tracing::error!(port = port, error = %e, "vhost http listener error");
                }
            });

            tracing::info!(port = port, "vhost http proxy listening");
        }
    }

    fn spawn_vhost_https_listener(&self) {
        if self.cfg.vhost_https_port > 0 {
            let http_routes = self.proxy_registry.get_http_routes();
            let port = self.cfg.vhost_https_port;
            let tls_cert_file = self.cfg.transport.tls.inner.cert_file.clone();
            let tls_key_file = self.cfg.transport.tls.inner.key_file.clone();
            let tls_ca_file = self.cfg.transport.tls.inner.trusted_ca_file.clone();

            tokio::spawn(async move {
                if let Err(e) = run_vhost_https_listener(port, http_routes, tls_cert_file, tls_key_file, tls_ca_file).await {
                    tracing::error!(port = port, error = %e, "vhost https listener error");
                }
            });

            tracing::info!(port = port, "vhost https proxy listening");
        }
    }

    fn spawn_tcpmux_http_connect_listener(&self) {
        if self.cfg.tcpmux_http_connect_port > 0 {
            let http_routes = self.proxy_registry.get_http_routes();
            let port = self.cfg.tcpmux_http_connect_port;
            let passthrough = self.cfg.tcpmux_passthrough;

            tokio::spawn(async move {
                if let Err(e) = run_tcpmux_http_connect_listener(port, http_routes, passthrough).await {
                    tracing::error!(port = port, error = %e, "tcpmux httpconnect listener error");
                }
            });

            tracing::info!(port = port, "tcpmux httpconnect proxy listening");
        }
    }

    fn spawn_quic_listener(&self) {
        if self.cfg.quic_bind_port == 0 {
            return;
        }

        let bind_addr = self.cfg.bind_addr.clone();
        let quic_port = self.cfg.quic_bind_port;
        let cert_path = if self.cfg.transport.tls.inner.cert_file.is_empty() {
            None
        } else {
            Some(self.cfg.transport.tls.inner.cert_file.as_str())
        };
        let key_path = if self.cfg.transport.tls.inner.key_file.is_empty() {
            None
        } else {
            Some(self.cfg.transport.tls.inner.key_file.as_str())
        };
        let ca_path = if self.cfg.transport.tls.inner.trusted_ca_file.is_empty() {
            None
        } else {
            Some(self.cfg.transport.tls.inner.trusted_ca_file.as_str())
        };
        let quic_options = &self.cfg.transport.quic;

        match QuicListener::new(
            &format!("{bind_addr}:{quic_port}"),
            "localhost",
            cert_path,
            key_path,
            ca_path,
            quic_options,
        ) {
            Ok(listener) => {
                let quic_addr = listener.local_addr();
                tracing::info!(addr = %quic_addr, "frps QUIC listener started");

                let cm = self.control_manager.clone();
                let pm = self.port_manager.clone();
                let pr = self.proxy_registry.clone();
                let nat_hole = self.nat_hole.clone();
                let auth_method = self.cfg.auth.method.clone();
                let additional_scopes = self.cfg.auth.additional_scopes.clone();
                let token = self.cfg.auth.token.clone();
                let vhost_http_port = self.cfg.vhost_http_port;
                let vhost_https_port = self.cfg.vhost_https_port;
                let mut quic_shutdown_rx = self.shutdown_tx.subscribe();

                tokio::spawn(async move {
                    tokio::select! {
                        result = run_quic_listener(listener, cm, pm, pr, auth_method, additional_scopes, token, nat_hole, vhost_http_port, vhost_https_port) => {
                            if let Err(e) = result {
                                tracing::error!(error = %e, "QUIC listener error");
                            }
                        }
                        _ = quic_shutdown_rx.recv() => {
                            tracing::info!("QUIC listener shutting down");
                        }
                    }
                });
            }
            Err(e) => {
                tracing::error!(error = %e, "failed to start QUIC listener");
            }
        }
    }

    fn spawn_dashboard(&self) {
        if self.cfg.web_server.port == 0 {
            return;
        }

        let dashboard_addr = format!(
            "{}:{}",
            if self.cfg.web_server.addr.is_empty() {
                "0.0.0.0"
            } else {
                &self.cfg.web_server.addr
            },
            self.cfg.web_server.port
        );
        let dashboard_socket_addr: std::net::SocketAddr = match dashboard_addr.parse() {
            Ok(a) => a,
            Err(e) => {
                tracing::error!(addr = %dashboard_addr, error = %e, "invalid dashboard address");
                return;
            }
        };
        let registry = self.proxy_registry.clone();
        let control_manager = self.control_manager.clone();
        let bind_port = self.cfg.bind_port;
        let username = self.cfg.web_server.user.clone();
        let password = self.cfg.web_server.password.clone();
        let tls_config = self.cfg.web_server.tls.clone();

        tokio::spawn(async move {
            if let Err(e) = crate::dashboard::start_dashboard(
                dashboard_socket_addr,
                registry,
                control_manager,
                bind_port,
                username,
                password,
                tls_config.as_ref(),
            )
            .await
            {
                tracing::error!(error = %e, "dashboard error");
            }
        });

        tracing::info!(addr = %dashboard_addr, "dashboard API listening");
    }
}

async fn handle_control_connection(
    mut stream: tokio::net::TcpStream,
    cm: Arc<ControlManager>,
    pm: Arc<PortManager>,
    pr: Arc<ProxyRegistry>,
    verifier: Arc<dyn auth::Verifier + Send + Sync>,
    disable_custom_tls_first_byte: bool,
    nat_hole: Arc<NatHoleCoordinator>,
    vhost_http_port: u16,
    vhost_https_port: u16,
) -> anyhow::Result<()> {
    if !disable_custom_tls_first_byte {
        match tls_transport::peek_tls_first_byte(&mut stream).await {
            Ok(true) => {
                tracing::debug!("detected TLS first byte (0x17), consuming it");
                if let Err(e) = tls_transport::consume_tls_first_byte(&mut stream).await {
                    tracing::warn!(error = %e, "failed to consume TLS first byte");
                }
            }
            Ok(false) => {
                tracing::debug!("first byte is not TLS marker, treating as plain TCP");
            }
            Err(e) => {
                tracing::debug!(error = %e, "failed to peek first byte, treating as plain TCP");
            }
        }
    }

    handle_generic_control_connection(stream, cm, pm, pr, verifier, nat_hole, vhost_http_port, vhost_https_port).await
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
) -> anyhow::Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let (reader, writer) = tokio::io::split(stream);
    let mut reader = tokio::io::BufReader::new(reader);
    let mut writer = tokio::io::BufWriter::new(writer);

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
    let mut control = crate::control::Control::new(login.clone());
    control.run_id = run_id.clone();

    cm.add(control);
    tracing::info!(run_id = %run_id, "control registered");

    let resp = msg::LoginResp {
        version: Some("0.1.0".into()),
        run_id: Some(run_id.clone()),
        error: None,
    };
    msg::write_msg(&mut writer, msg::TYPE_LOGIN_RESP, &resp).await?;

    let result = message_loop(&mut reader, &mut writer, &run_id, &cm, &pm, &pr, &verifier, &nat_hole, vhost_http_port, vhost_https_port).await;

    cm.del(&run_id);
    tracing::info!(run_id = %run_id, "control deregistered");

    result
}

/// Run QUIC listener - accepts connections and streams.
async fn run_quic_listener(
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

        tokio::spawn(async move {
            if let Err(e) = handle_generic_control_connection(stream, cm, pm, pr, verifier, nat_hole, vhost_http_port, vhost_https_port).await {
                tracing::error!(error = %e, "QUIC stream connection error");
            }
        });
    }
}

/// Main message loop after successful login.
async fn message_loop(
    reader: &mut (impl tokio::io::AsyncRead + Unpin),
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    run_id: &str,
    cm: &Arc<ControlManager>,
    pm: &Arc<PortManager>,
    pr: &Arc<ProxyRegistry>,
    verifier: &Arc<dyn auth::Verifier + Send + Sync>,
    nat_hole: &Arc<NatHoleCoordinator>,
    vhost_http_port: u16,
    vhost_https_port: u16,
) -> anyhow::Result<()> {
    loop {
        let (msg_type, payload) = match msg::read_raw(reader).await {
            Ok(v) => v,
            Err(e) => {
                // Check for EOF (connection closed)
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
                handle_new_proxy(&payload, writer, run_id, cm, pm, pr, vhost_http_port, vhost_https_port).await?;
            }
            msg::TYPE_CLOSE_PROXY => {
                handle_close_proxy(&payload, writer, run_id, cm, pm, pr).await?;
            }
            msg::TYPE_NEW_WORK_CONN => {
                handle_new_work_conn(&payload, run_id, cm, pr)?;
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
                tracing::warn!(run_id = %run_id, msg_type, "unexpected message type");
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
    _vhost_https_port: u16,
) -> anyhow::Result<()> {
    let new_proxy: msg::NewProxy = serde_json::from_slice(payload)?;
    let proxy_name = new_proxy.proxy_name.clone().unwrap_or_default();
    let proxy_type = new_proxy.proxy_type.clone().unwrap_or_default();

    tracing::info!(
        run_id = %run_id,
        proxy_name = %proxy_name,
        proxy_type = %proxy_type,
        "new proxy request"
    );

    // Get local address from proxy config
    let local_ip = new_proxy.metas.as_ref().and_then(|m| m.get("local_ip").cloned()).unwrap_or_else(|| "127.0.0.1".to_string());
    let local_port = new_proxy.metas.as_ref().and_then(|m| m.get("local_port").and_then(|v| v.parse().ok())).unwrap_or(0);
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
    if let Some(control) = cm.get(run_id) {
        let mut ctrl = control.write().await;
        if remote_port > 0 {
            if let Ok(p) = u16::try_from(remote_port.unsigned_abs()) {
                ctrl.add_proxy_port(proxy_name.clone(), p);
            }
        }

        // Register and start proxy based on type
        let result = match proxy_type.as_str() {
            "tcp" if remote_port > 0 => {
                pr.register_tcp_proxy(
                    proxy_name.clone(),
                    local_ip,
                    local_port,
                    remote_port,
                ).await
            }
            "udp" if remote_port > 0 => {
                pr.register_udp_proxy(
                    proxy_name.clone(),
                    local_ip,
                    local_port,
                    remote_port,
                ).await
            }
            "http" => {
                let vhost_port = new_proxy.metas.as_ref()
                    .and_then(|m| m.get("vhost_port").and_then(|v| v.parse().ok()))
                    .unwrap_or(i32::from(vhost_http_port));
                let custom_domains = new_proxy.custom_domains.clone().unwrap_or_default();
                if vhost_port > 0 {
                    pr.register_http_proxy(
                        proxy_name.clone(),
                        local_ip,
                        local_port,
                        remote_port,
                        vhost_port,
                        custom_domains,
                    ).await
                } else {
                    tracing::warn!(proxy_name = %proxy_name, "no vhost_http_port configured");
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
async fn handle_close_proxy(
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

    if let Some(control) = cm.get(run_id) {
        let mut ctrl = control.write().await;
        if let Some(port) = ctrl.remove_proxy_port(&proxy_name) {
            pm.release(port);
            tracing::info!(proxy_name = %proxy_name, port = port, "port released");
        }
    }

    // Unregister and shutdown the proxy
    if let Err(e) = pr.unregister_proxy(&proxy_name) {
        tracing::warn!(proxy_name = %proxy_name, error = %e, "failed to unregister proxy");
    }

    tracing::info!(proxy_name = %proxy_name, "proxy closed");
    Ok(())
}

/// Handle `NewWorkConn` message - register a new work connection.
fn handle_new_work_conn(
    payload: &[u8],
    run_id: &str,
    cm: &Arc<ControlManager>,
    _pr: &Arc<ProxyRegistry>,
) -> anyhow::Result<()> {
    let new_work_conn: msg::NewWorkConn = serde_json::from_slice(payload)?;

    tracing::info!(
        run_id = %run_id,
        client_run_id = ?new_work_conn.run_id,
        "new work connection"
    );

    if let Some(_control) = cm.get(run_id) {
        tracing::info!("work connection registered");
    }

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
        let control = crate::control::Control::new(login);
        cm.add(control);

        let new_proxy = msg::NewProxy {
            proxy_name: Some("test-proxy".into()),
            proxy_type: Some("tcp".into()),
            remote_port: Some(8080),
            ..Default::default()
        };
        let payload = serde_json::to_vec(&new_proxy).unwrap();

        let mut writer = Vec::new();
        handle_new_proxy(&payload, &mut writer, "test-run-id", &cm, &pm, &pr, 0, 0)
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
    async fn test_handle_new_proxy_port_unavailable() {
        let cm = Arc::new(ControlManager::new());
        let pm = Arc::new(PortManager::new());
        let pr = Arc::new(ProxyRegistry::new());

        // Register a control
        let login = msg::Login {
            run_id: Some("test-run-id".into()),
            ..Default::default()
        };
        let control = crate::control::Control::new(login);
        cm.add(control);

        // Acquire the port first
        pm.acquire(8080).unwrap();

        let new_proxy = msg::NewProxy {
            proxy_name: Some("test-proxy".into()),
            proxy_type: Some("tcp".into()),
            remote_port: Some(8080),
            ..Default::default()
        };
        let payload = serde_json::to_vec(&new_proxy).unwrap();

        let mut writer = Vec::new();
        handle_new_proxy(&payload, &mut writer, "test-run-id", &cm, &pm, &pr, 0, 0)
            .await
            .unwrap();

        // Parse the response
        let (msg_type, resp_payload) = msg::read_raw(&mut std::io::Cursor::new(&writer))
            .await
            .unwrap();
        assert_eq!(msg_type, msg::TYPE_NEW_PROXY_RESP);

        let resp: msg::NewProxyResp = serde_json::from_slice(&resp_payload).unwrap();
        assert!(resp.error.is_some());
        assert!(resp.error.unwrap().contains("unavailable"));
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
            .await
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
        let mut control = crate::control::Control::new(login);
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
            .await
            .unwrap();

        // Verify port is released
        assert!(pm.is_available(8080));
    }

    #[tokio::test]
    async fn test_handle_new_work_conn() {
        let cm = Arc::new(ControlManager::new());
        let pr = Arc::new(ProxyRegistry::new());

        // Register a control
        let login = msg::Login {
            run_id: Some("test-run-id".into()),
            ..Default::default()
        };
        let control = crate::control::Control::new(login);
        cm.add(control);

        let new_work_conn = msg::NewWorkConn {
            run_id: Some("client-run-id".into()),
            privilege_key: None,
            timestamp: Some(chrono::Utc::now().timestamp()),
        };
        let payload = serde_json::to_vec(&new_work_conn).unwrap();

        handle_new_work_conn(&payload, "test-run-id", &cm, &pr)
            .unwrap();
    }

    #[tokio::test]
    async fn test_service_new() {
        let cfg = ServerConfig::default();
        let service = Service::new(cfg);

        assert_eq!(service.control_manager().count(), 0);
    }

    #[tokio::test]
    async fn test_service_shutdown() {
        let cfg = ServerConfig::default();
        let service = Service::new(cfg);

        // Should not panic
        service.shutdown();
    }
}

async fn run_vhost_http_listener(
    port: u16,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(format!("0.0.0.0:{port}")).await?;

    tracing::info!(port = port, "vhost http listener started");

    loop {
        match listener.accept().await {
            Ok((conn, peer_addr)) => {
                tracing::debug!(peer = %peer_addr, "vhost http connection");

                let routes = http_routes.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_vhost_http_conn(conn, routes).await {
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
) -> anyhow::Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use tokio::io::AsyncWriteExt;

    let (host, buffer) = vhost::extract_host_from_http_header(&mut conn).await?;

    let local_addr = {
        let routes = http_routes.read().await;
        if let Some((local_ip, local_port)) = routes.route(&host) {
            format!("{local_ip}:{local_port}")
        } else {
            tracing::warn!(host = %host, "no route found");
            return Ok(());
        }
    };

    let mut local_conn = tokio::net::TcpStream::connect(&local_addr).await?;
    local_conn.write_all(&buffer).await?;

    crate::proxy::join(conn, local_conn).await?;

    Ok(())
}

async fn run_vhost_https_listener(
    port: u16,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
    tls_cert_file: String,
    tls_key_file: String,
    tls_ca_file: String,
) -> anyhow::Result<()> {
    use frp_common::transport::tls as tls_transport;

    // Build TLS acceptor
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

                tokio::spawn(async move {
                    match acceptor.accept(conn).await {
                        Ok(tls_stream) => {
                            if let Err(e) = handle_vhost_https_conn(tls_stream, routes).await {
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
) -> anyhow::Result<()> {
    use tokio::io::AsyncWriteExt;

    let server_name = tls_stream
        .get_ref()
        .1
        .server_name()
        .map(std::string::ToString::to_string)
        .unwrap_or_default();

    tracing::debug!(sni = %server_name, "extracted SNI from HTTPS connection");

    let (host, buffer) = vhost::extract_host_from_http_header(&mut tls_stream).await?;

    let local_addr = {
        let routes = http_routes.read().await;
        if let Some((local_ip, local_port)) = routes.route(&host) {
            format!("{local_ip}:{local_port}")
        } else {
            tracing::warn!(host = %host, sni = %server_name, "no route found for host");
            return Ok(());
        }
    };

    tracing::debug!(host = %host, sni = %server_name, local_addr = %local_addr, "routing to local service");

    let mut local_conn = tokio::net::TcpStream::connect(&local_addr).await?;
    local_conn.write_all(&buffer).await?;

    crate::proxy::join(tls_stream, local_conn).await?;

    Ok(())
}

#[allow(dead_code)]
async fn run_websocket_listener(
    port: u16,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(format!("0.0.0.0:{port}")).await?;

    tracing::info!(port = port, "websocket listener started");

    loop {
        match listener.accept().await {
            Ok((conn, peer_addr)) => {
                tracing::debug!(peer = %peer_addr, "websocket connection");

                let routes = http_routes.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_websocket_conn(conn, routes).await {
                        tracing::warn!(peer = %peer_addr, error = %e, "websocket connection closed");
                    }
                });
            }
            Err(e) => {
                tracing::error!(error = %e, "websocket accept failed");
            }
        }
    }
}

#[allow(dead_code)]
async fn handle_websocket_conn<S>(
    stream: S,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
) -> anyhow::Result<()>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use futures_util::{stream::StreamExt, SinkExt};
    use tokio_tungstenite::{tungstenite, accept_async, WebSocketStream};

    let ws_stream: WebSocketStream<S> = accept_async(stream).await?;
    let (mut ws_sender, mut ws_receiver) = ws_stream.split();

    let mut first_msg: Option<tungstenite::Message> = tokio::select! {
        msg = ws_receiver.next() => {
            match msg {
                Some(Ok(m)) => Some(m),
                _ => None,
            }
        }
        () = tokio::time::sleep(tokio::time::Duration::from_secs(5)) => None,
    };

    let host = if let Some(tungstenite::Message::Text(msg)) = first_msg.take() {
        if let Ok(req) = serde_json::from_str::<serde_json::Value>(&msg) {
            req.get("host").and_then(|v| v.as_str()).map(std::string::ToString::to_string).unwrap_or_default()
        } else {
            String::new()
        }
    } else {
        String::new()
    };

    let local_addr = {
        let routes = http_routes.read().await;
        if let Some((local_ip, local_port)) = routes.route(&host) {
            format!("{local_ip}:{local_port}")
        } else if let Some((local_ip, local_port)) = routes.route("*") {
            format!("{local_ip}:{local_port}")
        } else {
            return Ok(());
        }
    };

    tracing::debug!(host = %host, local_addr = %local_addr, "routing to local service");

    let local_conn = tokio::net::TcpStream::connect(&local_addr).await?;
    let (mut local_reader, mut local_writer) = tokio::io::split(local_conn);

    if let Some(tungstenite::Message::Text(msg)) = first_msg {
        local_writer.write_all(msg.as_bytes()).await?;
    }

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
                tungstenite::Message::Text(text) => {
                    if local_writer.write_all(text.as_bytes()).await.is_err() {
                        break;
                    }
                }
                tungstenite::Message::Binary(data) => {
                    if local_writer.write_all(&data).await.is_err() {
                        break;
                    }
                }
                tungstenite::Message::Close(_) => {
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
            if ws_sender.send(tungstenite::Message::Binary(buf[..n].to_vec().into())).await.is_err() {
                break;
            }
        }
        let _ = ws_sender.close().await;
    };

    tokio::join!(ws_to_local, local_to_ws);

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

async fn run_tcpmux_http_connect_listener(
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
        if let Some((ip, port)) = routes.route(&host) {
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
