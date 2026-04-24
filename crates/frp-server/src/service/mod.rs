mod handler;
mod vhost_listener;

use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use frp_common::config::server::ServerConfig;
use frp_common::config::common::{AuthMethod, PortsRange};
use frp_common::auth;
use crate::control_manager::ControlManager;
use crate::nat_hole::NatHoleCoordinator;
use crate::port_manager::PortManager;
use crate::proxy_registry::ProxyRegistry;

pub struct Service {
    cfg: ServerConfig,
    control_manager: Arc<ControlManager>,
    port_manager: Arc<PortManager>,
    proxy_registry: Arc<ProxyRegistry>,
    nat_hole: Arc<NatHoleCoordinator>,
    shutdown_tx: broadcast::Sender<()>,
    tls_acceptor: Option<Arc<tokio_rustls::TlsAcceptor>>,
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

        let tls_acceptor = Self::build_tls_acceptor(&cfg);

        Self {
            cfg,
            control_manager: Arc::new(ControlManager::new()),
            port_manager: Arc::new(port_manager),
            proxy_registry: Arc::new(ProxyRegistry::new()),
            nat_hole: Arc::new(NatHoleCoordinator::new()),
            shutdown_tx,
            tls_acceptor,
        }
    }

    fn build_tls_acceptor(cfg: &ServerConfig) -> Option<Arc<tokio_rustls::TlsAcceptor>> {
        if !cfg.transport.tls.force && cfg.transport.tls.inner.cert_file.is_empty() {
            return None;
        }

        let cert_path = if cfg.transport.tls.inner.cert_file.is_empty() { None } else { Some(cfg.transport.tls.inner.cert_file.as_str()) };
        let key_path = if cfg.transport.tls.inner.key_file.is_empty() { None } else { Some(cfg.transport.tls.inner.key_file.as_str()) };
        let ca_path = if cfg.transport.tls.inner.trusted_ca_file.is_empty() { None } else { Some(cfg.transport.tls.inner.trusted_ca_file.as_str()) };

        match frp_common::transport::tls::new_server_tls_config(cert_path, key_path, ca_path) {
            Ok(server_config) => {
                tracing::info!("TLS acceptor created for main bind port");
                Some(Arc::new(tokio_rustls::TlsAcceptor::from(Arc::new(server_config))))
            }
            Err(_) if cfg.transport.tls.force => {
                // tls.force=true but no cert/key configured — generate self-signed
                match frp_common::transport::tls::new_random_self_signed_cert() {
                    Ok((cert_der, key_der)) => {
                        tracing::info!("using auto-generated self-signed TLS certificate");
                        let cert = rustls::pki_types::CertificateDer::from(cert_der);
                        let key = rustls::pki_types::PrivateKeyDer::Pkcs8(
                            rustls::pki_types::PrivatePkcs8KeyDer::from(key_der),
                        );

                        match rustls::ServerConfig::builder()
                            .with_no_client_auth()
                            .with_single_cert(vec![cert], key)
                        {
                            Ok(mut server_config) => {
                                // Enable TLS session resumption
                                server_config.session_storage = rustls::server::ServerSessionMemoryCache::new(512);
                                // Set ticketer if available (session resumption for TLS 1.2)
                                if let Ok(ticketer) = rustls::crypto::ring::Ticketer::new() {
                                    server_config.ticketer = ticketer;
                                }
                                Some(Arc::new(tokio_rustls::TlsAcceptor::from(Arc::new(server_config))))
                            }
                            Err(e) => {
                                tracing::error!(error = %e, "invalid self-signed cert/key");
                                None
                            }
                        }
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "failed to generate self-signed TLS cert");
                        None
                    }
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "failed to create TLS config from files");
                None
            }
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
                            let _ = stream.set_nodelay(true);
                            tracing::info!(peer = %peer_addr, "new connection");

                            let cm = self.control_manager.clone();
                            let pm = self.port_manager.clone();
                            let pr = self.proxy_registry.clone();
                            let nat_hole = self.nat_hole.clone();
                            let tls_acceptor = self.tls_acceptor.clone();
                            let auth_method = self.cfg.auth.method.clone();
                            let additional_scopes = self.cfg.auth.additional_scopes.clone();
                            let token = self.cfg.auth.token.clone();
                            let disable_custom_tls_first_byte = self.cfg.transport.tls.disable_custom_tls_first_byte;
                            let vhost_http_port = self.cfg.vhost_http_port;
                            let vhost_https_port = self.cfg.vhost_https_port;
                            let tcp_mux = self.cfg.transport.tcp_mux;
                            let mut conn_shutdown_rx = self.shutdown_tx.subscribe();

                            tokio::spawn(async move {
                                let verifier: Arc<dyn auth::Verifier + Send + Sync> = match auth_method {
                                    AuthMethod::Token => Arc::new(auth::TokenAuth::new(additional_scopes, token.clone())),
                                    AuthMethod::Oidc => Arc::new(auth::AlwaysPass),
                                };

                                tokio::select! {
                                    result = async {
                                        if tcp_mux {
                                            handler::handle_muxed_connection(
                                                stream, cm, pm, pr, verifier, disable_custom_tls_first_byte,
                                                nat_hole, vhost_http_port, vhost_https_port, token, tls_acceptor,
                                            ).await
                                        } else {
                                            handler::handle_control_connection(
                                                stream, cm, pm, pr, verifier, disable_custom_tls_first_byte,
                                                nat_hole, vhost_http_port, vhost_https_port, token, tls_acceptor,
                                            ).await
                                        }
                                    } => {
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
            let cm = self.control_manager.clone();
            let pr = self.proxy_registry.clone();

            tokio::spawn(async move {
                if let Err(e) = vhost_listener::run_vhost_http_listener(port, http_routes, cm, pr).await {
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
            let cm = self.control_manager.clone();
            let pr = self.proxy_registry.clone();

            tokio::spawn(async move {
                if let Err(e) = vhost_listener::run_vhost_https_listener(port, http_routes, tls_cert_file, tls_key_file, tls_ca_file, cm, pr).await {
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
                if let Err(e) = vhost_listener::run_tcpmux_http_connect_listener(port, http_routes, passthrough).await {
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

        match frp_common::transport::QuicListener::new(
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
                        result = handler::run_quic_listener(listener, cm, pm, pr, auth_method, additional_scopes, token, nat_hole, vhost_http_port, vhost_https_port) => {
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
