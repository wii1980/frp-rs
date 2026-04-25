#![allow(clippy::missing_errors_doc)]

use std::sync::Arc;
use tokio::io::AsyncWrite;
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::mpsc;
use tokio::sync::RwLock;
use frp_common::config::client::ClientConfig;
use frp_common::transport::ConnectorFactory;
use crate::control::Control;
use crate::event::{Event, EventHandler, EventSender, LogEventHandler};
use crate::proxy_manager::ProxyManager;
use crate::visitor_manager::VisitorManager;

pub struct Service {
    cfg: ClientConfig,
    control: Control,
    proxy_manager: Arc<RwLock<ProxyManager>>,
    visitor_manager: Arc<RwLock<VisitorManager>>,
    event_sender: Option<EventSender>,
    reload_config: Option<ClientConfig>,
    reload_tx: Option<tokio::sync::mpsc::Sender<()>>,
    reload_rx: Option<tokio::sync::mpsc::Receiver<()>>,
}

impl Service {
    /// # Panics
    /// Panics if the default TCP connector factory is not registered (should never happen).
    #[must_use]
    pub fn new(cfg: ClientConfig) -> Self {
        let proxy_manager = Arc::new(RwLock::new(ProxyManager::new()));
        let visitor_manager = Arc::new(RwLock::new(VisitorManager::new()));

        let connector = if cfg.common.transport.tls.enable {
            let tls_cfg = &cfg.common.transport.tls;
            let inner = &tls_cfg.inner;
            ConnectorFactory::create_tls_with_options(
                cfg.common.server_addr.clone(),
                if inner.cert_file.is_empty() { None } else { Some(inner.cert_file.clone()) },
                if inner.key_file.is_empty() { None } else { Some(inner.key_file.clone()) },
                if inner.trusted_ca_file.is_empty() { None } else { Some(inner.trusted_ca_file.clone()) },
                tls_cfg.disable_custom_tls_first_byte,
            )
        } else {
            ConnectorFactory::create(&cfg.common.transport.protocol)
                .unwrap_or_else(|e| {
                    tracing::warn!(protocol = %cfg.common.transport.protocol, error = %e, "unsupported protocol, falling back to tcp");
                    ConnectorFactory::create("tcp").expect("tcp connector should always be available")
                })
        };

        let connector = if cfg.common.transport.tcp_mux {
            let keepalive: u64 = cfg.common.transport.tcp_mux_keepalive_interval.max(1).try_into().unwrap_or(30);
            connector.into_yamux(keepalive)
        } else {
            connector
        };

        let mut control = Control::new(cfg.common.clone(), proxy_manager.clone(), connector);

        let (event_sender, event_receiver) = crate::event::channel();
        let event_sender: EventSender = event_sender.into();
        control.set_event_sender(event_sender.clone());

        let (reload_tx, reload_rx) = tokio::sync::mpsc::channel::<()>(1);

        let service = Self {
            cfg,
            control,
            proxy_manager,
            visitor_manager,
            event_sender: Some(event_sender),
            reload_config: None,
            reload_tx: Some(reload_tx),
            reload_rx: Some(reload_rx),
        };

        Service::spawn_event_handler(event_receiver);
        service
    }

    fn spawn_event_handler(mut receiver: mpsc::UnboundedReceiver<Event>) {
        let mut handler = LogEventHandler::new();
        tokio::spawn(async move {
            while let Some(event) = receiver.recv().await {
                let _ = handler.handle(event).await;
            }
        });
    }

    pub async fn add_proxies(&mut self) {
        for proxy in &self.cfg.proxies {
            self.proxy_manager.write().await.add(proxy.clone());
        }
    }

    pub async fn add_visitors(&self) {
        let visitor_manager = self.visitor_manager.write().await;
        for visitor in &self.cfg.visitors {
            visitor_manager.add_async(visitor.clone()).await;
        }
    }

    async fn start_visitors(&self) -> anyhow::Result<()> {
        let visitor_manager = self.visitor_manager.read().await;
        let visitors = visitor_manager.list().await;

        for visitor in visitors {
            let config = visitor.config().clone();
            let server_addr = self.cfg.common.server_addr.clone();
            let server_port = self.cfg.common.server_port;
            let secret_key = config.secret_key.clone();
            let run_id = Some(self.control.run_id.clone());

            visitor_manager
                .start_visitor(config, server_addr, server_port, secret_key, run_id)
                .await?;
        }

        Ok(())
    }

    #[allow(dead_code)]
    async fn register_proxies(
        &self,
        writer: &mut (impl AsyncWrite + Unpin),
    ) -> anyhow::Result<()> {
        let proxy_manager = self.proxy_manager.read().await;
        for proxy in proxy_manager.list() {
            self.control.new_proxy(writer, proxy).await?;
        }
        Ok(())
    }

    pub fn set_reload_config(&mut self, cfg: ClientConfig) {
        self.reload_config = Some(cfg);
    }

    async fn reload_proxies(&self) -> anyhow::Result<()> {
        let Some(new_cfg) = &self.reload_config else {
            return Ok(());
        };

        let current_proxies = {
            let pm = self.proxy_manager.read().await;
            let mut names = Vec::new();
            for proxy in pm.list() {
                names.push(proxy.name.clone());
            }
            names
        };

        let new_proxy_names: std::collections::HashSet<_> = new_cfg
            .proxies
            .iter()
            .map(|p| p.name.clone())
            .collect();

        let mut to_remove = Vec::new();
        for name in &current_proxies {
            if !new_proxy_names.contains(name) {
                to_remove.push(name.clone());
            }
        }

        for name in &to_remove {
            tracing::info!(proxy = %name, "removing proxy");
            self.proxy_manager.write().await.del(name.as_str());
            if let Some(ref sender) = self.event_sender {
                let _ = sender.proxy_closed(name.as_str());
            }
        }

        let mut to_add = Vec::new();
        for proxy in &new_cfg.proxies {
            if !current_proxies.contains(&proxy.name) {
                to_add.push(proxy.clone());
            }
        }

        for proxy in &to_add {
            tracing::info!(proxy = %proxy.name, "adding proxy");
            self.proxy_manager.write().await.add(proxy.clone());
            if let Some(ref sender) = self.event_sender {
                let _ = sender.proxy_started(proxy.name.as_str());
            }
        }

        if let Some(ref sender) = self.event_sender {
            let _ = sender.config_reloaded();
        }

        Ok(())
    }

    async fn handle_sighup(&mut self) {
        if let Some(new_cfg) = self.reload_config.take() {
            tracing::info!("reloading configuration");
            self.cfg = new_cfg;

            if let Err(e) = self.reload_proxies().await {
                tracing::error!(error = %e, "failed to reload proxies");
            }
        }
    }

    pub async fn run(&mut self) -> anyhow::Result<()> {
        self.add_proxies().await;
        self.add_visitors().await;

        // Start admin API if configured
        if self.cfg.common.web_server.port > 0 {
            let admin_addr = format!(
                "{}:{}",
                if self.cfg.common.web_server.addr.is_empty() {
                    "127.0.0.1"
                } else {
                    &self.cfg.common.web_server.addr
                },
                self.cfg.common.web_server.port
            );
            let admin_socket_addr: std::net::SocketAddr = match admin_addr.parse() {
                Ok(a) => a,
                Err(e) => {
                    tracing::error!(addr = %admin_addr, error = %e, "invalid admin address");
                    return Err(e.into());
                }
            };
            let server_addr = self.cfg.common.server_addr.clone();
            let server_port = self.cfg.common.server_port;
            let user = self.cfg.common.user.clone();
            let client_id = self.cfg.common.client_id.clone();
            let proxy_manager = self.proxy_manager.clone();
            let admin_user = self.cfg.common.web_server.user.clone();
            let admin_pass = self.cfg.common.web_server.password.clone();
            let reload_tx = self.reload_tx.take().ok_or_else(|| {
                anyhow::anyhow!("reload channel already taken")
            })?;

            tokio::spawn(async move {
                if let Err(e) = crate::admin::start_admin(
                    admin_socket_addr,
                    server_addr,
                    server_port,
                    user,
                    client_id,
                    proxy_manager,
                    reload_tx,
                    admin_user,
                    admin_pass,
                )
                .await
                {
                    tracing::error!(error = %e, "admin API error");
                }
            });

            tracing::info!(addr = %admin_addr, "admin API listening");
        }

        // Start visitors as background tasks
        if !self.cfg.visitors.is_empty() {
            if let Err(e) = self.start_visitors().await {
                tracing::warn!(error = %e, "failed to start some visitors");
            }
        }

        let proxy_count = { self.proxy_manager.read().await.count() };
        let visitor_count = { self.visitor_manager.read().await.visitor_count() };

        tracing::info!(
            server = %self.cfg.common.server_addr,
            port = self.cfg.common.server_port,
            proxies = proxy_count,
            visitors = visitor_count,
            "frpc starting"
        );

        let mut sighup = signal(SignalKind::hangup())?;

        let mut reload_rx = self.reload_rx.take();

        loop {
            tokio::select! {
                result = self.control.run_with_reconnect() => {
                    match result {
                        Ok(()) => {
                            tracing::info!("control loop ended normally");
                            return Ok(());
                        }
                        Err(e) => {
                            tracing::error!(error = %e, "connection failed, exiting");
                            return Err(e);
                        }
                    }
                }
                _ = sighup.recv() => {
                    self.handle_sighup().await;
                }
                () = async { if let Some(rx) = reload_rx.as_mut() { rx.recv().await; } } => {
                    self.handle_sighup().await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_service_new() {
        let cfg = ClientConfig::default();
        let service = Service::new(cfg);
        assert!(service.event_sender.is_some());
    }

    #[tokio::test]
    async fn test_service_add_proxies() {
        let mut cfg = ClientConfig::default();
        cfg.proxies.push(frp_common::config::proxy::ProxyConfig {
            name: "test".into(),
            r#type: "tcp".into(),
            remote_port: 8080,
            ..Default::default()
        });

        let mut service = Service::new(cfg);
        service.add_proxies().await;

        let count = service.proxy_manager.read().await.count();
        assert_eq!(count, 1);
    }

    #[tokio::test]
    async fn test_service_set_reload_config() {
        let cfg = ClientConfig::default();
        let mut service = Service::new(cfg);

        let new_cfg = ClientConfig {
            common: frp_common::config::client::ClientCommonConfig {
                server_addr: "newhost".into(),
                ..Default::default()
            },
            ..Default::default()
        };

        service.set_reload_config(new_cfg.clone());

        assert!(service.reload_config.is_some());
        assert_eq!(service.reload_config.as_ref().unwrap().common.server_addr, "newhost");
    }
}