#![allow(clippy::missing_errors_doc)]

use std::sync::Arc;
use tokio::io::AsyncWrite;
use tokio::net::TcpStream;
use tokio::sync::RwLock;
use frp_common::config::client::ClientConfig;
use crate::control::Control;
use crate::proxy_manager::ProxyManager;
use crate::visitor_manager::VisitorManager;

pub struct Service {
    cfg: ClientConfig,
    control: Control,
    proxy_manager: Arc<RwLock<ProxyManager>>,
    visitor_manager: Arc<RwLock<VisitorManager>>,
}

impl Service {
    #[must_use]
    pub fn new(cfg: ClientConfig) -> Self {
        let proxy_manager = Arc::new(RwLock::new(ProxyManager::new()));
        let visitor_manager = Arc::new(RwLock::new(VisitorManager::new()));
        let control = Control::new(cfg.common.clone(), proxy_manager.clone());

        Self {
            cfg,
            control,
            proxy_manager,
            visitor_manager,
        }
    }

    pub fn add_proxies(&mut self) {
        for proxy in &self.cfg.proxies {
            self.proxy_manager.blocking_write().add(proxy.clone());
        }
    }

    pub fn add_visitors(&self) {
        let visitor_manager = self.visitor_manager.blocking_write();
        for visitor in &self.cfg.visitors {
            let config = visitor.clone();
            visitor_manager.add(config);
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

    pub async fn run(&mut self) -> anyhow::Result<()> {
        self.add_proxies();
        self.add_visitors();

        let proxy_count = { self.proxy_manager.blocking_read().count() };
        let visitor_count = { self.visitor_manager.blocking_read().visitor_count() };

        tracing::info!(
            server = %self.cfg.common.server_addr,
            port = self.cfg.common.server_port,
            proxies = proxy_count,
            visitors = visitor_count,
            "frpc starting"
        );

        self.control.login().await?;

        tracing::info!(run_id = %self.control.run_id, "connected to server");

        self.start_visitors().await?;

        let addr = format!("{0}:{1}", self.cfg.common.server_addr, self.cfg.common.server_port);
        let stream = TcpStream::connect(&addr).await?;
        let (reader, writer) = tokio::io::split(stream);
        let mut reader = tokio::io::BufReader::new(reader);
        let mut writer = tokio::io::BufWriter::new(writer);

        self.register_proxies(&mut writer).await?;

        self.control.run(&mut reader, &mut writer).await
    }
}
