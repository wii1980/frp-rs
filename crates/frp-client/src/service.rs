use std::sync::Arc;
use tokio::io::AsyncWrite;
use tokio::net::TcpStream;
use tokio::sync::RwLock;
use frp_common::config::client::ClientConfig;
use crate::control::Control;
use crate::proxy_manager::ProxyManager;

pub struct Service {
    cfg: ClientConfig,
    control: Control,
    proxy_manager: Arc<RwLock<ProxyManager>>,
}

impl Service {
    #[must_use]
    pub fn new(cfg: ClientConfig) -> Self {
        let proxy_manager = Arc::new(RwLock::new(ProxyManager::new()));
        let control = Control::new(cfg.common.clone(), proxy_manager.clone());

        Self {
            cfg,
            control,
            proxy_manager,
        }
    }

    pub fn add_proxies(&mut self) {
        for proxy in &self.cfg.proxies {
            self.proxy_manager.blocking_write().add(proxy.clone());
        }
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

    /// Run the client service.
    ///
    /// # Errors
    /// Returns error if login or proxy registration fails.
    pub async fn run(&mut self) -> anyhow::Result<()> {
        self.add_proxies();

        tracing::info!(
            server = %self.cfg.common.server_addr,
            port = self.cfg.common.server_port,
            proxies = self.proxy_manager.blocking_read().count(),
            "frpc starting"
        );

        self.control.login().await?;

        tracing::info!(run_id = %self.control.run_id, "connected to server");

        let addr = format!("{}:{}", self.cfg.common.server_addr, self.cfg.common.server_port);
        let stream = TcpStream::connect(&addr).await?;
        let (reader, writer) = tokio::io::split(stream);
        let mut reader = tokio::io::BufReader::new(reader);
        let mut writer = tokio::io::BufWriter::new(writer);

        self.register_proxies(&mut writer).await?;

        self.control.run(&mut reader, &mut writer).await
    }
}
