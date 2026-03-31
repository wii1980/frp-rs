use frp_common::config::client::ClientConfig;
use crate::control::Control;
use crate::proxy_manager::ProxyManager;

pub struct Service {
    cfg: ClientConfig,
    control: Control,
    proxy_manager: ProxyManager,
}

impl Service {
    #[must_use]
    pub fn new(cfg: ClientConfig) -> Self {
        Self {
            control: Control::new(cfg.common.clone()),
            proxy_manager: ProxyManager::new(),
            cfg,
        }
    }

    pub fn add_proxies(&mut self) {
        for proxy in &self.cfg.proxies {
            self.proxy_manager.add(proxy.clone());
        }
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
            proxies = self.proxy_manager.count(),
            "frpc starting"
        );

        self.control.login().await?;

        tracing::info!(run_id = %self.control.run_id, "connected to server");

        Ok(())
    }
}
