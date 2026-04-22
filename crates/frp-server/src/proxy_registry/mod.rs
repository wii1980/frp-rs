mod runner;

use std::sync::Arc;

use dashmap::DashMap;
use tokio::sync::broadcast;

use crate::control_manager::ControlManager;
use crate::proxy::ProxyStats;
use crate::vhost;

/// Proxy runtime status.
#[derive(Debug, Clone, PartialEq, Default)]
pub enum ProxyStatus {
    /// Proxy is running and accepting connections.
    Running,
    /// Proxy is idle but still registered.
    Idle,
    /// Proxy has been closed.
    #[default]
    Closed,
}

/// Runtime proxy information.
#[derive(Debug, Clone)]
pub struct ProxyRuntime {
    pub name: String,
    pub proxy_type: String,
    pub remote_port: i32,
    pub local_ip: String,
    pub local_port: i32,
    pub status: ProxyStatus,
    pub stats: Arc<ProxyStats>,
    pub use_encryption: bool,
    pub use_compression: bool,
    pub auth_token: String,
    pub secret_key: String,
    /// The `run_id` of the control connection that owns this proxy.
    /// Populated for TCP proxies registered via work-conn mode.
    pub run_id: Option<String>,
    shutdown_tx: broadcast::Sender<()>,
}

impl ProxyRuntime {
    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(());
    }

    #[must_use]
    pub fn status(&self) -> &ProxyStatus {
        &self.status
    }
}

/// Registry for managing running proxies.
#[allow(clippy::unused_async)]
#[derive(Default)]
pub struct ProxyRegistry {
    proxies: DashMap<String, ProxyRuntime>,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
}

#[allow(clippy::unused_async)]
impl ProxyRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self {
            proxies: DashMap::new(),
            http_routes: Arc::new(tokio::sync::RwLock::new(vhost::VhostRouter::new())),
        }
    }

    #[allow(clippy::unused_async)]
    #[allow(clippy::missing_errors_doc)]
    pub async fn register_tcp_proxy(
        &self,
        name: String,
        local_ip: String,
        local_port: i32,
        remote_port: i32,
        run_id: String,
        cm: Arc<ControlManager>,
        use_encryption: bool,
        use_compression: bool,
        auth_token: String,
    ) -> anyhow::Result<()> {
        let proxy_name = name.clone();
        let proxy_name_for_log = proxy_name.clone();

        if self.proxies.contains_key(&proxy_name) {
            anyhow::bail!("proxy {proxy_name} already exists");
        }

        let (shutdown_tx, _) = broadcast::channel(1);
        let stats = Arc::new(ProxyStats::default());

        let run_id_for_runtime = run_id.clone();

        let runtime = ProxyRuntime {
            name: proxy_name.clone(),
            proxy_type: "tcp".to_string(),
            remote_port,
            local_ip: local_ip.clone(),
            local_port,
            status: ProxyStatus::Running,
            stats: stats.clone(),
            use_encryption,
            use_compression,
            auth_token: auth_token.clone(),
            secret_key: String::new(),
            run_id: Some(run_id_for_runtime),
            shutdown_tx: shutdown_tx.clone(),
        };

        self.proxies.insert(proxy_name.clone(), runtime);

        let listen_addr = format!("0.0.0.0:{remote_port}");
        let proxy_name_for_spawn = proxy_name_for_log.clone();
        let proxy_name_for_error = proxy_name_for_log.clone();

        tokio::spawn(async move {
            if let Err(e) = runner::run_tcp_proxy_via_work_conn(
                proxy_name_for_spawn,
                listen_addr,
                run_id,
                cm,
                shutdown_tx,
                stats,
                use_encryption,
                use_compression,
                auth_token,
            )
            .await
            {
                tracing::error!(proxy = %proxy_name_for_error, error = %e, "tcp proxy error");
            }
        });

        tracing::info!(proxy = %proxy_name_for_log, "tcp proxy registered and started");
        Ok(())
    }

    /// Register an STCP proxy (secret TCP) without spawning a listener.
    ///
    /// STCP proxies are reached via visitor connections rather than a public
    /// listening port, so no listener task is spawned. The proxy is simply
    /// recorded in the registry so that visitor handlers can look it up by
    /// name and request work connections from the owning control.
    ///
    /// # Errors
    /// Returns error if a proxy with the same name already exists.
    #[allow(clippy::missing_errors_doc)]
    pub async fn register_stcp_proxy(
        &self,
        name: String,
        local_ip: String,
        local_port: i32,
        run_id: String,
        use_encryption: bool,
        use_compression: bool,
        auth_token: String,
        secret_key: String,
    ) -> anyhow::Result<()> {
        let proxy_name = name.clone();

        if self.proxies.contains_key(&proxy_name) {
            anyhow::bail!("proxy {proxy_name} already exists");
        }

        let (shutdown_tx, _) = broadcast::channel(1);

        let runtime = ProxyRuntime {
            name: proxy_name.clone(),
            proxy_type: "stcp".to_string(),
            remote_port: 0,
            local_ip,
            local_port,
            status: ProxyStatus::Running,
            stats: Arc::new(ProxyStats::default()),
            use_encryption,
            use_compression,
            auth_token,
            secret_key,
            run_id: Some(run_id),
            shutdown_tx,
        };

        self.proxies.insert(proxy_name.clone(), runtime);

        tracing::info!(proxy = %proxy_name, "stcp proxy registered");
        Ok(())
    }

    #[allow(clippy::missing_errors_doc)]
    pub async fn register_udp_proxy(
        &self,
        name: String,
        local_ip: String,
        local_port: i32,
        remote_port: i32,
        run_id: String,
        cm: Arc<ControlManager>,
    ) -> anyhow::Result<()> {
        let proxy_name = name.clone();
        let proxy_name_for_log = proxy_name.clone();

        if self.proxies.contains_key(&proxy_name) {
            anyhow::bail!("proxy {proxy_name} already exists");
        }

        let (shutdown_tx, _) = broadcast::channel(1);
        let stats = Arc::new(ProxyStats::default());

        let runtime = ProxyRuntime {
            name: proxy_name.clone(),
            proxy_type: "udp".to_string(),
            remote_port,
            local_ip: local_ip.clone(),
            local_port,
            status: ProxyStatus::Running,
            stats: stats.clone(),
            use_encryption: false,
            use_compression: false,
            auth_token: String::new(),
            secret_key: String::new(),
            run_id: Some(run_id.clone()),
            shutdown_tx: shutdown_tx.clone(),
        };

        self.proxies.insert(proxy_name.clone(), runtime);

        let listen_addr = format!("0.0.0.0:{remote_port}");
        let proxy_name_for_spawn = proxy_name_for_log.clone();
        let proxy_name_for_error = proxy_name_for_log.clone();

        tokio::spawn(async move {
            if let Err(e) = runner::run_udp_proxy(proxy_name_for_spawn, listen_addr, run_id, cm, shutdown_tx, stats).await {
                tracing::error!(proxy = %proxy_name_for_error, error = %e, "udp proxy error");
            }
        });

        tracing::info!(proxy = %proxy_name_for_log, "udp proxy registered and started");
        Ok(())
    }

    /// Register and start an HTTP proxy with virtual host routing.
    ///
    /// # Errors
    /// Returns error if proxy already exists or port binding fails.
    #[allow(clippy::missing_errors_doc)]
    #[allow(unused_mut)]
    pub async fn register_http_proxy(
        &self,
        name: String,
        local_ip: String,
        local_port: i32,
        _remote_port: i32,
        vhost_port: i32,
        custom_domains: Vec<String>,
        run_id: String,
        _cm: Arc<ControlManager>,
        use_encryption: bool,
        use_compression: bool,
        auth_token: String,
    ) -> anyhow::Result<()> {
        let proxy_name = name.clone();
        let proxy_name_for_log = proxy_name.clone();

        // Check if proxy already exists
        if self.proxies.contains_key(&proxy_name) {
            anyhow::bail!("proxy {proxy_name} already exists");
        }

        {
            let mut routes = self.http_routes.write().await;
            for domain in &custom_domains {
                routes.add_exact(domain, &proxy_name, local_ip.clone(), local_port);
            }
        }

        let (shutdown_tx, _) = broadcast::channel(1);
        let stats = Arc::new(ProxyStats::default());

        let runtime = ProxyRuntime {
            name: proxy_name.clone(),
            proxy_type: "http".to_string(),
            remote_port: vhost_port,
            local_ip: local_ip.clone(),
            local_port,
            status: ProxyStatus::Running,
            stats: stats.clone(),
            use_encryption,
            use_compression,
            auth_token,
            secret_key: String::new(),
            run_id: Some(run_id),
            shutdown_tx: shutdown_tx.clone(),
        };

        // Store the runtime
        self.proxies.insert(proxy_name.clone(), runtime);

        tracing::info!(
            proxy = %proxy_name_for_log,
            local_addr = format!("{local_ip}:{local_port}"),
            "http proxy registered (routing via vhost listener on port {vhost_port})"
        );
        Ok(())
    }

    /// Register and start a WebSocket proxy with virtual host routing.
    ///
    /// The WebSocket proxy listens on `tcpmux_http_connect_port` and routes
    /// WebSocket connections by Host header.
    ///
    /// # Errors
    /// Returns error if proxy already exists or port binding fails.
    #[allow(clippy::missing_errors_doc)]
    #[allow(unused_mut)]
    pub async fn register_websocket_proxy(
        &self,
        name: String,
        local_ip: String,
        local_port: i32,
        _remote_port: i32,
        ws_port: i32,
    ) -> anyhow::Result<()> {
        let proxy_name = name.clone();
        let proxy_name_for_log = proxy_name.clone();

        // Check if proxy already exists
        if self.proxies.contains_key(&proxy_name) {
            anyhow::bail!("proxy {proxy_name} already exists");
        }

        {
            let mut routes = self.http_routes.write().await;
            routes.add_exact(&proxy_name, &proxy_name, local_ip.clone(), local_port);
        }

        let (shutdown_tx, _) = broadcast::channel(1);
        let stats = Arc::new(ProxyStats::default());

        let runtime = ProxyRuntime {
            name: proxy_name.clone(),
            proxy_type: "websocket".to_string(),
            remote_port: ws_port,
            local_ip: local_ip.clone(),
            local_port,
            status: ProxyStatus::Running,
            stats: stats.clone(),
            use_encryption: false,
            use_compression: false,
            auth_token: String::new(),
            secret_key: String::new(),
            run_id: None,
            shutdown_tx: shutdown_tx.clone(),
        };

        // Store the runtime
        self.proxies.insert(proxy_name.clone(), runtime);

        // Spawn the WebSocket proxy task
        let local_addr = format!("{local_ip}:{local_port}");
        let listen_addr = format!("0.0.0.0:{ws_port}");
        let proxy_name_for_spawn = proxy_name_for_log.clone();
        let proxy_name_for_error = proxy_name_for_log.clone();
        let http_routes = self.http_routes.clone();

        tokio::spawn(async move {
            if let Err(e) = runner::run_websocket_proxy(proxy_name_for_spawn, listen_addr, local_addr, http_routes, shutdown_tx, stats).await {
                tracing::error!(proxy = %proxy_name_for_error, error = %e, "websocket proxy error");
            }
        });

        tracing::info!(proxy = %proxy_name_for_log, "websocket proxy registered and started");
        Ok(())
    }

    /// Register a tcpmux HTTP CONNECT proxy with domain-based routing.
    ///
    /// The tcpmux proxy uses the shared tcpmux listener on `tcpmux_http_connect_port`
    /// and routes connections by HTTP CONNECT target host.
    ///
    /// # Errors
    /// Returns error if proxy already exists.
    #[allow(clippy::missing_errors_doc)]
    pub async fn register_tcpmux_proxy(
        &self,
        name: String,
        local_ip: String,
        local_port: i32,
        custom_domains: Vec<String>,
    ) -> anyhow::Result<()> {
        let proxy_name = name.clone();

        if self.proxies.contains_key(&proxy_name) {
            anyhow::bail!("proxy {proxy_name} already exists");
        }

        {
            let mut routes = self.http_routes.write().await;
            for domain in &custom_domains {
                routes.add_exact(domain, &proxy_name, local_ip.clone(), local_port);
            }
        }

        let (shutdown_tx, _) = broadcast::channel(1);
        let stats = Arc::new(ProxyStats::default());

        let runtime = ProxyRuntime {
            name: proxy_name.clone(),
            proxy_type: "tcpmux".to_string(),
            remote_port: 0,
            local_ip: local_ip.clone(),
            local_port,
            status: ProxyStatus::Running,
            stats,
            use_encryption: false,
            use_compression: false,
            auth_token: String::new(),
            secret_key: String::new(),
            run_id: None,
            shutdown_tx,
        };

        self.proxies.insert(proxy_name.clone(), runtime);

        tracing::info!(
            proxy = %proxy_name,
            domains = ?custom_domains,
            local_addr = format!("{local_ip}:{local_port}"),
            "tcpmux httpconnect proxy registered"
        );
        Ok(())
    }

    /// Unregister and shutdown a proxy.
    ///
    /// # Errors
    /// Returns error if proxy not found.
    pub fn unregister_proxy(&self, name: &str) -> anyhow::Result<()> {
        if let Some(runtime) = self.proxies.get(name) {
            runtime.shutdown_tx.send(()).map_err(|e| anyhow::anyhow!("{e}"))?;
            drop(runtime);
            self.proxies.remove(name);
            tracing::info!(proxy = %name, "proxy unregistered");
            Ok(())
        } else {
            anyhow::bail!("proxy {name} not found");
        }
    }

    /// Get a proxy runtime by name.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<ProxyRuntime> {
        self.proxies.get(name).map(|r| r.value().clone())
    }

    /// Get the `run_id` of the control that owns the given proxy.
    #[must_use]
    pub fn get_proxy_run_id(&self, proxy_name: &str) -> Option<String> {
        self.proxies
            .get(proxy_name)
            .and_then(|r| r.value().run_id.clone())
    }

    /// Get all running proxy names.
    #[must_use]
    pub fn get_running(&self) -> Vec<String> {
        self.proxies
            .iter()
            .filter(|r| r.value().status == ProxyStatus::Running)
            .map(|r| r.key().clone())
            .collect()
    }

    /// Get proxy status.
    #[must_use]
    pub fn get_status(&self, name: &str) -> Option<ProxyStatus> {
        self.proxies.get(name).map(|r| r.value().status.clone())
    }

    /// Get count of all proxies.
    #[must_use]
    pub fn count(&self) -> usize {
        self.proxies.len()
    }

    /// Get count of running proxies.
    #[must_use]
    pub fn running_count(&self) -> usize {
        self.proxies
            .iter()
            .filter(|r| r.value().status == ProxyStatus::Running)
            .count()
    }

    /// Get proxy stats by name.
    #[must_use]
    pub fn get_stats(&self, name: &str) -> Option<Arc<ProxyStats>> {
        self.proxies.get(name).map(|r| r.value().stats.clone())
    }

    /// Get all proxies of a specific type.
    #[must_use]
    pub fn get_proxies_by_type(&self, proxy_type: &str) -> Vec<(String, ProxyRuntime)> {
        self.proxies
            .iter()
            .filter(|r| r.value().proxy_type == proxy_type)
            .map(|r| (r.key().clone(), r.value().clone()))
            .collect()
    }

    /// Get HTTP routes for vhost routing.
    #[must_use]
    pub fn get_http_routes(&self) -> Arc<tokio::sync::RwLock<vhost::VhostRouter>> {
        self.http_routes.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_proxy_runtime_new() {
        let (shutdown_tx, _) = broadcast::channel(1);
        let runtime = ProxyRuntime {
            name: "test".to_string(),
            proxy_type: "tcp".to_string(),
            remote_port: 6000,
            local_ip: "127.0.0.1".to_string(),
            local_port: 22,
            status: ProxyStatus::Running,
            stats: Arc::new(ProxyStats::default()),
            use_encryption: false,
            use_compression: false,
            auth_token: String::new(),
            secret_key: String::new(),
            run_id: None,
            shutdown_tx,
        };

        assert_eq!(runtime.name, "test");
        assert_eq!(runtime.status, ProxyStatus::Running);
    }

    #[test]
    fn test_proxy_registry_new() {
        let registry = ProxyRegistry::new();
        assert_eq!(registry.count(), 0);
        assert_eq!(registry.running_count(), 0);
    }

    #[test]
    fn test_vhost_router_exact_match() {
        let mut router = vhost::VhostRouter::new();
        router.add_exact("example.com", "test-proxy", "192.168.1.1".to_string(), 8080);

        assert_eq!(router.route("example.com"), Some(("test-proxy".to_string(), "192.168.1.1".to_string(), 8080)));
        assert_eq!(router.route("other.com"), None);
    }

    #[test]
    fn test_vhost_router_wildcard_match() {
        let mut router = vhost::VhostRouter::new();
        router.add_wildcard("example.com", "wild-proxy", "192.168.1.1".to_string(), 8080);

        assert_eq!(router.route("sub.example.com"), Some(("wild-proxy".to_string(), "192.168.1.1".to_string(), 8080)));
        assert_eq!(router.route("deep.sub.example.com"), Some(("wild-proxy".to_string(), "192.168.1.1".to_string(), 8080)));
        assert_eq!(router.route("other.com"), None);
    }

    #[test]
    fn test_vhost_router_default_route() {
        let mut router = vhost::VhostRouter::new();
        router.set_default("default-proxy", "192.168.1.1".to_string(), 8080);

        assert_eq!(router.route("any.com"), Some(("default-proxy".to_string(), "192.168.1.1".to_string(), 8080)));
    }

    #[test]
    fn test_vhost_router_priority() {
        let mut router = vhost::VhostRouter::new();
        router.add_exact("example.com", "exact-proxy", "10.0.0.1".to_string(), 9000);
        router.add_wildcard("example.com", "wild-proxy", "10.0.0.2".to_string(), 9001);
        router.set_default("default-proxy", "10.0.0.3".to_string(), 9002);

        // Exact match should take priority
        assert_eq!(router.route("example.com"), Some(("exact-proxy".to_string(), "10.0.0.1".to_string(), 9000)));
        // Wildcard match
        assert_eq!(router.route("sub.example.com"), Some(("wild-proxy".to_string(), "10.0.0.2".to_string(), 9001)));
        // Default fallback
        assert_eq!(router.route("other.com"), Some(("default-proxy".to_string(), "10.0.0.3".to_string(), 9002)));
    }

    #[tokio::test]
    async fn test_proxy_registry_add_remove() {
        let registry = ProxyRegistry::new();
        
        // Initially empty
        assert_eq!(registry.count(), 0);
        
        // No proxy to unregister
        assert!(registry.unregister_proxy("test").is_err());
    }

    #[test]
    fn test_websocket_proxy_type() {
        let (shutdown_tx, _) = broadcast::channel(1);
        let runtime = ProxyRuntime {
            name: "ws-proxy".to_string(),
            proxy_type: "websocket".to_string(),
            remote_port: 8080,
            local_ip: "127.0.0.1".to_string(),
            local_port: 9000,
            status: ProxyStatus::Running,
            stats: Arc::new(ProxyStats::default()),
            use_encryption: false,
            use_compression: false,
            auth_token: String::new(),
            secret_key: String::new(),
            run_id: None,
            shutdown_tx,
        };

        assert_eq!(runtime.proxy_type, "websocket");
        assert_eq!(runtime.remote_port, 8080);
    }

    #[test]
    fn test_http_routes_for_websocket() {
        let mut router = vhost::VhostRouter::new();
        router.add_exact("ws.example.com", "ws-proxy", "192.168.1.10".to_string(), 8080);

        assert_eq!(router.route("ws.example.com"), Some(("ws-proxy".to_string(), "192.168.1.10".to_string(), 8080)));
    }
}
