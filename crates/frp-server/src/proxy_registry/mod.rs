mod runner;

use std::collections::HashMap;
use std::sync::atomic::AtomicUsize;
use std::sync::Arc;

use dashmap::DashMap;
use tokio::sync::broadcast;

use crate::control_manager::ControlManager;
use crate::proxy::ProxyStats;
use crate::vhost;

/// One member of a TCP load-balancer group.
#[derive(Clone)]
pub(crate) struct TcpGroupMember {
    pub proxy_name: String,
    pub run_id: String,
    pub use_encryption: bool,
    pub use_compression: bool,
    pub auth_token: String,
}

/// A group of TCP proxies sharing the same `remote_port`, whose members
/// serve incoming user connections in round-robin order.  All members of
/// a group must have registered with the same `group_key`.
pub(crate) struct TcpGroup {
    pub group_key: String,
    pub members: tokio::sync::RwLock<Vec<TcpGroupMember>>,
    pub next_idx: AtomicUsize,
    pub shutdown_tx: broadcast::Sender<()>,
}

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
    /// The load-balancer group this proxy belongs to, identified by
    /// `(remote_port, group_name)`.  When set, the proxy shares a listener
    /// with the other members of the group.
    pub group: Option<(u16, String)>,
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
    /// TCP load-balancer groups keyed by `(remote_port, group_name)`.
    tcp_groups: Arc<tokio::sync::Mutex<HashMap<(u16, String), Arc<TcpGroup>>>>,
}

#[allow(clippy::unused_async)]
impl ProxyRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self {
            proxies: DashMap::new(),
            http_routes: Arc::new(tokio::sync::RwLock::new(vhost::VhostRouter::new())),
            tcp_groups: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        }
    }

    #[allow(clippy::unused_async)]
    #[allow(clippy::missing_errors_doc)]
    #[allow(clippy::too_many_arguments)]
    #[allow(clippy::too_many_lines)]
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
        group: Option<String>,
        group_key: Option<String>,
    ) -> anyhow::Result<()> {
        let proxy_name = name.clone();
        let proxy_name_for_log = proxy_name.clone();

        if self.proxies.contains_key(&proxy_name) {
            anyhow::bail!("proxy {proxy_name} already exists");
        }

        let port_u16 = u16::try_from(remote_port.unsigned_abs())
            .map_err(|_| anyhow::anyhow!("invalid remote_port {remote_port}"))?;

        // Path 1: load-balancer group. Join existing group (no new listener)
        // or create the group together with its listener.
        if let Some(group_name) = group.as_ref().filter(|g| !g.is_empty()).cloned() {
            let key = group_key.unwrap_or_default();
            let group_tuple = (port_u16, group_name.clone());

            let stats = Arc::new(ProxyStats::default());
            let (proxy_shutdown_tx, _) = broadcast::channel(1);

            let member = TcpGroupMember {
                proxy_name: proxy_name.clone(),
                run_id: run_id.clone(),
                use_encryption,
                use_compression,
                auth_token: auth_token.clone(),
            };

            let (group_arc, needs_listener) = {
                let mut groups = self.tcp_groups.lock().await;
                if let Some(existing) = groups.get(&group_tuple) {
                    if existing.group_key != key {
                        anyhow::bail!(
                            "load_balancer group_key mismatch for group {group_name} on port {port_u16}"
                        );
                    }
                    existing.members.write().await.push(member);
                    (existing.clone(), false)
                } else {
                    let (group_shutdown_tx, _) = broadcast::channel(1);
                    let new_group = Arc::new(TcpGroup {
                        group_key: key,
                        members: tokio::sync::RwLock::new(vec![member]),
                        next_idx: AtomicUsize::new(0),
                        shutdown_tx: group_shutdown_tx,
                    });
                    groups.insert(group_tuple.clone(), new_group.clone());
                    (new_group, true)
                }
            };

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
                auth_token,
                secret_key: String::new(),
                run_id: Some(run_id),
                group: Some(group_tuple),
                shutdown_tx: proxy_shutdown_tx,
            };
            self.proxies.insert(proxy_name.clone(), runtime);

            if needs_listener {
                let listen_addr = format!("0.0.0.0:{remote_port}");
                let group_for_spawn = group_arc.clone();
                let group_name_for_log = group_name.clone();
                tokio::spawn(async move {
                    if let Err(e) = runner::run_tcp_proxy_group(
                        group_name_for_log.clone(),
                        listen_addr,
                        cm,
                        group_for_spawn,
                        stats,
                    )
                    .await
                    {
                        tracing::error!(group = %group_name_for_log, error = %e, "tcp group proxy error");
                    }
                });
                tracing::info!(
                    proxy = %proxy_name_for_log,
                    group = %group_name,
                    "tcp proxy registered and started as new lb-group leader"
                );
            } else {
                tracing::info!(
                    proxy = %proxy_name_for_log,
                    group = %group_name,
                    "tcp proxy joined existing lb-group"
                );
            }
            return Ok(());
        }

        // Path 2: plain single-proxy listener.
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
            group: None,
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
            group: None,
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
            group: None,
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
            group: None,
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
            group: None,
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
            group: None,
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
        let group_info = if let Some(runtime) = self.proxies.get(name) {
            let _ = runtime.shutdown_tx.send(());
            let group_info = runtime.group.clone();
            drop(runtime);
            self.proxies.remove(name);
            group_info
        } else {
            anyhow::bail!("proxy {name} not found");
        };

        if let Some(group_tuple) = group_info {
            let name = name.to_string();
            let tcp_groups = self.tcp_groups.clone();
            tokio::spawn(async move {
                let mut groups = tcp_groups.lock().await;
                let drop_group = if let Some(group) = groups.get(&group_tuple) {
                    let mut members = group.members.write().await;
                    members.retain(|m| m.proxy_name != name);
                    members.is_empty()
                } else {
                    false
                };
                if drop_group {
                    if let Some(group) = groups.remove(&group_tuple) {
                        let _ = group.shutdown_tx.send(());
                    }
                }
            });
        }

        tracing::info!(proxy = %name, "proxy unregistered");
        Ok(())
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
            group: None,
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
            group: None,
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
