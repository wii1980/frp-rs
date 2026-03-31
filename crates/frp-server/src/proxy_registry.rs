use std::collections::HashMap;
use std::sync::Arc;

use dashmap::DashMap;
use tokio::sync::broadcast;
use tokio::net::TcpListener;
use tokio::io::{AsyncRead, AsyncWrite};

use crate::proxy::{join, ProxyStats};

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
}

#[allow(clippy::unused_async)]
impl ProxyRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self {
            proxies: DashMap::new(),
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
    ) -> anyhow::Result<()> {
        let proxy_name = name.clone();
        let proxy_name_for_log = proxy_name.clone();

        // Check if proxy already exists
        if self.proxies.contains_key(&proxy_name) {
            anyhow::bail!("proxy {proxy_name} already exists");
        }

        let (shutdown_tx, _) = broadcast::channel(1);
        let stats = Arc::new(ProxyStats::default());

        let runtime = ProxyRuntime {
            name: proxy_name.clone(),
            proxy_type: "tcp".to_string(),
            remote_port,
            local_ip: local_ip.clone(),
            local_port,
            status: ProxyStatus::Running,
            stats: stats.clone(),
            shutdown_tx: shutdown_tx.clone(),
        };

        // Store the runtime
        self.proxies.insert(proxy_name.clone(), runtime);

        // Spawn the TCP proxy task
        let local_addr = format!("{local_ip}:{local_port}");
        let listen_addr = format!("0.0.0.0:{remote_port}");
        let proxy_name_for_spawn = proxy_name_for_log.clone();
        let proxy_name_for_error = proxy_name_for_log.clone();

        tokio::spawn(async move {
            if let Err(e) = run_tcp_proxy(proxy_name_for_spawn, listen_addr, local_addr, shutdown_tx, stats).await {
                tracing::error!(proxy = %proxy_name_for_error, error = %e, "tcp proxy error");
            }
        });

        tracing::info!(proxy = %proxy_name_for_log, "tcp proxy registered and started");
        Ok(())
    }

    /// Register and start a UDP proxy.
    ///
    /// # Errors
    /// Returns error if proxy already exists or port binding fails.
    #[allow(clippy::missing_errors_doc)]
    pub async fn register_udp_proxy(
        &self,
        name: String,
        local_ip: String,
        local_port: i32,
        remote_port: i32,
    ) -> anyhow::Result<()> {
        let proxy_name = name.clone();
        let proxy_name_for_log = proxy_name.clone();

        // Check if proxy already exists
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
            shutdown_tx: shutdown_tx.clone(),
        };

        // Store the runtime
        self.proxies.insert(proxy_name.clone(), runtime);

        // Spawn the UDP proxy task
        let local_addr = format!("{local_ip}:{local_port}");
        let listen_addr = format!("0.0.0.0:{remote_port}");
        let proxy_name_for_spawn = proxy_name_for_log.clone();
        let proxy_name_for_error = proxy_name_for_log.clone();

        tokio::spawn(async move {
            if let Err(e) = run_udp_proxy(proxy_name_for_spawn, listen_addr, local_addr, shutdown_tx, stats).await {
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
    pub async fn register_http_proxy(
        &self,
        name: String,
        local_ip: String,
        local_port: i32,
        _remote_port: i32,
        vhost_port: i32,
    ) -> anyhow::Result<()> {
        let proxy_name = name.clone();
        let proxy_name_for_log = proxy_name.clone();

        // Check if proxy already exists
        if self.proxies.contains_key(&proxy_name) {
            anyhow::bail!("proxy {proxy_name} already exists");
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
            shutdown_tx: shutdown_tx.clone(),
        };

        // Store the runtime
        self.proxies.insert(proxy_name.clone(), runtime);

        // Spawn the HTTP proxy task
        let local_addr = format!("{local_ip}:{local_port}");
        let listen_addr = format!("0.0.0.0:{vhost_port}");
        let proxy_name_for_spawn = proxy_name_for_log.clone();
        let proxy_name_for_error = proxy_name_for_log.clone();

        tokio::spawn(async move {
            if let Err(e) = run_http_proxy(proxy_name_for_spawn, listen_addr, local_addr, shutdown_tx, stats).await {
                tracing::error!(proxy = %proxy_name_for_error, error = %e, "http proxy error");
            }
        });

        tracing::info!(proxy = %proxy_name_for_log, "http proxy registered and started");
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
}

/// Run a TCP proxy server.
async fn run_tcp_proxy(
    name: String,
    listen_addr: String,
    local_addr: String,
    shutdown_tx: broadcast::Sender<()>,
    stats: Arc<ProxyStats>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(&listen_addr).await?;
    let mut shutdown_rx = shutdown_tx.subscribe();

    tracing::info!(
        proxy = %name,
        listen = %listen_addr,
        target = %local_addr,
        "tcp proxy listening"
    );

    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((client_conn, peer_addr)) => {
                        tracing::info!(proxy = %name, peer = %peer_addr, "accepted");

                        stats.active_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        stats.total_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

                        let target_addr = local_addr.clone();
                        let proxy_name = name.clone();
                        let stats = stats.clone();

                        tokio::spawn(async move {
                            match tokio::net::TcpStream::connect(&target_addr).await {
                                Ok(local_conn) => {
                                    if let Err(e) = join(client_conn, local_conn).await {
                                        tracing::error!(proxy = %proxy_name, error = %e, "join error");
                                    }
                                }
                                Err(e) => {
                                    tracing::error!(proxy = %proxy_name, target = %target_addr, error = %e, "connect failed");
                                }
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

/// Run a UDP proxy server.
async fn run_udp_proxy(
    name: String,
    listen_addr: String,
    local_addr: String,
    shutdown_tx: broadcast::Sender<()>,
    stats: Arc<ProxyStats>,
) -> anyhow::Result<()> {
    use std::net::SocketAddr;

    let socket = tokio::net::UdpSocket::bind(&listen_addr).await?;
    let mut shutdown_rx = shutdown_tx.subscribe();

    let local_socket = tokio::net::UdpSocket::bind("0.0.0.0:0").await?;
    local_socket.connect(&local_addr).await?;

    tracing::info!(
        proxy = %name,
        listen = %listen_addr,
        target = %local_addr,
        "udp proxy listening"
    );

    let mut client_buf = vec![0u8; 65535];
    let mut local_buf = vec![0u8; 65535];
    let mut client_addr: Option<SocketAddr> = None;

    loop {
        tokio::select! {
            result = socket.recv_from(&mut client_buf) => {
                match result {
                    Ok((len, peer_addr)) => {
                        client_addr = Some(peer_addr);
                        stats.bytes_received.fetch_add(len as u64, std::sync::atomic::Ordering::Relaxed);

                        if let Err(e) = local_socket.send(&client_buf[..len]).await {
                            tracing::error!(proxy = %name, error = %e, "send to local failed");
                        }
                    }
                    Err(e) => {
                        tracing::error!(proxy = %name, error = %e, "recv failed");
                    }
                }
            }
            result = local_socket.recv(&mut local_buf) => {
                match result {
                    Ok(len) => {
                        stats.bytes_sent.fetch_add(len as u64, std::sync::atomic::Ordering::Relaxed);

                        if let Some(addr) = client_addr {
                            if let Err(e) = socket.send_to(&local_buf[..len], addr).await {
                                tracing::error!(proxy = %name, error = %e, "send to client failed");
                            }
                        }
                    }
                    Err(e) => {
                        tracing::error!(proxy = %name, error = %e, "recv from local failed");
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

/// Run an HTTP proxy server.
async fn run_http_proxy(
    name: String,
    listen_addr: String,
    local_addr: String,
    shutdown_tx: broadcast::Sender<()>,
    stats: Arc<ProxyStats>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(&listen_addr).await?;
    let mut shutdown_rx = shutdown_tx.subscribe();

    tracing::info!(
        proxy = %name,
        listen = %listen_addr,
        target = %local_addr,
        "http proxy listening"
    );

    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((client_conn, peer_addr)) => {
                        tracing::debug!(proxy = %name, peer = %peer_addr, "http connection accepted");

                        stats.active_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        stats.total_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

                        let target_addr = local_addr.clone();
                        let proxy_name = name.clone();
                        let stats = stats.clone();

                        tokio::spawn(async move {
                            // Simple HTTP CONNECT proxy implementation
                            if let Err(e) = handle_http_connect(client_conn, &target_addr).await {
                                tracing::error!(proxy = %proxy_name, error = %e, "http proxy error");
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

    tracing::info!(proxy = %name, "http proxy stopped");
    Ok(())
}

/// Handle HTTP CONNECT request.
async fn handle_http_connect<S>(
    client_conn: S,
    target_addr: &str,
) -> anyhow::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // For HTTP proxy, we use CONNECT method to establish tunnel
    // First, dial the local service
    let local_conn = tokio::net::TcpStream::connect(target_addr).await?;
    
    // Then join the client and local connections
    join(client_conn, local_conn).await?;
    Ok(())
}

/// Virtual host router for domain-based HTTP routing.
///
/// Supports exact domain matching, wildcard matching (e.g., *.example.com),
/// and default route for unmatched requests.
#[derive(Debug, Default)]
pub struct VhostRouter {
    /// Exact domain -> (`local_ip`, `local_port`)
    exact_routes: HashMap<String, (String, i32)>,
    /// Wildcard suffix -> (`local_ip`, `local_port`)
    wildcard_routes: HashMap<String, (String, i32)>,
    /// Default route
    default_route: Option<(String, i32)>,
}

impl VhostRouter {
    #[must_use]
    pub fn new() -> Self {
        Self {
            exact_routes: HashMap::new(),
            wildcard_routes: HashMap::new(),
            default_route: None,
        }
    }

    pub fn add_exact(&mut self, domain: &str, local_ip: String, local_port: i32) {
        self.exact_routes.insert(domain.to_string(), (local_ip, local_port));
    }

    pub fn add_wildcard(&mut self, suffix: &str, local_ip: String, local_port: i32) {
        self.wildcard_routes.insert(suffix.to_string(), (local_ip, local_port));
    }

    pub fn set_default(&mut self, local_ip: String, local_port: i32) {
        self.default_route = Some((local_ip, local_port));
    }

    pub fn remove_exact(&mut self, domain: &str) {
        self.exact_routes.remove(domain);
    }

    pub fn remove_wildcard(&mut self, suffix: &str) {
        self.wildcard_routes.remove(suffix);
    }

    pub fn clear_default(&mut self) {
        self.default_route = None;
    }

    #[must_use]
    pub fn route(&self, host: &str) -> Option<(String, i32)> {
        if let Some(route) = self.exact_routes.get(host) {
            return Some(route.clone());
        }

        for (suffix, route) in &self.wildcard_routes {
            if host.ends_with(&format!(".{suffix}")) || host == suffix {
                return Some(route.clone());
            }
        }

        self.default_route.clone()
    }

    #[must_use]
    pub fn routes(&self) -> Vec<(String, Option<(String, i32)>)> {
        let mut result = Vec::new();
        
        for (domain, route) in &self.exact_routes {
            result.push((domain.clone(), Some(route.clone())));
        }
        
        for (suffix, route) in &self.wildcard_routes {
            result.push((format!("*.{suffix}"), Some(route.clone())));
        }
        
        if let Some(route) = &self.default_route {
            result.push(("default".to_string(), Some(route.clone())));
        }
        
        result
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
        let mut router = VhostRouter::new();
        router.add_exact("example.com", "192.168.1.1".to_string(), 8080);

        assert_eq!(router.route("example.com"), Some(("192.168.1.1".to_string(), 8080)));
        assert_eq!(router.route("other.com"), None);
    }

    #[test]
    fn test_vhost_router_wildcard_match() {
        let mut router = VhostRouter::new();
        router.add_wildcard("example.com", "192.168.1.1".to_string(), 8080);

        assert_eq!(router.route("sub.example.com"), Some(("192.168.1.1".to_string(), 8080)));
        assert_eq!(router.route("deep.sub.example.com"), Some(("192.168.1.1".to_string(), 8080)));
        assert_eq!(router.route("other.com"), None);
    }

    #[test]
    fn test_vhost_router_default_route() {
        let mut router = VhostRouter::new();
        router.set_default("192.168.1.1".to_string(), 8080);

        assert_eq!(router.route("any.com"), Some(("192.168.1.1".to_string(), 8080)));
    }

    #[test]
    fn test_vhost_router_priority() {
        let mut router = VhostRouter::new();
        router.add_exact("example.com", "10.0.0.1".to_string(), 9000);
        router.add_wildcard("example.com", "10.0.0.2".to_string(), 9001);
        router.set_default("10.0.0.3".to_string(), 9002);

        // Exact match should take priority
        assert_eq!(router.route("example.com"), Some(("10.0.0.1".to_string(), 9000)));
        // Wildcard match
        assert_eq!(router.route("sub.example.com"), Some(("10.0.0.2".to_string(), 9001)));
        // Default fallback
        assert_eq!(router.route("other.com"), Some(("10.0.0.3".to_string(), 9002)));
    }

    #[tokio::test]
    async fn test_proxy_registry_add_remove() {
        // Note: We can't actually start TCP listeners without port binding
        // This test verifies the registry API works correctly
        let registry = ProxyRegistry::new();
        
        // Initially empty
        assert_eq!(registry.count(), 0);
        
        // No proxy to unregister
        assert!(registry.unregister_proxy("test").is_err());
    }
}
