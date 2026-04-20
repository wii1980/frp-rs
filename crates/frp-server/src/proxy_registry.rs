use std::sync::Arc;

use dashmap::DashMap;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, AsyncReadExt};
use tokio::sync::broadcast;
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;

use crate::proxy::{join, ProxyStats};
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
            use_encryption: false,
            use_compression: false,
            auth_token: String::new(),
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
            use_encryption: false,
            use_compression: false,
            auth_token: String::new(),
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
    #[allow(unused_mut)]
    pub async fn register_http_proxy(
        &self,
        name: String,
        local_ip: String,
        local_port: i32,
        _remote_port: i32,
        vhost_port: i32,
        custom_domains: Vec<String>,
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
                routes.add_exact(domain, local_ip.clone(), local_port);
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
            use_encryption: false,
            use_compression: false,
            auth_token: String::new(),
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
            routes.add_exact(&proxy_name, local_ip.clone(), local_port);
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
            if let Err(e) = run_websocket_proxy(proxy_name_for_spawn, listen_addr, local_addr, http_routes, shutdown_tx, stats).await {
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
                routes.add_exact(domain, local_ip.clone(), local_port);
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
                                    let result = join(client_conn, local_conn).await;
                                    if let Err(e) = result {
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
#[allow(dead_code)]
async fn run_http_proxy(
    name: String,
    listen_addr: String,
    local_addr: String,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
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

                        let http_routes = http_routes.clone();
                        let proxy_name = name.clone();
                        let stats = stats.clone();

                        tokio::spawn(async move {
                            if let Err(e) = handle_vhost_http_connection(client_conn, http_routes).await {
                                tracing::error!(proxy = %proxy_name, error = %e, "vhost http proxy error");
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

/// Handle vhost HTTP connection - extract Host header and route to appropriate proxy.
#[allow(dead_code)]
async fn handle_vhost_http_connection<S>(
    mut client_conn: S,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
) -> anyhow::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    // Extract Host header from HTTP request
    let (host, buffer) = vhost::extract_host_from_http_header(&mut client_conn).await?;

    tracing::debug!(host = %host, "extracted host from HTTP request");

    // Route to local address
    let local_addr = {
        let routes = http_routes.read().await;
        if let Some((local_ip, local_port)) = routes.route(&host) {
            format!("{local_ip}:{local_port}")
        } else {
            tracing::warn!(host = %host, "no route found for host");
            return Ok(());
        }
    };

    tracing::debug!(host = %host, local_addr = %local_addr, "routing to local service");

    // Connect to local service
    let mut local_conn = tokio::net::TcpStream::connect(&local_addr).await?;

    // Send the buffered data first (the HTTP request we already read)
    local_conn.write_all(&buffer).await?;

    join(client_conn, local_conn).await
}

/// Run a WebSocket proxy server.
async fn run_websocket_proxy(
    name: String,
    listen_addr: String,
    local_addr: String,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
    shutdown_tx: broadcast::Sender<()>,
    stats: Arc<ProxyStats>,
) -> anyhow::Result<()> {
    let listener = TcpListener::bind(&listen_addr).await?;
    let mut shutdown_rx = shutdown_tx.subscribe();

    tracing::info!(
        proxy = %name,
        listen = %listen_addr,
        target = %local_addr,
        "websocket proxy listening"
    );

    loop {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((stream, peer_addr)) => {
                        tracing::debug!(proxy = %name, peer = %peer_addr, "websocket connection accepted");

                        stats.active_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        stats.total_connections.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

                        let http_routes = http_routes.clone();
                        let proxy_name = name.clone();
                        let stats = stats.clone();
                        let local_addr = local_addr.clone();

                        tokio::spawn(async move {
                            if let Err(e) = handle_websocket_connection(stream, http_routes, local_addr).await {
                                tracing::error!(proxy = %proxy_name, error = %e, "websocket proxy error");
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

    tracing::info!(proxy = %name, "websocket proxy stopped");
    Ok(())
}

/// Handle a WebSocket connection - upgrade, extract Host header, route to local service.
async fn handle_websocket_connection<S>(
    stream: S,
    http_routes: Arc<tokio::sync::RwLock<vhost::VhostRouter>>,
    default_local_addr: String,
) -> anyhow::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    use futures_util::stream::StreamExt;
    use futures_util::sink::SinkExt;
    use tokio_tungstenite::tungstenite::Message;

    let ws_stream = accept_async(stream).await?;
    let (mut ws_sender, mut ws_receiver) = ws_stream.split();

    let (_host, local_addr) = {
        let routes = http_routes.read().await;
        if let Some((local_ip, local_port)) = routes.route("*") {
            (String::new(), format!("{local_ip}:{local_port}"))
        } else {
            (String::new(), default_local_addr.clone())
        }
    };

    let local_conn = tokio::net::TcpStream::connect(&local_addr).await?;
    let (mut local_reader, mut local_writer) = tokio::io::split(local_conn);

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
                Message::Text(text) => {
                    if local_writer.write_all(text.as_bytes()).await.is_err() {
                        break;
                    }
                }
                Message::Binary(data) => {
                    if local_writer.write_all(&data).await.is_err() {
                        break;
                    }
                }
                Message::Close(_) => {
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
            if ws_sender.send(Message::Binary(buf[..n].to_vec().into())).await.is_err() {
                break;
            }
        }
        let _ = ws_sender.close().await;
    };

    let _ = tokio::join!(ws_to_local, local_to_ws);

    Ok(())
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
        router.add_exact("example.com", "192.168.1.1".to_string(), 8080);

        assert_eq!(router.route("example.com"), Some(("192.168.1.1".to_string(), 8080)));
        assert_eq!(router.route("other.com"), None);
    }

    #[test]
    fn test_vhost_router_wildcard_match() {
        let mut router = vhost::VhostRouter::new();
        router.add_wildcard("example.com", "192.168.1.1".to_string(), 8080);

        assert_eq!(router.route("sub.example.com"), Some(("192.168.1.1".to_string(), 8080)));
        assert_eq!(router.route("deep.sub.example.com"), Some(("192.168.1.1".to_string(), 8080)));
        assert_eq!(router.route("other.com"), None);
    }

    #[test]
    fn test_vhost_router_default_route() {
        let mut router = vhost::VhostRouter::new();
        router.set_default("192.168.1.1".to_string(), 8080);

        assert_eq!(router.route("any.com"), Some(("192.168.1.1".to_string(), 8080)));
    }

    #[test]
    fn test_vhost_router_priority() {
        let mut router = vhost::VhostRouter::new();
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
            shutdown_tx,
        };

        assert_eq!(runtime.proxy_type, "websocket");
        assert_eq!(runtime.remote_port, 8080);
    }

    #[test]
    fn test_http_routes_for_websocket() {
        let mut router = vhost::VhostRouter::new();
        router.add_exact("ws.example.com", "192.168.1.10".to_string(), 8080);

        assert_eq!(router.route("ws.example.com"), Some(("192.168.1.10".to_string(), 8080)));
    }
}
