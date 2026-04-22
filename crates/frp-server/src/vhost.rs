use std::collections::HashMap;
#[cfg(test)]
use std::io::Cursor;
use std::sync::Arc;

use dashmap::DashMap;
use tokio::io::{AsyncRead, AsyncWrite, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::broadcast;

use crate::proxy::join;

/// Maximum bytes to read for extracting Host header.
const MAX_HOST_HEADER_SIZE: usize = 4096;

/// Virtual host connection - represents a routed HTTP connection.
#[derive(Debug, Clone)]
pub struct VhostConn {
    /// The proxy name that handles this connection.
    pub proxy_name: String,
    /// The resolved local address (ip:port).
    pub local_addr: String,
    /// Remaining buffer data after host extraction.
    pub buffer: Vec<u8>,
}

/// Extract the Host header from HTTP request without consuming data.
///
/// This function peeks at the first bytes of the connection to read
/// the HTTP Host header. It returns the host value (without port if standard).
///
/// # Errors
/// Returns error if connection read fails or HTTP parsing fails.
pub async fn extract_host_from_http_header<R>(
    reader: &mut R,
) -> anyhow::Result<(String, Vec<u8>)>
where
    R: AsyncRead + Unpin,
{
    let mut buf = vec![0u8; MAX_HOST_HEADER_SIZE];
    let n = reader.read(&mut buf).await?;

    if n == 0 {
        anyhow::bail!("connection closed before receiving HTTP request");
    }

    let body = &buf[..n];

    // Find the Host header in the HTTP request
    let host = extract_host_from_bytes(body)?;

    // Return the host and the remaining buffer
    Ok((host, body.to_vec()))
}

/// Extract Host header value from raw HTTP request bytes.
///
/// Looks for "Host: value" header, case-insensitive.
/// Handles both "Host: host" and "Host: host:port" formats.
fn extract_host_from_bytes(data: &[u8]) -> anyhow::Result<String> {
    let data_str = String::from_utf8_lossy(data);

    // Search for Host header (case-insensitive)
    let data_lower = data_str.to_lowercase();

    // Try to find "Host:" in the request
    let host_prefix = "host:";

    if let Some(pos) = data_lower.find(host_prefix) {
        let start = pos + host_prefix.len();

        // Find end of line (CRLF or LF)
        let end = data_lower[start..]
            .find('\n')
            .map_or(data_lower.len(), |p| start + p);

        // Also check for CR
        let end = data_lower[start..end]
            .find('\r')
            .map_or(end, |p| start + p);

        let mut host = data_str[start..end].trim().to_string();

        // Remove trailing \r if present
        if host.ends_with('\r') {
            host.pop();
        }

        if host.is_empty() {
            anyhow::bail!("empty Host header value");
        }

        return Ok(host);
    }

    anyhow::bail!("no Host header found in HTTP request")
}

/// Virtual host router entry.
#[derive(Debug, Clone)]
struct VhostRoute {
    proxy_name: String,
    local_ip: String,
    local_port: i32,
}

/// Virtual host router for domain-based HTTP routing.
///
/// Maintains routes for domain -> local service mapping.
#[derive(Debug, Default)]
pub struct VhostRouter {
    exact_routes: HashMap<String, VhostRoute>,
    wildcard_routes: HashMap<String, VhostRoute>,
    default_route: Option<VhostRoute>,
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

    /// Add an exact domain route.
    pub fn add_exact(&mut self, domain: &str, proxy_name: &str, local_ip: String, local_port: i32) {
        self.exact_routes.insert(
            domain.to_string(),
            VhostRoute { proxy_name: proxy_name.to_string(), local_ip, local_port },
        );
    }

    /// Add a wildcard domain route (e.g., "example.com" matches "*.example.com").
    pub fn add_wildcard(&mut self, suffix: &str, proxy_name: &str, local_ip: String, local_port: i32) {
        self.wildcard_routes.insert(suffix.to_string(), VhostRoute { proxy_name: proxy_name.to_string(), local_ip, local_port });
    }

    /// Set the default route for unmatched domains.
    pub fn set_default(&mut self, proxy_name: &str, local_ip: String, local_port: i32) {
        self.default_route = Some(VhostRoute { proxy_name: proxy_name.to_string(), local_ip, local_port });
    }

    /// Remove an exact domain route.
    pub fn remove_exact(&mut self, domain: &str) {
        self.exact_routes.remove(domain);
    }

    /// Remove a wildcard domain route.
    pub fn remove_wildcard(&mut self, suffix: &str) {
        self.wildcard_routes.remove(suffix);
    }

    /// Clear the default route.
    pub fn clear_default(&mut self) {
        self.default_route = None;
    }

    /// Route a host to a local address.
    ///
    /// Returns `Option<(proxy_name, local_ip, local_port)>` if a route is found.
    #[must_use]
    pub fn route(&self, host: &str) -> Option<(String, String, i32)> {
        // First try exact match
        if let Some(route) = self.exact_routes.get(host) {
            return Some((route.proxy_name.clone(), route.local_ip.clone(), route.local_port));
        }

        // Then try wildcard match
        for (suffix, route) in &self.wildcard_routes {
            if host.ends_with(&format!(".{suffix}")) || host == suffix {
                return Some((route.proxy_name.clone(), route.local_ip.clone(), route.local_port));
            }
        }

        // Finally try default route
        self.default_route.as_ref().map(|r| (r.proxy_name.clone(), r.local_ip.clone(), r.local_port))
    }
}

/// Virtual host multiplexer - routes incoming HTTP connections by Host header.
///
/// Listens on vhost port and routes to appropriate proxy based on domain.
#[derive(Debug)]
#[allow(dead_code)]
pub struct VhostMuxer {
    /// Port to listen on.
    port: u16,
    /// Router for domain-based routing.
    router: Arc<VhostRouter>,
    /// Proxy registry for looking up proxies.
    proxies: Arc<DashMap<String, ProxyRouteInfo>>,
    /// Shutdown signal sender.
    shutdown_tx: broadcast::Sender<()>,
}

/// Information about a registered HTTP proxy.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) struct ProxyRouteInfo {
    pub local_ip: String,
    pub local_port: i32,
}

impl VhostMuxer {
    /// Create a new `VhostMuxer`.
    ///
    /// # Errors
    /// Returns error if channel creation fails.
    #[must_use]
    pub(crate) fn new(port: u16, router: Arc<VhostRouter>, proxies: Arc<DashMap<String, ProxyRouteInfo>>) -> Self {
        let (shutdown_tx, _) = broadcast::channel(1);
        Self {
            port,
            router,
            proxies,
            shutdown_tx,
        }
    }

    /// Get the listen address.
    #[must_use]
    pub fn listen_addr(&self) -> String {
        format!("0.0.0.0:{}", self.port)
    }

    /// Get the port.
    #[must_use]
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Shutdown the muxer.
    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(());
    }

    /// Start the vhost listener loop.
    ///
    /// # Errors
    /// Returns error if bind fails.
    #[allow(clippy::unused_async)]
    #[allow(clippy::unused_async)]
    pub(crate) async fn run(&self) -> anyhow::Result<()> {
        let listener = TcpListener::bind(self.listen_addr()).await?;
        let mut shutdown_rx = self.shutdown_tx.subscribe();

        tracing::info!(port = self.port, "vhost http proxy listening");

        loop {
            tokio::select! {
                result = listener.accept() => {
                    match result {
                        Ok((conn, peer_addr)) => {
                            tracing::debug!(peer = %peer_addr, "vhost connection accepted");

                            let router = self.router.clone();
                            let proxies = self.proxies.clone();

                            tokio::spawn(async move {
                                if let Err(e) = handle_vhost_connection(conn, &router, &proxies).await {
                                    tracing::warn!(peer = %peer_addr, error = %e, "vhost connection closed");
                                }
                            });
                        }
                        Err(e) => {
                            tracing::error!(error = %e, "vhost accept failed");
                        }
                    }
                }
                _ = shutdown_rx.recv() => {
                    tracing::info!("vhost http proxy shutdown");
                    break;
                }
            }
        }

        tracing::info!(port = self.port, "vhost http proxy stopped");
        Ok(())
    }
}

#[allow(clippy::unused_async)]
async fn handle_vhost_connection<S>(
    mut conn: S,
    router: &VhostRouter,
    proxies: &Arc<DashMap<String, ProxyRouteInfo>>,
) -> anyhow::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    // Extract Host header
    let (host, buffer) = extract_host_from_http_header(&mut conn).await?;

    tracing::debug!(host = %host, "extracted host from HTTP request");

    // Route to local address
    let local_addr = if let Some(addr) = router.route(&host) {
        format!("{}:{}", addr.1, addr.2)
    } else {
        let proxy_name = find_proxy_by_domain(proxies, &host);
        if let Some(proxy) = proxies.get(&proxy_name) {
            format!("{}:{}", proxy.local_ip, proxy.local_port)
        } else {
            tracing::warn!(host = %host, "no route found for host");
            return Ok(());
        }
    };

    tracing::debug!(host = %host, local_addr = %local_addr, "routing to local service");

    // Connect to local service
    let mut local_conn = tokio::net::TcpStream::connect(&local_addr).await?;

    // Send the buffered data first
    local_conn.write_all(&buffer).await?;

    // Then join both directions
    join(conn, local_conn).await?;

    Ok(())
}

/// Find proxy name by domain from proxies map.
fn find_proxy_by_domain(proxies: &Arc<DashMap<String, ProxyRouteInfo>>, host: &str) -> String {
    // Try exact match first
    if let Some(proxy) = proxies.get(host) {
        return proxy.local_ip.clone();
    }

    // Try wildcard
    for entry in proxies.iter() {
        let name = entry.key();
        let proxy = entry.value();
        let suffix = name.trim_start_matches("*.");
        if host.ends_with(suffix) || host == suffix {
            return proxy.local_ip.clone();
        }
    }

    String::new()
}

/// Start a vhost HTTP listener on the specified port.
///
/// # Errors
/// Returns error if listener fails to start.
#[allow(clippy::unnecessary_wraps, dead_code)]
pub(crate) fn start_vhost_listener(
    port: u16,
    router: Arc<VhostRouter>,
    proxies: Arc<DashMap<String, ProxyRouteInfo>>,
    _shutdown_rx: broadcast::Receiver<()>,
) -> anyhow::Result<()> {
    let muxer = VhostMuxer::new(port, router, proxies);

    tokio::spawn(async move {
        if let Err(e) = muxer.run().await {
            tracing::error!(error = %e, "vhost listener error");
        }
    });

    Ok(())
}

/// Register an HTTP proxy route by domain.
#[allow(dead_code)]
pub(crate) fn register_proxy_route(
    proxies: &Arc<DashMap<String, ProxyRouteInfo>>,
    proxy_name: String,
    local_ip: String,
    local_port: i32,
) {
    proxies.insert(
        proxy_name,
        ProxyRouteInfo { local_ip, local_port },
    );
}

/// Unregister an HTTP proxy route.
#[allow(dead_code)]
pub(crate) fn unregister_proxy_route(proxies: &Arc<DashMap<String, ProxyRouteInfo>>, proxy_name: &str) {
    proxies.remove(proxy_name);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_host_from_bytes_basic() {
        let request = b"GET / HTTP/1.1\r\nHost: example.com\r\n\r\n";
        let host = extract_host_from_bytes(request).unwrap();
        assert_eq!(host, "example.com");
    }

    #[test]
    fn test_extract_host_from_bytes_with_port() {
        let request = b"GET / HTTP/1.1\r\nHost: example.com:8080\r\n\r\n";
        let host = extract_host_from_bytes(request).unwrap();
        assert_eq!(host, "example.com:8080");
    }

    #[test]
    fn test_extract_host_from_bytes_lowercase() {
        let request = b"get / http/1.1\r\nhost: example.com\r\n\r\n";
        let host = extract_host_from_bytes(request).unwrap();
        assert_eq!(host, "example.com");
    }

    #[test]
    fn test_extract_host_from_bytes_no_host() {
        let request = b"GET / HTTP/1.1\r\n\r\n";
        let result = extract_host_from_bytes(request);
        assert!(result.is_err());
    }

    #[test]
    fn test_vhost_router_exact_match() {
        let mut router = VhostRouter::new();
        router.add_exact("example.com", "test-proxy", "192.168.1.1".to_string(), 8080);

        assert_eq!(router.route("example.com"), Some(("test-proxy".to_string(), "192.168.1.1".to_string(), 8080)));
        assert_eq!(router.route("other.com"), None);
    }

    #[test]
    fn test_vhost_router_wildcard_match() {
        let mut router = VhostRouter::new();
        router.add_wildcard("example.com", "wild-proxy", "192.168.1.1".to_string(), 8080);

        assert_eq!(router.route("sub.example.com"), Some(("wild-proxy".to_string(), "192.168.1.1".to_string(), 8080)));
        assert_eq!(router.route("deep.sub.example.com"), Some(("wild-proxy".to_string(), "192.168.1.1".to_string(), 8080)));
        assert_eq!(router.route("other.com"), None);
    }

    #[test]
    fn test_vhost_router_default_route() {
        let mut router = VhostRouter::new();
        router.set_default("default-proxy", "192.168.1.1".to_string(), 8080);

        assert_eq!(router.route("any.com"), Some(("default-proxy".to_string(), "192.168.1.1".to_string(), 8080)));
    }

    #[test]
    fn test_vhost_router_priority() {
        let mut router = VhostRouter::new();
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
    async fn test_extract_host_from_http_header_basic() {
        let data = b"GET / HTTP/1.1\r\nHost: test.example.com\r\n\r\n";
        let mut cursor = Cursor::new(data);

        let (host, buffer) = extract_host_from_http_header(&mut cursor).await.unwrap();
        assert_eq!(host, "test.example.com");
        // Buffer should contain the full HTTP request
        assert!(buffer.len() > 0);
    }

    #[tokio::test]
    async fn test_extract_host_from_http_header_empty() {
        let data = b"";
        let mut cursor = Cursor::new(data);

        let result = extract_host_from_http_header(&mut cursor).await;
        assert!(result.is_err());
    }
}