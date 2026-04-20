//! Plugin system for FRP HTTP proxy interception.
//!
//! This module provides two plugin frameworks:
//!
//! 1. **`LifecyclePlugin`** - Lifecycle observer for logging/metrics/audit
//!    - `on_new_proxy`: Called when a new proxy is created
//!    - `on_new_work_conn`: Called when a new work connection is established
//!    - `on_close_proxy`: Called when a proxy is closed
//!
//! 2. **`TrafficPlugin`** - Traffic interceptor that takes ownership of work connections
//!    - `handle_connection`: Plugin takes ownership of stream and handles all data transfer

use async_trait::async_trait;
use std::sync::Arc;

use crate::transport::connector::AsyncStream;

pub type ProxyId = uuid::Uuid;
pub type ConnId = uuid::Uuid;

#[derive(Debug, Clone)]
pub struct ProxyContext {
    pub proxy_id: ProxyId,
    pub proxy_name: String,
    pub proxy_type: String,
    pub remote_addr: String,
    pub local_port: u16,
}

#[allow(clippy::must_use_candidate)]
impl ProxyContext {
    pub fn new(
        proxy_id: ProxyId,
        proxy_name: String,
        proxy_type: String,
        remote_addr: String,
        local_port: u16,
    ) -> Self {
        Self {
            proxy_id,
            proxy_name,
            proxy_type,
            remote_addr,
            local_port,
        }
    }
}

#[derive(Debug, Clone)]
pub struct WorkConnContext {
    pub conn_id: ConnId,
    pub proxy_id: ProxyId,
    pub remote_addr: String,
    pub local_port: u16,
}

#[allow(clippy::must_use_candidate)]
impl WorkConnContext {
    pub fn new(conn_id: ConnId, proxy_id: ProxyId, remote_addr: String, local_port: u16) -> Self {
        Self {
            conn_id,
            proxy_id,
            remote_addr,
            local_port,
        }
    }
}

pub type PluginResult<T> = anyhow::Result<T>;

/// Lifecycle observer for logging/metrics/audit - does NOT intercept traffic.
#[async_trait]
pub trait LifecyclePlugin: Send + Sync {
    fn name(&self) -> &'static str;

    async fn on_new_proxy(&self, ctx: ProxyContext) -> PluginResult<()>;

    async fn on_new_work_conn(&self, ctx: WorkConnContext) -> PluginResult<()>;

    async fn on_close_proxy(&self, ctx: ProxyContext) -> PluginResult<()>;
}

/// Backward compatibility: original `Plugin` trait is now an alias for `LifecyclePlugin`.
/// Existing code using `impl Plugin` will continue to work.
#[async_trait]
pub trait Plugin: LifecyclePlugin {}

/// Traffic interceptor - takes ownership of work connection.
/// Unlike `LifecyclePlugin` which only observes events, `TrafficPlugin` takes
/// full control of the connection and handles all data transfer.
#[async_trait]
pub trait TrafficPlugin: Send + Sync {
    fn name(&self) -> &'static str;

    /// Handle incoming work connection.
    /// Plugin takes ownership of stream and is responsible for all data transfer.
    async fn handle_connection(
        &self,
        work_conn: Box<dyn AsyncStream>,
        config: &crate::config::PluginConfig,
        local_addr: &str,
    ) -> anyhow::Result<()>;
}

/// Factory function to create a `TrafficPlugin` from `PluginConfig`.
///
/// # Errors
///
/// Returns an error if the plugin type is unsupported or if plugin creation fails.
pub fn create_traffic_plugin(
    config: &crate::config::PluginConfig,
) -> anyhow::Result<Box<dyn TrafficPlugin>> {
    match config.r#type.as_str() {
        "unix_domain_socket" => Ok(Box::new(UnixDomainSocketPlugin::new(config))),
        "http2http" => Ok(Box::new(Http2HttpPlugin::new(config)?)),
        "http2https" => Ok(Box::new(Http2HttpsPlugin::new(config)?)),
        "https2http" => Ok(Box::new(Https2HttpPlugin::new(config)?)),
        "https2https" => Ok(Box::new(Https2HttpsPlugin::new(config)?)),
        "tls2raw" => Ok(Box::new(Tls2RawPlugin::new(config)?)),
        "virtual_net" => Ok(Box::new(VirtualNetPlugin::new(config)?)),
        _ => Err(anyhow::anyhow!(
            "unsupported traffic plugin type: {}",
            config.r#type
        )),
    }
}

/// Unix domain socket plugin - forwards traffic to local Unix socket.
pub struct UnixDomainSocketPlugin {
    unix_path: String,
}

impl UnixDomainSocketPlugin {
    #[must_use]
    pub fn new(config: &crate::config::PluginConfig) -> Self {
        Self {
            unix_path: config.unix_path.clone(),
        }
    }
}

#[async_trait]
impl TrafficPlugin for UnixDomainSocketPlugin {
    fn name(&self) -> &'static str {
        "unix_domain_socket"
    }

    async fn handle_connection(
        &self,
        _work_conn: Box<dyn AsyncStream>,
        _config: &crate::config::PluginConfig,
        _local_addr: &str,
    ) -> anyhow::Result<()> {
        Err(anyhow::anyhow!(
            "unix_domain_socket plugin is not yet implemented for path: {}",
            self.unix_path
        ))
    }
}

/// HTTP to HTTP plugin - forwards HTTP traffic to local HTTP server.
pub struct Http2HttpPlugin {
    local_addr: String,
}

impl Http2HttpPlugin {
    /// Creates a new `Http2HttpPlugin`.
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration is invalid.
    pub fn new(config: &crate::config::PluginConfig) -> anyhow::Result<Self> {
        Ok(Self {
            local_addr: config.local_addr.clone(),
        })
    }
}

#[async_trait]
impl TrafficPlugin for Http2HttpPlugin {
    fn name(&self) -> &'static str {
        "http2http"
    }

    async fn handle_connection(
        &self,
        _work_conn: Box<dyn AsyncStream>,
        _config: &crate::config::PluginConfig,
        _local_addr: &str,
    ) -> anyhow::Result<()> {
        Err(anyhow::anyhow!(
            "http2http plugin is not yet implemented for {}",
            self.local_addr
        ))
    }
}

/// HTTP to HTTPS plugin - forwards HTTP traffic to local HTTPS server.
pub struct Http2HttpsPlugin {
    local_addr: String,
}

impl Http2HttpsPlugin {
    /// Creates a new `Http2HttpsPlugin`.
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration is invalid.
    pub fn new(config: &crate::config::PluginConfig) -> anyhow::Result<Self> {
        Ok(Self {
            local_addr: config.local_addr.clone(),
        })
    }
}

#[async_trait]
impl TrafficPlugin for Http2HttpsPlugin {
    fn name(&self) -> &'static str {
        "http2https"
    }

    async fn handle_connection(
        &self,
        _work_conn: Box<dyn AsyncStream>,
        _config: &crate::config::PluginConfig,
        _local_addr: &str,
    ) -> anyhow::Result<()> {
        Err(anyhow::anyhow!(
            "http2https plugin is not yet implemented for {}",
            self.local_addr
        ))
    }
}

/// HTTPS to HTTP plugin - forwards HTTPS traffic to local HTTP server.
pub struct Https2HttpPlugin {
    local_addr: String,
    crt_path: String,
    key_path: String,
}

impl Https2HttpPlugin {
    /// Creates a new `Https2HttpPlugin`.
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration is invalid.
    pub fn new(config: &crate::config::PluginConfig) -> anyhow::Result<Self> {
        Ok(Self {
            local_addr: config.local_addr.clone(),
            crt_path: config.crt_path.clone(),
            key_path: config.key_path.clone(),
        })
    }
}

#[async_trait]
impl TrafficPlugin for Https2HttpPlugin {
    fn name(&self) -> &'static str {
        "https2http"
    }

    async fn handle_connection(
        &self,
        _work_conn: Box<dyn AsyncStream>,
        _config: &crate::config::PluginConfig,
        _local_addr: &str,
    ) -> anyhow::Result<()> {
        Err(anyhow::anyhow!(
            "https2http plugin is not yet implemented for {} (crt: {}, key: {})",
            self.local_addr,
            self.crt_path,
            self.key_path
        ))
    }
}

pub struct Https2HttpsPlugin {
    local_addr: String,
    crt_path: String,
    key_path: String,
}

impl Https2HttpsPlugin {
    /// Creates a new `Https2HttpsPlugin`.
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration is invalid.
    pub fn new(config: &crate::config::PluginConfig) -> anyhow::Result<Self> {
        Ok(Self {
            local_addr: config.local_addr.clone(),
            crt_path: config.crt_path.clone(),
            key_path: config.key_path.clone(),
        })
    }
}

#[async_trait]
impl TrafficPlugin for Https2HttpsPlugin {
    fn name(&self) -> &'static str {
        "https2https"
    }

    async fn handle_connection(
        &self,
        _work_conn: Box<dyn AsyncStream>,
        _config: &crate::config::PluginConfig,
        _local_addr: &str,
    ) -> anyhow::Result<()> {
        Err(anyhow::anyhow!(
            "https2https plugin is not yet implemented for {} (crt: {}, key: {})",
            self.local_addr,
            self.crt_path,
            self.key_path
        ))
    }
}

pub struct Tls2RawPlugin {
    local_addr: String,
    crt_path: String,
    key_path: String,
}

impl Tls2RawPlugin {
    /// Creates a new `Tls2RawPlugin`.
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration is invalid.
    pub fn new(config: &crate::config::PluginConfig) -> anyhow::Result<Self> {
        Ok(Self {
            local_addr: config.local_addr.clone(),
            crt_path: config.crt_path.clone(),
            key_path: config.key_path.clone(),
        })
    }
}

#[async_trait]
impl TrafficPlugin for Tls2RawPlugin {
    fn name(&self) -> &'static str {
        "tls2raw"
    }

    async fn handle_connection(
        &self,
        _work_conn: Box<dyn AsyncStream>,
        _config: &crate::config::PluginConfig,
        _local_addr: &str,
    ) -> anyhow::Result<()> {
        Err(anyhow::anyhow!(
            "tls2raw plugin is not yet implemented for {} (crt: {}, key: {})",
            self.local_addr,
            self.crt_path,
            self.key_path
        ))
    }
}

pub struct VirtualNetPlugin {
    local_addr: String,
}

impl VirtualNetPlugin {
    /// Creates a new `VirtualNetPlugin`.
    ///
    /// # Errors
    ///
    /// Returns an error if the configuration is invalid.
    pub fn new(config: &crate::config::PluginConfig) -> anyhow::Result<Self> {
        Ok(Self {
            local_addr: config.local_addr.clone(),
        })
    }
}

#[async_trait]
impl TrafficPlugin for VirtualNetPlugin {
    fn name(&self) -> &'static str {
        "virtual_net"
    }

    async fn handle_connection(
        &self,
        _work_conn: Box<dyn AsyncStream>,
        _config: &crate::config::PluginConfig,
        _local_addr: &str,
    ) -> anyhow::Result<()> {
        Err(anyhow::anyhow!(
            "virtual_net plugin is not yet implemented for {}",
            self.local_addr
        ))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PluginType {
    StaticFile,
    HttpProxy,
    Socks5,
    UnixDomainSocket,
    Http2Https,
    Https2Http,
    Https2Https,
    Http2Http,
    Tls2Raw,
    VirtualNet,
}

#[allow(clippy::must_use_candidate)]
impl PluginType {
    pub fn name(&self) -> &'static str {
        match self {
            PluginType::StaticFile => "static_file",
            PluginType::HttpProxy => "http_proxy",
            PluginType::Socks5 => "socks5",
            PluginType::UnixDomainSocket => "unix_domain_socket",
            PluginType::Http2Https => "http2https",
            PluginType::Https2Http => "https2http",
            PluginType::Https2Https => "https2https",
            PluginType::Http2Http => "http2http",
            PluginType::Tls2Raw => "tls2raw",
            PluginType::VirtualNet => "virtual_net",
        }
    }
}

impl std::str::FromStr for PluginType {
    type Err = ();

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "static_file" => Ok(Self::StaticFile),
            "http_proxy" => Ok(Self::HttpProxy),
            "socks5" => Ok(Self::Socks5),
            "unix_domain_socket" => Ok(Self::UnixDomainSocket),
            "http2https" => Ok(Self::Http2Https),
            "https2http" => Ok(Self::Https2Http),
            "https2https" => Ok(Self::Https2Https),
            "http2http" => Ok(Self::Http2Http),
            "tls2raw" => Ok(Self::Tls2Raw),
            "virtual_net" => Ok(Self::VirtualNet),
            _ => Err(()),
        }
    }
}

#[derive(Clone)]
pub struct PluginManager {
    plugins: Arc<dashmap::DashMap<String, Box<dyn LifecyclePlugin>>>,
}

impl Default for PluginManager {
    fn default() -> Self {
        Self::new()
    }
}

#[allow(clippy::missing_errors_doc)]
impl PluginManager {
    #[must_use]
    pub fn new() -> Self {
        Self {
            plugins: Arc::new(dashmap::DashMap::new()),
        }
    }

    pub fn register<P: LifecyclePlugin + 'static>(&self, plugin: P) -> Option<Box<dyn LifecyclePlugin>> {
        let name = plugin.name().to_string();
        self.plugins.insert(name, Box::new(plugin))
    }

    #[must_use]
    pub fn unregister(&self, name: &str) -> Option<Box<dyn LifecyclePlugin>> {
        self.plugins.remove(name).map(|r| r.1)
    }

    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        self.plugins.contains_key(name)
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.plugins.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.plugins.is_empty()
    }

    #[allow(clippy::missing_errors_doc)]
    pub async fn on_new_proxy(&self, ctx: ProxyContext) -> PluginResult<()> {
        let mut errors = Vec::new();

        for entry in self.plugins.iter() {
            let name = entry.key();
            let plugin = entry.value();

            if let Err(e) = plugin.on_new_proxy(ctx.clone()).await {
                errors.push(format!("plugin '{name}' error: {e}"));
            }
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(anyhow::anyhow!("plugin errors: {}", errors.join("; ")))
        }
    }

    #[allow(clippy::missing_errors_doc)]
    pub async fn on_new_work_conn(&self, ctx: WorkConnContext) -> PluginResult<()> {
        let mut errors = Vec::new();

        for entry in self.plugins.iter() {
            let name = entry.key();
            let plugin = entry.value();

            if let Err(e) = plugin.on_new_work_conn(ctx.clone()).await {
                errors.push(format!("plugin '{name}' error: {e}"));
            }
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(anyhow::anyhow!("plugin errors: {}", errors.join("; ")))
        }
    }

    #[allow(clippy::missing_errors_doc)]
    pub async fn on_close_proxy(&self, ctx: ProxyContext) -> PluginResult<()> {
        let mut errors = Vec::new();

        for entry in self.plugins.iter() {
            let name = entry.key();
            let plugin = entry.value();

            if let Err(e) = plugin.on_close_proxy(ctx.clone()).await {
                errors.push(format!("plugin '{name}' error: {e}"));
            }
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(anyhow::anyhow!("plugin errors: {}", errors.join("; ")))
        }
    }

    #[must_use]
    pub fn with_builtins() -> Self {
        Self::new()
    }
}

#[allow(dead_code)]
pub struct StaticFilePlugin {
    root_path: String,
    index_file: String,
}

#[allow(clippy::must_use_candidate)]
impl StaticFilePlugin {
    #[must_use]
    pub fn new(root_path: String, index_file: String) -> Self {
        Self {
            root_path,
            index_file,
        }
    }
}

#[async_trait]
impl LifecyclePlugin for StaticFilePlugin {
    fn name(&self) -> &'static str {
        "static_file"
    }

    async fn on_new_proxy(&self, ctx: ProxyContext) -> PluginResult<()> {
        tracing::debug!(
            "static_file plugin: new proxy {} ({})",
            ctx.proxy_name,
            ctx.proxy_type
        );
        Ok(())
    }

    async fn on_new_work_conn(&self, ctx: WorkConnContext) -> PluginResult<()> {
        tracing::debug!("static_file plugin: new work conn {}", ctx.conn_id);
        Ok(())
    }

    async fn on_close_proxy(&self, ctx: ProxyContext) -> PluginResult<()> {
        tracing::debug!("static_file plugin: close proxy {}", ctx.proxy_name);
        Ok(())
    }
}

pub struct HttpProxyPlugin {
    auth_required: bool,
}

#[allow(clippy::must_use_candidate)]
impl HttpProxyPlugin {
    #[must_use]
    pub fn new(auth_required: bool) -> Self {
        Self { auth_required }
    }
}

#[async_trait]
impl LifecyclePlugin for HttpProxyPlugin {
    fn name(&self) -> &'static str {
        "http_proxy"
    }

    async fn on_new_proxy(&self, ctx: ProxyContext) -> PluginResult<()> {
        tracing::debug!(
            "http_proxy plugin: new proxy {} (auth_required: {})",
            ctx.proxy_name,
            self.auth_required
        );
        Ok(())
    }

    async fn on_new_work_conn(&self, ctx: WorkConnContext) -> PluginResult<()> {
        tracing::debug!("http_proxy plugin: new work conn {}", ctx.conn_id);
        Ok(())
    }

    async fn on_close_proxy(&self, ctx: ProxyContext) -> PluginResult<()> {
        tracing::debug!("http_proxy plugin: close proxy {}", ctx.proxy_name);
        Ok(())
    }
}

pub struct Socks5Plugin {
    auth_methods: Vec<u8>,
}

#[allow(clippy::must_use_candidate)]
impl Socks5Plugin {
    #[must_use]
    pub fn new(auth_methods: Vec<u8>) -> Self {
        Self { auth_methods }
    }
}

#[async_trait]
impl LifecyclePlugin for Socks5Plugin {
    fn name(&self) -> &'static str {
        "socks5"
    }

    async fn on_new_proxy(&self, ctx: ProxyContext) -> PluginResult<()> {
        tracing::debug!(
            "socks5 plugin: new proxy {} (auth_methods: {:?})",
            ctx.proxy_name,
            self.auth_methods
        );
        Ok(())
    }

    async fn on_new_work_conn(&self, ctx: WorkConnContext) -> PluginResult<()> {
        tracing::debug!("socks5 plugin: new work conn {}", ctx.conn_id);
        Ok(())
    }

    async fn on_close_proxy(&self, ctx: ProxyContext) -> PluginResult<()> {
        tracing::debug!("socks5 plugin: close proxy {}", ctx.proxy_name);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PluginConfig;

    struct TestPluginWithCount {
        #[allow(dead_code)]
        name: String,
        call_count: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl LifecyclePlugin for TestPluginWithCount {
        fn name(&self) -> &'static str {
            "test_plugin"
        }

        async fn on_new_proxy(&self, _ctx: ProxyContext) -> PluginResult<()> {
            self.call_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }

        async fn on_new_work_conn(&self, _ctx: WorkConnContext) -> PluginResult<()> {
            self.call_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }

        async fn on_close_proxy(&self, _ctx: ProxyContext) -> PluginResult<()> {
            self.call_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_plugin_manager_register() {
        let manager = PluginManager::new();
        let call_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let plugin = TestPluginWithCount {
            name: "test".to_string(),
            call_count: call_count.clone(),
        };

        manager.register(plugin);
        assert!(manager.contains("test_plugin"));
        assert_eq!(manager.len(), 1);
    }

    #[tokio::test]
    async fn test_plugin_manager_unregister() {
        let manager = PluginManager::new();
        let call_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let plugin = TestPluginWithCount {
            name: "test".to_string(),
            call_count,
        };

        manager.register(plugin);
        let removed = manager.unregister("test_plugin");
        assert!(removed.is_some());
        assert!(!manager.contains("test_plugin"));
    }

    #[tokio::test]
    async fn test_plugin_manager_dispatch() {
        let manager = PluginManager::new();

        manager.register(StaticFilePlugin::new("/tmp".to_string(), "index.html".to_string()));
        manager.register(HttpProxyPlugin::new(false));
        manager.register(Socks5Plugin::new(vec![0x00]));

        let ctx = ProxyContext::new(
            uuid::Uuid::new_v4(),
            "test_proxy".to_string(),
            "tcp".to_string(),
            "127.0.0.1:1234".to_string(),
            8080,
        );

        manager.on_new_proxy(ctx).await.unwrap();
        assert!(manager.len() == 3);
    }

    #[tokio::test]
    async fn test_plugin_types() {
        let manager = PluginManager::new();

        manager.register(StaticFilePlugin::new("/var/www".to_string(), "index.html".to_string()));
        manager.register(HttpProxyPlugin::new(true));
        manager.register(Socks5Plugin::new(vec![0x00, 0x02]));

        assert!(manager.contains("static_file"));
        assert!(manager.contains("http_proxy"));
        assert!(manager.contains("socks5"));
        assert_eq!(manager.len(), 3);
    }

    #[tokio::test]
    async fn test_builtin_plugin_names() {
        assert_eq!(PluginType::StaticFile.name(), "static_file");
        assert_eq!(PluginType::HttpProxy.name(), "http_proxy");
        assert_eq!(PluginType::Socks5.name(), "socks5");
    }

    #[tokio::test]
    async fn test_plugin_type_from_str_all_variants() {
        assert_eq!("static_file".parse::<PluginType>().ok(), Some(PluginType::StaticFile));
        assert_eq!("http_proxy".parse::<PluginType>().ok(), Some(PluginType::HttpProxy));
        assert_eq!("socks5".parse::<PluginType>().ok(), Some(PluginType::Socks5));
        assert_eq!(
            "unix_domain_socket".parse::<PluginType>().ok(),
            Some(PluginType::UnixDomainSocket)
        );
        assert_eq!("http2https".parse::<PluginType>().ok(), Some(PluginType::Http2Https));
        assert_eq!("https2http".parse::<PluginType>().ok(), Some(PluginType::Https2Http));
        assert_eq!("https2https".parse::<PluginType>().ok(), Some(PluginType::Https2Https));
        assert_eq!("http2http".parse::<PluginType>().ok(), Some(PluginType::Http2Http));
        assert_eq!("tls2raw".parse::<PluginType>().ok(), Some(PluginType::Tls2Raw));
        assert_eq!("virtual_net".parse::<PluginType>().ok(), Some(PluginType::VirtualNet));
    }

    #[tokio::test]
    async fn test_context_creation() {
        let proxy_ctx = ProxyContext::new(
            uuid::Uuid::new_v4(),
            "my_proxy".to_string(),
            "tcp".to_string(),
            "192.168.1.1:54321".to_string(),
            9000,
        );

        assert_eq!(proxy_ctx.proxy_name, "my_proxy");
        assert_eq!(proxy_ctx.proxy_type, "tcp");
        assert_eq!(proxy_ctx.local_port, 9000);

        let conn_ctx = WorkConnContext::new(
            uuid::Uuid::new_v4(),
            proxy_ctx.proxy_id,
            "10.0.0.1:12345".to_string(),
            9000,
        );

        assert_eq!(conn_ctx.local_port, 9000);
    }

    #[test]
    fn test_traffic_plugin_factory_unix_domain_socket() {
        let config = PluginConfig {
            r#type: "unix_domain_socket".into(),
            unix_path: "/var/run/docker.sock".into(),
            ..Default::default()
        };
        let plugin = create_traffic_plugin(&config).unwrap();
        assert_eq!(plugin.name(), "unix_domain_socket");
    }

    #[test]
    fn test_traffic_plugin_factory_http2http() {
        let config = PluginConfig {
            r#type: "http2http".into(),
            local_addr: "127.0.0.1:8080".into(),
            ..Default::default()
        };
        let plugin = create_traffic_plugin(&config).unwrap();
        assert_eq!(plugin.name(), "http2http");
    }

    #[test]
    fn test_traffic_plugin_factory_http2https() {
        let config = PluginConfig {
            r#type: "http2https".into(),
            local_addr: "127.0.0.1:8443".into(),
            ..Default::default()
        };
        let plugin = create_traffic_plugin(&config).unwrap();
        assert_eq!(plugin.name(), "http2https");
    }

    #[test]
    fn test_traffic_plugin_factory_https2http() {
        let config = PluginConfig {
            r#type: "https2http".into(),
            local_addr: "127.0.0.1:8080".into(),
            crt_path: "/path/to/server.crt".into(),
            key_path: "/path/to/server.key".into(),
            ..Default::default()
        };
        let plugin = create_traffic_plugin(&config).unwrap();
        assert_eq!(plugin.name(), "https2http");
    }

    #[test]
    fn test_traffic_plugin_factory_unknown_type() {
        let config = PluginConfig {
            r#type: "unknown_plugin".into(),
            ..Default::default()
        };
        let result = create_traffic_plugin(&config);
        assert!(result.is_err());
        let err_msg = result.err().unwrap().to_string();
        assert!(err_msg.contains("unsupported traffic plugin type"));
    }
}