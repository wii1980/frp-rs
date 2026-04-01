//! Plugin system for FRP HTTP proxy interception.
//!
//! This module provides a plugin framework that allows HTTP plugins to intercept
//! and modify proxy traffic through the following hooks:
//! - `on_new_proxy`: Called when a new proxy is created
//! - `on_new_work_conn`: Called when a new work connection is established
//! - `on_close_proxy`: Called when a proxy is closed

use async_trait::async_trait;
use std::sync::Arc;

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

#[async_trait]
pub trait Plugin: Send + Sync {
    fn name(&self) -> &str;

    async fn on_new_proxy(&self, ctx: ProxyContext) -> PluginResult<()>;

    async fn on_new_work_conn(&self, ctx: WorkConnContext) -> PluginResult<()>;

    async fn on_close_proxy(&self, ctx: ProxyContext) -> PluginResult<()>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PluginType {
    StaticFile,
    HttpProxy,
    Socks5,
}

#[allow(clippy::must_use_candidate)]
impl PluginType {
    pub fn name(&self) -> &'static str {
        match self {
            PluginType::StaticFile => "static_file",
            PluginType::HttpProxy => "http_proxy",
            PluginType::Socks5 => "socks5",
        }
    }
}

#[derive(Clone)]
pub struct PluginManager {
    plugins: Arc<dashmap::DashMap<String, Box<dyn Plugin>>>,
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

    pub fn register<P: Plugin + 'static>(&self, plugin: P) -> Option<Box<dyn Plugin>> {
        let name = plugin.name().to_string();
        self.plugins.insert(name, Box::new(plugin))
    }

    #[must_use]
    pub fn unregister(&self, name: &str) -> Option<Box<dyn Plugin>> {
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
impl Plugin for StaticFilePlugin {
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
impl Plugin for HttpProxyPlugin {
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
impl Plugin for Socks5Plugin {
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

    struct TestPluginWithCount {
        #[allow(dead_code)]
        name: String,
        call_count: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait]
    impl Plugin for TestPluginWithCount {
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
}