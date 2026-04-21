use async_trait::async_trait;

use crate::plugin::{LifecyclePlugin, PluginResult, ProxyContext, WorkConnContext};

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
