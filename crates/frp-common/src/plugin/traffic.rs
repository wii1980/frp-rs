use async_trait::async_trait;

use crate::transport::connector::AsyncStream;
use crate::plugin::TrafficPlugin;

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
