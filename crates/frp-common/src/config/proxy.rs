use super::common::{HTTPHeader, HeaderOperations, NatTraversalConfig};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

// ---------------------------------------------------------------------------
// ProxyTransport — per-proxy transport options
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ProxyTransport {
    #[serde(default)]
    pub use_encryption: bool,
    #[serde(default)]
    pub use_compression: bool,
    #[serde(default)]
    pub bandwidth_limit: String,
    #[serde(default = "default_client")]
    pub bandwidth_limit_mode: String,
    #[serde(default)]
    pub proxy_protocol_version: String,
}

fn default_client() -> String {
    "client".into()
}

// ---------------------------------------------------------------------------
// LoadBalancerConfig
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct LoadBalancerConfig {
    #[serde(default)]
    pub group: String,
    #[serde(default)]
    pub group_key: String,
}

// ---------------------------------------------------------------------------
// HealthCheckConfig
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthCheckConfig {
    #[serde(default)]
    pub r#type: String,
    #[serde(default = "default_3")]
    pub timeout_seconds: i32,
    #[serde(default = "default_1")]
    pub max_failed: i32,
    #[serde(default)]
    pub interval_seconds: i32,
    #[serde(default)]
    pub path: String,
    #[serde(default)]
    pub http_headers: Vec<HTTPHeader>,
}

fn default_3() -> i32 {
    3
}
fn default_1() -> i32 {
    1
}

impl Default for HealthCheckConfig {
    fn default() -> Self {
        Self {
            r#type: String::new(),
            timeout_seconds: 3,
            max_failed: 1,
            interval_seconds: 0,
            path: String::new(),
            http_headers: Vec::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// DomainConfig — shared by HTTP/HTTPS/TCPMux proxies
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DomainConfig {
    #[serde(default)]
    pub custom_domains: Vec<String>,
    #[serde(default)]
    pub subdomain: String,
}

// ---------------------------------------------------------------------------
// ProxyType enum
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ProxyType {
    Tcp,
    Udp,
    Tcpmux,
    Http,
    Https,
    Stcp,
    Xtcp,
    Sudp,
}

impl std::fmt::Display for ProxyType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Tcp => write!(f, "tcp"),
            Self::Udp => write!(f, "udp"),
            Self::Tcpmux => write!(f, "tcpmux"),
            Self::Http => write!(f, "http"),
            Self::Https => write!(f, "https"),
            Self::Stcp => write!(f, "stcp"),
            Self::Xtcp => write!(f, "xtcp"),
            Self::Sudp => write!(f, "sudp"),
        }
    }
}

// ---------------------------------------------------------------------------
// ProxyConfig — unified proxy definition (Go TypedProxyConfig equivalent)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProxyConfig {
    pub name: String,
    pub r#type: String,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub annotations: HashMap<String, String>,
    #[serde(default)]
    pub transport: ProxyTransport,
    #[serde(default)]
    pub metadatas: HashMap<String, String>,
    #[serde(default)]
    pub load_balancer: LoadBalancerConfig,
    #[serde(default)]
    pub health_check: HealthCheckConfig,
    #[serde(default = "default_local_ip")]
    pub local_ip: String,
    #[serde(default)]
    pub local_port: i32,
    #[serde(default)]
    pub remote_port: i32,
    #[serde(flatten, default)]
    pub domain: DomainConfig,
    #[serde(default)]
    pub locations: Vec<String>,
    #[serde(default)]
    pub http_user: String,
    #[serde(default)]
    pub http_password: String,
    #[serde(default)]
    pub host_header_rewrite: String,
    #[serde(default)]
    pub request_headers: HeaderOperations,
    #[serde(default)]
    pub response_headers: HeaderOperations,
    #[serde(default)]
    pub route_by_http_user: String,
    #[serde(default)]
    pub multiplexer: String,
    #[serde(default)]
    pub secret_key: String,
    #[serde(default)]
    pub allow_users: Vec<String>,
    pub nat_traversal: Option<NatTraversalConfig>,
    pub plugin: Option<PluginConfig>,
}

fn default_local_ip() -> String {
    "127.0.0.1".into()
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            name: String::new(),
            r#type: "tcp".into(),
            enabled: None,
            annotations: HashMap::new(),
            transport: ProxyTransport::default(),
            metadatas: HashMap::new(),
            load_balancer: LoadBalancerConfig::default(),
            health_check: HealthCheckConfig::default(),
            local_ip: "127.0.0.1".into(),
            local_port: 0,
            remote_port: 0,
            domain: DomainConfig::default(),
            locations: Vec::new(),
            http_user: String::new(),
            http_password: String::new(),
            host_header_rewrite: String::new(),
            request_headers: HeaderOperations::default(),
            response_headers: HeaderOperations::default(),
            route_by_http_user: String::new(),
            multiplexer: String::new(),
            secret_key: String::new(),
            allow_users: Vec::new(),
            nat_traversal: None,
            plugin: None,
        }
    }
}

// ---------------------------------------------------------------------------
// PluginConfig — client plugin options
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PluginConfig {
    pub r#type: String,
    #[serde(default)]
    pub unix_path: String,
    #[serde(default)]
    pub http_user: String,
    #[serde(default)]
    pub http_password: String,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    #[serde(default)]
    pub local_path: String,
    #[serde(default)]
    pub strip_prefix: String,
    #[serde(default)]
    pub local_addr: String,
    #[serde(default)]
    pub crt_path: String,
    #[serde(default)]
    pub key_path: String,
    #[serde(default)]
    pub host_header_rewrite: String,
    #[serde(default)]
    pub request_headers: HeaderOperations,
    #[serde(default)]
    pub destination_ip: String,
}

impl ProxyConfig {
    /// Validates the proxy configuration.
    ///
    /// # Errors
    ///
    /// Returns an error if the plugin configuration is invalid.
    pub fn validate(&self) -> anyhow::Result<()> {
        if let Some(ref plugin) = self.plugin {
            plugin.validate()?;
        }
        Ok(())
    }
}

impl PluginConfig {
    /// Validates the plugin configuration.
    ///
    /// # Errors
    ///
    /// Returns an error if the plugin type is unsupported.
    pub fn validate(&self) -> anyhow::Result<()> {
        match self.r#type.as_str() {
            "static_file" | "http_proxy" | "socks5" => Ok(()),
            "unix_domain_socket" | "http2https" | "https2http" | "https2https" | "http2http"
            | "tls2raw" | "virtual_net" => {
                tracing::warn!(
                    plugin_type = %self.r#type,
                    "Plugin type is defined but NOT YET IMPLEMENTED - configuration will be accepted but plugin will not work"
                );
                Ok(())
            }
            _ => Err(anyhow::anyhow!("unsupported plugin type: {}", self.r#type)),
        }
    }
}
