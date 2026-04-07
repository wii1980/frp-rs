use super::common::{
    AuthMethod, AuthScope, LogConfig, PortsRange, QuicOptions, TLSConfig, WebServerConfig,
};
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// ServerTransportConfig
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerTransportConfig {
    /// TCP stream multiplexing. Default: true.
    #[serde(default = "default_true")]
    pub tcp_mux: bool,
    /// Keep-alive interval for TCP mux. Default: 30.
    #[serde(default = "default_30")]
    pub tcp_mux_keepalive_interval: i64,
    /// TCP keepalive interval. Default: 7200.
    #[serde(default = "default_7200")]
    pub tcp_keepalive: i64,
    /// Max pool count per proxy. Default: 5.
    #[serde(default = "default_5")]
    pub max_pool_count: i64,
    /// Heartbeat timeout. Default: 90.
    #[serde(default = "default_90")]
    pub heartbeat_timeout: i64,
    #[serde(default)]
    pub quic: QuicOptions,
    #[serde(default)]
    pub tls: TLSServerConfig,
}

fn default_true() -> bool {
    true
}
fn default_5() -> i64 {
    5
}
fn default_90() -> i64 {
    90
}
fn default_30() -> i64 {
    30
}
fn default_7200() -> i64 {
    7200
}

impl Default for ServerTransportConfig {
    fn default() -> Self {
        Self {
            tcp_mux: true,
            tcp_mux_keepalive_interval: 30,
            tcp_keepalive: 7200,
            max_pool_count: 5,
            heartbeat_timeout: 90,
            quic: QuicOptions::default(),
            tls: TLSServerConfig::default(),
        }
    }
}

// ---------------------------------------------------------------------------
// TLSServerConfig
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TLSServerConfig {
    #[serde(default)]
    pub force: bool,
    #[serde(default = "default_disable_custom_tls_first_byte")]
    pub disable_custom_tls_first_byte: bool,
    #[serde(flatten)]
    pub inner: TLSConfig,
}

fn default_disable_custom_tls_first_byte() -> bool {
    false
}

// ---------------------------------------------------------------------------
// AuthServerConfig
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthServerConfig {
    #[serde(default)]
    pub method: AuthMethod,
    #[serde(default)]
    pub additional_scopes: Vec<AuthScope>,
    #[serde(default)]
    pub token: String,
    pub token_source: Option<ValueSource>,
    #[serde(default)]
    pub oidc: AuthOIDCServerConfig,
}

impl Default for AuthServerConfig {
    fn default() -> Self {
        Self {
            method: AuthMethod::Token,
            additional_scopes: Vec::new(),
            token: String::new(),
            token_source: None,
            oidc: AuthOIDCServerConfig::default(),
        }
    }
}

// ---------------------------------------------------------------------------
// ValueSource — for tokenSource file-based loading
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValueSource {
    #[serde(default)]
    pub r#type: String,
    #[serde(default)]
    pub file: ValueSourceFile,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ValueSourceFile {
    #[serde(default)]
    pub path: String,
}

// ---------------------------------------------------------------------------
// AuthOIDCServerConfig
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AuthOIDCServerConfig {
    #[serde(default)]
    pub issuer: String,
    #[serde(default)]
    pub audience: String,
    #[serde(default)]
    pub skip_expiry_check: bool,
    #[serde(default)]
    pub skip_issuer_check: bool,
}

// ---------------------------------------------------------------------------
// ServerConfig — the top-level frps configuration
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    #[serde(default)]
    pub auth: AuthServerConfig,
    #[serde(default = "default_bind_addr")]
    pub bind_addr: String,
    #[serde(default = "default_bind_port")]
    pub bind_port: u16,
    #[serde(default)]
    pub kcp_bind_port: u16,
    #[serde(default)]
    pub quic_bind_port: u16,
    #[serde(default)]
    pub proxy_bind_addr: String,
    #[serde(default)]
    pub vhost_http_port: u16,
    #[serde(default = "default_60")]
    pub vhost_http_timeout: i64,
    #[serde(default)]
    pub vhost_https_port: u16,
    #[serde(default)]
    pub tcpmux_http_connect_port: u16,
    #[serde(default)]
    pub tcpmux_passthrough: bool,
    #[serde(default)]
    pub sub_domain_host: String,
    #[serde(default)]
    pub custom_404_page: String,
    #[serde(default)]
    pub ssh_tunnel_gateway: SshTunnelGateway,
    #[serde(default)]
    pub web_server: WebServerConfig,
    #[serde(default)]
    pub enable_prometheus: bool,
    #[serde(default)]
    pub log: LogConfig,
    #[serde(default)]
    pub transport: ServerTransportConfig,
    #[serde(default = "default_true")]
    pub detailed_errors_to_client: bool,
    #[serde(default)]
    pub max_ports_per_client: i64,
    #[serde(default = "default_10")]
    pub user_conn_timeout: i64,
    #[serde(default = "default_1500")]
    pub udp_packet_size: i64,
    #[serde(default = "default_168")]
    pub nathole_analysis_data_reserve_hours: i64,
    #[serde(default)]
    pub allow_ports: Vec<PortsRange>,
    #[serde(default)]
    pub http_plugins: Vec<HttpPluginOptions>,
}

fn default_bind_addr() -> String {
    "0.0.0.0".into()
}
fn default_bind_port() -> u16 {
    7000
}
fn default_60() -> i64 {
    60
}
fn default_10() -> i64 {
    10
}
fn default_1500() -> i64 {
    1500
}
fn default_168() -> i64 {
    168
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            auth: AuthServerConfig::default(),
            bind_addr: default_bind_addr(),
            bind_port: 7000,
            kcp_bind_port: 0,
            quic_bind_port: 0,
            proxy_bind_addr: String::new(),
            vhost_http_port: 0,
            vhost_http_timeout: 60,
            vhost_https_port: 0,
            tcpmux_http_connect_port: 0,
            tcpmux_passthrough: false,
            sub_domain_host: String::new(),
            custom_404_page: String::new(),
            ssh_tunnel_gateway: SshTunnelGateway::default(),
            web_server: WebServerConfig::default(),
            enable_prometheus: false,
            log: LogConfig::default(),
            transport: ServerTransportConfig::default(),
            detailed_errors_to_client: true,
            max_ports_per_client: 0,
            user_conn_timeout: 10,
            udp_packet_size: 1500,
            nathole_analysis_data_reserve_hours: 168,
            allow_ports: Vec::new(),
            http_plugins: Vec::new(),
        }
    }
}

impl ServerConfig {
    /// Fill in defaults for empty fields (mirrors Go `Complete()`).
    pub fn complete(&mut self) {
        if self.proxy_bind_addr.is_empty() {
            self.proxy_bind_addr = self.bind_addr.clone();
        }
        if self.web_server.port > 0 && self.web_server.addr.is_empty() {
            self.web_server.addr = "0.0.0.0".into();
        }
    }

    /// Validate the server configuration.
    ///
    /// # Errors
    /// Returns error if configuration contains unsupported options.
    pub fn validate(&self) -> anyhow::Result<()> {
        if self.kcp_bind_port > 0 {
            anyhow::bail!(
                "KCP protocol (kcp_bind_port={}) is not yet supported in frp-rs. \
                 Use TCP, TLS, or QUIC instead.",
                self.kcp_bind_port
            );
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// SshTunnelGateway
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SshTunnelGateway {
    #[serde(default)]
    pub bind_port: u16,
    #[serde(default)]
    pub private_key_file: String,
    #[serde(default = "default_ssh_key_path")]
    pub auto_gen_private_key_path: String,
    #[serde(default)]
    pub authorized_keys_file: String,
}

fn default_ssh_key_path() -> String {
    "./.autogen_ssh_key".into()
}

impl Default for SshTunnelGateway {
    fn default() -> Self {
        Self {
            bind_port: 0,
            private_key_file: String::new(),
            auto_gen_private_key_path: default_ssh_key_path(),
            authorized_keys_file: String::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// HttpPluginOptions
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpPluginOptions {
    pub name: String,
    pub addr: String,
    pub path: String,
    pub ops: Vec<String>,
    #[serde(default)]
    pub tls_verify: bool,
}
