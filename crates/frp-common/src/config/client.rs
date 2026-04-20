use super::common::{AuthMethod, AuthScope, LogConfig, QuicOptions, TLSConfig, WebServerConfig};
use super::server::ValueSource;
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// AuthClientConfig
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthClientConfig {
    #[serde(default)]
    pub method: AuthMethod,
    #[serde(default)]
    pub additional_scopes: Vec<AuthScope>,
    #[serde(default)]
    pub token: String,
    pub token_source: Option<ValueSource>,
    #[serde(default)]
    pub oidc: AuthOIDCClientConfig,
}

impl Default for AuthClientConfig {
    fn default() -> Self {
        Self {
            method: AuthMethod::Token,
            additional_scopes: Vec::new(),
            token: String::new(),
            token_source: None,
            oidc: AuthOIDCClientConfig::default(),
        }
    }
}

// ---------------------------------------------------------------------------
// AuthOIDCClientConfig
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct AuthOIDCClientConfig {
    #[serde(default)]
    pub client_id: String,
    #[serde(default)]
    pub client_secret: String,
    #[serde(default)]
    pub audience: String,
    #[serde(default)]
    pub scope: String,
    #[serde(default)]
    pub token_endpoint_url: String,
    #[serde(default)]
    pub additional_endpoint_params: std::collections::HashMap<String, String>,
    #[serde(default)]
    pub trusted_ca_file: String,
    #[serde(default)]
    pub insecure_skip_verify: bool,
    #[serde(default)]
    pub proxy_url: String,
    pub token_source: Option<ValueSource>,
}

// ---------------------------------------------------------------------------
// TLSClientConfig
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TLSClientConfig {
    #[serde(default = "default_true")]
    pub enable: bool,
    #[serde(default = "default_true")]
    pub disable_custom_tls_first_byte: bool,
    #[serde(flatten)]
    pub inner: TLSConfig,
}

fn default_true() -> bool {
    true
}

impl Default for TLSClientConfig {
    fn default() -> Self {
        Self {
            enable: true,
            disable_custom_tls_first_byte: true,
            inner: TLSConfig::default(),
        }
    }
}

// ---------------------------------------------------------------------------
// ClientTransportConfig
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientTransportConfig {
    #[serde(default = "default_protocol")]
    pub protocol: String,
    #[serde(default = "default_10")]
    pub dial_server_timeout: i64,
    #[serde(default = "default_7200")]
    pub dial_server_keepalive: i64,
    #[serde(default)]
    pub connect_server_local_ip: String,
    #[serde(default)]
    pub proxy_url: String,
    #[serde(default = "default_pool_count")]
    pub pool_count: i32,
    #[serde(default = "default_true")]
    pub tcp_mux: bool,
    #[serde(default = "default_30")]
    pub tcp_mux_keepalive_interval: i64,
    #[serde(default)]
    pub quic: QuicOptions,
    #[serde(default = "default_neg1")]
    pub heartbeat_interval: i64,
    #[serde(default = "default_neg1")]
    pub heartbeat_timeout: i64,
    #[serde(default)]
    pub tls: TLSClientConfig,
}

fn default_protocol() -> String {
    "tcp".into()
}
fn default_pool_count() -> i32 {
    1
}
fn default_10() -> i64 {
    10
}
fn default_30() -> i64 {
    30
}
fn default_7200() -> i64 {
    7200
}
fn default_neg1() -> i64 {
    -1
}

impl Default for ClientTransportConfig {
    fn default() -> Self {
        Self {
            protocol: "tcp".into(),
            dial_server_timeout: 10,
            dial_server_keepalive: 7200,
            connect_server_local_ip: String::new(),
            proxy_url: String::new(),
            pool_count: 1,
            tcp_mux: true,
            tcp_mux_keepalive_interval: 30,
            quic: QuicOptions::default(),
            heartbeat_interval: -1,
            heartbeat_timeout: -1,
            tls: TLSClientConfig::default(),
        }
    }
}

// ---------------------------------------------------------------------------
// VirtualNetConfig
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct VirtualNetConfig {
    #[serde(default)]
    pub address: String,
}

// ---------------------------------------------------------------------------
// StoreConfig
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct StoreConfig {
    #[serde(default)]
    pub path: String,
}

// ---------------------------------------------------------------------------
// ClientCommonConfig
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientCommonConfig {
    #[serde(default)]
    pub auth: AuthClientConfig,
    #[serde(default)]
    pub user: String,
    #[serde(default)]
    pub client_id: String,
    #[serde(default = "default_server_addr")]
    pub server_addr: String,
    #[serde(default = "default_server_port")]
    pub server_port: u16,
    #[serde(default)]
    pub nat_hole_stun_server: String,
    #[serde(default)]
    pub dns_server: String,
    #[serde(default = "default_true")]
    pub login_fail_exit: bool,
    #[serde(default)]
    pub start: Vec<String>,
    #[serde(default)]
    pub log: LogConfig,
    #[serde(default)]
    pub web_server: WebServerConfig,
    #[serde(default)]
    pub transport: ClientTransportConfig,
    #[serde(default)]
    pub virtual_net: VirtualNetConfig,
    #[serde(default)]
    pub feature_gates: std::collections::HashMap<String, bool>,
    #[serde(default = "default_1500")]
    pub udp_packet_size: i64,
    #[serde(default)]
    pub metadatas: std::collections::HashMap<String, String>,
    #[serde(default)]
    pub includes: Vec<String>,
    #[serde(default)]
    pub store: StoreConfig,
}

fn default_server_addr() -> String {
    "0.0.0.0".into()
}
fn default_server_port() -> u16 {
    7000
}
fn default_1500() -> i64 {
    1500
}

impl Default for ClientCommonConfig {
    fn default() -> Self {
        Self {
            auth: AuthClientConfig::default(),
            user: String::new(),
            client_id: String::new(),
            server_addr: "0.0.0.0".into(),
            server_port: 7000,
            nat_hole_stun_server: String::new(),
            dns_server: String::new(),
            login_fail_exit: true,
            start: Vec::new(),
            log: LogConfig::default(),
            web_server: WebServerConfig::default(),
            transport: ClientTransportConfig::default(),
            virtual_net: VirtualNetConfig::default(),
            feature_gates: std::collections::HashMap::new(),
            udp_packet_size: 1500,
            metadatas: std::collections::HashMap::new(),
            includes: Vec::new(),
            store: StoreConfig::default(),
        }
    }
}

impl ClientCommonConfig {
    pub fn complete(&mut self) {
        if self.nat_hole_stun_server.is_empty() {
            self.nat_hole_stun_server = "stun.easyvoip.com:3478".into();
        }
    }
}

// ---------------------------------------------------------------------------
// ClientConfig — top-level frpc configuration
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ClientConfig {
    #[serde(flatten)]
    pub common: ClientCommonConfig,
    #[serde(default)]
    pub proxies: Vec<super::proxy::ProxyConfig>,
    #[serde(default)]
    pub visitors: Vec<super::visitor::VisitorConfig>,
}
