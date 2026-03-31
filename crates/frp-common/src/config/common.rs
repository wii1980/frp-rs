use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Auth
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum AuthMethod {
    #[default]
    Token,
    Oidc,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum AuthScope {
    #[serde(rename = "HeartBeats")]
    HeartBeats,
    #[serde(rename = "NewWorkConns")]
    NewWorkConns,
}

// ---------------------------------------------------------------------------
// Log
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogConfig {
    /// "console" or file path. Default: "console".
    #[serde(default = "default_log_to")]
    pub to: String,
    /// trace / debug / info / warn / error. Default: "info".
    #[serde(default = "default_log_level")]
    pub level: String,
    /// Days to keep log files. Default: 3.
    #[serde(default = "default_log_max_days")]
    pub max_days: i64,
    #[serde(default)]
    pub disable_print_color: bool,
}

fn default_log_to() -> String {
    "console".into()
}
fn default_log_level() -> String {
    "info".into()
}
fn default_log_max_days() -> i64 {
    3
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            to: default_log_to(),
            level: default_log_level(),
            max_days: default_log_max_days(),
            disable_print_color: false,
        }
    }
}

// ---------------------------------------------------------------------------
// WebServer / TLS / QUIC
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct WebServerConfig {
    #[serde(default = "default_web_addr")]
    pub addr: String,
    #[serde(default)]
    pub port: u16,
    #[serde(default)]
    pub user: String,
    #[serde(default)]
    pub password: String,
    #[serde(default)]
    pub assets_dir: String,
    #[serde(default)]
    pub pprof_enable: bool,
    pub tls: Option<TLSConfig>,
}

fn default_web_addr() -> String {
    "127.0.0.1".into()
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TLSConfig {
    #[serde(default)]
    pub cert_file: String,
    #[serde(default)]
    pub key_file: String,
    #[serde(default)]
    pub trusted_ca_file: String,
    #[serde(default)]
    pub server_name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct NatTraversalConfig {
    #[serde(default)]
    pub disable_assisted_addrs: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuicOptions {
    #[serde(default = "default_10")]
    pub keepalive_period: i64,
    #[serde(default = "default_30")]
    pub max_idle_timeout: i64,
    #[serde(default = "default_100000")]
    pub max_incoming_streams: i64,
}

fn default_10() -> i64 {
    10
}
fn default_30() -> i64 {
    30
}
fn default_100000() -> i64 {
    100_000
}

impl Default for QuicOptions {
    fn default() -> Self {
        Self {
            keepalive_period: 10,
            max_idle_timeout: 30,
            max_incoming_streams: 100_000,
        }
    }
}

// ---------------------------------------------------------------------------
// Header helpers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct HeaderOperations {
    pub set: std::collections::HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HTTPHeader {
    pub name: String,
    pub value: String,
}

// ---------------------------------------------------------------------------
// PortsRange — used in server allowPorts
// ---------------------------------------------------------------------------

/// A port range: either a single port or start-end pair.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PortsRange {
    Single { single: u16 },
    Range { start: u16, end: u16 },
}
