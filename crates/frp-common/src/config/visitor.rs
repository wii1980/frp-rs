use super::common::NatTraversalConfig;
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// VisitorType
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum VisitorType {
    Stcp,
    Xtcp,
    Sudp,
}

impl std::fmt::Display for VisitorType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stcp => write!(f, "stcp"),
            Self::Xtcp => write!(f, "xtcp"),
            Self::Sudp => write!(f, "sudp"),
        }
    }
}

// ---------------------------------------------------------------------------
// VisitorConfig — unified visitor definition
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VisitorConfig {
    pub name: String,
    pub r#type: String,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub use_encryption: bool,
    #[serde(default)]
    pub use_compression: bool,
    #[serde(default)]
    pub secret_key: String,
    #[serde(default)]
    pub server_user: String,
    #[serde(default)]
    pub server_name: String,
    #[serde(default)]
    pub bind_addr: String,
    #[serde(default = "default_neg1")]
    pub bind_port: i32,
    #[serde(default = "default_quic")]
    pub protocol: String,
    #[serde(default)]
    pub keep_tunnel_open: bool,
    #[serde(default = "default_8")]
    pub max_retries_an_hour: i32,
    #[serde(default = "default_90")]
    pub min_retry_interval: i32,
    #[serde(default)]
    pub fallback_to: String,
    #[serde(default = "default_1000")]
    pub fallback_timeout_ms: i32,
    pub nat_traversal: Option<NatTraversalConfig>,
    pub plugin: Option<VisitorPluginConfig>,
}

fn default_neg1() -> i32 {
    -1
}
fn default_quic() -> String {
    "quic".into()
}
fn default_8() -> i32 {
    8
}
fn default_90() -> i32 {
    90
}
fn default_1000() -> i32 {
    1000
}

impl Default for VisitorConfig {
    fn default() -> Self {
        Self {
            name: String::new(),
            r#type: "stcp".into(),
            enabled: None,
            use_encryption: false,
            use_compression: false,
            secret_key: String::new(),
            server_user: String::new(),
            server_name: String::new(),
            bind_addr: "127.0.0.1".into(),
            bind_port: -1,
            protocol: "quic".into(),
            keep_tunnel_open: false,
            max_retries_an_hour: 8,
            min_retry_interval: 90,
            fallback_to: String::new(),
            fallback_timeout_ms: 1000,
            nat_traversal: None,
            plugin: None,
        }
    }
}

impl VisitorConfig {
    pub fn complete(&mut self) {
        if self.bind_addr.is_empty() {
            self.bind_addr = "127.0.0.1".into();
        }
    }
}

// ---------------------------------------------------------------------------
// VisitorPluginConfig
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VisitorPluginConfig {
    pub r#type: String,
    #[serde(default)]
    pub destination_ip: String,
}
