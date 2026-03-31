use serde::de::DeserializeOwned;
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigFormat {
    Toml,
    Yaml,
    Json,
}

impl ConfigFormat {
    #[must_use]
    pub fn detect_from_path(path: &str) -> Option<Self> {
        let ext = Path::new(path).extension()?.to_str()?;
        match ext.to_lowercase().as_str() {
            "toml" => Some(Self::Toml),
            "yaml" | "yml" => Some(Self::Yaml),
            "json" => Some(Self::Json),
            _ => None,
        }
    }
}

/// Parse TOML string into typed config.
///
/// # Errors
/// Returns error string if TOML parsing fails.
pub fn load_toml<T: DeserializeOwned>(s: &str) -> Result<T, String> {
    toml::from_str(s).map_err(|e| e.to_string())
}

/// Parse YAML string into typed config.
///
/// # Errors
/// Returns error string if YAML parsing fails.
pub fn load_yaml<T: DeserializeOwned>(s: &str) -> Result<T, String> {
    serde_yaml::from_str(s).map_err(|e| e.to_string())
}

/// Parse JSON string into typed config.
///
/// # Errors
/// Returns error string if JSON parsing fails.
pub fn load_json<T: DeserializeOwned>(s: &str) -> Result<T, String> {
    serde_json::from_str(s).map_err(|e| e.to_string())
}

/// Parse config string in the given format.
///
/// # Errors
/// Returns error string if parsing fails.
pub fn load_config<T: DeserializeOwned>(s: &str, fmt: ConfigFormat) -> Result<T, String> {
    match fmt {
        ConfigFormat::Toml => load_toml(s),
        ConfigFormat::Yaml => load_yaml(s),
        ConfigFormat::Json => load_json(s),
    }
}

/// Load config from file, detecting format from extension.
///
/// # Errors
/// Returns error string if file read or parsing fails.
pub fn load_config_from_file<T: DeserializeOwned>(path: &str) -> Result<T, String> {
    let fmt = ConfigFormat::detect_from_path(path)
        .ok_or_else(|| format!("unknown config format: {path}"))?;
    let content =
        std::fs::read_to_string(path).map_err(|e| format!("failed to read {path}: {e}"))?;
    load_config(&content, fmt)
}

/// Load server config from file and apply defaults.
///
/// # Errors
/// Returns error string if file read or parsing fails.
pub fn load_server_config(path: &str) -> Result<super::server::ServerConfig, String> {
    let mut cfg: super::server::ServerConfig = load_config_from_file(path)?;
    cfg.complete();
    Ok(cfg)
}

/// Load client config from file and apply defaults.
///
/// # Errors
/// Returns error string if file read or parsing fails.
pub fn load_client_config(path: &str) -> Result<super::client::ClientConfig, String> {
    let mut cfg: super::client::ClientConfig = load_config_from_file(path)?;
    cfg.common.complete();
    for p in &mut cfg.visitors {
        p.complete();
    }
    Ok(cfg)
}
