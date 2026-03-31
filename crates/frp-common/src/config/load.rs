use serde::de::DeserializeOwned;
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigFormat {
    Toml,
    Yaml,
    Json,
}

/// Render environment variable templates in config content.
///
/// Supports Go-style template syntax: `{{ .Envs.VAR_NAME }}`
///
/// # Examples
/// ```ignore
/// let content = r#"server_addr = "{{ .Envs.FRP_SERVER_ADDR }}""#;
/// std::env::set_var("FRP_SERVER_ADDR", "1.2.3.4");
/// let rendered = render_env_vars(content);
/// assert_eq!(rendered, r#"server_addr = "1.2.3.4""#);
/// ```
#[must_use]
pub fn render_env_vars(content: &str) -> String {
    let mut result = content.to_string();

    // Find all {{ .Envs.XXX }} patterns
    loop {
        let start = match result.find("{{ .Envs.") {
            Some(pos) => pos,
            None => break,
        };

        let end = match result[start..].find("}}") {
            Some(offset) => start + offset + 2,
            None => break, // Unclosed template, stop
        };

        // Extract variable name: {{ .Enfs.VAR_NAME }}
        let template = &result[start..end];
        let var_name = template
            .strip_prefix("{{ .Envs.")
            .and_then(|s| s.strip_suffix("}}"))
            .map(|s| s.trim().to_string());

        if let Some(name) = var_name {
            let value = std::env::var(&name).unwrap_or_default();
            result.replace_range(start..end, &value);
        } else {
            // Invalid template, skip this one
            break;
        }
    }

    result
}

/// Render environment variables and then parse config.
///
/// # Errors
/// Returns error string if rendering or parsing fails.
pub fn load_config_with_env<T: DeserializeOwned>(s: &str, fmt: ConfigFormat) -> Result<T, String> {
    let rendered = render_env_vars(s);
    load_config(&rendered, fmt)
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
/// Supports environment variable templates: `{{ .Envs.VAR_NAME }}`
///
/// # Errors
/// Returns error string if file read or parsing fails.
pub fn load_config_from_file<T: DeserializeOwned>(path: &str) -> Result<T, String> {
    let fmt = ConfigFormat::detect_from_path(path)
        .ok_or_else(|| format!("unknown config format: {path}"))?;
    let content =
        std::fs::read_to_string(path).map_err(|e| format!("failed to read {path}: {e}"))?;
    load_config_with_env(&content, fmt)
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
/// Supports environment variable templates and config includes.
///
/// # Errors
/// Returns error string if file read or parsing fails.
pub fn load_client_config(path: &str) -> Result<super::client::ClientConfig, String> {
    let mut cfg: super::client::ClientConfig = load_config_from_file(path)?;

    let base_dir = Path::new(path).parent().unwrap_or_else(|| Path::new("."));

    let includes = cfg.common.includes.clone();
    for pattern in &includes {
        let full_pattern = base_dir.join(pattern);
        let pattern_str = full_pattern
            .to_str()
            .ok_or_else(|| format!("invalid include pattern: {pattern}"))?;

        for entry in
            glob::glob(pattern_str).map_err(|e| format!("invalid glob pattern {pattern}: {e}"))?
        {
            let file_path = entry.map_err(|e| format!("glob error: {e}"))?;
            let file_str = file_path
                .to_str()
                .ok_or_else(|| format!("invalid file path: {file_path:?}"))?;

            let included: super::client::ClientConfig = load_config_from_file(file_str)?;
            cfg.proxies.extend(included.proxies);
            cfg.visitors.extend(included.visitors);
        }
    }

    cfg.common.complete();
    for p in &mut cfg.visitors {
        p.complete();
    }
    Ok(cfg)
}
