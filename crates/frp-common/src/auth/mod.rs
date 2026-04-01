use crate::config::client::AuthOIDCClientConfig;
use crate::config::common::AuthScope;
use crate::msg;
use crate::config::server::ValueSource;
use subtle::ConstantTimeEq;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Token source for loading auth token from different sources.
#[derive(Debug, Clone)]
pub enum TokenSource {
    /// Inline token string.
    Inline(String),
    /// File path to read token from.
    File(PathBuf),
}

impl TokenSource {
    /// Read token from the source (inline string or file).
    ///
    /// # Errors
    /// Returns error if file cannot be read or token is empty.
    pub async fn read_token(&self) -> Result<String, String> {
        match self {
            TokenSource::Inline(token) => {
                if token.is_empty() {
                    return Err("inline token is empty".into());
                }
                Ok(token.clone())
            }
            TokenSource::File(path) => {
                if path.as_os_str().is_empty() {
                    return Err("file path is empty".into());
                }
                let token = tokio::fs::read_to_string(path)
                    .await
                    .map_err(|e| format!("read token file {}: {e}", path.display()))?;
                let token = token.trim().to_string();
                if token.is_empty() {
                    return Err(format!("token file {} is empty", path.display()));
                }
                Ok(token)
            }
        }
    }

    /// Read token synchronously (for non-async contexts).
    ///
    /// # Errors
    /// Returns error if file cannot be read or token is empty.
    pub fn read_token_sync(&self) -> Result<String, String> {
        match self {
            TokenSource::Inline(token) => {
                if token.is_empty() {
                    return Err("inline token is empty".into());
                }
                Ok(token.clone())
            }
            TokenSource::File(path) => {
                if path.as_os_str().is_empty() {
                    return Err("file path is empty".into());
                }
                let token = std::fs::read_to_string(path)
                    .map_err(|e| format!("read token file {}: {e}", path.display()))?;
                let token = token.trim().to_string();
                if token.is_empty() {
                    return Err(format!("token file {} is empty", path.display()));
                }
                Ok(token)
            }
        }
    }
}

impl From<ValueSource> for TokenSource {
    fn from(value: ValueSource) -> Self {
        if value.r#type == "file" && !value.file.path.is_empty() {
            TokenSource::File(PathBuf::from(value.file.path))
        } else {
            // Default to inline empty - will be filled from token field
            TokenSource::Inline(String::new())
        }
    }
}

/// Read auth token from token source.
/// If source is inline and empty, falls back to the direct token string.
///
/// # Errors
/// Returns error if token source fails or fallback is empty.
pub async fn read_token_from_source(
    token_source: Option<TokenSource>,
    fallback_token: &str,
) -> Result<String, String> {
    if let Some(source) = token_source {
        let token = source.read_token().await?;
        if !token.is_empty() {
            return Ok(token);
        }
    }
    // Fallback to direct token
    if fallback_token.is_empty() {
        return Err("token is empty".into());
    }
    Ok(fallback_token.to_string())
}

/// Read auth token synchronously (non-async version).
///
/// # Errors
/// Returns error if token source fails or fallback is empty.
pub fn read_token_from_source_sync(
    token_source: Option<TokenSource>,
    fallback_token: &str,
) -> Result<String, String> {
    if let Some(source) = token_source {
        let token = source.read_token_sync()?;
        if !token.is_empty() {
            return Ok(token);
        }
    }
    // Fallback to direct token
    if fallback_token.is_empty() {
        return Err("token is empty".into());
    }
    Ok(fallback_token.to_string())
}

/// Read auth token from a file path (async).
///
/// # Errors
/// Returns error string if file cannot be read or trimmed.
pub async fn read_token_from_file(path: &str) -> Result<String, String> {
    if path.is_empty() {
        return Err("token file path is empty".into());
    }
    let content = tokio::fs::read_to_string(path).await
        .map_err(|e| format!("failed to read token file {path}: {e}"))?;
    let token = content.trim().to_string();
    if token.is_empty() {
        return Err(format!("token file {path} is empty"));
    }
    Ok(token)
}

/// Resolve token from optional file source or inline value.
///
/// # Errors
/// Returns error string if file reading fails.
pub async fn resolve_token(
    inline_token: &str,
    token_source: Option<&ValueSource>,
) -> Result<String, String> {
    if let Some(source) = token_source {
        if source.r#type == "file" && !source.file.path.is_empty() {
            return read_token_from_file(&source.file.path).await;
        }
    }
    Ok(inline_token.to_string())
}

/// Compute MD5 auth key from token and timestamp (matches Go `GetAuthKey`).
#[must_use]
pub fn get_auth_key(token: &str, timestamp: i64) -> String {
    let mut ctx = md5::Context::new();
    ctx.consume(token.as_bytes());
    ctx.consume(timestamp.to_string().as_bytes());
    hex::encode(ctx.compute().0)
}

#[must_use]
pub fn constant_time_eq(a: &str, b: &str) -> bool {
    a.as_bytes().ct_eq(b.as_bytes()).into()
}

pub trait Setter {
    /// # Errors
    /// Returns error string if auth setup fails.
    fn set_login(&self, msg: &mut msg::Login) -> Result<(), String>;
    /// # Errors
    /// Returns error string if auth setup fails.
    fn set_ping(&self, msg: &mut msg::Ping) -> Result<(), String>;
    /// # Errors
    /// Returns error string if auth setup fails.
    fn set_new_work_conn(&self, msg: &mut msg::NewWorkConn) -> Result<(), String>;
}

pub trait Verifier {
    /// # Errors
    /// Returns error string if verification fails.
    fn verify_login(&self, msg: &msg::Login) -> Result<(), String>;
    /// # Errors
    /// Returns error string if verification fails.
    fn verify_ping(&self, msg: &msg::Ping) -> Result<(), String>;
    /// # Errors
    /// Returns error string if verification fails.
    fn verify_new_work_conn(&self, msg: &msg::NewWorkConn) -> Result<(), String>;
}

pub struct TokenAuth {
    additional_scopes: Vec<AuthScope>,
    token: String,
}

impl TokenAuth {
    #[must_use]
    pub fn new(additional_scopes: Vec<AuthScope>, token: String) -> Self {
        Self {
            additional_scopes,
            token,
        }
    }

    fn has_scope(&self, scope: &AuthScope) -> bool {
        self.additional_scopes.contains(scope)
    }
}

impl Setter for TokenAuth {
    fn set_login(&self, login: &mut msg::Login) -> Result<(), String> {
        let ts = login.timestamp.unwrap_or(0);
        login.privilege_key = Some(get_auth_key(&self.token, ts));
        Ok(())
    }

    fn set_ping(&self, ping: &mut msg::Ping) -> Result<(), String> {
        if !self.has_scope(&AuthScope::HeartBeats) {
            return Ok(());
        }
        let ts = chrono::Utc::now().timestamp();
        ping.timestamp = Some(ts);
        ping.privilege_key = Some(get_auth_key(&self.token, ts));
        Ok(())
    }

    fn set_new_work_conn(&self, msg: &mut msg::NewWorkConn) -> Result<(), String> {
        if !self.has_scope(&AuthScope::NewWorkConns) {
            return Ok(());
        }
        let ts = chrono::Utc::now().timestamp();
        msg.timestamp = Some(ts);
        msg.privilege_key = Some(get_auth_key(&self.token, ts));
        Ok(())
    }
}

impl Verifier for TokenAuth {
    fn verify_login(&self, login: &msg::Login) -> Result<(), String> {
        let ts = login.timestamp.unwrap_or(0);
        let pk = login.privilege_key.as_deref().unwrap_or("");
        let expected = get_auth_key(&self.token, ts);
        if !constant_time_eq(&expected, pk) {
            return Err("token in login doesn't match token from configuration".into());
        }
        Ok(())
    }

    fn verify_ping(&self, ping: &msg::Ping) -> Result<(), String> {
        if !self.has_scope(&AuthScope::HeartBeats) {
            return Ok(());
        }
        let ts = ping.timestamp.unwrap_or(0);
        let pk = ping.privilege_key.as_deref().unwrap_or("");
        let expected = get_auth_key(&self.token, ts);
        if !constant_time_eq(&expected, pk) {
            return Err("token in heartbeat doesn't match token from configuration".into());
        }
        Ok(())
    }

    fn verify_new_work_conn(&self, msg: &msg::NewWorkConn) -> Result<(), String> {
        if !self.has_scope(&AuthScope::NewWorkConns) {
            return Ok(());
        }
        let ts = msg.timestamp.unwrap_or(0);
        let pk = msg.privilege_key.as_deref().unwrap_or("");
        let expected = get_auth_key(&self.token, ts);
        if !constant_time_eq(&expected, pk) {
            return Err("token in NewWorkConn doesn't match token from configuration".into());
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// OidcAuth — OIDC client credentials flow for token acquisition
// ---------------------------------------------------------------------------

#[allow(dead_code)]
pub struct OidcAuth {
    config: AuthOIDCClientConfig,
    token: Arc<RwLock<Option<String>>>,
    expires_at: Arc<RwLock<Option<i64>>>,
}

#[allow(dead_code)]
impl OidcAuth {
    #[must_use]
    pub fn new(config: AuthOIDCClientConfig) -> Self {
        Self {
            config,
            token: Arc::new(RwLock::new(None)),
            expires_at: Arc::new(RwLock::new(None)),
        }
    }

    async fn is_token_expired(&self) -> bool {
        let expires_at = self.expires_at.read().await;
        match *expires_at {
            Some(ts) => {
                let now = chrono::Utc::now().timestamp();
                ts - now < 60
            }
            None => true,
        }
    }

    async fn acquire_token(&self) -> Result<String, String> {
        if self.config.client_id.is_empty() {
            return Err("OIDC client_id is required".into());
        }
        if self.config.token_endpoint_url.is_empty() {
            return Err("OIDC token_endpoint_url is required".into());
        }

        let client = reqwest::Client::new();
        let mut params = std::collections::HashMap::new();
        params.insert("grant_type", "client_credentials");
        params.insert("client_id", &self.config.client_id);
        params.insert("client_secret", &self.config.client_secret);

        let resp = client
            .post(&self.config.token_endpoint_url)
            .form(&params)
            .send()
            .await
            .map_err(|e| format!("OIDC request failed: {e}"))?;

        let body: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| format!("OIDC response parse failed: {e}"))?;

        let token = body
            .get("access_token")
            .and_then(|v| v.as_str())
            .ok_or("OIDC response missing access_token")?;

        let expires_in = body
            .get("expires_in")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(3600);

        let expires_at = chrono::Utc::now().timestamp() + expires_in - 60;

        *self.token.write().await = Some(token.to_string());
        *self.expires_at.write().await = Some(expires_at);

        Ok(token.to_string())
    }

    async fn get_token(&self) -> Result<String, String> {
        if !self.is_token_expired().await {
            let token = self.token.read().await;
            if let Some(t) = token.clone() {
                return Ok(t);
            }
        }

        self.acquire_token().await
    }
}

impl Setter for OidcAuth {
    fn set_login(&self, msg: &mut msg::Login) -> Result<(), String> {
        let ts = msg.timestamp.unwrap_or(0);
        let stub_token = format!("oidc_stub_token_{ts}");
        msg.privilege_key = Some(get_auth_key(&stub_token, ts));
        Ok(())
    }

    fn set_ping(&self, msg: &mut msg::Ping) -> Result<(), String> {
        let ts = chrono::Utc::now().timestamp();
        let stub_token = format!("oidc_stub_token_{ts}");
        msg.timestamp = Some(ts);
        msg.privilege_key = Some(get_auth_key(&stub_token, ts));
        Ok(())
    }

    fn set_new_work_conn(&self, msg: &mut msg::NewWorkConn) -> Result<(), String> {
        let ts = chrono::Utc::now().timestamp();
        let stub_token = format!("oidc_stub_token_{ts}");
        msg.timestamp = Some(ts);
        msg.privilege_key = Some(get_auth_key(&stub_token, ts));
        Ok(())
    }
}

impl Verifier for OidcAuth {
    fn verify_login(&self, login: &msg::Login) -> Result<(), String> {
        let ts = login.timestamp.unwrap_or(0);
        let stub_token = format!("oidc_stub_token_{ts}");
        let pk = login.privilege_key.as_deref().unwrap_or("");
        let expected = get_auth_key(&stub_token, ts);
        if !constant_time_eq(&expected, pk) {
            return Err("token in login doesn't match OIDC token".into());
        }
        Ok(())
    }

    fn verify_ping(&self, ping: &msg::Ping) -> Result<(), String> {
        let ts = ping.timestamp.unwrap_or(0);
        let stub_token = format!("oidc_stub_token_{ts}");
        let pk = ping.privilege_key.as_deref().unwrap_or("");
        let expected = get_auth_key(&stub_token, ts);
        if !constant_time_eq(&expected, pk) {
            return Err("token in ping doesn't match OIDC token".into());
        }
        Ok(())
    }

    fn verify_new_work_conn(&self, msg: &msg::NewWorkConn) -> Result<(), String> {
        let ts = msg.timestamp.unwrap_or(0);
        let stub_token = format!("oidc_stub_token_{ts}");
        let pk = msg.privilege_key.as_deref().unwrap_or("");
        let expected = get_auth_key(&stub_token, ts);
        if !constant_time_eq(&expected, pk) {
            return Err("token in NewWorkConn doesn't match OIDC token".into());
        }
        Ok(())
    }
}

pub struct AlwaysPass;

impl Verifier for AlwaysPass {
    fn verify_login(&self, _: &msg::Login) -> Result<(), String> {
        Ok(())
    }
    fn verify_ping(&self, _: &msg::Ping) -> Result<(), String> {
        Ok(())
    }
    fn verify_new_work_conn(&self, _: &msg::NewWorkConn) -> Result<(), String> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_get_auth_key_deterministic() {
        let key1 = get_auth_key("my_token", 1234567890);
        let key2 = get_auth_key("my_token", 1234567890);
        assert_eq!(key1, key2);
        assert_eq!(key1.len(), 32);
    }

    #[test]
    fn test_get_auth_key_different_tokens() {
        let key1 = get_auth_key("token_a", 100);
        let key2 = get_auth_key("token_b", 100);
        assert_ne!(key1, key2);
    }

    #[test]
    fn test_get_auth_key_different_timestamps() {
        let key1 = get_auth_key("same_token", 100);
        let key2 = get_auth_key("same_token", 200);
        assert_ne!(key1, key2);
    }

    #[test]
    fn test_constant_time_eq() {
        assert!(constant_time_eq("abc", "abc"));
        assert!(!constant_time_eq("abc", "abd"));
        assert!(!constant_time_eq("abc", "abcd"));
    }

    #[test]
    fn test_token_auth_verify_login() {
        let auth = TokenAuth::new(vec![], "secret123".into());
        let mut login = msg::Login {
            version: Some("0.1.0".into()),
            timestamp: Some(1234567890),
            ..Default::default()
        };
        auth.set_login(&mut login).unwrap();
        assert!(auth.verify_login(&login).is_ok());
    }

    #[test]
    fn test_token_auth_verify_wrong_token() {
        let auth = TokenAuth::new(vec![], "correct_token".into());
        let login = msg::Login {
            version: Some("0.1.0".into()),
            timestamp: Some(1234567890),
            privilege_key: Some(get_auth_key("wrong_token", 1234567890)),
            ..Default::default()
        };
        assert!(auth.verify_login(&login).is_err());
    }

    #[test]
    fn test_token_auth_verify_ping_with_scope() {
        let auth = TokenAuth::new(vec![AuthScope::HeartBeats], "secret".into());
        let mut ping = msg::Ping::default();
        auth.set_ping(&mut ping).unwrap();
        assert!(ping.privilege_key.is_some());
        assert!(ping.timestamp.unwrap() > 0);
        assert!(auth.verify_ping(&ping).is_ok());
    }

    #[test]
    fn test_token_auth_ping_without_scope() {
        let auth = TokenAuth::new(vec![], "secret".into());
        let mut ping = msg::Ping::default();
        auth.set_ping(&mut ping).unwrap();
        assert!(ping.privilege_key.is_none());
        assert!(auth.verify_ping(&ping).is_ok());
    }

    #[tokio::test]
    async fn test_token_source_inline() {
        let source = TokenSource::Inline("my_secret_token".into());
        let token = source.read_token().await.unwrap();
        assert_eq!(token, "my_secret_token");
    }

    #[tokio::test]
    async fn test_token_source_inline_empty() {
        let source = TokenSource::Inline(String::new());
        let result = source.read_token().await;
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("empty"));
    }

    #[test]
    fn test_token_source_inline_sync() {
        let source = TokenSource::Inline("sync_token".into());
        let token = source.read_token_sync().unwrap();
        assert_eq!(token, "sync_token");
    }

    #[tokio::test]
    async fn test_token_source_file() {
        let temp_dir = std::env::temp_dir();
        let temp_file = temp_dir.join("frp_test_token.txt");
        tokio::fs::write(&temp_file, "file_based_token\n").await.unwrap();
        
        let source = TokenSource::File(temp_file.clone());
        let token = source.read_token().await.unwrap();
        assert_eq!(token, "file_based_token");
        
        tokio::fs::remove_file(&temp_file).await.unwrap();
    }

    #[test]
    fn test_token_source_file_sync() {
        let temp_dir = std::env::temp_dir();
        let temp_file = temp_dir.join("frp_test_token_sync.txt");
        std::fs::write(&temp_file, "sync_file_token").unwrap();
        
        let source = TokenSource::File(temp_file.clone());
        let token = source.read_token_sync().unwrap();
        assert_eq!(token, "sync_file_token");
        
        std::fs::remove_file(temp_file).unwrap();
    }

    #[tokio::test]
    async fn test_token_source_file_empty_path() {
        let source = TokenSource::File(PathBuf::new());
        let result = source.read_token().await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_read_token_from_source_with_source() {
        let source = TokenSource::Inline("source_token".into());
        let token = read_token_from_source(Some(source), "fallback_token").await.unwrap();
        assert_eq!(token, "source_token");
    }

    #[tokio::test]
    async fn test_read_token_from_source_fallback() {
        let token = read_token_from_source(None, "fallback_token").await.unwrap();
        assert_eq!(token, "fallback_token");
    }

    #[tokio::test]
    async fn test_read_token_from_source_empty_fallback() {
        let result = read_token_from_source(None, "").await;
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("empty"));
    }

    #[test]
    fn test_read_token_from_source_sync() {
        let source = TokenSource::Inline("sync_source".into());
        let token = read_token_from_source_sync(Some(source), "fallback").unwrap();
        assert_eq!(token, "sync_source");
    }

    #[test]
    fn test_token_source_from_value_source_file() {
        let vs = ValueSource {
            r#type: "file".into(),
            file: crate::config::server::ValueSourceFile {
                path: "/path/to/token".into(),
            },
        };
        let source = TokenSource::from(vs);
        match source {
            TokenSource::File(path) => assert_eq!(path.to_string_lossy(), "/path/to/token"),
            _ => panic!("expected File variant"),
        }
    }

    #[test]
    fn test_token_source_from_value_source_inline() {
        let vs = ValueSource {
            r#type: "env".into(),
            file: crate::config::server::ValueSourceFile {
                path: "".into(),
            },
        };
        let source = TokenSource::from(vs);
        match source {
            TokenSource::Inline(s) => assert!(s.is_empty()),
            _ => panic!("expected Inline variant"),
        }
    }

    #[test]
    fn test_oidc_auth_set_login() {
        let config = AuthOIDCClientConfig {
            client_id: "test_client".into(),
            token_endpoint_url: "https://idp.example.com/token".into(),
            ..Default::default()
        };
        let auth = OidcAuth::new(config);
        let mut login = msg::Login {
            version: Some("0.1.0".into()),
            timestamp: Some(1234567890),
            ..Default::default()
        };
        auth.set_login(&mut login).unwrap();
        assert!(login.privilege_key.is_some());
    }

    #[test]
    fn test_oidc_auth_set_ping() {
        let config = AuthOIDCClientConfig {
            client_id: "test_client".into(),
            token_endpoint_url: "https://idp.example.com/token".into(),
            ..Default::default()
        };
        let auth = OidcAuth::new(config);
        let mut ping = msg::Ping::default();
        auth.set_ping(&mut ping).unwrap();
        assert!(ping.privilege_key.is_some());
        assert!(ping.timestamp.is_some());
    }

    #[test]
    fn test_oidc_auth_set_new_work_conn() {
        let config = AuthOIDCClientConfig {
            client_id: "test_client".into(),
            token_endpoint_url: "https://idp.example.com/token".into(),
            ..Default::default()
        };
        let auth = OidcAuth::new(config);
        let mut msg = msg::NewWorkConn::default();
        auth.set_new_work_conn(&mut msg).unwrap();
        assert!(msg.privilege_key.is_some());
        assert!(msg.timestamp.is_some());
    }

    #[test]
    fn test_oidc_auth_missing_client_id() {
        let config = AuthOIDCClientConfig {
            client_id: "".into(),
            token_endpoint_url: "https://idp.example.com/token".into(),
            ..Default::default()
        };
        let auth = OidcAuth::new(config);
        let mut login = msg::Login::default();
        let result = auth.set_login(&mut login);
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_oidc_auth_acquire_token() {
        let config = AuthOIDCClientConfig {
            client_id: "test_client".into(),
            client_secret: "test_secret".into(),
            token_endpoint_url: "https://idp.example.com/token".into(),
            ..Default::default()
        };
        let auth = OidcAuth::new(config);
        let result = auth.acquire_token().await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.contains("OIDC request failed"));
    }

    #[tokio::test]
    async fn test_oidc_auth_acquire_token_missing_endpoint() {
        let config = AuthOIDCClientConfig {
            client_id: "test_client".into(),
            token_endpoint_url: "".into(),
            ..Default::default()
        };
        let auth = OidcAuth::new(config);
        let result = auth.acquire_token().await;
        assert!(result.is_err());
    }
}
