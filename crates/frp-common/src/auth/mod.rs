use crate::config::common::AuthScope;
use crate::msg;
use subtle::ConstantTimeEq;

/// Read auth token from a file path.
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
    token_source: Option<&crate::config::server::ValueSource>,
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
}
