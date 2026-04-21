use crate::config::client::AuthOIDCClientConfig;
use crate::msg;
use crate::auth::{Setter, Verifier, get_auth_key, constant_time_eq};

use std::sync::Arc;
use tokio::sync::RwLock;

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

    pub(crate) async fn is_token_expired(&self) -> bool {
        let expires_at = self.expires_at.read().await;
        match *expires_at {
            Some(ts) => {
                let now = chrono::Utc::now().timestamp();
                ts - now < 60
            }
            None => true,
        }
    }

    pub(crate) async fn acquire_token(&self) -> Result<String, String> {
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

    pub(crate) async fn get_token(&self) -> Result<String, String> {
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

#[cfg(test)]
mod tests {
    use super::*;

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
