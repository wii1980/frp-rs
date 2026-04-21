use crate::auth::{constant_time_eq, get_auth_key, Setter, Verifier};
use crate::config::common::AuthScope;
use crate::msg;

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

#[cfg(test)]
mod tests {
    use super::*;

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
