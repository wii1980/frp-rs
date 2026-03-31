#[cfg(test)]
mod tests {
    use frp_common::auth::{Setter, TokenAuth};
    use frp_common::msg;

    #[test]
    fn test_token_auth_basic_login() {
        let auth = TokenAuth::new(vec![], "test_token".to_string());
        let mut login = msg::Login {
            version: Some("0.1.0".to_string()),
            timestamp: Some(1234567890),
            ..Default::default()
        };
        auth.set_login(&mut login).unwrap();
        assert!(login.privilege_key.is_some());
    }

    #[tokio::test]
    async fn test_client_server_message_types() {
        let mut login = msg::Login::default();
        assert!(login.version.is_none());
        
        let mut ping = msg::Ping::default();
        assert!(ping.timestamp.is_none());
        
        let mut new_work_conn = msg::NewWorkConn::default();
        assert!(new_work_conn.timestamp.is_none());
    }
}
