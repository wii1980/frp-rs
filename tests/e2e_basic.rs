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
}
