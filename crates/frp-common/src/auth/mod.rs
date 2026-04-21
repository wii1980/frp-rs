mod oidc;
mod token;

pub use oidc::OidcAuth;
pub use token::TokenAuth;

use crate::config::server::ValueSource;
use subtle::ConstantTimeEq;
use std::path::PathBuf;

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
    fn set_login(&self, msg: &mut crate::msg::Login) -> Result<(), String>;
    /// # Errors
    /// Returns error string if auth setup fails.
    fn set_ping(&self, msg: &mut crate::msg::Ping) -> Result<(), String>;
    /// # Errors
    /// Returns error string if auth setup fails.
    fn set_new_work_conn(&self, msg: &mut crate::msg::NewWorkConn) -> Result<(), String>;
}

pub trait Verifier {
    /// # Errors
    /// Returns error string if verification fails.
    fn verify_login(&self, msg: &crate::msg::Login) -> Result<(), String>;
    /// # Errors
    /// Returns error string if verification fails.
    fn verify_ping(&self, msg: &crate::msg::Ping) -> Result<(), String>;
    /// # Errors
    /// Returns error string if verification fails.
    fn verify_new_work_conn(&self, msg: &crate::msg::NewWorkConn) -> Result<(), String>;
}

pub struct AlwaysPass;

impl Verifier for AlwaysPass {
    fn verify_login(&self, _: &crate::msg::Login) -> Result<(), String> {
        Ok(())
    }
    fn verify_ping(&self, _: &crate::msg::Ping) -> Result<(), String> {
        Ok(())
    }
    fn verify_new_work_conn(&self, _: &crate::msg::NewWorkConn) -> Result<(), String> {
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
        
        std::fs::remove_file(&temp_file).unwrap();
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
}
