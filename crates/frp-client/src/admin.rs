#![allow(clippy::redundant_closure_for_method_calls)]

use std::sync::Arc;
use tokio::sync::RwLock;

use axum::extract::State;
use axum::http::{header::AUTHORIZATION, HeaderMap, StatusCode};
use axum::middleware::Next;
use axum::routing::get;
use axum::{body::Body, Json, Router};
use base64::Engine;
use serde::Serialize;
use tower_http::cors::CorsLayer;

use crate::proxy_manager::ProxyManager;

#[derive(Serialize)]
struct ConfigInfo {
    server_addr: String,
    server_port: u16,
    user: String,
    client_id: String,
    proxy_count: usize,
}

#[derive(Serialize)]
struct ProxyStatus {
    name: String,
    proxy_type: String,
    local_ip: String,
    local_port: i32,
    remote_port: i32,
    use_encryption: bool,
    use_compression: bool,
}

#[derive(Serialize)]
struct ReloadResponse {
    success: bool,
    message: String,
}

#[derive(Clone)]
struct AdminState {
    server_addr: String,
    server_port: u16,
    user: String,
    client_id: String,
    proxy_manager: Arc<RwLock<ProxyManager>>,
    reload_tx: tokio::sync::mpsc::Sender<()>,
    basic_auth_username: String,
    basic_auth_password: String,
}

pub fn create_router(
    server_addr: String,
    server_port: u16,
    user: String,
    client_id: String,
    proxy_manager: Arc<RwLock<ProxyManager>>,
    reload_tx: tokio::sync::mpsc::Sender<()>,
    basic_auth_username: String,
    basic_auth_password: String,
) -> Router {
    let state = AdminState {
        server_addr,
        server_port,
        user,
        client_id,
        proxy_manager,
        reload_tx,
        basic_auth_username,
        basic_auth_password,
    };
    Router::new()
        .route("/api/config", get(get_config))
        .route("/api/proxy", get(list_proxies))
        .route("/api/reload", get(trigger_reload))
        .layer(CorsLayer::permissive())
        .route_layer(axum::middleware::from_fn_with_state(
            state.clone(),
            basic_auth_middleware,
        ))
        .with_state(state)
}

/// # Errors
/// Returns error if bind fails.
pub async fn start_admin(
    addr: std::net::SocketAddr,
    server_addr: String,
    server_port: u16,
    user: String,
    client_id: String,
    proxy_manager: Arc<RwLock<ProxyManager>>,
    reload_tx: tokio::sync::mpsc::Sender<()>,
    basic_auth_username: String,
    basic_auth_password: String,
) -> anyhow::Result<()> {
    let app = create_router(
        server_addr,
        server_port,
        user,
        client_id,
        proxy_manager,
        reload_tx,
        basic_auth_username,
        basic_auth_password,
    );
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(addr = %addr, "admin API listening");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn get_config(State(state): State<AdminState>) -> Json<ConfigInfo> {
    let proxy_count = state.proxy_manager.read().await.count();
    Json(ConfigInfo {
        server_addr: state.server_addr.clone(),
        server_port: state.server_port,
        user: state.user.clone(),
        client_id: state.client_id.clone(),
        proxy_count,
    })
}

async fn list_proxies(State(state): State<AdminState>) -> Json<Vec<ProxyStatus>> {
    let pm = state.proxy_manager.read().await;
    let proxies: Vec<ProxyStatus> = pm.list()
        .iter()
        .map(|p| ProxyStatus {
            name: p.name.clone(),
            proxy_type: p.r#type.clone(),
            local_ip: p.local_ip.clone(),
            local_port: p.local_port,
            remote_port: p.remote_port,
            use_encryption: p.transport.use_encryption,
            use_compression: p.transport.use_compression,
        })
        .collect();
    Json(proxies)
}

async fn trigger_reload(State(state): State<AdminState>) -> Json<ReloadResponse> {
    let success = state.reload_tx.send(()).await.is_ok();
    Json(ReloadResponse {
        success,
        message: if success {
            "reload signal sent".to_string()
        } else {
            "failed to send reload signal".to_string()
        },
    })
}

async fn basic_auth_middleware(
    State(state): State<AdminState>,
    headers: HeaderMap,
    request: axum::http::Request<Body>,
    next: Next,
) -> Result<axum::response::Response, StatusCode> {
    // Skip auth if no credentials configured
    if state.basic_auth_username.is_empty() && state.basic_auth_password.is_empty() {
        return Ok(next.run(request).await);
    }

    let credentials = headers
        .get(AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Basic "))
        .and_then(|v| {
            let decoded = base64::engine::general_purpose::STANDARD.decode(v).ok()?;
            let creds = String::from_utf8(decoded).ok()?;
            let (user, pass) = creds.split_once(':')?;
            Some((user.to_string(), pass.to_string()))
        });

    match credentials {
        Some((user, pass))
            if user == state.basic_auth_username && pass == state.basic_auth_password =>
        {
            Ok(next.run(request).await)
        }
        _ => Err(StatusCode::UNAUTHORIZED),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_info_serialization() {
        let info = ConfigInfo {
            server_addr: "127.0.0.1".into(),
            server_port: 7000,
            user: "test".into(),
            client_id: "abc".into(),
            proxy_count: 3,
        };
        let json = serde_json::to_string(&info).unwrap();
        assert!(json.contains("127.0.0.1"));
        assert!(json.contains("7000"));
        assert!(json.contains("3"));
    }

    #[test]
    fn test_proxy_status_serialization() {
        let status = ProxyStatus {
            name: "ssh".into(),
            proxy_type: "tcp".into(),
            local_ip: "127.0.0.1".into(),
            local_port: 22,
            remote_port: 6000,
            use_encryption: true,
            use_compression: false,
        };
        let json = serde_json::to_string(&status).unwrap();
        assert!(json.contains("ssh"));
        assert!(json.contains("tcp"));
    }

    #[test]
    fn test_reload_response_serialization() {
        let resp = ReloadResponse {
            success: true,
            message: "ok".into(),
        };
        let json = serde_json::to_string(&resp).unwrap();
        assert!(json.contains("ok"));
    }

    #[tokio::test]
    async fn test_admin_router_creation() {
        let (tx, _rx) = tokio::sync::mpsc::channel::<()>(1);
        let pm = Arc::new(RwLock::new(ProxyManager::new()));
        let _router = create_router(
            "127.0.0.1".into(),
            7000,
            "user".into(),
            "id".into(),
            pm,
            tx,
            "admin".into(),
            "pass".into(),
        );
    }
}
