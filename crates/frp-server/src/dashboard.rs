use std::net::SocketAddr;
use std::sync::Arc;

use axum::{Json, Router};
use axum::routing::get;
use serde::Serialize;
use tower_http::cors::CorsLayer;

use crate::proxy_registry::ProxyRegistry;

/// Server info response.
#[derive(Serialize)]
struct ServerInfo {
    version: String,
    bind_port: u16,
    proxy_count: usize,
}

/// Proxy summary for API response.
#[derive(Serialize)]
struct ProxySummary {
    name: String,
    r#type: String,
    status: String,
    remote_port: u16,
    local_addr: String,
    active_connections: u64,
    total_connections: u64,
}

/// Create the dashboard API router.
pub fn create_router(registry: Arc<ProxyRegistry>, bind_port: u16) -> Router {
    let state = AppState { registry, bind_port };

    Router::new()
        .route("/api/serverinfo", get(server_info))
        .route("/api/proxy/tcp", get(list_tcp_proxies))
        .route("/api/proxy/udp", get(list_udp_proxies))
        .route("/api/proxy/http", get(list_http_proxies))
        .route("/api/proxy/visitor", get(list_visitors))
        .layer(CorsLayer::permissive())
        .with_state(state)
}

/// Start the dashboard API server.
///
/// # Errors
/// Returns error if bind fails.
pub async fn start_dashboard(
    addr: SocketAddr,
    registry: Arc<ProxyRegistry>,
    bind_port: u16,
) -> anyhow::Result<()> {
    let app = create_router(registry, bind_port);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(addr = %addr, "dashboard API listening");
    axum::serve(listener, app).await?;
    Ok(())
}

#[derive(Clone)]
struct AppState {
    registry: Arc<ProxyRegistry>,
    bind_port: u16,
}

async fn server_info(state: axum::extract::State<AppState>) -> Json<ServerInfo> {
    Json(ServerInfo {
        version: env!("CARGO_PKG_VERSION").to_string(),
        bind_port: state.bind_port,
        proxy_count: state.registry.count(),
    })
}

async fn list_tcp_proxies(
    state: axum::extract::State<AppState>,
) -> Json<Vec<ProxySummary>> {
    let proxies = state.registry.get_proxies_by_type("tcp");
    Json(proxies.into_iter().map(|(name, info)| ProxySummary {
        name,
        r#type: "tcp".into(),
        status: format!("{:?}", info.status),
        remote_port: info.remote_port,
        local_addr: format!("{}:{}", info.local_ip, info.local_port),
        active_connections: info.stats.active_connections.load(std::sync::atomic::Ordering::Relaxed),
        total_connections: info.stats.total_connections.load(std::sync::atomic::Ordering::Relaxed),
    }).collect())
}

async fn list_udp_proxies(
    state: axum::extract::State<AppState>,
) -> Json<Vec<ProxySummary>> {
    let proxies = state.registry.get_proxies_by_type("udp");
    Json(proxies.into_iter().map(|(name, info)| ProxySummary {
        name,
        r#type: "udp".into(),
        status: format!("{:?}", info.status),
        remote_port: info.remote_port,
        local_addr: format!("{}:{}", info.local_ip, info.local_port),
        active_connections: info.stats.active_connections.load(std::sync::atomic::Ordering::Relaxed),
        total_connections: info.stats.total_connections.load(std::sync::atomic::Ordering::Relaxed),
    }).collect())
}

async fn list_http_proxies(
    state: axum::extract::State<AppState>,
) -> Json<Vec<ProxySummary>> {
    let proxies = state.registry.get_proxies_by_type("http");
    Json(proxies.into_iter().map(|(name, info)| ProxySummary {
        name,
        r#type: "http".into(),
        status: format!("{:?}", info.status),
        remote_port: info.remote_port,
        local_addr: format!("{}:{}", info.local_ip, info.local_port),
        active_connections: info.stats.active_connections.load(std::sync::atomic::Ordering::Relaxed),
        total_connections: info.stats.total_connections.load(std::sync::atomic::Ordering::Relaxed),
    }).collect())
}

async fn list_visitors(
    _state: axum::extract::State<AppState>,
) -> Json<Vec<()>> {
    Json(vec![])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_server_info_serialization() {
        let info = ServerInfo {
            version: "0.1.0".into(),
            bind_port: 7000,
            proxy_count: 5,
        };
        let json = serde_json::to_string(&info).unwrap();
        assert!(json.contains("0.1.0"));
        assert!(json.contains("7000"));
    }

    #[tokio::test]
    async fn test_dashboard_router_creation() {
        let registry = Arc::new(ProxyRegistry::new());
        let _router = create_router(registry, 7000);
    }
}
