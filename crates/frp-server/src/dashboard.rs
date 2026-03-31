use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::{Path, State};
use axum::routing::get;
use axum::{Json, Router};
use serde::Serialize;
use tower_http::cors::CorsLayer;

use crate::proxy_registry::{ProxyRegistry, ProxyRuntime};

#[derive(Serialize)]
struct ServerInfo {
    version: String,
    bind_port: u16,
    proxy_count: usize,
}

#[derive(Serialize)]
struct ProxySummary {
    name: String,
    proxy_type: String,
    status: String,
    remote_port: u16,
    local_addr: String,
    active_connections: u64,
    total_connections: u64,
}

#[derive(Clone)]
struct AppState {
    registry: Arc<ProxyRegistry>,
    bind_port: u16,
}

pub fn create_router(registry: Arc<ProxyRegistry>, bind_port: u16) -> Router {
    let state = AppState { registry, bind_port };
    Router::new()
        .route("/api/serverinfo", get(server_info))
        .route("/api/proxy/{proxy_type}", get(list_proxies))
        .layer(CorsLayer::permissive())
        .with_state(state)
}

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

async fn server_info(State(state): State<AppState>) -> Json<ServerInfo> {
    Json(ServerInfo {
        version: env!("CARGO_PKG_VERSION").to_string(),
        bind_port: state.bind_port,
        proxy_count: state.registry.count(),
    })
}

#[allow(clippy::cast_sign_loss)]
#[allow(clippy::cast_possible_truncation)]
fn to_summary((name, rt): (String, ProxyRuntime)) -> ProxySummary {
    ProxySummary {
        name,
        proxy_type: rt.proxy_type.clone(),
        status: format!("{:?}", rt.status),
        remote_port: rt.remote_port as u16,
        local_addr: format!("{}:{}", rt.local_ip, rt.local_port),
        active_connections: rt.stats.active_connections.load(std::sync::atomic::Ordering::Relaxed),
        total_connections: rt.stats.total_connections.load(std::sync::atomic::Ordering::Relaxed),
    }
}

async fn list_proxies(
    State(state): State<AppState>,
    Path(proxy_type): Path<String>,
) -> Json<Vec<ProxySummary>> {
    let proxies = state.registry.get_proxies_by_type(&proxy_type);
    Json(proxies.into_iter().map(to_summary).collect())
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
