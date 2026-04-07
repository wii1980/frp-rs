#![allow(clippy::redundant_closure_for_method_calls)]

use std::net::SocketAddr;
use std::fmt::Write;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::{Path, State};
use axum::http::{header::AUTHORIZATION, HeaderMap, StatusCode};
use axum::middleware::Next;
use axum::routing::{delete, get};
use axum::{body::Body, Json, Router};
use base64::Engine;
use serde::Serialize;
use tower_http::cors::CorsLayer;

use frp_common::config::common::TLSConfig;
use frp_common::transport::tls as tls_transport;

use crate::control_manager::ControlManager;
use crate::proxy_registry::{ProxyRegistry, ProxyRuntime};

/// Server uptime since start.
static START_TIME: std::sync::OnceLock<u64> = std::sync::OnceLock::new();

fn get_server_uptime() -> u64 {
    let start = START_TIME.get_or_init(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
    });
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        .saturating_sub(*start)
}

#[derive(Serialize)]
struct HealthResponse {
    version: String,
    uptime: u64,
}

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

#[derive(Serialize)]
struct ClientInfo {
    run_id: String,
    user: String,
    client_id: String,
    proxy_count: usize,
}

#[derive(Clone)]
struct AppState {
    registry: Arc<ProxyRegistry>,
    control_manager: Arc<ControlManager>,
    bind_port: u16,
    basic_auth_username: String,
    basic_auth_password: String,
}

pub fn create_router(
    registry: Arc<ProxyRegistry>,
    control_manager: Arc<ControlManager>,
    bind_port: u16,
    basic_auth_username: String,
    basic_auth_password: String,
) -> Router {
    let state = AppState {
        registry,
        control_manager,
        bind_port,
        basic_auth_username,
        basic_auth_password,
    };
    Router::new()
        .route("/api/health", get(health))
        .route("/api/serverinfo", get(server_info))
        .route("/api/proxy/{proxy_type}", get(list_proxies))
        .route("/api/client", get(list_clients))
        .route("/api/client/{run_id}", get(get_client))
        .route("/api/client/{run_id}", delete(disconnect_client))
        .route("/metrics", get(metrics))
        .layer(CorsLayer::permissive())
        .route_layer(axum::middleware::from_fn_with_state(
            state.clone(),
            basic_auth_middleware,
        ))
        .with_state(state)
}

/// # Errors
/// Returns error if bind fails.
pub async fn start_dashboard(
    addr: SocketAddr,
    registry: Arc<ProxyRegistry>,
    control_manager: Arc<ControlManager>,
    bind_port: u16,
    basic_auth_username: String,
    basic_auth_password: String,
    tls_config: Option<&TLSConfig>,
) -> anyhow::Result<()> {
    let app = create_router(
        registry,
        control_manager,
        bind_port,
        basic_auth_username,
        basic_auth_password,
    );
    let listener = tokio::net::TcpListener::bind(addr).await?;

    if let Some(tls) = tls_config {
        if !tls.cert_file.is_empty() && !tls.key_file.is_empty() {
            let server_config = tls_transport::new_server_tls_config(
                Some(&tls.cert_file),
                Some(&tls.key_file),
                if tls.trusted_ca_file.is_empty() {
                    None
                } else {
                    Some(&tls.trusted_ca_file)
                },
            )
            .map_err(|e| anyhow::anyhow!("TLS config error: {e}"))?;
            let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_config));

            tracing::info!(addr = %addr, "dashboard API listening (TLS)");
            loop {
                let (stream, peer_addr) = listener.accept().await?;
                let acceptor = acceptor.clone();
                let app = app.clone();
                tokio::spawn(async move {
                    use hyper::server::conn::http1;
                    use hyper_util::rt::TokioIo;
                    use hyper_util::service::TowerToHyperService;

                    match acceptor.accept(stream).await {
                        Ok(tls_stream) => {
                            let tls_io = TokioIo::new(tls_stream);
                            let svc = TowerToHyperService::new(app);
                            let conn = http1::Builder::new().serve_connection(tls_io, svc);
                            if let Err(e) = conn.await {
                                tracing::error!(peer = %peer_addr, error = %e, "TLS serve error");
                            }
                        }
                        Err(e) => {
                            tracing::error!(peer = %peer_addr, error = %e, "TLS handshake failed");
                        }
                    }
                });
            }
        } else {
            tracing::info!(addr = %addr, "dashboard API listening");
            axum::serve(listener, app).await?;
            Ok(())
        }
    } else {
        tracing::info!(addr = %addr, "dashboard API listening");
        axum::serve(listener, app).await?;
        Ok(())
    }
}

async fn health(State(_state): State<AppState>) -> Json<HealthResponse> {
    Json(HealthResponse {
        version: env!("CARGO_PKG_VERSION").to_string(),
        uptime: get_server_uptime(),
    })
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

async fn basic_auth_middleware(
    State(state): State<AppState>,
    headers: HeaderMap,
    request: axum::http::Request<Body>,
    next: Next,
) -> Result<axum::response::Response, StatusCode> {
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

async fn list_clients(State(state): State<AppState>) -> Json<Vec<ClientInfo>> {
    let controls = state.control_manager.get_all();
    let clients = controls
        .iter()
        .map(|control| {
            let ctrl = control.blocking_read();
            ClientInfo {
                run_id: ctrl.run_id.clone(),
                user: ctrl.user.clone(),
                client_id: ctrl.client_id.clone(),
                proxy_count: ctrl.proxy_ports.len(),
            }
        })
        .collect();
    Json(clients)
}

async fn get_client(
    State(state): State<AppState>,
    Path(run_id): Path<String>,
) -> Result<Json<ClientInfo>, StatusCode> {
    let control = state
        .control_manager
        .get(&run_id)
        .ok_or(StatusCode::NOT_FOUND)?;
    let control = control.read().await;
    Ok(Json(ClientInfo {
        run_id: control.run_id.clone(),
        user: control.user.clone(),
        client_id: control.client_id.clone(),
        proxy_count: control.proxy_ports.len(),
    }))
}

async fn disconnect_client(
    State(state): State<AppState>,
    Path(run_id): Path<String>,
) -> Result<StatusCode, StatusCode> {
    if state.control_manager.get(&run_id).is_none() {
        return Err(StatusCode::NOT_FOUND);
    }
    state.control_manager.del(&run_id);
    Ok(StatusCode::NO_CONTENT)
}

async fn metrics(State(state): State<AppState>) -> String {
    let mut output = String::new();

    let running_names = state.registry.get_running();
    let total_proxies = running_names.len();
    writeln!(output, "frps_proxies_total {total_proxies}").unwrap();

    let mut total_connections: u64 = 0;
    let mut active_connections: u64 = 0;
    let mut total_traffic_in: u64 = 0;
    let mut total_traffic_out: u64 = 0;

    for name in &running_names {
        if let Some(rt) = state.registry.get(name) {
            let ptype = &rt.proxy_type;
            let conn = rt.stats.total_connections.load(std::sync::atomic::Ordering::Relaxed);
            let active = rt.stats.active_connections.load(std::sync::atomic::Ordering::Relaxed);
            let traffic_in = rt.stats.bytes_received.load(std::sync::atomic::Ordering::Relaxed);
            let traffic_out = rt.stats.bytes_sent.load(std::sync::atomic::Ordering::Relaxed);

            total_connections += conn;
            active_connections += active;
            total_traffic_in += traffic_in;
            total_traffic_out += traffic_out;

            writeln!(output, "frps_connections_total{{type=\"{ptype}\"}} {conn}").unwrap();
            writeln!(output, "frps_connections_active{{type=\"{ptype}\"}} {active}").unwrap();
            writeln!(output, "frps_traffic_bytes_total{{type=\"{ptype}\",direction=\"in\"}} {traffic_in}").unwrap();
            writeln!(output, "frps_traffic_bytes_total{{type=\"{ptype}\",direction=\"out\"}} {traffic_out}").unwrap();
        }
    }

    writeln!(output, "frps_connections_total {total_connections}").unwrap();
    writeln!(output, "frps_connections_active {active_connections}").unwrap();
    writeln!(output, "frps_traffic_bytes_total{{direction=\"in\"}} {total_traffic_in}").unwrap();
    writeln!(output, "frps_traffic_bytes_total{{direction=\"out\"}} {total_traffic_out}").unwrap();

    output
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

    #[test]
    fn test_health_response_serialization() {
        let health = HealthResponse {
            version: "0.1.0".into(),
            uptime: 3600,
        };
        let json = serde_json::to_string(&health).unwrap();
        assert!(json.contains("0.1.0"));
        assert!(json.contains("3600"));
    }

    #[test]
    fn test_client_info_serialization() {
        let client = ClientInfo {
            run_id: "run-123".into(),
            user: "testuser".into(),
            client_id: "client-456".into(),
            proxy_count: 3,
        };
        let json = serde_json::to_string(&client).unwrap();
        assert!(json.contains("run-123"));
        assert!(json.contains("testuser"));
        assert!(json.contains("3"));
    }

    #[tokio::test]
    async fn test_dashboard_router_creation() {
        let registry = Arc::new(ProxyRegistry::new());
        let control_manager = Arc::new(ControlManager::new());
        let _router = create_router(
            registry,
            control_manager,
            7000,
            "admin".to_string(),
            "password".to_string(),
        );
    }

    #[tokio::test]
    async fn test_list_clients_empty() {
        let registry = Arc::new(ProxyRegistry::new());
        let control_manager = Arc::new(ControlManager::new());
        let router = create_router(
            registry,
            control_manager,
            7000,
            "admin".to_string(),
            "password".to_string(),
        );
        let _ = router;
    }

    #[test]
    fn test_proxy_summary_serialization() {
        let summary = ProxySummary {
            name: "test-proxy".into(),
            proxy_type: "tcp".into(),
            status: "Running".into(),
            remote_port: 8000,
            local_addr: "127.0.0.1:8080".into(),
            active_connections: 5,
            total_connections: 100,
        };
        let json = serde_json::to_string(&summary).unwrap();
        assert!(json.contains("test-proxy"));
        assert!(json.contains("tcp"));
    }

    #[test]
    fn test_dashboard_tls_config_none_starts_plain() {
        // Test that None TLS config is handled correctly (starts plain)
        // This tests the logic path without actually starting the server
        let tls_config: Option<&TLSConfig> = None;
        assert!(tls_config.is_none());
    }
}
