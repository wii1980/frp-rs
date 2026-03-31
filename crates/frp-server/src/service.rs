use std::sync::Arc;
use tokio::net::TcpListener;
use frp_common::config::server::ServerConfig;
use frp_common::config::common::{AuthMethod, PortsRange};
use frp_common::auth;
use frp_common::msg;
use crate::control_manager::ControlManager;
use crate::port_manager::PortManager;

pub struct Service {
    cfg: ServerConfig,
    control_manager: Arc<ControlManager>,
    port_manager: Arc<PortManager>,
}

impl Service {
    #[must_use]
    pub fn new(cfg: ServerConfig) -> Self {
        let port_manager = PortManager::with_allowed_ranges(
            cfg.allow_ports.iter().map(|p| match p {
                PortsRange::Single { single } => (*single, *single),
                PortsRange::Range { start, end } => (*start, *end),
            }).collect(),
        );

        Self {
            cfg,
            control_manager: Arc::new(ControlManager::new()),
            port_manager: Arc::new(port_manager),
        }
    }

    /// Run the server main loop.
    ///
    /// # Errors
    /// Returns error if bind or accept fails.
    pub async fn run(&self) -> anyhow::Result<()> {
        let addr = format!("{}:{}", self.cfg.bind_addr, self.cfg.bind_port);
        let listener = TcpListener::bind(&addr).await?;

        tracing::info!(addr = %addr, "frps listening");

        loop {
            let (stream, peer_addr) = listener.accept().await?;

            tracing::info!(peer = %peer_addr, "new connection");

            let cm = self.control_manager.clone();
            let pm = self.port_manager.clone();
            let auth_method = self.cfg.auth.method.clone();
            let additional_scopes = self.cfg.auth.additional_scopes.clone();
            let token = self.cfg.auth.token.clone();

            tokio::spawn(async move {
                let verifier: Arc<dyn auth::Verifier + Send + Sync> = match auth_method {
                    AuthMethod::Token => Arc::new(auth::TokenAuth::new(additional_scopes, token)),
                    AuthMethod::Oidc => Arc::new(auth::AlwaysPass),
                };

                if let Err(e) = handle_control_connection(stream, cm, pm, verifier).await {
                    tracing::error!(error = %e, "control connection error");
                }
            });
        }
    }
}

async fn handle_control_connection(
    stream: tokio::net::TcpStream,
    _cm: Arc<ControlManager>,
    _pm: Arc<PortManager>,
    _verifier: Arc<dyn auth::Verifier + Send + Sync>,
) -> anyhow::Result<()> {
    let (reader, writer) = tokio::io::split(stream);
    let mut reader = tokio::io::BufReader::new(reader);
    let mut writer = tokio::io::BufWriter::new(writer);

    let (msg_type, payload) = msg::read_raw(&mut reader).await?;

    match msg_type {
        msg::TYPE_LOGIN => {
            let login: msg::Login = serde_json::from_slice(&payload)?;
            tracing::info!(
                version = ?login.version,
                user = ?login.user,
                "login received"
            );
            let resp = msg::LoginResp {
                version: Some("0.1.0".into()),
                run_id: Some(uuid::Uuid::new_v4().to_string()),
                error: None,
            };
            msg::write_msg(&mut writer, msg::TYPE_LOGIN_RESP, &resp).await?;
        }
        msg::TYPE_PING => {
            let _ping: msg::Ping = serde_json::from_slice(&payload)?;
            let pong = msg::Pong { error: None };
            msg::write_msg(&mut writer, msg::TYPE_PONG, &pong).await?;
        }
        _ => {
            tracing::warn!(msg_type, "unexpected message type");
        }
    }

    Ok(())
}
