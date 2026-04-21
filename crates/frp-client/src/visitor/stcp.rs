use tokio::net::TcpListener;
use tokio::net::TcpStream;

use frp_common::config::visitor::VisitorConfig;
use frp_common::msg::{self, NewVisitorConn, NewVisitorConnResp};

pub struct StcpVisitor {
    config: VisitorConfig,
    server_addr: String,
    server_port: u16,
    secret_key: String,
    pub(crate) run_id: Option<String>,
    closed: tokio::sync::broadcast::Sender<()>,
}

impl StcpVisitor {
    #[must_use]
    pub fn new(
        config: VisitorConfig,
        server_addr: String,
        server_port: u16,
        secret_key: String,
    ) -> Self {
        let (closed, _) = tokio::sync::broadcast::channel(1);
        Self {
            config,
            server_addr,
            server_port,
            secret_key,
            run_id: None,
            closed,
        }
    }

    pub fn set_run_id(&mut self, run_id: String) {
        self.run_id = Some(run_id);
    }

    #[must_use]
    pub fn name(&self) -> &str {
        &self.config.name
    }

    #[must_use]
    pub fn bind_addr(&self) -> &str {
        &self.config.bind_addr
    }

    #[must_use]
    pub fn bind_port(&self) -> i32 {
        self.config.bind_port
    }

    #[must_use]
    pub fn server_name(&self) -> &str {
        &self.config.server_name
    }

    pub async fn run_inner(&mut self) -> anyhow::Result<()> {
        let bind_addr = format!("{0}:{1}", self.bind_addr(), self.bind_port());
        let listener = TcpListener::bind(&bind_addr).await.map_err(|e| {
            tracing::error!(bind = %bind_addr, error = %e, "failed to bind TCP listener");
            anyhow::anyhow!("failed to bind {bind_addr}: {e}")
        })?;

        tracing::info!(
            name = %self.name(),
            bind = %bind_addr,
            server_name = %self.server_name(),
            "STCP visitor listening"
        );

        let mut closed = self.closed.subscribe();

        loop {
            tokio::select! {
                result = listener.accept() => {
                    match result {
                        Ok((local_conn, local_addr)) => {
                            tracing::debug!(local = %local_addr, "incoming local connection");
                            let server_addr = self.server_addr.clone();
                            let server_port = self.server_port;
                            let secret_key = self.secret_key.clone();
                            let server_name = self.config.server_name.clone();
                            let run_id = self.run_id.clone();
                            let name = self.name().to_string();

                            tokio::spawn(async move {
                                if let Err(e) = handle_stcp_connection(
                                    local_conn,
                                    server_addr,
                                    server_port,
                                    secret_key,
                                    server_name,
                                    run_id,
                                ).await {
                                    tracing::error!(visitor = %name, error = %e, "STCP connection handling failed");
                                }
                            });
                        }
                        Err(e) => {
                            tracing::error!(error = %e, "TCP listener accept error");
                        }
                    }
                }
                _ = closed.recv() => {
                    tracing::info!(name = %self.name(), "STCP visitor closing");
                    break;
                }
            }
        }

        Ok(())
    }

    pub fn close(&mut self) {
        let _ = self.closed.send(());
        tracing::info!(name = %self.name(), "STCP visitor closed");
    }
}

async fn handle_stcp_connection(
    local_conn: TcpStream,
    server_addr: String,
    server_port: u16,
    secret_key: String,
    server_name: String,
    run_id: Option<String>,
) -> anyhow::Result<()> {
    let server_addr_full = format!("{server_addr}:{server_port}");

    tracing::debug!(
        server = %server_addr_full,
        proxy = %server_name,
        "dialing frps for visitor connection"
    );

    let server_conn = TcpStream::connect(&server_addr_full).await.map_err(|e| {
        tracing::error!(server = %server_addr_full, error = %e, "failed to connect to frps");
        anyhow::anyhow!("failed to connect to frps {server_addr_full}: {e}")
    })?;

    let (mut server_reader, mut server_writer) = tokio::io::split(server_conn);

    let timestamp = chrono::Utc::now().timestamp();
    let sign_key = frp_common::auth::get_auth_key(&secret_key, timestamp);
    let visitor_conn = NewVisitorConn {
        run_id: run_id.clone(),
        proxy_name: Some(server_name.clone()),
        sign_key: Some(sign_key),
        timestamp: Some(timestamp),
        use_encryption: Some(false),
        use_compression: Some(false),
    };
    tracing::info!(payload = %serde_json::to_string(&visitor_conn).unwrap_or_default(), "sending NewVisitorConn");
    msg::write_msg(&mut server_writer, msg::TYPE_NEW_VISITOR_CONN, &visitor_conn).await?;

    let (msg_type, payload) = msg::read_raw(&mut server_reader).await?;
    if msg_type != msg::TYPE_NEW_VISITOR_CONN_RESP {
        anyhow::bail!("expected NewVisitorConnResp, got type {msg_type:#x}");
    }

    let resp: NewVisitorConnResp = serde_json::from_slice(&payload)?;
    if let Some(err) = resp.error {
        anyhow::bail!("visitor connection rejected: {err}");
    }

    tracing::info!(proxy = %server_name, "visitor connection established, joining connections");

    let (mut local_read, mut local_write) = tokio::io::split(local_conn);

    let local_to_server = tokio::io::copy(&mut local_read, &mut server_writer);
    let server_to_local = tokio::io::copy(&mut server_reader, &mut local_write);

    let (local_result, server_result) = tokio::join!(local_to_server, server_to_local);

    match (local_result, server_result) {
        (Ok(_), Ok(_)) => {}
        (Err(e), _) | (_, Err(e)) => {
            if e.kind() != std::io::ErrorKind::UnexpectedEof {
                tracing::warn!(proxy = %server_name, error = %e, "join error");
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_stcp_visitor_new() {
        let config = VisitorConfig {
            name: "test_stcp_visitor".into(),
            r#type: "stcp".into(),
            server_name: "test_server".into(),
            bind_addr: "127.0.0.1".into(),
            bind_port: 6000,
            secret_key: "secret123".into(),
            ..Default::default()
        };

        let visitor = StcpVisitor::new(
            config.clone(),
            "127.0.0.1".to_string(),
            7000,
            "secret123".to_string(),
        );

        assert_eq!(visitor.name(), "test_stcp_visitor");
        assert_eq!(visitor.bind_addr(), "127.0.0.1");
        assert_eq!(visitor.bind_port(), 6000);
        assert_eq!(visitor.server_name(), "test_server");
    }

    #[test]
    fn test_stcp_visitor_set_run_id() {
        let config = VisitorConfig::default();
        let mut visitor = StcpVisitor::new(
            config,
            "127.0.0.1".to_string(),
            7000,
            "secret".to_string(),
        );

        visitor.set_run_id("test_run_id".to_string());
    }
}
