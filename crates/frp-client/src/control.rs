use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use frp_common::auth;
use frp_common::config::client::ClientCommonConfig;
use frp_common::config::common::AuthMethod;
use frp_common::msg;

pub struct Control {
    pub run_id: String,
    config: ClientCommonConfig,
    setter: Arc<dyn auth::Setter + Send + Sync>,
    work_conn_tx: mpsc::UnboundedSender<()>,
    work_conn_rx: mpsc::UnboundedReceiver<()>,
    heartbeat_interval: std::time::Duration,
}

impl Control {
    #[must_use]
    pub fn new(config: ClientCommonConfig) -> Self {
        let setter: Arc<dyn auth::Setter + Send + Sync> = match config.auth.method {
            AuthMethod::Token => Arc::new(auth::TokenAuth::new(
                config.auth.additional_scopes.clone(),
                config.auth.token.clone(),
            )),
            AuthMethod::Oidc => Arc::new(auth::TokenAuth::new(vec![], String::new())),
        };

        let (tx, rx) = mpsc::unbounded_channel();
        
        // Default heartbeat interval: 30 seconds
        let heartbeat_interval = if config.transport.heartbeat_interval > 0 {
            std::time::Duration::from_secs(config.transport.heartbeat_interval.unsigned_abs())
        } else {
            std::time::Duration::from_secs(30)
        };

        Self {
            run_id: String::new(),
            config,
            setter,
            work_conn_tx: tx,
            work_conn_rx: rx,
            heartbeat_interval,
        }
    }

    /// Login to frps server.
    ///
    /// # Errors
    /// Returns error if connection or login fails.
    pub async fn login(&mut self) -> anyhow::Result<()> {
        let addr = format!("{}:{}", self.config.server_addr, self.config.server_port);
        let stream = TcpStream::connect(&addr).await?;

        let (reader, writer) = tokio::io::split(stream);
        let mut reader = tokio::io::BufReader::new(reader);
        let mut writer = tokio::io::BufWriter::new(writer);

        let mut login = msg::Login {
            version: Some("0.1.0".into()),
            hostname: Some(gethostname::gethostname().to_string_lossy().into()),
            os: Some(std::env::consts::OS.into()),
            arch: Some(std::env::consts::ARCH.into()),
            user: Some(self.config.user.clone()),
            timestamp: Some(chrono::Utc::now().timestamp()),
            pool_count: Some(self.config.transport.pool_count),
            privilege_key: None,
            run_id: None,
            client_id: Some(self.config.client_id.clone()),
            metas: Some(self.config.metadatas.clone()),
            client_spec: None,
        };

        self.setter.set_login(&mut login).map_err(|e| anyhow::anyhow!(e))?;

        msg::write_msg(&mut writer, msg::TYPE_LOGIN, &login).await?;

        let (msg_type, payload) = msg::read_raw(&mut reader).await?;
        if msg_type != msg::TYPE_LOGIN_RESP {
            anyhow::bail!("expected LoginResp, got type {msg_type:#x}");
        }

        let resp: msg::LoginResp = serde_json::from_slice(&payload)?;
        if let Some(err) = resp.error {
            anyhow::bail!("login failed: {err}");
        }

        self.run_id = resp.run_id.unwrap_or_default();
        tracing::info!(run_id = %self.run_id, "login successful");

        Ok(())
    }

    /// Run the control loop with heartbeat and message handling.
    ///
    /// # Errors
    /// Returns error if connection fails or critical error occurs.
    pub async fn run(
        &mut self,
        reader: &mut (impl tokio::io::AsyncRead + Unpin),
        writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    ) -> anyhow::Result<()> {
        let mut heartbeat_interval = tokio::time::interval(self.heartbeat_interval);
        
        loop {
            tokio::select! {
                // Handle incoming messages
                result = msg::read_raw(reader) => {
                    match result {
                        Ok((msg_type, payload)) => {
                            if let Err(e) = self.handle_message(msg_type, &payload, writer) {
                                tracing::error!(error = %e, "message handling error");
                                return Err(e);
                            }
                        }
                        Err(e) => {
                            if let Some(io_err) = e.downcast_ref::<std::io::Error>() {
                                if io_err.kind() == std::io::ErrorKind::UnexpectedEof {
                                    tracing::info!("connection closed by server");
                                    return Ok(());
                                }
                            }
                            return Err(e);
                        }
                    }
                }
                // Send heartbeat
                _ = heartbeat_interval.tick() => {
                    if let Err(e) = self.send_ping(writer).await {
                        tracing::error!(error = %e, "heartbeat failed");
                        return Err(e);
                    }
                }
                // Handle work connection requests
                Some(()) = self.work_conn_rx.recv() => {
                    if let Err(e) = self.handle_work_conn_request(writer).await {
                        tracing::error!(error = %e, "work conn request failed");
                    }
                }
            }
        }
    }

    /// Handle incoming message from server.
    fn handle_message(
        &self,
        msg_type: u8,
        payload: &[u8],
        _writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    ) -> anyhow::Result<()> {
        match msg_type {
            msg::TYPE_PONG => {
                tracing::debug!("pong received");
            }
            msg::TYPE_NEW_PROXY_RESP => {
                let resp: msg::NewProxyResp = serde_json::from_slice(payload)?;
                if let Some(err) = resp.error {
                    tracing::warn!(
                        proxy = ?resp.proxy_name,
                        error = %err,
                        "proxy registration failed"
                    );
                } else {
                    tracing::info!(
                        proxy = ?resp.proxy_name,
                        remote = ?resp.remote_addr,
                        "proxy registered"
                    );
                }
            }
            msg::TYPE_REQ_WORK_CONN => {
                tracing::debug!("work connection requested");
                self.request_work_conn().map_err(|e| anyhow::anyhow!(e))?;
            }
            msg::TYPE_CLOSE_PROXY => {
                let close: msg::CloseProxy = serde_json::from_slice(payload)?;
                tracing::info!(proxy = ?close.proxy_name, "proxy closed by server");
            }
            _ => {
                tracing::warn!(msg_type, "unexpected message type");
            }
        }
        Ok(())
    }

    /// Handle work connection request - establish new connection to server.
    async fn handle_work_conn_request(
        &self,
        _writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    ) -> anyhow::Result<()> {
        tracing::info!("establishing work connection");

        let addr = format!("{}:{}", self.config.server_addr, self.config.server_port);
        let stream = TcpStream::connect(&addr).await?;

        let (mut work_reader, mut work_writer) = tokio::io::split(stream);

        // Send NewWorkConn message
        let mut new_work_conn = msg::NewWorkConn {
            run_id: Some(self.run_id.clone()),
            privilege_key: None,
            timestamp: Some(chrono::Utc::now().timestamp()),
        };

        self.setter
            .set_new_work_conn(&mut new_work_conn)
            .map_err(|e| anyhow::anyhow!(e))?;

        msg::write_msg(&mut work_writer, msg::TYPE_NEW_WORK_CONN, &new_work_conn).await?;

        // Read StartWorkConn response
        let (msg_type, payload) = msg::read_raw(&mut work_reader).await?;
        if msg_type != msg::TYPE_START_WORK_CONN {
            anyhow::bail!("expected StartWorkConn, got type {msg_type:#x}");
        }

        let start_work_conn: msg::StartWorkConn = serde_json::from_slice(&payload)?;
        if let Some(err) = start_work_conn.error {
            anyhow::bail!("work connection rejected: {err}");
        }

        tracing::info!(
            proxy = ?start_work_conn.proxy_name,
            "work connection established"
        );

        // TODO: Handle work connection - connect to local service and join
        // This will be implemented when proxy handling is complete

        Ok(())
    }

    /// Send `NewProxy` to server.
    ///
    /// # Errors
    /// Returns error if send fails.
    pub async fn new_proxy(
        &self,
        writer: &mut (impl tokio::io::AsyncWrite + Unpin),
        proxy: &frp_common::config::proxy::ProxyConfig,
    ) -> anyhow::Result<()> {
        let new_proxy = msg::NewProxy {
            proxy_name: Some(proxy.name.clone()),
            proxy_type: Some(proxy.r#type.clone()),
            use_encryption: Some(proxy.transport.use_encryption),
            use_compression: Some(proxy.transport.use_compression),
            remote_port: Some(proxy.remote_port),
            custom_domains: Some(proxy.domain.custom_domains.clone()),
            subdomain: Some(proxy.domain.subdomain.clone()),
            ..Default::default()
        };

        msg::write_msg(writer, msg::TYPE_NEW_PROXY, &new_proxy).await?;
        Ok(())
    }

    /// Send Ping heartbeat.
    ///
    /// # Errors
    /// Returns error if send fails.
    pub async fn send_ping(
        &self,
        writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    ) -> anyhow::Result<()> {
        let mut ping = msg::Ping {
            timestamp: Some(chrono::Utc::now().timestamp()),
            privilege_key: None,
        };

        self.setter.set_ping(&mut ping).map_err(|e| anyhow::anyhow!(e))?;
        msg::write_msg(writer, msg::TYPE_PING, &ping).await?;
        tracing::debug!("ping sent");
        Ok(())
    }

    /// Request a work connection from the pool.
    ///
    /// # Errors
    /// Returns error if channel is closed.
    pub fn request_work_conn(&self) -> Result<(), String> {
        self.work_conn_tx.send(()).map_err(|e| e.to_string())
    }

    /// Receive work connection request (for internal use).
    pub async fn recv_work_conn_request(&mut self) -> Option<()> {
        self.work_conn_rx.recv().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use frp_common::config::client::ClientCommonConfig;

    #[test]
    fn test_control_new() {
        let config = ClientCommonConfig::default();
        let control = Control::new(config);

        assert!(control.run_id.is_empty());
    }

    #[tokio::test]
    async fn test_control_send_ping() {
        let config = ClientCommonConfig {
            auth: frp_common::config::client::AuthClientConfig {
                method: frp_common::config::common::AuthMethod::Token,
                token: "test-token".into(),
                ..Default::default()
            },
            ..Default::default()
        };
        let control = Control::new(config);

        let mut writer = Vec::new();
        control.send_ping(&mut writer).await.unwrap();

        // Verify ping was written
        assert!(!writer.is_empty());

        // Parse the response
        let (msg_type, _) = msg::read_raw(&mut std::io::Cursor::new(&writer)).await.unwrap();
        assert_eq!(msg_type, msg::TYPE_PING);
    }

    #[tokio::test]
    async fn test_control_new_proxy() {
        let config = ClientCommonConfig::default();
        let control = Control::new(config);

        let proxy = frp_common::config::proxy::ProxyConfig {
            name: "test-proxy".into(),
            r#type: "tcp".into(),
            remote_port: 8080,
            ..Default::default()
        };

        let mut writer = Vec::new();
        control.new_proxy(&mut writer, &proxy).await.unwrap();

        // Verify new_proxy was written
        assert!(!writer.is_empty());

        // Parse the response
        let (msg_type, _) = msg::read_raw(&mut std::io::Cursor::new(&writer)).await.unwrap();
        assert_eq!(msg_type, msg::TYPE_NEW_PROXY);
    }

    #[test]
    fn test_control_request_work_conn() {
        let config = ClientCommonConfig::default();
        let control = Control::new(config);

        assert!(control.request_work_conn().is_ok());
    }

    #[tokio::test]
    async fn test_control_recv_work_conn_request() {
        let config = ClientCommonConfig::default();
        let mut control = Control::new(config);

        // Send a work conn request
        control.request_work_conn().unwrap();

        // Receive it
        let result = control.recv_work_conn_request().await;
        assert!(result.is_some());
    }

    #[tokio::test]
    async fn test_control_handle_message_pong() {
        let config = ClientCommonConfig::default();
        let control = Control::new(config);

        let pong = msg::Pong { error: None };
        let payload = serde_json::to_vec(&pong).unwrap();

        let mut writer = Vec::new();
        control
            .handle_message(msg::TYPE_PONG, &payload, &mut writer)
            .unwrap();
    }

    #[tokio::test]
    async fn test_control_handle_message_new_proxy_resp() {
        let config = ClientCommonConfig::default();
        let control = Control::new(config);

        let resp = msg::NewProxyResp {
            proxy_name: Some("test-proxy".into()),
            remote_addr: Some("0.0.0.0:8080".into()),
            error: None,
        };
        let payload = serde_json::to_vec(&resp).unwrap();

        let mut writer = Vec::new();
        control
            .handle_message(msg::TYPE_NEW_PROXY_RESP, &payload, &mut writer)
            .unwrap();
    }

    #[tokio::test]
    async fn test_control_handle_message_new_proxy_resp_with_error() {
        let config = ClientCommonConfig::default();
        let control = Control::new(config);

        let resp = msg::NewProxyResp {
            proxy_name: Some("test-proxy".into()),
            remote_addr: None,
            error: Some("port unavailable".into()),
        };
        let payload = serde_json::to_vec(&resp).unwrap();

        let mut writer = Vec::new();
        control
            .handle_message(msg::TYPE_NEW_PROXY_RESP, &payload, &mut writer)
            .unwrap();
    }

    #[tokio::test]
    async fn test_control_handle_message_close_proxy() {
        let config = ClientCommonConfig::default();
        let control = Control::new(config);

        let close = msg::CloseProxy {
            proxy_name: Some("test-proxy".into()),
        };
        let payload = serde_json::to_vec(&close).unwrap();

        let mut writer = Vec::new();
        control
            .handle_message(msg::TYPE_CLOSE_PROXY, &payload, &mut writer)
            .unwrap();
    }

    #[tokio::test]
    async fn test_control_heartbeat_interval() {
        let config = ClientCommonConfig {
            transport: frp_common::config::client::ClientTransportConfig {
                heartbeat_interval: 10,
                ..Default::default()
            },
            ..Default::default()
        };
        let control = Control::new(config);

        assert_eq!(control.heartbeat_interval, std::time::Duration::from_secs(10));
    }

    #[tokio::test]
    async fn test_control_heartbeat_interval_default() {
        let config = ClientCommonConfig::default();
        let control = Control::new(config);

        assert_eq!(control.heartbeat_interval, std::time::Duration::from_secs(30));
    }
}
