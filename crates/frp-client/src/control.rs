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

        Self {
            run_id: String::new(),
            config,
            setter,
            work_conn_tx: tx,
            work_conn_rx: rx,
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
        Ok(())
    }

    /// # Errors
    /// Returns error if channel is closed.
    pub fn request_work_conn(&self) -> Result<(), String> {
        self.work_conn_tx.send(()).map_err(|e| e.to_string())
    }

    pub async fn recv_work_conn_request(&mut self) -> Option<()> {
        self.work_conn_rx.recv().await
    }
}
