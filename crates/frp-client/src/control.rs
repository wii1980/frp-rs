use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::sync::RwLock;
use frp_common::auth;
use frp_common::config::client::ClientCommonConfig;
use frp_common::config::common::AuthMethod;
use frp_common::msg;
use crate::proxy_manager::ProxyManager;
use crate::proxy_wrapper::ProxyWrapper;

pub struct Control {
    pub run_id: String,
    config: ClientCommonConfig,
    setter: Arc<dyn auth::Setter + Send + Sync>,
    proxy_manager: Arc<RwLock<ProxyManager>>,
    heartbeat_interval: std::time::Duration,
}

impl Control {
    #[must_use]
    pub fn new(config: ClientCommonConfig, proxy_manager: Arc<RwLock<ProxyManager>>) -> Self {
        let setter: Arc<dyn auth::Setter + Send + Sync> = match config.auth.method {
            AuthMethod::Token => Arc::new(auth::TokenAuth::new(
                config.auth.additional_scopes.clone(),
                config.auth.token.clone(),
            )),
            AuthMethod::Oidc => Arc::new(auth::TokenAuth::new(vec![], String::new())),
        };
        
        let heartbeat_interval = if config.transport.heartbeat_interval > 0 {
            std::time::Duration::from_secs(config.transport.heartbeat_interval.unsigned_abs())
        } else {
            std::time::Duration::from_secs(30)
        };

        Self {
            run_id: String::new(),
            config,
            setter,
            proxy_manager,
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
                result = msg::read_raw(reader) => {
                    match result {
                        Ok((msg_type, payload)) => {
                            if let Err(e) = self.handle_message(msg_type, &payload, writer).await {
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
                _ = heartbeat_interval.tick() => {
                    if let Err(e) = self.send_ping(writer).await {
                        tracing::error!(error = %e, "heartbeat failed");
                        return Err(e);
                    }
                }
            }
        }
    }

    async fn handle_message(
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
                self.initiate_work_conn().await?;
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

    async fn initiate_work_conn(&self) -> anyhow::Result<()> {
        tracing::info!("initiating work connection");

        let addr = format!("{}:{}", self.config.server_addr, self.config.server_port);
        let stream = TcpStream::connect(&addr).await?;

        let (mut reader, mut writer) = tokio::io::split(stream);

        let mut new_work_conn = msg::NewWorkConn {
            run_id: Some(self.run_id.clone()),
            privilege_key: None,
            timestamp: Some(chrono::Utc::now().timestamp()),
        };

        self.setter
            .set_new_work_conn(&mut new_work_conn)
            .map_err(|e| anyhow::anyhow!(e))?;

        msg::write_msg(&mut writer, msg::TYPE_NEW_WORK_CONN, &new_work_conn).await?;

        let (msg_type, payload) = msg::read_raw(&mut reader).await?;
        if msg_type != msg::TYPE_START_WORK_CONN {
            anyhow::bail!("expected StartWorkConn, got type {msg_type:#x}");
        }

        let start_work_conn: msg::StartWorkConn = serde_json::from_slice(&payload)?;
        if let Some(err) = start_work_conn.error {
            anyhow::bail!("work connection rejected: {err}");
        }

        let proxy_name = start_work_conn.proxy_name.clone()
            .ok_or_else(|| anyhow::anyhow!("missing proxy name in StartWorkConn"))?;

        tracing::info!(proxy = %proxy_name, "work connection established");

        let proxy_manager = self.proxy_manager.read().await;
        let proxy_config = proxy_manager.get(&proxy_name)
            .ok_or_else(|| anyhow::anyhow!("proxy not found: {proxy_name}"))?
            .clone();
        drop(proxy_manager);

        let wrapper = ProxyWrapper::new(proxy_config);
        let local_addr = wrapper.local_addr();

        tracing::info!(proxy = %proxy_name, local = %local_addr, "connecting to local service");

        let local_conn = TcpStream::connect(&local_addr).await.map_err(|e| {
            tracing::error!(proxy = %proxy_name, target = %local_addr, error = %e, "local connect failed");
            anyhow::anyhow!("failed to connect to local service {local_addr}: {e}")
        })?;

        tracing::info!(proxy = %proxy_name, local = %local_addr, "local connection established, starting join");

        wrapper.connection_opened();

        let result = crate::proxy_wrapper::join_split(reader, writer, local_conn).await;

        wrapper.connection_closed();

        match result {
            Ok(()) => {
                tracing::info!(proxy = %proxy_name, "connection closed normally");
            }
            Err(e) => {
                tracing::error!(proxy = %proxy_name, error = %e, "join error");
                return Err(e);
            }
        }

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
}

#[cfg(test)]
mod tests {
    use super::*;
    use frp_common::config::client::ClientCommonConfig;
    use tokio::sync::RwLock;

    fn test_control_with_proxy_manager() -> Control {
        let config = ClientCommonConfig::default();
        let proxy_manager = Arc::new(RwLock::new(ProxyManager::new()));
        Control::new(config, proxy_manager)
    }

    #[test]
    fn test_control_new() {
        let control = test_control_with_proxy_manager();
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
        let proxy_manager = Arc::new(RwLock::new(ProxyManager::new()));
        let control = Control::new(config, proxy_manager);

        let mut writer = Vec::new();
        control.send_ping(&mut writer).await.unwrap();

        assert!(!writer.is_empty());

        let (msg_type, _) = msg::read_raw(&mut std::io::Cursor::new(&writer)).await.unwrap();
        assert_eq!(msg_type, msg::TYPE_PING);
    }

    #[tokio::test]
    async fn test_control_new_proxy() {
        let proxy_manager = Arc::new(RwLock::new(ProxyManager::new()));
        let config = ClientCommonConfig::default();
        let control = Control::new(config, proxy_manager);

        let proxy = frp_common::config::proxy::ProxyConfig {
            name: "test-proxy".into(),
            r#type: "tcp".into(),
            remote_port: 8080,
            ..Default::default()
        };

        let mut writer = Vec::new();
        control.new_proxy(&mut writer, &proxy).await.unwrap();

        assert!(!writer.is_empty());

        let (msg_type, _) = msg::read_raw(&mut std::io::Cursor::new(&writer)).await.unwrap();
        assert_eq!(msg_type, msg::TYPE_NEW_PROXY);
    }

    #[tokio::test]
    async fn test_control_handle_message_pong() {
        let control = test_control_with_proxy_manager();

        let pong = msg::Pong { error: None };
        let payload = serde_json::to_vec(&pong).unwrap();

        let mut writer = Vec::new();
        control
            .handle_message(msg::TYPE_PONG, &payload, &mut writer)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_control_handle_message_new_proxy_resp() {
        let control = test_control_with_proxy_manager();

        let resp = msg::NewProxyResp {
            proxy_name: Some("test-proxy".into()),
            remote_addr: Some("0.0.0.0:8080".into()),
            error: None,
        };
        let payload = serde_json::to_vec(&resp).unwrap();

        let mut writer = Vec::new();
        control
            .handle_message(msg::TYPE_NEW_PROXY_RESP, &payload, &mut writer)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_control_handle_message_new_proxy_resp_with_error() {
        let control = test_control_with_proxy_manager();

        let resp = msg::NewProxyResp {
            proxy_name: Some("test-proxy".into()),
            remote_addr: None,
            error: Some("port unavailable".into()),
        };
        let payload = serde_json::to_vec(&resp).unwrap();

        let mut writer = Vec::new();
        control
            .handle_message(msg::TYPE_NEW_PROXY_RESP, &payload, &mut writer)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_control_handle_message_close_proxy() {
        let control = test_control_with_proxy_manager();

        let close = msg::CloseProxy {
            proxy_name: Some("test-proxy".into()),
        };
        let payload = serde_json::to_vec(&close).unwrap();

        let mut writer = Vec::new();
        control
            .handle_message(msg::TYPE_CLOSE_PROXY, &payload, &mut writer)
            .await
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
        let proxy_manager = Arc::new(RwLock::new(ProxyManager::new()));
        let control = Control::new(config, proxy_manager);

        assert_eq!(control.heartbeat_interval, std::time::Duration::from_secs(10));
    }

    #[tokio::test]
    async fn test_control_heartbeat_interval_default() {
        let config = ClientCommonConfig::default();
        let proxy_manager = Arc::new(RwLock::new(ProxyManager::new()));
        let control = Control::new(config, proxy_manager);

        assert_eq!(control.heartbeat_interval, std::time::Duration::from_secs(30));
    }
}
