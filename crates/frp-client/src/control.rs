use std::sync::Arc;
use tokio::net::TcpStream;
use tokio::sync::RwLock;
use frp_common::auth;
use frp_common::config::client::ClientCommonConfig;
use frp_common::config::common::AuthMethod;
use frp_common::msg;
use frp_common::transport::Connector;
use frp_common::transport::connector::AsyncStream;
use frp_common::transport::{GoCompatCryptoReader, GoCompatCryptoWriter};
use crate::event::{Event, EventSender};
use crate::proxy_manager::ProxyManager;
use crate::proxy_wrapper::ProxyWrapper;

pub struct Control {
    pub run_id: String,
    config: ClientCommonConfig,
    setter: Arc<dyn auth::Setter + Send + Sync>,
    proxy_manager: Arc<RwLock<ProxyManager>>,
    heartbeat_interval: std::time::Duration,
    event_sender: Option<EventSender>,
    connector: Connector,
}

impl Control {
    #[must_use]
    pub fn new(
        config: ClientCommonConfig,
        proxy_manager: Arc<RwLock<ProxyManager>>,
        connector: Connector,
    ) -> Self {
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
            event_sender: None,
            connector,
        }
    }

    pub fn set_event_sender(&mut self, sender: EventSender) {
        self.event_sender = Some(sender);
    }

    /// Connect to the frp server using the configured transport protocol.
    async fn connect_to_server(&self) -> anyhow::Result<Box<dyn AsyncStream>> {
        let addr = format!("{}:{}", self.config.server_addr, self.config.server_port);
        self.connector.connect(&addr).await
    }

    fn emit_event(&self, event: Event) {
        if let Some(ref sender) = self.event_sender {
            let _ = sender.send(event);
        }
    }

    /// Login to frps server.
    ///
    /// # Errors
    /// Returns error if connection or login fails.
    pub async fn login(&mut self) -> anyhow::Result<()> {
        let stream = self.connect_to_server().await?;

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

    const MAX_RECONNECT_DELAY: u64 = 30;

    /// Run the control loop with heartbeat, message handling, and auto-reconnection.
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
                            if let Err(e) = self.handle_message(msg_type, &payload, writer) {
                                tracing::error!(error = %e, "message handling error");
                                return Err(e);
                            }
                        }
                        Err(e) => {
                            if let Some(io_err) = e.downcast_ref::<std::io::Error>() {
                                if io_err.kind() == std::io::ErrorKind::UnexpectedEof {
                                    tracing::info!("connection closed by server");
                                    self.emit_event(Event::connection_lost());
                                    return Ok(());
                                }
                            }
                            self.emit_event(Event::connection_lost());
                            return Err(e);
                        }
                    }
                }
                _ = heartbeat_interval.tick() => {
                    if let Err(e) = self.send_ping(writer).await {
                        tracing::error!(error = %e, "heartbeat failed");
                        self.emit_event(Event::connection_lost());
                        return Err(e);
                    }
                }
            }
        }
    }

    /// Run with auto-reconnection. This method handles connection loss and retries.
    ///
    /// # Errors
    /// Returns error if connection fails after all retry attempts.
    pub async fn run_with_reconnect(
        &mut self,
    ) -> anyhow::Result<()> {
        let mut reconnect_delay: u64 = 1;

        loop {
            tracing::info!(
                server = %self.config.server_addr,
                port = self.config.server_port,
                "connecting to server"
            );

            match self.login_and_run().await {
                Ok(()) => {
                    tracing::info!("control loop ended normally");
                    return Ok(());
                }
                Err(e) => {
                    tracing::warn!(error = %e, "connection error, will retry");

                    if reconnect_delay > 1 {
                        self.emit_event(Event::connection_lost());
                    }

                    if reconnect_delay >= Self::MAX_RECONNECT_DELAY {
                        tracing::warn!(
                            delay = reconnect_delay,
                            "max reconnect delay reached, stopping"
                        );
                        return Err(e);
                    }

                    tracing::info!(delay = reconnect_delay, "retrying connection");
                    tokio::time::sleep(std::time::Duration::from_secs(reconnect_delay)).await;

                    reconnect_delay = (reconnect_delay * 2).min(Self::MAX_RECONNECT_DELAY);
                }
            }
        }
    }

    async fn login_and_run(&mut self) -> anyhow::Result<()> {
        let stream = self.connect_to_server().await?;
        // Use raw split halves during login so no bytes are buffered past the
        // LoginResp; after login we wrap the streams with Go-compatible crypto.
        let (mut reader, mut writer) = tokio::io::split(stream);

        self.login_with_writer(&mut writer, &mut reader).await?;
        self.emit_event(Event::connection_restored());

        // Go frps switches the control connection to AES-128-CFB right after
        // sending LoginResp (for non-ssh-tunnel clients, which is our case).
        // Mirror that behavior here so subsequent messages are encrypted.
        let token = self.config.auth.token.clone();
        let mut reader = GoCompatCryptoReader::new(reader, &token);
        // Wrap writer in BufWriter to coalesce small writes (type + length + payload)
        // into a single TCP segment. Without this, each message sends 3+ TCP
        // writes, becoming a serial bottleneck under high concurrency.
        let writer = GoCompatCryptoWriter::new(writer, &token);
        let mut writer = tokio::io::BufWriter::with_capacity(4096, writer);

        let proxy_manager = self.proxy_manager.read().await;
        for proxy in proxy_manager.list() {
            self.new_proxy(&mut writer, proxy).await?;
        }
        drop(proxy_manager);

        // Prefetch work connections: request pool_count connections to avoid latency
        // on first user connection. This mirrors server's prefetch_pool() behavior.
        let pool_count = self.config.transport.pool_count;
        if pool_count > 0 {
            for _ in 0..pool_count {
                let req = msg::ReqWorkConn {};
                msg::write_msg(&mut writer, msg::TYPE_REQ_WORK_CONN, &req).await?;
            }
            tracing::debug!(count = pool_count, "prefetched work connections");
        }

        self.run(&mut reader, &mut writer).await
    }

    /// Login using existing writer (single connection for Login + `NewProxy`)
    async fn login_with_writer(
        &mut self,
        writer: &mut (impl tokio::io::AsyncWrite + Unpin),
        reader: &mut (impl tokio::io::AsyncRead + Unpin),
    ) -> anyhow::Result<()> {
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

        msg::write_msg(writer, msg::TYPE_LOGIN, &login).await?;

        let (msg_type, payload) = msg::read_raw(reader).await?;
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
                    if let Some(name) = resp.proxy_name {
                        self.emit_event(Event::proxy_failed(name, err));
                    }
                } else {
                    tracing::info!(
                        proxy = ?resp.proxy_name,
                        remote = ?resp.remote_addr,
                        "proxy registered"
                    );
                    if let Some(name) = resp.proxy_name.clone() {
                        self.emit_event(Event::proxy_started(name));
                    }
                }
            }
            msg::TYPE_REQ_WORK_CONN => {
                tracing::debug!("work connection requested");
                let connector = self.connector.clone();
                let server_addr = format!("{}:{}", self.config.server_addr, self.config.server_port);
                let run_id = self.run_id.clone();
                let setter = self.setter.clone();
                let proxy_manager = self.proxy_manager.clone();
                let auth_token = self.config.auth.token.clone();
                tokio::spawn(async move {
                    if let Err(e) = run_initiate_work_conn(
                        &connector, &server_addr, &run_id, &setter, &proxy_manager, &auth_token,
                    ).await {
                        tracing::warn!(error = %e, "work conn failed");
                    }
                });
            }
            msg::TYPE_CLOSE_PROXY => {
                let close: msg::CloseProxy = serde_json::from_slice(payload)?;
                tracing::info!(proxy = ?close.proxy_name, "proxy closed by server");
                if let Some(name) = close.proxy_name {
                    self.emit_event(Event::proxy_closed(name));
                }
            }
            _ => {
                tracing::warn!(msg_type, "unexpected message type");
            }
        }
        Ok(())
    }
}

async fn run_initiate_work_conn(
    connector: &Connector,
    server_addr: &str,
    run_id: &str,
    setter: &Arc<dyn auth::Setter + Send + Sync>,
    proxy_manager: &Arc<RwLock<ProxyManager>>,
    auth_token: &str,
) -> anyhow::Result<()> {
    tracing::info!("initiating work connection");

    let stream = connector.connect(server_addr).await?;

    // Go frp uses the work connection sequentially: write NewWorkConn then
    // read StartWorkConn on the same stream without split. We follow the
    // same pattern to avoid the Arc<Mutex<>> overhead of tokio::io::split
    // on TlsStream, which causes ~80ms read latency per work connection.
    let mut stream = stream;
    let mut new_work_conn = msg::NewWorkConn {
        run_id: Some(run_id.to_string()),
        privilege_key: None,
        timestamp: Some(chrono::Utc::now().timestamp()),
    };

    setter
        .set_new_work_conn(&mut new_work_conn)
        .map_err(|e| anyhow::anyhow!(e))?;

    msg::write_msg(&mut stream, msg::TYPE_NEW_WORK_CONN, &new_work_conn).await?;

    let (msg_type, payload) = msg::read_raw(&mut stream).await?;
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

    let pm = proxy_manager.read().await;
    let proxy_config = pm.get(&proxy_name)
        .ok_or_else(|| anyhow::anyhow!("proxy not found: {proxy_name}"))?
        .clone();
    drop(pm);

    let use_encryption = proxy_config.transport.use_encryption;
    let use_compression = proxy_config.transport.use_compression;
    let encryption_token = if use_encryption {
        Some(auth_token)
    } else {
        None
    };

    let wrapper = ProxyWrapper::new(proxy_config.clone());
    let proxy_type = proxy_config.r#type.clone();

    // Split the stream for bidirectional copy operation.
    let (reader, writer) = tokio::io::split(stream);

    if proxy_type == "udp" || proxy_type == "sudp" {
        let stream = reader.unsplit(writer);
        crate::proxy_wrapper::in_udp_work_conn(
            stream,
            start_work_conn,
            &wrapper,
        ).await?;
    } else {
        let local_addr = wrapper.local_addr();

        let local_conn = TcpStream::connect(&local_addr).await.map_err(|e| {
            tracing::error!(proxy = %proxy_name, target = %local_addr, error = %e, "local connect failed");
            anyhow::anyhow!("failed to connect to local service {local_addr}: {e}")
        })?;

        wrapper.connection_opened();

        let result = if use_encryption || use_compression {
            crate::proxy_wrapper::join_split_with_options(
                reader, writer, local_conn,
                use_encryption, use_compression,
                encryption_token,
            ).await
        } else {
            crate::proxy_wrapper::join_split(reader, writer, local_conn).await
        };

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
    }

    Ok(())
}

impl Control {
    /// Send `NewProxy` to server.
    ///
    /// # Errors
    /// Returns error if send fails.
    pub async fn new_proxy(
        &self,
        writer: &mut (impl tokio::io::AsyncWrite + Unpin),
        proxy: &frp_common::config::proxy::ProxyConfig,
    ) -> anyhow::Result<()> {
        let mut metas = std::collections::HashMap::new();
        metas.insert("local_ip".to_string(), proxy.local_ip.clone());
        metas.insert("local_port".to_string(), proxy.local_port.to_string());
        // Forward user-supplied metadata (e.g. ws_port) into the NewProxy
        // message so the server can read them during proxy registration.
        for (k, v) in &proxy.metadatas {
            metas.insert(k.clone(), v.clone());
        }

        let new_proxy = msg::NewProxy {
            proxy_name: Some(proxy.name.clone()),
            proxy_type: Some(proxy.r#type.clone()),
            use_encryption: Some(proxy.transport.use_encryption),
            use_compression: Some(proxy.transport.use_compression),
            remote_port: Some(proxy.remote_port),
            custom_domains: Some(proxy.domain.custom_domains.clone()),
            subdomain: Some(proxy.domain.subdomain.clone()),
            metas: Some(metas),
            multiplexer: if proxy.multiplexer.is_empty() { None } else { Some(proxy.multiplexer.clone()) },
            sk: if proxy.secret_key.is_empty() { None } else { Some(proxy.secret_key.clone()) },
            group: if proxy.load_balancer.group.is_empty() {
                None
            } else {
                Some(proxy.load_balancer.group.clone())
            },
            group_key: if proxy.load_balancer.group_key.is_empty() {
                None
            } else {
                Some(proxy.load_balancer.group_key.clone())
            },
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
    use frp_common::transport::ConnectorFactory;
    use tokio::sync::RwLock;

    fn test_control_with_proxy_manager() -> Control {
        let config = ClientCommonConfig::default();
        let proxy_manager = Arc::new(RwLock::new(ProxyManager::new()));
        let connector = ConnectorFactory::create("tcp").unwrap();
        Control::new(config, proxy_manager, connector)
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
        let connector = ConnectorFactory::create("tcp").unwrap();
        let control = Control::new(config, proxy_manager, connector);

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
        let connector = ConnectorFactory::create("tcp").unwrap();
        let control = Control::new(config, proxy_manager, connector);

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
        let connector = ConnectorFactory::create("tcp").unwrap();
        let control = Control::new(config, proxy_manager, connector);

        assert_eq!(control.heartbeat_interval, std::time::Duration::from_secs(10));
    }

    #[tokio::test]
    async fn test_control_heartbeat_interval_default() {
        let config = ClientCommonConfig::default();
        let proxy_manager = Arc::new(RwLock::new(ProxyManager::new()));
        let connector = ConnectorFactory::create("tcp").unwrap();
        let control = Control::new(config, proxy_manager, connector);

        assert_eq!(control.heartbeat_interval, std::time::Duration::from_secs(30));
    }

    #[test]
    fn test_control_max_reconnect_delay() {
        assert_eq!(Control::MAX_RECONNECT_DELAY, 30);
    }

    #[test]
    fn test_control_event_sender_default() {
        let config = ClientCommonConfig::default();
        let proxy_manager = Arc::new(RwLock::new(ProxyManager::new()));
        let connector = ConnectorFactory::create("tcp").unwrap();
        let control = Control::new(config, proxy_manager, connector);

        assert!(control.event_sender.is_none());
    }

    #[tokio::test]
    async fn test_control_set_event_sender() {
        let config = ClientCommonConfig::default();
        let proxy_manager = Arc::new(RwLock::new(ProxyManager::new()));
        let connector = ConnectorFactory::create("tcp").unwrap();
        let mut control = Control::new(config, proxy_manager, connector);

        let (sender, _receiver) = crate::event::channel();
        let sender: crate::event::EventSender = sender.into();
        control.set_event_sender(sender);

        assert!(control.event_sender.is_some());
    }
}
