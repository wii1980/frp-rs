#![allow(clippy::missing_errors_doc)]
#![allow(clippy::items_after_statements)]

use std::net::SocketAddr;
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use frp_common::config::visitor::VisitorConfig;
use frp_common::msg::{self, NewVisitorConn, NewVisitorConnResp};
use crate::xtcp::XtcpVisitor;

pub enum Visitor {
    Stcp(StcpVisitor),
    Sudp(SudpVisitor),
    Xtcp(XtcpVisitor),
}

impl Visitor {
    pub async fn run(&mut self) -> anyhow::Result<()> {
        match self {
            Self::Stcp(v) => v.run_inner().await,
            Self::Sudp(v) => v.run_inner().await,
            Self::Xtcp(v) => v.run_inner().await,
        }
    }

    pub fn close(&mut self) {
        match self {
            Self::Stcp(v) => v.close(),
            Self::Sudp(v) => v.close(),
            Self::Xtcp(v) => v.close(),
        }
    }

    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::Stcp(v) => v.name(),
            Self::Sudp(v) => v.name(),
            Self::Xtcp(v) => v.name(),
        }
    }

    pub fn set_run_id(&mut self, run_id: String) {
        match self {
            Self::Stcp(v) => v.set_run_id(run_id),
            Self::Sudp(v) => v.set_run_id(run_id),
            Self::Xtcp(v) => v.set_run_id(run_id),
        }
    }
}

pub struct StcpVisitor {
    config: VisitorConfig,
    server_addr: String,
    server_port: u16,
    secret_key: String,
    run_id: Option<String>,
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
    let visitor_conn = NewVisitorConn {
        run_id: run_id.clone(),
        proxy_name: Some(server_name.clone()),
        sign_key: Some(secret_key.clone()),
        timestamp: Some(timestamp),
        use_encryption: Some(false),
        use_compression: Some(false),
    };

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

pub struct SudpVisitor {
    config: VisitorConfig,
    server_addr: String,
    server_port: u16,
    secret_key: String,
    run_id: Option<String>,
    closed: tokio::sync::broadcast::Sender<()>,
}

impl SudpVisitor {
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

    pub async fn run_inner(&mut self) -> anyhow::Result<()> {
        let bind_addr = format!("{0}:{1}", self.bind_addr(), self.bind_port());
        let socket = UdpSocket::bind(&bind_addr).await.map_err(|e| {
            tracing::error!(bind = %bind_addr, error = %e, "failed to bind UDP socket");
            anyhow::anyhow!("failed to bind {bind_addr}: {e}")
        })?;

        tracing::info!(
            name = %self.name(),
            bind = %bind_addr,
            "SUDP visitor listening"
        );

        let mut closed = self.closed.subscribe();
        let mut buf = vec![0u8; 65535];

        loop {
            tokio::select! {
                result = socket.recv_from(&mut buf) => {
                    match result {
                        Ok((len, addr)) => {
                            let packet_data = buf[..len].to_vec();
                            let local_addr = addr;

                            let server_addr = self.server_addr.clone();
                            let server_port = self.server_port;
                            let secret_key = self.secret_key.clone();
                            let server_name = self.config.server_name.clone();
                            let run_id = self.run_id.clone();
                            let name = self.name().to_string();

                            tokio::spawn(async move {
                                if let Err(e) = handle_sudp_packet(
                                    packet_data,
                                    local_addr,
                                    server_addr,
                                    server_port,
                                    secret_key,
                                    server_name,
                                    run_id,
                                ).await {
                                    tracing::error!(visitor = %name, error = %e, "SUDP packet handling failed");
                                }
                            });
                        }
                        Err(e) => {
                            tracing::error!(error = %e, "UDP receive error");
                        }
                    }
                }
                _ = closed.recv() => {
                    tracing::info!(name = %self.name(), "SUDP visitor closing");
                    break;
                }
            }
        }

        Ok(())
    }

    pub fn close(&mut self) {
        let _ = self.closed.send(());
        tracing::info!(name = %self.name(), "SUDP visitor closed");
    }
}

async fn handle_sudp_packet(
    packet_data: Vec<u8>,
    local_addr: SocketAddr,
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
        local = %local_addr,
        "dialing frps for SUDP visitor connection"
    );

    let server_conn = TcpStream::connect(&server_addr_full).await.map_err(|e| {
        tracing::error!(server = %server_addr_full, error = %e, "failed to connect to frps");
        anyhow::anyhow!("failed to connect to frps {server_addr_full}: {e}")
    })?;

    let (mut server_reader, mut mut_server_writer) = tokio::io::split(server_conn);

    let timestamp = chrono::Utc::now().timestamp();
    let visitor_conn = NewVisitorConn {
        run_id: run_id.clone(),
        proxy_name: Some(server_name.clone()),
        sign_key: Some(secret_key.clone()),
        timestamp: Some(timestamp),
        use_encryption: Some(false),
        use_compression: Some(false),
    };

    msg::write_msg(&mut mut_server_writer, msg::TYPE_NEW_VISITOR_CONN, &visitor_conn).await?;

    let (msg_type, payload) = msg::read_raw(&mut server_reader).await?;
    if msg_type != msg::TYPE_NEW_VISITOR_CONN_RESP {
        anyhow::bail!("expected NewVisitorConnResp, got type {msg_type:#x}");
    }

    let resp: NewVisitorConnResp = serde_json::from_slice(&payload)?;
    if let Some(err) = resp.error {
        anyhow::bail!("visitor connection rejected: {err}");
    }

    tracing::info!(proxy = %server_name, "SUDP visitor connection established");

    mut_server_writer.write_all(&packet_data).await?;

    let mut response_buf = vec![0u8; 65535];
    let n = server_reader.read(&mut response_buf).await?;
    if n > 0 {
        let socket = UdpSocket::bind("0.0.0.0:0").await?;
        socket.send_to(&response_buf[..n], local_addr).await?;
    }

    Ok(())
}

pub fn create_visitor(
    config: VisitorConfig,
    server_addr: String,
    server_port: u16,
    secret_key: String,
) -> anyhow::Result<Visitor> {
    match config.r#type.to_lowercase().as_str() {
        "stcp" => {
            let visitor = StcpVisitor::new(config, server_addr, server_port, secret_key);
            Ok(Visitor::Stcp(visitor))
        }
        "sudp" => {
            let visitor = SudpVisitor::new(config, server_addr, server_port, secret_key);
            Ok(Visitor::Sudp(visitor))
        }
        "xtcp" => {
            let visitor = XtcpVisitor::new(config, server_addr, server_port, secret_key);
            Ok(Visitor::Xtcp(visitor))
        }
        _ => {
            anyhow::bail!("unknown visitor type: {}", config.r#type)
        }
    }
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
    fn test_sudp_visitor_new() {
        let config = VisitorConfig {
            name: "test_sudp_visitor".into(),
            r#type: "sudp".into(),
            server_name: "test_server".into(),
            bind_addr: "127.0.0.1".into(),
            bind_port: 6001,
            secret_key: "secret456".into(),
            ..Default::default()
        };

        let visitor = SudpVisitor::new(
            config.clone(),
            "127.0.0.1".to_string(),
            7000,
            "secret456".to_string(),
        );

        assert_eq!(visitor.name(), "test_sudp_visitor");
        assert_eq!(visitor.bind_addr(), "127.0.0.1");
        assert_eq!(visitor.bind_port(), 6001);
    }

    #[test]
    fn test_create_stcp_visitor() {
        let config = VisitorConfig {
            name: "test_visitor".into(),
            r#type: "stcp".into(),
            server_name: "test_server".into(),
            bind_addr: "127.0.0.1".into(),
            bind_port: 6000,
            secret_key: "secret".into(),
            ..Default::default()
        };

        let visitor = create_visitor(
            config,
            "127.0.0.1".to_string(),
            7000,
            "secret".to_string(),
        );

        assert!(visitor.is_ok());
    }

    #[test]
    fn test_create_sudp_visitor() {
        let config = VisitorConfig {
            name: "test_visitor".into(),
            r#type: "sudp".into(),
            server_name: "test_server".into(),
            bind_addr: "127.0.0.1".to_string(),
            bind_port: 6001,
            secret_key: "secret".into(),
            ..Default::default()
        };

        let visitor = create_visitor(
            config,
            "127.0.0.1".to_string(),
            7000,
            "secret".to_string(),
        );

        assert!(visitor.is_ok());
    }

    #[test]
    fn test_create_unknown_visitor_type() {
        let config = VisitorConfig {
            name: "test_visitor".into(),
            r#type: "unknown".into(),
            server_name: "test_server".into(),
            bind_addr: "127.0.0.1".to_string(),
            bind_port: 6000,
            secret_key: "secret".into(),
            ..Default::default()
        };

        let result = create_visitor(
            config,
            "127.0.0.1".to_string(),
            7000,
            "secret".to_string(),
        );

        assert!(result.is_err());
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

    #[test]
    fn test_sudp_visitor_set_run_id() {
        let config = VisitorConfig::default();
        let mut visitor = SudpVisitor::new(
            config,
            "127.0.0.1".to_string(),
            7000,
            "secret".to_string(),
        );

        visitor.set_run_id("test_run_id".to_string());
    }
}