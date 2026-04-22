use std::net::SocketAddr;
use tokio::net::{TcpStream, UdpSocket};

use frp_common::config::visitor::VisitorConfig;
use frp_common::msg::{self, NewVisitorConn, NewVisitorConnResp};

pub struct SudpVisitor {
    config: VisitorConfig,
    server_addr: String,
    server_port: u16,
    secret_key: String,
    pub(crate) run_id: Option<String>,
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
    let sign_key = frp_common::auth::get_auth_key(&secret_key, timestamp);
    let visitor_conn = NewVisitorConn {
        run_id: run_id.clone(),
        proxy_name: Some(server_name.clone()),
        sign_key: Some(sign_key),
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

    let udp_packet = frp_common::msg::UdpPacket {
        content: Some(packet_data),
        local_addr: Some(local_addr.to_string()),
        remote_addr: None,
    };
    frp_common::msg::write_msg(
        &mut mut_server_writer,
        frp_common::msg::TYPE_UDP_PACKET,
        &udp_packet,
    ).await?;

    let (_resp_type, resp_payload) = frp_common::msg::read_raw(&mut server_reader).await?;
    let resp_packet: frp_common::msg::UdpPacket = serde_json::from_slice(&resp_payload)?;
    if let Some(content) = resp_packet.content {
        if !content.is_empty() {
            let socket = UdpSocket::bind("0.0.0.0:0").await?;
            socket.send_to(&content, local_addr).await?;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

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
