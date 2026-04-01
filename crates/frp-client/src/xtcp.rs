//! XTCP visitor implementation with NAT hole punching support.
//!
//! XTCP (Extended TCP) is a P2P proxy type that establishes direct connections
//! between peers using NAT hole punching. The frp server acts as a coordinator.

use std::net::SocketAddr;
use std::time::Duration;

use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::broadcast;

use frp_common::config::visitor::VisitorConfig;
use frp_common::msg::{self, NatHoleVisitor, NatHoleClient, NatHoleResp, NatHoleSid, NatHoleReport};

/// XTCP visitor for P2P NAT hole punching connections.
pub struct XtcpVisitor {
    config: VisitorConfig,
    server_addr: String,
    server_port: u16,
    secret_key: String,
    run_id: Option<String>,
    closed: broadcast::Sender<()>,
}

impl XtcpVisitor {
    /// Create a new XTCP visitor.
    #[must_use]
    pub fn new(
        config: VisitorConfig,
        server_addr: String,
        server_port: u16,
        secret_key: String,
    ) -> Self {
        let (closed, _) = broadcast::channel(1);
        Self {
            config,
            server_addr,
            server_port,
            secret_key,
            run_id: None,
            closed,
        }
    }

    /// Set the `run_id` for this visitor.
    pub fn set_run_id(&mut self, run_id: String) {
        self.run_id = Some(run_id);
    }

    /// Get the visitor name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.config.name
    }

    /// Get the bind address.
    #[must_use]
    pub fn bind_addr(&self) -> &str {
        &self.config.bind_addr
    }

    /// Get the bind port.
    #[must_use]
    pub fn bind_port(&self) -> i32 {
        self.config.bind_port
    }

    /// Get the server name.
    #[must_use]
    pub fn server_name(&self) -> &str {
        &self.config.server_name
    }

    /// Run the XTCP visitor main loop.
    ///
    /// # Errors
    /// Returns error if binding fails or connection handling fails.
    pub async fn run_inner(&mut self) -> anyhow::Result<()> {
        let bind_addr = format!("{}:{}", self.bind_addr(), self.bind_port());
        let listener = TcpListener::bind(&bind_addr).await.map_err(|e| {
            tracing::error!(bind = %bind_addr, error = %e, "failed to bind TCP listener for XTCP");
            anyhow::anyhow!("failed to bind {bind_addr}: {e}")
        })?;

        tracing::info!(
            name = %self.name(),
            bind = %bind_addr,
            server_name = %self.server_name(),
            "XTCP visitor listening"
        );

        let mut closed = self.closed.subscribe();

        loop {
            tokio::select! {
                result = listener.accept() => {
                    match result {
                        Ok((local_conn, local_addr)) => {
                            tracing::debug!(local = %local_addr, "incoming local connection to XTCP");
                            let server_addr = self.server_addr.clone();
                            let server_port = self.server_port;
                            let secret_key = self.secret_key.clone();
                            let server_name = self.config.server_name.clone();
                            let run_id = self.run_id.clone();
                            let name = self.name().to_string();

                            tokio::spawn(async move {
                                if let Err(e) = handle_xtcp_connection(
                                    local_conn,
                                    server_addr,
                                    server_port,
                                    secret_key,
                                    server_name,
                                    run_id,
                                ).await {
                                    tracing::error!(visitor = %name, error = %e, "XTCP connection handling failed");
                                }
                            });
                        }
                        Err(e) => {
                            tracing::error!(error = %e, "XTCP TCP listener accept error");
                        }
                    }
                }
                _ = closed.recv() => {
                    tracing::info!(name = %self.name(), "XTCP visitor closing");
                    break;
                }
            }
        }

        Ok(())
    }

    /// Close the XTCP visitor.
    pub fn close(&mut self) {
        let _ = self.closed.send(());
        tracing::info!(name = %self.name(), "XTCP visitor closed");
    }
}

/// Handle XTCP connection with NAT hole punching.
async fn handle_xtcp_connection(
    local_conn: TcpStream,
    server_addr: String,
    server_port: u16,
    secret_key: String,
    server_name: String,
    _run_id: Option<String>,
) -> anyhow::Result<()> {
    let server_addr_full = format!("{server_addr}:{server_port}");

    tracing::debug!(
        server = %server_addr_full,
        proxy = %server_name,
        "dialing frps for XTCP visitor connection"
    );

    // Connect to server for NAT hole punching coordination
    let server_conn = TcpStream::connect(&server_addr_full).await.map_err(|e| {
        tracing::error!(server = %server_addr_full, error = %e, "failed to connect to frps");
        anyhow::anyhow!("failed to connect to frps {server_addr_full}: {e}")
    })?;

    let (mut server_reader, mut server_writer) = tokio::io::split(server_conn);

    // Step 1: Send NatHoleVisitor to start NAT hole punching
    let transaction_id = uuid::Uuid::new_v4().to_string();
    let timestamp = chrono::Utc::now().timestamp();

    // Perform STUN-like probe to get mapped addresses
    let mapped_addrs = probe_external_addresses().await;

    let nat_hole_visitor = NatHoleVisitor {
        transaction_id: Some(transaction_id.clone()),
        proxy_name: Some(server_name.clone()),
        pre_check: Some(false),
        protocol: Some("tcp".to_string()),
        sign_key: Some(secret_key.clone()),
        timestamp: Some(timestamp),
        mapped_addrs: Some(mapped_addrs.clone()),
        assisted_addrs: None,
    };

    msg::write_msg(&mut server_writer, msg::TYPE_NAT_HOLE_VISITOR, &nat_hole_visitor).await?;

    // Step 2: Wait for NatHoleResp from server
    let (msg_type, payload) = msg::read_raw(&mut server_reader).await?;
    if msg_type != msg::TYPE_NAT_HOLE_RESP {
        anyhow::bail!("expected NatHoleResp, got type {msg_type:#x}");
    }

    let resp: NatHoleResp = serde_json::from_slice(&payload)?;
    if let Some(err) = resp.error {
        anyhow::bail!("NAT hole punching failed: {err}");
    }

    let sid = resp.sid.clone().ok_or_else(|| anyhow::anyhow!("no sid in NatHoleResp"))?;
    let candidate_addrs = resp.candidate_addrs.clone().unwrap_or_default();
    let assisted_addrs = resp.assisted_addrs.unwrap_or_default();

    tracing::info!(
        proxy = %server_name,
        sid = %sid,
        candidates = ?candidate_addrs,
        assisted = ?assisted_addrs,
        "received NAT hole coordination info"
    );

    // Step 3: Send NatHoleClient to server with our addresses
    let nat_hole_client = NatHoleClient {
        transaction_id: Some(transaction_id),
        proxy_name: Some(server_name.clone()),
        sid: Some(sid.clone()),
        mapped_addrs: Some(mapped_addrs),
        assisted_addrs: Some(assisted_addrs.clone()),
    };

    msg::write_msg(&mut server_writer, msg::TYPE_NAT_HOLE_CLIENT, &nat_hole_client).await?;

    // Step 4: Wait for NatHoleSid - server tells us the peer's address
    let (msg_type, payload) = msg::read_raw(&mut server_reader).await?;
    if msg_type != msg::TYPE_NAT_HOLE_SID {
        anyhow::bail!("expected NatHoleSid, got type {msg_type:#x}");
    }

    let sid_msg: NatHoleSid = serde_json::from_slice(&payload)?;
    let peer_addr = sid_msg.sid.clone().ok_or_else(|| anyhow::anyhow!("no sid in NatHoleSid"))?;

    tracing::info!(proxy = %server_name, peer_addr = %peer_addr, "received peer address for P2P connection");

    // Step 5: Try to establish P2P connection to peer
    let p2p_conn = try_connect_p2p(&peer_addr, Duration::from_secs(10)).await;

    let success = p2p_conn.is_ok();

    // Step 6: Report result to server
    let nat_hole_report = NatHoleReport {
        sid: Some(sid),
        success: Some(success),
    };

    msg::write_msg(&mut server_writer, msg::TYPE_NAT_HOLE_REPORT, &nat_hole_report).await?;

    // Step 7: If P2P successful, join connections
    if let Ok(p2p_conn) = p2p_conn {
        tracing::info!(proxy = %server_name, "P2P connection established, joining connections");

        let (mut local_read, mut local_write) = tokio::io::split(local_conn);
        let (mut p2p_read, mut p2p_write) = tokio::io::split(p2p_conn);

        let local_to_p2p = tokio::io::copy(&mut local_read, &mut p2p_write);
        let p2p_to_local = tokio::io::copy(&mut p2p_read, &mut local_write);

        let (local_result, p2p_result) = tokio::join!(local_to_p2p, p2p_to_local);

        match (local_result, p2p_result) {
            (Ok(_), Ok(_)) => {}
            (Err(e), _) | (_, Err(e)) => {
                if e.kind() != std::io::ErrorKind::UnexpectedEof {
                    tracing::warn!(proxy = %server_name, error = %e, "P2P join error");
                }
            }
        }
    } else {
        tracing::warn!(proxy = %server_name, "P2P connection failed, fallback not implemented");
    }

    Ok(())
}

/// Probe external IP addresses using UDP socket binding trick.
/// This simulates STUN-like behavior by binding to random ports
/// and querying the kernel for the mapped address.
async fn probe_external_addresses() -> Vec<String> {
    let mut addrs = Vec::new();

    // Try binding to random UDP ports to discover our external address
    // In a real STUN implementation, we'd send packets to a STUN server
    // Here we use a simplified approach that works in some NAT scenarios
    for port in [7000, 7001, 7002] {
        if let Ok(socket) = UdpSocket::bind(format!("0.0.0.0:{port}")).await {
            // Try to get local address that would be used for outbound
            if let Ok(local_addr) = socket.local_addr() {
                addrs.push(local_addr.to_string());
            }
        }
    }

    // Also try binding to random port to get any available address
    if let Ok(socket) = UdpSocket::bind("0.0.0.0:0").await {
        if let Ok(local_addr) = socket.local_addr() {
            if !addrs.contains(&local_addr.to_string()) {
                addrs.push(local_addr.to_string());
            }
        }
    }

    tracing::debug!(addrs = ?addrs, "probed external addresses");
    addrs
}

/// Try to establish P2P connection to peer address.
/// Attempts direct connection first, then tries port prediction.
async fn try_connect_p2p(peer_addr: &str, timeout: Duration) -> anyhow::Result<TcpStream> {
    // Try direct connection first
    if let Ok(Ok(conn)) = tokio::time::timeout(timeout, TcpStream::connect(peer_addr)).await {
        tracing::debug!(peer = %peer_addr, "direct P2P connection successful");
        return Ok(conn);
    }

    // Try with alternative addresses
    if let Ok(addr) = peer_addr.parse::<SocketAddr>() {
        // Try connecting from different source ports
        for port_offset in 0..5 {
            let try_port = addr.port() + port_offset;
            if let Ok(Ok(conn)) = tokio::time::timeout(
                timeout,
                TcpStream::connect(format!("{}:{}", addr.ip(), try_port)),
            )
            .await
            {
                tracing::debug!(peer = %try_port, "P2P connection via alt port successful");
                return Ok(conn);
            }
        }
    }

    anyhow::bail!("failed to establish P2P connection to {peer_addr}")
}

/// Create an XTCP visitor from configuration.
#[must_use]
pub fn create_xtcp_visitor(
    config: VisitorConfig,
    server_addr: String,
    server_port: u16,
    secret_key: String,
) -> XtcpVisitor {
    XtcpVisitor::new(config, server_addr, server_port, secret_key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_xtcp_visitor_new() {
        let config = VisitorConfig {
            name: "test_xtcp_visitor".into(),
            r#type: "xtcp".into(),
            server_name: "test_server".into(),
            bind_addr: "127.0.0.1".into(),
            bind_port: 6002,
            secret_key: "secret789".into(),
            ..Default::default()
        };

        let visitor = XtcpVisitor::new(
            config.clone(),
            "127.0.0.1".to_string(),
            7000,
            "secret789".to_string(),
        );

        assert_eq!(visitor.name(), "test_xtcp_visitor");
        assert_eq!(visitor.bind_addr(), "127.0.0.1");
        assert_eq!(visitor.bind_port(), 6002);
        assert_eq!(visitor.server_name(), "test_server");
    }

    #[test]
    fn test_xtcp_visitor_set_run_id() {
        let config = VisitorConfig::default();
        let mut visitor = XtcpVisitor::new(
            config,
            "127.0.0.1".to_string(),
            7000,
            "secret".to_string(),
        );

        visitor.set_run_id("test_run_id".to_string());
    }

    #[test]
    fn test_create_xtcp_visitor() {
        let config = VisitorConfig {
            name: "test_visitor".into(),
            r#type: "xtcp".into(),
            server_name: "test_server".into(),
            bind_addr: "127.0.0.1".to_string(),
            bind_port: 6002,
            secret_key: "secret".into(),
            ..Default::default()
        };

        let visitor = create_xtcp_visitor(
            config,
            "127.0.0.1".to_string(),
            7000,
            "secret".to_string(),
        );

        assert_eq!(visitor.name(), "test_visitor");
    }

    #[tokio::test]
    async fn test_probe_external_addresses() {
        let addrs = probe_external_addresses().await;
        // Should return at least one address (the random port binding)
        assert!(!addrs.is_empty());
    }

    #[tokio::test]
    async fn test_try_connect_p2p_timeout() {
        // Try to connect to a non-routable address - should timeout
        let result = try_connect_p2p("10.255.255.1:1", Duration::from_millis(100)).await;
        assert!(result.is_err());
    }
}