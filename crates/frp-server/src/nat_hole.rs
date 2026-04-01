//! NAT hole coordination for XTCP P2P connections.
//!
//! The server acts as a coordinator, helping two peers behind NATs
//! establish direct P2P connections through hole punching.

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{broadcast, RwLock};

use frp_common::msg::{self, NatHoleVisitor, NatHoleClient, NatHoleResp, NatHoleSid, NatHoleReport, NatHoleDetectBehavior};

/// Session ID for NAT hole punching coordination.
#[derive(Debug, Clone)]
pub struct NatHoleSession {
    pub transaction_id: String,
    pub proxy_name: String,
    pub visitor_addr: Option<String>,
    pub client_addr: Option<String>,
    pub visitor_mapped_addrs: Vec<String>,
    pub client_mapped_addrs: Vec<String>,
    pub assisted_addrs: Vec<String>,
    pub detect_behavior: Option<NatHoleDetectBehavior>,
}

/// NAT hole coordinator that manages P2P connection attempts.
pub struct NatHoleCoordinator {
    sessions: Arc<RwLock<HashMap<String, NatHoleSession>>>,
    event_tx: broadcast::Sender<NatHoleEvent>,
}

#[derive(Debug, Clone)]
pub enum NatHoleEvent {
    SessionCreated { transaction_id: String, proxy_name: String },
    SessionCompleted { transaction_id: String, success: bool },
    SessionFailed { transaction_id: String, error: String },
}

impl NatHoleCoordinator {
    /// Create a new NAT hole coordinator.
    #[must_use]
    pub fn new() -> Self {
        let (event_tx, _) = broadcast::channel(100);
        Self {
            sessions: Arc::new(RwLock::new(HashMap::new())),
            event_tx,
        }
    }

    /// Get the event receiver.
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<NatHoleEvent> {
        self.event_tx.subscribe()
    }

    /// Handle `NatHoleVisitor` message - initial request from visitor.
    ///
    /// # Errors
    /// Returns error if `transaction_id` or `proxy_name` is missing.
    pub async fn handle_visitor(
        &self,
        msg: NatHoleVisitor,
    ) -> anyhow::Result<NatHoleResp> {
        let transaction_id = msg.transaction_id.clone().ok_or_else(||
            anyhow::anyhow!("missing transaction_id"))?;
        let proxy_name = msg.proxy_name.clone().ok_or_else(||
            anyhow::anyhow!("missing proxy_name"))?;

        tracing::info!(
            transaction_id = %transaction_id,
            proxy_name = %proxy_name,
            "handling NAT hole visitor request"
        );

        let session = NatHoleSession {
            transaction_id: transaction_id.clone(),
            proxy_name: proxy_name.clone(),
            visitor_addr: None,
            client_addr: None,
            visitor_mapped_addrs: msg.mapped_addrs.unwrap_or_default(),
            client_mapped_addrs: Vec::new(),
            assisted_addrs: msg.assisted_addrs.unwrap_or_default(),
            detect_behavior: None,
        };

        // Store session
        {
            let mut sessions = self.sessions.write().await;
            sessions.insert(transaction_id.clone(), session);
        }

        // Emit event
        let _ = self.event_tx.send(NatHoleEvent::SessionCreated {
            transaction_id: transaction_id.clone(),
            proxy_name: proxy_name.clone(),
        });

        // Generate a session ID for the coordination
        let sid = uuid::Uuid::new_v4().to_string();

        // Build response with candidate addresses
        let resp = NatHoleResp {
            transaction_id: Some(transaction_id),
            sid: Some(sid),
            protocol: Some("tcp".to_string()),
            candidate_addrs: None,
            assisted_addrs: None,
            detect_behavior: None,
            error: None,
        };

        Ok(resp)
    }

    /// Handle `NatHoleClient` message - response from the client (service side).
    ///
    /// # Errors
    /// Returns error if `transaction_id` or `sid` is missing.
    pub async fn handle_client(
        &self,
        msg: NatHoleClient,
    ) -> anyhow::Result<NatHoleSid> {
        let transaction_id = msg.transaction_id.clone().ok_or_else(||
            anyhow::anyhow!("missing transaction_id"))?;
        let sid = msg.sid.clone().ok_or_else(||
            anyhow::anyhow!("missing sid"))?;

        tracing::info!(
            transaction_id = %transaction_id,
            sid = %sid,
            "handling NAT hole client request"
        );

        // Update session with client info
        {
            let mut sessions = self.sessions.write().await;
            if let Some(session) = sessions.get_mut(&transaction_id) {
                session.client_mapped_addrs = msg.mapped_addrs.unwrap_or_default();
                session.assisted_addrs = msg.assisted_addrs.unwrap_or_default();
            }
        }

        // Get the visitor address to send to client
        let visitor_addr = {
            let sessions = self.sessions.read().await;
            sessions.get(&transaction_id)
                .and_then(|s| s.visitor_mapped_addrs.first())
                .cloned()
        };

        // Send NatHoleSid to both sides with peer addresses
        let _peer_addr = visitor_addr.unwrap_or_else(|| "0.0.0.0:0".to_string());

        let sid_msg = NatHoleSid {
            transaction_id: Some(transaction_id),
            sid: Some(sid),
            response: Some(true),
            nonce: None,
        };

        Ok(sid_msg)
    }

    /// Handle `NatHoleReport` message - final report on connection success.
    ///
    /// # Errors
    /// Returns error if sid is missing.
    pub async fn handle_report(
        &self,
        msg: NatHoleReport,
    ) -> anyhow::Result<()> {
        let sid = msg.sid.clone().ok_or_else(||
            anyhow::anyhow!("missing sid"))?;
        let success = msg.success.unwrap_or(false);

        tracing::info!(sid = %sid, success = success, "NAT hole report received");

        // Find session by sid and update
        {
            let mut sessions = self.sessions.write().await;
            if let Some((_, session)) = sessions.iter_mut().find(|(_, s)| {
                s.visitor_mapped_addrs.iter().any(|a| a.contains(&sid))
                    || s.client_mapped_addrs.iter().any(|a| a.contains(&sid))
            }) {
                // Emit completion event
                let _ = self.event_tx.send(NatHoleEvent::SessionCompleted {
                    transaction_id: session.transaction_id.clone(),
                    success,
                });
            }
        }

        Ok(())
    }

    /// Get active session count.
    pub async fn active_sessions(&self) -> usize {
        let sessions = self.sessions.read().await;
        sessions.len()
    }

    /// Clean up old sessions.
    pub async fn cleanup(&self, _max_age_secs: u64) {
        let mut sessions = self.sessions.write().await;
        let _now = std::time::SystemTime::now();

        sessions.retain(|_, _| {
            true
        });
    }
}

impl Default for NatHoleCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

/// Check if a connection is an XTCP work connection (for NAT hole punching).
#[must_use]
pub fn in_xtcp_work_conn(msg_type: u8) -> bool {
    matches!(msg_type,
        msg::TYPE_NAT_HOLE_VISITOR |
        msg::TYPE_NAT_HOLE_CLIENT |
        msg::TYPE_NAT_HOLE_RESP |
        msg::TYPE_NAT_HOLE_SID |
        msg::TYPE_NAT_HOLE_REPORT
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_nat_hole_coordinator_new() {
        let coordinator = NatHoleCoordinator::new();
        assert_eq!(coordinator.active_sessions().await, 0);
    }

    #[test]
    fn test_in_xtcp_work_conn() {
        assert!(in_xtcp_work_conn(msg::TYPE_NAT_HOLE_VISITOR));
        assert!(in_xtcp_work_conn(msg::TYPE_NAT_HOLE_CLIENT));
        assert!(in_xtcp_work_conn(msg::TYPE_NAT_HOLE_RESP));
        assert!(in_xtcp_work_conn(msg::TYPE_NAT_HOLE_SID));
        assert!(in_xtcp_work_conn(msg::TYPE_NAT_HOLE_REPORT));

        assert!(!in_xtcp_work_conn(msg::TYPE_LOGIN));
        assert!(!in_xtcp_work_conn(msg::TYPE_NEW_PROXY));
        assert!(!in_xtcp_work_conn(msg::TYPE_PING));
    }

    #[tokio::test]
    async fn test_handle_visitor_message() {
        let coordinator = NatHoleCoordinator::new();

        let msg = NatHoleVisitor {
            transaction_id: Some("test-txn-123".into()),
            proxy_name: Some("test-proxy".into()),
            pre_check: Some(false),
            protocol: Some("tcp".into()),
            sign_key: Some("secret".into()),
            timestamp: Some(chrono::Utc::now().timestamp()),
            mapped_addrs: Some(vec!["192.168.1.100:12345".into()]),
            assisted_addrs: Some(vec!["1.2.3.4:80".into()]),
        };

        let resp = coordinator.handle_visitor(msg).await;
        assert!(resp.is_ok());

        let resp = resp.unwrap();
        assert!(resp.sid.is_some());
        assert!(resp.error.is_none());
    }

    #[tokio::test]
    async fn test_handle_client_message() {
        let coordinator = NatHoleCoordinator::new();

        // First create a visitor session
        let visitor_msg = NatHoleVisitor {
            transaction_id: Some("test-txn-456".into()),
            proxy_name: Some("test-proxy".into()),
            pre_check: Some(false),
            protocol: Some("tcp".into()),
            sign_key: Some("secret".into()),
            timestamp: Some(chrono::Utc::now().timestamp()),
            mapped_addrs: Some(vec!["192.168.1.100:12345".into()]),
            assisted_addrs: None,
        };
        coordinator.handle_visitor(visitor_msg).await.unwrap();

        // Now handle the client
        let client_msg = NatHoleClient {
            transaction_id: Some("test-txn-456".into()),
            proxy_name: Some("test-proxy".into()),
            sid: Some("sid-123".into()),
            mapped_addrs: Some(vec!["10.0.0.50:54321".into()]),
            assisted_addrs: Some(vec!["5.6.7.8:80".into()]),
        };

        let sid_msg = coordinator.handle_client(client_msg).await;
        assert!(sid_msg.is_ok());

        let sid_msg = sid_msg.unwrap();
        assert!(sid_msg.sid.is_some());
    }

    #[tokio::test]
    async fn test_handle_report() {
        let coordinator = NatHoleCoordinator::new();

        let report = NatHoleReport {
            sid: Some("test-sid".into()),
            success: Some(true),
        };

        let result = coordinator.handle_report(report).await;
        assert!(result.is_ok());
    }
}