mod io;
mod work_conn;

pub use io::{join, join_with_options, join_split, join_split_with_options};
pub use work_conn::{in_http_work_conn, in_udp_work_conn, in_work_conn};

use frp_common::config::proxy::ProxyConfig;
use std::sync::atomic::{AtomicU64, Ordering};

/// Proxy lifecycle phase.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ProxyPhase {
    /// Newly created, not yet registered with server.
    #[default]
    New,
    /// Registered with server, waiting for work connection.
    WaitStart,
    /// Actively handling connections.
    Running,
    /// Closed by server or client.
    Closed,
    /// Failed to start (error response from server).
    StartErr,
    /// Health check failed.
    CheckFailed,
}

/// Working connection status for reporting.
#[derive(Debug, Default)]
pub struct WorkingStatus {
    /// Number of active work connections.
    pub active_connections: AtomicU64,
    /// Total number of work connections handled.
    pub total_connections: AtomicU64,
    /// Number of bytes received from clients.
    pub bytes_received: AtomicU64,
    /// Number of bytes sent to clients.
    pub bytes_sent: AtomicU64,
}

impl WorkingStatus {
    /// Create a new working status.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

/// Proxy wrapper that manages the lifecycle of a proxy configuration.
///
/// Wraps a [`ProxyConfig`] and maintains state including phase and statistics.
pub struct ProxyWrapper {
    /// The underlying proxy configuration.
    config: ProxyConfig,
    /// Current lifecycle phase.
    phase: ProxyPhase,
    /// Statistics for work connections.
    status: WorkingStatus,
}

impl ProxyWrapper {
    /// Create a new proxy wrapper from a proxy configuration.
    #[must_use]
    pub fn new(config: ProxyConfig) -> Self {
        Self {
            config,
            phase: ProxyPhase::New,
            status: WorkingStatus::new(),
        }
    }

    /// Get the proxy configuration reference.
    #[must_use]
    pub fn config(&self) -> &ProxyConfig {
        &self.config
    }

    /// Get the proxy name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.config.name
    }

    /// Get the local address (ip:port) for connecting to the local service.
    #[must_use]
    pub fn local_addr(&self) -> String {
        format!("{}:{}", self.config.local_ip, self.config.local_port)
    }

    /// Get the current phase.
    #[must_use]
    pub fn phase(&self) -> ProxyPhase {
        self.phase
    }

    /// Set the proxy phase.
    pub fn set_phase(&mut self, phase: ProxyPhase) {
        self.phase = phase;
    }

    /// Get the working status reference.
    #[must_use]
    pub fn status(&self) -> &WorkingStatus {
        &self.status
    }

    /// Increment active connections counter.
    pub fn connection_opened(&self) {
        self.status
            .active_connections
            .fetch_add(1, Ordering::Relaxed);
        self.status
            .total_connections
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Decrement active connections counter.
    pub fn connection_closed(&self) {
        self.status
            .active_connections
            .fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_proxy_phase_transitions() {
        let config = ProxyConfig {
            name: "test".into(),
            r#type: "tcp".into(),
            remote_port: 8080,
            ..Default::default()
        };
        let mut wrapper = ProxyWrapper::new(config);

        // Initial phase should be New
        assert_eq!(wrapper.phase(), ProxyPhase::New);

        // Transition through phases
        wrapper.set_phase(ProxyPhase::WaitStart);
        assert_eq!(wrapper.phase(), ProxyPhase::WaitStart);

        wrapper.set_phase(ProxyPhase::Running);
        assert_eq!(wrapper.phase(), ProxyPhase::Running);

        wrapper.set_phase(ProxyPhase::Closed);
        assert_eq!(wrapper.phase(), ProxyPhase::Closed);
    }

    #[test]
    fn test_working_status_default() {
        let status = WorkingStatus::new();

        // Check initial values
        assert_eq!(status.active_connections.load(Ordering::Relaxed), 0);
        assert_eq!(status.total_connections.load(Ordering::Relaxed), 0);
        assert_eq!(status.bytes_received.load(Ordering::Relaxed), 0);
        assert_eq!(status.bytes_sent.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_proxy_wrapper_new() {
        let config = ProxyConfig {
            name: "ssh".into(),
            r#type: "tcp".into(),
            remote_port: 6000,
            local_ip: "127.0.0.1".into(),
            local_port: 22,
            ..Default::default()
        };

        let wrapper = ProxyWrapper::new(config.clone());

        assert_eq!(wrapper.name(), "ssh");
        assert_eq!(wrapper.config().local_port, 22);
        assert_eq!(wrapper.local_addr(), "127.0.0.1:22");
        assert_eq!(wrapper.phase(), ProxyPhase::New);
    }

    #[test]
    fn test_proxy_wrapper_connection_counters() {
        let config = ProxyConfig::default();
        let wrapper = ProxyWrapper::new(config);

        // Initially zero
        assert_eq!(
            wrapper.status().active_connections.load(Ordering::Relaxed),
            0
        );
        assert_eq!(
            wrapper.status().total_connections.load(Ordering::Relaxed),
            0
        );

        // After opening
        wrapper.connection_opened();
        assert_eq!(
            wrapper.status().active_connections.load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            wrapper.status().total_connections.load(Ordering::Relaxed),
            1
        );

        // After closing
        wrapper.connection_closed();
        assert_eq!(
            wrapper.status().active_connections.load(Ordering::Relaxed),
            0
        );
        assert_eq!(
            wrapper.status().total_connections.load(Ordering::Relaxed),
            1
        );
    }

    #[test]
    fn test_udp_proxy_config() {
        let config = ProxyConfig {
            name: "udp-proxy".into(),
            r#type: "udp".into(),
            remote_port: 9000,
            local_ip: "127.0.0.1".into(),
            local_port: 53,
            ..Default::default()
        };
        let wrapper = ProxyWrapper::new(config);

        assert_eq!(wrapper.name(), "udp-proxy");
        assert_eq!(wrapper.local_addr(), "127.0.0.1:53");
    }

    #[test]
    fn test_http_proxy_config() {
        let config = ProxyConfig {
            name: "http-proxy".into(),
            r#type: "http".into(),
            remote_port: 8080,
            local_ip: "127.0.0.1".into(),
            local_port: 8080,
            ..Default::default()
        };
        let wrapper = ProxyWrapper::new(config);

        assert_eq!(wrapper.name(), "http-proxy");
        assert_eq!(wrapper.local_addr(), "127.0.0.1:8080");
    }
}
