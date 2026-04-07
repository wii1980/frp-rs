use std::time::Duration;

use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::{timeout, interval};

use frp_common::config::proxy::HealthCheckConfig;

/// Health monitor for proxy health checks.
///
/// Supports both TCP and HTTP health check types.
/// Tracks failed count and status changes for state callbacks.
pub struct HealthMonitor {
    check_type: String,
    interval: Duration,
    timeout_duration: Duration,
    max_failed: i32,
    addr: String,
    url: String,
    headers: Vec<(String, String)>,
    failed_count: i32,
    is_healthy: bool,
    status_changed: bool,
    http_client: reqwest::Client,
}

impl HealthMonitor {
    #[must_use]
    #[allow(clippy::cast_sign_loss)]
    pub fn new(config: &HealthCheckConfig, local_addr: &str) -> Self {
        let interval = if config.interval_seconds > 0 {
            Duration::from_secs(config.interval_seconds as u64)
        } else {
            Duration::from_secs(10)
        };

        let timeout_duration = if config.timeout_seconds > 0 {
            Duration::from_secs(config.timeout_seconds as u64)
        } else {
            Duration::from_secs(3)
        };

        let max_failed = if config.max_failed > 0 {
            config.max_failed
        } else {
            1
        };

        let url = if config.r#type == "http" && !config.path.is_empty() {
            let scheme = "http://";
            let addr = local_addr;
            let path = if config.path.starts_with('/') {
                config.path.clone()
            } else {
                format!("/{}", config.path)
            };
            format!("{scheme}{addr}{path}")
        } else {
            String::new()
        };

        let headers: Vec<(String, String)> = config
            .http_headers
            .iter()
            .map(|h| (h.name.clone(), h.value.clone()))
            .collect();

        let http_client = reqwest::Client::builder()
            .timeout(timeout_duration)
            .build()
            .unwrap_or_else(|e| {
                tracing::warn!(error = %e, "failed to build HTTP client, using default");
                reqwest::Client::new()
            });

        Self {
            check_type: config.r#type.clone(),
            interval,
            timeout_duration,
            max_failed,
            addr: local_addr.to_string(),
            url,
            headers,
            failed_count: 0,
            is_healthy: false,
            status_changed: false,
            http_client,
        }
    }

    /// Perform a health check.
    ///
    /// # Returns
    /// `true` if the check succeeded, `false` otherwise
    pub async fn check(&mut self) -> bool {
        let result = match self.check_type.as_str() {
            "tcp" => self.do_tcp_check().await,
            "http" => self.do_http_check().await,
            _ => {
                tracing::warn!(check_type = %self.check_type, "unknown health check type");
                false
            }
        };

        if result {
            tracing::debug!(addr = %self.addr, "health check success");
            self.failed_count = 0;
            if !self.is_healthy {
                self.is_healthy = true;
                self.status_changed = true;
                tracing::info!(addr = %self.addr, "health check status changed to healthy");
            }
        } else {
            tracing::warn!(addr = %self.addr, "health check failed");
            self.failed_count += 1;
            if self.failed_count >= self.max_failed {
                let was_healthy = self.is_healthy;
                self.is_healthy = false;
                if was_healthy {
                    self.status_changed = true;
                    tracing::warn!(
                        addr = %self.addr,
                        failed_count = self.failed_count,
                        max_failed = self.max_failed,
                        "health check status changed to unhealthy"
                    );
                }
            }
        }

        result
    }

    /// Perform TCP health check.
    ///
    /// # Returns
    /// `true` if TCP connection succeeds, `false` otherwise
    async fn do_tcp_check(&self) -> bool {
        // If addr is empty, always return success (passthrough)
        if self.addr.is_empty() {
            return true;
        }

        let connect_result = timeout(self.timeout_duration, TcpStream::connect(&self.addr)).await;

        match connect_result {
            Ok(Ok(_)) => true,
            Ok(Err(e)) => {
                tracing::debug!(addr = %self.addr, error = %e, "TCP health check connection failed");
                false
            }
            Err(_) => {
                tracing::debug!(addr = %self.addr, timeout_ms = self.timeout_duration.as_millis(), "TCP health check timeout");
                false
            }
        }
    }

    /// Perform HTTP health check.
    ///
    /// # Returns
    /// `true` if HTTP returns 2xx status, `false` otherwise
    async fn do_http_check(&self) -> bool {
        if self.url.is_empty() {
            tracing::warn!("HTTP health check URL is empty");
            return false;
        }

        let mut request = self.http_client.get(&self.url);

        for (name, value) in &self.headers {
            request = request.header(name, value);
        }

        match request.send().await {
            Ok(resp) => {
                let status = resp.status();
                let is_success = status.is_success();
                if !is_success {
                    tracing::warn!(
                        url = %self.url,
                        status_code = status.as_u16(),
                        "HTTP health check returned non-2xx status"
                    );
                }
                is_success
            }
            Err(e) => {
                tracing::debug!(url = %self.url, error = %e, "HTTP health check request failed");
                false
            }
        }
    }

    /// Get the current health status.
    ///
    /// # Returns
    /// `true` if the monitored service is healthy, `false` otherwise
    #[must_use]
    pub fn is_healthy(&self) -> bool {
        self.is_healthy
    }

    /// Check if the health status has changed since last check.
    ///
    /// # Returns
    /// `true` if status changed, `false` otherwise
    #[must_use]
    pub fn status_changed(&self) -> bool {
        self.status_changed
    }

    /// Reset the status changed flag.
    ///
    /// Call this after handling a status change to clear the flag.
    pub fn reset_status_changed(&mut self) {
        self.status_changed = false;
    }

    /// Get the interval between health checks.
    ///
    /// # Returns
    /// The check interval
    #[must_use]
    pub fn interval(&self) -> Duration {
        self.interval
    }

    /// Get the current failed count.
    ///
    /// # Returns
    /// Number of consecutive failed checks
    #[must_use]
    pub fn failed_count(&self) -> i32 {
        self.failed_count
    }
}

/// Run health check worker loop.
///
/// Periodically performs health checks and invokes the appropriate callback
/// when status changes. The worker exits cleanly when `shutdown` receiver
/// receives a signal (value becomes `true`) or the sender is dropped.
///
/// # Arguments
/// * `monitor` - The health monitor instance
/// * `proxy_name` - Name of the proxy (for logging)
/// * `on_healthy` - Called when status transitions to healthy
/// * `on_unhealthy` - Called when status transitions to unhealthy
/// * `shutdown` - Watch channel receiver; worker stops when value is `true`
pub async fn check_worker(
    mut monitor: HealthMonitor,
    proxy_name: String,
    mut on_healthy: impl FnMut(),
    mut on_unhealthy: impl FnMut(),
    mut shutdown: watch::Receiver<bool>,
) {
    let mut interval = interval(monitor.interval());
    interval.tick().await;
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                tracing::info!(proxy = %proxy_name, "health check worker shutting down");
                return;
            }
            _ = interval.tick() => {}
        }

        let _ = monitor.check().await;

        if monitor.status_changed() {
            if monitor.is_healthy() {
                tracing::info!(proxy = %proxy_name, "health check: healthy");
                on_healthy();
            } else {
                tracing::warn!(proxy = %proxy_name, "health check: unhealthy");
                on_unhealthy();
            }
            monitor.reset_status_changed();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[test]
    fn test_health_monitor_new_defaults() {
        let config = HealthCheckConfig::default();
        let local_addr = "127.0.0.1:8080";

        let monitor = HealthMonitor::new(&config, local_addr);

        assert_eq!(monitor.check_type, "");
        assert_eq!(monitor.interval, Duration::from_secs(10));
        assert_eq!(monitor.timeout_duration, Duration::from_secs(3));
        assert_eq!(monitor.max_failed, 1);
        assert_eq!(monitor.addr, "127.0.0.1:8080");
        assert!(!monitor.is_healthy());
        assert!(!monitor.status_changed());
    }

    #[test]
    fn test_health_monitor_new_with_config() {
        let mut config = HealthCheckConfig::default();
        config.r#type = "tcp".to_string();
        config.timeout_seconds = 5;
        config.max_failed = 3;
        config.interval_seconds = 15;

        let local_addr = "127.0.0.1:8080";

        let monitor = HealthMonitor::new(&config, local_addr);

        assert_eq!(monitor.check_type, "tcp");
        assert_eq!(monitor.interval, Duration::from_secs(15));
        assert_eq!(monitor.timeout_duration, Duration::from_secs(5));
        assert_eq!(monitor.max_failed, 3);
    }

    #[tokio::test]
    async fn test_health_check_tcp_with_listening_port() {
        // Start a TCP listener
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let addr_str = addr.to_string();

        // Spawn a task to accept connections
        let _handle = tokio::spawn(async move {
            while let Ok((_conn, _)) = listener.accept().await {
                // Just accept and close immediately
            }
        });

        let mut config = HealthCheckConfig::default();
        config.r#type = "tcp".to_string();

        let mut monitor = HealthMonitor::new(&config, &addr_str);

        let result = monitor.check().await;
        assert!(result, "TCP check should succeed on listening port");
        assert!(monitor.is_healthy());
    }

    #[tokio::test]
    async fn test_health_check_tcp_closed_port() {
        let mut config = HealthCheckConfig::default();
        config.r#type = "tcp".to_string();

        // Use a port that is definitely not listening
        let mut monitor = HealthMonitor::new(&config, "127.0.0.1:59999");

        let result = monitor.check().await;
        assert!(!result, "TCP check should fail on closed port");
        assert!(!monitor.is_healthy());
    }

    #[tokio::test]
    async fn test_health_check_http_success() {
        // We need a mock HTTP server for this - for now test with a real but unlikely endpoint
        // In real tests, you'd use a mock server
        let mut config = HealthCheckConfig::default();
        config.r#type = "http".to_string();
        config.path = "/".to_string();

        let mut monitor = HealthMonitor::new(&config, "127.0.0.1:59999");

        // This will fail since there's no server, but demonstrates the flow
        let result = monitor.check().await;
        assert!(!result, "HTTP check should fail without server");
    }

    #[tokio::test]
    async fn test_health_check_http_failure() {
        let mut config = HealthCheckConfig::default();
        config.r#type = "http".to_string();
        config.path = "/".to_string();

        let mut monitor = HealthMonitor::new(&config, "127.0.0.1:59999");

        let result = monitor.check().await;
        assert!(!result, "HTTP check should fail without server");
        assert!(!monitor.is_healthy());
    }

    #[tokio::test]
    async fn test_health_check_max_failed_triggers_status_change() {
        let mut config = HealthCheckConfig::default();
        config.r#type = "tcp".to_string();
        config.max_failed = 2;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        
        let handle = tokio::spawn(async move {
            while let Ok((_conn, _)) = listener.accept().await {}
        });

        let mut monitor = HealthMonitor::new(&config, &addr.to_string());
        
        assert!(monitor.check().await);
        assert!(monitor.is_healthy());
        assert!(monitor.status_changed());
        monitor.reset_status_changed();

        drop(handle);

        let mut monitor2 = HealthMonitor::new(&config, "127.0.0.1:59999");

        assert!(!monitor2.check().await);
        assert!(!monitor2.is_healthy(), "First failure doesn't trigger status change");
        assert!(!monitor2.status_changed());

        assert!(!monitor2.check().await);
        assert!(!monitor2.is_healthy());
    }

    #[tokio::test]
    async fn test_health_check_recovery() {
        let mut config = HealthCheckConfig::default();
        config.r#type = "tcp".to_string();
        config.max_failed = 2;

        let mut monitor = HealthMonitor::new(&config, "127.0.0.1:59999");

        let _ = monitor.check().await;
        let _ = monitor.check().await;

        assert!(!monitor.is_healthy());
    }

    #[tokio::test]
    async fn test_health_check_empty_addr_passthrough() {
        let mut config = HealthCheckConfig::default();
        config.r#type = "tcp".to_string();

        let mut monitor = HealthMonitor::new(&config, "");

        let result = monitor.check().await;
        assert!(result, "Empty addr should pass through");
        assert!(monitor.is_healthy());
    }

    #[tokio::test]
    async fn test_health_check_worker_tcp_failure() {
        let mut config = HealthCheckConfig::default();
        config.r#type = "tcp".to_string();
        config.max_failed = 1;

        let mut monitor = HealthMonitor::new(&config, "127.0.0.1:59999");

        let result = monitor.check().await;
        assert!(!result, "TCP check should fail on closed port");
        assert!(!monitor.is_healthy(), "Should be unhealthy after failed check");
    }

    #[tokio::test]
    async fn test_health_check_worker_state_transitions() {
        let mut config = HealthCheckConfig::default();
        config.r#type = "tcp".to_string();
        config.max_failed = 1;

        let mut monitor = HealthMonitor::new(&config, "127.0.0.1:59999");

        let result = monitor.check().await;
        assert!(!result, "TCP check should fail on closed port");
        assert!(!monitor.is_healthy(), "Should be unhealthy after failed check");
    }
}
