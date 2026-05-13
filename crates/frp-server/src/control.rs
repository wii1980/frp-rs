use crossbeam::queue::SegQueue;
use frp_common::msg;
use frp_common::transport::connector::AsyncStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, Notify};

/// Outbound message queued by proxy runners to be written on the control
/// connection by its writer task.
#[derive(Debug, Clone)]
pub enum OutMsg {
    ReqWorkConn,
}

pub struct WorkConnPool {
    /// 无锁连接队列
    pool: SegQueue<Box<dyn AsyncStream>>,
    /// 通知等待者有新连接到达
    notify: Notify,
}

impl Default for WorkConnPool {
    fn default() -> Self {
        Self::new()
    }
}

impl WorkConnPool {
    #[must_use]
    pub fn new() -> Self {
        Self {
            pool: SegQueue::new(),
            notify: Notify::new(),
        }
    }

    pub fn deliver(&self, conn: Box<dyn AsyncStream>) {
        self.pool.push(conn);
        self.notify.notify_one();
    }

    #[must_use]
    pub async fn take(&self, timeout: Duration) -> Option<Box<dyn AsyncStream>> {
        // Fast path: try to pop without waiting.
        if let Some(conn) = self.pool.pop() {
            return Some(conn);
        }

        // Wait with timeout.  Loop on notification because `notify_one()`
        // may wake multiple waiters racing for the same single connection;
        // each loser must re-register its interest and wait again.
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return None;
            }

            tokio::select! {
                () = self.notify.notified() => {
                    if let Some(conn) = self.pool.pop() {
                        return Some(conn);
                    }
                    // Spurious wakeup or another waiter took the connection —
                    // loop back and re-register for the next notification.
                }
                () = tokio::time::sleep(remaining) => {
                    return None;
                }
            }
        }
    }

    #[must_use]
    pub fn len(&self) -> u32 {
        u32::try_from(self.pool.len()).unwrap_or(u32::MAX)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[derive(Clone)]
pub struct Control {
    pub run_id: String,
    pub user: String,
    pub client_id: String,
    pub login_msg: msg::Login,
    proxy_ports: std::collections::HashMap<String, u16>,
    pub pool_count: i32,

    msg_tx: mpsc::UnboundedSender<OutMsg>,

    pool: Arc<WorkConnPool>,

    /// Serialises concurrent `replenish_pool` callers so that only
    /// one goroutine at a time sends the replenish batch.
    replenishing: Arc<AtomicBool>,
}

impl Control {
    #[must_use]
    pub fn new(login: msg::Login, msg_tx: mpsc::UnboundedSender<OutMsg>) -> Self {
        let pool_count = login.pool_count.unwrap_or(0);
        Self {
            run_id: login.run_id.clone().unwrap_or_default(),
            user: login.user.clone().unwrap_or_default(),
            client_id: login.client_id.clone().unwrap_or_default(),
            login_msg: login,
            proxy_ports: std::collections::HashMap::new(),
            pool_count,
            msg_tx,
            pool: Arc::new(WorkConnPool::new()),
            replenishing: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn add_proxy_port(&mut self, proxy_name: String, port: u16) {
        self.proxy_ports.insert(proxy_name, port);
    }

    pub fn remove_proxy_port(&mut self, proxy_name: &str) -> Option<u16> {
        self.proxy_ports.remove(proxy_name)
    }

    #[must_use]
    pub fn proxy_count(&self) -> usize {
        self.proxy_ports.len()
    }

    /// # Errors
    /// Returns error if the outbound channel is closed (control gone).
    pub fn request_work_conn(&self) -> Result<(), String> {
        self.msg_tx
            .send(OutMsg::ReqWorkConn)
            .map_err(|e| e.to_string())
    }

    /// Replenish the work connection pool after a connection has been taken.
    ///
    /// Only the first concurrent caller sends the batch — later callers skip
    /// because the first batch already requests enough to refill the pool.
    /// Without this guard, N concurrent consumers would each send
    /// `pool_count` `ReqWorkConn`, flooding the control channel with N ×
    /// `pool_count` messages (e.g. 200 × 200 = 40 000).
    pub fn replenish_pool(&self) {
        if self.replenishing.swap(true, Ordering::Acquire) {
            return;
        }

        let capacity = u32::try_from(self.pool_count).unwrap_or(0);
        let current = self.pool.len();
        let n = capacity.saturating_sub(current);
        for _ in 0..n {
            if self.msg_tx.send(OutMsg::ReqWorkConn).is_err() {
                tracing::debug!("replenish_pool: control channel closed");
                break;
            }
        }

        self.replenishing.store(false, Ordering::Release);
    }

    /// Pre-fill the pool with the configured number of work connections.
    /// Called once after login to establish initial warm connections.
    pub fn prefetch_pool(&self) {
        for _ in 0..self.pool_count {
            if self.msg_tx.send(OutMsg::ReqWorkConn).is_err() {
                break;
            }
        }
    }

    #[must_use]
    pub fn pool(&self) -> &Arc<WorkConnPool> {
        &self.pool
    }

    #[cfg(test)]
    #[must_use]
    pub fn new_for_tests(login: msg::Login) -> Self {
        let (msg_tx, _) = mpsc::unbounded_channel();
        Self::new(login, msg_tx)
    }
}
