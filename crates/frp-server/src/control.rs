use frp_common::msg;
use frp_common::transport::connector::AsyncStream;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, Mutex, oneshot};

/// Outbound message queued by proxy runners to be written on the control
/// connection by its writer task.
#[derive(Debug, Clone)]
pub enum OutMsg {
    ReqWorkConn,
}

pub struct WorkConnPool {
    pool: Mutex<Vec<Box<dyn AsyncStream>>>,
    waiters: Mutex<Vec<oneshot::Sender<Box<dyn AsyncStream>>>>,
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
            pool: Mutex::new(Vec::new()),
            waiters: Mutex::new(Vec::new()),
        }
    }

    pub async fn deliver(&self, conn: Box<dyn AsyncStream>) {
        let mut waiters = self.waiters.lock().await;
        while let Some(tx) = waiters.pop() {
            if !tx.is_closed() {
                drop(waiters);
                let _ = tx.send(conn);
                return;
            }
        }
        drop(waiters);
        self.pool.lock().await.push(conn);
    }

    #[must_use]
    pub async fn take(&self, timeout: Duration) -> Option<Box<dyn AsyncStream>> {
        if let Some(conn) = self.pool.lock().await.pop() {
            return Some(conn);
        }

        let (tx, rx) = oneshot::channel();
        self.waiters.lock().await.push(tx);
        tokio::time::timeout(timeout, rx).await.ok()?.ok()
    }
}

pub struct Control {
    pub run_id: String,
    pub user: String,
    pub client_id: String,
    pub login_msg: msg::Login,
    pub proxy_ports: std::collections::HashMap<String, u16>,

    msg_tx: mpsc::UnboundedSender<OutMsg>,

    pool: Arc<WorkConnPool>,
}

impl Control {
    #[must_use]
    pub fn new(login: msg::Login, msg_tx: mpsc::UnboundedSender<OutMsg>) -> Self {
        Self {
            run_id: login.run_id.clone().unwrap_or_default(),
            user: login.user.clone().unwrap_or_default(),
            client_id: login.client_id.clone().unwrap_or_default(),
            login_msg: login,
            proxy_ports: std::collections::HashMap::new(),
            msg_tx,
            pool: Arc::new(WorkConnPool::new()),
        }
    }

    pub fn add_proxy_port(&mut self, proxy_name: String, port: u16) {
        self.proxy_ports.insert(proxy_name, port);
    }

    pub fn remove_proxy_port(&mut self, proxy_name: &str) -> Option<u16> {
        self.proxy_ports.remove(proxy_name)
    }

    /// # Errors
    /// Returns error if the outbound channel is closed (control gone).
    pub fn request_work_conn(&self) -> Result<(), String> {
        self.msg_tx
            .send(OutMsg::ReqWorkConn)
            .map_err(|e| e.to_string())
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
