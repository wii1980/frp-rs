use frp_common::msg;
use frp_common::transport::connector::AsyncStream;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex};

/// Outbound message queued by proxy runners to be written on the control
/// connection by its writer task.
#[derive(Debug, Clone)]
pub enum OutMsg {
    ReqWorkConn,
}

pub struct Control {
    pub run_id: String,
    pub user: String,
    pub client_id: String,
    pub login_msg: msg::Login,
    pub proxy_ports: std::collections::HashMap<String, u16>,

    msg_tx: mpsc::UnboundedSender<OutMsg>,

    work_conn_tx: mpsc::UnboundedSender<Box<dyn AsyncStream>>,

    work_conn_rx: Arc<Mutex<mpsc::UnboundedReceiver<Box<dyn AsyncStream>>>>,
}

impl Control {
    #[must_use]
    pub fn new(
        login: msg::Login,
        msg_tx: mpsc::UnboundedSender<OutMsg>,
        work_conn_tx: mpsc::UnboundedSender<Box<dyn AsyncStream>>,
        work_conn_rx: mpsc::UnboundedReceiver<Box<dyn AsyncStream>>,
    ) -> Self {
        Self {
            run_id: login.run_id.clone().unwrap_or_default(),
            user: login.user.clone().unwrap_or_default(),
            client_id: login.client_id.clone().unwrap_or_default(),
            login_msg: login,
            proxy_ports: std::collections::HashMap::new(),
            msg_tx,
            work_conn_tx,
            work_conn_rx: Arc::new(Mutex::new(work_conn_rx)),
        }
    }

    pub fn add_proxy_port(&mut self, proxy_name: String, port: u16) {
        self.proxy_ports.insert(proxy_name, port);
    }

    pub fn remove_proxy_port(&mut self, proxy_name: &str) -> Option<u16> {
        self.proxy_ports.remove(proxy_name)
    }

    /// Request a new work connection from the client.
    ///
    /// # Errors
    /// Returns error if the outbound channel is closed (control gone).
    pub fn request_work_conn(&self) -> Result<(), String> {
        self.msg_tx
            .send(OutMsg::ReqWorkConn)
            .map_err(|e| e.to_string())
    }

    /// Deliver a newly-accepted work connection to this control.
    ///
    /// # Errors
    /// Returns error if the receiver side has been dropped.
    pub fn deliver_work_conn(&self, stream: impl AsyncStream + 'static) -> Result<(), String> {
        self.work_conn_tx
            .send(Box::new(stream))
            .map_err(|e| e.to_string())
    }

    #[must_use]
    pub fn work_conn_receiver(&self) -> Arc<Mutex<mpsc::UnboundedReceiver<Box<dyn AsyncStream>>>> {
        self.work_conn_rx.clone()
    }

    #[cfg(test)]
    #[must_use]
    pub fn new_for_tests(login: msg::Login) -> Self {
        let (msg_tx, _) = mpsc::unbounded_channel();
        let (work_tx, work_rx) = mpsc::unbounded_channel();
        Self::new(login, msg_tx, work_tx, work_rx)
    }
}
