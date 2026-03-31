use tokio::sync::mpsc;
use frp_common::msg;

pub struct Control {
    pub run_id: String,
    pub user: String,
    pub client_id: String,
    pub login_msg: msg::Login,
    work_conn_tx: mpsc::UnboundedSender<()>,
    work_conn_rx: mpsc::UnboundedReceiver<()>,
}

impl Control {
    #[must_use]
    pub fn new(login: msg::Login) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        Self {
            run_id: login.run_id.clone().unwrap_or_default(),
            user: login.user.clone().unwrap_or_default(),
            client_id: login.client_id.clone().unwrap_or_default(),
            login_msg: login,
            work_conn_tx: tx,
            work_conn_rx: rx,
        }
    }

    /// # Errors
    /// Returns error if channel is closed.
    pub fn send_work_conn_request(&self) -> Result<(), String> {
        self.work_conn_tx.send(()).map_err(|e| e.to_string())
    }

    pub async fn recv_work_conn_request(&mut self) -> Option<()> {
        self.work_conn_rx.recv().await
    }
}
