use tokio::sync::mpsc;

/// Events emitted by the frp client.
#[derive(Debug, Clone)]
pub enum Event {
    /// Proxy started successfully.
    ProxyStarted {
        name: String,
    },
    /// Proxy closed by server or client.
    ProxyClosed {
        name: String,
    },
    /// Proxy failed to start or crashed.
    ProxyFailed {
        name: String,
        error: String,
    },
    /// Control connection to server lost.
    ConnectionLost,
    /// Control connection to server restored.
    ConnectionRestored,
    /// Configuration reloaded.
    ConfigReloaded,
}

impl Event {
    #[must_use]
    pub fn proxy_started(name: impl Into<String>) -> Self {
        Self::ProxyStarted { name: name.into() }
    }

    #[must_use]
    pub fn proxy_closed(name: impl Into<String>) -> Self {
        Self::ProxyClosed { name: name.into() }
    }

    #[must_use]
    pub fn proxy_failed(name: impl Into<String>, error: impl Into<String>) -> Self {
        Self::ProxyFailed {
            name: name.into(),
            error: error.into(),
        }
    }

    #[must_use]
    pub fn connection_lost() -> Self {
        Self::ConnectionLost
    }

    #[must_use]
    pub fn connection_restored() -> Self {
        Self::ConnectionRestored
    }

    #[must_use]
    pub fn config_reloaded() -> Self {
        Self::ConfigReloaded
    }
}

/// Handler trait for processing events.
pub trait EventHandler: Send {
    /// Handle an event.
    ///
    /// # Errors
    /// Returns error if handling fails.
    fn handle(&mut self, event: Event) -> impl std::future::Future<Output = anyhow::Result<()>> + Send;
}

impl<T: EventHandler + Send> EventHandler for &mut T {
    async fn handle(&mut self, event: Event) -> anyhow::Result<()> {
        (**self).handle(event).await
    }
}

/// Event handler that logs all events.
#[derive(Debug, Default)]
pub struct LogEventHandler;

impl LogEventHandler {
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

impl EventHandler for LogEventHandler {
    async fn handle(&mut self, event: Event) -> anyhow::Result<()> {
        match event {
            Event::ProxyStarted { name } => {
                tracing::info!(proxy = %name, "proxy started");
            }
            Event::ProxyClosed { name } => {
                tracing::info!(proxy = %name, "proxy closed");
            }
            Event::ProxyFailed { name, error } => {
                tracing::error!(proxy = %name, error = %error, "proxy failed");
            }
            Event::ConnectionLost => {
                tracing::warn!("connection to server lost");
            }
            Event::ConnectionRestored => {
                tracing::info!("connection to server restored");
            }
            Event::ConfigReloaded => {
                tracing::info!("configuration reloaded");
            }
        }
        Ok(())
    }
}

/// Create an event sender and receiver pair.
#[must_use]
pub fn channel() -> (mpsc::UnboundedSender<Event>, mpsc::UnboundedReceiver<Event>) {
    mpsc::unbounded_channel()
}

/// Event sender that can be cloned and sent to tasks.
#[derive(Debug, Clone)]
pub struct EventSender {
    inner: mpsc::UnboundedSender<Event>,
}

impl EventSender {
    /// Send an event.
    ///
    /// # Errors
    /// Returns error if send fails.
    pub fn send(&self, event: Event) -> anyhow::Result<()> {
        self.inner
            .send(event)
            .map_err(|e| anyhow::anyhow!("failed to send event: {e}"))
    }

    /// Send a proxy started event.
    ///
    /// # Errors
    /// Returns error if send fails.
    pub fn proxy_started(&self, name: impl Into<String>) -> anyhow::Result<()> {
        self.send(Event::proxy_started(name))
    }

    /// Send a proxy closed event.
    ///
    /// # Errors
    /// Returns error if send fails.
    pub fn proxy_closed(&self, name: impl Into<String>) -> anyhow::Result<()> {
        self.send(Event::proxy_closed(name))
    }

    /// Send a proxy failed event.
    ///
    /// # Errors
    /// Returns error if send fails.
    pub fn proxy_failed(
        &self,
        name: impl Into<String>,
        error: impl Into<String>,
    ) -> anyhow::Result<()> {
        self.send(Event::proxy_failed(name, error))
    }

    /// Send a connection lost event.
    ///
    /// # Errors
    /// Returns error if send fails.
    pub fn connection_lost(&self) -> anyhow::Result<()> {
        self.send(Event::connection_lost())
    }

    /// Send a connection restored event.
    ///
    /// # Errors
    /// Returns error if send fails.
    pub fn connection_restored(&self) -> anyhow::Result<()> {
        self.send(Event::connection_restored())
    }

    /// Send a config reloaded event.
    ///
    /// # Errors
    /// Returns error if send fails.
    pub fn config_reloaded(&self) -> anyhow::Result<()> {
        self.send(Event::config_reloaded())
    }
}

impl From<mpsc::UnboundedSender<Event>> for EventSender {
    fn from(inner: mpsc::UnboundedSender<Event>) -> Self {
        Self { inner }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_event_proxy_started() {
        let event = Event::proxy_started("test-proxy");
        match event {
            Event::ProxyStarted { name } => {
                assert_eq!(name, "test-proxy");
            }
            _ => panic!("expected ProxyStarted"),
        }
    }

    #[test]
    fn test_event_proxy_closed() {
        let event = Event::proxy_closed("test-proxy");
        match event {
            Event::ProxyClosed { name } => {
                assert_eq!(name, "test-proxy");
            }
            _ => panic!("expected ProxyClosed"),
        }
    }

    #[test]
    fn test_event_proxy_failed() {
        let event = Event::proxy_failed("test-proxy", "connection refused");
        match event {
            Event::ProxyFailed { name, error } => {
                assert_eq!(name, "test-proxy");
                assert_eq!(error, "connection refused");
            }
            _ => panic!("expected ProxyFailed"),
        }
    }

    #[test]
    fn test_event_connection_lost() {
        let event = Event::connection_lost();
        match event {
            Event::ConnectionLost => {}
            _ => panic!("expected ConnectionLost"),
        }
    }

    #[test]
    fn test_event_connection_restored() {
        let event = Event::connection_restored();
        match event {
            Event::ConnectionRestored => {}
            _ => panic!("expected ConnectionRestored"),
        }
    }

    #[test]
    fn test_event_config_reloaded() {
        let event = Event::config_reloaded();
        match event {
            Event::ConfigReloaded => {}
            _ => panic!("expected ConfigReloaded"),
        }
    }

    #[tokio::test]
    async fn test_log_event_handler_proxy_started() {
        let mut handler = LogEventHandler::new();
        handler
            .handle(Event::proxy_started("test-proxy"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_log_event_handler_proxy_closed() {
        let mut handler = LogEventHandler::new();
        handler
            .handle(Event::proxy_closed("test-proxy"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_log_event_handler_proxy_failed() {
        let mut handler = LogEventHandler::new();
        handler
            .handle(Event::proxy_failed("test-proxy", "error"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_log_event_handler_connection_lost() {
        let mut handler = LogEventHandler::new();
        handler.handle(Event::connection_lost()).await.unwrap();
    }

    #[tokio::test]
    async fn test_log_event_handler_connection_restored() {
        let mut handler = LogEventHandler::new();
        handler
            .handle(Event::connection_restored())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_log_event_handler_config_reloaded() {
        let mut handler = LogEventHandler::new();
        handler.handle(Event::config_reloaded()).await.unwrap();
    }

    #[tokio::test]
    async fn test_event_sender_proxy_started() {
        let (sender, _receiver) = channel();
        let sender: EventSender = sender.into();
        sender.proxy_started("test-proxy").unwrap();
    }

    #[tokio::test]
    async fn test_event_sender_proxy_closed() {
        let (sender, _receiver) = channel();
        let sender: EventSender = sender.into();
        sender.proxy_closed("test-proxy").unwrap();
    }

    #[tokio::test]
    async fn test_event_sender_proxy_failed() {
        let (sender, _receiver) = channel();
        let sender: EventSender = sender.into();
        sender.proxy_failed("test-proxy", "error").unwrap();
    }

    #[tokio::test]
    async fn test_event_sender_connection_lost() {
        let (sender, _receiver) = channel();
        let sender: EventSender = sender.into();
        sender.connection_lost().unwrap();
    }

    #[tokio::test]
    async fn test_event_sender_connection_restored() {
        let (sender, _receiver) = channel();
        let sender: EventSender = sender.into();
        sender.connection_restored().unwrap();
    }

    #[tokio::test]
    async fn test_event_sender_config_reloaded() {
        let (sender, _receiver) = channel();
        let sender: EventSender = sender.into();
        sender.config_reloaded().unwrap();
    }

    #[tokio::test]
    async fn test_event_channel() {
        let (sender, mut receiver) = channel();
        let sender: EventSender = sender.into();
        sender.proxy_started("test-proxy").unwrap();

        let event = receiver.recv().await.unwrap();
        match event {
            Event::ProxyStarted { name } => {
                assert_eq!(name, "test-proxy");
            }
            _ => panic!("expected ProxyStarted"),
        }
    }

    #[test]
    fn test_event_sender_clone() {
        let (sender, _receiver) = channel();
        let sender: EventSender = sender.into();
        let _clone = sender.clone();
    }
}