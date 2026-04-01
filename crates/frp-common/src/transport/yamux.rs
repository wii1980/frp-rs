use anyhow::Result;
use futures_util::stream::StreamExt;
use tokio_yamux::{Config, Session, StreamHandle};

pub type YamuxStream = StreamHandle;

#[must_use]
pub fn new_config() -> Config {
    Config::default()
}

pub struct YamuxSession {
    control: tokio_yamux::Control,
    session: Session<tokio::io::DuplexStream>,
}

impl YamuxSession {
    pub fn control(&mut self) -> &mut tokio_yamux::Control {
        &mut self.control
    }

    #[must_use]
    pub fn into_session(self) -> Session<tokio::io::DuplexStream> {
        self.session
    }
}

#[must_use]
pub fn new_client_session(
    stream: tokio::io::DuplexStream,
    config: Option<Config>,
) -> YamuxSession {
    let config = config.unwrap_or_default();
    let session = Session::new_client(stream, config);
    let control = session.control();
    YamuxSession { control, session }
}

#[must_use]
pub fn new_server_session(
    stream: tokio::io::DuplexStream,
    config: Option<Config>,
) -> YamuxSession {
    let config = config.unwrap_or_default();
    let session = Session::new_server(stream, config);
    let control = session.control();
    YamuxSession { control, session }
}

/// Open a new multiplexed stream.
///
/// # Errors
/// Returns error if the yamux session fails to open a stream.
pub async fn open_stream(session: &mut YamuxSession) -> Result<YamuxStream> {
    session
        .control
        .open_stream()
        .await
        .map_err(|e| anyhow::anyhow!("yamux open_stream: {e}"))
}

/// Accept an incoming multiplexed stream.
///
/// # Errors
/// Returns error if the yamux session is closed or stream fails.
pub async fn accept_stream(session: &mut YamuxSession) -> Result<YamuxStream> {
    let stream = session
        .session
        .next()
        .await
        .ok_or_else(|| anyhow::anyhow!("yamux session closed"))?;
    stream.map_err(|e| anyhow::anyhow!("yamux accept_stream: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_yamux_config_creation() {
        let config = new_config();
        let _: Config = config;
    }
}
