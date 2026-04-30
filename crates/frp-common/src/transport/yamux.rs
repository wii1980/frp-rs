use anyhow::Result;
use futures_util::stream::StreamExt;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_yamux::{Config, Session, StreamHandle};

pub type YamuxStream = StreamHandle;

/// Default maximum stream window size — 16 MB for higher throughput.
/// Larger windows allow more in-flight data per yamux stream, reducing
/// flow-control stalls during bulk transfers.
pub const DEFAULT_MAX_STREAM_WINDOW_SIZE: u32 = 16 * 1024 * 1024;

/// Accept backlog: number of pending sub-streams the server side will buffer
/// before back-pressuring the peer.  The library default (256) is too low for
/// high-fan-in workloads; bump to 1024 to better match the connection-pool /
/// LB scenarios common in frp.
pub const DEFAULT_ACCEPT_BACKLOG: usize = 1024;

/// Maximum concurrent streams.  Default is 65535; we set it explicitly to
/// document the limit.
pub const DEFAULT_MAX_STREAM_COUNT: usize = 65535;

#[must_use]
pub fn new_config() -> Config {
    Config {
        max_stream_window_size: DEFAULT_MAX_STREAM_WINDOW_SIZE,
        accept_backlog: DEFAULT_ACCEPT_BACKLOG,
        max_stream_count: DEFAULT_MAX_STREAM_COUNT,
        ..Config::default()
    }
}

pub struct YamuxSession<T> {
    control: tokio_yamux::Control,
    session: Session<T>,
}

impl<T: AsyncRead + AsyncWrite + Unpin> YamuxSession<T> {
    pub fn control(&mut self) -> &mut tokio_yamux::Control {
        &mut self.control
    }

    #[must_use]
    pub fn into_session(self) -> Session<T> {
        self.session
    }
}

#[must_use]
pub fn new_client_session<T: AsyncRead + AsyncWrite + Unpin>(
    stream: T,
    config: Option<Config>,
) -> YamuxSession<T> {
    let config = config.unwrap_or_else(new_config);
    let session = Session::new_client(stream, config);
    let control = session.control();
    YamuxSession { control, session }
}

#[must_use]
pub fn new_server_session<T: AsyncRead + AsyncWrite + Unpin>(
    stream: T,
    config: Option<Config>,
) -> YamuxSession<T> {
    let config = config.unwrap_or_else(new_config);
    let session = Session::new_server(stream, config);
    let control = session.control();
    YamuxSession { control, session }
}

/// Open a new multiplexed stream.
///
/// # Errors
/// Returns error if the yamux session fails to open a stream.
pub async fn open_stream<T: AsyncRead + AsyncWrite + Unpin>(
    session: &mut YamuxSession<T>,
) -> Result<YamuxStream> {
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
pub async fn accept_stream<T: AsyncRead + AsyncWrite + Unpin>(
    session: &mut YamuxSession<T>,
) -> Result<YamuxStream> {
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
