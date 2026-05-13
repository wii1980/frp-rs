use anyhow::{Context, Result};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_tungstenite::{accept_async, connect_async, MaybeTlsStream, WebSocketStream};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

pub type WsStream<S> = WebSocketStream<S>;

/// Accept a WebSocket connection from a raw TCP/TLS stream.
///
/// # Errors
/// Returns error if the WebSocket handshake fails.
pub async fn accept_websocket<S>(stream: S) -> Result<WsStream<S>>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    accept_async(stream)
        .await
        .context("websocket accept handshake failed")
}

/// Connect to a WebSocket server.
///
/// # Errors
/// Returns error if the connection or handshake fails.
pub async fn connect_websocket(url: &str) -> Result<WsStream<MaybeTlsStream<tokio::net::TcpStream>>> {
    let request = url
        .into_client_request()
        .context("invalid websocket url")?;

    let (ws_stream, _) = connect_async(request)
        .await
        .context("websocket connect failed")?;

    Ok(ws_stream)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_connect_websocket_invalid_url() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let result = rt.block_on(connect_websocket("not-a-valid-url"));
        assert!(result.is_err());
    }

    #[test]
    fn test_connect_websocket_connection_refused() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        let result = rt.block_on(connect_websocket("ws://127.0.0.1:1"));
        assert!(result.is_err());
    }
}
