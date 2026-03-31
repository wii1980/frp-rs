use tokio::io::{AsyncRead, AsyncWrite};
use tokio_tungstenite::{accept_async, connect_async, MaybeTlsStream, WebSocketStream};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

pub type WsStream<S> = WebSocketStream<S>;

/// Accept a WebSocket connection from a raw TCP/TLS stream.
///
/// # Errors
/// Returns error string if the WebSocket handshake fails.
pub async fn accept_websocket<S>(stream: S) -> Result<WsStream<S>, String>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    accept_async(stream).await.map_err(|e| e.to_string())
}

/// Connect to a WebSocket server.
///
/// # Errors
/// Returns error string if the connection or handshake fails.
pub async fn connect_websocket(url: &str) -> Result<WsStream<MaybeTlsStream<tokio::net::TcpStream>>, String> {
    let request = url.into_client_request()
        .map_err(|e| format!("invalid websocket url: {e}"))?;

    let (ws_stream, _) = connect_async(request).await
        .map_err(|e| format!("websocket connect failed: {e}"))?;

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
