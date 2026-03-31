use tokio::io::{AsyncRead, AsyncWrite};
use tokio_tungstenite::{accept_async, WebSocketStream};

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
