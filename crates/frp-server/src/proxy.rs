use tokio::io::{AsyncRead, AsyncWrite};

/// Bidirectional data copy between two streams.
///
/// # Errors
/// Returns error if either direction fails (excluding normal EOF).
pub async fn join<A, B>(a: A, b: B) -> anyhow::Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let (mut a_reader, mut a_writer) = tokio::io::split(a);
    let (mut b_reader, mut b_writer) = tokio::io::split(b);

    let a_to_b = tokio::io::copy(&mut a_reader, &mut b_writer);
    let b_to_a = tokio::io::copy(&mut b_reader, &mut a_writer);

    let (a_result, b_result) = tokio::join!(a_to_b, b_to_a);

    match (a_result, b_result) {
        (Ok(_), Ok(_)) => Ok(()),
        (Err(e), _) | (_, Err(e)) => {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                Ok(())
            } else {
                Err(e.into())
            }
        }
    }
}

/// TCP proxy that listens on a port and forwards connections.
pub struct TcpProxy {
    local_ip: String,
    local_port: i32,
    remote_port: i32,
    name: String,
}

impl TcpProxy {
    #[must_use]
    pub fn new(name: String, local_ip: String, local_port: i32, remote_port: i32) -> Self {
        Self { local_ip, local_port, remote_port, name }
    }

    /// Start listening on the remote port and forwarding to local service.
    ///
    /// # Errors
    /// Returns error if bind or connection handling fails.
    pub async fn run(&self) -> anyhow::Result<()> {
        let listen_addr = format!("0.0.0.0:{}", self.remote_port);
        let listener = tokio::net::TcpListener::bind(&listen_addr).await?;

        tracing::info!(
            proxy = %self.name,
            listen = %listen_addr,
            target = %format!("{}:{}", self.local_ip, self.local_port),
            "tcp proxy listening"
        );

        loop {
            let (client_conn, peer_addr) = listener.accept().await?;
            tracing::info!(proxy = %self.name, peer = %peer_addr, "accepted");

            let target_addr = format!("{}:{}", self.local_ip, self.local_port);
            let proxy_name = self.name.clone();

            tokio::spawn(async move {
                match tokio::net::TcpStream::connect(&target_addr).await {
                    Ok(local_conn) => {
                        if let Err(e) = join(client_conn, local_conn).await {
                            tracing::error!(proxy = %proxy_name, error = %e, "join error");
                        }
                    }
                    Err(e) => {
                        tracing::error!(proxy = %proxy_name, target = %target_addr, error = %e, "connect failed");
                    }
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tcp_proxy_new() {
        let proxy = TcpProxy::new("ssh".into(), "127.0.0.1".into(), 22, 6000);
        assert_eq!(proxy.name, "ssh");
        assert_eq!(proxy.local_ip, "127.0.0.1");
        assert_eq!(proxy.local_port, 22);
        assert_eq!(proxy.remote_port, 6000);
    }
}
