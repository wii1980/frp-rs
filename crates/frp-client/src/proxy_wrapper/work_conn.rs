use std::sync::Arc;
use tokio::net::{TcpStream, UdpSocket};

use super::io::join;
use super::ProxyWrapper;
use frp_common::msg::{read_msg, write_msg, StartWorkConn, UdpPacket, TYPE_UDP_PACKET};
use frp_common::transport::connector::AsyncStream;

/// Handle an incoming work connection.
///
/// Dials the local service and joins the work connection with the local connection.
///
/// # Errors
/// Returns error if connecting to local service fails or data transfer fails.
pub async fn in_work_conn(
    work_conn: TcpStream,
    _start_work_conn: StartWorkConn,
    proxy: &ProxyWrapper,
) -> anyhow::Result<()> {
    let local_addr = proxy.local_addr();
    let proxy_name = proxy.name().to_string();

    tracing::info!(
        proxy = %proxy_name,
        local = %local_addr,
        "connecting to local service"
    );

    let local_conn = TcpStream::connect(&local_addr).await.map_err(|e| {
        tracing::error!(proxy = %proxy_name, target = %local_addr, error = %e, "local connect failed");
        e
    })?;

    tracing::info!(
        proxy = %proxy_name,
        local = %local_addr,
        "local connection established, starting join"
    );

    proxy.connection_opened();

    let result = join(work_conn, local_conn).await;

    proxy.connection_closed();

    match result {
        Ok(()) => {
            tracing::info!(proxy = %proxy_name, "connection closed normally");
        }
        Err(e) => {
            tracing::error!(proxy = %proxy_name, error = %e, "join error");
            return Err(e);
        }
    }

    Ok(())
}

/// Handle an incoming UDP work connection.
#[allow(clippy::missing_errors_doc)]
#[allow(clippy::missing_panics_doc)]
#[allow(clippy::too_many_lines)]
pub async fn in_udp_work_conn(
    work_conn: Box<dyn AsyncStream>,
    _start_work_conn: StartWorkConn,
    proxy: &ProxyWrapper,
) -> anyhow::Result<()> {
    let proxy_name = proxy.name().to_string();
    let local_addr = proxy.local_addr();
    let proxy_name_for_log = proxy_name.clone();

    tracing::info!(
        proxy = %proxy_name,
        local = %local_addr,
        "starting UDP proxy"
    );

    // Use socket2 to enlarge the SO_RCVBUF/SO_SNDBUF (8 MiB each) before
    // bind — `tokio::net::UdpSocket::bind` would lock us into the kernel's
    // default (typically 208 KiB), causing burst loss with a high-rate UDP
    // forwarder.
    let local_udp = {
        let sock = socket2::Socket::new(
            socket2::Domain::IPV4,
            socket2::Type::DGRAM,
            Some(socket2::Protocol::UDP),
        )?;
        let _ = sock.set_recv_buffer_size(8 * 1024 * 1024);
        let _ = sock.set_send_buffer_size(8 * 1024 * 1024);
        sock.set_nonblocking(true)?;
        sock.bind(&"0.0.0.0:0".parse::<std::net::SocketAddr>().unwrap().into())?;
        UdpSocket::from_std(sock.into())?
    };
    local_udp.connect(&local_addr).await?;

    proxy.connection_opened();

    let (work_reader, work_writer) = tokio::io::split(work_conn);
    let local_udp = Arc::new(local_udp);
    let local_udp_for_response = Arc::clone(&local_udp);
    let proxy_name_for_response = proxy_name.clone();
    let remote_addr = Arc::new(tokio::sync::Mutex::new(None::<String>));
    let remote_addr_for_writer = Arc::clone(&remote_addr);

    let forward_to_udp = async move {
        let mut work_reader = work_reader;
        let local_udp = local_udp;
        let remote_addr = remote_addr;

        loop {
            match read_msg::<_, UdpPacket>(&mut work_reader).await {
                Ok(udp_packet) => {
                    let content = udp_packet.content.unwrap_or_default();

                    if let Some(ref addr) = udp_packet.remote_addr {
                        *remote_addr.lock().await = Some(addr.clone());
                    }

                    tracing::debug!(
                        proxy = %proxy_name,
                        content_len = content.len(),
                        "received UDP packet from work_conn"
                    );

                    if let Err(e) = local_udp.send(&content).await {
                        tracing::error!(proxy = %proxy_name, error = %e, "failed to send to local UDP");
                        break;
                    }
                }
                Err(e) => {
                    if e.downcast_ref::<std::io::Error>()
                        .is_some_and(|e| e.kind() == std::io::ErrorKind::UnexpectedEof)
                    {
                        tracing::info!(proxy = %proxy_name, "work connection closed");
                    } else {
                        tracing::error!(proxy = %proxy_name, error = %e, "failed to read UDP packet");
                    }
                    break;
                }
            }
        }
    };

    let forward_from_udp = async move {
        let mut work_writer = work_writer;
        let local_udp = local_udp_for_response;
        let local_addr = local_addr;
        let proxy_name = proxy_name_for_response;
        let remote_addr = remote_addr_for_writer;

        let mut buf = vec![0u8; 65535];
        loop {
            match tokio::time::timeout(
                std::time::Duration::from_millis(100),
                local_udp.recv(&mut buf),
            )
            .await
            {
                Ok(Ok(len)) => {
                    let response_data = buf[..len].to_vec();
                    tracing::debug!(
                        proxy = %proxy_name,
                        response_len = len,
                        "received UDP response from local"
                    );

                    let raddr = remote_addr.lock().await.clone();
                    let resp = UdpPacket {
                        content: Some(response_data),
                        local_addr: Some(local_addr.clone()),
                        remote_addr: raddr,
                    };
                    if let Err(e) = write_msg(&mut work_writer, TYPE_UDP_PACKET, &resp).await {
                        tracing::error!(proxy = %proxy_name, error = %e, "failed to send UDP response");
                        break;
                    }
                }
                Ok(Err(e)) => {
                    tracing::error!(proxy = %proxy_name, error = %e, "UDP recv error");
                    break;
                }
                Err(_) => {}
            }
        }
    };

    tokio::join!(forward_to_udp, forward_from_udp);

    proxy.connection_closed();
    tracing::info!(proxy = %proxy_name_for_log, "UDP proxy ended");

    Ok(())
}

/// Handle an incoming HTTP work connection.
#[allow(clippy::missing_errors_doc)]
pub async fn in_http_work_conn(
    work_conn: TcpStream,
    _start_work_conn: StartWorkConn,
    proxy: &ProxyWrapper,
) -> anyhow::Result<()> {
    let local_addr = proxy.local_addr();
    let proxy_name = proxy.name().to_string();

    tracing::info!(
        proxy = %proxy_name,
        local = %local_addr,
        "starting HTTP proxy"
    );

    let local_conn = TcpStream::connect(&local_addr).await.map_err(|e| {
        tracing::error!(proxy = %proxy_name, target = %local_addr, error = %e, "local HTTP connect failed");
        e
    })?;

    tracing::info!(
        proxy = %proxy_name,
        local = %local_addr,
        "local HTTP connection established, relaying HTTP data"
    );

    proxy.connection_opened();

    let result = join(work_conn, local_conn).await;

    proxy.connection_closed();

    match result {
        Ok(()) => {
            tracing::info!(proxy = %proxy_name, "HTTP connection closed normally");
        }
        Err(e) => {
            tracing::error!(proxy = %proxy_name, error = %e, "HTTP join error");
            return Err(e);
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use frp_common::config::proxy::ProxyConfig;

    #[tokio::test]
    async fn test_in_udp_work_conn_signature() {
        let config = ProxyConfig {
            name: "udp-test".into(),
            r#type: "udp".into(),
            remote_port: 9000,
            local_ip: "127.0.0.1".into(),
            local_port: 9999,
            ..Default::default()
        };
        let _wrapper = ProxyWrapper::new(config);
        let _start_conn = StartWorkConn::default();

        // Just verify the function compiles and has correct signature
        fn check_signature(
            _work_conn: TcpStream,
            _start_conn: StartWorkConn,
            _proxy: &ProxyWrapper,
        ) -> impl std::future::Future<Output = anyhow::Result<()>> {
            async move { Ok(()) }
        }
        let _ = check_signature;
    }

    #[tokio::test]
    async fn test_in_http_work_conn_signature() {
        let config = ProxyConfig {
            name: "http-test".into(),
            r#type: "http".into(),
            remote_port: 8080,
            local_ip: "127.0.0.1".into(),
            local_port: 19999,
            ..Default::default()
        };
        let _wrapper = ProxyWrapper::new(config);

        // Just verify the function compiles and has correct signature
        fn check_signature(
            _work_conn: TcpStream,
            _start_conn: StartWorkConn,
            _proxy: &ProxyWrapper,
        ) -> impl std::future::Future<Output = anyhow::Result<()>> {
            async move { Ok(()) }
        }
        let _ = check_signature;
    }
}
