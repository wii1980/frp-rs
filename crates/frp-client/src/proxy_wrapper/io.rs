use frp_common::transport::{GoCompatCryptoReader, GoCompatCryptoWriter, SnappyReader, SnappyWriter};
use tokio::io::{AsyncRead, AsyncWrite, BufReader, BufWriter};

const BUF_CAPACITY: usize = 256 * 1024;  // 256KB buffer capacity
const COPY_BUF_SIZE: usize = 256 * 1024;  // 256KB copy buffer size

/// Treat these IO error kinds as a normal peer-closed outcome rather than a
/// failure. Both sides closing at slightly different moments (e.g. RST after
/// FIN) is routine for a bidirectional proxy.
fn is_normal_eof(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::UnexpectedEof
            | std::io::ErrorKind::BrokenPipe
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::NotConnected
    )
}

/// Bidirectional data copy between two streams.
///
/// Uses [`tokio::io::copy_bidirectional`] so that when one side sees EOF the
/// opposite write half is shut down and the remaining direction can finish
/// promptly instead of hanging on `tokio::join!` until both sides are closed.
///
/// # Errors
/// Returns error if either direction fails (excluding normal EOF).
pub async fn join<A, B>(a: A, b: B) -> anyhow::Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let mut a = a;
    let mut b = b;
    match tokio::io::copy_bidirectional_with_sizes(&mut a, &mut b, COPY_BUF_SIZE, COPY_BUF_SIZE).await {
        Ok(_) => Ok(()),
        Err(ref e) if is_normal_eof(e) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// Bidirectional data copy with optional encryption and compression.
///
/// Encryption/compression is applied only to stream A (work connection).
/// Stream B (local service) stays plaintext.
///
/// # Errors
/// Returns error if either direction fails (excluding normal EOF).
pub async fn join_with_options<A, B>(
    a: A,
    b: B,
    use_encryption: bool,
    use_compression: bool,
    encryption_token: Option<&str>,
) -> anyhow::Result<()>
where
    A: AsyncRead + AsyncWrite + Unpin + Send,
    B: AsyncRead + AsyncWrite + Unpin + Send,
{
    let (a_reader, a_writer) = tokio::io::split(a);

    let a_reader: Box<dyn AsyncRead + Unpin + Send> = if use_compression {
        let mut r: Box<dyn AsyncRead + Unpin + Send> = Box::new(BufReader::with_capacity(BUF_CAPACITY, a_reader));
        if use_encryption {
            if let Some(token) = encryption_token {
                r = Box::new(GoCompatCryptoReader::new(r, token));
            }
        }
        Box::new(SnappyReader::new(r))
    } else {
        let mut r: Box<dyn AsyncRead + Unpin + Send> = Box::new(BufReader::with_capacity(BUF_CAPACITY, a_reader));
        if use_encryption {
            if let Some(token) = encryption_token {
                r = Box::new(GoCompatCryptoReader::new(r, token));
            }
        }
        r
    };

    let a_writer: Box<dyn AsyncWrite + Unpin + Send> = if use_compression {
        let mut w: Box<dyn AsyncWrite + Unpin + Send> = Box::new(BufWriter::with_capacity(BUF_CAPACITY, a_writer));
        if use_encryption {
            if let Some(token) = encryption_token {
                w = Box::new(GoCompatCryptoWriter::new(w, token));
            }
        }
        Box::new(SnappyWriter::new(w))
    } else {
        let mut w: Box<dyn AsyncWrite + Unpin + Send> = Box::new(BufWriter::with_capacity(BUF_CAPACITY, a_writer));
        if use_encryption {
            if let Some(token) = encryption_token {
                w = Box::new(GoCompatCryptoWriter::new(w, token));
            }
        }
        w
    };

    let mut a_joined = tokio::io::join(a_reader, a_writer);

    // Stream B (local service) stays plaintext.
    let mut b = b;
    match tokio::io::copy_bidirectional_with_sizes(&mut a_joined, &mut b, COPY_BUF_SIZE, COPY_BUF_SIZE).await {
        Ok(_) => Ok(()),
        Err(ref e) if is_normal_eof(e) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// Join with pre-split read/write halves.
///
/// # Errors
/// Returns error if either direction fails (excluding normal EOF).
pub async fn join_split<R, W, B>(read_half: R, write_half: W, b: B) -> anyhow::Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let mut a_joined = tokio::io::join(read_half, write_half);
    let mut b = b;
    match tokio::io::copy_bidirectional_with_sizes(&mut a_joined, &mut b, COPY_BUF_SIZE, COPY_BUF_SIZE).await {
        Ok(_) => Ok(()),
        Err(ref e) if is_normal_eof(e) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

/// Join with pre-split read/write halves and optional encryption/compression.
///
/// Encryption/compression is applied only to the pre-split halves (work
/// connection). The `b` stream (local service connection) stays plaintext.
///
/// # Errors
/// Returns error if either direction fails (excluding normal EOF).
pub async fn join_split_with_options<R, W, B>(
    read_half: R,
    write_half: W,
    b: B,
    use_encryption: bool,
    use_compression: bool,
    encryption_token: Option<&str>,
) -> anyhow::Result<()>
where
    R: AsyncRead + Unpin + Send,
    W: AsyncWrite + Unpin + Send,
    B: AsyncRead + AsyncWrite + Unpin + Send,
{
    let read_half: Box<dyn AsyncRead + Unpin + Send> = if use_compression {
        let mut r: Box<dyn AsyncRead + Unpin + Send> = Box::new(BufReader::with_capacity(BUF_CAPACITY, read_half));
        if use_encryption {
            if let Some(token) = encryption_token {
                r = Box::new(GoCompatCryptoReader::new(r, token));
            }
        }
        Box::new(SnappyReader::new(r))
    } else {
        let mut r: Box<dyn AsyncRead + Unpin + Send> = Box::new(BufReader::with_capacity(BUF_CAPACITY, read_half));
        if use_encryption {
            if let Some(token) = encryption_token {
                r = Box::new(GoCompatCryptoReader::new(r, token));
            }
        }
        r
    };

    let write_half: Box<dyn AsyncWrite + Unpin + Send> = if use_compression {
        let mut w: Box<dyn AsyncWrite + Unpin + Send> = Box::new(BufWriter::with_capacity(BUF_CAPACITY, write_half));
        if use_encryption {
            if let Some(token) = encryption_token {
                w = Box::new(GoCompatCryptoWriter::new(w, token));
            }
        }
        Box::new(SnappyWriter::new(w))
    } else {
        let mut w: Box<dyn AsyncWrite + Unpin + Send> = Box::new(BufWriter::with_capacity(BUF_CAPACITY, write_half));
        if use_encryption {
            if let Some(token) = encryption_token {
                w = Box::new(GoCompatCryptoWriter::new(w, token));
            }
        }
        w
    };

    let mut a_joined = tokio::io::join(read_half, write_half);
    let mut b = b;
    match tokio::io::copy_bidirectional_with_sizes(&mut a_joined, &mut b, COPY_BUF_SIZE, COPY_BUF_SIZE).await {
        Ok(_) => Ok(()),
        Err(ref e) if is_normal_eof(e) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn test_join_bidirectional_data_copy() {
        let (mut a_client, mut a_server) = tokio::io::duplex(4096);
        let (mut b_client, mut b_server) = tokio::io::duplex(4096);

        let relay = tokio::spawn(async move { join(&mut a_server, &mut b_server).await });

        let a_to_b = tokio::spawn(async move {
            a_client.write_all(b"hello from A").await.unwrap();
            a_client.shutdown().await.unwrap();
        });

        let b_recv = tokio::spawn(async move {
            let mut buf = vec![0u8; 64];
            let n = b_client.read(&mut buf).await.unwrap();
            buf.truncate(n);
            buf
        });

        a_to_b.await.unwrap();
        let received = b_recv.await.unwrap();
        assert_eq!(&received, b"hello from A");

        relay.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_join_normal_eof_is_ok() {
        let (mut a, mut b) = tokio::io::duplex(4096);

        a.write_all(b"data").await.unwrap();
        drop(a);

        let result = join(&mut b, &mut tokio::io::empty()).await;
        assert!(result.is_ok(), "join should return Ok on normal EOF: {result:?}");
    }

    #[tokio::test]
    async fn test_join_split_bidirectional() {
        let (a_client, a_server) = tokio::io::duplex(4096);
        let (mut b_client, mut b_server) = tokio::io::duplex(4096);

        let (a_read, a_write) = tokio::io::split(a_server);

        let relay = tokio::spawn(async move { join_split(a_read, a_write, &mut b_server).await });

        let mut a_client = a_client;
        a_client.write_all(b"split-test").await.unwrap();
        a_client.shutdown().await.unwrap();

        let mut buf = vec![0u8; 64];
        let n = b_client.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"split-test");

        drop(a_client);
        drop(b_client);

        relay.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_join_with_options_plaintext() {
        let (mut a_client, mut a_server) = tokio::io::duplex(4096);
        let (mut b_client, mut b_server) = tokio::io::duplex(4096);

        let relay = tokio::spawn(async move {
            join_with_options(&mut a_server, &mut b_server, false, false, None).await
        });

        a_client.write_all(b"plaintext works").await.unwrap();
        a_client.shutdown().await.unwrap();

        let mut buf = vec![0u8; 64];
        let n = b_client.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"plaintext works");

        drop(a_client);
        drop(b_client);

        relay.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_join_with_options_encryption() {
        let (a_client, a_server) = tokio::io::duplex(4096);
        let (mut b_client, mut b_server) = tokio::io::duplex(4096);

        let relay = tokio::spawn(async move {
            join_with_options(a_server, &mut b_server, true, false, Some("test-token")).await
        });

        let (_a_read, a_write) = tokio::io::split(a_client);
        let mut a_writer = GoCompatCryptoWriter::new(a_write, "test-token");

        a_writer.write_all(b"encrypted data test").await.unwrap();
        a_writer.shutdown().await.unwrap();

        let mut buf = vec![0u8; 64];
        let n = b_client.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"encrypted data test");

        drop(a_writer);
        drop(_a_read);
        drop(b_client);

        relay.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_join_with_options_compression() {
        let (a_client, a_server) = tokio::io::duplex(4096);
        let (mut b_client, mut b_server) = tokio::io::duplex(4096);

        let relay = tokio::spawn(async move {
            join_with_options(a_server, &mut b_server, false, true, None).await
        });

        let (_a_read, a_write) = tokio::io::split(a_client);
        let mut a_writer = SnappyWriter::new(a_write);

        a_writer.write_all(b"encrypted data test").await.unwrap();
        a_writer.shutdown().await.unwrap();

        let mut buf = vec![0u8; 64];
        let n = b_client.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"encrypted data test");

        drop(a_writer);
        drop(_a_read);
        drop(b_client);

        relay.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_join_with_options_encryption_and_compression() {
        let (a_client, a_server) = tokio::io::duplex(4096);
        let (mut b_client, mut b_server) = tokio::io::duplex(4096);

        let relay = tokio::spawn(async move {
            join_with_options(a_server, &mut b_server, true, true, Some("test-token")).await
        });

        // Layer order: SnappyWriter wraps GoCompatCryptoWriter so wire format is
        // encrypted(compressed(plaintext)), matching the relay's decrypt-then-decompress read path.
        let (_a_read, a_write) = tokio::io::split(a_client);
        let mut a_writer = SnappyWriter::new(GoCompatCryptoWriter::new(a_write, "test-token"));

        a_writer.write_all(b"encrypted data test").await.unwrap();
        a_writer.shutdown().await.unwrap();

        let mut buf = vec![0u8; 64];
        let n = b_client.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"encrypted data test");

        drop(a_writer);
        drop(_a_read);
        drop(b_client);

        relay.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_join_with_options_encryption_no_token_silently_skips() {
        let (mut a_client, mut a_server) = tokio::io::duplex(4096);
        let (mut b_client, mut b_server) = tokio::io::duplex(4096);

        let relay = tokio::spawn(async move {
            join_with_options(&mut a_server, &mut b_server, true, false, None).await
        });

        a_client.write_all(b"encrypted data test").await.unwrap();
        a_client.shutdown().await.unwrap();

        let mut buf = vec![0u8; 64];
        let n = b_client.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"encrypted data test");

        drop(a_client);
        drop(b_client);

        relay.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_join_split_with_options_encryption() {
        let (a_client, a_server) = tokio::io::duplex(4096);
        let (mut b_client, mut b_server) = tokio::io::duplex(4096);

        let (a_server_read, a_server_write) = tokio::io::split(a_server);

        let relay = tokio::spawn(async move {
            join_split_with_options(
                a_server_read,
                a_server_write,
                &mut b_server,
                true,
                false,
                Some("test-token"),
            )
            .await
        });

        let (_a_read, a_write) = tokio::io::split(a_client);
        let mut a_writer = GoCompatCryptoWriter::new(a_write, "test-token");

        a_writer.write_all(b"encrypted data test").await.unwrap();
        a_writer.shutdown().await.unwrap();

        let mut buf = vec![0u8; 64];
        let n = b_client.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"encrypted data test");

        drop(a_writer);
        drop(_a_read);
        drop(b_client);

        relay.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_join_split_with_options_compression() {
        let (a_client, a_server) = tokio::io::duplex(4096);
        let (mut b_client, mut b_server) = tokio::io::duplex(4096);

        let (a_server_read, a_server_write) = tokio::io::split(a_server);

        let relay = tokio::spawn(async move {
            join_split_with_options(a_server_read, a_server_write, &mut b_server, false, true, None)
                .await
        });

        let (_a_read, a_write) = tokio::io::split(a_client);
        let mut a_writer = SnappyWriter::new(a_write);

        a_writer.write_all(b"encrypted data test").await.unwrap();
        a_writer.shutdown().await.unwrap();

        let mut buf = vec![0u8; 64];
        let n = b_client.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"encrypted data test");

        drop(a_writer);
        drop(_a_read);
        drop(b_client);

        relay.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_join_split_with_options_encryption_and_compression() {
        let (a_client, a_server) = tokio::io::duplex(4096);
        let (mut b_client, mut b_server) = tokio::io::duplex(4096);

        let (a_server_read, a_server_write) = tokio::io::split(a_server);

        let relay = tokio::spawn(async move {
            join_split_with_options(
                a_server_read,
                a_server_write,
                &mut b_server,
                true,
                true,
                Some("test-token"),
            )
            .await
        });

        let (_a_read, a_write) = tokio::io::split(a_client);
        let mut a_writer = SnappyWriter::new(GoCompatCryptoWriter::new(a_write, "test-token"));

        a_writer.write_all(b"encrypted data test").await.unwrap();
        a_writer.shutdown().await.unwrap();

        let mut buf = vec![0u8; 64];
        let n = b_client.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"encrypted data test");

        drop(a_writer);
        drop(_a_read);
        drop(b_client);

        relay.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn test_join_split_with_options_encryption_no_token() {
        let (a_client, a_server) = tokio::io::duplex(4096);
        let (mut b_client, mut b_server) = tokio::io::duplex(4096);

        let (a_server_read, a_server_write) = tokio::io::split(a_server);

        let relay = tokio::spawn(async move {
            join_split_with_options(a_server_read, a_server_write, &mut b_server, true, false, None)
                .await
        });

        let mut a_client = a_client;
        a_client.write_all(b"encrypted data test").await.unwrap();
        a_client.shutdown().await.unwrap();

        let mut buf = vec![0u8; 64];
        let n = b_client.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"encrypted data test");

        drop(a_client);
        drop(b_client);

        relay.await.unwrap().unwrap();
    }
}
