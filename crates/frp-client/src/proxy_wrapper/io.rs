use frp_common::transport::{GoCompatCryptoReader, GoCompatCryptoWriter, SnappyReader, SnappyWriter};
use tokio::io::{AsyncRead, AsyncWrite};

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
    match tokio::io::copy_bidirectional(&mut a, &mut b).await {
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
    // Stream A (work connection) gets encryption/compression.
    let (a_reader, a_writer) = tokio::io::split(a);
    let mut a_reader: Box<dyn AsyncRead + Unpin + Send> = Box::new(a_reader);
    let mut a_writer: Box<dyn AsyncWrite + Unpin + Send> = Box::new(a_writer);

    if use_encryption {
        if let Some(token) = encryption_token {
            a_reader = Box::new(GoCompatCryptoReader::new(a_reader, token));
            a_writer = Box::new(GoCompatCryptoWriter::new(a_writer, token));
        }
    }

    if use_compression {
        a_reader = Box::new(SnappyReader::new(a_reader));
        a_writer = Box::new(SnappyWriter::new(a_writer));
    }

    let mut a_joined = tokio::io::join(a_reader, a_writer);

    // Stream B (local service) stays plaintext.
    let mut b = b;
    match tokio::io::copy_bidirectional(&mut a_joined, &mut b).await {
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
    match tokio::io::copy_bidirectional(&mut a_joined, &mut b).await {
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
    // Only wrap the work connection halves — local service stays plaintext.
    let mut read_half: Box<dyn AsyncRead + Unpin + Send> = Box::new(read_half);
    let mut write_half: Box<dyn AsyncWrite + Unpin + Send> = Box::new(write_half);

    if use_encryption {
        if let Some(token) = encryption_token {
            read_half = Box::new(GoCompatCryptoReader::new(read_half, token));
            write_half = Box::new(GoCompatCryptoWriter::new(write_half, token));
        }
    }

    if use_compression {
        read_half = Box::new(SnappyReader::new(read_half));
        write_half = Box::new(SnappyWriter::new(write_half));
    }

    let mut a_joined = tokio::io::join(read_half, write_half);
    let mut b = b;
    match tokio::io::copy_bidirectional(&mut a_joined, &mut b).await {
        Ok(_) => Ok(()),
        Err(ref e) if is_normal_eof(e) => Ok(()),
        Err(e) => Err(e.into()),
    }
}
