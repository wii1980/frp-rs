use frp_common::transport::{CryptoReader, CryptoWriter, SnappyReader, SnappyWriter};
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
/// # Arguments
/// * `a` - First stream
/// * `b` - Second stream
/// * `use_encryption` - Enable AES-256-CFB encryption
/// * `use_compression` - Enable Snappy compression
/// * `encryption_token` - Auth token for key derivation (required if `use_encryption` is true)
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
    let (b_reader, b_writer) = tokio::io::split(b);

    let wrap = |reader: Box<dyn AsyncRead + Unpin + Send>, writer: Box<dyn AsyncWrite + Unpin + Send>| {
        let mut reader = reader;
        let mut writer = writer;

        if use_encryption {
            if let Some(token) = encryption_token {
                reader = Box::new(CryptoReader::from_token(reader, token));
                writer = Box::new(CryptoWriter::from_token(writer, token));
            } else {
                tracing::warn!("encryption enabled but no token provided, skipping");
            }
        }

        if use_compression {
            reader = Box::new(SnappyReader::new(reader));
            writer = Box::new(SnappyWriter::new(writer));
        }

        (reader, writer)
    };

    let a_reader_boxed: Box<dyn AsyncRead + Unpin + Send> = Box::new(a_reader);
    let a_writer_boxed: Box<dyn AsyncWrite + Unpin + Send> = Box::new(a_writer);
    let (a_reader, a_writer) = wrap(a_reader_boxed, a_writer_boxed);

    let b_reader_boxed: Box<dyn AsyncRead + Unpin + Send> = Box::new(b_reader);
    let b_writer_boxed: Box<dyn AsyncWrite + Unpin + Send> = Box::new(b_writer);
    let (b_reader, b_writer) = wrap(b_reader_boxed, b_writer_boxed);

    let mut a_joined = tokio::io::join(a_reader, a_writer);
    let mut b_joined = tokio::io::join(b_reader, b_writer);

    match tokio::io::copy_bidirectional(&mut a_joined, &mut b_joined).await {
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
    let wrap_reader = |mut reader: Box<dyn AsyncRead + Unpin + Send>| -> Box<dyn AsyncRead + Unpin + Send> {
        if use_encryption {
            if let Some(token) = encryption_token {
                reader = Box::new(CryptoReader::from_token(reader, token));
            }
        }

        if use_compression {
            reader = Box::new(SnappyReader::new(reader));
        }

        reader
    };

    let wrap_writer = |mut writer: Box<dyn AsyncWrite + Unpin + Send>| -> Box<dyn AsyncWrite + Unpin + Send> {
        if use_encryption {
            if let Some(token) = encryption_token {
                writer = Box::new(CryptoWriter::from_token(writer, token));
            }
        }

        if use_compression {
            writer = Box::new(SnappyWriter::new(writer));
        }

        writer
    };

    let read_boxed: Box<dyn AsyncRead + Unpin + Send> = Box::new(read_half);
    let write_boxed: Box<dyn AsyncWrite + Unpin + Send> = Box::new(write_half);
    let read_wrapped = wrap_reader(read_boxed);
    let write_wrapped = wrap_writer(write_boxed);

    let mut a_joined = tokio::io::join(read_wrapped, write_wrapped);
    let mut b = b;
    match tokio::io::copy_bidirectional(&mut a_joined, &mut b).await {
        Ok(_) => Ok(()),
        Err(ref e) if is_normal_eof(e) => Ok(()),
        Err(e) => Err(e.into()),
    }
}
