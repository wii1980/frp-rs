use frp_common::transport::{CryptoReader, CryptoWriter, SnappyReader, SnappyWriter};
use tokio::io::{AsyncRead, AsyncWrite};

/// Bidirectional data copy between two streams.
///
/// This function performs parallel copy operations in both directions,
/// effectively joining two connections into a bidirectional tunnel.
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
    let (mut a_reader, mut a_writer) = wrap(a_reader_boxed, a_writer_boxed);

    let b_reader_boxed: Box<dyn AsyncRead + Unpin + Send> = Box::new(b_reader);
    let b_writer_boxed: Box<dyn AsyncWrite + Unpin + Send> = Box::new(b_writer);
    let (mut b_reader, mut b_writer) = wrap(b_reader_boxed, b_writer_boxed);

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

/// Join with pre-split read/write halves.
///
/// # Errors
/// Returns error if either direction fails (excluding normal EOF).
pub async fn join_split<R, W, B>(mut read_half: R, mut write_half: W, b: B) -> anyhow::Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let (mut b_reader, mut b_writer) = tokio::io::split(b);

    let a_to_b = tokio::io::copy(&mut read_half, &mut b_writer);
    let b_to_a = tokio::io::copy(&mut b_reader, &mut write_half);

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

    let (mut b_reader, mut b_writer) = tokio::io::split(b);

    let read_boxed: Box<dyn AsyncRead + Unpin + Send> = Box::new(read_half);
    let write_boxed: Box<dyn AsyncWrite + Unpin + Send> = Box::new(write_half);
    let mut read_wrapped = wrap_reader(read_boxed);
    let mut write_wrapped = wrap_writer(write_boxed);

    let a_to_b = tokio::io::copy(&mut read_wrapped, &mut b_writer);
    let b_to_a = tokio::io::copy(&mut b_reader, &mut write_wrapped);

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
