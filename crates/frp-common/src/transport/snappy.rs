use std::io::{Cursor, Read as _, Write as _};
use std::pin::Pin;
use std::task::{Context, Poll};

use snap::read::FrameDecoder;
use snap::write::FrameEncoder;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// Snappy decompression reader using xerial framing format.
///
/// Compatible with Go's `snappy.NewReader()`.
pub struct SnappyReader<R> {
    inner: R,
    compressed_buf: Vec<u8>,
    decompressed_buf: Vec<u8>,
    decompressed_pos: usize,
    eof: bool,
}

impl<R: AsyncRead + Unpin> SnappyReader<R> {
    pub fn new(inner: R) -> Self {
        Self {
            inner,
            compressed_buf: Vec::new(),
            decompressed_buf: Vec::new(),
            decompressed_pos: 0,
            eof: false,
        }
    }
}

fn decompress_from_buf(compressed: &[u8]) -> (usize, std::io::Result<Vec<u8>>) {
    let cursor = Cursor::new(compressed);
    let mut decoder = FrameDecoder::new(cursor);
    let mut out = Vec::new();
    let res = decoder.read_to_end(&mut out);
    let consumed = usize::try_from(decoder.into_inner().position()).unwrap_or(usize::MAX);
    let result = match res {
        Ok(_) => Ok(out),
        Err(e) => Err(e),
    };
    (consumed, result)
}

impl<R: AsyncRead + Unpin> AsyncRead for SnappyReader<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();

        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        loop {
            if this.decompressed_pos < this.decompressed_buf.len() {
                let remaining = &this.decompressed_buf[this.decompressed_pos..];
                let to_copy = std::cmp::min(remaining.len(), buf.remaining());
                buf.put_slice(&remaining[..to_copy]);
                this.decompressed_pos += to_copy;
                return Poll::Ready(Ok(()));
            }

            if !this.compressed_buf.is_empty() {
                let (consumed, result) = decompress_from_buf(&this.compressed_buf);

                match result {
                    Ok(decompressed) => {
                        this.compressed_buf.drain(..consumed);
                        if decompressed.is_empty() {
                            // Stream header consumed but no data yet
                        } else {
                            this.decompressed_buf = decompressed;
                            this.decompressed_pos = 0;
                            continue;
                        }
                    }
                    Err(_) if !this.eof => {}
                    Err(e) => return Poll::Ready(Err(e)),
                }
            }

            if this.eof {
                return Poll::Ready(Ok(()));
            }

            let mut tmp = [0u8; 8192];
            let mut read_buf = ReadBuf::new(&mut tmp);
            match Pin::new(&mut this.inner).poll_read(cx, &mut read_buf) {
                Poll::Ready(Ok(())) => {
                    let filled = read_buf.filled();
                    if filled.is_empty() {
                        this.eof = true;
                        if this.compressed_buf.is_empty() {
                            return Poll::Ready(Ok(()));
                        }
                        let (consumed, result) = decompress_from_buf(&this.compressed_buf);
                        match result {
                            Ok(decompressed) => {
                                this.compressed_buf.drain(..consumed);
                                if decompressed.is_empty() {
                                    return Poll::Ready(Ok(()));
                                }
                                this.decompressed_buf = decompressed;
                                this.decompressed_pos = 0;
                            }
                            Err(e) => return Poll::Ready(Err(e)),
                        }
                    }
                    this.compressed_buf.extend_from_slice(filled);
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

/// Snappy compression writer using xerial framing format.
///
/// Compatible with Go's `snappy.NewWriter()`.
pub struct SnappyWriter<W> {
    inner: W,
    encoder: FrameEncoder<Vec<u8>>,
    pending: Vec<u8>,
}

impl<W: AsyncWrite + Unpin> SnappyWriter<W> {
    pub fn new(inner: W) -> Self {
        Self {
            inner,
            encoder: FrameEncoder::new(Vec::new()),
            pending: Vec::new(),
        }
    }
}

fn drain_pending<W: AsyncWrite + Unpin>(
    inner: &mut W,
    pending: &mut Vec<u8>,
    cx: &mut Context<'_>,
) -> Poll<std::io::Result<()>> {
    while !pending.is_empty() {
        match Pin::new(&mut *inner).poll_write(cx, pending) {
            Poll::Ready(Ok(n)) => {
                let _ = pending.drain(..n);
            }
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Pending => return Poll::Pending,
        }
    }
    Poll::Ready(Ok(()))
}

impl<W: AsyncWrite + Unpin> AsyncWrite for SnappyWriter<W> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();

        match drain_pending(&mut this.inner, &mut this.pending, cx) {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Pending => return Poll::Pending,
        }

        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }

        this.encoder.write_all(buf)?;
        this.encoder.flush()?;

        let framed = std::mem::take(this.encoder.get_mut());
        if framed.is_empty() {
            return Poll::Ready(Ok(buf.len()));
        }

        let mut offset = 0;
        while offset < framed.len() {
            match Pin::new(&mut this.inner).poll_write(cx, &framed[offset..]) {
                Poll::Ready(Ok(n)) => offset += n,
                Poll::Ready(Err(e)) => {
                    this.pending.extend_from_slice(&framed[offset..]);
                    return Poll::Ready(Err(e));
                }
                Poll::Pending => {
                    this.pending.extend_from_slice(&framed[offset..]);
                    return Poll::Ready(Ok(buf.len()));
                }
            }
        }

        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();

        this.encoder.flush()?;
        let framed = std::mem::take(this.encoder.get_mut());
        if !framed.is_empty() {
            this.pending.extend_from_slice(&framed);
        }

        match drain_pending(&mut this.inner, &mut this.pending, cx) {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Pending => return Poll::Pending,
        }

        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();

        this.encoder.flush()?;
        let framed = std::mem::take(this.encoder.get_mut());
        if !framed.is_empty() {
            this.pending.extend_from_slice(&framed);
        }

        match drain_pending(&mut this.inner, &mut this.pending, cx) {
            Poll::Ready(Ok(())) => {}
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Pending => return Poll::Pending,
        }

        Pin::new(&mut this.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn test_snappy_compress_decompress() {
        let data = b"hello snappy compression for frp transport layer";

        let mut compressed = Vec::new();
        {
            let mut writer = SnappyWriter::new(&mut compressed);
            writer.write_all(data).await.unwrap();
            writer.flush().await.unwrap();
        }

        let mut decompressed = Vec::new();
        {
            let mut reader = SnappyReader::new(&compressed[..]);
            reader.read_to_end(&mut decompressed).await.unwrap();
        }

        assert_eq!(&decompressed, data);
    }

    #[tokio::test]
    async fn test_snappy_roundtrip_large_data() {
        let data: Vec<u8> = (0..10000).map(|i| (i % 256) as u8).collect();

        let mut compressed = Vec::new();
        {
            let mut writer = SnappyWriter::new(&mut compressed);
            writer.write_all(&data).await.unwrap();
            writer.flush().await.unwrap();
        }

        let mut decompressed = Vec::new();
        {
            let mut reader = SnappyReader::new(&compressed[..]);
            reader.read_to_end(&mut decompressed).await.unwrap();
        }

        assert_eq!(decompressed, data);
    }

    #[tokio::test]
    async fn test_snappy_uses_xerial_framing() {
        let data = b"hello snappy framing format";

        let mut compressed = Vec::new();
        {
            let mut writer = SnappyWriter::new(&mut compressed);
            writer.write_all(data).await.unwrap();
            writer.flush().await.unwrap();
        }

        // Verify xerial framing magic: \xff\x06\x00\x00sNaPpY
        assert!(
            compressed.len() > 10,
            "compressed data should contain framing header"
        );
        assert_eq!(&compressed[0..4], &[0xff, 0x06, 0x00, 0x00]);
        assert_eq!(&compressed[4..10], b"sNaPpY");
    }

    #[tokio::test]
    async fn test_snappy_interop_decoder() {
        let data = b"interoperability test with snap FrameDecoder";

        // Compress using snap::write::FrameEncoder directly (simulates Go writer)
        let compressed = {
            let mut encoder = snap::write::FrameEncoder::new(Vec::new());
            std::io::Write::write_all(&mut encoder, data).unwrap();
            encoder.into_inner().unwrap()
        };

        let mut decompressed = Vec::new();
        {
            let mut reader = SnappyReader::new(&compressed[..]);
            reader.read_to_end(&mut decompressed).await.unwrap();
        }

        assert_eq!(&decompressed, data);
    }

    #[tokio::test]
    async fn test_snappy_interop_encoder() {
        let data = b"test our writer output with snap FrameDecoder";

        let mut compressed = Vec::new();
        {
            let mut writer = SnappyWriter::new(&mut compressed);
            writer.write_all(data).await.unwrap();
            writer.flush().await.unwrap();
        }

        // Decompress using snap::read::FrameDecoder directly (simulates Go reader)
        let mut decompressed = Vec::new();
        {
            let mut decoder = snap::read::FrameDecoder::new(&compressed[..]);
            std::io::Read::read_to_end(&mut decoder, &mut decompressed).unwrap();
        }

        assert_eq!(&decompressed, data);
    }
}
