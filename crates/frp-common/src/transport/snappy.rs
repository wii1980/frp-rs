use snap::raw::{Decoder, Encoder};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use std::pin::Pin;
use std::task::{Context, Poll};

/// Snappy decompression reader.
pub struct SnappyReader<R> {
    inner: R,
    decoder: Decoder,
    buffer: Vec<u8>,
    pos: usize,
}

impl<R: AsyncRead + Unpin> SnappyReader<R> {
    pub fn new(inner: R) -> Self {
        Self {
            inner,
            decoder: Decoder::new(),
            buffer: Vec::new(),
            pos: 0,
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for SnappyReader<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();

        // If we have buffered data, return it
        if this.pos < this.buffer.len() {
            let remaining = &this.buffer[this.pos..];
            let to_copy = std::cmp::min(remaining.len(), buf.remaining());
            buf.put_slice(&remaining[..to_copy]);
            this.pos += to_copy;
            return Poll::Ready(Ok(()));
        }

        // Read compressed data from inner
        let mut temp_buf = vec![0u8; 4096];
        let mut temp_read_buf = ReadBuf::new(&mut temp_buf);
        
        match Pin::new(&mut this.inner).poll_read(cx, &mut temp_read_buf) {
            Poll::Ready(Ok(())) => {
                let filled = temp_read_buf.filled();
                if filled.is_empty() {
                    return Poll::Ready(Ok(()));
                }

                // Decompress
                match this.decoder.decompress_vec(filled) {
                    Ok(decompressed) => {
                        this.buffer = decompressed;
                        this.pos = 0;
                        
                        let to_copy = std::cmp::min(this.buffer.len(), buf.remaining());
                        buf.put_slice(&this.buffer[..to_copy]);
                        this.pos = to_copy;
                        Poll::Ready(Ok(()))
                    }
                    Err(e) => Poll::Ready(Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        e,
                    ))),
                }
            }
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Snappy compression writer.
pub struct SnappyWriter<W> {
    inner: W,
    encoder: Encoder,
}

impl<W: AsyncWrite + Unpin> SnappyWriter<W> {
    pub fn new(inner: W) -> Self {
        Self {
            inner,
            encoder: Encoder::new(),
        }
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for SnappyWriter<W> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();

        match this.encoder.compress_vec(buf) {
            Ok(compressed) => {
                match Pin::new(&mut this.inner).poll_write(cx, &compressed) {
                    Poll::Ready(Ok(_)) => Poll::Ready(Ok(buf.len())),
                    Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                    Poll::Pending => Poll::Pending,
                }
            }
            Err(e) => Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                e,
            ))),
        }
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn test_snappy_compress_decompress() {
        let data = b"hello snappy compression for frp transport layer";
        
        // Compress
        let mut compressed = Vec::new();
        {
            let mut writer = SnappyWriter::new(&mut compressed);
            writer.write_all(data).await.unwrap();
            writer.flush().await.unwrap();
        }

        // Decompress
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
        
        // Compress
        let mut compressed = Vec::new();
        {
            let mut writer = SnappyWriter::new(&mut compressed);
            writer.write_all(&data).await.unwrap();
            writer.flush().await.unwrap();
        }

        // Decompress
        let mut decompressed = Vec::new();
        {
            let mut reader = SnappyReader::new(&compressed[..]);
            reader.read_to_end(&mut decompressed).await.unwrap();
        }

        assert_eq!(decompressed, data);
    }
}
