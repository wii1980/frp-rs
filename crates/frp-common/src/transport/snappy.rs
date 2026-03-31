use snap::raw::Encoder;
use tokio::io::{AsyncRead, AsyncWrite};

pub struct SnappyReader<R> {
    inner: R,
}

impl<R: AsyncRead + Unpin> SnappyReader<R> {
    pub fn new(inner: R) -> Self {
        Self { inner }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for SnappyReader<R> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let this = self.get_mut();
        std::pin::Pin::new(&mut this.inner).poll_read(cx, buf)
    }
}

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
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        let compressed = this
            .encoder
            .compress_vec(buf)
            .map_err(std::io::Error::other)?;
        let pinned = std::pin::Pin::new(&mut this.inner);
        match pinned.poll_write(cx, &compressed) {
            std::task::Poll::Ready(Ok(_)) => std::task::Poll::Ready(Ok(buf.len())),
            other => other,
        }
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use snap::raw::Decoder;

    #[test]
    fn test_snappy_compress_decompress() {
        let data = b"hello snappy compression for frp transport layer";
        let mut encoder = Encoder::new();
        let compressed = encoder.compress_vec(data).unwrap();

        let mut decoder = Decoder::new();
        let decompressed = decoder.decompress_vec(&compressed).unwrap();
        assert_eq!(&decompressed, data);
    }
}
