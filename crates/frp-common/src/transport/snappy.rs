use std::io::Write as _;
use std::pin::Pin;
use std::task::{Context, Poll};

use snap::raw::Decoder;
use snap::write::FrameEncoder;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::buffer_pool;

// ---------------------------------------------------------------------------
// Xerial framing format constants
// ---------------------------------------------------------------------------

const STREAM_HEADER: &[u8] = &[0xff, 0x06, 0x00, 0x00, 0x73, 0x4e, 0x61, 0x50, 0x70, 0x59];
const CHUNK_TYPE_COMPRESSED: u8 = 0x00;
const CHUNK_TYPE_UNCOMPRESSED: u8 = 0x01;
const CHUNK_HEADER_SIZE: usize = 4;
const CRC_SIZE: usize = 4;

// ---------------------------------------------------------------------------
// SnappyReader
// ---------------------------------------------------------------------------

pub struct SnappyReader<R> {
    inner: R,
    compressed_buf: Vec<u8>,
    compressed_start: usize,
    decompressed_buf: Vec<u8>,
    decompressed_pos: usize,
    decode_block_buf: Vec<u8>,
    read_buf: Vec<u8>,
    header_done: bool,
    decoder: Decoder,
    eof: bool,
}

impl<R: AsyncRead + Unpin> SnappyReader<R> {
    pub fn new(inner: R) -> Self {
        // Get buffers from pool
        let mut read_buf = buffer_pool::get_sized_buffer(256 * 1024);
        read_buf.resize(256 * 1024, 0); // Ensure correct size
        
        Self {
            inner,
            compressed_buf: Vec::with_capacity(256 * 1024),  // 256KB compressed buffer
            compressed_start: 0,
            decompressed_buf: Vec::with_capacity(512 * 1024), // 512KB decompressed buffer
            decompressed_pos: 0,
            decode_block_buf: Vec::with_capacity(128 * 1024), // 128KB decode buffer
            read_buf,
            header_done: false,
            decoder: Decoder::new(),
            eof: false,
        }
    }

    /// Compact `compressed_buf` by removing consumed bytes from the front.
    #[inline]
    fn compact_compressed(&mut self) {
        if self.compressed_start > 0 {
            if self.compressed_start >= self.compressed_buf.len() {
                self.compressed_buf.clear();
            } else {
                self.compressed_buf
                    .copy_within(self.compressed_start.., 0);
                self.compressed_buf
                    .truncate(self.compressed_buf.len() - self.compressed_start);
            }
            self.compressed_start = 0;
        }
    }

    /// Decompress complete frames from `compressed_buf` directly into
    /// `decompressed_buf`. Returns true if any decompressed data was produced.
    fn decompress_available(&mut self) -> bool {
        let buf = &self.compressed_buf;
        let mut pos = self.compressed_start;
        let mut header_done = self.header_done;

        if !header_done {
            if pos + STREAM_HEADER.len() > buf.len() {
                return false;
            }
            if &buf[pos..pos + STREAM_HEADER.len()] != STREAM_HEADER {
                return false;
            }
            pos += STREAM_HEADER.len();
            header_done = true;
        }

        let initial_len = self.decompressed_buf.len();

        while pos + CHUNK_HEADER_SIZE <= buf.len() {
            let chunk_type = buf[pos];
            let chunk_len = (buf[pos + 1] as usize)
                | ((buf[pos + 2] as usize) << 8)
                | ((buf[pos + 3] as usize) << 16);

            let frame_end = pos + CHUNK_HEADER_SIZE + chunk_len;
            if frame_end > buf.len() {
                break;
            }

            let chunk_data = &buf[pos + CHUNK_HEADER_SIZE..frame_end];

            match chunk_type {
                CHUNK_TYPE_COMPRESSED if chunk_data.len() >= CRC_SIZE => {
                    let compressed = &chunk_data[CRC_SIZE..];
                    if !compressed.is_empty() {
                        if let Ok(max_len) = snap::raw::decompress_len(compressed) {
                            let needed = max_len.max(compressed.len());
                            if needed > self.decode_block_buf.len() {
                                self.decode_block_buf.resize(needed, 0);
                            }
                            if let Ok(n) = self.decoder.decompress(compressed, &mut self.decode_block_buf) {
                                self.decompressed_buf
                                    .extend_from_slice(&self.decode_block_buf[..n]);
                            }
                        }
                    }
                }
                CHUNK_TYPE_UNCOMPRESSED if chunk_data.len() >= CRC_SIZE => {
                    self.decompressed_buf
                        .extend_from_slice(&chunk_data[CRC_SIZE..]);
                }
                _ => {}
            }

            pos = frame_end;
        }

        self.compressed_start = pos;
        self.header_done = header_done;

        if self.compressed_buf.len() > initial_len {
            self.compact_compressed();
        }

        self.decompressed_buf.len() > initial_len
    }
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
            // 1. Return buffered decompressed data.
            if this.decompressed_pos < this.decompressed_buf.len() {
                let remaining = &this.decompressed_buf[this.decompressed_pos..];
                let to_copy = std::cmp::min(remaining.len(), buf.remaining());
                buf.put_slice(&remaining[..to_copy]);
                this.decompressed_pos += to_copy;
                if this.decompressed_pos == this.decompressed_buf.len() {
                    this.decompressed_buf.clear();
                    this.decompressed_pos = 0;
                }
                return Poll::Ready(Ok(()));
            }

            // Reset decompressed buffer tracking if we've consumed everything.
            if this.decompressed_pos > 0 {
                this.decompressed_buf.clear();
                this.decompressed_pos = 0;
            }

            // 2. Try to decompress complete frames from the compressed buffer.
            if this.compressed_start < this.compressed_buf.len()
                && this.decompress_available()
            {
                continue;
            }

            if this.eof {
                this.compact_compressed();
                return Poll::Ready(Ok(()));
            }

            this.compact_compressed();
            let mut tmp = ReadBuf::new(&mut this.read_buf);
            match Pin::new(&mut this.inner).poll_read(cx, &mut tmp) {
                Poll::Ready(Ok(())) => {
                    let filled = tmp.filled();
                    if filled.is_empty() {
                        this.eof = true;
                        continue;
                    }
                    this.compressed_buf.extend_from_slice(filled);
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

// ---------------------------------------------------------------------------
// SnappyWriter
// ---------------------------------------------------------------------------

/// Minimum uncompressed bytes to accumulate before flushing through the snappy
/// encoder. Batching small writes into fewer, larger frames dramatically
/// reduces per-frame overhead (header + CRC) and avoids the 37× throughput
/// regression seen with many tiny writes.
const WRITE_BUFFER_THRESHOLD: usize = 32 * 1024;

/// Hard cap on `write_buf` growth. Beyond this size we force-encode
/// immediately to prevent unbounded memory accumulation under backpressure.
const MAX_WRITE_BUF: usize = 256 * 1024;

pub struct SnappyWriter<W> {
    inner: W,
    encoder: FrameEncoder<Vec<u8>>,
    pending: Vec<u8>,
    pending_pos: usize,
    write_buf: Vec<u8>,
}

impl<W: AsyncWrite + Unpin> SnappyWriter<W> {
    pub fn new(inner: W) -> Self {
        Self {
            inner,
            encoder: FrameEncoder::new(Vec::with_capacity(256 * 1024)),
            pending: Vec::with_capacity(256 * 1024),
            pending_pos: 0,
            write_buf: Vec::with_capacity(WRITE_BUFFER_THRESHOLD),
        }
    }

    #[inline]
    fn take_encoder_output(&mut self) {
        let inner_vec = self.encoder.get_mut();
        if !inner_vec.is_empty() {
            self.pending.extend_from_slice(inner_vec);
            inner_vec.clear();
        }
    }

    fn drain_pending(&mut self, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        while self.pending_pos < self.pending.len() {
            match Pin::new(&mut self.inner)
                .poll_write(cx, &self.pending[self.pending_pos..])
            {
                Poll::Ready(Ok(n)) => {
                    self.pending_pos += n;
                    if self.pending_pos == self.pending.len() {
                        self.pending.clear();
                        self.pending_pos = 0;
                    }
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
        Poll::Ready(Ok(()))
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for SnappyWriter<W> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();

        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }

        // Drain any previously-encoded pending data first.
        if let Poll::Ready(Err(e)) = this.drain_pending(cx) {
            return Poll::Ready(Err(e));
        }

        // Buffer incoming data.
        this.write_buf.extend_from_slice(buf);

        if this.write_buf.len() >= WRITE_BUFFER_THRESHOLD
            || this.write_buf.len() >= MAX_WRITE_BUF
        {
            this.encoder.write_all(&this.write_buf)?;
            this.write_buf.clear();
            this.take_encoder_output();
        }

        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();

        if !this.write_buf.is_empty() {
            this.encoder.write_all(&this.write_buf)?;
            this.write_buf.clear();
        }

        this.encoder.flush()?;
        this.take_encoder_output();

        match this.drain_pending(cx) {
            Poll::Ready(Ok(())) => Pin::new(&mut this.inner).poll_flush(cx),
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();

        if !this.write_buf.is_empty() {
            this.encoder.write_all(&this.write_buf)?;
            this.write_buf.clear();
        }

        this.encoder.flush()?;
        this.take_encoder_output();

        match this.drain_pending(cx) {
            Poll::Ready(Ok(())) => Pin::new(&mut this.inner).poll_shutdown(cx),
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<R> Drop for SnappyReader<R> {
    fn drop(&mut self) {
        // Return read buffer to pool
        if !self.read_buf.is_empty() {
            buffer_pool::return_buffer(std::mem::take(&mut self.read_buf));
        }
        // Note: Other buffers (compressed_buf, decompressed_buf, decode_block_buf)
        // are also good candidates for pooling but are less frequently allocated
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

        let mut decompressed = Vec::new();
        {
            let mut decoder = snap::read::FrameDecoder::new(&compressed[..]);
            std::io::Read::read_to_end(&mut decoder, &mut decompressed).unwrap();
        }

        assert_eq!(&decompressed, data);
    }

    #[tokio::test]
    async fn test_snappy_incremental_decompression() {
        let data: Vec<u8> = (0..200_000).map(|i| (i % 256) as u8).collect();

        let mut compressed = Vec::new();
        {
            let mut writer = SnappyWriter::new(&mut compressed);
            writer.write_all(&data).await.unwrap();
            writer.flush().await.unwrap();
        }

        assert!(
            compressed.len() > 100,
            "should have multiple frames, got {} bytes",
            compressed.len()
        );

        let (client, server) = tokio::io::duplex(512);
        let mut reader = SnappyReader::new(client);

        let compressed_clone = compressed.clone();
        let writer_handle = tokio::spawn(async move {
            let mut server = server;
            for chunk in compressed_clone.chunks(128) {
                server.write_all(chunk).await.unwrap();
                tokio::time::sleep(std::time::Duration::from_micros(100)).await;
            }
            server.shutdown().await.unwrap();
        });

        let mut decompressed = Vec::new();
        reader.read_to_end(&mut decompressed).await.unwrap();
        writer_handle.await.unwrap();

        assert_eq!(
            decompressed.len(),
            data.len(),
            "decompressed length mismatch"
        );
        assert_eq!(decompressed, data, "decompressed data mismatch");
    }

    #[tokio::test]
    async fn test_snappy_1mb_roundtrip_duplex() {
        let data: Vec<u8> = (0..1_048_576).map(|i| (i % 256) as u8).collect();

        let (client, server) = tokio::io::duplex(65536);

        let data_clone = data.clone();
        let send_handle = tokio::spawn(async move {
            let mut writer = SnappyWriter::new(server);
            writer.write_all(&data_clone).await.unwrap();
            writer.flush().await.unwrap();
            writer.shutdown().await.unwrap();
        });

        let mut decompressed = Vec::new();
        let mut reader = SnappyReader::new(client);
        reader.read_to_end(&mut decompressed).await.unwrap();

        send_handle.await.unwrap();
        assert_eq!(decompressed.len(), data.len());
        assert_eq!(decompressed, data);
    }
}
