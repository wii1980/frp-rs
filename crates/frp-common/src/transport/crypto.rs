use aes::cipher::{AsyncStreamCipher, KeyIvInit};
use tokio::io::{AsyncRead, AsyncWrite};

type Aes256CfbEnc = cfb_mode::Encryptor<aes::Aes256>;
type Aes256CfbDec = cfb_mode::Decryptor<aes::Aes256>;

const KEY_LEN: usize = 32;
const IV_LEN: usize = 16;

/// Derive AES-256 key from auth token via SHA-256 (matches Go golib crypto).
#[must_use]
pub fn derive_key(token: &str) -> [u8; KEY_LEN] {
    use sha2::{Sha256, Digest};
    let mut hasher = Sha256::new();
    hasher.update(token.as_bytes());
    let result = hasher.finalize();
    let mut key = [0u8; KEY_LEN];
    key.copy_from_slice(&result);
    key
}

pub struct CryptoReader<R> {
    inner: R,
    dec: Aes256CfbDec,
}

impl<R: AsyncRead + Unpin> CryptoReader<R> {
    /// Create a new crypto reader with raw key and IV.
    ///
    /// # Panics
    /// Panics if key or IV length is invalid for AES-256-CFB.
    pub fn new(inner: R, key: &[u8], iv: &[u8]) -> Self {
        let dec = Aes256CfbDec::new_from_slices(key, iv).expect("invalid key/iv");
        Self { inner, dec }
    }

    /// Create a new crypto reader from auth token (SHA-256 derived key, zero IV).
    ///
    /// # Panics
    /// Panics if key derivation produces invalid length (should not happen).
    pub fn from_token(inner: R, token: &str) -> Self {
        let key = derive_key(token);
        let iv = [0u8; IV_LEN];
        Self::new(inner, &key, &iv)
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for CryptoReader<R> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        let pinned = std::pin::Pin::new(&mut this.inner);
        match pinned.poll_read(cx, buf) {
            std::task::Poll::Ready(Ok(())) => {
                let filled = buf.filled_mut();
                let new_data = &mut filled[before..];
                this.dec.clone().decrypt(new_data);
                std::task::Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

pub struct CryptoWriter<W> {
    inner: W,
    enc: Aes256CfbEnc,
}

impl<W: AsyncWrite + Unpin> CryptoWriter<W> {
    /// Create a new crypto writer with raw key and IV.
    ///
    /// # Panics
    /// Panics if key or IV length is invalid for AES-256-CFB.
    pub fn new(inner: W, key: &[u8], iv: &[u8]) -> Self {
        let enc = Aes256CfbEnc::new_from_slices(key, iv).expect("invalid key/iv");
        Self { inner, enc }
    }

    /// Create a new crypto writer from auth token.
    ///
    /// # Panics
    /// Panics if key derivation produces invalid length (should not happen).
    pub fn from_token(inner: W, token: &str) -> Self {
        let key = derive_key(token);
        let iv = [0u8; IV_LEN];
        Self::new(inner, &key, &iv)
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for CryptoWriter<W> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        let mut encrypted = buf.to_vec();
        this.enc.clone().encrypt(&mut encrypted);
        let pinned = std::pin::Pin::new(&mut this.inner);
        match pinned.poll_write(cx, &encrypted) {
            std::task::Poll::Ready(Ok(n)) => std::task::Poll::Ready(Ok(n)),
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
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn test_encrypt_decrypt_roundtrip() {
        let key = derive_key("test_token_123");
        let iv = [0u8; IV_LEN];
        let plaintext = b"hello frp crypto world!";

        let mut encrypted = plaintext.to_vec();
        let enc = Aes256CfbEnc::new_from_slices(&key, &iv).unwrap();
        enc.clone().encrypt(&mut encrypted);

        let dec = Aes256CfbDec::new_from_slices(&key, &iv).unwrap();
        dec.clone().decrypt(&mut encrypted);
        assert_eq!(&encrypted, plaintext);
    }

    #[tokio::test]
    async fn test_crypto_reader_writer_pipe() {
        let (reader, writer) = tokio::io::duplex(64);
        let key = derive_key("my_secret");
        let iv = [0u8; IV_LEN];

        let mut crypto_writer = CryptoWriter::new(writer, &key, &iv);
        let mut crypto_reader = CryptoReader::new(reader, &key, &iv);

        let message = b"encrypted message through pipe";
        crypto_writer.write_all(message).await.unwrap();
        crypto_writer.flush().await.unwrap();

        let mut buf = vec![0u8; message.len()];
        crypto_reader.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, message);
    }
}
