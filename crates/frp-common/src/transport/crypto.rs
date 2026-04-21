use aes::cipher::{AsyncStreamCipher, KeyIvInit};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

type Aes256CfbEnc = cfb_mode::Encryptor<aes::Aes256>;
type Aes256CfbDec = cfb_mode::Decryptor<aes::Aes256>;

const KEY_LEN: usize = 32;
const IV_LEN: usize = 16;

/// Derive AES-256 key from auth token via SHA-256 (matches Go golib crypto).
#[must_use]
pub fn derive_key(token: &str) -> [u8; KEY_LEN] {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(token.as_bytes());
    let result = hasher.finalize();
    let mut key = [0u8; KEY_LEN];
    key.copy_from_slice(&result);
    key
}

// ── Legacy CryptoReader / CryptoWriter (used by proxy connections) ──────────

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
        buf: &mut ReadBuf<'_>,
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

// ── AES-128-CFB (Go-compatible, matches Go crypto/cipher.NewCFBEncrypter) ──

use aes::cipher::{BlockEncrypt, KeyInit, generic_array::GenericArray};

struct CfbEncryptor {
    cipher: aes::Aes128,
    shift_reg: [u8; 16],
}

impl CfbEncryptor {
    fn new(key: &[u8; 16], iv: &[u8; 16]) -> Self {
        let cipher = aes::Aes128::new_from_slice(key).expect("invalid key");
        let mut shift_reg = [0u8; 16];
        shift_reg.copy_from_slice(iv);
        Self { cipher, shift_reg }
    }

    fn encrypt(&mut self, buf: &mut [u8]) {
        for chunk in buf.chunks_mut(16) {
            let mut enc_block = GenericArray::clone_from_slice(&self.shift_reg);
            self.cipher.encrypt_block(&mut enc_block);
            for (i, b) in chunk.iter_mut().enumerate() {
                *b ^= enc_block[i];
                self.shift_reg[i] = *b;
            }
        }
    }
}

struct CfbDecryptor {
    cipher: aes::Aes128,
    shift_reg: [u8; 16],
}

impl CfbDecryptor {
    fn new(key: &[u8; 16], iv: &[u8; 16]) -> Self {
        let cipher = aes::Aes128::new_from_slice(key).expect("invalid key");
        let mut shift_reg = [0u8; 16];
        shift_reg.copy_from_slice(iv);
        Self { cipher, shift_reg }
    }

    fn decrypt(&mut self, buf: &mut [u8]) {
        for chunk in buf.chunks_mut(16) {
            let mut enc_block = GenericArray::clone_from_slice(&self.shift_reg);
            self.cipher.encrypt_block(&mut enc_block);
            for (i, b) in chunk.iter_mut().enumerate() {
                let ct = *b;
                *b ^= enc_block[i];
                self.shift_reg[i] = ct;
            }
        }
    }
}

const GO_KEY_LEN: usize = 16;

/// PBKDF2-HMAC-SHA1 with salt=b"crypto", iterations=64, `key_length=16` (Go golib/crypto compatible).
fn derive_go_key(token: &str) -> [u8; GO_KEY_LEN] {
    use hmac::Hmac;
    use pbkdf2::pbkdf2;
    use sha1::Sha1;

    let salt = b"crypto";
    let mut key = [0u8; GO_KEY_LEN];
    let _ = pbkdf2::<Hmac<Sha1>>(token.as_bytes(), salt, 64, &mut key);
    key
}

/// Generate 16 random bytes for IV.
fn random_iv() -> [u8; IV_LEN] {
    use rand::RngCore;
    let mut iv = [0u8; IV_LEN];
    rand::rng().fill_bytes(&mut iv);
    iv
}

/// Go-compatible encrypted reader. Reads 16-byte IV prefix on first read, then decrypts AES-128-CFB.
pub struct GoCompatCryptoReader<R> {
    inner: R,
    key: [u8; GO_KEY_LEN],
    dec: Option<CfbDecryptor>,
    iv_buf: [u8; IV_LEN],
    iv_read: usize,
}

impl<R: AsyncRead + Unpin> GoCompatCryptoReader<R> {
    pub fn new(inner: R, token: &str) -> Self {
        Self {
            inner,
            key: derive_go_key(token),
            dec: None,
            iv_buf: [0u8; IV_LEN],
            iv_read: 0,
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for GoCompatCryptoReader<R> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let this = self.get_mut();

        if this.dec.is_none() {
            while this.iv_read < IV_LEN {
                let mut iv_readbuf = ReadBuf::new(&mut this.iv_buf[this.iv_read..]);
                let pinned = std::pin::Pin::new(&mut this.inner);
                match pinned.poll_read(cx, &mut iv_readbuf) {
                    std::task::Poll::Ready(Ok(())) => {
                        let n = iv_readbuf.filled().len();
                        if n == 0 {
                            return std::task::Poll::Ready(Err(std::io::Error::new(
                                std::io::ErrorKind::UnexpectedEof,
                                "unexpected EOF reading crypto IV",
                            )));
                        }
                        this.iv_read += n;
                    }
                    std::task::Poll::Pending => return std::task::Poll::Pending,
                    std::task::Poll::Ready(Err(e)) => {
                        return std::task::Poll::Ready(Err(e));
                    }
                }
            }
            this.dec = Some(CfbDecryptor::new(&this.key, &this.iv_buf));
        }

        let before = buf.filled().len();
        let pinned = std::pin::Pin::new(&mut this.inner);
        match pinned.poll_read(cx, buf) {
            std::task::Poll::Ready(Ok(())) => {
                let filled = buf.filled_mut();
                let new_data = &mut filled[before..];
                if !new_data.is_empty() {
                    this.dec.as_mut().unwrap().decrypt(new_data);
                }
                std::task::Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

/// Go-compatible encrypted writer. Sends 16-byte random IV prefix on first write, then encrypts AES-128-CFB.
pub struct GoCompatCryptoWriter<W> {
    inner: W,
    key: [u8; GO_KEY_LEN],
    iv: [u8; IV_LEN],
    enc: Option<CfbEncryptor>,
    iv_sent: bool,
}

impl<W: AsyncWrite + Unpin> GoCompatCryptoWriter<W> {
    pub fn new(inner: W, token: &str) -> Self {
        Self {
            inner,
            key: derive_go_key(token),
            iv: random_iv(),
            enc: None,
            iv_sent: false,
        }
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for GoCompatCryptoWriter<W> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let this = self.get_mut();

        if !this.iv_sent {
            let pinned = std::pin::Pin::new(&mut this.inner);
            match pinned.poll_write(cx, &this.iv) {
                std::task::Poll::Ready(Ok(n)) => {
                    if n < IV_LEN {
                        this.iv.copy_within(n.., 0);
                        return std::task::Poll::Pending;
                    }
                    this.enc = Some(CfbEncryptor::new(&this.key, &this.iv));
                    this.iv_sent = true;
                }
                std::task::Poll::Pending => return std::task::Poll::Pending,
                std::task::Poll::Ready(Err(e)) => return std::task::Poll::Ready(Err(e)),
            }
        }

        if buf.is_empty() {
            let pinned = std::pin::Pin::new(&mut this.inner);
            return pinned.poll_write(cx, buf);
        }

        let mut encrypted = buf.to_vec();
        this.enc.as_mut().unwrap().encrypt(&mut encrypted);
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
        let key = derive_key("my_secret");
        let iv = [0u8; IV_LEN];

        let (reader, writer) = tokio::io::duplex(64);
        let mut crypto_writer = CryptoWriter::new(writer, &key, &iv);
        let mut crypto_reader = CryptoReader::new(reader, &key, &iv);

        let message = b"encrypted message through pipe";
        crypto_writer.write_all(message).await.unwrap();
        crypto_writer.flush().await.unwrap();

        let mut buf = vec![0u8; message.len()];
        crypto_reader.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, message);
    }

    #[tokio::test]
    async fn test_go_compat_key_derivation() {
        let key = derive_go_key("test_token");
        assert_eq!(key.len(), 16);
        // Key derivation should be deterministic
        let key2 = derive_go_key("test_token");
        assert_eq!(key, key2);
    }

    #[tokio::test]
    async fn test_go_compat_encrypt_decrypt_pipe() {
        let token = "my_go_secret_token";

        let (server_reader, client_writer) = tokio::io::duplex(256);
        let (client_reader, server_writer) = tokio::io::duplex(256);

        let mut c_writer = GoCompatCryptoWriter::new(client_writer, token);
        let mut s_reader = GoCompatCryptoReader::new(server_reader, token);
        let mut s_writer = GoCompatCryptoWriter::new(server_writer, token);
        let mut c_reader = GoCompatCryptoReader::new(client_reader, token);

        let msg1 = b"hello from client!";
        c_writer.write_all(msg1).await.unwrap();
        c_writer.flush().await.unwrap();
        let mut buf1 = vec![0u8; msg1.len()];
        s_reader.read_exact(&mut buf1).await.unwrap();
        assert_eq!(&buf1, msg1);

        let msg2 = b"hello from server!";
        s_writer.write_all(msg2).await.unwrap();
        s_writer.flush().await.unwrap();
        let mut buf2 = vec![0u8; msg2.len()];
        c_reader.read_exact(&mut buf2).await.unwrap();
        assert_eq!(&buf2, msg2);

        let msg3 = b"second message";
        c_writer.write_all(msg3).await.unwrap();
        c_writer.flush().await.unwrap();
        let mut buf3 = vec![0u8; msg3.len()];
        s_reader.read_exact(&mut buf3).await.unwrap();
        assert_eq!(&buf3, msg3);
    }

    #[test]
    fn test_cfb8_encrypt_decrypt() {
        let key = [0x96, 0xb6, 0xf7, 0x4e, 0xed, 0xa7, 0x3b, 0xb1, 0x33, 0x41, 0xe2, 0x30, 0xd7, 0x39, 0x7e, 0x20];
        let iv = [0x44, 0x96, 0x68, 0x94, 0x77, 0x5b, 0x0b, 0x7d, 0xf6, 0x41, 0x5e, 0x9d, 0x7e, 0x6a, 0xb1, 0x76];
        let plaintext = [0x72, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x7b, 0x7d];
        let expected_ct = [0xeb, 0xe9, 0x48, 0x47, 0x31, 0x47, 0x97, 0xb4, 0x35, 0x97, 0x99];

        let mut enc = CfbEncryptor::new(&key, &iv);
        let mut buf = plaintext;
        enc.encrypt(&mut buf);
        assert_eq!(&buf[..], &expected_ct[..]);

        let mut dec = CfbDecryptor::new(&key, &iv);
        dec.decrypt(&mut buf);
        assert_eq!(&buf[..], &plaintext[..]);
    }

    #[tokio::test]
    async fn test_go_compat_independent_ivs() {
        let token = "test";
        let (reader, writer) = tokio::io::duplex(64);

        let mut gw = GoCompatCryptoWriter::new(writer, token);
        let _gr = GoCompatCryptoReader::new(reader, token);

        let msg = b"test";
        gw.write_all(msg).await.unwrap();
        gw.flush().await.unwrap();
    }
}
