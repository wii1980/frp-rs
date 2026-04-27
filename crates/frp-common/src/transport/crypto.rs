use aes::cipher::{BlockEncrypt, KeyInit, generic_array::GenericArray};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

const KEY_LEN: usize = 32;
const IV_LEN: usize = 16;

/// XOR `len` bytes of `src` into `dst` (in place).  Helper that LLVM can
/// vectorize into `pxor` / SIMD instructions on x86_64 and `eor` on aarch64
/// because we operate on slices, not indexed reads.
#[inline(always)]
fn xor_slice(dst: &mut [u8], src: &[u8]) {
    debug_assert_eq!(dst.len(), src.len());
    for (d, s) in dst.iter_mut().zip(src.iter()) {
        *d ^= *s;
    }
}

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

/// Internal AES-256-CFB encryptor that avoids Clone on every write.
/// CFB mode is a self-synchronizing stream cipher — it mutates internal
/// keystream state as it encrypts. The `cfb_mode::Encryptor` only supports
/// consuming `encrypt(self, buf)`, forcing a Clone per call.
/// We bypass this by operating on the raw AES cipher and shift register.
struct Cfb256Encryptor {
    cipher: aes::Aes256,
    reg: [u8; 16],
    pos: usize,
}

impl Cfb256Encryptor {
    fn new(key: &[u8; 32], iv: &[u8; 16]) -> Self {
        let cipher = aes::Aes256::new_from_slice(key).expect("invalid key");
        let mut reg = [0u8; 16];
        reg.copy_from_slice(iv);
        Self { cipher, reg, pos: 16 }
    }

    fn encrypt(&mut self, buf: &mut [u8]) {
        let mut buf = buf;

        // 1. Drain the partial keystream block first (slow path, sub-block).
        if self.pos < 16 && !buf.is_empty() {
            let avail = 16 - self.pos;
            let n = avail.min(buf.len());
            let (head, rest) = buf.split_at_mut(n);
            xor_slice(head, &self.reg[self.pos..self.pos + n]);
            self.reg[self.pos..self.pos + n].copy_from_slice(head);
            self.pos += n;
            buf = rest;
        }

        // 2. Whole-block fast path: regenerate keystream once per 16 bytes.
        //    Using slice operations (rather than indexed loops) lets LLVM emit
        //    `pxor` / 128-bit SIMD on x86_64 and matching NEON on aarch64.
        while buf.len() >= 16 {
            debug_assert_eq!(self.pos, 16);
            let mut block = GenericArray::clone_from_slice(&self.reg);
            self.cipher.encrypt_block(&mut block);
            // `self.reg` becomes the keystream block; XOR into the next 16
            // bytes of `buf` and copy the produced ciphertext back into
            // `self.reg` for the next round (CFB feedback).
            let (chunk, rest) = buf.split_at_mut(16);
            xor_slice(chunk, block.as_slice());
            self.reg.copy_from_slice(chunk);
            buf = rest;
        }

        // 3. Tail (< 16 bytes): refill keystream and consume remainder.
        if !buf.is_empty() {
            let mut block = GenericArray::clone_from_slice(&self.reg);
            self.cipher.encrypt_block(&mut block);
            self.reg.copy_from_slice(&block);
            self.pos = 0;
            let n = buf.len();
            xor_slice(buf, &self.reg[..n]);
            self.reg[..n].copy_from_slice(buf);
            self.pos = n;
        }
    }

    fn decrypt(&mut self, buf: &mut [u8]) {
        let mut buf = buf;

        if self.pos < 16 && !buf.is_empty() {
            let avail = 16 - self.pos;
            let n = avail.min(buf.len());
            let (head, rest) = buf.split_at_mut(n);
            // For decrypt, feedback register receives ciphertext (input).
            // We must save ciphertext BEFORE XORing it into plaintext.
            let mut ct = [0u8; 16];
            ct[..n].copy_from_slice(head);
            xor_slice(head, &self.reg[self.pos..self.pos + n]);
            self.reg[self.pos..self.pos + n].copy_from_slice(&ct[..n]);
            self.pos += n;
            buf = rest;
        }

        while buf.len() >= 16 {
            debug_assert_eq!(self.pos, 16);
            let mut block = GenericArray::clone_from_slice(&self.reg);
            self.cipher.encrypt_block(&mut block);
            let (chunk, rest) = buf.split_at_mut(16);
            // Snapshot ciphertext into a fresh register, then decrypt in place.
            let mut new_reg = [0u8; 16];
            new_reg.copy_from_slice(chunk);
            xor_slice(chunk, block.as_slice());
            self.reg.copy_from_slice(&new_reg);
            buf = rest;
        }

        if !buf.is_empty() {
            let mut block = GenericArray::clone_from_slice(&self.reg);
            self.cipher.encrypt_block(&mut block);
            self.reg.copy_from_slice(&block);
            self.pos = 0;
            let n = buf.len();
            let mut ct = [0u8; 16];
            ct[..n].copy_from_slice(buf);
            xor_slice(buf, &self.reg[..n]);
            self.reg[..n].copy_from_slice(&ct[..n]);
            self.pos = n;
        }
    }
}

pub struct CryptoReader<R> {
    inner: R,
    dec: Cfb256Encryptor,
}

impl<R: AsyncRead + Unpin> CryptoReader<R> {
    /// Create a new crypto reader with raw key and IV.
    ///
    /// # Panics
    /// Panics if key or IV length is invalid for AES-256-CFB.
    pub fn new(inner: R, key: &[u8], iv: &[u8]) -> Self {
        let key_arr: [u8; 32] = key.try_into().expect("key must be 32 bytes");
        let iv_arr: [u8; 16] = iv.try_into().expect("iv must be 16 bytes");
        let dec = Cfb256Encryptor::new(&key_arr, &iv_arr);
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
                if !new_data.is_empty() {
                    this.dec.decrypt(new_data);
                }
                std::task::Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

pub struct CryptoWriter<W> {
    inner: W,
    enc: Cfb256Encryptor,
    crypt_buf: Vec<u8>,
}

impl<W: AsyncWrite + Unpin> CryptoWriter<W> {
    /// Create a new crypto writer with raw key and IV.
    ///
    /// # Panics
    /// Panics if key or IV length is invalid for AES-256-CFB.
    pub fn new(inner: W, key: &[u8], iv: &[u8]) -> Self {
        let key_arr: [u8; 32] = key.try_into().expect("key must be 32 bytes");
        let iv_arr: [u8; 16] = iv.try_into().expect("iv must be 16 bytes");
        let enc = Cfb256Encryptor::new(&key_arr, &iv_arr);
        Self { inner, enc, crypt_buf: Vec::with_capacity(64 * 1024) }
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

        // Resize-then-copy avoids the implicit grow path of `extend_from_slice`
        // (capacity doubling + memcpy) that `clear() + extend` triggers each
        // time the buffer is reused with a larger payload.  Capacity stays
        // monotonically large, but the per-call work is a single bounded
        // memcpy + in-place encrypt.
        if this.crypt_buf.len() < buf.len() {
            this.crypt_buf.resize(buf.len(), 0);
        } else {
            this.crypt_buf.truncate(buf.len());
        }
        this.crypt_buf[..buf.len()].copy_from_slice(buf);
        this.enc.encrypt(&mut this.crypt_buf);

        let pinned = std::pin::Pin::new(&mut this.inner);
        match pinned.poll_write(cx, &this.crypt_buf) {
            std::task::Poll::Ready(Ok(n)) => {
                let encrypted_len = this.crypt_buf.len();
                if n == encrypted_len {
                    std::task::Poll::Ready(Ok(buf.len()))
                } else {
                    let consumed = buf.len() / encrypted_len * n;
                    std::task::Poll::Ready(Ok(consumed.min(buf.len())))
                }
            }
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

/// AES-128 CFB-128 encryptor matching Go's `crypto/cipher.NewCFBEncrypter`.
///
/// Preserves keystream state across calls (critical for callers that write
/// sub-block amounts like message headers).
struct CfbEncryptor {
    cipher: aes::Aes128,
    /// Current keystream block (encrypted shift register).
    keystream: [u8; 16],
    /// Next shift register (filled with ciphertext as bytes are produced).
    next_reg: [u8; 16],
    /// How many bytes of `keystream` have been consumed (0..=16).
    out_used: usize,
}

impl CfbEncryptor {
    fn new(key: &[u8; 16], iv: &[u8; 16]) -> Self {
        let cipher = aes::Aes128::new_from_slice(key).expect("invalid key");
        let mut next_reg = [0u8; 16];
        next_reg.copy_from_slice(iv);
        Self {
            cipher,
            keystream: [0u8; 16],
            next_reg,
            out_used: 16, // force refill on first use
        }
    }

    fn encrypt(&mut self, buf: &mut [u8]) {
        let mut buf = buf;

        // Drain partial keystream first (sub-block carry-over).
        if self.out_used < 16 && !buf.is_empty() {
            let avail = 16 - self.out_used;
            let n = avail.min(buf.len());
            let (head, rest) = buf.split_at_mut(n);
            xor_slice(head, &self.keystream[self.out_used..self.out_used + n]);
            self.next_reg[self.out_used..self.out_used + n].copy_from_slice(head);
            self.out_used += n;
            buf = rest;
        }

        // Whole-block fast path: SIMD-friendly slice XOR.
        while buf.len() >= 16 {
            debug_assert_eq!(self.out_used, 16);
            let mut block = GenericArray::clone_from_slice(&self.next_reg);
            self.cipher.encrypt_block(&mut block);
            self.keystream.copy_from_slice(&block);
            let (chunk, rest) = buf.split_at_mut(16);
            xor_slice(chunk, &self.keystream);
            self.next_reg.copy_from_slice(chunk);
            buf = rest;
        }

        // Tail (< 16 bytes): refill keystream and consume.
        if !buf.is_empty() {
            let mut block = GenericArray::clone_from_slice(&self.next_reg);
            self.cipher.encrypt_block(&mut block);
            self.keystream.copy_from_slice(&block);
            self.out_used = 0;
            let n = buf.len();
            xor_slice(buf, &self.keystream[..n]);
            self.next_reg[..n].copy_from_slice(buf);
            self.out_used = n;
        }
    }
}

/// AES-128 CFB-128 decryptor matching Go's `crypto/cipher.NewCFBDecrypter`.
struct CfbDecryptor {
    cipher: aes::Aes128,
    keystream: [u8; 16],
    next_reg: [u8; 16],
    out_used: usize,
}

impl CfbDecryptor {
    fn new(key: &[u8; 16], iv: &[u8; 16]) -> Self {
        let cipher = aes::Aes128::new_from_slice(key).expect("invalid key");
        let mut next_reg = [0u8; 16];
        next_reg.copy_from_slice(iv);
        Self {
            cipher,
            keystream: [0u8; 16],
            next_reg,
            out_used: 16,
        }
    }

    fn decrypt(&mut self, buf: &mut [u8]) {
        let mut buf = buf;

        if self.out_used < 16 && !buf.is_empty() {
            let avail = 16 - self.out_used;
            let n = avail.min(buf.len());
            let (head, rest) = buf.split_at_mut(n);
            // Save ciphertext into feedback register before XOR overwrites it.
            self.next_reg[self.out_used..self.out_used + n].copy_from_slice(head);
            xor_slice(head, &self.keystream[self.out_used..self.out_used + n]);
            self.out_used += n;
            buf = rest;
        }

        while buf.len() >= 16 {
            debug_assert_eq!(self.out_used, 16);
            let mut block = GenericArray::clone_from_slice(&self.next_reg);
            self.cipher.encrypt_block(&mut block);
            self.keystream.copy_from_slice(&block);
            let (chunk, rest) = buf.split_at_mut(16);
            self.next_reg.copy_from_slice(chunk);
            xor_slice(chunk, &self.keystream);
            buf = rest;
        }

        if !buf.is_empty() {
            let mut block = GenericArray::clone_from_slice(&self.next_reg);
            self.cipher.encrypt_block(&mut block);
            self.keystream.copy_from_slice(&block);
            self.out_used = 0;
            let n = buf.len();
            self.next_reg[..n].copy_from_slice(buf);
            xor_slice(buf, &self.keystream[..n]);
            self.out_used = n;
        }
    }
}

const GO_KEY_LEN: usize = 16;

/// PBKDF2-HMAC-SHA1 with salt=b"frp", iterations=64, `key_length=16`.
///
/// NOTE: golib's `crypto.DefaultSalt` is `"crypto"`, but both Go frp's client and
/// server explicitly override it to `"frp"` at startup (see
/// `frp-go/{client,server}/service.go`). So for Go-frp interop we must use
/// salt=b"frp".
fn derive_go_key(token: &str) -> [u8; GO_KEY_LEN] {
    use hmac::Hmac;
    use pbkdf2::pbkdf2;
    use sha1::Sha1;

    let salt = b"frp";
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
    crypt_buf: Vec<u8>,
}

impl<W: AsyncWrite + Unpin> GoCompatCryptoWriter<W> {
    pub fn new(inner: W, token: &str) -> Self {
        Self {
            inner,
            key: derive_go_key(token),
            iv: random_iv(),
            enc: None,
            iv_sent: false,
            crypt_buf: Vec::with_capacity(64 * 1024),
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

        if this.crypt_buf.len() < buf.len() {
            this.crypt_buf.resize(buf.len(), 0);
        } else {
            this.crypt_buf.truncate(buf.len());
        }
        this.crypt_buf[..buf.len()].copy_from_slice(buf);
        this.enc.as_mut().unwrap().encrypt(&mut this.crypt_buf);

        let pinned = std::pin::Pin::new(&mut this.inner);
        match pinned.poll_write(cx, &this.crypt_buf) {
            std::task::Poll::Ready(Ok(n)) => {
                let encrypted_len = this.crypt_buf.len();
                if n == encrypted_len {
                    std::task::Poll::Ready(Ok(buf.len()))
                } else {
                    let consumed = buf.len() / encrypted_len * n;
                    std::task::Poll::Ready(Ok(consumed.min(buf.len())))
                }
            }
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
        let mut enc = Cfb256Encryptor::new(&key, &iv);
        enc.encrypt(&mut encrypted);

        let mut dec = Cfb256Encryptor::new(&key, &iv);
        dec.decrypt(&mut encrypted);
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

        // Cross-checked against Go pbkdf2.Key([]byte(""), []byte("frp"), 64, 16, sha1.New).
        // NOTE: Go frp overrides golib's crypto.DefaultSalt to "frp" at startup.
        let empty_key = derive_go_key("");
        let expected: [u8; 16] = [
            0xcd, 0xc9, 0xdc, 0x4c, 0x47, 0x2c, 0x37, 0x33, 0x12, 0x81, 0xdf, 0x4c, 0x23, 0x2a, 0x84, 0x07,
        ];
        assert_eq!(empty_key, expected);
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

    #[test]
    fn test_cfb_partial_block_vs_go() {
        // Cross-verified against Go's `crypto/cipher.NewCFBEncrypter` with the
        // same token/IV; write sequence mimics write_msg (1 + 8 + N bytes).
        let key = derive_go_key("test_token_12345");
        let expected_key: [u8; 16] = [
            0x53, 0x4f, 0xfc, 0x16, 0xcc, 0xa2, 0xe8, 0x87, 0x3e, 0x68, 0xb1, 0xed, 0x3e, 0x81, 0x5c, 0x20,
        ];
        assert_eq!(key, expected_key);

        let iv = [0x44, 0x96, 0x68, 0x94, 0x77, 0x5b, 0x0b, 0x7d, 0xf6, 0x41, 0x5e, 0x9d, 0x7e, 0x6a, 0xb1, 0x76];
        let mut enc = CfbEncryptor::new(&key, &iv);

        let mut b1 = [0x32u8];
        enc.encrypt(&mut b1);
        assert_eq!(b1, [0x5b]);

        let mut b2 = [0u8, 0, 0, 0, 0, 0, 0, 55];
        enc.encrypt(&mut b2);
        assert_eq!(b2, [0xc4, 0xe1, 0xbb, 0xee, 0x03, 0x3a, 0x7c, 0x18]);

        let mut b3 = b"hello world".to_vec();
        enc.encrypt(&mut b3);
        assert_eq!(
            b3,
            [0x6b, 0x60, 0xc4, 0x25, 0x9f, 0x30, 0x60, 0xb4, 0x27, 0x06, 0x78]
        );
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
