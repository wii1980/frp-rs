use std::sync::Arc;
use tokio_rustls::rustls;

/// Generate a server TLS config from cert/key files, optionally with CA for mutual TLS.
///
/// `session_cache_capacity` controls the server session cache size (default 512 when `None`).
///
/// # Errors
/// Returns error string if cert/key/CA files cannot be read or parsed.
pub fn new_server_tls_config(
    cert_path: Option<&str>,
    key_path: Option<&str>,
    ca_path: Option<&str>,
) -> Result<rustls::ServerConfig, String> {
    new_server_tls_config_with_cache(cert_path, key_path, ca_path, None)
}

/// Like [`new_server_tls_config`] but with configurable session cache capacity.
///
/// `session_cache_capacity`: `None` for default (512), `Some(n)` for a custom size.
///
/// # Errors
/// Returns error string if cert/key/CA files cannot be read or parsed.
pub fn new_server_tls_config_with_cache(
    cert_path: Option<&str>,
    key_path: Option<&str>,
    ca_path: Option<&str>,
    session_cache_capacity: Option<usize>,
) -> Result<rustls::ServerConfig, String> {
    let certs = load_certs(cert_path)?;
    let key = load_key(key_path)?;

    let client_verifier = if ca_path.is_some() {
        let mut root_store = rustls::RootCertStore::empty();
        for cert in load_certs(ca_path)? {
            root_store.add(cert).map_err(|e| e.to_string())?;
        }
        rustls::server::WebPkiClientVerifier::builder(Arc::new(root_store))
            .build()
            .map_err(|e| e.to_string())?
    } else {
        Arc::new(rustls::server::NoClientAuth)
    };

    let mut config = rustls::ServerConfig::builder()
        .with_client_cert_verifier(client_verifier)
        .with_single_cert(certs, key)
        .map_err(|e| e.to_string())?;

    let capacity = session_cache_capacity.unwrap_or(512);
    config.session_storage = rustls::server::ServerSessionMemoryCache::new(capacity);

    if let Ok(ticketer) = rustls::crypto::ring::Ticketer::new() {
        config.ticketer = ticketer;
    }

    Ok(config)
}

/// Generate a client TLS config from cert/key/CA files.
///
/// # Errors
/// Returns error string if cert/key/CA files cannot be read or parsed.
pub fn new_client_tls_config(
    cert_path: Option<&str>,
    key_path: Option<&str>,
    ca_path: Option<&str>,
    _server_name: &str,
) -> Result<rustls::ClientConfig, String> {
    if let Some(ca) = ca_path {
        let mut root_store = rustls::RootCertStore::empty();
        for cert in load_certs(Some(ca))? {
            root_store.add(cert).map_err(|e| e.to_string())?;
        }
        let builder = rustls::ClientConfig::builder().with_root_certificates(root_store);
        if let (Some(cp), Some(kp)) = (cert_path, key_path) {
            let certs = load_certs(Some(cp))?;
            let key = load_key(Some(kp))?;
        let mut config = builder
            .with_client_auth_cert(certs, key)
            .map_err(|e| e.to_string())?;
        config.resumption = rustls::client::Resumption::default();
        Ok(config)
    } else {
        let mut config = builder.with_no_client_auth();
        config.resumption = rustls::client::Resumption::default();
        Ok(config)
        }
    } else {
        // No CA specified — mirror Go frp behavior: InsecureSkipVerify = true.
        let mut config = rustls::ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerifier))
            .with_no_client_auth();
        config.resumption = rustls::client::Resumption::default();
        Ok(config)
    }
}

#[derive(Debug)]
struct NoVerifier;

impl rustls::client::danger::ServerCertVerifier for NoVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        vec![
            rustls::SignatureScheme::RSA_PKCS1_SHA256,
            rustls::SignatureScheme::RSA_PKCS1_SHA384,
            rustls::SignatureScheme::RSA_PKCS1_SHA512,
            rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
            rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
            rustls::SignatureScheme::RSA_PSS_SHA256,
            rustls::SignatureScheme::RSA_PSS_SHA384,
            rustls::SignatureScheme::RSA_PSS_SHA512,
            rustls::SignatureScheme::ED25519,
        ]
    }
}

/// Build a server TLS config from cert/key/CA files, falling back to a random
/// self-signed certificate if no cert/key are provided.
///
/// This is the unified entry-point that both the file-based and self-signed
/// paths use, eliminating the duplicated inline builder logic in the server.
///
/// # Errors
/// Returns error string if cert/key/CA files cannot be read, or if the
/// self-signed certificate generation fails when no files are given.
pub fn new_server_tls_config_or_self_signed(
    cert_path: Option<&str>,
    key_path: Option<&str>,
    ca_path: Option<&str>,
    session_cache_capacity: Option<usize>,
) -> Result<rustls::ServerConfig, String> {
    let (certs, key, client_verifier) = if let (Some(cp), Some(kp)) = (cert_path, key_path) {
        let certs = load_certs(Some(cp))?;
        let key = load_key(Some(kp))?;
        let client_verifier: Arc<dyn rustls::server::danger::ClientCertVerifier> = if ca_path.is_some() {
            let mut root_store = rustls::RootCertStore::empty();
            for cert in load_certs(ca_path)? {
                root_store.add(cert).map_err(|e| e.to_string())?;
            }
            rustls::server::WebPkiClientVerifier::builder(Arc::new(root_store))
                .build()
                .map_err(|e| e.to_string())?
        } else {
            Arc::new(rustls::server::NoClientAuth)
        };
        (certs, key, client_verifier)
    } else {
        // No cert/key — generate self-signed
        let (cert_der, key_der_inner) = new_random_self_signed_cert()?;
        let cert = rustls::pki_types::CertificateDer::from(cert_der);
        let key = rustls::pki_types::PrivateKeyDer::Pkcs8(
            rustls::pki_types::PrivatePkcs8KeyDer::from(key_der_inner),
        );
        let client_verifier: Arc<dyn rustls::server::danger::ClientCertVerifier> = Arc::new(rustls::server::NoClientAuth);
        (vec![cert], key, client_verifier)
    };

    let mut config = rustls::ServerConfig::builder()
        .with_client_cert_verifier(client_verifier)
        .with_single_cert(certs, key)
        .map_err(|e| e.to_string())?;

    let capacity = session_cache_capacity.unwrap_or(512);
    config.session_storage = rustls::server::ServerSessionMemoryCache::new(capacity);

    if let Ok(ticketer) = rustls::crypto::ring::Ticketer::new() {
        config.ticketer = ticketer;
    }

    Ok(config)
}

/// Generate a random self-signed TLS certificate (DER-encoded cert + key).
///
/// Matches Go frp's `newRandomTLSKeyPair()` behavior:
/// RSA 2048-bit key, 128-bit random serial, NotBefore=now-1h, NotAfter=now+10y,
/// no Subject, SANs, `KeyUsage`, or `ExtKeyUsage` (bare-bones self-signed).
///
/// # Errors
/// Returns error string if certificate generation fails.
pub fn new_random_self_signed_cert() -> Result<(Vec<u8>, Vec<u8>), String> {
    use std::time::{Duration, SystemTime};

    // Generate RSA 2048-bit key (matches Go's rsa.GenerateKey(rand.Reader, 2048))
    let rsa_key = rsa::RsaPrivateKey::new(&mut rsa::rand_core::OsRng, 2048)
        .map_err(|e| format!("RSA key gen: {e}"))?;

    // Wrap in rcgen KeyPair via PKCS#8 DER (rcgen/ring requires PKCS#8 format)
    let pkcs8_der = rsa::pkcs8::EncodePrivateKey::to_pkcs8_der(&rsa_key)
        .map_err(|e| format!("PKCS#8 encode: {e}"))?;
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(pkcs8_der.as_bytes().to_vec());
    let key_pair = rcgen::KeyPair::from_pkcs8_der_and_sign_algo(
        &key,
        &rcgen::PKCS_RSA_SHA256,
    )
    .map_err(|e| e.to_string())?;

    let mut params = rcgen::CertificateParams::new(vec![]).map_err(|e| e.to_string())?;
    params.serial_number = Some(rcgen::SerialNumber::from_slice(
        &generate_serial_number_128bit()?,
    ));

    let now = SystemTime::now();
    params.not_before = now
        .checked_sub(Duration::from_secs(3600))
        .unwrap_or(now)
        .into();
    params.not_after = now
        .checked_add(Duration::from_secs(365 * 24 * 3600 * 10))
        .unwrap_or(now)
        .into();

    params.key_usages.clear();
    params.extended_key_usages.clear();
    params.name_constraints = None;

    let cert = params.self_signed(&key_pair).map_err(|e| e.to_string())?;
    let cert_der = cert.der().to_vec();
    let key_der = key_pair.serialize_der();
    Ok((cert_der, key_der))
}

/// Generate a cryptographically random 128-bit serial number, matching Go's
/// `rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))`.
fn generate_serial_number_128bit() -> Result<[u8; 16], String> {
    use rand::TryRngCore;
    let mut buf = [0u8; 16];
    rand::rngs::OsRng
        .try_fill_bytes(&mut buf)
        .map_err(|e| format!("serial number generation: {e}"))?;
    Ok(buf)
}

fn load_certs(
    path: Option<&str>,
) -> Result<Vec<rustls::pki_types::CertificateDer<'static>>, String> {
    let path = path.ok_or("cert path required")?;
    let data = std::fs::read(path).map_err(|e| format!("read {path}: {e}"))?;
    rustls_pemfile::certs(&mut data.as_slice())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())
}

fn load_key(path: Option<&str>) -> Result<rustls::pki_types::PrivateKeyDer<'static>, String> {
    let path = path.ok_or("key path required")?;
    let data = std::fs::read(path).map_err(|e| format!("read {path}: {e}"))?;
    rustls_pemfile::private_key(&mut data.as_slice())
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "no private key found".into())
}

/// TLS first byte marker (0x17) used in Go frp to signal TLS before handshake.
const TLS_FIRST_BYTE: u8 = 0x17;
const TLS_RECORD_HEADER: u8 = 0x16;

/// Peek at the first byte to detect TLS signal (0x17 or standard TLS 0x16).
///
/// Returns true if the first byte is the Go-frp custom TLS marker (0x17) or
/// a standard TLS `ClientHello` record type (0x16).
///
/// # Errors
/// Returns error if peek fails.
pub async fn peek_tls_first_byte(stream: &mut tokio::net::TcpStream) -> Result<bool, String> {
    let mut buf = [0u8; 1];
    let n = stream.peek(&mut buf).await
        .map_err(|e| format!("peek failed: {e}"))?;
    if n == 0 {
        return Err("connection closed".into());
    }
    Ok(buf[0] == TLS_FIRST_BYTE || buf[0] == TLS_RECORD_HEADER)
}

/// Consume (read and discard) the Go-frp TLS first byte marker (`0x17`).
///
/// Returns `true` if the `0x17` marker was consumed.
/// Returns `false` if the first byte is `0x16` (standard TLS) — the byte
/// is NOT consumed so the caller can pass the stream directly to a TLS
/// acceptor.
///
/// # Errors
/// Returns error if read fails or first byte is not `0x17` or `0x16`.
pub async fn consume_tls_first_byte(stream: &mut tokio::net::TcpStream) -> Result<bool, String> {
    use tokio::io::AsyncReadExt;
    let mut buf = [0u8; 1];
    stream.peek(&mut buf).await
        .map_err(|e| format!("peek failed: {e}"))?;
    if buf[0] == TLS_RECORD_HEADER {
        return Ok(false);
    }
    // Actually consume the 0x17 byte
    stream.read_exact(&mut buf).await
        .map_err(|e| format!("read first byte failed: {e}"))?;
    if buf[0] != TLS_FIRST_BYTE {
        return Err(format!("unexpected first byte: 0x{:02x}", buf[0]));
    }
    Ok(true)
}

/// Write the TLS first byte marker (0x17).
///
/// # Errors
/// Returns error if write fails.
pub async fn write_tls_first_byte(stream: &mut tokio::net::TcpStream) -> Result<(), String> {
    use tokio::io::AsyncWriteExt;
    stream.write_all(&[TLS_FIRST_BYTE]).await
        .map_err(|e| format!("write first byte failed: {e}"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_random_self_signed_cert_generation() {
        let (cert, key) = new_random_self_signed_cert().expect("generate cert");
        assert!(!cert.is_empty());
        assert!(!key.is_empty());
    }

    #[tokio::test]
    async fn test_peek_tls_first_byte() {
        use tokio::net::{TcpListener, TcpStream};
        use tokio::io::AsyncWriteExt;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let handle = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream.write_all(&[0x17, 0x01, 0x02]).await.unwrap();
            stream.flush().await.unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        });

        let mut stream = TcpStream::connect(addr).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let is_tls = peek_tls_first_byte(&mut stream).await.unwrap();
        assert!(is_tls);
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_write_and_peek_tls_first_byte() {
        use tokio::net::{TcpListener, TcpStream};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let handle = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            consume_tls_first_byte(&mut stream).await.unwrap();
        });

        let mut stream = TcpStream::connect(addr).await.unwrap();
        write_tls_first_byte(&mut stream).await.unwrap();
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_peek_returns_false_for_non_tls() {
        use tokio::net::{TcpListener, TcpStream};
        use tokio::io::AsyncWriteExt;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let handle = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream.write_all(b"GET / HTTP/1.1").await.unwrap();
            stream.flush().await.unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        });

        let mut stream = TcpStream::connect(addr).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let is_tls = peek_tls_first_byte(&mut stream).await.unwrap();
        assert!(!is_tls);
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_consume_wrong_first_byte() {
        use tokio::net::{TcpListener, TcpStream};
        use tokio::io::AsyncWriteExt;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let handle = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream.write_all(&[0x01]).await.unwrap();
            stream.flush().await.unwrap();
        });

        let mut stream = TcpStream::connect(addr).await.unwrap();
        let result = consume_tls_first_byte(&mut stream).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("unexpected first byte"));
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn test_detect_first_byte_roundtrip() {
        use tokio::net::{TcpListener, TcpStream};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server_handle = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let is_tls = peek_tls_first_byte(&mut stream).await.unwrap();
            assert!(is_tls);
            consume_tls_first_byte(&mut stream).await.unwrap();
        });

        let mut client = TcpStream::connect(addr).await.unwrap();
        write_tls_first_byte(&mut client).await.unwrap();
        server_handle.await.unwrap();
    }
}
