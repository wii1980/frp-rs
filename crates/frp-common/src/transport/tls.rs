use std::sync::Arc;
use tokio_rustls::rustls;

/// Generate a server TLS config from cert/key files, optionally with CA for mutual TLS.
///
/// # Errors
/// Returns error string if cert/key/CA files cannot be read or parsed.
pub fn new_server_tls_config(
    cert_path: Option<&str>,
    key_path: Option<&str>,
    ca_path: Option<&str>,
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

    rustls::ServerConfig::builder()
        .with_client_cert_verifier(client_verifier)
        .with_single_cert(certs, key)
        .map_err(|e| e.to_string())
}

/// Generate a client TLS config, optionally with client cert for mutual TLS.
///
/// # Errors
/// Returns error string if cert/key/CA files cannot be read or parsed.
pub fn new_client_tls_config(
    cert_path: Option<&str>,
    key_path: Option<&str>,
    ca_path: Option<&str>,
    _server_name: &str,
) -> Result<rustls::ClientConfig, String> {
    let mut root_store = rustls::RootCertStore::empty();

    if let Some(ca) = ca_path {
        for cert in load_certs(Some(ca))? {
            root_store.add(cert).map_err(|e| e.to_string())?;
        }
    } else {
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }

    let builder = rustls::ClientConfig::builder().with_root_certificates(root_store);

    if let (Some(cp), Some(kp)) = (cert_path, key_path) {
        let certs = load_certs(Some(cp))?;
        let key = load_key(Some(kp))?;
        builder
            .with_client_auth_cert(certs, key)
            .map_err(|e| e.to_string())
    } else {
        Ok(builder.with_no_client_auth())
    }
}

/// Generate a random self-signed TLS certificate (DER-encoded cert + key).
///
/// # Errors
/// Returns error string if certificate generation fails.
pub fn new_random_self_signed_cert() -> Result<(Vec<u8>, Vec<u8>), String> {
    let certified_key =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).map_err(|e| e.to_string())?;
    let cert_der = certified_key.cert.der().to_vec();
    let key_der = certified_key.key_pair.serialize_der();
    Ok((cert_der, key_der))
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_random_self_signed_cert_generation() {
        let (cert, key) = new_random_self_signed_cert().expect("generate cert");
        assert!(!cert.is_empty());
        assert!(!key.is_empty());
    }
}
