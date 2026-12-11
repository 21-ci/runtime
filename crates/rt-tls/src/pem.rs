//! PEM chain + key -> a rustls [`CertifiedKey`] and the validity window.

use std::sync::Arc;

use rustls::crypto::ring::sign::any_supported_type;
use rustls::sign::CertifiedKey;

use crate::TlsError;

/// A usable certificate and its validity (unix ms).
pub struct ParsedCert {
    pub key: Arc<CertifiedKey>,
    pub not_before: i64,
    pub not_after: i64,
}

/// Parse `chain_pem` (leaf first) and the PKCS#8/SEC1/RSA `key_pem`.
pub fn parse_chain(chain_pem: &str, key_pem: &str) -> Result<ParsedCert, TlsError> {
    let chain = rustls_pemfile::certs(&mut chain_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| TlsError::Cert(format!("chain: {e}")))?;
    let Some(leaf) = chain.first() else {
        return Err(TlsError::Cert("empty chain".into()));
    };
    let (_, x509) = x509_parser::parse_x509_certificate(leaf).map_err(|e| TlsError::Cert(format!("leaf: {e}")))?;
    let validity = x509.validity();
    let (not_before, not_after) = (
        validity.not_before.timestamp().saturating_mul(1000),
        validity.not_after.timestamp().saturating_mul(1000),
    );
    let key_der = rustls_pemfile::private_key(&mut key_pem.as_bytes())
        .map_err(|e| TlsError::Cert(format!("key: {e}")))?
        .ok_or_else(|| TlsError::Cert("no private key".into()))?;
    let signer = any_supported_type(&key_der).map_err(|e| TlsError::Cert(format!("key: {e}")))?;
    let key = CertifiedKey::new(chain, signer);
    key.keys_match()
        .map_err(|e| TlsError::Cert(format!("key does not match the certificate: {e}")))?;
    Ok(ParsedCert {
        key: Arc::new(key),
        not_before,
        not_after,
    })
}
