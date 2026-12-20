//! Pending challenge material shared between the ACME task and the serving paths.

use std::sync::Arc;

use dashmap::DashMap;
use rcgen::{CertificateParams, CustomExtension, KeyPair};
use rustls::crypto::ring::sign::any_supported_type;
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::sign::CertifiedKey;

use crate::TlsError;

/// HTTP-01 responses (token -> key authorization) and TLS-ALPN-01 certificates (host -> cert).
#[derive(Default)]
pub struct Challenges {
    http: DashMap<String, String>,
    alpn: DashMap<String, Arc<CertifiedKey>>,
}

impl Challenges {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn put_http(&self, token: &str, key_authorization: &str) {
        self.http.insert(token.to_string(), key_authorization.to_string());
    }

    pub fn remove_http(&self, token: &str) {
        self.http.remove(token);
    }

    /// Body to answer `GET /.well-known/acme-challenge/{token}` with.
    pub fn http_response(&self, token: &str) -> Option<String> {
        self.http.get(token).map(|v| v.clone())
    }

    /// Publish the self-signed `acmeIdentifier` certificate of `host` (RFC 8737) for the
    /// SHA-256 `digest` of the key authorization.
    pub fn put_alpn(&self, host: &str, digest: &[u8]) -> Result<(), TlsError> {
        let cert = alpn_cert(host, digest)?;
        self.alpn.insert(host.to_ascii_lowercase(), Arc::new(cert));
        Ok(())
    }

    pub fn remove_alpn(&self, host: &str) {
        self.alpn.remove(&host.to_ascii_lowercase());
    }

    pub fn alpn_cert(&self, host: &str) -> Option<Arc<CertifiedKey>> {
        self.alpn.get(host).map(|c| c.clone())
    }
}

fn alpn_cert(host: &str, digest: &[u8]) -> Result<CertifiedKey, TlsError> {
    let cert_err = |e: &dyn std::fmt::Display| TlsError::Cert(format!("alpn challenge cert: {e}"));
    let mut params = CertificateParams::new(vec![host.to_string()]).map_err(|e| cert_err(&e))?;
    params.custom_extensions = vec![CustomExtension::new_acme_identifier(digest)];
    let key = KeyPair::generate().map_err(|e| cert_err(&e))?;
    let cert = params.self_signed(&key).map_err(|e| cert_err(&e))?;
    let der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der()));
    let signer = any_supported_type(&der).map_err(|e| cert_err(&e))?;
    Ok(CertifiedKey::new(vec![cert.der().clone()], signer))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_round_trip() {
        let c = Challenges::default();
        assert_eq!(c.http_response("t"), None);
        c.put_http("t", "t.thumb");
        assert_eq!(c.http_response("t").as_deref(), Some("t.thumb"));
        c.remove_http("t");
        assert_eq!(c.http_response("t"), None);
    }

    #[test]
    fn alpn_cert_is_built_and_removed() {
        let c = Challenges::default();
        c.put_alpn("Example.com", &[7u8; 32]).unwrap();
        assert!(c.alpn_cert("example.com").is_some());
        c.remove_alpn("EXAMPLE.com");
        assert!(c.alpn_cert("example.com").is_none());
    }
}
