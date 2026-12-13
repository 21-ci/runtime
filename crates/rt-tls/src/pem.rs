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

/// Whether the leaf of `chain_pem` names `host` (a DNS SAN, exact or a one-label `*.` wildcard;
/// the subject CN is not consulted).
pub fn covers(chain_pem: &str, host: &str) -> Result<bool, TlsError> {
    use x509_parser::extensions::GeneralName;
    let chain = rustls_pemfile::certs(&mut chain_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| TlsError::Cert(format!("chain: {e}")))?;
    let Some(leaf) = chain.first() else {
        return Err(TlsError::Cert("empty chain".into()));
    };
    let (_, x509) = x509_parser::parse_x509_certificate(leaf).map_err(|e| TlsError::Cert(format!("leaf: {e}")))?;
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    let wild = host.split_once('.').map(|(_, rest)| format!("*.{rest}"));
    let san = x509
        .subject_alternative_name()
        .map_err(|e| TlsError::Cert(format!("subject alternative names: {e}")))?;
    Ok(san.is_some_and(|ext| {
        ext.value.general_names.iter().any(|n| match n {
            GeneralName::DNSName(d) => {
                let d = d.to_ascii_lowercase();
                d == host || wild.as_deref() == Some(d.as_str())
            }
            _ => false,
        })
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn covers_matches_exact_and_one_label_wildcard() {
        let (c, _) = pair("a.test");
        assert!(covers(&c, "A.test.").unwrap());
        assert!(!covers(&c, "b.test").unwrap());
        let (w, _) = pair("*.w.test");
        assert!(covers(&w, "x.w.test").unwrap());
        assert!(!covers(&w, "w.test").unwrap());
        assert!(!covers(&w, "x.y.w.test").unwrap());
        assert!(covers("", "a.test").is_err());
    }

    fn pair(host: &str) -> (String, String) {
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec![host.to_string()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        (cert.pem(), key.serialize_pem())
    }

    fn err(r: Result<ParsedCert, TlsError>) -> String {
        match r {
            Ok(_) => panic!("expected an error"),
            Err(e) => e.to_string(),
        }
    }

    #[test]
    fn parses_validity_window() {
        let (c, k) = pair("a.test");
        let p = parse_chain(&c, &k).unwrap();
        assert!(p.not_before < p.not_after);
    }

    #[test]
    fn rejects_empty_chain_missing_key_and_mismatch() {
        let (c, k) = pair("a.test");
        let (_, other_key) = pair("b.test");
        assert!(err(parse_chain("", &k)).contains("empty chain"));
        assert!(err(parse_chain(&c, "")).contains("no private key"));
        assert!(err(parse_chain(&c, &other_key)).contains("does not match"));
    }

    #[test]
    fn rejects_garbage_leaf_and_unusable_key() {
        let (c, k) = pair("a.test");
        let bad_leaf = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
        assert!(err(parse_chain(bad_leaf, &k)).contains("leaf"));
        let bad_key = "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n";
        assert!(err(parse_chain(&c, bad_key)).contains("key"));
    }
}
