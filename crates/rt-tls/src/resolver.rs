//! SNI resolver: issued certificates by host, plus the ALPN challenge certificate.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use arc_swap::ArcSwap;
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;

use crate::Challenges;

/// ALPN protocol of TLS-ALPN-01 validation connections.
pub const ACME_TLS_ALPN: &[u8] = b"acme-tls/1";

pub struct CertResolver {
    certs: ArcSwap<HashMap<String, Arc<CertifiedKey>>>,
    challenges: Arc<Challenges>,
}

impl fmt::Debug for CertResolver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CertResolver")
            .field("hosts", &self.certs.load().len())
            .finish()
    }
}

fn normalize(host: &str) -> String {
    host.trim_end_matches('.').to_ascii_lowercase()
}

impl CertResolver {
    pub fn new(challenges: Arc<Challenges>) -> Arc<Self> {
        Arc::new(Self {
            certs: ArcSwap::from_pointee(HashMap::new()),
            challenges,
        })
    }

    /// `host` is a name or `*.apex`.
    pub fn set(&self, host: &str, key: Arc<CertifiedKey>) {
        let host = normalize(host);
        self.certs.rcu(|m| {
            let mut m = HashMap::clone(m);
            m.insert(host.clone(), key.clone());
            m
        });
    }

    pub fn remove(&self, host: &str) {
        let host = normalize(host);
        self.certs.rcu(|m| {
            let mut m = HashMap::clone(m);
            m.remove(&host);
            m
        });
    }

    /// Whether a certificate would be served for `host` (exact or wildcard).
    pub fn has(&self, host: &str) -> bool {
        self.lookup(&normalize(host)).is_some()
    }

    fn lookup(&self, host: &str) -> Option<Arc<CertifiedKey>> {
        let map = self.certs.load();
        if let Some(c) = map.get(host) {
            return Some(c.clone());
        }
        let (_, rest) = host.split_once('.')?;
        map.get(&format!("*.{rest}")).cloned()
    }
}

impl ResolvesServerCert for CertResolver {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        // No SNI, or a name without a certificate: handshake failure, no default certificate.
        let name = normalize(hello.server_name()?);
        if hello.alpn().is_some_and(|mut a| a.any(|p| p == ACME_TLS_ALPN)) {
            return self.challenges.alpn_cert(&name);
        }
        self.lookup(&name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse_chain;

    pub(crate) fn self_signed(host: &str) -> (String, String) {
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec![host.to_string()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        (cert.pem(), key.serialize_pem())
    }

    #[test]
    fn exact_and_wildcard_lookup_without_default() {
        let r = CertResolver::new(Challenges::new());
        let (c, k) = self_signed("a.example.com");
        let key = parse_chain(&c, &k).unwrap().key;
        r.set("A.Example.com.", key.clone());
        r.set("*.base.test", key);
        assert!(r.has("a.example.com"));
        assert!(r.has("x.base.test"));
        assert!(!r.has("base.test"));
        assert!(!r.has("b.example.com"));
        assert!(!r.has("a.b.base.test"));
        r.remove("a.example.com");
        assert!(!r.has("a.example.com"));
    }
}
