//! Node id (ULID persisted under `<data_dir>/cluster/node_id`), cluster CA and node certificates.

use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;

use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose, PublicKeyData, SignatureAlgorithm, PKCS_ECDSA_P256_SHA256, PKCS_ECDSA_P384_SHA384,
};
use sha2::{Digest, Sha256};
use x509_parser::prelude::{FromDer, X509CertificationRequest};

use crate::ClusterError;

const NODE_ID_FILE: &str = "node_id";
const CA_VALIDITY_YEARS: i32 = 20;
/// Node leaf lifetime; members renew during the final thirty days.
const NODE_VALIDITY_DAYS: i64 = 365;

fn internal(e: impl std::fmt::Display) -> ClusterError {
    ClusterError::Internal(e.to_string())
}

/// Write `contents` to `path` with mode 0600 (replacing any existing file atomically).
pub fn write_private(path: &Path, contents: &[u8]) -> Result<(), ClusterError> {
    let tmp = path.with_extension("tmp");
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&tmp)?;
    f.write_all(contents)?;
    f.sync_all()?;
    drop(f);
    std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeIdentity {
    pub node_id: String,
}

impl NodeIdentity {
    pub fn load_or_create(data_dir: &Path) -> Result<Self, ClusterError> {
        let dir = data_dir.join("cluster");
        std::fs::create_dir_all(&dir)?;
        let path = dir.join(NODE_ID_FILE);
        match std::fs::read_to_string(&path) {
            Ok(s) => {
                let id = s.trim();
                if id.parse::<ulid::Ulid>().is_err() {
                    return Err(ClusterError::Internal(format!(
                        "{} does not hold a valid node id",
                        path.display()
                    )));
                }
                Ok(Self { node_id: id.to_owned() })
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let node_id = ulid::Ulid::new().to_string();
                write_private(&path, node_id.as_bytes())?;
                Ok(Self { node_id })
            }
            Err(e) => Err(e.into()),
        }
    }
}

/// The SAN every node certificate carries.
pub fn node_san(node_id: &str) -> String {
    format!("node-{node_id}.rt-cluster")
}

fn ca_params(cluster_id: &str) -> Result<CertificateParams, ClusterError> {
    let mut p = CertificateParams::new(Vec::<String>::new()).map_err(internal)?;
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, format!("rt-cluster-ca {cluster_id}"));
    p.distinguished_name = dn;
    p.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    p.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    p.not_before = rcgen::date_time_ymd(2024, 1, 1);
    p.not_after = rcgen::date_time_ymd(2024 + CA_VALIDITY_YEARS, 1, 1);
    Ok(p)
}

/// Cluster certificate authority; its key stays on the cluster creator.
pub struct ClusterCa {
    cluster_id: String,
    cert_pem: String,
    cert_der: Vec<u8>,
    key: KeyPair,
}

impl ClusterCa {
    pub fn create(cluster_id: &str) -> Result<Self, ClusterError> {
        let key = KeyPair::generate().map_err(internal)?;
        let cert = ca_params(cluster_id)?.self_signed(&key).map_err(internal)?;
        Ok(Self {
            cluster_id: cluster_id.to_owned(),
            cert_pem: cert.pem(),
            cert_der: cert.der().to_vec(),
            key,
        })
    }

    /// Rebuild a CA persisted as `cert_pem` + `key_pem`.
    pub fn from_pem(cluster_id: &str, cert_pem: &str, key_pem: &str) -> Result<Self, ClusterError> {
        let key = KeyPair::from_pem(key_pem).map_err(internal)?;
        let (_, pem) = x509_parser::pem::parse_x509_pem(cert_pem.as_bytes()).map_err(internal)?;
        Ok(Self {
            cluster_id: cluster_id.to_owned(),
            cert_pem: cert_pem.to_owned(),
            cert_der: pem.contents,
            key,
        })
    }

    pub fn cert_pem(&self) -> String {
        self.cert_pem.clone()
    }

    pub fn key_pem(&self) -> String {
        self.key.serialize_pem()
    }

    /// Lowercase hex SHA-256 of the CA certificate DER.
    pub fn sha256_hex(&self) -> String {
        sha256_hex(&self.cert_der)
    }

    /// Verify the CSR self-signature and issue a leaf for the CSR's own key, with SAN
    /// `node-<node_id>.rt-cluster` regardless of what the CSR asked for.
    pub fn sign_node_csr(&self, csr_pem: &str, node_id: &str) -> Result<String, ClusterError> {
        self.sign_node_csr_with_validity(
            csr_pem,
            node_id,
            std::time::Duration::from_secs(NODE_VALIDITY_DAYS as u64 * 86_400),
        )
    }

    /// Explicit validity for short-lived certificates and renewal tests.
    pub fn sign_node_csr_with_validity(
        &self,
        csr_pem: &str,
        node_id: &str,
        validity: std::time::Duration,
    ) -> Result<String, ClusterError> {
        let invalid = |m: &str| ClusterError::Invalid(format!("csr: {m}"));
        let (_, pem) = x509_parser::pem::parse_x509_pem(csr_pem.as_bytes()).map_err(|_| invalid("not PEM"))?;
        if pem.label != "CERTIFICATE REQUEST" {
            return Err(invalid("not a certificate request"));
        }
        let (rest, csr) = X509CertificationRequest::from_der(&pem.contents).map_err(|_| invalid("malformed"))?;
        if !rest.is_empty() {
            return Err(invalid("trailing data"));
        }
        csr.verify_signature().map_err(|_| invalid("bad signature"))?;
        let spki = &csr.certification_request_info.subject_pki;
        let curve = spki
            .algorithm
            .parameters
            .as_ref()
            .and_then(|p| p.as_oid().ok())
            .map(|o| o.to_id_string());
        let alg = match curve.as_deref() {
            Some("1.2.840.10045.3.1.7") => &PKCS_ECDSA_P256_SHA256,
            Some("1.3.132.0.34") => &PKCS_ECDSA_P384_SHA384,
            _ => return Err(invalid("unsupported curve")),
        };
        let pk = CsrKey {
            bytes: spki.subject_public_key.data.to_vec(),
            alg,
        };
        if spki.algorithm.algorithm != x509_parser::oid_registry::OID_KEY_TYPE_EC_PUBLIC_KEY {
            return Err(invalid("only EC keys are supported"));
        }

        let mut p = CertificateParams::new(vec![node_san(node_id)]).map_err(internal)?;
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, node_id);
        p.distinguished_name = dn;
        p.is_ca = IsCa::ExplicitNoCa;
        p.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        p.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth, ExtendedKeyUsagePurpose::ClientAuth];
        let now_days = unix_days_now();
        let (y, m, d) = civil(now_days - 1);
        p.not_before = rcgen::date_time_ymd(y, m, d);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(internal)?;
        let (y, m, d) = civil((now.as_secs() / 86_400) as i64);
        p.not_after = rcgen::date_time_ymd(y, m, d) + std::time::Duration::from_secs(now.as_secs() % 86_400) + validity;

        let issuer = Issuer::new(ca_params(&self.cluster_id)?, &self.key);
        let cert = p.signed_by(&pk, &issuer).map_err(internal)?;
        Ok(cert.pem())
    }
}

/// Unix expiry timestamp of a PEM leaf certificate.
pub fn certificate_not_after(cert_pem: &str) -> Result<i64, ClusterError> {
    let (_, pem) = x509_parser::pem::parse_x509_pem(cert_pem.as_bytes()).map_err(internal)?;
    let (_, cert) = x509_parser::prelude::X509Certificate::from_der(&pem.contents).map_err(internal)?;
    Ok(cert.validity().not_after.timestamp())
}

fn unix_days_now() -> i64 {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    i64::try_from(secs / 86_400).unwrap_or(0)
}

/// Days since 1970-01-01 to (year, month, day) (Hinnant's civil-from-days).
fn civil(days: i64) -> (i32, u8, u8) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    (y as i32, m as u8, d as u8)
}

/// EC public key taken from a verified CSR.
struct CsrKey {
    bytes: Vec<u8>,
    alg: &'static SignatureAlgorithm,
}

impl PublicKeyData for CsrKey {
    fn der_bytes(&self) -> &[u8] {
        &self.bytes
    }
    fn algorithm(&self) -> &'static SignatureAlgorithm {
        self.alg
    }
}

pub struct NodeKeys;

impl NodeKeys {
    /// Fresh P-256 key; returns `(key_pem, csr_pem)`.
    pub fn generate(node_id: &str) -> Result<(String, String), ClusterError> {
        let key = KeyPair::generate().map_err(internal)?;
        let mut p = CertificateParams::new(vec![node_san(node_id)]).map_err(internal)?;
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, node_id);
        p.distinguished_name = dn;
        let csr = p.serialize_request(&key).map_err(internal)?;
        Ok((key.serialize_pem(), csr.pem().map_err(internal)?))
    }
}

/// Lowercase hex SHA-256.
pub fn sha256_hex(data: &[u8]) -> String {
    use std::fmt::Write as _;
    Sha256::digest(data).iter().fold(String::with_capacity(64), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}
