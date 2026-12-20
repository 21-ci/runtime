//! Node identity, cluster CA and node certificate tests (contract: /tmp/contract-cluster.md, `identity` module).
//!
//! Assumed API (implementation pending):
//! - `NodeIdentity { pub node_id: String }`, `NodeIdentity::load_or_create(data_dir: &Path) -> Result<NodeIdentity, ClusterError>`
//!   persists the id under `<data_dir>/cluster/` (creating the directory when missing).
//! - `ClusterCa::create(cluster_id: &str) -> Result<ClusterCa, ClusterError>`,
//!   `ClusterCa::sha256_hex(&self) -> String`, `ClusterCa::cert_pem(&self) -> String`,
//!   `ClusterCa::sign_node_csr(&self, csr_pem: &str, node_id: &str) -> Result<String, ClusterError>` (returns cert PEM).
//! - `NodeKeys::generate(node_id: &str) -> Result<(String /*key_pem*/, String /*csr_pem*/), ClusterError>`.

use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use rt_cluster::identity::{ClusterCa, NodeIdentity, NodeKeys};
use x509_parser::extensions::{GeneralName, ParsedExtension};
use x509_parser::prelude::*;

const NODE_A: &str = "01J0000000000000000000000A";
const NODE_B: &str = "01J0000000000000000000000B";

fn pem_der(pem: &str) -> Vec<u8> {
    let (_, p) = x509_parser::pem::parse_x509_pem(pem.as_bytes()).expect("valid PEM");
    p.contents
}

fn dns_sans(cert: &X509Certificate<'_>) -> Vec<String> {
    cert.extensions()
        .iter()
        .filter_map(|ext| match ext.parsed_extension() {
            ParsedExtension::SubjectAlternativeName(san) => Some(
                san.general_names
                    .iter()
                    .filter_map(|gn| match gn {
                        GeneralName::DNSName(d) => Some(d.to_string()),
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
            ),
            _ => None,
        })
        .flatten()
        .collect()
}

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

fn is_hex64_lower(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[test]
fn node_identity_is_stable_across_reload() {
    let dir = tempfile::tempdir().unwrap();
    let first = NodeIdentity::load_or_create(dir.path()).expect("create identity");
    assert_eq!(first.node_id.len(), 26, "node id is a ULID (26 chars)");
    assert!(
        first
            .node_id
            .bytes()
            .all(|b| b.is_ascii_digit() || b.is_ascii_uppercase()),
        "ULID is uppercase Crockford base32"
    );

    let second = NodeIdentity::load_or_create(dir.path()).expect("reload identity");
    assert_eq!(first.node_id, second.node_id, "reload must keep the same node id");
}

#[test]
fn node_identity_creates_missing_directories() {
    let root = tempfile::tempdir().unwrap();
    let data_dir = root.path().join("does").join("not").join("exist");
    let id = NodeIdentity::load_or_create(&data_dir).expect("creates nested data dir");
    assert_eq!(id.node_id.len(), 26);
    assert!(
        data_dir.join("cluster").is_dir(),
        "state lives under <data_dir>/cluster/"
    );
}

#[test]
fn node_identity_different_dirs_get_different_ids() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let ida = NodeIdentity::load_or_create(a.path()).unwrap();
    let idb = NodeIdentity::load_or_create(b.path()).unwrap();
    assert_ne!(ida.node_id, idb.node_id, "independent nodes must not share an id");
}

#[cfg(unix)]
#[test]
fn node_identity_files_are_owner_only() {
    let dir = tempfile::tempdir().unwrap();
    NodeIdentity::load_or_create(dir.path()).unwrap();
    let cluster_dir = dir.path().join("cluster");
    let files: Vec<_> = std::fs::read_dir(&cluster_dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.is_file())
        .collect();
    assert!(!files.is_empty(), "identity must persist at least one file");
    for f in files {
        assert_eq!(mode(&f), 0o600, "{} must be mode 0600", f.display());
    }
}

#[test]
fn cluster_ca_sha256_is_64_lowercase_hex_and_stable() {
    let ca = ClusterCa::create("cluster-under-test").expect("create CA");
    let h1 = ca.sha256_hex();
    let h2 = ca.sha256_hex();
    assert!(is_hex64_lower(&h1), "got {h1:?}");
    assert_eq!(h1, h2, "fingerprint must be stable for the same CA");
}

#[test]
fn cluster_ca_fingerprints_differ_between_cas() {
    let a = ClusterCa::create("cluster-a").unwrap();
    let b = ClusterCa::create("cluster-b").unwrap();
    assert_ne!(
        a.sha256_hex(),
        b.sha256_hex(),
        "fresh CAs must have distinct keys/fingerprints"
    );
}

#[test]
fn cluster_ca_certificate_is_a_ca() {
    let ca = ClusterCa::create("cluster-under-test").unwrap();
    let der = pem_der(&ca.cert_pem());
    let (_, cert) = X509Certificate::from_der(&der).expect("valid CA certificate");
    let bc = cert
        .basic_constraints()
        .unwrap()
        .expect("CA must have basicConstraints");
    assert!(bc.value.ca, "cluster CA certificate must have cA=true");
}

#[test]
fn node_keys_generate_produces_pem_key_and_csr() {
    let (key_pem, csr_pem) = NodeKeys::generate(NODE_A).expect("generate keys");
    assert!(key_pem.contains("PRIVATE KEY"), "key must be PEM private key");
    assert!(csr_pem.contains("CERTIFICATE REQUEST"), "csr must be PEM CSR");
    assert!(!csr_pem.contains("PRIVATE KEY"), "CSR must not embed the private key");
}

#[test]
fn node_keys_generate_yields_fresh_keys_each_time() {
    let (k1, c1) = NodeKeys::generate(NODE_A).unwrap();
    let (k2, c2) = NodeKeys::generate(NODE_A).unwrap();
    assert_ne!(k1, k2, "private keys must not be reused");
    assert_ne!(c1, c2, "CSRs must differ when keys differ");
}

#[test]
fn signed_node_cert_chains_to_cluster_ca() {
    let ca = ClusterCa::create("cluster-under-test").unwrap();
    let (_key_pem, csr_pem) = NodeKeys::generate(NODE_A).unwrap();
    let cert_pem = ca.sign_node_csr(&csr_pem, NODE_A).expect("sign CSR");

    let ca_der = pem_der(&ca.cert_pem());
    let node_der = pem_der(&cert_pem);
    let (_, ca_cert) = X509Certificate::from_der(&ca_der).unwrap();
    let (_, node_cert) = X509Certificate::from_der(&node_der).unwrap();

    assert_eq!(node_cert.issuer(), ca_cert.subject(), "issuer must be the cluster CA");
    node_cert
        .verify_signature(Some(ca_cert.public_key()))
        .expect("node cert signature must verify against the CA key");
}

#[test]
fn signed_node_cert_has_node_san() {
    let ca = ClusterCa::create("cluster-under-test").unwrap();
    let (_key_pem, csr_pem) = NodeKeys::generate(NODE_A).unwrap();
    let cert_pem = ca.sign_node_csr(&csr_pem, NODE_A).unwrap();
    let der = pem_der(&cert_pem);
    let (_, cert) = X509Certificate::from_der(&der).unwrap();
    let sans = dns_sans(&cert);
    assert!(
        sans.iter().any(|s| s == &format!("node-{NODE_A}.rt-cluster")),
        "SAN must be node-<id>.rt-cluster, got {sans:?}"
    );
}

#[test]
fn signed_node_cert_binds_the_csr_public_key() {
    let ca = ClusterCa::create("cluster-under-test").unwrap();
    let (_key_pem, csr_pem) = NodeKeys::generate(NODE_A).unwrap();
    let cert_pem = ca.sign_node_csr(&csr_pem, NODE_A).unwrap();

    let csr_der = pem_der(&csr_pem);
    let (_, csr) = X509CertificationRequest::from_der(&csr_der).expect("valid CSR");
    let cert_der = pem_der(&cert_pem);
    let (_, cert) = X509Certificate::from_der(&cert_der).unwrap();
    assert_eq!(
        cert.tbs_certificate.subject_pki.raw, csr.certification_request_info.subject_pki.raw,
        "issued cert must certify the node's own key, not a CA-chosen one"
    );
}

#[test]
fn signed_node_cert_is_usable_for_mtls() {
    let ca = ClusterCa::create("cluster-under-test").unwrap();
    let (_key_pem, csr_pem) = NodeKeys::generate(NODE_A).unwrap();
    let der = pem_der(&ca.sign_node_csr(&csr_pem, NODE_A).unwrap());
    let (_, cert) = X509Certificate::from_der(&der).unwrap();
    let eku = cert
        .extended_key_usage()
        .unwrap()
        .expect("node cert must carry extendedKeyUsage");
    assert!(eku.value.client_auth, "peer client auth requires clientAuth EKU");
    assert!(eku.value.server_auth, "peer listener requires serverAuth EKU");
    let bc = cert.basic_constraints().unwrap();
    assert!(
        bc.map(|b| !b.value.ca).unwrap_or(true),
        "node leaf certificate must not be a CA"
    );
}

#[test]
fn csr_for_different_node_is_not_issued_under_original_identity() {
    let ca = ClusterCa::create("cluster-under-test").unwrap();
    let (_key_pem, csr_pem) = NodeKeys::generate(NODE_A).unwrap();
    // Requesting a cert for NODE_B with NODE_A's CSR must either be rejected or
    // be re-issued with NODE_B's SAN; it must never carry NODE_A's identity.
    match ca.sign_node_csr(&csr_pem, NODE_B) {
        Err(_) => {}
        Ok(cert_pem) => {
            let der = pem_der(&cert_pem);
            let (_, cert) = X509Certificate::from_der(&der).unwrap();
            let sans = dns_sans(&cert);
            assert!(
                !sans.iter().any(|s| s == &format!("node-{NODE_A}.rt-cluster")),
                "cert issued for {NODE_B} must not carry {NODE_A}'s SAN, got {sans:?}"
            );
            assert!(
                sans.iter().any(|s| s == &format!("node-{NODE_B}.rt-cluster")),
                "if issued, SAN must be the requested node, got {sans:?}"
            );
        }
    }
}

#[test]
fn garbage_csr_is_an_error_not_a_panic() {
    let ca = ClusterCa::create("cluster-under-test").unwrap();
    for bad in [
        "",
        "not a csr",
        "-----BEGIN CERTIFICATE REQUEST-----\nAAAA\n-----END CERTIFICATE REQUEST-----\n",
        "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
    ] {
        assert!(
            ca.sign_node_csr(bad, NODE_A).is_err(),
            "malformed CSR must be rejected: {bad:?}"
        );
    }
}

#[test]
fn csr_with_bad_signature_is_rejected() {
    let ca = ClusterCa::create("cluster-under-test").unwrap();
    let (_key_pem, csr_pem) = NodeKeys::generate(NODE_A).unwrap();
    // Flip a byte inside the base64 body so the CSR self-signature no longer verifies.
    let mut lines: Vec<String> = csr_pem.lines().map(str::to_owned).collect();
    let idx = lines
        .iter()
        .position(|l| !l.starts_with("-----") && !l.is_empty())
        .expect("CSR body line");
    let mut chars: Vec<char> = lines[idx].chars().collect();
    let mid = chars.len() / 2;
    chars[mid] = if chars[mid] == 'A' { 'B' } else { 'A' };
    lines[idx] = chars.into_iter().collect();
    let tampered = lines.join("\n") + "\n";
    assert!(
        ca.sign_node_csr(&tampered, NODE_A).is_err(),
        "CSR with broken self-signature must not be signed"
    );
}

#[test]
fn cert_from_one_ca_does_not_verify_under_another() {
    let ca1 = ClusterCa::create("cluster-1").unwrap();
    let ca2 = ClusterCa::create("cluster-2").unwrap();
    let (_key_pem, csr_pem) = NodeKeys::generate(NODE_A).unwrap();
    let node_der = pem_der(&ca1.sign_node_csr(&csr_pem, NODE_A).unwrap());
    let ca2_der = pem_der(&ca2.cert_pem());
    let (_, cert) = X509Certificate::from_der(&node_der).unwrap();
    let (_, ca2_cert) = X509Certificate::from_der(&ca2_der).unwrap();
    assert!(
        cert.verify_signature(Some(ca2_cert.public_key())).is_err(),
        "node cert from CA-1 must not verify under CA-2"
    );
}
