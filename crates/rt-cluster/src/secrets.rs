//! Cluster secret key and sealing of replicated secrets (S3 credentials).
//!
//! The leader seals plaintext under the cluster secret key before proposing it, so the raft log and
//! snapshots only ever hold ciphertext. The key is generated when the cluster is created, handed to
//! each member over the mTLS join exchange (it is NOT the CA key), and kept in a 0600 file.
//! Sealed form: base64url(no pad) of `nonce(12) || ciphertext || tag(16)`, AAD = [`AAD`].

use aes_gcm::aead::{Aead, AeadCore, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use rt_store::blob_s3::S3Config;
use rt_types::cluster::{BlobStoreRequest, BlobStoreSettings};
use serde::{Deserialize, Serialize};

use crate::ClusterError;

const AAD: &[u8] = b"rt-cluster/blob-store/v1";
const NONCE_LEN: usize = 12;
const KEY_LEN: usize = 32;

/// 32-byte AES-256-GCM key shared by all members of one cluster.
#[derive(Clone, PartialEq, Eq)]
pub struct ClusterSecretKey([u8; KEY_LEN]);

impl std::fmt::Debug for ClusterSecretKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ClusterSecretKey(..)")
    }
}

impl ClusterSecretKey {
    pub fn generate() -> Self {
        let mut k = [0u8; KEY_LEN];
        rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut k);
        Self(k)
    }

    /// base64url form carried in the join response (over mTLS) and in the key file.
    pub fn to_b64(&self) -> String {
        URL_SAFE_NO_PAD.encode(self.0)
    }

    pub fn from_b64(s: &str) -> Result<Self, ClusterError> {
        let raw = URL_SAFE_NO_PAD
            .decode(s.trim())
            .map_err(|_| ClusterError::Invalid("cluster secret key is not base64url".to_string()))?;
        let k: [u8; KEY_LEN] = raw
            .try_into()
            .map_err(|_| ClusterError::Invalid("cluster secret key must be 32 bytes".to_string()))?;
        Ok(Self(k))
    }

    /// Load the key from `path`, or create it (mode 0600) when absent.
    pub fn load_or_create(path: &std::path::Path) -> Result<Self, ClusterError> {
        match std::fs::read_to_string(path) {
            Ok(s) => Self::from_b64(&s),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let key = Self::generate();
                key.store(path)?;
                Ok(key)
            }
            Err(e) => Err(ClusterError::Io(e)),
        }
    }

    /// Persist the key to `path` with mode 0600 (used by a joiner after receiving it).
    pub fn store(&self, path: &std::path::Path) -> Result<(), ClusterError> {
        use std::io::Write as _;
        use std::os::unix::fs::OpenOptionsExt as _;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path)
            .map_err(|e| ClusterError::Io(e))?;
        f.write_all(self.to_b64().as_bytes()).map_err(|e| ClusterError::Io(e))
    }

    fn cipher(&self) -> Aes256Gcm {
        Aes256Gcm::new((&self.0).into())
    }

    /// Encrypt `plaintext` with a fresh random nonce.
    pub fn seal(&self, plaintext: &[u8]) -> Result<String, ClusterError> {
        let nonce = Aes256Gcm::generate_nonce(&mut aes_gcm::aead::OsRng);
        let ct = self
            .cipher()
            .encrypt(
                &nonce,
                Payload {
                    msg: plaintext,
                    aad: AAD,
                },
            )
            .map_err(|_| ClusterError::Internal("seal failed".to_string()))?;
        let mut out = nonce.to_vec();
        out.extend_from_slice(&ct);
        Ok(URL_SAFE_NO_PAD.encode(out))
    }

    /// Decrypt a [`Self::seal`] output; any tampering or a wrong key fails.
    pub fn open(&self, sealed: &str) -> Result<Vec<u8>, ClusterError> {
        let bad = || ClusterError::Invalid("sealed secret cannot be opened".to_string());
        let raw = URL_SAFE_NO_PAD.decode(sealed).map_err(|_| bad())?;
        if raw.len() < NONCE_LEN + 16 {
            return Err(bad());
        }
        let (nonce, ct) = raw.split_at(NONCE_LEN);
        self.cipher()
            .decrypt(Nonce::from_slice(nonce), Payload { msg: ct, aad: AAD })
            .map_err(|_| bad())
    }
}

#[derive(Serialize, Deserialize)]
struct Credentials {
    access_key_id: String,
    secret_access_key: String,
}

/// Leader side: turn an operator request into the settings value that is proposed through raft.
pub fn seal_blob_store(key: &ClusterSecretKey, req: &BlobStoreRequest) -> Result<BlobStoreSettings, ClusterError> {
    if req.endpoint.is_empty()
        || req.bucket.is_empty()
        || req.access_key_id.is_empty()
        || req.secret_access_key.is_empty()
    {
        return Err(ClusterError::Invalid(
            "blob_store needs endpoint, bucket, access_key_id and secret_access_key".to_string(),
        ));
    }
    let creds = serde_json::to_vec(&Credentials {
        access_key_id: req.access_key_id.clone(),
        secret_access_key: req.secret_access_key.clone(),
    })
    .map_err(|e| ClusterError::Internal(e.to_string()))?;
    Ok(BlobStoreSettings {
        endpoint: req.endpoint.clone(),
        bucket: req.bucket.clone(),
        region: if req.region.is_empty() {
            "us-east-1".to_string()
        } else {
            req.region.clone()
        },
        prefix: req.prefix.clone(),
        sealed_credentials: key.seal(&creds)?,
    })
}

/// Member side: decrypt replicated settings into a usable S3 config.
pub fn open_blob_store(key: &ClusterSecretKey, s: &BlobStoreSettings) -> Result<S3Config, ClusterError> {
    let creds: Credentials = serde_json::from_slice(&key.open(&s.sealed_credentials)?)
        .map_err(|_| ClusterError::Invalid("sealed credentials are malformed".to_string()))?;
    Ok(S3Config {
        endpoint: s.endpoint.clone(),
        bucket: s.bucket.clone(),
        region: s.region.clone(),
        prefix: s.prefix.clone(),
        access_key_id: creds.access_key_id,
        secret_access_key: creds.secret_access_key,
    })
}

#[cfg(test)]
mod tests {
    use rt_types::cluster::ClusterSettings;

    use super::*;

    fn req() -> BlobStoreRequest {
        BlobStoreRequest {
            endpoint: "http://minio:9000".into(),
            bucket: "blobs".into(),
            region: String::new(),
            prefix: "p".into(),
            access_key_id: "AKIDPLAINTEXT".into(),
            secret_access_key: "SECRETPLAINTEXT".into(),
        }
    }

    #[test]
    fn seal_open_roundtrip() {
        let key = ClusterSecretKey::generate();
        let sealed = seal_blob_store(&key, &req()).unwrap();
        let cfg = open_blob_store(&key, &sealed).unwrap();
        assert_eq!(cfg.access_key_id, "AKIDPLAINTEXT");
        assert_eq!(cfg.secret_access_key, "SECRETPLAINTEXT");
        assert_eq!(cfg.region, "us-east-1");
        assert_eq!(ClusterSecretKey::from_b64(&key.to_b64()).unwrap(), key);
    }

    #[test]
    fn tamper_and_wrong_key_fail() {
        let key = ClusterSecretKey::generate();
        let sealed = key.seal(b"hello").unwrap();
        assert_eq!(key.open(&sealed).unwrap(), b"hello");
        let mut raw = URL_SAFE_NO_PAD.decode(&sealed).unwrap();
        let last = raw.len() - 1;
        raw[last] ^= 1;
        assert!(key.open(&URL_SAFE_NO_PAD.encode(raw)).is_err());
        assert!(ClusterSecretKey::generate().open(&sealed).is_err());
        assert!(key.open("AAAA").is_err());
        // Nonces are fresh: same plaintext seals differently.
        assert_ne!(key.seal(b"hello").unwrap(), sealed);
    }

    #[test]
    fn replicated_settings_contain_no_plaintext_credentials() {
        let key = ClusterSecretKey::generate();
        let settings = ClusterSettings {
            blob_store: Some(seal_blob_store(&key, &req()).unwrap()),
            ..Default::default()
        };
        for json in [
            serde_json::to_string(&settings).unwrap(),
            serde_json::to_string(&settings.redacted()).unwrap(),
            format!("{:?} {:?}", settings, req()),
        ] {
            assert!(!json.contains("AKIDPLAINTEXT"), "{json}");
            assert!(!json.contains("SECRETPLAINTEXT"), "{json}");
        }
        assert!(!serde_json::to_string(&settings.redacted())
            .unwrap()
            .contains(&settings.blob_store.as_ref().unwrap().sealed_credentials));
    }
}
