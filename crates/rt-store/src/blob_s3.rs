//! Optional S3-compatible blob backend. Content-addressed (`<prefix>/<sha256>`), so nodes never
//! conflict: a `put` writes the local CAS directory (the cache) and then S3 (write-through); a
//! `get` serves the local file when present and otherwise fetches from S3, verifies the digest and
//! caches it. Requests are signed with AWS SigV4, path-style addressing (AWS, MinIO, R2, ...).

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use hmac::{Hmac, Mac};
use sha2::{Digest as _, Sha256};

use crate::blob_pull::{pull_blob, BlobPullError};

#[derive(Clone, PartialEq, Eq)]
pub struct S3Config {
    /// Base URL, no bucket (`http://minio:9000`).
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    /// Key prefix (may be empty).
    pub prefix: String,
    pub access_key_id: String,
    pub secret_access_key: String,
}

impl std::fmt::Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Config")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum S3Error {
    #[error("s3 request failed: {0}")]
    Http(String),
    #[error("s3 answered {0}")]
    Status(u16),
    #[error("invalid s3 endpoint: {0}")]
    Endpoint(String),
    #[error(transparent)]
    Blob(#[from] BlobPullError),
    #[error("blob store io: {0}")]
    Io(#[from] std::io::Error),
}

fn hmac(key: &[u8], data: &[u8]) -> Vec<u8> {
    // HMAC accepts any key length.
    let mut m = Hmac::<Sha256>::new_from_slice(key).expect("hmac key");
    m.update(data);
    m.finalize().into_bytes().to_vec()
}

/// `(YYYYMMDD, YYYYMMDDTHHMMSSZ)` for unix seconds.
fn amz_dates(secs: u64) -> (String, String) {
    let days = i64::try_from(secs / 86_400).unwrap_or(0);
    let rem = secs % 86_400;
    // Civil-from-days (Howard Hinnant).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    let date = format!("{y:04}{m:02}{d:02}");
    let stamp = format!("{date}T{:02}{:02}{:02}Z", rem / 3600, rem % 3600 / 60, rem % 60);
    (date, stamp)
}

fn uri_encode_path(p: &str) -> String {
    let mut out = String::with_capacity(p.len());
    for b in p.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => out.push(char::from(b)),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// Minimal signed S3 object client (PUT / GET of whole objects).
#[derive(Debug, Clone)]
pub struct S3Client {
    cfg: S3Config,
    http: reqwest::Client,
    base: reqwest::Url,
}

impl S3Client {
    pub fn new(cfg: S3Config) -> Result<Self, S3Error> {
        let base =
            reqwest::Url::parse(cfg.endpoint.trim_end_matches('/')).map_err(|e| S3Error::Endpoint(e.to_string()))?;
        if base.host_str().is_none() || !matches!(base.scheme(), "http" | "https") {
            return Err(S3Error::Endpoint(cfg.endpoint.clone()));
        }
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(|e| S3Error::Http(e.to_string()))?;
        Ok(Self { cfg, http, base })
    }

    fn object_key(&self, sha: &str) -> String {
        let p = self.cfg.prefix.trim_matches('/');
        if p.is_empty() {
            sha.to_string()
        } else {
            format!("{p}/{sha}")
        }
    }

    /// Build a signed request for `method` on object `sha`.
    fn signed(&self, method: reqwest::Method, sha: &str, payload: &[u8], now_secs: u64) -> reqwest::RequestBuilder {
        let path = format!("/{}/{}", self.cfg.bucket, self.object_key(sha));
        let canon_path = uri_encode_path(&path);
        let host = match self.base.port() {
            Some(p) => format!("{}:{p}", self.base.host_str().unwrap_or_default()),
            None => self.base.host_str().unwrap_or_default().to_string(),
        };
        let (date, stamp) = amz_dates(now_secs);
        let payload_hash = hex::encode(Sha256::digest(payload));
        let signed_headers = "host;x-amz-content-sha256;x-amz-date";
        let canonical = format!(
            "{method}\n{canon_path}\n\nhost:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{stamp}\n\n{signed_headers}\n{payload_hash}"
        );
        let scope = format!("{date}/{}/s3/aws4_request", self.cfg.region);
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{}",
            hex::encode(Sha256::digest(canonical.as_bytes()))
        );
        let k = hmac(
            format!("AWS4{}", self.cfg.secret_access_key).as_bytes(),
            date.as_bytes(),
        );
        let k = hmac(&k, self.cfg.region.as_bytes());
        let k = hmac(&k, b"s3");
        let k = hmac(&k, b"aws4_request");
        let sig = hex::encode(hmac(&k, to_sign.as_bytes()));
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={sig}",
            self.cfg.access_key_id
        );
        let mut url = self.base.clone();
        url.set_path(&canon_path);
        self.http
            .request(method, url)
            .header("x-amz-date", stamp)
            .header("x-amz-content-sha256", payload_hash)
            .header("authorization", auth)
    }

    fn now() -> u64 {
        SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
    }

    pub async fn put_object(&self, sha: &str, bytes: Bytes) -> Result<(), S3Error> {
        let resp = self
            .signed(reqwest::Method::PUT, sha, &bytes, Self::now())
            .body(bytes)
            .send()
            .await
            .map_err(|e| S3Error::Http(e.to_string()))?;
        if resp.status().is_success() {
            Ok(())
        } else {
            Err(S3Error::Status(resp.status().as_u16()))
        }
    }

    /// `None` when the object does not exist.
    pub async fn get_object(&self, sha: &str) -> Result<Option<Bytes>, S3Error> {
        let resp = self
            .signed(reqwest::Method::GET, sha, b"", Self::now())
            .send()
            .await
            .map_err(|e| S3Error::Http(e.to_string()))?;
        match resp.status().as_u16() {
            404 => Ok(None),
            s if (200..300).contains(&s) => Ok(Some(resp.bytes().await.map_err(|e| S3Error::Http(e.to_string()))?)),
            s => Err(S3Error::Status(s)),
        }
    }
}

/// Local CAS directory (`<dir>/<sha256>`) fronting a shared S3 bucket.
#[derive(Debug, Clone)]
pub struct S3BlobStore {
    dir: PathBuf,
    client: S3Client,
    max_bytes: u64,
}

impl S3BlobStore {
    pub fn new(dir: impl Into<PathBuf>, cfg: S3Config, max_bytes: u64) -> Result<Self, S3Error> {
        Ok(Self {
            dir: dir.into(),
            client: S3Client::new(cfg)?,
            max_bytes,
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Store `bytes` locally, then in S3. Returns the lowercase hex sha256.
    pub async fn put(&self, bytes: Bytes) -> Result<String, S3Error> {
        let sha = hex::encode(Sha256::digest(&bytes));
        let data = bytes.clone();
        pull_blob(&self.dir, &sha, self.max_bytes, || async move { Ok::<_, String>(data) }).await?;
        self.client.put_object(&sha, bytes).await?;
        Ok(sha)
    }

    /// Local hit, else fetch from S3 (verified, then cached). `None` when nobody has it.
    pub async fn get(&self, sha: &str) -> Result<Option<Bytes>, S3Error> {
        let local = self.dir.join(sha);
        if crate::blob_pull::valid_sha(sha) {
            match tokio::fs::read(&local).await {
                Ok(b) => return Ok(Some(Bytes::from(b))),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        let Some(bytes) = self.client.get_object(sha).await? else {
            return Ok(None);
        };
        let data = bytes.clone();
        pull_blob(&self.dir, sha, self.max_bytes, || async move { Ok::<_, String>(data) }).await?;
        Ok(Some(bytes))
    }
}

#[cfg(test)]
mod tests {
    use httpmock::prelude::*;

    use super::*;

    fn cfg(server: &MockServer) -> S3Config {
        S3Config {
            endpoint: server.base_url(),
            bucket: "bkt".into(),
            region: "us-east-1".into(),
            prefix: "pre".into(),
            access_key_id: "AKID".into(),
            secret_access_key: "SK".into(),
        }
    }

    fn sha(b: &[u8]) -> String {
        hex::encode(Sha256::digest(b))
    }

    #[test]
    fn dates_format() {
        assert_eq!(amz_dates(0), ("19700101".into(), "19700101T000000Z".into()));
        assert_eq!(amz_dates(1_709_210_096).1, "20240229T123456Z");
    }

    #[tokio::test]
    async fn put_writes_through_and_get_hits_local_cache() {
        let server = MockServer::start();
        let data = Bytes::from_static(b"hello blob");
        let h = sha(&data);
        let put = server.mock(|when, then| {
            when.method(PUT)
                .path(format!("/bkt/pre/{h}"))
                .header_exists("authorization")
                .header("x-amz-content-sha256", h.clone())
                .body("hello blob");
            then.status(200);
        });
        let get = server.mock(|when, then| {
            when.method(GET);
            then.status(500);
        });
        let dir = tempfile::tempdir().unwrap();
        let store = S3BlobStore::new(dir.path(), cfg(&server), 1 << 20).unwrap();
        assert_eq!(store.put(data.clone()).await.unwrap(), h);
        put.assert();
        assert_eq!(store.get(&h).await.unwrap().unwrap(), data);
        get.assert_calls(0);
    }

    #[tokio::test]
    async fn local_miss_fetches_from_s3_then_caches() {
        let server = MockServer::start();
        let data = b"remote only";
        let h = sha(data);
        let get = server.mock(|when, then| {
            when.method(GET)
                .path(format!("/bkt/pre/{h}"))
                .header_exists("authorization");
            then.status(200).body(data.as_slice());
        });
        let dir = tempfile::tempdir().unwrap();
        let store = S3BlobStore::new(dir.path(), cfg(&server), 1 << 20).unwrap();
        assert_eq!(&store.get(&h).await.unwrap().unwrap()[..], data);
        assert_eq!(&store.get(&h).await.unwrap().unwrap()[..], data);
        get.assert_calls(1);
        assert!(dir.path().join(&h).exists());
    }

    #[tokio::test]
    async fn missing_everywhere_is_none_and_bad_digest_rejected() {
        let server = MockServer::start();
        let h = sha(b"absent");
        server.mock(|when, then| {
            when.method(GET).path(format!("/bkt/pre/{h}"));
            then.status(404);
        });
        let other = sha(b"expected");
        server.mock(|when, then| {
            when.method(GET).path(format!("/bkt/pre/{other}"));
            then.status(200).body("tampered");
        });
        let dir = tempfile::tempdir().unwrap();
        let store = S3BlobStore::new(dir.path(), cfg(&server), 1 << 20).unwrap();
        assert!(store.get(&h).await.unwrap().is_none());
        assert!(store.get(&other).await.is_err());
        assert!(!dir.path().join(&other).exists());
    }
}
