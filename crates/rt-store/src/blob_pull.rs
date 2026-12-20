//! Blob pull from a peer: fetch a CAS blob by sha256, verify size cap and digest, then link it
//! into the local CAS directory as `<dir>/<sha256>`. An existing hash is never fetched again or
//! overwritten, and no partial or unverified file is ever visible under its final name.

use std::future::Future;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use sha2::{Digest as _, Sha256};
use tokio::io::AsyncWriteExt;

use crate::sqlutil::unique_name;

#[derive(Debug, thiserror::Error)]
pub enum BlobPullError {
    #[error("invalid sha256")]
    InvalidHash,
    #[error("blob fetch failed: {0}")]
    Fetch(String),
    #[error("blob of {size} bytes exceeds the {max} byte cap")]
    TooLarge { size: u64, max: u64 },
    #[error("blob digest mismatch: expected {expected}, got {actual}")]
    ShaMismatch { expected: String, actual: String },
    #[error("blob store io: {0}")]
    Io(#[from] std::io::Error),
}

pub(crate) fn valid_sha(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Make blob `sha256` (lowercase hex) available under `dir`, fetching it with `fetch` only when
/// it is not there yet. Returns the blob's path.
pub async fn pull_blob<F, Fut, E>(dir: &Path, sha256: &str, max_bytes: u64, fetch: F) -> Result<PathBuf, BlobPullError>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<Bytes, E>>,
    E: std::fmt::Display,
{
    if !valid_sha(sha256) {
        return Err(BlobPullError::InvalidHash);
    }
    let target = dir.join(sha256);
    if tokio::fs::try_exists(&target).await? {
        return Ok(target);
    }
    let bytes = fetch().await.map_err(|e| BlobPullError::Fetch(e.to_string()))?;
    let size = bytes.len() as u64;
    if size > max_bytes {
        return Err(BlobPullError::TooLarge { size, max: max_bytes });
    }
    let actual = hex::encode(Sha256::digest(&bytes));
    if actual != sha256 {
        return Err(BlobPullError::ShaMismatch {
            expected: sha256.to_string(),
            actual,
        });
    }
    tokio::fs::create_dir_all(dir).await?;
    let tmp = dir.join(format!(".pull-{}.tmp", unique_name()));
    let res = write_and_link(&tmp, &target, &bytes).await;
    let _ = tokio::fs::remove_file(&tmp).await;
    res?;
    Ok(target)
}

async fn write_and_link(tmp: &Path, target: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let mut f = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(tmp)
        .await?;
    f.write_all(bytes).await?;
    f.sync_all().await?;
    drop(f);
    // `hard_link` fails instead of replacing: a concurrent pull of the same hash wins harmlessly.
    match tokio::fs::hard_link(tmp, target).await {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(e) => Err(e),
    }
}
