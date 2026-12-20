//! Static asset blobs: content-addressed files per tenant, `{data_dir}/assets/{tenant}/{sha[0..2]}/{sha}`.
//!
//! Bytes are verified against the announced SHA-256 and size before they are stored, written
//! atomically (tmp + rename, mode 0600), and registered in `asset_blobs`. A blob lives while a
//! version manifest names it (`refs`); at 0 references it is deleted by [`AssetStore::gc`] after a
//! grace counted from the last (re)upload or unreference, so an upload that has not yet been
//! turned into a version never loses its bytes. There is no dedup across tenants.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use rt_types::{Digest, TenantId};

use crate::blob_s3::{S3Client, S3Config};
use crate::error::{Result, StoreError};
use crate::meta::SqliteMetaStore;
use crate::sqlutil::{now_ms, unique_name};

/// How long an unreferenced blob (and a stray file) survives before GC.
pub const ASSET_GRACE: Duration = Duration::from_secs(30 * 60);

/// Code of a [`StoreError::Conflict`] for bytes that do not match the announced hash or size.
pub const HASH_MISMATCH: &str = "asset_hash_mismatch";

const GC_BATCH: u32 = 500;

/// What one [`AssetStore::gc`] pass removed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AssetGc {
    /// Unreferenced blobs (row and file).
    pub blobs: u64,
    /// Files without a row, and leftover temp files.
    pub strays: u64,
    pub bytes: u64,
}

/// A 64-char lowercase hex SHA-256.
pub fn sha_ok(sha: &str) -> bool {
    sha.len() == 64 && sha.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn private_dir(path: &Path) -> std::io::Result<()> {
    fs::DirBuilder::new().recursive(true).mode(0o700).create(path)
}

fn write_atomic(dest: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let dir = dest.parent().unwrap_or_else(|| Path::new("."));
    private_dir(dir)?;
    let tmp = dir.join(format!(".tmp-{}", unique_name()));
    let res = (|| {
        let mut f = OpenOptions::new().write(true).create_new(true).mode(0o600).open(&tmp)?;
        f.write_all(bytes)?;
        f.sync_data()?;
        drop(f);
        fs::rename(&tmp, dest)
    })();
    if res.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    res
}

fn idle_for(path: &Path) -> Duration {
    fs::metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|m| SystemTime::now().duration_since(m).ok())
        .unwrap_or_default()
}

fn join_err(e: tokio::task::JoinError) -> StoreError {
    StoreError::Internal(format!("asset task: {e}"))
}

pub struct AssetStore {
    root: PathBuf,
    meta: Arc<SqliteMetaStore>,
    /// Serializes `put` (file then row) against GC (row then file), so a put never loses its
    /// bytes to a delete that judged them unreferenced a moment before.
    ops: tokio::sync::Mutex<()>,
    /// Shared S3 backend (cluster `blob_store`): blobs are written through to it and fetched from it on a local
    /// miss, under the key `<tenant>/<sha256>`. `None` keeps blobs node-local.
    remote: std::sync::RwLock<Option<S3Client>>,
}

impl AssetStore {
    /// Root is `{data_dir}/assets`, created if missing.
    pub fn open(data_dir: &Path, meta: Arc<SqliteMetaStore>) -> Result<Arc<Self>> {
        let root = data_dir.join("assets");
        private_dir(&root)?;
        Ok(Arc::new(Self {
            root,
            meta,
            ops: tokio::sync::Mutex::new(()),
            remote: std::sync::RwLock::new(None),
        }))
    }

    /// Switch the shared backend on (`Some`) or off (`None`); takes effect for the next put / get.
    pub fn set_remote(&self, cfg: Option<S3Config>) -> Result<()> {
        let client = cfg
            .map(S3Client::new)
            .transpose()
            .map_err(|e| StoreError::Internal(format!("blob store: {e}")))?;
        *self.remote.write().unwrap_or_else(|p| p.into_inner()) = client;
        Ok(())
    }

    fn remote(&self) -> Option<S3Client> {
        self.remote.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    fn remote_key(tenant: TenantId, sha: &str) -> String {
        format!("{tenant}/{sha}")
    }

    /// Where the blob lives. `sha` must satisfy [`sha_ok`] (callers validate request input).
    pub fn blob_path(&self, tenant: TenantId, sha: &str) -> Result<PathBuf> {
        if !sha_ok(sha) {
            return Err(StoreError::Invalid("sha256 must be 64 lowercase hex characters".into()));
        }
        Ok(self.root.join(tenant.to_string()).join(&sha[..2]).join(sha))
    }

    /// Verify `bytes` against `sha256` (and `size` when given), store them and register the blob.
    /// Idempotent: existing bytes are kept and their grace restarts. Mismatch is
    /// `Conflict("asset_hash_mismatch")`.
    pub async fn put(&self, tenant: TenantId, sha256: &str, size: Option<u64>, bytes: Bytes) -> Result<()> {
        let path = self.blob_path(tenant, sha256)?;
        if size.is_some_and(|s| s != bytes.len() as u64) {
            return Err(StoreError::Conflict(HASH_MISMATCH));
        }
        let len = bytes.len() as u64;
        let expect = sha256.to_string();
        let upload = bytes.clone();
        let ok = tokio::task::spawn_blocking(move || {
            let d = Digest::of(&bytes);
            if d.hex() != expect {
                return Ok::<_, std::io::Error>(None);
            }
            if !path.exists() {
                write_atomic(&path, &bytes)?;
            }
            Ok(Some(()))
        });
        // The guard spans file and row; GC takes it too.
        let _g = self.ops.lock().await;
        ok.await
            .map_err(join_err)??
            .ok_or(StoreError::Conflict(HASH_MISMATCH))?;
        if let Some(r) = self.remote() {
            r.put_object(&Self::remote_key(tenant, sha256), upload)
                .await
                .map_err(|e| StoreError::Internal(format!("blob store upload: {e}")))?;
        }
        self.meta.asset_blob_register(tenant, sha256, len, now_ms()).await
    }

    pub async fn get(&self, tenant: TenantId, sha256: &str) -> Result<Bytes> {
        let path = self.blob_path(tenant, sha256)?;
        match tokio::fs::read(path).await {
            Ok(b) => Ok(Bytes::from(b)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => self.fetch_remote(tenant, sha256).await,
            Err(e) => Err(e.into()),
        }
    }

    /// Local miss: pull the blob from the shared backend, verify its digest, cache it locally.
    async fn fetch_remote(&self, tenant: TenantId, sha256: &str) -> Result<Bytes> {
        let Some(r) = self.remote() else {
            return Err(StoreError::NotFound);
        };
        let bytes = r
            .get_object(&Self::remote_key(tenant, sha256))
            .await
            .map_err(|e| StoreError::Internal(format!("blob store fetch: {e}")))?
            .ok_or(StoreError::NotFound)?;
        if Digest::of(&bytes).hex() != sha256 {
            return Err(StoreError::Internal(
                "blob store returned bytes that do not match their hash".into(),
            ));
        }
        let path = self.blob_path(tenant, sha256)?;
        let data = bytes.clone();
        tokio::task::spawn_blocking(move || {
            if path.exists() {
                Ok(())
            } else {
                write_atomic(&path, &data)
            }
        })
        .await
        .map_err(join_err)??;
        Ok(bytes)
    }

    pub async fn exists(&self, tenant: TenantId, sha256: &str) -> Result<bool> {
        let path = self.blob_path(tenant, sha256)?;
        Ok(tokio::fs::try_exists(path).await?)
    }

    /// Delete blobs at 0 references whose grace ended, then stray files (no row, or `.tmp-`) idle
    /// for longer than `grace`.
    pub async fn gc(&self, grace: Duration) -> Result<AssetGc> {
        let mut out = AssetGc::default();
        let cutoff = now_ms().saturating_sub(grace.as_millis() as i64);
        loop {
            let batch = self.meta.asset_blobs_unreferenced(cutoff, GC_BATCH).await?;
            if batch.is_empty() {
                break;
            }
            let mut progressed = false;
            for b in &batch {
                let _g = self.ops.lock().await;
                if !self
                    .meta
                    .asset_blob_delete_unreferenced(b.tenant_id, &b.sha256, cutoff)
                    .await?
                {
                    continue;
                }
                progressed = true;
                let path = self.blob_path(b.tenant_id, &b.sha256)?;
                match tokio::fs::remove_file(&path).await {
                    Ok(()) => out.bytes += b.size,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
                if let Some(shard) = path.parent() {
                    let _ = tokio::fs::remove_dir(shard).await; // only when empty
                }
                out.blobs += 1;
            }
            if !progressed || (batch.len() as u32) < GC_BATCH {
                break;
            }
        }
        self.sweep_strays(grace, &mut out).await?;
        Ok(out)
    }

    async fn sweep_strays(&self, grace: Duration, out: &mut AssetGc) -> Result<()> {
        let root = self.root.clone();
        let files = tokio::task::spawn_blocking(move || -> std::io::Result<Vec<(PathBuf, String, String, u64)>> {
            let mut found = Vec::new();
            for tenant in fs::read_dir(&root)? {
                let tenant = tenant?;
                let tname = tenant.file_name().to_string_lossy().into_owned();
                if !tenant.file_type()?.is_dir() {
                    continue;
                }
                for shard in fs::read_dir(tenant.path())? {
                    let shard = shard?;
                    if !shard.file_type()?.is_dir() {
                        continue;
                    }
                    for f in fs::read_dir(shard.path())? {
                        let f = f?;
                        let path = f.path();
                        if idle_for(&path) <= grace {
                            continue;
                        }
                        let name = f.file_name().to_string_lossy().into_owned();
                        let len = f.metadata().map(|m| m.len()).unwrap_or(0);
                        found.push((path, tname.clone(), name, len));
                    }
                }
            }
            Ok(found)
        })
        .await
        .map_err(join_err)??;
        for (path, tname, name, len) in files {
            let _g = self.ops.lock().await;
            let stray = if name.starts_with(".tmp-") {
                true
            } else {
                match tname.parse::<TenantId>() {
                    Ok(t) if sha_ok(&name) => self.meta.asset_blob_get(t, &name).await?.is_none(),
                    _ => false, // not ours: leave it
                }
            };
            if stray && tokio::fs::remove_file(&path).await.is_ok() {
                out.strays += 1;
                out.bytes += len;
                if let Some(shard) = path.parent() {
                    let _ = tokio::fs::remove_dir(shard).await;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meta::MetaStore;
    use rt_types::NewTenant;

    async fn setup() -> (tempfile::TempDir, Arc<SqliteMetaStore>, Arc<AssetStore>, TenantId) {
        let dir = tempfile::tempdir().expect("dir");
        let meta = SqliteMetaStore::open(&dir.path().join("meta.db")).expect("meta");
        let t = meta
            .create_tenant(NewTenant {
                name: "t".into(),
                plan: "free".into(),
                overrides: None,
            })
            .await
            .expect("tenant");
        let store = AssetStore::open(dir.path(), meta.clone()).expect("store");
        (dir, meta, store, t.id)
    }

    fn sha(b: &[u8]) -> String {
        Digest::of(b).hex()
    }

    #[tokio::test]
    async fn put_stores_at_the_content_path_and_registers() {
        let (_d, meta, store, t) = setup().await;
        let body = Bytes::from_static(b"<h1>hi</h1>");
        let h = sha(&body);
        store
            .put(t, &h, Some(body.len() as u64), body.clone())
            .await
            .expect("put");
        let path = store.blob_path(t, &h).expect("path");
        assert!(path.ends_with(format!("{t}/{}/{h}", &h[..2])));
        assert_eq!(store.get(t, &h).await.expect("get"), body);
        let row = meta.asset_blob_get(t, &h).await.expect("row").expect("registered");
        assert_eq!((row.size, row.refs), (11, 0));
        store.put(t, &h, None, body).await.expect("idempotent");
    }

    #[tokio::test]
    async fn wrong_hash_or_size_is_refused_and_leaves_nothing() {
        let (_d, meta, store, t) = setup().await;
        let h = sha(b"abc");
        let e = store
            .put(t, &h, None, Bytes::from_static(b"abd"))
            .await
            .expect_err("hash");
        assert_eq!(e.code(), HASH_MISMATCH);
        let e = store
            .put(t, &h, Some(4), Bytes::from_static(b"abc"))
            .await
            .expect_err("size");
        assert_eq!(e.code(), HASH_MISMATCH);
        assert!(!store.exists(t, &h).await.expect("exists"));
        assert!(meta.asset_blob_get(t, &h).await.expect("row").is_none());
        assert!(store.blob_path(t, "../etc/passwd").is_err());
        assert!(store.blob_path(t, &h.to_uppercase()).is_err());
    }

    #[tokio::test]
    async fn gc_removes_unreferenced_blobs_after_the_grace_and_keeps_fresh_ones() {
        let (_d, meta, store, t) = setup().await;
        let body = Bytes::from_static(b"old");
        let h = sha(&body);
        store.put(t, &h, None, body).await.expect("put");
        // Inside the grace: kept.
        let r = store.gc(ASSET_GRACE).await.expect("gc");
        assert_eq!((r.blobs, r.strays), (0, 0));
        assert!(store.exists(t, &h).await.expect("exists"));
        // Past it: row, file and shard directory go.
        let r = store.gc(Duration::ZERO).await.expect("gc");
        assert_eq!((r.blobs, r.bytes), (1, 3));
        assert!(!store.exists(t, &h).await.expect("exists"));
        assert!(meta.asset_blob_get(t, &h).await.expect("row").is_none());
        assert!(!store.blob_path(t, &h).expect("p").parent().expect("shard").exists());
    }

    #[tokio::test]
    async fn gc_sweeps_files_without_a_row_and_temp_files_but_not_foreign_ones() {
        let (d, _meta, store, t) = setup().await;
        let h = sha(b"orphan");
        let path = store.blob_path(t, &h).expect("path");
        fs::create_dir_all(path.parent().expect("shard")).expect("mkdir");
        fs::write(&path, b"orphan").expect("write");
        fs::write(path.parent().expect("shard").join(".tmp-x"), b"x").expect("tmp");
        let foreign = d.path().join("assets").join("README");
        fs::write(&foreign, b"keep").expect("foreign");
        let r = store.gc(Duration::ZERO).await.expect("gc");
        assert_eq!(r.strays, 2);
        assert!(!path.exists());
        assert!(foreign.exists());
    }
}
