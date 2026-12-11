//! Replication of one service's `data.db` (cluster): the leader's [`WalShipper`] takes a
//! consistent snapshot (SQLite backup API) and then ships incremental segments carrying the
//! pages that changed since the previous segment; the follower's [`ReplicaApplier`] applies them
//! into a read-only copy. LSN = (epoch, segment counter); a gap or an epoch change needs a fresh
//! snapshot, and a segment of a lower epoch than already applied is fenced.

use std::io;
use std::os::unix::fs::{FileExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rt_types::cluster::Epoch;
use rt_types::ServiceId;
use sha2::{Digest as _, Sha256};

use crate::data::LocalServiceData;
use crate::fence::{EpochFence, FenceError};
use crate::snapshot::snapshot_db;
use crate::sqlutil::unique_name;

/// Position in a leader's replication stream. Orders by epoch first, then counter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Lsn {
    pub epoch: Epoch,
    pub counter: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentKind {
    /// Every page of the database; replaces the follower's copy.
    Snapshot,
    /// Only the pages changed since the previous segment (`from` → `to`).
    Incremental,
}

/// One unit shipped to a follower.
#[derive(Debug, Clone)]
pub struct Segment {
    pub kind: SegmentKind,
    pub epoch: Epoch,
    /// Counter this segment continues from (0 for a snapshot).
    pub from: u64,
    /// Counter after the segment.
    pub to: u64,
    pub page_size: u32,
    /// Database size in pages after the segment.
    pub page_count: u32,
    /// `(1-based page number, page bytes)`, ascending.
    pub pages: Vec<(u32, Vec<u8>)>,
}

#[derive(Debug, thiserror::Error)]
pub enum ReplicaError {
    /// The segment does not continue from the applied position: ask for a snapshot.
    #[error("replication gap: applied {applied:?}, segment continues from {from}")]
    Gap { applied: Lsn, from: u64 },
    #[error(transparent)]
    Fence(#[from] FenceError),
    #[error("malformed segment: {0}")]
    Invalid(&'static str),
    #[error("replication io: {0}")]
    Io(#[from] io::Error),
    #[error("store: {0}")]
    Store(#[from] crate::error::StoreError),
}

type PageHash = [u8; 32];

/// Leader side: produces segments for one service.
pub struct WalShipper {
    data: Arc<LocalServiceData>,
    svc: ServiceId,
    epoch: Epoch,
    counter: u64,
    /// Hashes of the pages as of the last segment; `None` until the first one.
    base: Option<Vec<PageHash>>,
}

impl WalShipper {
    pub fn new(data: Arc<LocalServiceData>, svc: ServiceId, epoch: Epoch) -> Self {
        Self {
            data,
            svc,
            epoch,
            counter: 0,
            base: None,
        }
    }

    /// Position of the last segment produced.
    pub fn lsn(&self) -> Lsn {
        Lsn {
            epoch: self.epoch,
            counter: self.counter,
        }
    }

    /// A consistent copy of the whole database; also the new base for [`Self::incremental`].
    pub fn snapshot(&mut self) -> Result<Segment, ReplicaError> {
        let (page_size, pages) = self.read_pages()?;
        self.counter += 1;
        self.base = Some(pages.iter().map(|p| hash(p)).collect());
        Ok(Segment {
            kind: SegmentKind::Snapshot,
            epoch: self.epoch,
            from: 0,
            to: self.counter,
            page_size,
            page_count: pages.len() as u32,
            pages: pages.into_iter().enumerate().map(|(i, p)| (i as u32 + 1, p)).collect(),
        })
    }

    /// The pages changed since the previous segment. Without a base (no snapshot taken by this
    /// shipper yet) every page counts as changed.
    pub fn incremental(&mut self) -> Result<Segment, ReplicaError> {
        let (page_size, pages) = self.read_pages()?;
        let from = self.counter;
        let base = self.base.take().unwrap_or_default();
        let mut changed = Vec::new();
        let mut hashes = Vec::with_capacity(pages.len());
        for (i, p) in pages.into_iter().enumerate() {
            let h = hash(&p);
            if base.get(i) != Some(&h) {
                changed.push((i as u32 + 1, p));
            }
            hashes.push(h);
        }
        self.counter += 1;
        let page_count = hashes.len() as u32;
        self.base = Some(hashes);
        Ok(Segment {
            kind: SegmentKind::Incremental,
            epoch: self.epoch,
            from,
            to: self.counter,
            page_size,
            page_count,
            pages: changed,
        })
    }

    /// Pages of a standalone consistent copy of the live database.
    fn read_pages(&self) -> Result<(u32, Vec<Vec<u8>>), ReplicaError> {
        let src = self.data.db_path(self.svc);
        let tmp = src.with_file_name(format!("ship-{}.tmp", unique_name()));
        let res = snapshot_db(&src, &tmp).map_err(ReplicaError::from).and_then(|_| {
            let bytes = std::fs::read(&tmp)?;
            split_pages(&bytes)
        });
        let _ = std::fs::remove_file(&tmp);
        res
    }
}

fn hash(p: &[u8]) -> PageHash {
    Sha256::digest(p).into()
}

/// SQLite header: page size at bytes 16..18 (big endian; 1 means 65536).
fn split_pages(bytes: &[u8]) -> Result<(u32, Vec<Vec<u8>>), ReplicaError> {
    if bytes.len() < 100 {
        return Err(ReplicaError::Invalid("database file shorter than its header"));
    }
    let raw = u16::from_be_bytes([bytes[16], bytes[17]]);
    let page_size = if raw == 1 { 65536 } else { u32::from(raw) };
    if page_size < 512 || !page_size.is_power_of_two() || !bytes.len().is_multiple_of(page_size as usize) {
        return Err(ReplicaError::Invalid("database size is not a whole number of pages"));
    }
    Ok((
        page_size,
        bytes.chunks(page_size as usize).map(<[u8]>::to_vec).collect(),
    ))
}

/// Follower side: applies segments of one service into its local, read-only `data.db`.
pub struct ReplicaApplier {
    data: Arc<LocalServiceData>,
    svc: ServiceId,
    applied: Lsn,
    seeded: bool,
    fence: EpochFence,
}

impl ReplicaApplier {
    pub fn new(data: Arc<LocalServiceData>, svc: ServiceId) -> Self {
        data.set_replica(svc, true);
        Self {
            data,
            svc,
            applied: Lsn::default(),
            seeded: false,
            fence: EpochFence::new(),
        }
    }

    /// Last position applied.
    pub fn applied_lsn(&self) -> Lsn {
        self.applied
    }

    /// Apply `seg`. A segment already applied (same epoch, counter not beyond the applied one)
    /// is a no-op; a lower epoch is [`ReplicaError::Fence`]; anything that does not continue the
    /// applied position is [`ReplicaError::Gap`]. Nothing changes on error.
    pub fn apply(&mut self, seg: Segment) -> Result<(), ReplicaError> {
        self.fence.check(seg.epoch)?;
        validate(&seg)?;
        let new_epoch = seg.epoch > self.applied.epoch;
        match seg.kind {
            SegmentKind::Snapshot => {
                if !new_epoch && self.seeded && seg.to <= self.applied.counter {
                    return Ok(());
                }
                self.install_snapshot(&seg)?;
            }
            SegmentKind::Incremental => {
                if !self.seeded || new_epoch || seg.from > self.applied.counter {
                    return Err(ReplicaError::Gap {
                        applied: self.applied,
                        from: seg.from,
                    });
                }
                if seg.to <= self.applied.counter {
                    return Ok(());
                }
                if seg.from != self.applied.counter {
                    return Err(ReplicaError::Gap {
                        applied: self.applied,
                        from: seg.from,
                    });
                }
                self.patch(&seg)?;
            }
        }
        self.seeded = true;
        self.applied = Lsn {
            epoch: seg.epoch,
            counter: seg.to,
        };
        self.fence.observe(seg.epoch);
        Ok(())
    }

    fn install_snapshot(&self, seg: &Segment) -> Result<(), ReplicaError> {
        let path = self.data.release(self.svc)?;
        let tmp = path.with_file_name(format!("replica-{}.tmp", unique_name()));
        let res = write_all_pages(&tmp, seg).and_then(|()| {
            remove_wal(&path)?;
            std::fs::rename(&tmp, &path)?;
            sync_dir(&path)
        });
        if res.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        Ok(res?)
    }

    fn patch(&self, seg: &Segment) -> Result<(), ReplicaError> {
        let path = self.data.release(self.svc)?;
        remove_wal(&path)?;
        let f = std::fs::OpenOptions::new().write(true).open(&path)?;
        let want = u64::from(seg.page_count) * u64::from(seg.page_size);
        f.set_len(want)?;
        for (no, page) in &seg.pages {
            f.write_all_at(page, u64::from(*no - 1) * u64::from(seg.page_size))?;
        }
        f.sync_all()?;
        Ok(())
    }
}

fn validate(seg: &Segment) -> Result<(), ReplicaError> {
    if seg.page_size < 512 || !seg.page_size.is_power_of_two() {
        return Err(ReplicaError::Invalid("bad page size"));
    }
    if seg.to <= seg.from {
        return Err(ReplicaError::Invalid("segment counter does not advance"));
    }
    let mut last = 0;
    for (no, page) in &seg.pages {
        if *no == 0 || *no > seg.page_count || *no <= last || page.len() != seg.page_size as usize {
            return Err(ReplicaError::Invalid("bad page list"));
        }
        last = *no;
    }
    if seg.kind == SegmentKind::Snapshot && (seg.page_count == 0 || seg.pages.len() != seg.page_count as usize) {
        return Err(ReplicaError::Invalid("snapshot must carry every page"));
    }
    Ok(())
}

fn write_all_pages(tmp: &Path, seg: &Segment) -> io::Result<()> {
    let f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(tmp)?;
    for (no, page) in &seg.pages {
        f.write_all_at(page, u64::from(*no - 1) * u64::from(seg.page_size))?;
    }
    f.sync_all()
}

/// Leftovers of a closed WAL-mode database would be replayed over the new pages.
fn remove_wal(db: &Path) -> io::Result<()> {
    for suffix in ["-wal", "-shm"] {
        let mut p = db.as_os_str().to_os_string();
        p.push(suffix);
        match std::fs::remove_file(PathBuf::from(p)) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn sync_dir(file: &Path) -> io::Result<()> {
    match file.parent() {
        Some(d) => std::fs::File::open(d)?.sync_all(),
        None => Ok(()),
    }
}
