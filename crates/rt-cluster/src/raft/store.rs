//! SQLite-backed raft log store and the openraft state-machine adapter around [`StateMachine`].
//!
//! `cluster.db` holds: `meta` (vote, committed, last purged log id), `log` (one JSON entry per index) and
//! `snapshot` (the latest built or installed snapshot). The state machine itself lives in memory; on start it
//! is rebuilt from the persisted snapshot and the committed log suffix is replayed by openraft.

use std::fmt::Debug;
use std::io;
use std::ops::{Bound, RangeBounds};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

use futures_util::StreamExt;
use openraft::entry::RaftEntry;
use openraft::storage::{EntryResponder, IOFlushed, LogState, RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine};
use openraft::type_config::alias::{EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf};
use openraft::{EntryPayload, OptionalSend, RaftLogReader};
use rt_types::cluster::{ClusterView, Epoch, NodeView};
use rusqlite::{params, Connection, OptionalExtension};

use super::{Reply, StateMachine, TypeConfig};
use crate::ClusterError;

/// A snapshot's metadata and its bytes.
type StoredSnapshot = (SnapshotMetaOf<TypeConfig>, Vec<u8>);

fn io_err<E: std::error::Error + Send + Sync + 'static>(e: E) -> io::Error {
    io::Error::other(e)
}

fn to_json<T: serde::Serialize>(v: &T) -> Result<Vec<u8>, io::Error> {
    serde_json::to_vec(v).map_err(io_err)
}

fn from_json<T: serde::de::DeserializeOwned>(b: &[u8]) -> Result<T, io::Error> {
    serde_json::from_slice(b).map_err(io_err)
}

// ---------------------------------------------------------------------------------------------------------------
// log store
// ---------------------------------------------------------------------------------------------------------------

/// Raft log, vote and snapshot persistence in one SQLite file. Cheap to clone (shared connection).
#[derive(Clone)]
pub struct LogStore {
    conn: Arc<Mutex<Connection>>,
}

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS log (idx INTEGER PRIMARY KEY, entry BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS snapshot (id INTEGER PRIMARY KEY CHECK (id = 1), meta BLOB NOT NULL, data BLOB NOT NULL);
";

impl LogStore {
    /// Open (creating if needed) `<dir>/cluster.db`; `dir` is `<data_dir>/cluster`.
    pub fn open(dir: &Path) -> Result<Self, ClusterError> {
        std::fs::create_dir_all(dir)?;
        let conn = Connection::open(dir.join("cluster.db")).map_err(|e| ClusterError::Internal(e.to_string()))?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(|e| ClusterError::Internal(e.to_string()))?;
        conn.pragma_update(None, "synchronous", "FULL")
            .map_err(|e| ClusterError::Internal(e.to_string()))?;
        Self::init(conn)
    }

    /// Volatile store for tests.
    pub fn in_memory() -> Result<Self, ClusterError> {
        let conn = Connection::open_in_memory().map_err(|e| ClusterError::Internal(e.to_string()))?;
        Self::init(conn)
    }

    fn init(conn: Connection) -> Result<Self, ClusterError> {
        conn.execute_batch(SCHEMA)
            .map_err(|e| ClusterError::Internal(e.to_string()))?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Connection> {
        // A poisoned lock only means another thread panicked mid-statement; SQLite state is still consistent.
        self.conn.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn get_meta<T: serde::de::DeserializeOwned>(&self, key: &str) -> Result<Option<T>, io::Error> {
        let conn = self.lock();
        let raw: Option<Vec<u8>> = conn
            .query_row("SELECT value FROM meta WHERE key = ?1", params![key], |r| r.get(0))
            .optional()
            .map_err(io_err)?;
        raw.map(|b| from_json(&b)).transpose()
    }

    fn put_meta<T: serde::Serialize>(&self, key: &str, v: &Option<T>) -> Result<(), io::Error> {
        let conn = self.lock();
        match v {
            Some(v) => conn
                .execute(
                    "INSERT INTO meta (key, value) VALUES (?1, ?2) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    params![key, to_json(v)?],
                )
                .map(|_| ())
                .map_err(io_err),
            None => conn.execute("DELETE FROM meta WHERE key = ?1", params![key]).map(|_| ()).map_err(io_err),
        }
    }

    fn save_snapshot(&self, meta: &SnapshotMetaOf<TypeConfig>, data: &[u8]) -> Result<(), io::Error> {
        let conn = self.lock();
        conn.execute(
            "INSERT INTO snapshot (id, meta, data) VALUES (1, ?1, ?2) \
             ON CONFLICT(id) DO UPDATE SET meta = excluded.meta, data = excluded.data",
            params![to_json(meta)?, data],
        )
        .map(|_| ())
        .map_err(io_err)
    }

    fn load_snapshot(&self) -> Result<Option<StoredSnapshot>, io::Error> {
        let conn = self.lock();
        let row: Option<(Vec<u8>, Vec<u8>)> = conn
            .query_row("SELECT meta, data FROM snapshot WHERE id = 1", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .optional()
            .map_err(io_err)?;
        row.map(|(m, d)| Ok((from_json(&m)?, d))).transpose()
    }
}

fn bounds_to_i64<RB: RangeBounds<u64>>(range: &RB) -> (i64, i64) {
    let clamp = |v: u64| i64::try_from(v).unwrap_or(i64::MAX);
    let start = match range.start_bound() {
        Bound::Included(s) => clamp(*s),
        Bound::Excluded(s) => clamp(s.saturating_add(1)),
        Bound::Unbounded => 0,
    };
    let end_incl = match range.end_bound() {
        Bound::Included(e) => clamp(*e),
        Bound::Excluded(e) => clamp(e.saturating_sub(1)),
        Bound::Unbounded => i64::MAX,
    };
    // An empty exclusive range (`n..n`) must select nothing.
    if matches!(range.end_bound(), Bound::Excluded(0)) {
        return (1, 0);
    }
    (start, end_incl)
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<EntryOf<TypeConfig>>, io::Error> {
        let (lo, hi) = bounds_to_i64(&range);
        let conn = self.lock();
        let mut stmt = conn
            .prepare_cached("SELECT entry FROM log WHERE idx >= ?1 AND idx <= ?2 ORDER BY idx")
            .map_err(io_err)?;
        let rows = stmt
            .query_map(params![lo, hi], |r| r.get::<_, Vec<u8>>(0))
            .map_err(io_err)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(from_json(&row.map_err(io_err)?)?);
        }
        Ok(out)
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<TypeConfig>>, io::Error> {
        self.get_meta("vote")
    }
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, io::Error> {
        let last_purged_log_id: Option<LogIdOf<TypeConfig>> = self.get_meta("last_purged")?;
        let last_entry: Option<Vec<u8>> = {
            let conn = self.lock();
            conn.query_row("SELECT entry FROM log ORDER BY idx DESC LIMIT 1", [], |r| r.get(0))
                .optional()
                .map_err(io_err)?
        };
        let last_log_id = match last_entry {
            Some(b) => Some(from_json::<EntryOf<TypeConfig>>(&b)?.log_id()),
            None => last_purged_log_id.clone(),
        };
        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<TypeConfig>) -> Result<(), io::Error> {
        self.put_meta("vote", &Some(vote))
    }

    async fn save_committed(&mut self, committed: Option<LogIdOf<TypeConfig>>) -> Result<(), io::Error> {
        self.put_meta("committed", &committed)
    }

    async fn read_committed(&mut self) -> Result<Option<LogIdOf<TypeConfig>>, io::Error> {
        self.get_meta("committed")
    }

    async fn append<I>(&mut self, entries: I, callback: IOFlushed<TypeConfig>) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let res = (|| -> Result<(), io::Error> {
            let mut conn = self.lock();
            let tx = conn.transaction().map_err(io_err)?;
            {
                let mut stmt = tx
                    .prepare_cached("INSERT INTO log (idx, entry) VALUES (?1, ?2) ON CONFLICT(idx) DO UPDATE SET entry = excluded.entry")
                    .map_err(io_err)?;
                for e in entries {
                    let idx = i64::try_from(e.index()).map_err(io_err)?;
                    stmt.execute(params![idx, to_json(&e)?]).map_err(io_err)?;
                }
            }
            tx.commit().map_err(io_err)
        })();
        match res {
            Ok(()) => {
                callback.io_completed(Ok(()));
                Ok(())
            }
            Err(e) => {
                let copy = io::Error::new(e.kind(), e.to_string());
                callback.io_completed(Err(copy));
                Err(e)
            }
        }
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogIdOf<TypeConfig>>) -> Result<(), io::Error> {
        let keep = match last_log_id {
            Some(id) => i64::try_from(id.index).map_err(io_err)?,
            None => -1,
        };
        self.lock()
            .execute("DELETE FROM log WHERE idx > ?1", params![keep])
            .map(|_| ())
            .map_err(io_err)
    }

    async fn purge(&mut self, log_id: LogIdOf<TypeConfig>) -> Result<(), io::Error> {
        let upto = i64::try_from(log_id.index).map_err(io_err)?;
        self.put_meta("last_purged", &Some(&log_id))?;
        self.lock()
            .execute("DELETE FROM log WHERE idx <= ?1", params![upto])
            .map(|_| ())
            .map_err(io_err)
    }
}

// ---------------------------------------------------------------------------------------------------------------
// state machine adapter
// ---------------------------------------------------------------------------------------------------------------

struct SmInner {
    sm: StateMachine,
    last_applied: Option<LogIdOf<TypeConfig>>,
    membership: StoredMembershipOf<TypeConfig>,
    snapshot: Option<(SnapshotMetaOf<TypeConfig>, Vec<u8>)>,
}

/// Shared handle to the raft state machine: openraft drives it, the node facade reads it.
#[derive(Clone)]
pub struct SmHandle {
    inner: Arc<Mutex<SmInner>>,
    store: LogStore,
}

impl SmHandle {
    /// Rebuild from the snapshot persisted in `store` (empty state when there is none).
    pub fn open(store: LogStore) -> Result<Self, ClusterError> {
        let mut inner = SmInner {
            sm: StateMachine::default(),
            last_applied: None,
            membership: StoredMembershipOf::<TypeConfig>::default(),
            snapshot: None,
        };
        if let Some((meta, data)) = store.load_snapshot()? {
            inner.sm = StateMachine::restore(&data)?;
            inner.last_applied = meta.last_log_id.clone();
            inner.membership = meta.last_membership.clone();
            inner.snapshot = Some((meta, data));
        }
        Ok(Self {
            inner: Arc::new(Mutex::new(inner)),
            store,
        })
    }

    fn lock(&self) -> MutexGuard<'_, SmInner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub fn migration_authority(&self) -> super::migration::MigrationAuthority {
        self.lock().sm.migrations().clone()
    }

    pub fn epoch(&self) -> Epoch {
        self.lock().sm.epoch()
    }

    pub fn nodes(&self) -> Vec<NodeView> {
        self.lock().sm.nodes()
    }

    /// The replicated blob backend with its sealed (not redacted) credentials.
    pub fn sealed_blob_store(&self) -> Option<rt_types::cluster::BlobStoreSettings> {
        self.lock().sm.settings().blob_store.clone()
    }

    pub fn snapshot_view(&self, node_id: &str) -> ClusterView {
        self.lock().sm.snapshot_view(node_id)
    }

    /// Leader recorded by the last committed epoch bump.
    pub fn bumped_leader(&self) -> Option<String> {
        self.lock().sm.leader().map(str::to_string)
    }

    pub fn node(&self, id: &str) -> Option<NodeView> {
        self.lock().sm.node(id).cloned()
    }

    pub fn is_revoked(&self, id: &str) -> bool {
        self.lock().sm.is_revoked(id)
    }
}

impl RaftSnapshotBuilder<TypeConfig> for SmHandle {
    type SnapshotData = Vec<u8>;

    async fn build_snapshot(&mut self) -> Result<SnapshotOf<TypeConfig, Vec<u8>>, io::Error> {
        let (meta, data) = {
            let g = self.lock();
            let meta = SnapshotMetaOf::<TypeConfig> {
                last_log_id: g.last_applied.clone(),
                last_membership: g.membership.clone(),
            };
            (meta, g.sm.snapshot())
        };
        self.store.save_snapshot(&meta, &data)?;
        self.lock().snapshot = Some((meta.clone(), data.clone()));
        Ok(openraft::storage::Snapshot { meta, snapshot: data })
    }
}

impl RaftStateMachine<TypeConfig> for SmHandle {
    type SnapshotData = Vec<u8>;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogIdOf<TypeConfig>>, StoredMembershipOf<TypeConfig>), io::Error> {
        let g = self.lock();
        Ok((g.last_applied.clone(), g.membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures_util::Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>> + Unpin + OptionalSend,
    {
        while let Some(item) = entries.next().await {
            let (entry, responder) = item?;
            let log_id = entry.log_id();
            let reply = {
                let mut g = self.lock();
                let reply = match entry.payload {
                    EntryPayload::Blank => Reply::Applied,
                    EntryPayload::Normal(cmd) => g.sm.apply(cmd).into(),
                    EntryPayload::Membership(m) => {
                        g.membership = StoredMembershipOf::<TypeConfig>::new(Some(log_id.clone()), m);
                        Reply::Applied
                    }
                };
                g.last_applied = Some(log_id);
                reply
            };
            if let Some(r) = responder {
                r.send(reply);
            }
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<TypeConfig>,
        snapshot: Vec<u8>,
    ) -> Result<(), io::Error> {
        let sm = StateMachine::restore(&snapshot).map_err(io_err)?;
        self.store.save_snapshot(meta, &snapshot)?;
        let mut g = self.lock();
        g.sm = sm;
        g.last_applied = meta.last_log_id.clone();
        g.membership = meta.last_membership.clone();
        g.snapshot = Some((meta.clone(), snapshot));
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<SnapshotOf<TypeConfig, Vec<u8>>>, io::Error> {
        Ok(self
            .lock()
            .snapshot
            .clone()
            .map(|(meta, snapshot)| openraft::storage::Snapshot { meta, snapshot }))
    }
}
