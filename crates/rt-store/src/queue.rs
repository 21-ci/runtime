//! `queue.db`: durable, per-service, at-least-once queue.
//!
//! Visibility timeout = task wall limit + 10 s. Retry backoff (`base 2 s × 2^attempt`, ±20 %
//! jitter) is computed by `rt-triggers`; this store only persists attempt counts and
//! visibility. After `max_attempts` a message moves to the per-service DLQ.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use rt_types::{MsgId, ServiceId, UnixMs};
use serde::{Deserialize, Serialize};

use crate::error::{Result, StoreError};
use crate::sqlutil::{migrate, now_ms, open_reader, parse_col, Db};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

/// Read-only connections of a file-backed `queue.db`.
const QUEUE_READERS: usize = 2;

const SERVICE_TABLES: [&str; 5] = ["messages", "dlq", "dedup", "delayed", "invocations"];

pub const MIGRATIONS: &[(u32, &str)] = &[
    (1, include_str!("../migrations/queue_0001_init.sql")),
    (2, include_str!("../migrations/queue_0002_delayed.sql")),
    (3, include_str!("../migrations/queue_0003_invocations.sql")),
    (4, include_str!("../migrations/queue_0004_invocation_bytes.sql")),
];

#[path = "invocations.rs"]
pub mod invocations;
pub use invocations::*;

/// Message size cap.
pub const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
/// Maximum enqueue delay (7 days).
pub const MAX_DELAY: Duration = Duration::from_secs(7 * 24 * 3600);
/// De-duplication window.
pub const DEDUP_WINDOW: Duration = Duration::from_secs(24 * 3600);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewMessage {
    pub body: Bytes,
    pub delay: Duration,
    /// Messages with the same `dedup_id` within 24 h are delivered once.
    pub dedup_id: Option<String>,
}

impl NewMessage {
    pub fn new(body: impl Into<Bytes>) -> Self {
        Self {
            body: body.into(),
            delay: Duration::ZERO,
            dedup_id: None,
        }
    }
}

/// A leased message: invisible to other consumers until its visibility timeout elapses.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Leased {
    pub id: MsgId,
    pub body: Bytes,
    /// 1 for the first delivery.
    pub attempt: u16,
    pub enqueued_at_ms: UnixMs,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetryResult {
    /// Re-queued with the given attempt count, visible again after the delay.
    Requeued { attempt: u16 },
    /// `max_attempts` reached: moved to the DLQ.
    DeadLettered,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueueStats {
    /// Messages waiting (visible or delayed).
    pub depth: u64,
    pub in_flight: u64,
    /// Age of the oldest waiting message.
    pub oldest_age_ms: u64,
    pub dlq: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DlqEntry {
    pub id: MsgId,
    pub body: Bytes,
    pub attempts: u16,
    pub failed_at_ms: UnixMs,
}

#[async_trait]
pub trait QueueStore: Send + Sync {
    /// `QuotaError::QueueFull` is the caller's job (`plan.max_queue_depth` via `stats`).
    async fn enqueue(&self, s: ServiceId, m: NewMessage) -> Result<MsgId>;
    /// [`QueueStore::enqueue`] unless the service already has `max_depth` waiting messages
    /// (`Conflict("queue_full")`), counted in the inserting transaction so concurrent enqueues
    /// cannot overshoot (CALL-011). A dedup hit adds nothing and always answers.
    // LCOV_EXCL_START: trait default body; the SQLite store overrides it, so only other implementors reach it
    async fn enqueue_capped(&self, s: ServiceId, m: NewMessage, max_depth: u64) -> Result<MsgId> {
        if self.stats(s).await?.depth >= max_depth {
            return Err(StoreError::Conflict("queue_full"));
        }
        self.enqueue(s, m).await
    }
    // LCOV_EXCL_STOP
    /// Lease up to `max` visible messages for `visibility`.
    async fn lease(&self, s: ServiceId, max: usize, visibility: Duration) -> Result<Vec<Leased>>;
    /// Delete acknowledged messages.
    async fn ack(&self, ids: &[MsgId]) -> Result<()>;
    /// Release a leased message back to the queue after `delay`, or move it to the DLQ once its
    /// attempt count reaches the store's `max_attempts` (`queue.max_attempts`).
    async fn retry(&self, id: MsgId, delay: Duration) -> Result<RetryResult>;
    /// [`QueueStore::ack`] fenced by the lease: a message is deleted only while it is still on
    /// the delivery `attempt` the consumer leased. After a visibility timeout the message is
    /// re-leased with a higher attempt, so a slow consumer's late ack cannot delete a delivery
    /// another consumer is processing. Returns how many messages were deleted.
    // LCOV_EXCL_START: trait default body; the SQLite store overrides it, so only other implementors reach it
    async fn ack_leased(&self, msgs: &[(MsgId, u16)]) -> Result<u64> {
        let ids: Vec<MsgId> = msgs.iter().map(|(id, _)| *id).collect();
        self.ack(&ids).await.map(|()| ids.len() as u64)
    }
    // LCOV_EXCL_STOP
    /// [`QueueStore::retry`] fenced by the lease (see [`QueueStore::ack_leased`]): `NotFound`
    /// when the message is no longer leased on `attempt`.
    // LCOV_EXCL_START: trait default body; the SQLite store overrides it, so only other implementors reach it
    async fn retry_leased(&self, id: MsgId, attempt: u16, delay: Duration) -> Result<RetryResult> {
        let _ = attempt;
        self.retry(id, delay).await
    }
    // LCOV_EXCL_STOP
    /// Hand leased messages back without using up their delivery: the attempt the lease added
    /// is refunded (`attempt - 1`, never below 0) and the message is visible again after
    /// `delay`. Fenced like [`QueueStore::ack_leased`]; returns how many messages were released.
    /// Used when the delivery never ran (admission refusal, shutdown).
    // LCOV_EXCL_START: trait default body; the SQLite store overrides it, so only other implementors reach it
    async fn release_leased(&self, msgs: &[(MsgId, u16)], delay: Duration) -> Result<u64> {
        let mut n = 0;
        for (id, attempt) in msgs {
            if self.retry_leased(*id, *attempt, delay).await.is_ok() {
                n += 1;
            }
        }
        Ok(n)
    }
    // LCOV_EXCL_STOP
    async fn stats(&self, s: ServiceId) -> Result<QueueStats>;
    /// [`QueueStore::stats`] of every service holding messages or dead letters, in one grouped
    /// read (bulk stats: no per-service query). A service without any is not listed.
    async fn stats_all(&self) -> Result<HashMap<ServiceId, QueueStats>>;
    async fn dlq_list(&self, s: ServiceId, limit: usize) -> Result<Vec<DlqEntry>>;
    /// Move DLQ messages back with `attempt = 1`; returns how many.
    async fn dlq_redrive(&self, s: ServiceId) -> Result<u64>;
    async fn dlq_purge(&self, s: ServiceId) -> Result<u64>;
    /// Services that currently have visible messages (engine polling).
    async fn services_with_ready(&self) -> Result<Vec<ServiceId>>;
}

/// Per service with messages: a lower bound of its earliest `visible_at` (B3.7). Only changed by
/// jobs on the writer thread, right after their commit, so it is never later than the truth:
/// writes that can make a message visible sooner (enqueue, retry, redrive) lower it, a lease and a
/// scan set it exactly, and deletes (ack, dead-letter) leave it low. `services_with_ready` reads it
/// and skips the database entirely while no service can be due.
type DueHint = Arc<Mutex<HashMap<ServiceId, i64>>>;

fn lower_due(due: &DueHint, s: ServiceId, at: i64) {
    due.lock().entry(s).and_modify(|d| *d = (*d).min(at)).or_insert(at);
}

/// Earliest `visible_at` of `s` (`messages_ready (service_id, visible_at)` answers it from the
/// index alone: a covering lookup, not a scan).
const EARLIEST_VISIBLE_SQL: &str = "SELECT min(visible_at) FROM messages WHERE service_id = ?1";

fn earliest_visible(c: &Connection, s: ServiceId) -> Result<Option<i64>> {
    Ok(c.prepare_cached(EARLIEST_VISIBLE_SQL)?
        .query_row([s.to_string()], |r| r.get(0))?)
}

/// Set `s`'s hint exactly (on the writer thread, after a commit).
fn refresh_due(due: &DueHint, c: &Connection, s: ServiceId) -> Result<Option<i64>> {
    let at = earliest_visible(c, s)?;
    let mut map = due.lock();
    match at {
        Some(at) => map.insert(s, at),
        None => map.remove(&s),
    };
    Ok(at)
}

/// `rusqlite`-backed [`QueueStore`].
pub struct SqliteQueueStore {
    pub(crate) db: Arc<Db>,
    max_attempts: u16,
    due: DueHint,
    pub(crate) inactive: Arc<Mutex<HashSet<ServiceId>>>,
    /// Times `services_with_ready` went to the database (diagnostics, tests).
    scans: AtomicU64,
    /// Failed invocations evicted by the per-service cap, not yet taken by the engine.
    evicted: AtomicU64,
}

impl SqliteQueueStore {
    /// Make the next operations of this store (queue and one-off schedules) fail as `faults`
    /// plans (tests, TK-002).
    pub fn inject_faults(&self, faults: Arc<crate::faults::Faults>) {
        self.db.inject_faults(faults);
    }

    /// `max_attempts` = `queue.max_attempts` (5).
    pub fn open(path: &Path, max_attempts: u16) -> Result<Arc<Self>> {
        if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir)?;
        }
        let conn = Connection::open(path)?;
        conn.query_row("PRAGMA journal_mode=WAL", [], |r| r.get::<_, String>(0))?;
        Self::init(conn, Some(path), max_attempts)
    }

    pub fn open_in_memory(max_attempts: u16) -> Result<Arc<Self>> {
        Self::init(Connection::open_in_memory()?, None, max_attempts)
    }

    fn init(mut conn: Connection, file: Option<&Path>, max_attempts: u16) -> Result<Arc<Self>> {
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "temp_store", "MEMORY")?;
        conn.set_prepared_statement_cache_capacity(64);
        migrate(&mut conn, MIGRATIONS)?;
        // `stats` (checked on every enqueue for the depth quota) and `dlq_list` read on their own
        // connections; everything else writes.
        let readers = match file {
            Some(path) => (0..QUEUE_READERS)
                .map(|_| open_reader(path, 64))
                .collect::<Result<Vec<_>>>()?,
            None => Vec::new(),
        };
        let mut due = HashMap::new();
        {
            let mut stmt = conn.prepare("SELECT service_id, min(visible_at) FROM messages GROUP BY service_id")?;
            let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
            for row in rows {
                let (s, at) = row?;
                due.insert(parse_col::<ServiceId>(&s, 0)?, at);
            }
        }
        Ok(Arc::new(Self {
            db: Db::new("rt-queue", conn, readers)?,
            max_attempts: max_attempts.max(1),
            due: Arc::new(Mutex::new(due)),
            inactive: Arc::new(Mutex::new(HashSet::new())),
            scans: AtomicU64::new(0),
            evicted: AtomicU64::new(0),
        }))
    }

    /// Hold new deliveries without disturbing deliveries already in flight.
    pub fn set_service_active(&self, service: ServiceId, active: bool) {
        let mut inactive = self.inactive.lock();
        if active {
            inactive.remove(&service);
        } else {
            inactive.insert(service);
        }
    }

    /// Export one consistent snapshot, including absolute visibility and schedule times.
    pub async fn export_service(&self, service: ServiceId) -> Result<serde_json::Value> {
        self.db
            .call(move |c| {
                let tx = c.transaction()?;
                let mut snapshot = serde_json::Map::new();
                for table in SERVICE_TABLES {
                    let mut stmt = tx.prepare(&format!("SELECT * FROM {table} WHERE service_id = ?1 ORDER BY 1, 2"))?;
                    let columns: Vec<String> = stmt.column_names().map(str::to_owned).collect();
                    let rows = stmt
                        .query_map([service.to_string()], |row| {
                            let mut object = serde_json::Map::new();
                            for (i, name) in columns.iter().enumerate() {
                                let value = match row.get_ref(i)? {
                                    rusqlite::types::ValueRef::Null => serde_json::Value::Null,
                                    rusqlite::types::ValueRef::Integer(n) => n.into(),
                                    rusqlite::types::ValueRef::Real(n) => n.into(),
                                    rusqlite::types::ValueRef::Text(s) => {
                                        String::from_utf8_lossy(s).into_owned().into()
                                    }
                                    rusqlite::types::ValueRef::Blob(b) => serde_json::json!(b),
                                };
                                object.insert(name.clone(), value);
                            }
                            Ok(serde_json::Value::Object(object))
                        })?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    snapshot.insert(table.to_owned(), rows.into());
                }
                tx.commit()?;
                Ok(snapshot.into())
            })
            .await
    }

    /// Replace one service's snapshot atomically. Repeated imports never duplicate jobs.
    /// Imported rows are always scoped to `service`, not to an identity supplied in the payload.
    pub async fn import_service(&self, service: ServiceId, snapshot: serde_json::Value) -> Result<()> {
        let due = self.due.clone();
        self.db
            .call(move |c| {
                let invalid = || StoreError::Invalid("invalid queue service snapshot".into());
                let tx = c.transaction()?;
                for table in SERVICE_TABLES {
                    let rows = snapshot
                        .get(table)
                        .and_then(serde_json::Value::as_array)
                        .ok_or_else(invalid)?;
                    let columns = tx
                        .prepare(&format!("PRAGMA table_info({table})"))?
                        .query_map([], |r| Ok((r.get::<_, String>(1)?, r.get::<_, String>(2)?)))?
                        .collect::<rusqlite::Result<Vec<_>>>()?;
                    let names = columns
                        .iter()
                        .map(|(name, _)| name.as_str())
                        .collect::<Vec<_>>()
                        .join(",");
                    let placeholders = vec!["?"; columns.len()].join(",");
                    tx.execute(
                        &format!("DELETE FROM {table} WHERE service_id = ?1"),
                        [service.to_string()],
                    )?;
                    let mut stmt = tx.prepare(&format!("INSERT INTO {table} ({names}) VALUES ({placeholders})"))?;
                    for row in rows {
                        let mut values = Vec::with_capacity(columns.len());
                        for (name, ty) in &columns {
                            let value = if name == "service_id" {
                                rusqlite::types::Value::Text(service.to_string())
                            } else {
                                let value = row.get(name).ok_or_else(invalid)?;
                                match value {
                                    serde_json::Value::Null => rusqlite::types::Value::Null,
                                    serde_json::Value::String(s) if ty == "TEXT" => {
                                        rusqlite::types::Value::Text(s.clone())
                                    }
                                    serde_json::Value::Number(n) if ty == "INTEGER" => {
                                        rusqlite::types::Value::Integer(n.as_i64().ok_or_else(invalid)?)
                                    }
                                    serde_json::Value::Array(bytes) if ty == "BLOB" => rusqlite::types::Value::Blob(
                                        bytes
                                            .iter()
                                            .map(|n| n.as_u64().and_then(|n| u8::try_from(n).ok()).ok_or_else(invalid))
                                            .collect::<Result<Vec<_>>>()?,
                                    ),
                                    _ => return Err(invalid()),
                                }
                            };
                            values.push(value);
                        }
                        stmt.execute(rusqlite::params_from_iter(values))?;
                    }
                }
                tx.commit()?;
                refresh_due(&due, c, service)?;
                Ok(())
            })
            .await
    }

    /// Drop everything queue.db holds for a deleted service: messages, dead letters, dedup ids and
    /// its one-off schedules (meta.db's cascade does not reach this file, META-010). Returns the
    /// number of rows removed.
    pub async fn purge_service(&self, s: ServiceId) -> Result<u64> {
        let due = self.due.clone();
        self.db
            .call(move |c| {
                let tx = c.transaction()?;
                let key = s.to_string();
                let mut n = 0u64;
                for table in ["messages", "dlq", "dedup", "delayed", "invocations"] {
                    n += tx.execute(&format!("DELETE FROM {table} WHERE service_id = ?1"), [&key])? as u64;
                }
                tx.commit()?;
                due.lock().remove(&s);
                Ok(n)
            })
            .await
    }

    /// How often `services_with_ready` had to query the database (B3.7 test/diagnostics hook).
    pub fn ready_scans(&self) -> u64 {
        self.scans.load(Ordering::Relaxed)
    }
}

fn ms(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

fn msg_id(s: &str) -> rusqlite::Result<MsgId> {
    parse_col(s, 0)
}

/// Move one message to the DLQ (inside a transaction).
fn dead_letter(c: &Connection, id: &str, now: i64) -> Result<()> {
    c.prepare_cached(
        "INSERT OR REPLACE INTO dlq (id, service_id, body, attempts, failed_at) \
         SELECT id, service_id, body, attempt, ?2 FROM messages WHERE id = ?1",
    )?
    .execute(params![id, now])?;
    c.prepare_cached("DELETE FROM messages WHERE id = ?1")?.execute([id])?;
    Ok(())
}

/// Returns the message id and, for a newly queued message, when it becomes visible. With
/// `max_depth`, a new message is refused (`Conflict("queue_full")`) once the service has that many
/// waiting messages (the same count as `stats().depth`).
fn enqueue_tx(c: &mut Connection, s: ServiceId, m: NewMessage, max_depth: Option<u64>) -> Result<(MsgId, Option<i64>)> {
    if m.body.len() > MAX_MESSAGE_BYTES {
        return Err(StoreError::Invalid(format!(
            "message body exceeds {MAX_MESSAGE_BYTES} bytes"
        )));
    }
    if m.delay > MAX_DELAY {
        return Err(StoreError::Invalid("delay exceeds 7 days".into()));
    }
    let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let now = now_ms();
    let service = s.to_string();
    if let Some(d) = &m.dedup_id {
        let live: Option<String> = tx
            .query_row(
                "SELECT msg_id FROM dedup WHERE service_id = ?1 AND dedup_id = ?2 AND expires_at > ?3",
                params![service, d, now],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(id) = live {
            return Ok((msg_id(&id)?, None));
        }
        let queued: Option<String> = tx
            .query_row(
                "SELECT id FROM messages WHERE service_id = ?1 AND dedup_id = ?2",
                params![service, d],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(id) = queued {
            tx.execute(
                "INSERT OR REPLACE INTO dedup (service_id, dedup_id, msg_id, expires_at) VALUES (?1, ?2, ?3, ?4)",
                params![service, d, id, now.saturating_add(ms(DEDUP_WINDOW))],
            )?;
            tx.commit()?;
            return Ok((msg_id(&id)?, None));
        }
    }
    if let Some(max) = max_depth {
        let depth: i64 = tx.query_row(
            "SELECT count(*) FROM messages WHERE service_id = ?1 AND (leased = 0 OR visible_at <= ?2)",
            params![service, now],
            |r| r.get(0),
        )?;
        if depth.max(0) as u64 >= max {
            return Err(StoreError::Conflict("queue_full"));
        }
    }
    let id = MsgId::new();
    let visible_at = now.saturating_add(ms(m.delay));
    tx.execute(
        "INSERT INTO messages (id, service_id, body, attempt, visible_at, enqueued_at, dedup_id, leased) \
         VALUES (?1, ?2, ?3, 0, ?4, ?5, ?6, 0)",
        params![id.to_string(), service, m.body.as_ref(), visible_at, now, m.dedup_id],
    )?;
    if let Some(d) = &m.dedup_id {
        tx.execute(
            "INSERT OR REPLACE INTO dedup (service_id, dedup_id, msg_id, expires_at) VALUES (?1, ?2, ?3, ?4)",
            params![service, d, id.to_string(), now.saturating_add(ms(DEDUP_WINDOW))],
        )?;
        // Opportunistic cleanup of expired dedup records.
        tx.execute(
            "DELETE FROM dedup WHERE expires_at <= ?1 AND service_id = ?2",
            params![now, service],
        )?;
    }
    tx.commit()?;
    Ok((id, Some(visible_at)))
}

fn lease_tx(
    c: &mut Connection,
    max_attempts: u16,
    s: ServiceId,
    max: usize,
    visibility: Duration,
) -> Result<Vec<Leased>> {
    if max == 0 {
        return Ok(Vec::new());
    }
    let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let now = now_ms();
    let service = s.to_string();

    // Poison messages: the lease expired and no attempts are left.
    let exhausted: Vec<String> = tx
        .prepare_cached(
            "SELECT id FROM messages WHERE service_id = ?1 AND leased = 1 AND visible_at <= ?2 AND attempt >= ?3",
        )?
        .query_map(params![service, now, max_attempts], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    for id in &exhausted {
        dead_letter(&tx, id, now)?;
    }

    let rows: Vec<(String, Vec<u8>, i64, i64)> = tx
        .prepare_cached(
            "SELECT id, body, attempt, enqueued_at FROM messages \
             WHERE service_id = ?1 AND visible_at <= ?2 ORDER BY visible_at, id LIMIT ?3",
        )?
        .query_map(params![service, now, i64::try_from(max).unwrap_or(i64::MAX)], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })?
        .collect::<rusqlite::Result<_>>()?;

    let mut out = Vec::with_capacity(rows.len());
    for (id, body, attempt, enqueued) in rows {
        tx.prepare_cached("UPDATE messages SET leased = 1, attempt = attempt + 1, visible_at = ?2 WHERE id = ?1")?
            .execute(params![id, now.saturating_add(ms(visibility))])?;
        out.push(Leased {
            id: msg_id(&id)?,
            body: Bytes::from(body),
            attempt: u16::try_from(attempt + 1).unwrap_or(u16::MAX),
            enqueued_at_ms: enqueued,
        });
    }
    tx.commit()?;
    Ok(out)
}

/// `expect_attempt`: the delivery the caller leased (`None` = any current lease). A requeued
/// message's hint is lowered to its new visibility (on the writer thread, after the commit).
fn retry_tx(
    c: &mut Connection,
    due: &DueHint,
    max_attempts: u16,
    id: MsgId,
    expect_attempt: Option<u16>,
    delay: Duration,
) -> Result<RetryResult> {
    let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let now = now_ms();
    let key = id.to_string();
    let row: Option<(i64, i64, String)> = tx
        .query_row(
            "SELECT attempt, leased, service_id FROM messages WHERE id = ?1",
            [&key],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((attempt, leased, service)) = row else {
        return Err(StoreError::NotFound);
    };
    if leased == 0 || expect_attempt.is_some_and(|a| i64::from(a) != attempt) {
        return Err(StoreError::NotFound);
    }
    let (result, visible_at) = if attempt >= i64::from(max_attempts) {
        dead_letter(&tx, &key, now)?;
        (RetryResult::DeadLettered, None)
    } else {
        let at = now.saturating_add(ms(delay));
        tx.execute(
            "UPDATE messages SET leased = 0, visible_at = ?2 WHERE id = ?1",
            params![key, at],
        )?;
        (
            RetryResult::Requeued {
                attempt: u16::try_from(attempt).unwrap_or(u16::MAX),
            },
            Some(at),
        )
    };
    tx.commit()?;
    if let Some(at) = visible_at {
        lower_due(due, parse_col(&service, 0)?, at);
    }
    Ok(result)
}

#[async_trait]
impl QueueStore for SqliteQueueStore {
    async fn enqueue(&self, s: ServiceId, m: NewMessage) -> Result<MsgId> {
        let due = self.due.clone();
        self.db
            .call(move |c| {
                let (id, visible_at) = enqueue_tx(c, s, m, None)?;
                if let Some(at) = visible_at {
                    lower_due(&due, s, at);
                }
                Ok(id)
            })
            .await
    }

    async fn enqueue_capped(&self, s: ServiceId, m: NewMessage, max_depth: u64) -> Result<MsgId> {
        let due = self.due.clone();
        self.db
            .call(move |c| {
                let (id, visible_at) = enqueue_tx(c, s, m, Some(max_depth))?;
                if let Some(at) = visible_at {
                    lower_due(&due, s, at);
                }
                Ok(id)
            })
            .await
    }

    async fn lease(&self, s: ServiceId, max: usize, visibility: Duration) -> Result<Vec<Leased>> {
        let (max_attempts, due) = (self.max_attempts, self.due.clone());
        let inactive = self.inactive.clone();
        self.db
            .call(move |c| {
                let held = inactive.lock();
                if held.contains(&s) {
                    return Ok(Vec::new());
                }
                let leased = lease_tx(c, max_attempts, s, max, visibility)?;
                // Leased messages are invisible until their lease ends; the rest may be due now.
                refresh_due(&due, c, s)?;
                Ok(leased)
            })
            .await
    }

    async fn ack(&self, ids: &[MsgId]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let ids: Vec<String> = ids.iter().map(ToString::to_string).collect();
        self.db
            .write(move |c| {
                let mut stmt = c.prepare_cached("DELETE FROM messages WHERE id = ?1")?;
                for id in &ids {
                    stmt.execute([id])?;
                }
                Ok(())
            })
            .await
    }

    async fn ack_leased(&self, msgs: &[(MsgId, u16)]) -> Result<u64> {
        if msgs.is_empty() {
            return Ok(0);
        }
        let msgs: Vec<(String, i64)> = msgs.iter().map(|(id, a)| (id.to_string(), i64::from(*a))).collect();
        self.db
            .write(move |c| {
                let mut stmt =
                    c.prepare_cached("DELETE FROM messages WHERE id = ?1 AND attempt = ?2 AND leased = 1")?;
                let mut deleted = 0u64;
                for (id, attempt) in &msgs {
                    deleted += stmt.execute(params![id, attempt])? as u64;
                }
                Ok(deleted)
            })
            .await
    }

    async fn retry_leased(&self, id: MsgId, attempt: u16, delay: Duration) -> Result<RetryResult> {
        let (max_attempts, due) = (self.max_attempts, self.due.clone());
        self.db
            .call(move |c| retry_tx(c, &due, max_attempts, id, Some(attempt), delay))
            .await
    }

    async fn release_leased(&self, msgs: &[(MsgId, u16)], delay: Duration) -> Result<u64> {
        if msgs.is_empty() {
            return Ok(0);
        }
        let msgs: Vec<(String, i64)> = msgs.iter().map(|(id, a)| (id.to_string(), i64::from(*a))).collect();
        let due = self.due.clone();
        self.db
            .call(move |c| {
                let tx = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let at = now_ms().saturating_add(ms(delay));
                let mut released = 0u64;
                let mut services = Vec::new();
                {
                    let mut stmt = tx.prepare_cached(
                        "UPDATE messages SET leased = 0, attempt = max(attempt - 1, 0), visible_at = ?3 \
                         WHERE id = ?1 AND leased = 1 AND attempt = ?2 RETURNING service_id",
                    )?;
                    for (id, attempt) in &msgs {
                        let s: Option<String> = stmt.query_row(params![id, attempt, at], |r| r.get(0)).optional()?;
                        if let Some(s) = s {
                            released += 1;
                            services.push(s);
                        }
                    }
                }
                tx.commit()?;
                for s in services {
                    lower_due(&due, parse_col(&s, 0)?, at);
                }
                Ok(released)
            })
            .await
    }

    async fn retry(&self, id: MsgId, delay: Duration) -> Result<RetryResult> {
        let (max_attempts, due) = (self.max_attempts, self.due.clone());
        self.db
            .call(move |c| retry_tx(c, &due, max_attempts, id, None, delay))
            .await
    }

    async fn stats(&self, s: ServiceId) -> Result<QueueStats> {
        self.db
            .read(move |c| {
                let now = now_ms();
                let service = s.to_string();
                let (depth, oldest): (i64, Option<i64>) = c.query_row(
                    "SELECT count(*), min(enqueued_at) FROM messages \
                     WHERE service_id = ?1 AND (leased = 0 OR visible_at <= ?2)",
                    params![service, now],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                let in_flight: i64 = c.query_row(
                    "SELECT count(*) FROM messages WHERE service_id = ?1 AND leased = 1 AND visible_at > ?2",
                    params![service, now],
                    |r| r.get(0),
                )?; // LCOV_EXCL_LINE: the statement before reads the same table and columns, so it fails first
                let dlq: i64 = c.query_row("SELECT count(*) FROM dlq WHERE service_id = ?1", [&service], |r| {
                    r.get(0)
                })?;
                Ok(QueueStats {
                    depth: depth.max(0) as u64,
                    in_flight: in_flight.max(0) as u64,
                    oldest_age_ms: oldest.map(|t| (now - t).max(0) as u64).unwrap_or(0),
                    dlq: dlq.max(0) as u64,
                })
            })
            .await
    }

    async fn stats_all(&self) -> Result<HashMap<ServiceId, QueueStats>> {
        self.db
            .read(move |c| {
                let now = now_ms();
                let mut all: HashMap<ServiceId, QueueStats> = HashMap::new();
                let mut msgs = c.prepare_cached(
                    "SELECT service_id, \
                     sum(leased = 0 OR visible_at <= ?1), \
                     sum(leased = 1 AND visible_at > ?1), \
                     min(CASE WHEN leased = 0 OR visible_at <= ?1 THEN enqueued_at END) \
                     FROM messages GROUP BY service_id",
                )?;
                let rows = msgs.query_map([now], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, Option<i64>>(3)?,
                    ))
                })?;
                for row in rows {
                    let (id, depth, in_flight, oldest) = row?;
                    if let Ok(id) = id.parse::<ServiceId>() {
                        let e = all.entry(id).or_default();
                        e.depth = depth.max(0) as u64;
                        e.in_flight = in_flight.max(0) as u64;
                        e.oldest_age_ms = oldest.map(|t| (now - t).max(0) as u64).unwrap_or(0);
                    }
                }
                let mut dlq = c.prepare_cached("SELECT service_id, count(*) FROM dlq GROUP BY service_id")?;
                let rows = dlq.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
                for row in rows {
                    let (id, n) = row?;
                    if let Ok(id) = id.parse::<ServiceId>() {
                        all.entry(id).or_default().dlq = n.max(0) as u64;
                    }
                }
                Ok(all)
            })
            .await
    }

    async fn dlq_list(&self, s: ServiceId, limit: usize) -> Result<Vec<DlqEntry>> {
        self.db
            .read(move |c| {
                let rows = c
                    .prepare_cached(
                        "SELECT id, body, attempts, failed_at FROM dlq WHERE service_id = ?1 \
                         ORDER BY failed_at, id LIMIT ?2",
                    )?
                    .query_map(params![s.to_string(), i64::try_from(limit).unwrap_or(i64::MAX)], |r| {
                        let id: String = r.get(0)?;
                        let body: Vec<u8> = r.get(1)?;
                        let attempts: i64 = r.get(2)?;
                        Ok(DlqEntry {
                            id: msg_id(&id)?,
                            body: Bytes::from(body),
                            attempts: u16::try_from(attempts).unwrap_or(u16::MAX),
                            failed_at_ms: r.get(3)?,
                        })
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await
    }

    async fn dlq_redrive(&self, s: ServiceId) -> Result<u64> {
        let due = self.due.clone();
        self.db
            .write(move |c| {
                let now = now_ms();
                let service = s.to_string();
                // attempt = 0 so the next lease reports attempt 1.
                let n = c.execute(
                    "INSERT OR REPLACE INTO messages (id, service_id, body, attempt, visible_at, enqueued_at, dedup_id, leased) \
                     SELECT id, service_id, body, 0, ?2, ?2, NULL, 0 FROM dlq WHERE service_id = ?1",
                    params![service, now],
                )?;
                c.execute("DELETE FROM dlq WHERE service_id = ?1", [&service])?;
                if n > 0 {
                    // Lowering early is safe (the hint is a lower bound); only raising waits for commits.
                    lower_due(&due, s, now);
                }
                Ok(n as u64)
            })
            .await
    }

    async fn dlq_purge(&self, s: ServiceId) -> Result<u64> {
        self.db
            .call(move |c| Ok(c.execute("DELETE FROM dlq WHERE service_id = ?1", [s.to_string()])? as u64))
            .await
    }

    /// The engine polls this every loop: services whose hint says nothing can be due are not
    /// looked up at all, and the rest cost one index lookup each (no scan of `messages`).
    async fn services_with_ready(&self) -> Result<Vec<ServiceId>> {
        let now = now_ms();
        let candidates: Vec<ServiceId> = self
            .due
            .lock()
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(s, _)| *s)
            .collect();
        if candidates.is_empty() {
            return Ok(Vec::new());
        }
        self.scans.fetch_add(1, Ordering::Relaxed);
        let due = self.due.clone();
        let inactive = self.inactive.clone();
        // On the writer thread: setting a hint exactly must not race with the commits that lower it.
        self.db
            .call(move |c| {
                let now = now_ms();
                let mut ready = Vec::new();
                let held = inactive.lock();
                for s in candidates {
                    if !held.contains(&s) && refresh_due(&due, c, s)?.is_some_and(|at| at <= now) {
                        ready.push(s);
                    }
                }
                ready.sort_by_key(|s| s.to_string());
                Ok(ready)
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::delayed::{DelayedStore, NewDelayed};
    use rt_types::InvocationId;

    async fn migration_fixture() -> (Arc<SqliteQueueStore>, ServiceId) {
        let q = SqliteQueueStore::open_in_memory(1).unwrap();
        let service = ServiceId::new();
        let mut message = NewMessage::new(Bytes::from_static(b"queued"));
        message.dedup_id = Some("dedup".into());
        q.enqueue(service, message).await.unwrap();
        let leased = QueueStore::lease(&*q, service, 1, Duration::from_secs(60))
            .await
            .unwrap();
        QueueStore::retry(&*q, leased[0].id, Duration::ZERO).await.unwrap();
        q.enqueue(service, NewMessage::new(Bytes::from_static(b"waiting")))
            .await
            .unwrap();
        q.put(
            service,
            NewDelayed {
                id: "later".into(),
                run_at_ms: now_ms() + 60_000,
                payload: Bytes::from_static(b"{\"job\":1}"),
            },
        )
        .await
        .unwrap();
        q.accept(
            NewInvocation {
                id: InvocationId::new(),
                service,
                method: "POST".into(),
                uri: "/job".into(),
                sealed_headers: vec![0, 255],
                sealed_body: vec![1, 128],
                body_bytes: 2,
                max_age: Duration::from_secs(600),
                max_attempts: 3,
                idempotency_key: Some("async-dedup".into()),
                request_hash: "hash".into(),
            },
            100,
        )
        .await
        .unwrap();
        (q, service)
    }

    #[tokio::test]
    async fn service_snapshot_round_trip_and_double_import() {
        let (source, service) = migration_fixture().await;
        let snapshot = source.export_service(service).await.unwrap();
        for table in SERVICE_TABLES {
            assert!(!snapshot[table].as_array().unwrap().is_empty(), "{table}");
        }
        let target = SqliteQueueStore::open_in_memory(1).unwrap();
        let other = ServiceId::new();
        let other_id = target
            .enqueue(other, NewMessage::new(Bytes::from_static(b"unrelated")))
            .await
            .unwrap();
        target.set_service_active(service, false);
        target.import_service(service, snapshot.clone()).await.unwrap();
        assert_eq!(target.export_service(service).await.unwrap(), snapshot);
        target.import_service(service, snapshot.clone()).await.unwrap();
        assert_eq!(target.export_service(service).await.unwrap(), snapshot);
        assert_eq!(
            QueueStore::lease(&*target, other, 1, Duration::from_secs(60))
                .await
                .unwrap()[0]
                .id,
            other_id
        );
        // A later complete snapshot must also remove work acknowledged on the source.
        let leased = QueueStore::lease(&*source, service, 1, Duration::from_secs(60))
            .await
            .unwrap();
        source.ack(&[leased[0].id]).await.unwrap();
        let final_snapshot = source.export_service(service).await.unwrap();
        target.import_service(service, final_snapshot.clone()).await.unwrap();
        assert_eq!(target.export_service(service).await.unwrap(), final_snapshot);
    }

    #[tokio::test]
    async fn service_hold_blocks_all_new_deliveries_and_allows_settlement() {
        let (q, service) = migration_fixture().await;
        let in_flight = QueueStore::lease(&*q, service, 1, Duration::from_secs(60))
            .await
            .unwrap();
        q.enqueue(service, NewMessage::new(Bytes::from_static(b"next")))
            .await
            .unwrap();
        q.put(
            service,
            NewDelayed {
                id: "due".into(),
                run_at_ms: 1,
                payload: Bytes::from_static(b"{}"),
            },
        )
        .await
        .unwrap();
        q.set_service_active(service, false);
        q.ack(&[in_flight[0].id]).await.unwrap();
        assert!(QueueStore::lease(&*q, service, 10, Duration::from_secs(60))
            .await
            .unwrap()
            .is_empty());
        assert!(q
            .lease_invocations(service, 10, Duration::from_secs(60))
            .await
            .unwrap()
            .is_empty());
        assert!(DelayedStore::lease(&*q, now_ms(), Duration::from_secs(60), 10)
            .await
            .unwrap()
            .is_empty());
        assert!(!q.services_with_ready().await.unwrap().contains(&service));
        assert!(!q.services_with_invocations().await.unwrap().contains(&service));
        q.set_service_active(service, true);
        assert_eq!(
            QueueStore::lease(&*q, service, 10, Duration::from_secs(60))
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            q.lease_invocations(service, 10, Duration::from_secs(60))
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            DelayedStore::lease(&*q, now_ms(), Duration::from_secs(60), 10)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn invalid_snapshot_rolls_back_all_tables() {
        let (q, service) = migration_fixture().await;
        let before = q.export_service(service).await.unwrap();
        let mut invalid = before.clone();
        invalid["invocations"][0]["body"] = serde_json::json!([256]);
        assert!(q.import_service(service, invalid).await.is_err());
        assert_eq!(q.export_service(service).await.unwrap(), before);
    }

    #[tokio::test]
    async fn held_schedules_do_not_starve_another_service() {
        let q = SqliteQueueStore::open_in_memory(1).unwrap();
        let held = ServiceId::new();
        let active = ServiceId::new();
        for (service, at) in [(held, 1), (active, 2)] {
            q.put(
                service,
                NewDelayed {
                    id: "due".into(),
                    run_at_ms: at,
                    payload: Bytes::from_static(b"{}"),
                },
            )
            .await
            .unwrap();
        }
        q.set_service_active(held, false);
        let jobs = DelayedStore::lease(&*q, 3, Duration::from_secs(60), 1).await.unwrap();
        assert_eq!(jobs[0].0, active);
    }

    #[tokio::test]
    async fn imported_delayed_jobs_preserve_exact_due_times() {
        let (source, service) = migration_fixture().await;
        let target = SqliteQueueStore::open_in_memory(1).unwrap();
        let due = source.list(service, None, 10).await.unwrap()[0].run_at_ms;
        target
            .import_service(service, source.export_service(service).await.unwrap())
            .await
            .unwrap();
        assert!(DelayedStore::lease(&*target, due - 1, Duration::from_secs(60), 10)
            .await
            .unwrap()
            .is_empty());
        let jobs = DelayedStore::lease(&*target, due, Duration::from_secs(60), 10)
            .await
            .unwrap();
        assert_eq!(jobs[0].1.run_at_ms, due);
    }

    #[test]
    fn the_readiness_lookup_is_answered_by_the_covering_index() {
        let mut c = Connection::open_in_memory().expect("open");
        migrate(&mut c, MIGRATIONS).expect("migrate");
        let plan: Vec<String> = c
            .prepare(&format!("EXPLAIN QUERY PLAN {EARLIEST_VISIBLE_SQL}"))
            .expect("prepare")
            .query_map(["svc"], |r| r.get::<_, String>(3))
            .expect("plan")
            .collect::<rusqlite::Result<_>>()
            .expect("rows");
        let plan = plan.join(" | ");
        assert!(plan.contains("COVERING INDEX messages_ready"), "plan: {plan}");
        assert!(!plan.contains("SCAN"), "no table or index scan: {plan}");
    }
}
