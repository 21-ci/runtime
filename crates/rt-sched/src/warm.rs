//! Warm-capacity targets: how many ready instances each service keeps per processor.
//!
//! The scheduler's autoscaler publishes, per service artifact ([`WarmKey`]: the service plus its
//! [`PreparedKey`]), how many ready instances each Processor of the artifact's kind should keep,
//! derived from recent demand. Targets are per service, never per artifact alone: identical code
//! of two services (or tenants) shares a `PreparedKey`, but warm instances are never shared.
//! Executors read the targets in [`crate::Executor::between_tasks`] / [`crate::Executor::on_idle`]
//! and converge on them: WASM pre-instantiates fresh instances (or keeps reusable idle ones),
//! Deno keeps reusable isolates when reuse is on. A key missing from the snapshot has target 0
//! (scale to zero), so executors drop what they keep for it once its idle TTL passes.
//!
//! Writers replace the whole snapshot (one `ArcSwap` store); readers never block.
//!
//! A `min_instances` floor below one per P is spread: every P keeps `base`, and `extra` of them
//! one more, so exactly `min_instances` are kept node-wide. [`WarmTarget::per_proc`] in the
//! snapshot is the rounded-up value; [`WarmTargets::per_proc`] called on a Machine thread returns
//! that Machine's share (which Machines keep the extra one rotates with the service).

use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use parking_lot::RwLock;
use rt_types::{PreparedKey, ServiceId, ServiceRef};

use crate::autoscale::{RetentionCalibration, RetentionModel};

/// How many tasks of a service wait in admission (implemented by the scheduler, read by
/// executors when a task's answer is done, see [`after_answer`]).
pub trait Backlog: Send + Sync {
    /// Tasks of `service` queued in admission right now (all versions).
    fn waiting(&self, service: ServiceId) -> u32;
}

/// What an executor does with a reusable instance once its task's answer is done.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AfterAnswer {
    /// No `min_run_time`: the executor's own keep rule, unchanged.
    Inherit,
    /// Park the instance; it expires `Duration` after the answer.
    For(Duration),
    /// `min_run_time = 0` with work of the service waiting: park for at most `cap`, and drop it
    /// at the first housekeeping that sees nothing waiting.
    Handoff { cap: Duration },
    /// `min_run_time = 0` and nothing waits: dispose now (unless the warm floor needs it).
    Dispose,
}

/// The keep decision at the answer, shared by both executors. The executors' own guards (kills,
/// guest errors, unclean finish, reuse caps, pressure, memory growth, stale version) run first
/// and win: this is only consulted for an instance that may be kept at all.
pub fn after_answer(min_run_time: Option<Duration>, waiting: u32, queue_timeout: Duration) -> AfterAnswer {
    match min_run_time {
        None => AfterAnswer::Inherit,
        Some(t) if !t.is_zero() => AfterAnswer::For(t),
        Some(_) if waiting > 0 => AfterAnswer::Handoff { cap: queue_timeout },
        Some(_) => AfterAnswer::Dispose,
    }
}

/// The registered backlog probe (a `Weak`, so executors never keep the scheduler alive).
#[derive(Default)]
struct BacklogSlot(RwLock<Option<Weak<dyn Backlog>>>);

impl std::fmt::Debug for BacklogSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BacklogSlot")
            .field("set", &self.0.read().is_some())
            .finish()
    }
}

/// One service's artifact: the unit warm capacity is kept for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct WarmKey {
    pub service: ServiceId,
    pub key: PreparedKey,
}

/// What the autoscaler wants kept ready for one service artifact.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WarmTarget {
    /// The service and version the artifact belongs to (executors use it to build instances
    /// off the request path).
    pub service: ServiceRef,
    /// Ready instances per Processor of the artifact's kind.
    pub per_proc: u32,
}

/// How a target below one per P is spread: every P keeps `base`, `extra` of the `procs` Ps one
/// more.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WarmSpread {
    pub base: u32,
    pub extra: u32,
    pub procs: u32,
}

impl WarmSpread {
    /// The share of the Machine with index `rank` (Machines of a kind are numbered contiguously,
    /// so `procs` consecutive ranks keep exactly `base * procs + extra`).
    pub fn share(&self, service: ServiceId, rank: u32) -> u32 {
        if self.procs == 0 {
            return self.base;
        }
        let salt = (u128::from(service.ulid()) % u128::from(self.procs)) as u64;
        let pos = (u64::from(rank) + salt) % u64::from(self.procs);
        self.base + u32::from(pos < u64::from(self.extra))
    }
}

thread_local! {
    static MACHINE_RANK: Cell<Option<u32>> = const { Cell::new(None) };
}

/// Mark the calling thread as the Machine with index `rank` (see [`WarmTargets::per_proc`]).
pub fn set_machine_rank(rank: Option<u32>) {
    MACHINE_RANK.with(|r| r.set(rank));
}

pub fn current_machine_rank() -> Option<u32> {
    MACHINE_RANK.with(Cell::get)
}

#[derive(Debug, Default)]
struct Generation {
    targets: Arc<HashMap<WarmKey, WarmTarget>>,
    spreads: HashMap<WarmKey, WarmSpread>,
    ranks: HashMap<rt_types::RuntimeKind, Vec<u32>>,
}

const READY_HINT_TTL: Duration = Duration::from_secs(2);

#[derive(Debug)]
struct ReadyHint {
    count: u32,
    at: Instant,
}

#[derive(Debug, Default)]
struct ReadyState {
    hints: HashMap<(WarmKey, u32), ReadyHint>,
    epochs: HashMap<u32, u64>,
}

const HISTORY_KEYS: usize = 4096;
const HISTORY_EVENTS: usize = 16;
const HISTORY_TTL: Duration = Duration::from_secs(300);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WarmLifecycle {
    TargetRaised,
    TargetLowered,
    Setup,
    Retain,
    Expire,
    Pressure,
    Invalidated,
}

#[derive(Clone, Copy, Debug)]
pub struct WarmHistory {
    pub event: WarmLifecycle,
    pub ago: Duration,
}

#[derive(Clone, Debug)]
pub struct WarmPerformance {
    pub key: WarmKey,
    pub ready: u32,
    pub target: u32,
    pub retention: Duration,
    pub calibration: RetentionCalibration,
    pub history: Vec<WarmHistory>,
}

#[derive(Debug)]
struct Learned {
    created: Instant,
    touched: Instant,
    setup_at: Option<Instant>,
    model: RetentionModel,
    events: VecDeque<(Instant, WarmLifecycle)>,
}

impl Learned {
    fn new(now: Instant) -> Self {
        Self {
            created: now,
            touched: now,
            setup_at: None,
            model: RetentionModel::default(),
            events: VecDeque::new(),
        }
    }

    fn event(&mut self, now: Instant, event: WarmLifecycle) {
        if self.events.len() == HISTORY_EVENTS {
            self.events.pop_front();
        }
        self.events.push_back((now, event));
        self.touched = now;
    }
}

/// The published targets. Targets and exact spreads always belong to one generation.
#[derive(Debug, Default)]
pub struct WarmTargets {
    generation: ArcSwap<Generation>,
    ready: RwLock<ReadyState>,
    learned: RwLock<HashMap<WarmKey, Learned>>,
    backlog: BacklogSlot,
}

impl WarmTargets {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Ready instances per Processor wanted for `key` (0 when it has no target). On a Machine
    /// thread a spread target ([`WarmSpread`]) gives this Machine's share; elsewhere the
    /// rounded-up per-P value.
    pub fn per_proc(&self, key: &WarmKey) -> u32 {
        let generation = self.generation.load();
        let Some(per_proc) = generation.targets.get(key).map(|t| t.per_proc) else {
            return 0;
        };
        match (generation.spreads.get(key), MACHINE_RANK.with(Cell::get)) {
            (Some(sp), Some(rank)) => {
                let local_rank = match generation.ranks.get(&key.key.kind) {
                    Some(ranks) => match ranks.iter().position(|r| *r == rank) {
                        Some(index) => index as u32,
                        None => return 0,
                    },
                    None => rank,
                };
                sp.share(key.service, local_rank)
            }
            _ => per_proc,
        }
    }

    /// Instances node-wide the targets keep for `key` with `procs` Ps of its kind.
    pub fn instances(&self, key: &WarmKey, procs: u32) -> u32 {
        let generation = self.generation.load();
        let Some(target) = generation.targets.get(key) else {
            return 0;
        };
        if let Some(sp) = generation.spreads.get(key) {
            return sp.base.saturating_mul(sp.procs).saturating_add(sp.extra);
        }
        target.per_proc.saturating_mul(procs)
    }

    /// Every current target (cheap: one `Arc` clone).
    pub fn snapshot(&self) -> Arc<HashMap<WarmKey, WarmTarget>> {
        self.generation.load().targets.clone()
    }

    /// Replace all targets at once (the autoscaler's tick).
    pub fn publish(&self, targets: HashMap<WarmKey, WarmTarget>) {
        self.publish_spread(targets, HashMap::new());
    }

    /// Replace all targets and their spreads at once (a key without a spread is uniform).
    pub fn publish_spread(&self, targets: HashMap<WarmKey, WarmTarget>, spread: HashMap<WarmKey, WarmSpread>) {
        self.publish_eligible(targets, spread, HashMap::new());
    }

    /// Publish exact shares and the eligible Machine ranks as one immutable generation.
    pub fn publish_eligible(
        &self,
        targets: HashMap<WarmKey, WarmTarget>,
        spreads: HashMap<WarmKey, WarmSpread>,
        ranks: HashMap<rt_types::RuntimeKind, Vec<u32>>,
    ) {
        let old = self.generation.load();
        for (key, target) in &targets {
            let total = |target: &WarmTarget, spread: Option<&WarmSpread>| {
                spread.map_or(target.per_proc, |spread| {
                    spread.base.saturating_mul(spread.procs).saturating_add(spread.extra)
                })
            };
            let previous = old
                .targets
                .get(key)
                .map_or(0, |target| total(target, old.spreads.get(key)));
            let next = total(target, spreads.get(key));
            if next != previous {
                self.observe_lifecycle(
                    *key,
                    if next > previous {
                        WarmLifecycle::TargetRaised
                    } else {
                        WarmLifecycle::TargetLowered
                    },
                );
            }
        }
        for key in old.targets.keys().filter(|key| !targets.contains_key(key)) {
            self.observe_lifecycle(*key, WarmLifecycle::TargetLowered);
        }
        self.generation.store(Arc::new(Generation {
            targets: Arc::new(targets),
            spreads,
            ranks,
        }));
    }

    fn learn(&self, key: WarmKey, f: impl FnOnce(&mut Learned, Instant)) {
        let now = Instant::now();
        let mut learned = self.learned.write();
        if !learned.contains_key(&key) && learned.len() >= HISTORY_KEYS {
            learned.retain(|_, entry| now.saturating_duration_since(entry.touched) < HISTORY_TTL);
            if learned.len() >= HISTORY_KEYS {
                if let Some(oldest) = learned
                    .iter()
                    .min_by_key(|(_, entry)| entry.touched)
                    .map(|(key, _)| *key)
                {
                    learned.remove(&oldest);
                }
            }
        }
        f(learned.entry(key).or_insert_with(|| Learned::new(now)), now);
    }

    pub fn observe_arrival(&self, key: WarmKey) {
        self.learn(key, |entry, now| {
            entry
                .model
                .observe(now.saturating_duration_since(entry.created), Duration::ZERO);
            entry.touched = now;
        });
    }

    pub fn observe_setup(&self, key: WarmKey, cost: Duration) {
        self.learn(key, |entry, now| {
            entry.model.observe_setup(cost);
            entry.setup_at = Some(now);
            entry.event(now, WarmLifecycle::Setup);
        });
    }

    pub fn setup_cost(&self, key: WarmKey) -> Option<Duration> {
        let now = Instant::now();
        self.learned.read().get(&key).and_then(|entry| {
            entry
                .setup_at
                .filter(|at| now.saturating_duration_since(*at) < HISTORY_TTL)
                .map(|_| entry.model.snapshot().setup_cost)
        })
    }

    pub fn retention(&self, key: WarmKey, explicit: Option<Duration>, cap: Duration) -> Duration {
        if let Some(explicit) = explicit {
            return explicit.min(cap);
        }
        let now = Instant::now();
        self.learned.read().get(&key).map_or(cap, |entry| {
            if entry.model.snapshot().samples < 3 {
                cap
            } else {
                entry
                    .model
                    .retention(now.saturating_duration_since(entry.created), None, cap)
            }
        })
    }

    pub fn observe_lifecycle(&self, key: WarmKey, event: WarmLifecycle) {
        self.learn(key, |entry, now| entry.event(now, event));
    }

    pub fn performance_snapshot(&self) -> Vec<WarmPerformance> {
        let now = Instant::now();
        let generation = self.generation.load();
        self.learned
            .read()
            .iter()
            .filter(|(_, entry)| now.saturating_duration_since(entry.touched) < HISTORY_TTL)
            .map(|(key, entry)| WarmPerformance {
                key: *key,
                ready: self.ready_count(*key),
                target: generation.spreads.get(key).map_or_else(
                    || generation.targets.get(key).map_or(0, |target| target.per_proc),
                    |spread| spread.base.saturating_mul(spread.procs).saturating_add(spread.extra),
                ),
                retention: entry.model.retention(
                    now.saturating_duration_since(entry.created),
                    None,
                    Duration::from_secs(60),
                ),
                calibration: entry.model.snapshot(),
                history: entry
                    .events
                    .iter()
                    .map(|(at, event)| WarmHistory {
                        event: *event,
                        ago: now.saturating_duration_since(*at),
                    })
                    .collect(),
            })
            .collect()
    }

    /// Replace this Machine's ready count. Observations expire if housekeeping stops.
    pub fn observe_ready(&self, key: WarmKey, count: u32) {
        let Some(rank) = current_machine_rank() else { return };
        self.observe_ready_at(key, count, rank);
    }

    /// Publish for the captured owner rank, including eviction from another thread.
    pub fn observe_ready_at(&self, key: WarmKey, count: u32, rank: u32) {
        self.observe_ready_epoch(key, count, rank, self.ready_epoch(rank));
    }

    /// Capture once when acquiring a Machine association, not on every housekeeping refresh.
    pub fn ready_epoch(&self, rank: u32) -> u64 {
        self.ready.read().epochs.get(&rank).copied().unwrap_or(0)
    }

    /// Refresh or remove readiness only while the captured owner association remains current.
    pub fn observe_ready_epoch(&self, key: WarmKey, count: u32, rank: u32, epoch: u64) {
        let now = Instant::now();
        let mut state = self.ready.write();
        if state.epochs.get(&rank).copied().unwrap_or(0) != epoch {
            return;
        }
        let ready = &mut state.hints;
        if ready.len() >= HISTORY_KEYS {
            ready.retain(|_, hint| now.saturating_duration_since(hint.at) < READY_HINT_TTL);
        }
        if count == 0 {
            ready.remove(&(key, rank));
        } else if ready.len() < HISTORY_KEYS || ready.contains_key(&(key, rank)) {
            ready.insert((key, rank), ReadyHint { count, at: now });
        }
    }

    /// Prefer the fullest fresh Machine; rank breaks ties deterministically.
    pub fn ready_rank(&self, key: WarmKey) -> Option<u32> {
        let now = Instant::now();
        self.ready
            .read()
            .hints
            .iter()
            .filter(|((k, _), h)| *k == key && now.saturating_duration_since(h.at) < READY_HINT_TTL)
            .max_by_key(|((_, rank), h)| (h.count, std::cmp::Reverse(*rank)))
            .map(|((_, rank), _)| *rank)
    }

    pub fn ready_count(&self, key: WarmKey) -> u32 {
        let now = Instant::now();
        self.ready
            .read()
            .hints
            .iter()
            .filter(|((k, _), h)| *k == key && now.saturating_duration_since(h.at) < READY_HINT_TTL)
            .fold(0u32, |n, (_, h)| n.saturating_add(h.count))
    }

    /// Invalidate even fresh observations before a Machine changes runtime kind.
    pub fn clear_ready_rank(&self, rank: u32) {
        let mut state = self.ready.write();
        let epoch = state.epochs.entry(rank).or_insert(0);
        *epoch = epoch.checked_add(1).expect("Machine association epoch exhausted");
        state.hints.retain(|(_, r), _| *r != rank);
    }

    /// Register the scheduler's backlog probe (replaces any earlier one).
    pub fn set_backlog(&self, backlog: Weak<dyn Backlog>) {
        *self.backlog.0.write() = Some(backlog);
    }

    /// Tasks of `service` waiting in admission; 0 without a registered (live) probe.
    pub fn waiting(&self, service: ServiceId) -> u32 {
        let probe = self.backlog.0.read().as_ref().and_then(Weak::upgrade);
        probe.map_or(0, |b| b.waiting(service))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rt_types::{Digest, RuntimeKind, TenantId, VersionNo};
    use std::sync::atomic::{AtomicU32, Ordering};

    const Q: Duration = Duration::from_secs(5);

    #[test]
    fn inherited_retention_and_setup_history_preserve_explicit_policy() {
        let key = WarmKey {
            service: ServiceId::from_u128(90),
            key: PreparedKey {
                kind: RuntimeKind::Wasm,
                digest: Digest::of(b"history"),
                engine_fp: 1,
            },
        };
        let warm = WarmTargets::new();
        let cap = Duration::from_secs(30);
        assert_eq!(
            warm.retention(key, None, cap),
            cap,
            "sparse history keeps the configured default"
        );
        warm.observe_arrival(key);
        warm.observe_setup(key, Duration::from_millis(40));
        assert_eq!(warm.setup_cost(key), Some(Duration::from_millis(40)));
        assert_eq!(warm.retention(key, Some(Duration::ZERO), cap), Duration::ZERO);
        assert_eq!(
            warm.retention(key, Some(Duration::from_secs(8)), cap),
            Duration::from_secs(8)
        );
        for _ in 0..(HISTORY_EVENTS + 3) {
            warm.observe_lifecycle(key, WarmLifecycle::Retain);
        }
        let snapshot = warm.performance_snapshot();
        assert_eq!(snapshot[0].history.len(), HISTORY_EVENTS);
        assert_eq!(snapshot[0].calibration.samples, 1);
        warm.learned.write().get_mut(&key).unwrap().setup_at = Some(Instant::now() - HISTORY_TTL);
        assert_eq!(
            warm.setup_cost(key),
            None,
            "routing cannot use stale setup measurements"
        );
    }

    #[test]
    fn ready_hints_replace_counts_expire_and_clear_on_rekind() {
        let key = WarmKey {
            service: ServiceId::from_u128(91),
            key: PreparedKey {
                kind: RuntimeKind::Wasm,
                digest: Digest::of(b"ready"),
                engine_fp: 1,
            },
        };
        let warm = WarmTargets::new();
        set_machine_rank(Some(3));
        warm.observe_ready(key, 2);
        set_machine_rank(Some(7));
        warm.observe_ready(key, 1);
        assert_eq!(warm.ready_count(key), 3);
        assert_eq!(warm.ready_rank(key), Some(3));
        set_machine_rank(Some(3));
        warm.observe_ready(key, 0);
        assert_eq!(warm.ready_count(key), 1);
        assert_eq!(warm.ready_rank(key), Some(7));
        warm.clear_ready_rank(7);
        assert_eq!(warm.ready_rank(key), None);
        warm.observe_ready(key, 4);
        warm.ready.write().hints.get_mut(&(key, 3)).unwrap().at -= READY_HINT_TTL;
        assert_eq!(warm.ready_count(key), 0);
        assert_eq!(warm.ready_rank(key), None);
        set_machine_rank(None);
        warm.observe_ready(key, 8);
        assert_eq!(warm.ready_count(key), 0);
    }

    #[test]
    fn an_old_owner_cannot_republish_or_erase_readiness_after_rekind() {
        let key = WarmKey {
            service: ServiceId::from_u128(93),
            key: PreparedKey {
                kind: RuntimeKind::Wasm,
                digest: Digest::of(b"epoch"),
                engine_fp: 1,
            },
        };
        let warm = WarmTargets::new();
        let old = warm.ready_epoch(4);
        warm.observe_ready_epoch(key, 3, 4, old);
        assert_eq!(warm.ready_count(key), 3);
        warm.clear_ready_rank(4);
        warm.clear_ready_rank(4); // away and back, even without any intervening observation
        let current = warm.ready_epoch(4);
        assert_ne!(old, current);
        warm.observe_ready_epoch(key, 8, 4, old);
        assert_eq!(warm.ready_count(key), 0, "old housekeeping cannot revive stale copies");
        warm.observe_ready_epoch(key, 2, 4, current);
        warm.observe_ready_epoch(key, 0, 4, old);
        assert_eq!(warm.ready_count(key), 2, "old owner drop cannot erase the new pool");
    }

    #[test]
    fn exact_shares_use_eligible_machine_indices_not_global_rank_residues() {
        let key = WarmKey {
            service: ServiceId::from_u128(92),
            key: PreparedKey {
                kind: RuntimeKind::Wasm,
                digest: Digest::of(b"ranks"),
                engine_fp: 1,
            },
        };
        let service = ServiceRef {
            tenant: TenantId::from_u128(1),
            service: key.service,
            version: VersionNo(1),
            digest: key.key.digest,
        };
        let warm = WarmTargets::new();
        warm.publish_eligible(
            HashMap::from([(key, WarmTarget { service, per_proc: 1 })]),
            HashMap::from([(
                key,
                WarmSpread {
                    base: 0,
                    extra: 2,
                    procs: 3,
                },
            )]),
            HashMap::from([(RuntimeKind::Wasm, vec![2, 5, 8])]),
        );
        let total: u32 = [2, 5, 8]
            .into_iter()
            .map(|rank| {
                set_machine_rank(Some(rank));
                warm.per_proc(&key)
            })
            .sum();
        assert_eq!(total, 2, "global ranks with identical modulo still get distinct shares");
        set_machine_rank(Some(3));
        assert_eq!(warm.per_proc(&key), 0, "ineligible Machine cannot refill");
        set_machine_rank(None);
    }

    #[test]
    fn orphan_spreads_cannot_resurrect_removed_targets() {
        let key = WarmKey {
            service: ServiceId::from_u128(92),
            key: PreparedKey {
                kind: RuntimeKind::Wasm,
                digest: Digest::of(b"removed"),
                engine_fp: 1,
            },
        };
        let warm = WarmTargets::new();
        warm.publish_spread(
            HashMap::new(),
            HashMap::from([(
                key,
                WarmSpread {
                    base: 2,
                    extra: 1,
                    procs: 4,
                },
            )]),
        );
        assert_eq!(warm.instances(&key, 4), 0);
    }

    /// No `min_run_time`: the executor's own rule, whatever waits.
    #[test]
    fn after_answer_unset_inherits() {
        assert_eq!(after_answer(None, 0, Q), AfterAnswer::Inherit);
        assert_eq!(after_answer(None, 9, Q), AfterAnswer::Inherit);
    }

    /// A positive `min_run_time` keeps the instance exactly that long, whatever waits.
    #[test]
    fn after_answer_positive_keeps_for_that_long() {
        let t = Duration::from_millis(250);
        assert_eq!(after_answer(Some(t), 0, Q), AfterAnswer::For(t));
        assert_eq!(after_answer(Some(t), 3, Q), AfterAnswer::For(t));
    }

    /// `min_run_time = 0` hands the instance to waiting work (capped at the queue timeout) and
    /// disposes it when nothing waits.
    #[test]
    fn after_answer_zero_hands_off_only_while_work_waits() {
        assert_eq!(
            after_answer(Some(Duration::ZERO), 1, Q),
            AfterAnswer::Handoff { cap: Q }
        );
        assert_eq!(after_answer(Some(Duration::ZERO), 0, Q), AfterAnswer::Dispose);
    }

    struct Fixed(AtomicU32, ServiceId);

    impl Backlog for Fixed {
        fn waiting(&self, s: ServiceId) -> u32 {
            if s == self.1 {
                self.0.load(Ordering::Relaxed)
            } else {
                0
            }
        }
    }

    /// Without a registered probe, or once the scheduler behind it is gone, nothing waits.
    #[test]
    fn waiting_is_zero_without_a_backlog_or_after_it_is_dropped() {
        let svc = ServiceId::from_u128(5);
        let warm = WarmTargets::new();
        assert_eq!(warm.waiting(svc), 0);
        let probe = Arc::new(Fixed(AtomicU32::new(4), svc));
        let as_dyn: Arc<dyn Backlog> = probe.clone();
        warm.set_backlog(Arc::downgrade(&as_dyn));
        assert_eq!(warm.waiting(svc), 4);
        assert_eq!(warm.waiting(ServiceId::from_u128(6)), 0);
        probe.0.store(1, Ordering::Relaxed);
        assert_eq!(warm.waiting(svc), 1);
        assert!(format!("{warm:?}").contains("set: true"));
        drop(as_dyn);
        drop(probe);
        assert_eq!(warm.waiting(svc), 0, "a dropped scheduler leaves no backlog");
    }

    #[test]
    fn a_published_snapshot_replaces_the_previous_one() {
        let prepared = PreparedKey {
            kind: RuntimeKind::Wasm,
            digest: Digest::of(b"a"),
            engine_fp: 1,
        };
        let service = ServiceRef {
            tenant: TenantId::from_u128(1),
            service: ServiceId::from_u128(2),
            version: VersionNo(1),
            digest: prepared.digest,
        };
        let key = WarmKey {
            service: service.service,
            key: prepared,
        };
        let warm = WarmTargets::new();
        assert_eq!(warm.per_proc(&key), 0, "no target = scale to zero");
        warm.publish(HashMap::from([(key, WarmTarget { service, per_proc: 3 })]));
        assert_eq!(warm.per_proc(&key), 3);
        warm.publish(HashMap::new());
        assert_eq!(warm.per_proc(&key), 0);
    }

    #[test]
    fn a_spread_target_keeps_exactly_its_instances_over_consecutive_machines() {
        let prepared = PreparedKey {
            kind: RuntimeKind::Wasm,
            digest: Digest::of(b"a"),
            engine_fp: 1,
        };
        let service = ServiceRef {
            tenant: TenantId::from_u128(1),
            service: ServiceId::from_u128(7),
            version: VersionNo(1),
            digest: prepared.digest,
        };
        let key = WarmKey {
            service: service.service,
            key: prepared,
        };
        let warm = WarmTargets::new();
        let sp = WarmSpread {
            base: 0,
            extra: 1,
            procs: 32,
        };
        warm.publish_spread(
            HashMap::from([(key, WarmTarget { service, per_proc: 1 })]),
            HashMap::from([(key, sp)]),
        );
        assert_eq!(warm.per_proc(&key), 1, "off a Machine thread: rounded up");
        assert_eq!(warm.instances(&key, 32), 1);
        let kept: u32 = (4..36)
            .map(|rank| {
                set_machine_rank(Some(rank));
                warm.per_proc(&key)
            })
            .sum();
        set_machine_rank(None);
        assert_eq!(kept, 1, "min 1 on 32 Ps: one Machine keeps it");
        let sp = WarmSpread {
            base: 1,
            extra: 3,
            procs: 4,
        };
        assert_eq!((0..4).map(|r| sp.share(service.service, r)).sum::<u32>(), 7);
    }
}
