//! Cluster arming of the schedule engine (phase T, multi-node contract).
//!
//! Only the leader's schedule engine fires. The engine is `arm(epoch)`ed when this node becomes
//! leader and `disarm()`ed when it stops; a fire is submitted only while armed and while the
//! epoch fence (`rt_store::EpochFence`) still accepts the armed epoch. Every fire claims its
//! fire id (`<schedule_id>@<scheduled_for_secs>`, sent as `x-rt-fire-id`) in the shared
//! [`FireLedger`] before it is submitted; a fire id already recorded is skipped (deduped).
//!
//! Runs on the testkit's `VirtualClock` + `SimRuntime`, the same rig as `schedules.rs`.

mod common;

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use common::{drive, dyn_clock, new_sim, RecordingScheduleFactory};
use parking_lot::Mutex;
use rt_sched::Clock;
use rt_store::{EpochFence, FenceError};
use rt_testkit::{ids, SimRuntime};
use rt_triggers::{fire_id, FireLedger, ScheduleEngine};
use rt_types::cluster::{Epoch, FIRE_ID_HEADER};
use rt_types::{Schedule, ScheduleId, ScheduleKind, UnixMs};
use serde_json::json;

/// In-memory stand-in for the shared fire ledger (one txn per fire: fire id + next due).
#[derive(Default)]
struct MemLedger {
    claimed: Mutex<Vec<(String, UnixMs)>>,
    seen: Mutex<HashSet<String>>,
}

impl MemLedger {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn ids(&self) -> Vec<String> {
        self.claimed.lock().iter().map(|(id, _)| id.clone()).collect()
    }
}

impl FireLedger for MemLedger {
    fn claim(&self, fire_id: &str, next_due_ms: UnixMs) -> bool {
        let fresh = self.seen.lock().insert(fire_id.to_string());
        if fresh {
            self.claimed.lock().push((fire_id.to_string(), next_due_ms));
        }
        fresh
    }
}

fn interval_schedule(every_seconds: u64) -> Schedule {
    Schedule {
        id: ScheduleId::new(),
        service_id: ids::service(1),
        kind: ScheduleKind::Interval { every_seconds },
        payload: json!({"tick": true}),
        enabled: true,
        next_due_ms: None,
    }
}

/// One node's engine, wired to the (shared or private) fence and fire ledger.
struct Node {
    engine: Arc<ScheduleEngine>,
    factory: Arc<RecordingScheduleFactory>,
}

fn node(sim: &SimRuntime, ledger: Arc<MemLedger>, fence: Arc<EpochFence>) -> Node {
    let factory = RecordingScheduleFactory::new(sim.clock().clone(), 1);
    let engine = Arc::new(
        ScheduleEngine::new(dyn_clock(sim), sim.scheduler().clone(), factory.clone())
            .with_fence(fence)
            .with_fire_ledger(ledger),
    );
    Node { engine, factory }
}

fn spawn_engine(engine: &Arc<ScheduleEngine>) -> tokio::task::JoinHandle<()> {
    let e = engine.clone();
    tokio::task::spawn_local(async move { e.run().await })
}

#[tokio::test(flavor = "current_thread")]
async fn service_placement_gate_skips_non_owner_and_resumes_on_primary() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let mut sim = new_sim();
            let factory = RecordingScheduleFactory::new(sim.clock().clone(), 1);
            let owner = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let gate = owner.clone();
            let engine = Arc::new(
                ScheduleEngine::new(dyn_clock(&sim), sim.scheduler().clone(), factory.clone()).with_service_gate(
                    Arc::new(move |service| {
                        service == ids::service(1) && gate.load(std::sync::atomic::Ordering::SeqCst)
                    }),
                ),
            );
            engine.upsert(interval_schedule(1)).unwrap();
            let run = spawn_engine(&engine);
            drive(&mut sim, Duration::from_secs(3), Duration::from_millis(50)).await;
            assert_eq!(factory.count(), 0);
            owner.store(true, std::sync::atomic::Ordering::SeqCst);
            drive(&mut sim, Duration::from_secs(3), Duration::from_millis(50)).await;
            assert!(factory.count() >= 2);
            owner.store(false, std::sync::atomic::Ordering::SeqCst);
            let count = factory.count();
            drive(&mut sim, Duration::from_secs(3), Duration::from_millis(50)).await;
            assert_eq!(factory.count(), count);
            run.abort();
        })
        .await;
}

#[test]
fn fire_id_is_schedule_id_at_scheduled_seconds_and_uses_the_fire_header() {
    let id = ScheduleId::new();
    assert_eq!(fire_id(id, 1_700_000_005_123), format!("{id}@1700000005"));
    assert_eq!(fire_id(id, 1_700_000_005_000), format!("{id}@1700000005"));
    assert_eq!(FIRE_ID_HEADER, "x-rt-fire-id");
}

#[tokio::test(flavor = "current_thread")]
async fn a_disarmed_engine_never_fires_and_arming_starts_it() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let mut sim = new_sim();
            let ledger = MemLedger::new();
            let n = node(&sim, ledger.clone(), Arc::new(EpochFence::new()));
            n.engine.upsert(interval_schedule(1)).expect("upsert");
            let run = spawn_engine(&n.engine);

            drive(&mut sim, Duration::from_secs(5), Duration::from_millis(50)).await;
            assert_eq!(n.factory.count(), 0, "disarmed by default: nothing fires");
            assert!(ledger.ids().is_empty(), "a disarmed engine claims no fire id");

            n.engine.arm(Epoch(1));
            drive(&mut sim, Duration::from_secs(5), Duration::from_millis(50)).await;
            run.abort();
            assert!(
                n.factory.count() >= 3,
                "armed: the 1 s schedule fires, got {}",
                n.factory.count()
            );
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn disarm_stops_fires_and_the_count_stays_frozen() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let mut sim = new_sim();
            let n = node(&sim, MemLedger::new(), Arc::new(EpochFence::new()));
            n.engine.upsert(interval_schedule(1)).expect("upsert");
            n.engine.arm(Epoch(1));
            let run = spawn_engine(&n.engine);

            drive(&mut sim, Duration::from_secs(3), Duration::from_millis(50)).await;
            n.engine.disarm();
            let frozen = n.factory.count();
            assert!(frozen >= 1, "fired while armed");

            drive(&mut sim, Duration::from_secs(10), Duration::from_millis(50)).await;
            run.abort();
            assert_eq!(n.factory.count(), frozen, "no fire after disarm()");
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn an_armed_engine_fires_each_due_slot_once_with_unique_fire_ids() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let mut sim = new_sim();
            let ledger = MemLedger::new();
            let n = node(&sim, ledger.clone(), Arc::new(EpochFence::new()));
            let s = interval_schedule(1);
            let sid = s.id;
            n.engine.upsert(s).expect("upsert");
            n.engine.arm(Epoch(1));
            let run = spawn_engine(&n.engine);

            drive(&mut sim, Duration::from_secs(6), Duration::from_millis(50)).await;
            run.abort();

            let times = n.factory.scheduled_times();
            assert!(times.len() >= 3, "fires: {}", times.len());
            let unique: HashSet<_> = times.iter().copied().collect();
            assert_eq!(unique.len(), times.len(), "a due slot never fires twice: {times:?}");

            let ids = ledger.ids();
            assert_eq!(ids.len(), times.len(), "every fire claims exactly one fire id");
            for t in &times {
                assert!(ids.contains(&fire_id(sid, *t)), "fire id recorded for slot {t}");
            }
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_fire_id_already_recorded_is_skipped_and_counted_as_deduped() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let mut sim = new_sim();
            let ledger = MemLedger::new();
            let n = node(&sim, ledger.clone(), Arc::new(EpochFence::new()));
            let mut s = interval_schedule(2);
            let sid = s.id;
            let t0 = sim.clock().unix_ms();
            let slot = t0 + 2_000;
            // Another node (or an earlier life of this one) already recorded this slot's fire.
            assert!(ledger.claim(&fire_id(sid, slot), slot + 2_000));

            s.next_due_ms = Some(slot);
            n.engine.upsert(s).expect("upsert");
            n.engine.arm(Epoch(1));
            let run = spawn_engine(&n.engine);

            drive(&mut sim, Duration::from_secs(7), Duration::from_millis(50)).await;
            run.abort();

            assert!(
                !n.factory.scheduled_times().contains(&slot),
                "the recorded slot must not be submitted again"
            );
            assert!(n.engine.stats().deduped >= 1, "the skipped duplicate is counted");
            assert!(n.factory.count() >= 1, "later slots still fire");
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_higher_observed_epoch_blocks_a_stale_armed_engine_without_disarm() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let mut sim = new_sim();
            let ledger = MemLedger::new();
            let fence = Arc::new(EpochFence::new());
            let n = node(&sim, ledger.clone(), fence.clone());
            n.engine.upsert(interval_schedule(1)).expect("upsert");
            n.engine.arm(Epoch(1));
            let run = spawn_engine(&n.engine);

            drive(&mut sim, Duration::from_secs(2), Duration::from_millis(50)).await;
            assert!(n.factory.count() >= 1, "fires at the armed epoch");

            // A newer leader has been observed: this engine is still armed but stale.
            fence.observe(Epoch(2));
            assert!(
                matches!(fence.check(Epoch(1)), Err(FenceError { .. })),
                "epoch 1 is fenced once epoch 2 is observed"
            );
            let frozen = n.factory.count();
            let claims = ledger.ids().len();

            drive(&mut sim, Duration::from_secs(10), Duration::from_millis(50)).await;
            run.abort();
            assert_eq!(n.factory.count(), frozen, "a fenced engine submits no fire");
            assert_eq!(ledger.ids().len(), claims, "a fenced engine claims no fire id");
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn rearm_after_failover_does_not_double_fire_a_recorded_slot() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let mut sim = new_sim();
            let ledger = MemLedger::new();
            let fence = Arc::new(EpochFence::new());

            // Old leader (epoch 1) fires on the grid, then loses leadership.
            let old = node(&sim, ledger.clone(), fence.clone());
            let s = interval_schedule(1);
            let sid = s.id;
            old.engine.upsert(s.clone()).expect("upsert");
            old.engine.arm(Epoch(1));
            let run_old = spawn_engine(&old.engine);
            drive(&mut sim, Duration::from_secs(3), Duration::from_millis(50)).await;
            old.engine.disarm();
            run_old.abort();
            assert!(
                !old.factory.scheduled_times().is_empty(),
                "the old leader fired before failover"
            );

            // New leader (epoch 2) re-arms from the persisted grid. The old leader already
            // recorded the fire id of the slot it had not yet submitted.
            fence.observe(Epoch(2));
            let next_slot = sim.clock().unix_ms() + 1_000;
            assert!(
                ledger.claim(&fire_id(sid, next_slot), next_slot + 1_000),
                "old leader recorded the slot"
            );

            let new = node(&sim, ledger.clone(), fence.clone());
            let mut s2 = s;
            s2.next_due_ms = Some(next_slot);
            new.engine.upsert(s2).expect("upsert");
            new.engine.arm(Epoch(2));
            let run_new = spawn_engine(&new.engine);
            drive(&mut sim, Duration::from_secs(4), Duration::from_millis(50)).await;
            run_new.abort();

            assert!(
                !new.factory.scheduled_times().contains(&next_slot),
                "the slot recorded by the old leader is not fired twice"
            );
            assert!(new.engine.stats().deduped >= 1);
            let all = ledger.ids();
            let unique: HashSet<_> = all.iter().collect();
            assert_eq!(unique.len(), all.len(), "no fire id recorded twice across failover");
        })
        .await;
}
