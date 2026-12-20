//! WSM-19: idle instances and pool slots. Idle (reusable or warm) instances hold pooling-allocator
//! slots, which running tasks need too:
//! - one process-wide budget (`IdleSlots`, shared by every Machine's executor) bounds them;
//!   when it is full, a new idle instance replaces the least recently used one of any Machine;
//! - a task whose instantiation finds the pool exhausted evicts idle instances (least recently
//!   used first, any Machine) and retries; any other instantiation failure evicts nothing.

use crate::common;

use std::time::Duration;

use common::{prepared, prepared_on, small_engine, Req, Rig};
use rt_exec_wasm::IdleSlots;
use rt_types::KillReason;

#[tokio::test]
async fn ac_wsm_19_the_idle_budget_is_shared_by_all_machines_and_evicts_lru() {
    let slots = IdleSlots::new(1);
    let mut a = Rig::new().idle_slots(slots.clone());
    let mut b = Rig::new().idle_slots(slots.clone());
    let counter = prepared("counter");

    assert_eq!(a.run(&counter, Req::get("/").reuse().service(1)).await.text(), "1");
    assert_eq!((slots.held(), a.exec.idle_instances()), (1, 1));
    // Machine B's idle instance replaces A's, which was idle longer.
    assert_eq!(b.run(&counter, Req::get("/").reuse().service(2)).await.text(), "1");
    assert_eq!(
        (slots.held(), a.exec.idle_instances(), b.exec.idle_instances()),
        (1, 0, 1)
    );
    assert_eq!(b.run(&counter, Req::get("/").reuse().service(2)).await.text(), "2");
    assert_eq!(
        a.run(&counter, Req::get("/").reuse().service(1)).await.text(),
        "1",
        "A's instance was evicted"
    );
}

#[tokio::test]
async fn ac_wsm_19_pool_exhaustion_evicts_another_machines_idle_instances_and_retries() {
    let (engine, _ticker) = small_engine(2);
    let counter = prepared_on(&engine, "counter");
    let slots = IdleSlots::new(2);
    let mut a = Rig::on_engine(engine.clone(), 512, Duration::from_millis(1)).idle_slots(slots.clone());
    let mut b = Rig::on_engine(engine.clone(), 512, Duration::from_millis(1)).idle_slots(slots.clone());

    // B's two idle instances fill the whole pool.
    assert_eq!(b.run(&counter, Req::get("/").reuse().service(1)).await.text(), "1");
    assert_eq!(b.run(&counter, Req::get("/").reuse().service(2)).await.text(), "1");
    assert_eq!(slots.held(), 2);

    // A has no idle instance of its own: it must take a slot from B, the least recently used.
    assert_eq!(a.run(&counter, Req::get("/").service(3)).await.text(), "1");
    assert_eq!(b.exec.idle_instances(), 1);
    assert_eq!(
        b.run(&counter, Req::get("/").reuse().service(2)).await.text(),
        "2",
        "the more recent one stays"
    );
    assert_eq!(
        b.run(&counter, Req::get("/").reuse().service(1)).await.text(),
        "1",
        "the older one was evicted"
    );
}

#[tokio::test]
async fn ac_wsm_19_other_instantiation_failures_evict_nothing() {
    let slots = IdleSlots::new(4);
    let mut a = Rig::new().idle_slots(slots.clone());
    let mut b = Rig::new().idle_slots(slots.clone());
    let counter = prepared("counter");
    b.run(&counter, Req::get("/").reuse().tenant(2)).await.text();
    assert_eq!(slots.held(), 1);
    // A task whose memory limit cannot even hold the initial memory fails to instantiate.
    let killed = a.run(&counter, Req::get("/").memory_mb(0)).await.killed();
    assert_eq!(killed, KillReason::Oom);
    assert_eq!(
        (slots.held(), b.exec.idle_instances()),
        (1, 1),
        "another tenant's idle instance was flushed"
    );
}

#[tokio::test]
async fn concurrent_invocations_queue_instead_of_exhausting_the_pool() {
    let (engine, _ticker) = small_engine(2);
    let guest = prepared_on(&engine, "clock");
    let mut other = Rig::on_engine(engine.clone(), 512, Duration::from_millis(10));
    let mut rig = Rig::on_engine(engine, 512, Duration::from_millis(10));
    for _ in 0..3 {
        let tasks: Vec<_> = (0..25)
            .map(|_| {
                (
                    guest.clone(),
                    Req::get("/?iters=0&fetch=example.test&path=/x").memory_mb(16),
                )
            })
            .collect();
        let (first, second) = futures_util::future::join(rig.run_all(tasks.clone()), other.run_all(tasks)).await;
        for (done, _) in first.into_iter().chain(second) {
            assert_eq!(done.reply().kv("fetch_status"), "200");
        }
        assert_eq!(
            rig.run(&guest, Req::get("/").memory_mb(0)).await.killed(),
            KillReason::Oom
        );
        assert_eq!(
            rig.run(
                &guest,
                Req::get("/?iters=0&fetch=example.test&path=/x")
                    .memory_mb(16)
                    .wall_ms(1)
            )
            .await
            .killed(),
            KillReason::WallTimeout
        );
    }
    // Every physical slot is available again, including after repeated pressure rounds.
    let component = wasmtime::component::Component::new(rig.exec.engine(), "(component)").unwrap();
    let linker = wasmtime::component::Linker::<()>::new(rig.exec.engine());
    let module = wasmtime::Module::new(rig.exec.engine(), "(module (memory 1))").unwrap();
    let mut stores = Vec::new();
    for _ in 0..2 {
        let mut store = wasmtime::Store::new(rig.exec.engine(), ());
        linker.instantiate(&mut store, &component).unwrap();
        wasmtime::Instance::new(&mut store, &module, &[]).unwrap();
        stores.push(store);
    }
    // Unmanaged users of the same Engine can still exhaust its physical allocator.
    // That capacity failure is retryable, never a guest fault.
    let done = rig.run(&guest, Req::get("/").memory_mb(16)).await;
    assert!(
        matches!(done.res, common::Res::Rejected(rt_types::RejectReason::Overloaded)),
        "{done:?}"
    );
    drop(stores);
    let mut overloaded = 0;
    let tasks = (0..50)
        .map(|_| {
            (
                guest.clone(),
                Req::get("/?iters=0&fetch=example.test&path=/x")
                    .memory_mb(16)
                    .wall_ms(1),
            )
        })
        .collect();
    for (done, _) in rig.run_all(tasks).await {
        match done.res {
            common::Res::Rejected(rt_types::RejectReason::Overloaded) => overloaded += 1,
            common::Res::Killed(KillReason::WallTimeout) => {}
            other => panic!("unexpected deadline outcome: {other:?}"),
        }
    }
    assert!(overloaded > 0, "queued requests must respect their deadline");
    assert_eq!(
        rig.run(&guest, Req::get("/?iters=0&fetch=example.test&path=/x").memory_mb(16))
            .await
            .reply()
            .kv("fetch_status"),
        "200"
    );
}

#[test]
fn ac_wsm_19_the_node_budget_is_half_the_pool() {
    let slot = rt_exec_wasm::SLOT_FOOTPRINT_BYTES;
    let sizing = rt_exec_wasm::PoolSizing::from_budget(32 * slot, 128 * 1024 * 1024, 0);
    assert_eq!(IdleSlots::for_pool(&sizing).cap(), 16);
    let tiny = rt_exec_wasm::PoolSizing::from_budget(3 * slot, 128 * 1024 * 1024, 0);
    assert_eq!(
        IdleSlots::for_pool(&tiny).cap(),
        1,
        "a 3-slot pool keeps two slots for running tasks"
    );
}
