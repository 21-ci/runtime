//! Operator policy per guest engine: a disabled engine refuses new work and sheds what has not
//! started, a fractional core limit throttles polls, in-flight work always finishes, and other
//! engines are untouched.

mod common;

use common::*;
use rt_sched::{EnginePolicy, TaskState};
use rt_testkit::{cpu, script};
use rt_types::{RejectReason, RuntimeKind};

const OFF: EnginePolicy = EnginePolicy {
    enabled: false,
    cpu_cores: None,
};

#[test]
fn a_disabled_engine_rejects_new_work_and_leaves_other_engines_alone() {
    let mut sim = sim(1, 1);
    sim.scheduler().set_engine_policy(RuntimeKind::Deno, OFF);
    assert_eq!(
        rejection(sim.submit(d(1).finish(), script![cpu(1)])),
        RejectReason::EngineDisabled
    );
    let mut wasm = admitted(sim.submit(w(2).finish(), script![cpu(1)]));
    sim.run_until_idle();
    assert_ok(sim.outcome(&mut wasm));
    sim.scheduler()
        .set_engine_policy(RuntimeKind::Deno, EnginePolicy::default());
    let mut again = admitted(sim.submit(d(1).finish(), script![cpu(1)]));
    sim.run_until_idle();
    assert_ok(sim.outcome(&mut again));
}

#[test]
fn zero_cores_means_disabled() {
    let mut sim = sim(1, 1);
    sim.scheduler().set_engine_policy(
        RuntimeKind::Wasm,
        EnginePolicy {
            enabled: true,
            cpu_cores: Some(0.0),
        },
    );
    assert_eq!(
        rejection(sim.submit(w(1).finish(), script![cpu(1)])),
        RejectReason::EngineDisabled
    );
}

#[test]
fn disabling_lets_started_tasks_finish_and_sheds_queued_ones() {
    let mut sim = sim(1, 1);
    let mut running = admitted(sim.submit(d(1).finish(), script![cpu(40)]));
    let mut queued = [
        admitted(sim.submit(d(2).finish(), script![cpu(40)])),
        admitted(sim.submit(d(3).finish(), script![cpu(40)])),
    ];
    sim.run_for(ms(5));
    assert_eq!(sim.scheduler().engine_inflight(RuntimeKind::Deno), 1);
    assert_eq!(sim.scheduler().engine_inflight(RuntimeKind::Wasm), 0);
    assert_ne!(running.state(), TaskState::Runnable);

    sim.scheduler().set_engine_policy(RuntimeKind::Deno, OFF);
    sim.run_until_idle();
    assert_ok(sim.outcome(&mut running));
    for q in &mut queued {
        assert_rejected(sim.outcome(q), RejectReason::EngineDisabled);
    }
    assert_eq!(sim.scheduler().engine_inflight(RuntimeKind::Deno), 0, "drained");
}

#[test]
fn a_core_limit_spaces_out_starts_without_killing_or_blocking_other_engines() {
    let mut sim = sim(1, 1);
    sim.scheduler().set_engine_policy(
        RuntimeKind::Deno,
        EnginePolicy {
            enabled: true,
            cpu_cores: Some(0.1),
        },
    );
    // Each task burns 50 ms of CPU against a 100 ms/s limit.
    let mut deno: Vec<_> = (1..=3)
        .map(|i| admitted(sim.submit(d(i).finish(), script![cpu(50)])))
        .collect();
    let mut wasm = admitted(sim.submit(w(9).finish(), script![cpu(10)]));

    sim.run_for(ms(200));
    assert_ok(sim.outcome(&mut wasm));
    assert_ok(sim.outcome(&mut deno[0]));
    assert!(sim.outcome(&mut deno[1]).is_none(), "second start waits for the bucket");
    assert_eq!(deno[1].state(), TaskState::Runnable);

    sim.run_for(secs(6));
    for t in &mut deno {
        assert_ok(sim.outcome(t));
    }
    assert!(
        deno[2].timings().queue >= ms(700),
        "third start waited about a second of credit, waited {:?}",
        deno[2].timings().queue
    );
}

#[test]
fn removing_the_limit_releases_held_starts() {
    let mut sim = sim(1, 1);
    sim.scheduler().set_engine_policy(
        RuntimeKind::Deno,
        EnginePolicy {
            enabled: true,
            cpu_cores: Some(0.05),
        },
    );
    let mut a = admitted(sim.submit(d(1).finish(), script![cpu(50)]));
    let mut b = admitted(sim.submit(d(2).finish(), script![cpu(5)]));
    sim.run_for(ms(200));
    assert_ok(sim.outcome(&mut a));
    assert!(sim.outcome(&mut b).is_none());
    sim.scheduler()
        .set_engine_policy(RuntimeKind::Deno, EnginePolicy::default());
    sim.run_for(ms(200));
    assert_ok(sim.outcome(&mut b));
}

#[test]
fn repeatedly_resumed_tasks_share_the_engine_budget_and_disabled_work_drains() {
    for deno in [true, false] {
        let mut sim = sim(1, 1);
        let kind = if deno { RuntimeKind::Deno } else { RuntimeKind::Wasm };
        sim.scheduler().set_engine_policy(
            kind,
            EnginePolicy {
                enabled: true,
                cpu_cores: Some(0.1),
            },
        );
        let spec = if deno { d(20) } else { w(20) };
        let mut task = admitted(sim.submit(
            spec.finish(),
            script![
                cpu(20),
                rt_testkit::yield_now(),
                cpu(20),
                rt_testkit::yield_now(),
                cpu(20),
                rt_testkit::yield_now(),
                cpu(20)
            ],
        ));
        sim.run_for(ms(100));
        assert!(sim.outcome(&mut task).is_none(), "resumes must repay CPU debt");
        assert!(task.timings().cpu <= ms(20), "only the first poll fits the budget");
        sim.scheduler().set_engine_policy(kind, OFF);
        sim.run_for(ms(200));
        assert_ok(sim.outcome(&mut task));
        assert_eq!(sim.scheduler().engine_inflight(kind), 0);
    }
}

#[test]
fn a_task_waiting_for_engine_credit_can_be_cancelled() {
    let mut sim = sim(1, 1);
    sim.scheduler().set_engine_policy(
        RuntimeKind::Deno,
        EnginePolicy {
            enabled: true,
            cpu_cores: Some(0.01),
        },
    );
    let mut task = admitted(sim.submit(d(40).finish(), script![cpu(20), rt_testkit::yield_now(), cpu(20)]));
    sim.run_for(ms(100));
    assert!(sim.outcome(&mut task).is_none());
    task.abort(rt_types::KillReason::Shutdown);
    sim.run_for(ms(20));
    assert_killed(sim.outcome(&mut task), rt_types::KillReason::Shutdown);
    assert_eq!(sim.scheduler().engine_inflight(RuntimeKind::Deno), 0);
}

#[test]
fn real_resumes_wait_for_credit_and_cancellation_does_not_wait_for_credit() {
    let _serial = serial();
    let real = build_real(real_cfg(1, 0));
    real.sched.set_engine_policy(
        RuntimeKind::Deno,
        EnginePolicy {
            enabled: true,
            cpu_cores: Some(0.01),
        },
    );
    real.book.set_for_service(
        rt_testkit::ids::service(50),
        script![cpu(20), rt_testkit::yield_now(), cpu(20)],
    );
    let mut task = admitted(real.sched.submit(d(50).finish()));
    assert!(wait_until(ms(500), || task.timings().cpu >= ms(20)));
    let out = block_on(async { tokio::time::timeout(ms(100), &mut task).await });
    assert!(out.is_err(), "Tokio must not bypass engine credit on resume");
    task.abort(rt_types::KillReason::Shutdown);
    let out = block_on(async { tokio::time::timeout(ms(500), &mut task).await })
        .expect("cancellation must bypass the quota wait");
    assert_killed(Some(&out), rt_types::KillReason::Shutdown);
    real.shutdown();
}

#[test]
fn throttled_engine_preserves_queue_deadlines() {
    let mut sim = sim(1, 1);
    sim.scheduler().set_engine_policy(
        RuntimeKind::Deno,
        EnginePolicy {
            enabled: true,
            cpu_cores: Some(0.1),
        },
    );
    let mut running = admitted(sim.submit(d(30).finish(), script![cpu(50), rt_testkit::yield_now(), cpu(50)]));
    sim.run_for(ms(60));
    let mut queued = admitted(sim.submit(d(31).queue_timeout_ms(50).finish(), script![cpu(1)]));
    sim.run_for(ms(100));
    assert!(sim.outcome(&mut running).is_none());
    assert_rejected(sim.outcome(&mut queued), RejectReason::QueueTimeout);
}

fn secs(n: u64) -> std::time::Duration {
    std::time::Duration::from_secs(n)
}
