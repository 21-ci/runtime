//! Per-invocation telemetry cost micro-benchmark (`cargo test --release -p rt-obs --test perf_hot_path -- --nocapture`).
//! Asserts only generous ceilings; the printed ns/op is the measurement.

use std::time::{Duration, Instant};

use rt_obs::{FileLogStore, LogKind, LogLevel, LogRecord, LogSink, LogStoreConfig, Metrics, MetricsOptions};
use rt_types::{Outcome, ServiceId, TaskKind, TaskTimings, VersionNo};

const N: u32 = 200_000;

#[test]
fn task_finished_cost() {
    let m = Metrics::new(MetricsOptions::default()).unwrap();
    let t = TaskTimings {
        queue: Duration::from_micros(50),
        exec: Duration::from_millis(3),
        ..Default::default()
    };
    let svc = ServiceId::new();
    let start = Instant::now();
    for _ in 0..N {
        m.task_finished(TaskKind::WASM, "http", svc, &Outcome::GuestError, &t);
    }
    let ns = start.elapsed().as_nanos() / u128::from(N);
    println!("task_finished: {ns} ns/op");
    assert!(ns < 20_000);
}

#[test]
fn log_append_cost() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = LogStoreConfig::defaults(dir.path());
    cfg.rate_per_sec = 100_000_000;
    cfg.burst = 100_000_000;
    let store = FileLogStore::open(cfg).unwrap();
    let svc = ServiceId::new();
    let start = Instant::now();
    for i in 0..N {
        let mut r = LogRecord::new(
            svc,
            VersionNo(1),
            LogLevel::Info,
            LogKind::Runtime,
            format!("request {i} handled ok"),
        );
        r.trigger = "http".into();
        store.append(r);
    }
    let ns = start.elapsed().as_nanos() / u128::from(N);
    println!("log append: {ns} ns/op");
    assert!(ns < 50_000);
}
