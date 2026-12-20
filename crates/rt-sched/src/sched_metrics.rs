//! Collectors rt-sched registers on the node registry (`rt_obs::Metrics::registry`), listed in
//! Admission and autoscaling (docs/deploy.md). Per-service series exist only for services that own a
//! per-service label (`metrics.per_service`, top-N by traffic), so their cardinality is bounded by
//! `metrics.per_service_top_n`; everything else is node-level with fixed labels.

use prometheus::{
    CounterVec, GaugeVec, Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, IntGaugeVec,
    Opts, Registry,
};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;
use rt_obs::Metrics;
use rt_types::{ServiceId, TaskKind};

use crate::admission::ServiceReport;

/// Admission waits from 1 ms to 30 s.
const WAIT_BUCKETS: &[f64] = &[
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
];

/// Ticks between two label lookups of a service.
pub(crate) const LABEL_REFRESH: u64 = 10;

#[derive(Default)]
struct LabelCache {
    tick: u64,
    /// `None`: the service has no label of its own (`_other`).
    labels: HashMap<ServiceId, Option<String>>,
    /// Labels with series right now.
    exported: HashSet<String>,
}

pub(crate) struct SchedMetrics {
    admission_running: IntGauge,
    admission_queued: IntGauge,
    admission_queued_bytes: IntGauge,
    pub admission_queue_wait_seconds: Histogram,
    admission_wait_by_size_seconds: HistogramVec, // size
    admission_aged_grants_total: IntCounter,
    /// `Admission::aged_grants` at the last tick (the counter adds the delta).
    aged_seen: AtomicU64,
    autoscale_adjustments_total: IntCounterVec, // direction, cause
    warm_target_instances: IntGaugeVec,         // kind
    pub spinner_mismatch_total: IntCounter,
    placement_total: IntCounterVec,         // basis
    host_work_seconds_total: CounterVec,    // kind, class
    service_concurrency_limit: IntGaugeVec, // service
    service_running: IntGaugeVec,           // service
    service_queued: IntGaugeVec,            // service
    service_queue_wait_seconds: GaugeVec,   // service
    service_min_instances: IntGaugeVec,     // service
    service_max_instances: IntGaugeVec,     // service
    service_target_instances: IntGaugeVec,  // service
    service_arrival_rate: GaugeVec,         // service
    labels: Mutex<LabelCache>,
}

fn register<C: prometheus::core::Collector + Clone + 'static>(r: &Registry, c: C) -> C {
    // A second scheduler on the same registry (tests) keeps its own, unexported copy.
    if let Err(e) = r.register(Box::new(c.clone())) {
        tracing::debug!(error = %e, "scheduler metric not registered");
    }
    c
}

impl SchedMetrics {
    pub fn new(m: &Metrics) -> Option<Self> {
        let r = &m.registry;
        let g = |name: &str, help: &str| IntGauge::new(name, help).ok().map(|c| register(r, c));
        let gv = |name: &str, help: &str, labels: &[&str]| {
            IntGaugeVec::new(Opts::new(name, help), labels)
                .ok()
                .map(|c| register(r, c))
        };
        Some(Self {
            admission_running: g("rt_admission_running", "Tasks holding a run slot")?,
            admission_queued: g("rt_admission_queued", "Tasks waiting in service queues for a run slot")?,
            admission_queued_bytes: g("rt_admission_queued_bytes", "Bytes charged to waiting tasks")?,
            admission_queue_wait_seconds: Histogram::with_opts(
                HistogramOpts::new(
                    "rt_admission_queue_wait_seconds",
                    "Admission wait of tasks that queued, until granted",
                )
                .buckets(WAIT_BUCKETS.to_vec()),
            )
            .ok()
            .map(|c| register(r, c))?,
            admission_wait_by_size_seconds: HistogramVec::new(
                HistogramOpts::new(
                    "rt_admission_wait_by_size_seconds",
                    "Admission wait of tasks that queued, by predicted run time (short <50 ms, medium <1 s, long)",
                )
                .buckets(WAIT_BUCKETS.to_vec()),
                &["size"],
            )
            .ok()
            .map(|c| register(r, c))?,
            admission_aged_grants_total: IntCounter::new(
                "rt_admission_aged_grants_total",
                "Waiting tasks granted at or after their deadline key (aging in effect)",
            )
            .ok()
            .map(|c| register(r, c))?,
            aged_seen: AtomicU64::new(0),
            autoscale_adjustments_total: IntCounterVec::new(
                Opts::new("rt_autoscale_adjustments_total", "Adaptive concurrency limit changes"),
                &["direction", "cause"],
            )
            .ok()
            .map(|c| register(r, c))?,
            warm_target_instances: gv(
                "rt_warm_target_instances",
                "Warm instances the autoscaler asks executors to keep",
                &["kind"],
            )?,
            spinner_mismatch_total: IntCounter::new(
                "rt_sched_spinner_mismatch_total",
                "Sysmon checks where a kind's spinner count disagreed with the spinning Machines twice in a row",
            )
            .ok()
            .map(|c| register(r, c))?,
            placement_total: IntCounterVec::new(
                Opts::new(
                    "rt_sched_placement_total",
                    "Power-of-two placement decisions between two processors, by what decided",
                ),
                &["basis"],
            )
            .ok()
            .map(|c| register(r, c))?,
            host_work_seconds_total: CounterVec::new(
                Opts::new(
                    "rt_task_host_work_seconds_total",
                    "Host-side work of finished tasks: CPU on blocking threads, I/O wait and pool queueing, measured per job",
                ),
                &["kind", "class"],
            )
            .ok()
            .map(|c| register(r, c))?,
            service_concurrency_limit: gv(
                "rt_service_concurrency_limit",
                "Adaptive concurrency limit",
                &["service"],
            )?,
            service_running: gv(
                "rt_service_running",
                "Tasks of the service holding a run slot",
                &["service"],
            )?,
            service_queued: gv(
                "rt_service_queued",
                "Tasks of the service waiting for a run slot",
                &["service"],
            )?,
            service_queue_wait_seconds: GaugeVec::new(
                Opts::new(
                    "rt_service_queue_wait_seconds",
                    "Mean admission wait over the last autoscaler tick",
                ),
                &["service"],
            )
            .ok()
            .map(|c| register(r, c))?,
            service_min_instances: gv(
                "rt_service_min_instances",
                "Instances the service keeps warm (scaling.min_instances, floor of the limit)",
                &["service"],
            )?,
            service_max_instances: gv(
                "rt_service_max_instances",
                "Most instances the service may run at once (ceiling of the limit)",
                &["service"],
            )?,
            service_target_instances: gv(
                "rt_service_target_instances",
                "Warm instances the autoscaler asks executors to keep for the service",
                &["service"],
            )?,
            service_arrival_rate: GaugeVec::new(
                Opts::new(
                    "rt_service_arrival_rate",
                    "Smoothed arrival rate of the service, requests per second",
                ),
                &["service"],
            )
            .ok()
            .map(|c| register(r, c))?,
            labels: Mutex::new(LabelCache::default()),
        })
    }

    /// Observe the admission wait of a granted task in its size bucket (`pred_ns`: the
    /// predicted run time charged at the grant).
    pub fn observe_wait_by_size(&self, pred_ns: u64, waited_secs: f64) {
        self.admission_wait_by_size_seconds
            .with_label_values(&[size_label(pred_ns)])
            .observe(waited_secs);
    }

    pub fn placement(&self, basis: crate::cpu::Basis) {
        let l = match basis {
            crate::cpu::Basis::QueueLen => "queue_len",
            crate::cpu::Basis::CpuBacklog => "cpu_backlog",
        };
        self.placement_total.with_label_values(&[l]).inc();
    }

    pub fn host_work(&self, kind: TaskKind, t: rt_obs::attribution::HostTotals) {
        let k = kind.as_str();
        for (class, d) in [("cpu", t.cpu), ("io_wait", t.io_wait), ("queue", t.queue)] {
            if !d.is_zero() {
                self.host_work_seconds_total
                    .with_label_values(&[k, class])
                    .inc_by(d.as_secs_f64());
            }
        }
    }

    /// Add the aged grants since the last call (`total`: `Admission::aged_grants`).
    pub fn observe_aged_grants(&self, total: u64) {
        let prev = self.aged_seen.swap(total, Ordering::AcqRel);
        self.admission_aged_grants_total.inc_by(total.saturating_sub(prev));
    }

    /// Publish one autoscaler tick. Per-service series exist only with `metrics.per_service`
    /// and only for services that own a label (resolved at most once per [`LABEL_REFRESH`]
    /// ticks per service, so the traffic table's lock is not taken per service per tick) and
    /// had activity this tick; series of services that went quiet are removed (no reset, so a
    /// scrape never sees the active ones missing).
    pub fn observe_tick(
        &self,
        m: &Metrics,
        running: u32,
        queued: (u32, u64),
        reports: &[ServiceReport],
        warm: [u64; 3],
        targets: &HashMap<ServiceId, u32>,
    ) {
        self.admission_running.set(i64::from(running));
        self.admission_queued.set(i64::from(queued.0));
        self.admission_queued_bytes
            .set(i64::try_from(queued.1).unwrap_or(i64::MAX));
        for kind in [TaskKind::DENO, TaskKind::WASM] {
            self.warm_target_instances
                .with_label_values(&[kind.as_str()])
                .set(i64::try_from(warm[kind.idx()]).unwrap_or(i64::MAX));
        }
        for r in reports {
            if let Some((old, cause)) = r.change {
                let dir = if r.admission.limit > old { "up" } else { "down" };
                self.autoscale_adjustments_total
                    .with_label_values(&[dir, cause.as_str()])
                    .inc();
            }
        }
        let mut cache = self.labels.lock();
        let per_service = m.service_requests_total.is_some();
        cache.tick += 1;
        if cache.tick.is_multiple_of(LABEL_REFRESH) || !per_service {
            cache.labels.clear();
        }
        let mut exported = HashSet::new();
        if per_service {
            for r in reports {
                let a = &r.admission;
                if a.running == 0 && a.queued == 0 && r.change.is_none() && r.mean_wait.is_none() {
                    continue;
                }
                let label = cache
                    .labels
                    .entry(a.service)
                    .or_insert_with(|| Some(m.service_label(a.service)).filter(|l| l != "_other"))
                    .clone();
                let Some(label) = label else { continue };
                self.service_concurrency_limit
                    .with_label_values(&[&label])
                    .set(i64::from(a.limit));
                self.service_running
                    .with_label_values(&[&label])
                    .set(i64::from(a.running));
                self.service_queued
                    .with_label_values(&[&label])
                    .set(i64::from(a.queued));
                self.service_queue_wait_seconds
                    .with_label_values(&[&label])
                    .set(r.mean_wait.map_or(0.0, |w| w.as_secs_f64()));
                self.service_min_instances
                    .with_label_values(&[&label])
                    .set(i64::from(r.meta.floor_instances()));
                self.service_max_instances
                    .with_label_values(&[&label])
                    .set(i64::from(a.max));
                self.service_target_instances
                    .with_label_values(&[&label])
                    .set(i64::from(targets.get(&a.service).copied().unwrap_or(0)));
                self.service_arrival_rate
                    .with_label_values(&[&label])
                    .set(if r.rps.is_finite() { r.rps } else { 0.0 });
                exported.insert(label);
            }
        }
        for gone in cache.exported.difference(&exported) {
            let _ = self.service_concurrency_limit.remove_label_values(&[gone]);
            let _ = self.service_running.remove_label_values(&[gone]);
            let _ = self.service_queued.remove_label_values(&[gone]);
            let _ = self.service_queue_wait_seconds.remove_label_values(&[gone]);
            let _ = self.service_min_instances.remove_label_values(&[gone]);
            let _ = self.service_max_instances.remove_label_values(&[gone]);
            let _ = self.service_target_instances.remove_label_values(&[gone]);
            let _ = self.service_arrival_rate.remove_label_values(&[gone]);
        }
        cache.exported = exported;
    }
}

/// Size bucket of a predicted run time: `short` under 50 ms, `medium` under 1 s, else `long`.
pub(crate) fn size_label(pred_ns: u64) -> &'static str {
    match pred_ns {
        n if n < 50_000_000 => "short",
        n if n < 1_000_000_000 => "medium",
        _ => "long",
    }
}

/// Most history entries a performance snapshot returns.
pub(crate) const PERF_HISTORY: usize = 64;

/// One service's inputs of a performance snapshot.
#[derive(Clone, Debug, Default)]
pub(crate) struct PerfRow {
    pub service: Option<ServiceId>,
    pub ready: u32,
    pub target: u32,
    pub queued: u32,
    pub running: u32,
    pub limit: u32,
    pub retention_ms: u64,
    pub last_event: Option<&'static str>,
}

pub(crate) const fn lifecycle_name(e: crate::warm::WarmLifecycle) -> &'static str {
    use crate::warm::WarmLifecycle::*;
    match e {
        TargetRaised => "target_raised",
        TargetLowered => "target_lowered",
        Setup => "setup",
        Retain => "retain",
        Expire => "expire",
        Pressure => "pressure",
        Invalidated => "invalidated",
    }
}

/// Node pressure from the degradation mode and how full the admission bounds are.
pub(crate) fn pressure_level(
    mode: rt_types::DegradationMode,
    queued: u32,
    max_queued: u32,
    inflight: u32,
    max_inflight: u32,
    waiting_memory: u32,
) -> &'static str {
    use rt_types::DegradationMode::*;
    match mode {
        Drain => return "drain",
        Shed => return "shed",
        Normal => {}
    }
    if waiting_memory > 0 || (max_queued > 0 && u64::from(queued) * 4 >= u64::from(max_queued) * 3) {
        "high"
    } else if queued > 0 || (max_inflight > 0 && u64::from(inflight) * 10 >= u64::from(max_inflight) * 9) {
        "elevated"
    } else {
        "normal"
    }
}

fn row_reason(r: &PerfRow) -> &'static str {
    if r.queued > 0 && r.running >= r.limit {
        "queueing_at_limit"
    } else if r.queued > 0 {
        "queueing"
    } else if r.ready < r.target {
        "warming"
    } else if r.ready > r.target {
        "draining_warm"
    } else {
        r.last_event.unwrap_or("steady")
    }
}

/// Assemble the snapshot. `scoped` (one service asked for): pressure is redacted and `resources`
/// (host data) is omitted. `events` are `(at_ms, service, event)`; history is newest first and
/// bounded by [`PERF_HISTORY`].
pub(crate) fn performance_json(
    scoped: bool,
    pressure: &str,
    resources: serde_json::Value,
    mut rows: Vec<PerfRow>,
    mut events: Vec<(u64, ServiceId, &'static str)>,
) -> serde_json::Value {
    rows.sort_by_key(|r| r.service);
    events.sort_by_key(|e| std::cmp::Reverse(e.0));
    events.truncate(PERF_HISTORY);
    let services: Vec<_> = rows
        .iter()
        .filter_map(|r| {
            Some(serde_json::json!({
                "service_id": r.service?.to_string(),
                "ready": r.ready,
                "target": r.target,
                "queued": r.queued,
                "running": r.running,
                "limit": r.limit,
                "retention_ms": r.retention_ms,
                "reason": row_reason(r),
            }))
        })
        .collect();
    let history: Vec<_> = events
        .iter()
        .map(|(at, svc, ev)| {
            let reason = if scoped {
                (*ev).to_string()
            } else {
                format!("{svc}:{ev}")
            };
            serde_json::json!({"at_ms": at, "reason": reason})
        })
        .collect();
    let mut out = serde_json::json!({
        "pressure": if scoped { "redacted" } else { pressure },
        "services": services,
        "history": history,
    });
    if !scoped {
        out["resources"] = resources;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admission::{ServiceAdmission, SvcMeta};
    use rt_obs::MetricsOptions;
    use rt_types::{Digest, Outcome, ScalingKnobs, ServiceRef, TaskTimings, TenantId, VersionNo};
    use std::time::Duration;

    fn report(service: u128, running: u32) -> ServiceReport {
        let sref = ServiceRef {
            tenant: TenantId::from_u128(1),
            service: ServiceId::from_u128(service),
            version: VersionNo(1),
            digest: Digest::of(b"x"),
        };
        ServiceReport {
            admission: ServiceAdmission {
                service: sref.service,
                tenant: sref.tenant,
                limit: 8,
                min: 1,
                max: 64,
                running,
                queued: 0,
                queued_bytes: 0,
            },
            meta: SvcMeta {
                service: sref,
                kind: TaskKind::DENO,
                key: None,
                instance_bytes: 0,
                ceiling: 64,
                floor: 0,
                max_queued: 0,
                scaling: ScalingKnobs::default(),
                tenant_cap: 0,
                idle_ttl: Duration::from_secs(60),
                queue_timeout: Duration::from_secs(5),
            },
            demand: 0.0,
            rps: 0.0,
            mean_wait: None,
            idle_for: Duration::ZERO,
            change: None,
            timeouts: 0,
        }
    }

    fn series(m: &Metrics, name: &str) -> usize {
        m.render()
            .lines()
            .filter(|l| l.starts_with(name) && l.contains("service="))
            .count()
    }

    /// Review 8: per-service series only for labelled, active services; a quiet service's
    /// series are removed without resetting the others.
    #[test]
    fn per_service_series_follow_labelled_active_services() {
        let m = Metrics::new(MetricsOptions {
            per_service: true,
            per_service_top_n: 1,
        })
        .expect("metrics");
        let sm = SchedMetrics::new(&m).expect("collectors");
        // service 1 owns the only label (first with traffic); service 2 is `_other`
        for s in [1, 2] {
            m.task_finished(
                TaskKind::DENO,
                "http",
                ServiceId::from_u128(s),
                &Outcome::GuestError,
                &TaskTimings::default(),
            );
        }
        sm.observe_tick(&m, 2, (0, 0), &[report(1, 1), report(2, 1)], [0; 3], &HashMap::new());
        assert_eq!(
            series(&m, "rt_service_running"),
            1,
            "only the labelled service:\n{}",
            m.render()
        );
        sm.observe_tick(&m, 0, (0, 0), &[report(1, 0), report(2, 0)], [0; 3], &HashMap::new());
        assert_eq!(
            series(&m, "rt_service_running"),
            0,
            "a quiet service's series are removed"
        );
    }

    #[test]
    fn size_label_buckets() {
        assert_eq!(size_label(0), "short");
        assert_eq!(size_label(49_999_999), "short");
        assert_eq!(size_label(50_000_000), "medium");
        assert_eq!(size_label(999_999_999), "medium");
        assert_eq!(size_label(1_000_000_000), "long");
    }

    /// The aged-grants counter adds deltas of the admission counter.
    #[test]
    fn aged_grants_counter_adds_deltas() {
        let m = Metrics::new(MetricsOptions::default()).expect("metrics");
        let sm = SchedMetrics::new(&m).expect("collectors");
        sm.observe_aged_grants(3);
        sm.observe_aged_grants(5);
        assert_eq!(sm.admission_aged_grants_total.get(), 5);
    }
    #[test]
    fn pressure_levels() {
        use rt_types::DegradationMode as M;
        assert_eq!(pressure_level(M::Normal, 0, 100, 1, 10, 0), "normal");
        assert_eq!(pressure_level(M::Normal, 1, 100, 1, 10, 0), "elevated");
        assert_eq!(pressure_level(M::Normal, 0, 100, 9, 10, 0), "elevated");
        assert_eq!(pressure_level(M::Normal, 75, 100, 1, 10, 0), "high");
        assert_eq!(pressure_level(M::Normal, 0, 100, 1, 10, 2), "high");
        assert_eq!(pressure_level(M::Shed, 0, 100, 0, 10, 0), "shed");
        assert_eq!(pressure_level(M::Drain, 0, 100, 0, 10, 0), "drain");
    }

    /// A scoped snapshot hides pressure and host resources and carries only the rows and
    /// events it was given; the global one keeps both and bounds + orders history.
    #[test]
    fn performance_json_scope_and_bounds() {
        let a = ServiceId::from_u128(1);
        let row = PerfRow {
            service: Some(a),
            ready: 1,
            target: 2,
            queued: 0,
            running: 0,
            limit: 4,
            ..PerfRow::default()
        };
        let events: Vec<_> = (0..200u64).map(|i| (i, a, "setup")).collect();
        let res = serde_json::json!({"inflight": 3});
        let scoped = performance_json(true, "high", res.clone(), vec![row.clone()], events.clone());
        assert_eq!(scoped["pressure"], "redacted");
        assert!(scoped.get("resources").is_none());
        assert_eq!(scoped["services"][0]["reason"], "warming");
        assert_eq!(scoped["history"][0]["reason"], "setup");
        let global = performance_json(false, "high", res, vec![row], events);
        assert_eq!(global["pressure"], "high");
        assert_eq!(global["resources"]["inflight"], 3);
        assert_eq!(global["history"].as_array().unwrap().len(), PERF_HISTORY);
        assert_eq!(global["history"][0]["at_ms"], 199);
        assert_eq!(global["history"][0]["reason"], format!("{a}:setup"));
    }

    #[test]
    fn queue_reason_wins() {
        let r = PerfRow {
            service: Some(ServiceId::from_u128(2)),
            queued: 3,
            running: 4,
            limit: 4,
            ready: 1,
            target: 2,
            ..PerfRow::default()
        };
        assert_eq!(row_reason(&r), "queueing_at_limit");
    }
}
