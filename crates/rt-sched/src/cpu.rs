//! CPU-aware placement inputs: per-service CPU predictors, per-processor queued CPU workload and
//! the cost of switching a Machine between runtimes.
//!
//! Queue length cannot tell a CPU-bound task from one that mostly waits for storage, so placement
//! also looks at how much *CPU* is queued on a processor. Everything here is measured CPU, never
//! wall time: a task's wall time holds the time other tasks ran on its thread and the time it
//! waited for host threads. Guest CPU is the thread CPU of its polls; host CPU and I/O wait come
//! from [`rt_obs::attribution`].
//!
//! Predictions need history. A service without [`MIN_SAMPLES`] observations falls back to the
//! kind-wide mean, and without that to nothing: placement then behaves exactly as before.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::{Mutex, RwLock};
use rt_obs::attribution::HostTotals;
use rt_types::ServiceId;

use crate::admission::ewma_next;

/// Observations before a service's own prediction is trusted.
pub(crate) const MIN_SAMPLES: u64 = 4;
/// Services with a predictor; the least recently finished eighth is dropped beyond it.
const MAX_SERVICES: usize = 8192;

fn ns(d: Duration) -> u64 {
    d.as_nanos().min(u128::from(u64::MAX)) as u64
}

/// What one finished task cost.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct CpuSample {
    /// Thread CPU time of the task's own polls.
    pub guest_cpu: Duration,
    /// Work it waited for on host threads.
    pub host: HostTotals,
}

impl CpuSample {
    /// CPU the task needed on any thread.
    pub fn cpu(&self) -> Duration {
        self.guest_cpu.saturating_add(self.host.cpu)
    }
}

/// A service's expected cost per task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CpuPrediction {
    pub cpu: Duration,
    pub io_wait: Duration,
}

#[derive(Default)]
struct ServiceCpu {
    cpu_ns: AtomicU64,
    io_ns: AtomicU64,
    samples: AtomicU64,
    seen_ns: AtomicU64,
}

/// Per-service CPU/I-O predictors plus a mean per task kind.
pub(crate) struct CpuPredictors {
    services: RwLock<HashMap<ServiceId, Arc<ServiceCpu>>>,
    kind_cpu_ns: [AtomicU64; 3],
}

impl Default for CpuPredictors {
    fn default() -> Self {
        Self {
            services: RwLock::default(),
            kind_cpu_ns: Default::default(),
        }
    }
}

impl CpuPredictors {
    pub fn observe(&self, service: ServiceId, kind_idx: usize, s: CpuSample, now_ns: u64) {
        let cpu = ns(s.cpu());
        let io = ns(s.host.io_wait);
        let entry = self.entry(service, now_ns);
        let _ = entry
            .cpu_ns
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |p| Some(ewma_next(p, cpu)));
        let _ = entry
            .io_ns
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |p| Some(ewma_next(p, io)));
        entry.samples.fetch_add(1, Ordering::AcqRel);
        entry.seen_ns.store(now_ns, Ordering::Release);
        let _ =
            self.kind_cpu_ns[kind_idx].fetch_update(Ordering::AcqRel, Ordering::Acquire, |p| Some(ewma_next(p, cpu)));
    }

    fn entry(&self, service: ServiceId, now_ns: u64) -> Arc<ServiceCpu> {
        if let Some(e) = self.services.read().get(&service) {
            return e.clone();
        }
        let mut map = self.services.write();
        if map.len() >= MAX_SERVICES && !map.contains_key(&service) {
            let mut seen: Vec<(u64, ServiceId)> = map
                .iter()
                .map(|(k, v)| (v.seen_ns.load(Ordering::Acquire), *k))
                .collect();
            seen.sort_unstable();
            for (_, k) in seen.into_iter().take(MAX_SERVICES / 8) {
                map.remove(&k);
            }
        }
        map.entry(service)
            .or_insert_with(|| {
                Arc::new(ServiceCpu {
                    seen_ns: AtomicU64::new(now_ns),
                    ..ServiceCpu::default()
                })
            })
            .clone()
    }

    /// The service's own prediction, once it has [`MIN_SAMPLES`] observations.
    pub fn predict(&self, service: ServiceId) -> Option<CpuPrediction> {
        let map = self.services.read();
        let e = map.get(&service)?;
        (e.samples.load(Ordering::Acquire) >= MIN_SAMPLES).then(|| CpuPrediction {
            cpu: Duration::from_nanos(e.cpu_ns.load(Ordering::Acquire)),
            io_wait: Duration::from_nanos(e.io_ns.load(Ordering::Acquire)),
        })
    }

    /// CPU to charge a queued task of `service` against its processor: the service's own
    /// prediction, else the kind-wide mean, else 0 (unknown). Bounded by the task's CPU limit,
    /// which is the most it can ever use.
    pub fn queued_cpu_ns(&self, service: ServiceId, kind_idx: usize, cpu_limit: Duration) -> u64 {
        let own = self.predict(service).map(|p| ns(p.cpu));
        own.unwrap_or_else(|| self.kind_cpu_ns[kind_idx].load(Ordering::Acquire))
            .min(ns(cpu_limit))
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.services.read().len()
    }
}

/// A processor's queued CPU workload: the predicted CPU of tasks placed on it and not yet picked.
#[derive(Clone, Debug, Default)]
pub(crate) struct Workload(Arc<AtomicU64>);

impl Workload {
    pub fn queued_ns(&self) -> u64 {
        self.0.load(Ordering::Acquire)
    }

    /// Empty queue: forget drift (tasks stolen or moved to the GRQ keep their charge until picked).
    pub fn reset(&self) {
        self.0.store(0, Ordering::Release);
    }
}

/// What a task adds to the workload of the processor it was placed on, until it is picked.
/// Releasing is idempotent, so every pick path (even of a task that was shed while queued) can do it.
#[derive(Default)]
pub(crate) struct Charge {
    held: Mutex<Option<(Workload, u64)>>,
    armed: std::sync::atomic::AtomicBool,
}

impl Charge {
    pub fn apply(&self, to: &Workload, ns: u64) {
        self.release();
        if ns == 0 {
            return;
        }
        to.0.fetch_add(ns, Ordering::AcqRel);
        *self.held.lock() = Some((to.clone(), ns));
        self.armed.store(true, Ordering::Release);
    }

    pub fn release(&self) {
        if !self.armed.swap(false, Ordering::AcqRel) {
            return;
        }
        if let Some((w, n)) = self.held.lock().take() {
            let _ =
                w.0.fetch_update(Ordering::AcqRel, Ordering::Acquire, |v| Some(v.saturating_sub(n)));
        }
    }
}

/// Learned extra start cost when a Machine enters a runtime other than its last one (executor
/// creation, cold caches): the init time of such starts minus the init time of ordinary ones.
#[derive(Default)]
pub(crate) struct SwitchCosts {
    switched_ns: [AtomicU64; 3],
    steady_ns: [AtomicU64; 3],
}

impl SwitchCosts {
    pub fn observe(&self, kind_idx: usize, switched: bool, init: Duration) {
        let slot = if switched {
            &self.switched_ns[kind_idx]
        } else {
            &self.steady_ns[kind_idx]
        };
        let sample = ns(init);
        let _ = slot.fetch_update(Ordering::AcqRel, Ordering::Acquire, |p| Some(ewma_next(p, sample)));
    }

    /// Extra cost of starting a task of the kind on a Machine whose last runtime differed. Zero
    /// until both kinds of start were seen.
    pub fn cost_ns(&self, kind_idx: usize) -> u64 {
        let (s, t) = (
            self.switched_ns[kind_idx].load(Ordering::Acquire),
            self.steady_ns[kind_idx].load(Ordering::Acquire),
        );
        if s == 0 || t == 0 {
            0
        } else {
            s.saturating_sub(t)
        }
    }
}

/// A placement candidate as the policy sees it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Candidate {
    /// Predicted CPU queued on the processor.
    pub backlog_ns: u64,
    /// Tasks queued (LRQ, `runnext`) plus the one running.
    pub load: usize,
    /// Expected runtime-switch cost of starting the task there.
    pub switch_ns: u64,
}

impl Candidate {
    fn delay_ns(&self) -> u64 {
        self.backlog_ns.saturating_add(self.switch_ns)
    }
}

/// Why the second candidate won or lost; for the placement counter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Basis {
    /// No CPU information distinguished them: shorter local queue.
    QueueLen,
    /// Predicted CPU backlog (and switch cost) differed by more than the noise margin.
    CpuBacklog,
}

/// The better of two power-of-two candidates (`true`: the second). A CPU difference counts only
/// when it exceeds an eighth of the larger delay (measurement noise); otherwise the queue length
/// decides, as before. A task is never refused or delayed on account of a prediction: this only
/// picks between two processors that both accept it, so a mispredicted heavy service cannot
/// starve anyone.
pub(crate) fn prefer_second(a: &Candidate, b: &Candidate) -> (bool, Basis) {
    let (da, db) = (a.delay_ns(), b.delay_ns());
    let margin = da.max(db) / 8;
    if da.abs_diff(db) > margin {
        return (db < da, Basis::CpuBacklog);
    }
    (b.load < a.load, Basis::QueueLen)
}

/// Whether a warm-instance hint is worth the extra delay of its processor: the expected extra
/// wait (CPU backlog and switch cost difference when measured, else queue length times the
/// observed p90 wait) must be clearly below the setup cost a miss would add.
pub(crate) fn warm_hint_pays(extra_wait: Duration, setup: Duration) -> bool {
    extra_wait.saturating_add(setup / 8) < setup
}

#[cfg(test)]
mod tests {
    use super::*;

    fn svc(n: u128) -> ServiceId {
        ServiceId::from_u128(n)
    }

    const MS: u64 = 1_000_000;

    fn cand(backlog_ms: u64, load: usize, switch_ms: u64) -> Candidate {
        Candidate {
            backlog_ns: backlog_ms * MS,
            load,
            switch_ns: switch_ms * MS,
        }
    }

    #[test]
    fn a_service_is_predicted_only_after_enough_samples_from_cpu_not_wall_or_io() {
        let p = CpuPredictors::default();
        let io_heavy = CpuSample {
            guest_cpu: Duration::from_millis(1),
            host: HostTotals {
                cpu: Duration::from_millis(1),
                io_wait: Duration::from_millis(400),
                queue: Duration::from_millis(50),
            },
        };
        for _ in 0..MIN_SAMPLES - 1 {
            p.observe(svc(1), 0, io_heavy, 0);
        }
        assert_eq!(p.predict(svc(1)), None);
        p.observe(svc(1), 0, io_heavy, 0);
        let got = p.predict(svc(1)).expect("predicted");
        assert_eq!(got.cpu, Duration::from_millis(2), "guest + host cpu only");
        assert_eq!(got.io_wait, Duration::from_millis(400));
    }

    #[test]
    fn queued_cpu_uses_own_prediction_then_kind_mean_and_is_bounded_by_the_cpu_limit() {
        let p = CpuPredictors::default();
        assert_eq!(
            p.queued_cpu_ns(svc(9), 0, Duration::from_secs(1)),
            0,
            "no history: unknown"
        );
        let spin = |ms| CpuSample {
            guest_cpu: Duration::from_millis(ms),
            host: HostTotals::default(),
        };
        for _ in 0..MIN_SAMPLES {
            p.observe(svc(1), 0, spin(40), 0);
        }
        assert_eq!(p.queued_cpu_ns(svc(1), 0, Duration::from_secs(1)), 40 * MS);
        assert_eq!(p.queued_cpu_ns(svc(9), 0, Duration::from_secs(1)), 40 * MS, "kind mean");
        assert_eq!(
            p.queued_cpu_ns(svc(9), 1, Duration::from_secs(1)),
            0,
            "other kind unaffected"
        );
        assert_eq!(
            p.queued_cpu_ns(svc(1), 0, Duration::from_millis(10)),
            10 * MS,
            "never more than the task may use"
        );
    }

    #[test]
    fn the_predictor_map_stays_bounded_and_drops_the_least_recent() {
        let p = CpuPredictors::default();
        let s = CpuSample::default();
        for i in 0..=MAX_SERVICES as u128 {
            p.observe(svc(i + 1), 0, s, i as u64);
        }
        assert!(p.len() <= MAX_SERVICES);
        assert!(p.services.read().contains_key(&svc(MAX_SERVICES as u128 + 1)));
        assert!(!p.services.read().contains_key(&svc(1)), "oldest evicted");
    }

    #[test]
    fn a_charge_is_released_once_and_never_underflows_after_a_reset() {
        let w = Workload::default();
        let c = Charge::default();
        c.apply(&w, 5 * MS);
        assert_eq!(w.queued_ns(), 5 * MS);
        c.apply(&w, 7 * MS);
        assert_eq!(w.queued_ns(), 7 * MS, "re-placement replaces the charge");
        w.reset();
        c.release();
        c.release();
        assert_eq!(w.queued_ns(), 0);
        let other = Charge::default();
        other.apply(&w, 3 * MS);
        c.release();
        assert_eq!(w.queued_ns(), 3 * MS, "a released charge never takes another's share");
    }

    #[test]
    fn switch_cost_is_zero_until_both_kinds_of_start_were_seen() {
        let s = SwitchCosts::default();
        s.observe(0, true, Duration::from_millis(30));
        assert_eq!(s.cost_ns(0), 0);
        s.observe(0, false, Duration::from_millis(2));
        assert_eq!(s.cost_ns(0), 28 * MS);
        s.observe(1, false, Duration::from_millis(2));
        assert_eq!(s.cost_ns(1), 0);
        s.observe(0, true, Duration::from_micros(500));
        s.observe(0, false, Duration::from_millis(40));
        assert!(s.cost_ns(0) <= 28 * MS, "never negative");
    }

    #[test]
    fn a_cpu_backlog_beats_a_shorter_queue_when_it_is_clearly_larger() {
        // a: one long CPU task queued; b: three tiny I/O tasks queued.
        let a = cand(200, 1, 0);
        let b = cand(1, 3, 0);
        assert_eq!(prefer_second(&a, &b), (true, Basis::CpuBacklog));
        assert_eq!(prefer_second(&b, &a), (false, Basis::CpuBacklog));
    }

    #[test]
    fn noise_sized_backlog_differences_fall_back_to_queue_length() {
        let a = cand(100, 4, 0);
        let b = cand(105, 1, 0);
        assert_eq!(prefer_second(&a, &b), (true, Basis::QueueLen));
        let none = cand(0, 2, 0);
        assert_eq!(prefer_second(&none, &cand(0, 3, 0)), (false, Basis::QueueLen));
    }

    #[test]
    fn a_runtime_switch_counts_as_delay() {
        let a = cand(0, 0, 30);
        let b = cand(0, 5, 0);
        assert_eq!(prefer_second(&a, &b), (true, Basis::CpuBacklog));
    }

    #[test]
    fn a_warm_hint_must_clearly_beat_the_setup_cost() {
        assert!(warm_hint_pays(Duration::from_millis(10), Duration::from_millis(40)));
        assert!(!warm_hint_pays(Duration::from_millis(35), Duration::from_millis(40)));
        assert!(!warm_hint_pays(Duration::from_millis(35), Duration::from_millis(40)));
        assert!(!warm_hint_pays(Duration::ZERO, Duration::ZERO));
    }
}
