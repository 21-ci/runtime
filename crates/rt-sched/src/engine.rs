//! Operator limits per guest engine: a disabled engine takes no new work, and a fractional
//! core limit throttles every poll, including resumes of long-lived tasks.
//!
//! The limit is a CPU-time token bucket per engine: it refills at `cpu_cores` CPU-seconds per
//! second (burst: a tenth of a second's worth) and is charged with the thread CPU of every poll, the same
//! measurement the CPU limits use. While the bucket is empty no Machine polls the engine.
//! Started tasks wait for credit and are never killed on account of the engine limit.
//! Waiting tasks keep their queue deadlines.

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};

use parking_lot::Mutex;

/// What the operator asked for one engine.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct EnginePolicy {
    pub enabled: bool,
    /// `None` = unlimited; `Some(0.0)` = fully disabled.
    pub cpu_cores: Option<f64>,
}

impl Default for EnginePolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            cpu_cores: None,
        }
    }
}

impl EnginePolicy {
    /// Takes no new work.
    pub fn is_disabled(&self) -> bool {
        !self.enabled || self.cpu_cores.is_some_and(|c| c <= 0.0 || c.is_nan())
    }
}

const UNLIMITED: u64 = u64::MAX;

/// Credit an idle engine saves up: a tenth of a second of its limit (at least 1 ns).
fn burst(rate: u64) -> i64 {
    (rate / 10).clamp(1, i64::MAX as u64) as i64
}

struct Bucket {
    /// CPU nanoseconds available; negative while a poll overran what was left.
    tokens: i64,
    last_ns: u64,
}

#[derive(Default)]
pub(crate) struct EngineGate {
    disabled: AtomicBool,
    /// CPU nanoseconds per second the engine may use, or [`UNLIMITED`] (0 = never set).
    rate: AtomicU64,
    bucket: Mutex<Option<Bucket>>,
    /// A Machine found the engine throttled since sysmon last looked.
    blocked: AtomicBool,
    inflight: AtomicU32,
}

impl EngineGate {
    fn rate(&self) -> u64 {
        match self.rate.load(Ordering::Acquire) {
            0 => UNLIMITED,
            r => r,
        }
    }

    pub fn set(&self, p: EnginePolicy, now_ns: u64) {
        self.disabled.store(p.is_disabled(), Ordering::Release);
        let rate = match p.cpu_cores {
            Some(c) if !p.is_disabled() => ((c * 1e9) as u64).clamp(1, UNLIMITED - 1),
            _ => UNLIMITED,
        };
        let mut b = self.bucket.lock();
        if self.rate.swap(rate, Ordering::AcqRel) != rate {
            *b = (rate != UNLIMITED).then(|| Bucket {
                tokens: burst(rate),
                last_ns: now_ns,
            });
            self.blocked.store(false, Ordering::Release);
        }
    }

    pub fn is_disabled(&self) -> bool {
        self.disabled.load(Ordering::Acquire)
    }

    pub fn inflight(&self) -> u32 {
        self.inflight.load(Ordering::Acquire)
    }

    pub fn started(&self) {
        self.inflight.fetch_add(1, Ordering::AcqRel);
    }

    pub fn ended(&self) {
        let _ = self
            .inflight
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |v| Some(v.saturating_sub(1)));
    }

    fn refill(&self, b: &mut Bucket, rate: u64, now_ns: u64) {
        let dt = now_ns.saturating_sub(b.last_ns);
        b.last_ns = b.last_ns.max(now_ns);
        let add = (u128::from(dt) * u128::from(rate) / 1_000_000_000).min(i64::MAX as u128) as i64;
        let cap = burst(rate);
        b.tokens = b.tokens.saturating_add(add).min(cap);
    }

    /// Account the CPU a poll of the engine used.
    pub fn charge(&self, cpu_ns: u64, now_ns: u64) {
        let rate = self.rate();
        if rate == UNLIMITED {
            return;
        }
        if let Some(b) = self.bucket.lock().as_mut() {
            self.refill(b, rate, now_ns);
            b.tokens = b.tokens.saturating_sub(cpu_ns.min(i64::MAX as u64) as i64);
        }
    }

    /// No task of the engine may poll now. Remembers that someone was held back.
    pub fn throttled(&self, now_ns: u64) -> bool {
        let rate = self.rate();
        if rate == UNLIMITED {
            return false;
        }
        let mut g = self.bucket.lock();
        let Some(b) = g.as_mut() else { return false };
        self.refill(b, rate, now_ns);
        let held = b.tokens <= 0;
        if held {
            self.blocked.store(true, Ordering::Release);
        }
        held
    }

    /// Sysmon: the engine was holding Machines back and may start work again.
    pub fn released(&self, now_ns: u64) -> bool {
        self.blocked.load(Ordering::Acquire) && !self.throttled(now_ns) && {
            self.blocked.store(false, Ordering::Release);
            true
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: u64 = 1_000_000_000;
    const MS: u64 = 1_000_000;

    fn gate(cores: f64) -> EngineGate {
        let g = EngineGate::default();
        g.set(
            EnginePolicy {
                enabled: true,
                cpu_cores: Some(cores),
            },
            0,
        );
        g
    }

    #[test]
    fn unlimited_and_zero_cores_never_throttle_starts() {
        let g = EngineGate::default();
        g.charge(100 * S, 0);
        assert!(!g.throttled(0));
        let z = gate(0.0);
        assert!(z.is_disabled());
        z.charge(100 * S, 0);
        assert!(
            !z.throttled(0),
            "disabled engines drain what is queued; submit refuses new work"
        );
    }

    #[test]
    fn a_fractional_limit_holds_starts_until_cpu_debt_is_repaid_at_the_limit() {
        let g = gate(0.5); // 0.5 CPU-s per second, burst 50 ms
        assert!(!g.throttled(0));
        g.charge(70 * MS, 0); // 20 ms in debt
        assert!(g.throttled(0));
        assert!(
            g.throttled(40 * MS),
            "20 ms refilled: debt repaid exactly, nothing to spend"
        );
        assert!(!g.throttled(50 * MS));
    }

    #[test]
    fn credit_is_capped_at_a_tenth_of_a_second_of_the_limit() {
        let g = gate(0.1); // burst 10 ms
        g.charge(0, 100 * S);
        g.charge(15 * MS, 100 * S);
        assert!(g.throttled(100 * S), "10 s of saved time would have left credit");
    }

    #[test]
    fn sysmon_sees_a_release_once_after_a_start_was_held_back() {
        let g = gate(1.0);
        assert!(!g.released(0), "nobody was held back");
        g.charge(2 * S, 0);
        assert!(g.throttled(0));
        assert!(!g.released(0));
        assert!(g.released(2 * S));
        assert!(!g.released(2 * S));
    }

    #[test]
    fn disabled_flag_follows_the_policy_and_inflight_never_underflows() {
        let g = EngineGate::default();
        g.set(
            EnginePolicy {
                enabled: false,
                cpu_cores: None,
            },
            0,
        );
        assert!(g.is_disabled());
        g.set(EnginePolicy::default(), 0);
        assert!(!g.is_disabled());
        g.ended();
        assert_eq!(g.inflight(), 0);
        g.started();
        g.started();
        g.ended();
        assert_eq!(g.inflight(), 1);
    }
}
