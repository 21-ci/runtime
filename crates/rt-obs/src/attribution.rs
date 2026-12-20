//! Attribution of work a task waits for on other threads.
//!
//! The scheduler meters a task's *guest* CPU as the thread CPU time of its own polls. Work the
//! task starts on host threads (the fair blocking pool: SQL, blob files) runs elsewhere, so it is
//! neither part of a poll's CPU nor safely derived from wall time (the task's wall time also holds
//! the time other tasks ran on its Machine thread). Host code reports what it measured here, and
//! the scheduler reads it per task:
//!
//! * `cpu`: thread CPU time of the host job;
//! * `io_wait`: the job's wall time minus its CPU time (blocked in storage or syscalls);
//! * `queue`: time the job waited for a host thread (contention, neither CPU nor I/O).
//!
//! A scheduler [`enter`]s a task's [`HostAccount`] around each poll; [`charge`] adds to the account
//! entered on the current thread. Outside any scope the CPU is counted in [`unattributed`] so a
//! missing hook is visible instead of silently dropping the time.

use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// Totals of one task's host-side work.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HostTotals {
    pub cpu: Duration,
    pub io_wait: Duration,
    pub queue: Duration,
}

/// Accumulator shared between a task's scheduler record and the polls that report into it.
#[derive(Debug, Default)]
pub struct HostAccount {
    cpu_ns: AtomicU64,
    io_wait_ns: AtomicU64,
    queue_ns: AtomicU64,
}

fn ns(d: Duration) -> u64 {
    d.as_nanos().min(u128::from(u64::MAX)) as u64
}

impl HostAccount {
    pub fn new() -> Arc<Self> {
        Arc::default()
    }

    pub fn add(&self, cpu: Duration, io_wait: Duration, queue: Duration) {
        for (slot, d) in [
            (&self.cpu_ns, cpu),
            (&self.io_wait_ns, io_wait),
            (&self.queue_ns, queue),
        ] {
            if !d.is_zero() {
                let _ = slot.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| Some(v.saturating_add(ns(d))));
            }
        }
    }

    pub fn totals(&self) -> HostTotals {
        HostTotals {
            cpu: Duration::from_nanos(self.cpu_ns.load(Ordering::Relaxed)),
            io_wait: Duration::from_nanos(self.io_wait_ns.load(Ordering::Relaxed)),
            queue: Duration::from_nanos(self.queue_ns.load(Ordering::Relaxed)),
        }
    }
}

thread_local! {
    static CURRENT: RefCell<Option<Arc<HostAccount>>> = const { RefCell::new(None) };
}

static UNATTRIBUTED_CPU_NS: AtomicU64 = AtomicU64::new(0);

/// Restores the previously entered account on drop.
#[must_use = "the account is entered only while the guard lives"]
pub struct Scope {
    prev: Option<Arc<HostAccount>>,
}

/// Make `account` the target of [`charge`] on this thread until the guard drops.
pub fn enter(account: &Arc<HostAccount>) -> Scope {
    Scope {
        prev: CURRENT.with(|c| c.replace(Some(account.clone()))),
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        let prev = self.prev.take();
        CURRENT.with(|c| *c.borrow_mut() = prev);
    }
}

/// Report host-side work of the task being polled on this thread.
pub fn charge(cpu: Duration, io_wait: Duration, queue: Duration) {
    let entered = CURRENT.with(|c| c.borrow().as_ref().map(|a| a.add(cpu, io_wait, queue)).is_some());
    if !entered {
        UNATTRIBUTED_CPU_NS.fetch_add(ns(cpu), Ordering::Relaxed);
    }
}

/// Host CPU reported outside any task poll since process start.
pub fn unattributed() -> Duration {
    Duration::from_nanos(UNATTRIBUTED_CPU_NS.load(Ordering::Relaxed))
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    #[test]
    fn charges_go_to_the_entered_account_and_scopes_nest() {
        let (outer, inner) = (HostAccount::new(), HostAccount::new());
        let g = enter(&outer);
        charge(2 * MS, 3 * MS, 5 * MS);
        {
            let _g2 = enter(&inner);
            charge(7 * MS, Duration::ZERO, Duration::ZERO);
        }
        charge(MS, MS, MS);
        drop(g);
        assert_eq!(
            outer.totals(),
            HostTotals {
                cpu: 3 * MS,
                io_wait: 4 * MS,
                queue: 6 * MS
            }
        );
        assert_eq!(inner.totals().cpu, 7 * MS);
    }

    #[test]
    fn a_charge_outside_any_poll_is_counted_not_attributed() {
        let acc = HostAccount::new();
        let before = unattributed();
        std::thread::spawn(|| charge(4 * MS, MS, MS)).join().expect("thread");
        assert!(unattributed() >= before + 4 * MS);
        assert_eq!(acc.totals(), HostTotals::default());
    }
}
