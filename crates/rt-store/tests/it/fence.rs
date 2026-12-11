//! Epoch fence (cluster phase 0+1, contract "rt-store"): a store write handle consults the fence
//! in cluster mode. `observe(e)` raises the floor to the highest epoch seen, `check(e)` rejects
//! any epoch below the floor. A deposed leader (lower epoch) must never pass the check again.

use rt_store::{EpochFence, FenceError};
use rt_types::cluster::Epoch;

#[test]
fn fence_starts_open_for_any_epoch() {
    let fence = EpochFence::new();
    assert!(fence.check(Epoch(0)).is_ok());
    assert!(fence.check(Epoch(1)).is_ok());
}

#[test]
fn fence_rejects_epoch_below_observed_and_accepts_equal_or_higher() {
    let fence = EpochFence::new();
    fence.observe(Epoch(5));

    assert!(matches!(fence.check(Epoch(4)), Err(FenceError { .. })));
    assert!(fence.check(Epoch(5)).is_ok());
    assert!(fence.check(Epoch(6)).is_ok());
}

#[test]
fn fence_floor_never_moves_backwards() {
    let fence = EpochFence::new();
    fence.observe(Epoch(7));
    // A stale observation must not lower the floor: the deposed leader stays fenced.
    fence.observe(Epoch(3));

    assert!(fence.check(Epoch(3)).is_err());
    assert!(fence.check(Epoch(6)).is_err());
    assert!(fence.check(Epoch(7)).is_ok());
}

#[test]
fn fence_observe_is_order_independent_under_concurrency() {
    let fence = std::sync::Arc::new(EpochFence::new());
    let handles: Vec<_> = (1..=100u64)
        .rev()
        .map(|e| {
            let f = fence.clone();
            std::thread::spawn(move || f.observe(Epoch(e)))
        })
        .collect();
    for h in handles {
        h.join().expect("observer thread");
    }

    assert!(
        fence.check(Epoch(99)).is_err(),
        "floor must be the maximum observed epoch"
    );
    assert!(fence.check(Epoch(100)).is_ok());
}
