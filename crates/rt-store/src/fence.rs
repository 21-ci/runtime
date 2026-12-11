//! Epoch fence (cluster): the highest leader epoch this node has seen. A store write handle in
//! cluster mode checks its own epoch against it; a deposed leader (lower epoch) never passes again.

use std::sync::atomic::{AtomicU64, Ordering};

use rt_types::cluster::Epoch;

/// `check(epoch)` failed: `floor` is the highest epoch observed so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("epoch {} is fenced: epoch {} has been observed", .epoch.0, .floor.0)]
pub struct FenceError {
    pub epoch: Epoch,
    pub floor: Epoch,
}

/// Monotonic floor of observed epochs.
#[derive(Debug, Default)]
pub struct EpochFence(AtomicU64);

impl EpochFence {
    pub fn new() -> Self {
        Self::default()
    }

    /// Raise the floor to `epoch` if it is higher; never lowers it.
    pub fn observe(&self, epoch: Epoch) {
        self.0.fetch_max(epoch.0, Ordering::AcqRel);
    }

    /// The highest epoch observed.
    pub fn floor(&self) -> Epoch {
        Epoch(self.0.load(Ordering::Acquire))
    }

    /// `Ok` when `epoch` is at or above the floor.
    pub fn check(&self, epoch: Epoch) -> Result<(), FenceError> {
        let floor = self.floor();
        if epoch < floor {
            return Err(FenceError { epoch, floor });
        }
        Ok(())
    }
}
