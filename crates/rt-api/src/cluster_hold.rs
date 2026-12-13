//! Bounded service admission during migration. A timeout never authorizes an old owner to run.
use parking_lot::Mutex;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::watch;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionError {
    Full,
    Timeout,
    Fenced,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Running,
    Holding,
    Fenced,
}
struct State {
    generation: u64,
    mode: Mode,
    active: usize,
    waiting: usize,
}
type WaitObserver = Arc<dyn Fn(i64) + Send + Sync>;

/// One service's routing barrier. The placement authority, not elapsed time, releases it.
pub struct RequestHold {
    state: Mutex<State>,
    changed: watch::Sender<u64>,
    max_waiters: usize,
    wait_observer: OnceLock<WaitObserver>,
}
impl RequestHold {
    pub fn new(generation: u64, max_waiters: usize) -> Arc<Self> {
        let (changed, _) = watch::channel(0);
        Arc::new(Self {
            state: Mutex::new(State {
                generation,
                mode: Mode::Running,
                active: 0,
                waiting: 0,
            }),
            changed,
            max_waiters,
            wait_observer: OnceLock::new(),
        })
    }
    pub fn set_wait_observer(&self, observer: WaitObserver) {
        let _ = self.wait_observer.set(observer);
    }

    /// Background delivery must use the same admission state as HTTP.
    pub fn is_running(&self) -> bool {
        self.state.lock().mode == Mode::Running
    }

    fn wake(&self) {
        self.changed
            .send_modify(|revision| *revision = revision.wrapping_add(1));
    }
    /// Atomically stop new admissions, then wait for already admitted requests to leave.
    pub async fn freeze(&self, generation: u64, timeout: Duration) -> Result<(), AdmissionError> {
        let mut changed = self.changed.subscribe();
        {
            let mut state = self.state.lock();
            if state.generation != generation || state.mode == Mode::Fenced {
                return Err(AdmissionError::Fenced);
            }
            state.mode = Mode::Holding;
        }
        self.wake();
        tokio::time::timeout(timeout, async {
            loop {
                if self.state.lock().active == 0 {
                    return Ok(());
                }
                changed.changed().await.map_err(|_| AdmissionError::Fenced)?;
            }
        })
        .await
        .map_err(|_| AdmissionError::Timeout)?
    }
    /// Commit fencing before acknowledging source freeze. Old generation can never resume.
    pub fn fence(&self, generation: u64) -> Result<(), AdmissionError> {
        let mut state = self.state.lock();
        if state.generation != generation {
            return Err(AdmissionError::Fenced);
        }
        state.mode = Mode::Fenced;
        drop(state);
        self.wake();
        Ok(())
    }
    /// Only an authoritative placement/abort decision may reopen admission.
    pub fn resume(&self, generation: u64) -> Result<(), AdmissionError> {
        let mut state = self.state.lock();
        if generation < state.generation || (generation == state.generation && state.mode == Mode::Fenced) {
            return Err(AdmissionError::Fenced);
        }
        state.generation = generation;
        state.mode = Mode::Running;
        drop(state);
        self.wake();
        Ok(())
    }
    pub async fn admit(
        self: &Arc<Self>,
        generation: u64,
        timeout: Duration,
    ) -> Result<AdmissionPermit, AdmissionError> {
        let mut changed = self.changed.subscribe();
        let mut waiter = None;
        tokio::time::timeout(timeout, async {
            loop {
                {
                    let mut state = self.state.lock();
                    if state.generation != generation || state.mode == Mode::Fenced {
                        return Err(AdmissionError::Fenced);
                    }
                    if state.mode == Mode::Running {
                        state.active += 1;
                        return Ok(AdmissionPermit(self.clone()));
                    }
                    if waiter.is_none() {
                        if state.waiting >= self.max_waiters {
                            return Err(AdmissionError::Full);
                        }
                        state.waiting += 1;
                        if let Some(observer) = self.wait_observer.get() {
                            observer(1);
                        }
                        waiter = Some(Waiter(self.clone()));
                    }
                }
                changed.changed().await.map_err(|_| AdmissionError::Fenced)?;
            }
        })
        .await
        .map_err(|_| AdmissionError::Timeout)?
    }
}
/// Keep until execution finishes (or a streaming response stops executing), not merely its headers.
pub struct AdmissionPermit(Arc<RequestHold>);
impl Drop for AdmissionPermit {
    fn drop(&mut self) {
        self.0.state.lock().active -= 1;
        self.0.wake();
    }
}
struct Waiter(Arc<RequestHold>);
impl Drop for Waiter {
    fn drop(&mut self) {
        self.0.state.lock().waiting -= 1;
        if let Some(observer) = self.0.wait_observer.get() {
            observer(-1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn drains_and_fences_old_generation() {
        let gate = RequestHold::new(4, 2);
        let request = gate.admit(4, Duration::from_secs(1)).await.unwrap();
        assert_eq!(
            gate.freeze(4, Duration::from_millis(1)).await,
            Err(AdmissionError::Timeout)
        );
        drop(request);
        gate.freeze(4, Duration::from_secs(1)).await.unwrap();
        gate.fence(4).unwrap();
        assert_eq!(gate.resume(4), Err(AdmissionError::Fenced));
        assert!(matches!(
            gate.admit(4, Duration::from_secs(1)).await,
            Err(AdmissionError::Fenced)
        ));
        gate.resume(5).unwrap();
        assert!(gate.admit(5, Duration::from_secs(1)).await.is_ok());
        assert!(matches!(
            gate.admit(4, Duration::from_secs(1)).await,
            Err(AdmissionError::Fenced)
        ));
    }
    #[tokio::test]
    async fn bounds_and_cancellation_release_waiters() {
        let gate = RequestHold::new(0, 0);
        gate.freeze(0, Duration::from_secs(1)).await.unwrap();
        assert!(matches!(
            gate.admit(0, Duration::from_secs(1)).await,
            Err(AdmissionError::Full)
        ));
        let gate = RequestHold::new(0, 1);
        gate.freeze(0, Duration::from_secs(1)).await.unwrap();
        assert!(matches!(
            gate.admit(0, Duration::from_millis(1)).await,
            Err(AdmissionError::Timeout)
        ));
        assert_eq!(gate.state.lock().waiting, 0);
        gate.resume(0).unwrap();
        assert!(gate.admit(0, Duration::from_secs(1)).await.is_ok());
    }
}
