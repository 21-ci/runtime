//! Persistent, bounded event-loop lanes. All access is local to the Machine thread.
use super::*;
use crate::interrupt::{MuxInterrupt, WakerCell};
use crate::ops::MuxState;
use std::sync::atomic::Ordering;

pub(super) struct Lane {
    inner: RefCell<Inner>,
    control: Arc<MuxInterrupt>,
    waker: WakerCell,
    poisoned: Cell<bool>,
    closed: Cell<bool>,
    next: Cell<u32>,
    bound: usize,
    id: WarmId,
    finisher: Driver,
}
pub(super) struct MuxHistory(u32);

pub(super) fn was_multiplexed(iso: &Isolate) -> bool {
    iso.runtime.op_state().borrow().has::<MuxHistory>()
}

struct Inner {
    iso: Option<Isolate>,
    requests: HashMap<u32, Request>,
}
struct Request {
    task: TaskId,
    promise: Option<v8::Global<v8::Promise>>,
    handle: HostHandle,
    reason: Arc<parking_lot::Mutex<Option<KillReason>>>,
    deadline: Instant,
    budget: Duration,
    cpu: Rc<Cell<Duration>>,
    _reservation: Option<rt_mem::Reservation>,
}
struct Cancel {
    lane: Rc<Lane>,
    id: u32,
    armed: bool,
}
impl Drop for Cancel {
    fn drop(&mut self) {
        if self.armed {
            let inner = self.lane.inner.borrow();
            if let Some(r) = inner.requests.get(&self.id) {
                *r.reason.lock() = Some(KillReason::Shutdown);
                self.lane.poisoned.set(true);
            }
            drop(inner);
            self.lane.wake();
        }
    }
}

impl Lane {
    pub(super) fn available(
        &self,
        memory_mb: u32,
        env: &Option<Result<Arc<zeroize::Zeroizing<rt_types::EnvBundle>>, ()>>,
    ) -> bool {
        let incoming = match env {
            Some(Ok(env)) => Some(env_hash(env)),
            Some(Err(())) => return false,
            None => None,
        };
        let inner = self.inner.borrow();
        let Some(iso) = inner.iso.as_ref() else { return false };
        if iso.reuse.env_seen.is_some_and(|seen| Some(seen) != incoming) {
            return false;
        }
        let state = iso.runtime.op_state();
        if state.borrow().borrow::<MuxState>().reqs.values().any(|r| match &r.env {
            Some(Ok(env)) => Some(env_hash(env)) != incoming,
            Some(Err(())) => true,
            None => incoming.is_some(),
        }) {
            return false;
        }
        !self.closed.get()
            && !self.poisoned.get()
            && !self.finisher.guard.tripped()
            && !self.control.terminated.load(Ordering::Acquire)
            && self.next.get() != u32::MAX
            && self.finisher.limit_bytes == u64::from(memory_mb) * MIB
            && inner.requests.len() < self.bound
    }
    fn wake(&self) {
        if let Some(w) = self.waker.lock().take() {
            w.wake();
        }
    }
    pub(super) fn new(mut iso: Isolate, finisher: Driver) -> Rc<Self> {
        // The secret is never stored in guest-visible state. IDs monotonically increase for
        // the lifetime of an isolate, including across warm-store round trips.
        let token = uuid::Uuid::new_v4().to_string();
        let next = iso
            .runtime
            .op_state()
            .borrow()
            .try_borrow::<MuxHistory>()
            .map_or(1, |h| h.0);
        iso.runtime.op_state().borrow_mut().put(MuxState {
            token,
            current: 0,
            reqs: HashMap::new(),
        });
        let lane = Rc::new(Self {
            inner: RefCell::new(Inner {
                iso: Some(iso),
                requests: HashMap::new(),
            }),
            control: Arc::new(MuxInterrupt::default()),
            waker: Arc::new(parking_lot::Mutex::new(None)),
            poisoned: Cell::new(false),
            closed: Cell::new(false),
            next: Cell::new(next),
            bound: finisher.cfg.mux_max_requests as usize,
            id: finisher.warm_id.expect("mux requires reuse"),
            finisher,
        });
        lane.finisher
            .shared
            .borrow_mut()
            .lanes
            .entry(lane.id)
            .or_default()
            .push(lane.clone());
        lane
    }
    pub(super) fn spawn(self: &Rc<Self>) {
        let lane = self.clone();
        tokio::task::spawn_local(async move {
            let mut sleep = Box::pin(tokio::time::sleep(Duration::ZERO));
            poll_fn(|cx| {
                *lane.waker.lock() = Some(cx.waker().clone());
                let done = lane.poll(cx);
                if done {
                    return Poll::Ready(());
                }
                let deadline = lane.inner.borrow().requests.values().map(|r| r.deadline).min();
                if let Some(deadline) = deadline {
                    sleep.as_mut().reset(tokio::time::Instant::from_std(deadline));
                    if sleep.as_mut().poll(cx).is_ready() {
                        cx.waker().wake_by_ref();
                    }
                }
                Poll::Pending
            })
            .await;
            lane.retire();
        });
    }
    pub(super) async fn invoke(
        self: Rc<Self>,
        mut payload: Value,
        body: Option<Body>,
        spec: &TaskSpec,
        task: TaskId,
        handle: HostHandle,
        env: Option<Result<Arc<zeroize::Zeroizing<rt_types::EnvBundle>>, ()>>,
        reservation: Option<rt_mem::Reservation>,
        deadline: Instant,
        started: Instant,
    ) -> Outcome {
        let (tx, rx) = oneshot::channel();
        let cpu = Rc::new(Cell::new(Duration::ZERO));
        let id = self.next.get();
        self.next.set(id + 1);
        self.inner
            .borrow()
            .iso
            .as_ref()
            .expect("open lane")
            .runtime
            .op_state()
            .borrow_mut()
            .put(MuxHistory(id + 1));
        {
            let mut inner = self.inner.borrow_mut();
            let iso = inner.iso.as_mut().expect("open lane");
            iso.reuse.record_use(Instant::now());
            let state = iso.runtime.op_state();
            let token = {
                let mut s = state.borrow_mut();
                let mux = s.borrow_mut::<MuxState>();
                mux.current = id;
                mux.reqs.insert(
                    id,
                    TaskOps {
                        host: handle.clone(),
                        task,
                        env,
                        env_read: false,
                        deadline,
                        head_tx: Some(tx),
                        body_tx: None,
                        streamed: 0,
                        max_stream: spec.limits.max_response_stream_bytes,
                        handles: Default::default(),
                    },
                );
                let token = s.borrow::<MuxState>().token.clone();
                if let Some(body) = body {
                    let rid = add_request_body(&mut s, body, spec.limits.max_request_body_bytes);
                    payload["request"]["bodyRid"] = json!(rid);
                }
                token
            };
            let reason = self.finisher.interrupter.register_mux(
                task,
                iso.handle.clone(),
                self.control.clone(),
                self.waker.clone(),
            );
            let guard = self.finisher.guard.clone();
            guard.reset(spec.limits.cpu);
            guard.activate();
            self.control.polling.store(true, Ordering::Release);
            if reason.lock().is_some() {
                self.control.terminated.store(true, Ordering::Release);
                iso.handle.terminate_execution();
            }
            guard.begin_poll();
            let result = {
                let _entered = iso.enter();
                iso.runtime.execute_script(
                    "[rt:mux]",
                    format!("globalThis.__rt.muxStart({}, {id}, {payload})", json!(token)),
                )
            };
            guard.end_poll();
            self.control.polling.store(false, Ordering::Release);
            cpu.set(guard.used());
            let promise = match result {
                Ok(value) => {
                    let _entered = iso.enter();
                    deno_core::scope!(scope, &mut iso.runtime);
                    let value = v8::Local::new(scope, value);
                    let promise = v8::Local::<v8::Promise>::try_from(value).expect("muxStart returns a promise");
                    Some(v8::Global::new(scope, promise))
                }
                Err(_) => {
                    self.poisoned.set(true);
                    self.control.terminated.store(true, Ordering::Release);
                    None
                }
            };
            inner.requests.insert(
                id,
                Request {
                    task,
                    promise,
                    handle,
                    reason,
                    deadline,
                    budget: spec.limits.cpu,
                    cpu: cpu.clone(),
                    _reservation: reservation,
                },
            );
        }
        self.wake();
        let mut cancel = Cancel {
            lane: self.clone(),
            id,
            armed: true,
        };
        let init = started.elapsed();
        let head = rx.await;
        cancel.armed = false;
        match head {
            Ok(Head::Ok { status, headers, body }) => {
                let mut reply = Reply::new(status, body);
                reply.headers = headers;
                reply.timings = TaskTimings {
                    init,
                    exec: started.elapsed().saturating_sub(init),
                    cpu: cpu.get(),
                    ..Default::default()
                };
                Outcome::Ok(reply)
            }
            Ok(Head::Killed(reason)) => Outcome::Killed(reason),
            _ => Outcome::GuestError,
        }
    }
    fn poll(&self, cx: &mut std::task::Context<'_>) -> bool {
        let mut inner = self.inner.borrow_mut();
        let Inner { iso, requests } = &mut *inner;
        let iso = iso.as_mut().expect("open lane");
        let guard = &self.finisher.guard;
        let state = iso.runtime.op_state();
        let mut ended = Vec::new();
        let terminated = self.control.terminated.load(Ordering::Acquire) || guard.tripped() || iso.oom();
        let global_reason = if iso.oom() {
            KillReason::Oom
        } else if guard.tripped() {
            KillReason::CpuLimit
        } else {
            requests
                .values()
                .find_map(|r| *r.reason.lock())
                .unwrap_or(KillReason::Shutdown)
        };
        for (&id, r) in requests.iter() {
            let reason = *r.reason.lock();
            if terminated {
                ended.push((id, Ended::Killed(global_reason)));
            } else if let Some(reason) = reason {
                ended.push((id, Ended::Killed(reason)));
            } else if Instant::now() >= r.deadline {
                ended.push((id, Ended::Killed(KillReason::WallTimeout)));
            }
        }
        for (id, outcome) in ended.drain(..) {
            self.finish(iso, requests, id, outcome);
        }
        if requests.is_empty() {
            self.closed.set(true);
            return true;
        }
        let remaining = requests
            .values()
            .map(|r| r.budget.saturating_sub(r.cpu.get() + r.handle.host_cpu()))
            .min()
            .unwrap();
        guard.reset(remaining);
        self.control.polling.store(true, Ordering::Release);
        if requests.values().any(|r| r.reason.lock().is_some()) {
            // A parked kill raced the transition into JS. Do not start another synchronous
            // turn; process its individual cancellation on the next poll instead.
            self.control.polling.store(false, Ordering::Release);
            cx.waker().wake_by_ref();
            return false;
        }
        guard.begin_poll();
        let loop_result = {
            let _entered = iso.enter();
            advance_clock(&state);
            iso.tasks.0.set_waker(cx.waker());
            iso.tasks.0.run_pending();
            iso.runtime.poll_event_loop(cx, PollEventLoopOptions::default())
        };
        guard.end_poll();
        self.control.polling.store(false, Ordering::Release);
        let share = guard.used() / requests.len() as u32;
        for r in requests.values() {
            r.cpu.set(r.cpu.get() + share);
        }
        let memory_ok = {
            let _entered = iso.enter();
            deno_core::scope!(scope, &mut iso.runtime);
            iso.mem.0.check(scope)
        };
        let killed = guard.tripped() || !memory_ok || self.control.terminated.load(Ordering::Acquire);
        if killed {
            let reason = if !memory_ok {
                KillReason::Oom
            } else if guard.tripped() {
                KillReason::CpuLimit
            } else {
                global_reason
            };
            ended.extend(requests.keys().map(|&id| (id, Ended::Killed(reason))));
        } else {
            let _entered = iso.enter();
            deno_core::scope!(scope, &mut iso.runtime);
            for (&id, r) in requests.iter() {
                if r.cpu.get() + r.handle.host_cpu() > r.budget {
                    ended.push((id, Ended::Killed(KillReason::CpuLimit)));
                    continue;
                }
                let Some(promise) = &r.promise else { continue };
                let promise = v8::Local::new(scope, promise);
                match promise.state() {
                    v8::PromiseState::Fulfilled => ended.push((
                        id,
                        Ended::Done {
                            clean: promise.result(scope).is_true(),
                        },
                    )),
                    v8::PromiseState::Rejected => {
                        promise.mark_as_handled();
                        ended.push((id, Ended::GuestError(promise.result(scope).to_rust_string_lossy(scope))));
                    }
                    v8::PromiseState::Pending => {
                        // A bare unresolved promise has no event-loop work. It still belongs
                        // to its invocation until cancellation/deadline, not to its sibling.
                        if let Poll::Ready(Err(error)) = &loop_result {
                            ended.push((id, Ended::GuestError(error.to_string())));
                        }
                    }
                }
            }
        }
        for (id, outcome) in ended {
            self.finish(iso, requests, id, outcome);
        }
        if requests.is_empty() {
            self.closed.set(true);
            true
        } else {
            false
        }
    }
    fn finish(&self, iso: &mut Isolate, requests: &mut HashMap<u32, Request>, id: u32, ended: Ended) {
        let Some(r) = requests.remove(&id) else { return };
        self.finisher.interrupter.unregister(r.task);
        r.handle.release_locks();
        r.handle.charge_cpu(r.cpu.get());
        if !matches!(ended, Ended::Done { clean: true }) {
            self.poisoned.set(true);
        }
        let state = iso.runtime.op_state();
        if !iso.handle.is_execution_terminating() && !self.finisher.guard.tripped() {
            let token = state.borrow().borrow::<MuxState>().token.clone();
            let _entered = iso.enter();
            self.control.polling.store(true, Ordering::Release);
            self.finisher.guard.begin_poll();
            let _ = iso.runtime.execute_script(
                "[rt:mux-cancel]",
                format!("globalThis.__rt.muxCancel({}, {id})", json!(token)),
            );
            self.finisher.guard.end_poll();
            self.control.polling.store(false, Ordering::Release);
        }
        let mut s = state.borrow_mut();
        if let Some(mut t) = crate::ops::cleanup_mux_request(&mut s, id) {
            if let (true, Some(Ok(env))) = (t.env_read, &t.env) {
                iso.reuse.env_seen = Some(env_hash(env));
            }
            if let Some(tx) = t.head_tx.take() {
                self.poisoned.set(true);
                let _ = tx.send(match &ended {
                    Ended::Killed(reason) => Head::Killed(*reason),
                    _ => Head::Failed,
                });
            }
            if let (Some(sender), Some(reason)) = (t.body_tx.take(), abort_reason(&ended)) {
                tokio::task::spawn_local(async move { sender.abort(BodyError::Aborted(reason)).await });
            }
        }
    }
    fn retire(&self) {
        let mut iso = self.inner.borrow_mut().iso.take().expect("lane retired once");
        {
            let mut shared = self.finisher.shared.borrow_mut();
            if let Some(lanes) = shared.lanes.get_mut(&self.id) {
                lanes.retain(|l| !std::ptr::eq(l.as_ref(), self));
            }
            if shared.lanes.get(&self.id).is_some_and(Vec::is_empty) {
                shared.lanes.remove(&self.id);
            }
        }
        let state = iso.runtime.op_state();
        state.borrow_mut().try_take::<MuxState>();
        let clean = if self.next.get() == u32::MAX
            || self.poisoned.get()
            || self.control.terminated.load(Ordering::Acquire)
            || self.finisher.guard.tripped()
        {
            false
        } else {
            let _entered = iso.enter();
            self.finisher.guard.begin_poll();
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            let result = iso.runtime.poll_event_loop(&mut cx, PollEventLoopOptions::default());
            self.finisher.guard.end_poll();
            matches!(result, Poll::Ready(Ok(()))) && !iso.tasks.0.has_pending()
        };
        self.finisher.guard.deactivate();
        iso.loader.flush_cache_stats(self.finisher.metrics.as_deref());
        if clean && self.finisher.keep(&mut iso, &state).is_ok() {
            self.finisher.park(self.id, iso);
        } else {
            dispose_later(&self.finisher.shared, self.finisher.cfg.dispose_backlog, iso);
        }
    }
}
