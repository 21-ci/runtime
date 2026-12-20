//! Ops behind the bootstrap JS (`js/bootstrap.js`): log, clock, env, response channel, `fetch`
//! through the egress guard, and the `std:kv|sql|blob|queue|services|platform` capabilities.
//! Every host call goes through the per-task [`HostHandle`] kept in `OpState` ([`TaskOps`]).

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use deno_core::convert::OptionNull;
use deno_core::{op2, v8, CancelFuture, CancelHandle, JsBuffer, OpState, Resource, ResourceId, ToV8};
use deno_error::JsErrorBox;
use futures_util::StreamExt;
use rt_host::{CallError, EnqueueOpts, HostError, HostHandle, Request, Response};
use rt_obs::LogLevel;
use rt_store::{BatchMode, BlobListOptions, BlobMeta, KvListOptions, KvValue, SqlStatement, SqlTx, ValueTag};
use rt_types::{Body, BodyError, BodySender, EnvBundle, KillReason, TaskId};
use serde::{Deserialize, Serialize};
use tokio::sync::{oneshot, Mutex};
use zeroize::Zeroizing;

use crate::buffers::{js_object, js_string, JsBytes};
use crate::clock::ClockState;
use crate::memory::MemAccount;
use crate::v8sql::{ArgsV8, SqlResultV8, SqlResultsV8, StmtsV8};

/// What the guest's response head turned into.
pub enum Head {
    Ok {
        status: http::StatusCode,
        headers: http::HeaderMap,
        body: Body,
    },
    /// The handler threw before producing a response.
    Failed,
    /// The runtime stopped the task (CPU / memory / wall limit) before a response existed.
    Killed(KillReason),
}

/// Per-task state read by the ops.
pub struct TaskOps {
    pub host: HostHandle,
    pub task: TaskId,
    /// `Deno.env`: prefetched before dispatch when the code may read it (the executor awaits
    /// it, B2.1 caches make that cheap), else fetched on the guest's first read. `None` = not
    /// fetched yet, `Some(Err(()))` = the fetch failed (reads throw `env_unavailable`). See
    /// [`env_of`].
    pub env: Option<Result<Arc<Zeroizing<EnvBundle>>, ()>>,
    /// The guest read `Deno.env` in this task (a reused isolate may hold the values, D-A4).
    pub env_read: bool,
    /// Task deadline: bounds the (rare) blocking wait of a cold env fetch.
    pub deadline: Instant,
    pub head_tx: Option<oneshot::Sender<Head>>,
    pub body_tx: Option<BodySender>,
    pub streamed: u64,
    pub max_stream: u64,
    /// Facades cached for this task only (see [`crate::fast_ops::Handles`]).
    pub handles: crate::fast_ops::Handles,
}

/// A multiplexed isolate (`mux.rs`): several requests share it, each with its own [`TaskOps`].
/// The running request is named by `current`, which the guest's op wrappers set (`op_rt_ctx`)
/// from the request id kept in the async context (V8 continuation-preserved data, so it follows
/// promises, timers and host-op continuations). An id that is not in `reqs` (a finished or
/// cancelled request's leftover callback, or no request) gets no task context at all: its ops
/// fail with `no_task_context`, never another request's state.
pub struct MuxState {
    /// Secret of this lane: only the executor's dispatch script knows it, so guest code cannot
    /// start a request of its own (`op_rt_mux_check`).
    pub token: String,
    pub current: u32,
    pub reqs: std::collections::HashMap<u32, TaskOps>,
}

/// The [`TaskOps`] of the request the running op belongs to (serial isolates: the task's).
pub fn task_ops(state: &OpState) -> Option<&TaskOps> {
    match state.try_borrow::<MuxState>() {
        Some(m) => m.reqs.get(&m.current),
        None => state.try_borrow::<TaskOps>(),
    }
}

pub fn task_ops_mut(state: &mut OpState) -> Option<&mut TaskOps> {
    if state.has::<MuxState>() {
        let m = state.borrow_mut::<MuxState>();
        let id = m.current;
        return m.reqs.get_mut(&id);
    }
    state.try_borrow_mut::<TaskOps>()
}

/// Guest op wrappers: the request id of the running continuation (0 = none).
#[op2(fast)]
pub fn op_rt_ctx(state: &mut OpState, #[smi] id: u32) {
    if let Some(m) = state.try_borrow_mut::<MuxState>() {
        m.current = if id != 0 && m.reqs.contains_key(&id) { id } else { 0 };
    }
}

/// Whether `token` is this isolate's lane secret (an isolate that is not multiplexed has none).
#[op2(fast)]
pub fn op_rt_mux_check(state: &mut OpState, #[string] token: &str, #[smi] id: u32) -> bool {
    state
        .try_borrow::<MuxState>()
        .is_some_and(|m| m.token == token && id != 0 && m.reqs.contains_key(&id))
}

/// Resource ownership is separate from `MuxState` so the serial path needs no allocation.
#[derive(Default)]
struct MuxResources(std::collections::HashMap<ResourceId, u32>);

/// Capture before an async operation; never read `current` again after an await.
pub fn resource_scope(state: &OpState) -> Result<Option<u32>, JsErrorBox> {
    match state.try_borrow::<MuxState>() {
        Some(m) if m.current != 0 && m.reqs.contains_key(&m.current) => Ok(Some(m.current)),
        Some(_) => Err(code_err("no_task_context")),
        None => Ok(None),
    }
}

pub fn add_scoped_resource<R: Resource>(
    state: &mut OpState,
    scope: Option<u32>,
    resource: R,
) -> Result<ResourceId, JsErrorBox> {
    if let Some(id) = scope {
        if !state.try_borrow::<MuxState>().is_some_and(|m| m.reqs.contains_key(&id)) {
            Rc::new(resource).close();
            return Err(code_err("no_task_context"));
        }
        if !state.has::<MuxResources>() {
            state.put(MuxResources::default());
        }
        let rid = state.resource_table.add(resource);
        state.borrow_mut::<MuxResources>().0.insert(rid, id);
        Ok(rid)
    } else if state.has::<MuxState>() {
        Rc::new(resource).close();
        Err(code_err("no_task_context"))
    } else {
        Ok(state.resource_table.add(resource))
    }
}

fn check_resource_scope(state: &OpState, rid: ResourceId) -> Result<(), JsErrorBox> {
    if let Some(id) = resource_scope(state)? {
        if state.try_borrow::<MuxResources>().and_then(|r| r.0.get(&rid)) != Some(&id) {
            return Err(code_err("bad_resource"));
        }
    }
    Ok(())
}

pub fn get_scoped_resource<R: Resource>(state: &OpState, rid: ResourceId) -> Result<Rc<R>, JsErrorBox> {
    check_resource_scope(state, rid)?;
    state.resource_table.get::<R>(rid).map_err(|_| code_err("bad_resource"))
}

pub fn take_scoped_resource<R: Resource>(state: &mut OpState, rid: ResourceId) -> Result<Rc<R>, JsErrorBox> {
    check_resource_scope(state, rid)?;
    let res = state
        .resource_table
        .take::<R>(rid)
        .map_err(|_| code_err("bad_resource"))?;
    if let Some(owners) = state.try_borrow_mut::<MuxResources>() {
        owners.0.remove(&rid);
    }
    Ok(res)
}

/// Keep ownership registered across finalization so request cleanup can still cancel it.
/// `begin` claims exclusive finalization synchronously; a rejected duplicate leaves the owner intact.
pub async fn finalize_scoped_resource<R, F, Fut>(
    state: Rc<RefCell<OpState>>,
    rid: ResourceId,
    begin: F,
) -> Result<(), JsErrorBox>
where
    R: Resource,
    F: FnOnce(Rc<R>) -> Result<Fut, JsErrorBox>,
    Fut: Future<Output = Result<(), JsErrorBox>>,
{
    let resource = get_scoped_resource::<R>(&state.borrow(), rid)?;
    let pending = begin(resource.clone())?;
    let result = pending.await;
    // The continuation's ambient current request may now be a sibling. Match the actual
    // resource instead; cancellation may already have removed it while this future waited.
    let mut state = state.borrow_mut();
    if state
        .resource_table
        .get::<R>(rid)
        .is_ok_and(|r| Rc::ptr_eq(&r, &resource))
    {
        let resource = state.resource_table.take::<R>(rid).expect("matched resource");
        if let Some(owners) = state.try_borrow_mut::<MuxResources>() {
            owners.0.remove(&rid);
        }
        resource.close();
    }
    result
}

/// Called by the lane after JS completion or cancellation. Never closes a sibling's resources.
pub fn cleanup_mux_request(state: &mut OpState, id: u32) -> Option<TaskOps> {
    let task = state.try_borrow_mut::<MuxState>()?.reqs.remove(&id);
    if state.borrow::<MuxState>().current == id {
        state.borrow_mut::<MuxState>().current = 0;
    }
    let owned: Vec<_> = state
        .try_borrow::<MuxResources>()
        .map(|r| {
            r.0.iter()
                .filter_map(|(&rid, &owner)| (owner == id).then_some(rid))
                .collect()
        })
        .unwrap_or_default();
    for rid in owned {
        state.borrow_mut::<MuxResources>().0.remove(&rid);
        if let Ok(resource) = state.resource_table.take_any(rid) {
            resource.close();
        }
    }
    task
}

fn host_of(state: &Rc<RefCell<OpState>>) -> Result<HostHandle, JsErrorBox> {
    task_ops(&state.borrow())
        .map(|t| t.host.clone())
        .ok_or_else(|| JsErrorBox::generic("no_task_context"))
}

fn scoped_kv(state: &Rc<RefCell<OpState>>) -> Result<rt_host::KvFacade, JsErrorBox> {
    let mut s = state.borrow_mut();
    let t = task_ops_mut(&mut s).ok_or_else(|| JsErrorBox::generic("no_task_context"))?;
    Ok(t.handles.kv(&t.host))
}

fn scoped_sql(state: &Rc<RefCell<OpState>>) -> Result<rt_host::SqlFacade, JsErrorBox> {
    let mut s = state.borrow_mut();
    let t = task_ops_mut(&mut s).ok_or_else(|| JsErrorBox::generic("no_task_context"))?;
    Ok(t.handles.sql(&t.host))
}

fn host_err(e: HostError) -> JsErrorBox {
    JsErrorBox::new("Error", e.code)
}

fn code_err(code: &'static str) -> JsErrorBox {
    JsErrorBox::new("Error", code)
}

/// A KV list cursor is opaque to guests and carries the store's exact key bytes as hex: a key that
/// is not UTF-8 must round-trip, or the next page would start from a different key.
fn cursor_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn cursor_decode(s: &str) -> Result<Vec<u8>, JsErrorBox> {
    let digits = s.as_bytes();
    if !digits.len().is_multiple_of(2) {
        return Err(code_err("validation_failed"));
    }
    digits
        .chunks(2)
        .map(|p| match ((p[0] as char).to_digit(16), (p[1] as char).to_digit(16)) {
            (Some(hi), Some(lo)) => Ok((hi * 16 + lo) as u8),
            _ => Err(code_err("validation_failed")),
        })
        .collect()
}

// ---------------------------------------------------------------------------------------------
// log / clock / env
// ---------------------------------------------------------------------------------------------

pub const LEVEL_DEBUG: u32 = 0;
pub const LEVEL_INFO: u32 = 1;
pub const LEVEL_WARN: u32 = 2;
pub const LEVEL_ERROR: u32 = 3;

fn level_of(l: u32) -> LogLevel {
    match l {
        LEVEL_DEBUG => LogLevel::Debug,
        LEVEL_INFO => LogLevel::Info,
        LEVEL_WARN => LogLevel::Warn,
        _ => LogLevel::Error,
    }
}

/// `console.*` -> task log (the host handle bounds it by `limits.max_log_lines` and counts drops).
#[op2(fast)]
pub fn op_rt_log(state: &mut OpState, #[smi] level: u32, #[string] msg: &str) {
    let Some(t) = task_ops(state) else { return };
    t.host.log(level_of(level), msg.trim_end_matches('\n').to_string());
}

/// `std:log` with fields: `fields` is the JSON object text, empty for none. A refused object throws
/// `validation_failed` and writes no record (the caps are `rt_obs::MAX_LOG_FIELDS` / `_BYTES`).
#[op2(fast)]
pub fn op_rt_log_fields(
    state: &mut OpState,
    #[smi] level: u32,
    #[string] msg: &str,
    #[string] fields: &str,
) -> Result<(), JsErrorBox> {
    let Some(t) = task_ops(state) else {
        return Ok(());
    };
    let (level, msg) = (level_of(level), msg.trim_end_matches('\n').to_string());
    if fields.is_empty() {
        t.host.log(level, msg);
        return Ok(());
    }
    t.host.log_fields(level, msg, fields).map_err(host_err)
}

#[op2(fast)]
pub fn op_rt_now(state: &mut OpState) -> f64 {
    state.try_borrow::<ClockState>().map_or(0.0, ClockState::now_ms)
}

#[op2(fast)]
pub fn op_rt_perf_now(state: &mut OpState) -> f64 {
    state.try_borrow::<ClockState>().map_or(0.0, ClockState::perf_ms)
}

/// Upper bound on how long a cold env fetch may block the Machine thread (see [`env_of`]).
pub const ENV_FETCH_MAX_WAIT: Duration = Duration::from_secs(2);

/// The task's env bundle for a `Deno.env` read.
///
/// Normally prefetched: the executor awaits `HostHandle::env` before dispatch whenever the code
/// mentions `Deno` (`DenoPrepared::may_read_env`). Only code that reaches `Deno.env` some other
/// way gets here without it: `Deno.env.get` is synchronous, so this op then parks the Machine
/// thread until the fetch resolves, at most [`ENV_FETCH_MAX_WAIT`] and never past the deadline (a
/// fetch that needs this thread's own runtime cannot finish meanwhile). A failed or timed-out
/// fetch throws `env_unavailable`: the guest never mistakes it for an empty env.
pub(crate) fn env_of(state: &mut OpState) -> Result<Option<Arc<Zeroizing<EnvBundle>>>, JsErrorBox> {
    let Some(t) = task_ops_mut(state) else {
        return Ok(None);
    };
    if t.env.is_none() {
        let until = t.deadline.min(Instant::now() + ENV_FETCH_MAX_WAIT);
        let fetched = block_until(t.host.env(), until).and_then(Result::ok);
        if fetched.is_none() {
            tracing::warn!(task = %t.task, "env fetch failed or timed out: Deno.env throws env_unavailable");
        }
        t.env = Some(fetched.ok_or(()));
    }
    t.env_read = true;
    match t.env.clone() {
        Some(Ok(env)) => Ok(Some(env)),
        _ => Err(code_err("env_unavailable")),
    }
}

struct UnparkThread(std::thread::Thread);

impl std::task::Wake for UnparkThread {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

/// Drive `fut` on this thread until it resolves or `until` passes (`None`). Only for futures whose
/// progress does not depend on this thread's runtime (timers, I/O, local tasks): their wakers are
/// called from other threads.
fn block_until<F: std::future::Future>(fut: F, until: Instant) -> Option<F::Output> {
    let waker = std::task::Waker::from(Arc::new(UnparkThread(std::thread::current())));
    let mut cx = std::task::Context::from_waker(&waker);
    let mut fut = std::pin::pin!(fut);
    loop {
        if let std::task::Poll::Ready(v) = fut.as_mut().poll(&mut cx) {
            return Some(v);
        }
        let now = Instant::now();
        if now >= until {
            return None;
        }
        std::thread::park_timeout(until - now);
    }
}

#[op2]
#[serde]
pub fn op_rt_env_all(state: &mut OpState) -> Result<Vec<(String, String)>, JsErrorBox> {
    let Some(env) = env_of(state)? else {
        return Ok(Vec::new());
    };
    Ok(env.env.iter().chain(env.secrets.iter()).cloned().collect())
}

/// Count a `WebAssembly.Memory` the guest can reach against the task's memory limit (B5.1; the
/// bootstrap's WebAssembly wrappers call it once per memory). Anything else is ignored.
#[op2(fast)]
pub fn op_rt_wasm_track<'a>(
    scope: &mut v8::PinScope<'a, '_>,
    state: Rc<RefCell<OpState>>,
    memory: v8::Local<'a, v8::Value>,
) {
    let Ok(memory) = v8::Local::<v8::WasmMemoryObject>::try_from(memory) else {
        return;
    };
    let account = state.borrow().try_borrow::<Arc<MemAccount>>().cloned();
    if let Some(account) = account {
        account.track_wasm(v8::Weak::new(scope, memory));
    }
}

/// May a resizable `ArrayBuffer` grow by `bytes` (D-A2)? It commits memory without the
/// allocator, so the bootstrap's `ArrayBuffer` wrappers ask before every growth (construction,
/// `resize`, `transfer`); `false` = the guest gets a `RangeError`.
#[op2(fast)]
pub fn op_rt_mem_admit<'a>(scope: &mut v8::PinScope<'a, '_>, state: Rc<RefCell<OpState>>, bytes: f64) -> bool {
    let account = state.borrow().try_borrow::<Arc<MemAccount>>().cloned();
    let bytes = if bytes.is_finite() && bytes > 0.0 {
        bytes as u64
    } else {
        0
    };
    account.is_none_or(|a| a.admit_growth(scope, bytes))
}

// ---------------------------------------------------------------------------------------------
// response channel (head first, then bounded body chunks)
// ---------------------------------------------------------------------------------------------

/// Sample the task's memory now (B5.1): `true` = over `limits.memory_mb` (the account is `oom`,
/// the driver terminates the task). Checked before a response head leaves, so a task that grew
/// past its limit right before responding is not reported as a success.
fn memory_over(scope: &mut v8::PinScope<'_, '_>, state: &Rc<RefCell<OpState>>) -> bool {
    let account = state.borrow().try_borrow::<Arc<MemAccount>>().cloned();
    account.is_some_and(|a| a.oom() || !a.check(scope))
}

/// Most headers a guest response may carry; more is a guest error (`502`).
pub const MAX_RESPONSE_HEADERS: usize = 256;
/// Most bytes of header names and values a guest response may carry.
pub const MAX_RESPONSE_HEADER_BYTES: usize = 256 * 1024;

#[op2]
pub fn op_rt_respond<'a>(
    scope: &mut v8::PinScope<'a, '_>,
    state: Rc<RefCell<OpState>>,
    #[smi] status: u32,
    #[serde] headers: Vec<(String, String)>,
) {
    let oom = memory_over(scope, &state);
    let mut state = state.borrow_mut();
    let Some(t) = task_ops_mut(&mut state) else {
        return;
    };
    let Some(tx) = t.head_tx.take() else { return };
    if oom {
        let _ = tx.send(Head::Killed(KillReason::Oom));
        return;
    }
    let status = u16::try_from(status)
        .ok()
        .and_then(|s| http::StatusCode::from_u16(s).ok());
    let Some(status) = status else {
        let _ = tx.send(Head::Failed);
        return;
    };
    // `HeaderMap::append` panics past its capacity (~24k names), and a panic in an op aborts the
    // node: cap the count and the size first (security review pass 2).
    let bytes: usize = headers.iter().map(|(k, v)| k.len() + v.len()).sum();
    if headers.len() > MAX_RESPONSE_HEADERS || bytes > MAX_RESPONSE_HEADER_BYTES {
        t.host.log(
            LogLevel::Error,
            format!("response refused: at most {MAX_RESPONSE_HEADERS} headers and {MAX_RESPONSE_HEADER_BYTES} bytes of them"),
        );
        let _ = tx.send(Head::Failed);
        return;
    }
    // At most MAX_RESPONSE_HEADERS entries (checked above), far below the map's capacity: `append`
    // cannot overflow. Names and values the HTTP types refuse are dropped.
    let mut map = http::HeaderMap::with_capacity(headers.len());
    let valid = headers.iter().filter_map(|(k, v)| {
        Some((
            http::HeaderName::from_bytes(k.as_bytes()).ok()?,
            http::HeaderValue::from_str(v).ok()?,
        ))
    });
    for (name, val) in valid {
        map.append(name, val);
    }
    let (sender, body) = rt_types::body_channel(4);
    t.body_tx = Some(sender);
    let _ = tx.send(Head::Ok {
        status,
        headers: map,
        body,
    });
}

#[op2(fast)]
pub fn op_rt_fail<'a>(scope: &mut v8::PinScope<'a, '_>, state: Rc<RefCell<OpState>>, #[string] msg: String) {
    // Over the memory limit, or an unhandled `RangeError` of an `ArrayBuffer` refused over it
    // (`502 oom`), rather than a failure of the guest's own.
    let oom = memory_over(scope, &state)
        || state
            .borrow()
            .try_borrow::<Arc<MemAccount>>()
            .is_some_and(|m| m.buffers_refused());
    let mut state = state.borrow_mut();
    let Some(t) = task_ops_mut(&mut state) else {
        return;
    };
    t.host.log(LogLevel::Error, msg.clone());
    if let Some(tx) = t.head_tx.take() {
        let _ = tx.send(if oom {
            Head::Killed(KillReason::Oom)
        } else {
            Head::Failed
        });
    } else if let Some(sender) = t.body_tx.take() {
        tokio::task::spawn_local(async move { sender.abort(BodyError::Aborted("guest_error".into())).await });
    } // LCOV_EXCL_LINE: JS answers (`respond`) before it can fail, and a failure ends the task
}

#[op2]
pub async fn op_rt_resp_chunk(state: Rc<RefCell<OpState>>, #[buffer] chunk: JsBuffer) -> Result<(), JsErrorBox> {
    let (sender, over, limit) = {
        let mut s = state.borrow_mut();
        let t = task_ops_mut(&mut s).ok_or_else(|| code_err("no_task_context"))?;
        let over = chunk.len() as u64 > t.max_stream.saturating_sub(t.streamed);
        if over {
            t.host.log(LogLevel::Error, "response_too_large".into());
            (t.body_tx.take(), true, t.max_stream)
        } else {
            t.streamed += chunk.len() as u64;
            (t.body_tx.clone(), false, t.max_stream)
        }
    };
    if over {
        // Keep the op pending until the error reaches the channel, including when every slot
        // contains a preceding chunk. A detached abort can be dropped at task teardown.
        if let Some(sender) = sender {
            sender.abort(BodyError::TooLarge { limit }).await;
        }
        return Err(code_err("response_too_large"));
    }
    let sender = sender.ok_or_else(|| code_err("no_response"))?;
    sender
        .send(Bytes::copy_from_slice(&chunk))
        .await
        .map_err(|_| code_err("body_closed"))
}

#[op2(fast)]
pub fn op_rt_resp_end(state: &mut OpState) {
    if let Some(t) = task_ops_mut(state) {
        t.body_tx = None;
    }
}

#[op2]
pub async fn op_rt_resp_abort(state: Rc<RefCell<OpState>>, #[string] msg: String) {
    let sender = {
        let mut s = state.borrow_mut();
        let Some(t) = task_ops_mut(&mut s) else { return };
        t.host.log(LogLevel::Error, msg);
        t.body_tx.take()
    };
    if let Some(sender) = sender {
        sender.abort(BodyError::Aborted("guest_error".into())).await;
    }
}

// ---------------------------------------------------------------------------------------------
// fetch / services / platform (same wire shape)
// ---------------------------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HttpReq {
    #[serde(default)]
    pub slug: String,
    /// `op_rt_call_object`: the object's name.
    #[serde(default)]
    pub object: String,
    #[serde(default)]
    pub binding: String,
    pub method: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub has_body: bool,
    /// `services.call` (RPC): the only caller that may use the reserved `/__rt/rpc/` path.
    #[serde(default)]
    pub rpc: bool,
}

/// The reserved `/__rt/` call paths and the RPC argument cap, checked here as well as in JS: the JS
/// checks use built-ins a guest can replace (security review pass 2).
fn check_call_path(req: &HttpReq, body: &[u8]) -> Result<(), JsErrorBox> {
    let path = req.url.split(['?', '#']).next().unwrap_or("");
    let ok = if req.rpc {
        path.starts_with(rt_host::rpc::RPC_PREFIX) && body.len() <= rt_host::rpc::RPC_JSON_MAX_BYTES
    } else {
        !path.starts_with(rt_host::rpc::RPC_PREFIX_ROOT)
    };
    if ok {
        Ok(())
    } else {
        Err(code_err("validation_failed"))
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HttpRes {
    status: u16,
    headers: Vec<(String, String)>,
    body_rid: Option<u32>,
}

/// A body read by the guest chunk by chunk (`op_rt_body_read`): a response of `fetch`/calls, a
/// blob, or the task's own request body (B4.4).
struct BodyRes {
    body: Mutex<Body>,
    cancel: Rc<CancelHandle>,
    /// Bytes the guest may read in total (the request's `limits.max_body_bytes`).
    limit: Option<u64>,
    read: std::cell::Cell<u64>,
    /// Error code past the limit.
    too_large: &'static str,
}

impl BodyRes {
    fn new(body: Body) -> Self {
        Self {
            body: Mutex::new(body),
            cancel: CancelHandle::new_rc(),
            limit: None,
            read: std::cell::Cell::new(0),
            too_large: "egress_too_large",
        }
    }
}

impl Resource for BodyRes {
    fn name(&self) -> std::borrow::Cow<'_, str> {
        "rtBody".into()
    }

    fn close(self: Rc<Self>) {
        self.cancel.cancel();
    }
}

/// Hand the task's request body to the guest as a stream (B4.4): the bootstrap wraps the returned
/// resource in a `ReadableStream`, so the handler reads chunks as the client sends them. Reading
/// past `limit` bytes fails with `request_too_large`.
pub fn add_request_body(state: &mut OpState, body: Body, limit: u64) -> ResourceId {
    let res = BodyRes {
        limit: Some(limit),
        too_large: "request_too_large",
        ..BodyRes::new(body)
    };
    let rid = state.resource_table.add(res);
    if let Some(id) = state.try_borrow::<MuxState>().map(|m| m.current) {
        if !state.has::<MuxResources>() {
            state.put(MuxResources::default());
        }
        state.borrow_mut::<MuxResources>().0.insert(rid, id);
    }
    rid
}

fn build_request(req: &HttpReq, body: &JsBuffer) -> Result<Request, JsErrorBox> {
    let mut b = http::Request::builder()
        .method(req.method.as_str())
        .uri(req.url.as_str());
    for (k, v) in &req.headers {
        b = b.header(k.as_str(), v.as_str());
    }
    let bytes = if req.has_body {
        Bytes::copy_from_slice(body)
    } else {
        Bytes::new()
    };
    b.body(Body::from_bytes(bytes))
        .map_err(|_| JsErrorBox::type_error("invalid_request"))
}

fn finish_response(state: &Rc<RefCell<OpState>>, scope: Option<u32>, resp: Response) -> Result<HttpRes, JsErrorBox> {
    let status = resp.status().as_u16();
    let headers: Vec<(String, String)> = resp
        .headers()
        .iter()
        .map(|(k, v)| {
            (
                k.as_str().to_string(),
                String::from_utf8_lossy(v.as_bytes()).to_string(),
            )
        })
        .collect();
    let body = resp.into_body();
    let rid = if body.exact_len() == Some(0) {
        None
    } else {
        Some(add_scoped_resource(&mut state.borrow_mut(), scope, BodyRes::new(body))?)
    };
    Ok(HttpRes {
        status,
        headers,
        body_rid: rid,
    })
}

#[op2]
#[serde]
pub async fn op_rt_fetch(
    state: Rc<RefCell<OpState>>,
    #[serde] req: HttpReq,
    #[buffer] body: JsBuffer,
) -> Result<HttpRes, JsErrorBox> {
    let scope = resource_scope(&state.borrow())?;
    let host = host_of(&state)?;
    let request = build_request(&req, &body)?;
    match host.fetch(request).await {
        Ok(resp) => finish_response(&state, scope, resp),
        Err(e) => {
            // The guest only ever sees the stable code; the operator gets the target in the log.
            host.log_system(LogLevel::Warn, format!("egress {}: {}", e.code(), req.url));
            Err(code_err(e.code()))
        }
    }
}

#[op2]
#[serde]
pub async fn op_rt_call(
    state: Rc<RefCell<OpState>>,
    #[serde] req: HttpReq,
    #[buffer] body: JsBuffer,
) -> Result<HttpRes, JsErrorBox> {
    let scope = resource_scope(&state.borrow())?;
    let host = host_of(&state)?;
    check_call_path(&req, &body)?;
    let request = build_request(&req, &body)?;
    match host.call(&req.slug, request).await {
        Ok(resp) => finish_response(&state, scope, resp),
        // Past depth 15 the call resolves to `508` + `x-rt-reason: call_depth` (TRG-15).
        Err(e @ CallError::Depth) => Ok(HttpRes {
            status: 508,
            headers: vec![("x-rt-reason".to_string(), e.code().to_string())],
            body_rid: None,
        }),
        Err(e) => Err(code_err(e.code())),
    }
}

/// `durable.get(name, { service }).fetch(req)`: a request to an object of a durable service (`slug`
/// empty: this service), in the object's turn.
#[op2]
#[serde]
pub async fn op_rt_call_object(
    state: Rc<RefCell<OpState>>,
    #[serde] req: HttpReq,
    #[buffer] body: JsBuffer,
) -> Result<HttpRes, JsErrorBox> {
    let scope = resource_scope(&state.borrow())?;
    let host = host_of(&state)?;
    if req.rpc {
        return Err(code_err("validation_failed")); // LCOV_EXCL_LINE: the JS side never marks an object call as RPC
    }
    check_call_path(&req, &body)?;
    let request = build_request(&req, &body)?;
    let slug = (!req.slug.is_empty()).then_some(req.slug.as_str());
    match host.call_object(slug, &req.object, request).await {
        Ok(resp) => finish_response(&state, scope, resp),
        Err(e @ CallError::Depth) => Ok(HttpRes {
            status: 508,
            headers: vec![("x-rt-reason".to_string(), e.code().to_string())],
            body_rid: None,
        }),
        Err(e) => Err(code_err(e.code())),
    }
}

/// The answer of `op_rt_sdk_invoke`: the JSON text of the result, or the error.
#[derive(Serialize)]
pub struct SdkReply {
    value: Option<String>,
    code: Option<String>,
    message: Option<String>,
}

/// `std:sdk`: `method` of the operator SDK `name` with the JSON argument `args` (already checked by
/// the bootstrap), bound to the release the caller's grants select.
#[op2]
#[serde]
pub async fn op_rt_sdk_invoke(
    state: Rc<RefCell<OpState>>,
    #[string] name: String,
    #[string] method: String,
    #[string] args: String,
) -> Result<SdkReply, JsErrorBox> {
    let host = host_of(&state)?;
    Ok(match host.sdk_invoke(&name, &method, &args).await {
        Ok(value) => SdkReply {
            value: Some(value),
            code: None,
            message: None,
        },
        Err(e) => SdkReply {
            value: None,
            code: Some(e.code),
            message: Some(e.message),
        },
    })
}

/// Denied calls resolve to a 403 `x-rt-reason: binding_denied` response, they do not throw (C-8).
#[op2]
#[serde]
pub async fn op_rt_platform_fetch(
    state: Rc<RefCell<OpState>>,
    #[serde] req: HttpReq,
    #[buffer] body: JsBuffer,
) -> Result<HttpRes, JsErrorBox> {
    let scope = resource_scope(&state.borrow())?;
    let host = host_of(&state)?;
    let request = build_request(&req, &body)?;
    match host.platform_fetch(&req.binding, request).await {
        Ok(resp) => finish_response(&state, scope, resp),
        // Denials and rate limits arrive as responses already (C-8); the rest become one here, as in WASM.
        Err(e) => finish_response(&state, scope, e.to_response()),
    }
}

pub struct AssetOut {
    path: String,
    content_type: String,
    data: JsBytes,
}

impl<'a> ToV8<'a> for AssetOut {
    type Error = JsErrorBox;
    fn to_v8<'i>(self, scope: &mut v8::PinScope<'a, 'i>) -> Result<v8::Local<'a, v8::Value>, Self::Error> {
        let path = js_string(scope, &self.path)?;
        let content_type = js_string(scope, &self.content_type)?;
        let data = self.data.to_v8(scope)?;
        js_object(
            scope,
            vec![("path", path), ("contentType", content_type), ("data", data)],
        )
    }
}

fn account_of(state: &Rc<RefCell<OpState>>) -> Option<Arc<MemAccount>> {
    state.borrow().try_borrow::<Arc<MemAccount>>().cloned()
}

/// `std:assets`: a file of the task's own service version (`null` when absent).
#[op2]
pub async fn op_rt_assets_get(
    state: Rc<RefCell<OpState>>,
    #[string] path: String,
    exact: bool,
) -> Result<OptionNull<AssetOut>, JsErrorBox> {
    let host = host_of(&state)?;
    let account = account_of(&state);
    Ok(OptionNull(host.asset_get(&path, exact).await.map_err(host_err)?.map(
        |(e, data)| AssetOut {
            path: e.path,
            content_type: e.content_type,
            data: JsBytes::new(data, account),
        },
    )))
}

#[op2]
pub async fn op_rt_body_read(
    state: Rc<RefCell<OpState>>,
    #[smi] rid: ResourceId,
) -> Result<OptionNull<JsBytes>, JsErrorBox> {
    let account = account_of(&state);
    let res = get_scoped_resource::<BodyRes>(&state.borrow(), rid)?;
    let next = async {
        let mut body = res.body.lock().await;
        body.next().await
    }
    .or_cancel(res.cancel.clone())
    .await
    .map_err(|_| code_err("body_closed"))?;
    match next {
        None => Ok(OptionNull(None)),
        Some(Ok(chunk)) => {
            let read = res.read.get().saturating_add(chunk.len() as u64);
            res.read.set(read);
            if res.limit.is_some_and(|limit| read > limit) {
                return Err(code_err(res.too_large));
            }
            Ok(OptionNull(Some(JsBytes::new(chunk, account))))
        }
        Some(Err(BodyError::TooLarge { .. })) => Err(code_err(res.too_large)),
        Some(Err(_)) => Err(code_err("body_error")),
    }
}

#[op2(fast)]
pub fn op_rt_body_close(state: &mut OpState, #[smi] rid: ResourceId) {
    if let Ok(r) = take_scoped_resource::<BodyRes>(state, rid) {
        r.close();
    }
}

// ---------------------------------------------------------------------------------------------
// std:kv
// ---------------------------------------------------------------------------------------------

pub struct KvOut {
    tag: &'static str,
    data: JsBytes,
}

impl<'a> ToV8<'a> for KvOut {
    type Error = JsErrorBox;
    fn to_v8<'i>(self, scope: &mut v8::PinScope<'a, 'i>) -> Result<v8::Local<'a, v8::Value>, Self::Error> {
        let tag = js_string(scope, self.tag)?;
        let data = self.data.to_v8(scope)?;
        js_object(scope, vec![("tag", tag), ("data", data)])
    }
}

pub struct KvEntryOut {
    key: String,
    tag: &'static str,
    data: JsBytes,
}

impl<'a> ToV8<'a> for KvEntryOut {
    type Error = JsErrorBox;
    fn to_v8<'i>(self, scope: &mut v8::PinScope<'a, 'i>) -> Result<v8::Local<'a, v8::Value>, Self::Error> {
        let key = js_string(scope, &self.key)?;
        let tag = js_string(scope, self.tag)?;
        let data = self.data.to_v8(scope)?;
        js_object(scope, vec![("key", key), ("tag", tag), ("data", data)])
    }
}

pub struct KvListOut {
    entries: Vec<KvEntryOut>,
    cursor: Option<String>,
}

impl<'a> ToV8<'a> for KvListOut {
    type Error = JsErrorBox;
    fn to_v8<'i>(self, scope: &mut v8::PinScope<'a, 'i>) -> Result<v8::Local<'a, v8::Value>, Self::Error> {
        let mut entries = Vec::with_capacity(self.entries.len());
        for e in self.entries {
            entries.push(e.to_v8(scope)?);
        }
        let entries = v8::Array::new_with_elements(scope, &entries).into();
        let cursor = match &self.cursor {
            Some(c) => js_string(scope, c)?,
            None => v8::null(scope).into(),
        };
        js_object(scope, vec![("entries", entries), ("cursor", cursor)])
    }
}

/// `kv.getMany`: one slot per key, `null` for a miss.
pub struct KvManyOut(Vec<Option<KvOut>>);

impl<'a> ToV8<'a> for KvManyOut {
    type Error = JsErrorBox;
    fn to_v8<'i>(self, scope: &mut v8::PinScope<'a, 'i>) -> Result<v8::Local<'a, v8::Value>, Self::Error> {
        let mut out = Vec::with_capacity(self.0.len());
        for v in self.0 {
            out.push(match v {
                Some(v) => v.to_v8(scope)?,
                None => v8::null(scope).into(),
            });
        }
        Ok(v8::Array::new_with_elements(scope, &out).into())
    }
}

#[derive(Deserialize)]
pub struct ListIn {
    prefix: String,
    cursor: Option<String>,
    limit: usize,
    #[serde(default)]
    reverse: bool,
}

fn kv_out(v: KvValue, account: &Option<Arc<MemAccount>>) -> KvOut {
    KvOut {
        tag: tag_name(v.tag),
        data: JsBytes::new(v.data, account.clone()),
    }
}

fn tag_name(t: ValueTag) -> &'static str {
    match t {
        ValueTag::Json => "json",
        ValueTag::Bytes => "bytes",
    }
}

#[op2]
pub async fn op_rt_kv_get(state: Rc<RefCell<OpState>>, #[string] key: String) -> Result<OptionNull<KvOut>, JsErrorBox> {
    let kv = scoped_kv(&state)?;
    let account = account_of(&state);
    Ok(OptionNull(
        kv.get(key.as_bytes())
            .await
            .map_err(host_err)?
            .map(|v| kv_out(v, &account)),
    ))
}

#[op2]
pub async fn op_rt_kv_get_many(
    state: Rc<RefCell<OpState>>,
    #[serde] keys: Vec<String>,
) -> Result<KvManyOut, JsErrorBox> {
    let kv = scoped_kv(&state)?;
    let account = account_of(&state);
    let keys: Vec<Bytes> = keys.into_iter().map(Bytes::from).collect();
    Ok(KvManyOut(
        kv.get_many(&keys)
            .await
            .map_err(host_err)?
            .into_iter()
            .map(|v| v.map(|v| kv_out(v, &account)))
            .collect(),
    ))
}

#[op2]
pub async fn op_rt_kv_set(
    state: Rc<RefCell<OpState>>,
    #[string] key: String,
    #[buffer] data: JsBuffer,
    is_bytes: bool,
    ttl_ms: f64,
) -> Result<(), JsErrorBox> {
    let kv = scoped_kv(&state)?;
    let value = KvValue {
        tag: if is_bytes { ValueTag::Bytes } else { ValueTag::Json },
        data: Bytes::copy_from_slice(&data),
    };
    let ttl = (ttl_ms >= 0.0).then(|| Duration::from_millis(ttl_ms as u64));
    kv.set(key.as_bytes(), value, ttl).await.map_err(host_err)
}

/// `kv.incr(key, delta, {ttlSeconds})`: `delta` and the result travel as decimal strings, so
/// the whole `i64` range is exact (the JS side returns a `number`, or a `bigint` for a `bigint`
/// delta).
#[op2]
#[string]
pub async fn op_rt_kv_incr(
    state: Rc<RefCell<OpState>>,
    #[string] key: String,
    #[string] delta: String,
    ttl_ms: f64,
) -> Result<String, JsErrorBox> {
    let kv = scoped_kv(&state)?;
    let delta: i64 = delta.parse().map_err(|_| code_err("validation_failed"))?;
    let ttl = (ttl_ms >= 0.0).then(|| Duration::from_millis(ttl_ms as u64));
    kv.incr(key.as_bytes(), delta, ttl)
        .await
        .map(|n| n.to_string())
        .map_err(host_err)
}

/// `kv.cas(key, expected, next, {ttlSeconds})`: a value is `(is_bytes, data)`; `has_*` is false for
/// `null` (absent / delete). Returns whether the swap happened.
#[op2]
pub async fn op_rt_kv_cas(
    state: Rc<RefCell<OpState>>,
    #[string] key: String,
    has_expected: bool,
    expected_bytes: bool,
    #[buffer] expected: JsBuffer,
    has_next: bool,
    next_bytes: bool,
    #[buffer] next: JsBuffer,
    ttl_ms: f64,
) -> Result<bool, JsErrorBox> {
    let kv = scoped_kv(&state)?;
    let value = |is_bytes: bool, data: &[u8]| KvValue {
        tag: if is_bytes { ValueTag::Bytes } else { ValueTag::Json },
        data: Bytes::copy_from_slice(data),
    };
    let expected = has_expected.then(|| value(expected_bytes, &expected));
    let next = has_next.then(|| value(next_bytes, &next));
    let ttl = (ttl_ms >= 0.0).then(|| Duration::from_millis(ttl_ms as u64));
    kv.cas(key.as_bytes(), expected, next, ttl).await.map_err(host_err)
}

/// `kv.expire(key, {ttlSeconds} | null)`: `ttl_ms` < 0 clears the expiry. `false` when absent.
#[op2]
pub async fn op_rt_kv_expire(
    state: Rc<RefCell<OpState>>,
    #[string] key: String,
    ttl_ms: f64,
) -> Result<bool, JsErrorBox> {
    let kv = scoped_kv(&state)?;
    let ttl = (ttl_ms >= 0.0).then(|| Duration::from_millis(ttl_ms as u64));
    kv.expire(key.as_bytes(), ttl).await.map_err(host_err)
}

/// `kv.ttl(key)`: seconds left, rounded up; `-1` when the key is absent or has no expiry.
#[op2]
pub async fn op_rt_kv_ttl(state: Rc<RefCell<OpState>>, #[string] key: String) -> Result<f64, JsErrorBox> {
    let kv = scoped_kv(&state)?;
    let left = kv.ttl(key.as_bytes()).await.map_err(host_err)?;
    Ok(left.map_or(-1.0, |d| (d.as_millis().saturating_add(999) / 1000) as f64))
}

/// `kv.setMany(entries, {ttlSeconds})`: the entries' values are packed back to back in `data`;
/// entry `i` is `lens[i]` bytes long and bytes (not JSON) when `is_bytes[i]`. One atomic write.
#[op2]
pub async fn op_rt_kv_set_many(
    state: Rc<RefCell<OpState>>,
    #[serde] keys: Vec<String>,
    #[serde] lens: Vec<u32>,
    #[serde] is_bytes: Vec<bool>,
    #[buffer] data: JsBuffer,
    ttl_ms: f64,
) -> Result<(), JsErrorBox> {
    if keys.len() != lens.len() || keys.len() != is_bytes.len() {
        return Err(code_err("validation_failed"));
    }
    let packed = Bytes::copy_from_slice(&data);
    let mut at = 0usize;
    let mut entries = Vec::with_capacity(keys.len());
    for ((key, len), is_bytes) in keys.into_iter().zip(lens).zip(is_bytes) {
        let end = at.checked_add(len as usize).filter(|e| *e <= packed.len());
        let end = end.ok_or_else(|| code_err("validation_failed"))?;
        let value = KvValue {
            tag: if is_bytes { ValueTag::Bytes } else { ValueTag::Json },
            data: packed.slice(at..end),
        };
        entries.push((Bytes::from(key), value));
        at = end;
    }
    if at != packed.len() {
        return Err(code_err("validation_failed"));
    }
    let kv = scoped_kv(&state)?;
    let ttl = (ttl_ms >= 0.0).then(|| Duration::from_millis(ttl_ms as u64));
    kv.set_many(entries, ttl).await.map_err(host_err)
}

/// `kv.deleteMany(keys)`: one atomic delete; whether each key existed, in order.
#[op2]
#[serde]
pub async fn op_rt_kv_delete_many(
    state: Rc<RefCell<OpState>>,
    #[serde] keys: Vec<String>,
) -> Result<Vec<bool>, JsErrorBox> {
    let kv = scoped_kv(&state)?;
    kv.delete_many(keys.into_iter().map(Bytes::from).collect())
        .await
        .map_err(host_err)
}

#[op2]
pub async fn op_rt_kv_delete(state: Rc<RefCell<OpState>>, #[string] key: String) -> Result<bool, JsErrorBox> {
    let kv = scoped_kv(&state)?;
    kv.delete(key.as_bytes()).await.map_err(host_err)
}

#[op2]
pub async fn op_rt_kv_list(state: Rc<RefCell<OpState>>, #[serde] opts: ListIn) -> Result<KvListOut, JsErrorBox> {
    let kv = scoped_kv(&state)?;
    let account = account_of(&state);
    let page = kv
        .list(KvListOptions {
            prefix: Bytes::from(opts.prefix),
            cursor: opts.cursor.as_deref().map(cursor_decode).transpose()?.map(Bytes::from),
            limit: opts.limit,
            reverse: opts.reverse,
        })
        .await
        .map_err(host_err)?;
    Ok(KvListOut {
        entries: page
            .entries
            .into_iter()
            .map(|(k, v)| KvEntryOut {
                key: String::from_utf8_lossy(&k).to_string(),
                tag: tag_name(v.tag),
                data: JsBytes::new(v.data, account.clone()),
            })
            .collect(),
        cursor: page.next_cursor.map(|c| cursor_encode(&c)),
    })
}

// ---------------------------------------------------------------------------------------------
// std:sql
// ---------------------------------------------------------------------------------------------

struct SqlTxRes {
    tx: Mutex<Option<Box<dyn SqlTx>>>,
    cancel: Rc<CancelHandle>,
    finalizing: Cell<bool>,
}

impl Resource for SqlTxRes {
    fn name(&self) -> std::borrow::Cow<'_, str> {
        "rtSqlTx".into()
    }

    fn close(self: Rc<Self>) {
        self.cancel.cancel();
    }
}

/// `sql.execute(sql, args)`: arguments are read from the JS values and the result is built as JS
/// values (`v8sql.rs`), with no serde round trip.
#[op2]
pub async fn op_rt_sql_execute(
    state: Rc<RefCell<OpState>>,
    #[string] sql: String,
    #[scoped] args: ArgsV8,
) -> Result<SqlResultV8, JsErrorBox> {
    let backend = scoped_sql(&state)?;
    backend
        .execute(SqlStatement { sql, args: args.0 })
        .await
        .map(SqlResultV8)
        .map_err(host_err)
}

#[op2]
pub async fn op_rt_sql_batch(
    state: Rc<RefCell<OpState>>,
    #[scoped] stmts: StmtsV8,
    #[string] mode: String,
) -> Result<SqlResultsV8, JsErrorBox> {
    let backend = scoped_sql(&state)?;
    let mode = if mode == "read" {
        BatchMode::Read
    } else {
        BatchMode::Write
    };
    backend.batch(stmts.0, mode).await.map(SqlResultsV8).map_err(host_err)
}

#[op2]
#[smi]
pub async fn op_rt_sql_begin(state: Rc<RefCell<OpState>>) -> Result<ResourceId, JsErrorBox> {
    let scope = resource_scope(&state.borrow())?;
    let sql = scoped_sql(&state)?;
    let tx = sql.begin().await.map_err(host_err)?;
    add_scoped_resource(
        &mut state.borrow_mut(),
        scope,
        SqlTxRes {
            tx: Mutex::new(Some(tx)),
            cancel: CancelHandle::new_rc(),
            finalizing: Cell::new(false),
        },
    )
}

#[op2]
pub async fn op_rt_sql_tx_execute(
    state: Rc<RefCell<OpState>>,
    #[smi] rid: ResourceId,
    #[string] sql: String,
    #[scoped] args: ArgsV8,
) -> Result<SqlResultV8, JsErrorBox> {
    let res = get_scoped_resource::<SqlTxRes>(&state.borrow(), rid)?;
    if res.finalizing.get() {
        return Err(code_err("transaction_finished"));
    }
    async {
        let mut guard = res.tx.lock().await;
        let tx = guard.as_mut().ok_or_else(|| code_err("transaction_finished"))?;
        tx.execute(SqlStatement { sql, args: args.0 })
            .await
            .map(SqlResultV8)
            .map_err(|e| host_err(HostError::from(e)))
    }
    .or_cancel(res.cancel.clone())
    .await
    .map_err(|_| code_err("transaction_finished"))?
}

fn begin_sql_finalization(
    res: Rc<SqlTxRes>,
    commit: bool,
) -> Result<impl Future<Output = Result<(), JsErrorBox>>, JsErrorBox> {
    if res.finalizing.replace(true) {
        return Err(code_err("transaction_finished"));
    }
    Ok(async move {
        async {
            let tx = res
                .tx
                .lock()
                .await
                .take()
                .ok_or_else(|| code_err("transaction_finished"))?;
            let r = if commit { tx.commit().await } else { tx.rollback().await };
            r.map_err(|e| host_err(HostError::from(e)))
        }
        .or_cancel(res.cancel.clone())
        .await
        .map_err(|_| code_err("transaction_finished"))?
    })
}

#[op2]
pub async fn op_rt_sql_tx_end(
    state: Rc<RefCell<OpState>>,
    #[smi] rid: ResourceId,
    commit: bool,
) -> Result<(), JsErrorBox> {
    finalize_scoped_resource::<SqlTxRes, _, _>(state, rid, |res| begin_sql_finalization(res, commit)).await
}

// ---------------------------------------------------------------------------------------------
// std:blob
// ---------------------------------------------------------------------------------------------

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BlobMetaOut {
    size: u64,
    content_type: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BlobGetOut {
    rid: u32,
    size: u64,
    content_type: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BlobItemOut {
    key: String,
    size: u64,
    content_type: Option<String>,
}

#[derive(Serialize)]
pub struct BlobListOut {
    objects: Vec<BlobItemOut>,
    cursor: Option<String>,
}

struct BlobPutRes {
    tx: RefCell<Option<BodySender>>,
    task: RefCell<Option<tokio::task::JoinHandle<Result<BlobMeta, HostError>>>>,
    abort: tokio::task::AbortHandle,
    cancel: Rc<CancelHandle>,
    finalizing: Cell<bool>,
}

impl Resource for BlobPutRes {
    fn name(&self) -> std::borrow::Cow<'_, str> {
        "rtBlobPut".into()
    }

    fn close(self: Rc<Self>) {
        self.cancel.cancel();
        self.abort.abort();
        self.tx.borrow_mut().take();
    }
}

impl Drop for BlobPutRes {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

#[op2]
#[serde]
pub async fn op_rt_blob_head(
    state: Rc<RefCell<OpState>>,
    #[string] key: String,
) -> Result<Option<BlobMetaOut>, JsErrorBox> {
    let blob = host_of(&state)?.blob();
    Ok(blob.head(&key).await.map_err(host_err)?.map(|m| BlobMetaOut {
        size: m.size,
        content_type: m.content_type,
    }))
}

#[op2]
#[serde]
pub async fn op_rt_blob_get(
    state: Rc<RefCell<OpState>>,
    #[string] key: String,
) -> Result<Option<BlobGetOut>, JsErrorBox> {
    let scope = resource_scope(&state.borrow())?;
    let blob = host_of(&state)?.blob();
    let Some(obj) = blob.get(&key).await.map_err(host_err)? else {
        return Ok(None);
    };
    let rid = add_scoped_resource(&mut state.borrow_mut(), scope, BodyRes::new(obj.body))?;
    Ok(Some(BlobGetOut {
        rid,
        size: obj.meta.size,
        content_type: obj.meta.content_type,
    }))
}

#[op2]
#[smi]
pub fn op_rt_blob_put_begin(
    state: &mut OpState,
    #[string] key: String,
    #[string] content_type: Option<String>,
) -> Result<ResourceId, JsErrorBox> {
    let scope = resource_scope(state)?;
    let host = task_ops(state)
        .map(|t| t.host.clone())
        .ok_or_else(|| code_err("no_task_context"))?;
    let blob = host.blob();
    let (sender, body) = rt_types::body_channel(4);
    let task = tokio::task::spawn_local(async move { blob.put(&key, body, content_type).await });
    let abort = task.abort_handle();
    add_scoped_resource(
        state,
        scope,
        BlobPutRes {
            tx: RefCell::new(Some(sender)),
            task: RefCell::new(Some(task)),
            abort,
            cancel: CancelHandle::new_rc(),
            finalizing: Cell::new(false),
        },
    )
}

#[op2]
pub async fn op_rt_blob_put_write(
    state: Rc<RefCell<OpState>>,
    #[smi] rid: ResourceId,
    #[buffer] chunk: JsBuffer,
) -> Result<(), JsErrorBox> {
    let res = get_scoped_resource::<BlobPutRes>(&state.borrow(), rid)?;
    let sender = res.tx.borrow().clone().ok_or_else(|| code_err("blob_put_finished"))?;
    sender
        .send(Bytes::copy_from_slice(&chunk))
        .await
        .map_err(|_| code_err("storage_error"))
}

fn begin_blob_finalization(
    res: Rc<BlobPutRes>,
    commit: bool,
) -> Result<impl Future<Output = Result<(), JsErrorBox>>, JsErrorBox> {
    if res.finalizing.replace(true) {
        return Err(code_err("blob_put_finished"));
    }
    Ok(async move {
        async {
            let sender = res.tx.borrow_mut().take();
            if let Some(s) = sender.filter(|_| !commit) {
                s.abort(BodyError::Aborted("cancelled".into())).await;
            }
            let task = res.task.borrow_mut().take();
            let Some(task) = task else { return Ok(()) };
            match task.await {
                Ok(Ok(_)) => Ok(()),
                Ok(Err(e)) => Err(host_err(e)),
                Err(_) => Err(code_err("storage_error")),
            }
        }
        .or_cancel(res.cancel.clone())
        .await
        .map_err(|_| code_err("blob_put_finished"))?
    })
}

#[op2]
pub async fn op_rt_blob_put_end(
    state: Rc<RefCell<OpState>>,
    #[smi] rid: ResourceId,
    commit: bool,
) -> Result<(), JsErrorBox> {
    finalize_scoped_resource::<BlobPutRes, _, _>(state, rid, |res| begin_blob_finalization(res, commit)).await
}

#[op2]
pub async fn op_rt_blob_delete(state: Rc<RefCell<OpState>>, #[string] key: String) -> Result<bool, JsErrorBox> {
    let blob = host_of(&state)?.blob();
    blob.delete(&key).await.map_err(host_err)
}

#[op2]
#[serde]
pub async fn op_rt_blob_list(state: Rc<RefCell<OpState>>, #[serde] opts: ListIn) -> Result<BlobListOut, JsErrorBox> {
    let blob = host_of(&state)?.blob();
    let page = blob
        .list(BlobListOptions {
            prefix: opts.prefix,
            cursor: opts.cursor,
            limit: opts.limit,
        })
        .await
        .map_err(host_err)?;
    Ok(BlobListOut {
        objects: page
            .items
            .into_iter()
            .map(|m| BlobItemOut {
                key: m.key,
                size: m.size,
                content_type: m.content_type,
            })
            .collect(),
        cursor: page.next_cursor,
    })
}

// ---------------------------------------------------------------------------------------------
// std:queue
// ---------------------------------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EnqueueIn {
    slug: String,
    delay_ms: f64,
    dedup_id: Option<String>,
}

#[op2]
#[string]
pub async fn op_rt_enqueue(
    state: Rc<RefCell<OpState>>,
    #[serde] opts: EnqueueIn,
    #[buffer] body: JsBuffer,
) -> Result<String, JsErrorBox> {
    let host = host_of(&state)?;
    let o = EnqueueOpts {
        delay: Duration::from_millis(opts.delay_ms.max(0.0) as u64),
        dedup_id: opts.dedup_id,
    };
    match host.enqueue(&opts.slug, Bytes::copy_from_slice(&body), o).await {
        Ok(id) => Ok(id.to_string()),
        Err(e) => Err(code_err(e.code())),
    }
}

// ---------------------------------------------------------------------------------------------
// std:lock
// ---------------------------------------------------------------------------------------------

/// `lock.acquire(key, waitMs, leaseMs)`: waits as a future of the task, never on the thread.
/// Resolves to the hold's ID; `lock_timeout`, `lock_limit` and `validation_failed` are errors.
#[op2]
pub async fn op_rt_lock_acquire(
    state: Rc<RefCell<OpState>>,
    #[string] key: String,
    wait_ms: f64,
    lease_ms: f64,
) -> Result<f64, JsErrorBox> {
    let host = host_of(&state)?;
    let wait = Duration::from_millis(wait_ms.max(0.0) as u64);
    let lease = Duration::from_millis(lease_ms.max(0.0) as u64);
    host.lock_acquire(&key, wait, lease)
        .await
        .map(|id| id as f64)
        .map_err(host_err)
}

/// `lock.release(id)`: releases one of the task's holds (a no-op for any other ID).
#[op2(fast)]
pub fn op_rt_lock_release(state: &mut OpState, id: f64) {
    if let Some(task) = task_ops(state) {
        task.host.lock_release(id as u64);
    }
}

// ---------------------------------------------------------------------------------------------
// std:schedule
// ---------------------------------------------------------------------------------------------

/// `{ id, runAt }` of a stored schedule (`runAt` in Unix ms).
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleOut {
    id: String,
    run_at: f64,
}

/// `schedule.after(seconds, payload, { id })`: `has_id` false = a generated id. `payload` is the
/// JSON text of the payload.
#[op2]
#[serde]
pub async fn op_rt_schedule_after(
    state: Rc<RefCell<OpState>>,
    has_id: bool,
    #[string] id: String,
    delay_ms: f64,
    #[string] payload: String,
) -> Result<ScheduleOut, JsErrorBox> {
    let host = host_of(&state)?;
    let id = has_id.then_some(id);
    let delay = Duration::from_millis(delay_ms.max(0.0) as u64);
    let (id, run_at) = host
        .schedule_after(id, delay, Bytes::from(payload))
        .await
        .map_err(host_err)?;
    Ok(ScheduleOut {
        id,
        run_at: run_at as f64,
    })
}

/// `schedule.at(time, payload, { id })`: the due time in Unix ms.
#[op2]
#[serde]
pub async fn op_rt_schedule_at(
    state: Rc<RefCell<OpState>>,
    has_id: bool,
    #[string] id: String,
    at_ms: f64,
    #[string] payload: String,
) -> Result<ScheduleOut, JsErrorBox> {
    let host = host_of(&state)?;
    let id = has_id.then_some(id);
    let (id, run_at) = host
        .schedule_at(id, at_ms as i64, Bytes::from(payload))
        .await
        .map_err(host_err)?;
    Ok(ScheduleOut {
        id,
        run_at: run_at as f64,
    })
}

/// `schedule.cancel(id)`.
#[op2]
pub async fn op_rt_schedule_cancel(state: Rc<RefCell<OpState>>, #[string] id: String) -> Result<bool, JsErrorBox> {
    let host = host_of(&state)?;
    host.schedule_cancel(&id).await.map_err(host_err)
}

#[derive(Deserialize)]
pub struct ScheduleListIn {
    #[serde(default)]
    after: Option<String>,
    limit: usize,
}

#[derive(Serialize)]
pub struct ScheduleListOut {
    entries: Vec<ScheduleEntryOut>,
    cursor: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleEntryOut {
    id: String,
    run_at: f64,
}

/// `schedule.list({ after, limit })`: a page in id order; the cursor is the last id of a full page.
#[op2]
#[serde]
pub async fn op_rt_schedule_list(
    state: Rc<RefCell<OpState>>,
    #[serde] opts: ScheduleListIn,
) -> Result<ScheduleListOut, JsErrorBox> {
    let host = host_of(&state)?;
    let limit = opts.limit.clamp(1, 100);
    let page = host
        .schedule_list(opts.after.as_deref(), limit)
        .await
        .map_err(host_err)?;
    let cursor = (page.len() == limit)
        .then(|| page.last().map(|e| e.id.clone()))
        .flatten();
    Ok(ScheduleListOut {
        entries: page
            .into_iter()
            .map(|e| ScheduleEntryOut {
                id: e.id,
                run_at: e.run_at_ms as f64,
            })
            .collect(),
        cursor,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct CommitProbe(Arc<AtomicBool>);

    #[async_trait::async_trait]
    impl SqlTx for CommitProbe {
        async fn execute(&mut self, _statement: SqlStatement) -> rt_store::Result<rt_store::SqlResult> {
            unreachable!("this regression exercises finalization, not execution")
        }

        async fn commit(self: Box<Self>) -> rt_store::Result<()> {
            self.0.store(true, Ordering::SeqCst);
            Ok(())
        }

        async fn rollback(self: Box<Self>) -> rt_store::Result<()> {
            self.0.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn canceled_sql_finalization_cannot_commit_after_waiting_for_the_transaction_lock() {
        for commit in [true, false] {
            let finalized = Arc::new(AtomicBool::new(false));
            let resource = Rc::new(SqlTxRes {
                tx: Mutex::new(Some(Box::new(CommitProbe(finalized.clone())))),
                cancel: CancelHandle::new_rc(),
                finalizing: Cell::new(false),
            });
            let lock = resource.tx.lock().await;
            let mut pending = Box::pin(begin_sql_finalization(resource.clone(), commit).unwrap());
            assert!(futures_util::poll!(pending.as_mut()).is_pending());
            resource.clone().close();
            drop(lock);
            assert!(pending.await.is_err());
            assert!(
                !finalized.load(Ordering::SeqCst),
                "canceled finalization must not start commit or rollback when its lock becomes available"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn canceled_blob_finalization_aborts_upload_after_the_join_handle_has_moved() {
        tokio::task::LocalSet::new()
            .run_until(async {
                struct NotifyDrop(Option<oneshot::Sender<()>>);
                impl Drop for NotifyDrop {
                    fn drop(&mut self) {
                        if let Some(sender) = self.0.take() {
                            let _ = sender.send(());
                        }
                    }
                }
                let committed = Rc::new(Cell::new(false));
                let upload_committed = committed.clone();
                let (started_tx, started_rx) = oneshot::channel();
                let (release_tx, release_rx) = oneshot::channel();
                let (dropped_tx, dropped_rx) = oneshot::channel();
                let task = tokio::task::spawn_local(async move {
                    let _drop = NotifyDrop(Some(dropped_tx));
                    let _ = started_tx.send(());
                    let _ = release_rx.await;
                    upload_committed.set(true);
                    futures_util::future::pending::<Result<BlobMeta, HostError>>().await
                });
                let abort = task.abort_handle();
                let resource = Rc::new(BlobPutRes {
                    tx: RefCell::new(None),
                    task: RefCell::new(Some(task)),
                    abort,
                    cancel: CancelHandle::new_rc(),
                    finalizing: Cell::new(false),
                });
                let mut pending = Box::pin(begin_blob_finalization(resource.clone(), true).unwrap());
                assert!(futures_util::poll!(pending.as_mut()).is_pending());
                assert!(resource.task.borrow().is_none(), "finalizer owns the JoinHandle now");
                started_rx.await.unwrap();
                resource.clone().close();
                let _ = release_tx.send(());
                assert!(pending.await.is_err());
                dropped_rx
                    .await
                    .expect("canceling the owner must drop the pending upload task");
                assert!(!committed.get(), "aborted upload must not resume its commit step");
            })
            .await;
    }

    fn req(url: &str, rpc: bool) -> HttpReq {
        serde_json::from_value(serde_json::json!({
            "method": "POST", "url": url, "headers": [], "hasBody": false, "rpc": rpc,
        }))
        .expect("an op request")
    }

    #[test]
    fn the_reserved_call_paths_are_refused_to_a_plain_call_and_the_rpc_path_only_to_an_rpc() {
        for url in ["/__rt/rpc/m", "/__rt/scheduled?x=1", "/__rt/"] {
            assert!(check_call_path(&req(url, false), b"").is_err(), "{url}");
        }
        assert!(check_call_path(&req("/orders?x=/__rt/y", false), b"").is_ok());
        assert!(check_call_path(&req("/__rt/rpc/m", true), b"{}").is_ok());
        assert!(
            check_call_path(&req("/orders", true), b"{}").is_err(),
            "an RPC goes to the RPC path"
        );
        let big = vec![b' '; rt_host::rpc::RPC_JSON_MAX_BYTES + 1];
        assert!(
            check_call_path(&req("/__rt/rpc/m", true), &big).is_err(),
            "and its argument is capped"
        );
    }
}
