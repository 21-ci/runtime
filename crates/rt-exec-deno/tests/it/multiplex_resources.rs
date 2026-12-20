use crate::common::{cfg0, read, run_local, spec, ts_upload, Harness};
use std::cell::Cell;
use std::collections::HashMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

use deno_core::{CancelFuture, CancelHandle, JsRuntime, OpState, Resource};
use rt_exec_deno::ops::{
    add_scoped_resource, cleanup_mux_request, finalize_scoped_resource, get_scoped_resource, resource_scope,
    take_scoped_resource, MuxState, TaskOps,
};
use rt_exec_deno::{init_v8_once, DenoExecutorConfig};
use rt_types::{ServiceKnobs, TaskId};

struct TrackedResource {
    value: &'static str,
    closed: Rc<Cell<bool>>,
}

impl Resource for TrackedResource {
    fn close(self: Rc<Self>) {
        self.closed.set(true);
    }
}

struct Fixture {
    state: OpState,
    _harness: Harness,
}

fn fixture() -> Fixture {
    let mut services = None;
    let harness = Harness::with_services(cfg0(), |host| {
        services = Some(host.clone());
        host
    });
    let services = services.expect("harness host services");
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut reqs = HashMap::new();
    for id in [1, 2] {
        let task = TaskId(u64::from(id));
        let request = spec().http_get("/").finish();
        reqs.insert(
            id,
            TaskOps {
                host: services.handle_for(&request, task, deadline, Default::default()),
                task,
                env: None,
                env_read: false,
                deadline,
                head_tx: None,
                body_tx: None,
                streamed: 0,
                max_stream: 1024,
                handles: Default::default(),
            },
        );
    }
    let mut state = OpState::new(None);
    state.put(MuxState {
        token: "test-lane".into(),
        current: 1,
        reqs,
    });
    Fixture {
        state,
        _harness: harness,
    }
}

fn select_request(state: &mut OpState, id: u32) {
    let mux = state.borrow_mut::<MuxState>();
    mux.current = if mux.reqs.contains_key(&id) { id } else { 0 };
}

fn add(state: &mut OpState, value: &'static str) -> (u32, Rc<Cell<bool>>) {
    let closed = Rc::new(Cell::new(false));
    let scope = resource_scope(state).expect("live request");
    let rid = add_scoped_resource(
        state,
        scope,
        TrackedResource {
            value,
            closed: closed.clone(),
        },
    )
    .expect("add owned resource");
    (rid, closed)
}

#[test]
fn sibling_cannot_read_or_take_another_requests_resource() {
    let mut f = fixture();
    let (rid, closed) = add(&mut f.state, "request-a");
    select_request(&mut f.state, 2);
    assert!(get_scoped_resource::<TrackedResource>(&f.state, rid).is_err());
    assert!(take_scoped_resource::<TrackedResource>(&mut f.state, rid).is_err());
    assert!(!closed.get());
    select_request(&mut f.state, 1);
    let resource = take_scoped_resource::<TrackedResource>(&mut f.state, rid)
        .expect("denied sibling take must leave the owner's resource intact");
    assert_eq!(resource.value, "request-a");
    resource.close();
    assert!(closed.get());
}

#[test]
fn canceled_requests_late_resource_is_closed_not_registered() {
    let mut f = fixture();
    let scope = resource_scope(&f.state).expect("capture before host await");
    cleanup_mux_request(&mut f.state, 1).expect("cancel owner");
    select_request(&mut f.state, 2);
    let closed = Rc::new(Cell::new(false));
    let result = add_scoped_resource(
        &mut f.state,
        scope,
        TrackedResource {
            value: "late-a",
            closed: closed.clone(),
        },
    );
    assert!(
        result.is_err(),
        "a late result must not acquire the current sibling's scope"
    );
    assert!(closed.get(), "refused resources must be closed immediately");
    assert_eq!(f.state.resource_table.names().count(), 0);
    select_request(&mut f.state, 1);
    assert!(resource_scope(&f.state).is_err(), "canceled context must stay invalid");
}

#[test]
fn cleanup_closes_only_the_finished_requests_resources() {
    let mut f = fixture();
    let (rid_a, closed_a) = add(&mut f.state, "request-a");
    select_request(&mut f.state, 2);
    let (rid_b, closed_b) = add(&mut f.state, "request-b");
    let task = cleanup_mux_request(&mut f.state, 1).expect("finish a");
    assert_eq!(task.task, TaskId(1));
    assert!(closed_a.get());
    assert!(!closed_b.get());
    assert!(f.state.resource_table.get::<TrackedResource>(rid_a).is_err());
    assert_eq!(
        get_scoped_resource::<TrackedResource>(&f.state, rid_b).unwrap().value,
        "request-b"
    );
    cleanup_mux_request(&mut f.state, 2).expect("finish b");
    assert!(closed_b.get());
}

#[test]
fn pending_finalization_stays_owned_until_cancellation_with_a_live_sibling() {
    run_local(async {
        struct PendingResource {
            cancel: Rc<CancelHandle>,
        }
        impl Resource for PendingResource {
            fn close(self: Rc<Self>) {
                self.cancel.cancel();
            }
        }
        let mut f = fixture();
        let scope = resource_scope(&f.state).unwrap();
        let rid = add_scoped_resource(
            &mut f.state,
            scope,
            PendingResource {
                cancel: CancelHandle::new_rc(),
            },
        )
        .unwrap();
        select_request(&mut f.state, 2);
        let (sibling_rid, sibling_closed) = add(&mut f.state, "live-sibling");
        select_request(&mut f.state, 1);
        let state = Rc::new(std::cell::RefCell::new(f.state));
        let irreversible = Rc::new(Cell::new(false));
        let committed = irreversible.clone();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let finalizing = finalize_scoped_resource::<PendingResource, _, _>(state.clone(), rid, move |resource| {
            Ok(async move {
                let _ = started_tx.send(());
                async {
                    let _ = release_rx.await;
                    committed.set(true);
                    Ok(())
                }
                .or_cancel(resource.cancel.clone())
                .await
                .map_err(|_| deno_error::JsErrorBox::generic("cancelled"))?
            })
        });
        tokio::pin!(finalizing);
        tokio::select! {
            _ = started_rx => {}
            result = &mut finalizing => panic!("finalizer must still be pending: {result:?}"),
        }
        select_request(&mut state.borrow_mut(), 2);
        cleanup_mux_request(&mut state.borrow_mut(), 1).expect("cancel owner");
        let _ = release_tx.send(());
        assert!(finalizing.await.is_err());
        assert!(
            !irreversible.get(),
            "cancellation must precede irreversible finalization"
        );
        assert!(!sibling_closed.get());
        assert_eq!(
            get_scoped_resource::<TrackedResource>(&state.borrow(), sibling_rid)
                .unwrap()
                .value,
            "live-sibling"
        );
    });
}

#[test]
fn raw_context_ops_reject_stale_and_unregistered_request_ids() {
    let mut f = fixture();
    init_v8_once(&cfg0());
    let mut runtime =
        JsRuntime::new(rt_exec_deno::exts::unsealed_base_runtime_options().expect("guest base snapshot options"));
    runtime.op_state().borrow_mut().put(f.state.take::<MuxState>());
    runtime
        .execute_script(
            "context-check.js",
            r#"
      const ops = Deno.core.ops;
      if (ops.op_rt_mux_check("wrong-token", 1)) throw Error("forged token accepted");
      if (ops.op_rt_mux_check("test-lane", 0)) throw Error("zero id accepted");
      if (ops.op_rt_mux_check("test-lane", 99)) throw Error("unknown id accepted");
      if (!ops.op_rt_mux_check("test-lane", 1)) throw Error("live owner refused");
      ops.op_rt_ctx(2);
    "#,
        )
        .expect("raw context validation");
    assert_eq!(runtime.op_state().borrow().borrow::<MuxState>().current, 2);
    cleanup_mux_request(&mut runtime.op_state().borrow_mut(), 1).expect("cancel a");
    runtime
        .execute_script(
            "stale-context-check.js",
            r#"
      if (ops.op_rt_mux_check("test-lane", 1)) throw Error("stale id accepted");
      ops.op_rt_ctx(1);
    "#,
        )
        .expect("stale context rejected");
    assert!(resource_scope(&runtime.op_state().borrow()).is_err());
    runtime
        .execute_script("sibling-context-check.js", "ops.op_rt_ctx(2);")
        .expect("sibling still active");
    assert_eq!(resource_scope(&runtime.op_state().borrow()).unwrap(), Some(2));
}

#[test]
fn serial_only_capabilities_refuse_direct_ops_in_a_mux_isolate() {
    run_local(async {
        init_v8_once(&cfg0());
        let mut runtime =
            JsRuntime::new(rt_exec_deno::exts::unsealed_base_runtime_options().expect("guest base snapshot options"));
        runtime.op_state().borrow_mut().put(MuxState {
            token: "test-lane".into(),
            current: 0,
            reqs: HashMap::new(),
        });
        runtime
            .execute_script(
                "serial-op-denials.js",
                r#"
          const ops = Deno.core.ops;
          for (const invoke of [
            () => ops.op_rt_storage_delete_all(),
            () => ops.op_rt_alarm_set(true, 1),
            () => ops.op_rt_ws_count({}),
            () => ops.op_rt_sqlite_open(),
          ]) {
            let code;
            try { invoke(); } catch (e) { code = e.message; }
            if (code !== "serial_only") throw Error("wrong synchronous denial: " + code);
          }
          globalThis.streamDenials = 0;
          Promise.all([
            () => ops.op_rt_stream_append({ topic: "x", entries: [] }, new Uint8Array()),
            () => ops.op_rt_stream_read({ topic: "x", partition: null, kind: "earliest", value: 0, limit: 1 }),
            () => ops.op_rt_stream_info("x"),
          ].map(async (invoke) => {
            let code;
            try { await invoke(); } catch (e) { code = e.message; }
            if (code !== "serial_only") throw Error("wrong async denial: " + code);
            globalThis.streamDenials++;
          }));
        "#,
            )
            .expect("synchronous capabilities denied");
        runtime
            .run_event_loop(Default::default())
            .await
            .expect("stream capabilities denied");
        runtime
            .execute_script(
                "stream-denial-count.js",
                "if (globalThis.streamDenials !== 3) throw Error('missing stream denials');",
            )
            .expect("all stream operations were exercised");
    });
}

const CALLBACK_APP: &str = r#"
import { kv } from "std:kv";
const boot = crypto.randomUUID();
const bus = new EventTarget();
let ready = false;
export default async (req: Request) => {
  const path = new URL(req.url).pathname;
  if (path === "/listen") {
    await new Promise<void>((resolve, reject) => {
      bus.addEventListener("work", () => {
        (async () => {
          console.log("event:A");
          await Promise.resolve();
          await kv.set("mux-callback-owner", "A");
          console.log("host:" + await kv.get("mux-callback-owner"));
          await new Promise((r) => setTimeout(r, 20));
          console.log("timer:A");
          resolve();
        })().catch(reject);
      }, { once: true });
      ready = true;
    });
  } else if (path === "/fire") {
    while (!ready) await new Promise((r) => setTimeout(r, 1));
    console.log("before:B");
    bus.dispatchEvent(new Event("work"));
    await kv.set("mux-callback-sibling", "B");
    await new Promise((r) => setTimeout(r, 60));
    console.log("after:B");
  } else if (path === "/stale") {
    bus.addEventListener("stale", () => console.log("stale-event:A"));
    setTimeout(() => console.log("stale-timer:A"), 30);
  } else if (path === "/poke") {
    bus.dispatchEvent(new Event("stale"));
    await new Promise((r) => setTimeout(r, 80));
    console.log("poke:B");
  }
  return Response.json({ boot });
};
"#;

fn callback_spec(path: &str) -> rt_types::TaskSpec {
    spec()
        .knobs(ServiceKnobs {
            reuse_isolates: true,
            ..ServiceKnobs::default()
        })
        .http_get(path)
        .finish()
}

#[test]
fn event_callbacks_keep_their_registration_owner_across_host_ops_and_timers() {
    run_local(async {
        let mut h = Harness::new(DenoExecutorConfig {
            mux_max_requests: 4,
            ..cfg0()
        });
        let p = h.prepare(&ts_upload(CALLBACK_APP)).await;
        let warm = read(h.run(callback_spec("/"), &p).await.outcome).await.json();
        let (ta, a) = h.start(callback_spec("/listen"), &p);
        let (tb, b) = h.start(callback_spec("/fire"), &p);
        let (a, b) = tokio::join!(a, b);
        assert_eq!(read(a).await.json()["boot"], warm["boot"]);
        assert_eq!(read(b).await.json()["boot"], warm["boot"]);
        h.settle(Duration::from_millis(30)).await;
        let records = h.log_records();
        let logs_a: Vec<_> = records
            .iter()
            .filter(|r| r.task_id == Some(ta))
            .map(|r| r.msg.as_str())
            .collect();
        let logs_b: Vec<_> = records
            .iter()
            .filter(|r| r.task_id == Some(tb))
            .map(|r| r.msg.as_str())
            .collect();
        assert_eq!(logs_a, ["event:A", "host:A", "timer:A"]);
        assert_eq!(logs_b, ["before:B", "after:B"]);
    });
}

#[test]
fn finished_request_callbacks_and_timers_cannot_borrow_the_next_requests_identity() {
    run_local(async {
        let mut h = Harness::new(DenoExecutorConfig {
            mux_max_requests: 4,
            ..cfg0()
        });
        let p = h.prepare(&ts_upload(CALLBACK_APP)).await;
        let warm = read(h.run(callback_spec("/"), &p).await.outcome).await.json();
        let (ta, a) = h.start(callback_spec("/stale"), &p);
        assert_eq!(read(a.await).await.json()["boot"], warm["boot"]);
        h.settle(Duration::from_millis(10)).await;
        let (tb, b) = h.start(callback_spec("/poke"), &p);
        assert_eq!(read(b.await).await.json()["boot"], warm["boot"]);
        h.settle(Duration::from_millis(20)).await;
        let records = h.log_records();
        assert!(
            records.iter().all(|r| !r.msg.starts_with("stale-")),
            "finished request callback executed: {records:?}"
        );
        assert!(!records.iter().any(|r| r.task_id == Some(ta) && r.msg == "poke:B"));
        assert!(records.iter().any(|r| r.task_id == Some(tb) && r.msg == "poke:B"));
    });
}
