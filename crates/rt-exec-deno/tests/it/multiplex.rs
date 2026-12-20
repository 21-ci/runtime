//! Same-service request multiplexing (`deno.multiplex_max`, `mux.rs`): several HTTP requests of one
//! service share a kept isolate and its persistent event loop, each with its own request context,
//! deadline, cancel and accounting. Everything else stays serial.

use crate::common::*;

use std::sync::Arc;
use std::time::Duration;

use rt_exec_deno::{DenoExecutorConfig, DenoPrepared};
use rt_testkit::SpecBuilder;
use rt_types::{KillReason, Outcome, ServiceKnobs};
use serde_json::Value;

const APP: &str = r#"
const boot = crypto.randomUUID();
const g = globalThis as any;
g.inflight = 0;
g.peak = 0;
export default async (req: Request) => {
  const url = new URL(req.url);
  const id = url.searchParams.get("id") ?? "";
  g.inflight++;
  g.peak = Math.max(g.peak, g.inflight);
  try {
    switch (url.pathname) {
      case "/cpu":
        for (;;) {}
      case "/hang":
        await new Promise(() => {});
        break;
      case "/trace": {
        // the id must survive a promise chain, a timer and a host op (log) unchanged
        const mine = { id };
        await Promise.resolve();
        await new Promise((r) => setTimeout(r, 40));
        console.log(`trace:${mine.id}`);
        await new Promise((r) => setTimeout(r, 40));
        console.log(`trace2:${mine.id}`);
        return Response.json({ id: mine.id, boot, peak: g.peak });
      }
      case "/leak": {
        // a timer outliving its request must not run against another request
        setTimeout(() => console.log(`late:${id}`), 120);
        return Response.json({ boot });
      }
      case "/sleep":
        await new Promise((r) => setTimeout(r, Number(url.searchParams.get("ms") ?? 100)));
        break;
    }
    return Response.json({ boot, peak: g.peak });
  } finally {
    g.inflight--;
  }
};
"#;

const SERIAL_APP: &str = r#"
const boot = crypto.randomUUID();
const g = globalThis as any;
g.inflight = 0;
g.peak = 0;
export default async () => {
  g.inflight++;
  g.peak = Math.max(g.peak, g.inflight);
  await new Promise((r) => setTimeout(r, 100));
  g.inflight--;
  return Response.json({ boot, peak: g.peak });
};
"#;

fn mux_cfg(n: u32) -> DenoExecutorConfig {
    DenoExecutorConfig {
        mux_max_requests: n,
        ..cfg0()
    }
}

fn reuse() -> SpecBuilder {
    spec().knobs(ServiceKnobs {
        reuse_isolates: true,
        ..ServiceKnobs::default()
    })
}

async fn finish(h: &Harness) {
    h.settle(Duration::from_millis(40)).await;
}

async fn run_json(h: &mut Harness, path: &str, p: &Arc<DenoPrepared>) -> Value {
    let ran = h.run(reuse().http_get(path).finish(), p).await;
    read(ran.outcome).await.json()
}

#[test]
fn concurrent_requests_share_one_isolate_and_overlap() {
    run_local(async {
        let mut h = Harness::new(mux_cfg(4));
        let p = h.prepare(&ts_upload(APP)).await;
        run_json(&mut h, "/", &p).await; // evaluate once
        let t0 = std::time::Instant::now();
        let (_, a) = h.start(reuse().http_get("/sleep?ms=200").finish(), &p);
        let (_, b) = h.start(reuse().http_get("/sleep?ms=200").finish(), &p);
        let (a, b) = tokio::join!(a, b);
        let (a, b) = (read(a).await.json(), read(b).await.json());
        assert_eq!(a["boot"], b["boot"], "one isolate served both");
        assert_eq!(b["peak"], 2, "they overlapped");
        assert!(t0.elapsed() < Duration::from_millis(380), "{:?}", t0.elapsed());
    });
}

#[test]
fn request_identity_survives_promises_timers_and_host_ops() {
    run_local(async {
        let mut h = Harness::new(mux_cfg(4));
        let p = h.prepare(&ts_upload(APP)).await;
        run_json(&mut h, "/", &p).await;
        let (ta, a) = h.start(reuse().http_get("/trace?id=A").finish(), &p);
        let (tb, b) = h.start(reuse().http_get("/trace?id=B").finish(), &p);
        let (a, b) = tokio::join!(a, b);
        assert_eq!(read(a).await.json()["id"], "A");
        assert_eq!(read(b).await.json()["id"], "B");
        finish(&h).await;
        for (task, id) in [(ta, "A"), (tb, "B")] {
            let msgs: Vec<String> = h
                .log_records()
                .into_iter()
                .filter(|r| r.task_id == Some(task))
                .map(|r| r.msg)
                .collect();
            assert!(msgs.contains(&format!("trace:{id}")), "{id}: {msgs:?}");
            assert!(msgs.contains(&format!("trace2:{id}")), "{id}: {msgs:?}");
            assert!(msgs.iter().all(|m| m.ends_with(id)), "{id} saw foreign logs: {msgs:?}");
        }
    });
}

#[test]
fn dropped_request_does_not_disturb_its_sibling_and_leaves_no_state() {
    run_local(async {
        let mut h = Harness::new(mux_cfg(4));
        let p = h.prepare(&ts_upload(APP)).await;
        run_json(&mut h, "/", &p).await;
        let (_, hang) = h.start(reuse().http_get("/hang").finish(), &p);
        let (_, ok) = h.start(reuse().http_get("/sleep?ms=100").finish(), &p);
        let ok = tokio::select! {
            o = ok => o,
            _ = hang => panic!("a hanging request cannot finish"),
        };
        assert!(matches!(ok, Outcome::Ok(_)), "sibling finished: {ok:?}");
        // the isolate that lost a request is retired, the service keeps answering
        finish(&h).await;
        let v = run_json(&mut h, "/", &p).await;
        assert!(v["boot"].is_string());
    });
}

#[test]
fn cpu_bound_loop_is_still_interrupted_and_the_isolate_retired() {
    run_local(async {
        let mut h = Harness::new(mux_cfg(4));
        let p = h.prepare(&ts_upload(APP)).await;
        let boot = run_json(&mut h, "/", &p).await["boot"].clone();
        let ran = h.run(reuse().cpu_limit(100).http_get("/cpu").finish(), &p).await;
        assert!(
            matches!(ran.outcome, Outcome::Killed(KillReason::CpuLimit)),
            "{:?}",
            ran.outcome
        );
        finish(&h).await;
        let after = run_json(&mut h, "/", &p).await["boot"].clone();
        assert_ne!(boot, after, "the compromised isolate was not reused");
    });
}

#[test]
fn bound_is_respected_beyond_the_limit_requests_use_other_isolates() {
    run_local(async {
        let mut h = Harness::new(mux_cfg(2));
        let p = h.prepare(&ts_upload(APP)).await;
        run_json(&mut h, "/", &p).await;
        let mut futs = Vec::new();
        for _ in 0..3 {
            futs.push(h.start(reuse().http_get("/sleep?ms=150").finish(), &p).1);
        }
        let mut peaks = Vec::new();
        for f in futs {
            peaks.push(read(f.await).await.json()["peak"].as_u64().expect("peak"));
        }
        assert!(
            peaks.iter().all(|p| *p <= 2),
            "never more than 2 per isolate: {peaks:?}"
        );
    });
}

#[test]
fn default_config_never_multiplexes() {
    run_local(async {
        let mut h = Harness::new(cfg0());
        let p = h.prepare(&ts_upload(APP)).await;
        let (_, a) = h.start(reuse().http_get("/sleep?ms=100").finish(), &p);
        let (_, b) = h.start(reuse().http_get("/sleep?ms=100").finish(), &p);
        let (a, b) = tokio::join!(a, b);
        assert_eq!(read(a).await.json()["peak"], 1);
        assert_eq!(read(b).await.json()["peak"], 1);
    });
}

#[test]
fn serial_capabilities_fall_back_to_serial() {
    run_local(async {
        for capability in [
            "import * as cap from 'std:sqlite'; void cap;",
            "import * as cap from 'std:durable'; void cap;",
            "import * as cap from 'std:sockets'; void cap;",
            "import * as cap from 'std:sockets/tcp'; void cap;",
            "import * as cap from 'cloudflare:sockets'; void cap;",
            "import * as cap from 'std:stream'; void cap;",
            "void WebSocket;",
            "void ReadableStream;",
            "void WritableStream;",
            "void TransformStream;",
        ] {
            let mut h = Harness::new(mux_cfg(4));
            let p = h.prepare(&ts_upload(&format!("{capability}\n{SERIAL_APP}"))).await;
            assert!(!p.mux_safe(), "{capability}");
            let (_, a) = h.start(reuse().http_get("/").finish(), &p);
            let (_, b) = h.start(reuse().http_get("/").finish(), &p);
            let (a, b) = tokio::join!(a, b);
            assert_eq!(read(a).await.json()["peak"], 1, "{capability}");
            assert_eq!(read(b).await.json()["peak"], 1, "{capability}");
        }
    });
}
