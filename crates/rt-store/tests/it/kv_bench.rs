//! Throughput probe for the KV hot path (run with `--ignored --nocapture`): `incr` and `get`
//! from `c` concurrent tasks over one service, the load the kv-counter sample puts on the store.

use crate::common;

use std::time::Instant;

use common::*;
use rt_store::{KvSetOptions, ServiceDataStore};

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "benchmark"]
async fn kv_incr_get_throughput() {
    for c in [10usize, 50] {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = data(dir.path());
        let per = 4000 / c;
        for op in ["incr", "get"] {
            let t = Instant::now();
            let mut hs = Vec::new();
            for i in 0..c {
                let kv = store.kv(svc(1));
                hs.push(tokio::spawn(async move {
                    for j in 0..per {
                        let k = format!("counters/{}", (i + j) % 8);
                        if op == "incr" {
                            kv.incr(k.as_bytes(), 1, KvSetOptions::default()).await.expect("incr");
                        } else {
                            kv.get(k.as_bytes()).await.expect("get");
                        }
                    }
                }));
            }
            for h in hs {
                h.await.expect("join");
            }
            let s = t.elapsed().as_secs_f64();
            println!("BENCH c={c} {op}: {:.0} ops/s", (per * c) as f64 / s);
        }
    }
}
