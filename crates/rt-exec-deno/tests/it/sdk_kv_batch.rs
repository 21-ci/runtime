//! `std:kv` `setMany` / `deleteMany` from a Deno guest: one atomic write, per-key answers, the
//! shared batch bounds and key checks, and the configured durability of the database behind it.

use crate::common;

use common::*;
use rt_store::{Durability, SqlValue};
use serde_json::json;

const BATCH_API: &str = "import { kv } from 'std:kv';\n\
const code = async (f: () => Promise<unknown>) => { try { await f(); return 'ok'; } catch (e) { return (e as { code?: string }).code ?? String(e); } };\n\
export default async () => {\n\
  const out: Record<string, unknown> = {};\n\
  await kv.setMany([['a', 1], ['b', 'two'], ['c', new Uint8Array([3, 4])], ['a', 9]]);\n\
  out.a = await kv.get('a');\n\
  out.b = await kv.get('b');\n\
  out.c = Array.from((await kv.get('c')) as Uint8Array);\n\
  await kv.setMany([['t', 1]], { ttlSeconds: 60 });\n\
  const left = await kv.ttl('t');\n\
  out.ttl = typeof left === 'number' && left > 55 && left <= 60;\n\
  out.deleted = await kv.deleteMany(['a', 'nope', 'b']);\n\
  out.goneA = await kv.get('a');\n\
  out.goneB = await kv.get('b');\n\
  out.emptySet = await code(() => kv.setMany([]));\n\
  out.emptyDelete = await kv.deleteMany([]);\n\
  const big = Array.from({ length: 129 }, (_, i) => ['k' + i, i] as [string, number]);\n\
  out.tooMany = await code(() => kv.setMany(big));\n\
  out.tooManyDelete = await code(() => kv.deleteMany(big.map((e) => e[0])));\n\
  out.noneWritten = await kv.get('k0');\n\
  out.badKey = await code(() => kv.setMany([['ok', 1], ['', 2]]));\n\
  out.badKeyAtomic = await kv.get('ok');\n\
  out.badShape = await code(() => kv.setMany([['x'] as any]));\n\
  out.notArray = await code(() => kv.setMany('x' as any));\n\
  out.badTtl = await code(() => kv.setMany([['y', 1]], { ttlSeconds: -1 }));\n\
  out.badTtlAtomic = await kv.get('y');\n\
  out.bigValue = await code(() => kv.setMany([['v', new Uint8Array(9 * 1024 * 1024)]]));\n\
  return Response.json(out);\n\
};\n";

#[test]
fn ac_dno_kv_batch_writes_and_deletes_atomically_and_enforces_bounds() {
    run_local(async {
        let mut h = Harness::new(cfg0());
        let p = h.prepare(&ts_upload(BATCH_API)).await;
        let (got, _) = h.get("/", &p).await;
        assert_eq!(got.status, 200, "{}", got.text());
        assert_eq!(
            got.json(),
            json!({
                "a": 9, "b": "two", "c": [3, 4], "ttl": true,
                "deleted": [true, false, true], "goneA": null, "goneB": null,
                "emptySet": "ok", "emptyDelete": [],
                "tooMany": "validation_failed", "tooManyDelete": "validation_failed",
                "noneWritten": null,
                "badKey": "validation_failed", "badKeyAtomic": null,
                "badShape": "validation_failed", "notArray": "validation_failed",
                "badTtl": "validation_failed", "badTtlAtomic": null,
                "bigValue": "kv_value_too_large",
            })
        );
    });
}

const WRITE_ONE: &str = "import { kv } from 'std:kv';\n\
export default async () => { await kv.setMany([['d', 1], ['e', 2]]); return new Response('ok'); };\n";

/// `synchronous` pragma of the service database behind a guest `setMany` under `durability`.
async fn synchronous_after_batch(durability: Durability) -> i64 {
    let mut h = Harness::with_data(cfg0(), move |d| d.durability = durability);
    let p = h.prepare(&ts_upload(WRITE_ONE)).await;
    let spec = spec().http_get("/").finish();
    let service = spec.service.service;
    let (_, outcome) = h.start(spec, &p);
    let got = read(outcome.await).await;
    assert_eq!(got.status, 200, "{}", got.text());
    match h.data.pragma(service, "synchronous").await.expect("pragma") {
        SqlValue::Integer(n) => n,
        other => panic!("synchronous pragma: {other:?}"),
    }
}

#[test]
fn ac_dno_kv_batch_commits_with_the_configured_durability() {
    run_local(async {
        assert_eq!(synchronous_after_batch(Durability::Normal).await, 1, "NORMAL");
        assert_eq!(synchronous_after_batch(Durability::Full).await, 2, "FULL");
    });
}
