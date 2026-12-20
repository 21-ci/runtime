// Data benchmark service template (tests/bench/run.sh). The harness substitutes MODE and STORES
// and deploys one copy per (category x store combo), e.g. slug `b-read-sql-kv`.
//
//   GET /         one unit of work for MODE over every store in STORES
//   GET /seed     ?part=N (0..SEED_PARTS-1): seeds slice N of every store in STORES
//   GET /count    sanity counts (rows, kv sample, blob sample)
//
// Data shape (per service, std:* stores are per-service):
//   SQL   items(id PK, cat, ts, name, payload) + index (cat, ts); 10,000 seeded rows.
//         read  = point select by id + range scan (cat = ? AND ts >= ? ORDER BY ts LIMIT 20)
//         write = INSERT a new row + UPDATE a random seeded row
//   KV    10,000 keys `k/<n>` with ~200-byte JSON values.
//         read  = 2 x get        write = 1 x set (overwrite in the same keyspace)
//   Blob  256 seeded objects `o/<n>`, 4..64 KiB (size fixed per n).
//         read  = get one and drain the stream    write = put `w/<0..511>`, 4..64 KiB random bytes
//   MODE  read | write | rw (rw = the read unit and the write unit in the same request)
import { sql } from "std:sql";
import { kv } from "std:kv";
import { blob } from "std:blob";

const MODE = "__MODE__" as "read" | "write" | "rw";
const STORES = new Set("__STORES__".split("+"));

const ROWS = 10_000;
const KEYS = 10_000;
const OBJECTS = 256;
const WRITE_OBJECTS = 512;
const SEED_PARTS = 10;
const CATS = 100;

const rnd = (n: number) => Math.floor(Math.random() * n);
const blobSize = (n: number) => 4096 + ((n * 2654435761) % (60 * 1024 + 1)); // 4..64 KiB, fixed per n
const filler = (n: number) => "x".repeat(n);

function randomBytes(len: number): Uint8Array {
  const b = new Uint8Array(len);
  for (let off = 0; off < len; off += 65536) crypto.getRandomValues(b.subarray(off, Math.min(len, off + 65536)));
  return b;
}

let schemaReady = false;
async function ensureSchema() {
  if (schemaReady) return;
  await sql.batch([
    `CREATE TABLE IF NOT EXISTS items (
       id INTEGER PRIMARY KEY, cat INTEGER NOT NULL, ts INTEGER NOT NULL,
       name TEXT NOT NULL, payload TEXT NOT NULL)`,
    `CREATE INDEX IF NOT EXISTS items_cat_ts ON items (cat, ts)`,
  ], "write");
  schemaReady = true;
}

// ---------------------------------------------------------------- seed
async function seed(part: number) {
  const out: Record<string, number> = {};
  if (STORES.has("sql")) {
    await ensureSchema();
    const per = ROWS / SEED_PARTS, first = part * per + 1;
    const stmts = [];
    for (let i = first; i < first + per; i += 100) {
      const vals: unknown[] = [];
      const ph: string[] = [];
      for (let id = i; id < i + 100; id++) {
        ph.push("(?, ?, ?, ?, ?)");
        vals.push(id, id % CATS, id * 10, `item-${id}`, filler(150));
      }
      stmts.push({ sql: `INSERT OR REPLACE INTO items (id, cat, ts, name, payload) VALUES ${ph.join(",")}`, args: vals });
    }
    await sql.batch(stmts, "write");
    out.sql = per;
  }
  if (STORES.has("kv")) {
    const per = KEYS / SEED_PARTS, first = part * per;
    for (let i = first; i < first + per; i += 50) {
      const ops = [];
      for (let k = i; k < i + 50; k++) ops.push(kv.set(`k/${k}`, { n: k, name: `key-${k}`, pad: filler(160) }));
      await Promise.all(ops);
    }
    out.kv = per;
  }
  if (STORES.has("blob")) {
    const per = Math.ceil(OBJECTS / SEED_PARTS), first = part * per;
    let n = 0;
    for (let o = first; o < Math.min(OBJECTS, first + per); o++, n++) {
      await blob.put(`o/${o}`, randomBytes(blobSize(o)), { contentType: "application/octet-stream" });
    }
    out.blob = n;
  }
  return out;
}

// ---------------------------------------------------------------- work units
async function sqlRead() {
  const id = 1 + rnd(ROWS);
  const p = await sql.execute("SELECT id, cat, ts, name FROM items WHERE id = ?", [id]);
  const r = await sql.execute(
    "SELECT id, ts, name FROM items WHERE cat = ? AND ts >= ? ORDER BY ts LIMIT 20",
    [rnd(CATS), rnd(ROWS * 10)],
  );
  return p.rows.length + r.rows.length;
}
async function sqlWrite() {
  const now = Date.now();
  const ins = await sql.execute(
    "INSERT INTO items (cat, ts, name, payload) VALUES (?, ?, ?, ?)",
    [rnd(CATS), now, `new-${now}`, filler(150)],
  );
  const up = await sql.execute("UPDATE items SET ts = ?, name = ? WHERE id = ?", [now, `upd-${now}`, 1 + rnd(ROWS)]);
  return ins.rowsAffected + up.rowsAffected;
}
async function kvRead() {
  const [a, b] = await Promise.all([kv.get(`k/${rnd(KEYS)}`), kv.get(`k/${rnd(KEYS)}`)]);
  return (a ? 1 : 0) + (b ? 1 : 0);
}
async function kvWrite() {
  const k = rnd(KEYS);
  await kv.set(`k/${k}`, { n: k, name: `key-${k}`, at: Date.now(), pad: filler(160) });
  return 1;
}
async function blobRead() {
  const obj = await blob.get(`o/${rnd(OBJECTS)}`);
  if (!obj) return 0;
  let n = 0;
  const reader = obj.body.getReader();
  for (;;) {
    const r = await reader.read();
    if (r.done) break;
    n += r.value.byteLength;
  }
  return n;
}
async function blobWrite() {
  const len = 4096 + rnd(60 * 1024 + 1);
  await blob.put(`w/${rnd(WRITE_OBJECTS)}`, randomBytes(len), { contentType: "application/octet-stream" });
  return len;
}

const READ: Record<string, () => Promise<number>> = { sql: sqlRead, kv: kvRead, blob: blobRead };
const WRITE: Record<string, () => Promise<number>> = { sql: sqlWrite, kv: kvWrite, blob: blobWrite };

async function work() {
  if (STORES.has("sql")) await ensureSchema();
  const out: Record<string, number> = {};
  for (const s of STORES) {
    if (MODE !== "write") out[`${s}_r`] = await READ[s]();
    if (MODE !== "read") out[`${s}_w`] = await WRITE[s]();
  }
  return out;
}

export default async function (req: Request): Promise<Response> {
  const url = new URL(req.url);
  const path = url.pathname.replace(/\/+$/, "") || "/";
  try {
    if (path === "/") return Response.json(await work());
    if (path === "/seed") return Response.json(await seed(Number(url.searchParams.get("part") ?? "0")));
    if (path === "/count") {
      const out: Record<string, unknown> = {};
      if (STORES.has("sql")) {
        await ensureSchema();
        out.rows = Number((await sql.execute("SELECT COUNT(*) FROM items")).rows[0][0]);
      }
      if (STORES.has("kv")) out.kv_last = (await kv.get(`k/${KEYS - 1}`)) !== null;
      if (STORES.has("blob")) out.blob_last = (await blob.head(`o/${OBJECTS - 1}`))?.size ?? null;
      return Response.json(out);
    }
    return Response.json({ error: "not found" }, { status: 404 });
  } catch (e) {
    console.error(e);
    return Response.json({ error: (e as Error).message }, { status: 500 });
  }
}
