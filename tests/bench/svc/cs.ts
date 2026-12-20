// Context-switch benchmark service (tests/bench/run.sh): deployed N times as distinct services
// `cs-<i>` (the harness substitutes IDX, so every copy has its own source digest and artifact).
// One request = one KV read (the service's config record, written on its first request) plus a
// small compute (build and serialize a 64-entry document, SHA-256 of it).
import { kv } from "std:kv";

const IDX = __IDX__;

export default async function (req: Request): Promise<Response> {
  let cfg = await kv.get<{ idx: number; salt: string }>("cfg");
  if (cfg === null) {
    cfg = { idx: IDX, salt: crypto.randomUUID() };
    await kv.set("cfg", cfg);
  }
  const q = new URL(req.url).searchParams.get("q") ?? "";
  const doc: Record<string, string> = {};
  for (let i = 0; i < 64; i++) doc[`f${i}`] = `${cfg.salt}:${IDX}:${i}:${q}`;
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(JSON.stringify(doc)));
  const hex = Array.from(new Uint8Array(digest).subarray(0, 8), (b) => b.toString(16).padStart(2, "0")).join("");
  return Response.json({ svc: IDX, hex });
}
