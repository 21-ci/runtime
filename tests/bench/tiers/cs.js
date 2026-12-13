// Standalone engines have no std:kv. This is explicitly compute-only, not the
// rt data-backed cs case; reports preserve that distinction.
const IDX = __IDX__;
export default { async fetch(req) {
  const q = new URL(req.url).searchParams.get('q') ?? '';
  const doc = {};
  for (let i = 0; i < 64; i++) doc[`f${i}`] = `salt-${IDX}:${IDX}:${i}:${q}`;
  const hash = new Uint8Array(await crypto.subtle.digest('SHA-256',new TextEncoder().encode(JSON.stringify(doc))));
  return Response.json({svc:IDX,hex:Array.from(hash.subarray(0,8),b=>b.toString(16).padStart(2,'0')).join('')});
}};
