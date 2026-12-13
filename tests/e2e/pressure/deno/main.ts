// Pressure / abuse handler for the Deno executor (same routes as ../wasm/src/lib.rs).
//   /mix            CPU (200k mul-add) + 8 MiB alloc (touched) + async SHA-256 + 64 KiB response + log
//   /cpu?n=N        N mul-add iterations
//   /mem?mb=N       allocate and touch N MiB
//   /io?kb=N        drain the body, SHA-256 it, stream an N KiB response
//   /loop           infinite loop (must be killed by cpu_ms)
//   /alloc?mb=1024  allocate 1 GiB in 1 MiB chunks (must be capped: 502 oom)
//   /spawn?n=N      N concurrent promises + timers + a microtask storm (async fork-bomb)
//   /huge?mb=N      stream an N MiB response

function spin(n: number): number {
  let x = 0x7f4a7c15;
  for (let i = 0; i < n; i++) x = (Math.imul(x, 1664525) + 1013904223) | 0;
  return x;
}

function allocTouch(mb: number): number {
  const keep: Uint8Array[] = [];
  let sum = 0;
  for (let m = 0; m < mb; m++) {
    const a = new Uint8Array(1 << 20);
    for (let i = 0; i < a.length; i += 4096) a[i] = i & 0xff;
    sum += a[4096];
    keep.push(a);
  }
  return sum + keep.length;
}

function stream(total: number): Response {
  const chunk = new Uint8Array(64 * 1024).fill(120);
  let left = total;
  const body = new ReadableStream<Uint8Array>({
    pull(c) {
      if (left <= 0) return c.close();
      const n = Math.min(left, chunk.length);
      c.enqueue(n === chunk.length ? chunk : chunk.subarray(0, n));
      left -= n;
    },
  });
  return new Response(body, { headers: { "content-type": "application/octet-stream" } });
}

export default async function (req: Request): Promise<Response> {
  const url = new URL(req.url);
  const num = (k: string, d: number) => Number(url.searchParams.get(k) ?? d);
  switch (url.pathname) {
    case "/mix": {
      const x = spin(200_000);
      const s = allocTouch(8);
      const h = await crypto.subtle.digest("SHA-256", new Uint8Array(64 * 1024));
      console.log("mix", x, s, new Uint8Array(h)[0]);
      return stream(64 * 1024);
    }
    case "/cpu":
      return new Response(`cpu ${spin(num("n", 1_000_000))}`);
    case "/mem":
      return new Response(`mem ${allocTouch(num("mb", 16))}`);
    case "/alloc":
      return new Response(`mem ${allocTouch(num("mb", 1024))}`);
    case "/io": {
      const body = new Uint8Array(await req.arrayBuffer());
      const h = await crypto.subtle.digest("SHA-256", body);
      console.log("io", body.length, new Uint8Array(h)[0]);
      return stream(num("kb", 64) * 1024);
    }
    case "/loop":
      while (true) { /* spin */ }
    case "/spawn": {
      const n = num("n", 1_000_000);
      const ps: Promise<number>[] = [];
      for (let i = 0; i < n; i++) {
        ps.push(i % 10 === 0 ? new Promise((r) => setTimeout(() => r(i), 0)) : Promise.resolve(i));
      }
      let storm = 0;
      const micro = () => { if (++storm < n) queueMicrotask(micro); };
      queueMicrotask(micro);
      const done = await Promise.all(ps);
      return new Response(`spawned ${done.length} storm ${storm}`);
    }
    case "/huge":
      return stream(num("mb", 512) * 1024 * 1024);
    default:
      return new Response("ok");
  }
}
