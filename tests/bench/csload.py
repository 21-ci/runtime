#!/usr/bin/env python3
"""Context-switch load client (tests/bench/run.sh), stdlib only, runs on the load box.

Each request goes to a uniformly random service `/s/<prefix><i>/` (i in 0..n-1) over a pool of
keep-alive HTTP/1.1 connections, and is classified from the node's `server-timing` header:

  cold_disk   wait_runtime > 0: the prepared runtime was not in T1 (RAM), the task waited for the
              T2 (disk) load. In the `random` mode every artifact was already built by the warm pass.
  hot_fresh   wait_runtime = 0, init >= --init-ms: T1 hit, a new isolate evaluated the module.
  hot_reuse   wait_runtime = 0, init <  --init-ms: T1 hit on a kept (reused) isolate.
  cold_scratch  `--mode first`: every service hit exactly once, in random order, right after a lazy
              deploy: the request waits for the build (T3 -> T2 -> T1).

Usage:
  csload.py --host H --port P --prefix cs- --n 1000 --conc 50 --secs 30 --mode random --out f.json
  csload.py ... --mode first          # one request per service (cold from scratch)
Prints and writes a JSON summary: rps, status counts, errors, per-class latency percentiles (ms),
wait_runtime / init percentiles per class, and the client's own CPU seconds.
"""
import argparse
import asyncio
import json
import random
import re
import resource
import time

TIMING = re.compile(r"(queue|wait_runtime|init|exec);dur=([0-9.]+)")


def pct(xs, p):
    if not xs:
        return None
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(p / 100.0 * len(xs)))], 3)


async def request(conn, host, port, path, timeout):
    reader, writer = conn
    writer.write(f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\nUser-Agent: rt-bench-cs\r\n\r\n".encode())
    head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout)
    lines = head.decode("latin-1").split("\r\n")
    status = int(lines[0].split(" ", 2)[1])
    hdr = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            hdr[k.strip().lower()] = v.strip()
    if "content-length" in hdr:
        await asyncio.wait_for(reader.readexactly(int(hdr["content-length"])), timeout)
    elif hdr.get("transfer-encoding", "").lower() == "chunked":
        while True:
            size = int((await asyncio.wait_for(reader.readuntil(b"\r\n"), timeout)).split(b";")[0], 16)
            await asyncio.wait_for(reader.readexactly(size + 2), timeout)
            if size == 0:
                break
    else:
        raise ConnectionError("response without length")
    return status, hdr, hdr.get("connection", "").lower() == "close"


async def worker(a, paths, deadline, rec):
    conn = None
    while True:
        if a.mode == "first":
            if not paths:
                return
            path = paths.pop()
        else:
            if time.monotonic() >= deadline:
                break
            path = f"/s/{a.prefix}{random.randrange(a.n)}/"
        t0 = time.perf_counter()
        try:
            if conn is None:
                conn = await asyncio.wait_for(asyncio.open_connection(a.host, a.port), a.timeout)
            status, hdr, close = await request(conn, a.host, a.port, path, a.timeout)
            ms = (time.perf_counter() - t0) * 1000
            st = dict((k, float(v)) for k, v in TIMING.findall(hdr.get("server-timing", "")))
            rec.append((ms, status, st.get("wait_runtime"), st.get("init")))
            if close:
                conn[1].close()
                conn = None
        except Exception as e:  # noqa: BLE001 -- every failure is counted, the run goes on
            rec.append(((time.perf_counter() - t0) * 1000, type(e).__name__, None, None))
            if conn is not None:
                conn[1].close()
            conn = None
    if conn is not None:
        conn[1].close()


def classify(a, ms, status, wr, init):
    if not isinstance(status, int):
        return "error"
    if a.mode == "first":
        return "cold_scratch"
    if wr is None:
        return "no_timing"  # non-2xx outcomes carry no server-timing
    if wr > 0:
        return "cold_disk"
    return "hot_fresh" if init is not None and init >= a.init_ms else "hot_reuse"


async def main():
    p = argparse.ArgumentParser()
    p.add_argument("--host", required=True)
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--prefix", default="cs-")
    p.add_argument("--n", type=int, required=True)
    p.add_argument("--start", type=int, default=0, help="--mode first: services start..n-1 only")
    p.add_argument("--conc", type=int, default=10)
    p.add_argument("--secs", type=float, default=30)
    p.add_argument("--mode", choices=["random", "first"], default="random")
    p.add_argument("--init-ms", type=float, default=0.5, help="init below this = reused isolate")
    p.add_argument("--timeout", type=float, default=60)
    p.add_argument("--out")
    a = p.parse_args()

    paths = [f"/s/{a.prefix}{i}/" for i in range(a.start, a.n)]
    random.shuffle(paths)
    rec = []
    t0 = time.monotonic()
    ru0 = resource.getrusage(resource.RUSAGE_SELF)
    await asyncio.gather(*(worker(a, paths, t0 + a.secs, rec) for _ in range(a.conc)))
    wall = time.monotonic() - t0
    ru1 = resource.getrusage(resource.RUSAGE_SELF)
    cpu = (ru1.ru_utime - ru0.ru_utime) + (ru1.ru_stime - ru0.ru_stime)

    statuses, classes = {}, {}
    for ms, status, wr, init in rec:
        statuses[str(status)] = statuses.get(str(status), 0) + 1
        c = classes.setdefault(classify(a, ms, status, wr, init), {"ms": [], "wr": [], "init": []})
        c["ms"].append(ms)
        if wr is not None:
            c["wr"].append(wr)
        if init is not None:
            c["init"].append(init)
    allms = [r[0] for r in rec if isinstance(r[1], int)]
    out = {
        "mode": a.mode, "n": a.n, "conc": a.conc, "wall_s": round(wall, 2), "requests": len(rec),
        "rps": round(len(rec) / wall, 1) if wall else 0, "status": statuses,
        "client_cpu_pct": round(100 * cpu / wall, 1) if wall else 0,
        "all": {k: pct(allms, q) for k, q in (("p50", 50), ("p90", 90), ("p99", 99), ("p999", 99.9))},
        "classes": {
            k: {
                "count": len(v["ms"]), "share_pct": round(100 * len(v["ms"]) / len(rec), 2),
                **{q: pct(v["ms"], x) for q, x in (("p50", 50), ("p90", 90), ("p99", 99), ("p999", 99.9))},
                "wait_runtime_p50": pct(v["wr"], 50), "wait_runtime_p99": pct(v["wr"], 99),
                "init_p50": pct(v["init"], 50), "init_p99": pct(v["init"], 99),
            }
            for k, v in sorted(classes.items())
        },
    }
    s = json.dumps(out, indent=1)
    if a.out:
        with open(a.out, "w") as f:
            f.write(s)
    print(s)


asyncio.run(main())
