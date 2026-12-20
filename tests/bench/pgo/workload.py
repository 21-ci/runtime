#!/usr/bin/env python3
"""PGO / evaluation workload for one `rt` node (stdlib only).

  workload.py --bin target/pgo-instr/release/rt --mode train   --out DIR
  workload.py --bin target/pgo-use/release/rt   --mode measure --out DIR --label pgo

Starts a private node on loopback (bench/rt.toml with a scratch data dir), deploys the services,
drives five phases over keep-alive HTTP and stops the node with SIGTERM so an instrumented binary
flushes its profile (LLVM_PROFILE_FILE is inherited from the caller).

Phases: http-wasm, http-deno (ingress + both executors), storage (SQL/KV/blob over the data
service and sql-todo), scheduler (many distinct services: admission, placement, isolate churn),
mixed (all of them concurrently). `train` runs every phase once with a fixed request budget per
phase; `measure` runs the same phases for a fixed duration and writes results.json (rps, p50, p99
per phase) so builds can be compared on identical work.
"""
import argparse
import http.client
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
BASE_PORT = 18080  # bench/rt.toml public port; the other listeners are offsets of it
TOKEN = "pgo-root-token"
SCHED_SERVICES = 48
DATA_COMBOS = (("rw", "sql+kv+blob"), ("read", "sql"), ("write", "kv"), ("read", "blob"))
SEED_PARTS = 10


@dataclass(frozen=True)
class Phase:
    name: str
    paths: tuple  # request paths, picked round-robin per connection with a per-connection offset
    conns: int
    weight: int = 1  # share of the phase budget inside `mixed`


def data_slug(mode, stores):
    return f"d-{mode}-{stores.replace('+', '-')}"


def render_data_service(template, mode, stores):
    return template.replace("__MODE__", mode).replace("__STORES__", stores)


def sched_slugs(n=SCHED_SERVICES):
    return [f"sched-{i}" for i in range(n)]


def plan(conns=16):
    data = tuple(f"/s/{data_slug(m, s)}/" for m, s in DATA_COMBOS)
    phases = [
        Phase("http-wasm", ("/s/whello/",), conns),
        Phase("http-deno", ("/s/hello/?name=pgo",), conns),
        Phase("storage", data + ("/s/sqltodo/?done=0", "/s/sqltodo/"), conns),
        Phase("scheduler", tuple(f"/s/{s}/" for s in sched_slugs()), conns * 2),
    ]
    mixed = Phase("mixed", tuple(p for ph in phases for p in ph.paths), conns * 2)
    return phases + [mixed]


def percentile(sorted_vals, q):
    if not sorted_vals:
        return 0.0
    return sorted_vals[min(len(sorted_vals) - 1, int(q * len(sorted_vals)))]


def summarize(latencies, seconds, errors):
    s = sorted(latencies)
    return {
        "requests": len(s),
        "errors": errors,
        "rps": round(len(s) / seconds, 1) if seconds > 0 else 0.0,
        "p50_ms": round(percentile(s, 0.50) * 1000, 3),
        "p99_ms": round(percentile(s, 0.99) * 1000, 3),
    }


def node_config(template_text, data_dir, port_base):
    """bench/rt.toml with the data dir and every 127.0.0.1:1xxxx listener moved by port_base-BASE_PORT."""
    shift = port_base - BASE_PORT
    out = re.sub(r'^data_dir\s*=.*$', f'data_dir = "{data_dir}"', template_text, flags=re.M)
    return re.sub(r'127\.0\.0\.1:(\d+)', lambda m: f"127.0.0.1:{int(m.group(1)) + shift}", out)


class Node:
    def __init__(self, binary, work, port_base):
        self.binary, self.work, self.port = binary, Path(work), port_base
        self.api = f"http://127.0.0.1:{port_base + 1}"
        self.inv = f"http://127.0.0.1:{port_base}"
        self.met = f"http://127.0.0.1:{port_base + 1010}"  # bench/rt.toml: 19090 vs 18080
        self.proc = None

    def start(self, raw_dir):
        data = self.work / "data"
        shutil.rmtree(data, ignore_errors=True)
        data.mkdir(parents=True)
        cfg = self.work / "rt.toml"
        cfg.write_text(node_config((REPO / "bench/rt.toml").read_text(), data, self.port))
        env = dict(os.environ, RT_ROOT_TOKEN=TOKEN, RT_MASTER_KEY=f"{42:064x}", RT_LOG="warn")
        if raw_dir:
            env["LLVM_PROFILE_FILE"] = str(Path(raw_dir) / "rt-%p-%m.profraw")
        log = open(self.work / "node.log", "wb")
        self.proc = subprocess.Popen([self.binary, "serve", "--config", str(cfg)], cwd=REPO, env=env,
                                     stdout=log, stderr=subprocess.STDOUT)
        for _ in range(600):
            if self.proc.poll() is not None:
                raise SystemExit(f"node exited early, see {self.work / 'node.log'}")
            try:
                urllib.request.urlopen(f"{self.met}/readyz", timeout=1).read()
                return
            except Exception:
                time.sleep(0.2)
        raise SystemExit("node did not become ready")

    def stop(self):
        """SIGTERM and wait: instrumented binaries write their profile on a clean exit only."""
        if not self.proc or self.proc.poll() is not None:
            return self.proc.returncode if self.proc else None
        self.proc.send_signal(signal.SIGTERM)
        try:
            return self.proc.wait(timeout=60)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            raise SystemExit("node ignored SIGTERM; profile not flushed")

    def call(self, method, url, body=None, ctype="application/json", key=TOKEN):
        data = body if isinstance(body, bytes) else (json.dumps(body).encode() if body is not None else None)
        req = urllib.request.Request(url, data=data, method=method,
                                     headers={"Authorization": f"Bearer {key}", "Content-Type": ctype})
        with urllib.request.urlopen(req, timeout=120) as r:
            raw = r.read()
            return json.loads(raw) if raw[:1] in (b"{", b"[") else raw

    def deploy(self, key, slug, runtime, ctype, source):
        sid = self.call("POST", f"{self.api}/v1/services", {"slug": slug, "runtime": runtime}, key=key)["id"]
        self.call("POST", f"{self.api}/v1/services/{sid}/versions?activate=1", Path(source).read_bytes()
                  if not isinstance(source, bytes) else source, ctype, key=key)
        for _ in range(600):
            try:
                with urllib.request.urlopen(f"{self.inv}/s/{slug}/", timeout=30) as r:
                    if r.status == 200:
                        return
            except Exception:
                pass
            time.sleep(0.2)
        raise SystemExit(f"deploy {slug}: not ready")


def deploy_all(node):
    ten = node.call("POST", f"{node.api}/v1/tenants", {"name": "pgo", "plan": "bench"})["id"]
    key = node.call("POST", f"{node.api}/v1/tenants/{ten}/keys",
                    {"scopes": ["services:read", "services:write", "deploy"]})["secret"]
    ts = "application/typescript"
    wasm = REPO / "fixtures/wasm/out/hello.wasm"
    if not wasm.exists():
        raise SystemExit("fixtures/wasm/out/hello.wasm missing: run scripts/build-fixtures.sh hello")
    node.deploy(key, "whello", "wasm", "application/wasm", wasm)
    node.deploy(key, "hello", "deno", ts, REPO / "sample/deno/hello/main.ts")
    node.deploy(key, "sqltodo", "deno", ts, REPO / "sample/deno/sql-todo/main.ts")
    template = (REPO / "tests/bench/svc/data.ts").read_text()
    for mode, stores in DATA_COMBOS:
        slug = data_slug(mode, stores)
        node.deploy(key, slug, "deno", ts, render_data_service(template, mode, stores).encode())
        for part in range(SEED_PARTS):
            urllib.request.urlopen(f"{node.inv}/s/{slug}/seed?part={part}", timeout=300).read()
    hello = (REPO / "sample/deno/hello/main.ts").read_bytes()
    for slug in sched_slugs():
        node.deploy(key, slug, "deno", ts, hello)


def drive(host, port, paths, conns, stop_at=None, budget=None):
    """conns keep-alive clients; stop at a deadline (measure) or after `budget` requests total (train)."""
    lat, errors, lock, issued = [], [0], threading.Lock(), [0]

    def worker(i):
        c = http.client.HTTPConnection(host, port, timeout=60)
        n, mine = i, []
        while True:
            if stop_at is not None and time.monotonic() >= stop_at:
                break
            if budget is not None:
                with lock:
                    if issued[0] >= budget:
                        break
                    issued[0] += 1
            path = paths[n % len(paths)]
            n += 1
            t0 = time.perf_counter()
            try:
                c.request("GET", path)
                r = c.getresponse()
                r.read()
                ok = r.status == 200
            except Exception:
                ok = False
                c.close()
                c = http.client.HTTPConnection(host, port, timeout=60)
            if ok:
                mine.append(time.perf_counter() - t0)
            else:
                with lock:
                    errors[0] += 1
        c.close()
        with lock:
            lat.extend(mine)

    t0 = time.monotonic()
    ts = [threading.Thread(target=worker, args=(i,)) for i in range(conns)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    return summarize(lat, time.monotonic() - t0, errors[0])


def check_phase(name, res):
    """A profile or measurement from a phase with any non-200 or failed request is not representative."""
    if res["requests"] == 0 or res["errors"] > 0:
        raise SystemExit(f"phase {name}: {res['requests']} ok, {res['errors']} failed/non-200 requests")


def run_phases(node, mode, secs, budget, conns):
    results = {}
    for ph in plan(conns):
        if mode == "train":
            results[ph.name] = drive("127.0.0.1", node.port, ph.paths, ph.conns, budget=budget)
        else:
            results[ph.name] = drive("127.0.0.1", node.port, ph.paths, ph.conns,
                                     stop_at=time.monotonic() + secs)
        print(f"{ph.name}: {results[ph.name]}", flush=True)
        check_phase(ph.name, results[ph.name])
    return results


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bin", required=True)
    ap.add_argument("--mode", choices=("train", "measure"), required=True)
    ap.add_argument("--out", required=True, help="train: raw profile dir; measure: results dir")
    ap.add_argument("--label", default="run")
    ap.add_argument("--secs", type=float, default=10, help="measure: seconds per phase")
    ap.add_argument("--budget", type=int, default=4000, help="train: requests per phase")
    ap.add_argument("--conns", type=int, default=16)
    ap.add_argument("--port-base", type=int, default=BASE_PORT)
    a = ap.parse_args(argv)
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="rt-pgo-"))
    node = Node(a.bin, work, a.port_base)
    try:
        node.start(out if a.mode == "train" else None)
        deploy_all(node)
        results = run_phases(node, a.mode, a.secs, a.budget, a.conns)
    finally:
        try:
            rc = node.stop()
        finally:
            logs = out.parent / "logs"
            logs.mkdir(parents=True, exist_ok=True)
            if (work / "node.log").exists():
                shutil.copyfile(work / "node.log", logs / f"{a.mode}-{a.label}.log")
    if rc not in (0, None):
        raise SystemExit(f"node exit status {rc}; see {work / 'node.log'}")
    if a.mode == "train" and not list(out.glob("*.profraw")):
        raise SystemExit(f"no .profraw in {out}: binary was not built with -Cprofile-generate")
    result_path = out / f"{a.label}.json" if a.mode == "measure" else out.parent / "training-results.json"
    result_path.write_text(json.dumps({"label": a.label, "phases": results}, indent=2))
    shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
