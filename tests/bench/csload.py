#!/usr/bin/env python3
"""Closed-loop service churn / logical Deno-WASM switching. Raw failures are retained."""
import argparse
import asyncio
import json
import random
import statistics
import time
from pathlib import Path
from analysis import summarize
from manifest import capture
from hdrlog import write_sample
from evidence import evaluate, stabilization
import math


def pct(xs, p):
    return sorted(xs)[min(len(xs)-1, int(p * len(xs)))] if xs else None


async def request(conn, host, port, path, timeout):
    reader, writer = conn
    writer.write(f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\nUser-Agent: rt-bench-cs\r\n\r\n".encode())
    await writer.drain()
    head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout)
    lines = head.decode("latin-1").split("\r\n")
    status = int(lines[0].split()[1])
    hdr = dict((k.strip().lower(), v.strip()) for k, v in (line.split(":", 1) for line in lines[1:] if ":" in line))
    if "content-length" in hdr:
        body = await asyncio.wait_for(reader.readexactly(int(hdr["content-length"])), timeout)
    elif hdr.get("transfer-encoding", "").lower() == "chunked":
        chunks = []
        while True:
            size = int((await asyncio.wait_for(reader.readuntil(b"\r\n"), timeout)).split(b";")[0], 16)
            if not size:
                while await asyncio.wait_for(reader.readuntil(b"\r\n"), timeout) != b"\r\n":
                    pass
                break
            chunks.append(await asyncio.wait_for(reader.readexactly(size), timeout))
            await asyncio.wait_for(reader.readexactly(2), timeout)
        body = b"".join(chunks)
    else:
        raise ConnectionError("response without length")
    return status, hdr, body


async def worker(a, lane, repeat, deadline, paths, raw, hdrlog, origin_ns):
    rng = random.Random(a.seed + repeat * 1000003 + lane)
    conn, previous, previous_end, seq = None, None, None, 0
    cell = f"{a.mode}-{a.same_runtime}" if a.mode == "same" else a.mode
    rows = []
    try:
        while time.monotonic() < deadline:
            if a.mode == "first":
                if not paths:
                    break
                path, kind = paths.pop(), "deno"
            elif a.mode in ("alternate", "blocks", "mix", "same"):
                kind = ("deno" if (seq // a.block_size) % 2 == 0 else "wasm") if a.mode == "blocks" else ("deno" if seq % 2 == 0 else "wasm")
                if a.mode == "mix":
                    kind = "wasm" if rng.random() < a.mix_p else "deno"
                if a.mode == "same":
                    kind = a.same_runtime
                path = f"/s/{a.wasm_prefix if kind == 'wasm' else a.prefix}{rng.randrange(a.n)}/"
            else:
                kind, path = "deno", f"/s/{a.prefix}{rng.randrange(a.n)}/"
            if a.path:
                path = a.path
            begin = time.perf_counter_ns()
            status, error, headers = None, None, {}
            try:
                if conn is None:
                    conn = await asyncio.wait_for(asyncio.open_connection(a.host, a.port), a.timeout)
                status, headers, body = await request(conn, a.host, a.port, path, a.timeout)
                if a.validate_body and body != b"ok\n":
                    error = "body_mismatch"
                if headers.get("connection", "").lower() == "close":
                    conn[1].close()
                    conn = None
            except (OSError, ValueError, asyncio.TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError) as exc:
                error = type(exc).__name__
                if conn:
                    conn[1].close()
                conn = None
            end = time.perf_counter_ns()
            row = {"schema": 1, "repeat": repeat, "lane": lane, "request": f"{cell}:{repeat}:{lane}:{seq}",
                   "predecessor": f"{cell}:{repeat}:{lane}:{seq-1}" if seq else None, "pair": f"{cell}:{repeat}:{lane}:{seq // 2}",
                   "runtime": kind, "cell": cell, "from_kind": previous, "switch": previous is not None and previous != kind,
                   "path": path, "send_ns": begin, "body_end_ns": end, "duration_ns": end-begin,
                   "client_gap_ns": begin-previous_end if previous_end else None,
                   "status": status, "error": error, "task": headers.get("x-rt-task-id"),
                   "server_timing": headers.get("server-timing"),
                   "instance_source": headers.get("x-rt-instance-source", "unknown")}
            raw.write(json.dumps(row) + "\n")
            write_sample(hdrlog, begin, end-begin, origin_ns)
            rows.append(row)
            previous, previous_end, seq = kind, end, seq+1
    finally:
        if conn:
            conn[1].close()
    return rows


async def open_loop(a, repeat, raw, hdrlog):
    """Schedule independently of completions; retain client overload as offered failures."""
    origin = time.perf_counter_ns()
    rows, active = [], set()
    rng = random.Random(a.seed + repeat)
    async def invoke(seq, scheduled, path):
        begin = time.perf_counter_ns()
        status, error, headers, conn = None, None, {}, None
        try:
            async with asyncio.timeout(a.timeout):
                conn = await asyncio.open_connection(a.host, a.port)
                status, headers, body = await request(conn, a.host, a.port, path, a.timeout)
                if a.validate_body and body != b"ok\n":
                    error = "body_mismatch"
        except (OSError, ValueError, asyncio.TimeoutError, asyncio.IncompleteReadError,
                asyncio.LimitOverrunError) as exc:
            error = type(exc).__name__
        finally:
            if conn:
                conn[1].close()
        end = time.perf_counter_ns()
        record(seq, scheduled, path, begin, end, status, error, headers)

    def record(seq, scheduled, path, begin, end, status, error, headers):
        row = {"schema": 1, "repeat": repeat, "request": f"open:{repeat}:{seq}",
               "scheduled_ns": scheduled, "send_ns": begin, "body_end_ns": end,
               "duration_ns": end-begin, "scheduled_latency_ns": end-scheduled,
               "schedule_lag_ns": begin-scheduled, "path": path,
               "status": status, "error": error, "runtime": "deno", "switch": False,
               "from_kind": None, "server_timing": headers.get("server-timing"),
               "instance_source": headers.get("x-rt-instance-source", "unknown")}
        rows.append(row)
        raw.write(json.dumps(row)+"\n")
        write_sample(hdrlog, scheduled, end-scheduled, origin)

    for seq in range(math.ceil(a.rate*a.secs)):
        scheduled = origin + int(seq/a.rate*1e9)
        await asyncio.sleep(max(0, (scheduled-time.perf_counter_ns())/1e9))
        path = a.path or f"/s/{a.prefix}{rng.randrange(a.n)}/"
        if len(active) >= a.conc:
            now = time.perf_counter_ns()
            record(seq, scheduled, path, now, now, None, "client_overload", {})
        else:
            task = asyncio.create_task(invoke(seq, scheduled, path))
            active.add(task)
            task.add_done_callback(active.discard)
    if active:
        await asyncio.gather(*active)
    return rows


async def main():
    p = argparse.ArgumentParser()
    p.add_argument("--host", required=True)
    p.add_argument("--port", type=int, required=True)
    p.add_argument("--prefix", default="cs-")
    p.add_argument("--path", help="fixed invocation path for data/control cells")
    p.add_argument("--wasm-prefix", default="cs-wasm-")
    p.add_argument("--n", type=int, required=True)
    p.add_argument("--start", type=int, default=0)
    p.add_argument("--conc", type=int, default=10)
    p.add_argument("--secs", type=float, default=30)
    p.add_argument("--reps", type=int, default=3)
    p.add_argument("--seed", type=int, default=1729)
    p.add_argument("--mode", choices=["random", "first", "alternate", "blocks", "mix", "same"], default="random")
    p.add_argument("--same-runtime", choices=["deno", "wasm"], default="deno")
    p.add_argument("--block-size", type=int, default=8)
    p.add_argument("--mix-p", type=float, default=0.5)
    p.add_argument("--init-ms", type=float, default=0.5, help="compatibility only; timing never proves reuse")
    p.add_argument("--timeout", type=float, default=60)
    p.add_argument("--validate-body", action="store_true")
    p.add_argument("--controls", action="store_true", help="paired D-only/W-only control windows before each mixed repetition")
    p.add_argument("--rate", type=float, default=0, help="open-loop offered requests/s; zero retains closed-loop mode")
    p.add_argument("--slo-ms", type=float, default=1000)
    p.add_argument("--cost", type=float, help="measured total cost per repetition, in caller-declared currency")
    p.add_argument("--cost-unit", help="unit of --cost, e.g. USD or CPU-seconds")
    p.add_argument("--predictions", type=Path, help="pre-run JSON mapping invocation paths to predicted scheduled latency in ms")
    p.add_argument("--out", default="csload.json")
    a = p.parse_args()
    if min(a.n, a.conc, a.secs, a.reps, a.block_size) <= 0 or not 0 <= a.mix_p <= 1:
        p.error("positive n/conc/secs/reps/block-size and 0 <= mix-p <= 1 required")
    if a.rate < 0 or a.slo_ms <= 0 or (a.cost is not None and a.cost < 0):
        p.error("rate/cost must be nonnegative and slo-ms positive")
    if a.rate and (a.controls or a.mode != "random"):
        p.error("open-loop currently requires random mode without runtime-switch controls")
    if a.cost is not None and not a.cost_unit:
        p.error("--cost requires --cost-unit")
    predictions = json.loads(a.predictions.read_text()) if a.predictions else {}
    if not isinstance(predictions, dict) or any(not isinstance(v, (int, float)) or isinstance(v, bool) or not math.isfinite(v) or v < 0 for v in predictions.values()):
        p.error("predictions must map paths to finite nonnegative milliseconds")
    a.predictions = str(a.predictions) if a.predictions else None
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    rawdir = out.with_suffix(".raw")
    rawdir.mkdir(exist_ok=False)
    (rawdir / "manifest.json").write_text(json.dumps(capture(vars(a)), indent=2))
    (rawdir / "predictions.json").write_text(json.dumps(predictions, indent=2))
    runs = []
    for repeat in range(a.reps):
        paths = [f"/s/{a.prefix}{i}/" for i in range(a.start, a.n)]
        random.Random(a.seed+repeat).shuffle(paths)
        controls = {}
        if a.controls:
            from copy import copy
            for runtime in ("deno", "wasm"):
                control = copy(a)
                control.mode, control.same_runtime = "same", runtime
                control_begin = time.monotonic()
                control_origin = time.perf_counter_ns()
                with (rawdir / f"control-{runtime}-{repeat}.jsonl").open("w") as raw, (rawdir / f"control-{runtime}-{repeat}.hlog").open("w") as hdr:
                    hdr.write('#[Histogram log format version 1.3]\n"StartTimestamp","Interval_Length","Interval_Max","Interval_Compressed_Histogram"\n')
                    control_lanes = await asyncio.gather(*(worker(control, lane, repeat, control_begin+a.secs, [], raw, hdr, control_origin) for lane in range(a.conc)))
                latencies = [r["duration_ns"]/1e6 for lane in control_lanes for r in lane if r["status"] == 200 and r["error"] is None]
                controls[runtime] = {"p50_ms": pct(latencies, .5), "successful": len(latencies)}
        begin = time.monotonic()
        origin_ns = time.perf_counter_ns()
        with (rawdir / f"requests-{repeat}.jsonl").open("w") as raw, (rawdir / f"latency-{repeat}.hlog").open("w") as hdr:
            hdr.write('#[Histogram log format version 1.3]\n"StartTimestamp","Interval_Length","Interval_Max","Interval_Compressed_Histogram"\n')
            if a.rate:
                lanes = [await open_loop(a, repeat, raw, hdr)]
            else:
                lanes = await asyncio.gather(*(worker(a, lane, repeat, begin+a.secs, paths, raw, hdr, origin_ns) for lane in range(a.conc)))
        wall = time.monotonic()-begin
        rows = [r for lane in lanes for r in lane]
        for row in rows:
            row["predicted_ms"] = predictions.get(row["path"])
        with (rawdir / f"evidence-{repeat}.jsonl").open("w") as evidence_file:
            for row in rows:
                evidence_file.write(json.dumps(row)+"\n")
        ok = [r for r in rows if r["status"] is not None and 200 <= r["status"] < 300 and r["error"] is None]
        ms = [r["duration_ns"]/1e6 for r in ok]
        all_ms = [(r["body_end_ns"]-r.get("scheduled_ns", r["send_ns"]))/1e6 for r in rows]
        switched = [r["duration_ns"]/1e6 for r in ok if r["switch"]]
        same = [r["duration_ns"]/1e6 for r in ok if r["from_kind"] == r["runtime"]]
        statuses = {}
        for r in rows:
            key = r["error"] or str(r["status"])
            statuses[key] = statuses.get(key, 0)+1
        paired_deltas = [r["duration_ns"]/1e6-controls[r["runtime"]]["p50_ms"] for r in ok if r["switch"] and controls.get(r["runtime"], {}).get("p50_ms") is not None]
        run = {"repeat": repeat, "requests": len(rows), "successful": len(ok), "status": statuses,
               "wall_s": wall, "rps": len(rows)/wall, "goodput": len(ok)/wall,
               "p50_ms": pct(ms, .5), "p99_ms": pct(ms, .99),
               "switch_delta_ms": statistics.median(paired_deltas) if paired_deltas else (statistics.median(switched)-statistics.median(same) if switched and same else None),
               "controls": controls,
               "logical_switches_per_second": sum(r["switch"] for r in ok)/wall,
               "directions": {direction: {"n": len(values), "p50_ms": pct(values, .5)} for direction in ("deno->wasm", "wasm->deno") for values in [[r["duration_ns"]/1e6 for r in ok if f'{r["from_kind"]}->{r["runtime"]}' == direction]]},
               "logical_switches_offered": sum(r["switch"] for r in rows),
               "logical_switches_completed": sum(r["switch"] for r in ok),
               "instance_source": {"unknown": len(rows)},
               "all": {"p50": pct(all_ms, .5), "p90": pct(all_ms, .9), "p99": pct(all_ms, .99), "p999": pct(all_ms, .999)}}
        evidence = evaluate(rows, wall, a.slo_ms,
                            [a.path] if a.path else [f"/s/{a.prefix}{i}/" for i in range(a.n)],
                            a.cost)
        run.update(evidence)
        run["cost_unit"] = a.cost_unit
        windows = [0] * int(a.secs)
        for row in rows:
            second = int((row["body_end_ns"]-origin_ns)/1e9)
            latency_ms = (row["body_end_ns"]-row.get("scheduled_ns", row["send_ns"]))/1e6
            if (0 <= second < len(windows) and row["status"] is not None
                    and 200 <= row["status"] < 300 and not row["error"] and latency_ms <= a.slo_ms):
                windows[second] += 1
        run["stabilization_window_s"] = stabilization(windows)
        run["goodput_windows"] = windows
        run["scheduled_p99_ms"] = pct([(r["body_end_ns"]-r.get("scheduled_ns", r["send_ns"]))/1e6 for r in rows], .99)
        (rawdir / f"run-{repeat}.json").write_text(json.dumps(run, indent=2))
        runs.append(run)
    stats = summarize(runs)
    result = {**runs[-1], "mode": a.mode, "n": a.n, "conc": a.conc, "classes": {}, "runs": runs, "statistics": stats,
              "rps": stats["rps"]["median"],
              "all": {key: statistics.median([r["all"][key] for r in runs if r["all"][key] is not None]) if any(r["all"][key] is not None for r in runs) else None for key in ("p50", "p90", "p99", "p999")}}
    out.write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
