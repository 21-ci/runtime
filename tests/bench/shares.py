#!/usr/bin/env python3
"""Exact aggregate acquired-instance shares from bounded Prometheus labels."""
import json
import re
import sys

SAMPLE = re.compile(r'^rt_dispatch_to_start_seconds_count\{([^}]+)\}\s+(\S+)')


def read(path):
    counts = {}
    with open(path) as stream:
        for line in stream:
            match = SAMPLE.match(line)
            if match:
                labels = dict(re.findall(r'(\w+)="([^"]*)"', match[1]))
                counts[(labels["runtime"], labels["source"])] = float(match[2])
    return counts


before, after = map(read, sys.argv[1:3])
result = {}
for runtime in ("deno", "wasm"):
    values = {source: after.get((runtime, source), 0)-before.get((runtime, source), 0) for source in ("fresh", "reuse")}
    if any(n < 0 for n in values.values()):
        raise ValueError("counter reset: acquisition share invalid")
    total = sum(values.values())
    result[runtime] = {"acquired": total, "counts": values,
                       "shares": {source: n/total if total else None for source, n in values.items()}}
print(json.dumps({"scope": "whole cell including paired controls; successful acquisitions only", "runtimes": result}, indent=2))
