#!/usr/bin/env python3
"""Run-level paired bootstrap; never resample correlated requests as independent runs."""
import json
import random
import statistics
import sys


def interval(values, seed=1729):
    if not values:
        return None
    rng = random.Random(seed)
    boot = sorted(statistics.median(rng.choices(values, k=len(values))) for _ in range(10000))
    return {"n": len(values), "median": statistics.median(values), "ci95": [boot[249], boot[9749]],
            "range": [min(values), max(values)], "method": "paired run-level percentile bootstrap median; 10000 resamples", "seed": seed}


def summarize(runs):
    keys = ("rps", "goodput", "p50_ms", "p99_ms", "switch_delta_ms")
    return {key: interval([r[key] for r in runs if r.get(key) is not None]) for key in keys}


if __name__ == "__main__":
    print(json.dumps(summarize([json.load(open(p)) for p in sys.argv[1:]]), indent=2))
