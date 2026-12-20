#!/usr/bin/env python3
"""compare.py BASE.json OTHER.json...: per-phase rps / p99 change of each result against the first."""
import json
import sys


def delta(base, other):
    return round((other - base) / base * 100, 1) if base else 0.0


def compare(base, others):
    for d in [base, *others]:
        for phase, x in d["phases"].items():
            if x["errors"] or not x["requests"]:
                raise ValueError(f"{d['label']}/{phase}: {x['errors']} errors, {x['requests']} ok requests")
    rows = []
    for o in others:
        for phase, b in base["phases"].items():
            x = o["phases"][phase]
            rows.append({"label": o["label"], "phase": phase, "rps_pct": delta(b["rps"], x["rps"]),
                         "p99_pct": delta(b["p99_ms"], x["p99_ms"]), "errors": x["errors"]})
    return rows


if __name__ == "__main__":
    docs = [json.load(open(p)) for p in sys.argv[1:]]
    if len(docs) < 2:
        sys.exit(__doc__)
    try:
        compare(docs[0], docs[1:])
    except ValueError as e:
        sys.exit(f"refusing to compare: {e}")
    print(f"{'variant':<22}{'phase':<12}{'rps %':>8}{'p99 %':>8}{'errors':>8}  (vs {docs[0]['label']})")
    for r in compare(docs[0], docs[1:]):
        print(f"{r['label']:<22}{r['phase']:<12}{r['rps_pct']:>8}{r['p99_pct']:>8}{r['errors']:>8}")
