"""Request evidence: explicit denominators, unknown provenance and paired seeded cells."""
import itertools
import random
import statistics
from collections import Counter


def attribution(row):
    source = row.get("instance_source")
    return source if source in ("warm_reuse", "warm_fresh", "cold_disk", "cold_scratch") else "unknown"


def stabilization(values, windows=3, tolerance=.05):
    """First sustained window of relative range stability; None means not observed."""
    for i in range(len(values)-windows+1):
        sample = values[i:i+windows]
        center = statistics.mean(sample)
        if center > 0 and max(sample)-min(sample) <= abs(center)*tolerance:
            return i
    return None


def evaluate(rows, wall_s, slo_ms, tenants, cost=None):
    successful = [r for r in rows if r.get("status") is not None and 200 <= r["status"] < 300 and not r.get("error")]
    good = [r for r in successful if (r["body_end_ns"]-r.get("scheduled_ns", r.get("send_ns", 0)))/1e6 <= slo_ms]
    per_tenant = Counter(r["path"] for r in good)
    counts = [per_tenant[tenant] for tenant in tenants]
    errors = [abs(r["predicted_ms"]-(r["body_end_ns"]-r.get("scheduled_ns", r.get("send_ns", 0)))/1e6) for r in rows if r.get("predicted_ms") is not None]
    classes = {}
    for row in rows:
        key = attribution(row)
        classes[key] = classes.get(key, 0)+1
    return {"offered": len(rows), "successful": len(successful), "good": len(good),
            "goodput": len(good)/wall_s, "slo_ms": slo_ms,
            "fairness": sum(counts)**2/(len(counts)*sum(x*x for x in counts)) if any(counts) else None,
            "tenant_good": dict(zip(tenants, counts)), "prediction_n": len(errors),
            "prediction_mae_ms": statistics.mean(errors) if errors else None,
            "cost": cost, "cost_per_good_request": cost/len(good) if cost is not None and good else None,
            "instance_source": classes}


def matrix(seed):
    """Matched configurations; workload generation consumes identical seeds per pair."""
    cells = []
    for churn, pressure, locality, soak_s, retention_s in itertools.product(
            (0, .25), ("normal", "memory"), ("uniform", "hotset"), (30, 3600), (0, 300)):
        settings = dict(seed=seed+len(cells), requests=10000, churn=churn,
                        pressure=pressure, locality=locality, soak_s=soak_s, retention_s=retention_s)
        cells.append({"control": dict(settings, policy="baseline"),
                      "treatment": dict(settings, policy="adaptive")})
    random.Random(seed).shuffle(cells)
    return cells
