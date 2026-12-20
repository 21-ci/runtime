#!/usr/bin/env bash
# Dedicated three-node migration acceptance/benchmark. Invoke under the remote
# gate + bench locks; cluster.sh owns Docker lifecycle and fixed 1808x/1809x ports.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT="${OUT:-/root/bench-results/$(date +%F)/migrate-$(date +%H%M%S)}"
mkdir -p "$OUT"
export MIGRATION_REPORT_DIR="$OUT" MIGRATION_ROUNDS="${MIGRATION_ROUNDS:-20}"
export NO_BUILD="${NO_BUILD:-1}"
bash "$HERE/../e2e/cluster.sh" >"$OUT/acceptance.log" 2>&1
python3 - "$OUT" <<'PY'
import json, math, re, sys
from pathlib import Path
out = Path(sys.argv[1])
rows = [json.loads(s) for s in (out / 'migrations.jsonl').read_text().splitlines()]
# WASM is a separate acceptance sample, not part of the Deno ping-pong distribution.
service = rows[0]['service']
rows = [r for r in rows if r['service'] == service]
pauses = sorted(float(r['pause_ms']) for r in rows)
assert len(pauses) == 20, f'expected N=20 Deno migrations, got {len(pauses)}'
assert len({r['id'] for r in rows}) == len(rows), 'duplicate migration samples'
def metrics(path):
    result = {}
    for line in path.read_text().splitlines():
        if not line or line.startswith('#'): continue
        key, value, *_ = line.split()
        if key.startswith('rt_migration_'): result[key] = float(value)
    return result
before, after = (metrics(out / f'metrics-{s}.prom') for s in ('before', 'after'))
delta = {k: v-before.get(k, 0) for k, v in after.items()}
required = ('rt_migration_phase_seconds_sum', 'rt_migration_phase_seconds_count',
            'rt_migration_held_requests', 'rt_migration_held_rejected_total')
for name in required:
    assert any(k.split('{')[0] == name for k in after), f'missing metric {name}'
phases = {}
for key, value in delta.items():
    if key.startswith('rt_migration_phase_seconds_sum'):
        count = delta[key.replace('_sum', '_count', 1)]
        phases[key] = {'total_seconds': value, 'samples': count,
                       'mean_ms': value*1000/count if count else None}
load = [json.loads(line) for line in (out / 'load.raw/requests-0.jsonl').read_text().splitlines()]
failed = sum(r['error'] is not None or r['status'] is None or not 200 <= r['status'] < 300 for r in load)
summary = {
    'n': len(pauses), 'unit': 'ms', 'nulls': 0, 'duplicate_ids': 0,
    'pause_min_ms': pauses[0], 'pause_max_ms': pauses[-1],
    'pause_p50_ms': pauses[math.ceil(.50*len(pauses))-1],
    'pause_p99_ms': pauses[math.ceil(.99*len(pauses))-1],
    'phases': phases,
    'held_and_failed_metrics': {k: {'before': before.get(k, 0), 'after': after[k], 'delta': v}
                                for k,v in delta.items() if 'held' in k},
    'client_requests': len(load), 'client_failed': failed,
    'client_max_latency_ms': max(r['duration_ns'] for r in load)/1e6,
    'scope': 'single run; metrics include WASM acceptance; client failures in load.raw/requests-0.jsonl',
}
(out / 'summary.json').write_text(json.dumps(summary, indent=2)+'\n')
print(json.dumps(summary, indent=2))
PY
