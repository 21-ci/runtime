#!/usr/bin/env bash
# Run ON the tier's SUT, under flock /root/gate.lock flock -x /root/bench.lock.
# Defaults deliberately implement the full matrix. DRY_RUN=1 is LOCAL ONLY, 3s,
# 2 services, c=2, one replicate, rt-deno/workerd, no remote load or tier rollout.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
exec python3 "$HERE/harness.py" run "${1:?usage: run-tier.sh medium|big|small|small-cluster}"
