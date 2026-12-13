#!/usr/bin/env bash
# Remove only journaled resources. Stage binaries/build output are removed by default.
# REMOVE_INSTALL=1 EXPORT_RESULTS=/path/outside/opt/bench/results.tar.gz additionally
# removes the harness-owned /opt/bench after exporting evidence. No Docker prune.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
if [[ -n "${LOAD:-}" ]]; then
  ssh "$LOAD" 'if test -f /opt/bench/tiers-load.py; then rm /opt/bench/tiers-load.py; fi; rmdir /opt/bench 2>/dev/null || true'
fi
exec python3 "$HERE/cleanup.py" "${1:?usage: cleanup.sh medium|big|small|small-cluster}"
