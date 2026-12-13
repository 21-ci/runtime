#!/usr/bin/env bash
# Remove only tier-owned containers and stopped binaries. Preserve raw evidence.
# Run on SUT; LOAD cleanup is optional and removes only this harness's client.
set -euo pipefail
TIER="${1:?usage: cleanup.sh medium|big|small|small-cluster}"
case "$TIER" in medium|big|small|small-cluster) ;; *) exit 2;; esac
ROOT="${ROOT:-/root/compare-tiers}"
python3 - "$ROOT/$TIER" <<'PY'
import json,pathlib,subprocess,sys
root=pathlib.Path(sys.argv[1])
for path in root.glob('*/openworkers-*/containers.json'):
    for name in json.loads(path.read_text()):
        if not name.startswith(('tiers-pg-','tiers-ow-')): raise SystemExit('unowned container name')
        subprocess.run(['docker','rm','-f',name],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
PY
# No blanket docker prune, iptables flush, process-name kill, or cluster changes.
if [[ -n "${LOAD:-}" ]]; then
  ssh "$LOAD" 'if test -f /opt/bench/tiers-load.py; then rm /opt/bench/tiers-load.py; fi; rmdir /opt/bench 2>/dev/null || true'
fi
if [[ "${REMOVE_STAGE:-0}" == 1 ]]; then
  # Installation is exclusively stage-owned, but preserve a manifest of binaries.
  mkdir -p "$ROOT/retired"
  if [[ -d "$ROOT/stage" ]]; then mv "$ROOT/stage" "$ROOT/retired/stage-$(date +%Y%m%d-%H%M%S)"; fi
fi
