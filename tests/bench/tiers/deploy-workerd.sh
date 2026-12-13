#!/usr/bin/env bash
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
export TARGETS=workerd
exec "$HERE/run-tier.sh" "${1:?usage: deploy-workerd.sh tier}"
