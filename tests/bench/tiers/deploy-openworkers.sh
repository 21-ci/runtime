#!/usr/bin/env bash
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
export TARGETS=openworkers
exec "$HERE/run-tier.sh" "${1:?usage: deploy-openworkers.sh tier}"
