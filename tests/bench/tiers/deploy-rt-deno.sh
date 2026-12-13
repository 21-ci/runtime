#!/usr/bin/env bash
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
export TARGETS=rt-deno
exec "$HERE/run-tier.sh" "${1:?usage: deploy-rt-deno.sh tier}"
