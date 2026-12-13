#!/usr/bin/env bash
# The widget-bot-deno smoke against this component (same routes, replies and storage).
#
#   ./build.sh && RT_API=… RT_INVOKE=… RT_KEY=… STUB=http://<public-ip>:18990 ./smoke.sh
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export SLUG="${SLUG:-widget-bot-wasm-smoke}"
export SOURCE="${SOURCE:-${CARGO_TARGET_DIR:-$HERE/target}/wasm32-wasip2/release/widget_bot_wasm.wasm}"
exec "$HERE/../widget-bot-deno/smoke.sh"
