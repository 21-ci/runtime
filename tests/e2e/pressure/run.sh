#!/usr/bin/env bash
# Pressure + abuse run for the WASM and Deno executors against ONE rt node (no k6; uses `oha`).
#
#   tests/e2e/pressure/run.sh            # starts target/release/rt serve itself (needs a release build)
#
# Env:
#   RT_BIN        node binary            (default <repo>/target/release/rt)
#   STAGES        ramp concurrency list  (default "10 50 100 200 500")
#   STAGE_SECS    seconds per stage      (default 15)
#   ROUTE         load route             (default /mix: CPU + 8 MiB alloc + 64 KiB response)
#   OUT           results directory      (default /tmp/rt-pressure)
#   RT_LOG        node log level         (default warn)
#   PORT_BASE     public port; control +1, metrics +2 (default 38080; 1808x/1809x = cluster e2e, 2808x/2809x = rtdemo)
#   HOLD=1        deploy, then keep the node up for manual probing instead of running the load
# Prints a markdown table of every stage and abuse case; raw oha JSON lands in $OUT.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../../.." && pwd)"
RT_BIN="${RT_BIN:-$REPO/target/release/rt}"
STAGES="${STAGES:-10 50 100 200 500}"
STAGE_SECS="${STAGE_SECS:-15}"
ROUTE="${ROUTE:-/mix}"
OUT="${OUT:-/tmp/rt-pressure}"
export PATH="$HOME/.cargo/bin:$PATH"
for b in oha jq curl python3 "$RT_BIN"; do command -v "$b" >/dev/null || { echo "missing $b" >&2; exit 1; }; done

rm -rf "$OUT"; mkdir -p "$OUT/data" "$OUT/etc"
cp "$HERE/rt.pressure.toml" "$OUT/etc/rt.toml"
TOKEN="$(openssl rand -hex 32)"
P="${PORT_BASE:-38080}"   # public P, control P+1, metrics P+2
API="http://127.0.0.1:$((P + 1))" INV="http://127.0.0.1:$P" MET="http://127.0.0.1:$((P + 2))"

# ------------------------------------------------------------------ node
ulimit -n 65536
RT_DATA="$OUT/etc" RT_ROOT_TOKEN="$TOKEN" RT_MASTER_KEY="$(openssl rand -hex 32)" RT_LOG="${RT_LOG:-warn}" \
RT__NODE__DATA_DIR="$OUT/data" RT__LISTENERS__PUBLIC="127.0.0.1:$P" RT__LISTENERS__CONTROL="127.0.0.1:$((P + 1))" \
RT__LISTENERS__METRICS="127.0.0.1:$((P + 2))" RT__LISTENERS__INTERNAL="unix:$OUT/data/rt.sock" \
RT__SECURITY__REQUIRE_V8_SANDBOX=false \
  "$RT_BIN" serve >"$OUT/node.log" 2>&1 &
NODE=$!
trap 'kill $NODE 2>/dev/null; wait $NODE 2>/dev/null' EXIT
for _ in $(seq 120); do curl -sf "$MET/readyz" >/dev/null && break; sleep 0.5; done
curl -sf "$MET/readyz" >/dev/null || { tail -30 "$OUT/node.log"; echo "node not ready" >&2; exit 1; }

rss_mb() { awk '/VmRSS/{printf "%d", $2/1024}' "/proc/$NODE/status" 2>/dev/null || echo dead; }
alive() { kill -0 "$NODE" 2>/dev/null && curl -sf --max-time 5 "$MET/readyz" >/dev/null && echo yes || echo NO; }
api() { curl -sS --max-time 120 -H "Authorization: Bearer $TOKEN" "$@"; }

# ------------------------------------------------------------------ tenant + services
TEN="$(api -X POST "$API/v1/tenants" -H 'Content-Type: application/json' -d '{"name":"pressure","plan":"pro"}' | jq -r .id)"
TKEY="$(api -X POST "$API/v1/tenants/$TEN/keys" -H 'Content-Type: application/json' -d '{"scopes":["services:read","services:write","deploy","invoke","logs:read"]}' | jq -r .secret)"
[[ "$TKEY" == rtk_* ]] || { echo "tenant/key setup failed (tenant=$TEN)" >&2; exit 1; }
LIMITS='{"limits":{"cpu_ms":2000,"wall_ms":10000,"memory_mb":128}}'
mksvc() {  # mksvc SLUG RUNTIME CONTENT-TYPE FILE
  local id
  id="$(curl -sS -H "Authorization: Bearer $TKEY" -X POST "$API/v1/services" -H 'Content-Type: application/json' \
        -d "$(jq -nc --arg s "$1" --arg r "$2" --argjson x "$LIMITS" '{slug:$s, runtime:$r} + $x')" | jq -r .id)"
  [[ "$id" == svc_* ]] || { echo "create $1 failed: $id" >&2; exit 1; }
  curl -sS --max-time 300 -H "Authorization: Bearer $TKEY" -X POST "$API/v1/services/$id/versions?activate=1&compile=eager" -H "Content-Type: $3" --data-binary "@$4" >"$OUT/deploy-$1.json"
  for _ in $(seq 60); do [[ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 60 "$INV/s/$1/")" == 200 ]] && return; sleep 1; done
  echo "service $1 never answered 200" >&2; cat "$OUT/deploy-$1.json" >&2; exit 1
}
WASM="$HERE/wasm/target/wasm32-wasip2/release/rt_pressure_wasm.wasm"
[[ -f "$WASM" ]] || (cd "$HERE/wasm" && cargo build --release --target wasm32-wasip2 -q)
mksvc p-wasm wasm application/wasm "$WASM"
mksvc p-deno deno application/typescript "$HERE/deno/main.ts"

echo "node rss after deploy: $(rss_mb) MB"
# HOLD=1: keep the node with both services deployed for manual probing (Ctrl-C / kill to stop).
if [[ "${HOLD:-0}" == 1 ]]; then echo "holding: $INV/s/p-wasm  $INV/s/p-deno"; wait "$NODE"; exit 0; fi
echo
echo "| runtime | case | conc | req/s | p50 ms | p99 ms | ok % | non-2xx / errors | peak RSS MB | node alive |"
echo "|---|---|---|---|---|---|---|---|---|---|"

# ------------------------------------------------------------------ load: oha + RSS sampler
load() {  # load RUNTIME CASE URL CONC SECS [extra oha args]
  local rt="$1" name="$2" url="$3" c="$4" secs="$5"; shift 5
  local f="$OUT/$rt-${name//\//_}-c$c.json" peak=0
  (while kill -0 "$NODE" 2>/dev/null; do rss_mb; echo; sleep 0.5; done) >"$OUT/rss.tmp" &
  local sampler=$!
  oha --no-tui --output-format json -z "${secs}s" -c "$c" -t 30s "$@" "$url" >"$f" 2>"$f.err" || true
  kill $sampler 2>/dev/null; wait $sampler 2>/dev/null || true
  peak="$(sort -n "$OUT/rss.tmp" | tail -1)"
  jq -r --arg rt "$rt" --arg n "$name" --arg c "$c" --arg peak "$peak" --arg alive "$(alive)" '
    def ms: if . == null then "-" else (. * 1000 | . * 10 | round / 10 | tostring) end;
    ((.statusCodeDistribution // {}) | to_entries) as $sc
    | ([$sc[] | select(.key | startswith("2")) | .value] | add // 0) as $ok
    | ([$sc[] | .value] | add // 0) as $all
    | ((.errorDistribution // {}) | to_entries) as $err
    | "| \($rt) | \($n) | \($c) | \(.summary.requestsPerSec | . * 10 | round / 10) | \(.latencyPercentiles.p50 | ms) | \(.latencyPercentiles.p99 | ms) | \(if ($all + ([$err[].value] | add // 0)) == 0 then "-" else ($ok * 1000 / ($all + ([$err[].value] | add // 0)) | round / 10 | tostring) end) | \([$sc[] | select(.key | startswith("2") | not) | "\(.key)x\(.value)"] + [$err[] | "\(.key[0:40])x\(.value)"] | join(", ") | if . == "" then "0" else . end) | \($peak) | \($alive) |"
  ' "$f"
}

for rt in wasm deno; do
  for c in $STAGES; do load "$rt" "ramp$ROUTE" "$INV/s/p-$rt$ROUTE" "$c" "$STAGE_SECS"; done
done
for rt in wasm deno; do
  load "$rt" "cpu-1M" "$INV/s/p-$rt/cpu?n=1000000" 100 10
  load "$rt" "mem-64MB" "$INV/s/p-$rt/mem?mb=64" 50 10
  load "$rt" "io-post64K" "$INV/s/p-$rt/io?kb=64" 100 10 -m POST -D "$OUT/etc/rt.toml"
done

# ------------------------------------------------------------------ abuse: one shot each, reported individually
echo
echo "| runtime | abuse case | HTTP | x-rt-reason | time s | bytes | RSS MB after | node alive |"
echo "|---|---|---|---|---|---|---|---|"
shot() {  # shot RUNTIME NAME PATH
  local res
  res="$(curl -s -o /dev/null -D "$OUT/h" --max-time 90 -w '%{http_code} %{time_total} %{size_download}' "$INV/s/p-$1$3" || true)"
  read -r code t bytes <<<"$res"
  local reason; reason="$(awk -F': ' 'tolower($1)=="x-rt-reason"{gsub("\r","",$2); print $2}' "$OUT/h")"
  echo "| $1 | $2 | $code | ${reason:--} | $t | $bytes | $(rss_mb) | $(alive) |"
}
for rt in wasm deno; do
  shot "$rt" "infinite loop" /loop
  shot "$rt" "1 GiB alloc" "/alloc?mb=1024"
  shot "$rt" "async/resource spawn 1M" "/spawn?n=1000000"
  shot "$rt" "huge response 512 MiB" "/huge?mb=512"
  shot "$rt" "huge response 4 GiB" "/huge?mb=4096"
done
# concurrent abuse: 50 infinite loops at once while a healthy route is under load
for rt in wasm deno; do
  pids=(); for _ in $(seq 50); do curl -s -o /dev/null --max-time 60 "$INV/s/p-$rt/loop" & pids+=($!); done
  load "$rt" "ok-under-50-loops" "$INV/s/p-$rt/" 20 8
  wait "${pids[@]}" || true
  pids=(); for _ in $(seq 20); do curl -s -o /dev/null --max-time 60 "$INV/s/p-$rt/alloc?mb=1024" & pids+=($!); done
  load "$rt" "ok-under-20-1GiB" "$INV/s/p-$rt/" 20 8
  wait "${pids[@]}" || true
done

echo
echo "slowloris (2000 sockets, 45 s): $(python3 "$HERE/slowloris.py" 127.0.0.1 "$P" /s/p-wasm/ 2000 45)"
echo "after slowloris: rss=$(rss_mb) MB alive=$(alive)"

# ------------------------------------------------------------------ leak check: idle RSS after load
sleep 10
echo "idle RSS 10 s after all load: $(rss_mb) MB; threads: $(awk '/Threads/{print $2}' /proc/$NODE/status); fds: $(ls /proc/$NODE/fd | wc -l)"
echo "node.log panic|segv|abort lines: $(grep -ciE 'panic|SIGSEGV|abort' "$OUT/node.log" || true)"
