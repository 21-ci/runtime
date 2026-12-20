#!/usr/bin/env bash
# Deno statistics benchmark: ONE rt node (deno.reuse_isolates = true) on this machine (the SUT),
# load from a separate box over the public network. Runs on the SUT, launched with agent forwarding
# so it can drive the load box:
#
#   ssh -A root@<SUT> 'cd /root/runtime && flock /root/gate.lock flock -x /root/bench.lock tests/bench/run.sh'
#
# Scenarios (each run separately, one row per scenario x concurrency):
#   data  21 services `b-<cat>-<combo>`: cat in read|write|rw, combo in sql kv blob sql+kv sql+blob
#         blob+kv sql+kv+blob (svc/data.ts; data seeded before any load). Load: oha, GET /.
#   cs    context switch: N distinct copies of svc/cs.ts (`cs-<i>`, KV read + small compute), each
#         request to a uniformly random service (csload.py), latency split hot / cold-from-disk /
#         cold-from-scratch from `server-timing`. N in {N_max, 2 N_max, 5 N_max}; N_max is computed
#         from a calibration deploy (see nmax.md in the results).
#
# Env:
#   RT_BIN      node binary (default /root/runtime/target/release/rt; BUILD=1 builds the release
#               binary into /root/tgt-bench first, -j4)
#   LOAD        load box ssh target (default root@195.201.39.153); LOAD_IP its address
#   SUT_IP      this box's public address the load box targets (default 2.29.181.252)
#   PORT        public invoke port, bound on 0.0.0.0 and firewalled to LOAD_IP (default 39080);
#               control PORT+1 and metrics PORT+2 stay on 127.0.0.1
#   SCENARIOS   "data cs"            CATS "read write rw"     COMBOS "sql kv blob sql+kv sql+blob blob+kv sql+kv+blob"
#   CONCS       "10 50 200"          SECS 30 (per run)
#   CS_LEVELS   explicit N list for cs (default: "N_max 2N_max 5N_max" from calibration)
#   CS_CAL      services in the calibration deploy (default 200)
#   CS_INIT_MS  init below this = reused isolate (default 0.5)
#   SMOKE=1     CONCS=2 SECS=3 CS_CAL=20 CS_LEVELS="20 40" unless set
#   OUT         results dir (default /root/bench-results/<date>/run-<time>)
# Results: OUT/results.csv, OUT/results.md, OUT/nmax.md, raw oha/csload JSON, per-run SUT samples.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
export PATH="$HOME/.cargo/bin:$PATH"
if [[ "${SMOKE:-0}" == 1 ]]; then
  CONCS="${CONCS:-2}" SECS="${SECS:-3}" CS_CAL="${CS_CAL:-20}" CS_LEVELS="${CS_LEVELS:-20 40}"
fi
REPS="${REPS:-3}"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --reps) REPS="$2"; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
[[ "$REPS" =~ ^[1-9][0-9]*$ ]] || { echo "--reps must be positive" >&2; exit 2; }
SCENARIOS="${SCENARIOS:-data cs}"
CATS="${CATS:-read write rw}"
COMBOS="${COMBOS:-sql kv blob sql+kv sql+blob blob+kv sql+kv+blob}"
CONCS="${CONCS:-10 50 200}"
SECS="${SECS:-30}"
CS_CAL="${CS_CAL:-200}"
CS_LEVELS="${CS_LEVELS:-}"
CS_INIT_MS="${CS_INIT_MS:-0.5}"
LOAD="${LOAD:-root@195.201.39.153}"
LOAD_IP="${LOAD_IP:-195.201.39.153}"
SUT_IP="${SUT_IP:-2.29.181.252}"
P="${PORT:-39080}"
OUT="${OUT:-/root/bench-results/$(date +%F)/run-$(date +%H%M%S)}"
NODE_DIR="$(mktemp -d /root/bench-node-XXXXXXXX)"
LB="/root/bench-$(basename "$NODE_DIR")"

if [[ "${BUILD:-0}" == 1 ]]; then
  (cd "$REPO" && CARGO_TARGET_DIR=/root/tgt-bench cargo build --release -j4 -p rt-server --bin rt)
  RT_BIN="${RT_BIN:-/root/tgt-bench/release/rt}"
fi
RT_BIN="${RT_BIN:-$REPO/target/release/rt}"
export RT_BIN
for b in jq curl python3 iptables openssl "$RT_BIN"; do command -v "$b" >/dev/null || { echo "missing $b" >&2; exit 1; }; done
lb() {
  if [[ "$LOAD" == local ]]; then bash -c "$*"
  else ssh -o BatchMode=yes -o ConnectTimeout=10 "$LOAD" "$@"
  fi
}
fetch() {
  if [[ "$LOAD" == local ]]; then cp -r "$1" "$2"
  else scp -q -r "$LOAD:$1" "$2"
  fi
}
lb true || { echo "cannot ssh $LOAD (run with ssh -A)" >&2; exit 1; }

mkdir -p "$OUT/raw"
mkdir -p "$NODE_DIR/data" "$NODE_DIR/etc"
python3 "$HERE/manifest.py" --reps "$REPS" >"$OUT/manifest.json"
cp "$HERE/rt.bench.toml" "$NODE_DIR/etc/rt.toml"
cp "$HERE/rt.bench.toml" "$OUT/rt.toml"
TOKEN="$(openssl rand -hex 32)"
API="http://127.0.0.1:$((P + 1))" INV="http://127.0.0.1:$P" MET="http://127.0.0.1:$((P + 2))"
PUB="http://$SUT_IP:$P"

# ------------------------------------------------------------------ firewall first, then the node
FW_ACCEPT=(INPUT -p tcp -s "$LOAD_IP" --dport "$P" -j ACCEPT)
FW_DROP=(INPUT ! -i lo -p tcp --dport "$P" -j DROP)   # loopback stays open: deploy/seed run locally
NODE=""
teardown() {
  set +e
  iptables -D "${FW_ACCEPT[@]}" 2>/dev/null
  iptables -D "${FW_DROP[@]}" 2>/dev/null
  if [[ -n "$NODE" ]]; then kill "$NODE" 2>/dev/null; wait "$NODE" 2>/dev/null; fi
  [[ -f "$NODE_DIR/node.log" ]] && cp "$NODE_DIR/node.log" "$OUT/node.log"
  # Keep run-owned state for failed-run forensics; never clear a shared fixed directory.
  echo "teardown: firewall rules removed, node stopped; results in $OUT"
}
trap teardown EXIT
iptables -I "${FW_DROP[@]}"
iptables -I "${FW_ACCEPT[@]}"

ulimit -n 1048576
RT_DATA="$NODE_DIR/etc" RT_ROOT_TOKEN="$TOKEN" RT_MASTER_KEY="$(openssl rand -hex 32)" RT_LOG="${RT_LOG:-warn}" \
RT__NODE__DATA_DIR="$NODE_DIR/data" RT__LISTENERS__PUBLIC="0.0.0.0:$P" RT__LISTENERS__CONTROL="127.0.0.1:$((P + 1))" \
RT__LISTENERS__METRICS="127.0.0.1:$((P + 2))" RT__LISTENERS__INTERNAL="unix:$NODE_DIR/data/rt.sock" \
RT__SECURITY__REQUIRE_V8_SANDBOX=false \
  "$RT_BIN" serve >"$NODE_DIR/node.log" 2>&1 &
NODE=$!
for _ in $(seq 120); do curl -sf "$MET/readyz" >/dev/null && break; sleep 0.5; done
curl -sf "$MET/readyz" >/dev/null || { tail -30 "$NODE_DIR/node.log"; echo "node not ready" >&2; exit 1; }

rss_mb() { awk '/VmRSS/{printf "%d", $2/1024}' "/proc/$NODE/status"; }
metric() {  # metric NAME [LABEL-FILTER] -> sum of matching samples
  curl -s "$MET/metrics" | awk -v n="$1" -v f="${2:-}" '$1 ~ "^"n"({|$)" && index($1, f) {s += $2} END {printf "%.0f", s}'
}
api() { curl -sS --max-time 300 -H "Authorization: Bearer $TOKEN" "$@"; }

# ------------------------------------------------------------------ tenant + deploy helpers
TEN="$(api -X POST "$API/v1/tenants" -H 'Content-Type: application/json' -d '{"name":"bench","plan":"pro"}' | jq -r .id)"
TKEY="$(api -X POST "$API/v1/tenants/$TEN/keys" -H 'Content-Type: application/json' -d '{"scopes":["services:read","services:write","deploy","invoke","logs:read"]}' | jq -r .secret)"
[[ "$TKEY" == rtk_* ]] || { echo "tenant/key setup failed (tenant=$TEN)" >&2; exit 1; }
export API TKEY
deploy() {  # deploy SLUG FILE COMPILE(lazy|eager)
  local id
  id="$(curl -sS --max-time 60 -H "Authorization: Bearer $TKEY" -X POST "$API/v1/services" -H 'Content-Type: application/json' \
        -d "{\"slug\":\"$1\",\"runtime\":\"${4:-deno}\",\"limits\":{\"cpu_ms\":5000,\"wall_ms\":60000,\"memory_mb\":128}}" | jq -r .id)"
  [[ "$id" == svc_* ]] || { echo "create $1 failed: $id" >&2; return 1; }
  local r try
  for try in $(seq 50); do  # the node caps concurrent uploads (429 rate_limited): back off and retry
    r="$(curl -sS --max-time 300 -w ' %{http_code}' -H "Authorization: Bearer $TKEY" \
      -X POST "$API/v1/services/$id/versions?activate=1&compile=$3" -H "Content-Type: ${5:-application/typescript}" \
      --data-binary "@$2")"
    [[ "$r" =~ \ 429$ ]] || break
    sleep "0.$((RANDOM % 9 + 1))"
  done
  [[ "$r" =~ \ 20[12]$ ]] || { echo "deploy $1 failed: ${r:0:300}" >&2; return 1; }
}
export -f deploy
wait200() {  # wait200 PATH
  local code
  for _ in $(seq 30); do
    code="$(curl -s -o /dev/null -w '%{http_code}' --max-time 20 "$INV$1")"
    [[ "$code" == 200 ]] && return
    sleep 1
  done
  echo "$1 never answered 200 (last $code)" >&2; curl -s -D - --max-time 20 "$INV$1" >&2; tail -20 "$NODE_DIR/node.log" >&2; return 1
}

# Each run owns a unique directory on the load box.
lb "mkdir -p $LB"
lb "cat > $LB/csload.py" <"$HERE/csload.py"
for module in manifest.py analysis.py hdrlog.py; do lb "cat > $LB/$module" <"$HERE/$module"; done
lb "python3 $LB/manifest.py" >"$OUT/load-manifest.json"
lb "cat > $LB/loadrun.sh && chmod +x $LB/loadrun.sh" <"$HERE/loadrun.sh"

# ------------------------------------------------------------------ measured run
CSV="$OUT/results.csv"
echo "scenario,conc,secs,rps,p50_ms,p90_ms,p99_ms,p999_ms,requests,errors,sut_cpu_avg_pct,sut_cpu_peak_pct,sut_rss_peak_mb,load_cpu_avg_pct,load_cpu_peak_pct,client_bound,classes" >"$CSV"
NCPU="$(nproc)"
CLK="$(getconf CLK_TCK)"

sampler_start() {  # node CPU (% of the whole SUT) and RSS every second -> $1
  (
    prev="$(awk '{print $14 + $15}' "/proc/$NODE/stat")"
    while sleep 1; do
      cur="$(awk '{print $14 + $15}' "/proc/$NODE/stat")" || break
      echo "$(date +%s) $(( 100 * (cur - prev) / CLK / NCPU )) $(rss_mb)"
      prev=$cur
    done
  ) >"$1" &
  SAMPLER=$!
}

run_load() {  # run_load SCENARIO CONC KIND(oha|cs) ARGS... ; KIND oha: URL ; KIND cs: N
  local name="$1" c="$2" kind="$3"; shift 3
  local tag="${name//[^a-zA-Z0-9_+-]/_}-c$c" raw resp cpu
  raw="$OUT/raw/$tag"
  sampler_start "$raw.sut"
  local args="--n $1 --mode random"
  if [[ "$kind" == oha ]]; then
    args="--n 1 --mode random --path '${1#"$PUB"}'"
  elif [[ "$kind" == switch ]]; then
    args="--n ${CS_SWITCH_N:-1} --prefix cs-switch- --wasm-prefix cs-wasm- --mode $1 --controls --validate-body --block-size ${CS_BLOCK_SIZE:-8} --mix-p ${CS_MIX_P:-0.5}"
  fi
  local status=0
  curl -fsS "$MET/metrics" >"$raw.metrics-before"
  resp="$(lb "$LB/loadrun.sh $LB/$tag.stdout python3 $LB/csload.py --host $SUT_IP --port $P $args --conc $c --secs $SECS --reps $REPS --out $LB/$tag.json")" || status=$?
  echo "$status" >"$raw.exit"
  curl -fsS "$MET/metrics" >"$raw.metrics-after"
  python3 "$HERE/shares.py" "$raw.metrics-before" "$raw.metrics-after" >"$raw.shares.json"
  fetch "$LB/$tag.raw" "$OUT/raw/"
  for suffix in stdout.err stdout.cpu stdout.exit; do
    fetch "$LB/$tag.$suffix" "$raw.$suffix"
  done
  kill "$SAMPLER" 2>/dev/null; wait "$SAMPLER" 2>/dev/null || true
  cpu="$(grep '^@@CPU' <<<"$resp" | tail -1)"
  grep -v '^@@CPU' <<<"$resp" >"$raw.json"
  read -r _ lavg lpeak <<<"${cpu:-@@CPU - -}"
  read -r savg speak srss < <(awk '{n++; s+=$2; if ($2>m) m=$2; if ($3>r) r=$3} END {printf "%d %d %d\n", n ? s/n : 0, m, r}' "$raw.sut")
  local bound=no; [[ "$lpeak" =~ ^[0-9]+$ && "$lpeak" -gt 90 ]] && bound=yes
  local row
    row="$(jq -r --arg s "$name" --arg c "$c" --arg secs "$SECS" '
      [$s, $c, $secs, (.rps | tostring), (.all.p50 | tostring), (.all.p90 | tostring), (.all.p99 | tostring), (.all.p999 | tostring),
       (.requests | tostring),
       ([.status | to_entries[] | select(.key | startswith("2") | not) | "\(.key)x\(.value)"] | join(" ") | if . == "" then "0" else . end)]
      | join(",")' "$raw.json" 2>/dev/null)" || row="$name,$c,$SECS,,,,,,,unparsable csload output"
    local classes
    classes="$(jq -r '[.classes | to_entries[] | "\(.key) \(.value.share_pct)% p50=\(.value.p50) p99=\(.value.p99) wr_p50=\(.value.wait_runtime_p50) init_p50=\(.value.init_p50)"] | join(" | ")' "$raw.json" 2>/dev/null || true)"
    row="$row,$savg,$speak,$srss,${lavg},${lpeak},$bound,\"$classes\""
  echo "$row" >>"$CSV"
  echo "$row"
}

# ------------------------------------------------------------------ scenario: data (21 services)
scenario_data() {
  local src="$OUT/svc"; mkdir -p "$src"
  for cat in $CATS; do for combo in $COMBOS; do
    local slug="b-$cat-${combo//+/-}"
    sed -e "s/__MODE__/$cat/" -e "s/__STORES__/$combo/" "$HERE/svc/data.ts" >"$src/$slug.ts"
    deploy "$slug" "$src/$slug.ts" eager
  done; done
  for cat in $CATS; do for combo in $COMBOS; do
    local slug="b-$cat-${combo//+/-}"
    wait200 "/s/$slug/count"
    for part in $(seq 0 9); do
      curl -sf --max-time 120 "$INV/s/$slug/seed?part=$part" >/dev/null || { echo "seed $slug part $part failed" >&2; curl -s "$INV/s/$slug/seed?part=$part" >&2; exit 1; }
    done
    echo "seeded $slug: $(curl -s "$INV/s/$slug/count")"
  done; done
  echo "node rss after data deploy+seed: $(rss_mb) MB"
  for cat in $CATS; do for combo in $COMBOS; do
    for c in $CONCS; do run_load "data/$cat/$combo" "$c" oha "$PUB/s/b-$cat-${combo//+/-}/"; done
  done; done
}

# ------------------------------------------------------------------ scenario: context switch
CS_DEPLOYED=0
cs_deploy_to() {  # deploy cs-<CS_DEPLOYED..N-1> (lazy: the first request builds), then hit each once
  local n="$1" from="$CS_DEPLOYED" src="$OUT/svc/cs"; mkdir -p "$src"
  ((n > from)) || return 0
  local t0=$SECONDS
  for i in $(seq "$from" $((n - 1))); do sed "s/__IDX__/$i/" "$HERE/svc/cs.ts" >"$src/cs-$i.ts"; done
  seq "$from" $((n - 1)) | xargs -P 4 -I{} bash -c "deploy cs-{} $src/cs-{}.ts lazy"
  echo "deployed cs-$from..cs-$((n - 1)) in $((SECONDS - t0)) s"
  # cold from scratch: every new service's first-ever request (build + T1 load + new isolate)
  local resp
  resp="$(lb "$LB/loadrun.sh $LB/first-$from-$n.stdout python3 $LB/csload.py --host $SUT_IP --port $P --prefix cs- --n $n --start $from --conc 8 --mode first --reps 1 --secs 3600 --out $LB/first-$from-$n.json")"
  fetch "$LB/first-$from-$n.raw" "$OUT/raw/"
  grep -v '^@@CPU' <<<"$resp" >"$OUT/raw/cs-first-$from-$n.json"
  echo "cold_scratch cs-$from..$((n - 1)): $(jq -c '{rps, status, classes}' "$OUT/raw/cs-first-$from-$n.json")"
  CS_DEPLOYED=$n
}

scenario_cs() {
  # Calibration: footprint of CS_CAL services, each built and served once.
  local b_rss b_t1 b_t1n b_t2
  sleep 2
  b_rss="$(metric rt_mem_rss_bytes)" b_t1="$(metric rt_cache_bytes 'tier="t1"')" b_t1n="$(metric rt_cache_entries 'tier="t1"')"
  b_t2="$(du -sb "$NODE_DIR/data/cache" | cut -f1)"
  cs_deploy_to "$CS_CAL"
  sleep 2
  local rss t1 t1n t2 budget t1share=0.20 high=0.80 t2max_mb=4096 idle_total=16
  rss="$(metric rt_mem_rss_bytes)" t1="$(metric rt_cache_bytes 'tier="t1"')" t1n="$(metric rt_cache_entries 'tier="t1"')"
  t2="$(du -sb "$NODE_DIR/data/cache" | cut -f1)" budget="$(metric rt_mem_budget_bytes)"
  local nmax
  nmax="$(python3 - "$CS_CAL" "$b_rss" "$rss" "$b_t1" "$t1" "$b_t1n" "$t1n" "$b_t2" "$t2" "$budget" "$t1share" "$high" "$t2max_mb" "$idle_total" "$OUT/nmax.md" <<'PY'
import sys
cal, b_rss, rss, b_t1, t1, b_t1n, t1n, b_t2, t2, budget = (float(x) for x in sys.argv[1:11])
t1share, high, t2max_mb, idle_total = (float(x) for x in sys.argv[11:15])
MiB = 1 << 20
per_t1 = (t1 - b_t1) / max(1, t1n - b_t1n)          # T1 bytes per prepared service (module map + code cache)
per_rss = max(1.0, (rss - b_rss) / cal)              # node RSS growth per served service (T1 + stores + bookkeeping)
per_t2 = max(1.0, (t2 - b_t2) / cal)                 # disk cache bytes per service
t1_cap = budget * t1share
n_t1 = int(t1_cap / per_t1) if per_t1 > 0 else 10**9
n_rss = int(max(0.0, budget * high - rss) / per_rss) + int(cal)
n_t2 = int(t2max_mb * MiB / per_t2)
nmax = min(n_t1, n_rss, n_t2)
md = f"""# Context-switch N_max

Calibration: {int(cal)} `cs-<i>` services deployed lazily and each served once (built, loaded to T1).

| input | value |
|---|---|
| memory budget (`rt_mem_budget_bytes`, 85% of RAM) | {budget / MiB:.0f} MiB |
| `cache.t1_share` (profile balanced) | {t1share} |
| T1 capacity = budget x t1_share | {t1_cap / MiB:.0f} MiB |
| T1 bytes per service (delta `rt_cache_bytes{{tier=t1}}` / delta entries {int(t1n - b_t1n)}) | {per_t1 / 1024:.1f} KiB |
| node RSS per service (delta `rt_mem_rss_bytes` / {int(cal)}) | {per_rss / 1024:.1f} KiB |
| T2 (disk cache) bytes per service | {per_t2 / 1024:.1f} KiB, cap `cache.t2_max_mb` = {t2max_mb:.0f} MiB |
| RSS now / high watermark (budget x {high}) | {rss / MiB:.0f} / {budget * high / MiB:.0f} MiB |
| kept isolates (`deno.reuse_max_idle_total`) | {int(idle_total)} machine-wide: at most this many services are served by a reused isolate at once |

| bound | services |
|---|---|
| T1 capacity / T1 per service | {n_t1} |
| RSS headroom to the high watermark / RSS per service (+ calibrated) | {n_rss} |
| T2 cap / T2 per service | {n_t2} |
| **N_max = min** | **{nmax}** |

Past N_max a uniformly random request mix keeps evicting T1 entries and requests reload from T2 (disk).
"""
open(sys.argv[15], "w").write(md)
print(nmax)
PY
)"
  cat "$OUT/nmax.md"
  local levels="${CS_LEVELS:-$nmax $((2 * nmax)) $((5 * nmax))}"
  for n in $levels; do
    cs_deploy_to "$n"
    echo "cs N=$n: rss $(rss_mb) MB, t1 entries $(metric rt_cache_entries 'tier="t1"'), t1 bytes $(metric rt_cache_bytes 'tier="t1"')"
    for c in $CONCS; do run_load "cs/N=$n" "$c" cs "$n"; done
  done
}

scenario_cs-switch() {
  local fixture="$HERE/svc/cs-switch-wasm"
  CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-/root/tgt-BenchRes}" cargo build --manifest-path "$fixture/Cargo.toml" --target wasm32-wasip2 --release -j4
  local wasm="${CARGO_TARGET_DIR:-/root/tgt-BenchRes}/wasm32-wasip2/release/rt_bench_switch_wasm.wasm"
  for i in $(seq 0 $((${CS_SWITCH_N:-1} - 1))); do
    deploy "cs-switch-$i" "$HERE/svc/cs-switch.ts" eager
    deploy "cs-wasm-$i" "$wasm" eager wasm application/wasm
    wait200 "/s/cs-switch-$i/"
    wait200 "/s/cs-wasm-$i/"
  done
  for c in $CONCS; do
    for mode in blocks alternate mix; do run_load "cs-switch/$mode" "$c" switch "$mode"; done
  done
}
scenario_migrate() {
  OUT="$OUT/migrate" REPS="$REPS" bash "$HERE/migrate.sh"
}
for s in $SCENARIOS; do "scenario_$s"; done

# ------------------------------------------------------------------ markdown summary
{
  echo "# Deno bench $(date -Is) — node $("$RT_BIN" --version 2>/dev/null | head -1), deno.reuse_isolates=true, SUT $(nproc) vCPU"
  echo
  echo "SUT CPU % is the node process over the whole SUT ($NCPU vCPU = 100). Load-box CPU over its $(lb nproc) vCPU; client_bound = load box peak > 90%."
  echo
  echo "| scenario | c | rps | p50 ms | p90 ms | p99 ms | p99.9 ms | requests | errors | SUT CPU avg/peak % | SUT peak RSS MB | load CPU avg/peak % | client-bound |"
  echo "|---|---|---|---|---|---|---|---|---|---|---|---|---|"
  tail -n +2 "$CSV" | while IFS=, read -r s c _ rps p50 p90 p99 p999 n err sa sp sr la lp cb _; do
    echo "| $s | $c | $rps | $p50 | $p90 | $p99 | $p999 | $n | $err | $sa/$sp | $sr | $la/$lp | $cb |"
  done
  if grep -q '^cs/' "$CSV"; then
    echo; echo "## Context switch latency by class"; echo
    echo "| scenario | c | classes (share, p50/p99 ms, wait_runtime p50 ms, init p50 ms) |"; echo "|---|---|---|"
    grep '^cs/' "$CSV" | while IFS=, read -r s c rest; do echo "| $s | $c | $(sed 's/.*,"\(.*\)"$/\1/' <<<"$rest") |"; done
    echo; for f in "$OUT"/raw/cs-first-*.json; do echo "- cold from scratch $(basename "$f" .json): $(jq -c '{rps, classes}' "$f")"; done
    echo; cat "$OUT/nmax.md"
  fi
} >"$OUT/results.md"
cat "$OUT/results.md"
