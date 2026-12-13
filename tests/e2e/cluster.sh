#!/usr/bin/env bash
# Cluster E2E: 3 docker nodes (n1, n2 voters; n3 witness) from the host's release binaries.
#
#   tests/e2e/cluster.sh            # build image, run, tear down
#   KEEP=1 tests/e2e/cluster.sh     # leave the containers up afterwards
#   NO_BUILD=1 ...                  # reuse target/release/{rt,21ci} and the image as they are
#
# Flow: create on n1, tokens, join n2 (voter) and n3 (witness) by IP, 3 members + a leader, deploy
# sample/deno/kv-counter, write on the leader, read through a follower, kill the leader container ->
# a new leader within the election window with a higher epoch, restart the old node -> it rejoins
# as a follower.
set -euo pipefail

E2E_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$E2E_DIR/../.." && pwd)"
COMPOSE=(docker compose -f "$E2E_DIR/cluster-compose.yml")
export RT_ROOT_TOKEN="${RT_ROOT_TOKEN:-$(openssl rand -hex 32)}"
export RT_MASTER_KEY="${RT_MASTER_KEY:-$(openssl rand -hex 32)}"
export RT_ELECTION_TIMEOUT_MS="${RT_ELECTION_TIMEOUT_MS:-4000}"
export RT_HEARTBEAT_MS="${RT_HEARTBEAT_MS:-500}"
declare -A IP=([n1]=172.30.0.11 [n2]=172.30.0.12 [n3]=172.30.0.13)
declare -A CTL=([n1]=18081 [n2]=18082 [n3]=18083)
declare -A INV=([n1]=18091 [n2]=18092 [n3]=18093)
WORK="$(mktemp -d)"

step() { printf '\n== %s\n' "$*"; }
ok() { printf '   ok: %s\n' "$*"; }
fail() {
  printf '\nFAIL: %s\n' "$*" >&2
  for n in n1 n2 n3; do echo "--- logs $n (tail)" >&2; "${COMPOSE[@]}" logs --no-color --tail 40 "$n" >&2 || true; done
  exit 1
}
cleanup() {
  rm -rf "$WORK"
  [[ -n "${KEEP:-}" ]] || "${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
}
trap cleanup EXIT
now_ms() { date +%s%3N; }

# cli NODE ARGS... : 21ci inside the node container against its own control API (root token)
cli() { local n="$1"; shift; docker exec "rt-cluster-e2e-$n-1" 21ci --json "$@"; }
# api NODE METHOD PATH [BODY] -> body on stdout, HTTP code in $WORK/code
api() {
  local n="$1" m="$2" p="$3" body="${4:-}"
  local args=(-sS -X "$m" -o "$WORK/body" -w '%{http_code}' --max-time 10 -H "Authorization: Bearer $RT_ROOT_TOKEN")
  [[ -n "$body" ]] && args+=(-H 'Content-Type: application/json' --data "$body")
  curl "${args[@]}" "http://127.0.0.1:${CTL[$n]}$p" >"$WORK/code" 2>/dev/null || echo 000 >"$WORK/code"
  cat "$WORK/body" 2>/dev/null || true
}
status() { api "$1" GET /v1/cluster; }
wait_ready() {  # wait_ready NODE SECS
  local n="$1" deadline=$((SECONDS + $2))
  until curl -sf -o /dev/null --max-time 2 "http://127.0.0.1:${CTL[$n]}/v1/cluster" -H "Authorization: Bearer $RT_ROOT_TOKEN"; do
    ((SECONDS < deadline)) || fail "$n control API not up after $2s"
    sleep 0.5
  done
}
# leader_of NODE -> leader_id the node reports (empty when none)
leader_of() { status "$1" | jq -r '.leader_id // empty' 2>/dev/null || true; }
# node_name_by_id NODE ID -> name/advertise of member ID from NODE's view
addr_of_id() { api "$1" GET /v1/cluster/nodes | jq -r --arg id "$2" '(if type == "array" then . else .items end)[] | select(.id == $id) | .advertise_addr'; }
node_for_addr() { local a="${1%%:*}"; for n in n1 n2 n3; do [[ "${IP[$n]}" == "$a" ]] && echo "$n"; done; return 0; }

if [[ "${NO_BUILD:-0}" != 1 ]]; then
  step "build release binaries + image"
  (cd "$ROOT" && flock /root/gate.lock true && flock -s /root/bench.lock cargo build --release -p rt-server -p rt-cli)
  mkdir -p "$WORK/img"
  cp "$ROOT/target/release/rt" "$ROOT/target/release/21ci" "$WORK/img/"
  base="$(. /etc/os-release && echo "${ID}:${VERSION_ID}")"
  docker build -q -f "$E2E_DIR/cluster.Dockerfile" --build-arg "BASE_IMAGE=$base" -t rt-cluster-e2e:dev "$WORK/img" >/dev/null
  ok "image rt-cluster-e2e:dev on $base"
fi

step "start n1 n2 n3"
"${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
"${COMPOSE[@]}" up -d >/dev/null
for n in n1 n2 n3; do wait_ready "$n" 60; done
ok "3 control APIs up"

step "cluster create on n1"
cli n1 cluster create --name e2e --advertise "${IP[n1]}:7946" --priority 60 >"$WORK/create.json" || fail "cluster create"
jq -c . "$WORK/create.json"

step "tokens + joins"
vtok="$(cli n1 cluster token --role voter | jq -r .token)"
wtok="$(cli n1 cluster token --role witness | jq -r .token)"
[[ -n "$vtok" && -n "$wtok" ]] || fail "token issue"
cli n2 cluster join "$vtok" --address "${IP[n1]}:7946" --advertise "${IP[n2]}:7946" --priority 50 >/dev/null || fail "n2 join"
cli n3 witness --join "$wtok" --address "${IP[n1]}:7946" --advertise "${IP[n3]}:7946" >/dev/null || fail "n3 witness join"
ok "join requests accepted"

step "status: 3 members + leader"
deadline=$((SECONDS + 60))
while :; do
  nodes="$(api n1 GET /v1/cluster/nodes)"
  cnt="$(jq '(if type == "array" then . else .items end) | length' <<<"$nodes" 2>/dev/null || echo 0)"
  ld="$(leader_of n1)"; l2="$(leader_of n2)"; l3="$(leader_of n3)"
  if [[ "$cnt" == 3 && -n "$ld" && "$ld" == "$l2" && "$ld" == "$l3" ]]; then break; fi
  ((SECONDS < deadline)) || { echo "$nodes" | jq . >&2 || true; fail "cluster did not converge (members=$cnt leaders=$ld/$l2/$l3)"; }
  sleep 1
done
jq -r '(if type == "array" then . else .items end)[] | "   \(.id) \(.role) \(.state) leader=\(.is_leader) \(.advertise_addr)"' <<<"$nodes"
jq -e '[(if type == "array" then . else .items end)[] | .role] | sort == ["voter","voter","witness"]' <<<"$nodes" >/dev/null || fail "roles are not 2 voters + 1 witness"
LEADER="$(node_for_addr "$(addr_of_id n1 "$ld")")"
[[ -n "$LEADER" ]] || fail "cannot map leader $ld to a node"
EPOCH0="$(status "$LEADER" | jq -r .epoch)"; TERM0="$(status "$LEADER" | jq -r .term)"
ok "3 members, leader $LEADER ($ld), term $TERM0, epoch $EPOCH0"
FOLLOWER=n1; [[ "$LEADER" == n1 ]] && FOLLOWER=n2

step "deploy kv-counter on the leader ($LEADER)"
api "$LEADER" POST /v1/tenants '{"name":"e2e-cluster","plan":"pro"}' >"$WORK/t.json"
[[ "$(cat "$WORK/code")" == 201 ]] || { cat "$WORK/t.json" >&2; fail "create tenant -> $(cat "$WORK/code")"; }
tid="$(jq -r .id "$WORK/t.json")"
api "$LEADER" POST "/v1/tenants/$tid/keys" '{"scopes":["services:read","services:write","deploy","invoke","data:admin"]}' >"$WORK/k.json"
[[ "$(cat "$WORK/code")" == 201 ]] || { cat "$WORK/k.json" >&2; fail "create key"; }
TKEY="$(jq -r .secret "$WORK/k.json")"
RT_API="http://127.0.0.1:${CTL[$LEADER]}" RT_INVOKE="http://127.0.0.1:${INV[$LEADER]}" RT_KEY="$TKEY" RT_COMPILE=eager \
  bash "$ROOT/sample/scripts/deploy.sh" "$ROOT/sample/deno/kv-counter" e2e-kv >"$WORK/deploy.out" 2>&1 \
  || { cat "$WORK/deploy.out" >&2; fail "deploy"; }
ok "deployed e2e-kv"

inv() {  # inv NODE PATH -> body; code in $WORK/icode
  curl -sS -o "$WORK/ibody" -w '%{http_code}' --max-time 15 "http://127.0.0.1:${INV[$1]}/s/e2e-kv$2" >"$WORK/icode" 2>/dev/null || echo 000 >"$WORK/icode"
  cat "$WORK/ibody" 2>/dev/null || true
}

step "write on leader, read via follower ($FOLLOWER)"
for i in 1 2 3; do
  v="$(inv "$LEADER" "/?key=hits&action=increment" | jq -r .value)"
  [[ "$v" == "$i" ]] || fail "leader increment $i -> '$v' (HTTP $(cat "$WORK/icode")) $(cat "$WORK/ibody")"
done
ok "leader counter = 3"
deadline=$((SECONDS + 30))
until [[ "$(inv "$FOLLOWER" "/?key=hits&action=get" | jq -r .value 2>/dev/null)" == 3 ]]; do
  ((SECONDS < deadline)) || fail "follower read -> HTTP $(cat "$WORK/icode") $(cat "$WORK/ibody")"
  sleep 1
done
ok "follower $FOLLOWER reads 3"
v="$(inv "$FOLLOWER" "/?key=hits&action=increment" | jq -r .value)"
[[ "$v" == 4 ]] || fail "write via follower -> '$v' (HTTP $(cat "$WORK/icode")) $(cat "$WORK/ibody")"
ok "write via follower forwarded: counter = 4"

step "deploy through the follower ($FOLLOWER) -> served on both nodes"
# Regression: a follower used to apply create + version to its own catalog, answer 2xx, and lose
# both on the next pull from the leader (404 everywhere).
RT_API="http://127.0.0.1:${CTL[$FOLLOWER]}" RT_INVOKE="http://127.0.0.1:${INV[$FOLLOWER]}" RT_KEY="$TKEY" RT_COMPILE=eager \
  bash "$ROOT/sample/scripts/deploy.sh" "$ROOT/sample/deno/kv-counter" e2e-fwd >"$WORK/deploy3.out" 2>&1 \
  || { cat "$WORK/deploy3.out" >&2; fail "deploy e2e-fwd through the follower"; }
sleep 4  # two catalog pulls: a local-only write would be gone by now
for n in "$LEADER" "$FOLLOWER"; do
  deadline=$((SECONDS + 30))
  until code="$(curl -sS -o "$WORK/fbody" -w '%{http_code}' --max-time 15 "http://127.0.0.1:${INV[$n]}/s/e2e-fwd/?key=hits&action=get" 2>/dev/null)" && [[ "$code" == 200 ]]; do
    ((SECONDS < deadline)) || fail "e2e-fwd (deployed via $FOLLOWER) on $n -> HTTP $code $(cat "$WORK/fbody")"
    sleep 1
  done
done
api "$LEADER" GET /v1/services | jq -e '[.. | .slug? // empty] | index("e2e-fwd")' >/dev/null 2>&1 \
  || fail "e2e-fwd missing from the leader's catalog: $(cat "$WORK/body")"
ok "e2e-fwd deployed via $FOLLOWER answers 200 on $LEADER and $FOLLOWER"

# Invoke writes replicate asynchronously (data.db is pulled every 2s): give them two pulls.
sleep 4

# A deploy is acknowledged only once a follower pulled it: kill the leader right after this one.
RT_API="http://127.0.0.1:${CTL[$LEADER]}" RT_INVOKE="http://127.0.0.1:${INV[$LEADER]}" RT_KEY="$TKEY" RT_COMPILE=eager \
  bash "$ROOT/sample/scripts/deploy.sh" "$ROOT/sample/deno/kv-counter" e2e-late >"$WORK/deploy2.out" 2>&1 \
  || { cat "$WORK/deploy2.out" >&2; fail "deploy e2e-late"; }
ok "deployed e2e-late (no wait before the kill)"

step "kill leader $LEADER"
t0="$(now_ms)"
docker kill "rt-cluster-e2e-$LEADER-1" >/dev/null
# Failover budget: old leader lease lapses + one randomized election (~2T), plus 1s slack.
window_ms="${FAILOVER_WINDOW_MS:-$((RT_ELECTION_TIMEOUT_MS * 2 + 1000))}"
while :; do
  nl="$(leader_of "$FOLLOWER")"
  if [[ -n "$nl" && "$nl" != "$ld" ]]; then break; fi
  (($(now_ms) - t0 < window_ms + 30000)) || fail "no new leader after $(( ($(now_ms) - t0) )) ms"
  sleep 0.2
done
elapsed=$(( $(now_ms) - t0 ))
st="$(status "$FOLLOWER")"; EPOCH1="$(jq -r .epoch <<<"$st")"; TERM1="$(jq -r .term <<<"$st")"
echo "   new leader $nl after ${elapsed}ms (election_timeout ${RT_ELECTION_TIMEOUT_MS}ms, window ${window_ms}ms) term $TERM0->$TERM1 epoch $EPOCH0->$EPOCH1"
((elapsed <= window_ms)) || fail "election took ${elapsed}ms > ${window_ms}ms"
((EPOCH1 > EPOCH0)) || fail "epoch not bumped ($EPOCH0 -> $EPOCH1)"
ok "failover in ${elapsed}ms, epoch bumped"
t1="$(now_ms)"
until [[ "$(inv "$FOLLOWER" "/?key=hits&action=get" | jq -r .value 2>/dev/null)" == 4 ]]; do
  (($(now_ms) - t1 < 30000)) || fail "data after failover -> HTTP $(cat "$WORK/icode") $(cat "$WORK/ibody")"
  sleep 0.5
done
ok "data intact on new leader (4), invoke served $(( $(now_ms) - t1 ))ms after the election"
v="$(inv "$FOLLOWER" "/?key=hits&action=increment" | jq -r .value 2>/dev/null || true)"
[[ "$v" == 5 ]] || fail "write on new leader -> HTTP $(cat "$WORK/icode") $(cat "$WORK/ibody")"
ok "write on new leader: counter = 5"
api "$FOLLOWER" GET /v1/services | jq -e '[.. | .slug? // empty] | index("e2e-late")' >/dev/null 2>&1 \
  || fail "deploy acknowledged before the kill is missing on the new leader: $(cat "$WORK/body")"
v="$(curl -sS --max-time 15 "http://127.0.0.1:${INV[$FOLLOWER]}/s/e2e-late/?key=hits&action=increment" | jq -r .value 2>/dev/null || true)"
[[ "$v" == 1 ]] || fail "invoke e2e-late on new leader -> '$v'"
ok "deploy acknowledged just before the kill survived failover"

step "restart $LEADER -> rejoins as follower"
docker start "rt-cluster-e2e-$LEADER-1" >/dev/null
wait_ready "$LEADER" 60
deadline=$((SECONDS + 60))
until [[ "$(leader_of "$LEADER")" == "$nl" ]]; do
  ((SECONDS < deadline)) || { status "$LEADER" >&2; fail "$LEADER did not follow $nl"; }
  sleep 1
done
api "$FOLLOWER" GET /v1/cluster/nodes | jq -r '(if type == "array" then . else .items end)[] | "   \(.id) \(.role) \(.state) leader=\(.is_leader)"'
jq -e --arg id "$ld" '(if type == "array" then . else .items end)[] | select(.id == $id) | .is_leader == false' <<<"$(api "$FOLLOWER" GET /v1/cluster/nodes)" >/dev/null \
  || fail "old leader still marked leader"
deadline=$((SECONDS + 30))
until [[ "$(inv "$LEADER" "/?key=hits&action=get" | jq -r .value 2>/dev/null)" == 5 ]]; do
  ((SECONDS < deadline)) || fail "rejoined $LEADER read -> $(cat "$WORK/ibody")"
  sleep 1
done
ok "$LEADER is a follower of $nl and serves the data"

printf '\nPASS cluster e2e (failover %sms)\n' "$elapsed"
