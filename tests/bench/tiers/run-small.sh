#!/usr/bin/env bash
# Authorized standalone OCI run. Run as root with SSH agent forwarding.
# The existing data-node rt.service is stopped only during standalone benchmarks
# and always restarted; witness/peer configuration and data remain untouched.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
export ROOT="${ROOT:-/opt/bench/results}" STAGE="${STAGE:-/opt/bench/stage}"
export LOAD="${LOAD:-root@195.201.39.153}" LOAD_IP="${LOAD_IP:-195.201.39.153}"
export SUT_IP="${SUT_IP:?SUT_IP required}" BUILD_SHA="${BUILD_SHA:?BUILD_SHA required}"
# Reuse the already-provisioned OCI invoke port while rt.service is stopped.
export PORT="${PORT:-8080}"
export DOCKER_HOST="${DOCKER_HOST:-unix:///opt/bench/docker.sock}"
export PATH="$STAGE/docker:$PATH"
mkdir -p "$ROOT"
systemctl is-active --quiet rt.service
printf '{"existing_rt_service":"stopped during standalone; restarted on exit","build_sha":"%s"}\n' "$BUILD_SHA" > "$ROOT/standalone-environment.json"
restart_cluster() {
  local result=$?
  systemctl start rt.service || exit 1
  systemctl is-active --quiet rt.service || exit 1
  exit "$result"
}
trap restart_cluster EXIT INT TERM
systemctl stop rt.service
# Reserve system headroom without changing service-level limits. Cgroup OOM stops
# only the isolated benchmark, rather than sacrificing the existing cluster.
export MEMORY_LIMIT_MB="${MEMORY_LIMIT_MB:-$(awk '/MemAvailable:/{printf "%d",$2*.85/1024}' /proc/meminfo)}"
printf '{"memory_limit_mb":%s}\n' "$MEMORY_LIMIT_MB" > "$ROOT/standalone-memory.json"
flock /root/gate.lock flock -x /root/bench.lock "$HERE/run-tier.sh" small
