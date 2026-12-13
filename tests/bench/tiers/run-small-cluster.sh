#!/usr/bin/env bash
# Coordinator on OCI node 1. Existing data nodes/witness must already be healthy.
# Does not upgrade binaries, alter membership or open firewall ports.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
export ROOT="${ROOT:-/opt/bench/results}" STAGE="${STAGE:-/opt/bench/stage}"
export LOAD="${LOAD:-root@195.201.39.153}" LOAD_IP="${LOAD_IP:-195.201.39.153}"
export SUT_IP="${SUT_IP:?SUT_IP required}" BUILD_SHA="${BUILD_SHA:?BUILD_SHA required}"
export CLUSTER_CONFIG="${CLUSTER_CONFIG:?CLUSTER_CONFIG required}"
export CLUSTER_TOKEN_FILE="${CLUSTER_TOKEN_FILE:?CLUSTER_TOKEN_FILE required}"
export CLUSTER_TENANT_KEY_FILE="${CLUSTER_TENANT_KEY_FILE:?CLUSTER_TENANT_KEY_FILE required}"
unset MEMORY_LIMIT_MB
flock /root/gate.lock flock -x /root/bench.lock "$HERE/run-tier.sh" small-cluster
