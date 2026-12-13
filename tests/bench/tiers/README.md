# Three-tier benchmark preparation

Run on Linux, never build on the Mac. Raw output: `/root/compare-tiers/<tier>/<UTC-run>/`.
The committed harness does not start full load automatically. Wait until PerfB is green;
run medium → big → small serially, with nothing else on the big load host during medium.

## Prepared assets

`stage.sh` installs only into `/root/compare-tiers/stage` on 2.29.181.252 and resolves
stable workerd/OpenWorkers runner tags from GitHub and the official PostgreSQL image
manifest. `versions.json`, upstream metadata and SHA256SUMS retain exact provenance;
Docker images use immutable digests. Rust `wasm32-wasip2` builds run there with their
own target directory and the shared build lock. Never run stage.sh on another tier.
The Rust component uses the same SQL/KV/blob host interfaces, row/key/object counts,
seed partitions and read/write operations as `../svc/data.ts`. KV operations are
synchronous in WASM versus batched asynchronous Deno calls. Random data generation
is xorshift in WASM versus Web Crypto in Deno; do not attribute that CPU difference
to the runtime alone. WASM CS currently uses index zero and distinct service namespaces.

## Start commands

Copy the checkout and staged binaries to the SUT only when that tier is authorized.
For medium use `/opt/bench` for the checkout and stage; override ROOT/STAGE accordingly.
Do not deploy anything on OCI during preparation. For the actual single-node runs:

```sh
# MEDIUM: execute on root@195.201.39.153; load from big, exclusively.
cd /opt/bench/runtime
ROOT=/opt/bench/results STAGE=/opt/bench/stage \
 SUT_IP=195.201.39.153 LOAD=root@2.29.181.252 LOAD_IP=2.29.181.252 \
 flock /root/gate.lock flock -x /root/bench.lock tests/bench/tiers/run-tier.sh medium

# BIG: execute on root@2.29.181.252; load from medium.
cd /root/runtime
SUT_IP=2.29.181.252 LOAD=root@195.201.39.153 LOAD_IP=195.201.39.153 \
 flock /root/gate.lock flock -x /root/bench.lock tests/bench/tiers/run-tier.sh big

# SMALL: execute as root on one OCI node, after explicitly provisioning the harness.
# Substitute that node's IP; its existing rt cluster is not modified by these adapters.
cd /opt/bench/runtime
ROOT=/opt/bench/results STAGE=/opt/bench/stage \
 SUT_IP=<OCI_NODE_IP> LOAD=root@195.201.39.153 LOAD_IP=195.201.39.153 \
 flock /root/gate.lock flock -x /root/bench.lock tests/bench/tiers/run-tier.sh small
```

SSH agent forwarding must allow the SUT to access the load host. All listeners bind
loopback except the benchmark invoke port, firewalled to LOAD_IP for non-dry runs.
Use `TARGETS='rt-deno rt-wasm workerd openworkers'` (default), or
`deploy-rt-deno.sh <tier>` / `deploy-rt-wasm.sh <tier>` / `deploy-workerd.sh <tier>` /
`deploy-openworkers.sh <tier>` under the same environment and locks for one target.
These wrappers launch the target's matrix, not a persistent production deployment.

```sh
# Authorized pipeline check ONLY on big, local traffic, no full matrix:
cd /root/runtime
DRY_RUN=1 flock /root/gate.lock flock -x /root/bench.lock tests/bench/tiers/run-tier.sh big

# Read-only machine inventory, from any host (does not create services):
ssh ubuntu@<OCI_NODE_IP> 'bash -s' < tests/bench/tiers/calibrate.sh

# Aggregate multiple observed runs:
python3 tests/bench/tiers/report.py /root/compare-tiers/medium /root/compare-tiers/big \
 --output temp-review/compare-tiers.md

# Cleanup owned containers, plus this load client only:
LOAD=root@195.201.39.153 tests/bench/tiers/cleanup.sh big
```

Default full matrix: tier levels from the specification, c=10/50/200 (small 10/50),
30 seconds × 2 replicates, uniform and 2%-hot/80%-traffic context-switch mixes.
All 21 data cases are seeded and measured for rt. Standalone engines get explicit
N/A data rows: no equivalent std: storage APIs are provided, and no fake storage
backend is substituted. Their CS is compute-only and is labelled non-equivalent.
Data cases operate on one service each, so skew is not meaningful for those rows.
A dry run uses two services, c=2, 3 seconds, one replicate and only rt-deno/workerd CS.

`READINESS_TIMEOUT` overrides the default 120-second startup deadline for a recorded
retry; it does not change load latency or memory stop rules.

Stop rules: observed OOM-kill increment, runtime exit, disk below 5%/512 MiB, failed
client, or per-run p99 >5 seconds abort the tier immediately; owned processes and
firewall entries are cleaned on normal exceptions. p99 is evaluated after each run,
not during it. SIGKILL/power-loss requires operator-owned PID/firewall recovery.

## Incomplete evidence / restrictions

- `small-cluster` deploys rt-Deno/rt-WASM into the existing cluster through its
  current leader API. Exactly the two data members are configured; existing witnesses
  are retained and membership identities must stay unchanged. It never starts nodes
  or changes membership/settings. Standalone engines are not installed into the cluster.
- OpenWorkers provisioning and full rt-WASM data invocations are not validated by
  the rt-deno/workerd dry run. Their prepared binaries are not proof of execution.
- OpenWorkers disk includes allocated Docker volume bytes and writable layers;
  image footprint is deduplicated and reported separately. Its proxy, runner and
  PostgreSQL CPU/RSS are included; CPU peaks are half-second samples.
- The report includes create-counter deltas and summed fresh/reuse/cold counts.
  Existing-cluster counters and data-directory disk include pre-existing activity;
  the report labels that scope rather than claiming benchmark-only attribution.
- Calibration inventory alone cannot estimate isolate/instance memory. After a warm
  pass, the runner records a measured RSS/disk delta and suggested cap. It does not
  automatically lower the requested levels. A cap is an estimate, not capacity proof.
- Cleanup preserves raw JSON/log evidence and removes generated test data, owned
  containers with anonymous volumes, tagged firewall entries and owned stage assets.
  `REMOVE_STAGE=0` retains staged binaries between serial tiers. Image removal is
  limited to `ownership.json` entries installed by this harness and unused elsewhere.
  `REMOVE_INSTALL=1 EXPORT_RESULTS=/outside/opt/bench/results.tar.gz` also removes
  `/opt/bench` only when its harness ownership marker exists, after exporting results.
  Cluster cleanup deletes only journaled `tiers-<random>-*` service IDs and confirms
  404s; interrupted cleanup resumes from append-only deletion receipts.

For an authorized OCI standalone run, `run-small.sh` stops only that node's existing
`rt.service`, uses its already-provisioned port 8080, and restarts the service on exit.
It records the stop and the available-RAM-derived standalone cgroup cap. The dedicated
Docker daemon can use staged static Docker binaries with `--iptables=false --bridge=none`;
both containers use host networking, so no Docker bridge or platform package is needed.

## Existing two-node cluster

Run the coordinator where control/metrics URLs are reachable (SSH-forward loopback
ports if needed). `CLUSTER_CONFIG` is a JSON array with exactly two entries:

```json
[
  {"ssh":"root@<NODE_1>","pid":1234,"data_dir":"/var/lib/rt","control_url":"http://127.0.0.1:18081","metrics_url":"http://127.0.0.1:19090/metrics","invoke_url":"http://<NODE_1>:8080"},
  {"ssh":"root@<NODE_2>","pid":5678,"data_dir":"/var/lib/rt","control_url":"http://127.0.0.1:28081","metrics_url":"http://127.0.0.1:29090/metrics","invoke_url":"http://<NODE_2>:8080"}
]
```

Use actual PIDs after any authorized binary upgrade. The SSH user needs read access
to the data directory for disk accounting. `CLUSTER_TOKEN_FILE` holds the operator
token for leader discovery; `CLUSTER_TENANT_KEY_FILE` holds a benchmark tenant key
with services:read/services:write/deploy/invoke. Tokens are never copied into output.

```sh
CLUSTER_CONFIG=/root/cluster.json CLUSTER_TOKEN_FILE=/root/operator-token \
 CLUSTER_TENANT_KEY_FILE=/root/tenant-token SUT_IP=<NODE_1> \
 LOAD=root@195.201.39.153 LOAD_IP=195.201.39.153 \
 flock /root/gate.lock flock -x /root/bench.lock tests/bench/tiers/run-tier.sh small-cluster
```

Concurrency lanes are spread across both invoke endpoints; raw output records status
counts per endpoint. Every target/level has an append-only service ownership journal,
and cleanup runs even after a stop rule. `cleanup.sh small-cluster` with the same
cluster environment resumes cleanup if the coordinator was interrupted. No cluster
firewall rules are added. `MEMORY_LIMIT_MB` optionally confines standalone rt/workerd
to a harness-owned cgroup; its OOM events and configured cap are retained.
