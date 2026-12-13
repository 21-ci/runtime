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

Stop rules: observed OOM-kill increment, runtime exit, disk below 5%/512 MiB, failed
client, or per-run p99 >5 seconds abort the tier immediately; owned processes and
firewall entries are cleaned on normal exceptions. p99 is evaluated after each run,
not during it. SIGKILL/power-loss requires operator-owned PID/firewall recovery.

## Incomplete evidence / restrictions

- `small-cluster` fails closed: this preparation does not yet implement deployment
  against the existing two-node OCI cluster. Do not substitute independent nodes.
- OpenWorkers provisioning and full rt-WASM data invocations are not validated by
  the rt-deno/workerd dry run. Their prepared binaries are not proof of execution.
- OpenWorkers disk currently excludes Docker writable layers/volumes. Its proxy,
  runner and PostgreSQL CPU/RSS are included, but CPU peaks are half-second samples.
- rt raw Prometheus snapshots preserve create counters; aggregated create deltas
  and fresh/reuse tables are not yet emitted (class counts remain in raw JSON).
- Calibration inventory alone cannot estimate isolate/instance memory. After a warm
  pass, the runner records a measured RSS/disk delta and suggested cap. It does not
  automatically lower the requested levels. A cap is an estimate, not capacity proof.
- Cleanup preserves result evidence and installed stage assets. `REMOVE_STAGE=1`
  moves stage into `retired/` (it does not erase it). Final medium `/opt/bench` and
  Docker-image removal must be performed explicitly after exporting evidence.
