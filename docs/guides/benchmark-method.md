# Benchmark method

## Run and retain

Run `tests/bench/run.sh --reps 10` on an isolated Linux SUT with its configured SSH load host. For a loopback smoke run use `LOAD=local LOAD_IP=127.0.0.1 SUT_IP=127.0.0.1 SCENARIOS=cs-switch CONCS=1 SECS=10 tests/bench/run.sh --reps 3`. Local load runs directly, without SSH credentials. Set `RT_BIN` to the exact binary under test. The standalone client also accepts `--reps`, `--seed`, `--mode alternate|blocks|mix|same`, `--block-size`, `--mix-p`, and `--controls`. A switch cell runs paired D-only and W-only control windows before each mixed window. Every window has the specified duration, plus drain. A three-repetition switch cell therefore takes nine windows, not three.

Each invocation writes metadata JSON with source revision (when available), dirty-patch hash, Cargo.lock hash, configuration arguments, UTC time, CPU model/count/affinity, RAM/swap, OS/kernel and available tool versions. The harness additionally retains its TOML configuration, SUT/load manifests, node log, exit status, stderr, CPU samples, and before/after Prometheus scrapes. Run-owned node/load directories are unique and retained for forensics. Never publish credentials from these directories.

The client creates an exclusive `<output-stem>.raw/` directory. Per repetition it retains `requests-N.jsonl`, `latency-N.hlog`, and `run-N.json`; controls have separate raw files. JSONL contains exact monotonic nanosecond send/body-complete/latency/client-gap values, status/error, task ID, lane, predecessor, pair, runtime and service path. Every attempt, including failed and non-2xx requests, remains in these files. HDR interval logs contain one sample per request, in nanoseconds, three significant digits, using the standard compressed V2 format; exact unquantized values remain in JSONL. Concurrent completion order need not equal send order: reconstruct lanes using request IDs.

Do not substitute missing instrumentation with zero. Per-request instance provenance currently remains `unknown`; aggregate exact acquired fresh/reuse counts come from deltas of `rt_dispatch_to_start_seconds_count{runtime,source}`. These counts cover successful instance acquisition, not successful HTTP responses. Fresh includes newly created, blank pooled and prewarmed-unused instances. Failed acquisitions are absent from that denominator. Aggregate scrapes include control windows and background activity, so they cannot attribute provenance to a request, direction, or individual measured window. Do not infer reuse from `init < 0.5 ms`, or disk I/O from positive `wait_runtime`.

## Workload and switching

`cs` is Deno service/artifact churn with KV and computation, not a pure switching microbenchmark. `cs-switch` uses matched Deno and WASI HTTP no-op fixtures returning exactly `ok\n`, with body validation and no guest clock/random/storage/network dependencies. Deno JIT and Wasmtime compilation remain different implementations, not controlled scheduler-only treatments.

Strict alternation alternates Deno/WASM **per sequential client lane**, after fully consuming the previous body. Blocks change runtime every k requests; random mixing chooses WASM with seeded probability p. At concurrency greater than one there is no global alternating order. A logical transition is not an OS context switch or a processor re-kind. Failed legs are retained, not retried. Logical switches offered/completed and per-direction latency counts are separate.

`switch_delta_ms` with controls is the median of successful switch-request latencies minus the matching runtime's same-runtime control p50 from that repetition. This is an end-to-end association, including HTTP, queues, artifacts, instance preparation and guest work—not an isolated scheduler cost. Without controls, blocks/mix compare switched versus non-switched requests in the same repetition; strict alternation has no same-runtime sample and returns null. Control order is currently fixed D then W then mixed: thermal/cache/order bias remains. Repetitions reuse a running SUT; they are repeated windows, **not independent process-reset replications**.

`rt_dispatch_runtime_switch_total{from,to}` counts changes between consecutive executor entries on the same Machine OS thread. It does not count global HTTP adjacency, resumed polls, or kernel context switches. Runtime-kind processors may prevent changes even under strict HTTP alternation. `rt_dispatch_to_start_seconds{runtime,source="fresh|reuse"}` measures executor entry to acquired instance ready (before guest execution), including host/environment preparation and acquisition waits but excluding scheduler admission/queue/artifact lookup. Deno warm-up calls are excluded from the histogram. This metric is not dispatch-to-first-guest-instruction latency.

## Statistics and regeneration

Run summaries expose completed-attempt RPS (all statuses), successful validated goodput, request/error denominators, p50/p90/p99/p99.9 and paired switch deltas. Requests started before the deadline drain afterward; wall time and throughput include that drain. This is a closed-loop load model: it does not reveal coordinated omission or open-loop scheduling lag. The quantile estimator sorts observations and selects index `min(n-1, floor(p*n))`; extreme tails need adequate tail counts.

The result JSON reports the median across repetition-level outcomes, 95% percentile-bootstrap confidence intervals (10,000 resamples, fixed seed 1729), repetition count and full range. Paired control subtraction happens within a repetition before resampling repetition-level deltas. Requests are never treated as independent experimental replicates. One repetition gives a degenerate interval and is only a smoke check; few dependent windows do not justify a population-level confidence claim. Median repetition percentiles are not pooled percentiles.

Regenerate summary statistics with:

```sh
python3 tests/bench/analysis.py results.raw/run-*.json > regenerated.json
```

Retain all failures and interrupted experiments; a load-command exit code is preserved separately. Do not discard overload failures or choose reruns after inspecting which candidate won. For confirmatory experiments preregister duration, warm-up/reset state, seed, primary outcome, SLO/error/memory budgets and stopping rule; use independently process-reset runs and seeded balanced order. The short defaults are exploratory, not that confirmatory protocol.

## Capacity and threats to validity

Sweep `CS_SWITCH_N` (service pairs), `CONCS`, block size/mix probability, reuse policy, memory budgets and duration as independent factors. Keep the next failing load bound and all safety stops. The highest tested rate meeting a declared SLO/error budget is a tested bound, never an extrapolated unlimited maximum. The existing `cs` N-max calibration is a cache-footprint predictor, not an observed sustainable limit. No automatic capacity search or universal maximum is claimed by `cs-switch`.

Important residual confounders: client event-loop saturation, per-request JSON/HDR observer overhead, network RTT, shared-host interference, DVFS/thermal drift, JIT/cache/page-cache history, GC, prewarming, admission, streamed cleanup and fixed control order. Whole-host client CPU below 90% does not rule out one saturated core. Run trace-on/off and separate-host controls before attributing a delta to the runtime. Memory samples are process RSS, not a common cgroup-wide total across vendors. Current harness disables the V8 sandbox; these results do not represent production security-mode performance. Synthetic no-op HTTP/1.1 without TLS on one host cannot establish production or cross-vendor superiority.

## Scheduler: code evidence, not measured advantages

Source: `crates/rt-sched/src/place.rs`, `pick.rs`, `real.rs`, `rekind.rs`, and both executor `executor.rs` files.

- Placement uses power-of-two choices among same-kind processors with global-queue fallback; same-kind call children can use `runnext`, and service admission can favor affinity.
- Picking periodically checks global fairness, then bound-ready tasks, `runnext`, local queue, global batches, and same-kind half-queue stealing, subject to bound-task/spinner limits.
- Artifact and memory readiness precede real execution. Executor futures stay on their starting Machine's Tokio LocalSet. Deno keeps evaluated isolates locally; WASM idle pools are processor-affine.
- Elastic re-kinding compares `(runnable + running + waiting_memory) / processors`. Hungry guest kinds can borrow an idle, unbound, cooled-down processor from a non-hungry donor above its minimum; target maxima apply, build processors never move, and the lowest eligible processor ID wins. Queue-wait EWMA is informational in this policy, not its decision variable.

Inferred strengths: locality and batching can reduce contention; work stealing can balance uneven same-kind demand; periodic global selection mitigates starvation; idle-only donation and cooldown protect live state and discourage oscillation. These are design intentions, not measured wins or proven tenant latency guarantees.

Limitations: queue length ignores expected cost/cache locality; random placement can miss another Machine's reusable instance; bound work cannot migrate; same-kind stealing cannot consume the other runtime's capacity. Memory-wait pressure may not improve by adding processors. Min/max constraints, bound donors, cooldown and sampling can delay or entirely prevent adaptation. Low-ID selection can concentrate churn. Alternating HTTP requests need not cause any processor re-kind, and retained executor/cache state means re-kind is not necessarily a full engine teardown.
