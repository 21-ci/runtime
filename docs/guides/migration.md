# Migration state hooks

For operator placement fencing, pressure, ingress status and rollback, see [Cluster scheduling and ingress operations](cluster-operations.md). An ingress membership change is not a service migration; do not reopen both source and destination admission to recover a stalled move.

Deno services can preserve small, in-memory module state when moving between nodes. Export optional named hooks alongside the normal request handler:

```typescript
let counter = 0;

export function onMigrateOut() {
  return { counter };
}

export function onMigrateIn(state: { counter: number }) {
  counter = state.counter;
}

export default () => new Response(String(++counter));
```

Hooks may return promises. `onMigrateOut()` returns a JSON-serialisable value or a `Uint8Array`; `onMigrateIn(state)` receives the corresponding value or byte array, not its wire encoding. JSON null is state; an absent export hook means no application state. Non-serialisable values, thrown errors and rejected promises fail migration rather than silently dropping state.

Export runs in a kept service isolate after source admission drains. Its deadline is **200 ms**, including asynchronous work; synchronous loops are interrupted too. The opaque transferred state, including its one-byte format tag, must be at most **1 MiB**. Import has the same execution deadline. Keep hooks small and avoid external side effects: migration can abort before placement changes.

Destination preparation evaluates the current service version without invoking its request handler. It prewarms at least one isolate per scheduler Machine (or the configured `min_instances` count when larger), subject to the executor's idle-isolate and memory limits. Import restores each prepared isolate once, before destination admission reopens; later requests reuse the evaluated modules. Explicitly prewarmed isolates form a standby warm floor, retained across idle expiry and high memory pressure; critical pressure can evict them. Readiness reports only actual parked isolates, not merely a cached artifact.

Module state is per isolate, not shared between concurrent instances. Export selects one available source isolate; use durable storage for authoritative state that must merge updates across instances. Hooks are not a substitute for migrating service KV, SQL, blobs or queues. WASM migration is data-only and does not invoke JavaScript hooks.

Placement routing separates a service's primary from the cluster control leader. Invocations, service data browsing/querying, queue operations and DLQ operations go to that primary; catalog and deployment changes still go to the control leader. During the migration freeze, new requests wait in a bounded admission queue and time out with a retryable 503. Admission draining covers request execution through response headers, not the lifetime of a streaming response body.

Standby status is node-reported: `cached_ready` means an evaluated Deno isolate is parked and its data database was successfully replicated within five seconds. It is asynchronous readiness, not a zero-loss guarantee. Reports include `unverified_domains: ["queue", "blob"]`: continuous fallback replication does not yet verify queue/delayed state or local blob bodies. Do not interpret the badge as proof that those domains can be recovered on primary failure.

Executor callers register the current `TaskSpec` and prepared artifact with `prepare_migration` before calling `prewarm(service, n)` or restoring a newly arrived service. The Send bridge performs this registration on the existing Machine threads; it never admits a synthetic tenant request.
