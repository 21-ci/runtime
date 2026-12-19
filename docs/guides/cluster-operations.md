# Cluster scheduling and ingress operations

Use this guide to distinguish execution readiness, placement and public ingress. A successful control request is not proof that every proxy is serving the new configuration. Keep an external HTTP and TLS probe alongside node readiness checks.

## Scheduling and pressure

![Scheduling flow: admission, pressure decision, ready execution, and fenced migration.](../assets/images/cluster-flow.svg)

The diagram is illustrative, not live status. Its labels and arrows remain visible with animation disabled; reduced-motion preferences stop its animation.

1. Admission applies the service's limits before work is queued or executed.
2. Scheduling considers ready capacity, queued work and resource pressure. A target is desired capacity, not a count of usable isolates.
3. Inspect `ready`, `target`, `queued`, `running` and the decision `reason` together. More queued work does not by itself mean that another node is safe to receive it.
4. Automatic balancing is opt-in: set `RT_AUTO_BALANCE=1` only after checking destination capacity, migration eligibility and rollback procedures. Leaving it unset does not opt in. Balancing is not a latency or availability guarantee.

### Read performance safely

- Operator: `GET /v1/cluster/performance`.
- Tenant: `GET /v1/services/{id}/performance`, scoped to the caller's own service, with cluster pressure redacted. Do not use this endpoint to infer other tenants' load.

Both return the following shape (values below are illustrative):

```json
{
  "pressure": "<pressure>",
  "services": [
    {"service_id": "<service-id>", "ready": 1, "target": 2, "queued": 3, "running": 1, "reason": "<reason>"}
  ],
  "history": [{"at_ms": 1700000000000, "reason": "<reason>"}]
}
```

`service_id` is a string; `at_ms` is a timestamp in milliseconds. Treat pressure and reason strings as reported diagnostic values, not a stable list of remediation commands. History is not a backup or an exhaustive audit trail.

## Verified SSH cluster installation

Obtain the runtime's `packaging/install.sh` from the intended verified release, not the Runtime Web host installer. Cluster mode uses SSH to install runtime nodes and configure a separate HAProxy host. The command contract is:

```sh
sh install.sh --cluster \
  --node 10.20.0.10 --node 10.20.0.11 \
  --haproxy 10.20.0.20 \
  --ssh-key /secure/cluster_ed25519 \
  --non-interactive
```

Repeat `--node IP` for each runtime node; `--haproxy IP` identifies a separate proxy host. Replace these example addresses with your own bare **RFC1918 IPv4** addresses; public IPs, hostnames and IPv6 are not accepted by this installer. `--ssh-key path` selects a local private key: do not paste its contents into configuration, command output or support requests. `--non-interactive` must not be used to bypass verification.

Before installation, verify SSH host-key fingerprints through an independent channel and provision trusted host entries. Do not disable host-key checking. Confirm SSH access and the required host privileges without printing credentials. Use the installer's verified release path; do not fall back to unsigned downloads or a different version after a verification failure. Review the actual installer result for every host before directing production traffic to it. A reachable SSH server or an exit status alone does not establish application readiness.

### Host prerequisites and activation limits

Hosts require Linux with systemd, OpenSSL, curl and tar, plus preauthorized **root SSH** with verified `known_hosts`. The HAProxy host additionally requires a compiler, make, pkg-config and OpenSSL/zlib development headers. The invoking machine must have the existing SSH identity and the installer-required local tools; do not assume it provisions SSH access.

The installer creates dedicated cluster configuration and services, verifies signed runtime releases and installs pinned HAProxy Community and Data Plane API artifacts. Runtime node IDs are read from joined nodes, not invented from addresses. The first node is the **only ingress writer**; other nodes have `targets:[]`. There is no automatic ingress-controller failover. Promotion requires fencing the previous writer and transferring its adjacent ownership state before another writer starts.

HAProxy backends begin empty and are populated through ingress reconciliation. The completion message reports public HTTP active, not production readiness: inspect applied generations and probe traffic. HTTPS requires separate operator certificate enrollment; HTTP redirects remain disabled until that is arranged. Private DPA management uses native mTLS on port 5556, not public application access. Issued mTLS leaf certificates last 365 days; rerun the exact topology at least every 11 months to renew. This is not automatic certificate rotation, and existing-topology reruns are not arbitrary topology expansion.

## Ingress data and trust boundaries

![Ingress data flow: authenticated operator selects an allowlisted node; durable generation is applied to configured proxy targets, with HTTP and TLS traffic routed separately.](../assets/images/cluster-data.svg)

Only operators may read or change cluster ingress. Store `RT_INGRESS_CONFIG` as an **absolute path to a private JSON file** on the runtime host. The file contains the node allowlist and preconfigured proxy management targets:

```json
{
  "instances": [
    {"node_id": "node-a", "address": "192.0.2.10", "enabled": true},
    {"node_id": "node-b", "address": "192.0.2.11", "enabled": false}
  ],
  "targets": [
    {"name": "edge-a", "url": "https://proxy-admin.example.com", "ca": "/secure/ca.pem", "cert": "/secure/client.pem", "key": "/secure/client.key"}
  ]
}
```

Node IDs are strings, not IP addresses or array indices. `address` is a bare IP, without scheme, path or port. Management target URLs and TLS material are operator configuration, never arbitrary client URL input. Keep this file and its **adjacent durable state** private, writable only by the intended runtime identity, and include them in your protected recovery procedure. Do not remove state to clear an error: it carries generation information used to reject stale writes. Keep management endpoints off the public application network.

HAProxy uses backend `rt_nodes` for **TLS passthrough on port 443** and `rt_http` for **port 80**. TLS still terminates downstream; enabling a backend is not certificate provisioning. Changing ingress membership does not move service data, migrate placement or elect a control leader.

### Read status before and after a change

`GET /v1/cluster/ingress` returns:

```json
{
  "generation": 7,
  "targets": [
    {"name": "edge-a", "applied_generation": 7, "phase": "<phase>", "error": null}
  ],
  "instances": [
    {"node_id": "node-a", "address": "192.0.2.10", "enabled": true}
  ],
  "history": [{"at_ms": 1700000000000, "reason": "<reason>"}]
}
```

`generation` and `applied_generation` are numbers. `error` is a string or null; `phase` and `reason` are strings. Compare each target's applied generation with the desired generation and inspect its phase and error. Partial application must not be described as global success. Probe real HTTP and TLS traffic as well; this status does not prove reachability from clients.

To change membership, select `node_id` from the operator preconfigured allowlist and submit the generation from your latest read:

```text
PUT /v1/cluster/ingress
{"node_id":"node-a","enabled":false,"generation":7}
```

The response is the same status shape: `200` accepted status, `409` stale generation, `400` invalid request, `403` denied, `503` ingress control disabled. On `409`, read again, review intervening changes and decide whether the change is still appropriate; do not blindly retry with a substituted generation. On failure, retain diagnostics without exposing target credentials. Do not accept a URL from a browser as an ingress destination.

## Migration fencing and rollback

A migration transfers ownership, not just traffic. Follow the [migration state hooks guide](migration.md) for hook limits, readiness and data-domain caveats.

- Preflight destination capacity and migration eligibility before draining or fencing the source. Ordinary requests do not trigger migration; migration is a separate control operation. Drain source admission and establish fencing before destination ownership can admit writes. Do not manually reopen both nodes to work around a stalled transition.
- Verify destination preparation, state import and the committed placement before considering the move complete. Queued requests and streaming response bodies need separate observation.
- A warm isolate or `cached_ready` is not proof of zero-loss recovery. In particular, inspect the reported unverified queue and blob domains.
- If a move fails, inspect the authoritative placement and fence state before taking action. An old process being alive is not proof that it still owns the service.

For rollback, first stop additional automatic moves by removing the `RT_AUTO_BALANCE=1` opt-in using your normal environment-change procedure. Determine the current authoritative owner; use supported migration controls rather than editing placement or fence records. If only ingress membership needs reverting, read the current generation and issue a new membership change for an allowlisted node, then inspect every target and probe traffic. Do not replay an old generation or restore an old state file over a live cluster.

A binary rollback does not reverse data or schema migrations. Preserve backups and keys before an upgrade, check compatibility with the previous version, and rehearse restoration on an isolated destination. Never treat routing traffic back as restoration of service data.

## Operator acceptance checks

Before enabling balancing or changing public ingress, verify in an isolated environment:

- An operator can read status; a non-operator cannot read or mutate cluster ingress. A tenant performance request cannot reveal another tenant or cluster pressure.
- A stale generation returns `409`; an unknown node or client-supplied URL is rejected. A disabled controller returns `503` without applying a change.
- A target failure remains visible, including after a runtime restart; desired and applied generations are not confused.
- Migration failure does not allow simultaneous writable owners; recovery follows authoritative placement and fencing.
- HTTP and TLS probes pass after the intended change and its rollback. Documentation diagrams remain readable at narrow widths and with reduced motion.
