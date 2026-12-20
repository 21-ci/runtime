//! Request/response bodies of the control API (docs/api.md). They carry `ToSchema` so the OpenAPI
//! document is generated from the same types the handlers use. IDs are strings on the wire
//! (`svc_…`, `ten_…`, …); nested config blocks are JSON objects.

use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

// ---- pagination ------------------------------------------------------------------------------

/// `?limit=50&cursor=…`
#[derive(Debug, Clone, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct PageQuery {
    /// Page size (default 50, max 200).
    pub limit: Option<u32>,
    /// Opaque cursor from a previous `next_cursor`.
    pub cursor: Option<String>,
}

/// `GET /v1/services?limit&cursor&slug&project&environment` — `slug` filters to 0/1 items
/// (contracts C-9); `project` and `environment` narrow the list (D-B3).
#[derive(Debug, Clone, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ServicesQuery {
    pub limit: Option<u32>,
    pub cursor: Option<String>,
    /// Exact slug match.
    pub slug: Option<String>,
    /// Only services of this project (slug or `prj_…` id).
    pub project: Option<String>,
    /// Only services in this environment.
    pub environment: Option<String>,
    /// Operator only: the services of this tenant (`ten_…`).
    pub tenant: Option<String>,
    /// `scratch`: list branches too. They are left out otherwise, unless `slug` names one.
    pub include: Option<String>,
}

// ---- node ------------------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct NodeStatus {
    pub version: String,
    /// `normal` | `shed` | `drain`.
    pub mode: String,
    pub default_profile: String,
    /// `false` with the prebuilt-V8 MVP builds (SEC-36).
    pub v8_sandbox: bool,
    pub processors: u32,
    /// Processors per kind: `{"deno": 3, "wasm": 1, "build": 1}`.
    #[schema(value_type = Object)]
    pub kinds: serde_json::Value,
    #[schema(value_type = Object)]
    pub memory: serde_json::Value,
    pub inflight: u32,
    /// WebSockets the node holds.
    pub sockets: NodeSockets,
    /// Host facts; `null` on a node that does not sample them.
    pub host: Option<NodeHost>,
}

/// `status.host`. A value the platform cannot give (macOS, no cgroup) is `null`. No host path
/// appears here: the disk carries a label.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct NodeHost {
    pub uptime_s: u64,
    /// `cgroup2` | `cgroup1` | `none`.
    pub container: String,
    pub cores: u32,
    /// 1, 5 and 15 minute load averages.
    pub load: Option<Vec<f64>>,
    /// Percent of all cores, since the last minute's sample.
    pub cpu_pct: Option<f64>,
    pub disk: Option<NodeDisk>,
    pub net: Option<NodeNet>,
    /// Services the node routes.
    pub services: u64,
    /// Bytes of service data on disk, from the last storage scan.
    pub storage_bytes: u64,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct NodeDisk {
    pub path_label: String,
    pub total_bytes: u64,
    pub free_bytes: u64,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct NodeNet {
    pub rx_bytes_per_s: f64,
    pub tx_bytes_per_s: f64,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct NodeSeriesQuery {
    /// `1h` (default) | `6h` | `24h`.
    pub range: Option<String>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct NodeSeriesPoint {
    pub ts: i64,
    pub cpu_pct: Option<f64>,
    pub load1: Option<f64>,
    pub mem_committed: u64,
    pub disk_free: Option<u64>,
    pub rx: Option<f64>,
    pub tx: Option<f64>,
}

/// In memory only: after a restart the points begin at the restart.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct NodeSeries {
    pub range: String,
    /// Seconds per point.
    pub step_s: u32,
    pub points: Vec<NodeSeriesPoint>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct NodeStatsQuery {
    /// Start of the range, ms (default: an hour before `to`).
    pub from: Option<i64>,
    /// End of the range, ms (default: now).
    pub to: Option<i64>,
    /// `all` (default) | `counts`: no percentiles, no histogram merge.
    pub fields: Option<String>,
    pub cursor: Option<String>,
    /// Default 100, max 200.
    pub limit: Option<u32>,
}

/// One service of `GET /v1/node/stats`. Percentiles are milliseconds of the total time, `null`
/// with `fields=counts`.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct NodeStatsItem {
    pub service: String,
    pub tenant: String,
    pub slug: String,
    pub count: u64,
    pub errors: u64,
    pub p50: Option<f64>,
    pub p95: Option<f64>,
    pub p99: Option<f64>,
    pub dlq: u64,
    pub depth: u64,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct NodeStatsPage {
    pub items: Vec<NodeStatsItem>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct NodeEventsQuery {
    /// Only events after this id (exclusive).
    pub after: Option<String>,
    /// Comma-separated kinds (at most 32).
    pub kinds: Option<String>,
    /// Default 100, max 1000.
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct NodeEventView {
    pub id: String,
    pub ts: i64,
    pub tenant: Option<String>,
    pub service: Option<String>,
    pub kind: String,
    #[schema(value_type = Object)]
    pub data: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct NodeEventsPage {
    pub items: Vec<NodeEventView>,
    pub next_cursor: Option<String>,
}

/// `status.sockets`: open sockets, objects holding them, accepted sockets not connected yet, and
/// the node's cap (`ws.max_sockets`).
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct NodeSockets {
    pub open: u32,
    pub objects: u32,
    pub pending: u32,
    pub max: u32,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct NodeConfigApplied {
    /// Keys applied live.
    pub applied: Vec<String>,
    /// Keys that need a restart (CFG-05).
    pub pending_restart: Vec<String>,
}

/// `GET /v1/version`: what any authenticated caller may know about the node.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct VersionInfo {
    /// Node (crate) version.
    pub version: String,
    /// Version of the control API document (`info.version` of `/v1/openapi.json`).
    pub api: String,
}

/// One plan from the node config (`GET /v1/plans`), or a tenant's effective plan (`GET /v1/me`).
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct PlanView {
    pub name: String,
    /// The plan's settings (`max_services`, `rps`, `limits_max`, `custom_host_suffixes`, …); in
    /// `/v1/me` with the tenant's overrides applied.
    #[schema(value_type = Object)]
    pub settings: serde_json::Value,
}

/// `GET /v1/me`: who the credentials are and what they may do.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct MeView {
    /// `operator` | `tenant`.
    pub principal: String,
    /// The tenant acted on: the key's tenant, or the operator's `x-rt-tenant`.
    pub tenant_id: Option<String>,
    /// The key (`key_…`) of a tenant principal.
    pub key_id: Option<String>,
    /// Scopes held (the operator holds all).
    pub scopes: Vec<String>,
    /// Projects the key is limited to (`prj_…` ids; `null` = every project of the tenant).
    pub project_ids: Option<Vec<String>>,
    /// Environments the key is limited to (`null` = every environment).
    pub environments: Option<Vec<String>>,
    /// The tenant's effective plan; `null` for the operator without `x-rt-tenant`.
    pub plan: Option<PlanView>,
    /// Node version.
    pub version: String,
}

// ---- tenants and keys ------------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateTenantBody {
    pub name: String,
    /// Plan name from config.
    pub plan: String,
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub overrides: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct PatchTenantBody {
    pub name: Option<String>,
    pub plan: Option<String>,
    /// Replaces the tenant's plan overrides.
    #[schema(value_type = Option<Object>)]
    pub overrides: Option<serde_json::Value>,
    pub disabled: Option<bool>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct TenantView {
    pub id: String,
    pub name: String,
    pub plan: String,
    #[schema(value_type = Object)]
    pub overrides: serde_json::Value,
    pub created_at: i64,
    pub disabled: bool,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct TenantPage {
    pub items: Vec<TenantView>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct PurgeQuery {
    /// `1|true|yes|on` (case-insensitive) deletes the tenant's data too.
    pub purge: Option<String>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct UsageQuery {
    /// `YYYY-MM-DD`
    pub from: Option<String>,
    pub to: Option<String>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct UsageView {
    pub service_id: String,
    pub day: String,
    pub invocations: u64,
    pub cpu_ms: u64,
    pub egress_bytes: u64,
    pub storage_bytes: i64,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateKeyBody {
    /// Scopes such as `services:read`, `deploy`, `invoke`.
    pub scopes: Vec<String>,
    /// Projects the key may touch (`prj_…` ids of the tenant; `null` = all projects).
    pub project_ids: Option<Vec<String>>,
    /// Environments the key may touch (`null` = all environments).
    pub environments: Option<Vec<String>>,
    /// RFC 3339 timestamp.
    pub expires_at: Option<String>,
    pub name: Option<String>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct KeyView {
    pub id: String,
    pub name: Option<String>,
    pub scopes: Vec<String>,
    /// `null` = every project of the tenant.
    pub project_ids: Option<Vec<String>>,
    /// `null` = every environment.
    pub environments: Option<Vec<String>>,
    pub expires_at: Option<i64>,
    pub created_at: i64,
    pub last_used_at: Option<i64>,
}

/// Returned once at creation; `GET …/keys` never shows the secret again (API-13).
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct KeyCreated {
    #[serde(flatten)]
    pub key: KeyView,
    /// The full `rtk_<id>_<secret>` string.
    pub secret: String,
}

// ---- services --------------------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateServiceBody {
    /// `^[a-z][a-z0-9-]{1,62}$`
    pub slug: String,
    /// `deno` | `wasm`.
    pub runtime: String,
    pub name: Option<String>,
    pub profile: Option<String>,
    #[schema(value_type = Option<Object>)]
    pub limits: Option<serde_json::Value>,
    #[schema(value_type = Option<Object>)]
    pub scaling: Option<serde_json::Value>,
    /// `public` | `key` | `internal`.
    pub access: Option<String>,
    #[schema(value_type = Option<Object>)]
    pub triggers: Option<serde_json::Value>,
    #[schema(value_type = Option<Object>)]
    pub ingress: Option<serde_json::Value>,
    #[schema(value_type = Option<Object>)]
    pub egress: Option<serde_json::Value>,
    /// Project to create the service in: its slug or `prj_…` id (default `default`).
    pub project: Option<String>,
    /// Environment label, `^[a-z][a-z0-9-]{0,31}$` (default `production`); one of the project's
    /// environments.
    pub environment: Option<String>,
    /// `{"allowed_callers": ["<slug>" | "svc_…" | "env:<name>", …]}`: who may call this service
    /// (empty = same-environment services of the tenant).
    #[schema(value_type = Option<Object>)]
    pub call: Option<serde_json::Value>,
    /// WASM knobs: `{"reuse_instances": bool}` (unset = the profile's value).
    #[schema(value_type = Option<Object>)]
    pub wasm: Option<serde_json::Value>,
    /// Deno knobs: `{"reuse_isolates": bool}` (unset = node config, then the profile's value).
    #[schema(value_type = Option<Object>)]
    pub deno: Option<serde_json::Value>,
    /// A durable service: its objects are chosen in code (`durable.get(name)`), each with its own
    /// storage and alarm, events and requests one at a time per object (default false).
    pub durable: Option<bool>,
    /// WebSocket knobs: `{"allowed_origins": [..], "warm": bool}`.
    #[schema(value_type = Option<Object>)]
    pub ws: Option<serde_json::Value>,
    /// Pub/sub subscriptions and stream consumers: `{"subscribe": [{"subject", "group"?}],
    /// "consume": [{"topic", "group", "start", "batch_size", "max_attempts", "on_exhausted"}]}`.
    /// Needs the plan to allow the `pubsub` / `stream` triggers; refused for durable services.
    #[schema(value_type = Option<Object>)]
    pub events: Option<serde_json::Value>,
    /// Async invocation: `{"enabled": bool, "max_attempts": 1..=10, "max_event_age_s": 60..=86400}`.
    #[serde(rename = "async")]
    #[schema(value_type = Option<Object>)]
    pub async_invoke: Option<serde_json::Value>,
}

/// Top-level block merge: each provided block replaces that block.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct PatchServiceBody {
    pub name: Option<String>,
    pub profile: Option<String>,
    #[schema(value_type = Option<Object>)]
    pub limits: Option<serde_json::Value>,
    #[schema(value_type = Option<Object>)]
    pub scaling: Option<serde_json::Value>,
    pub access: Option<String>,
    #[schema(value_type = Option<Object>)]
    pub triggers: Option<serde_json::Value>,
    #[schema(value_type = Option<Object>)]
    pub ingress: Option<serde_json::Value>,
    #[schema(value_type = Option<Object>)]
    pub egress: Option<serde_json::Value>,
    /// Environment label, `^[a-z][a-z0-9-]{0,31}$`; one of the service's project's environments.
    pub environment: Option<String>,
    /// The service's current project (slug or `prj_…` id). A service cannot move between
    /// projects: any other project is `422`.
    pub project: Option<String>,
    /// Replaces the `call` block (`allowed_callers`).
    #[schema(value_type = Option<Object>)]
    pub call: Option<serde_json::Value>,
    /// Replaces the `wasm` block (`reuse_instances`).
    #[schema(value_type = Option<Object>)]
    pub wasm: Option<serde_json::Value>,
    /// Replaces the `deno` block (`reuse_isolates`).
    #[schema(value_type = Option<Object>)]
    pub deno: Option<serde_json::Value>,
    /// Makes the service durable (or not).
    pub durable: Option<bool>,
    /// Replaces the `ws` block (`allowed_origins`, `warm`).
    #[schema(value_type = Option<Object>)]
    pub ws: Option<serde_json::Value>,
    /// Pub/sub subscriptions and stream consumers: `{"subscribe": [{"subject", "group"?}],
    /// "consume": [{"topic", "group", "start", "batch_size", "max_attempts", "on_exhausted"}]}`.
    /// Needs the plan to allow the `pubsub` / `stream` triggers; refused for durable services.
    #[schema(value_type = Option<Object>)]
    pub events: Option<serde_json::Value>,
    /// Async invocation: `{"enabled": bool, "max_attempts": 1..=10, "max_event_age_s": 60..=86400}`.
    #[serde(rename = "async")]
    #[schema(value_type = Option<Object>)]
    pub async_invoke: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ServiceStatus {
    /// `pending` | `building` | `ready` | `failed`.
    pub build_state: String,
    /// `T1` | `T2` | `T3`.
    pub tier: String,
    /// Tasks of the service holding a run slot now.
    pub inflight: u32,
    pub last_error: Option<String>,
    /// Queueing and autoscaler state; `null` while the service has none (never run, or idle
    /// long enough to be forgotten).
    pub admission: Option<AdmissionView>,
}

/// A service's admission and autoscaler state (decision D-A3): the adaptive concurrency limit,
/// what runs and waits, and what the autoscaler has learned.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct AdmissionView {
    /// Kind of the service's latest task: `deno` | `wasm` | `build`.
    pub kind: String,
    /// Current adaptive concurrency limit.
    pub limit: u32,
    /// Bounds of the limit (`scaling.min` .. the ceiling and the plan's tenant cap).
    pub min: u32,
    pub max: u32,
    /// Tasks holding a run slot.
    pub running: u32,
    /// Tasks waiting for a run slot, and the bytes charged to them.
    pub queued: u32,
    pub queued_bytes: u64,
    /// Bound of the service's wait queue (over it `503 overloaded`).
    pub max_queued: u32,
    /// Smoothed wait (ms) of the requests that had to queue; fades to 0 while requests start
    /// without waiting.
    pub queue_wait_ms: f64,
    /// `503 queue_timeout` answers since the state was created.
    pub queue_timeouts: u64,
    /// Decaying peak of running tasks (warm capacity follows it).
    pub demand: f64,
    /// Latency baseline (ms) the autoscaler holds the limit against; `null` before samples.
    pub latency_baseline_ms: Option<f64>,
    /// Warm instances the autoscaler asks each processor of the kind to keep (0 = scale to zero).
    pub warm_per_proc: u32,
    /// Instances running now: concurrently running copies of the service (the same as `running`).
    pub instances: u32,
    /// Instances kept warm and floor of the limit (`scaling.min_instances`, within the plan's
    /// `max_instances`; 0 = scales to zero when idle).
    pub min_instances: u32,
    /// Most instances at once (`scaling.max_instances`, the plan's `max_instances`, the profile
    /// ceiling and the tenant cap): the same as `max`; excess requests queue.
    pub max_instances: u32,
    /// Warm instances the autoscaler wants kept ready in total (`warm_per_proc` times the
    /// processors of the kind; at least `min_instances` once the service has run).
    pub target_instances: u32,
    /// Smoothed arrival rate, requests per second.
    pub rps: f64,
    /// The latest move of the limit and why; `null` if it never moved.
    pub last_change: Option<LimitChangeView>,
    /// Milliseconds since the service last started or finished a task.
    pub idle_ms: u64,
    /// Predicted slot time (ms) of an interactive task (HTTP, calls, pub/sub); `null` before samples.
    pub pred_ms: Option<f64>,
    /// Predicted slot time (ms) of a background task (queue, stream, schedules); `null` before samples.
    pub pred_background_ms: Option<f64>,
}

/// One move of a service's concurrency limit (`admission.last_change`).
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct LimitChangeView {
    /// What moved it: `queue` (requests waited), `trend` (arrival rate rose fast), `latency`,
    /// `memory`, `cpu`, `idle` (unused limit decays), `bounds` (the service or its plan changed).
    pub reason: String,
    pub from: u32,
    pub to: u32,
    /// Milliseconds since the move.
    pub ago_ms: u64,
}

/// A flip committed, but one of its follow-ups did not finish.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct SwitchWarning {
    /// `routes_refresh_delayed`: the new version is committed and reaches traffic once the node
    /// re-reads its routes, which it keeps trying. `env_missing_on_parent`: env or secret names the
    /// source has and the parent lacks. `triggers_differ`: trigger switches that differ; config
    /// does not move with a switch.
    pub code: String,
    /// What the code is about; names only, never a value.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub names: Vec<String>,
}

/// What to switch to. Never a digest: that is read from the source's row.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(untagged, deny_unknown_fields)]
pub enum SwitchFrom {
    /// The branch `<name>`, the service `<parent-slug>-br-<name>`; its live version.
    Branch { branch: String },
    /// Another service of the project; its live version unless one is named.
    Service { service: String, version: Option<u32> },
    /// One of this service's own versions.
    Version { version: u32 },
}

/// `POST /v1/services/{s}/switch`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SwitchBody {
    pub from: SwitchFrom,
    /// Close the service's WebSockets with 1012 once the version is live (default false).
    #[serde(default)]
    pub close_sockets: bool,
    /// How long to wait for the previous version's tasks, e.g. `10m`; capped by the node.
    #[serde(default, with = "rt_config::serde_duration::opt")]
    #[schema(value_type = Option<String>)]
    pub drain_timeout: Option<std::time::Duration>,
    /// Check and report; write nothing (`200`, no `id`).
    #[serde(default)]
    pub dry_run: bool,
}

/// The version a switch came from.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SwitchSourceView {
    pub service: String,
    pub version: u32,
    /// `sha256:…` of the code; absent once the adopted version was collected.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
}

/// One tracked flip of a live version.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SwitchView {
    /// Absent on a dry run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub service: String,
    /// `promote` | `switch` | `rollback`.
    pub kind: String,
    /// `preparing` | `migrating` | `draining` | `completed` | `drain_timed_out` | `failed`.
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from_version: Option<u32>,
    /// Absent on a dry run whose source was not adopted yet.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to_version: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<SwitchSourceView>,
    /// Tasks of the previous version still running (0 when not draining or not known).
    pub inflight_old: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub drain_deadline: Option<i64>,
    /// The node restarted while this switch was unfinished.
    pub interrupted: bool,
    /// A stable code.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<SwitchWarning>,
    /// This answer changed nothing.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dry_run: bool,
    /// On a dry run: the migrations this switch would run, in order.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pending_migrations: Option<Vec<String>>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SwitchPage {
    pub items: Vec<SwitchView>,
    pub next_cursor: Option<String>,
}

/// `GET /v1/services/{s}`.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ServiceView {
    /// `PUT …/live` with `dry_run`: nothing changed, this is the service as it is.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub dry_run: bool,
    /// `PUT …/live` with `dry_run`: the migrations that ran on a copy of the data, in order.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pending_migrations: Option<Vec<String>>,
    /// `PUT …/live`: the migrations that ran before the flip.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub migrations_applied: Vec<MigrationView>,
    /// The switch this flip wrote (`PUT /v1/services/{s}/live` only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub switch_id: Option<String>,
    /// What the flip could not finish; empty and absent normally.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<SwitchWarning>,
    /// Create and `PATCH`: the ingress rules were stored, but may not do what they look like.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ingress_warnings: Vec<String>,
    pub id: String,
    pub tenant_id: String,
    pub slug: String,
    pub runtime: String,
    pub name: Option<String>,
    pub profile: Option<String>,
    pub live_version: Option<u32>,
    /// Also sent as the `ETag` header.
    pub etag: String,
    #[schema(value_type = Object)]
    pub limits: serde_json::Value,
    #[schema(value_type = Object)]
    pub scaling: serde_json::Value,
    pub access: String,
    #[schema(value_type = Object)]
    pub triggers: serde_json::Value,
    #[schema(value_type = Object)]
    pub ingress: serde_json::Value,
    #[schema(value_type = Object)]
    pub egress: serde_json::Value,
    /// Id of the project the service belongs to (`prj_…`).
    pub project_id: String,
    /// Slug of that project (default `default`).
    pub project: String,
    /// Environment label (default `production`), one of the project's environments.
    pub environment: String,
    /// `{"allowed_callers": […]}`.
    #[schema(value_type = Object)]
    pub call: serde_json::Value,
    /// Set while public ingress answers `503 service_blocked`; omitted otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub public_block: Option<crate::public_block::PublicBlockDto>,
    /// `{"reuse_instances": bool}`; omitted while no WASM knob is set.
    #[serde(skip_serializing_if = "serde_json::Value::is_null")]
    #[schema(value_type = Object)]
    pub wasm: serde_json::Value,
    /// `{"reuse_isolates": bool}`; omitted while no Deno knob is set.
    #[serde(skip_serializing_if = "serde_json::Value::is_null")]
    #[schema(value_type = Object)]
    pub deno: serde_json::Value,
    /// A durable service (its objects are chosen in code).
    pub durable: bool,
    /// `{"allowed_origins": […], "warm": bool, "max_sockets": n}`; omitted while no WebSocket knob is set.
    #[serde(skip_serializing_if = "serde_json::Value::is_null")]
    #[schema(value_type = Object)]
    pub ws: serde_json::Value,
    /// The `events` block; omitted while it has no subscription or consumer.
    #[serde(skip_serializing_if = "serde_json::Value::is_null")]
    #[schema(value_type = Object)]
    pub events: serde_json::Value,
    /// The `async` block; omitted while no knob is set.
    #[serde(rename = "async", skip_serializing_if = "serde_json::Value::is_null")]
    #[schema(value_type = Object)]
    pub async_invoke: serde_json::Value,
    /// `{"of": "svc_…", "kind": "branch", "name": …, "expires_at": …, "copied_data": …}` of a branch;
    /// omitted otherwise.
    #[serde(skip_serializing_if = "serde_json::Value::is_null")]
    #[schema(value_type = Object)]
    pub scratch: serde_json::Value,
    pub status: ServiceStatus,
    /// Each value with its source: `{"cpu_ms": {"value": 1000, "source": "profile:balanced"}}`.
    #[schema(value_type = Object)]
    pub effective: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ServicePage {
    pub items: Vec<ServiceView>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct DeleteServiceQuery {
    /// `1|true|yes|on` keeps the service's data.
    pub keep_data: Option<String>,
}

// ---- versions --------------------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct UploadQuery {
    /// Activate (flip `live`) once accepted (`1|true|yes|on`), or `after_build`: once the build is
    /// ready, through `promote()` with its SQL migrations (implies `compile=eager`).
    pub activate: Option<String>,
    /// With `activate`: close the service's WebSockets with 1012 once the version is live
    /// (`1|true|yes|on`; default: sockets stay open and the next event runs the new version).
    pub close_sockets: Option<String>,
    /// `lazy` | `eager`.
    pub compile: Option<String>,
    /// `aup_…` asset upload session to attach to the new version.
    pub assets: Option<String>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct TypesQuery {
    /// A version number (default: the live version).
    pub version: Option<u32>,
}

/// Upload response (contracts C-10): `201 {"version":N,"source_digest":"sha256:…","build_state":"pending"}`;
/// eager compile → `202` with the same shape and `build_state:"building"`. Also the shape of
/// `GET …/versions/{v}` (plus `lock_digest`, `failure`, `created_at`).
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct VersionView {
    /// What activating this version could not finish; empty and absent normally.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<SwitchWarning>,
    pub version: u32,
    /// `null` until the source is here: while `fetching`, and after a fetch that failed.
    pub source_digest: Option<String>,
    pub lock_digest: Option<String>,
    /// `fetching` (`from-url`: the archive is on its way) | `pending` | `building` | `ready` | `failed`.
    pub build_state: String,
    /// `{code, reason, message, diagnostics}` when `failed`. `code` is stable: a build's reason, or
    /// for `from-url` `fetch_failed`, `egress_denied`, `egress_quota`, `too_large`,
    /// `validation_failed`, `invalid_artifact`.
    #[schema(value_type = Option<Object>)]
    pub failure: Option<serde_json::Value>,
    pub created_at: i64,
    /// What the deploy claims (`{"git":{"sha","ref","repo","author","message"},"label"}`). Not
    /// verified: render it as text and label it as claimed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub meta: Option<serde_json::Value>,
    /// The SQL migrations this version carries, in order; absent without any.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub migrations: Vec<MigrationView>,
}

/// One migration of a version, or one that ran.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct MigrationView {
    /// `NNNN_name`.
    pub name: String,
    /// `sha256:<hex>` of the SQL text.
    pub sha256: String,
}

/// `POST /v1/services/{s}/versions/from-url`. No `Debug`: `url` and `headers` carry credentials.
#[derive(Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct FromUrlBody {
    /// `https` only. Its query and userinfo are used for the fetch and never kept.
    pub url: String,
    /// Sent to the URL's origin only: dropped on a cross-origin redirect, never kept.
    #[serde(default)]
    pub headers: std::collections::BTreeMap<String, String>,
    /// Expected digest of the bytes fetched: 64 hex digits, `sha256:` optional.
    #[serde(default)]
    pub sha256: Option<String>,
    /// Leading path components to drop (`1` for a GitHub tarball). Default 0.
    #[serde(default)]
    pub strip_components: Option<u32>,
    /// After stripping: the directory that is the source root.
    #[serde(default)]
    pub subdir: Option<String>,
    /// Entry module (as `entry` in `rt.json`).
    #[serde(default)]
    pub entry: Option<String>,
    /// `{"git":{"sha","ref","repo","author","message"},"label"}`, 4 KiB at most.
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub meta: Option<serde_json::Value>,
    /// `lazy` | `eager`.
    #[serde(default)]
    pub compile: Option<String>,
    /// `after_build`: make it live once the build is ready, migrations first.
    #[serde(default)]
    pub activate: Option<String>,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct SetLiveBody {
    pub version: u32,
    /// Close the service's WebSockets with 1012 once the version is live (default false: they
    /// stay open and the next event runs this version).
    #[serde(default)]
    pub close_sockets: bool,
    /// Run pending SQL migrations first (default true). `false` needs scope `data:admin`: repair.
    #[serde(default)]
    pub migrate: Option<bool>,
    /// Run the pending migrations on a copy of the data and report; change nothing (`200`).
    #[serde(default)]
    pub dry_run: bool,
}

/// Query of `PUT /v1/services/{s}/live`.
#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct SetLiveQuery {
    /// `1`: answer `202` with the switch as soon as it exists; migrations and the flip go on, poll
    /// `GET /v1/services/{s}/switches/{id}`.
    #[serde(default, rename = "async")]
    pub run_async: Option<String>,
}

/// `202` of `PUT /v1/services/{s}/live`: the switch with `?async=1`; otherwise the service, after a
/// flip whose route refresh is delayed.
#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(untagged)]
#[allow(clippy::large_enum_variant, reason = "only its schema is used")]
pub enum SetLiveAccepted {
    Switch(SwitchView),
    Service(ServiceView),
}

// ---- env, secrets, hosts ---------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize, Serialize, ToSchema)]
pub struct EnvMap(pub std::collections::BTreeMap<String, String>);

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct PutSecretBody {
    pub value: String,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct SecretNameView {
    pub name: String,
    pub updated_at: i64,
    /// `plain` or `vault`.
    pub source: String,
    pub last_synced_at: Option<i64>,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct HostView {
    pub host: String,
    /// `pending_verification` | `active`.
    pub status: String,
    /// TXT value for `_rt-verify.<host>` while pending.
    pub verify_token: Option<String>,
    /// Unix ms when the claim was made.
    pub created_at: i64,
    /// Unix ms when a pending claim expires (`hosts.pending_ttl`); `null` once active.
    pub expires_at: Option<i64>,
    /// `apply` when created by `POST …/apply`; absent for hosts attached by hand.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub managed_by: Option<String>,
    /// Redirect-only host: 308 to this host.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub redirect_to: Option<String>,
    /// Records the tenant must create (verify TXT, route A/AAAA/CNAME).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub dns_records: Vec<DnsRecordView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dns_check: Option<DnsCheckView>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tls: Option<TlsView>,
}

/// Certificate state of a custom host (`[tls]`/`[acme]`).
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct TlsView {
    /// `acme` | `external`.
    pub mode: String,
    /// `none` | `pending` | `issued` | `renewing` | `failed`.
    pub status: String,
    /// Unix ms the certificate expires.
    pub not_after: Option<i64>,
    pub last_error: Option<String>,
}

/// A DNS record the tenant must create for a custom host.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct DnsRecordView {
    pub name: String,
    /// `TXT` | `A` | `AAAA` | `CNAME`.
    #[serde(rename = "type")]
    pub kind: String,
    pub value: String,
    /// `verify` | `route`.
    pub purpose: String,
}

/// Last DNS check of a custom host.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct DnsCheckView {
    /// `ok` | `missing` | `mismatch`.
    pub verify: String,
    /// `ok` | `missing` | `mismatch`.
    pub route: String,
    /// Unix ms.
    pub checked_at: i64,
}

/// Optional body of `PUT /v1/services/{s}/hosts/{host}`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct HostBody {
    /// Makes a redirect-only host (308 to this host, path kept).
    pub redirect_to: Option<String>,
}

// ---- declarative apply (`POST /v1/services/{s}/apply`) ---------------------------------------

/// `POST /v1/services/{s}/apply[?dry_run=1]`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ApplyBody {
    pub manifest: ApplyManifest,
    /// Version to make live after every other step.
    pub activate_version: Option<u32>,
    /// Delete `managed_by = "apply"` schedules/consumers/domains missing from the manifest.
    #[serde(default)]
    pub prune: bool,
}

/// Absent key = leave as is; JSON `null` = reset to default (hence `Option<Option<_>>` where it matters).
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ApplyManifest {
    pub compatibility_date: Option<String>,
    pub compatibility_flags: Option<Vec<String>>,
    #[serde(default, deserialize_with = "double_option")]
    #[schema(value_type = Option<String>)]
    pub profile: Option<Option<String>>,
    /// `public` | `key` | `private`.
    pub access: Option<String>,
    pub vars: Option<std::collections::BTreeMap<String, String>>,
    pub secrets_required: Option<Vec<String>>,
    #[schema(value_type = Option<Object>)]
    pub limits: Option<serde_json::Value>,
    pub egress: Option<ApplyEgress>,
    #[serde(default, deserialize_with = "double_option")]
    #[schema(value_type = Option<Object>)]
    pub ws: Option<Option<serde_json::Value>>,
    pub durable: Option<bool>,
    #[serde(default, deserialize_with = "double_option")]
    #[schema(value_type = Option<Object>)]
    pub triggers: Option<Option<serde_json::Value>>,
    pub schedules: Option<Vec<ApplySchedule>>,
    pub topics: Option<Vec<ApplyTopic>>,
    pub consumers: Option<Vec<ApplyConsumer>>,
    pub domains: Option<Vec<ApplyDomain>>,
}

/// Distinguishes an absent key (`None`) from JSON `null` (`Some(None)`).
fn double_option<'de, T, D>(d: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Option::<T>::deserialize(d).map(Some)
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ApplyEgress {
    #[serde(default)]
    pub allowed_hosts: Vec<String>,
    #[serde(default)]
    pub denied_hosts: Vec<String>,
    #[serde(default)]
    pub tcp_ports: Vec<u16>,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ApplySchedule {
    /// `^[a-z0-9][a-z0-9_-]{0,63}$`, stable diff key.
    pub id: String,
    /// `cron` | `interval`.
    pub kind: String,
    pub cron: Option<String>,
    pub every_seconds: Option<u64>,
    pub timezone: Option<String>,
    #[schema(value_type = Option<Object>)]
    pub payload: Option<serde_json::Value>,
    #[serde(default = "yes")]
    pub enabled: bool,
}

fn yes() -> bool {
    true
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ApplyTopic {
    pub name: String,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ApplyConsumer {
    pub topic: String,
    pub group: String,
    pub max_batch: Option<u32>,
    pub max_retries: Option<u32>,
    #[serde(default)]
    pub dlq: bool,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ApplyDomain {
    pub host: String,
    /// `acme` | `external`; default `acme` when the node has `[acme].enabled`.
    pub tls: Option<String>,
    /// `external` | `hosted`.
    pub dns: Option<String>,
    #[serde(default)]
    pub redirect_from: Vec<String>,
}

/// `200` of apply (and of a dry run).
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ApplyResult {
    pub dry_run: bool,
    pub changes: Vec<ApplyChange>,
    /// Host views of the manifest's domains (and their `redirect_from` hosts).
    pub domains: Vec<HostView>,
    pub activated: Option<u32>,
    pub warnings: Vec<String>,
}

/// One change of an apply. Secret values never appear.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ApplyChange {
    /// `vars` | `limits` | `egress` | `compat` | `access` | `ws` | `triggers` | `durable` | `profile` |
    /// `secrets` | `topic` | `consumer` | `schedule` | `domain` | `version`.
    pub kind: String,
    /// `create` | `update` | `delete`.
    pub op: String,
    pub key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub from: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub to: Option<serde_json::Value>,
}

// ---- static assets ---------------------------------------------------------------------------

/// `POST /v1/services/{s}/asset-uploads`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct AssetUploadBody {
    /// Asset path (starts with `/`, no `..`, ≤ 512 bytes) → content hash and size.
    pub files: std::collections::BTreeMap<String, AssetFileEntry>,
    #[serde(default)]
    pub config: AssetConfigBody,
    /// `_headers` text.
    pub headers_file: Option<String>,
    /// `_redirects` text.
    pub redirects_file: Option<String>,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct AssetFileEntry {
    /// 64 lowercase hex.
    pub sha256: String,
    pub size: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct AssetConfigBody {
    /// `none` | `404-page` | `single-page-application` (default `none`).
    pub not_found_handling: Option<String>,
    /// `auto-trailing-slash` | `force-trailing-slash` | `drop-trailing-slash` | `none`.
    pub html_handling: Option<String>,
    /// `true`, `false` or a list of path globs.
    #[schema(value_type = Option<Object>)]
    pub run_worker_first: Option<serde_json::Value>,
    pub binding: Option<String>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct AssetUploadCreated {
    /// `aup_<ulid>`.
    pub upload_id: String,
    /// Hashes the server does not hold yet.
    pub missing: Vec<String>,
    /// Unix ms.
    pub expires_at: i64,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct AssetItemView {
    pub path: String,
    pub sha256: String,
    pub size: u64,
    pub content_type: String,
}

/// `GET /v1/services/{s}/versions/{v}/assets`.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct AssetPage {
    pub items: Vec<AssetItemView>,
    pub next: Option<String>,
}

// ---- hosted DNS (`/v1/dns/zones`) ------------------------------------------------------------

#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateZoneBody {
    pub zone: String,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ZoneView {
    pub zone: String,
    /// `pending` | `active`.
    pub status: String,
    /// Name servers to delegate to.
    pub nameservers: Vec<String>,
    pub created_at: i64,
    pub verified_at: Option<i64>,
    pub expires_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ZoneList {
    pub items: Vec<ZoneView>,
}

/// One record in a request (`POST …/records`, items of `PUT …/records`).
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct RecordBody {
    /// Relative (`www`, `@`) or absolute within the zone.
    pub name: String,
    /// `A` | `AAAA` | `CNAME` | `TXT` | `MX` | `CAA` | `SRV` | `NS`.
    #[serde(rename = "type")]
    pub kind: String,
    /// Seconds; default `dns.default_ttl`.
    pub ttl: Option<u32>,
    /// String for A/AAAA/CNAME/TXT/NS; object for MX (`priority`, `host`), CAA, SRV.
    #[schema(value_type = Object)]
    pub value: serde_json::Value,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct PutRecordsBody {
    pub records: Vec<RecordBody>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct RecordView {
    pub id: String,
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub ttl: u32,
    #[schema(value_type = Object)]
    pub value: serde_json::Value,
    /// `null` for tenant records; `apply` / `host` for generated ones.
    pub managed_by: Option<String>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct RecordList {
    pub items: Vec<RecordView>,
}

// ---- schedules, queue ------------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct ScheduleBody {
    /// `interval` | `cron`.
    pub kind: String,
    pub every_seconds: Option<u64>,
    /// Cron expression (contracts C-1).
    pub cron: Option<String>,
    /// IANA timezone, default `UTC`.
    pub timezone: Option<String>,
    /// JSON handed to the handler; on `PATCH` an absent payload keeps the current one.
    #[schema(value_type = Option<Object>)]
    pub payload: Option<serde_json::Value>,
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ScheduleView {
    pub id: String,
    pub kind: String,
    pub every_seconds: Option<u64>,
    pub cron: Option<String>,
    pub timezone: Option<String>,
    #[schema(value_type = Object)]
    pub payload: serde_json::Value,
    pub enabled: bool,
    pub next_due: Option<i64>,
}

/// A pending one-off schedule (`std:schedule`). Its payload and enabled flag are not listed.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct OnceScheduleView {
    pub id: String,
    /// Always `once`.
    pub kind: String,
    /// Unix ms when the schedule is due.
    pub run_at: i64,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct OncePage {
    pub items: Vec<OnceScheduleView>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct EnqueueBody {
    #[schema(value_type = Object)]
    pub body: serde_json::Value,
    pub delay_seconds: Option<u64>,
    pub dedup_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Enqueued {
    pub id: String,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct QueueStatsView {
    pub depth: u64,
    pub in_flight: u64,
    pub oldest_age_ms: u64,
    pub dlq: u64,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct Redriven {
    pub redriven: u64,
}

// ---- logs, stats, events ---------------------------------------------------------------------

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct LogsQuery {
    pub since: Option<String>,
    pub until: Option<String>,
    pub level: Option<String>,
    pub task_id: Option<String>,
    pub kind: Option<String>,
    /// `1|true|yes|on` switches to Server-Sent Events.
    pub follow: Option<String>,
    pub limit: Option<u32>,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct LogView {
    pub seq: u64,
    pub ts: i64,
    pub level: String,
    pub service_id: String,
    pub version: u32,
    pub task_id: Option<String>,
    pub trigger: String,
    pub kind: String,
    pub msg: String,
    pub truncated: bool,
    /// Structured fields of a `std:log` record; absent on plain records.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub fields: Option<serde_json::Map<String, serde_json::Value>>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct LogsPage {
    pub items: Vec<LogView>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct StatsQuery {
    /// `5m` | `1h` | `24h`.
    pub window: Option<String>,
    /// `1m` | `5m` | `1h`: add a `series` of the window. It must leave at most 300 points.
    pub step: Option<String>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct EventView {
    pub id: String,
    pub ts: i64,
    pub kind: String,
    #[schema(value_type = Object)]
    pub data: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct EventsPage {
    pub items: Vec<EventView>,
    pub next_cursor: Option<String>,
}

// ---- projects (D-B3) -------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ProjectEgressBody {
    /// Project TCP ceiling; empty denies all TCP. Ports must be 1..=65535.
    pub tcp_ports: Vec<u16>,
}

impl From<ProjectEgressBody> for rt_types::project::ProjectEgress {
    fn from(value: ProjectEgressBody) -> Self {
        Self {
            tcp_ports: value.tcp_ports,
        }
    }
}

fn project_egress_patch<'de, D>(deserializer: D) -> Result<Option<Option<ProjectEgressBody>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<ProjectEgressBody>::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateProjectBody {
    /// `^[a-z][a-z0-9-]{1,62}$`; unique per tenant, cannot be changed.
    pub slug: String,
    /// Display name (default: the slug).
    pub name: Option<String>,
    /// Environments services of the project may be in (default `["production"]`): 1 to 20 labels
    /// matching `^[a-z][a-z0-9-]{0,31}$`.
    pub environments: Option<Vec<String>>,
    /// Null or absent inherits the tenant ceiling.
    pub egress: Option<ProjectEgressBody>,
}

/// Each provided field replaces that field.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct PatchProjectBody {
    pub name: Option<String>,
    /// The complete new list. Dropping an environment a service is in is `409 environment_in_use`.
    pub environments: Option<Vec<String>>,
    /// Absent leaves unchanged; null inherits; an object replaces the project ceiling.
    #[serde(default, deserialize_with = "project_egress_patch")]
    #[schema(value_type = Option<ProjectEgressBody>)]
    pub egress: Option<Option<ProjectEgressBody>>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ProjectView {
    pub id: String,
    pub tenant_id: String,
    pub slug: String,
    pub name: String,
    pub environments: Vec<String>,
    pub egress: Option<ProjectEgressBody>,
    /// Node ∩ effective tenant plan ∩ project. Services must additionally opt in.
    pub effective_tcp_ports: Vec<u16>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ProjectPage {
    pub items: Vec<ProjectView>,
    pub next_cursor: Option<String>,
}

/// `POST /v1/projects/{p}/environments`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateEnvironmentBody {
    /// `^[a-z][a-z0-9-]{0,31}$`.
    pub name: String,
}

/// `GET /v1/projects/{p}/environments`.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct EnvironmentsView {
    /// Slug of the project.
    pub project: String,
    pub environments: Vec<String>,
}

// ---- self-service tokens (D-B4) --------------------------------------------------------------

/// `POST /v1/keys`: the scopes and project and environment restrictions must be within the
/// creating key's own; an omitted `project_ids` / `environments` / `expires_at` is the creating
/// key's own restriction / expiry.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateTokenBody {
    /// Scopes such as `services:read`, `deploy`; each one the creating key holds.
    pub scopes: Vec<String>,
    /// Limit the key to these projects (`prj_…` ids; a subset of the creating key's restriction).
    pub project_ids: Option<Vec<String>>,
    /// Limit the key to these environments (a subset of the creating key's restriction).
    pub environments: Option<Vec<String>>,
    /// RFC 3339 timestamp in the future, not later than the creating key's own expiry.
    pub expires_at: Option<String>,
    pub name: Option<String>,
}

// ---- limits ----------------------------------------------------------------------------------

/// One quota: the plan's limit and what is used.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct QuotaView {
    /// The plan's limit; `null` = unlimited.
    pub limit: Option<u64>,
    pub used: u64,
    /// `limit - used` (0 when over); `null` = unlimited.
    pub remaining: Option<u64>,
    /// `day` (counted since UTC midnight), `total` (current holdings), `per_service`.
    pub period: String,
}

/// The quotas of `GET /v1/usage`.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct UsageQuotas {
    pub invocations: QuotaView,
    pub cpu_ms: QuotaView,
    pub egress_bytes: QuotaView,
    pub storage_bytes: QuotaView,
    pub services: QuotaView,
    pub projects: QuotaView,
    pub branches: QuotaView,
    pub previews: QuotaView,
    pub custom_hosts: QuotaView,
    /// `used` is the service with the most schedules.
    pub schedules: QuotaView,
    /// `used` is the service with the most secrets.
    pub secrets: QuotaView,
}

/// `GET /v1/usage`: the tenant's whole effective plan and its current use, for the console.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct TenantUsageView {
    /// Plan name.
    pub plan: String,
    /// UTC day the daily counters belong to (`YYYY-MM-DD`).
    pub day: String,
    /// Unix ms when the daily counters reset.
    pub resets_at: i64,
    pub quotas: UsageQuotas,
    /// Every key of the effective `[plans.<name>]`, tenant overrides applied.
    #[schema(value_type = Object)]
    pub limits: serde_json::Value,
}

/// `GET /v1/limits`: the tenant's plan limits and what is left of them today.
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct LimitsView {
    /// Plan name.
    pub plan: String,
    /// UTC day the daily counters belong to (`YYYY-MM-DD`).
    pub day: String,
    /// Unix ms when the daily counters reset.
    pub resets_at: i64,
    pub invocations: QuotaView,
    pub egress_bytes: QuotaView,
    pub storage_bytes: QuotaView,
    pub services: QuotaView,
    /// `plan.max_schedules` applies per service: `used` is the most schedules any one service has.
    pub schedules: QuotaView,
}
