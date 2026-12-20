//! Shared state of the HTTP surfaces. `rt-api` must not depend on executors, `rt-build` parsing
//! or `rt-host` (layer rules): everything it needs from them arrives through the traits
//! below or through `rt-types` seams (`UploadValidator`).

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use std::collections::HashMap;

use arc_swap::{ArcSwap, ArcSwapOption};
use dashmap::DashMap;
use rt_config::Config;
use rt_mem::MemoryGovernor;
use rt_obs::{LogStore, Metrics, StatsStore};
use rt_sched::{Clock, Scheduler};
use rt_sec::{
    AuditSink, Authenticator, IpAllowList, KeyHasher, PlanSource, QuotaEnforcer, SecretsBackend, TrustedProxies,
};
use rt_store::queue::InvocationStore;
use rt_store::{ArtifactStore, DelayedStore, MetaStore, QueueStore, ServiceDataStore, StreamStore};
use rt_triggers::{RouteTable, ShardedBucket, SocketHub};
use rt_types::{
    ApiKey, Digest, HttpRequest, KeyId, RouteEntry, RuntimeKind, Schedule, ScheduleId, ServiceId, TaskSpec, TraceCtx,
    UploadValidator, VersionNo,
};
use serde::Serialize;
use utoipa::ToSchema;

/// Something the control API changed that the rest of the node must react to.
#[derive(Clone, Debug)]
pub enum ControlEvent {
    /// A schedule was created or changed.
    ScheduleUpserted(Schedule),
    ScheduleRemoved(ScheduleId),
    /// A service was deleted: drop its schedules, caches, data handles.
    ServiceDeleted(ServiceId),
    /// A message was enqueued: wake the queue engine.
    QueueEnqueued(ServiceId),
    /// A build was requested (eager compile or rebuild).
    BuildRequested {
        service: ServiceId,
        version: VersionNo,
        digest: Digest,
        runtime: RuntimeKind,
        rebuild: bool,
    },
    /// An API key was created (carries the stored record, including its keyed hash).
    KeyUpserted(ApiKey),
    /// An API key was revoked: forget it immediately (SEC-06).
    KeyRevoked(KeyId),
    /// Env or secrets of a service changed.
    SecretsChanged(ServiceId),
    /// The route snapshot and the service table were re-read (a service was created, updated or
    /// deleted, a version went live, a tenant changed): keep what depends on them in step, such as
    /// the `scaling.min_instances` floors (D-B2).
    RoutesRefreshed,
    /// Records were appended to a topic: wake the stream engine.
    StreamAppended(rt_types::TopicId),
    /// An async invocation was accepted: wake the async engine for the service.
    AsyncAccepted(ServiceId),
    /// The service's data-events config was saved: resync its triggers, rearm after an overflow.
    DataEventsChanged(ServiceId),
    /// A consumer cursor of the service was reset: drop the stream engine's cached positions.
    ConsumersReset(ServiceId),
    /// A version is about to go live: bring its prepared artifact into memory ahead of traffic.
    PreloadArtifact {
        digest: Digest,
        runtime: RuntimeKind,
    },
}

/// The data-change pump's report of a service.
#[derive(Clone, Debug, Default)]
pub struct DataEventsStatus {
    pub state: String,
    pub backlog: u64,
    pub lag_ms: u64,
    pub last_error: Option<String>,
    pub warnings: Vec<String>,
}

/// Facts and actions only the server knows (cache, V8 build, readiness, live config apply).
/// Implemented by `rt-server`.
pub trait NodeInfo: Send + Sync {
    /// `GET /v1/node/cache`: tier sizes, hit rates, top entries.
    fn cache(&self) -> serde_json::Value;

    /// `status.v8_sandbox` (prebuilt `rusty_v8` ⇒ `false`, SEC-36).
    fn v8_sandbox(&self) -> bool;

    /// `/healthz`: sysmon heartbeat within the last second (OBS-10).
    fn healthy(&self) -> bool;

    /// `/readyz`: migrations applied, base snapshot loaded, not draining.
    fn ready(&self) -> bool;
    /// A drain was requested (`POST /v1/node/drain`): `/v1/node/ready` turns 503 at once.
    fn draining(&self) -> bool {
        false
    }

    /// Apply `PUT /v1/node/config` live-updatable keys; returns the restart-only keys the caller
    /// asked to change (`pending_restart`, CFG-05).
    fn apply_live_config(&self, update: &NodeConfigUpdate) -> Result<Vec<String>, String>;

    /// Begin draining (`POST /v1/node/drain`).
    fn start_drain(&self);

    /// Reaction to a control change (schedules, queue, builds, key cache).
    fn notify(&self, ev: ControlEvent);

    /// Build the `TaskSpec` of an HTTP invocation (config resolution: limits, knobs, plan).
    /// `None` when the service cannot be run (e.g. unknown plan).
    fn http_task(&self, entry: &RouteEntry, req: HttpRequest, trace: Option<TraceCtx>) -> Option<TaskSpec>;

    /// A run of one of the service's schedules has not finished.
    fn schedule_running(&self, service: ServiceId) -> bool {
        let _ = service;
        false
    }

    /// The external secret source of this node, if any (R15).
    fn secret_sync(&self) -> Option<Arc<dyn crate::secret_refs::SecretSync>> {
        None
    }

    /// What the data-change pump knows of the service (R14).
    fn data_events_status(&self, service: ServiceId) -> Option<DataEventsStatus> {
        let _ = service;
        None
    }

    /// The host sampler behind `status.host` and `GET /v1/node/series`.
    fn host(&self) -> Option<Arc<rt_obs::HostSampler>> {
        None
    }

    /// Bytes of service data on disk, from the last storage scan.
    fn storage_bytes(&self) -> u64 {
        0
    }

    /// Bytes of one tenant's service data on disk, from the last storage scan.
    fn tenant_storage_bytes(&self, tenant: rt_types::TenantId) -> u64 {
        let _ = tenant;
        0
    }

    /// Cache tier (`T1`/`T2`/`T3`) of the live artifact of `entry`.
    fn tier(&self, entry: &RouteEntry) -> &'static str {
        let _ = entry;
        "T3"
    }

    /// `POST /v1/pubsub/publish`: deliver one message to the subscribers of `subject` in `ns`.
    /// `Ok((receivers, dropped))`; `Err((code, message))` with a stable error code.
    fn publish(
        &self,
        ns: &rt_types::Namespace,
        subject: &str,
        body: bytes::Bytes,
        headers: Vec<(String, String)>,
    ) -> Result<(u32, u32), (&'static str, String)> {
        let _ = (ns, subject, body, headers);
        Err(("unavailable", "pub/sub is not available on this node".to_string()))
    }

    /// Crate version reported by `GET /v1/node/status`.
    fn version(&self) -> String {
        env!("CARGO_PKG_VERSION").to_string()
    }
}

/// Body of `PUT /v1/node/config`.
#[derive(Debug, Clone, Default, serde::Deserialize, Serialize, ToSchema)]
pub struct NodeConfigUpdate {
    /// `normal` | `shed` | `drain`.
    #[serde(default)]
    pub degradation_mode: Option<String>,
    /// Profile name: `max_density` | `balanced` | `min_latency`.
    #[serde(default)]
    pub default_profile: Option<String>,
    /// Rate-limit tweaks (`rps`, `burst`).
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub rate_limit: Option<serde_json::Value>,
}

/// Cached idempotent response (docs/api.md: 24 h, per principal).
#[derive(Clone)]
pub struct IdemEntry {
    pub fingerprint: [u8; 32],
    pub status: u16,
    pub body: serde_json::Value,
    pub expires: Instant,
}

/// 24 h in-memory idempotency store, at most [`IDEMPOTENCY_MAX_ENTRIES`] entries: past it the
/// expired entries go, then the oldest eighth (CTRL-009).
pub struct IdemStore {
    map: DashMap<String, IdemEntry>,
    cap: usize,
    /// Requests with the same key take turns (striped by key hash), so a second request sent while
    /// the first still runs waits and replays its answer instead of running again (CTRL-008).
    turns: Box<[Arc<tokio::sync::Mutex<()>>]>,
}

pub const IDEMPOTENCY_TTL: Duration = Duration::from_secs(24 * 3600);
/// Idempotency entries kept per node.
pub const IDEMPOTENCY_MAX_ENTRIES: usize = 100_000;
/// Lock stripes for requests that carry an Idempotency-Key.
const IDEMPOTENCY_TURNS: usize = 256;
/// Longest `Idempotency-Key` accepted (`422` past it).
pub const IDEMPOTENCY_MAX_KEY_BYTES: usize = 255;

impl Default for IdemStore {
    fn default() -> Self {
        Self::with_capacity(IDEMPOTENCY_MAX_ENTRIES)
    }
}

impl IdemStore {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            map: DashMap::new(),
            cap: cap.max(8),
            turns: (0..IDEMPOTENCY_TURNS)
                .map(|_| Arc::new(tokio::sync::Mutex::new(())))
                .collect(),
        }
    }

    /// Wait for `key`'s turn; the guard is held until the request has stored its answer.
    pub async fn turn(&self, key: &str) -> tokio::sync::OwnedMutexGuard<()> {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::hash::DefaultHasher::new();
        key.hash(&mut hasher);
        let i = (hasher.finish() as usize) % self.turns.len();
        self.turns[i].clone().lock_owned().await
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn get(&self, key: &str) -> Option<IdemEntry> {
        let e = self.map.get(key)?.clone();
        if e.expires <= Instant::now() {
            self.map.remove(key);
            return None;
        }
        Some(e)
    }

    pub fn put(&self, key: String, e: IdemEntry) {
        if self.map.len() >= self.cap {
            let now = Instant::now();
            self.map.retain(|_, v| v.expires > now);
            if self.map.len() >= self.cap {
                // Every entry is fresh: drop the oldest eighth at once, so the next eighth of
                // inserts does not scan again.
                let mut by_age: Vec<(Instant, String)> =
                    self.map.iter().map(|e| (e.value().expires, e.key().clone())).collect();
                by_age.sort_unstable();
                for (_, k) in by_age.into_iter().take((self.cap / 8).max(1)) {
                    self.map.remove(&k);
                }
            }
        }
        self.map.insert(key, e);
    }
}

/// At most `max` concurrent SSE streams per credential (SEC-28).
#[derive(Default)]
pub struct SseLimiter {
    counts: DashMap<String, Arc<AtomicUsize>>,
}

/// Releases the slot on drop.
pub struct SseSlot {
    counter: Arc<AtomicUsize>,
}

impl Drop for SseSlot {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Credentials tracked by [`SseLimiter`] before the ones with no open stream are dropped.
pub const SSE_TRACKED_MAX: usize = 1024;

impl SseLimiter {
    /// Credentials with a counter (tests of the pruning).
    pub fn tracked(&self) -> usize {
        self.counts.len()
    }

    pub fn acquire(&self, who: &str, max: usize) -> Option<SseSlot> {
        if self.counts.len() >= SSE_TRACKED_MAX && !self.counts.contains_key(who) {
            self.counts.retain(|_, c| c.load(Ordering::Acquire) > 0);
        }
        let counter = self.counts.entry(who.to_string()).or_default().clone();
        let prev = counter.fetch_add(1, Ordering::AcqRel);
        if prev >= max {
            counter.fetch_sub(1, Ordering::AcqRel);
            return None;
        }
        Some(SseSlot { counter })
    }
}

/// Per-service ingress rate limiters (`ingress.rate_limit {rps, burst}`).
#[derive(Default)]
pub struct IngressBuckets {
    map: DashMap<ServiceId, (u32, u32, Arc<ShardedBucket>)>,
}

impl IngressBuckets {
    /// Drop the buckets of services `keep` rejects (deleted ones, on every route refresh).
    pub fn retain_services(&self, keep: impl Fn(&ServiceId) -> bool) {
        self.map.retain(|s, _| keep(s));
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn bucket(&self, clock: &Arc<dyn Clock>, svc: ServiceId, rps: u32, burst: u32) -> Arc<ShardedBucket> {
        if let Some(e) = self.map.get(&svc) {
            if e.0 == rps && e.1 == burst {
                return e.2.clone();
            }
            e.2.set_limit(u64::from(rps), u64::from(burst.max(1)));
            drop(e);
            if let Some(mut m) = self.map.get_mut(&svc) {
                m.0 = rps;
                m.1 = burst;
                return m.2.clone();
            }
        }
        // One shard: requests are spread over server threads, not Ms, and nothing rebalances these
        // buckets, so with several shards a single busy client would only ever see `burst / shards`.
        let b = Arc::new(ShardedBucket::new(
            clock.clone(),
            u64::from(rps),
            u64::from(burst.max(1)),
            1,
        ));
        self.map.insert(svc, (rps, burst, b.clone()));
        b
    }
}

/// Ingress rules parsed once and reused by every request: the trusted proxies of the current
/// config generation and each service's `ip_allow` CIDRs (instead of re-parsing them per request).
#[derive(Default)]
pub struct IngressCache {
    proxies: ArcSwapOption<ProxiesOf>,
    allow: DashMap<ServiceId, Arc<AllowOf>>,
    /// `ingress.rate_rules`: compiled once per rule list; the limits outlive route refreshes.
    pub rate_rules: rt_triggers::rate_rules::RateRuleLimiter,
}

/// `ingress.trusted_proxies` of one config generation.
struct ProxiesOf {
    config: Arc<Config>,
    proxies: Arc<TrustedProxies>,
}

/// One service's `ip_allow` strings and what they parse to.
struct AllowOf {
    rules: Vec<String>,
    list: Arc<IpAllowList>,
}

impl IngressCache {
    /// Drop the `ip_allow` lists of services `keep` rejects (deleted ones, on every route refresh).
    pub fn retain_services(&self, keep: impl Fn(&ServiceId) -> bool) {
        self.allow.retain(|s, _| keep(s));
        self.rate_rules.retain_services(&keep);
    }

    pub fn allow_len(&self) -> usize {
        self.allow.len()
    }

    /// The trusted proxies of `config` (malformed entries skipped), parsed once per generation.
    pub fn trusted_proxies(&self, config: &Arc<Config>) -> Arc<TrustedProxies> {
        if let Some(p) = &*self.proxies.load() {
            if Arc::ptr_eq(&p.config, config) {
                return p.proxies.clone();
            }
        }
        let valid: Vec<&String> = config
            .ingress
            .trusted_proxies
            .iter()
            .filter(|t| rt_sec::parse_cidr(t).is_ok())
            .collect();
        let proxies = Arc::new(TrustedProxies::parse(&valid).unwrap_or_default());
        self.proxies.store(Some(Arc::new(ProxiesOf {
            config: config.clone(),
            proxies: proxies.clone(),
        })));
        proxies
    }

    /// `service`'s `ip_allow` list, parsed once per rule set. Malformed entries never match, so a
    /// list of only malformed entries admits nobody (as `rt_sec::ip_allowed`).
    pub fn ip_allow(&self, service: ServiceId, rules: &[String]) -> Arc<IpAllowList> {
        if let Some(a) = self.allow.get(&service) {
            if a.rules == rules {
                return a.list.clone();
            }
        }
        let list = Arc::new(IpAllowList::parse_lossy(rules));
        self.allow.insert(
            service,
            Arc::new(AllowOf {
                rules: rules.to_vec(),
                list: list.clone(),
            }),
        );
        list
    }
}

/// One archive fetch. No `Debug`: `url` and `headers` carry credentials.
pub struct ArchiveRequest {
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub tenant: rt_types::TenantId,
    /// The service's egress rules, as for its guests.
    pub rules: rt_types::EgressRules,
    /// Plan `egress_default = "deny"`.
    pub default_deny: bool,
    /// Bytes left in the tenant's daily egress quota (`None` = unlimited).
    pub quota_left: Option<u64>,
}

/// A fetched archive, in an unlinked temporary file positioned at its start.
#[derive(Debug)]
pub struct FetchedArchive {
    pub file: tokio::fs::File,
    pub len: u64,
    /// Wire bytes received, for the tenant's egress quota.
    pub received: u64,
}

/// Why a fetch stopped. Carries no URL or upstream text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArchiveFetchError {
    Denied,
    TooLarge,
    Quota,
    /// Unreachable, too many redirects, timed out, or a non-2xx `status`.
    Failed {
        status: Option<u16>,
    },
}

/// A failed fetch and what it cost.
#[derive(Clone, Copy, Debug)]
pub struct ArchiveFetchFailure {
    pub error: ArchiveFetchError,
    pub received: u64,
}

/// Fetches a deploy archive through the egress guard. A seam because `rt-api` must not depend on
/// `rt-host`; `rt-server` implements it.
#[async_trait::async_trait]
pub trait ArchiveFetcher: Send + Sync {
    async fn fetch(&self, req: ArchiveRequest) -> Result<FetchedArchive, ArchiveFetchFailure>;
}

/// Refuses every fetch (nodes without egress wiring).
pub struct NoArchiveFetcher;

#[async_trait::async_trait]
impl ArchiveFetcher for NoArchiveFetcher {
    async fn fetch(&self, _req: ArchiveRequest) -> Result<FetchedArchive, ArchiveFetchFailure> {
        Err(ArchiveFetchFailure {
            error: ArchiveFetchError::Denied,
            received: 0,
        })
    }
}

/// Certificate state of custom hosts (`HostView.tls`). Implemented by `rt-server` over `rt-tls`.
#[async_trait::async_trait]
pub trait TlsStatus: Send + Sync {
    /// `None` when the node has no `[tls]` / `[acme]` or the host has no certificate state yet.
    fn status(&self, host: &str) -> Option<crate::dto::TlsView>;
    /// Store and serve an uploaded certificate for `host`; `Err` is a user-facing reason.
    async fn put_custom(
        &self,
        host: &str,
        tenant: rt_types::TenantId,
        certificate: &str,
        private_key: &str,
    ) -> Result<crate::dto::TlsView, String>;
    /// Drop an uploaded certificate; `false` when the host had none.
    async fn delete_custom(&self, host: &str) -> Result<bool, String>;
}

/// Built-in DNS server control (`rt-dns`), implemented by `rt-server`.
pub trait DnsControl: Send + Sync {
    /// Reload the in-memory zone index from `meta.db` after a zone or record change.
    fn reload(&self);
}

/// [`TlsStatus`] of a node without certificate management.
pub struct NoTls;

#[async_trait::async_trait]
impl TlsStatus for NoTls {
    fn status(&self, _host: &str) -> Option<crate::dto::TlsView> {
        None
    }
    async fn put_custom(
        &self,
        _: &str,
        _: rt_types::TenantId,
        _: &str,
        _: &str,
    ) -> Result<crate::dto::TlsView, String> {
        Err("TLS is not enabled on this node".into())
    }
    async fn delete_custom(&self, _: &str) -> Result<bool, String> {
        Ok(false)
    }
}

/// [`DnsControl`] of a node without the built-in DNS server.
pub struct NoDns;

impl DnsControl for NoDns {
    fn reload(&self) {}
}

/// Boxed future of a [`ClusterControl`] call.
pub type ClusterFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Failure of a cluster call: the HTTP status and stable error code the handlers answer with
/// (`validation_failed` 422, `cluster_not_enabled` 409, `not_leader` 503/307, `no_quorum` 503, ...).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterApiError {
    pub status: u16,
    pub code: &'static str,
    pub message: String,
}

impl ClusterApiError {
    pub fn new(status: u16, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }

    fn not_enabled() -> Self {
        Self::new(409, "cluster_not_enabled", "this node is not part of a cluster")
    }
}

/// The node's cluster facade as the control API sees it; `rt-server` implements it over
/// `rt_cluster::ClusterNode`. Mutations on a follower answer `not_leader`.
pub trait ClusterControl: Send + Sync {
    /// Private operator ingress projection; disabled unless explicitly configured server-side.
    fn ingress(
        &self,
        _update: Option<serde_json::Value>,
    ) -> ClusterFuture<'_, Result<serde_json::Value, ClusterApiError>> {
        Box::pin(std::future::ready(Err(ClusterApiError::new(
            503,
            "disabled",
            "ingress is disabled",
        ))))
    }

    /// Service ownership is independent of the control-plane leader.
    fn owns_service(&self, _service: rt_types::ServiceId) -> bool {
        self.is_fenced_leader()
    }
    fn admit_service(
        &self,
        _service: rt_types::ServiceId,
    ) -> ClusterFuture<'_, Result<Option<crate::cluster::hold::AdmissionPermit>, ClusterApiError>> {
        Box::pin(std::future::ready(Ok(None)))
    }
    /// Pin service revisions and backend configuration while a migration owns their snapshot.
    fn migration_locked(&self, _service: Option<rt_types::ServiceId>) -> bool {
        false
    }

    /// Migration management remains on the control leader; single nodes refuse it.
    fn migration(
        &self,
        _service: Option<rt_types::ServiceId>,
        _action: crate::cluster::migration_api::MigrationAction,
    ) -> ClusterFuture<'_, Result<serde_json::Value, ClusterApiError>> {
        Box::pin(std::future::ready(Err(ClusterApiError::not_enabled())))
    }
    fn view(&self) -> ClusterFuture<'_, rt_types::cluster::ClusterView>;
    /// True when this node owns the services (always true outside a cluster).
    fn is_leader(&self) -> bool;
    /// True when this node is the leader and its epoch is the fenced (bumped) one, i.e. the Raft
    /// leader is itself. The gates serve locally only then; defaults to [`Self::is_leader`].
    fn is_fenced_leader(&self) -> bool {
        self.is_leader()
    }
    /// Control address (`host:port`) of the current leader, when known.
    fn leader_addr(&self) -> Option<String>;
    /// Node id of the current leader, when known: `details.leader_id` of a `not_leader` answer.
    fn leader_id(&self) -> Option<String> {
        None
    }
    /// This node's id when it is in a cluster (hop header, `x-rt-served-by`); the gates fall back
    /// to `view()` when `None`.
    fn node_id(&self) -> Option<String> {
        None
    }
    fn create(
        &self,
        req: rt_types::cluster::CreateClusterRequest,
    ) -> ClusterFuture<'_, Result<rt_types::cluster::ClusterView, ClusterApiError>>;
    fn join(
        &self,
        req: rt_types::cluster::JoinClusterRequest,
    ) -> ClusterFuture<'_, Result<rt_types::cluster::ClusterView, ClusterApiError>>;
    fn leave(&self) -> ClusterFuture<'_, Result<(), ClusterApiError>>;
    fn nodes(&self) -> ClusterFuture<'_, Result<Vec<rt_types::cluster::NodeView>, ClusterApiError>>;
    fn patch_node(
        &self,
        id: String,
        patch: rt_types::cluster::NodePatch,
    ) -> ClusterFuture<'_, Result<(), ClusterApiError>>;
    fn remove_node(&self, id: String) -> ClusterFuture<'_, Result<(), ClusterApiError>>;
    fn issue_token(
        &self,
        req: rt_types::cluster::JoinTokenRequest,
    ) -> ClusterFuture<'_, Result<rt_types::cluster::JoinTokenResponse, ClusterApiError>>;
    fn put_settings(
        &self,
        update: rt_types::cluster::ClusterSettingsUpdate,
    ) -> ClusterFuture<'_, Result<rt_types::cluster::ClusterSettings, ClusterApiError>>;
    fn transfer(&self, req: rt_types::cluster::TransferRequest) -> ClusterFuture<'_, Result<(), ClusterApiError>>;
    fn promote(&self, req: rt_types::cluster::PromoteRequest) -> ClusterFuture<'_, Result<(), ClusterApiError>>;
    fn events(&self, limit: u32) -> ClusterFuture<'_, Result<Vec<rt_types::cluster::ClusterEvent>, ClusterApiError>>;
    fn heartbeat(&self) -> ClusterFuture<'_, Result<rt_types::cluster::HeartbeatView, ClusterApiError>>;
    /// Proxy `req` (already carrying this node's `x-rt-hop`) to the leader and return its answer.
    fn forward(
        &self,
        req: axum::http::Request<axum::body::Body>,
    ) -> ClusterFuture<'_, Result<axum::http::Response<axum::body::Body>, ClusterApiError>>;
}

/// [`ClusterControl`] of a node that is not in a cluster (and of API unit tests): mode `single`,
/// always its own leader; create/join are `501 cluster_unavailable` because only `rt-server`
/// can build the real thing.
#[derive(Default)]
pub struct SingleNodeCluster;

fn ready_now<'a, T: Send + 'a>(v: T) -> ClusterFuture<'a, T> {
    Box::pin(std::future::ready(v))
}

impl ClusterControl for SingleNodeCluster {
    fn view(&self) -> ClusterFuture<'_, rt_types::cluster::ClusterView> {
        use rt_types::cluster::{ClusterMode, ClusterSettings, ClusterView, Epoch, CLUSTER_PROTOCOL_VERSION};
        ready_now(ClusterView {
            mode: ClusterMode::Single,
            cluster_id: None,
            name: None,
            node_id: String::new(),
            leader_id: None,
            term: 0,
            epoch: Epoch(0),
            has_quorum: true,
            voters: 1,
            warning: None,
            protocol_version: CLUSTER_PROTOCOL_VERSION,
            settings: ClusterSettings::default(),
        })
    }
    fn is_leader(&self) -> bool {
        true
    }
    fn leader_addr(&self) -> Option<String> {
        None
    }
    fn create(
        &self,
        _: rt_types::cluster::CreateClusterRequest,
    ) -> ClusterFuture<'_, Result<rt_types::cluster::ClusterView, ClusterApiError>> {
        ready_now(Err(ClusterApiError::new(
            501,
            "cluster_unavailable",
            "clustering is not available on this node",
        )))
    }
    fn join(
        &self,
        _: rt_types::cluster::JoinClusterRequest,
    ) -> ClusterFuture<'_, Result<rt_types::cluster::ClusterView, ClusterApiError>> {
        ready_now(Err(ClusterApiError::new(
            501,
            "cluster_unavailable",
            "clustering is not available on this node",
        )))
    }
    fn leave(&self) -> ClusterFuture<'_, Result<(), ClusterApiError>> {
        ready_now(Err(ClusterApiError::not_enabled()))
    }
    fn nodes(&self) -> ClusterFuture<'_, Result<Vec<rt_types::cluster::NodeView>, ClusterApiError>> {
        ready_now(Ok(Vec::new()))
    }
    fn patch_node(&self, _: String, _: rt_types::cluster::NodePatch) -> ClusterFuture<'_, Result<(), ClusterApiError>> {
        ready_now(Err(ClusterApiError::not_enabled()))
    }
    fn remove_node(&self, _: String) -> ClusterFuture<'_, Result<(), ClusterApiError>> {
        ready_now(Err(ClusterApiError::not_enabled()))
    }
    fn issue_token(
        &self,
        _: rt_types::cluster::JoinTokenRequest,
    ) -> ClusterFuture<'_, Result<rt_types::cluster::JoinTokenResponse, ClusterApiError>> {
        ready_now(Err(ClusterApiError::not_enabled()))
    }
    fn put_settings(
        &self,
        _: rt_types::cluster::ClusterSettingsUpdate,
    ) -> ClusterFuture<'_, Result<rt_types::cluster::ClusterSettings, ClusterApiError>> {
        ready_now(Err(ClusterApiError::not_enabled()))
    }
    fn transfer(&self, _: rt_types::cluster::TransferRequest) -> ClusterFuture<'_, Result<(), ClusterApiError>> {
        ready_now(Err(ClusterApiError::not_enabled()))
    }
    fn promote(&self, _: rt_types::cluster::PromoteRequest) -> ClusterFuture<'_, Result<(), ClusterApiError>> {
        ready_now(Err(ClusterApiError::not_enabled()))
    }
    fn events(&self, _: u32) -> ClusterFuture<'_, Result<Vec<rt_types::cluster::ClusterEvent>, ClusterApiError>> {
        ready_now(Ok(Vec::new()))
    }
    fn heartbeat(&self) -> ClusterFuture<'_, Result<rt_types::cluster::HeartbeatView, ClusterApiError>> {
        ready_now(Err(ClusterApiError::not_enabled()))
    }
    fn forward(
        &self,
        _: axum::http::Request<axum::body::Body>,
    ) -> ClusterFuture<'_, Result<axum::http::Response<axum::body::Body>, ClusterApiError>> {
        ready_now(Err(ClusterApiError::new(503, "not_leader", "no leader to forward to")))
    }
}

/// Everything the handlers need. Cheap to clone.
#[derive(Clone)]
pub struct ApiState {
    pub config: Arc<ArcSwap<Config>>,
    pub meta: Arc<dyn MetaStore>,
    pub artifacts: Arc<dyn ArtifactStore>,
    pub queue: Arc<dyn QueueStore>,
    /// One-off schedules of `std:schedule` (listed by `GET /v1/services/{s}/schedules/once`).
    pub delayed: Arc<dyn DelayedStore>,
    pub data: Arc<dyn ServiceDataStore>,
    /// `streams.db`: topics, records, consumer cursors, dead letters.
    pub streams: Arc<dyn StreamStore>,
    /// Async invocations (`queue.db`).
    pub invocations: Arc<dyn InvocationStore>,
    pub scheduler: Scheduler,
    /// Every flip of a live version (`promote.rs`).
    pub promoter: Arc<crate::promote::Promoter>,
    pub routes: Arc<RouteTable>,
    pub auth: Arc<dyn Authenticator>,
    pub quotas: Arc<dyn QuotaEnforcer>,
    pub plans: Arc<dyn PlanSource>,
    pub audit: Arc<dyn AuditSink>,
    pub secrets: Arc<dyn SecretsBackend>,
    pub hasher: KeyHasher,
    pub validator: Arc<dyn UploadValidator>,
    pub logs: Arc<dyn LogStore>,
    pub stats: Arc<dyn StatsStore>,
    pub metrics: Arc<Metrics>,
    pub mem: Arc<dyn MemoryGovernor>,
    pub clock: Arc<dyn Clock>,
    pub node: Arc<dyn NodeInfo>,
    pub idem: Arc<IdemStore>,
    pub sse: Arc<SseLimiter>,
    pub buckets: Arc<IngressBuckets>,
    /// Every service (refreshed by `refresh_routes` on each control change): config lookups on
    /// the invoke path without touching `meta.db`.
    pub service_table: Arc<ArcSwap<HashMap<ServiceId, Arc<rt_types::Service>>>>,
    /// Every tenant (kept in sync by the tenant routes): plan lookups.
    pub tenant_table: Arc<DashMap<rt_types::TenantId, rt_types::Tenant>>,
    /// Parsed trusted proxies and `ip_allow` lists for the invoke path.
    pub ingress: Arc<IngressCache>,
    /// The node's WebSockets (upgrades bind here; the control API lists and closes them).
    pub sockets: Arc<SocketHub>,
    /// Artifact uploads buffered at once ([`crate::control::MAX_CONCURRENT_UPLOADS`] permits).
    pub uploads: Arc<tokio::sync::Semaphore>,
    /// Deploys from a URL still fetching.
    pub fetches: Arc<crate::from_url::FetchGate>,
    /// `POST …/versions/from-url`.
    pub archives: Arc<dyn ArchiveFetcher>,
    /// App bundles being built or waiting to be downloaded (`app_bundle.rs`).
    pub app_bundles: Arc<crate::app_bundle::AppBundles>,
    /// Node backups (`backups.rs`), implemented by `rt-server`.
    pub backups: Arc<dyn crate::backups::BackupControl>,
    /// The data browser's concurrency and rate limits (`data_browse.rs`).
    pub data_browse: Arc<crate::data_browse::DataBrowseGate>,
    /// Static assets: blob store, concrete meta store and the parsed-config cache.
    pub assets: Arc<crate::assets::Assets>,
    /// Certificate state of custom hosts.
    pub tls: Arc<dyn TlsStatus>,
    /// Built-in DNS server control.
    pub dns: Arc<dyn DnsControl>,
    /// Multi-node cluster control (`cluster.rs`); [`SingleNodeCluster`] until `rt-server` wires one.
    pub cluster: Arc<dyn ClusterControl>,
    /// Per-engine CPU-core limits and on/off state (`engine_policy.rs`), persisted.
    pub engine_policy: Arc<crate::engine_policy::EnginePolicyStore>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::IpAddr;

    fn ip(s: &str) -> IpAddr {
        s.parse().expect("ip")
    }

    fn idem(expires_in: Duration) -> IdemEntry {
        IdemEntry {
            fingerprint: [0; 32],
            status: 201,
            body: serde_json::Value::Null,
            expires: Instant::now() + expires_in,
        }
    }

    /// CTRL-009: the idempotency store stays bounded even when every entry is fresh (within its
    /// 24 h TTL), and an insert past the bound does not scan the whole map each time.
    #[test]
    fn ctrl_009_the_idempotency_store_is_bounded_with_fresh_entries() {
        let s = IdemStore::with_capacity(1_000);
        let start = Instant::now();
        for i in 0..50_000 {
            s.put(format!("op|k{i}"), idem(IDEMPOTENCY_TTL));
        }
        assert!(s.len() <= 1_000, "{} entries", s.len());
        assert!(s.get("op|k49999").is_some(), "the newest entry is kept");
        assert!(s.get("op|k0").is_none(), "the oldest went first");
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "amortized, not a full scan per insert: {:?}",
            start.elapsed()
        );
        // Expired entries go before any fresh one is evicted.
        let s = IdemStore::with_capacity(10);
        for i in 0..5 {
            s.put(format!("old{i}"), idem(Duration::ZERO));
        }
        for i in 0..10 {
            s.put(format!("new{i}"), idem(IDEMPOTENCY_TTL));
        }
        assert!((0..10).all(|i| s.get(&format!("new{i}")).is_some()));
    }

    /// Step 5c (unbounded maps): per-credential SSE counters and per-service ingress state do not
    /// outlive their credential or service forever.
    #[test]
    fn per_key_and_per_service_maps_are_pruned() {
        let sse = SseLimiter::default();
        for i in 0..5_000 {
            drop(sse.acquire(&format!("key-{i}"), 1).expect("slot"));
        }
        let held = sse.acquire("busy", 1).expect("slot");
        assert!(sse.tracked() <= SSE_TRACKED_MAX + 1, "{}", sse.tracked());
        assert!(sse.acquire("busy", 1).is_none(), "a held slot is never pruned");
        drop(held);

        let clock: Arc<dyn Clock> = Arc::new(rt_sched::SystemClock);
        let (a, b) = (ServiceId::from_u128(1), ServiceId::from_u128(2));
        let buckets = IngressBuckets::default();
        buckets.bucket(&clock, a, 10, 10);
        buckets.bucket(&clock, b, 10, 10);
        let cache = IngressCache::default();
        cache.ip_allow(a, &["10.0.0.0/8".to_string()]);
        cache.ip_allow(b, &["10.0.0.0/8".to_string()]);
        buckets.retain_services(|s| *s == a);
        cache.retain_services(|s| *s == a);
        assert_eq!((buckets.len(), cache.allow_len()), (1, 1));
    }

    #[test]
    fn trusted_proxies_are_parsed_once_per_config_generation() {
        let cache = IngressCache::default();
        let mut c = Config::default();
        c.ingress.trusted_proxies = vec!["10.0.0.0/8".into(), "not-a-cidr".into()];
        let first = Arc::new(c.clone());
        let a = cache.trusted_proxies(&first);
        assert!(
            Arc::ptr_eq(&a, &cache.trusted_proxies(&first)),
            "same generation: reused"
        );
        assert!(
            a.is_trusted(ip("10.1.2.3")),
            "valid entries apply, malformed ones are skipped"
        );

        c.ingress.trusted_proxies = vec!["192.168.0.0/16".into()];
        let reloaded = cache.trusted_proxies(&Arc::new(c));
        assert!(!Arc::ptr_eq(&a, &reloaded), "a new generation is parsed again");
        assert!(reloaded.is_trusted(ip("192.168.1.1")) && !reloaded.is_trusted(ip("10.1.2.3")));
    }

    #[test]
    fn ip_allow_lists_are_parsed_once_per_rule_set_and_keep_their_semantics() {
        let cache = IngressCache::default();
        let s = ServiceId::from_u128(1);
        let rules = vec!["10.0.0.0/8".to_string(), "2001:db8::/32".to_string()];
        let a = cache.ip_allow(s, &rules);
        assert!(Arc::ptr_eq(&a, &cache.ip_allow(s, &rules)), "same rules: reused");
        assert!(a.allows(ip("10.9.9.9")) && a.allows(ip("::ffff:10.0.0.1")) && a.allows(ip("2001:db8::1")));
        assert!(!a.allows(ip("192.168.0.1")));

        let changed = cache.ip_allow(s, &["192.168.0.0/16".to_string()]);
        assert!(
            changed.allows(ip("192.168.0.1")) && !changed.allows(ip("10.9.9.9")),
            "a rule change applies"
        );

        let broken = cache.ip_allow(ServiceId::from_u128(2), &["nonsense".to_string()]);
        assert!(
            !broken.allows(ip("10.9.9.9")),
            "a list with only malformed entries fails closed"
        );
    }
}
