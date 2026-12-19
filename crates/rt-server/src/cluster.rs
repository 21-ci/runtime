//! Cluster wiring: the [`ClusterControl`] adapter over `rt_cluster::ClusterNode`, the extra peer routes
//! (`/peer/v1/wal`, `/blob`, `/forward`), the leader-driven schedule arming and the replication loop.
//!
//! The leader owns every service (whole-node ownership). A follower proxies stateful traffic to the leader
//! through a streaming HTTP hop over the mTLS peer channel, pulls each
//! service's `data.db` from the leader's [`WalShipper`] and turns it into a read-only copy.
//!
//! Catalog durability across failover (semi-synchronous, deliberately simple): a data follower keeps one
//! long-poll open on the leader's [`SYNC_PATH`]. A control-plane write on the leader that moved the
//! catalog change counter bumps a generation, which answers the poll at once; the follower pulls the
//! catalog, its artifacts and every `data.db`, then acknowledges that generation with its next poll.
//! The write's response ([`replication_barrier`]) waits for one acknowledgement, at most
//! [`ACK_TIMEOUT`]; on timeout it still succeeds and logs a warning. With no data follower polling (single
//! node, witness-only cluster) the barrier adds nothing. Invoke traffic is not covered: `data.db`
//! changes replicate on the next pull, so a write acknowledged in that window can be lost on failover.

#[path = "balance.rs"]
mod balance;
#[path = "cluster_migration.rs"]
pub(crate) mod migration;

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use axum::body::Body;
use axum::extract::{Path as AxPath, Request as AxRequest, State};
use axum::http::{HeaderName, HeaderValue, Method, Response, StatusCode, Uri};
use axum::middleware::Next;
use axum::response::IntoResponse;
use axum::routing::{any, get, post};
use axum::Router;
use dashmap::DashMap;
use parking_lot::Mutex;
use rt_api::cluster::PeerChannel;
use rt_api::state::{ClusterApiError, ClusterControl, ClusterFuture};
use rt_cluster::peer::PeerClient;
use rt_cluster::peer::{PeerSan, BLOB_PATH, FORWARD_PATH, WAL_PATH};
use rt_cluster::{ClusterError, ClusterNode, LeaderChange};
use rt_store::replicate::{Lsn, ReplicaApplier, ReplicaError, Segment, SegmentKind, WalShipper};
use rt_store::{ArtifactStore, EpochFence, LocalServiceData, SqliteMetaStore};
use rt_triggers::ScheduleEngine;
use rt_types::cluster::{
    ClusterEvent, ClusterMode, ClusterSettings, ClusterSettingsUpdate, ClusterView, CreateClusterRequest, Epoch,
    HeartbeatView, JoinClusterRequest, JoinTokenRequest, JoinTokenResponse, NodePatch, NodeRole, NodeView,
    PromoteRequest, TransferRequest,
};
use rt_types::{Digest, Service, ServiceId};
use serde_json::{json, Value};
use tokio::sync::{broadcast, watch};
use tower::ServiceExt as _;

const FORWARD_TIMEOUT: Duration = Duration::from_secs(10);
/// How often a follower asks the leader for new WAL segments.
const REPLICATION_INTERVAL: Duration = Duration::from_secs(2);
/// Bound of one catalog pull: a stuck answer must not stall the replication loop past a few ticks.
const CATALOG_PULL_TIMEOUT: Duration = Duration::from_secs(5);
/// Safety net next to the `LeaderChange` events: leadership, epoch and membership are re-read this often.
const LEADERSHIP_RESYNC: Duration = Duration::from_secs(1);
/// How long the leader holds a follower's sync poll open when nothing changed: also the `data.db`
/// pull cadence.
const SYNC_HOLD: Duration = REPLICATION_INTERVAL;
/// How long a catalog write waits for one follower to acknowledge it before answering anyway.
pub const ACK_TIMEOUT: Duration = Duration::from_secs(2);
/// A data follower counts as live while it polled [`SYNC_PATH`] this recently.
const FOLLOWER_LIVE: Duration = Duration::from_secs(10);

/// Peer route a data follower long-polls: acknowledges what it pulled, returns on the next catalog change.
pub const SYNC_PATH: &str = "/peer/v1/sync";

type Services = Arc<ArcSwap<HashMap<ServiceId, Arc<Service>>>>;

/// Peer route serving the leader's control catalog (`meta.db`) to followers.
pub const CATALOG_PATH: &str = "/peer/v1/catalog";
/// Bytes before the database in a catalog answer: the leader's nonce and change counter (big endian).
const CATALOG_HEADER: usize = 16;

/// Run on a follower after a new catalog was applied: reload the in-memory tables built from it.
pub type CatalogHook = Arc<dyn Fn() -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

// ---------------------------------------------------------------------------------------------
// ClusterControl adapter

/// The node's cluster facade as `rt-api` sees it.
pub struct ClusterAdapter {
    node: ClusterNode,
    node_id: String,
    peer_listen: String,
    /// True while the node is a cluster member (refreshed by the leadership task and by create/join/leave).
    clustered: AtomicBool,
    /// Peer routes, set once the `ApiState` exists.
    extra: OnceLock<Router>,
    pub(crate) migrations: OnceLock<Arc<migration::MigrationRuntime>>,
    holds: DashMap<ServiceId, (Arc<rt_api::cluster::hold::RequestHold>, Duration)>,
    pub(crate) metrics: OnceLock<Arc<rt_obs::Metrics>>,
    pub(crate) is_warm: OnceLock<Arc<dyn Fn(ServiceId) -> bool + Send + Sync>>,
    pub(crate) queue: OnceLock<Arc<rt_store::SqliteQueueStore>>,
    pub(crate) services: OnceLock<Services>,
    synced: DashMap<ServiceId, (Instant, u64)>,
}

impl ClusterAdapter {
    pub fn new(node: ClusterNode, _data_dir: &std::path::Path, peer_listen: &str) -> Self {
        let view = node.view();
        Self {
            clustered: AtomicBool::new(view.mode == ClusterMode::Cluster),
            node_id: view.node_id,
            node,
            peer_listen: peer_listen.to_string(),
            extra: OnceLock::new(),
            migrations: OnceLock::new(),
            holds: DashMap::new(),
            metrics: OnceLock::new(),
            is_warm: OnceLock::new(),
            queue: OnceLock::new(),
            services: OnceLock::new(),
            synced: DashMap::new(),
        }
    }

    pub(crate) fn dispatches_service(&self, service: ServiceId) -> bool {
        self.owns_service(service) && self.holds.get(&service).is_none_or(|hold| hold.value().0.is_running())
    }

    fn service_hold(&self, service: ServiceId, generation: u64) -> (Arc<rt_api::cluster::hold::RequestHold>, Duration) {
        self.holds
            .entry(service)
            .or_insert_with(|| {
                let hold = rt_api::cluster::hold::RequestHold::new(generation, 1024);
                if let Some(metrics) = self.metrics.get() {
                    let metrics = metrics.clone();
                    hold.set_wait_observer(Arc::new(move |delta| metrics.migration_held_requests.add(delta)));
                }
                (hold, Duration::from_secs(2))
            })
            .value()
            .clone()
    }

    pub(crate) async fn migration_freeze(
        &self,
        service: ServiceId,
        generation: u64,
        drain: Duration,
        max_hold: Duration,
    ) -> Result<(), ClusterApiError> {
        let (hold, _) = self.service_hold(service, generation);
        self.holds.insert(service, (hold.clone(), max_hold));
        if let Some(queue) = self.queue.get() {
            queue.set_service_active(service, false);
        }
        let deadline = tokio::time::Instant::now() + drain;
        hold.freeze(generation, drain)
            .await
            .map_err(|_| ClusterApiError::new(503, "drain_timeout", "service did not drain"))?;
        // Response-body and WebSocket lifetimes extend beyond request dispatch.
        while rt_obs::active_streams(service) != 0 {
            if tokio::time::Instant::now() >= deadline {
                return Err(ClusterApiError::new(
                    503,
                    "drain_timeout",
                    "service streams did not drain",
                ));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }

    pub(crate) async fn migration_activate(&self, service: ServiceId, generation: u64) -> Result<(), ClusterApiError> {
        let placement = self.node.migration_authority().placement(service);
        if !placement.is_some_and(|p| p.primary == self.node_id && p.gen == generation) {
            return Err(ClusterApiError::new(
                421,
                "not_primary",
                "activation requires committed placement",
            ));
        }
        self.service_hold(service, generation)
            .0
            .resume(generation)
            .map_err(|_| ClusterApiError::new(503, "service_fenced", "cannot activate service"))?;
        if let Some(queue) = self.queue.get() {
            queue.set_service_active(service, true);
        }
        Ok(())
    }

    pub(crate) async fn migration_release(&self, service: ServiceId, generation: u64) -> Result<(), ClusterApiError> {
        self.service_hold(service, generation)
            .0
            .fence(generation)
            .map_err(|_| ClusterApiError::new(503, "service_fenced", "cannot fence source"))
    }

    pub(crate) async fn migration_resume(&self, service: ServiceId, generation: u64) -> Result<(), ClusterApiError> {
        let authority = self.node.migration_authority();
        if authority.revoked(service, generation) || !self.owns_service(service) {
            return Err(ClusterApiError::new(
                421,
                "not_primary",
                "abort has not authorized source resumption",
            ));
        }
        self.service_hold(service, generation)
            .0
            .resume(generation)
            .map_err(|_| ClusterApiError::new(503, "service_fenced", "cannot resume service"))?;
        if let Some(queue) = self.queue.get() {
            queue.set_service_active(service, true);
        }
        Ok(())
    }

    fn local_placement_status(&self) -> Value {
        let authority = self.node.migration_authority();
        let active = authority.active_migrations();
        let items: Vec<_> = self
            .services
            .get()
            .map(|services| services.load().keys().copied().collect::<Vec<_>>())
            .unwrap_or_default()
            .into_iter()
            .filter_map(|service| {
                let placement = authority.placement(service);
                let primary = placement
                    .as_ref()
                    .map(|p| p.primary.clone())
                    .or_else(|| self.node.leader_id())?;
                let generation = placement.as_ref().map_or(0, |p| p.gen);
                let synced = self
                    .synced
                    .get(&service)
                    .filter(|at| at.value().1 == generation && at.value().0.elapsed() < Duration::from_secs(5));
                let migrating = active.iter().any(|migration| migration.service == service);
                let status = if migrating {
                    Some("migrating")
                } else if primary == self.node_id && self.dispatches_service(service) {
                    Some("main_running")
                } else if synced.is_some() {
                    Some(if self.is_warm.get().is_some_and(|warm| warm(service)) {
                        "cached_ready"
                    } else {
                        "data_synced_cold"
                    })
                } else {
                    None
                };
                Some(
                    json!({"service":service,"node":self.node_id,"gen":generation,"status":status,
                    "lag_seconds":synced.as_ref().map(|at| at.value().0.elapsed().as_secs_f64()),
                    "unverified_domains":["queue","blob"],
                    "readiness_reason":if status.is_none() {Some("replica_not_verified")} else {None}}),
                )
            })
            .collect();
        json!({"items":items})
    }

    pub(crate) fn data_plane_routes(self: &Arc<Self>) -> Router {
        let adapter = Arc::downgrade(self);
        Router::new().route(
            "/peer/v1/placement-status",
            get(move |req: AxRequest| {
                let adapter = adapter.clone();
                async move {
                    if req
                        .extensions()
                        .get::<PeerSan>()
                        .and_then(|san| san.0.as_ref())
                        .is_none()
                    {
                        return StatusCode::FORBIDDEN.into_response();
                    }
                    match adapter.upgrade() {
                        Some(adapter) => axum::Json(adapter.local_placement_status()).into_response(),
                        None => StatusCode::SERVICE_UNAVAILABLE.into_response(),
                    }
                }
            }),
        )
    }

    pub(crate) async fn placement_status(&self) -> Result<Value, ClusterApiError> {
        let authority = self.node.migration_authority();
        let nodes = self.node.nodes().await.map_err(|e| self.api_err(e))?;
        let mut reports = self.local_placement_status()["items"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        if let Some(client) = self.node.peer_client() {
            for node in nodes
                .iter()
                .filter(|node| node.id != self.node_id && node.role != NodeRole::Witness)
            {
                if let Ok(Ok(bytes)) = tokio::time::timeout(
                    Duration::from_secs(1),
                    client.get_bytes(&node.advertise_addr, "/peer/v1/placement-status"),
                )
                .await
                {
                    if let Ok(report) = serde_json::from_slice::<Value>(&bytes) {
                        if let Some(items) = report["items"].as_array() {
                            reports.extend(items.iter().filter(|item| item["node"] == node.id).cloned());
                        }
                    }
                }
            }
        }
        let ids = self
            .services
            .get()
            .map(|services| services.load().keys().copied().collect::<Vec<_>>())
            .unwrap_or_default();
        let items: Vec<_> = ids
            .into_iter()
            .filter_map(|service| {
                let placement = authority.placement(service);
                let primary = placement
                    .as_ref()
                    .map(|p| p.primary.clone())
                    .or_else(|| self.node.leader_id())?;
                let generation = placement.as_ref().map_or(0, |p| p.gen);
                let statuses: Vec<_> = reports
                    .iter()
                    .filter(|report| report["service"] == service.to_string() && report["gen"] == generation)
                    .cloned()
                    .collect();
                Some(json!({"service":service,"primary":primary,"gen":generation,
                "standbys":placement.map(|p| p.standbys).unwrap_or_default(),"nodes":statuses}))
            })
            .collect();
        Ok(json!({"items":items}))
    }

    pub fn is_member(&self) -> bool {
        self.clustered.load(Ordering::Relaxed)
    }

    fn refresh_mode(&self) {
        self.clustered
            .store(self.node.view().mode == ClusterMode::Cluster, Ordering::Relaxed);
    }

    pub fn set_peer_routes(&self, routes: Router) {
        let _ = self.extra.set(routes);
    }

    /// Start the peer listener with the extra routes (idempotent).
    pub async fn serve_peers(&self) -> Result<(), ClusterError> {
        let addr: SocketAddr = self.peer_listen.parse().map_err(|_| {
            ClusterError::Invalid(format!("cluster.peer_listen {:?} is not host:port", self.peer_listen))
        })?;
        let extra = self.extra.get().cloned().unwrap_or_default();
        self.node.serve_peers_with(addr, extra).await.map(|_| ())
    }

    fn api_err(&self, e: ClusterError) -> ClusterApiError {
        let status = match &e {
            ClusterError::Invalid(_) | ClusterError::ConfirmMismatch => 422,
            ClusterError::NotEnabled | ClusterError::AlreadyMember | ClusterError::Protocol(_) => 409,
            ClusterError::TokenMalformed
            | ClusterError::TokenExpired
            | ClusterError::TokenRejected
            | ClusterError::CaMismatch => 400,
            ClusterError::Unreachable(_) => 502,
            ClusterError::NotLeader { .. } | ClusterError::NoQuorum => 503,
            ClusterError::UnknownNode(_) => 404,
            ClusterError::Io(_) | ClusterError::Internal(_) => 500,
        };
        ClusterApiError::new(status, e.code(), e.to_string())
    }
}

impl ClusterControl for ClusterAdapter {
    fn ingress(
        &self,
        update: Option<serde_json::Value>,
    ) -> ClusterFuture<'_, Result<serde_json::Value, ClusterApiError>> {
        Box::pin(async move {
            if update.is_some() && self.is_member() {
                if !self.node.is_fenced_leader() {
                    return Err(ClusterApiError::new(503, "not_leader", "leader authority required"));
                }
                let health = self.node.heartbeat().await.map_err(|e| self.api_err(e))?;
                if !health.healthy {
                    return Err(ClusterApiError::new(503, "no_quorum", "cluster authority unavailable"));
                }
            }
            crate::ingress::ingress(update).await.map_err(|error| {
                let (status, code) = match error.to_string().as_str() {
                    "stale_generation" => (409, "stale_generation"),
                    "invalid_instance" => (400, "invalid_instance"),
                    _ => (503, "disabled"),
                };
                ClusterApiError::new(status, code, code)
            })
        })
    }

    fn owns_service(&self, service: ServiceId) -> bool {
        if !self.is_member() {
            return true;
        }
        let authority = self.node.migration_authority();
        match authority.placement(service) {
            Some(placement) => placement.primary == self.node_id && !authority.revoked(service, placement.gen),
            None => self.node.is_fenced_leader() && !authority.revoked(service, 0),
        }
    }

    fn admit_service(
        &self,
        service: ServiceId,
    ) -> ClusterFuture<'_, Result<Option<rt_api::cluster::hold::AdmissionPermit>, ClusterApiError>> {
        Box::pin(async move {
            // A source fences its hold before the placement flip commits, so a held request can wake
            // fenced while this node still looks like the owner. Wait for the placement to move on
            // (bounded by the hold timeout) instead of failing; the caller then forwards on 421.
            let mut deadline = None;
            loop {
                let generation = self.node.migration_authority().placement(service).map_or(0, |p| p.gen);
                let (hold, timeout) = self.service_hold(service, generation);
                let deadline = *deadline.get_or_insert_with(|| tokio::time::Instant::now() + timeout);
                match hold.admit(generation, timeout).await {
                    Ok(permit) => {
                        if !self.owns_service(service) {
                            return Err(ClusterApiError::new(421, "not_primary", "service placement changed"));
                        }
                        return Ok(Some(permit));
                    }
                    Err(rt_api::cluster::hold::AdmissionError::Fenced) => {
                        if !self.owns_service(service) {
                            return Err(ClusterApiError::new(421, "not_primary", "service placement changed"));
                        }
                        if tokio::time::Instant::now() >= deadline {
                            return Err(ClusterApiError::new(
                                503,
                                "service_fenced",
                                "service admission is fenced",
                            ));
                        }
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    Err(_) => {
                        return Err(ClusterApiError::new(
                            503,
                            "service_fenced",
                            "service admission is held or fenced",
                        ));
                    }
                }
            }
        })
    }

    fn migration_locked(&self, service: Option<ServiceId>) -> bool {
        let authority = self.node.migration_authority();
        authority
            .active_migrations()
            .iter()
            .any(|m| service.is_none_or(|service| m.service == service))
    }

    fn migration(
        &self,
        service: Option<ServiceId>,
        action: rt_api::cluster::migration_api::MigrationAction,
    ) -> ClusterFuture<'_, Result<Value, ClusterApiError>> {
        Box::pin(async move {
            let runtime = self.migrations.get().ok_or_else(|| {
                ClusterApiError::new(409, "cluster_not_enabled", "migration runtime is not available")
            })?;
            runtime.control(service, action).await
        })
    }

    fn view(&self) -> ClusterFuture<'_, ClusterView> {
        Box::pin(std::future::ready(self.node.view()))
    }

    fn is_leader(&self) -> bool {
        !self.is_member() || self.node.is_leader()
    }

    fn leader_addr(&self) -> Option<String> {
        self.node.leader_addr()
    }

    fn leader_id(&self) -> Option<String> {
        self.node.leader_id()
    }

    fn is_fenced_leader(&self) -> bool {
        !self.is_member() || self.node.is_fenced_leader()
    }

    fn node_id(&self) -> Option<String> {
        self.is_member().then(|| self.node_id.clone())
    }

    fn create(&self, req: CreateClusterRequest) -> ClusterFuture<'_, Result<ClusterView, ClusterApiError>> {
        Box::pin(async move {
            self.serve_peers().await.map_err(|e| self.api_err(e))?;
            let res = self.node.create(req).await;
            self.refresh_mode();
            res.map_err(|e| self.api_err(e))
        })
    }

    fn join(&self, req: JoinClusterRequest) -> ClusterFuture<'_, Result<ClusterView, ClusterApiError>> {
        Box::pin(async move {
            // The listener (with the WAL, blob and forward routes) must exist before the node's own join
            // starts it without them.
            self.serve_peers().await.map_err(|e| self.api_err(e))?;
            let res = self.node.join(req).await;
            self.refresh_mode();
            res.map_err(|e| self.api_err(e))
        })
    }

    fn leave(&self) -> ClusterFuture<'_, Result<(), ClusterApiError>> {
        Box::pin(async move {
            let res = self.node.leave().await;
            self.refresh_mode();
            res.map(|_| ()).map_err(|e| self.api_err(e))
        })
    }

    fn nodes(&self) -> ClusterFuture<'_, Result<Vec<NodeView>, ClusterApiError>> {
        Box::pin(async move { self.node.nodes().await.map_err(|e| self.api_err(e)) })
    }

    fn patch_node(&self, id: String, patch: NodePatch) -> ClusterFuture<'_, Result<(), ClusterApiError>> {
        Box::pin(async move {
            self.node
                .patch_node(&id, patch)
                .await
                .map(|_| ())
                .map_err(|e| self.api_err(e))
        })
    }

    fn remove_node(&self, id: String) -> ClusterFuture<'_, Result<(), ClusterApiError>> {
        Box::pin(async move { self.node.remove_node(&id).await.map_err(|e| self.api_err(e)) })
    }

    fn issue_token(&self, req: JoinTokenRequest) -> ClusterFuture<'_, Result<JoinTokenResponse, ClusterApiError>> {
        Box::pin(async move { self.node.issue_token(req).await.map_err(|e| self.api_err(e)) })
    }

    fn put_settings(
        &self,
        update: ClusterSettingsUpdate,
    ) -> ClusterFuture<'_, Result<ClusterSettings, ClusterApiError>> {
        Box::pin(async move {
            self.node
                .put_settings_update(update)
                .await
                .map(|v| v.settings)
                .map_err(|e| self.api_err(e))
        })
    }

    fn transfer(&self, req: TransferRequest) -> ClusterFuture<'_, Result<(), ClusterApiError>> {
        Box::pin(async move { self.node.transfer(req).await.map(|_| ()).map_err(|e| self.api_err(e)) })
    }

    fn promote(&self, req: PromoteRequest) -> ClusterFuture<'_, Result<(), ClusterApiError>> {
        Box::pin(async move { self.node.promote(req).await.map(|_| ()).map_err(|e| self.api_err(e)) })
    }

    fn events(&self, limit: u32) -> ClusterFuture<'_, Result<Vec<ClusterEvent>, ClusterApiError>> {
        Box::pin(async move { self.node.events(limit as usize).await.map_err(|e| self.api_err(e)) })
    }

    fn heartbeat(&self) -> ClusterFuture<'_, Result<HeartbeatView, ClusterApiError>> {
        Box::pin(async move { self.node.heartbeat().await.map_err(|e| self.api_err(e)) })
    }

    fn forward(&self, req: AxRequest) -> ClusterFuture<'_, Result<Response<Body>, ClusterApiError>> {
        Box::pin(async move {
            let no_leader = || ClusterApiError::new(503, "not_leader", "no leader to forward to");
            let service = req.extensions().get::<ServiceId>().copied();
            let primary = service
                .and_then(|service| self.node.migration_authority().placement(service))
                .map(|p| p.primary);
            let addr = if let Some(primary) = primary {
                self.node
                    .nodes()
                    .await
                    .map_err(|e| self.api_err(e))?
                    .into_iter()
                    .find(|node| node.id == primary)
                    .map(|node| node.advertise_addr)
                    .ok_or_else(no_leader)?
            } else {
                self.node.leader_addr().ok_or_else(no_leader)?
            };
            let client = self.node.peer_client().ok_or_else(no_leader)?;
            // Bound connection establishment, not the lifetime of an SSE stream or download.
            let io = tokio::time::timeout(FORWARD_TIMEOUT, async {
                let tcp = tokio::net::TcpStream::connect(&addr)
                    .await
                    .map_err(|e| ClusterError::Unreachable(e.to_string()))?;
                let name = rustls::pki_types::ServerName::DnsName(
                    rustls::pki_types::DnsName::try_from_str("peer.rt-cluster")
                        .map_err(|e| ClusterError::Unreachable(e.to_string()))?
                        .to_owned(),
                );
                tokio_rustls::TlsConnector::from(client.tls_config())
                    .connect(name, tcp)
                    .await
                    .map_err(|e| ClusterError::Unreachable(e.to_string()))
            })
            .await
            .map_err(|_| no_leader())?
            .map_err(|e| self.api_err(e))?;
            forward_connection(io, &addr, req).await
        })
    }
}

// ---------------------------------------------------------------------------------------------
// streaming HTTP forward hop

fn websocket(headers: &axum::http::HeaderMap) -> bool {
    headers
        .get("upgrade")
        .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"))
        && headers
            .get_all("connection")
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|v| v.split(','))
            .any(|v| v.trim().eq_ignore_ascii_case("upgrade"))
}

fn strip_hop_headers(headers: &mut axum::http::HeaderMap, upgrade: bool) {
    let nominated: Vec<HeaderName> = headers
        .get_all("connection")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|v| HeaderName::from_bytes(v.trim().as_bytes()).ok())
        .collect();
    for name in nominated {
        // The loop guard is transport metadata, not a client-controlled hop header.
        if name != "x-rt-hop" && (name != "upgrade" || !upgrade) {
            headers.remove(name);
        }
    }
    for name in [
        "connection",
        "transfer-encoding",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "upgrade",
    ] {
        if !upgrade || (name != "connection" && name != "upgrade") {
            headers.remove(name);
        }
    }
    if upgrade {
        headers.insert("connection", HeaderValue::from_static("upgrade"));
    }
}

fn pack_forward(req: &mut AxRequest, _addr: &str) -> Result<(), ClusterApiError> {
    let path = req.uri().path_and_query().map_or("/", |p| p.as_str());
    let uri: Uri = format!("{FORWARD_PATH}{path}")
        .parse()
        .map_err(|_| ClusterApiError::new(502, "cluster_unreachable", "invalid forward URI"))?;
    *req.uri_mut() = uri;
    let upgrade = websocket(req.headers());
    strip_hop_headers(req.headers_mut(), upgrade);
    // Preserve Host: invoke routing may depend on the original authority.
    Ok(())
}

/// The request for the inner router. Its extensions start empty except for the connection facts
/// (peer address, peer certificate, pending upgrade): the `/forward/{*path}` match left axum's
/// path parameters on the request, and the inner router would append its own to them, so every
/// `Path` extractor behind a forward failed (`Wrong number of path arguments`).
fn unpack_forward(req: AxRequest) -> Option<AxRequest> {
    let path = req.uri().path_and_query()?.as_str().strip_prefix(FORWARD_PATH)?;
    if !path.starts_with('/') {
        return None;
    }
    let uri: Uri = path.parse().ok()?;
    let (mut parts, body) = req.into_parts();
    let mut ext = axum::http::Extensions::new();
    if let Some(v) = parts.extensions.remove::<axum::extract::ConnectInfo<SocketAddr>>() {
        ext.insert(v);
    }
    if let Some(v) = parts.extensions.remove::<PeerSan>() {
        ext.insert(v);
    }
    if let Some(v) = parts.extensions.remove::<hyper::upgrade::OnUpgrade>() {
        ext.insert(v);
    }
    ext.insert(PeerChannel);
    parts.extensions = ext;
    parts.uri = uri;
    let upgrade = websocket(&parts.headers);
    strip_hop_headers(&mut parts.headers, upgrade);
    Some(AxRequest::from_parts(parts, body))
}

async fn forward_connection<I>(io: I, addr: &str, mut req: AxRequest) -> Result<Response<Body>, ClusterApiError>
where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let failed = |_| ClusterApiError::new(502, "cluster_unreachable", "peer connection failed");
    let upgrade = websocket(req.headers());
    let downstream = upgrade.then(|| hyper::upgrade::on(&mut req));
    pack_forward(&mut req, addr)?;
    *req.version_mut() = axum::http::Version::HTTP_11;
    let (mut sender, connection) = hyper::client::conn::http1::handshake(hyper_util::rt::TokioIo::new(io))
        .await
        .map_err(failed)?;
    tokio::spawn(async move {
        if let Err(error) = connection.with_upgrades().await {
            tracing::debug!(%error, "forward connection ended");
        }
    });
    let mut response = sender.send_request(req).await.map_err(failed)?;
    if response.status() == StatusCode::SWITCHING_PROTOCOLS {
        if let Some(downstream) = downstream {
            let upstream = hyper::upgrade::on(&mut response);
            tokio::spawn(async move {
                if let Ok((down, up)) = tokio::try_join!(downstream, upstream) {
                    let mut down = hyper_util::rt::TokioIo::new(down);
                    let mut up = hyper_util::rt::TokioIo::new(up);
                    let _ = tokio::io::copy_bidirectional(&mut down, &mut up).await;
                }
            });
        }
    }
    let switched = upgrade && response.status() == StatusCode::SWITCHING_PROTOCOLS;
    strip_hop_headers(response.headers_mut(), switched);
    Ok(response.map(Body::new))
}

// ---------------------------------------------------------------------------------------------
// WAL segment wire format

/// `kind u8 | epoch u64 | from u64 | to u64 | page_size u32 | page_count u32 | n u32 | n × (page u32 | bytes)`, big endian.
fn encode_segment(seg: &Segment) -> Vec<u8> {
    let mut out = Vec::with_capacity(33 + seg.pages.len() * (seg.page_size as usize + 4));
    out.push(match seg.kind {
        SegmentKind::Snapshot => 0,
        SegmentKind::Incremental => 1,
    });
    out.extend_from_slice(&seg.epoch.0.to_be_bytes());
    out.extend_from_slice(&seg.from.to_be_bytes());
    out.extend_from_slice(&seg.to.to_be_bytes());
    out.extend_from_slice(&seg.page_size.to_be_bytes());
    out.extend_from_slice(&seg.page_count.to_be_bytes());
    out.extend_from_slice(&(seg.pages.len() as u32).to_be_bytes());
    for (no, bytes) in &seg.pages {
        out.extend_from_slice(&no.to_be_bytes());
        out.extend_from_slice(bytes);
    }
    out
}

struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (head, rest) = self.0.split_at_checked(n)?;
        self.0 = rest;
        Some(head)
    }
    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_be_bytes(self.take(4)?.try_into().ok()?))
    }
    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_be_bytes(self.take(8)?.try_into().ok()?))
    }
}

fn decode_segment(raw: &[u8]) -> Option<Segment> {
    let mut c = Cursor(raw);
    let kind = match c.take(1)?.first()? {
        0 => SegmentKind::Snapshot,
        1 => SegmentKind::Incremental,
        _ => return None,
    };
    let (epoch, from, to) = (Epoch(c.u64()?), c.u64()?, c.u64()?);
    let (page_size, page_count, n) = (c.u32()?, c.u32()?, c.u32()? as usize);
    let mut pages = Vec::new();
    for _ in 0..n {
        let no = c.u32()?;
        pages.push((no, c.take(page_size as usize)?.to_vec()));
    }
    c.0.is_empty().then_some(Segment {
        kind,
        epoch,
        from,
        to,
        page_size,
        page_count,
        pages,
    })
}

// ---------------------------------------------------------------------------------------------
// peer routes (leader side)

/// Leader side of the catalog acknowledgement (see the module docs).
pub struct ReplicationSync {
    leader: Box<dyn Fn() -> bool + Send + Sync>,
    meta: Arc<SqliteMetaStore>,
    /// Identifies this process's counters: a restarted leader starts counting from zero again.
    nonce: u64,
    /// Bumped after each control write that moved the catalog.
    generation: watch::Sender<u64>,
    /// Highest generation a follower acknowledged having pulled.
    acked: watch::Sender<u64>,
    /// When a data follower last polled.
    last_poll: Mutex<Option<Instant>>,
}

impl ReplicationSync {
    pub fn new(adapter: Arc<ClusterAdapter>, meta: Arc<SqliteMetaStore>) -> Self {
        Self::with_leader(Box::new(move || adapter.is_member() && adapter.node.is_leader()), meta)
    }

    fn with_leader(leader: Box<dyn Fn() -> bool + Send + Sync>, meta: Arc<SqliteMetaStore>) -> Self {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as u64)
            ^ (u64::from(std::process::id()) << 32);
        Self {
            leader,
            meta,
            nonce,
            generation: watch::channel(0).0,
            acked: watch::channel(0).0,
            last_poll: Mutex::new(None),
        }
    }

    fn follower_live(&self) -> bool {
        self.last_poll.lock().is_some_and(|t| t.elapsed() < FOLLOWER_LIVE)
    }

    /// Body `{"nonce", "seen", "acked"}`: records `acked`, then holds until the generation passes `seen`
    /// (at most [`SYNC_HOLD`]); a poll for another nonce returns at once. Answer: nonce and generation.
    async fn poll(&self, body: &Value) -> Vec<u8> {
        *self.last_poll.lock() = Some(Instant::now());
        if body.get("nonce").and_then(Value::as_u64) == Some(self.nonce) {
            if let Some(a) = body.get("acked").and_then(Value::as_u64) {
                self.acked.send_if_modified(|v| {
                    let newer = a > *v && a <= *self.generation.borrow();
                    if newer {
                        *v = a;
                    }
                    newer
                });
            }
            let seen = body.get("seen").and_then(Value::as_u64).unwrap_or(0);
            let mut rx = self.generation.subscribe();
            let _ = tokio::time::timeout(SYNC_HOLD, rx.wait_for(|g| *g > seen)).await;
        }
        let mut out = Vec::with_capacity(16);
        out.extend_from_slice(&self.nonce.to_be_bytes());
        out.extend_from_slice(&self.generation.borrow().to_be_bytes());
        out
    }
}

/// Control-plane middleware: a successful POST/PUT/PATCH/DELETE under `/v1/` that moved the catalog, on a
/// leader with a live data follower, wakes the followers and waits (≤ [`ACK_TIMEOUT`]) for one to
/// acknowledge it pulled the change. Every other request passes straight through.
pub async fn replication_barrier(
    State(s): State<Arc<ReplicationSync>>,
    req: AxRequest,
    next: Next,
) -> axum::response::Response {
    let mutating = matches!(
        *req.method(),
        Method::POST | Method::PUT | Method::PATCH | Method::DELETE
    ) && req.uri().path().starts_with("/v1/");
    if !mutating || !s.follower_live() || !(s.leader)() {
        return next.run(req).await;
    }
    let before = s.meta.catalog_changes().await.ok();
    let resp = next.run(req).await;
    if !resp.status().is_success() || s.meta.catalog_changes().await.ok() == before {
        return resp;
    }
    let mut generation = 0;
    s.generation.send_modify(|g| {
        *g += 1;
        generation = *g;
    });
    let mut acked = s.acked.subscribe();
    if !matches!(
        tokio::time::timeout(ACK_TIMEOUT, acked.wait_for(|a| *a >= generation)).await,
        Ok(Ok(_))
    ) {
        tracing::warn!(generation, "catalog change not acknowledged by a follower in time");
    }
    resp
}

struct PeerCtx {
    node: ClusterNode,
    data: Arc<LocalServiceData>,
    artifacts: Arc<dyn ArtifactStore>,
    meta: Arc<SqliteMetaStore>,
    sync: Arc<ReplicationSync>,
    /// One shipper per (service, follower): each follower has its own position.
    shippers: DashMap<(ServiceId, String), Arc<Mutex<WalShipper>>>,
    public: Router,
    control: Router,
}

/// The routes mounted next to the cluster's own on the peer listener: `/peer/v1/wal/{db}`, `/blob/{sha256}`,
/// `/catalog`, `/sync` and `/forward`. `control` should carry the [`replication_barrier`].
pub fn peer_routes(
    node: ClusterNode,
    data: Arc<LocalServiceData>,
    artifacts: Arc<dyn ArtifactStore>,
    meta: Arc<SqliteMetaStore>,
    sync: Arc<ReplicationSync>,
    public: Router,
    control: Router,
) -> Router {
    let ctx = Arc::new(PeerCtx {
        node,
        data,
        artifacts,
        meta,
        sync,
        shippers: DashMap::new(),
        public,
        control,
    });
    Router::new()
        .route(WAL_PATH, post(h_wal))
        .route(BLOB_PATH, get(h_blob))
        .route(CATALOG_PATH, post(h_catalog))
        .route(SYNC_PATH, post(h_sync))
        .route(&format!("{FORWARD_PATH}/{{*path}}"), any(h_forward))
        .route(&format!("{FORWARD_PATH}/"), any(h_forward))
        .with_state(ctx)
}

async fn h_forward(State(c): State<Arc<PeerCtx>>, req: AxRequest) -> axum::response::Response {
    let Some(req) = unpack_forward(req) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let router = if req.uri().path().starts_with("/v1/") {
        c.control.clone()
    } else {
        c.public.clone()
    };
    let Ok(mut resp) = router.oneshot(req).await;
    let upgrade = resp.status() == StatusCode::SWITCHING_PROTOCOLS;
    strip_hop_headers(resp.headers_mut(), upgrade);
    resp
}

async fn h_blob(State(c): State<Arc<PeerCtx>>, AxPath(sha): AxPath<String>) -> axum::response::Response {
    let Ok(d) = Digest::from_hex(&sha) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    match c.artifacts.get(&d).await {
        Ok(bytes) => (StatusCode::OK, bytes).into_response(),
        // Not in this store (e.g. a bundle, kept in the build cache): nothing a follower can fetch.
        // A success without a body, so the follower tells it from an unreachable leader.
        Err(_) => StatusCode::NO_CONTENT.into_response(),
    }
}

async fn h_sync(State(c): State<Arc<PeerCtx>>, req: AxRequest) -> axum::response::Response {
    if req.extensions().get::<PeerSan>().and_then(|s| s.0.clone()).is_none() {
        return StatusCode::FORBIDDEN.into_response();
    }
    if !c.node.is_leader() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let Ok(raw) = axum::body::to_bytes(req.into_body(), 4096).await else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Ok(v) = serde_json::from_slice::<Value>(&raw) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    (StatusCode::OK, c.sync.poll(&v).await).into_response()
}

/// Body: `{"nonce": u64, "changes": u64}`, what the follower applied last. Answers an empty body when
/// the catalog has not changed since, otherwise [`CATALOG_HEADER`] bytes (nonce, changes) and the
/// `meta.db` snapshot.
async fn h_catalog(State(c): State<Arc<PeerCtx>>, req: AxRequest) -> axum::response::Response {
    if req.extensions().get::<PeerSan>().and_then(|s| s.0.clone()).is_none() {
        return StatusCode::FORBIDDEN.into_response();
    }
    if !c.node.is_leader() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    catalog_answer(&c.meta, c.sync.nonce, req).await
}

async fn catalog_answer(meta: &SqliteMetaStore, nonce: u64, req: AxRequest) -> axum::response::Response {
    let Ok(raw) = axum::body::to_bytes(req.into_body(), 4096).await else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Ok(v) = serde_json::from_slice::<Value>(&raw) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let seen = (
        v.get("nonce").and_then(Value::as_u64),
        v.get("changes").and_then(Value::as_u64),
    );
    if seen.0 == Some(nonce) && meta.catalog_changes().await.ok() == seen.1 {
        return (StatusCode::OK, Vec::new()).into_response();
    }
    match meta.catalog_snapshot().await {
        Ok((changes, db)) => {
            let mut out = Vec::with_capacity(CATALOG_HEADER + db.len());
            out.extend_from_slice(&nonce.to_be_bytes());
            out.extend_from_slice(&changes.to_be_bytes());
            out.extend_from_slice(&db);
            (StatusCode::OK, out).into_response()
        }
        Err(e) => {
            tracing::warn!(error = %e, "catalog snapshot not produced");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

/// What a follower got asking the leader for an artifact.
enum Fetched {
    Bytes(Vec<u8>),
    /// The leader's artifact store lacks it too (a build-cache bundle): nothing to fetch.
    Absent,
    /// Leader unreachable or failing: retry later.
    Failed,
}

/// Store the `digests` missing here, fetched through `fetch`. Returns those still to retry.
async fn fetch_artifacts<F, Fut>(
    digests: impl IntoIterator<Item = Digest>,
    artifacts: &dyn ArtifactStore,
    fetch: &F,
) -> Vec<Digest>
where
    F: Fn(Digest) -> Fut,
    Fut: Future<Output = Fetched>,
{
    let mut retry = Vec::new();
    for d in digests {
        if artifacts.exists(&d).await.unwrap_or(false) {
            continue;
        }
        let stored = match fetch(d).await {
            Fetched::Absent => {
                tracing::debug!(digest = %d, "artifact not on the leader either");
                continue;
            }
            Fetched::Bytes(bytes) => artifacts.put(bytes::Bytes::from(bytes)).await.ok(),
            Fetched::Failed => None,
        };
        if stored.as_ref() != Some(&d) {
            tracing::debug!(digest = %d, "artifact not fetched from the leader");
            retry.push(d);
        }
    }
    retry
}

/// Follower side of [`CATALOG_PATH`]: apply a changed catalog, fetch the artifacts it references
/// that are missing here, then run `hook`. Returns the new `(nonce, changes)` and the artifacts to
/// fetch again later, or `None` when nothing changed or the catalog was not applied.
async fn apply_catalog<F, Fut>(
    answer: &[u8],
    meta: &SqliteMetaStore,
    artifacts: &dyn ArtifactStore,
    fetch: &F,
    hook: &CatalogHook,
) -> Option<((u64, u64), Vec<Digest>)>
where
    F: Fn(Digest) -> Fut,
    Fut: Future<Output = Fetched>,
{
    if answer.len() <= CATALOG_HEADER {
        return None;
    }
    let nonce = u64::from_be_bytes(answer[..8].try_into().ok()?);
    let changes = u64::from_be_bytes(answer[8..16].try_into().ok()?);
    let digests = match meta.catalog_restore(answer[CATALOG_HEADER..].to_vec()).await {
        Ok(d) => d,
        Err(e) => {
            tracing::warn!(error = %e, "catalog not applied");
            return None;
        }
    };
    let wanted: Vec<Digest> = digests.iter().filter_map(|d| d.parse().ok()).collect();
    let retry = fetch_artifacts(wanted, artifacts, fetch).await;
    hook().await;
    tracing::info!(
        nonce,
        changes,
        artifacts = digests.len(),
        pending = retry.len(),
        "catalog applied"
    );
    Some(((nonce, changes), retry))
}

async fn h_wal(State(c): State<Arc<PeerCtx>>, AxPath(db): AxPath<String>, req: AxRequest) -> axum::response::Response {
    let Some(peer) = req.extensions().get::<PeerSan>().and_then(|s| s.0.clone()) else {
        return StatusCode::FORBIDDEN.into_response();
    };
    let Ok(svc) = db.parse::<ServiceId>() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let authority = c.node.migration_authority();
    let owns = authority
        .placement(svc)
        .map_or_else(|| c.node.is_fenced_leader(), |p| p.primary == c.node.view().node_id);
    if !owns {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let Ok(raw) = axum::body::to_bytes(req.into_body(), 4096).await else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Ok(v) = serde_json::from_slice::<Value>(&raw) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let (Some(applied_epoch), Some(applied_counter)) = (
        v.get("epoch").and_then(Value::as_u64),
        v.get("counter").and_then(Value::as_u64),
    ) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let epoch = c.node.epoch();
    let shipper = c
        .shippers
        .entry((svc, peer))
        .or_insert_with(|| Arc::new(Mutex::new(WalShipper::new(c.data.clone(), svc, epoch))))
        .clone();
    let data = c.data.clone();
    let job = tokio::task::spawn_blocking(move || -> Result<Option<Segment>, ReplicaError> {
        if !data.db_path(svc).exists() {
            return Ok(None);
        }
        let mut s = shipper.lock();
        let lsn = s.lsn();
        // Incremental only while the follower sits exactly where this shipper left off in this epoch.
        if lsn.epoch == epoch && lsn.counter > 0 && applied_epoch == epoch.0 && applied_counter == lsn.counter {
            s.incremental().map(Some)
        } else {
            *s = WalShipper::new(data, svc, epoch);
            s.snapshot().map(Some)
        }
    })
    .await;
    match job {
        Ok(Ok(Some(seg))) => (StatusCode::OK, encode_segment(&seg)).into_response(),
        Ok(Ok(None)) => (StatusCode::OK, Vec::new()).into_response(),
        Ok(Err(e)) => {
            tracing::warn!(service = %svc, error = %e, "wal segment not produced");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}

// ---------------------------------------------------------------------------------------------
// leadership: schedules and the epoch fence

/// What this node may do now: `Some(epoch)` = fire schedules as the owner of `epoch`.
fn sync_leadership(
    adapter: &ClusterAdapter,
    schedules: &ScheduleEngine,
    fence: &EpochFence,
    last: &mut Option<Option<Epoch>>,
) {
    let view = adapter.node.view();
    if let (Some(queue), Some(services)) = (adapter.queue.get(), adapter.services.get()) {
        for service in services.load().keys() {
            queue.set_service_active(*service, adapter.dispatches_service(*service));
        }
    }
    adapter
        .clustered
        .store(view.mode == ClusterMode::Cluster, Ordering::Relaxed);
    let want = match view.mode {
        // Not in a cluster: the node owns everything, as before.
        ClusterMode::Single => Some(Epoch(1)),
        ClusterMode::Cluster => {
            fence.observe(view.epoch);
            Some(adapter.node.epoch())
        }
    };
    if *last == Some(want) {
        return;
    }
    *last = Some(want);
    match want {
        Some(e) => {
            fence.observe(e);
            schedules.arm(e);
        }
        None => schedules.disarm(),
    }
}

/// Arm the schedule engine for the current role. Called once before the engine runs.
pub fn arm_initial(adapter: &ClusterAdapter, schedules: &ScheduleEngine, fence: &EpochFence) {
    sync_leadership(adapter, schedules, fence, &mut None);
}

/// Follow `LeaderChange` events (and re-read on a timer): arm the schedule engine while this node leads,
/// disarm it otherwise, and raise the epoch fence to every epoch seen.
pub async fn run_leadership(adapter: Arc<ClusterAdapter>, schedules: Arc<ScheduleEngine>, fence: Arc<EpochFence>) {
    let mut rx = adapter.node.subscribe();
    let mut last = None;
    let mut resync = tokio::time::interval(LEADERSHIP_RESYNC);
    resync.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            ev = rx.recv() => {
                if matches!(ev, Err(tokio::sync::broadcast::error::RecvError::Closed)) {
                    return;
                }
            }
            _ = resync.tick() => {}
        }
        sync_leadership(&adapter, &schedules, &fence, &mut last);
    }
}

// ---------------------------------------------------------------------------------------------
// replication (follower side)

/// Run `fut` unless a leadership change arrives first (`None`): the caller re-reads its role at once.
// The future is a boxed `dyn Send`: a generic one carrying borrows trips rustc's higher-ranked `Send`
// inference once `run_replication` is spawned.
async fn unless_leadership_changes<T>(
    rx: &mut broadcast::Receiver<LeaderChange>,
    mut fut: std::pin::Pin<Box<dyn Future<Output = T> + Send + '_>>,
) -> Option<T> {
    tokio::select! {
        biased;
        ev = rx.recv() => match ev {
            Err(broadcast::error::RecvError::Closed) => Some(fut.await),
            _ => None,
        },
        out = &mut fut => Some(out),
    }
}

/// Make every replica copy writable again: clear the flag and close the connections opened as a
/// replica (they carry `query_only`), so the first write after a failover succeeds.
async fn step_down(data: &Arc<LocalServiceData>, appliers: &mut HashMap<ServiceId, Arc<Mutex<ReplicaApplier>>>) {
    for (svc, _) in appliers.drain() {
        data.set_replica(svc, false);
        let d = data.clone();
        if let Ok(Err(e)) = tokio::task::spawn_blocking(move || d.release(svc)).await {
            tracing::warn!(service = %svc, error = %e, "replica connections not released");
        }
    }
}

/// What a follower has applied from the current leader.
#[derive(Default)]
struct FollowerState {
    appliers: HashMap<ServiceId, Arc<Mutex<ReplicaApplier>>>,
    /// (leader nonce, leader change counter) of the applied catalog.
    catalog: Option<(u64, u64)>,
    /// Artifacts of the applied catalog not fetched yet.
    missing: Vec<Digest>,
}

/// One full pull: catalog, its missing artifacts, every service's `data.db`. True when all of it is
/// current with the leader as of the moment the pull started.
#[allow(clippy::too_many_arguments)]
async fn pull_once(
    st: &mut FollowerState,
    client: &PeerClient,
    addr: &str,
    data: &Arc<LocalServiceData>,
    services: &Services,
    meta: &SqliteMetaStore,
    artifacts: &dyn ArtifactStore,
    on_catalog: &CatalogHook,
    adapter: &ClusterAdapter,
) -> bool {
    let mut ok = true;
    let body = json!({ "nonce": st.catalog.map(|c| c.0), "changes": st.catalog.map(|c| c.1) })
        .to_string()
        .into_bytes();
    // Owned captures: a future borrowing from the closure is not provably `Send` for `tokio::spawn`.
    let fetch = |d: Digest| {
        let (client, addr) = (client.clone(), addr.to_owned());
        async move {
            let path = BLOB_PATH.replace("{sha256}", &d.hex());
            match client.get_bytes(&addr, &path).await {
                Ok(b) if b.is_empty() && Digest::of(&b) != d => Fetched::Absent,
                Ok(b) => Fetched::Bytes(b),
                Err(_) => Fetched::Failed,
            }
        }
    };
    match client.post_bytes(addr, CATALOG_PATH, body, CATALOG_PULL_TIMEOUT).await {
        Ok(answer) => {
            tracing::debug!(bytes = answer.len(), seen = ?st.catalog, "catalog pulled");
            if answer.len() > CATALOG_HEADER {
                match apply_catalog(&answer, meta, artifacts, &fetch, on_catalog).await {
                    Some((applied, retry)) => {
                        st.catalog = Some(applied);
                        st.missing = retry;
                    }
                    None => ok = false,
                }
            } else if !st.missing.is_empty() {
                st.missing = fetch_artifacts(std::mem::take(&mut st.missing), artifacts, &fetch).await;
            }
        }
        Err(e) => {
            tracing::warn!(error = %e, "catalog pull failed");
            ok = false;
        }
    }
    ok &= st.missing.is_empty();
    let ids: Vec<ServiceId> = services.load().keys().copied().collect();
    let authority = adapter.node.migration_authority();
    let nodes = adapter.node.nodes().await.unwrap_or_default();
    if let Some(metrics) = adapter.metrics.get() {
        let lag = nodes
            .iter()
            .filter_map(|node| node.repl_lag_secs)
            .fold(0.0_f64, f64::max);
        metrics.standby_lag_seconds.set(lag);
    }
    for svc in ids {
        if adapter.migrations.get().is_some_and(|runtime| runtime.manages(svc)) {
            continue;
        }
        if adapter.owns_service(svc) {
            if st.appliers.remove(&svc).is_some() {
                data.set_replica(svc, false);
                let d = data.clone();
                let _ = tokio::task::spawn_blocking(move || d.release(svc)).await;
            }
            continue;
        }
        let source = authority
            .placement(svc)
            .and_then(|p| nodes.iter().find(|n| n.id == p.primary))
            .map_or(addr, |n| n.advertise_addr.as_str());
        let applied = st.appliers.get(&svc).map_or(Lsn::default(), |a| a.lock().applied_lsn());
        let body = json!({ "epoch": applied.epoch.0, "counter": applied.counter })
            .to_string()
            .into_bytes();
        let path = WAL_PATH.replace("{db}", &svc.to_string());
        let bytes = match client.post_bytes(source, &path, body, Duration::from_secs(30)).await {
            Ok(b) => b,
            Err(e) => {
                tracing::debug!(service = %svc, error = %e, "replication pull failed");
                return false;
            }
        };
        if bytes.is_empty() {
            continue;
        }
        let Some(seg) = decode_segment(&bytes) else {
            tracing::warn!(service = %svc, "malformed replication segment");
            ok = false;
            continue;
        };
        let applier = st
            .appliers
            .entry(svc)
            .or_insert_with(|| Arc::new(Mutex::new(ReplicaApplier::new(data.clone(), svc))))
            .clone();
        match tokio::task::spawn_blocking(move || applier.lock().apply(seg)).await {
            Ok(Ok(())) => {
                adapter
                    .synced
                    .insert(svc, (Instant::now(), authority.placement(svc).map_or(0, |p| p.gen)));
                if authority
                    .placement(svc)
                    .is_some_and(|p| p.standbys.contains(&adapter.node_id))
                    && !adapter.is_warm.get().is_some_and(|ready| ready(svc))
                {
                    if let Some(hooks) = adapter.migrations.get().and_then(|runtime| runtime.hooks.get()) {
                        if let Err(error) = (hooks.warm)(svc).await {
                            tracing::debug!(service = %svc, error = %error, "standby warm floor unavailable");
                        }
                    }
                }
            }
            // The next pull reports the stale position and the leader answers with a snapshot.
            Ok(Err(ReplicaError::Gap { .. })) => {
                tracing::debug!(service = %svc, "replication gap, resyncing");
                ok = false;
            }
            Ok(Err(e)) => {
                tracing::warn!(service = %svc, error = %e, "replication segment refused");
                ok = false;
            }
            Err(_) => ok = false,
        }
    }
    ok
}

/// While this node follows: pull the control catalog (`meta.db`, plus the artifacts it references) and
/// every service's `data.db` from the leader and apply them, each time the leader's sync poll reports a
/// catalog change and at least every [`SYNC_HOLD`]. Any leadership change interrupts the wait; on
/// leading, the copies become writable again at once.
pub async fn run_replication(
    adapter: Arc<ClusterAdapter>,
    data: Arc<LocalServiceData>,
    services: Services,
    meta: Arc<SqliteMetaStore>,
    artifacts: Arc<dyn ArtifactStore>,
    on_catalog: CatalogHook,
) {
    let mut st = FollowerState::default();
    let mut leadership = adapter.node.subscribe();
    // The leader's (nonce, generation) as of the last sync answer.
    let mut sync: Option<(u64, u64)> = None;
    let mut tick = tokio::time::interval(REPLICATION_INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        if !adapter.is_member() {
            step_down(&data, &mut st.appliers).await;
            sync = None;
            unless_leadership_changes(&mut leadership, Box::pin(tick.tick())).await;
            continue;
        }
        // Witnesses hold no data.
        let witness = adapter
            .node
            .nodes()
            .await
            .ok()
            .and_then(|n| n.into_iter().find(|n| n.id == adapter.node_id))
            .is_some_and(|n| n.role == NodeRole::Witness);
        if witness {
            unless_leadership_changes(&mut leadership, Box::pin(tick.tick())).await;
            continue;
        }
        let (Some(addr), Some(client)) = (adapter.node.leader_addr(), adapter.node.peer_client()) else {
            unless_leadership_changes(&mut leadership, Box::pin(tick.tick())).await;
            continue;
        };
        let pull = pull_once(
            &mut st,
            &client,
            &addr,
            &data,
            &services,
            &meta,
            artifacts.as_ref(),
            &on_catalog,
            &adapter,
        );
        let Some(ok) = unless_leadership_changes(&mut leadership, Box::pin(pull)).await else {
            continue;
        };
        if !ok {
            sync = None;
            unless_leadership_changes(&mut leadership, Box::pin(tick.tick())).await;
            continue;
        }
        // Acknowledge the generation this pull covered, then hold until the next change.
        let body = json!({ "nonce": sync.map(|s| s.0), "seen": sync.map(|s| s.1), "acked": sync.map(|s| s.1) })
            .to_string()
            .into_bytes();
        let poll = client.post_bytes(&addr, SYNC_PATH, body, SYNC_HOLD + CATALOG_PULL_TIMEOUT);
        match unless_leadership_changes(&mut leadership, Box::pin(poll)).await {
            None => {}
            Some(Ok(a)) if a.len() == 16 => {
                sync = Some((
                    u64::from_be_bytes(a[..8].try_into().unwrap_or_default()),
                    u64::from_be_bytes(a[8..].try_into().unwrap_or_default()),
                ));
            }
            Some(_) => {
                sync = None;
                unless_leadership_changes(&mut leadership, Box::pin(tick.tick())).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    async fn slugs(m: &SqliteMetaStore) -> Vec<String> {
        use rt_store::{MetaStore, PageReq, ServiceFilter, TenantScope};
        let page = m
            .list_services(
                TenantScope::Operator,
                ServiceFilter::default(),
                PageReq {
                    limit: 100,
                    cursor: None,
                },
            )
            .await
            .expect("list services");
        let mut s: Vec<String> = page.items.into_iter().map(|s| s.slug).collect();
        s.sort();
        s
    }

    fn catalog_req(seen: Option<(u64, u64)>) -> AxRequest {
        let body = json!({ "nonce": seen.map(|s| s.0), "changes": seen.map(|s| s.1) }).to_string();
        AxRequest::builder()
            .uri(CATALOG_PATH)
            .body(Body::from(body))
            .expect("request")
    }

    /// Leader answers its catalog; the follower applies it, fetches the deployed artifact it lacks and
    /// reloads its tables: its services list then matches the leader's. An unchanged catalog is empty.
    #[tokio::test]
    async fn follower_learns_leader_catalog_and_artifacts() {
        use rt_store::{LocalArtifactStore, MetaStore, TenantScope};
        use rt_types::{CompileMode, NewService, NewTenant, NewVersion, RuntimeKind, ServiceConfig};
        let dir = tempfile::tempdir().expect("tempdir");
        let leader = SqliteMetaStore::open(&dir.path().join("l.db")).expect("leader meta");
        let follower = SqliteMetaStore::open(&dir.path().join("f.db")).expect("follower meta");
        let leader_art: Arc<dyn ArtifactStore> = LocalArtifactStore::open(&dir.path().join("la")).expect("art");
        let follower_art: Arc<dyn ArtifactStore> = LocalArtifactStore::open(&dir.path().join("fa")).expect("art");

        let t = leader
            .create_tenant(NewTenant {
                name: "acme".into(),
                plan: "free".into(),
                overrides: None,
            })
            .await
            .expect("tenant");
        let svc = leader
            .create_service(
                TenantScope::Tenant(t.id),
                t.id,
                NewService {
                    slug: "app".into(),
                    runtime: RuntimeKind::Deno,
                    name: None,
                    profile: None,
                    environment: rt_types::DEFAULT_ENVIRONMENT.into(),
                    project: rt_types::DEFAULT_PROJECT.into(),
                    config: ServiceConfig::default(),
                },
            )
            .await
            .expect("service");
        let source = leader_art
            .put(Bytes::from_static(b"export default {}"))
            .await
            .expect("put");
        leader
            .add_version(
                svc.id,
                NewVersion {
                    source_digest: source,
                    compile: CompileMode::Lazy,
                },
            )
            .await
            .expect("version");
        assert!(slugs(&follower).await.is_empty());

        let resp = catalog_answer(&leader, 42, catalog_req(None)).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let answer = axum::body::to_bytes(resp.into_body(), usize::MAX).await.expect("body");
        let reloads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hook: CatalogHook = {
            let reloads = reloads.clone();
            Arc::new(move || {
                reloads.fetch_add(1, Ordering::Relaxed);
                Box::pin(async {})
            })
        };
        let fetch = leader_blobs(leader_art.clone());
        let (applied, retry) = apply_catalog(&answer, &follower, follower_art.as_ref(), &fetch, &hook)
            .await
            .expect("applied");
        assert!(retry.is_empty());
        assert_eq!(applied.0, 42);
        assert_eq!(slugs(&follower).await, slugs(&leader).await);
        assert_eq!(slugs(&follower).await, vec!["app".to_string()]);
        assert_eq!(
            follower_art.get(&source).await.expect("artifact fetched"),
            Bytes::from_static(b"export default {}")
        );
        assert_eq!(reloads.load(Ordering::Relaxed), 1);

        // A service deployed after the first pull reaches the follower on the next pull, promptly.
        leader
            .create_service(
                TenantScope::Tenant(t.id),
                t.id,
                NewService {
                    slug: "later".into(),
                    runtime: RuntimeKind::Deno,
                    name: None,
                    profile: None,
                    environment: rt_types::DEFAULT_ENVIRONMENT.into(),
                    project: rt_types::DEFAULT_PROJECT.into(),
                    config: ServiceConfig::default(),
                },
            )
            .await
            .expect("later service");
        let resp = tokio::time::timeout(
            Duration::from_secs(2),
            catalog_answer(&leader, 42, catalog_req(Some(applied))),
        )
        .await
        .expect("second pull answered promptly");
        let answer = axum::body::to_bytes(resp.into_body(), usize::MAX).await.expect("body");
        let (applied, _) = apply_catalog(&answer, &follower, follower_art.as_ref(), &fetch, &hook)
            .await
            .expect("second catalog applied");
        assert_eq!(slugs(&follower).await, vec!["app".to_string(), "later".to_string()]);
        assert_eq!(reloads.load(Ordering::Relaxed), 2);

        // Nothing changed since: an empty answer, nothing applied again.
        let resp = tokio::time::timeout(
            Duration::from_secs(2),
            catalog_answer(&leader, 42, catalog_req(Some(applied))),
        )
        .await
        .expect("third pull answered promptly");
        let answer = axum::body::to_bytes(resp.into_body(), usize::MAX).await.expect("body");
        assert!(answer.is_empty());
        let none = |_: Digest| async { Fetched::Failed };
        assert!(apply_catalog(&answer, &follower, follower_art.as_ref(), &none, &hook)
            .await
            .is_none());
        assert_eq!(reloads.load(Ordering::Relaxed), 2);
        // A restarted leader (new nonce) answers the full catalog again.
        let resp = catalog_answer(&leader, 43, catalog_req(Some(applied))).await;
        let answer = axum::body::to_bytes(resp.into_body(), usize::MAX).await.expect("body");
        assert!(answer.len() > CATALOG_HEADER);
    }

    /// The leader's `/blob` answer as the follower sees it.
    fn leader_blobs(
        art: Arc<dyn ArtifactStore>,
    ) -> impl Fn(Digest) -> std::pin::Pin<Box<dyn Future<Output = Fetched> + Send>> {
        move |d: Digest| {
            let art = art.clone();
            Box::pin(async move {
                match art.get(&d).await {
                    Ok(b) => Fetched::Bytes(b.to_vec()),
                    Err(_) => Fetched::Absent,
                }
            })
        }
    }

    async fn deploy(leader: &SqliteMetaStore, art: &Arc<dyn ArtifactStore>, slug: &str) -> (ServiceId, Digest) {
        use rt_store::{MetaStore, TenantScope};
        use rt_types::{CompileMode, NewService, NewTenant, NewVersion, RuntimeKind, ServiceConfig};
        let t = leader
            .create_tenant(NewTenant {
                name: format!("t-{slug}"),
                plan: "free".into(),
                overrides: None,
            })
            .await
            .expect("tenant");
        let svc = leader
            .create_service(
                TenantScope::Tenant(t.id),
                t.id,
                NewService {
                    slug: slug.into(),
                    runtime: RuntimeKind::Deno,
                    name: None,
                    profile: None,
                    environment: rt_types::DEFAULT_ENVIRONMENT.into(),
                    project: rt_types::DEFAULT_PROJECT.into(),
                    config: ServiceConfig::default(),
                },
            )
            .await
            .expect("service");
        let source = art
            .put(Bytes::from(format!("export default {{}} // {slug}")))
            .await
            .expect("put");
        leader
            .add_version(
                svc.id,
                NewVersion {
                    source_digest: source,
                    compile: CompileMode::Lazy,
                },
            )
            .await
            .expect("version");
        (svc.id, source)
    }

    /// A version's bundle lives in the leader's build cache, not its artifact store: the follower
    /// cannot fetch it and must not count the catalog as unapplied (it was restored again every tick).
    /// An artifact whose fetch failed is kept for a retry, without restoring the catalog again.
    #[tokio::test]
    async fn catalog_applies_once_despite_unfetchable_bundle() {
        use rt_store::{LocalArtifactStore, MetaStore};
        let dir = tempfile::tempdir().expect("tempdir");
        let leader = SqliteMetaStore::open(&dir.path().join("l.db")).expect("leader meta");
        let follower = SqliteMetaStore::open(&dir.path().join("f.db")).expect("follower meta");
        let leader_art: Arc<dyn ArtifactStore> = LocalArtifactStore::open(&dir.path().join("la")).expect("art");
        let follower_art: Arc<dyn ArtifactStore> = LocalArtifactStore::open(&dir.path().join("fa")).expect("art");
        let (svc, source) = deploy(&leader, &leader_art, "app").await;
        let v = leader.list_versions(svc).await.expect("versions")[0].number;
        leader
            .set_bundle_digest(svc, v, Digest::of(b"bundle in the build cache"))
            .await
            .expect("bundle");
        let hook: CatalogHook = Arc::new(|| Box::pin(async {}));

        let resp = catalog_answer(&leader, 7, catalog_req(None)).await;
        let answer = axum::body::to_bytes(resp.into_body(), usize::MAX).await.expect("body");
        let fetch = leader_blobs(leader_art.clone());
        let (applied, retry) = apply_catalog(&answer, &follower, follower_art.as_ref(), &fetch, &hook)
            .await
            .expect("catalog counts as applied");
        assert!(retry.is_empty(), "nothing left to fetch: {retry:?}");
        assert!(follower_art.exists(&source).await.expect("exists"));
        let resp = catalog_answer(&leader, 7, catalog_req(Some(applied))).await;
        assert!(axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("body")
            .is_empty());

        // Leader unreachable while fetching: catalog applied, the source kept for a retry.
        let follower2 = SqliteMetaStore::open(&dir.path().join("f2.db")).expect("meta");
        let art2: Arc<dyn ArtifactStore> = LocalArtifactStore::open(&dir.path().join("fa2")).expect("art");
        let down = |_: Digest| async { Fetched::Failed };
        let (_, retry) = apply_catalog(&answer, &follower2, art2.as_ref(), &down, &hook)
            .await
            .expect("applied");
        // Both the source and the (unknowable-as-absent) bundle are kept; the retry drops the bundle.
        assert!(retry.contains(&source) && retry.len() == 2, "{retry:?}");
        assert!(fetch_artifacts(retry, art2.as_ref(), &fetch).await.is_empty());
        assert!(art2.exists(&source).await.expect("exists"));
    }

    /// A node that becomes leader must stop waiting for its replication tick at once.
    #[tokio::test]
    async fn leadership_change_interrupts_the_replication_wait() {
        let (tx, mut rx) = broadcast::channel(4);
        let waiting = tokio::spawn(async move {
            unless_leadership_changes(&mut rx, Box::pin(tokio::time::sleep(Duration::from_secs(30)))).await
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        tx.send(LeaderChange {
            leader_id: Some("me".into()),
            epoch: Epoch(2),
            term: 3,
        })
        .expect("send");
        let out = tokio::time::timeout(Duration::from_millis(500), waiting)
            .await
            .expect("interrupted promptly")
            .expect("task");
        assert!(out.is_none());
        let (_tx, mut rx) = broadcast::channel::<LeaderChange>(4);
        assert_eq!(unless_leadership_changes(&mut rx, Box::pin(async { 5 })).await, Some(5));
    }

    fn barrier_app(sync: Arc<ReplicationSync>) -> Router {
        let meta = sync.meta.clone();
        Router::new()
            .route(
                "/v1/tenants",
                post(move || {
                    let meta = meta.clone();
                    async move {
                        use rt_store::MetaStore;
                        meta.create_tenant(rt_types::NewTenant {
                            name: "x".into(),
                            plan: "free".into(),
                            overrides: None,
                        })
                        .await
                        .expect("tenant");
                        StatusCode::CREATED
                    }
                }),
            )
            .layer(axum::middleware::from_fn_with_state(sync, replication_barrier))
    }

    fn post_tenant() -> AxRequest {
        AxRequest::builder()
            .method("POST")
            .uri("/v1/tenants")
            .body(Body::empty())
            .expect("req")
    }

    /// Single node (or a leader nobody pulls from): a catalog write is not delayed at all.
    #[tokio::test]
    async fn barrier_adds_no_latency_without_followers() {
        let dir = tempfile::tempdir().expect("tempdir");
        let meta = SqliteMetaStore::open(&dir.path().join("m.db")).expect("meta");
        let sync = Arc::new(ReplicationSync::with_leader(Box::new(|| true), meta));
        let started = Instant::now();
        let resp = barrier_app(sync).oneshot(post_tenant()).await.expect("resp");
        assert_eq!(resp.status(), StatusCode::CREATED);
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "{:?}",
            started.elapsed()
        );
    }

    /// A deploy acknowledged on the leader was pulled by a follower first: the write wakes the
    /// follower's poll, and its response waits until the follower acknowledges that generation.
    /// Without an acknowledgement it still succeeds after `ACK_TIMEOUT`.
    #[tokio::test]
    async fn catalog_write_waits_for_a_follower_ack() {
        let dir = tempfile::tempdir().expect("tempdir");
        let meta = SqliteMetaStore::open(&dir.path().join("m.db")).expect("meta");
        let sync = Arc::new(ReplicationSync::with_leader(Box::new(|| true), meta));
        let parse = |a: Vec<u8>| {
            (
                u64::from_be_bytes(a[..8].try_into().unwrap()),
                u64::from_be_bytes(a[8..].try_into().unwrap()),
            )
        };
        // The follower's first poll: unknown nonce, answered at once.
        let (nonce, g0) = parse(sync.poll(&json!({})).await);
        // Its next poll parks until a change.
        let parked = {
            let sync = sync.clone();
            tokio::spawn(async move { sync.poll(&json!({ "nonce": nonce, "seen": g0, "acked": g0 })).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        let write = tokio::spawn(barrier_app(sync.clone()).oneshot(post_tenant()));
        let (_, g1) = parse(
            tokio::time::timeout(Duration::from_secs(1), parked)
                .await
                .expect("the write woke the follower")
                .expect("task"),
        );
        assert!(g1 > g0);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!write.is_finished(), "answered before any follower pulled the change");
        // Follower pulled; its next poll acknowledges g1.
        let ack = {
            let sync = sync.clone();
            tokio::spawn(async move { sync.poll(&json!({ "nonce": nonce, "seen": g1, "acked": g1 })).await })
        };
        let resp = tokio::time::timeout(Duration::from_millis(500), write)
            .await
            .expect("answered once acknowledged")
            .expect("task")
            .expect("resp");
        assert_eq!(resp.status(), StatusCode::CREATED);
        ack.abort();

        // A follower that never acknowledges: success after the bounded wait.
        let started = Instant::now();
        let resp = barrier_app(sync.clone()).oneshot(post_tenant()).await.expect("resp");
        assert_eq!(resp.status(), StatusCode::CREATED);
        assert!(started.elapsed() >= ACK_TIMEOUT && started.elapsed() < ACK_TIMEOUT + Duration::from_secs(1));
    }

    fn seg(kind: SegmentKind, pages: Vec<(u32, Vec<u8>)>) -> Segment {
        Segment {
            kind,
            epoch: Epoch(7),
            from: 3,
            to: 9,
            page_size: 4,
            page_count: 12,
            pages,
        }
    }

    #[test]
    fn segment_round_trips_both_kinds() {
        for kind in [SegmentKind::Snapshot, SegmentKind::Incremental] {
            let s = seg(kind, vec![(1, vec![1, 2, 3, 4]), (5, vec![9, 9, 9, 9])]);
            let back = decode_segment(&encode_segment(&s)).expect("decodes");
            assert_eq!(std::mem::discriminant(&back.kind), std::mem::discriminant(&s.kind));
            assert_eq!(back.epoch.0, 7);
            assert_eq!((back.from, back.to, back.page_size, back.page_count), (3, 9, 4, 12));
            assert_eq!(back.pages, s.pages);
        }
    }

    #[test]
    fn segment_decode_rejects_malformed_input() {
        let good = encode_segment(&seg(SegmentKind::Incremental, vec![(1, vec![1, 2, 3, 4])]));
        // truncated at every length
        for n in 0..good.len() {
            assert!(decode_segment(&good[..n]).is_none(), "len {n}");
        }
        // trailing garbage
        let mut extra = good.clone();
        extra.push(0);
        assert!(decode_segment(&extra).is_none());
        // unknown kind
        let mut bad = good;
        bad[0] = 2;
        assert!(decode_segment(&bad).is_none());
    }

    #[tokio::test]
    async fn forward_streams_response_before_leader_finishes() {
        use futures_util::{stream, StreamExt};
        let (release, held) = tokio::sync::oneshot::channel::<()>();
        let held = Arc::new(Mutex::new(Some(held)));
        let leader = Router::new().route(
            "/events",
            get(move || {
                let held = held.lock().take().unwrap();
                async move {
                    (
                        [("content-type", "text/event-stream")],
                        Body::from_stream(
                            stream::once(async { Ok::<_, std::io::Error>(Bytes::from_static(b"data: first\n\n")) })
                                .chain(stream::once(async move {
                                    let _ = held.await;
                                    Ok::<_, std::io::Error>(Bytes::from_static(b"data: last\n\n"))
                                })),
                        ),
                    )
                }
            }),
        );
        let (addr, peer, follower) = test_forwarder(leader).await;
        let response = tokio::time::timeout(Duration::from_secs(2), reqwest::get(format!("http://{addr}/events")))
            .await
            .expect("response headers must not wait for stream EOF")
            .unwrap();
        let mut stream = response.bytes_stream();
        let first = tokio::time::timeout(Duration::from_secs(2), async {
            let mut event = Vec::new();
            while !event.ends_with(b"\n\n") {
                event.extend_from_slice(&stream.next().await.unwrap().unwrap());
            }
            event
        })
        .await
        .expect("first event must not wait for EOF");
        assert_eq!(first, b"data: first\n\n");
        release.send(()).unwrap();
        let mut last = Vec::new();
        while let Some(chunk) = stream.next().await {
            last.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(last, b"data: last\n\n");
        peer.abort();
        follower.abort();
    }

    async fn test_forwarder(leader: Router) -> (SocketAddr, tokio::task::JoinHandle<()>, tokio::task::JoinHandle<()>) {
        let peer = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr = peer.local_addr().unwrap();
        // The same wildcard route as `peer_routes`, so the leader sees what `h_forward` hands it.
        let peer_app = Router::new().route(
            &format!("{FORWARD_PATH}/{{*path}}"),
            any(move |req: AxRequest| {
                let leader = leader.clone();
                async move { leader.oneshot(unpack_forward(req).unwrap()).await.unwrap() }
            }),
        );
        let peer_task = tokio::spawn(async move {
            axum::serve(peer, peer_app).await.unwrap();
        });
        let follower = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = follower.local_addr().unwrap();
        let app = Router::new().fallback(move |req: AxRequest| async move {
            let io = tokio::net::TcpStream::connect(peer_addr).await.unwrap();
            forward_connection(io, &peer_addr.to_string(), req).await.unwrap()
        });
        let follower_task = tokio::spawn(async move {
            axum::serve(follower, app).await.unwrap();
        });
        (addr, peer_task, follower_task)
    }

    /// Regression (OCI bench): a version upload forwarded by a follower hit the leader with the
    /// forward route's `{*path}` parameter still attached and failed with a 500 in `Path`.
    #[tokio::test]
    async fn forwarded_request_extracts_only_the_leader_routes_path_params() {
        let leader = Router::new().route(
            "/v1/services/{id}/versions",
            post(|AxPath(id): AxPath<String>| async move { id }),
        );
        let (addr, peer, follower) = test_forwarder(leader).await;
        let resp = reqwest::Client::new()
            .post(format!("http://{addr}/v1/services/svc_1/versions?activate=1"))
            .body("x")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        assert_eq!(resp.text().await.unwrap(), "svc_1");
        peer.abort();
        follower.abort();
    }

    #[tokio::test]
    async fn large_upload_reaches_leader_before_upload_finishes() {
        use futures_util::{stream, StreamExt};
        let (seen, received) = tokio::sync::oneshot::channel();
        let seen = Arc::new(Mutex::new(Some(seen)));
        let leader = Router::new().route(
            "/upload",
            post(move |req: AxRequest| {
                let seen = seen.lock().take().unwrap();
                async move {
                    let mut body = req.into_body().into_data_stream();
                    let first = body.next().await.unwrap().unwrap();
                    seen.send(()).unwrap();
                    let mut count = first.len();
                    while let Some(chunk) = body.next().await {
                        count += chunk.unwrap().len();
                    }
                    count.to_string()
                }
            }),
        );
        let (addr, peer, follower) = test_forwarder(leader).await;
        let (release, held) = tokio::sync::oneshot::channel();
        // More than the former 32 MiB limit, without allocating the whole upload.
        let chunks = stream::once(async { Ok::<_, std::io::Error>(Bytes::from_static(b"first")) })
            .chain(stream::once(async move {
                held.await.unwrap();
                Ok::<_, std::io::Error>(Bytes::new())
            }))
            .chain(stream::iter(
                (0..513).map(|_| Ok::<_, std::io::Error>(Bytes::from(vec![7; 65536]))),
            ));
        let request = reqwest::Client::new()
            .post(format!("http://{addr}/upload"))
            .body(reqwest::Body::wrap_stream(chunks));
        let upload = tokio::spawn(async move { request.send().await.unwrap().text().await.unwrap() });
        tokio::time::timeout(Duration::from_secs(2), received)
            .await
            .expect("leader must see data before request EOF")
            .unwrap();
        release.send(()).unwrap();
        assert_eq!(upload.await.unwrap(), (5 + 513 * 65536usize).to_string());
        peer.abort();
        follower.abort();
    }

    #[tokio::test]
    async fn websocket_echo_crosses_forwarder() {
        use futures_util::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::{handshake::derive_accept_key, protocol::Role, Message};
        let leader = Router::new().route(
            "/socket",
            get(|mut req: AxRequest| async move {
                let accept = derive_accept_key(req.headers()["sec-websocket-key"].as_bytes());
                let upgraded = hyper::upgrade::on(&mut req);
                tokio::spawn(async move {
                    let io = hyper_util::rt::TokioIo::new(upgraded.await.unwrap());
                    let mut socket = tokio_tungstenite::WebSocketStream::from_raw_socket(io, Role::Server, None).await;
                    if let Some(Ok(message)) = socket.next().await {
                        socket.send(message).await.unwrap();
                    }
                });
                Response::builder()
                    .status(StatusCode::SWITCHING_PROTOCOLS)
                    .header("connection", "upgrade")
                    .header("upgrade", "websocket")
                    .header("sec-websocket-accept", accept)
                    .body(Body::empty())
                    .unwrap()
            }),
        );
        let (addr, peer, follower) = test_forwarder(leader).await;
        let (mut socket, _) = tokio::time::timeout(
            Duration::from_secs(2),
            tokio_tungstenite::connect_async(format!("ws://{addr}/socket")),
        )
        .await
        .expect("upgrade must complete through the hop")
        .unwrap();
        socket.send(Message::Text("hello".into())).await.unwrap();
        let echoed = tokio::time::timeout(Duration::from_secs(2), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(echoed, Message::Text("hello".into()));
        peer.abort();
        follower.abort();
    }

    #[test]
    fn forward_preserves_auth_and_strips_connection_nominated_headers() {
        let mut req = axum::http::Request::builder()
            .uri("/v1/services?x=1")
            .header("authorization", "Bearer operator")
            .header("connection", "x-private, keep-alive, x-rt-hop")
            .header("x-private", "secret")
            .header("x-rt-hop", "follower")
            .body(Body::empty())
            .unwrap();
        pack_forward(&mut req, "localhost").unwrap();
        let out = unpack_forward(req).unwrap();
        assert_eq!(out.uri(), "/v1/services?x=1");
        assert_eq!(out.headers()["authorization"], "Bearer operator");
        assert_eq!(out.headers()["x-rt-hop"], "follower");
        assert!(!out.headers().contains_key("x-private"));
        assert!(out.extensions().get::<PeerChannel>().is_some());
    }

    async fn single() -> (ClusterAdapter, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let cfg = rt_config::ClusterConfig::default();
        let node = ClusterNode::open(dir.path(), &cfg).await.unwrap();
        (ClusterAdapter::new(node, dir.path(), "127.0.0.1:0"), dir)
    }

    #[tokio::test]
    async fn freezing_stops_real_queue_and_delayed_leases_until_authorized_resume() {
        use rt_store::{DelayedStore, NewDelayed, NewMessage, QueueStore, SqliteQueueStore};
        let (adapter, dir) = single().await;
        let service = ServiceId::new();
        let queue = SqliteQueueStore::open(&dir.path().join("queue.db"), 3).unwrap();
        queue
            .enqueue(service, NewMessage::new(bytes::Bytes::from_static(b"queued")))
            .await
            .unwrap();
        DelayedStore::put(
            &*queue,
            service,
            NewDelayed {
                id: "migroute-test-due".into(),
                run_at_ms: 1,
                payload: bytes::Bytes::from_static(b"{}"),
            },
        )
        .await
        .unwrap();
        adapter.queue.set(queue.clone()).ok().unwrap();
        adapter
            .migration_freeze(service, 0, Duration::from_millis(50), Duration::from_millis(5))
            .await
            .unwrap();
        assert!(!adapter.dispatches_service(service));
        assert!(QueueStore::lease(&*queue, service, 1, Duration::from_secs(10))
            .await
            .unwrap()
            .is_empty());
        assert!(DelayedStore::lease(&*queue, 10, Duration::from_secs(10), 1)
            .await
            .unwrap()
            .is_empty());
        adapter.migration_resume(service, 0).await.unwrap();
        assert!(adapter.dispatches_service(service));
        assert_eq!(
            QueueStore::lease(&*queue, service, 1, Duration::from_secs(10))
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            DelayedStore::lease(&*queue, 10, Duration::from_secs(10), 1)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn migration_hold_blocks_admission_and_release_fences_old_generation() {
        let (adapter, _dir) = single().await;
        let service = ServiceId::new();
        adapter
            .migration_freeze(service, 0, Duration::from_millis(100), Duration::from_millis(10))
            .await
            .unwrap();
        let error = adapter
            .admit_service(service)
            .await
            .err()
            .expect("frozen admission must time out");
        assert_eq!(error.status, 503);
        adapter.migration_resume(service, 0).await.unwrap();
        let permit = adapter.admit_service(service).await.unwrap();
        drop(permit);
        adapter.migration_release(service, 0).await.unwrap();
        assert!(adapter.admit_service(service).await.is_err());
        assert!(adapter.migration_resume(service, 0).await.is_err());
    }

    #[tokio::test]
    async fn single_mode_acts_as_leader_without_identity() {
        let (a, _d) = single().await;
        assert!(!a.is_member());
        assert!(a.is_leader());
        assert!(a.is_fenced_leader());
        assert_eq!(a.node_id(), None);
    }

    /// The peer listener's routes on a node that does not lead: `/blob` answers what the store
    /// holds (204 for an artifact it lacks), the replication routes refuse an unauthenticated peer
    /// (403) and a non-leader (503), and `/forward` reaches the control or the public router.
    #[tokio::test]
    async fn peer_routes_answer_blobs_and_guard_replication() {
        use rt_store::LocalArtifactStore;
        let (a, dir) = single().await;
        let meta = SqliteMetaStore::open(&dir.path().join("m.db")).expect("meta");
        let artifacts: Arc<dyn ArtifactStore> = LocalArtifactStore::open(&dir.path().join("art")).expect("art");
        let data = LocalServiceData::open(rt_store::DataConfig::new(dir.path().join("data"))).expect("data");
        let sync = Arc::new(ReplicationSync::with_leader(Box::new(|| false), meta.clone()));
        let control = Router::new().route("/v1/ping", get(|| async { "control" }));
        let public = Router::new().route("/hello", get(|| async { "public" }));
        let app = peer_routes(a.node.clone(), data, artifacts.clone(), meta, sync, public, control);
        let send = |method: &str, uri: String, san: Option<&str>, body: &'static str| {
            let mut req = AxRequest::builder()
                .method(method)
                .uri(uri)
                .body(Body::from(body))
                .expect("req");
            if let Some(s) = san {
                req.extensions_mut().insert(PeerSan(Some(s.to_string())));
            }
            let app = app.clone();
            async move {
                let resp = app.oneshot(req).await.expect("resp");
                let status = resp.status();
                let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.expect("body");
                (status, body)
            }
        };

        let stored = artifacts.put(Bytes::from_static(b"wasm bytes")).await.expect("put");
        let blob = |d: &Digest| BLOB_PATH.replace("{sha256}", &d.hex());
        let (s, b) = send("GET", blob(&stored), None, "").await;
        assert_eq!((s, &b[..]), (StatusCode::OK, &b"wasm bytes"[..]));
        let (s, b) = send("GET", blob(&Digest::of(b"absent")), None, "").await;
        assert_eq!(s, StatusCode::NO_CONTENT);
        assert!(b.is_empty());
        let (s, _) = send("GET", BLOB_PATH.replace("{sha256}", "not-hex"), None, "").await;
        assert_eq!(s, StatusCode::BAD_REQUEST);

        let wal = WAL_PATH.replace("{db}", &ServiceId::new().to_string());
        for path in [wal.as_str(), SYNC_PATH, CATALOG_PATH] {
            let (s, _) = send("POST", path.to_string(), None, "{}").await;
            assert_eq!(s, StatusCode::FORBIDDEN, "{path} without a peer certificate");
            let (s, _) = send("POST", path.to_string(), Some("node-b"), "{}").await;
            assert_eq!(s, StatusCode::SERVICE_UNAVAILABLE, "{path} on a non-leader");
        }

        let (s, b) = send("GET", format!("{FORWARD_PATH}/v1/ping"), None, "").await;
        assert_eq!((s, &b[..]), (StatusCode::OK, &b"control"[..]));
        let (s, b) = send("GET", format!("{FORWARD_PATH}/hello"), None, "").await;
        assert_eq!((s, &b[..]), (StatusCode::OK, &b"public"[..]));
    }

    /// Malformed catalog polls are refused; a catalog answer that does not restore is not applied.
    #[tokio::test]
    async fn malformed_catalog_traffic_is_refused() {
        use rt_store::LocalArtifactStore;
        let dir = tempfile::tempdir().expect("tempdir");
        let meta = SqliteMetaStore::open(&dir.path().join("m.db")).expect("meta");
        let req = AxRequest::builder()
            .uri(CATALOG_PATH)
            .body(Body::from("not json"))
            .expect("req");
        assert_eq!(catalog_answer(&meta, 1, req).await.status(), StatusCode::BAD_REQUEST);

        let art: Arc<dyn ArtifactStore> = LocalArtifactStore::open(&dir.path().join("a")).expect("art");
        let hook: CatalogHook = Arc::new(|| Box::pin(async {}));
        let none = |_: Digest| async { Fetched::Failed };
        let mut answer = vec![0u8; CATALOG_HEADER];
        answer.extend_from_slice(b"this is not a sqlite database");
        assert!(apply_catalog(&answer, &meta, art.as_ref(), &none, &hook)
            .await
            .is_none());
    }

    #[tokio::test]
    async fn forward_without_leader_is_503() {
        let (a, _d) = single().await;
        let req = axum::http::Request::builder().uri("/x").body(Body::empty()).unwrap();
        let err = a.forward(req).await.unwrap_err();
        assert_eq!(err.status, 503);
        assert_eq!(err.code, "not_leader");
    }

    /// The real replication loop on a node outside any cluster holds no data and makes no copy
    /// read-only; it keeps waiting until it is stopped.
    #[tokio::test]
    async fn replication_idles_outside_a_cluster() {
        use rt_store::LocalArtifactStore;
        let (a, dir) = single().await;
        let meta = SqliteMetaStore::open(&dir.path().join("m.db")).expect("meta");
        let artifacts: Arc<dyn ArtifactStore> = LocalArtifactStore::open(&dir.path().join("art")).expect("art");
        let data = LocalServiceData::open(rt_store::DataConfig::new(dir.path().join("data"))).expect("data");
        let reloads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hook: CatalogHook = {
            let reloads = reloads.clone();
            Arc::new(move || {
                reloads.fetch_add(1, Ordering::Relaxed);
                Box::pin(async {})
            })
        };
        let task = tokio::spawn(run_replication(
            Arc::new(a),
            data,
            Services::default(),
            meta,
            artifacts,
            hook,
        ));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!task.is_finished());
        assert_eq!(
            reloads.load(Ordering::Relaxed),
            0,
            "no catalog pulled outside a cluster"
        );
        task.abort();
    }

    #[tokio::test]
    async fn api_err_maps_every_error_to_status_and_code() {
        let (a, _d) = single().await;
        let cases: Vec<(ClusterError, u16, &str)> = vec![
            (ClusterError::Invalid("x".into()), 422, "validation_failed"),
            (ClusterError::ConfirmMismatch, 422, "confirmation_mismatch"),
            (ClusterError::NotEnabled, 409, "cluster_not_enabled"),
            (ClusterError::AlreadyMember, 409, "cluster_already_member"),
            (ClusterError::Protocol(2), 409, "cluster_protocol_mismatch"),
            (ClusterError::TokenMalformed, 400, "join_token_malformed"),
            (ClusterError::TokenExpired, 400, "join_token_expired"),
            (ClusterError::TokenRejected, 400, "join_token_rejected"),
            (ClusterError::CaMismatch, 400, "cluster_ca_mismatch"),
            (ClusterError::Unreachable("h".into()), 502, "cluster_unreachable"),
            (ClusterError::NotLeader { leader: None }, 503, "not_leader"),
            (ClusterError::NoQuorum, 503, "no_quorum"),
            (ClusterError::UnknownNode("n".into()), 404, "node_not_found"),
            (ClusterError::Internal("i".into()), 500, "internal"),
            (ClusterError::Io(std::io::Error::other("io")), 500, "internal"),
        ];
        for (e, status, code) in cases {
            let msg = e.to_string();
            let out = a.api_err(e);
            assert_eq!((out.status, out.code), (status, code));
            assert_eq!(out.message, msg);
        }
    }
}
