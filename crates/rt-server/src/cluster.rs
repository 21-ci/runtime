//! Cluster wiring: the [`ClusterControl`] adapter over `rt_cluster::ClusterNode`, the extra peer routes
//! (`/peer/v1/wal`, `/blob`, `/forward`), the leader-driven schedule arming and the replication loop.
//!
//! The leader owns every service (whole-node ownership). A follower proxies stateful traffic to the leader
//! through the forward route (the request travels as one JSON envelope over the mTLS peer channel), pulls each
//! service's `data.db` from the leader's [`WalShipper`] and turns it into a read-only copy.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use arc_swap::{ArcSwap, ArcSwapOption};
use axum::body::Body;
use axum::extract::{Path as AxPath, Request as AxRequest, State};
use axum::http::{HeaderName, HeaderValue, Method, Response, StatusCode, Uri};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::Router;
use base64::Engine as _;
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;
use rt_api::cluster::PeerChannel;
use rt_api::state::{ClusterApiError, ClusterControl, ClusterFuture};
use rt_cluster::peer::{cert_pem_sha256, PeerClient, PeerSan, BLOB_PATH, FORWARD_PATH, WAL_PATH};
use rt_cluster::{ClusterError, ClusterNode};
use rt_store::replicate::{Lsn, ReplicaApplier, ReplicaError, Segment, SegmentKind, WalShipper};
use rt_store::{ArtifactStore, EpochFence, LocalServiceData};
use rt_triggers::ScheduleEngine;
use rt_types::cluster::{
    ClusterEvent, ClusterMode, ClusterSettings, ClusterSettingsPatch, ClusterView, CreateClusterRequest, Epoch,
    HeartbeatView, JoinClusterRequest, JoinTokenRequest, JoinTokenResponse, NodePatch, NodeRole, NodeView,
    PromoteRequest, TransferRequest,
};
use rt_types::{Digest, Service, ServiceId};
use serde_json::{json, Value};
use tower::ServiceExt as _;

/// Largest request or response body proxied through the forward route.
const FORWARD_BODY_MAX: usize = 32 * 1024 * 1024;
const FORWARD_TIMEOUT: Duration = Duration::from_secs(60);
/// How often a follower asks the leader for new WAL segments.
const REPLICATION_INTERVAL: Duration = Duration::from_secs(2);
/// Safety net next to the `LeaderChange` events: leadership, epoch and membership are re-read this often.
const LEADERSHIP_RESYNC: Duration = Duration::from_secs(1);
const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;

type Services = Arc<ArcSwap<HashMap<ServiceId, Arc<Service>>>>;

// ---------------------------------------------------------------------------------------------
// ClusterControl adapter

/// The node's cluster facade as `rt-api` sees it.
pub struct ClusterAdapter {
    node: ClusterNode,
    node_id: String,
    cluster_dir: PathBuf,
    peer_listen: String,
    /// True while the node is a cluster member (refreshed by the leadership task and by create/join/leave).
    clustered: AtomicBool,
    /// Peer routes, set once the `ApiState` exists.
    extra: OnceLock<Router>,
    client: ArcSwapOption<PeerClient>,
}

impl ClusterAdapter {
    pub fn new(node: ClusterNode, data_dir: &std::path::Path, peer_listen: &str) -> Self {
        let view = node.view();
        Self {
            clustered: AtomicBool::new(view.mode == ClusterMode::Cluster),
            node_id: view.node_id,
            node,
            cluster_dir: data_dir.join("cluster"),
            peer_listen: peer_listen.to_string(),
            extra: OnceLock::new(),
            client: ArcSwapOption::empty(),
        }
    }

    pub fn is_member(&self) -> bool {
        self.clustered.load(Ordering::Relaxed)
    }

    fn refresh_mode(&self) {
        self.clustered
            .store(self.node.view().mode == ClusterMode::Cluster, Ordering::Relaxed);
        self.client.store(None);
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

    /// The mTLS client of this member, built from the files `create`/`join` wrote.
    fn peer_client(&self) -> Option<Arc<PeerClient>> {
        if let Some(c) = self.client.load_full() {
            return Some(c);
        }
        let read = |f: &str| std::fs::read_to_string(self.cluster_dir.join(f)).ok();
        let (ca, crt, key) = (read("ca.crt")?, read("node.crt")?, read("node.key")?);
        let sha = cert_pem_sha256(&ca).ok()?;
        let client = Arc::new(PeerClient::mutual(&sha, &crt, &key).ok()?);
        self.client.store(Some(client.clone()));
        Some(client)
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

    fn put_settings(&self, patch: ClusterSettingsPatch) -> ClusterFuture<'_, Result<ClusterSettings, ClusterApiError>> {
        Box::pin(async move {
            self.node
                .put_settings(patch)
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
            let addr = self.node.leader_addr().ok_or_else(no_leader)?;
            let client = self.peer_client().ok_or_else(no_leader)?;
            let (parts, body) = req.into_parts();
            let body = axum::body::to_bytes(body, FORWARD_BODY_MAX)
                .await
                .map_err(|_| ClusterApiError::new(413, "payload_too_large", "request body is too large to forward"))?;
            let envelope = encode_request(&parts, &body);
            let out = client
                .post_bytes(&addr, FORWARD_PATH, envelope, FORWARD_TIMEOUT)
                .await
                .map_err(|e| self.api_err(e))?;
            decode_response(&out).ok_or_else(|| {
                ClusterApiError::new(
                    502,
                    "cluster_unreachable",
                    "the leader answered with a malformed envelope",
                )
            })
        })
    }
}

// ---------------------------------------------------------------------------------------------
// forward envelope

fn hop_by_hop(name: &str) -> bool {
    matches!(
        name,
        "connection" | "transfer-encoding" | "content-length" | "keep-alive" | "upgrade"
    )
}

fn header_list(headers: &axum::http::HeaderMap) -> Vec<(String, String)> {
    headers
        .iter()
        .filter(|(k, _)| !hop_by_hop(k.as_str()))
        .filter_map(|(k, v)| v.to_str().ok().map(|v| (k.as_str().to_string(), v.to_string())))
        .collect()
}

fn encode_request(parts: &axum::http::request::Parts, body: &[u8]) -> Vec<u8> {
    let uri = parts.uri.path_and_query().map_or("/", |p| p.as_str());
    json!({
        "method": parts.method.as_str(),
        "uri": uri,
        "headers": header_list(&parts.headers),
        "body": B64.encode(body),
    })
    .to_string()
    .into_bytes()
}

fn headers_of(v: &Value) -> Vec<(HeaderName, HeaderValue)> {
    v.as_array()
        .into_iter()
        .flatten()
        .filter_map(|h| {
            let h = h.as_array()?;
            let name = HeaderName::from_bytes(h.first()?.as_str()?.as_bytes()).ok()?;
            let value = HeaderValue::from_str(h.get(1)?.as_str()?).ok()?;
            (!hop_by_hop(name.as_str())).then_some((name, value))
        })
        .collect()
}

fn decode_request(raw: &[u8]) -> Option<(AxRequest, bool)> {
    let v: Value = serde_json::from_slice(raw).ok()?;
    let method = Method::from_bytes(v.get("method")?.as_str()?.as_bytes()).ok()?;
    let uri: Uri = v.get("uri")?.as_str()?.parse().ok()?;
    let body = B64.decode(v.get("body")?.as_str()?).ok()?;
    let control = uri.path().starts_with("/v1/");
    let mut req = axum::http::Request::builder().method(method).uri(uri);
    for (k, val) in headers_of(v.get("headers")?) {
        req = req.header(k, val);
    }
    let mut req = req.header("content-length", body.len()).body(Body::from(body)).ok()?;
    // Over the mTLS peer channel: the hop header is believed.
    req.extensions_mut().insert(PeerChannel);
    Some((req, control))
}

fn encode_response(status: StatusCode, headers: &axum::http::HeaderMap, body: &[u8]) -> Vec<u8> {
    json!({
        "status": status.as_u16(),
        "headers": header_list(headers),
        "body": B64.encode(body),
    })
    .to_string()
    .into_bytes()
}

fn decode_response(raw: &[u8]) -> Option<Response<Body>> {
    let v: Value = serde_json::from_slice(raw).ok()?;
    let status = StatusCode::from_u16(u16::try_from(v.get("status")?.as_u64()?).ok()?).ok()?;
    let body = B64.decode(v.get("body")?.as_str()?).ok()?;
    let mut resp = Response::builder().status(status);
    for (k, val) in headers_of(v.get("headers")?) {
        resp = resp.header(k, val);
    }
    resp.body(Body::from(body)).ok()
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

struct PeerCtx {
    node: ClusterNode,
    data: Arc<LocalServiceData>,
    artifacts: Arc<dyn ArtifactStore>,
    /// One shipper per (service, follower): each follower has its own position.
    shippers: DashMap<(ServiceId, String), Arc<Mutex<WalShipper>>>,
    public: Router,
    control: Router,
}

/// The routes mounted next to the cluster's own on the peer listener: `/peer/v1/wal/{db}`, `/blob/{sha256}`
/// and `/forward`.
pub fn peer_routes(
    node: ClusterNode,
    data: Arc<LocalServiceData>,
    artifacts: Arc<dyn ArtifactStore>,
    public: Router,
    control: Router,
) -> Router {
    let ctx = Arc::new(PeerCtx {
        node,
        data,
        artifacts,
        shippers: DashMap::new(),
        public,
        control,
    });
    Router::new()
        .route(WAL_PATH, post(h_wal))
        .route(BLOB_PATH, get(h_blob))
        .route(FORWARD_PATH, post(h_forward))
        .with_state(ctx)
}

async fn h_forward(State(c): State<Arc<PeerCtx>>, body: Bytes) -> axum::response::Response {
    let Some((req, control)) = decode_request(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let router = if control { c.control.clone() } else { c.public.clone() };
    let Ok(resp) = router.oneshot(req).await;
    let (parts, body) = resp.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, FORWARD_BODY_MAX).await else {
        return StatusCode::BAD_GATEWAY.into_response();
    };
    (StatusCode::OK, encode_response(parts.status, &parts.headers, &bytes)).into_response()
}

async fn h_blob(State(c): State<Arc<PeerCtx>>, AxPath(sha): AxPath<String>) -> axum::response::Response {
    let Ok(d) = Digest::from_hex(&sha) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    match c.artifacts.get(&d).await {
        Ok(bytes) => (StatusCode::OK, bytes).into_response(),
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn h_wal(State(c): State<Arc<PeerCtx>>, AxPath(db): AxPath<String>, req: AxRequest) -> axum::response::Response {
    let Some(peer) = req.extensions().get::<PeerSan>().and_then(|s| s.0.clone()) else {
        return StatusCode::FORBIDDEN.into_response();
    };
    if !c.node.is_leader() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let Ok(svc) = db.parse::<ServiceId>() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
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
    adapter
        .clustered
        .store(view.mode == ClusterMode::Cluster, Ordering::Relaxed);
    let want = match view.mode {
        // Not in a cluster: the node owns everything, as before.
        ClusterMode::Single => Some(Epoch(1)),
        ClusterMode::Cluster => {
            fence.observe(view.epoch);
            adapter.node.is_leader().then(|| adapter.node.epoch())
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

/// While this node follows: pull every service's `data.db` from the leader and apply it. On leading, the
/// copies become writable again.
pub async fn run_replication(adapter: Arc<ClusterAdapter>, data: Arc<LocalServiceData>, services: Services) {
    let mut appliers: HashMap<ServiceId, Arc<Mutex<ReplicaApplier>>> = HashMap::new();
    let mut tick = tokio::time::interval(REPLICATION_INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        if !adapter.is_member() || adapter.node.is_leader() {
            for (svc, _) in appliers.drain() {
                data.set_replica(svc, false);
            }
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
            continue;
        }
        let (Some(addr), Some(client)) = (adapter.node.leader_addr(), adapter.peer_client()) else {
            continue;
        };
        let ids: Vec<ServiceId> = services.load().keys().copied().collect();
        for svc in ids {
            let applied = appliers.get(&svc).map_or(Lsn::default(), |a| a.lock().applied_lsn());
            let body = json!({ "epoch": applied.epoch.0, "counter": applied.counter })
                .to_string()
                .into_bytes();
            let path = WAL_PATH.replace("{db}", &svc.to_string());
            let bytes = match client.post_bytes(&addr, &path, body, Duration::from_secs(30)).await {
                Ok(b) => b,
                Err(e) => {
                    tracing::debug!(service = %svc, error = %e, "replication pull failed");
                    break;
                }
            };
            if bytes.is_empty() {
                continue;
            }
            let Some(seg) = decode_segment(&bytes) else {
                tracing::warn!(service = %svc, "malformed replication segment");
                continue;
            };
            let applier = appliers
                .entry(svc)
                .or_insert_with(|| Arc::new(Mutex::new(ReplicaApplier::new(data.clone(), svc))))
                .clone();
            match tokio::task::spawn_blocking(move || applier.lock().apply(seg)).await {
                Ok(Ok(())) => {}
                // The next pull reports the stale position and the leader answers with a snapshot.
                Ok(Err(ReplicaError::Gap { .. })) => tracing::debug!(service = %svc, "replication gap, resyncing"),
                Ok(Err(e)) => tracing::warn!(service = %svc, error = %e, "replication segment refused"),
                Err(_) => {}
            }
        }
    }
}
