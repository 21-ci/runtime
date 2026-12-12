//! Cluster wiring: the [`ClusterControl`] adapter over `rt_cluster::ClusterNode`, the extra peer routes
//! (`/peer/v1/wal`, `/blob`, `/forward`), the leader-driven schedule arming and the replication loop.
//!
//! The leader owns every service (whole-node ownership). A follower proxies stateful traffic to the leader
//! through a streaming HTTP hop over the mTLS peer channel, pulls each
//! service's `data.db` from the leader's [`WalShipper`] and turns it into a read-only copy.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use arc_swap::ArcSwap;
use axum::body::Body;
use axum::extract::{Path as AxPath, Request as AxRequest, State};
use axum::http::{HeaderName, HeaderValue, Response, StatusCode, Uri};
use axum::response::IntoResponse;
use axum::routing::{any, get, post};
use axum::Router;
use dashmap::DashMap;
use parking_lot::Mutex;
use rt_api::cluster::PeerChannel;
use rt_api::state::{ClusterApiError, ClusterControl, ClusterFuture};
use rt_cluster::peer::{PeerSan, BLOB_PATH, FORWARD_PATH, WAL_PATH};
use rt_cluster::{ClusterError, ClusterNode};
use rt_store::replicate::{Lsn, ReplicaApplier, ReplicaError, Segment, SegmentKind, WalShipper};
use rt_store::{ArtifactStore, EpochFence, LocalServiceData};
use rt_triggers::ScheduleEngine;
use rt_types::cluster::{
    ClusterEvent, ClusterMode, ClusterSettings, ClusterSettingsUpdate, ClusterView, CreateClusterRequest, Epoch,
    HeartbeatView, JoinClusterRequest, JoinTokenRequest, JoinTokenResponse, NodePatch, NodeRole, NodeView,
    PromoteRequest, TransferRequest,
};
use rt_types::{Digest, Service, ServiceId};
use serde_json::{json, Value};
use tower::ServiceExt as _;

const FORWARD_TIMEOUT: Duration = Duration::from_secs(10);
/// How often a follower asks the leader for new WAL segments.
const REPLICATION_INTERVAL: Duration = Duration::from_secs(2);
/// Safety net next to the `LeaderChange` events: leadership, epoch and membership are re-read this often.
const LEADERSHIP_RESYNC: Duration = Duration::from_secs(1);

type Services = Arc<ArcSwap<HashMap<ServiceId, Arc<Service>>>>;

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
        }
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
            let addr = self.node.leader_addr().ok_or_else(no_leader)?;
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

fn unpack_forward(mut req: AxRequest) -> Option<AxRequest> {
    let path = req.uri().path_and_query()?.as_str().strip_prefix(FORWARD_PATH)?;
    if !path.starts_with('/') {
        return None;
    }
    let uri = path.parse().ok()?;
    *req.uri_mut() = uri;
    let upgrade = websocket(req.headers());
    strip_hop_headers(req.headers_mut(), upgrade);
    req.extensions_mut().insert(PeerChannel);
    Some(req)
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
        let (Some(addr), Some(client)) = (adapter.node.leader_addr(), adapter.node.peer_client()) else {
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

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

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
        let peer_app = Router::new().fallback(move |req: AxRequest| {
            let leader = leader.clone();
            async move { leader.oneshot(unpack_forward(req).unwrap()).await.unwrap() }
        });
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
    async fn single_mode_acts_as_leader_without_identity() {
        let (a, _d) = single().await;
        assert!(!a.is_member());
        assert!(a.is_leader());
        assert!(a.is_fenced_leader());
        assert_eq!(a.node_id(), None);
    }

    #[tokio::test]
    async fn forward_without_leader_is_503() {
        let (a, _d) = single().await;
        let req = axum::http::Request::builder().uri("/x").body(Body::empty()).unwrap();
        let err = a.forward(req).await.unwrap_err();
        assert_eq!(err.status, 503);
        assert_eq!(err.code, "not_leader");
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
