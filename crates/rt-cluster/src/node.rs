//! [`ClusterNode`]: the facade `rt-server` wires into `rt-api`'s `ClusterControl`.
//!
//! A node is either `Single` (no cluster) or a member of one. Membership state lives under
//! `<data_dir>/cluster/` (`state.json`, `ca.crt`, `ca.key` on the creator only, `node.key`, `node.crt`, `cluster.db`), all
//! written 0600. Mutations are leader-only and answer `NotLeader { leader: <node id> }` elsewhere.
//!
//! Join: the joiner pins the CA hash from the token, posts the token secret and a CSR to `/peer/v1/join` over
//! server-auth TLS, and the leader burns the secret through raft before answering. The leader then waits for the
//! joiner's peer listener to come up with its fresh certificate and admits it to raft membership.

use std::collections::{HashMap, HashSet, VecDeque};
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::{Duration, Instant};

use arc_swap::ArcSwapOption;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Extension;
use axum::{Json, Router};
use rt_config::ClusterConfig;
use rt_store::blob_s3::{S3Client, S3Config};
use rt_types::cluster::{
    valid_priority, valid_timing, ClusterEvent, ClusterMode, ClusterSettings, ClusterSettingsPatch,
    ClusterSettingsUpdate, ClusterView, CreateClusterRequest, Epoch, HeartbeatView, JoinClusterRequest, JoinTokenBody,
    JoinTokenRequest, JoinTokenResponse, NodePatch, NodeRole, NodeState, NodeView, PromoteRequest, TransferRequest,
    CLUSTER_PROTOCOL_VERSION, PRIORITY_MAX,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;

pub use crate::raft::LeaderChange;

use crate::health::{preferred_leader, FailureDetector, Load};
use crate::identity::{write_private, ClusterCa, NodeIdentity, NodeKeys};
use crate::peer::{
    self, ApiError, HttpTransport, PeerAddr, PeerClient, PeerSan, PeerServer, TlsSlot, HEARTBEAT_PATH, JOIN_PATH,
    LEAVE_PATH, RAFT_APPEND_PATH, RAFT_SNAPSHOT_PATH, RAFT_TRANSFER_PATH, RAFT_VOTE_PATH,
};
use crate::raft::{RaftCommand, RaftNode, RaftNodeConfig, RpcKind};
use crate::secrets::{self, ClusterSecretKey};
use crate::token;
use crate::ClusterError;

/// Forced-promotion relay between members (extension of the peer protocol).
pub const PROMOTE_PATH: &str = "/peer/v1/promote";

const DEFAULT_PEER_PORT: u16 = 7946;
const EVENT_CAP: usize = 500;
/// Minimum spacing between automatic failback attempts.
const FAILBACK_COOLDOWN: Duration = Duration::from_secs(30);
const DEFAULT_TTL_SECS: u32 = 900;
/// Forced-promotion requests are accepted at most once per this long.
const PROMOTE_COOLDOWN: Duration = Duration::from_secs(10);
const MAX_CONCURRENT_JOINS: usize = 4;
const JOIN_WINDOW: Duration = Duration::from_secs(60);
const JOIN_MAX_PER_WINDOW: usize = 10;
const MAX_TTL_SECS: u32 = 86_400;
const MAX_FIELD_LEN: usize = 64;
const STATE_FILE: &str = "state.json";
const NODE_ID_FILE: &str = "node_id";
/// The cluster secret key (seals replicated credentials); lives in the cluster dir, 0600, wiped on leave.
const SECRET_KEY_FILE: &str = "cluster.key";

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

fn internal(e: impl std::fmt::Display) -> ClusterError {
    ClusterError::Internal(e.to_string())
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn role_str(r: NodeRole) -> &'static str {
    match r {
        NodeRole::Voter => "voter",
        NodeRole::Replica => "replica",
        NodeRole::Witness => "witness",
    }
}

/// Stored hash of a join secret. The role is bound in, so a token cannot be redeemed for a stronger role than
/// the one the leader recorded (a tampered role fails the burn without consuming the genuine token).
fn bound_hash(secret: &str, role: NodeRole) -> [u8; 32] {
    token::secret_hash(&format!("{secret}|{}", role_str(role)))
}

fn clean_opt(s: Option<String>) -> Result<Option<String>, ClusterError> {
    match s.map(|v| v.trim().to_string()).filter(|v| !v.is_empty()) {
        Some(v) if v.len() > MAX_FIELD_LEN => Err(ClusterError::Invalid(format!(
            "value longer than {MAX_FIELD_LEN} bytes"
        ))),
        other => Ok(other),
    }
}

fn with_port(addr: &str, port: u16) -> String {
    match addr.rsplit_once(':') {
        Some((host, _)) => format!("{host}:{port}"),
        None => format!("{addr}:{port}"),
    }
}

fn peer_port(listen: &str) -> u16 {
    listen
        .parse::<SocketAddr>()
        .map(|a| a.port())
        .ok()
        .filter(|p| *p != 0)
        .unwrap_or(DEFAULT_PEER_PORT)
}

// ---------------------------------------------------------------------------------------------
// persisted state

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Meta {
    cluster_id: String,
    name: String,
    role: NodeRole,
    advertise_addr: String,
    ca_sha256: String,
    region: Option<String>,
    zone: Option<String>,
}

struct Material {
    meta: Meta,
    ca_pem: String,
    ca_key_pem: Option<String>,
    node_key_pem: String,
    node_cert_pem: String,
}

fn persist(dir: &Path, m: &Material) -> Result<(), ClusterError> {
    std::fs::create_dir_all(dir)?;
    write_private(&dir.join("ca.crt"), m.ca_pem.as_bytes())?;
    if let Some(k) = &m.ca_key_pem {
        write_private(&dir.join("ca.key"), k.as_bytes())?;
    }
    write_private(&dir.join("node.key"), m.node_key_pem.as_bytes())?;
    write_private(&dir.join("node.crt"), m.node_cert_pem.as_bytes())?;
    let json = serde_json::to_vec_pretty(&m.meta).map_err(internal)?;
    write_private(&dir.join(STATE_FILE), &json)
}

fn load(dir: &Path) -> Result<Option<Material>, ClusterError> {
    let raw = match std::fs::read(dir.join(STATE_FILE)) {
        Ok(r) => r,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let meta: Meta = serde_json::from_slice(&raw).map_err(|e| internal(format!("{STATE_FILE}: {e}")))?;
    let read = |f: &str| std::fs::read_to_string(dir.join(f));
    let ca_key_pem = match read("ca.key") {
        Ok(k) => Some(k),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    let (node_key_pem, node_cert_pem) = match std::fs::read(dir.join("node-identity.json")) {
        Ok(bytes) => serde_json::from_slice::<(String, String)>(&bytes).map_err(internal)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (read("node.key")?, read("node.crt")?),
        Err(e) => return Err(e.into()),
    };
    Ok(Some(Material {
        meta,
        ca_pem: read("ca.crt")?,
        ca_key_pem,
        node_key_pem,
        node_cert_pem,
    }))
}

// ---------------------------------------------------------------------------------------------
// wire types

#[derive(Serialize, Deserialize)]
struct JoinWire {
    protocol_version: u32,
    secret: String,
    role: NodeRole,
    node_id: String,
    advertise_addr: String,
    region: Option<String>,
    zone: Option<String>,
    priority: Option<u8>,
    version: String,
    csr_pem: String,
}

#[derive(Serialize, Deserialize)]
struct JoinResp {
    cluster_id: String,
    name: String,
    ca_cert_pem: String,
    node_cert_pem: String,
    leader_id: String,
    leader_addr: String,
    /// base64url cluster secret key (all roles; never the CA key). Absent from older leaders.
    #[serde(default)]
    cluster_secret_key: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct HeartbeatReq {
    node_id: String,
    rtt_ms: Option<f64>,
    protocol_version: u32,
    #[serde(default)]
    cpu_pct: Option<f64>,
    #[serde(default)]
    mem_pct: Option<f64>,
}

#[derive(Serialize, Deserialize)]
struct HeartbeatResp {
    ready: bool,
    is_leader: bool,
    leader_id: Option<String>,
    /// Latest load reports, including the leader's own sample. Older peers omit this field.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    reported_load: HashMap<String, ReportedLoad>,
}

#[derive(Serialize, Deserialize)]
struct NodeIdReq {
    node_id: String,
}

#[derive(Serialize, Deserialize)]
struct Empty {}

// ---------------------------------------------------------------------------------------------
// member

/// Supplies `(cpu_pct, mem_pct)` in percent (0–100) for heartbeats; `None` = unknown.
pub type HostMetrics = Arc<dyn Fn() -> (Option<f64>, Option<f64>) + Send + Sync>;

type MetricsSlot = Mutex<Option<HostMetrics>>;

fn sample_metrics(slot: &MetricsSlot) -> (Option<f64>, Option<f64>) {
    let f = lock(slot).clone();
    f.map_or((None, None), |f| f())
}

type ReportedLoad = (Option<f64>, Option<f64>);

struct Member {
    node_id: String,
    meta: Meta,
    ca: Option<ClusterCa>,
    ca_pem: String,
    raft: Arc<RaftNode>,
    client: PeerClient,
    detector: Mutex<FailureDetector>,
    det_params: Mutex<(u32, u32)>,
    /// Contact addresses that worked for a node id (preferred over its advertised one).
    learned: Mutex<HashMap<String, String>>,
    last_promote: Mutex<Option<Instant>>,
    own_addr: Mutex<String>,
    last_states: Mutex<HashMap<String, NodeState>>,
    last_rtt: Mutex<Option<f64>>,
    lead_since: Mutex<Option<Instant>>,
    /// Last election permission handed to raft (`None` until the first policy round).
    elect_state: Mutex<Option<bool>>,
    last_failback: Mutex<Option<Instant>>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    metrics: Arc<MetricsSlot>,
    /// Latest peer load reports: collected directly by the leader and shared in heartbeat responses.
    reported: Mutex<HashMap<String, ReportedLoad>>,
}

impl Member {
    /// The raft leader, or (until this node has replicated that far) the leader that admitted it.
    fn known_leader(&self) -> Option<String> {
        self.raft
            .leader_id()
            .or_else(|| lock(&self.learned).keys().next().cloned())
    }

    fn leader_addr(&self) -> Option<String> {
        let lid = self.known_leader()?;
        if lid == self.node_id {
            return Some(lock(&self.own_addr).clone());
        }
        if let Some(a) = lock(&self.learned).get(&lid) {
            return Some(a.clone());
        }
        self.raft
            .nodes()
            .into_iter()
            .find(|n| n.id == lid)
            .map(|n| n.advertise_addr)
    }

    fn require_leader(&self) -> Result<(), ClusterError> {
        if self.raft.is_leader() {
            Ok(())
        } else {
            Err(ClusterError::NotLeader {
                leader: self.known_leader(),
            })
        }
    }

    /// Replicated membership overlaid with this node's live failure-detector knowledge (leader only; followers
    /// report the replicated state).
    fn overlay(&self) -> Vec<NodeView> {
        let mut nodes = self.raft.nodes();
        let leader = self.raft.leader_id();
        let lead = self.raft.is_leader();
        let now = now_ms();
        let own = sample_metrics(&self.metrics);
        let reported = lock(&self.reported);
        let det = lock(&self.detector);
        let since = *lock(&self.lead_since);
        let timeout = u64::from(lock(&self.det_params).1);
        for n in &mut nodes {
            n.is_leader = leader.as_deref() == Some(n.id.as_str());
            if n.id == self.node_id {
                (n.cpu_pct, n.mem_pct) = own;
            } else if let Some(r) = reported.get(&n.id) {
                (n.cpu_pct, n.mem_pct) = *r;
            }
            if !lead || n.id == self.node_id || matches!(n.state, NodeState::Draining | NodeState::Left) {
                continue;
            }
            match det.sample(&n.id) {
                Some(s) => {
                    n.state = det.state(&n.id, now);
                    n.last_heartbeat_ms = Some(s.at_ms);
                    n.rtt_ms = s.rtt_ms;
                }
                None => {
                    n.state = if since.is_some_and(|t| t.elapsed() > Duration::from_millis(timeout)) {
                        NodeState::Down
                    } else {
                        NodeState::Joining
                    };
                }
            }
        }
        nodes
    }

    /// Election and failback policy from the replicated settings: no campaigning when `auto_failover` is off
    /// (or two voters have no witness to break ties), and a leader hands over to the preferred node when
    /// `auto_failback` is on.
    async fn apply_policy(&self, settings: &ClusterSettings) {
        let allowed =
            self.meta.role != NodeRole::Witness && settings.auto_failover && self.raft.view().warning.is_none();
        {
            let mut st = lock(&self.elect_state);
            if *st != Some(allowed) {
                self.raft.set_elections(allowed);
                *st = Some(allowed);
            }
        }
        if !settings.auto_failback || !self.raft.is_leader() {
            return;
        }
        if lock(&self.last_failback).is_some_and(|t| t.elapsed() < FAILBACK_COOLDOWN) {
            return;
        }
        let Some(pref) = preferred_leader(&self.overlay(), settings) else {
            return;
        };
        if pref == self.node_id {
            return;
        }
        *lock(&self.last_failback) = Some(Instant::now());
        match self.raft.transfer_leader(&pref).await {
            Ok(()) => tracing::info!(target_node = %pref, "auto_failback: handing leadership to the preferred node"),
            Err(e) => tracing::warn!(target_node = %pref, error = %e, "auto_failback transfer failed"),
        }
    }

    fn sync_detector(&self, s: &ClusterSettings) {
        let mut params = lock(&self.det_params);
        let want = (s.heartbeat_ms, s.election_timeout_ms);
        if *params == want {
            return;
        }
        let mut fresh = FailureDetector::new(want.0, want.1);
        let mut det = lock(&self.detector);
        for n in self.raft.nodes() {
            if let Some(smp) = det.sample(&n.id) {
                fresh.observe(&n.id, smp.at_ms, smp.rtt_ms, smp.load);
            }
        }
        *det = fresh;
        *params = want;
    }

    async fn send_heartbeat(&self) {
        if !self.raft.nodes().iter().any(|n| n.id == self.node_id) {
            return;
        }
        let Some(addr) = self.leader_addr() else { return };
        let (cpu_pct, mem_pct) = sample_metrics(&self.metrics);
        let req = HeartbeatReq {
            node_id: self.node_id.clone(),
            rtt_ms: *lock(&self.last_rtt),
            protocol_version: CLUSTER_PROTOCOL_VERSION,
            cpu_pct,
            mem_pct,
        };
        let t = Instant::now();
        let call = self.client.post_json::<_, HeartbeatResp>(&addr, HEARTBEAT_PATH, &req);
        match tokio::time::timeout(Duration::from_secs(3), call).await {
            Ok(Ok(resp)) => {
                *lock(&self.last_rtt) = Some(t.elapsed().as_secs_f64() * 1000.0);
                if resp.is_leader && !self.raft.is_leader() {
                    *lock(&self.reported) = resp.reported_load;
                }
            }
            Ok(Err(e)) => tracing::debug!(error = %e, "heartbeat to leader failed"),
            Err(_) => tracing::debug!("heartbeat to leader timed out"),
        }
    }

    /// One monitor round; returns the heartbeat interval to sleep for.
    async fn tick(&self, inner: &Inner) -> u32 {
        let settings = self.raft.view().settings;
        inner.sync_blob_store(self.raft.sealed_blob_store());
        self.sync_detector(&settings);
        let lead = self.raft.is_leader();
        {
            let mut since = lock(&self.lead_since);
            if lead {
                since.get_or_insert_with(Instant::now);
            } else {
                *since = None;
            }
        }
        if lead {
            let nodes = self.overlay();
            let mut states = lock(&self.last_states);
            states.retain(|id, _| nodes.iter().any(|n| &n.id == id));
            lock(&self.reported).retain(|id, _| nodes.iter().any(|n| &n.id == id));
            for n in nodes.iter().filter(|n| n.id != self.node_id) {
                let prev = states.insert(n.id.clone(), n.state);
                let kind = match n.state {
                    NodeState::Up => "node.up",
                    NodeState::Suspect => "node.suspect",
                    NodeState::Down => "node.down",
                    _ => continue,
                };
                if prev.is_some_and(|p| p != n.state) {
                    inner.push_event(
                        kind,
                        Some(n.id.clone()),
                        serde_json::json!({ "from": prev.map(|p| format!("{p:?}")) }),
                    );
                }
            }
        } else {
            self.send_heartbeat().await;
        }
        self.apply_policy(&settings).await;
        settings.heartbeat_ms
    }
}

async fn monitor(inner: Weak<Inner>, member: Weak<Member>) {
    loop {
        let hb = {
            let (Some(m), Some(i)) = (member.upgrade(), inner.upgrade()) else {
                return;
            };
            m.tick(&i).await
        };
        tokio::time::sleep(Duration::from_millis(u64::from(hb.max(100)))).await;
    }
}

async fn forward_leader_events(inner: Weak<Inner>, member: Weak<Member>) {
    let Some(m) = member.upgrade() else { return };
    let mut rx = m.raft.subscribe();
    drop(m);
    loop {
        match rx.recv().await {
            Ok(change) => {
                let Some(i) = inner.upgrade() else { return };
                i.record_leader(&change);
                let _ = i.leader_tx.send(change);
            }
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => return,
        }
    }
}

// ---------------------------------------------------------------------------------------------
// facade

struct Inner {
    data_dir: PathBuf,
    cluster_dir: PathBuf,
    cfg: ClusterConfig,
    node_id: String,
    member: ArcSwapOption<Member>,
    tls: Arc<TlsSlot>,
    server: Mutex<Option<PeerServer>>,
    metrics: Arc<MetricsSlot>,
    /// Non-zero when `peer_listen` asked for an ephemeral port: the advertised port follows the bound one.
    port_override: AtomicU16,
    events: Mutex<VecDeque<ClusterEvent>>,
    last_leader_event: Mutex<Option<(Option<String>, u64)>>,
    leader_tx: broadcast::Sender<LeaderChange>,
    /// Per-IP `/peer/v1/join` attempt times (sliding window).
    join_hits: Mutex<HashMap<IpAddr, VecDeque<Instant>>>,
    join_slots: Arc<tokio::sync::Semaphore>,
    /// Serialises create / join / leave.
    op: tokio::sync::Mutex<()>,
    /// The shared blob backend in effect (opened with the cluster key); `None` keeps blobs node-local.
    blob_tx: watch::Sender<Option<S3Config>>,
    /// The sealed settings `blob_tx` was last derived from.
    blob_applied: Mutex<Option<rt_types::cluster::BlobStoreSettings>>,
}

impl Drop for Inner {
    /// The last `ClusterNode` clone is gone: stop the background tasks and raft (the peer listener stops with
    /// `server`). Raft shutdown is async, so it is handed to the runtime when one is running.
    fn drop(&mut self) {
        let Some(m) = self.member.swap(None) else { return };
        for t in lock(&m.tasks).drain(..) {
            t.abort();
        }
        if let Ok(h) = tokio::runtime::Handle::try_current() {
            h.spawn(async move { m.raft.shutdown().await });
        }
    }
}

/// Cluster membership and control for this node. Cheap to clone.
#[derive(Clone)]
pub struct ClusterNode {
    inner: Arc<Inner>,
}

impl Inner {
    fn member(&self) -> Result<Arc<Member>, ClusterError> {
        self.member.load_full().ok_or(ClusterError::NotEnabled)
    }

    fn secret_key_path(&self) -> PathBuf {
        self.cluster_dir.join(SECRET_KEY_FILE)
    }

    /// Reconcile the blob backend with the replicated settings: open the sealed credentials and publish the
    /// result when they changed. A failure (no key yet, bad ciphertext) keeps the previous backend and retries
    /// on the next tick.
    fn sync_blob_store(&self, sealed: Option<rt_types::cluster::BlobStoreSettings>) {
        let mut applied = lock(&self.blob_applied);
        if *applied == sealed {
            return;
        }
        let cfg = match &sealed {
            None => None,
            Some(b) => {
                let opened =
                    ClusterSecretKey::from_b64(&std::fs::read_to_string(self.secret_key_path()).unwrap_or_default())
                        .and_then(|k| secrets::open_blob_store(&k, b));
                match opened {
                    Ok(c) => Some(c),
                    Err(e) => {
                        tracing::warn!(error = %e, "cannot open the replicated blob store settings");
                        return;
                    }
                }
            }
        };
        *applied = sealed;
        self.blob_tx.send_replace(cfg);
    }

    /// Sliding-window limiter for join attempts from one remote IP.
    fn join_rate_ok(&self, ip: IpAddr) -> bool {
        let now = Instant::now();
        let mut hits = lock(&self.join_hits);
        if hits.len() >= 1024 {
            hits.retain(|_, q| q.back().is_some_and(|t| now.duration_since(*t) < JOIN_WINDOW));
            if hits.len() >= 1024 {
                return false;
            }
        }
        let q = hits.entry(ip).or_default();
        while q.front().is_some_and(|t| now.duration_since(*t) >= JOIN_WINDOW) {
            q.pop_front();
        }
        if q.len() >= JOIN_MAX_PER_WINDOW {
            return false;
        }
        q.push_back(now);
        true
    }

    fn effective(&self, addr: &str) -> String {
        match self.port_override.load(Ordering::Relaxed) {
            0 => addr.to_string(),
            p => with_port(addr, p),
        }
    }

    fn push_event(&self, kind: &str, node_id: Option<String>, detail: serde_json::Value) {
        let mut q = lock(&self.events);
        q.push_back(ClusterEvent {
            at_ms: now_ms(),
            kind: kind.to_string(),
            node_id,
            detail,
        });
        while q.len() > EVENT_CAP {
            q.pop_front();
        }
    }

    fn record_leader(&self, c: &LeaderChange) {
        let key = (c.leader_id.clone(), c.epoch.0);
        {
            let mut last = lock(&self.last_leader_event);
            if last.as_ref() == Some(&key) {
                return;
            }
            *last = Some(key);
        }
        self.push_event(
            "leader.changed",
            c.leader_id.clone(),
            serde_json::json!({ "epoch": c.epoch.0, "term": c.term }),
        );
    }

    fn single_view(&self) -> ClusterView {
        ClusterView {
            mode: ClusterMode::Single,
            cluster_id: None,
            name: None,
            node_id: self.node_id.clone(),
            leader_id: None,
            term: 0,
            epoch: Epoch(0),
            has_quorum: false,
            voters: 0,
            warning: None,
            protocol_version: CLUSTER_PROTOCOL_VERSION,
            settings: ClusterSettings::default(),
        }
    }

    fn view(&self) -> ClusterView {
        let Some(m) = self.member.load_full() else {
            return self.single_view();
        };
        let mut v = m.raft.view();
        v.mode = ClusterMode::Cluster;
        v.cluster_id = Some(m.meta.cluster_id.clone());
        v.name = Some(m.meta.name.clone());
        v
    }

    /// Start raft, TLS and the background loops for a member whose identity material is on disk.
    async fn start_member(self: &Arc<Self>, mat: Material) -> Result<Arc<Member>, ClusterError> {
        let ca = match &mat.ca_key_pem {
            Some(k) => Some(ClusterCa::from_pem(&mat.meta.cluster_id, &mat.ca_pem, k)?),
            None => None,
        };
        let tls_cfg = peer::server_config(&mat.ca_pem, &mat.node_cert_pem, &mat.node_key_pem)?;
        let client = PeerClient::mutual(&mat.meta.ca_sha256, &mat.node_cert_pem, &mat.node_key_pem)?;
        let own_addr = self.effective(&mat.meta.advertise_addr);
        let raft = RaftNode::start(
            RaftNodeConfig {
                node_id: self.node_id.clone(),
                role: mat.meta.role,
                addr: own_addr.clone(),
                heartbeat_ms: u64::from(self.cfg.heartbeat_ms),
                election_timeout_ms: u64::from(self.cfg.election_timeout_ms),
                dir: Some(self.cluster_dir.clone()),
            },
            Arc::new(HttpTransport::new(client.clone())),
        )
        .await?;
        let member = Arc::new(Member {
            node_id: self.node_id.clone(),
            meta: mat.meta,
            ca,
            ca_pem: mat.ca_pem,
            raft,
            client,
            detector: Mutex::new(FailureDetector::new(
                self.cfg.heartbeat_ms,
                self.cfg.election_timeout_ms,
            )),
            det_params: Mutex::new((self.cfg.heartbeat_ms, self.cfg.election_timeout_ms)),
            learned: Mutex::new(HashMap::new()),
            last_promote: Mutex::new(None),
            own_addr: Mutex::new(own_addr),
            last_states: Mutex::new(HashMap::new()),
            last_rtt: Mutex::new(None),
            lead_since: Mutex::new(None),
            elect_state: Mutex::new(None),
            last_failback: Mutex::new(None),
            tasks: Mutex::new(Vec::new()),
            metrics: self.metrics.clone(),
            reported: Mutex::new(HashMap::new()),
        });
        let weak_inner = Arc::downgrade(self);
        let weak_member = Arc::downgrade(&member);
        {
            let mut t = lock(&member.tasks);
            t.push(tokio::spawn(forward_leader_events(
                weak_inner.clone(),
                weak_member.clone(),
            )));
            t.push(tokio::spawn(renewal_loop(weak_inner.clone(), weak_member.clone())));
            t.push(tokio::spawn(monitor(weak_inner, weak_member)));
        }
        self.tls.store(Some(tls_cfg));
        self.member.store(Some(member.clone()));
        Ok(member)
    }

    /// Stop the member (if any) and wipe every cluster file except the node id: the node reverts to `Single`.
    async fn teardown(&self) {
        let member = self.member.swap(None);
        self.tls.store(None);
        if let Some(m) = member {
            for t in lock(&m.tasks).drain(..) {
                t.abort();
            }
            m.raft.shutdown().await;
        }
        *lock(&self.last_leader_event) = None;
        *lock(&self.blob_applied) = None;
        self.blob_tx.send_replace(None);
        if let Ok(rd) = std::fs::read_dir(&self.cluster_dir) {
            for e in rd.flatten() {
                if e.file_name() == NODE_ID_FILE {
                    continue;
                }
                let p = e.path();
                let r = if p.is_dir() {
                    std::fs::remove_dir_all(&p)
                } else {
                    std::fs::remove_file(&p)
                };
                if let Err(err) = r {
                    tracing::warn!(error = %err, path = %p.display(), "could not remove cluster file");
                }
            }
        }
    }

    async fn ensure_server(self: &Arc<Self>, addr: SocketAddr, extra: Router) -> Result<SocketAddr, ClusterError> {
        if let Some(s) = lock(&self.server).as_ref() {
            return Ok(s.local_addr());
        }
        let router = peer_router(Arc::downgrade(self))
            .merge(extra)
            .layer(axum::middleware::from_fn_with_state(Arc::downgrade(self), member_gate));
        let server = PeerServer::bind(addr, self.tls.clone(), router).await?;
        let bound = server.local_addr();
        {
            let mut slot = lock(&self.server);
            if let Some(existing) = slot.as_ref() {
                return Ok(existing.local_addr());
            }
            *slot = Some(server);
        }
        if addr.port() == 0 {
            self.port_override.store(bound.port(), Ordering::Relaxed);
            if let Some(m) = self.member.load_full() {
                let mut own = lock(&m.own_addr);
                *own = with_port(&own, bound.port());
            }
        }
        Ok(bound)
    }

    fn listen_addr(&self) -> Result<SocketAddr, ClusterError> {
        self.cfg.peer_listen.parse().map_err(|_| {
            ClusterError::Invalid(format!(
                "cluster.peer_listen {:?} is not host:port",
                self.cfg.peer_listen
            ))
        })
    }

    fn node_view(&self, id: &str, req: &NewMember) -> NodeView {
        NodeView {
            id: id.to_string(),
            name: id.to_string(),
            advertise_addr: req.advertise_addr.clone(),
            region: req.region.clone(),
            zone: req.zone.clone(),
            role: req.role,
            state: NodeState::Up,
            priority: req.priority,
            weight: 100,
            is_leader: false,
            version: req.version.clone(),
            protocol_version: CLUSTER_PROTOCOL_VERSION,
            last_heartbeat_ms: None,
            rtt_ms: None,
            repl_lag_secs: if req.role == NodeRole::Witness { None } else { Some(0.0) },
            cpu_pct: None,
            mem_pct: None,
        }
    }
}

struct NewMember {
    advertise_addr: String,
    region: Option<String>,
    zone: Option<String>,
    role: NodeRole,
    priority: u8,
    version: String,
}

impl ClusterNode {
    /// Open the node under `data_dir`, restoring a persisted membership (raft restarts; the peer listener is
    /// started separately by [`Self::serve_peers`]).
    pub async fn open(data_dir: &Path, cfg: &ClusterConfig) -> Result<Self, ClusterError> {
        let ident = NodeIdentity::load_or_create(data_dir)?;
        let (leader_tx, _) = broadcast::channel(64);
        let inner = Arc::new(Inner {
            data_dir: data_dir.to_path_buf(),
            cluster_dir: data_dir.join("cluster"),
            cfg: cfg.clone(),
            node_id: ident.node_id,
            member: ArcSwapOption::empty(),
            tls: Arc::new(TlsSlot::empty()),
            server: Mutex::new(None),
            metrics: Arc::new(Mutex::new(None)),
            port_override: AtomicU16::new(0),
            events: Mutex::new(VecDeque::new()),
            last_leader_event: Mutex::new(None),
            leader_tx,
            join_hits: Mutex::new(HashMap::new()),
            join_slots: Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_JOINS)),
            op: tokio::sync::Mutex::new(()),
            blob_tx: watch::channel(None).0,
            blob_applied: Mutex::new(None),
        });
        if let Some(mat) = load(&inner.cluster_dir)? {
            inner.start_member(mat).await?;
        }
        let _ = &inner.data_dir;
        Ok(Self { inner })
    }

    /// Start the mTLS peer listener (idempotent) and return the bound address.
    pub async fn serve_peers(&self, addr: SocketAddr) -> Result<SocketAddr, ClusterError> {
        self.inner.ensure_server(addr, Router::new()).await
    }

    /// Install the host metrics source carried by heartbeats (and shown for this node in `nodes()`).
    pub fn set_host_metrics(&self, f: HostMetrics) {
        *lock(&self.inner.metrics) = Some(f);
    }

    /// Stop raft, the monitor tasks and the peer listener. Idempotent; the node stays on disk and can be
    /// reopened. Further member operations report the cluster as not enabled.
    pub async fn shutdown(&self) {
        let server = lock(&self.inner.server).take();
        drop(server); // aborts the accept loop and closes the port
        let member = self.inner.member.swap(None);
        self.inner.tls.store(None);
        if let Some(m) = member {
            for t in lock(&m.tasks).drain(..) {
                t.abort();
            }
            m.raft.shutdown().await;
        }
    }

    /// Like [`Self::serve_peers`], also mounting `extra` (WAL, blob, forward routes) under the same mTLS rules.
    pub async fn serve_peers_with(&self, addr: SocketAddr, extra: Router) -> Result<SocketAddr, ClusterError> {
        self.inner.ensure_server(addr, extra).await
    }

    // ---- reads

    pub fn view(&self) -> ClusterView {
        self.inner.view()
    }

    pub fn is_leader(&self) -> bool {
        self.inner.member.load().as_ref().is_some_and(|m| m.raft.is_leader())
    }

    /// Whether this node may currently start elections (false for witnesses, with `auto_failover` off, or
    /// for two voters without a witness; also false until the first policy round after start).
    pub fn elections_enabled(&self) -> bool {
        self.inner
            .member
            .load()
            .as_ref()
            .is_some_and(|m| *lock(&m.elect_state) == Some(true))
    }

    pub fn leader_addr(&self) -> Option<String> {
        self.inner.member.load().as_ref().and_then(|m| m.leader_addr())
    }

    /// Shared outbound peer identity, including subsequent certificate renewals.
    pub fn peer_client(&self) -> Option<PeerClient> {
        self.inner.member.load().as_ref().map(|m| m.client.clone())
    }

    pub fn leader_id(&self) -> Option<String> {
        self.inner.member.load().as_ref().and_then(|m| m.raft.leader_id())
    }

    /// Leader in raft *and* the node whose epoch bump is committed (fences a deposed leader).
    pub fn is_fenced_leader(&self) -> bool {
        self.inner
            .member
            .load()
            .as_ref()
            .is_some_and(|m| m.raft.is_leader() && m.raft.bumped_leader().as_deref() == Some(m.node_id.as_str()))
    }

    /// Lifecycle events contain identifiers and timings, never application-state bytes.
    pub fn migration_event(&self, kind: &str, detail: serde_json::Value) {
        self.inner.push_event(kind, Some(self.view().node_id), detail);
    }

    /// Last locally applied quorum-committed service ownership state.
    pub fn migration_authority(&self) -> crate::raft::migration::MigrationAuthority {
        self.inner
            .member
            .load()
            .as_ref()
            .map_or_else(Default::default, |m| m.raft.migration_authority())
    }

    pub async fn migration_command(
        &self,
        change: crate::raft::migration::MigrationCommand,
    ) -> Result<(), ClusterError> {
        let m = self.inner.member()?;
        m.require_leader()?;
        m.raft.propose(RaftCommand::Migration { change }).await
    }

    pub fn epoch(&self) -> Epoch {
        self.inner.member.load().as_ref().map_or(Epoch(0), |m| m.raft.epoch())
    }

    pub fn subscribe(&self) -> broadcast::Receiver<LeaderChange> {
        self.inner.leader_tx.subscribe()
    }

    pub async fn nodes(&self) -> Result<Vec<NodeView>, ClusterError> {
        Ok(self.inner.member()?.overlay())
    }

    pub async fn heartbeat(&self) -> Result<HeartbeatView, ClusterError> {
        let m = self.inner.member()?;
        let me = m.overlay().into_iter().find(|n| n.id == m.node_id);
        let (state, weight) = me.map_or((NodeState::Joining, 0), |n| (n.state, n.weight));
        Ok(HeartbeatView {
            node_id: m.node_id.clone(),
            healthy: state == NodeState::Up && m.raft.view().has_quorum,
            is_leader: m.raft.is_leader(),
            state,
            weight,
        })
    }

    pub async fn events(&self, limit: usize) -> Result<Vec<ClusterEvent>, ClusterError> {
        Ok(lock(&self.inner.events)
            .iter()
            .rev()
            .take(limit.min(EVENT_CAP))
            .cloned()
            .collect())
    }

    pub async fn ca_cert_pem(&self) -> Result<String, ClusterError> {
        Ok(self.inner.member()?.ca_pem.clone())
    }

    // ---- lifecycle

    pub async fn create(&self, req: CreateClusterRequest) -> Result<ClusterView, ClusterError> {
        let inner = &self.inner;
        let _g = inner.op.lock().await;
        if inner.member.load().is_some() {
            return Err(ClusterError::AlreadyMember);
        }
        let name = req.name.trim().to_string();
        if name.is_empty() || name.len() > MAX_FIELD_LEN {
            return Err(ClusterError::Invalid(format!("name must be 1-{MAX_FIELD_LEN} bytes")));
        }
        let advertise = token::normalize_address(&req.advertise_addr, peer_port(&inner.cfg.peer_listen))?;
        let priority = req.priority.unwrap_or(inner.cfg.priority);
        if !valid_priority(priority) {
            return Err(ClusterError::Invalid(format!("priority must be 0-{PRIORITY_MAX}")));
        }
        let region = clean_opt(req.region)?.or_else(|| clean_opt(Some(inner.cfg.region.clone())).ok().flatten());
        let zone = clean_opt(req.zone)?.or_else(|| clean_opt(Some(inner.cfg.zone.clone())).ok().flatten());

        let cluster_id = ulid::Ulid::new().to_string();
        let ca = ClusterCa::create(&cluster_id)?;
        let (key_pem, csr) = NodeKeys::generate(&inner.node_id)?;
        let cert = ca.sign_node_csr(&csr, &inner.node_id)?;
        let meta = Meta {
            cluster_id,
            name,
            role: NodeRole::Voter,
            advertise_addr: advertise.clone(),
            ca_sha256: ca.sha256_hex(),
            region: region.clone(),
            zone: zone.clone(),
        };
        let mat = Material {
            meta,
            ca_pem: ca.cert_pem(),
            ca_key_pem: Some(ca.key_pem()),
            node_key_pem: key_pem,
            node_cert_pem: cert,
        };
        persist(&inner.cluster_dir, &mat)?;

        let result = async {
            ClusterSecretKey::load_or_create(&inner.secret_key_path())?;
            let m = inner.start_member(mat).await?;
            let me = inner.node_view(
                &inner.node_id,
                &NewMember {
                    advertise_addr: lock(&m.own_addr).clone(),
                    region,
                    zone,
                    role: NodeRole::Voter,
                    priority,
                    version: env!("CARGO_PKG_VERSION").to_string(),
                },
            );
            let mut me = me;
            me.is_leader = true;
            let addr = lock(&m.own_addr).clone();
            m.raft.bootstrap(me, &addr).await?;
            let deadline = Instant::now() + Duration::from_secs(10);
            while !(m.raft.is_leader() && m.raft.epoch().0 >= 1) {
                if Instant::now() >= deadline {
                    return Err(ClusterError::NoQuorum);
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            inner.record_leader(&LeaderChange {
                leader_id: Some(inner.node_id.clone()),
                epoch: m.raft.epoch(),
                term: m.raft.view().term,
            });
            Ok(())
        }
        .await;
        if let Err(e) = result {
            inner.teardown().await;
            return Err(e);
        }
        Ok(inner.view())
    }

    pub async fn join(&self, req: JoinClusterRequest) -> Result<ClusterView, ClusterError> {
        let inner = &self.inner;
        let _g = inner.op.lock().await;
        if inner.member.load().is_some() {
            return Err(ClusterError::AlreadyMember);
        }
        let body = token::decode(&req.token)?;
        token::check_fresh(&body, now_ms() / 1000)?;
        let priority = req.priority.unwrap_or(inner.cfg.priority);
        if !valid_priority(priority) {
            return Err(ClusterError::Invalid(format!("priority must be 0-{PRIORITY_MAX}")));
        }
        let region = clean_opt(req.region)?;
        let zone = clean_opt(req.zone)?;
        let port = peer_port(&inner.cfg.peer_listen);
        let mut advertise = token::normalize_address(&req.advertise_addr, port)?;
        let mut candidates: Vec<String> = Vec::new();
        if let Some(a) = req.address.as_deref().map(str::trim).filter(|a| !a.is_empty()) {
            candidates.push(token::normalize_address(a, DEFAULT_PEER_PORT)?);
        }
        for s in &body.seeds {
            if let Ok(a) = token::normalize_address(s, DEFAULT_PEER_PORT) {
                if !candidates.contains(&a) {
                    candidates.push(a);
                }
            }
        }

        // The listener must be up (and its port known) before the leader is told where to find us.
        let bound = inner.ensure_server(inner.listen_addr()?, Router::new()).await?;
        if inner.port_override.load(Ordering::Relaxed) != 0 {
            advertise = with_port(&advertise, bound.port());
        }

        let (key_pem, csr_pem) = NodeKeys::generate(&inner.node_id)?;
        let wire = JoinWire {
            protocol_version: CLUSTER_PROTOCOL_VERSION,
            secret: body.secret.clone(),
            role: body.role,
            node_id: inner.node_id.clone(),
            advertise_addr: advertise.clone(),
            region: region.clone(),
            zone: zone.clone(),
            priority: Some(priority),
            version: env!("CARGO_PKG_VERSION").to_string(),
            csr_pem,
        };
        let client = PeerClient::pinned(&body.ca_sha256)?;
        let (resp, _contact) = join_request(&client, candidates, &wire, inner.cfg.allow_loopback).await?;

        let ca_der_hash = peer::cert_pem_sha256(&resp.ca_cert_pem)?;
        if ca_der_hash != body.ca_sha256 || resp.cluster_id != body.cluster_id {
            return Err(ClusterError::CaMismatch);
        }
        let mat = Material {
            meta: Meta {
                cluster_id: resp.cluster_id,
                name: resp.name,
                role: body.role,
                advertise_addr: advertise,
                ca_sha256: body.ca_sha256,
                region,
                zone,
            },
            ca_pem: resp.ca_cert_pem,
            ca_key_pem: None,
            node_key_pem: key_pem,
            node_cert_pem: resp.node_cert_pem,
        };
        persist(&inner.cluster_dir, &mat)?;
        let stored = match resp.cluster_secret_key.as_deref() {
            Some(k) => ClusterSecretKey::from_b64(k).and_then(|k| k.store(&inner.secret_key_path())),
            None => Ok(()),
        };
        if let Err(e) = stored {
            inner.teardown().await;
            return Err(e);
        }
        match inner.start_member(mat).await {
            Ok(m) => {
                lock(&m.learned).insert(resp.leader_id, resp.leader_addr);
                Ok(inner.view())
            }
            Err(e) => {
                inner.teardown().await;
                Err(e)
            }
        }
    }

    /// Leave the cluster and revert to single-node mode. A leader with other members must transfer first.
    pub async fn leave(&self) -> Result<ClusterView, ClusterError> {
        let inner = &self.inner;
        let _g = inner.op.lock().await;
        let m = inner.member()?;
        if m.raft.is_leader() {
            if m.raft
                .nodes()
                .iter()
                .any(|n| n.id != m.node_id && n.state != NodeState::Left)
            {
                return Err(ClusterError::Invalid("transfer leadership before leaving".to_string()));
            }
        } else {
            let addr = m.leader_addr().ok_or(ClusterError::NoQuorum)?;
            let _: Empty = m
                .client
                .post_json(
                    &addr,
                    LEAVE_PATH,
                    &NodeIdReq {
                        node_id: m.node_id.clone(),
                    },
                )
                .await?;
        }
        drop(m);
        inner.teardown().await;
        Ok(inner.single_view())
    }

    // ---- leader mutations

    pub async fn issue_token(&self, req: JoinTokenRequest) -> Result<JoinTokenResponse, ClusterError> {
        let m = self.inner.member()?;
        m.require_leader()?;
        let ttl = req.ttl_secs.unwrap_or(DEFAULT_TTL_SECS);
        if ttl == 0 || ttl > MAX_TTL_SECS {
            return Err(ClusterError::Invalid(format!("ttl_secs must be 1-{MAX_TTL_SECS}")));
        }
        let expires_at = now_ms() / 1000 + i64::from(ttl);
        let secret = token::new_secret();
        m.raft
            .propose(RaftCommand::AddJoinToken {
                hash: bound_hash(&secret, req.role),
                role: req.role,
                expires_at,
            })
            .await?;

        let mut seeds: Vec<String> = vec![lock(&m.own_addr).clone()];
        for n in m.raft.nodes() {
            if n.id != m.node_id && n.state != NodeState::Left {
                seeds.push(n.advertise_addr);
            }
        }
        let mut norm: Vec<String> = Vec::new();
        for s in seeds {
            if let Ok(a) = token::normalize_address(&s, DEFAULT_PEER_PORT) {
                if !norm.contains(&a) && norm.len() < 16 {
                    norm.push(a);
                }
            }
        }
        let body = JoinTokenBody {
            v: CLUSTER_PROTOCOL_VERSION,
            cluster_id: m.meta.cluster_id.clone(),
            seeds: norm,
            ca_sha256: m.meta.ca_sha256.clone(),
            secret,
            role: req.role,
            expires_at,
        };
        Ok(JoinTokenResponse {
            token: token::encode(&body),
            expires_at,
        })
    }

    pub async fn patch_node(&self, id: &str, patch: NodePatch) -> Result<NodeView, ClusterError> {
        let m = self.inner.member()?;
        m.require_leader()?;
        if patch.priority.is_some_and(|p| !valid_priority(p)) {
            return Err(ClusterError::Invalid(format!("priority must be 0-{PRIORITY_MAX}")));
        }
        if patch.weight.is_some_and(|w| w > 100) {
            return Err(ClusterError::Invalid("weight must be 0-100".to_string()));
        }
        if !m.raft.nodes().iter().any(|n| n.id == id) {
            return Err(ClusterError::UnknownNode(id.to_string()));
        }
        m.raft
            .propose(RaftCommand::PatchNode {
                node_id: id.to_string(),
                patch,
            })
            .await?;
        m.overlay()
            .into_iter()
            .find(|n| n.id == id)
            .ok_or_else(|| ClusterError::UnknownNode(id.to_string()))
    }

    pub async fn remove_node(&self, id: &str) -> Result<(), ClusterError> {
        let m = self.inner.member()?;
        m.require_leader()?;
        if id == m.node_id {
            return Err(ClusterError::Invalid(
                "a node cannot remove itself; use leave".to_string(),
            ));
        }
        if !m.raft.nodes().iter().any(|n| n.id == id) {
            return Err(ClusterError::UnknownNode(id.to_string()));
        }
        m.raft.remove_member(id).await?;
        lock(&m.detector).forget(id);
        self.inner.push_event(
            "node.left",
            Some(id.to_string()),
            serde_json::json!({ "removed_by": m.node_id }),
        );
        Ok(())
    }

    pub async fn put_settings(&self, patch: ClusterSettingsPatch) -> Result<ClusterView, ClusterError> {
        let m = self.inner.member()?;
        m.require_leader()?;
        let cur = m.raft.view().settings;
        let hb = patch.heartbeat_ms.unwrap_or(cur.heartbeat_ms);
        let el = patch.election_timeout_ms.unwrap_or(cur.election_timeout_ms);
        if !valid_timing(hb, el) {
            return Err(ClusterError::Invalid(
                "heartbeat_ms must be 100-10000 and election_timeout_ms 4x heartbeat_ms to 60000".to_string(),
            ));
        }
        let mut shown = patch.clone();
        shown.blob_store = shown
            .blob_store
            .as_ref()
            .map(rt_types::cluster::BlobStoreSettings::redacted);
        let detail = serde_json::to_value(&shown).map_err(internal)?;
        m.raft.propose(RaftCommand::PutSettings { patch }).await?;
        self.inner.push_event("settings.changed", None, detail);
        Ok(self.inner.view())
    }

    /// [`Self::put_settings`] for an operator request: plaintext blob credentials are sealed under the cluster
    /// key here, on the leader, so only ciphertext is ever proposed, replicated or snapshotted.
    pub async fn put_settings_update(&self, u: ClusterSettingsUpdate) -> Result<ClusterView, ClusterError> {
        let m = self.inner.member()?;
        m.require_leader()?;
        if u.clear_blob_store && u.blob_store.is_some() {
            return Err(ClusterError::Invalid(
                "blob_store and clear_blob_store are mutually exclusive".to_string(),
            ));
        }
        let blob_store = match &u.blob_store {
            None => None,
            Some(req) => {
                let key = ClusterSecretKey::load_or_create(&self.inner.secret_key_path())?;
                let sealed = secrets::seal_blob_store(&key, req)?;
                S3Client::new(secrets::open_blob_store(&key, &sealed)?)
                    .map_err(|e| ClusterError::Invalid(format!("blob_store: {e}")))?;
                Some(sealed)
            }
        };
        self.put_settings(ClusterSettingsPatch {
            expose_heartbeat: u.expose_heartbeat,
            heartbeat_ms: u.heartbeat_ms,
            election_timeout_ms: u.election_timeout_ms,
            auto_failover: u.auto_failover,
            auto_failback: u.auto_failback,
            blob_store,
            clear_blob_store: u.clear_blob_store,
        })
        .await
    }

    /// The shared blob backend currently in effect on this node; `None` = node-local blobs. Changes when the
    /// replicated settings change, on every member.
    pub fn blob_store_watch(&self) -> watch::Receiver<Option<S3Config>> {
        self.inner.blob_tx.subscribe()
    }

    /// Planned leadership hand-off to a voter.
    pub async fn transfer(&self, req: TransferRequest) -> Result<ClusterView, ClusterError> {
        let m = self.inner.member()?;
        m.require_leader()?;
        let target = m
            .raft
            .nodes()
            .into_iter()
            .find(|n| n.id == req.node_id)
            .ok_or_else(|| ClusterError::UnknownNode(req.node_id.clone()))?;
        if target.role != NodeRole::Voter {
            return Err(ClusterError::Invalid("leadership can only move to a voter".to_string()));
        }
        if target.id == m.node_id {
            return Ok(self.inner.view());
        }
        m.raft.transfer_leader(&target.id).await?;
        wait_leader(&m, &target.id, Duration::from_secs(15)).await?;
        Ok(self.inner.view())
    }

    /// Forced promotion (possible data loss): `confirm` must be exactly `PROMOTE <node_id>`.
    pub async fn promote(&self, req: PromoteRequest) -> Result<ClusterView, ClusterError> {
        let m = self.inner.member()?;
        if req.confirm != format!("PROMOTE {}", req.node_id) {
            return Err(ClusterError::ConfirmMismatch);
        }
        let target = m
            .raft
            .nodes()
            .into_iter()
            .find(|n| n.id == req.node_id)
            .ok_or_else(|| ClusterError::UnknownNode(req.node_id.clone()))?;
        if target.role != NodeRole::Voter {
            return Err(ClusterError::Invalid("only a voter can be promoted".to_string()));
        }
        if target.id == m.node_id {
            if !m.raft.is_leader() {
                m.raft.elect_now().await?;
            }
        } else {
            let addr = lock(&m.learned)
                .get(&target.id)
                .cloned()
                .unwrap_or_else(|| target.advertise_addr.clone());
            let _: Empty = m
                .client
                .post_json(
                    &addr,
                    PROMOTE_PATH,
                    &NodeIdReq {
                        node_id: target.id.clone(),
                    },
                )
                .await?;
        }
        wait_leader(&m, &target.id, Duration::from_secs(15)).await?;
        self.inner.push_event(
            "promote.forced",
            Some(target.id),
            serde_json::json!({ "by": m.node_id }),
        );
        Ok(self.inner.view())
    }
}

async fn wait_leader(m: &Member, id: &str, timeout: Duration) -> Result<(), ClusterError> {
    let deadline = Instant::now() + timeout;
    while m.raft.leader_id().as_deref() != Some(id) {
        if Instant::now() >= deadline {
            return Err(ClusterError::Internal(format!(
                "node {id} did not take leadership in time"
            )));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

/// Try each candidate (following up to three leader redirects). A pin mismatch or a definitive rejection stops
/// the search; unreachable peers move on to the next candidate.
async fn join_request(
    client: &PeerClient,
    candidates: Vec<String>,
    wire: &JoinWire,
    allow_loopback: bool,
) -> Result<(JoinResp, String), ClusterError> {
    let mut queue: VecDeque<String> = candidates.into();
    let mut tried: HashSet<String> = HashSet::new();
    let mut hops = 0;
    let mut last: Option<ClusterError> = None;
    while let Some(addr) = queue.pop_front() {
        if !tried.insert(addr.clone()) {
            continue;
        }
        if let Err(e) = check_dialable(&addr, allow_loopback).await {
            last = Some(e);
            continue;
        }
        match client.post_json_redirect::<_, JoinResp>(&addr, JOIN_PATH, wire).await {
            Ok(r) => return Ok((r, addr)),
            Err((ClusterError::NotLeader { leader }, leader_addr)) => {
                if let Some(a) = leader_addr.filter(|_| hops < 3) {
                    hops += 1;
                    queue.push_front(a);
                }
                last = Some(ClusterError::NotLeader { leader });
            }
            Err((e @ ClusterError::Unreachable(_), _)) => last = Some(e),
            Err((e, _)) => return Err(e),
        }
    }
    Err(last.unwrap_or_else(|| ClusterError::Unreachable("no address to try".to_string())))
}

/// Addresses a peer must never be dialled at: loopback, unspecified, link-local (incl. 169.254.169.254) and the
/// AWS IPv6 metadata endpoint.
fn blocked_ip(ip: IpAddr) -> bool {
    let ip = ip.to_canonical();
    if ip.is_loopback() || ip.is_unspecified() {
        return true;
    }
    match ip {
        IpAddr::V4(v4) => v4.is_link_local(),
        IpAddr::V6(v6) => {
            (v6.segments()[0] & 0xffc0) == 0xfe80 || v6 == Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254)
        }
    }
}

/// Refuse a `host:port` whose resolved IPs include a blocked one (unless `allow_loopback`). The refusal is the
/// same generic `cluster_unreachable` as a connect failure.
async fn check_dialable(addr: &str, allow_loopback: bool) -> Result<(), ClusterError> {
    if allow_loopback {
        return Ok(());
    }
    let refuse = || ClusterError::Unreachable("peer unreachable".to_string());
    let resolved = tokio::net::lookup_host(addr).await.map_err(|_| refuse())?;
    let mut any = false;
    for sa in resolved {
        any = true;
        if blocked_ip(sa.ip()) {
            tracing::debug!(%addr, "refused to dial a loopback, link-local or metadata address");
            return Err(refuse());
        }
    }
    if any {
        Ok(())
    } else {
        Err(refuse())
    }
}

/// Node id carried by a `node-<id>.rt-cluster` certificate SAN.
fn san_node_id(san: &PeerSan) -> Option<&str> {
    san.0.as_deref()?.strip_prefix("node-")?.strip_suffix(".rt-cluster")
}

/// Peer accept gate: once this node knows the membership, only a current member's certificate may call any
/// `/peer/v1/*` route other than `join` (a removed or departed node keeps a CA-signed certificate until expiry).
/// A node whose raft state is still empty (freshly joined, not yet replicated) accepts every CA-signed peer.
async fn member_gate(
    State(w): State<Weak<Inner>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let is_join = req.method() == axum::http::Method::POST && req.uri().path() == JOIN_PATH;
    if !is_join {
        if let Some(m) = w.upgrade().and_then(|i| i.member.load_full()) {
            let nodes = m.raft.nodes();
            if !nodes.is_empty() {
                let id = req.extensions().get::<PeerSan>().and_then(san_node_id);
                let ok = id.is_some_and(|id| nodes.iter().any(|n| n.id == id && n.state != NodeState::Left));
                if !ok {
                    return peer::forbidden("certificate does not belong to a current cluster member");
                }
            }
        }
    }
    next.run(req).await
}

// ---------------------------------------------------------------------------------------------
// peer handlers

#[derive(Clone)]
struct PeerState(Weak<Inner>);

impl PeerState {
    fn inner(&self) -> Result<Arc<Inner>, ApiError> {
        self.0
            .upgrade()
            .ok_or_else(|| ClusterError::Unreachable("node is shutting down".to_string()).into())
    }

    fn member(&self) -> Result<Arc<Member>, ApiError> {
        Ok(self.inner()?.member()?)
    }
}

fn peer_router(inner: Weak<Inner>) -> Router {
    Router::new()
        .route(JOIN_PATH, post(h_join).layer(DefaultBodyLimit::max(64 * 1024)))
        .route(HEARTBEAT_PATH, post(h_heartbeat))
        .route("/peer/v1/ca/sign", post(h_sign))
        .route("/peer/v1/renew", post(h_renew))
        .route(LEAVE_PATH, post(h_leave))
        .route(PROMOTE_PATH, post(h_promote))
        .route(
            RAFT_APPEND_PATH,
            post(|s: State<PeerState>, b: Bytes| h_raft(s, RpcKind::Append, b)),
        )
        .route(
            RAFT_VOTE_PATH,
            post(|s: State<PeerState>, b: Bytes| h_raft(s, RpcKind::Vote, b)),
        )
        .route(
            RAFT_SNAPSHOT_PATH,
            post(|s: State<PeerState>, b: Bytes| h_raft(s, RpcKind::Snapshot, b)),
        )
        .route(
            RAFT_TRANSFER_PATH,
            post(|s: State<PeerState>, b: Bytes| h_raft(s, RpcKind::Transfer, b)),
        )
        .with_state(PeerState(inner))
}

async fn h_raft(State(s): State<PeerState>, kind: RpcKind, body: Bytes) -> Result<Response, ApiError> {
    let m = s.member()?;
    let out = m.raft.handle_rpc(kind, &body).await?;
    Ok(([(header::CONTENT_TYPE, "application/json")], out).into_response())
}

fn check_protocol(v: u32) -> Result<(), ClusterError> {
    if v.abs_diff(CLUSTER_PROTOCOL_VERSION) > 1 {
        Err(ClusterError::Protocol(CLUSTER_PROTOCOL_VERSION))
    } else {
        Ok(())
    }
}

async fn h_heartbeat(
    State(s): State<PeerState>,
    Extension(san): Extension<PeerSan>,
    Json(req): Json<HeartbeatReq>,
) -> Result<(StatusCode, Json<HeartbeatResp>), ApiError> {
    let Some(m) = s.inner()?.member.load_full() else {
        let body = HeartbeatResp {
            ready: false,
            is_leader: false,
            leader_id: None,
            reported_load: HashMap::new(),
        };
        return Ok((StatusCode::SERVICE_UNAVAILABLE, Json(body)));
    };
    check_protocol(req.protocol_version)?;
    let expected = format!("node-{}.rt-cluster", req.node_id);
    if san.0.as_deref() != Some(expected.as_str()) {
        return Err(
            ClusterError::Invalid("heartbeat node_id does not match the client certificate".to_string()).into(),
        );
    }
    let lead = m.raft.is_leader();
    if lead && req.node_id != m.node_id && m.raft.nodes().iter().any(|n| n.id == req.node_id) {
        let mut det = lock(&m.detector);
        det.observe(&req.node_id, now_ms(), req.rtt_ms, Load::default());
        drop(det);
        lock(&m.reported).insert(req.node_id.clone(), (req.cpu_pct, req.mem_pct));
    }
    let reported_load = if lead {
        let mut reports = lock(&m.reported).clone();
        reports.insert(m.node_id.clone(), sample_metrics(&m.metrics));
        reports
    } else {
        HashMap::new()
    };
    let body = HeartbeatResp {
        ready: true,
        is_leader: lead,
        leader_id: m.raft.leader_id(),
        reported_load,
    };
    Ok((StatusCode::OK, Json(body)))
}

async fn h_leave(
    State(s): State<PeerState>,
    Extension(san): Extension<PeerSan>,
    Json(req): Json<NodeIdReq>,
) -> Result<Json<Empty>, ApiError> {
    let inner = s.inner()?;
    let m = inner.member()?;
    if san_node_id(&san) != Some(req.node_id.as_str()) {
        return Err(ClusterError::Invalid("a node can only leave on its own behalf".to_string()).into());
    }
    if !m.raft.is_leader() {
        return Err(ApiError {
            error: ClusterError::NotLeader {
                leader: m.raft.leader_id(),
            },
            leader_addr: m.leader_addr(),
        });
    }
    if req.node_id == m.node_id {
        return Err(ClusterError::Invalid("the leader cannot be removed this way".to_string()).into());
    }
    if !m.raft.nodes().iter().any(|n| n.id == req.node_id) {
        return Err(ClusterError::UnknownNode(req.node_id).into());
    }
    m.raft.remove_member(&req.node_id).await?;
    lock(&m.detector).forget(&req.node_id);
    inner.push_event("node.left", Some(req.node_id), serde_json::json!({ "left": true }));
    Ok(Json(Empty {}))
}

async fn h_promote(
    State(s): State<PeerState>,
    Extension(san): Extension<PeerSan>,
    Json(req): Json<NodeIdReq>,
) -> Result<Json<Empty>, ApiError> {
    let m = s.member()?;
    if req.node_id != m.node_id {
        return Err(ClusterError::Invalid("promotion must be requested on the target node".to_string()).into());
    }
    let caller = san_node_id(&san).unwrap_or_default();
    let nodes = m.raft.nodes();
    let trusted = m.raft.leader_id().as_deref() == Some(caller)
        || nodes.iter().any(|n| n.id == caller && n.role == NodeRole::Voter);
    if !trusted {
        return Err(ClusterError::Invalid("only the leader or a voter can request a promotion".to_string()).into());
    }
    {
        let mut last = lock(&m.last_promote);
        if last.is_some_and(|t| t.elapsed() < PROMOTE_COOLDOWN) {
            return Err(
                ClusterError::Invalid("promotion requests are limited to one per 10 seconds".to_string()).into(),
            );
        }
        *last = Some(Instant::now());
    }
    if !m.raft.is_leader() {
        m.raft.elect_now().await?;
    }
    Ok(Json(Empty {}))
}

#[derive(Serialize, Deserialize)]
struct SignReq {
    node_id: String,
    csr_pem: String,
    #[serde(default)]
    joining: bool,
}

#[derive(Serialize, Deserialize)]
struct SignedCert {
    node_cert_pem: String,
}

fn current_member(m: &Member, id: &str) -> bool {
    m.raft.nodes().iter().any(|n| n.id == id && n.state != NodeState::Left)
}

async fn sign_at_holder(m: &Member, req: &SignReq) -> Result<String, ClusterError> {
    if let Some(ca) = &m.ca {
        return ca.sign_node_csr(&req.csr_pem, &req.node_id);
    }
    for n in m.raft.nodes() {
        if n.id == m.node_id || n.state == NodeState::Left {
            continue;
        }
        if let Ok(cert) = m
            .client
            .post_json::<_, SignedCert>(&n.advertise_addr, "/peer/v1/ca/sign", req)
            .await
        {
            return Ok(cert.node_cert_pem);
        }
    }
    Err(ClusterError::Unreachable("cluster CA holder is unavailable".into()))
}

async fn h_sign(
    State(s): State<PeerState>,
    Extension(san): Extension<PeerSan>,
    Json(req): Json<SignReq>,
) -> Result<Json<SignedCert>, ApiError> {
    let m = s.member()?;
    let caller = san_node_id(&san).ok_or_else(|| ClusterError::Invalid("missing node SAN".into()))?;
    // Only the elected leader may authorize a new identity; renewal is self-service
    // for current members. Never trust the CSR's requested subject or SAN.
    let authorized = if req.joining {
        m.raft.leader_id().as_deref() == Some(caller)
            && !m.raft.is_revoked(&req.node_id)
            && !current_member(&m, &req.node_id)
    } else {
        caller == req.node_id && current_member(&m, caller)
    };
    if !authorized {
        return Err(ClusterError::Invalid("certificate signing is not authorized".into()).into());
    }
    let ca =
        m.ca.as_ref()
            .ok_or_else(|| ClusterError::Unreachable("not a CA holder".into()))?;
    Ok(Json(SignedCert {
        node_cert_pem: ca.sign_node_csr(&req.csr_pem, &req.node_id)?,
    }))
}

async fn h_renew(
    State(s): State<PeerState>,
    Extension(san): Extension<PeerSan>,
    Json(mut req): Json<SignReq>,
) -> Result<Json<SignedCert>, ApiError> {
    let m = s.member()?;
    let caller = san_node_id(&san).ok_or_else(|| ClusterError::Invalid("missing node SAN".into()))?;
    if caller != req.node_id || !current_member(&m, caller) {
        return Err(ClusterError::Invalid("renewal requires the member's own certificate".into()).into());
    }
    req.joining = false;
    // A relay cannot impersonate the original caller at the holder: clients send
    // renewal directly to holders using their existing mutual-TLS identity.
    let ca =
        m.ca.as_ref()
            .ok_or_else(|| ClusterError::Unreachable("not a CA holder".into()))?;
    Ok(Json(SignedCert {
        node_cert_pem: ca.sign_node_csr(&req.csr_pem, &req.node_id)?,
    }))
}

async fn renewal_loop(inner: Weak<Inner>, member: Weak<Member>) {
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let (Some(inner), Some(m)) = (inner.upgrade(), member.upgrade()) else {
            return;
        };
        let result = async {
            let cert = std::fs::read_to_string(inner.cluster_dir.join("node.crt"))?;
            if crate::identity::certificate_not_after(&cert)? - now_ms() / 1000 > 30 * 86_400 {
                // Normal certificates need no per-second filesystem reads or ASN.1 parsing.
                tokio::time::sleep(Duration::from_secs(3600)).await;
                return Ok::<(), ClusterError>(());
            }
            if !current_member(&m, &m.node_id) {
                return Ok(());
            }
            let (key, csr) = NodeKeys::generate(&m.node_id)?;
            let cert = sign_at_holder(
                &m,
                &SignReq {
                    node_id: m.node_id.clone(),
                    csr_pem: csr,
                    joining: false,
                },
            )
            .await?;
            let cfg = peer::server_config(&m.ca_pem, &cert, &key)?;
            // One atomic authoritative bundle prevents mismatched cert/key after a crash.
            let bundle = serde_json::to_vec(&(&key, &cert)).map_err(internal)?;
            write_private(&inner.cluster_dir.join("node-identity.json"), &bundle)?;
            write_private(&inner.cluster_dir.join("node.key"), key.as_bytes())?;
            write_private(&inner.cluster_dir.join("node.crt"), cert.as_bytes())?;
            m.client.reload(&m.meta.ca_sha256, &cert, &key)?;
            inner.tls.store(Some(cfg));
            Ok(())
        }
        .await;
        if let Err(error) = result {
            tracing::warn!(%error, "node certificate renewal failed");
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
    }
}

async fn h_join(
    State(s): State<PeerState>,
    Extension(PeerAddr(ip)): Extension<PeerAddr>,
    Json(w): Json<JoinWire>,
) -> Result<Json<JoinResp>, ApiError> {
    let inner = s.inner()?;
    if !inner.join_rate_ok(ip) {
        return Err(ClusterError::Invalid("too many join attempts, retry later".to_string()).into());
    }
    let _slot = inner
        .join_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| ClusterError::Invalid("too many concurrent join attempts, retry later".to_string()))?;
    let m = inner.member()?;
    if !m.raft.is_leader() {
        let addr = m.leader_addr().ok_or_else(|| ClusterError::NotLeader {
            leader: m.raft.leader_id(),
        })?;
        let response = m.client.post_json(&addr, JOIN_PATH, &w).await?;
        return Ok(Json(response));
    }
    check_protocol(w.protocol_version)?;
    if w.node_id.parse::<ulid::Ulid>().is_err() {
        return Err(ClusterError::Invalid("node_id is not a valid id".to_string()).into());
    }
    if m.raft.nodes().iter().any(|n| n.id == w.node_id) {
        return Err(ClusterError::AlreadyMember.into());
    }
    if m.raft.is_revoked(&w.node_id) {
        return Err(ClusterError::Invalid("this node id was removed from the cluster".to_string()).into());
    }
    let advertise = token::normalize_address(&w.advertise_addr, DEFAULT_PEER_PORT)?;
    let priority = w.priority.unwrap_or(50);
    if !valid_priority(priority) {
        return Err(ClusterError::Invalid(format!("priority must be 0-{PRIORITY_MAX}")).into());
    }
    let region = clean_opt(w.region)?;
    let zone = clean_opt(w.zone)?;
    if w.version.len() > MAX_FIELD_LEN {
        return Err(ClusterError::Invalid("version is too long".to_string()).into());
    }
    // The leader will dial this address to admit the joiner: it must not point at loopback or a metadata service.
    check_dialable(&advertise, inner.cfg.allow_loopback).await?;

    // Spend the token before signing, so repeated bad-secret requests cost a raft rejection, not a signature.
    // A signing failure after the burn costs the token (the operator issues another).
    m.raft
        .propose(RaftCommand::BurnJoinToken {
            hash: bound_hash(&w.secret, w.role),
            now_secs: now_ms() / 1000,
        })
        .await?;
    let cert = sign_at_holder(
        &m,
        &SignReq {
            node_id: w.node_id.clone(),
            csr_pem: w.csr_pem.clone(),
            joining: true,
        },
    )
    .await?;

    let node = inner.node_view(
        &w.node_id,
        &NewMember {
            advertise_addr: advertise,
            region,
            zone,
            role: w.role,
            priority,
            version: w.version,
        },
    );
    tokio::spawn(admit(inner.clone(), m.clone(), node));

    let resp = JoinResp {
        cluster_id: m.meta.cluster_id.clone(),
        name: m.meta.name.clone(),
        ca_cert_pem: m.ca_pem.clone(),
        node_cert_pem: cert,
        leader_id: m.node_id.clone(),
        leader_addr: lock(&m.own_addr).clone(),
        cluster_secret_key: Some(ClusterSecretKey::load_or_create(&inner.secret_key_path())?.to_b64()),
    };
    Ok(Json(resp))
}

/// After the join answer: wait for the joiner's listener (it only gets its certificate from that answer), then
/// make it a raft member.
async fn admit(inner: Arc<Inner>, m: Arc<Member>, node: NodeView) {
    let probe = HeartbeatReq {
        node_id: m.node_id.clone(),
        rtt_ms: None,
        protocol_version: CLUSTER_PROTOCOL_VERSION,
        cpu_pct: None,
        mem_pct: None,
    };
    let mut ready = false;
    for _ in 0..240 {
        tokio::time::sleep(Duration::from_millis(250)).await;
        if !m.raft.is_leader() {
            return;
        }
        let call = m
            .client
            .post_json::<_, HeartbeatResp>(&node.advertise_addr, HEARTBEAT_PATH, &probe);
        if let Ok(Ok(r)) = tokio::time::timeout(Duration::from_secs(3), call).await {
            if r.ready {
                ready = true;
                break;
            }
        }
    }
    if !ready {
        tracing::warn!(node = %node.id, "joined node never came up; it was not admitted");
        return;
    }
    for attempt in 0..3 {
        match m.raft.add_member(node.clone(), &node.advertise_addr).await {
            Ok(()) => {
                inner.push_event(
                    "node.joined",
                    Some(node.id.clone()),
                    serde_json::json!({ "role": role_str(node.role) }),
                );
                return;
            }
            Err(e) => {
                tracing::warn!(node = %node.id, attempt, error = %e, "admitting joined node failed");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}
