//! Multi-node cluster contract (docs/design/multi-node.md, phase 0+1: active-passive failover).
//!
//! Shared by `rt-cluster` (implementation), `rt-api` (`/v1/cluster/*` handlers), `rt-cli` and the
//! runtime-web console. JSON field names are the wire contract; do not rename.

use serde::{Deserialize, Serialize};

/// Peer protocol version; a node refuses peers whose version differs by more than one.
pub const CLUSTER_PROTOCOL_VERSION: u32 = 1;
/// Join token prefix: `rtc1.` + base64url(no pad) of the JSON [`JoinTokenBody`].
pub const JOIN_TOKEN_PREFIX: &str = "rtc1.";
/// Header carried by a forwarded request; a request that already has it is never forwarded again.
pub const HOP_HEADER: &str = "x-rt-hop";
/// Header naming the node that finally served a forwarded request.
pub const SERVED_BY_HEADER: &str = "x-rt-served-by";
/// Dedupe key of a schedule fire: `<schedule_id>@<scheduled_for unix secs>`.
pub const FIRE_ID_HEADER: &str = "x-rt-fire-id";

/// Node priority bounds: higher wins leadership when healthy and caught up (preferred primary).
pub const PRIORITY_MIN: u8 = 0;
pub const PRIORITY_MAX: u8 = 100;
pub const PRIORITY_DEFAULT: u8 = 50;

/// Fencing epoch: bumped by every leader change. Writes, WAL segments and schedule fires carry it;
/// a store rejects anything with an epoch lower than the one it has seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default)]
#[serde(transparent)]
pub struct Epoch(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClusterMode {
    /// No cluster configured; every `/v1/cluster` mutation except create/join answers 409 `cluster_not_enabled`.
    Single,
    Cluster,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeRole {
    /// Raft voter that holds data and can lead.
    Voter,
    /// Holds replicated data, does not vote.
    Replica,
    /// Votes only; never receives tenant data, never leads.
    Witness,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeState {
    Joining,
    Up,
    /// Missed heartbeats for more than `suspect_after` but less than the election timeout.
    Suspect,
    Down,
    Draining,
    Left,
}

/// Body of a join token. Single use (the secret is burned on first successful join), TTL ≤ 24 h.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinTokenBody {
    pub v: u32,
    pub cluster_id: String,
    /// `host:port` peer addresses of current members; host is an IP literal or a DNS name.
    pub seeds: Vec<String>,
    /// Lowercase hex SHA-256 of the cluster CA certificate (DER); the joiner pins it.
    pub ca_sha256: String,
    /// base64url 32 random bytes; the leader stores only its SHA-256.
    pub secret: String,
    pub role: NodeRole,
    /// Unix seconds.
    pub expires_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterView {
    pub mode: ClusterMode,
    pub cluster_id: Option<String>,
    pub name: Option<String>,
    pub node_id: String,
    pub leader_id: Option<String>,
    pub term: u64,
    pub epoch: Epoch,
    /// True when a majority of voters (witnesses included) is reachable.
    pub has_quorum: bool,
    pub voters: u32,
    /// Set when the cluster has exactly two voters and no witness: automatic failover is unsafe.
    pub warning: Option<String>,
    pub protocol_version: u32,
    pub settings: ClusterSettings,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeView {
    pub id: String,
    pub name: String,
    pub advertise_addr: String,
    pub region: Option<String>,
    pub zone: Option<String>,
    pub role: NodeRole,
    pub state: NodeState,
    pub priority: u8,
    /// Load-balancing weight 0–100 (0 = receives no balanced traffic).
    pub weight: u8,
    pub is_leader: bool,
    pub version: String,
    pub protocol_version: u32,
    /// Unix millis of the last heartbeat seen from this node (None for self).
    pub last_heartbeat_ms: Option<i64>,
    pub rtt_ms: Option<f64>,
    /// Replication lag behind the leader in seconds (0 for the leader, None for witnesses).
    pub repl_lag_secs: Option<f64>,
    /// CPU busy 0–100 and memory committed/budget 0–100 as last reported.
    pub cpu_pct: Option<f64>,
    pub mem_pct: Option<f64>,
}

/// Cluster-wide settings (replicated through the raft log).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterSettings {
    /// Expose `GET /v1/cluster/heartbeat` without auth on the public ingress for external load balancers.
    pub expose_heartbeat: bool,
    pub heartbeat_ms: u32,
    pub election_timeout_ms: u32,
    /// When false a leader loss only raises an alarm; an operator promotes by hand.
    pub auto_failover: bool,
    /// When true a recovered higher-priority node takes leadership back once caught up.
    pub auto_failback: bool,
}

impl Default for ClusterSettings {
    fn default() -> Self {
        Self {
            expose_heartbeat: false,
            heartbeat_ms: 500,
            election_timeout_ms: 4000,
            auto_failover: true,
            auto_failback: false,
        }
    }
}

/// `POST /v1/cluster`: turn this single node into a one-member cluster and become leader.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateClusterRequest {
    pub name: String,
    /// `host:port` peers use to reach this node (IP or DNS name).
    pub advertise_addr: String,
    pub region: Option<String>,
    pub zone: Option<String>,
    pub priority: Option<u8>,
}

/// `POST /v1/cluster/join`: join an existing cluster. `address` (IP or domain, optional `:port`)
/// is tried before the token's seeds. Answers 202 with the view in `Joining` state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinClusterRequest {
    pub token: String,
    pub address: Option<String>,
    pub advertise_addr: String,
    pub region: Option<String>,
    pub zone: Option<String>,
    pub priority: Option<u8>,
}

/// `POST /v1/cluster/join-tokens`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinTokenRequest {
    pub role: NodeRole,
    /// Default 900, max 86400.
    pub ttl_secs: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinTokenResponse {
    pub token: String,
    pub expires_at: i64,
}

/// `PUT /v1/cluster/nodes/{id}`; absent fields stay unchanged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct NodePatch {
    pub priority: Option<u8>,
    pub weight: Option<u8>,
    pub role: Option<NodeRole>,
    pub region: Option<String>,
    pub zone: Option<String>,
    pub drain: Option<bool>,
}

/// `PUT /v1/cluster/settings`; absent fields stay unchanged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ClusterSettingsPatch {
    pub expose_heartbeat: Option<bool>,
    pub heartbeat_ms: Option<u32>,
    pub election_timeout_ms: Option<u32>,
    pub auto_failover: Option<bool>,
    pub auto_failback: Option<bool>,
}

/// `POST /v1/cluster/promote` (forced, possible data loss): `confirm` must equal `PROMOTE <node_id>`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromoteRequest {
    pub node_id: String,
    pub confirm: String,
}

/// `POST /v1/cluster/leader/transfer` (planned, waits for the target to catch up).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransferRequest {
    pub node_id: String,
}

/// Public `GET /v1/cluster/heartbeat` body (only when `expose_heartbeat`); 200 when this node
/// can serve traffic (up, not draining, has quorum), else 503 with the same body.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeartbeatView {
    pub node_id: String,
    pub healthy: bool,
    pub is_leader: bool,
    pub state: NodeState,
    pub weight: u8,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterEvent {
    pub at_ms: i64,
    /// `node.joined`, `node.left`, `node.suspect`, `node.down`, `node.up`, `leader.changed`,
    /// `settings.changed`, `promote.forced`.
    pub kind: String,
    pub node_id: Option<String>,
    pub detail: serde_json::Value,
}

/// Validation limits shared by the API and the console.
pub fn valid_priority(p: u8) -> bool {
    p <= PRIORITY_MAX
}
/// `heartbeat_ms` 100–10000; `election_timeout_ms` ≥ 4 × heartbeat and ≤ 60000.
pub fn valid_timing(heartbeat_ms: u32, election_timeout_ms: u32) -> bool {
    (100..=10_000).contains(&heartbeat_ms)
        && election_timeout_ms >= heartbeat_ms.saturating_mul(4)
        && election_timeout_ms <= 60_000
}
