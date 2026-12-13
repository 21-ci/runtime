//! Pure replicated state: membership, settings, epochs, join-token hashes.
//!
//! [`StateMachine`] has no I/O; the openraft adapter in `store.rs` drives it from committed log entries.
//! Every command is deterministic (time comes in the command), so all replicas converge.

use std::collections::{BTreeMap, BTreeSet};

use rt_types::cluster::{
    valid_priority, valid_timing, ClusterMode, ClusterSettings, ClusterView, Epoch, NodePatch, NodeRole, NodeState,
    NodeView, CLUSTER_PROTOCOL_VERSION,
};
use serde::{Deserialize, Serialize};

use super::RaftCommand;
use crate::ClusterError;

/// Join-token records older than this past expiry are pruned when a new token is added.
const TOKEN_RETAIN_SECS: i64 = 86_400;
/// Snapshot wire format version.
const SNAPSHOT_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct TokenRecord {
    role: NodeRole,
    expires_at: i64,
    burned: bool,
}

/// Replicated cluster state.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct StateMachine {
    nodes: BTreeMap<String, NodeView>,
    settings: ClusterSettings,
    /// Keyed by lowercase hex of the token secret hash.
    tokens: BTreeMap<String, TokenRecord>,
    epoch: Epoch,
    leader: Option<String>,
    /// Ids of nodes that were removed or left; they can never rejoin (their certificates stay valid until expiry).
    revoked: BTreeSet<String>,
    migrations: super::migration::MigrationAuthority,
}

#[derive(Serialize, Deserialize)]
struct SnapshotWire {
    v: u32,
    nodes: Vec<NodeView>,
    settings: ClusterSettings,
    tokens: BTreeMap<String, TokenRecord>,
    epoch: Epoch,
    leader: Option<String>,
    #[serde(default)]
    revoked: BTreeSet<String>,
    #[serde(default)]
    migrations: super::migration::MigrationAuthority,
}

fn hex(hash: &[u8; 32]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for b in hash {
        out.push(char::from(DIGITS[usize::from(b >> 4)]));
        out.push(char::from(DIGITS[usize::from(b & 0x0f)]));
    }
    out
}

fn check_priority(p: u8) -> Result<(), ClusterError> {
    if valid_priority(p) {
        Ok(())
    } else {
        Err(ClusterError::Invalid(format!("priority {p} is out of range 0-100")))
    }
}

fn check_weight(w: u8) -> Result<(), ClusterError> {
    if w <= 100 {
        Ok(())
    } else {
        Err(ClusterError::Invalid(format!("weight {w} is out of range 0-100")))
    }
}

/// Empty string clears an optional label.
fn label(v: &str) -> Option<String> {
    if v.is_empty() {
        None
    } else {
        Some(v.to_string())
    }
}

impl StateMachine {
    /// Apply one committed command. A rejected command leaves the state untouched.
    pub fn apply(&mut self, cmd: RaftCommand) -> Result<(), ClusterError> {
        match cmd {
            RaftCommand::Migration { change } => {
                use super::migration::MigrationCommand;
                let targets: Vec<&str> = match &change {
                    MigrationCommand::Start { migration } => vec![migration.to.as_str()],
                    MigrationCommand::Configure { placement, .. } => {
                        placement.standbys.iter().map(String::as_str).collect()
                    }
                    MigrationCommand::Failover { to, .. } => vec![to.as_str()],
                    _ => Vec::new(),
                };
                for id in targets {
                    let node = self
                        .nodes
                        .get(id)
                        .ok_or_else(|| ClusterError::UnknownNode(id.to_owned()))?;
                    if node.role == NodeRole::Witness || matches!(node.state, NodeState::Draining | NodeState::Left) {
                        return Err(ClusterError::Invalid("invalid_target".to_owned()));
                    }
                }
                self.migrations.apply(change, self.leader.as_deref())
            }
            RaftCommand::AddNode { node } => {
                check_priority(node.priority)?;
                check_weight(node.weight)?;
                if node.id.is_empty() {
                    return Err(ClusterError::Invalid("node id is empty".to_string()));
                }
                if self.nodes.contains_key(&node.id) {
                    return Err(ClusterError::Invalid(format!("node {} already exists", node.id)));
                }
                if self.revoked.contains(&node.id) {
                    return Err(ClusterError::Invalid(format!(
                        "node {} was removed from the cluster",
                        node.id
                    )));
                }
                self.nodes.insert(node.id.clone(), node);
                Ok(())
            }
            RaftCommand::RemoveNode { node_id } => {
                if self.nodes.remove(&node_id).is_none() {
                    return Err(ClusterError::UnknownNode(node_id));
                }
                self.revoked.insert(node_id.clone());
                if self.leader.as_deref() == Some(node_id.as_str()) {
                    self.leader = None;
                }
                Ok(())
            }
            RaftCommand::PatchNode { node_id, patch } => self.patch_node(&node_id, &patch),
            RaftCommand::PutSettings { patch } => {
                let mut next = self.settings.clone();
                if let Some(v) = patch.expose_heartbeat {
                    next.expose_heartbeat = v;
                }
                if let Some(v) = patch.heartbeat_ms {
                    next.heartbeat_ms = v;
                }
                if let Some(v) = patch.election_timeout_ms {
                    next.election_timeout_ms = v;
                }
                if let Some(v) = patch.auto_failover {
                    next.auto_failover = v;
                }
                if let Some(v) = patch.auto_failback {
                    next.auto_failback = v;
                }
                if patch.clear_blob_store {
                    next.blob_store = None;
                } else if let Some(b) = patch.blob_store {
                    if b.endpoint.is_empty() || b.bucket.is_empty() || b.sealed_credentials.is_empty() {
                        return Err(ClusterError::Invalid(
                            "blob_store needs endpoint, bucket and sealed credentials".to_string(),
                        ));
                    }
                    if b.sealed_credentials == rt_types::cluster::REDACTED {
                        return Err(ClusterError::Invalid("blob_store credentials are redacted".to_string()));
                    }
                    next.blob_store = Some(b);
                }
                if !valid_timing(next.heartbeat_ms, next.election_timeout_ms) {
                    return Err(ClusterError::Invalid(format!(
                        "heartbeat_ms {} / election_timeout_ms {} violate 100-10000 ms and election >= 4 x heartbeat (max 60000)",
                        next.heartbeat_ms, next.election_timeout_ms
                    )));
                }
                self.settings = next;
                Ok(())
            }
            RaftCommand::AddJoinToken { hash, role, expires_at } => {
                self.tokens
                    .retain(|_, t| t.expires_at.saturating_add(TOKEN_RETAIN_SECS) > expires_at);
                self.tokens.entry(hex(&hash)).or_insert(TokenRecord {
                    role,
                    expires_at,
                    burned: false,
                });
                Ok(())
            }
            RaftCommand::BurnJoinToken { hash, now_secs } => {
                let Some(rec) = self.tokens.get_mut(&hex(&hash)) else {
                    return Err(ClusterError::TokenRejected);
                };
                if rec.burned {
                    return Err(ClusterError::TokenRejected);
                }
                if now_secs >= rec.expires_at {
                    return Err(ClusterError::TokenExpired);
                }
                rec.burned = true;
                Ok(())
            }
            RaftCommand::BumpEpoch { leader } => {
                self.epoch = Epoch(self.epoch.0.saturating_add(1));
                self.leader = Some(leader);
                Ok(())
            }
        }
    }

    fn patch_node(&mut self, id: &str, patch: &NodePatch) -> Result<(), ClusterError> {
        if let Some(p) = patch.priority {
            check_priority(p)?;
        }
        if let Some(w) = patch.weight {
            check_weight(w)?;
        }
        let node = self
            .nodes
            .get_mut(id)
            .ok_or_else(|| ClusterError::UnknownNode(id.to_string()))?;
        if let Some(p) = patch.priority {
            node.priority = p;
        }
        if let Some(w) = patch.weight {
            node.weight = w;
        }
        if let Some(role) = patch.role {
            node.role = role;
            if role == NodeRole::Witness {
                node.repl_lag_secs = None;
            }
        }
        if let Some(r) = &patch.region {
            node.region = label(r);
        }
        if let Some(z) = &patch.zone {
            node.zone = label(z);
        }
        match patch.drain {
            Some(true) => node.state = NodeState::Draining,
            Some(false) if node.state == NodeState::Draining => node.state = NodeState::Up,
            _ => {}
        }
        Ok(())
    }

    /// Members sorted by id.
    pub fn nodes(&self) -> Vec<NodeView> {
        self.nodes
            .values()
            .map(|n| {
                let mut n = n.clone();
                n.is_leader = self.leader.as_deref() == Some(n.id.as_str());
                n
            })
            .collect()
    }

    pub fn node(&self, id: &str) -> Option<&NodeView> {
        self.nodes.get(id)
    }

    /// Whether `id` was removed (or left) and so may never rejoin.
    pub fn is_revoked(&self, id: &str) -> bool {
        self.revoked.contains(id)
    }

    pub fn migrations(&self) -> &super::migration::MigrationAuthority {
        &self.migrations
    }

    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    /// Leader recorded by the last committed epoch bump.
    pub fn leader(&self) -> Option<&str> {
        self.leader.as_deref()
    }

    pub fn settings(&self) -> &ClusterSettings {
        &self.settings
    }

    /// Voters for quorum purposes: voters plus witnesses.
    pub fn voter_count(&self) -> u32 {
        let n = self.nodes.values().filter(|n| n.role != NodeRole::Replica).count();
        u32::try_from(n).unwrap_or(u32::MAX)
    }

    /// Cluster view as seen from `node_id`. `term`/`has_quorum` are raft-level facts the caller overlays.
    pub fn snapshot_view(&self, node_id: &str) -> ClusterView {
        let voters = self.voter_count();
        let plain_voters = self.nodes.values().filter(|n| n.role == NodeRole::Voter).count();
        let witnesses = self.nodes.values().filter(|n| n.role == NodeRole::Witness).count();
        let warning = (plain_voters == 2 && witnesses == 0).then(|| {
            "two voters without a witness: automatic failover is unsafe, add a third voter or a witness".to_string()
        });
        ClusterView {
            mode: ClusterMode::Cluster,
            cluster_id: None,
            name: None,
            node_id: node_id.to_string(),
            leader_id: self.leader.clone(),
            term: 0,
            epoch: self.epoch,
            has_quorum: true,
            voters,
            warning,
            protocol_version: CLUSTER_PROTOCOL_VERSION,
            settings: self.settings.redacted(),
        }
    }

    /// Serialize the full state.
    pub fn snapshot(&self) -> Vec<u8> {
        let wire = SnapshotWire {
            v: SNAPSHOT_VERSION,
            nodes: self.nodes.values().cloned().collect(),
            settings: self.settings.clone(),
            tokens: self.tokens.clone(),
            epoch: self.epoch,
            leader: self.leader.clone(),
            revoked: self.revoked.clone(),
            migrations: self.migrations.clone(),
        };
        // Plain data with string map keys: serialization cannot fail.
        serde_json::to_vec(&wire).unwrap_or_default()
    }

    /// Rebuild state from [`Self::snapshot`] bytes.
    pub fn restore(bytes: &[u8]) -> Result<Self, ClusterError> {
        let wire: SnapshotWire = serde_json::from_slice(bytes)
            .map_err(|e| ClusterError::Internal(format!("cluster snapshot is corrupt: {e}")))?;
        if wire.v != SNAPSHOT_VERSION {
            return Err(ClusterError::Internal(format!(
                "cluster snapshot version {} is unsupported",
                wire.v
            )));
        }
        Ok(Self {
            nodes: wire.nodes.into_iter().map(|n| (n.id.clone(), n)).collect(),
            settings: wire.settings,
            tokens: wire.tokens,
            epoch: wire.epoch,
            leader: wire.leader,
            revoked: wire.revoked,
            migrations: wire.migrations,
        })
    }
}

#[cfg(test)]
mod blob_store_tests {
    use rt_types::cluster::{BlobStoreSettings, ClusterSettingsPatch, REDACTED};

    use super::StateMachine;
    use crate::raft::RaftCommand;

    fn sealed() -> BlobStoreSettings {
        BlobStoreSettings {
            endpoint: "http://s3:9000".into(),
            bucket: "b".into(),
            region: "us-east-1".into(),
            prefix: String::new(),
            sealed_credentials: "CIPHERTEXT".into(),
        }
    }

    #[test]
    fn blob_store_replicates_sealed_and_views_are_redacted() {
        let mut sm = StateMachine::default();
        sm.apply(RaftCommand::PutSettings {
            patch: ClusterSettingsPatch {
                blob_store: Some(sealed()),
                ..Default::default()
            },
        })
        .unwrap();
        // Replicas and snapshots keep the ciphertext...
        assert_eq!(
            sm.settings().blob_store.as_ref().unwrap().sealed_credentials,
            "CIPHERTEXT"
        );
        let restored = StateMachine::restore(&sm.snapshot()).unwrap();
        assert_eq!(restored.settings().blob_store, sm.settings().blob_store);
        // ...the API view never does.
        let view = sm.snapshot_view("n1");
        assert_eq!(view.settings.blob_store.unwrap().sealed_credentials, REDACTED);
    }

    #[test]
    fn clear_blob_store_unsets_it() {
        let mut sm = StateMachine::default();
        let set = ClusterSettingsPatch {
            blob_store: Some(sealed()),
            ..Default::default()
        };
        sm.apply(RaftCommand::PutSettings { patch: set }).unwrap();
        let clear = ClusterSettingsPatch {
            clear_blob_store: true,
            ..Default::default()
        };
        sm.apply(RaftCommand::PutSettings { patch: clear }).unwrap();
        assert!(sm.settings().blob_store.is_none());
    }

    #[test]
    fn redacted_placeholder_cannot_be_stored() {
        let mut sm = StateMachine::default();
        let mut b = sealed();
        b.sealed_credentials = REDACTED.into();
        let patch = ClusterSettingsPatch {
            blob_store: Some(b),
            ..Default::default()
        };
        assert!(sm.apply(RaftCommand::PutSettings { patch }).is_err());
        assert!(sm.settings().blob_store.is_none());
    }
}
