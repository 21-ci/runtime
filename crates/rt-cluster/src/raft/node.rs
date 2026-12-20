//! One running raft member: lifecycle, proposals, leader epoch bumps and the inbound RPC handler.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use openraft::async_runtime::WatchReceiver;
use openraft::error::{ClientWriteError, RaftError};
use openraft::impls::BasicNode;
use openraft::raft::StreamAppendResult;
use openraft::{ChangeMembers, Config, Raft, SnapshotPolicy};
use rt_types::cluster::{ClusterView, Epoch, NodeRole, NodeView};
use serde::de::DeserializeOwned;
use serde::Serialize;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

use super::network::{NetFactory, SnapshotWire};
use super::{LeaderChange, LogStore, RaftCommand, RaftTransport, RpcKind, SmHandle, TypeConfig};
use crate::ClusterError;

/// Static parameters for [`RaftNode::start`].
#[derive(Debug, Clone)]
pub struct RaftNodeConfig {
    pub node_id: String,
    /// Witnesses vote but never campaign.
    pub role: NodeRole,
    /// Advertised peer address (embedded in raft membership).
    pub addr: String,
    pub heartbeat_ms: u64,
    pub election_timeout_ms: u64,
    /// `<data_dir>/cluster`; `None` keeps the log in memory (tests).
    pub dir: Option<PathBuf>,
}

pub struct RaftNode {
    id: String,
    raft: Raft<TypeConfig, SmHandle>,
    sm: SmHandle,
    leader_tx: broadcast::Sender<LeaderChange>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    /// Term (+1; 0 = none) in which this node's epoch bump committed.
    bumped_term: AtomicU64,
}

fn internal<E: std::fmt::Display>(e: E) -> ClusterError {
    ClusterError::Internal(e.to_string())
}

fn write_err(e: RaftError<TypeConfig, ClientWriteError<TypeConfig>>) -> ClusterError {
    match e {
        RaftError::APIError(ClientWriteError::ForwardToLeader(f)) => ClusterError::NotLeader { leader: f.leader_id },
        other => ClusterError::Internal(other.to_string()),
    }
}

fn decode<T: DeserializeOwned>(b: &[u8]) -> Result<T, ClusterError> {
    serde_json::from_slice(b).map_err(|e| ClusterError::Invalid(format!("bad raft rpc body: {e}")))
}

fn encode<T: Serialize>(v: &T) -> Result<Vec<u8>, ClusterError> {
    serde_json::to_vec(v).map_err(internal)
}

impl RaftNode {
    /// Open the store and start raft. The node idles (no leader) until [`Self::bootstrap`] on the first node,
    /// or until a leader adds it as a member.
    pub async fn start(cfg: RaftNodeConfig, transport: Arc<dyn RaftTransport>) -> Result<Arc<Self>, ClusterError> {
        let store = match &cfg.dir {
            Some(dir) => LogStore::open(dir)?,
            None => LogStore::in_memory()?,
        };
        let sm = SmHandle::open(store.clone())?;
        let raft_cfg = Config {
            cluster_name: "21cloud".to_string(),
            heartbeat_interval: cfg.heartbeat_ms,
            // A follower campaigns only after its vote lease (`election_timeout_max`, also the leader lease)
            // plus a randomised `min..=max` timeout, so failover takes `max + rand(min, max)`. Mapping the
            // configured timeout T onto `T/2..=T` bounds failover to 1.5T..2T while keeping lease and fencing
            // consistent (openraft derives both from `max`); `valid_timing` guarantees T/2 >= 2 x heartbeat.
            election_timeout_min: cfg.election_timeout_ms / 2,
            election_timeout_max: cfg.election_timeout_ms,
            enable_elect: cfg.role != NodeRole::Witness,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(500),
            max_in_snapshot_log_to_keep: 100,
            ..Config::default()
        }
        .validate()
        .map_err(internal)?;
        let raft = Raft::new(
            cfg.node_id.clone(),
            Arc::new(raft_cfg),
            NetFactory { transport },
            store,
            sm.clone(),
        )
        .await
        .map_err(internal)?;
        let (leader_tx, _) = broadcast::channel(64);
        let node = Arc::new(Self {
            id: cfg.node_id,
            raft,
            sm,
            leader_tx,
            tasks: Mutex::new(Vec::new()),
            bumped_term: AtomicU64::new(0),
        });
        let watcher = tokio::spawn(Self::watch(Arc::downgrade(&node)));
        node.tasks.lock().unwrap_or_else(|p| p.into_inner()).push(watcher);
        Ok(node)
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    /// Form a new single-member cluster containing this node and register it as a member.
    pub async fn bootstrap(&self, me: NodeView, addr: &str) -> Result<(), ClusterError> {
        let mut members = BTreeMap::new();
        members.insert(self.id.clone(), BasicNode::new(addr));
        self.raft.initialize(members).await.map_err(internal)?;
        self.wait_leader(Duration::from_secs(10)).await?;
        self.propose(RaftCommand::AddNode { node: me }).await
    }

    async fn wait_leader(&self, timeout: Duration) -> Result<(), ClusterError> {
        self.raft
            .wait(Some(timeout))
            .current_leader(self.id.clone(), "self elected")
            .await
            .map(|_| ())
            .map_err(|_| ClusterError::NoQuorum)
    }

    /// Replicate a command; resolves once it is committed and applied locally on the leader.
    pub async fn propose(&self, cmd: RaftCommand) -> Result<(), ClusterError> {
        let migration = matches!(&cmd, RaftCommand::Migration { .. });
        let resp = self.raft.client_write(cmd).await.map_err(write_err)?;
        resp.data.into_result()?;
        if migration {
            // Peer operations consume committed ownership immediately; do not leave
            // their followers waiting for the periodic commit-index heartbeat.
            self.raft.trigger().heartbeat().await.map_err(internal)?;
        }
        Ok(())
    }

    /// Leader only: bring `node` in as a raft member (voters and witnesses vote, replicas only learn) and
    /// record it in the replicated state.
    pub async fn add_member(&self, node: NodeView, addr: &str) -> Result<(), ClusterError> {
        let id = node.id.clone();
        let role = node.role;
        self.raft
            .add_learner(id.clone(), BasicNode::new(addr), true)
            .await
            .map_err(write_err)?;
        self.propose(RaftCommand::AddNode { node }).await?;
        if role != NodeRole::Replica {
            self.raft
                .change_membership(ChangeMembers::AddVoterIds(BTreeSet::from([id])), false)
                .await
                .map_err(write_err)?;
        }
        Ok(())
    }

    /// Leader only: remove `node_id` from raft membership and from the replicated state.
    pub async fn remove_member(&self, node_id: &str) -> Result<(), ClusterError> {
        let id = node_id.to_string();
        self.propose(RaftCommand::RemoveNode { node_id: id.clone() }).await?;
        self.raft
            .change_membership(ChangeMembers::RemoveVoters(BTreeSet::from([id.clone()])), false)
            .await
            .map_err(write_err)?;
        self.raft
            .change_membership(ChangeMembers::RemoveNodes(BTreeSet::from([id])), false)
            .await
            .map_err(write_err)?;
        Ok(())
    }

    /// Cluster view from this node: replicated state overlaid with live raft facts.
    pub fn view(&self) -> ClusterView {
        let m = self.raft.metrics().borrow_watched().clone();
        let mut v = self.sm.snapshot_view(&self.id);
        v.leader_id = m.current_leader.clone();
        v.term = m.current_term;
        v.has_quorum = m.current_leader.is_some();
        v
    }

    pub fn migration_authority(&self) -> super::migration::MigrationAuthority {
        self.sm.migration_authority()
    }

    pub fn sealed_blob_store(&self) -> Option<rt_types::cluster::BlobStoreSettings> {
        self.sm.sealed_blob_store()
    }

    pub fn nodes(&self) -> Vec<NodeView> {
        self.sm.nodes()
    }

    /// Whether `id` was removed or left and may never rejoin.
    pub fn is_revoked(&self, id: &str) -> bool {
        self.sm.is_revoked(id)
    }

    pub fn epoch(&self) -> Epoch {
        self.sm.epoch()
    }

    pub fn leader_id(&self) -> Option<String> {
        self.raft.metrics().borrow_watched().current_leader.clone()
    }

    pub fn is_leader(&self) -> bool {
        self.leader_id().as_deref() == Some(self.id.as_str())
    }

    /// Leader whose epoch bump this node has applied (fenced leadership, not just an election win).
    pub fn bumped_leader(&self) -> Option<String> {
        self.sm.bumped_leader()
    }

    pub fn subscribe(&self) -> broadcast::Receiver<LeaderChange> {
        self.leader_tx.subscribe()
    }

    /// Server side of the raft RPCs; the peer module calls this with the request body.
    pub async fn handle_rpc(&self, kind: RpcKind, body: &[u8]) -> Result<Vec<u8>, ClusterError> {
        match kind {
            RpcKind::Append => {
                let res = self.raft.append_entries(decode(body)?).await.map_err(internal)?;
                let wire: StreamAppendResult<TypeConfig> = res.map_err(Into::into);
                encode(&wire)
            }
            RpcKind::Vote => encode(&self.raft.vote(decode(body)?).await.map_err(internal)?),
            RpcKind::Transfer => encode(
                &self
                    .raft
                    .handle_transfer_leader(decode(body)?)
                    .await
                    .map_err(internal)?,
            ),
            RpcKind::Snapshot => {
                let SnapshotWire { vote, meta, data } = decode(body)?;
                let resp = self
                    .raft
                    .install_full_snapshot(vote, openraft::storage::Snapshot { meta, snapshot: data })
                    .await
                    .map_err(internal)?;
                encode(&resp)
            }
        }
    }

    /// Planned leadership hand-off (leader only): the target campaigns once it has caught up.
    pub async fn transfer_leader(&self, target: &str) -> Result<(), ClusterError> {
        self.raft
            .trigger()
            .transfer_leader(target.to_string())
            .await
            .map_err(internal)
    }

    /// Allow or forbid this node to start elections (policy: `auto_failover`, witness-less pairs). Replicating
    /// and voting continue either way.
    pub fn set_elections(&self, enabled: bool) {
        self.raft.runtime_config().elect(enabled);
    }

    /// Forced election on this node (operator promote), skipping pre-vote.
    pub async fn elect_now(&self) -> Result<(), ClusterError> {
        self.raft.trigger().elect(false).await.map_err(internal)
    }

    pub async fn shutdown(&self) {
        let tasks: Vec<_> = std::mem::take(&mut *self.tasks.lock().unwrap_or_else(|p| p.into_inner()));
        for t in &tasks {
            t.abort();
        }
        let _ = self.raft.shutdown().await;
    }

    /// Leader-change broadcaster and per-term epoch bumper. Holds only a weak reference so dropping the node ends it.
    async fn watch(this: std::sync::Weak<Self>) {
        let Some(node) = this.upgrade() else { return };
        let mut rx = node.raft.metrics();
        drop(node);
        let mut last: Option<LeaderChange> = None;
        let mut bump: Option<JoinHandle<()>> = None;
        loop {
            let tick = tokio::time::timeout(Duration::from_millis(200), rx.changed()).await;
            if let Ok(Err(_)) = tick {
                break;
            }
            let Some(node) = this.upgrade() else { break };
            let m = rx.borrow_watched().clone();
            let leader = m.current_leader.clone();
            if leader.as_deref() == Some(node.id.as_str())
                && m.state.is_leader()
                && node.bumped_term.load(Ordering::Acquire) != m.current_term.saturating_add(1)
                && bump.as_ref().is_none_or(JoinHandle::is_finished)
            {
                let w = this.clone();
                let term = m.current_term;
                bump = Some(tokio::spawn(async move {
                    let Some(n) = w.upgrade() else { return };
                    let cmd = RaftCommand::BumpEpoch { leader: n.id.clone() };
                    if n.propose(cmd).await.is_ok() {
                        n.bumped_term.store(term.saturating_add(1), Ordering::Release);
                    }
                }));
            }
            let cur = LeaderChange {
                leader_id: leader,
                epoch: node.sm.epoch(),
                term: m.current_term,
            };
            if last.as_ref() != Some(&cur) {
                last = Some(cur.clone());
                let _ = node.leader_tx.send(cur);
            }
        }
    }
}
