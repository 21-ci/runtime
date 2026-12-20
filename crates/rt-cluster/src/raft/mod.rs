//! Raft control plane (openraft 0.10): membership, settings, fencing epochs and join-token hashes.
//!
//! - `sm`: [`StateMachine`], the pure replicated state.
//! - `store`: SQLite log store (`<data_dir>/cluster/cluster.db`) and the openraft state-machine adapter.
//! - `network`: [`RaftTransport`] (implemented over mTLS HTTP by `peer`) and the openraft network client.
//! - `node`: [`RaftNode`], one running raft member (leader epoch bumps, leader-change broadcast, RPC handler).
//! - `testing`: in-process [`testing::Cluster`] harness.
//!
//! Witnesses vote but never campaign (`enable_elect = false`) and are never given data traffic.

use std::fmt;

use rt_types::cluster::{ClusterSettingsPatch, Epoch, NodePatch, NodeRole, NodeView};
use serde::{Deserialize, Serialize};

use crate::ClusterError;

pub mod migration;
mod network;
mod node;
mod sm;
mod store;
pub mod testing;

pub use network::{RaftTransport, RpcKind, TransportFuture};
pub use node::{RaftNode, RaftNodeConfig};
pub use sm::StateMachine;
pub use store::{LogStore, SmHandle};

/// Command replicated through the raft log.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum RaftCommand {
    Migration {
        change: migration::MigrationCommand,
    },
    AddNode {
        node: NodeView,
    },
    RemoveNode {
        node_id: String,
    },
    PatchNode {
        node_id: String,
        patch: NodePatch,
    },
    PutSettings {
        patch: ClusterSettingsPatch,
    },
    AddJoinToken {
        hash: [u8; 32],
        role: NodeRole,
        expires_at: i64,
    },
    BurnJoinToken {
        hash: [u8; 32],
        now_secs: i64,
    },
    BumpEpoch {
        leader: String,
    },
}

impl fmt::Display for RaftCommand {
    /// Variant name only: tokens and settings never reach logs.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Self::Migration { .. } => "Migration",
            Self::AddNode { .. } => "AddNode",
            Self::RemoveNode { .. } => "RemoveNode",
            Self::PatchNode { .. } => "PatchNode",
            Self::PutSettings { .. } => "PutSettings",
            Self::AddJoinToken { .. } => "AddJoinToken",
            Self::BurnJoinToken { .. } => "BurnJoinToken",
            Self::BumpEpoch { .. } => "BumpEpoch",
        };
        f.write_str(name)
    }
}

/// Outcome of applying a command, carried back to the proposer through the log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reply {
    Applied,
    Invalid(String),
    UnknownNode(String),
    TokenRejected,
    TokenExpired,
    Failed(String),
}

impl From<Result<(), ClusterError>> for Reply {
    fn from(r: Result<(), ClusterError>) -> Self {
        match r {
            Ok(()) => Self::Applied,
            Err(ClusterError::Invalid(m)) => Self::Invalid(m),
            Err(ClusterError::UnknownNode(id)) => Self::UnknownNode(id),
            Err(ClusterError::TokenRejected) => Self::TokenRejected,
            Err(ClusterError::TokenExpired) => Self::TokenExpired,
            Err(e) => Self::Failed(e.to_string()),
        }
    }
}

impl Reply {
    pub fn into_result(self) -> Result<(), ClusterError> {
        match self {
            Self::Applied => Ok(()),
            Self::Invalid(m) => Err(ClusterError::Invalid(m)),
            Self::UnknownNode(id) => Err(ClusterError::UnknownNode(id)),
            Self::TokenRejected => Err(ClusterError::TokenRejected),
            Self::TokenExpired => Err(ClusterError::TokenExpired),
            Self::Failed(m) => Err(ClusterError::Internal(m)),
        }
    }
}

openraft::declare_raft_types!(
    /// openraft type configuration: string node ids (ULIDs), commands in, [`Reply`] out.
    pub TypeConfig:
        D = RaftCommand,
        R = Reply,
        NodeId = String,
);

/// Broadcast whenever this node's view of (leader, epoch) changes. Followers may see the new leader a moment
/// before the epoch bump commits; subscribers get a second event once the epoch moves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaderChange {
    pub leader_id: Option<String>,
    pub epoch: Epoch,
    pub term: u64,
}
