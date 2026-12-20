//! Multi-node cluster (docs/design/multi-node.md, phase 0+1: active-passive failover).
//!
//! Module owners (one writer each):
//! - `token`: join token encode/decode/verify (`rtc1.` + base64url JSON, single use, TTL).
//! - `identity`: node id (ULID persisted in `<data_dir>/cluster/node_id`), cluster CA, node certs (rcgen), CSR signing.
//! - `peer`: mTLS peer listener + client (`/peer/v1/*`), cert pinning to the cluster CA, hop header.
//! - `health`: heartbeats, failure detector (up/suspect/down), rtt, load samples, priority/failback policy.
//! - `raft`: openraft type config, SQLite log store (`cluster.db`), state machine (membership, settings,
//!   epochs, join-token hashes), network over `peer`, witness mode, leader change notifications.
//! - `node`: [`ClusterNode`], the facade `rt-server` wires into `rt-api`'s `ClusterControl`.

pub mod health;
pub mod identity;
pub mod node;
pub mod peer;
pub mod raft;
pub mod secrets;
pub mod token;

pub use node::{ClusterNode, HostMetrics, LeaderChange};

/// Errors surfaced to the control API; `code()` is the wire error code.
#[derive(Debug, thiserror::Error)]
pub enum ClusterError {
    #[error("cluster is not enabled on this node")]
    NotEnabled,
    #[error("this node is already in a cluster")]
    AlreadyMember,
    #[error("join token is malformed")]
    TokenMalformed,
    #[error("join token has expired")]
    TokenExpired,
    #[error("join token was already used or is unknown")]
    TokenRejected,
    #[error("cluster CA fingerprint does not match the token")]
    CaMismatch,
    #[error("no seed or address could be reached: {0}")]
    Unreachable(String),
    #[error("this node is not the leader")]
    NotLeader { leader: Option<String> },
    #[error("no quorum")]
    NoQuorum,
    #[error("unknown node {0}")]
    UnknownNode(String),
    #[error("invalid value: {0}")]
    Invalid(String),
    #[error("confirmation text does not match")]
    ConfirmMismatch,
    #[error("peer protocol version {0} is not compatible")]
    Protocol(u32),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Internal(String),
}

impl ClusterError {
    /// Stable error code for the API envelope.
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotEnabled => "cluster_not_enabled",
            Self::AlreadyMember => "cluster_already_member",
            Self::TokenMalformed => "join_token_malformed",
            Self::TokenExpired => "join_token_expired",
            Self::TokenRejected => "join_token_rejected",
            Self::CaMismatch => "cluster_ca_mismatch",
            Self::Unreachable(_) => "cluster_unreachable",
            Self::NotLeader { .. } => "not_leader",
            Self::NoQuorum => "no_quorum",
            Self::UnknownNode(_) => "node_not_found",
            Self::Invalid(_) => "validation_failed",
            Self::ConfirmMismatch => "confirmation_mismatch",
            Self::Protocol(_) => "cluster_protocol_mismatch",
            Self::Io(_) | Self::Internal(_) => "internal",
        }
    }
}
