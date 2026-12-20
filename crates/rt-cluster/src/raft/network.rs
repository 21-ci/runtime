//! Raft RPC transport. The `peer` module implements [`RaftTransport`] over mTLS HTTP; tests use an in-process one.
//! Bodies are serde_json encodings of the openraft request/response types.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use openraft::error::{NetworkError, RPCError, StreamingError, Unreachable};
use openraft::network::v2::RaftNetworkV2;
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, SnapshotResponse, StreamAppendResult, TransferLeaderRequest, TransferLeaderResponse,
    VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{SnapshotMetaOf, SnapshotOf, VoteOf};
use openraft::{impls::BasicNode, RaftNetworkFactory};
use serde::{Deserialize, Serialize};

use super::TypeConfig;
use crate::ClusterError;

/// Which raft RPC a body carries; maps to `/peer/v1/raft/{append,vote,snapshot,transfer}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RpcKind {
    Append,
    Vote,
    Snapshot,
    Transfer,
}

impl RpcKind {
    pub fn path(self) -> &'static str {
        match self {
            Self::Append => "/peer/v1/raft/append",
            Self::Vote => "/peer/v1/raft/vote",
            Self::Snapshot => "/peer/v1/raft/snapshot",
            Self::Transfer => "/peer/v1/raft/transfer",
        }
    }
}

pub type TransportFuture<'a> = Pin<Box<dyn Future<Output = Result<Vec<u8>, ClusterError>> + Send + 'a>>;

/// Delivers one raft RPC to a peer and returns the raw response body.
pub trait RaftTransport: Send + Sync + 'static {
    /// `addr` is the peer's advertised address; `node_id` identifies it for transports that route by id.
    fn call<'a>(&'a self, node_id: &'a str, addr: &'a str, kind: RpcKind, body: Vec<u8>) -> TransportFuture<'a>;
}

#[derive(Serialize, Deserialize)]
pub(super) struct SnapshotWire {
    pub vote: VoteOf<TypeConfig>,
    pub meta: SnapshotMetaOf<TypeConfig>,
    pub data: Vec<u8>,
}

pub(super) struct NetFactory {
    pub transport: Arc<dyn RaftTransport>,
}

pub(super) struct NetClient {
    transport: Arc<dyn RaftTransport>,
    target: String,
    addr: String,
}

impl RaftNetworkFactory<TypeConfig> for NetFactory {
    type Network = NetClient;

    async fn new_client(&mut self, target: String, node: &BasicNode) -> NetClient {
        NetClient {
            transport: self.transport.clone(),
            target,
            addr: node.addr.clone(),
        }
    }
}

impl NetClient {
    async fn rpc<Req: Serialize, Resp: serde::de::DeserializeOwned>(
        &self,
        kind: RpcKind,
        req: &Req,
    ) -> Result<Resp, RPCError<TypeConfig>> {
        let body = serde_json::to_vec(req).map_err(|e| RPCError::Network(NetworkError::new(&e)))?;
        let out = self
            .transport
            .call(&self.target, &self.addr, kind, body)
            .await
            .map_err(|e| RPCError::Unreachable(Unreachable::new(&e)))?;
        serde_json::from_slice(&out).map_err(|e| RPCError::Network(NetworkError::new(&e)))
    }
}

impl RaftNetworkV2<TypeConfig> for NetClient {
    type SnapshotData = Vec<u8>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<openraft::raft::AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let res: StreamAppendResult<TypeConfig> = self.rpc(RpcKind::Append, &rpc).await?;
        Ok(res.map_err(Into::into))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.rpc(RpcKind::Vote, &rpc).await
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, Vec<u8>>,
        _cancel: impl Future<Output = openraft::error::ReplicationClosed> + Send + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let wire = SnapshotWire {
            vote,
            meta: snapshot.meta,
            data: snapshot.snapshot,
        };
        let res: Result<SnapshotResponse<TypeConfig>, RPCError<TypeConfig>> = self.rpc(RpcKind::Snapshot, &wire).await;
        res.map_err(|e| match e {
            RPCError::Timeout(t) => StreamingError::Timeout(t),
            RPCError::Unreachable(u) => StreamingError::Unreachable(u),
            RPCError::Network(n) => StreamingError::Network(n),
            RPCError::RemoteError(r) => StreamingError::Network(NetworkError::new(&r)),
        })
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<TransferLeaderResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.rpc(RpcKind::Transfer, &req).await
    }
}
