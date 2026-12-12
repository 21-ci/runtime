//! In-process multi-node raft harness: every node is a real [`RaftNode`] with an in-memory log, wired through
//! a channel-free in-memory [`RaftTransport`]. Used by the raft integration tests and by dependents' tests.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rt_types::cluster::{ClusterView, NodeRole, NodeState, NodeView};
use tokio::task::JoinHandle;

use super::{RaftNode, RaftNodeConfig, RaftTransport, RpcKind, TransportFuture};
use crate::ClusterError;

type Live = Mutex<HashMap<String, Arc<RaftNode>>>;

/// Routes RPCs to live nodes by id; killed nodes are unreachable.
struct Hub {
    live: Live,
}

impl Hub {
    fn get(&self, id: &str) -> Option<Arc<RaftNode>> {
        self.live.lock().unwrap_or_else(|p| p.into_inner()).get(id).cloned()
    }
}

impl RaftTransport for Hub {
    fn call<'a>(&'a self, node_id: &'a str, _addr: &'a str, kind: RpcKind, body: Vec<u8>) -> TransportFuture<'a> {
        Box::pin(async move {
            let node = self
                .get(node_id)
                .ok_or_else(|| ClusterError::Internal(format!("{node_id} unreachable")))?;
            node.handle_rpc(kind, &body).await
        })
    }
}

fn view_of(id: &str, role: NodeRole) -> NodeView {
    NodeView {
        id: id.to_string(),
        name: format!("name-{id}"),
        advertise_addr: format!("mem://{id}"),
        region: None,
        zone: None,
        role,
        state: NodeState::Up,
        priority: 50,
        weight: 100,
        is_leader: false,
        version: "test".to_string(),
        protocol_version: rt_types::cluster::CLUSTER_PROTOCOL_VERSION,
        last_heartbeat_ms: None,
        rtt_ms: None,
        repl_lag_secs: if role == NodeRole::Witness { None } else { Some(0.0) },
        cpu_pct: None,
        mem_pct: None,
    }
}

/// N-node cluster with ids `n1..nN`. The first non-witness node bootstraps; the rest join as members.
pub struct Cluster {
    hub: Arc<Hub>,
    ids: Vec<String>,
    init: Mutex<Option<JoinHandle<Result<(), ClusterError>>>>,
}

impl Cluster {
    /// Start the nodes in the background (requires a running tokio runtime); use [`Self::wait_for_leader`] to
    /// wait for formation.
    pub fn with_roles(roles: &[NodeRole]) -> Self {
        let hub = Arc::new(Hub {
            live: Mutex::new(HashMap::new()),
        });
        let ids: Vec<String> = (1..=roles.len()).map(|i| format!("n{i}")).collect();
        let spec: Vec<(String, NodeRole)> = ids.iter().cloned().zip(roles.iter().copied()).collect();
        let h = hub.clone();
        let init = tokio::spawn(async move { Self::form(h, spec).await });
        Self {
            hub,
            ids,
            init: Mutex::new(Some(init)),
        }
    }

    async fn form(hub: Arc<Hub>, spec: Vec<(String, NodeRole)>) -> Result<(), ClusterError> {
        for (id, role) in &spec {
            let node = RaftNode::start(
                RaftNodeConfig {
                    node_id: id.clone(),
                    role: *role,
                    addr: format!("mem://{id}"),
                    heartbeat_ms: 50,
                    election_timeout_ms: 300,
                    dir: None,
                },
                hub.clone(),
            )
            .await?;
            hub.live
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(id.clone(), node);
        }
        let Some((first, first_role)) = spec.iter().find(|(_, r)| *r != NodeRole::Witness) else {
            return Err(ClusterError::Invalid("cluster needs a voter".to_string()));
        };
        let leader = hub.get(first).ok_or(ClusterError::NoQuorum)?;
        leader
            .bootstrap(view_of(first, *first_role), &format!("mem://{first}"))
            .await?;
        for (id, role) in spec.iter().filter(|(id, _)| id != first) {
            leader.add_member(view_of(id, *role), &format!("mem://{id}")).await?;
        }
        Ok(())
    }

    pub fn ids(&self) -> Vec<String> {
        self.ids.clone()
    }

    fn live_nodes(&self) -> Vec<Arc<RaftNode>> {
        let g = self.hub.live.lock().unwrap_or_else(|p| p.into_inner());
        self.ids.iter().filter_map(|id| g.get(id).cloned()).collect()
    }

    /// Wait until a live node holds fenced leadership (its epoch bump is applied), every live node agrees on it
    /// and sees the full membership. Panics after `timeout`.
    pub async fn wait_for_leader(&self, timeout: Duration) -> String {
        let deadline = Instant::now() + timeout;
        loop {
            self.reap_init().await;
            if let Some(l) = self.settled() {
                return l;
            }
            assert!(Instant::now() < deadline, "no leader elected within {timeout:?}");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// Surface the outcome of the background formation task once it has finished.
    async fn reap_init(&self) {
        let finished = {
            let mut g = self.init.lock().unwrap_or_else(|p| p.into_inner());
            match g.as_ref() {
                Some(h) if h.is_finished() => g.take(),
                _ => None,
            }
        };
        if let Some(h) = finished {
            match h.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => panic!("cluster formation failed: {e}"),
                Err(e) => panic!("cluster formation task failed: {e}"),
            }
        }
    }

    fn settled(&self) -> Option<String> {
        let live = self.live_nodes();
        let leader = live
            .iter()
            .find(|n| n.is_leader() && n.bumped_leader().as_deref() == Some(n.id()))?;
        let id = leader.id().to_string();
        let ok = live.iter().all(|n| {
            n.leader_id().as_deref() == Some(id.as_str())
                && n.epoch() == leader.epoch()
                && n.nodes().len() == self.ids.len()
        });
        ok.then_some(id)
    }

    /// Stop a node and make it unreachable.
    pub async fn kill(&self, id: &str) {
        // Let formation finish first: shutting a node down mid-join would fail it with "raft stopped".
        let pending = self.init.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(h) = pending {
            match h.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => panic!("cluster formation failed: {e}"),
                Err(e) => panic!("cluster formation task failed: {e}"),
            }
        }
        let node = self.hub.live.lock().unwrap_or_else(|p| p.into_inner()).remove(id);
        if let Some(n) = node {
            n.shutdown().await;
        }
    }

    /// Cluster view as seen by node `id`. Panics when the node is not live.
    pub async fn view(&self, id: &str) -> ClusterView {
        match self.hub.get(id) {
            Some(n) => n.view(),
            None => panic!("node {id} is not live"),
        }
    }

    pub async fn shutdown(self) {
        let h = self.init.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(h) = h {
            h.abort();
        }
        for n in self.live_nodes() {
            n.shutdown().await;
        }
        self.hub.live.lock().unwrap_or_else(|p| p.into_inner()).clear();
    }
}
