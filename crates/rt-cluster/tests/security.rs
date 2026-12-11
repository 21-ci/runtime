//! Security hardening: revoked node ids, peer accept gate, leave/promote authorization, join limits and
//! generic unreachable errors.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use rt_cluster::peer::{cert_pem_sha256, PeerClient, HEARTBEAT_PATH, JOIN_PATH, LEAVE_PATH};
use rt_cluster::raft::{RaftCommand, StateMachine};
use rt_cluster::{ClusterError, ClusterNode};
use rt_config::ClusterConfig;
use rt_types::cluster::{CreateClusterRequest, JoinClusterRequest, JoinTokenRequest, NodeRole, NodeState, NodeView};

fn view(id: &str) -> NodeView {
    NodeView {
        id: id.to_string(),
        name: id.to_string(),
        advertise_addr: format!("{id}.example.com:7946"),
        region: None,
        zone: None,
        role: NodeRole::Voter,
        state: NodeState::Up,
        priority: 50,
        weight: 100,
        is_leader: false,
        version: "test".to_string(),
        protocol_version: 1,
        last_heartbeat_ms: None,
        rtt_ms: None,
        repl_lag_secs: None,
        cpu_pct: None,
        mem_pct: None,
    }
}

#[test]
fn removed_node_id_can_never_be_added_again_even_after_snapshot_restore() {
    let mut sm = StateMachine::default();
    sm.apply(RaftCommand::AddNode { node: view("a") }).unwrap();
    sm.apply(RaftCommand::RemoveNode { node_id: "a".into() }).unwrap();
    assert!(sm.apply(RaftCommand::AddNode { node: view("a") }).is_err());

    let mut restored = StateMachine::restore(&sm.snapshot()).unwrap();
    assert!(restored.is_revoked("a"));
    assert!(restored.apply(RaftCommand::AddNode { node: view("a") }).is_err());
    restored
        .apply(RaftCommand::AddNode { node: view("b") })
        .expect("other ids still join");
}

fn cfg(allow_loopback: bool) -> ClusterConfig {
    let mut c = ClusterConfig::default();
    c.peer_listen = "127.0.0.1:0".into();
    c.advertise_addr = "127.0.0.1:7946".into();
    c.allow_loopback = allow_loopback;
    c
}

struct Pair {
    leader_dir: tempfile::TempDir,
    joiner_dir: tempfile::TempDir,
    leader: ClusterNode,
    joiner: ClusterNode,
    leader_peer: SocketAddr,
    leader_id: String,
    joiner_id: String,
}

async fn token(leader: &ClusterNode, role: NodeRole) -> String {
    leader
        .issue_token(JoinTokenRequest {
            role,
            ttl_secs: Some(900),
        })
        .await
        .expect("token")
        .token
}

fn join_req(token: String, peer: SocketAddr) -> JoinClusterRequest {
    JoinClusterRequest {
        token,
        address: Some(peer.to_string()),
        advertise_addr: "127.0.0.1:7947".into(),
        region: None,
        zone: None,
        priority: None,
    }
}

async fn pair(role: NodeRole) -> Pair {
    let leader_dir = tempfile::tempdir().unwrap();
    let joiner_dir = tempfile::tempdir().unwrap();
    let leader = ClusterNode::open(leader_dir.path(), &cfg(true)).await.expect("open");
    leader
        .create(CreateClusterRequest {
            name: "sec".into(),
            advertise_addr: "127.0.0.1:7946".into(),
            region: None,
            zone: None,
            priority: None,
        })
        .await
        .expect("create");
    let leader_peer = leader.serve_peers("127.0.0.1:0".parse().unwrap()).await.expect("peers");
    let joiner = ClusterNode::open(joiner_dir.path(), &cfg(true))
        .await
        .expect("open joiner");
    let tok = token(&leader, role).await;
    let joined = joiner.join(join_req(tok, leader_peer)).await.expect("join");
    let (leader_id, joiner_id) = (leader.view().node_id, joined.node_id);
    let deadline = Instant::now() + Duration::from_secs(20);
    while !leader
        .nodes()
        .await
        .unwrap()
        .iter()
        .any(|n| n.id == joiner_id && n.state == NodeState::Up)
    {
        assert!(Instant::now() < deadline, "joiner never became Up");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Pair {
        leader_dir,
        joiner_dir,
        leader,
        joiner,
        leader_peer,
        leader_id,
        joiner_id,
    }
}

/// A client presenting the joiner's own member certificate.
async fn member_client(p: &Pair) -> PeerClient {
    let dir = p.joiner_dir.path().join("cluster");
    let ca = p.leader.ca_cert_pem().await.unwrap();
    let cert = std::fs::read_to_string(dir.join("node.crt")).unwrap();
    let key = std::fs::read_to_string(dir.join("node.key")).unwrap();
    PeerClient::mutual(&cert_pem_sha256(&ca).unwrap(), &cert, &key).unwrap()
}

fn heartbeat(id: &str) -> serde_json::Value {
    serde_json::json!({ "node_id": id, "rtt_ms": null, "protocol_version": 1 })
}

#[tokio::test(flavor = "multi_thread")]
async fn removed_member_certificate_is_refused_and_id_cannot_rejoin() {
    let p = pair(NodeRole::Replica).await;
    let client = member_client(&p).await;
    let addr = p.leader_peer.to_string();

    let ok: Result<serde_json::Value, _> = client.post_json(&addr, HEARTBEAT_PATH, &heartbeat(&p.joiner_id)).await;
    assert!(ok.is_ok(), "a current member is accepted: {ok:?}");

    p.leader.remove_node(&p.joiner_id).await.expect("remove");
    let denied: Result<serde_json::Value, _> = client.post_json(&addr, HEARTBEAT_PATH, &heartbeat(&p.joiner_id)).await;
    match denied {
        Err(ClusterError::Internal(m)) => assert!(m.contains("current cluster member"), "{m}"),
        other => panic!("removed member must be refused, got {other:?}"),
    }

    // The same node id with a fresh token is refused too.
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("cluster")).unwrap();
    std::fs::copy(
        p.joiner_dir.path().join("cluster/node_id"),
        dir.path().join("cluster/node_id"),
    )
    .unwrap();
    let again = ClusterNode::open(dir.path(), &cfg(true)).await.unwrap();
    assert_eq!(again.view().node_id, p.joiner_id);
    let tok = token(&p.leader, NodeRole::Replica).await;
    let err = again
        .join(join_req(tok, p.leader_peer))
        .await
        .expect_err("rejoin must fail");
    assert!(err.to_string().contains("removed"), "{err}");
    let _ = &p.leader_dir;
}

#[tokio::test(flavor = "multi_thread")]
async fn member_cannot_evict_another_member_or_force_a_promotion() {
    let p = pair(NodeRole::Replica).await;
    let client = member_client(&p).await;
    let addr = p.leader_peer.to_string();

    let evict: Result<serde_json::Value, _> = client
        .post_json(&addr, LEAVE_PATH, &serde_json::json!({ "node_id": p.leader_id }))
        .await;
    assert!(matches!(evict, Err(ClusterError::Invalid(_))), "got {evict:?}");

    let promote: Result<serde_json::Value, _> = client
        .post_json(
            &addr,
            "/peer/v1/promote",
            &serde_json::json!({ "node_id": p.leader_id }),
        )
        .await;
    assert!(
        matches!(promote, Err(ClusterError::Invalid(_))),
        "a replica cannot request a promotion: {promote:?}"
    );
    assert!(p.leader.is_leader());
    assert!(p.leader.nodes().await.unwrap().iter().any(|n| n.id == p.joiner_id));
    let _ = &p.joiner;
}

#[tokio::test(flavor = "multi_thread")]
async fn join_attempts_are_rate_limited_per_ip() {
    let p = pair(NodeRole::Replica).await;
    let ca = p.leader.ca_cert_pem().await.unwrap();
    let client = PeerClient::pinned(&cert_pem_sha256(&ca).unwrap()).unwrap();
    let addr = p.leader_peer.to_string();
    let body = serde_json::json!({
        "protocol_version": 1, "secret": "nope", "role": "replica",
        "node_id": "01ARZ3NDEKTSV4RRFFQ69G5FAV", "advertise_addr": "127.0.0.1:7999",
        "region": null, "zone": null, "priority": 50, "version": "t", "csr_pem": "x",
    });
    let mut limited = None;
    for i in 0..20 {
        let r: Result<serde_json::Value, _> = client.post_json(&addr, JOIN_PATH, &body).await;
        if let Err(ClusterError::Invalid(m)) = &r {
            if m.contains("too many join attempts") {
                limited = Some(i);
                break;
            }
        }
        assert!(r.is_err(), "a bad secret never joins");
    }
    let at = limited.expect("rate limit must kick in");
    assert!((1..=11).contains(&at), "limited after {at} attempts");
    let _ = &p.joiner;
}

#[tokio::test(flavor = "multi_thread")]
async fn loopback_join_target_is_refused_with_generic_error() {
    let p = pair(NodeRole::Replica).await;
    let tok = token(&p.leader, NodeRole::Replica).await;
    let dir = tempfile::tempdir().unwrap();
    let strict = ClusterNode::open(dir.path(), &cfg(false)).await.unwrap();
    let err = strict
        .join(join_req(tok, p.leader_peer))
        .await
        .expect_err("loopback must be refused");
    assert_eq!(err.code(), "cluster_unreachable");
    assert!(
        !err.to_string().contains(&p.leader_peer.port().to_string()),
        "address leaked: {err}"
    );
    let _ = &p.joiner;
}
