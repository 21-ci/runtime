//! Operator flows on a live two-node cluster over loopback mTLS: leave, remove, transfer, forced promote,
//! patch/settings replication, event log, and restart restore from disk.

use rt_cluster::{ClusterError, ClusterNode};
use rt_config::ClusterConfig;
use rt_types::cluster::{
    ClusterSettingsPatch, CreateClusterRequest, JoinClusterRequest, JoinTokenRequest, NodePatch, NodeRole, NodeState,
    PromoteRequest, TransferRequest,
};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

fn cfg() -> ClusterConfig {
    ClusterConfig {
        peer_listen: "127.0.0.1:0".into(),
        advertise_addr: "127.0.0.1:7946".into(),
        allow_loopback: true,
        ..ClusterConfig::default()
    }
}

struct Pair {
    _d1: tempfile::TempDir,
    _d2: tempfile::TempDir,
    leader: ClusterNode,
    joiner: ClusterNode,
    leader_peer: SocketAddr,
    joiner_peer: SocketAddr,
}

async fn eventually<F: FnMut() -> bool>(what: &str, mut f: F) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !f() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn pair_with(role: NodeRole) -> Pair {
    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let leader = ClusterNode::open(d1.path(), &cfg()).await.unwrap();
    let leader_peer = leader.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    leader
        .create(CreateClusterRequest {
            name: "alpha".into(),
            advertise_addr: leader_peer.to_string(),
            region: None,
            zone: None,
            priority: None,
        })
        .await
        .unwrap();
    let joiner = ClusterNode::open(d2.path(), &cfg()).await.unwrap();
    let joiner_peer = joiner.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let token = leader
        .issue_token(JoinTokenRequest {
            role,
            ttl_secs: Some(900),
        })
        .await
        .unwrap()
        .token;
    joiner
        .join(JoinClusterRequest {
            token,
            address: Some(leader_peer.to_string()),
            advertise_addr: joiner_peer.to_string(),
            region: Some("eu".into()),
            zone: Some("a".into()),
            priority: None,
        })
        .await
        .unwrap();
    let jid = joiner.view().node_id;
    eventually("joiner up", || {
        futures_lite_block(leader.nodes())
            .iter()
            .any(|n| n.id == jid && n.state == NodeState::Up)
    })
    .await;
    Pair {
        _d1: d1,
        _d2: d2,
        leader,
        joiner,
        leader_peer,
        joiner_peer,
    }
}

/// Join a third voter so elections are enabled (two voters without a witness never self-elect).
async fn add_voter(p: &Pair) -> (tempfile::TempDir, ClusterNode) {
    let d = tempfile::tempdir().unwrap();
    let n = ClusterNode::open(d.path(), &cfg()).await.unwrap();
    let addr = n.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let token = p
        .leader
        .issue_token(JoinTokenRequest {
            role: NodeRole::Voter,
            ttl_secs: Some(900),
        })
        .await
        .unwrap()
        .token;
    n.join(JoinClusterRequest {
        token,
        address: Some(p.leader_peer.to_string()),
        advertise_addr: addr.to_string(),
        region: None,
        zone: None,
        priority: None,
    })
    .await
    .unwrap();
    let id = n.view().node_id;
    eventually("third up", || {
        futures_lite_block(p.leader.nodes())
            .iter()
            .any(|x| x.id == id && x.state == NodeState::Up)
    })
    .await;
    eventually("elections enabled", || {
        p.leader.elections_enabled() && p.joiner.elections_enabled() && n.elections_enabled()
    })
    .await;
    (d, n)
}

fn futures_lite_block<T>(f: impl std::future::Future<Output = Result<T, ClusterError>>) -> T {
    tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(f)).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn leader_with_members_must_transfer_before_leave_and_remove_self_is_invalid() {
    let p = pair_with(NodeRole::Voter).await;
    let e = p.leader.leave().await.err().unwrap();
    assert_eq!(e.code(), "validation_failed");
    let own = p.leader.view().node_id;
    assert_eq!(
        p.leader.remove_node(&own).await.err().unwrap().code(),
        "validation_failed"
    );
    assert_eq!(
        p.leader.remove_node("ghost").await.err().unwrap().code(),
        "node_not_found"
    );
    assert_eq!(
        p.leader
            .transfer(TransferRequest {
                node_id: "ghost".into()
            })
            .await
            .err()
            .unwrap()
            .code(),
        "node_not_found"
    );
    // transfer to self is a no-op
    let v = p
        .leader
        .transfer(TransferRequest { node_id: own.clone() })
        .await
        .unwrap();
    assert_eq!(v.leader_id.as_deref(), Some(own.as_str()));
}

#[tokio::test(flavor = "multi_thread")]
async fn follower_leave_removes_it_from_the_cluster() {
    let p = pair_with(NodeRole::Voter).await;
    let jid = p.joiner.view().node_id;
    p.joiner.leave().await.unwrap();
    assert_eq!(p.joiner.view().mode, rt_types::cluster::ClusterMode::Single);
    eventually("leader sees Left", || {
        futures_lite_block(p.leader.nodes())
            .iter()
            .all(|n| n.id != jid || n.state == NodeState::Left)
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn leader_removes_member_and_records_event() {
    let p = pair_with(NodeRole::Voter).await;
    let jid = p.joiner.view().node_id;
    p.leader.remove_node(&jid).await.unwrap();
    let ev = p.leader.events(100).await.unwrap();
    assert!(ev
        .iter()
        .any(|e| e.kind == "node.left" && e.node_id.as_deref() == Some(jid.as_str())));
}

#[tokio::test(flavor = "multi_thread")]
async fn transfer_moves_leadership_to_voter_and_old_leader_follows() {
    let p = pair_with(NodeRole::Voter).await;
    let _third = add_voter(&p).await;
    let jid = p.joiner.view().node_id;
    let v = p
        .leader
        .transfer(TransferRequest { node_id: jid.clone() })
        .await
        .unwrap();
    assert_eq!(v.leader_id.as_deref(), Some(jid.as_str()));
    assert!(p.joiner.is_leader());
    eventually("old leader follows", || !p.leader.is_leader()).await;
    // followers reject leader-only operations
    assert_eq!(p.leader.remove_node(&jid).await.err().unwrap().code(), "not_leader");
    assert_eq!(
        p.leader.leader_addr().as_deref(),
        Some(p.joiner_peer.to_string().as_str())
    );
    // a non-leader leave is routed through the leader
    p.leader.leave().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn transfer_to_learner_is_invalid() {
    let p = pair_with(NodeRole::Replica).await;
    let jid = p.joiner.view().node_id;
    let e = p
        .leader
        .transfer(TransferRequest { node_id: jid.clone() })
        .await
        .err()
        .unwrap();
    assert_eq!(e.code(), "validation_failed");
    let e = p
        .leader
        .promote(PromoteRequest {
            node_id: jid.clone(),
            confirm: format!("PROMOTE {jid}"),
        })
        .await
        .err()
        .unwrap();
    assert_eq!(e.code(), "validation_failed");
    let e = p
        .leader
        .promote(PromoteRequest {
            node_id: "ghost".into(),
            confirm: "PROMOTE ghost".into(),
        })
        .await
        .err()
        .unwrap();
    assert_eq!(e.code(), "node_not_found");
}

#[tokio::test(flavor = "multi_thread")]
async fn node_patch_and_settings_replicate_to_followers() {
    let p = pair_with(NodeRole::Voter).await;
    let jid = p.joiner.view().node_id;
    let nv = p
        .leader
        .patch_node(
            &jid,
            NodePatch {
                priority: Some(7),
                weight: Some(33),
                region: Some("us".into()),
                zone: Some("z9".into()),
                drain: Some(true),
                ..NodePatch::default()
            },
        )
        .await
        .unwrap();
    assert_eq!((nv.priority, nv.weight), (7, 33));
    assert_eq!(
        p.leader
            .patch_node(
                &jid,
                NodePatch {
                    weight: Some(101),
                    ..NodePatch::default()
                }
            )
            .await
            .err()
            .unwrap()
            .code(),
        "validation_failed"
    );
    p.leader
        .put_settings(ClusterSettingsPatch {
            expose_heartbeat: Some(true),
            auto_failover: Some(false),
            auto_failback: Some(true),
            ..ClusterSettingsPatch::default()
        })
        .await
        .unwrap();
    eventually("follower has settings", || {
        let s = p.joiner.view().settings;
        s.expose_heartbeat && !s.auto_failover && s.auto_failback
    })
    .await;
    let hb = p.joiner.heartbeat().await.unwrap();
    assert_eq!(hb.weight, 33);
    assert!(!hb.healthy, "a draining node is not healthy");
    assert!(p
        .leader
        .events(100)
        .await
        .unwrap()
        .iter()
        .any(|e| e.kind == "settings.changed"));
}

#[tokio::test(flavor = "multi_thread")]
async fn restart_restores_membership_and_settings_from_disk() {
    let dir = tempfile::tempdir().unwrap();
    let cid;
    {
        let n = ClusterNode::open(dir.path(), &cfg()).await.unwrap();
        let v = n
            .create(CreateClusterRequest {
                name: "persist".into(),
                advertise_addr: "127.0.0.1:7946".into(),
                region: None,
                zone: None,
                priority: None,
            })
            .await
            .unwrap();
        cid = v.cluster_id.clone();
        n.put_settings(ClusterSettingsPatch {
            heartbeat_ms: Some(500),
            election_timeout_ms: Some(3000),
            ..ClusterSettingsPatch::default()
        })
        .await
        .unwrap();
        n.issue_token(JoinTokenRequest {
            role: NodeRole::Voter,
            ttl_secs: None,
        })
        .await
        .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    let n = ClusterNode::open(dir.path(), &cfg()).await.unwrap();
    assert_eq!(n.view().cluster_id, cid);
    eventually("leader after restart", || n.is_leader()).await;
    let s = n.view().settings;
    assert_eq!((s.heartbeat_ms, s.election_timeout_ms), (500, 3000));
    assert_eq!(n.nodes().await.unwrap().len(), 1);
}

async fn churn(n: &ClusterNode, rounds: u32) {
    for i in 0..rounds {
        n.put_settings(ClusterSettingsPatch {
            expose_heartbeat: Some(i % 2 == 0),
            ..ClusterSettingsPatch::default()
        })
        .await
        .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn restart_after_log_compaction_restores_snapshot_and_late_joiner_installs_it() {
    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let leader = ClusterNode::open(d1.path(), &cfg()).await.unwrap();
    let lp = leader.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    leader
        .create(CreateClusterRequest {
            name: "snap".into(),
            advertise_addr: lp.to_string(),
            region: None,
            zone: None,
            priority: None,
        })
        .await
        .unwrap();
    churn(&leader, 700).await;
    leader
        .put_settings(ClusterSettingsPatch {
            expose_heartbeat: Some(true),
            auto_failback: Some(true),
            heartbeat_ms: Some(700),
            election_timeout_ms: Some(4000),
            ..ClusterSettingsPatch::default()
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;

    // A joiner that is behind the purged log must be brought up with a snapshot.
    let joiner = ClusterNode::open(d2.path(), &cfg()).await.unwrap();
    let jp = joiner.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let token = leader
        .issue_token(JoinTokenRequest {
            role: NodeRole::Replica,
            ttl_secs: None,
        })
        .await
        .unwrap()
        .token;
    joiner
        .join(JoinClusterRequest {
            token,
            address: Some(lp.to_string()),
            advertise_addr: jp.to_string(),
            region: None,
            zone: None,
            priority: None,
        })
        .await
        .unwrap();
    eventually("joiner replicated settings", || {
        let s = joiner.view().settings;
        s.auto_failback && s.heartbeat_ms == 700
    })
    .await;
    let cid = leader.view().cluster_id;
    drop(joiner);
    drop(leader);
    tokio::time::sleep(Duration::from_millis(500)).await;

    let again = ClusterNode::open(d1.path(), &cfg()).await.unwrap();
    assert_eq!(again.view().cluster_id, cid);
    let s = again.view().settings;
    assert!(s.auto_failback && s.expose_heartbeat);
    assert_eq!((s.heartbeat_ms, s.election_timeout_ms), (700, 4000));
}
