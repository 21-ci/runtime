//! `ClusterNode::shutdown` / drop stop the node's raft and peer listener; heartbeats carry host metrics.

use std::sync::Arc;
use std::time::{Duration, Instant};

use rt_cluster::ClusterNode;
use rt_config::ClusterConfig;
use rt_types::cluster::{CreateClusterRequest, JoinClusterRequest, JoinTokenRequest, NodeRole, NodeState};

fn cfg() -> ClusterConfig {
    ClusterConfig {
        peer_listen: "127.0.0.1:0".into(),
        advertise_addr: "127.0.0.1:7946".into(),
        allow_loopback: true,
        ..ClusterConfig::default()
    }
}

async fn eventually<F: FnMut() -> bool>(what: &str, mut f: F) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !f() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn refuses(addr: std::net::SocketAddr) -> bool {
    tokio::net::TcpStream::connect(addr).await.is_err()
}

async fn leader_and_follower(
    d1: &std::path::Path,
    d2: &std::path::Path,
) -> (ClusterNode, ClusterNode, std::net::SocketAddr, std::net::SocketAddr) {
    let leader = ClusterNode::open(d1, &cfg()).await.unwrap();
    let lp = leader.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    leader
        .create(CreateClusterRequest {
            name: "x".into(),
            advertise_addr: lp.to_string(),
            region: None,
            zone: None,
            priority: None,
        })
        .await
        .unwrap();
    let follower = ClusterNode::open(d2, &cfg()).await.unwrap();
    let fp = follower.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let token = leader
        .issue_token(JoinTokenRequest {
            role: NodeRole::Voter,
            ttl_secs: Some(300),
        })
        .await
        .unwrap()
        .token;
    follower
        .join(JoinClusterRequest {
            token,
            address: Some(lp.to_string()),
            advertise_addr: fp.to_string(),
            region: None,
            zone: None,
            priority: None,
        })
        .await
        .unwrap();
    let fid = follower.view().node_id;
    let mut up = false;
    let deadline = Instant::now() + Duration::from_secs(30);
    while !up {
        assert!(Instant::now() < deadline, "follower never came up");
        up = leader
            .nodes()
            .await
            .unwrap()
            .iter()
            .any(|n| n.id == fid && n.state == NodeState::Up);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    (leader, follower, lp, fp)
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_closes_peer_port_and_survivor_sees_node_unreachable() {
    let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (leader, follower, _lp, fp) = leader_and_follower(d1.path(), d2.path()).await;
    let fid = follower.view().node_id;
    assert!(!refuses(fp).await);

    follower.shutdown().await;
    follower.shutdown().await; // idempotent
    assert!(refuses(fp).await, "peer port must be closed after shutdown");
    assert!(!follower.is_leader());

    let mut down = false;
    let deadline = Instant::now() + Duration::from_secs(30);
    while !down {
        assert!(Instant::now() < deadline, "survivor never saw the node unreachable");
        down = leader
            .nodes()
            .await
            .unwrap()
            .iter()
            .any(|n| n.id == fid && n.state != NodeState::Up);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn dropping_the_node_closes_its_peer_port() {
    let d = tempfile::tempdir().unwrap();
    let n = ClusterNode::open(d.path(), &cfg()).await.unwrap();
    let p = n.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    assert!(!refuses(p).await);
    drop(n);
    eventually("port closed after drop", || {
        tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(refuses(p)))
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn heartbeats_carry_host_metrics() {
    let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let leader = ClusterNode::open(d1.path(), &cfg()).await.unwrap();
    leader.set_host_metrics(Arc::new(|| (Some(12.5), Some(40.0))));
    let lp = leader.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    leader
        .create(CreateClusterRequest {
            name: "x".into(),
            advertise_addr: lp.to_string(),
            region: None,
            zone: None,
            priority: None,
        })
        .await
        .unwrap();
    let lid = leader.view().node_id;
    let me = leader.nodes().await.unwrap().into_iter().find(|n| n.id == lid).unwrap();
    assert_eq!((me.cpu_pct, me.mem_pct), (Some(12.5), Some(40.0)));

    let follower = ClusterNode::open(d2.path(), &cfg()).await.unwrap();
    follower.set_host_metrics(Arc::new(|| (Some(77.0), None)));
    let fp = follower.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let token = leader
        .issue_token(JoinTokenRequest {
            role: NodeRole::Voter,
            ttl_secs: Some(300),
        })
        .await
        .unwrap()
        .token;
    follower
        .join(JoinClusterRequest {
            token,
            address: Some(lp.to_string()),
            advertise_addr: fp.to_string(),
            region: None,
            zone: None,
            priority: None,
        })
        .await
        .unwrap();
    let fid = follower.view().node_id;
    let mut seen = false;
    let deadline = Instant::now() + Duration::from_secs(30);
    while !seen {
        assert!(Instant::now() < deadline, "leader never saw follower metrics");
        seen = leader
            .nodes()
            .await
            .unwrap()
            .iter()
            .any(|n| n.id == fid && n.cpu_pct == Some(77.0) && n.mem_pct.is_none());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
