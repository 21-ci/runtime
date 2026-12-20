//! Election and failback policy: `auto_failover`, witness-less voter pairs, `auto_failback`.

use rt_cluster::ClusterNode;
use rt_config::ClusterConfig;
use rt_types::cluster::{ClusterSettingsPatch, CreateClusterRequest, JoinClusterRequest, JoinTokenRequest, NodeRole};
use std::time::{Duration, Instant};

/// A free loopback port: raft membership records the advertised address, so it must be the real one.
fn free_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    l.local_addr().expect("addr").to_string()
}

fn cfg(addr: &str) -> ClusterConfig {
    ClusterConfig {
        peer_listen: addr.into(),
        advertise_addr: addr.into(),
        allow_loopback: true,
        heartbeat_ms: 200,
        election_timeout_ms: 1000,
        ..ClusterConfig::default()
    }
}

async fn wait_until<F: FnMut() -> bool>(mut cond: F, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn leader(dir: &std::path::Path) -> (ClusterNode, std::net::SocketAddr) {
    let addr = free_addr();
    let node = ClusterNode::open(dir, &cfg(&addr)).await.expect("open");
    node.create(CreateClusterRequest {
        name: "policy".into(),
        advertise_addr: addr.clone(),
        region: None,
        zone: None,
        priority: Some(10),
    })
    .await
    .expect("create");
    let peer = node.serve_peers(addr.parse().unwrap()).await.expect("peers");
    (node, peer)
}

async fn join_voter(leader: &ClusterNode, peer: std::net::SocketAddr, dir: &std::path::Path) -> ClusterNode {
    let token = leader
        .issue_token(JoinTokenRequest {
            role: NodeRole::Voter,
            ttl_secs: Some(900),
        })
        .await
        .expect("token")
        .token;
    let addr = free_addr();
    let joiner = ClusterNode::open(dir, &cfg(&addr)).await.expect("open joiner");
    joiner.serve_peers(addr.parse().unwrap()).await.expect("joiner peers");
    joiner
        .join(JoinClusterRequest {
            token,
            address: Some(peer.to_string()),
            advertise_addr: addr.clone(),
            region: None,
            zone: None,
            priority: Some(90),
        })
        .await
        .expect("join");
    joiner
}

#[tokio::test(flavor = "multi_thread")]
async fn auto_failover_setting_gates_elections() {
    let dir = tempfile::tempdir().unwrap();
    let (node, _) = leader(dir.path()).await;
    wait_until(|| node.elections_enabled(), "elections enabled by default").await;

    node.put_settings(ClusterSettingsPatch {
        auto_failover: Some(false),
        ..Default::default()
    })
    .await
    .expect("disable failover");
    wait_until(|| !node.elections_enabled(), "elections disabled").await;

    node.put_settings(ClusterSettingsPatch {
        auto_failover: Some(true),
        ..Default::default()
    })
    .await
    .expect("enable failover");
    wait_until(|| node.elections_enabled(), "elections re-enabled").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_voters_without_witness_disable_elections_on_both() {
    let (ld, jd) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (l, peer) = leader(ld.path()).await;
    wait_until(|| l.elections_enabled(), "leader elections on while alone").await;
    let j = join_voter(&l, peer, jd.path()).await;
    wait_until(
        || l.view().warning.is_some() && j.view().warning.is_some(),
        "warning replicated",
    )
    .await;
    wait_until(
        || !l.elections_enabled() && !j.elections_enabled(),
        "elections disabled on the pair",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn auto_failback_moves_leadership_to_the_preferred_node() {
    let (ld, jd) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (l, peer) = leader(ld.path()).await;
    let j = join_voter(&l, peer, jd.path()).await;
    let jid = j.view().node_id;
    wait_until(|| l.view().voters == 2, "two voters").await;
    // Failback is off by default: the joiner (priority 90) does not take over by itself.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(l.is_leader(), "no automatic failback unless enabled");

    l.put_settings(ClusterSettingsPatch {
        auto_failback: Some(true),
        ..Default::default()
    })
    .await
    .expect("enable failback");
    wait_until(|| j.is_leader(), "leadership to the higher-priority node").await;
    assert_eq!(j.view().leader_id.as_deref(), Some(jid.as_str()));
}
