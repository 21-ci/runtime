//! `ClusterNode` lifecycle and input validation: leave/re-create, create/join argument checks, non-member
//! behaviour, join redirection from a follower, and the dial-address guard.

use rt_cluster::{ClusterError, ClusterNode};
use rt_config::ClusterConfig;
use rt_types::cluster::{
    ClusterMode, CreateClusterRequest, JoinClusterRequest, JoinTokenRequest, NodePatch, NodeRole, NodeState,
    PromoteRequest, TransferRequest,
};
use std::time::{Duration, Instant};

fn cfg(allow_loopback: bool) -> ClusterConfig {
    ClusterConfig {
        peer_listen: "127.0.0.1:0".into(),
        advertise_addr: "127.0.0.1:7946".into(),
        allow_loopback,
        ..ClusterConfig::default()
    }
}

fn create_req(name: &str, addr: &str) -> CreateClusterRequest {
    CreateClusterRequest {
        name: name.into(),
        advertise_addr: addr.into(),
        region: None,
        zone: None,
        priority: None,
    }
}

fn join_req(token: &str, addr: Option<String>) -> JoinClusterRequest {
    JoinClusterRequest {
        token: token.into(),
        address: addr,
        advertise_addr: "127.0.0.1:7947".into(),
        region: None,
        zone: None,
        priority: None,
    }
}

async fn eventually<F: FnMut() -> bool>(what: &str, mut f: F) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !f() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn non_member_node_refuses_cluster_operations() {
    let d = tempfile::tempdir().unwrap();
    let n = ClusterNode::open(d.path(), &cfg(true)).await.unwrap();
    assert_eq!(n.view().mode, ClusterMode::Single);
    assert!(!n.is_leader() && !n.is_fenced_leader() && !n.elections_enabled());
    assert!(n.leader_addr().is_none() && n.leader_id().is_none());
    let code = |e: ClusterError| e.code();
    assert_eq!(code(n.leave().await.unwrap_err()), "cluster_not_enabled");
    assert_eq!(code(n.nodes().await.unwrap_err()), "cluster_not_enabled");
    assert!(n.events(5).await.unwrap().is_empty());
    assert_eq!(code(n.ca_cert_pem().await.unwrap_err()), "cluster_not_enabled");
    assert_eq!(code(n.remove_node("x").await.unwrap_err()), "cluster_not_enabled");
    assert_eq!(
        code(n.patch_node("x", NodePatch::default()).await.unwrap_err()),
        "cluster_not_enabled"
    );
    assert_eq!(
        code(n.transfer(TransferRequest { node_id: "x".into() }).await.unwrap_err()),
        "cluster_not_enabled"
    );
    assert_eq!(
        code(
            n.promote(PromoteRequest {
                node_id: "x".into(),
                confirm: "PROMOTE x".into()
            })
            .await
            .unwrap_err()
        ),
        "cluster_not_enabled"
    );
    assert_eq!(
        code(
            n.issue_token(JoinTokenRequest {
                role: NodeRole::Voter,
                ttl_secs: None
            })
            .await
            .unwrap_err()
        ),
        "cluster_not_enabled"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn create_validates_input() {
    let d = tempfile::tempdir().unwrap();
    let n = ClusterNode::open(d.path(), &cfg(true)).await.unwrap();
    let code = |e: ClusterError| e.code();
    assert_eq!(
        code(n.create(create_req("   ", "127.0.0.1:7946")).await.unwrap_err()),
        "validation_failed"
    );
    assert_eq!(
        code(
            n.create(create_req(&"x".repeat(65), "127.0.0.1:7946"))
                .await
                .unwrap_err()
        ),
        "validation_failed"
    );
    let mut r = create_req("ok", "127.0.0.1:7946");
    r.priority = Some(101);
    assert_eq!(code(n.create(r).await.unwrap_err()), "validation_failed");
    let mut r = create_req("ok", "127.0.0.1:7946");
    r.region = Some("r".repeat(65));
    assert_eq!(code(n.create(r).await.unwrap_err()), "validation_failed");
    assert_eq!(
        code(n.create(create_req("ok", "")).await.unwrap_err()),
        "validation_failed"
    );
    assert_eq!(
        n.view().mode,
        ClusterMode::Single,
        "failed creates leave no cluster behind"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn join_validates_before_touching_the_network() {
    let d = tempfile::tempdir().unwrap();
    let n = ClusterNode::open(d.path(), &cfg(true)).await.unwrap();
    assert_eq!(
        n.join(join_req("garbage", None)).await.unwrap_err().code(),
        "join_token_malformed"
    );
    n.create(create_req("x", "127.0.0.1:7946")).await.unwrap();
    assert_eq!(
        n.join(join_req("garbage", None)).await.unwrap_err().code(),
        "cluster_already_member"
    );
    assert_eq!(
        n.create(create_req("again", "127.0.0.1:7946"))
            .await
            .unwrap_err()
            .code(),
        "cluster_already_member"
    );
    let big = n
        .issue_token(JoinTokenRequest {
            role: NodeRole::Voter,
            ttl_secs: Some(0),
        })
        .await
        .unwrap_err();
    assert_eq!(big.code(), "validation_failed");
}

#[tokio::test(flavor = "multi_thread")]
async fn join_argument_errors_are_reported() {
    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let leader = ClusterNode::open(d1.path(), &cfg(true)).await.unwrap();
    let lp = leader.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    leader.create(create_req("x", &lp.to_string())).await.unwrap();
    let j = ClusterNode::open(d2.path(), &cfg(true)).await.unwrap();
    let t = tok_inner(&leader).await.unwrap().token;
    let mut r = join_req(&t, Some(lp.to_string()));
    r.priority = Some(200);
    assert_eq!(j.join(r).await.unwrap_err().code(), "validation_failed");
    let mut r = join_req(&t, Some(lp.to_string()));
    r.zone = Some("z".repeat(65));
    assert_eq!(j.join(r).await.unwrap_err().code(), "validation_failed");
    // a dead explicit address falls back to the token's seeds
    let dead = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_addr = dead.local_addr().unwrap();
    drop(dead);
    let t2 = tok_inner(&leader).await.unwrap().token;
    j.join(join_req(&t2, Some(dead_addr.to_string()))).await.unwrap();
    assert_eq!(j.view().mode, ClusterMode::Cluster);
    assert_eq!(j.view().cluster_id, leader.view().cluster_id);
}

#[tokio::test(flavor = "multi_thread")]
async fn dial_guard_refuses_loopback_when_not_allowed() {
    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let leader = ClusterNode::open(d1.path(), &cfg(true)).await.unwrap();
    let lp = leader.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    leader.create(create_req("x", &lp.to_string())).await.unwrap();
    let token = leader
        .issue_token(JoinTokenRequest {
            role: NodeRole::Voter,
            ttl_secs: Some(60),
        })
        .await
        .unwrap()
        .token;
    let strict = ClusterNode::open(d2.path(), &cfg(false)).await.unwrap();
    let e = strict.join(join_req(&token, Some(lp.to_string()))).await.unwrap_err();
    assert_eq!(e.code(), "cluster_unreachable");
    let e = strict
        .join(join_req(&token, Some("169.254.169.254:80".into())))
        .await
        .unwrap_err();
    assert_eq!(e.code(), "cluster_unreachable");
    // the token was never presented, so it is still good for a permissive node
    let d3 = tempfile::tempdir().unwrap();
    let ok = ClusterNode::open(d3.path(), &cfg(true)).await.unwrap();
    ok.join(join_req(&token, Some(lp.to_string()))).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn single_leader_leave_wipes_membership_and_cluster_can_be_recreated() {
    let d = tempfile::tempdir().unwrap();
    let n = ClusterNode::open(d.path(), &cfg(true)).await.unwrap();
    let first = n.create(create_req("one", "127.0.0.1:7946")).await.unwrap();
    let v = n.leave().await.unwrap();
    assert_eq!(v.mode, ClusterMode::Single);
    assert_eq!(v.node_id, first.node_id, "the node identity survives leaving");
    drop(n);
    let n = ClusterNode::open(d.path(), &cfg(true)).await.unwrap();
    assert_eq!(
        n.view().mode,
        ClusterMode::Single,
        "no membership is restored after leave"
    );
    let second = n.create(create_req("two", "127.0.0.1:7946")).await.unwrap();
    assert_ne!(second.cluster_id, first.cluster_id);
}

#[tokio::test(flavor = "multi_thread")]
async fn join_through_a_follower_is_redirected_to_the_leader() {
    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let d3 = tempfile::tempdir().unwrap();
    let leader = ClusterNode::open(d1.path(), &cfg(true)).await.unwrap();
    let lp = leader.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    leader.create(create_req("x", &lp.to_string())).await.unwrap();
    let mk = |role| JoinTokenRequest {
        role,
        ttl_secs: Some(300),
    };
    let follower = ClusterNode::open(d2.path(), &cfg(true)).await.unwrap();
    let fp = follower.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let t = leader.issue_token(mk(NodeRole::Voter)).await.unwrap().token;
    let mut r = join_req(&t, Some(lp.to_string()));
    r.advertise_addr = fp.to_string();
    follower.join(r).await.unwrap();
    let fid = follower.view().node_id;
    eventually("follower up", || {
        futures_block(leader.nodes())
            .iter()
            .any(|n| n.id == fid && n.state == NodeState::Up)
    })
    .await;

    let third = ClusterNode::open(d3.path(), &cfg(true)).await.unwrap();
    let t = leader.issue_token(mk(NodeRole::Replica)).await.unwrap().token;
    // dial the follower; it answers not_leader with the leader's address and the joiner follows it
    let v = third.join(join_req(&t, Some(fp.to_string()))).await.unwrap();
    let lid = leader.view().leader_id;
    assert_eq!(v.cluster_id, leader.view().cluster_id);
    eventually("third follows leader", || third.view().leader_id == lid).await;
    // leader events reflect the join
    eventually("joined event", || {
        futures_block(leader.events(100))
            .iter()
            .any(|e| e.kind == "node.joined")
    })
    .await;
}

fn futures_block<T>(f: impl std::future::Future<Output = Result<T, ClusterError>>) -> T {
    tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(f)).unwrap()
}

async fn tok_inner(l: &ClusterNode) -> Result<rt_types::cluster::JoinTokenResponse, ClusterError> {
    l.issue_token(JoinTokenRequest {
        role: NodeRole::Voter,
        ttl_secs: Some(60),
    })
    .await
}
