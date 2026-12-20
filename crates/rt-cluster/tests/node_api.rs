//! `ClusterNode` facade contract: single-member create, token issue, validation errors,
//! heartbeat, and two-node join over a real loopback peer listener (mTLS, token burn, CA pin).
//!
//! Assumed API (implemented in phase C):
//! - `ClusterNode::open(data_dir: &Path, cfg: &rt_config::ClusterConfig) -> Result<ClusterNode, ClusterError>` (async).
//! - async: `create(req)`, `join(req)`, `nodes()`, `issue_token(req)`, `patch_node(id, patch)`,
//!   `put_settings(patch)`, `promote(req)`, `heartbeat()`, `events(limit)`, `ca_cert_pem()`.
//! - sync: `view()`, `is_leader()`, `leader_addr()`, `epoch()`.
//! - `serve_peers(addr: SocketAddr) -> Result<SocketAddr, ClusterError>` (async): starts the node-owned
//!   `PeerServer` on `addr` and returns the bound address.

use rt_cluster::token::{check_fresh, decode, encode, new_secret};
use rt_cluster::{ClusterError, ClusterNode};
use rt_config::ClusterConfig;
use rt_types::cluster::{
    ClusterMode, ClusterSettings, ClusterSettingsPatch, CreateClusterRequest, JoinClusterRequest, JoinTokenBody,
    JoinTokenRequest, NodePatch, NodeRole, NodeState, PromoteRequest, JOIN_TOKEN_PREFIX,
};
use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs() as i64
}

fn cfg() -> ClusterConfig {
    ClusterConfig {
        peer_listen: "127.0.0.1:0".into(),
        advertise_addr: "127.0.0.1:7946".into(),
        allow_loopback: true,
        ..ClusterConfig::default()
    }
}

fn create_req(name: &str) -> CreateClusterRequest {
    CreateClusterRequest {
        name: name.into(),
        advertise_addr: "127.0.0.1:7946".into(),
        region: None,
        zone: None,
        priority: None,
    }
}

fn expect_err<T>(r: Result<T, ClusterError>) -> ClusterError {
    match r {
        Ok(_) => panic!("expected an error, got Ok"),
        Err(e) => e,
    }
}

fn is_lower_hex_64(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

async fn single_leader(dir: &Path) -> ClusterNode {
    let node = ClusterNode::open(dir, &cfg()).await.expect("open node");
    node.create(create_req("alpha")).await.expect("create cluster");
    node
}

// ---------- single-member cluster ----------

#[tokio::test(flavor = "multi_thread")]
async fn create_makes_single_member_leader() {
    let dir = tempfile::tempdir().unwrap();
    let node = ClusterNode::open(dir.path(), &cfg()).await.unwrap();
    let view = node.create(create_req("alpha")).await.expect("create");

    assert_eq!(view.mode, ClusterMode::Cluster);
    assert_eq!(view.name.as_deref(), Some("alpha"));
    assert!(view.cluster_id.as_deref().is_some_and(|c| !c.is_empty()));
    assert_eq!(view.voters, 1);
    assert_eq!(view.leader_id.as_deref(), Some(view.node_id.as_str()));
    assert!(view.has_quorum);
    assert!(
        view.epoch.0 >= 1,
        "epoch must be bumped by the first leadership, got {:?}",
        view.epoch
    );
    assert!(
        view.warning.is_none(),
        "single voter must not raise the two-voter warning"
    );
    assert_eq!(view.settings, ClusterSettings::default());
    assert!(node.is_leader());
    assert_eq!(node.leader_addr().as_deref(), Some("127.0.0.1:7946"));
    assert!(node.epoch().0 >= 1);

    let nodes = node.nodes().await.expect("nodes");
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].id, view.node_id);
    assert!(nodes[0].is_leader);
    assert_eq!(nodes[0].state, NodeState::Up);
}

#[tokio::test(flavor = "multi_thread")]
async fn create_twice_is_already_member() {
    let dir = tempfile::tempdir().unwrap();
    let node = single_leader(dir.path()).await;
    let err = expect_err(node.create(create_req("beta")).await);
    assert!(matches!(err, ClusterError::AlreadyMember), "got {err:?}");
    assert_eq!(err.code(), "cluster_already_member");
}

#[tokio::test(flavor = "multi_thread")]
async fn issue_token_on_leader_returns_verifiable_rtc1_token() {
    let dir = tempfile::tempdir().unwrap();
    let node = single_leader(dir.path()).await;
    let view = node.view();
    let before = now_secs();

    let resp = node
        .issue_token(JoinTokenRequest {
            role: NodeRole::Voter,
            ttl_secs: Some(900),
        })
        .await
        .expect("issue token");
    assert!(resp.token.starts_with(JOIN_TOKEN_PREFIX));

    let body: JoinTokenBody = decode(&resp.token).expect("token decodes");
    assert_eq!(body.v, 1);
    assert_eq!(body.role, NodeRole::Voter);
    assert_eq!(Some(body.cluster_id.clone()), view.cluster_id);
    assert!(
        body.seeds.iter().any(|s| s == "127.0.0.1:7946"),
        "seeds {:?}",
        body.seeds
    );
    assert!(
        is_lower_hex_64(&body.ca_sha256),
        "ca_sha256 must be lowercase hex sha256, got {:?}",
        body.ca_sha256
    );
    assert_eq!(resp.expires_at, body.expires_at);
    assert!(
        body.expires_at >= before + 900 && body.expires_at <= now_secs() + 900,
        "ttl 900 honoured"
    );
    check_fresh(&body, now_secs()).expect("fresh token passes check_fresh");

    // Every issue draws a fresh one-time secret.
    let second = node
        .issue_token(JoinTokenRequest {
            role: NodeRole::Witness,
            ttl_secs: None,
        })
        .await
        .expect("second token");
    let body2 = decode(&second.token).unwrap();
    assert_ne!(body.secret, body2.secret);
    assert_eq!(body2.role, NodeRole::Witness);
    let default_ttl = body2.expires_at - now_secs();
    assert!(
        default_ttl > 800 && default_ttl <= 900,
        "default ttl is 900s, got {default_ttl}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn issue_token_ttl_above_24h_is_invalid() {
    let dir = tempfile::tempdir().unwrap();
    let node = single_leader(dir.path()).await;
    let err = expect_err(
        node.issue_token(JoinTokenRequest {
            role: NodeRole::Voter,
            ttl_secs: Some(86_401),
        })
        .await,
    );
    assert_eq!(err.code(), "validation_failed", "got {err:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn patch_node_priority_above_100_is_invalid() {
    let dir = tempfile::tempdir().unwrap();
    let node = single_leader(dir.path()).await;
    let id = node.view().node_id;

    let err = expect_err(
        node.patch_node(
            &id,
            NodePatch {
                priority: Some(101),
                ..Default::default()
            },
        )
        .await,
    );
    assert!(matches!(err, ClusterError::Invalid(_)), "got {err:?}");
    assert_eq!(err.code(), "validation_failed");

    // The rejected patch must not have changed the stored priority (default 50).
    let me = node.nodes().await.unwrap().into_iter().find(|n| n.id == id).unwrap();
    assert_eq!(me.priority, 50);
}

#[tokio::test(flavor = "multi_thread")]
async fn patch_node_priority_100_is_applied() {
    let dir = tempfile::tempdir().unwrap();
    let node = single_leader(dir.path()).await;
    let id = node.view().node_id;
    node.patch_node(
        &id,
        NodePatch {
            priority: Some(100),
            ..Default::default()
        },
    )
    .await
    .expect("100 is the inclusive maximum");
    let me = node.nodes().await.unwrap().into_iter().find(|n| n.id == id).unwrap();
    assert_eq!(me.priority, 100);
}

#[tokio::test(flavor = "multi_thread")]
async fn patch_unknown_node_is_node_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let node = single_leader(dir.path()).await;
    let err = expect_err(
        node.patch_node(
            "01HNOSUCHNODE000000000000000",
            NodePatch {
                weight: Some(10),
                ..Default::default()
            },
        )
        .await,
    );
    assert!(matches!(err, ClusterError::UnknownNode(_)), "got {err:?}");
    assert_eq!(err.code(), "node_not_found");
}

#[tokio::test(flavor = "multi_thread")]
async fn put_settings_rejects_invalid_timing() {
    let dir = tempfile::tempdir().unwrap();
    let node = single_leader(dir.path()).await;

    // heartbeat below 100 ms
    let e1 = expect_err(
        node.put_settings(ClusterSettingsPatch {
            heartbeat_ms: Some(50),
            ..Default::default()
        })
        .await,
    );
    assert_eq!(e1.code(), "validation_failed", "heartbeat 50: {e1:?}");

    // election timeout must be >= 4 x heartbeat (4 * 100 = 400 > 200)
    let e2 = expect_err(
        node.put_settings(ClusterSettingsPatch {
            heartbeat_ms: Some(100),
            election_timeout_ms: Some(200),
            ..Default::default()
        })
        .await,
    );
    assert_eq!(
        e2.code(),
        "validation_failed",
        "election 200 with heartbeat 100: {e2:?}"
    );

    // election timeout above 60 s
    let e3 = expect_err(
        node.put_settings(ClusterSettingsPatch {
            election_timeout_ms: Some(60_001),
            ..Default::default()
        })
        .await,
    );
    assert_eq!(e3.code(), "validation_failed", "election 60001: {e3:?}");

    // Rejected writes leave the replicated settings untouched.
    assert_eq!(node.view().settings, ClusterSettings::default());
}

#[tokio::test(flavor = "multi_thread")]
async fn put_settings_valid_timing_is_applied() {
    let dir = tempfile::tempdir().unwrap();
    let node = single_leader(dir.path()).await;
    let view = node
        .put_settings(ClusterSettingsPatch {
            heartbeat_ms: Some(250),
            election_timeout_ms: Some(1000),
            expose_heartbeat: Some(true),
            ..Default::default()
        })
        .await
        .expect("250/1000 is valid (1000 >= 4*250)");
    assert_eq!(view.settings.heartbeat_ms, 250);
    assert_eq!(view.settings.election_timeout_ms, 1000);
    assert!(view.settings.expose_heartbeat);
    assert!(view.settings.auto_failover, "absent fields stay unchanged");
}

#[tokio::test(flavor = "multi_thread")]
async fn promote_with_wrong_confirm_is_confirmation_mismatch() {
    let dir = tempfile::tempdir().unwrap();
    let node = single_leader(dir.path()).await;
    let id = node.view().node_id;

    for confirm in [
        String::new(),
        format!("promote {id}"),
        format!("PROMOTE {id} "),
        "PROMOTE".to_string(),
    ] {
        let err = expect_err(
            node.promote(PromoteRequest {
                node_id: id.clone(),
                confirm: confirm.clone(),
            })
            .await,
        );
        assert!(
            matches!(err, ClusterError::ConfirmMismatch),
            "confirm {confirm:?} got {err:?}"
        );
        assert_eq!(err.code(), "confirmation_mismatch");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn heartbeat_is_healthy_for_single_leader() {
    let dir = tempfile::tempdir().unwrap();
    let node = single_leader(dir.path()).await;
    let view = node.view();
    let hb = node.heartbeat().await.expect("heartbeat");
    assert_eq!(hb.node_id, view.node_id);
    assert!(hb.healthy);
    assert!(hb.is_leader);
    assert_eq!(hb.state, NodeState::Up);
    assert_eq!(hb.weight, 100, "default weight is 100 for a healthy node");
}

#[tokio::test(flavor = "multi_thread")]
async fn events_limit_is_honoured_and_leader_change_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let node = single_leader(dir.path()).await;
    let id = node.view().node_id;
    node.patch_node(
        &id,
        NodePatch {
            weight: Some(40),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let one = node.events(1).await.expect("events");
    assert_eq!(one.len(), 1, "limit=1 returns exactly one event");

    let all = node.events(100).await.unwrap();
    assert!(
        all.iter().any(|e| e.kind == "leader.changed"),
        "kinds: {:?}",
        all.iter().map(|e| &e.kind).collect::<Vec<_>>()
    );
}

// ---------- two-node join over loopback ----------

struct Pair {
    _leader_dir: tempfile::TempDir,
    _joiner_dir: tempfile::TempDir,
    leader: ClusterNode,
    joiner: ClusterNode,
    leader_peer: SocketAddr,
}

async fn leader_with_peers() -> Pair {
    let leader_dir = tempfile::tempdir().unwrap();
    let joiner_dir = tempfile::tempdir().unwrap();
    let leader = single_leader(leader_dir.path()).await;
    let leader_peer = leader
        .serve_peers("127.0.0.1:0".parse().unwrap())
        .await
        .expect("peer listener");
    let joiner = ClusterNode::open(joiner_dir.path(), &cfg()).await.expect("open joiner");
    Pair {
        _leader_dir: leader_dir,
        _joiner_dir: joiner_dir,
        leader,
        joiner,
        leader_peer,
    }
}

fn join_req(token: String, leader_peer: SocketAddr) -> JoinClusterRequest {
    JoinClusterRequest {
        token,
        address: Some(leader_peer.to_string()),
        advertise_addr: "127.0.0.1:7947".into(),
        region: None,
        zone: None,
        priority: None,
    }
}

async fn voter_token(leader: &ClusterNode) -> String {
    leader
        .issue_token(JoinTokenRequest {
            role: NodeRole::Voter,
            ttl_secs: Some(900),
        })
        .await
        .expect("issue token")
        .token
}

#[tokio::test(flavor = "multi_thread")]
async fn peer_join_succeeds_and_joiner_follows_leader() {
    let p = leader_with_peers().await;
    let token = voter_token(&p.leader).await;

    let joined = p.joiner.join(join_req(token, p.leader_peer)).await.expect("join");
    let leader_view = p.leader.view();
    assert_eq!(
        joined.cluster_id, leader_view.cluster_id,
        "joiner adopts the leader's cluster id"
    );
    assert_eq!(joined.node_id, p.joiner.view().node_id);

    let joiner_id = joined.node_id.clone();
    let leader = &p.leader;
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let up = leader
            .nodes()
            .await
            .unwrap()
            .iter()
            .any(|n| n.id == joiner_id && n.state == NodeState::Up);
        if up {
            break;
        }
        assert!(Instant::now() < deadline, "joiner never reached Up on the leader");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let jv = p.joiner.view();
    assert_eq!(jv.leader_id, leader_view.leader_id, "joiner sees the same leader");
    assert!(!p.joiner.is_leader());
    assert_eq!(
        p.joiner.leader_addr().as_deref(),
        Some(p.leader_peer.to_string().as_str())
    );
    assert_eq!(jv.voters, 2);
    assert!(
        jv.warning.is_some(),
        "two voters without a witness raise the auto-failover warning"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn follower_nodes_include_all_members_reported_load() {
    let p = leader_with_peers().await;
    p.leader
        .set_host_metrics(std::sync::Arc::new(|| (Some(12.5), Some(25.0))));
    p.joiner
        .set_host_metrics(std::sync::Arc::new(|| (Some(37.5), Some(50.0))));
    let token = voter_token(&p.leader).await;
    p.joiner.join(join_req(token, p.leader_peer)).await.unwrap();
    p.joiner.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();

    let third_dir = tempfile::tempdir().unwrap();
    let third = ClusterNode::open(third_dir.path(), &cfg()).await.unwrap();
    third.set_host_metrics(std::sync::Arc::new(|| (Some(62.5), Some(75.0))));
    let token = voter_token(&p.leader).await;
    let mut req = join_req(token, p.leader_peer);
    req.advertise_addr = "127.0.0.1:7948".into();
    third.join(req).await.unwrap();
    third.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();

    let expected = [
        (p.leader.view().node_id, (Some(12.5), Some(25.0))),
        (p.joiner.view().node_id, (Some(37.5), Some(50.0))),
        (third.view().node_id, (Some(62.5), Some(75.0))),
    ];
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let mut complete = true;
        for member in [&p.leader, &p.joiner, &third] {
            let nodes = member.nodes().await.unwrap();
            complete &= expected
                .iter()
                .all(|(id, load)| nodes.iter().any(|n| &n.id == id && (n.cpu_pct, n.mem_pct) == *load));
        }
        if complete {
            break;
        }
        assert!(Instant::now() < deadline, "followers never received all members' load");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!p.joiner.is_leader());
    assert!(!third.is_leader());
}

#[tokio::test(flavor = "multi_thread")]
async fn join_token_cannot_be_reused() {
    let p = leader_with_peers().await;
    let token = p
        .leader
        .issue_token(JoinTokenRequest {
            role: NodeRole::Replica,
            ttl_secs: Some(900),
        })
        .await
        .unwrap()
        .token;

    p.joiner
        .join(join_req(token.clone(), p.leader_peer))
        .await
        .expect("first join");

    let other_dir = tempfile::tempdir().unwrap();
    let third = ClusterNode::open(other_dir.path(), &cfg()).await.unwrap();
    let err = expect_err(third.join(join_req(token, p.leader_peer)).await);
    assert!(
        matches!(err, ClusterError::TokenRejected),
        "reuse must be rejected, got {err:?}"
    );
    assert_eq!(err.code(), "join_token_rejected");
}

#[tokio::test(flavor = "multi_thread")]
async fn join_with_mismatched_ca_pin_is_rejected() {
    let p = leader_with_peers().await;
    let token = voter_token(&p.leader).await;
    let mut body = decode(&token).unwrap();
    body.ca_sha256 = "0".repeat(64);
    let tampered = encode(&body);

    let err = expect_err(p.joiner.join(join_req(tampered, p.leader_peer)).await);
    assert!(matches!(err, ClusterError::CaMismatch), "got {err:?}");
    assert_eq!(err.code(), "cluster_ca_mismatch");
    assert!(
        p.joiner.view().cluster_id.is_none(),
        "a rejected join must not adopt any cluster"
    );
    assert_eq!(p.joiner.view().mode, ClusterMode::Single);

    // The CA mismatch happens at TLS pinning, before the token is spent: the genuine token still works.
    let genuine = voter_token(&p.leader).await;
    p.joiner
        .join(join_req(genuine, p.leader_peer))
        .await
        .expect("genuine token still joins");
}

#[tokio::test(flavor = "multi_thread")]
async fn join_with_expired_token_is_rejected_before_network() {
    let dir = tempfile::tempdir().unwrap();
    let joiner = ClusterNode::open(dir.path(), &cfg()).await.unwrap();
    let body = JoinTokenBody {
        v: 1,
        cluster_id: "01HZCLUSTER0000000000000000".into(),
        // Unroutable on purpose: an expired token must fail before any dial.
        seeds: vec!["192.0.2.1:7946".into()],
        ca_sha256: "a".repeat(64),
        secret: new_secret(),
        role: NodeRole::Voter,
        expires_at: now_secs() - 10,
    };
    let err = expect_err(
        joiner
            .join(JoinClusterRequest {
                token: encode(&body),
                address: None,
                advertise_addr: "127.0.0.1:7947".into(),
                region: None,
                zone: None,
                priority: None,
            })
            .await,
    );
    assert!(matches!(err, ClusterError::TokenExpired), "got {err:?}");
    assert_eq!(err.code(), "join_token_expired");
}

#[tokio::test(flavor = "multi_thread")]
async fn follower_rejects_mutations_with_not_leader() {
    let p = leader_with_peers().await;
    let token = voter_token(&p.leader).await;
    let joined = p.joiner.join(join_req(token, p.leader_peer)).await.unwrap();
    let leader_id = p.leader.view().node_id;
    let joiner_id = joined.node_id;

    let err = expect_err(
        p.joiner
            .issue_token(JoinTokenRequest {
                role: NodeRole::Voter,
                ttl_secs: None,
            })
            .await,
    );
    match err {
        ClusterError::NotLeader { leader } => assert_eq!(leader.as_deref(), Some(leader_id.as_str())),
        other => panic!("expected NotLeader, got {other:?}"),
    }
    assert_eq!(
        err_code_for_test(
            &p.joiner
                .issue_token(JoinTokenRequest {
                    role: NodeRole::Voter,
                    ttl_secs: None
                })
                .await
        ),
        "not_leader"
    );

    let err = expect_err(
        p.joiner
            .patch_node(
                &joiner_id,
                NodePatch {
                    priority: Some(10),
                    ..Default::default()
                },
            )
            .await,
    );
    assert_eq!(err.code(), "not_leader");
}

fn err_code_for_test<T>(r: &Result<T, ClusterError>) -> &'static str {
    match r {
        Ok(_) => "ok",
        Err(e) => e.code(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn peer_endpoint_rejects_client_without_certificate() {
    let p = leader_with_peers().await;
    let ca_pem = p.leader.ca_cert_pem().await.expect("ca pem");
    // Server-auth only: trusts the cluster CA but presents no client certificate.
    let client = reqwest::Client::builder()
        .add_root_certificate(reqwest::Certificate::from_pem(ca_pem.as_bytes()).unwrap())
        .build()
        .unwrap();
    let url = format!("https://localhost:{}/peer/v1/heartbeat", p.leader_peer.port());
    match client.post(&url).json(&serde_json::json!({})).send().await {
        Err(_) => {}
        Ok(resp) => assert!(
            resp.status() == reqwest::StatusCode::UNAUTHORIZED || resp.status() == reqwest::StatusCode::FORBIDDEN,
            "peer heartbeat without client cert must not succeed, got {}",
            resp.status()
        ),
    }
}
