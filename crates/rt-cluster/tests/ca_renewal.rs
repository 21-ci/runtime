use std::time::Duration;

use rt_cluster::{
    identity::{ClusterCa, NodeKeys},
    peer::PeerClient,
    ClusterNode,
};
use rt_config::ClusterConfig;
use rt_types::cluster::{CreateClusterRequest, JoinClusterRequest, JoinTokenRequest, NodeRole};

#[test]
fn short_lived_certificates_can_be_renewed() {
    let ca = ClusterCa::create("test-renewal").unwrap();
    let (_, csr) = NodeKeys::generate("member").unwrap();
    let first = ca
        .sign_node_csr_with_validity(&csr, "member", Duration::from_secs(60))
        .unwrap();
    let second = ca
        .sign_node_csr_with_validity(&csr, "member", Duration::from_secs(120))
        .unwrap();
    assert!(
        rt_cluster::identity::certificate_not_after(&second).unwrap()
            > rt_cluster::identity::certificate_not_after(&first).unwrap()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn voter_has_no_ca_key_and_renewal_is_bound_to_authenticated_member() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let cfg = ClusterConfig {
        peer_listen: "127.0.0.1:0".into(),
        advertise_addr: "127.0.0.1:7946".into(),
        allow_loopback: true,
        ..Default::default()
    };
    let leader = ClusterNode::open(a.path(), &cfg).await.unwrap();
    let addr = leader.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    leader
        .create(CreateClusterRequest {
            name: "renewal".into(),
            advertise_addr: addr.to_string(),
            region: None,
            zone: None,
            priority: None,
        })
        .await
        .unwrap();
    let voter = ClusterNode::open(b.path(), &cfg).await.unwrap();
    let token = leader
        .issue_token(JoinTokenRequest {
            role: NodeRole::Voter,
            ttl_secs: None,
        })
        .await
        .unwrap();
    voter
        .join(JoinClusterRequest {
            token: token.token,
            address: Some(addr.to_string()),
            advertise_addr: "127.0.0.1:7947".into(),
            region: None,
            zone: None,
            priority: None,
        })
        .await
        .unwrap();
    assert!(!b.path().join("cluster/ca.key").exists());
    let pin =
        rt_cluster::peer::cert_pem_sha256(&std::fs::read_to_string(a.path().join("cluster/ca.crt")).unwrap()).unwrap();
    let client = PeerClient::mutual(
        &pin,
        &std::fs::read_to_string(a.path().join("cluster/node.crt")).unwrap(),
        &std::fs::read_to_string(a.path().join("cluster/node.key")).unwrap(),
    )
    .unwrap();
    let (_, csr) = NodeKeys::generate("non-member").unwrap();
    let result: Result<serde_json::Value, _> = client
        .post_json(
            &addr.to_string(),
            "/peer/v1/renew",
            &serde_json::json!({"node_id":"non-member", "csr_pem":csr}),
        )
        .await;
    assert!(result.is_err(), "a member must not renew another identity");
    let state: serde_json::Value =
        serde_json::from_slice(&std::fs::read(a.path().join("cluster/state.json")).unwrap()).unwrap();
    let ca = ClusterCa::from_pem(
        state["cluster_id"].as_str().unwrap(),
        &std::fs::read_to_string(a.path().join("cluster/ca.crt")).unwrap(),
        &std::fs::read_to_string(a.path().join("cluster/ca.key")).unwrap(),
    )
    .unwrap();
    let outsider_id = ulid::Ulid::new().to_string();
    let (outsider_key, outsider_csr) = NodeKeys::generate(&outsider_id).unwrap();
    let outsider_cert = ca.sign_node_csr(&outsider_csr, &outsider_id).unwrap();
    let outsider = PeerClient::mutual(&pin, &outsider_cert, &outsider_key).unwrap();
    let refused: Result<serde_json::Value, _> = outsider
        .post_json(
            &addr.to_string(),
            "/peer/v1/renew",
            &serde_json::json!({"node_id":outsider_id, "csr_pem":outsider_csr}),
        )
        .await;
    assert!(refused.is_err(), "a CA-signed non-member must not renew");
    // A third voter can obtain a certificate through the follower without
    // distributing the CA key to either joining voter.
    let c = tempfile::tempdir().unwrap();
    let third = ClusterNode::open(c.path(), &cfg).await.unwrap();
    let follower_addr = voter.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let token = leader
        .issue_token(JoinTokenRequest {
            role: NodeRole::Voter,
            ttl_secs: None,
        })
        .await
        .unwrap();
    third
        .join(JoinClusterRequest {
            token: token.token,
            address: Some(follower_addr.to_string()),
            advertise_addr: "127.0.0.1:7948".into(),
            region: None,
            zone: None,
            priority: None,
        })
        .await
        .unwrap();
    assert!(!c.path().join("cluster/ca.key").exists());
    tokio::time::timeout(Duration::from_secs(20), async {
        while voter.nodes().await.unwrap().len() != 3 || third.nodes().await.unwrap().len() != 3 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    leader
        .transfer(rt_types::cluster::TransferRequest {
            node_id: voter.view().node_id,
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        while !voter.is_fenced_leader() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    // The elected leader has no CA key: it must ask the original creator over mTLS.
    let d = tempfile::tempdir().unwrap();
    let fourth = ClusterNode::open(d.path(), &cfg).await.unwrap();
    let token = voter
        .issue_token(JoinTokenRequest {
            role: NodeRole::Replica,
            ttl_secs: None,
        })
        .await
        .unwrap();
    fourth
        .join(JoinClusterRequest {
            token: token.token,
            address: Some(follower_addr.to_string()),
            advertise_addr: "127.0.0.1:7949".into(),
            region: None,
            zone: None,
            priority: None,
        })
        .await
        .unwrap();
    assert!(!d.path().join("cluster/ca.key").exists());
    fourth.shutdown().await;
    third.shutdown().await;
    voter.shutdown().await;
    leader.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn short_lived_identity_is_hot_reloaded_and_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = ClusterConfig {
        peer_listen: "127.0.0.1:0".into(),
        advertise_addr: "127.0.0.1:7946".into(),
        allow_loopback: true,
        ..Default::default()
    };
    let node = ClusterNode::open(dir.path(), &cfg).await.unwrap();
    let addr = node.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    node.create(CreateClusterRequest {
        name: "short".into(),
        advertise_addr: addr.to_string(),
        region: None,
        zone: None,
        priority: None,
    })
    .await
    .unwrap();
    let id = node.view().node_id;
    node.shutdown().await;
    drop(node);
    let cluster = dir.path().join("cluster");
    let ca_pem = std::fs::read_to_string(cluster.join("ca.crt")).unwrap();
    let state: serde_json::Value = serde_json::from_slice(&std::fs::read(cluster.join("state.json")).unwrap()).unwrap();
    let ca = ClusterCa::from_pem(
        state["cluster_id"].as_str().unwrap(),
        &ca_pem,
        &std::fs::read_to_string(cluster.join("ca.key")).unwrap(),
    )
    .unwrap();
    let (key, csr) = NodeKeys::generate(&id).unwrap();
    let short = ca
        .sign_node_csr_with_validity(&csr, &id, Duration::from_secs(60))
        .unwrap();
    std::fs::write(cluster.join("node.key"), key).unwrap();
    std::fs::write(cluster.join("node.crt"), &short).unwrap();
    let expiry = rt_cluster::identity::certificate_not_after(&short).unwrap();
    let node = ClusterNode::open(dir.path(), &cfg).await.unwrap();
    let addr = node.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let cert = std::fs::read_to_string(cluster.join("node.crt")).unwrap();
            if rt_cluster::identity::certificate_not_after(&cert).unwrap() > expiry {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    let cert = std::fs::read_to_string(cluster.join("node.crt")).unwrap();
    let key = std::fs::read_to_string(cluster.join("node.key")).unwrap();
    let client = PeerClient::mutual(&rt_cluster::peer::cert_pem_sha256(&ca_pem).unwrap(), &cert, &key).unwrap();
    let (_, csr) = NodeKeys::generate(&id).unwrap();
    let response: serde_json::Value = client
        .post_json(
            &addr.to_string(),
            "/peer/v1/renew",
            &serde_json::json!({"node_id":id,"csr_pem":csr}),
        )
        .await
        .unwrap();
    assert!(response["node_cert_pem"]
        .as_str()
        .unwrap()
        .contains("BEGIN CERTIFICATE"));
    node.shutdown().await;
    drop(node);
    let reopened = ClusterNode::open(dir.path(), &cfg).await.unwrap();
    reopened.shutdown().await;
}
