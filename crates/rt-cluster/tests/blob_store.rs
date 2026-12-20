//! Shared S3 blob backend settings across a live two-node cluster: the cluster secret key travels in the mTLS
//! join answer, credentials are sealed on the leader, never echoed, opened by every member, and clearable.

use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::time::{Duration, Instant};

use rt_cluster::{ClusterError, ClusterNode};
use rt_config::ClusterConfig;
use rt_store::blob_s3::S3Config;
use rt_types::cluster::{
    BlobStoreRequest, ClusterSettingsUpdate, CreateClusterRequest, JoinClusterRequest, JoinTokenRequest, NodeRole,
};
use tokio::sync::watch;

const SECRET: &str = "SECRET-MARKER-9c1";
const ACCESS: &str = "AKID-MARKER-7f3";

fn cfg() -> ClusterConfig {
    ClusterConfig {
        peer_listen: "127.0.0.1:0".into(),
        advertise_addr: "127.0.0.1:7946".into(),
        allow_loopback: true,
        ..ClusterConfig::default()
    }
}

struct Pair {
    d1: tempfile::TempDir,
    d2: tempfile::TempDir,
    leader: ClusterNode,
    joiner: ClusterNode,
}

async fn pair(role: NodeRole) -> Pair {
    let d1 = tempfile::tempdir().unwrap();
    let d2 = tempfile::tempdir().unwrap();
    let leader = ClusterNode::open(d1.path(), &cfg()).await.unwrap();
    let lp: SocketAddr = leader.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
    leader
        .create(CreateClusterRequest {
            name: "alpha".into(),
            advertise_addr: lp.to_string(),
            region: None,
            zone: None,
            priority: None,
        })
        .await
        .unwrap();
    let joiner = ClusterNode::open(d2.path(), &cfg()).await.unwrap();
    let jp = joiner.serve_peers("127.0.0.1:0".parse().unwrap()).await.unwrap();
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
            address: Some(lp.to_string()),
            advertise_addr: jp.to_string(),
            region: None,
            zone: None,
            priority: None,
        })
        .await
        .unwrap();
    Pair { d1, d2, leader, joiner }
}

fn update(req: Option<BlobStoreRequest>, clear: bool) -> ClusterSettingsUpdate {
    ClusterSettingsUpdate {
        blob_store: req,
        clear_blob_store: clear,
        ..ClusterSettingsUpdate::default()
    }
}

fn request() -> BlobStoreRequest {
    serde_json::from_value(serde_json::json!({
        "endpoint": "http://127.0.0.1:9000", "bucket": "bkt", "region": "eu-west-1", "prefix": "p",
        "access_key_id": ACCESS, "secret_access_key": SECRET,
    }))
    .unwrap()
}

async fn until(rx: &mut watch::Receiver<Option<S3Config>>, what: &str, want_set: bool) -> Option<S3Config> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let cur = rx.borrow().clone();
        if cur.is_some() == want_set {
            return cur;
        }
        assert!(Instant::now() < deadline, "timed out: {what}");
        let _ = tokio::time::timeout(Duration::from_millis(100), rx.changed()).await;
    }
}

#[tokio::test]
async fn join_delivers_the_cluster_key_and_the_joiner_opens_sealed_settings() {
    let p = pair(NodeRole::Replica).await;
    let lk = p.d1.path().join("cluster/cluster.key");
    let jk = p.d2.path().join("cluster/cluster.key");
    assert_eq!(
        std::fs::read_to_string(&lk).unwrap(),
        std::fs::read_to_string(&jk).unwrap()
    );
    for f in [&lk, &jk] {
        assert_eq!(std::fs::metadata(f).unwrap().permissions().mode() & 0o777, 0o600);
    }
    assert!(
        !p.d2.path().join("cluster/ca.key").exists(),
        "a replica never gets the CA key"
    );

    let mut lw = p.leader.blob_store_watch();
    let mut jw = p.joiner.blob_store_watch();
    assert!(lw.borrow().is_none() && jw.borrow().is_none());
    p.leader
        .put_settings_update(update(Some(request()), false))
        .await
        .unwrap();

    for (w, who) in [(&mut lw, "leader"), (&mut jw, "joiner")] {
        let c = until(w, who, true).await.unwrap();
        assert_eq!(c.endpoint, "http://127.0.0.1:9000");
        assert_eq!(c.bucket, "bkt");
        assert_eq!(c.region, "eu-west-1");
        assert_eq!(c.prefix, "p");
        assert_eq!(c.access_key_id, ACCESS);
        assert_eq!(c.secret_access_key, SECRET);
    }
}

#[tokio::test]
async fn views_and_responses_never_carry_the_credentials() {
    let p = pair(NodeRole::Voter).await;
    let resp = p
        .leader
        .put_settings_update(update(Some(request()), false))
        .await
        .unwrap();
    let mut jw = p.joiner.blob_store_watch();
    until(&mut jw, "joiner applied", true).await;
    for v in [resp, p.leader.view(), p.joiner.view()] {
        let dump = serde_json::to_string(&v).unwrap();
        assert!(
            !dump.contains(SECRET) && !dump.contains(ACCESS),
            "credentials echoed: {dump}"
        );
        let b = v.settings.blob_store.expect("blob store is shown");
        assert_eq!(b.sealed_credentials, rt_types::cluster::REDACTED);
        assert_eq!(b.bucket, "bkt");
    }
}

#[tokio::test]
async fn clear_blob_store_unsets_it_on_every_member() {
    let p = pair(NodeRole::Voter).await;
    let mut lw = p.leader.blob_store_watch();
    let mut jw = p.joiner.blob_store_watch();
    p.leader
        .put_settings_update(update(Some(request()), false))
        .await
        .unwrap();
    until(&mut jw, "set", true).await;
    until(&mut lw, "set", true).await;

    let v = p.leader.put_settings_update(update(None, true)).await.unwrap();
    assert!(v.settings.blob_store.is_none());
    until(&mut jw, "cleared on joiner", false).await;
    until(&mut lw, "cleared on leader", false).await;
    assert!(p.joiner.view().settings.blob_store.is_none());
}

#[tokio::test]
async fn set_and_clear_together_or_incomplete_credentials_are_rejected() {
    let p = pair(NodeRole::Voter).await;
    let both = p.leader.put_settings_update(update(Some(request()), true)).await;
    assert!(matches!(both, Err(ClusterError::Invalid(_))));
    let mut bad = request();
    bad = serde_json::from_value(serde_json::json!({
        "endpoint": "http://127.0.0.1:9000", "bucket": "", "region": "", "access_key_id": "a", "secret_access_key": "b",
    }))
    .unwrap_or(bad);
    assert!(matches!(
        p.leader.put_settings_update(update(Some(bad), false)).await,
        Err(ClusterError::Invalid(_))
    ));
    assert!(p.leader.view().settings.blob_store.is_none());
}
