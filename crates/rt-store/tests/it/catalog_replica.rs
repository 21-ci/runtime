//! Catalog replication (cluster): a follower's `meta.db` takes the leader's whole catalog from a
//! snapshot, keeps its node-local rows and learns which artifacts the catalog references.

use crate::common;

use common::*;
use rt_store::{MetaStore, PageReq, ServiceFilter, SqliteMetaStore, TenantScope};

async fn service_slugs(m: &SqliteMetaStore) -> Vec<String> {
    let page = m
        .list_services(
            TenantScope::Operator,
            ServiceFilter::default(),
            PageReq {
                limit: 200,
                cursor: None,
            },
        )
        .await
        .expect("list services");
    let mut s: Vec<String> = page.items.into_iter().map(|s| s.slug).collect();
    s.sort();
    s
}

#[tokio::test]
async fn follower_catalog_matches_leader_after_restore() {
    let dir = tempfile::tempdir().expect("tempdir");
    let leader = SqliteMetaStore::open(&dir.path().join("leader.db")).expect("leader");
    let follower = SqliteMetaStore::open(&dir.path().join("follower.db")).expect("follower");

    // The follower had its own stale catalog and a node-local secret.
    let stale = mk_tenant(&follower, "stale").await;
    mk_service(&follower, &stale, "gone").await;
    follower
        .node_secret_put("local", b"mine".to_vec(), now_ms())
        .await
        .expect("secret");

    let t = mk_tenant(&leader, "acme").await;
    let a = mk_service(&leader, &t, "app").await;
    mk_service(&leader, &t, "worker").await;
    mk_versions(&leader, a.id, 1, 2).await;

    let before = leader.catalog_changes().await.expect("changes");
    let (changes, snap) = leader.catalog_snapshot().await.expect("snapshot");
    assert_eq!(changes, before, "a snapshot is no change");
    let digests = follower.catalog_restore(snap).await.expect("restore");

    assert_eq!(
        service_slugs(&follower).await,
        vec!["app".to_string(), "worker".to_string()]
    );
    assert_eq!(service_slugs(&follower).await, service_slugs(&leader).await);
    let tenants = follower
        .list_tenants(PageReq {
            limit: 200,
            cursor: None,
        })
        .await
        .expect("tenants");
    assert!(tenants.items.iter().any(|x| x.id == t.id));
    assert!(tenants.items.iter().all(|x| x.id != stale.id));
    assert_eq!(follower.list_versions(a.id).await.expect("versions").len(), 2);
    assert!(digests.contains(&digest_n(1).to_string()));
    assert!(digests.contains(&digest_n(2).to_string()));
    assert_eq!(
        follower.node_secret_get("local").await.expect("secret"),
        Some(b"mine".to_vec()),
        "node-local rows stay"
    );

    // A later leader write moves the change counter, and the next restore picks it up.
    mk_service(&leader, &t, "third").await;
    assert!(leader.catalog_changes().await.expect("changes") > changes);
    let (_, snap) = leader.catalog_snapshot().await.expect("snapshot");
    follower.catalog_restore(snap).await.expect("restore");
    assert_eq!(service_slugs(&follower).await, service_slugs(&leader).await);
}

#[tokio::test]
async fn restore_refuses_garbage_and_keeps_catalog() {
    let follower = meta();
    let t = mk_tenant(&follower, "keep").await;
    mk_service(&follower, &t, "kept").await;
    assert!(follower.catalog_restore(b"not a database".to_vec()).await.is_err());
    assert_eq!(service_slugs(&follower).await, vec!["kept".to_string()]);
}
