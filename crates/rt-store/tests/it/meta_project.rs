//! `meta_0009_project_config.sql`: asset refcounts, upload sessions, TLS, DNS, apply markers.

use crate::common;

use bytes::Bytes;
use common::*;
use rt_store::{
    AssetEntry, AssetStore, AssetUploadRow, DnsRecordRow, MetaStore, PageReq, ServiceCompat, TenantScope, TlsCertRow,
};
use rt_types::{Digest, VersionNo};

fn entry(path: &str, body: &[u8]) -> AssetEntry {
    AssetEntry {
        path: path.into(),
        sha256: Digest::of(body).hex(),
        size: body.len() as u64,
        content_type: "text/html".into(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn manifest_rows_drive_refcounts_and_gc_through_cascades() {
    let dir = tempfile::tempdir().expect("dir");
    let m = meta();
    let t = mk_tenant(&m, "a").await;
    let svc = mk_service(&m, &t, "site").await;
    mk_versions(&m, svc.id, 1, 2).await;
    let store = AssetStore::open(dir.path(), m.clone()).expect("store");
    let (a, b) = (&b"<a>"[..], &b"<b>"[..]);
    for body in [a, b] {
        let h = Digest::of(body).hex();
        store
            .put(t.id, &h, None, Bytes::copy_from_slice(body))
            .await
            .expect("put");
    }

    // A manifest naming an unknown blob is refused whole.
    let e = m
        .asset_manifest_set(
            svc.id,
            VersionNo(1),
            t.id,
            vec![entry("/x", b"zzz")],
            serde_json::json!({}),
            serde_json::json!([]),
        )
        .await
        .expect_err("missing blob");
    assert_eq!(e.code(), "assets_incomplete");

    let cfg = serde_json::json!({"not_found_handling": "404"});
    m.asset_manifest_set(
        svc.id,
        VersionNo(1),
        t.id,
        vec![entry("/a.html", a), entry("/b.html", b)],
        cfg.clone(),
        serde_json::json!([]),
    )
    .await
    .expect("v1");
    m.asset_manifest_copy(svc.id, VersionNo(1), VersionNo(2))
        .await
        .expect("copy");
    let refs = |body: &[u8]| {
        let m = m.clone();
        let h = Digest::of(body).hex();
        async move { m.asset_blob_get(t.id, &h).await.expect("get").expect("row").refs }
    };
    assert_eq!((refs(a).await, refs(b).await), (2, 2));
    assert_eq!(
        m.asset_manifest_totals(svc.id, VersionNo(2)).await.expect("totals"),
        (2, 6)
    );
    assert_eq!(
        m.asset_config_get(svc.id, VersionNo(2))
            .await
            .expect("cfg")
            .expect("some")
            .0,
        cfg
    );

    let page = m
        .asset_manifest_page(svc.id, VersionNo(1), PageReq { limit: 1, cursor: None })
        .await
        .expect("page");
    assert_eq!(page.items[0].path, "/a.html");
    let page2 = m
        .asset_manifest_page(
            svc.id,
            VersionNo(1),
            PageReq {
                limit: 1,
                cursor: page.next_cursor,
            },
        )
        .await
        .expect("page2");
    assert_eq!(page2.items[0].path, "/b.html");
    assert!(page2.next_cursor.is_none());

    // Replacing v2's manifest releases `a`; nothing else names it once v1 goes too.
    m.asset_manifest_set(
        svc.id,
        VersionNo(2),
        t.id,
        vec![entry("/b.html", b)],
        cfg,
        serde_json::json!([]),
    )
    .await
    .expect("replace");
    assert_eq!((refs(a).await, refs(b).await), (1, 2));

    // Deleting the service cascades its manifests and releases everything.
    m.delete_service(TenantScope::Tenant(t.id), svc.id, false)
        .await
        .expect("delete");
    assert_eq!((refs(a).await, refs(b).await), (0, 0));
    let r = store.gc(std::time::Duration::ZERO).await.expect("gc");
    assert_eq!(r.blobs, 2);
    assert!(!store.exists(t.id, &Digest::of(a).hex()).await.expect("exists"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_referenced_blob_survives_gc() {
    let dir = tempfile::tempdir().expect("dir");
    let m = meta();
    let t = mk_tenant(&m, "a").await;
    let svc = mk_service(&m, &t, "site").await;
    mk_versions(&m, svc.id, 1, 1).await;
    let store = AssetStore::open(dir.path(), m.clone()).expect("store");
    let h = Digest::of(b"keep").hex();
    store
        .put(t.id, &h, None, Bytes::from_static(b"keep"))
        .await
        .expect("put");
    m.asset_manifest_set(
        svc.id,
        VersionNo(1),
        t.id,
        vec![entry("/k", b"keep")],
        serde_json::json!({}),
        serde_json::json!([]),
    )
    .await
    .expect("manifest");
    assert_eq!(store.gc(std::time::Duration::ZERO).await.expect("gc").blobs, 0);
    assert!(store.exists(t.id, &h).await.expect("exists"));
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_sessions_are_single_use_and_expire() {
    let m = meta();
    let t = mk_tenant(&m, "a").await;
    let svc = mk_service(&m, &t, "site").await;
    let up = |id: &str, expires_at| AssetUploadRow {
        id: id.into(),
        service_id: svc.id,
        tenant_id: t.id,
        manifest: serde_json::json!({"/a": {"sha256": "x", "size": 1}}),
        config: serde_json::json!({}),
        rules: serde_json::json!([]),
        expires_at,
    };
    m.asset_upload_create(up("aup_1", 100)).await.expect("create");
    m.asset_upload_create(up("aup_2", 10)).await.expect("create");
    assert_eq!(m.asset_uploads_purge_expired(50).await.expect("purge"), 1);
    assert!(m.asset_upload_get("aup_2").await.expect("get").is_none());
    assert_eq!(
        m.asset_upload_take("aup_1")
            .await
            .expect("take")
            .expect("row")
            .service_id,
        svc.id
    );
    assert!(m.asset_upload_take("aup_1").await.expect("again").is_none());
    let missing = m
        .asset_blobs_missing(t.id, vec!["ab".repeat(32)])
        .await
        .expect("missing");
    assert_eq!(missing.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn compat_and_apply_markers_round_trip() {
    let m = meta();
    let t = mk_tenant(&m, "a").await;
    let svc = mk_service(&m, &t, "site").await;
    assert_eq!(m.service_compat(svc.id).await.expect("get"), ServiceCompat::default());
    let c = ServiceCompat {
        date: Some("2026-01-01".into()),
        flags: vec!["nodejs_compat".into()],
    };
    m.set_service_compat(svc.id, c.clone()).await.expect("set");
    assert_eq!(m.service_compat(svc.id).await.expect("get"), c);

    m.managed_consumer_set(svc.id, "t", "g", "apply").await.expect("set");
    assert_eq!(
        m.managed_consumers(svc.id, "apply").await.expect("list"),
        vec![("t".into(), "g".into())]
    );
    assert!(m.managed_consumer_clear(svc.id, "t", "g").await.expect("clear"));
    assert!(m.managed_consumers(svc.id, "apply").await.expect("list").is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn tls_certs_upsert_and_expire() {
    let m = meta();
    let t = mk_tenant(&m, "a").await;
    let row = |status: &str, not_after| TlsCertRow {
        host: "a.example.com".into(),
        tenant_id: t.id,
        chain_pem: Some("pem".into()),
        key_sealed: Some(vec![1, 2]),
        not_before: Some(1),
        not_after,
        status: status.into(),
        last_error: None,
        updated_at: 1,
    };
    m.tls_cert_put(row("issued", Some(100))).await.expect("put");
    m.tls_cert_put(row("issued", Some(200))).await.expect("upsert");
    assert_eq!(
        m.tls_cert_get("a.example.com")
            .await
            .expect("get")
            .expect("row")
            .not_after,
        Some(200)
    );
    assert!(m.tls_certs_expiring(150).await.expect("exp").is_empty());
    assert_eq!(m.tls_certs_expiring(200).await.expect("exp").len(), 1);
    m.tls_cert_set_status("a.example.com", "failed", Some("boom".into()), 5)
        .await
        .expect("status");
    let got = m.tls_cert_get("a.example.com").await.expect("get").expect("row");
    assert_eq!(
        (got.status.as_str(), got.last_error.as_deref(), got.key_sealed.is_some()),
        ("failed", Some("boom"), true)
    );
    assert_eq!(m.tls_cert_count(t.id).await.expect("n"), 1);
    m.node_secret_put("acme_account", vec![9], 1).await.expect("secret");
    assert_eq!(m.node_secret_get("acme_account").await.expect("get"), Some(vec![9]));
}

#[tokio::test(flavor = "multi_thread")]
async fn dns_zones_records_and_serials() {
    let m = meta();
    let (a, b) = (mk_tenant(&m, "a").await, mk_tenant(&m, "b").await);
    let z = m.dns_zone_create("example.com", a.id, 1).await.expect("zone");
    assert_eq!((z.status.as_str(), z.serial), ("pending_delegation", 1));
    let e = m.dns_zone_create("example.com", b.id, 2).await.expect_err("taken");
    assert_eq!(e.code(), "zone_taken");
    let rec = |id: &str, by: Option<&str>| DnsRecordRow {
        id: id.into(),
        zone: "example.com".into(),
        name: "www.example.com".into(),
        rtype: "A".into(),
        ttl: 300,
        value: serde_json::json!({"ip": "1.2.3.4"}),
        managed_by: by.map(Into::into),
    };
    m.dns_record_insert(rec("rec_1", None)).await.expect("insert");
    m.dns_record_insert(rec("rec_2", Some("apply"))).await.expect("insert");
    assert_eq!(m.dns_zone_get("example.com").await.expect("z").expect("z").serial, 3);
    assert_eq!(m.dns_record_count(a.id).await.expect("n"), 2);
    m.dns_records_replace("example.com", Some("apply".into()), vec![rec("rec_3", Some("apply"))])
        .await
        .expect("replace");
    let ids: Vec<_> = m
        .dns_records_list("example.com")
        .await
        .expect("list")
        .into_iter()
        .map(|r| r.id)
        .collect();
    assert_eq!(ids, vec!["rec_1", "rec_3"]);
    m.dns_zone_set_status("example.com", "active", 9).await.expect("status");
    let z = m.dns_zone_get("example.com").await.expect("z").expect("z");
    assert_eq!((z.status.as_str(), z.verified_at, z.serial), ("active", Some(9), 5));
    assert!(m.dns_record_delete("example.com", "rec_1").await.expect("del"));
    assert!(m.dns_zone_delete("example.com").await.expect("del"));
    assert!(m.dns_records_list("example.com").await.expect("list").is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_public_block_is_stored_read_back_and_cleared() {
    let m = meta();
    let t = mk_tenant(&m, "a").await;
    let svc = mk_service(&m, &t, "site").await;
    let get = |m: std::sync::Arc<rt_store::SqliteMetaStore>| async move {
        m.get_service(TenantScope::Tenant(t.id), svc.id)
            .await
            .expect("get")
            .expect("service")
            .public_block
    };
    assert!(get(m.clone()).await.is_none());
    let block = rt_types::PublicBlock {
        reason: "CVE-1".into(),
        level: rt_types::BlockLevel::High,
        since: 42,
    };
    m.set_service_public_block(svc.id, Some(block.clone()))
        .await
        .expect("set");
    assert_eq!(get(m.clone()).await, Some(block));
    m.set_service_public_block(svc.id, None).await.expect("clear");
    assert!(get(m.clone()).await.is_none());
}
