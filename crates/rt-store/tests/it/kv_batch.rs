//! Batched KV writes (`set_many`, `delete_many`), adaptive group commit and configured durability.

use crate::common;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use common::*;
use rt_store::data::{MAX_KV_BATCH_BYTES, MAX_KV_BATCH_ENTRIES, MAX_KV_KEY_BYTES, MAX_KV_VALUE_BYTES};
use rt_store::{
    DataConfig, Durability, KvSetOptions, KvValue, LocalServiceData, ServiceDataStore, SqlValue, StoreError, ValueTag,
};

fn val(s: &str) -> KvValue {
    KvValue {
        tag: ValueTag::Json,
        data: Bytes::from(s.to_string()),
    }
}

fn entry(k: &str, v: &str) -> (Bytes, KvValue) {
    (Bytes::from(k.to_string()), val(v))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn set_many_writes_every_entry_in_one_commit_and_later_duplicates_win() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = data(dir.path());
    let kv = store.kv(svc(1));
    kv.set(b"warm", val("0"), KvSetOptions::default()).await.expect("warm");
    let before = store.write_commits();
    kv.set_many(
        vec![entry("a", "1"), entry("b", "2"), entry("a", "3"), entry("c", "4")],
        KvSetOptions::default(),
    )
    .await
    .expect("set_many");
    assert_eq!(store.write_commits() - before, 1, "one commit for the whole batch");
    assert_eq!(kv.get(b"a").await.expect("get"), Some(val("3")));
    assert_eq!(kv.get(b"b").await.expect("get"), Some(val("2")));
    assert_eq!(kv.get(b"c").await.expect("get"), Some(val("4")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn set_many_applies_the_ttl_to_every_entry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = data(dir.path());
    let kv = store.kv(svc(1));
    kv.set_many(
        vec![entry("t1", "1"), entry("t2", "2")],
        KvSetOptions {
            ttl: Some(Duration::from_secs(60)),
        },
    )
    .await
    .expect("set_many");
    for k in [&b"t1"[..], b"t2"] {
        let left = kv.ttl(k).await.expect("ttl").expect("has expiry");
        assert!(left > Duration::from_secs(50) && left <= Duration::from_secs(60));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_invalid_entry_rejects_the_whole_batch_before_anything_is_written() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = data(dir.path());
    let kv = store.kv(svc(1));
    let big_key = "k".repeat(MAX_KV_KEY_BYTES + 1);
    let big_val = KvValue {
        tag: ValueTag::Bytes,
        data: Bytes::from(vec![0u8; MAX_KV_VALUE_BYTES + 1]),
    };
    for bad in [
        vec![entry("ok", "1"), (Bytes::from(big_key), val("1"))],
        vec![entry("ok", "1"), (Bytes::new(), val("1"))],
        vec![entry("ok", "1"), (Bytes::from_static(b"big"), big_val)],
    ] {
        let err = kv.set_many(bad, KvSetOptions::default()).await.expect_err("rejected");
        assert!(matches!(err, StoreError::Invalid(_)), "{err:?}");
    }
    assert_eq!(kv.get(b"ok").await.expect("get"), None, "nothing was written");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batches_are_bounded_by_entries_and_by_bytes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = data(dir.path());
    let kv = store.kv(svc(1));
    let many: Vec<_> = (0..=MAX_KV_BATCH_ENTRIES)
        .map(|i| entry(&format!("k{i}"), "1"))
        .collect();
    assert!(matches!(
        kv.set_many(many, KvSetOptions::default()).await,
        Err(StoreError::Invalid(_))
    ));
    let keys: Vec<Bytes> = (0..=MAX_KV_BATCH_ENTRIES)
        .map(|i| Bytes::from(format!("k{i}")))
        .collect();
    assert!(matches!(kv.delete_many(keys).await, Err(StoreError::Invalid(_))));

    let chunk = KvValue {
        tag: ValueTag::Bytes,
        data: Bytes::from(vec![7u8; MAX_KV_VALUE_BYTES]),
    };
    let n = MAX_KV_BATCH_BYTES / MAX_KV_VALUE_BYTES + 1;
    let heavy: Vec<_> = (0..n).map(|i| (Bytes::from(format!("h{i}")), chunk.clone())).collect();
    assert!(matches!(
        kv.set_many(heavy, KvSetOptions::default()).await,
        Err(StoreError::Invalid(_))
    ));
    assert_eq!(kv.get(b"h0").await.expect("get"), None);

    // Exactly the cap is accepted.
    let ok: Vec<_> = (0..MAX_KV_BATCH_ENTRIES)
        .map(|i| entry(&format!("k{i}"), "1"))
        .collect();
    kv.set_many(ok, KvSetOptions::default()).await.expect("at the cap");
    assert_eq!(kv.get(b"k127").await.expect("get"), Some(val("1")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_that_fails_midway_rolls_back_all_of_it_and_spares_its_neighbours() {
    let dir = tempfile::tempdir().expect("tempdir");
    // A 256 KiB database: the batch's last, large value cannot fit.
    let store = LocalServiceData::open(DataConfig {
        max_db_bytes: 256 * 1024,
        ..data_cfg(dir.path())
    })
    .expect("open");
    let kv = store.kv(svc(1));
    let big = KvValue {
        tag: ValueTag::Bytes,
        data: Bytes::from(vec![1u8; 900 * 1024]),
    };
    let r = kv
        .set_many(
            vec![
                entry("first", "1"),
                entry("second", "2"),
                (Bytes::from_static(b"big"), big),
            ],
            KvSetOptions::default(),
        )
        .await;
    assert!(
        matches!(r, Err(StoreError::StorageQuota) | Err(StoreError::Internal(_))),
        "{r:?}"
    );
    assert_eq!(kv.get(b"first").await.expect("get"), None, "rolled back");
    assert_eq!(kv.get(b"second").await.expect("get"), None, "rolled back");
    kv.set(b"after", val("1"), KvSetOptions::default())
        .await
        .expect("store still works");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_many_reports_each_key_in_order_and_ignores_expired_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = data(dir.path());
    let kv = store.kv(svc(1));
    kv.set_many(vec![entry("x", "1"), entry("y", "2")], KvSetOptions::default())
        .await
        .expect("set");
    kv.set(
        b"gone",
        val("1"),
        KvSetOptions {
            ttl: Some(Duration::from_millis(1)),
        },
    )
    .await
    .expect("set ttl");
    tokio::time::sleep(Duration::from_millis(20)).await;
    let r = kv
        .delete_many(vec![
            Bytes::from_static(b"x"),
            Bytes::from_static(b"nope"),
            Bytes::from_static(b"x"),
            Bytes::from_static(b"gone"),
            Bytes::from_static(b"y"),
        ])
        .await
        .expect("delete_many");
    assert_eq!(r, vec![true, false, false, false, true]);
    assert_eq!(kv.get(b"y").await.expect("get"), None);
    assert!(kv.delete_many(Vec::new()).await.expect("empty").is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batches_stay_inside_their_service_namespace() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = data(dir.path());
    let (a, b) = (store.kv(svc(1)), store.kv(svc(2)));
    a.set_many(vec![entry("shared", "a")], KvSetOptions::default())
        .await
        .expect("a");
    b.set_many(vec![entry("shared", "b")], KvSetOptions::default())
        .await
        .expect("b");
    assert_eq!(
        b.delete_many(vec![Bytes::from_static(b"shared")]).await.expect("del"),
        vec![true]
    );
    assert_eq!(
        a.get(b"shared").await.expect("get"),
        Some(val("a")),
        "service 1 is untouched"
    );
    assert_eq!(b.get(b"shared").await.expect("get"), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_batches_share_commits_and_all_land() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = data(dir.path());
    let hold = {
        let sql = store.sql(svc(1));
        sql.execute(st("CREATE TABLE IF NOT EXISTS hold (v INTEGER)"))
            .await
            .expect("create");
        sql.begin().await.expect("begin")
    };
    let before = store.write_commits();
    let mut hs = Vec::new();
    for t in 0..40 {
        let kv = store.kv(svc(1));
        hs.push(tokio::spawn(async move {
            let es: Vec<_> = (0..10).map(|i| entry(&format!("t{t}-{i}"), "1")).collect();
            kv.set_many(es, KvSetOptions::default()).await
        }));
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    hold.rollback().await.expect("release");
    for h in hs {
        h.await.expect("join").expect("batch");
    }
    assert!(store.write_commits() - before < 40, "queued batches coalesce");
    let page = store
        .kv(svc(1))
        .list(rt_store::KvListOptions {
            prefix: Bytes::from_static(b"t"),
            cursor: None,
            limit: 1000,
            reverse: false,
        })
        .await
        .expect("list");
    assert_eq!(page.entries.len(), 400);
}

async fn synchronous_of(store: &Arc<LocalServiceData>) -> i64 {
    match store.pragma(svc(1), "synchronous").await.expect("pragma") {
        SqlValue::Integer(n) => n,
        other => panic!("{other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durability_is_configured_and_defaults_to_normal() {
    let dir = tempfile::tempdir().expect("tempdir");
    assert_eq!(synchronous_of(&data(dir.path())).await, 1, "NORMAL by default");
    for (d, want) in [(Durability::Full, 2), (Durability::Normal, 1)] {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = LocalServiceData::open(DataConfig {
            durability: d,
            ..data_cfg(dir.path())
        })
        .expect("open");
        assert_eq!(synchronous_of(&store).await, want, "{d:?}");
        // Local (Machine) connections use it too.
        let kv = store.kv(svc(1));
        kv.set_many(vec![entry("d", "1")], KvSetOptions::default())
            .await
            .expect("set");
        assert_eq!(kv.get(b"d").await.expect("get"), Some(val("1")));
    }
}
