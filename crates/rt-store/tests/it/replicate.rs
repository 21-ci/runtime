//! WAL replication (cluster phase 0+1, contract "rt-store"): `WalShipper` on the leader takes a
//! consistent snapshot of each DB and then ships incremental frames; `ReplicaApplier` on a
//! follower applies them into a read-only copy. LSN = (epoch, frame counter).

use crate::common;

use common::*;
use rt_store::replicate::{ReplicaApplier, ReplicaError, SegmentKind, WalShipper};
use rt_store::{ServiceDataStore, SqlValue};
use rt_types::cluster::Epoch;

const SCHEMA: &str = "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL)";

async fn insert(data: &std::sync::Arc<rt_store::LocalServiceData>, id: i64, name: &str) {
    data.sql(svc(1))
        .execute(st_args(
            "INSERT INTO items (id, name) VALUES (?, ?)",
            vec![SqlValue::Integer(id), SqlValue::Text(name.to_string())],
        ))
        .await
        .expect("insert on leader");
}

async fn rows(data: &std::sync::Arc<rt_store::LocalServiceData>) -> Vec<(i64, String)> {
    let r = data
        .sql(svc(1))
        .execute(st("SELECT id, name FROM items ORDER BY id"))
        .await
        .expect("select rows");
    r.rows
        .iter()
        .map(|row| match (&row[0], &row[1]) {
            (SqlValue::Integer(id), SqlValue::Text(name)) => (*id, name.clone()),
            other => panic!("unexpected row shape {other:?}"),
        })
        .collect()
}

async fn leader_with_schema(root: &std::path::Path) -> std::sync::Arc<rt_store::LocalServiceData> {
    let leader = data(root);
    leader
        .sql(svc(1))
        .execute(st(SCHEMA))
        .await
        .expect("create schema on leader");
    leader
}

#[tokio::test]
async fn snapshot_then_incremental_frames_reach_identical_rows() {
    let a = tempfile::tempdir().expect("tempdir");
    let b = tempfile::tempdir().expect("tempdir");
    let leader = leader_with_schema(a.path()).await;
    insert(&leader, 1, "alpha").await;
    insert(&leader, 2, "beta").await;

    let replica = data(b.path());
    let mut shipper = WalShipper::new(leader.clone(), svc(1), Epoch(1));
    let mut applier = ReplicaApplier::new(replica.clone(), svc(1));

    let snap = shipper.snapshot().expect("snapshot");
    assert_eq!(snap.kind, SegmentKind::Snapshot);
    applier.apply(snap).expect("apply snapshot");
    assert_eq!(rows(&replica).await, rows(&leader).await);

    insert(&leader, 3, "gamma").await;
    let frames = shipper.incremental().expect("incremental");
    assert_eq!(frames.kind, SegmentKind::Incremental);
    applier.apply(frames).expect("apply frames");

    assert_eq!(rows(&replica).await, rows(&leader).await);
    assert_eq!(rows(&replica).await.len(), 3);
}

#[tokio::test]
async fn replica_is_read_only_and_keeps_its_rows() {
    let a = tempfile::tempdir().expect("tempdir");
    let b = tempfile::tempdir().expect("tempdir");
    let leader = leader_with_schema(a.path()).await;
    insert(&leader, 1, "alpha").await;

    let replica = data(b.path());
    let mut shipper = WalShipper::new(leader.clone(), svc(1), Epoch(1));
    let mut applier = ReplicaApplier::new(replica.clone(), svc(1));
    applier.apply(shipper.snapshot().expect("snapshot")).expect("apply");

    let write = replica
        .sql(svc(1))
        .execute(st_args(
            "INSERT INTO items (id, name) VALUES (?, ?)",
            vec![SqlValue::Integer(99), SqlValue::Text("local".into())],
        ))
        .await;
    assert!(write.is_err(), "a follower copy must reject local writes");
    assert_eq!(rows(&replica).await, vec![(1, "alpha".to_string())]);
}

#[tokio::test]
async fn gap_in_incremental_stream_is_rejected_and_snapshot_recovers() {
    let a = tempfile::tempdir().expect("tempdir");
    let b = tempfile::tempdir().expect("tempdir");
    let leader = leader_with_schema(a.path()).await;
    insert(&leader, 1, "alpha").await;

    let replica = data(b.path());
    let mut shipper = WalShipper::new(leader.clone(), svc(1), Epoch(1));
    let mut applier = ReplicaApplier::new(replica.clone(), svc(1));

    // Leader advanced past the replica's position without the replica seeing the frames.
    let _skipped = {
        applier.apply(shipper.snapshot().expect("snapshot")).expect("apply");
        insert(&leader, 2, "beta").await;
        shipper.incremental().expect("incremental")
    };
    insert(&leader, 3, "gamma").await;
    let next = shipper.incremental().expect("incremental after gap");

    let before = applier.applied_lsn();
    let err = applier.apply(next).expect_err("frames after a gap must not apply");
    assert!(matches!(err, ReplicaError::Gap { .. }), "got {err:?}");
    assert_eq!(
        applier.applied_lsn(),
        before,
        "a gap must not move the applied position"
    );

    applier
        .apply(shipper.snapshot().expect("fallback snapshot"))
        .expect("snapshot fallback applies");
    assert_eq!(rows(&replica).await, rows(&leader).await);
}

#[tokio::test]
async fn segment_with_lower_epoch_is_fenced_and_nothing_applies() {
    let a = tempfile::tempdir().expect("tempdir");
    let b = tempfile::tempdir().expect("tempdir");
    let leader = leader_with_schema(a.path()).await;
    insert(&leader, 1, "alpha").await;

    let replica = data(b.path());
    let mut old_leader = WalShipper::new(leader.clone(), svc(1), Epoch(1));
    let mut new_leader = WalShipper::new(leader.clone(), svc(1), Epoch(2));
    let mut applier = ReplicaApplier::new(replica.clone(), svc(1));

    applier
        .apply(new_leader.snapshot().expect("snapshot e2"))
        .expect("apply e2");
    let before = applier.applied_lsn();

    insert(&leader, 2, "stale-write").await;
    let stale = old_leader.incremental().expect("deposed leader frames");
    let err = applier
        .apply(stale)
        .expect_err("epoch 1 frames must be fenced after epoch 2");
    assert!(matches!(err, ReplicaError::Fence(_)), "got {err:?}");

    assert_eq!(applier.applied_lsn(), before);
    assert_eq!(rows(&replica).await, vec![(1, "alpha".to_string())]);
}

#[tokio::test]
async fn new_epoch_snapshot_is_accepted_after_failover() {
    let a = tempfile::tempdir().expect("tempdir");
    let b = tempfile::tempdir().expect("tempdir");
    let leader = leader_with_schema(a.path()).await;
    insert(&leader, 1, "alpha").await;

    let replica = data(b.path());
    let mut first = WalShipper::new(leader.clone(), svc(1), Epoch(1));
    let mut applier = ReplicaApplier::new(replica.clone(), svc(1));
    applier.apply(first.snapshot().expect("snapshot e1")).expect("apply e1");
    let e1 = applier.applied_lsn();

    insert(&leader, 2, "beta").await;
    let mut promoted = WalShipper::new(leader.clone(), svc(1), Epoch(2));
    applier
        .apply(promoted.snapshot().expect("snapshot e2"))
        .expect("higher epoch snapshot applies");

    let e2 = applier.applied_lsn();
    assert!(e2 > e1, "applied LSN must advance across epochs: {e1:?} -> {e2:?}");
    assert_eq!(rows(&replica).await, rows(&leader).await);
}

#[tokio::test]
async fn applied_lsn_is_monotonic_and_duplicate_frames_do_not_duplicate_rows() {
    let a = tempfile::tempdir().expect("tempdir");
    let b = tempfile::tempdir().expect("tempdir");
    let leader = leader_with_schema(a.path()).await;
    insert(&leader, 1, "alpha").await;

    let replica = data(b.path());
    let mut shipper = WalShipper::new(leader.clone(), svc(1), Epoch(1));
    let mut applier = ReplicaApplier::new(replica.clone(), svc(1));
    applier.apply(shipper.snapshot().expect("snapshot")).expect("apply");

    let mut last = applier.applied_lsn();
    for n in 2..=5 {
        insert(&leader, n, "row").await;
        let seg = shipper.incremental().expect("incremental");
        let replay = seg.clone();
        applier.apply(seg).expect("apply frames");
        assert!(applier.applied_lsn() >= last, "applied LSN moved backwards");
        last = applier.applied_lsn();

        // Re-delivering an already applied segment must not move the position or duplicate rows.
        let _ = applier.apply(replay);
        assert_eq!(applier.applied_lsn(), last, "replayed segment moved the applied LSN");
    }
    assert_eq!(rows(&replica).await, rows(&leader).await);
    assert_eq!(rows(&replica).await.len(), 5);
}
