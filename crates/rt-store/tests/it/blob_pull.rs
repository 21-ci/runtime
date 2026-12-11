//! Blob pull from a peer (cluster phase 0+1, contract "rt-store"): fetch a CAS blob by sha256,
//! verify the digest and the size cap, then atomically rename into the local CAS. Never
//! overwrite an existing hash, never leave a partial or unverified file behind.

use crate::common;

use std::cell::Cell;

use bytes::Bytes;
use common::all_files;
use rt_store::blob_pull::{pull_blob, BlobPullError};
use sha2::{Digest as _, Sha256};

fn sha_hex(data: &[u8]) -> String {
    format!("{:x}", Sha256::digest(data))
}

const PAYLOAD: &[u8] = b"cluster blob payload";

#[tokio::test]
async fn pull_verifies_digest_and_stores_the_bytes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sha = sha_hex(PAYLOAD);

    let path = pull_blob(dir.path(), &sha, 1024, || async {
        Ok::<_, String>(Bytes::from_static(PAYLOAD))
    })
    .await
    .expect("verified pull succeeds");

    assert_eq!(std::fs::read(&path).expect("stored blob readable"), PAYLOAD);
    assert_eq!(
        all_files(dir.path()).len(),
        1,
        "exactly one blob file, no temp leftovers"
    );
}

#[tokio::test]
async fn sha_mismatch_is_rejected_and_no_file_is_left() {
    let dir = tempfile::tempdir().expect("tempdir");
    let expected = sha_hex(PAYLOAD);

    let err = pull_blob(dir.path(), &expected, 1024, || async {
        Ok::<_, String>(Bytes::from_static(b"tampered bytes"))
    })
    .await
    .expect_err("digest mismatch must fail");

    assert!(matches!(err, BlobPullError::ShaMismatch { .. }), "got {err:?}");
    assert!(
        all_files(dir.path()).is_empty(),
        "rejected blob must leave no file behind"
    );
}

#[tokio::test]
async fn size_over_cap_is_rejected_and_no_file_is_left() {
    let dir = tempfile::tempdir().expect("tempdir");
    let big = vec![7u8; 100];
    let sha = sha_hex(&big);

    let err = pull_blob(dir.path(), &sha, 50, || async {
        Ok::<_, String>(Bytes::from(big.clone()))
    })
    .await
    .expect_err("oversized blob must fail");

    assert!(matches!(err, BlobPullError::TooLarge { .. }), "got {err:?}");
    assert!(all_files(dir.path()).is_empty());
}

#[tokio::test]
async fn size_exactly_at_cap_is_accepted() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data = vec![3u8; 50];
    let sha = sha_hex(&data);

    pull_blob(dir.path(), &sha, 50, || async {
        Ok::<_, String>(Bytes::from(data.clone()))
    })
    .await
    .expect("a blob equal to the cap is within the limit");
}

#[tokio::test]
async fn existing_hash_is_not_refetched_or_overwritten() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sha = sha_hex(PAYLOAD);

    let first = pull_blob(dir.path(), &sha, 1024, || async {
        Ok::<_, String>(Bytes::from_static(PAYLOAD))
    })
    .await
    .expect("first pull");

    let fetches = Cell::new(0u32);
    let second = pull_blob(dir.path(), &sha, 1024, || {
        fetches.set(fetches.get() + 1);
        async { Ok::<_, String>(Bytes::from_static(b"different bytes, same hash claimed")) }
    })
    .await
    .expect("existing hash resolves locally");

    assert_eq!(fetches.get(), 0, "an already stored hash must not be fetched again");
    assert_eq!(first, second);
    assert_eq!(std::fs::read(&second).expect("readable"), PAYLOAD);
}

#[tokio::test]
async fn fetch_failure_mid_transfer_leaves_no_partial_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sha = sha_hex(PAYLOAD);

    let err = pull_blob(dir.path(), &sha, 1024, || async {
        Err::<Bytes, _>("connection reset".to_string())
    })
    .await
    .expect_err("transport failure must fail the pull");

    assert!(matches!(err, BlobPullError::Fetch(_)), "got {err:?}");
    assert!(all_files(dir.path()).is_empty(), "no partial blob may be visible");
}

#[tokio::test]
async fn malformed_hash_is_rejected_before_any_fetch() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fetches = Cell::new(0u32);

    for bad in ["", "../../etc/passwd", "ABCDEF", &"a".repeat(63)] {
        let err = pull_blob(dir.path(), bad, 1024, || {
            fetches.set(fetches.get() + 1);
            async { Ok::<_, String>(Bytes::from_static(PAYLOAD)) }
        })
        .await
        .expect_err("malformed sha256 must be rejected");
        assert!(matches!(err, BlobPullError::InvalidHash), "{bad:?} -> {err:?}");
    }
    assert_eq!(fetches.get(), 0, "no peer request for a malformed hash");
    assert!(all_files(dir.path()).is_empty());
}
