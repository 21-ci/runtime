#![cfg(all(feature = "deno", any(target_os = "linux", target_os = "macos")))]

use std::ffi::OsStr;
use std::path::Path;
use std::time::Duration;

use rt_exec_deno::service_snapshot::{run_isolated, ChildOutcome, CHILD_FLAG};

#[test]
fn production_binary_builds_and_probes_service_snapshots_before_starting_tokio() {
    let dir = tempfile::tempdir().unwrap();
    let output = dir.path().join("service.bin");
    let exe = Path::new(env!("CARGO_BIN_EXE_rt"));
    let timeout = Duration::from_secs(30);
    let build = run_isolated(
        exe,
        &[OsStr::new(CHILD_FLAG), OsStr::new("build"), output.as_os_str()],
        b"globalThis.__production_child = { value: 42, get: () => 42 }; export {};",
        timeout,
        64 << 20,
    );
    assert_eq!(build, ChildOutcome::Ok, "production build child");
    assert!(std::fs::metadata(&output).unwrap().len() > 0);
    let probe = run_isolated(
        exe,
        &[OsStr::new(CHILD_FLAG), OsStr::new("probe"), output.as_os_str()],
        &[],
        timeout,
        1 << 20,
    );
    assert_eq!(probe, ChildOutcome::Ok, "production restore probe child");

    let invalid = dir.path().join("invalid.bin");
    let failed = run_isolated(
        exe,
        &[OsStr::new(CHILD_FLAG), OsStr::new("build"), invalid.as_os_str()],
        b"throw new Error('synthetic build rejection'); export {};",
        timeout,
        64 << 20,
    );
    assert!(matches!(failed, ChildOutcome::Failed(_)), "{failed:?}");
    assert!(!invalid.exists(), "failed initialization must not publish a snapshot");
}
