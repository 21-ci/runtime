use rt_exec_deno::service_snapshot::{build_in_process, restore_load_entry_and_run};

#[test]
fn aliased_default_handler_and_comment_only_default_keep_their_export_surface() {
    const SOURCES: [&str; 2] = [
        "globalThis.__aliasRuns = 1; const handler = () => 42; export { handler as default };",
        "globalThis.__aliasRuns = 1; /* export default missing */ export const answer = 42;",
    ];
    static BLOBS: std::sync::LazyLock<Vec<Vec<u8>>> = std::sync::LazyLock::new(|| {
        SOURCES
            .iter()
            .map(|source| build_in_process(source).expect("snapshot"))
            .collect()
    });
    for (source, blob) in SOURCES.into_iter().zip(BLOBS.iter()) {
        restore_load_entry_and_run(blob, source, "if (__aliasRuns !== 1) throw new Error('state missing');")
            .expect("exact default-export surface restores");
    }
}
