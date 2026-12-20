//! The base V8 startup snapshot, built by `build.rs` and embedded in the binary.
//!
//! It holds the web platform (`deno_webidl`/`deno_web`/`deno_fetch`/`deno_crypto`) plus
//! `js/bootstrap.js`, no tenant data. Their JS sources live in the cargo registry, so nothing but
//! this blob (and the residual lazy tables below) may be used at runtime: the Docker image only
//! ships the `rt` binary.

use std::sync::OnceLock;

use deno_core::{Extension, JsRuntime, RuntimeOptions};

use crate::exts::guest_extensions;

#[path = "snapshot_ro.rs"]
mod ro;

fn normalize_read_only_heap(blob: &mut [u8]) -> Result<(), String> {
    let base = read_only_segment(SNAPSHOT)?;
    let service = read_only_segment(blob)?;
    // Root count and bytecode format are pinned to this V8 150.4 build. A compressed or
    // differently configured build must pass strict raw equality or fail closed.
    if service == base {
        return Ok(());
    }
    ro::equivalent(base, service, 1041)?;
    let offset = service.as_ptr() as usize - blob.as_ptr() as usize;
    let word = |data: &[u8], at: usize| -> Result<u32, String> {
        Ok(u32::from_le_bytes(
            data.get(at..at + 4)
                .ok_or("truncated checksum")?
                .try_into()
                .map_err(|_| "invalid checksum")?,
        ))
    };
    let width = std::mem::size_of::<usize>();
    let v8_len = usize::from_le_bytes(
        blob[blob.len() - width..]
            .try_into()
            .map_err(|_| "bad snapshot trailer")?,
    );
    let base_len = usize::from_le_bytes(
        SNAPSHOT[SNAPSHOT.len() - width..]
            .try_into()
            .map_err(|_| "bad base trailer")?,
    );
    // Verify the actual pinned checksum algorithm before rewriting anything.
    if word(blob, 8)? != ro::fletcher32(&blob[12..v8_len])
        || word(SNAPSHOT, 8)? != ro::fletcher32(&SNAPSHOT[12..base_len])
        || word(blob, 12)? != ro::fletcher32(service)
        || word(SNAPSHOT, 12)? != ro::fletcher32(base)
    {
        return Err("unsupported or invalid V8 snapshot checksum".into());
    }
    blob[offset..offset + base.len()].copy_from_slice(base);
    blob[12..16].copy_from_slice(&SNAPSHOT[12..16]);
    let checksum = ro::fletcher32(&blob[12..v8_len]);
    blob[8..12].copy_from_slice(&checksum.to_le_bytes());
    verify_read_only_compatibility(blob)
}

// `EXTENSIONS`, `OPS`, `RESIDUAL_LAZY_JS`, `RESIDUAL_LAZY_ESM` (see build.rs).
include!(concat!(env!("OUT_DIR"), "/rt_snapshot_tables.rs"));

static SNAPSHOT: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/RT_SNAPSHOT.bin"));

/// Extracts the read-only segment using the pinned V8 150.4 snapshot layout and deno_core
/// 0.412's trailing native-width V8-length field. No bytes reach V8 before these bounds checks.
fn read_only_segment(blob: &[u8]) -> Result<&[u8], String> {
    let width = std::mem::size_of::<usize>();
    let trailer = blob.len().checked_sub(width).ok_or("snapshot has no length trailer")?;
    let v8_len = usize::from_le_bytes(blob[trailer..].try_into().map_err(|_| "bad snapshot trailer")?);
    let data = blob
        .get(..v8_len)
        .filter(|_| v8_len <= trailer)
        .ok_or("invalid V8 snapshot length")?;
    let word = |offset: usize| -> Result<usize, String> {
        let bytes = data.get(offset..offset + 4).ok_or("truncated V8 snapshot header")?;
        Ok(u32::from_le_bytes(bytes.try_into().map_err(|_| "bad V8 header")?) as usize)
    };
    let contexts = word(0)?;
    let header_end = contexts
        .checked_mul(4)
        .and_then(|n| n.checked_add(88))
        .ok_or("V8 context table overflow")?;
    let start = header_end.checked_add(width - 1).ok_or("V8 header overflow")? & !(width - 1);
    let end = word(80)?;
    data.get(start..end)
        .filter(|segment| !segment.is_empty())
        .ok_or_else(|| "invalid V8 read-only segment".into())
}

/// V8 release builds silently reuse the first isolate's read-only heap for every isolate in its
/// group. A successful standalone child restore is insufficient: require byte-identical RO data
/// to the base snapshot that initializes the production process.
pub(crate) fn verify_read_only_compatibility(blob: &[u8]) -> Result<(), String> {
    let service = read_only_segment(blob)?;
    let base = read_only_segment(SNAPSHOT)?;
    if service != base {
        let first = service.iter().zip(base).position(|(a, b)| a != b);
        return Err(format!(
            "service snapshot has a different read-only heap from the base snapshot: service {} bytes, base {} bytes, first difference {first:?}",
            service.len(), base.len()
        ));
    }
    Ok(())
}

/// The extension set recorded in the snapshot must be the one an isolate is created with: same
/// extensions, same op names, order, sync/async kind and argument count (the JS wrapper of an
/// async op is generated from it). `build.rs` keeps stub ops for `rt_ext`,
/// so a drift (an op added to `exts.rs` but not to `build.rs`) would otherwise surface as a
/// mis-bound op at some later call.
fn verify() -> Result<(), String> {
    static RESULT: OnceLock<Result<(), String>> = OnceLock::new();
    RESULT
        .get_or_init(|| {
            let exts = guest_extensions();
            let names: Vec<&str> = exts.iter().map(|e| e.name).collect();
            check_extensions(&names, EXTENSIONS)?;
            let live: Vec<(&str, bool, u8)> = exts
                .iter()
                .flat_map(|e| e.ops.iter().map(|d| (d.name, d.is_async, d.arg_count)))
                .collect();
            check_ops(&live, OPS)?;
            Ok(())
        })
        .clone()
}

fn check_extensions(runtime: &[&str], snapshot: &[&str]) -> Result<(), String> {
    if runtime != snapshot {
        return Err(format!(
            "snapshot extensions {snapshot:?} differ from the runtime's {runtime:?}"
        ));
    }
    Ok(())
}

/// The ops of the runtime against the stubs the snapshot was made with, first difference named.
fn check_ops(live: &[(&str, bool, u8)], recorded: &[(&str, bool, u8)]) -> Result<(), String> {
    if let Some(i) = (0..live.len().max(recorded.len())).find(|&i| live.get(i) != recorded.get(i)) {
        return Err(format!(
            "base snapshot is out of sync with the ops: op #{i} is {:?} at runtime but {:?} in the snapshot; \
             update the stub ops in crates/rt-exec-deno/build.rs",
            live.get(i),
            recorded.get(i)
        ));
    }
    Ok(())
}

/// `RuntimeOptions` of every guest isolate: the guest extensions on top of the embedded snapshot.
/// Callers supply their extension set, add their module loader and V8 create params, create the
/// runtime and [`seal`] it. Accepting the set here avoids constructing and discarding a second
/// complete set when task isolates install their accounted blob store.
pub(crate) fn base_runtime_options(extensions: Vec<Extension>) -> Result<RuntimeOptions, String> {
    // The snapshot already holds the op bindings (native side resolved through the external
    // reference table by position, checked in `verify`); `skip_op_registration` avoids binding
    // ~1k V8 functions per isolate.
    runtime_options(extensions, None)
}

/// Runs `__rt_seal()` (see `js/bootstrap.js`): `Deno` must still hold `core` while deno_core
/// restores the snapshot, so it is reduced to the env shim right after, before any guest code.
pub(crate) fn seal(runtime: &mut JsRuntime) -> Result<(), String> {
    runtime
        .execute_script("[rt:seal]", "globalThis.__rt_seal()")
        .map(drop)
        .map_err(|e| format!("cannot seal the isolate: {e}"))
}

/// Identity of the base snapshot blob for layer keys (`service_snapshot::runtime_id`).
pub(crate) fn base_fingerprint() -> [u8; 32] {
    use sha2::{Digest, Sha256};
    static FP: OnceLock<[u8; 32]> = OnceLock::new();
    *FP.get_or_init(|| {
        let mut h = Sha256::new();
        h.update((SNAPSHOT.len() as u64).to_le_bytes());
        h.update(SNAPSHOT);
        h.finalize().into()
    })
}

/// The ordinary tenant ESM module evaluated before a base-derived snapshot is made.
// A service module is tenant code, not a privileged ext: module. deno_core correctly refuses
// imports of ext: modules from file: entry shims.
pub(crate) const SERVICE_SPEC: &str = "rt-service:bundle";

/// `RuntimeOptions` restored from a compatible base-derived service snapshot or the base.
pub(crate) fn runtime_options(
    extensions: Vec<Extension>,
    layer: Option<crate::service_snapshot::ServiceLayer>,
) -> Result<RuntimeOptions, String> {
    verify()?;
    let blob = match layer {
        None => SNAPSHOT,
        Some(l) => {
            verify_read_only_compatibility(l.blob())?;
            l.blob()
        }
    };
    let names: Vec<&str> = extensions.iter().map(|e| e.name).collect();
    check_extensions(&names, EXTENSIONS)?;
    Ok(RuntimeOptions {
        extensions,
        startup_snapshot: Some(blob),
        skip_op_registration: true,
        residual_lazy_js_sources: RESIDUAL_LAZY_JS,
        residual_lazy_esm_sources: RESIDUAL_LAZY_ESM,
        ..Default::default()
    })
}

// V8 snapshot creators mutate the process-wide read-only heap. In-process helpers must not
// create/restore snapshots concurrently (production builds/probes use separate children).
static SERVICE_SNAPSHOT_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Restore the base with its unchanged extension/reference table, evaluate an ordinary tenant
/// ESM module, then snapshot it. The pinned deno_core patch retains inherited external strings.
pub(crate) fn build_service_snapshot(bundle: &str) -> Result<Vec<u8>, String> {
    let _snapshot_guard = SERVICE_SNAPSHOT_LOCK.lock().map_err(|e| e.to_string())?;
    static INIT_BUILDER_FLAGS: std::sync::Once = std::sync::Once::new();
    INIT_BUILDER_FLAGS.call_once(|| {
        // Apply before the builder's first isolate, not to the base snapshot build or server.
        // Reuse the base RO space verbatim: neither extend it during serialization nor rehash
        // its objects on restore. The byte-level compatibility check below remains mandatory.
        let _unrecognized = deno_core::v8_set_flags(vec![
            "rt-snapshot-builder".into(),
            "--no-extensible-ro-snapshot".into(),
            "--no-rehash-snapshot".into(),
        ]);
    });
    let tokio_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    let _guard = tokio_rt.enter();
    let mut runtime = deno_core::JsRuntimeForSnapshot::try_new(base_runtime_options(guest_extensions())?)
        .map_err(|e| format!("cannot initialize service snapshot: {e}"))?;
    let initialized = tokio_rt.block_on(async {
        let url = deno_core::ModuleSpecifier::parse(SERVICE_SPEC).map_err(|e| e.to_string())?;
        let id = runtime
            .load_side_es_module_from_code(&url, bundle.to_string())
            .await
            .map_err(|e| format!("cannot compile service module: {e}"))?;
        let evaluate = runtime.mod_evaluate(id);
        runtime
            .run_event_loop(deno_core::PollEventLoopOptions::default())
            .await
            .map_err(|e| format!("service initialization failed: {e}"))?;
        evaluate.await.map_err(|e| format!("service evaluation failed: {e}"))
    });
    // Snapshot creators must be consumed through snapshot() even when module compilation or
    // evaluation fails; dropping JsRuntimeForSnapshot otherwise deliberately leaks its isolate.
    // Discard the failed image, but complete native teardown before reporting the original error.
    let mut blob = runtime.snapshot();
    initialized?;
    normalize_read_only_heap(&mut blob)?;
    verify_read_only_compatibility(&blob)?;
    Ok(blob.into_vec())
}

/// Restores `blob` and runs `script`; any throw is an error. The operation that crashed when the
/// snapshot was a layer over the base one.
pub(crate) fn restore_and_run(blob: &'static [u8], script: &str) -> Result<(), String> {
    restore_coexisting_and_run(&[(blob, script)], "void 0")
}

/// Keep the base and all services alive together, then restore another base isolate. Probes use
/// this too: the first RO heap must be the production base, never the candidate service's heap.
pub(crate) fn restore_coexisting_and_run(services: &[(&'static [u8], &str)], base_script: &str) -> Result<(), String> {
    let _snapshot_guard = SERVICE_SNAPSHOT_LOCK.lock().map_err(|e| e.to_string())?;
    let tokio_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    let _guard = tokio_rt.enter();
    // OwnedIsolate enters on construction and exits on drop; nested live isolates must unwind
    // in reverse construction order, including when an assertion returns early.
    struct RuntimeStack(Vec<JsRuntime>);
    impl Drop for RuntimeStack {
        fn drop(&mut self) {
            while let Some(runtime) = self.0.pop() {
                drop(runtime);
            }
        }
    }
    let mut runtimes = RuntimeStack(Vec::with_capacity(services.len() + 2));
    for (blob, script) in std::iter::once((None, base_script))
        .chain(services.iter().map(|(blob, script)| (Some(*blob), *script)))
        .chain(std::iter::once((None, base_script)))
    {
        let layer = blob.map(crate::service_snapshot::ServiceLayer::from_verified);
        let mut runtime = JsRuntime::try_new(runtime_options(guest_extensions(), layer)?)
            .map_err(|e| format!("cannot restore snapshot: {e}"))?;
        seal(&mut runtime)?;
        runtime
            .execute_script("[rt:probe]", script.to_string())
            .map_err(|e| format!("script failed: {e}"))?;
        runtimes.0.push(runtime);
    }
    Ok(())
}

/// Entry module of a bundle that runs from its service snapshot: re-exports the restored module
/// (whose top level already ran once, at build) instead of evaluating the source again.
pub(crate) fn entry_shim(has_default: bool) -> String {
    let mut shim = format!("export * from \"{SERVICE_SPEC}\";\n");
    if has_default {
        shim.push_str(&format!("export {{ default }} from \"{SERVICE_SPEC}\";\n"));
    }
    shim
}

const PROBE_ENTRY: &str = "file:///entry.js";

/// Serves only the entry shim; resolves the snapshot's module for it and nothing else.
struct ShimLoader(String);

impl deno_core::ModuleLoader for ShimLoader {
    fn resolve(
        &self,
        specifier: &str,
        referrer: &str,
        _kind: deno_core::ResolutionKind,
    ) -> Result<deno_core::ModuleSpecifier, deno_error::JsErrorBox> {
        if (specifier == SERVICE_SPEC && referrer == PROBE_ENTRY) || specifier == PROBE_ENTRY {
            return deno_core::ModuleSpecifier::parse(specifier).map_err(deno_error::JsErrorBox::from_err);
        }
        Err(deno_error::JsErrorBox::generic(format!(
            "module_not_in_bundle: {specifier}"
        )))
    }

    fn load(
        &self,
        spec: &deno_core::ModuleSpecifier,
        _referrer: Option<&deno_core::ModuleLoadReferrer>,
        _options: deno_core::ModuleLoadOptions,
    ) -> deno_core::ModuleLoadResponse {
        if spec.as_str() != PROBE_ENTRY {
            return deno_core::ModuleLoadResponse::Sync(Err(deno_error::JsErrorBox::generic("module_not_in_bundle")));
        }
        deno_core::ModuleLoadResponse::Sync(Ok(deno_core::ModuleSource::new(
            deno_core::ModuleType::JavaScript,
            deno_core::ModuleSourceCode::String(self.0.clone().into()),
            spec,
            None,
        )))
    }
}

/// Restores `blob`, loads the entry shim for `bundle_source` the way the task loader does, runs
/// it and then `script`. The bundle's top level must not run again.
pub(crate) fn restore_load_entry_and_run(blob: &'static [u8], bundle_source: &str, script: &str) -> Result<(), String> {
    let _snapshot_guard = SERVICE_SNAPSHOT_LOCK.lock().map_err(|e| e.to_string())?;
    let tokio_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    let _guard = tokio_rt.enter();
    let layer = crate::service_snapshot::ServiceLayer::from_verified(blob);
    let options = RuntimeOptions {
        module_loader: Some(std::rc::Rc::new(ShimLoader(entry_shim(
            rt_build::has_default_export(bundle_source).map_err(|e| format!("{e:?}"))?,
        )))),
        ..runtime_options(guest_extensions(), Some(layer))?
    };
    let mut runtime = JsRuntime::try_new(options).map_err(|e| format!("cannot restore the service snapshot: {e}"))?;
    seal(&mut runtime)?;
    tokio_rt.block_on(async {
        let url = deno_core::ModuleSpecifier::parse(PROBE_ENTRY).map_err(|e| e.to_string())?;
        let id = runtime
            .load_main_es_module(&url)
            .await
            .map_err(|e| format!("load: {e}"))?;
        let eval = runtime.mod_evaluate(id);
        runtime
            .run_event_loop(deno_core::PollEventLoopOptions::default())
            .await
            .map_err(|e| format!("event loop: {e}"))?;
        eval.await.map_err(|e| format!("evaluate: {e}"))?;
        runtime
            .execute_script("[rt:probe]", script.to_string())
            .map(drop)
            .map_err(|e| format!("script failed: {e}"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn incompatible_or_truncated_read_only_heaps_are_rejected_before_restore() {
        assert!(verify_read_only_compatibility(SNAPSHOT).is_ok());
        assert!(verify_read_only_compatibility(&[]).is_err());
        let mut incompatible = SNAPSHOT.to_vec();
        let segment = read_only_segment(&incompatible).unwrap();
        let offset = segment.as_ptr() as usize - incompatible.as_ptr() as usize;
        incompatible[offset] ^= 1;
        assert!(verify_read_only_compatibility(&incompatible).is_err());
    }

    #[test]
    fn an_extension_list_that_differs_from_the_snapshots_is_refused_with_both_lists() {
        assert!(check_extensions(&["a", "b"], &["a", "b"]).is_ok());
        let err = check_extensions(&["a"], &["a", "b"]).expect_err("the runtime lacks `b`");
        assert!(err.contains(r#"["a", "b"]"#) && err.contains(r#"["a"]"#), "{err}");
    }

    #[test]
    fn the_first_op_that_differs_from_the_snapshots_stubs_is_named() {
        let a = [("op_a", false, 1), ("op_b", true, 2)];
        assert!(check_ops(&a, &a).is_ok());
        let renamed = [("op_a", false, 1), ("op_c", true, 2)];
        let err = check_ops(&renamed, &a).expect_err("op #1 differs");
        assert!(
            err.contains("op #1") && err.contains("op_c") && err.contains("op_b") && err.contains("build.rs"),
            "{err}"
        );
        let err = check_ops(&a[..1], &a).expect_err("the runtime has one op fewer");
        assert!(err.contains("op #1") && err.contains("None"), "{err}");
    }
}
