//! rt-server (L6): the `rt` binary's library: CLI, node wiring, the in-process control plane.
//!
//! The binary (`src/main.rs`) is a thin shell over this library so integration tests can start a
//! node in-process (`rt_server::start`). One process in the MVP (`--role=all`); the executors
//! (`rt-exec-deno`, `rt-exec-wasm`) are linked here and nowhere else except their own crates.

// Request-path hygiene (security review step 5c): no panicking unwraps outside tests.
#![cfg_attr(not(test), warn(clippy::unwrap_used, clippy::expect_used))]
#![warn(clippy::await_holding_lock, clippy::mem_forget, clippy::undocumented_unsafe_blocks)]

pub mod archive_fetch;
pub mod backup;
pub mod build_exec;
pub mod cli;
pub mod cluster;
pub mod control_plane;
pub mod engines;
pub mod ingress;
pub mod policy;
pub mod reseal;
pub mod specs;
pub mod telemetry;
pub mod tls;
mod vault_sync;
pub mod wiring;

pub use cli::{BackupCommand, Cli, Command, Role, SecretsCommand};
pub use control_plane::InProcControlPlane;
pub use wiring::{
    start, start_with, MetaLayer, NodeSignal, NodeSignals, RouteRefreshLayer, RunningServer, ServerAddrs, ServerError,
    StartFaults, StartOptions,
};

/// Engines this binary was built with (cargo features `deno`, `wasm`), in the order they are listed
/// by `GET /v1/node/status`.
pub fn linked_engines() -> Vec<&'static str> {
    let mut v = Vec::new();
    if engines::available(rt_types::RuntimeKind::Deno) {
        v.push("deno");
    }
    if engines::available(rt_types::RuntimeKind::Wasm) {
        v.push("wasm");
    }
    v
}

/// Engine versions this binary was built with (reported by `GET /v1/node/status`). A version of an
/// engine that is not linked is `null`.
pub fn build_info() -> serde_json::Value {
    let deno = engines::available(rt_types::RuntimeKind::Deno);
    let wasm = engines::available(rt_types::RuntimeKind::Wasm);
    serde_json::json!({
        "version": env!("CARGO_PKG_VERSION"),
        "engines": linked_engines(),
        "deno_core": deno.then_some("0.412.0"),
        "deno_release": deno.then_some("2.9.7"),
        "wasmtime": wasm.then_some("48"),
        "v8_sandbox": false,
    })
}

/// Fingerprints and sizes of the linked engines. Referencing the executors here keeps V8 and
/// wasmtime linked into the binary (and into this crate's tests), so link size and time regress
/// visibly rather than at the first real use. An engine that is not linked contributes no keys.
pub fn engine_info() -> serde_json::Value {
    let mut info = serde_json::Map::new();
    #[cfg(feature = "deno")]
    {
        let flags: Vec<String> = rt_exec_deno::BASE_V8_FLAGS.iter().map(|s| s.to_string()).collect();
        info.insert("v8_engine_fp".into(), rt_exec_deno::engine_fingerprint(&flags).into());
        info.insert("guest_extensions".into(), rt_exec_deno::guest_extensions().len().into());
    }
    #[cfg(feature = "wasm")]
    {
        info.insert("wasm_wit_bytes".into(), rt_exec_wasm::RT_HOST_WIT.len().into());
        info.insert("wasm_max_pool_slots".into(), rt_exec_wasm::MAX_POOL_SLOTS.into());
    }
    info.into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_build_info_names_the_crate_version_and_exactly_the_linked_engines() {
        let info = build_info();
        assert_eq!(info["version"], env!("CARGO_PKG_VERSION"));
        assert_eq!(info["v8_sandbox"], false);
        assert_eq!(info["deno_core"].is_string(), cfg!(feature = "deno"));
        assert_eq!(info["wasmtime"].is_string(), cfg!(feature = "wasm"));
        let listed: Vec<&str> = info["engines"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v.as_str())
            .collect();
        assert!(!listed.is_empty());
        assert_eq!(listed.contains(&"deno"), cfg!(feature = "deno"));
        assert_eq!(listed.contains(&"wasm"), cfg!(feature = "wasm"));
    }

    #[test]
    fn the_engine_info_reports_only_the_linked_executors() {
        let info = engine_info();
        assert_eq!(info["v8_engine_fp"].is_u64(), cfg!(feature = "deno"));
        assert_eq!(info["wasm_wit_bytes"].is_u64(), cfg!(feature = "wasm"));
        if cfg!(feature = "deno") {
            assert!(info["guest_extensions"].as_u64().is_some_and(|n| n > 0));
        }
        if cfg!(feature = "wasm") {
            assert!(info["wasm_max_pool_slots"].as_u64().is_some_and(|n| n > 0));
        }
    }

    #[test]
    fn a_missing_engine_is_reported_with_its_cargo_feature() {
        use rt_types::RuntimeKind::{Deno, Wasm};
        assert_eq!(engines::available(Deno), cfg!(feature = "deno"));
        assert_eq!(engines::available(Wasm), cfg!(feature = "wasm"));
        assert!(engines::absent_reason(Deno).contains("`deno`"));
        assert!(engines::absent_reason(Wasm).contains("`wasm`"));
    }
}
