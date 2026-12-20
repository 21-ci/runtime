//! Compile-time engine selection: Cargo features `deno` and `wasm` (both default).
//!
//! A build without a feature does not link or depend on that engine's crate. The rest of the
//! server sees the same surface either way: an absent engine has fingerprint 0, an always-empty
//! loader, no scheduler executor (its tasks are rejected by the scheduler) and a build step that
//! fails with [`absent_reason`]. At least one engine must be selected.

#[cfg(not(any(feature = "deno", feature = "wasm")))]
compile_error!("rt-server needs at least one engine feature: `deno` and/or `wasm`");

use rt_cache::{LoadError, Loader, PreparedCache, T2Store};
use rt_config::{Config, NodeKnobs};
use rt_host::HostServices;
use rt_obs::Metrics;
use rt_sched::{SchedulerBuilder, WarmTargets};
use rt_types::{PreparedKey, RuntimeKind, TaskSpec};
use std::sync::Arc;
use std::time::Duration;

pub type BuildSpecFn = Arc<dyn Fn(&PreparedKey) -> TaskSpec + Send + Sync>;

/// Whether this binary contains the engine that runs `kind`.
pub const fn available(kind: RuntimeKind) -> bool {
    match kind {
        RuntimeKind::Deno => cfg!(feature = "deno"),
        RuntimeKind::Wasm => cfg!(feature = "wasm"),
    }
}

/// Why a `kind` build or task is refused by a binary without its engine.
pub fn absent_reason(kind: RuntimeKind) -> String {
    let (name, feature) = match kind {
        RuntimeKind::Deno => ("deno", "deno"),
        RuntimeKind::Wasm => ("wasm", "wasm"),
    };
    format!("this rt binary was built without the {name} engine (cargo feature `{feature}`)")
}

// ---------------------------------------------------------------------------------------------
// Deno
// ---------------------------------------------------------------------------------------------

#[cfg(feature = "deno")]
pub use rt_exec_deno::{DenoLoader, DenoMigrationBridge, DenoPrepared};

#[cfg(feature = "deno")]
pub struct DenoRt {
    cfg: rt_exec_deno::DenoExecutorConfig,
    fp: u64,
}

#[cfg(feature = "deno")]
impl DenoRt {
    pub fn start(cfg: &Config, budget_bytes: u64, machines: u32) -> Self {
        let dcfg = rt_exec_deno::DenoExecutorConfig::from_config(cfg).with_budget(budget_bytes, machines);
        rt_exec_deno::init_v8_once(&dcfg);
        let fp = rt_exec_deno::engine_fingerprint(&dcfg.v8_flags);
        Self { cfg: dcfg, fp }
    }
    pub fn fp(&self) -> u64 {
        self.fp
    }
    pub fn v8_flags(&self) -> &[String] {
        &self.cfg.v8_flags
    }
    pub fn loader(&self, t2: Arc<T2Store>, build_spec: BuildSpecFn) -> DenoLoader {
        DenoLoader::new(t2, build_spec)
    }
    pub fn code_cache(&self) -> Option<Arc<dyn rt_build::CodeCacheProducer>> {
        Some(Arc::new(rt_exec_deno::V8CodeCacheProducer::new(self.fp)))
    }
    pub fn register(
        &self,
        sb: SchedulerBuilder,
        host: &HostServices,
        metrics: &Arc<Metrics>,
        warm: &Arc<WarmTargets>,
        bridge: &DenoMigrationBridge,
        cache: &Arc<PreparedCache<DenoLoader>>,
    ) -> SchedulerBuilder {
        let cfg = self.cfg.clone().with_warm_targets(warm.clone());
        let (host, metrics, bridge) = (host.clone(), metrics.clone(), bridge.clone());
        sb.executor(
            move || {
                rt_exec_deno::DenoExecutor::new(cfg.clone(), host.clone())
                    .with_metrics(metrics.clone())
                    .with_migration_bridge(bridge.clone())
            },
            cache.clone(),
            self.fp,
        )
    }
}

#[cfg(not(feature = "deno"))]
pub use absent_deno::*;

#[cfg(not(feature = "deno"))]
mod absent_deno {
    use super::*;
    use rt_types::{ServiceId, ServiceRef};

    pub struct DenoPrepared;

    pub struct DenoLoader(pub(super) BuildSpecFn);

    impl DenoLoader {
        pub fn new(_t2: Arc<T2Store>, build_spec: BuildSpecFn) -> Self {
            Self(build_spec)
        }
    }

    impl Loader for DenoLoader {
        type Value = DenoPrepared;
        fn load_t2(&self, _key: &PreparedKey) -> Result<Option<(DenoPrepared, u64)>, LoadError> {
            Err(LoadError::Corrupt(absent_reason(RuntimeKind::Deno)))
        }
        fn build_spec(&self, key: &PreparedKey) -> TaskSpec {
            (self.0)(key)
        }
        fn reload_cost_hint(&self, _key: &PreparedKey) -> Option<Duration> {
            None
        }
    }

    #[derive(Clone, Default)]
    pub struct DenoMigrationBridge;

    impl DenoMigrationBridge {
        pub fn is_warm(&self, _service: ServiceId) -> bool {
            false
        }
        pub fn expect_machines(&self, _n: usize) {}
        pub async fn prewarm(&self, _spec: TaskSpec, _p: Arc<DenoPrepared>, _n: usize) -> Result<(), String> {
            Err(absent_reason(RuntimeKind::Deno))
        }
        pub async fn migrate_out(&self, _service: ServiceRef) -> Result<Option<Vec<u8>>, String> {
            Err(absent_reason(RuntimeKind::Deno))
        }
        pub async fn migrate_in(&self, _service: ServiceRef, _state: Vec<u8>) -> Result<(), String> {
            Err(absent_reason(RuntimeKind::Deno))
        }
    }

    pub struct DenoRt;

    impl DenoRt {
        pub fn start(_cfg: &Config, _budget_bytes: u64, _machines: u32) -> Self {
            Self
        }
        pub fn fp(&self) -> u64 {
            0
        }
        pub fn loader(&self, _t2: Arc<T2Store>, build_spec: BuildSpecFn) -> DenoLoader {
            DenoLoader(build_spec)
        }
        pub fn code_cache(&self) -> Option<Arc<dyn rt_build::CodeCacheProducer>> {
            None
        }
        pub fn register(
            &self,
            sb: SchedulerBuilder,
            _host: &HostServices,
            _metrics: &Arc<Metrics>,
            _warm: &Arc<WarmTargets>,
            _bridge: &DenoMigrationBridge,
            _cache: &Arc<PreparedCache<DenoLoader>>,
        ) -> SchedulerBuilder {
            sb
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Wasm
// ---------------------------------------------------------------------------------------------

#[cfg(feature = "wasm")]
pub use rt_exec_wasm::WasmLoader;

#[cfg(feature = "wasm")]
pub struct WasmRt {
    engine: wasmtime::Engine,
    fp: u64,
    idle_slots: Arc<rt_exec_wasm::IdleSlots>,
    reuse_max_idle: usize,
    _ticker: rt_exec_wasm::EpochTicker,
}

#[cfg(feature = "wasm")]
impl WasmRt {
    pub fn start(cfg: &Config, knobs: &NodeKnobs, budget_bytes: u64, metrics: &Metrics) -> Result<Self, String> {
        const MIB: u64 = 1024 * 1024;
        let max_memory = u64::from(
            cfg.plans
                .values()
                .map(|p| p.limits_max.memory_mb)
                .max()
                .unwrap_or(128)
                .max(128),
        ) * MIB;
        let sizing = rt_exec_wasm::PoolSizing::from_budget(
            budget_bytes / 4,
            max_memory,
            knobs.wasm_linear_memory_keep_resident.value,
        )
        .with_warm_slots(knobs.wasm_max_unused_warm_slots.value);
        let engine = rt_exec_wasm::build_engine(&rt_exec_wasm::WasmEngineConfig {
            pool: sizing,
            fuel: cfg.wasm.fuel,
        })
        .map_err(|e| format!("wasmtime engine: {e:#}"))?;
        // Idle (reusable / warm) instances of all Machines hold at most half the pool's slots.
        let idle_slots = rt_exec_wasm::IdleSlots::for_pool(&sizing);
        let ticker = rt_exec_wasm::EpochTicker::spawn(engine.clone(), rt_exec_wasm::EPOCH_TICK);
        let fp = rt_exec_wasm::engine_fingerprint(&engine);
        rt_exec_wasm::publish_pool_slots(metrics, &sizing);
        Ok(Self {
            engine,
            fp,
            idle_slots,
            reuse_max_idle: cfg.wasm.reuse_max_idle as usize,
            _ticker: ticker,
        })
    }
    pub fn fp(&self) -> u64 {
        self.fp
    }
    pub fn loader(&self, t2: Arc<T2Store>, build_spec: BuildSpecFn) -> WasmLoader {
        WasmLoader::new(self.engine.clone(), t2, build_spec)
    }
    pub fn precompiler(&self) -> Option<Arc<dyn rt_build::ComponentPrecompiler>> {
        Some(Arc::new(rt_exec_wasm::WasmPrecompiler::new(
            self.engine.clone(),
            self.fp,
        )))
    }
    pub fn register(
        &self,
        sb: SchedulerBuilder,
        host: &HostServices,
        metrics: &Arc<Metrics>,
        warm: &Arc<WarmTargets>,
        cache: &Arc<PreparedCache<WasmLoader>>,
    ) -> SchedulerBuilder {
        let (engine, host, metrics, warm) = (self.engine.clone(), host.clone(), metrics.clone(), warm.clone());
        let (slots, reuse) = (self.idle_slots.clone(), self.reuse_max_idle);
        sb.executor(
            move || {
                rt_exec_wasm::WasmExecutor::new(engine.clone(), host.clone())
                    .with_reuse_max_idle(reuse)
                    .with_warm_targets(warm.clone())
                    .with_idle_slots(slots.clone())
                    .with_metrics(metrics.clone())
            },
            cache.clone(),
            self.fp,
        )
    }
}

#[cfg(not(feature = "wasm"))]
pub use absent_wasm::*;

#[cfg(not(feature = "wasm"))]
mod absent_wasm {
    use super::*;

    pub struct WasmPrepared;

    pub struct WasmLoader(BuildSpecFn);

    impl Loader for WasmLoader {
        type Value = WasmPrepared;
        fn load_t2(&self, _key: &PreparedKey) -> Result<Option<(WasmPrepared, u64)>, LoadError> {
            Err(LoadError::Corrupt(absent_reason(RuntimeKind::Wasm)))
        }
        fn build_spec(&self, key: &PreparedKey) -> TaskSpec {
            (self.0)(key)
        }
        fn reload_cost_hint(&self, _key: &PreparedKey) -> Option<Duration> {
            None
        }
    }

    pub struct WasmRt;

    impl WasmRt {
        pub fn start(
            _cfg: &Config,
            _knobs: &NodeKnobs,
            _budget_bytes: u64,
            _metrics: &Metrics,
        ) -> Result<Self, String> {
            Ok(Self)
        }
        pub fn fp(&self) -> u64 {
            0
        }
        pub fn loader(&self, _t2: Arc<T2Store>, build_spec: BuildSpecFn) -> WasmLoader {
            WasmLoader(build_spec)
        }
        pub fn precompiler(&self) -> Option<Arc<dyn rt_build::ComponentPrecompiler>> {
            None
        }
        pub fn register(
            &self,
            sb: SchedulerBuilder,
            _host: &HostServices,
            _metrics: &Arc<Metrics>,
            _warm: &Arc<WarmTargets>,
            _cache: &Arc<PreparedCache<WasmLoader>>,
        ) -> SchedulerBuilder {
            sb
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Operator limits (`/v1/node/engines`)
// ---------------------------------------------------------------------------------------------

/// Enforces `rt_api::engine_policy` policies on the scheduler.
pub struct SchedulerEnforcer {
    pub scheduler: rt_sched::Scheduler,
}

impl rt_api::engine_policy::EngineEnforcer for SchedulerEnforcer {
    fn host_cores(&self) -> f64 {
        std::thread::available_parallelism().map_or(1, |n| n.get()) as f64
    }
    fn available(&self, engine: RuntimeKind) -> bool {
        available(engine)
    }
    fn inflight(&self, engine: RuntimeKind) -> u32 {
        self.scheduler.engine_inflight(engine)
    }
    fn apply(&self, engine: RuntimeKind, p: rt_api::engine_policy::EnginePolicy) -> Result<(), String> {
        self.scheduler.set_engine_policy(
            engine,
            rt_sched::EnginePolicy {
                enabled: p.enabled,
                cpu_cores: p.cpu_cores,
            },
        );
        Ok(())
    }
}
