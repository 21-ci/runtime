//! The shared `wasmtime::Engine`.
//!
//! One engine for the whole process: component model, epoch interruption (time slice +
//! kill), optional fuel, the pooling allocator **sized from the memory budget** (never a fixed
//! 8192 — WSM-09), threads/shared-memory disabled (no in-guest timers via racing threads).
//!
//! Pool dimensions (WSM-17): `slots` component instances / memories, `slots` async stacks
//! (every running task holds one slot and at most one stack; wasmtime's default is a fixed 1000),
//! and per profile how much stays warm after release: `max_unused_warm_slots` (slots kept affine
//! to their module, so the next instance of that module skips the memory-image remap) and
//! `linear_memory_keep_resident` (bytes zeroed in place instead of decommitted).

use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use wasmtime::{Config, Engine, InstanceAllocationStrategy, OptLevel, PoolingAllocationConfig};

/// Virtual address space one slot's linear memory reserves: wasmtime's 4 GiB reservation (bounds
/// checks elided by guard pages) plus its 32 MiB guard region, both set explicitly in
/// [`build_engine`].
pub const SLOT_VA_BYTES: u64 = MEMORY_RESERVATION + MEMORY_GUARD;
const MEMORY_RESERVATION: u64 = 4 << 30;
const MEMORY_GUARD: u64 = 32 << 20;
/// Address space the pool of one node may reserve (~1 TiB): several nodes, or test harnesses
/// running dozens of nodes in one process, must fit the 128 TiB user address space.
pub const POOL_VA_LIMIT: u64 = 1 << 40;
/// Upper bound on pool slots regardless of budget: what fits [`POOL_VA_LIMIT`] (254).
pub const MAX_POOL_SLOTS: u64 = POOL_VA_LIMIT / SLOT_VA_BYTES;

/// Resident memory one pool slot is budgeted for: a small instance's state plus what stays
/// resident after release. A slot only reserves *address space* for the plan-maximum memory;
/// what a running instance actually grows is charged to its task's memory reservation
/// (`GovernorLimiter`), so memory admission, not the slot count, protects the node.
pub const SLOT_FOOTPRINT_BYTES: u64 = 8 * 1024 * 1024;

/// Core instances / tables one pool slot may hold: a component is several core instances (the
/// guest module plus `wit-component` shim and fixup modules) and each module brings its own
/// table, but only the guest owns a linear memory, so memories alone bound the concurrency.
const CORE_PER_SLOT: u32 = 8;
/// Elements one table may hold (funcref tables of JS/Python components need tens of thousands).
pub const MAX_TABLE_ELEMENTS: usize = 100_000;

/// Epoch ticker period (1 ms).
pub const EPOCH_TICK: Duration = Duration::from_millis(1);

/// Pooling allocator dimensions derived from the budget.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolSizing {
    /// `wasm_budget / per-slot footprint`, clamped to `1..=MAX_POOL_SLOTS`; the footprint is
    /// [`SLOT_FOOTPRINT_BYTES`] (or `keep_resident` if larger), at most the plan maximum.
    pub slots: u32,
    /// Plan-maximum linear memory per instance, bytes.
    pub max_memory_bytes: usize,
    /// Bytes of linear memory kept resident on slot release
    /// (`wasm.linear_memory_keep_resident`: 0 / 1 MiB / 8 MiB by profile).
    pub keep_resident: usize,
    /// Released slots kept affine to their module (`wasm.max_unused_warm_slots`: 0 / 100 / 1000
    /// by profile), at most `slots`.
    pub max_unused_warm_slots: u32,
}

/// wasmtime's own `max_unused_warm_slots` default, used until a profile value is applied.
const DEFAULT_WARM_SLOTS: u32 = 100;

impl PoolSizing {
    pub fn from_budget(wasm_budget_bytes: u64, max_memory_bytes: u64, keep_resident: u64) -> Self {
        let per = SLOT_FOOTPRINT_BYTES
            .max(keep_resident)
            .min(max_memory_bytes)
            .max(1);
        let slots = (wasm_budget_bytes / per).clamp(1, MAX_POOL_SLOTS) as u32;
        Self {
            slots,
            max_memory_bytes: max_memory_bytes as usize,
            keep_resident: keep_resident as usize,
            max_unused_warm_slots: DEFAULT_WARM_SLOTS.min(slots),
        }
    }

    /// Apply the `wasm.max_unused_warm_slots` knob (capped at the slot count).
    pub fn with_warm_slots(mut self, n: u32) -> Self {
        self.max_unused_warm_slots = n.min(self.slots);
        self
    }

    /// Async (fiber) stacks: one per slot.
    pub fn total_stacks(&self) -> u32 {
        self.slots
    }
}

#[derive(Clone, Debug)]
pub struct WasmEngineConfig {
    pub pool: PoolSizing,
    /// `wasm.fuel`: deterministic instruction-count backstop next to epoch limits.
    pub fuel: bool,
}

/// Report the pool size on the `rt_wasm_pool_slots` gauge (WSM-09). Called once at startup, right
/// after the engine is built from `sizing`.
pub fn publish_pool_slots(metrics: &rt_obs::Metrics, sizing: &PoolSizing) {
    metrics.wasm_pool_slots.set(i64::from(sizing.slots));
}

/// Create the engine.
pub fn build_engine(cfg: &WasmEngineConfig) -> wasmtime::Result<Engine> {
    let mut c = Config::new();
    c.wasm_component_model(true);
    c.cranelift_opt_level(OptLevel::Speed);
    c.epoch_interruption(true);
    c.consume_fuel(cfg.fuel);
    c.wasm_threads(false);

    let mut pool = PoolingAllocationConfig::default();
    pool.total_component_instances(cfg.pool.slots);
    pool.total_core_instances(cfg.pool.slots.saturating_mul(CORE_PER_SLOT));
    pool.total_memories(cfg.pool.slots);
    pool.total_tables(cfg.pool.slots.saturating_mul(CORE_PER_SLOT));
    // SECURITY.md "WASM sandbox": a table holds at most this many elements (WLOAD-005).
    pool.table_elements(MAX_TABLE_ELEMENTS);
    pool.max_memory_size(cfg.pool.max_memory_bytes);
    c.memory_reservation(MEMORY_RESERVATION);
    c.memory_guard_size(MEMORY_GUARD);
    pool.linear_memory_keep_resident(cfg.pool.keep_resident);
    pool.max_unused_warm_slots(cfg.pool.max_unused_warm_slots.min(cfg.pool.slots));
    pool.total_stacks(cfg.pool.total_stacks());
    c.allocation_strategy(InstanceAllocationStrategy::Pooling(pool));

    let engine = Engine::new(&c).map_err(|e| {
        e.context(format!(
            "pooling allocator: {} slots x {} MiB of address space",
            cfg.pool.slots,
            SLOT_VA_BYTES >> 20
        ))
    })?;
    let mut entries = admissions().lock();
    entries.retain(|(weak, _)| weak.upgrade().is_some());
    entries.push((
        engine.weak(),
        Arc::new(tokio::sync::Semaphore::new(cfg.pool.slots as usize)),
    ));
    Ok(engine)
}

type Admission = (wasmtime::EngineWeak, Arc<tokio::sync::Semaphore>);

fn admissions() -> &'static parking_lot::Mutex<Vec<Admission>> {
    static ADMISSIONS: std::sync::LazyLock<parking_lot::Mutex<Vec<Admission>>> =
        std::sync::LazyLock::new(Default::default);
    &ADMISSIONS
}

/// Shared by every executor using this engine, not by individual Machines.
pub(crate) fn admission(engine: &Engine) -> Option<Arc<tokio::sync::Semaphore>> {
    let mut entries = admissions().lock();
    entries.retain(|(weak, _)| weak.upgrade().is_some());
    entries.iter().find_map(|(weak, semaphore)| {
        weak.upgrade()
            .filter(|registered| Engine::same(registered, engine))
            .map(|_| semaphore.clone())
    })
}

/// FNV-1a as a `Hasher` (stable across runs and Rust versions, unlike `DefaultHasher`).
struct Fnv(u64);

impl Hasher for Fnv {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        for b in bytes {
            self.0 ^= u64::from(*b);
            self.0 = self.0.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
}

/// Fingerprint of the compiled-code compatibility of `engine` (wasmtime version + settings).
/// Part of every `PreparedKey`; a runtime upgrade changes it and rebuilds lazily from T3.
pub fn engine_fingerprint(engine: &Engine) -> u64 {
    let mut h = Fnv(0xcbf2_9ce4_8422_2325);
    engine.precompile_compatibility_hash().hash(&mut h);
    h.finish()
}

/// Background thread incrementing the engine epoch every [`EPOCH_TICK`].
pub struct EpochTicker {
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl EpochTicker {
    pub fn spawn(engine: Engine, tick: Duration) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let handle = std::thread::Builder::new()
            .name("rt-wasm-epoch".into())
            .spawn(move || {
                while !flag.load(Ordering::Relaxed) {
                    std::thread::sleep(tick);
                    engine.increment_epoch();
                }
            })
            .expect("spawn epoch ticker thread");
        Self {
            stop,
            handle: Some(handle),
        }
    }
}

impl Drop for EpochTicker {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}
