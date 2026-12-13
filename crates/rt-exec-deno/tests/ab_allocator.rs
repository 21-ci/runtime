//! ArrayBuffer backing stores must come from the process allocator (MiMalloc in `rt`), not libc
//! malloc: glibc arenas kept ~4 GiB of freed buffers resident after a deno burst. Own test binary
//! so the counting `#[global_allocator]` sees exactly this process's allocations.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use deno_core::v8;
use rt_exec_deno::memory::{array_buffer_allocator, MemAccount};
use rt_exec_deno::{init_v8_once, DenoExecutorConfig};

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        LIVE.fetch_add(l.size(), Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        LIVE.fetch_add(l.size(), Relaxed);
        unsafe { System.alloc_zeroed(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size(), Relaxed);
        unsafe { System.dealloc(p, l) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

const MIB: usize = 1024 * 1024;

#[test]
fn array_buffers_use_the_process_allocator_and_keep_accounting() {
    init_v8_once(&DenoExecutorConfig::default());
    let account = MemAccount::new(None, 0);
    let isolate =
        &mut v8::Isolate::new(v8::CreateParams::default().array_buffer_allocator(array_buffer_allocator(&account)));
    let buffered_before = account.buffer_bytes();
    let live_before = LIVE.load(Relaxed);
    {
        let store = v8::ArrayBuffer::new_backing_store(isolate, 32 * MIB);
        let grew = LIVE.load(Relaxed) - live_before;
        assert!(
            grew >= 32 * MIB,
            "backing store bypassed the global allocator (+{grew} B)"
        );
        assert_eq!(account.buffer_bytes() - buffered_before, 32 * MIB as u64);
        assert!(store.data().is_some());
        drop(store);
    }
    assert!(LIVE.load(Relaxed) < live_before + 32 * MIB, "backing store not freed");
    assert_eq!(account.buffer_bytes(), buffered_before, "release not accounted");
}
