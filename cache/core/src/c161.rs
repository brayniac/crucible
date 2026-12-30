//! CRUCIBLE-161 experiment probes and the A1 switch. Prototype only; not
//! for merge.
//!
//! Process-global counters so that layers without access to `CacheStats`
//! can count. They are meaningful for one cache per process, which is how
//! `cache-bench` runs.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// Items layer 0's eviction turned into ghosts.
pub static GHOSTED: AtomicU64 = AtomicU64::new(0);
/// Items layer 0's eviction discarded without a ghost or a demotion.
pub static L0_DISCARDED: AtomicU64 = AtomicU64::new(0);
/// Layer 0 segments evicted (with a demoter).
pub static L0_EVICTIONS: AtomicU64 = AtomicU64::new(0);
/// SETs the A1 cold-fill path wrote to layer 1.
pub static COLD_FILL_WRITES: AtomicU64 = AtomicU64::new(0);
/// Times the A1 cold-fill path closed.
pub static COLD_FILL_CLOSED: AtomicU64 = AtomicU64::new(0);

/// Whether the A1 arm is on (set once by the caller before traffic).
pub static A1_ENABLED: AtomicBool = AtomicBool::new(false);
/// Whether A1's cold-fill path is open: true from build until layer 1
/// first has no free segment beyond its spares, and again after a flush.
pub static COLD_FILL_OPEN: AtomicBool = AtomicBool::new(true);
/// Layer 1 free segments kept back as spares: A1 writes to layer 1 only
/// while it has more free segments than this.
pub static A1_SPARES: AtomicU64 = AtomicU64::new(4);

/// Live and ghost hashtable slots at the last census.
pub static LIVE_SLOTS: AtomicU64 = AtomicU64::new(0);
/// See [`LIVE_SLOTS`].
pub static GHOST_SLOTS: AtomicU64 = AtomicU64::new(0);

/// The counters, in declaration order.
pub fn snapshot() -> [u64; 5] {
    [
        GHOSTED.load(Ordering::Relaxed),
        L0_DISCARDED.load(Ordering::Relaxed),
        L0_EVICTIONS.load(Ordering::Relaxed),
        COLD_FILL_WRITES.load(Ordering::Relaxed),
        COLD_FILL_CLOSED.load(Ordering::Relaxed),
    ]
}
