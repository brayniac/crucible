//! Writers that run out of free slabs together evict no more than they need,
//! and `memory_used` counts only slabs that hold items.

use cache_core::Cache;
use slab_cache::SlabCache;
use std::sync::Barrier;
use std::time::Duration;

const TTL: Option<Duration> = Some(Duration::from_secs(3600));
const SLAB: usize = 1024 * 1024;
const SLABS: usize = 10;
const WRITERS: usize = 8;
/// Slots per slab of the smallest (64-byte) class.
const SLOTS_PER_SLAB: usize = SLAB / 64;
/// Items written: fewer than the `SLABS * SLOTS_PER_SLAB` slots there are.
const ITEMS: usize = 160_000;

fn key(i: usize) -> String {
    format!("k{i:07}")
}

/// Value filling a 64-byte slot with an 8-byte key and 8-byte header.
const VALUE: [u8; 48] = [b'v'; 48];

/// Write `ITEMS` items from `WRITERS` threads into a cache that has room for
/// all of them, and return the cache.
fn fill_from_writers() -> SlabCache {
    let cache = SlabCache::builder()
        .heap_size(SLABS * SLAB)
        .slab_size(SLAB)
        .hashtable_power(18)
        .build()
        .unwrap();
    let start = Barrier::new(WRITERS);
    std::thread::scope(|s| {
        for t in 0..WRITERS {
            let (cache, start) = (&cache, &start);
            s.spawn(move || {
                start.wait();
                for i in (t..ITEMS).step_by(WRITERS) {
                    cache.set(key(i).as_bytes(), &VALUE, TTL).unwrap();
                }
            });
        }
    });
    cache
}

/// Every slab added is needed: one slab's 16,384 slots hold the next
/// 16,384 items of all eight writers. A writer that finds the pool empty
/// while another is still adding the last slab, or while another is
/// evicting, must not evict a slab of its own.
#[test]
fn writers_that_fill_the_pool_together_evict_nothing_while_items_fit() {
    const { assert!(ITEMS <= SLABS * SLOTS_PER_SLAB) };
    for run in 0..5 {
        let cache = fill_from_writers();
        let lost = (0..ITEMS)
            .filter(|&i| cache.get(key(i).as_bytes()).is_none())
            .count();
        assert_eq!(
            (cache.slabs_evicted(), lost),
            (0, 0),
            "run {run}: (slabs evicted, items lost) of {ITEMS} items in {} slots",
            SLABS * SLOTS_PER_SLAB
        );
    }
}

/// Once the pool is empty, the writers evict about one slab per slab of
/// items they store. Writers that find the class full at the same moment
/// each evict a slab, so up to one slab per writer goes early: evictions are
/// not serialized, which would cap SET throughput at one thread's eviction
/// rate.
#[test]
fn writers_past_the_pool_evict_one_slab_per_slab_of_items() {
    let cache = fill_from_writers();
    // Twice as many items again, so about 20 slabs' worth must be evicted.
    let start = Barrier::new(WRITERS);
    std::thread::scope(|s| {
        for t in 0..WRITERS {
            let (cache, start) = (&cache, &start);
            s.spawn(move || {
                start.wait();
                for i in (ITEMS + t..3 * ITEMS).step_by(WRITERS) {
                    cache.set(key(i).as_bytes(), &VALUE, TTL).unwrap();
                }
            });
        }
    });
    let needed = (3 * ITEMS).div_ceil(SLOTS_PER_SLAB) as u64 - SLABS as u64;
    let evicted = cache.slabs_evicted();
    assert!(
        (needed..=needed + WRITERS as u64).contains(&evicted),
        "{evicted} slabs evicted, where {needed} make room"
    );
}

/// `memory_used` counts the slabs that hold items, so it never exceeds
/// `memory_limit`, however often slabs are evicted and reused.
#[test]
fn memory_used_stays_within_the_limit_as_slabs_turn_over() {
    let cache = SlabCache::builder()
        .heap_size(SLAB)
        .slab_size(SLAB)
        .hashtable_power(12)
        .build()
        .unwrap();
    let value = vec![b'v'; 7000];
    for i in 0..5000 {
        cache.set(key(i).as_bytes(), &value, TTL).unwrap();
        assert!(
            cache.memory_used() <= cache.memory_limit(),
            "after {} SETs memory_used is {} of a {} limit",
            i + 1,
            cache.memory_used(),
            cache.memory_limit()
        );
    }
    assert_eq!(cache.memory_used(), SLAB);
    assert!(cache.slabs_evicted() > 0);

    // A slab of a second class has to evict the first.
    cache.set(b"small", b"v", TTL).unwrap();
    assert_eq!(cache.memory_used(), SLAB);

    // A flush frees the items but leaves the slabs in their classes.
    cache.flush();
    assert_eq!(cache.memory_used(), SLAB);
    cache.reset();
    assert_eq!(cache.memory_used(), 0);
}
