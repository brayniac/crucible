//! A read-modify-write in a cache that must evict to store the new item
//! still stores it, including when the eviction takes the item updated.

use cache_core::Cache;
use slab_cache::SlabCache;
use std::time::Duration;

const TTL: Option<Duration> = Some(Duration::from_secs(3600));
const SLAB: usize = 64 * 1024;

fn cache(slabs: usize) -> SlabCache {
    SlabCache::builder()
        .heap_size(slabs * SLAB)
        .slab_size(SLAB)
        .hashtable_power(16)
        .build()
        .unwrap()
}

/// How many items with keys `f00000`... and 1-byte values one slab holds:
/// the number stored before the first is evicted.
fn slab_capacity() -> usize {
    let cache = cache(1);
    for i in 0.. {
        cache.set(filler(i).as_bytes(), b"0", TTL).unwrap();
        if cache.get(filler(0).as_bytes()).is_none() {
            return i;
        }
    }
    unreachable!()
}

fn filler(i: usize) -> String {
    format!("f{i:05}")
}

/// A one-slab cache holding `key` with `value` and as many other items as
/// fill the slab, so that the next store evicts the slab that holds `key`.
fn full_cache_with(key: &[u8], value: &[u8], capacity: usize) -> SlabCache {
    let cache = cache(1);
    cache.set(key, value, TTL).unwrap();
    for i in 0..capacity - 1 {
        cache.set(filler(i).as_bytes(), b"0", TTL).unwrap();
    }
    assert!(cache.get(key).is_some(), "the fill evicted {key:?}");
    cache
}

#[test]
fn an_increment_that_evicts_its_own_slab_counts() {
    let cache = full_cache_with(b"count0", b"7", slab_capacity());
    assert_eq!(cache.increment(b"count0", 1, Some(0), TTL), Ok(8));
    assert_eq!(cache.get(b"count0").unwrap().value(), b"8");
}

#[test]
fn a_decrement_that_evicts_its_own_slab_counts() {
    let cache = full_cache_with(b"count0", b"7", slab_capacity());
    assert_eq!(cache.decrement(b"count0", 1, None, TTL), Ok(6));
    assert_eq!(cache.get(b"count0").unwrap().value(), b"6");
}

#[test]
fn an_append_that_evicts_its_own_slab_stores() {
    let cache = full_cache_with(b"append", b"a", slab_capacity());
    assert_eq!(cache.append(b"append", b"b"), Ok(2));
    assert_eq!(cache.get(b"append").unwrap().value(), b"ab");
}

#[test]
fn a_prepend_that_evicts_its_own_slab_stores() {
    let cache = full_cache_with(b"prepnd", b"a", slab_capacity());
    assert_eq!(cache.prepend(b"prepnd", b"b"), Ok(2));
    assert_eq!(cache.get(b"prepnd").unwrap().value(), b"ba");
}

/// Threads that SET other keys and INCR their own counter in a small cache,
/// so that slabs holding counters are evicted while the counters are being
/// updated: no SET or INCR fails for want of memory.
///
/// Not checked: that each INCR returns the previous value plus one, or 1
/// after an eviction. About one run in ten returns an older value of the
/// counter, on the release as well (CRUCIBLE-53).
#[test]
fn increments_in_an_evicting_cache_never_run_out_of_memory() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    const THREADS: usize = 8;
    const OPS: usize = 200_000;
    let cache = cache(8);
    let set_errors = AtomicUsize::new(0);
    let incr_errors = AtomicUsize::new(0);
    std::thread::scope(|s| {
        for t in 0..THREADS {
            let (cache, set_errors, incr_errors) = (&cache, &set_errors, &incr_errors);
            s.spawn(move || {
                let counter = format!("counter-{t}");
                for i in 0..OPS {
                    let key = format!("k-{t}-{i}");
                    if cache.set(key.as_bytes(), b"1", TTL).is_err() {
                        set_errors.fetch_add(1, Ordering::Relaxed);
                    }
                    if cache
                        .increment(counter.as_bytes(), 1, Some(0), TTL)
                        .is_err()
                    {
                        incr_errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
        }
    });
    let set_errors = set_errors.into_inner();
    let incr_errors = incr_errors.into_inner();
    assert_eq!(
        (set_errors, incr_errors),
        (0, 0),
        "{set_errors} SETs and {incr_errors} INCRs failed"
    );
}
