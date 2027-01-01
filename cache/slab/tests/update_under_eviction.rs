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

/// An INCR that must evict while every slab has a reference held answers
/// `OutOfMemory`, and counts once they are released.
///
/// An eviction does not wait for a slab's references: a drain is abandoned
/// if one taken before it is still held after about 20 microseconds
/// (`DRAIN_WAIT`), and a write that finds every eviction abandoned gives up
/// after a few tries. A thread descheduled between taking a slab reference
/// and releasing it -- a writer filling a slot, a reader copying a value --
/// holds it for a whole time slice, as the `ValueRef`s here do. So no write in a full
/// cache is guaranteed to succeed under arbitrary scheduling; see
/// `increments_in_an_evicting_cache_count`.
#[test]
fn an_increment_while_every_slab_is_held_answers_out_of_memory() {
    let capacity = slab_capacity();
    let cache = cache(2);
    for i in 0..2 * capacity {
        cache.set(filler(i).as_bytes(), b"0", TTL).unwrap();
    }
    let held: Vec<_> = [0, capacity]
        .iter()
        .map(|&i| cache.get_value_ref(filler(i).as_bytes()).unwrap())
        .collect();
    assert_eq!(
        cache.increment(b"count0", 1, Some(0), TTL),
        Err(cache_core::CacheError::OutOfMemory)
    );
    drop(held);
    assert_eq!(cache.increment(b"count0", 1, Some(0), TTL), Ok(1));
}

/// Threads that SET other keys and INCR their own counter in a small cache,
/// so that slabs holding counters are evicted, or their eviction abandoned,
/// while the counters are being updated: each INCR returns the previous
/// value plus one, or 1 after the counter was evicted.
///
/// A SET or INCR may also answer `OutOfMemory`, when every eviction it
/// tries is abandoned (see
/// `an_increment_while_every_slab_is_held_answers_out_of_memory`). With
/// `max_oom`, at most that fraction of each (1 in `max_oom`) may, and no
/// other error is allowed; without it, any number may fail.
fn increments_in_an_evicting_cache_count(slabs: usize, max_oom: Option<usize>) {
    use cache_core::CacheError;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    const THREADS: usize = 8;
    const OPS: usize = 200_000;
    let cache = cache(slabs);
    let set_errors = AtomicUsize::new(0);
    let incr_errors = AtomicUsize::new(0);
    let wrong = AtomicUsize::new(0);
    // Errors other than `OutOfMemory`, as (operation, error).
    let other_errors = Mutex::new(Vec::new());
    std::thread::scope(|s| {
        for t in 0..THREADS {
            let (cache, set_errors, incr_errors, wrong, other_errors) =
                (&cache, &set_errors, &incr_errors, &wrong, &other_errors);
            s.spawn(move || {
                let other = |op: &'static str, e: CacheError| {
                    if e != CacheError::OutOfMemory {
                        other_errors.lock().unwrap().push((op, e));
                    }
                };
                let counter = format!("counter-{t}");
                let mut last = 0;
                for i in 0..OPS {
                    let key = format!("k-{t}-{i}");
                    if let Err(e) = cache.set(key.as_bytes(), b"1", TTL) {
                        set_errors.fetch_add(1, Ordering::Relaxed);
                        other("SET", e);
                    }
                    match cache.increment(counter.as_bytes(), 1, Some(0), TTL) {
                        Ok(value) => {
                            if value != last + 1 && value != 1 {
                                wrong.fetch_add(1, Ordering::Relaxed);
                            }
                            last = value;
                        }
                        Err(e) => {
                            incr_errors.fetch_add(1, Ordering::Relaxed);
                            other("INCR", e);
                        }
                    }
                }
            });
        }
    });
    let set_errors = set_errors.into_inner();
    let incr_errors = incr_errors.into_inner();
    let wrong = wrong.into_inner();
    let other_errors = other_errors.into_inner().unwrap();
    let message = format!(
        "{set_errors} SETs and {incr_errors} INCRs of {} each failed, {} not with \
         OutOfMemory: {:?}; {wrong} INCRs returned neither the previous value plus one nor 1",
        THREADS * OPS,
        other_errors.len(),
        &other_errors[..other_errors.len().min(8)],
    );
    assert_eq!(wrong, 0, "{message}");
    if let Some(max_oom) = max_oom {
        let limit = THREADS * OPS / max_oom;
        assert!(other_errors.is_empty(), "{message}");
        assert!(
            set_errors <= limit && incr_errors <= limit,
            "more than {limit} failed: {message}"
        );
    }
}

/// On a loaded machine a run occasionally has a burst of SETs and INCRs
/// that answer `OutOfMemory`, while threads holding slab references are off
/// the CPU (up to 15 of each seen, CRUCIBLE-81), never a wrong value. At
/// most 1 in 10,000 of each may. That is about a tenth of the ~1,500 writes
/// a run that evict, so this catches evictions that stop working, not a
/// small rise in abandoned ones.
#[test]
fn increments_in_an_evicting_cache_count_with_eight_slabs() {
    increments_in_an_evicting_cache_count(8, Some(10_000));
}

/// With fewer slabs, more evictions are abandoned. Before CRUCIBLE-53, an
/// INCR here returned an older value of its counter dozens of times a run.
///
/// Not checked: that no SET or INCR fails. Eight writers can hold a write
/// reference on each of the four slabs, so evictions are often abandoned,
/// and hundreds of stores a run return `OutOfMemory`, before this fix too.
#[test]
fn increments_in_an_evicting_cache_count_with_four_slabs() {
    increments_in_an_evicting_cache_count(4, None);
}
