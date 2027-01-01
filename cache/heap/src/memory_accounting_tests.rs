//! `bytes_used` against what hashes, lists and sets allocate.
//!
//! The crate's unit tests run under an allocator that, on a thread that asks
//! it to, keeps the sum of its live allocations as [`alloc_bytes`] sizes
//! them. A collection write on that thread then changes `bytes_used` by
//! exactly as much as it changes that sum: every allocation a collection
//! makes, of its key, its container and its elements, is counted, and every
//! free takes back what was counted. The model of the allocator's size
//! classes is checked in `alloc_size.rs`, and against the resident memory of
//! a process by the `collection_memory` example.

use crate::alloc_size::alloc_bytes;
use crate::{EvictionPolicy, HeapCache};
use cache_core::{Cache, HashCache, ListCache, SetCache};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

/// The system allocator, counting on threads that ask it to.
struct Counting;

thread_local! {
    /// Whether this thread's allocations are counted.
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    /// This thread's live counted allocations, as `alloc_bytes` sizes them.
    /// Signed: a thread may free what another allocated.
    static LIVE: Cell<isize> = const { Cell::new(0) };
}

fn count(size: usize, sign: isize) {
    let _ = COUNTING.try_with(|counting| {
        if counting.get() {
            let _ = LIVE.try_with(|live| live.set(live.get() + sign * alloc_bytes(size) as isize));
        }
    });
}

// SAFETY: forwards every call to `System`, and only adds to thread-locals
// with const initializers, which do not allocate.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size(), 1);
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count(layout.size(), 1);
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        count(layout.size(), -1);
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count(layout.size(), -1);
        count(new_size, 1);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// The change of this thread's live allocations while `f` runs.
fn allocated_by(f: impl FnOnce()) -> isize {
    COUNTING.with(|c| c.set(true));
    let before = LIVE.with(Cell::get);
    f();
    let after = LIVE.with(Cell::get);
    COUNTING.with(|c| c.set(false));
    after - before
}

fn cache() -> HeapCache {
    HeapCache::builder()
        .memory_limit(64 * 1024 * 1024)
        .hashtable_power(8)
        // LFU keeps no queue that a create would grow.
        .eviction_policy(EvictionPolicy::Lfu)
        .data_structures(true)
        .build()
        .unwrap()
}

/// Run `op` on `cache` and check that `bytes_used` changes by exactly what
/// it leaves allocated.
#[track_caller]
fn exact(cache: &HeapCache, what: &str, op: impl FnOnce(&HeapCache)) {
    let counted_before = cache.bytes_used() as isize;
    let allocated = allocated_by(|| op(cache));
    let counted = cache.bytes_used() as isize - counted_before;
    assert_eq!(counted, allocated, "{what}: counted vs allocated");
}

fn element(i: usize, len: usize) -> Vec<u8> {
    let mut e = format!("{i:x}").into_bytes();
    e.resize(len, b'.');
    e
}

/// Element lengths from none (a `Box` of no bytes allocates nothing) to
/// past a size class's bound.
const LENGTHS: [usize; 6] = [0, 1, 8, 24, 100, 300];

#[test]
fn hash_writes_count_what_they_allocate() {
    for &len in &LENGTHS {
        let cache = cache();
        for n in [1usize, 10, 100] {
            let key = format!("hash:{n}");
            let key = key.as_bytes();
            exact(&cache, "hset", |c| {
                for i in 0..n {
                    c.hset(key, &element(i, len), &element(i, len), None)
                        .unwrap();
                }
            });
            exact(&cache, "hset over", |c| {
                c.hset(key, &element(0, len), &element(1, len + 30), None)
                    .unwrap();
            });
            exact(&cache, "hsetnx", |c| {
                c.hsetnx(key, &element(n, len), b"v", None).unwrap();
            });
            exact(&cache, "hincrby", |c| {
                c.hincrby(key, b"counter", 123_456_789).unwrap();
            });
            exact(&cache, "hmset", |c| {
                let fields: Vec<(Vec<u8>, Vec<u8>)> = (n..n + 20)
                    .map(|i| (element(i, len), element(i, len)))
                    .collect();
                let fields: Vec<(&[u8], &[u8])> = fields
                    .iter()
                    .map(|(f, v)| (f.as_slice(), v.as_slice()))
                    .collect();
                c.hmset(key, &fields, None).unwrap();
            });
            exact(&cache, "hdel", |c| {
                let f = element(0, len);
                c.hdel(key, &[&f]).unwrap();
            });
        }
        exact(&cache, "delete", |c| {
            for n in [1usize, 10, 100] {
                assert!(c.delete(format!("hash:{n}").as_bytes()));
            }
        });
        assert_eq!(cache.bytes_used(), 0, "len {len}");
    }
}

#[test]
fn list_writes_count_what_they_allocate() {
    for &len in &LENGTHS {
        let cache = cache();
        for n in [1usize, 10, 100] {
            let key = format!("list:{n}");
            let key = key.as_bytes();
            exact(&cache, "rpush", |c| {
                for i in 0..n {
                    c.rpush(key, &[&element(i, len)], None).unwrap();
                }
            });
            exact(&cache, "lpush many", |c| {
                let values: Vec<Vec<u8>> = (0..n).map(|i| element(i, len)).collect();
                let values: Vec<&[u8]> = values.iter().map(Vec::as_slice).collect();
                c.lpush(key, &values, None).unwrap();
            });
            exact(&cache, "lset", |c| {
                c.lset(key, 0, &element(7, len + 50)).unwrap();
            });
            exact(&cache, "lpop", |c| {
                c.lpop(key).unwrap();
            });
            exact(&cache, "rpop_count", |c| {
                c.rpop_count(key, n / 2).unwrap();
            });
            exact(&cache, "ltrim", |c| {
                c.ltrim(key, 1, -2).unwrap();
            });
        }
        exact(&cache, "delete", |c| {
            for n in [1usize, 10, 100] {
                c.delete(format!("list:{n}").as_bytes());
            }
        });
        assert_eq!(cache.bytes_used(), 0, "len {len}");
    }
}

#[test]
fn set_writes_count_what_they_allocate() {
    for &len in &LENGTHS {
        let cache = cache();
        for n in [1usize, 10, 100] {
            let key = format!("set:{n}");
            let key = key.as_bytes();
            exact(&cache, "sadd", |c| {
                for i in 0..n {
                    // Each member differs in its first bytes, and at length 0
                    // only one can be added.
                    c.sadd(key, &[&element(i, len)], None).unwrap();
                }
            });
            exact(&cache, "sadd many", |c| {
                let members: Vec<Vec<u8>> = (n..3 * n).map(|i| element(i, len)).collect();
                let members: Vec<&[u8]> = members.iter().map(Vec::as_slice).collect();
                c.sadd(key, &members, None).unwrap();
            });
            exact(&cache, "srem", |c| {
                let m = element(0, len);
                c.srem(key, &[&m]).unwrap();
            });
            exact(&cache, "spop", |c| {
                c.spop(key).unwrap();
            });
            exact(&cache, "spop_count", |c| {
                c.spop_count(key, n / 2).unwrap();
            });
        }
        exact(&cache, "delete", |c| {
            for n in [1usize, 10, 100] {
                c.delete(format!("set:{n}").as_bytes());
            }
        });
        assert_eq!(cache.bytes_used(), 0, "len {len}");
    }
}

/// Emptying a collection element by element, which frees it with its last
/// element, takes back every byte its writes counted.
#[test]
fn emptied_collections_leave_nothing_counted() {
    let cache = cache();
    for i in 0..40 {
        cache
            .hset(b"h", &element(i, 9), &element(i, 9), None)
            .unwrap();
    }
    for i in 0..40 {
        cache.hdel(b"h", &[&element(i, 9)]).unwrap();
    }
    assert_eq!(cache.bytes_used(), 0, "hash");
    for i in 0..40 {
        cache.rpush(b"l", &[&element(i, 9)], None).unwrap();
    }
    for _ in 0..40 {
        cache.lpop(b"l").unwrap();
    }
    assert_eq!(cache.bytes_used(), 0, "list");
    for i in 0..40 {
        cache.sadd(b"s", &[&element(i, 9)], None).unwrap();
    }
    for i in 0..40 {
        cache.srem(b"s", &[&element(i, 9)]).unwrap();
    }
    assert_eq!(cache.bytes_used(), 0, "set");
}

/// Removals from a hash or set leave tombstones in its table, where its
/// hasher's random seed puts them, and `HashMap::capacity()` falls with
/// them: the table is counted by the capacity it was allocated with, so a
/// delete after removals still takes back all of it. Many rounds, each
/// table with a seed of its own.
#[test]
fn removals_do_not_change_what_a_table_is_counted_as() {
    let cache = cache();
    for round in 0..50 {
        for i in 0..100 {
            let e = element(i, 9);
            cache.hset(b"h", &e, &e, None).unwrap();
            cache.sadd(b"s", &[&e], None).unwrap();
        }
        for i in (round % 3..100).step_by(3) {
            let e = element(i, 9);
            cache.hdel(b"h", &[&e]).unwrap();
            cache.srem(b"s", &[&e]).unwrap();
        }
        for i in 100..130 {
            let e = element(i, 9);
            cache.hset(b"h", &e, &e, None).unwrap();
            cache.sadd(b"s", &[&e], None).unwrap();
        }
        exact(&cache, "delete", |c| {
            assert!(c.delete(b"h"));
            assert!(c.delete(b"s"));
        });
        assert_eq!(cache.bytes_used(), 0, "round {round}");
    }
}

/// Threads writing to and removing from the same hashes, lists and sets,
/// and deleting them, leave nothing counted once every key is deleted:
/// whatever the order in which their writes, removals and frees land.
#[test]
fn concurrent_writes_and_deletes_leave_nothing_counted() {
    const THREADS: usize = 4;
    const KEYS: usize = 8;
    let cache = std::sync::Arc::new(cache());
    let handles: Vec<_> = (0..THREADS)
        .map(|t| {
            let cache = cache.clone();
            std::thread::spawn(move || {
                for round in 0..400 {
                    let key = format!("k{}", (round + t) % KEYS);
                    let k = key.as_bytes();
                    let e = element(round % 37 + t, 1 + round % 20);
                    // Each kind under keys of its own, so no write meets
                    // the wrong type.
                    let (h, l, s) = ([b"h", k].concat(), [b"l", k].concat(), [b"s", k].concat());
                    match round % 7 {
                        0..=2 => {
                            cache.hset(&h, &e, &e, None).unwrap();
                            cache.rpush(&l, &[&e, &e], None).unwrap();
                            cache.sadd(&s, &[&e], None).unwrap();
                        }
                        3 => {
                            cache.hdel(&h, &[&e]).unwrap();
                            cache.lpop(&l).unwrap();
                            cache.srem(&s, &[&e]).unwrap();
                        }
                        4 => {
                            cache.ltrim(&l, 1, -1).unwrap();
                            cache.spop(&s).unwrap();
                            let _ = cache.hincrby(&h, b"n", 1);
                        }
                        _ => {
                            cache.delete(&h);
                            cache.delete(&l);
                            cache.delete(&s);
                        }
                    }
                }
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }
    for i in 0..KEYS {
        let key = format!("k{i}");
        for prefix in [&b"h"[..], b"l", b"s"] {
            cache.delete(&[prefix, key.as_bytes()].concat());
        }
    }
    assert_eq!(cache.bytes_used(), 0);
}

/// An empty member is counted as no bytes, and is a member all the same.
#[test]
fn an_empty_member_is_added_and_removed() {
    let cache = cache();
    assert_eq!(cache.sadd(b"s", &[b"", b"a"], None), Ok(2));
    assert_eq!(cache.sadd(b"s", &[b""], None), Ok(0));
    assert_eq!(cache.srem(b"s", &[b""]), Ok(1));
    assert_eq!(cache.srem(b"s", &[b""]), Ok(0));
}

/// A free never takes back a container's growth before it is counted: the
/// count does not wrap below zero while writers and a DEL race.
#[test]
fn a_racing_free_never_wraps_the_count() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let cache = cache();
    let many: Vec<Vec<u8>> = (0..40).map(|i| element(i, 2)).collect();
    let many: Vec<&[u8]> = many.iter().map(Vec::as_slice).collect();
    let pair: Vec<(&[u8], &[u8])> = many.iter().map(|m| (*m, *m)).collect();
    type Write<'a> = &'a (dyn Fn(&HeapCache) + Sync);
    let writes: [(&str, Write); 3] = [
        ("rpush", &|c| drop(c.rpush(b"k", &many, None).unwrap())),
        ("sadd", &|c| drop(c.sadd(b"k", &many, None).unwrap())),
        ("hmset", &|c| drop(c.hmset(b"k", &pair, None).unwrap())),
    ];
    for (name, write) in writes {
        let stop = AtomicBool::new(false);
        let wrapped = std::thread::scope(|s| {
            s.spawn(|| {
                for _ in 0..20_000 {
                    write(&cache);
                }
                stop.store(true, Ordering::Relaxed);
            });
            s.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    cache.delete(b"k");
                }
            });
            let mut wrapped = None;
            while !stop.load(Ordering::Relaxed) {
                let used = cache.bytes_used();
                if used > 1 << 40 {
                    wrapped = Some(used);
                }
            }
            wrapped
        });
        assert_eq!(wrapped, None, "{name}: the count wrapped");
        cache.delete(b"k");
        assert_eq!(cache.bytes_used(), 0, "{name}");
    }
}
