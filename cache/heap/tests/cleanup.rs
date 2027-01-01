//! Concurrent writes of a few keys leave nothing behind: once every key is
//! deleted and the cache flushed, no item and no byte is still counted.
//!
//! A write that loses a race (a CAS whose entry changed, an ADD that finds
//! the key, a duplicate entry a concurrent write removes) must free what it
//! allocated. This runs enough of them that one that does not shows here.

use cache_core::{Cache, HashCache};
use heap_cache::{EvictionPolicy, HeapCache};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

const THREADS: usize = 8;
const OPS: usize = 100_000;
const KEYS: u64 = 4;
const TTL: Option<Duration> = Some(Duration::from_secs(3600));

fn run(policy: EvictionPolicy) {
    let cache = HeapCache::builder()
        .memory_limit(64 * 1024 * 1024)
        .hashtable_power(16)
        .eviction_policy(policy)
        .data_structures(true)
        .build()
        .unwrap();
    let lost_cas = AtomicUsize::new(0);
    std::thread::scope(|s| {
        for t in 0..THREADS {
            let (cache, lost_cas) = (&cache, &lost_cas);
            s.spawn(move || {
                let mut rng = 0x9E37_79B9_7F4A_7C15u64 ^ (t as u64 + 1);
                for _ in 0..OPS {
                    rng ^= rng << 13;
                    rng ^= rng >> 7;
                    rng ^= rng << 17;
                    let key = format!("k{}", rng % KEYS).into_bytes();
                    let hash = format!("h{}", rng % KEYS).into_bytes();
                    // Results are not checked: a command can fail on a value
                    // another thread left (INCR of a string, APPEND of an
                    // absent key), and that is not what this test is about.
                    // CAS has three shares of 14: it is the command that
                    // most often loses a race.
                    match (rng >> 32) % 14 {
                        0 => {
                            let _ = cache.set(&key, b"1", TTL);
                        }
                        1 => {
                            let _ = cache.increment(&key, 1, Some(0), TTL);
                        }
                        2 => {
                            let _ = cache.decrement(&key, 1, Some(9), TTL);
                        }
                        3 => {
                            let _ = cache.append(&key, b"a");
                        }
                        4 => {
                            let _ = cache.prepend(&key, b"p");
                        }
                        5 | 12 | 13 => {
                            if let Some((_, token)) = cache.get_with_cas(&key) {
                                // Now and then let another thread write in
                                // between, so that CASs lose races also where
                                // the threads share few CPUs.
                                if (rng >> 40).is_multiple_of(64) {
                                    std::thread::yield_now();
                                }
                                if cache.cas(&key, b"2", TTL, token) == Ok(false) {
                                    lost_cas.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                        }
                        6 => {
                            let _ = cache.add(&key, b"3", TTL);
                        }
                        7 => {
                            cache.delete(&key);
                        }
                        8 => {
                            let _ = cache.hincrby(&hash, b"n", 1);
                        }
                        9 => {
                            let _ = cache.hset(&hash, b"f", b"v", TTL);
                        }
                        10 => {
                            let _ = cache.hsetnx(&hash, b"g", b"w", TTL);
                        }
                        _ => {
                            let _ = cache.hdel(&hash, &[b"f", b"g"]);
                        }
                    }
                }
            });
        }
    });
    let lost_cas = lost_cas.into_inner();
    assert!(
        lost_cas > 100,
        "{policy:?}: only {lost_cas} CASs lost a race; the test checks little"
    );

    // A duplicate entry left by a write that did not settle would still
    // be found after the DELETE. DELETE does not remove a hash on this
    // backend; the flush frees those.
    for i in 0..KEYS {
        let key = format!("k{i}");
        cache.delete(key.as_bytes());
        assert!(
            cache.get(key.as_bytes()).is_none(),
            "{policy:?}: {key} is still present after DELETE"
        );
    }
    cache.flush();
    assert_eq!(cache.len(), 0, "{policy:?}: items left after flush");
    assert_eq!(cache.bytes_used(), 0, "{policy:?}: bytes left after flush");
}

#[test]
fn concurrent_writes_leave_nothing_behind_s3fifo() {
    run(EvictionPolicy::S3Fifo);
}

#[test]
fn concurrent_writes_leave_nothing_behind_lfu() {
    run(EvictionPolicy::Lfu);
}

#[test]
fn concurrent_writes_leave_nothing_behind_random() {
    run(EvictionPolicy::Random);
}

/// INCR, APPEND, PREPEND and CAS store a new item; under S3-FIFO it must
/// enter the eviction queues, or once updated items fill the cache, nothing
/// can be evicted and SETs fail.
#[test]
fn updated_items_can_be_evicted_under_s3fifo() {
    let cache = HeapCache::builder()
        .memory_limit(1024 * 1024)
        .hashtable_power(12)
        .eviction_policy(EvictionPolicy::S3Fifo)
        .build()
        .unwrap();
    // Items of about 1 KB, twice as many as fit, each stored by one SET and
    // four APPENDs. Without the record, every item an APPEND stored is
    // in no queue, and once they fill the cache nothing can be evicted.
    for i in 0..2_000 {
        let key = format!("u{i}");
        let _ = cache.set(key.as_bytes(), b"0", TTL);
        for _ in 0..4 {
            let _ = cache.append(key.as_bytes(), &[b'a'; 250]);
        }
    }
    for i in 0..10_000 {
        cache
            .set(format!("s{i}").as_bytes(), &[b'v'; 1_000], TTL)
            .unwrap_or_else(|e| panic!("SET {i} failed: {e:?}"));
    }
}

/// Writes of one key from every thread. An update and a SET or ADD that
/// both publish an entry for the key leave a duplicate, which the settle of
/// one of them removes and frees.
#[test]
fn writes_of_one_key_leave_nothing_behind() {
    let cache = HeapCache::builder()
        .memory_limit(64 * 1024 * 1024)
        .hashtable_power(16)
        .build()
        .unwrap();
    std::thread::scope(|s| {
        for t in 0..THREADS {
            let cache = &cache;
            s.spawn(move || {
                for i in 0..OPS {
                    match (i + t) % 4 {
                        0 => {
                            let _ = cache.add(b"k", b"1", TTL);
                        }
                        1 => {
                            cache.delete(b"k");
                        }
                        2 => {
                            let _ = cache.increment(b"k", 1, None, TTL);
                        }
                        _ => {
                            if let Some((_, token)) = cache.get_with_cas(b"k") {
                                let _ = cache.cas(b"k", b"2", TTL, token);
                            }
                        }
                    }
                }
            });
        }
    });
    cache.delete(b"k");
    assert!(cache.get(b"k").is_none(), "k is still present after DELETE");
    cache.flush();
    assert_eq!(cache.len(), 0, "items left after flush");
    assert_eq!(cache.bytes_used(), 0, "bytes left after flush");
}
