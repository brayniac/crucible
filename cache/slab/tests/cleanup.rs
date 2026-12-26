//! Concurrent writes of a few keys leave nothing behind: once every key is
//! deleted and the cache flushed, no slab class counts an item or a byte.
//!
//! A write that loses a race (an update whose entry changed, an ADD that
//! finds the key, a duplicate entry a concurrent write removes) must retire
//! the item it wrote, and the winner must retire the item it replaced.

use cache_core::Cache;
use slab_cache::SlabCache;
use std::time::Duration;

const THREADS: usize = 8;
const OPS: usize = 100_000;
const KEYS: u64 = 4;
const TTL: Option<Duration> = Some(Duration::from_secs(3600));

fn counted(cache: &SlabCache) -> (u64, u64) {
    let mut items = 0;
    let mut bytes = 0;
    let mut class_id = 0u8;
    while let Some(stats) = cache.class_stats(class_id) {
        items += stats.item_count;
        bytes += stats.bytes_used;
        match class_id.checked_add(1) {
            Some(next) => class_id = next,
            None => break,
        }
    }
    (items, bytes)
}

#[test]
fn concurrent_writes_leave_nothing_behind() {
    let cache = SlabCache::builder()
        .heap_size(64 * 1024 * 1024)
        .hashtable_power(16)
        .build()
        .unwrap();
    std::thread::scope(|s| {
        for t in 0..THREADS {
            let cache = &cache;
            s.spawn(move || {
                let mut rng = 0x9E37_79B9_7F4A_7C15u64 ^ (t as u64 + 1);
                for _ in 0..OPS {
                    rng ^= rng << 13;
                    rng ^= rng >> 7;
                    rng ^= rng << 17;
                    let key = format!("k{}", rng % KEYS).into_bytes();
                    // Results are not checked: a command can fail on a value
                    // another thread left (INCR of a string, APPEND of an
                    // absent key), and that is not what this test is about.
                    match (rng >> 32) % 8 {
                        0 => {
                            let _ = cache.set(&key, b"1", TTL);
                        }
                        1 | 2 => {
                            let _ = cache.increment(&key, 1, Some(0), TTL);
                        }
                        3 => {
                            let _ = cache.decrement(&key, 1, Some(9), TTL);
                        }
                        4 => {
                            let _ = cache.append(&key, b"1");
                        }
                        5 => {
                            let _ = cache.prepend(&key, b"1");
                        }
                        6 => {
                            let _ = cache.add(&key, b"3", TTL);
                        }
                        _ => {
                            cache.delete(&key);
                        }
                    }
                }
            });
        }
    });

    for i in 0..KEYS {
        let key = format!("k{i}");
        cache.delete(key.as_bytes());
        assert!(
            cache.get(key.as_bytes()).is_none(),
            "{key} is still present after DELETE"
        );
    }
    cache.flush();
    assert_eq!(counted(&cache), (0, 0), "items and bytes left after flush");
}
