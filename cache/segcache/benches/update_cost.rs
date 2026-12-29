//! Cost of SET, INCR, ADD and APPEND on one thread, printed as ns per
//! operation.
//!
//! Run with: cargo bench -p segcache --bench update_cost
//!
//! Not criterion: one run prints one line per operation, so runs of two
//! builds can be interleaved and compared, as the read-modify-write fix
//! (CRUCIBLE-52) was measured.

use cache_core::Cache;
use segcache::SegCache;
use std::hint::black_box;
use std::time::{Duration, Instant};

const TTL: Option<Duration> = Some(Duration::from_secs(3600));
const ITERS: usize = 400_000;

fn bench(name: &str, mut op: impl FnMut()) {
    for _ in 0..ITERS / 10 {
        op();
    }
    let start = Instant::now();
    for _ in 0..ITERS {
        op();
    }
    let elapsed = start.elapsed();
    println!(
        "{name} {:.1} ns/op",
        elapsed.as_nanos() as f64 / ITERS as f64
    );
}

fn main() {
    let cache = SegCache::builder()
        .heap_size(256 * 1024 * 1024)
        .hashtable_power(16)
        .build()
        .unwrap();
    let value = [0xABu8; 64];

    // SET of one key: each write supersedes the last.
    bench("set", || {
        Cache::set(&cache, black_box(b"set-key"), &value, TTL).unwrap();
    });

    // INCR of a present counter.
    Cache::set(&cache, b"incr-key", b"0", TTL).unwrap();
    bench("incr", || {
        cache
            .increment(black_box(b"incr-key"), 1, Some(0), TTL)
            .unwrap();
    });

    // ADD of an absent key; the DELETE that makes it absent is in the time.
    bench("add-absent", || {
        Cache::add(&cache, black_box(b"add-key"), &value, TTL).unwrap();
        black_box(cache.delete(b"add-key"));
    });

    // ADD of a present key, which is refused.
    Cache::set(&cache, b"present", &value, TTL).unwrap();
    bench("add-present", || {
        assert!(Cache::add(&cache, black_box(b"present"), &value, TTL).is_err());
    });

    // APPEND of one byte to a fresh one-byte value; the SET that resets it
    // is in the time.
    bench("set+append", || {
        Cache::set(&cache, b"append-key", b"x", TTL).unwrap();
        cache.append(black_box(b"append-key"), b"y").unwrap();
    });
}
