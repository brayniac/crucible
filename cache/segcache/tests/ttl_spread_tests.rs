//! A cache whose items are spread over more TTL buckets than its main
//! cache and disk tier have segments keeps evicting (CRUCIBLE-138).
//!
//! Every eviction strategy of a TTL layer, and the disk tiers' random-FIFO,
//! takes segments only from buckets holding two or more. When each segment
//! in use is the only one of a different bucket, none of them finds
//! anything. A full main cache then freed nothing: every promotion out of
//! the small queue was discarded and counted in `demotion_failures`,
//! nothing reached the disk tier, and its `evictions` counter froze. A full
//! disk tier in the same state refused every demotion into it.
//!
//! The TTLs here are spread on purpose. APPEND reaches the same state by
//! filing each appended item one TTL bucket lower (CRUCIBLE-131), and so
//! can any workload with many distinct TTLs.

use cache_core::CacheInternalStats;
use segcache::{
    Cache, DiskTierConfig, EvictionPolicy, IoUringDiskTierConfig, SegCache, SegCacheBuilder,
};
use std::time::Duration;

const MB: usize = 1024 * 1024;

/// More TTL buckets than the main cache and the disk tier have segments
/// between them.
const BUCKETS: usize = 64;

/// Consecutive keys that share a TTL: about one segment's worth, so the
/// test is not all eviction.
const RUN: usize = 100;

const VALUE: usize = 10_000;

/// A TTL in range 1 of the TTL buckets, which are 128 s wide there.
fn ttl(key: usize) -> Duration {
    let bucket = (key / RUN) % BUCKETS;
    Duration::from_secs(2048 + 128 * bucket as u64 + 64)
}

fn builder() -> SegCacheBuilder {
    SegCacheBuilder::new()
        .heap_size(8 * MB)
        .segment_size(MB)
        .hashtable_power(16)
        .eviction_policy(EvictionPolicy::S3Fifo {
            small_queue_percent: 25,
            demotion_threshold: 1,
        })
}

fn stats(cache: &SegCache) -> CacheInternalStats {
    cache.internal_stats().expect("stats")
}

/// SET `keys` keys, each read twice so the small queue promotes it, calling
/// `between` after each. Checks, once every tier has filled, that in each
/// later window the cache keeps demoting into the main cache and the disk
/// tier, keeps evicting from the last tier, and that the newest items are
/// readable.
fn run(name: &str, cache: &SegCache, mut between: impl FnMut()) {
    const WINDOW: usize = 2_000;
    const WINDOWS: usize = 8;
    let value = vec![b'v'; VALUE];
    let mut windows = Vec::new();
    for i in 0..WINDOW * WINDOWS {
        let key = format!("k{i:06}");
        cache
            .set(key.as_bytes(), &value, ttl(i))
            .unwrap_or_else(|e| panic!("{name}: SET {i}: {e:?}"));
        for _ in 0..2 {
            let _ = cache.get(key.as_bytes());
        }
        between();
        if (i + 1) % WINDOW == 0 {
            windows.push(stats(cache));
        }
    }

    // The first two windows fill the tiers: 24 MB against 40 MB written.
    for (w, pair) in windows.windows(2).enumerate().skip(2) {
        let (before, after) = (&pair[0], &pair[1]);
        let demotions = after.demotions - before.demotions;
        let failures = after.demotion_failures - before.demotion_failures;
        let evictions = after.evictions - before.evictions;
        eprintln!(
            "{name}: window {}: demotions {demotions} failures {failures} evictions {evictions}",
            w + 1
        );
        assert!(
            evictions > 0,
            "{name}: window {}: the last tier evicted nothing ({demotions} demotions, \
             {failures} failed)",
            w + 1
        );
        // Some demotions fail even so: the demoter does not evict in the
        // layer it writes to, and a small-queue segment holds items of
        // several TTL buckets, each needing a main-cache segment. Measured
        // at e98d6d8, before the fix, 12 of 1,976 succeeded in window 3,
        // and with it 1,592 to 2,360 a window, against 856 to 1,192
        // failures.
        assert!(
            2 * demotions > failures,
            "{name}: window {}: {failures} of {} demotions failed ({evictions} evictions)",
            w + 1,
            demotions + failures
        );
    }

    // The most recent keys are still cached.
    let total = WINDOW * WINDOWS;
    let recent = (total - 200..total)
        .filter(|i| cache.get(format!("k{i:06}").as_bytes()).is_some())
        .count();
    assert!(recent >= 150, "{name}: {recent} of the last 200 keys found");
}

/// With no disk tier the main cache is the last tier, and its own
/// evictions are the ones counted.
#[test]
fn a_main_cache_keeps_evicting_with_more_ttl_buckets_than_segments() {
    let cache = builder().build().expect("build");
    run("ram", &cache, || {});
}

#[test]
fn an_mmap_disk_tier_keeps_evicting_with_more_ttl_buckets_than_segments() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let cache = builder()
        .disk_tier(DiskTierConfig::new(dir.path().join("disk.dat"), 16 * MB))
        .build()
        .expect("build");
    run("mmap", &cache, || {});
}

#[test]
fn an_io_uring_disk_tier_keeps_evicting_with_more_ttl_buckets_than_segments() {
    let cache = builder()
        .io_uring_disk_tier(IoUringDiskTierConfig {
            segment_count: 16,
            block_size: 4096,
            promotion_threshold: 2,
            write_buffer_count: 32,
            demotion_threshold: 0,
        })
        .build()
        .expect("build");
    let disk = (0..cache.layer_count())
        .find_map(|i| match cache.layer(i) {
            Some(segcache::CacheLayer::IoUringDisk(disk)) => Some(disk),
            _ => None,
        })
        .expect("no io_uring disk layer");
    // The server submits each flush and completes it when the kernel does.
    run("io_uring", &cache, || {
        for request in disk.take_flush_queue() {
            disk.complete_flush(request.segment_id);
        }
    });
}
