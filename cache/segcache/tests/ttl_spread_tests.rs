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
        // at e98d6d8, before the fix, 12 of 1,976 succeeded in window 3.
        // With it, at c8dcf2f, 1,216 to 1,780 a window succeeded against
        // 1,384 to 1,672 failures with a disk tier, and 784 to 1,160
        // against 856 to 1,192 without one.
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

/// One RAM layer over an mmap disk tier with room to spare. A layer-0
/// eviction pass that finds nothing in RAM (every RAM segment is its TTL
/// bucket's only one) must not evict the disk tier, which still has free
/// segments: before, its sole segments went one per pass, and 75 of 3,000
/// keys were left (CRUCIBLE-138).
#[test]
fn a_disk_tier_with_room_is_not_emptied_by_sole_evictions_in_ram() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let cache = SegCacheBuilder::new()
        .heap_size(8 * MB)
        .segment_size(MB)
        .hashtable_power(16)
        .disk_tier(DiskTierConfig::new(dir.path().join("disk.dat"), 64 * MB))
        .build()
        .expect("build");
    let value = vec![b'v'; VALUE];
    const KEYS: usize = 3_000;
    for i in 0..KEYS {
        let key = format!("k{i:06}");
        // One key per TTL bucket in turn, so every segment is its bucket's
        // only one.
        let ttl = Duration::from_secs(2048 + 128 * (i % BUCKETS) as u64 + 64);
        cache
            .set(key.as_bytes(), &value, ttl)
            .unwrap_or_else(|e| panic!("SET {i}: {e:?}"));
    }
    let s = stats(&cache);
    let found = (0..KEYS)
        .filter(|i| cache.get(format!("k{i:06}").as_bytes()).is_some())
        .count();
    eprintln!("found {found} of {KEYS}: {s:?}");
    // A sole segment of the disk tier is evicted only for a demotion into
    // it that was refused for want of a segment, and each such eviction
    // answers one refusal: so at most one eviction per failed demotion.
    // Without that rule 2,933 evictions were counted against 0 failures.
    // Most runs count neither; a few count some of both (46 and 46 in one
    // of 56), from demotions the disk tier refused although 30 MB were
    // written into 64 MB. Why it refused them was not established.
    assert!(
        s.evictions <= s.demotion_failures,
        "{} evictions for {} failed demotions",
        s.evictions,
        s.demotion_failures
    );
    // 30 MB written into 8 MB of RAM and 64 MB of disk: 2,875 found in a
    // release run, 67 before the fix. Loose, as the relation above is the
    // test: the key count was not stable over runs.
    assert!(found >= KEYS / 10, "{found} of {KEYS} keys found");
}

/// A main cache that is not stuck keeps its hot items. Eight TTL ranges,
/// each with 50 hot keys of 10 KB (half a segment), fit the main cache one
/// segment a range with room to spare, and one-hit keys pass through the
/// small queue. Layer 1 has no free segment, but each range's segment has
/// room, so promotions succeed: evicting a sole segment for being full
/// lost hot items every pass, and the hot hit rate fell from 1.000 to
/// 0.979 (CRUCIBLE-138).
#[test]
fn a_main_cache_that_takes_promotions_keeps_its_hot_items() {
    const CLASSES: usize = 8;
    const PER: usize = 50;
    let cache = SegCacheBuilder::new()
        .heap_size(16 * MB)
        .segment_size(MB)
        .hashtable_power(16)
        .eviction_policy(EvictionPolicy::S3Fifo {
            small_queue_percent: 25,
            demotion_threshold: 1,
        })
        .build()
        .expect("build");
    let value = vec![b'v'; VALUE];
    let ttl = |i: usize| Duration::from_secs(2048 + 128 * (i % CLASSES) as u64 + 64);
    let hot = CLASSES * PER;
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    let mut rng = move || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    let mut scan = 0u64;
    const WINDOW: usize = 20_000;
    for w in 0..6 {
        let (mut hits, mut gets) = (0u64, 0u64);
        for _ in 0..WINDOW {
            if rng() % 10 == 0 {
                scan += 1;
                let _ = cache.set(format!("s{scan}").as_bytes(), &value, ttl(0));
            } else {
                let i = rng() as usize % hot;
                let key = format!("h{i}");
                gets += 1;
                if cache.get(key.as_bytes()).is_some() {
                    hits += 1;
                } else {
                    let _ = cache.set(key.as_bytes(), &value, ttl(i));
                }
            }
        }
        let rate = hits as f64 / gets as f64;
        eprintln!("window {w}: hot hit rate {rate:.4}");
        // The first windows bring the hot set in.
        if w >= 2 {
            assert!(rate > 0.995, "window {w}: hot hit rate {rate:.4}");
        }
    }
}

/// An io_uring tier of 256 segments and 16 write buffers, below a main
/// cache that promotes each key.
fn io_uring_cache(segments: usize, buffers: usize) -> SegCache {
    SegCacheBuilder::new()
        .heap_size(16 * MB)
        .segment_size(MB)
        .hashtable_power(16)
        .eviction_policy(EvictionPolicy::S3Fifo {
            small_queue_percent: 25,
            demotion_threshold: 1,
        })
        .io_uring_disk_tier(IoUringDiskTierConfig {
            segment_count: segments,
            block_size: 4096,
            promotion_threshold: 2,
            write_buffer_count: buffers,
            demotion_threshold: 0,
        })
        .build()
        .expect("build")
}

fn io_uring_layer(cache: &SegCache) -> (usize, &cache_core::IoUringDiskLayer) {
    (0..cache.layer_count())
        .find_map(|i| match cache.layer(i) {
            Some(segcache::CacheLayer::IoUringDisk(disk)) => Some((i, disk)),
            _ => None,
        })
        .expect("no io_uring disk layer")
}

/// A disk slower than the writes: each flush completes `lag` SETs after it
/// is queued, so every write buffer can be held by a flush in flight. A
/// demotion that then finds no buffer must not evict: the tier has free
/// segments, and the segments a strategy evicts are flushed and hold no
/// buffer. Before, each such refusal evicted, and with one TTL range and a
/// lag of 1,700 SETs, 173 segments in use became 17 (CRUCIBLE-138).
#[test]
fn a_slow_disk_does_not_empty_an_io_uring_tier_with_room() {
    const SEGMENTS: usize = 256;
    let value = vec![b'v'; VALUE];
    for lag in [1_000usize, 1_700, 3_200, usize::MAX / 2] {
        let cache = io_uring_cache(SEGMENTS, 16);
        let (index, disk) = io_uring_layer(&cache);
        let used = || SEGMENTS - cache.layer(index).unwrap().free_segment_count();
        let mut queue = std::collections::VecDeque::new();
        let mut most = 0;
        for i in 0..12_000usize {
            let key = format!("k{i}");
            let _ = cache.set(key.as_bytes(), &value, Duration::from_secs(30_000));
            for _ in 0..2 {
                let _ = cache.get(key.as_bytes());
            }
            for request in disk.take_flush_queue() {
                queue.push_back((i.saturating_add(lag), request.segment_id));
            }
            while queue.front().is_some_and(|&(due, _)| due <= i) {
                disk.complete_flush(queue.pop_front().unwrap().1);
            }
            most = most.max(used());
            assert!(
                used() == most,
                "lag {lag}, SET {i}: {} disk segments in use, down from {most}: {:?}",
                used(),
                stats(&cache)
            );
        }
        let s = stats(&cache);
        eprintln!("lag {lag}: {most} disk segments in use: {s:?}");
        assert!(most < SEGMENTS, "lag {lag}: the tier filled");
        assert_eq!(s.evictions, 0, "lag {lag}: evicted with free segments");
        for (_, id) in queue {
            disk.complete_flush(id);
        }
    }
}

/// More TTL ranges than write buffers: each buffer is held by a Live tail
/// that, written no more, is never flushed. A demotion that finds no buffer
/// seals the oldest tail and queues its flush, and the next goes on once it
/// completes. Nothing is evicted while the tier has free segments
/// (CRUCIBLE-138).
#[test]
fn more_ttl_ranges_than_write_buffers_keep_demoting_into_an_io_uring_tier() {
    const SEGMENTS: usize = 256;
    let cache = io_uring_cache(SEGMENTS, 8);
    let (index, disk) = io_uring_layer(&cache);
    let used = || SEGMENTS - cache.layer(index).unwrap().free_segment_count();
    let value = vec![b'v'; VALUE];
    let mut windows = Vec::new();
    let mut most = 0;
    for i in 0..12_000usize {
        let key = format!("k{i}");
        let ttl = Duration::from_secs(2048 + 128 * (i % 40) as u64 + 64);
        let _ = cache.set(key.as_bytes(), &value, ttl);
        for _ in 0..2 {
            let _ = cache.get(key.as_bytes());
        }
        for request in disk.take_flush_queue() {
            disk.complete_flush(request.segment_id);
        }
        most = most.max(used());
        assert!(
            used() == most,
            "SET {i}: {} disk segments in use, down from {most}",
            used()
        );
        if (i + 1) % 2_000 == 0 {
            windows.push(used());
        }
    }
    eprintln!(
        "disk segments in use by window: {windows:?}: {:?}",
        stats(&cache)
    );
    assert!(most < SEGMENTS, "the tier filled");
    assert_eq!(stats(&cache).evictions, 0, "evicted with free segments");
    // The demotions into the disk tier go on: its segments in use grow in
    // every window. Before, the first window's 8 buffers stayed held.
    for (w, pair) in windows.windows(2).enumerate() {
        assert!(
            pair[1] > pair[0],
            "window {}: no new disk segment: {windows:?}",
            w + 2
        );
    }
}
