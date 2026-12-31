//! Writes keep succeeding when every segment in use is the only segment of
//! its TTL bucket.
//!
//! Eviction strategies take segments only from buckets holding two or more,
//! and a SET at the free-segment threshold must evict before it writes. An
//! eight-segment heap with `merge` keeps four of its segments as spares, so
//! three TTL buckets with one segment each leave one free segment and
//! nothing an eviction strategy may take; the strategies that never merge
//! keep no spares, and get there at seven buckets.

use segcache::{Cache, CacheLayer, EvictionPolicy, MergeConfig, SegCache, SegCacheBuilder};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

const SEGMENT: usize = 1024 * 1024;

fn cache(segments: usize, policy: EvictionPolicy) -> SegCache {
    SegCacheBuilder::new()
        .heap_size(segments * SEGMENT)
        .segment_size(SEGMENT)
        .hashtable_power(16)
        .eviction_policy(policy)
        .build()
        .expect("build")
}

fn policies() -> Vec<(&'static str, EvictionPolicy)> {
    vec![
        ("randomfifo", EvictionPolicy::RandomFifo),
        ("random", EvictionPolicy::Random),
        ("fifo", EvictionPolicy::Fifo),
        ("cte", EvictionPolicy::Cte),
        ("merge", EvictionPolicy::Merge(MergeConfig::default())),
        (
            "s3fifo",
            EvictionPolicy::S3Fifo {
                small_queue_percent: 10,
                demotion_threshold: 1,
            },
        ),
    ]
}

fn ttl(bucket: u64) -> Option<Duration> {
    Some(Duration::from_secs(600 * (1 + bucket)))
}

fn evictions(cache: &SegCache) -> u64 {
    let stats = cache.internal_stats().expect("stats");
    stats.evictions + stats.hashtable_evictions
}

/// The reported sequence: flush, then SET one key, with TTLs and sizes from
/// a xorshift stream.
#[test]
fn flush_and_set_with_mixed_ttls_never_runs_out_of_memory() {
    for (name, policy) in policies() {
        let cache = cache(8, policy);
        let mut seed = 99u64;
        let mut failed = 0;
        for _ in 0..200 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            let ttl = [0, 60, 3600, u64::MAX][(seed % 4) as usize];
            let len = [1000, 70_000][((seed >> 8) % 2) as usize];
            cache.flush();
            if Cache::set(
                &cache,
                b"k",
                &vec![1u8; len],
                Some(Duration::from_secs(ttl)),
            )
            .is_err()
            {
                failed += 1;
            }
        }
        assert_eq!(failed, 0, "{name}: {failed} of 200 SETs failed");
    }
}

/// Without flush, small values only. An `n`-segment heap (n >= 8) used to
/// fail from `n - 5` buckets on; this runs up to 40 on 8, 16 and 32
/// segments.
#[test]
fn many_ttl_buckets_with_one_segment_each_do_not_stop_writes() {
    for (name, policy) in policies() {
        for segments in [8usize, 16, 32] {
            for buckets in [3u64, segments as u64 - 5, 40] {
                let cache = cache(segments, policy.clone());
                let mut failed = 0;
                for i in 0..200u64 {
                    let key = format!("k{i}");
                    if Cache::set(&cache, key.as_bytes(), &[1u8; 1000], ttl(i % buckets)).is_err() {
                        failed += 1;
                    }
                }
                assert_eq!(
                    failed, 0,
                    "{name}, {segments} segments, {buckets} buckets: {failed} of 200 SETs failed"
                );
            }
        }
    }
}

/// With as many buckets as the SET path may give segments, items that fit
/// their bucket's segment are all kept.
#[test]
fn items_that_fit_their_bucket_segment_are_kept() {
    for (name, policy) in policies() {
        if name == "s3fifo" {
            // Its admission queue is not organised by TTL.
            continue;
        }
        for segments in [8usize, 32] {
            let cache = cache(segments, policy.clone());
            let Some(CacheLayer::Ttl(layer)) = cache.layer(0) else {
                panic!("{name}: no TTL layer")
            };
            // All but the spares and the one segment kept free.
            let buckets = segments as u64 - u64::from(layer.pool().spare_capacity()) - 1;
            for i in 0..1000u64 {
                let key = format!("k{i}");
                Cache::set(&cache, key.as_bytes(), &[1u8; 500], ttl(i % buckets)).expect("set");
            }
            let kept = (0..1000)
                .filter(|i| cache.contains(format!("k{i}").as_bytes()))
                .count();
            assert_eq!(kept, 1000, "{name}, {segments} segments, {buckets} buckets");
            assert_eq!(evictions(&cache), 0, "{name}");
        }
    }
}

/// The sole segment evicted is the oldest one, not the one in the lowest
/// bucket: the buckets are created in descending TTL order.
#[test]
fn the_oldest_sole_segment_is_evicted() {
    for (name, policy) in policies() {
        if name == "s3fifo" {
            continue;
        }
        let cache = cache(8, policy);
        // The SET path may take all but one of the segments that are not
        // spares before it must evict: three with merge's four spares, seven
        // with none. That many buckets fill them; the next SET evicts the
        // first bucket's segment.
        let Some(CacheLayer::Ttl(layer)) = cache.layer(0) else {
            panic!("{name}: no TTL layer")
        };
        let sole = 8 - u64::from(layer.pool().spare_capacity()) - 1;
        for i in 0..=sole {
            let key = format!("k{i}");
            Cache::set(&cache, key.as_bytes(), b"value", ttl(10 - i)).expect("set");
        }
        assert!(
            !cache.contains(b"k0"),
            "{name}: k0's segment was the oldest"
        );
        for i in 1..=sole {
            let key = format!("k{i}");
            assert_eq!(
                cache.get(key.as_bytes()).as_deref(),
                Some(&b"value"[..]),
                "{name}: {key}"
            );
        }
    }
}

/// With several writers on a heap where each segment is the only one of
/// its bucket: a SET answered OK is readable right after it, unless an
/// eviction was counted in between, and no read returns another value than
/// the writer's last.
///
/// This exercises the retry after another writer takes the freed segment,
/// but does not fail without it. It does not detect an eviction that sweeps a segment before a SET publishes
/// into it: that eviction is counted. The interpose tests in `cache-core`
/// cover that race.
///
/// Evictions run inside SETs, and an eviction is counted after its sweep, so
/// a read can miss before the eviction that swept its key is counted. Each
/// SET and its read hold `running` shared. A read that missed takes it
/// exclusively, which waits for the SETs then in progress and holds off new
/// ones, and only then reads the count.
///
/// A SET can fail while other writers hold every segment it could take. Such
/// a SET is run again with `running` held exclusively, when no other writer
/// holds a segment, and must then succeed. The first failures are limited
/// too, at 5% of the SETs.
#[test]
fn concurrent_sets_are_readable_or_counted_as_evicted() {
    const THREADS: u64 = 4;
    const SETS: u64 = 5000;
    // Four segments, all usable: `randomfifo` keeps no spares. Three
    // buckets of one segment each leave one free.
    let cache = Arc::new(cache(4, EvictionPolicy::RandomFifo));
    let failed = Arc::new(AtomicU64::new(0));
    let running = Arc::new(RwLock::new(()));
    let handles: Vec<_> = (0..THREADS)
        .map(|t| {
            let cache = Arc::clone(&cache);
            let failed = Arc::clone(&failed);
            let running = Arc::clone(&running);
            std::thread::spawn(move || {
                let mut value = vec![7u8; 1000];
                for i in 0..SETS {
                    let key = format!("t{t}k{}", i % 500);
                    value[..8].copy_from_slice(&i.to_le_bytes());
                    // The eviction count before the SET, and what a read
                    // right after it returned; `None` if the SET failed.
                    let set_and_read = || {
                        let before = evictions(&cache);
                        Cache::set(&*cache, key.as_bytes(), &value, ttl((i + t) % 3)).ok()?;
                        let read = cache.with_value(key.as_bytes(), |v| {
                            u64::from_le_bytes(v[..8].try_into().unwrap())
                        });
                        Some((before, read))
                    };
                    let shared = running.read().unwrap_or_else(PoisonError::into_inner);
                    let first = set_and_read();
                    drop(shared);
                    let (before, read) = first.unwrap_or_else(|| {
                        failed.fetch_add(1, Ordering::Relaxed);
                        let _alone = running.write().unwrap_or_else(PoisonError::into_inner);
                        set_and_read().expect("a SET failed with no other writer running")
                    });
                    match read {
                        Some(x) => assert_eq!(x, i, "{key}: read another value than the last SET"),
                        None => {
                            let _alone = running.write().unwrap_or_else(PoisonError::into_inner);
                            assert!(
                                evictions(&cache) > before,
                                "{key}: SET {i} answered OK, its read missed, and no eviction \
                                 was counted once the SETs in progress had ended"
                            );
                        }
                    }
                }
            })
        })
        .collect();
    for handle in handles {
        handle.join().unwrap();
    }
    let failed = failed.load(Ordering::Relaxed);
    assert!(
        failed < THREADS * SETS / 20,
        "{failed} of {} SETs failed on the first try",
        THREADS * SETS
    );
    assert!(evictions(&cache) > 0, "the heap was meant to evict");
}

/// Hit rate of the second half of a look-aside run over `keys` keys of
/// 1,000 bytes, all with one TTL, after `rare` SETs that each have a TTL
/// range of their own.
fn hit_rate_after_rare_ttls(policy: EvictionPolicy, rare: u64, keys: u64) -> f64 {
    let cache = cache(16, policy);
    for i in 0..rare {
        // From 9.7 hours up, one 2,048-second range each.
        let ttl = Duration::from_secs(34_816 + 2_048 * i);
        Cache::set(
            &cache,
            format!("rare{i}").as_bytes(),
            &[2u8; 200],
            Some(ttl),
        )
        .expect("set");
    }
    let value = [1u8; 1000];
    let day = Some(Duration::from_secs(86_400));
    let mut x = 0x2545_F491_4F6C_DD1Du64;
    const REQUESTS: u64 = 120_000;
    let (mut hits, mut gets) = (0u64, 0u64);
    for r in 0..REQUESTS {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let key = format!("k{}", x % keys);
        let hit = cache.get(key.as_bytes()).is_some();
        if !hit {
            let _ = Cache::set(&cache, key.as_bytes(), &value, day);
        }
        if r >= REQUESTS / 2 {
            gets += 1;
            hits += hit as u64;
        }
    }
    hits as f64 / gets as f64
}

/// A few SETs with TTL ranges of their own do not leave the rest of the
/// cache to turn over in the few segments left. Each range in use holds a
/// segment, and eviction took a range's only segment only when no range
/// had two, so 40 one-item segments stayed until they expired, hours later:
/// a working set of half the cache was kept in two or three segments, and
/// its hit rate fell to about 0.2 under merge (CRUCIBLE-165). Without the
/// rare SETs it is 1.0; the margin allows for the segments the rare items
/// hold until each has been reviewed once.
#[test]
#[cfg_attr(miri, ignore = "120,000 requests per policy")]
fn a_few_sets_with_rare_ttls_do_not_shrink_the_cache() {
    // 16 segments of 1 MiB hold about 15,000 items of 1,000 bytes; merge
    // keeps 4 as spares.
    const KEYS: u64 = 6_000;
    for (name, policy) in policies() {
        let without = hit_rate_after_rare_ttls(policy.clone(), 0, KEYS);
        let with = hit_rate_after_rare_ttls(policy, 40, KEYS);
        eprintln!("{name}: hit rate {without:.4} without the rare SETs, {with:.4} with");
        assert!(
            with >= without - 0.02,
            "{name}: hit rate {with:.4} after 40 rare-TTL SETs, {without:.4} without"
        );
    }
}
