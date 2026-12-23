//! Writes keep succeeding when every segment in use is the only segment of
//! its TTL bucket (CRUCIBLE-56).
//!
//! Eviction strategies take segments only from buckets holding two or more,
//! and a SET first needs more than `eviction_threshold` (1) free segments.
//! An eight-segment heap keeps four of its segments as merge spares, so
//! three distinct TTL buckets with one segment each left one free segment
//! and nothing evictable: every later SET failed with `OutOfMemory` until
//! one of those segments expired, which a bucket with no expiry never does.

use segcache::{Cache, EvictionPolicy, MergeConfig, SegCache, SegCacheBuilder};
use std::time::Duration;

const SEGMENT: usize = 1024 * 1024;

fn cache(segments: usize, policy: EvictionPolicy) -> SegCache {
    SegCacheBuilder::new()
        .heap_size(segments * SEGMENT)
        .segment_size(SEGMENT)
        .hashtable_power(12)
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

/// The reported sequence: flush, then SET one key, with TTLs and sizes from
/// a xorshift stream. Step 5 of it failed on main, and 196 of 200 SETs.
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

/// Without flush, small values only: the number of distinct TTL buckets is
/// what matters. On main an `n`-segment heap (n >= 8) failed from `n - 5`
/// buckets on; this runs up to 40 on 8, 16 and 32 segments.
#[test]
fn many_ttl_buckets_with_one_segment_each_do_not_stop_writes() {
    for (name, policy) in policies() {
        for segments in [8usize, 16, 32] {
            for buckets in [3usize, segments - 5, 40] {
                let cache = cache(segments, policy.clone());
                let mut failed = 0;
                for i in 0..200 {
                    let ttl = 600 * (1 + (i % buckets) as u64);
                    let key = format!("k{i}");
                    if Cache::set(
                        &cache,
                        key.as_bytes(),
                        &[1u8; 1000],
                        Some(Duration::from_secs(ttl)),
                    )
                    .is_err()
                    {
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

/// The sole segment evicted is the oldest one, and its items read as
/// misses afterwards; the newer buckets' items stay readable.
#[test]
fn the_oldest_sole_segment_is_evicted() {
    let cache = cache(8, EvictionPolicy::RandomFifo);
    let ttl = |i: u64| Some(Duration::from_secs(600 * (1 + i)));
    // Three buckets fill the three segments the SET path may take before it
    // must evict; the fourth SET evicts the first bucket's segment.
    for i in 0..4u64 {
        let key = format!("k{i}");
        Cache::set(&cache, key.as_bytes(), b"value", ttl(i)).expect("set");
    }
    assert!(cache.get(b"k0").is_none(), "k0's segment was the oldest");
    for i in 1..4u64 {
        let key = format!("k{i}");
        assert_eq!(
            cache.get(key.as_bytes()).as_deref(),
            Some(&b"value"[..]),
            "{key}"
        );
    }
}
