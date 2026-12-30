//! Writes keep succeeding when every segment in use is the only segment of
//! its TTL bucket.
//!
//! Eviction strategies take segments only from buckets holding two or more,
//! and a SET at the free-segment threshold must evict before it writes. An
//! eight-segment heap keeps four of its segments as merge spares, so three
//! TTL buckets with one segment each leave one free segment and nothing an
//! eviction strategy may take.

use segcache::{Cache, EvictionPolicy, MergeConfig, SegCache, SegCacheBuilder};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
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
        for (segments, buckets) in [(8usize, 3u64), (32, 27)] {
            let cache = cache(segments, policy.clone());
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
        // Three buckets fill the three segments the SET path may take before
        // it must evict; the fourth SET evicts the first bucket's segment.
        for i in 0..4u64 {
            let key = format!("k{i}");
            Cache::set(&cache, key.as_bytes(), b"value", ttl(10 - i)).expect("set");
        }
        assert!(
            !cache.contains(b"k0"),
            "{name}: k0's segment was the oldest"
        );
        for i in 1..4u64 {
            let key = format!("k{i}");
            assert_eq!(
                cache.get(key.as_bytes()).as_deref(),
                Some(&b"value"[..]),
                "{name}: {key}"
            );
        }
    }
}

/// How long a read that missed waits for an eviction to be counted.
const EVICTION_COUNT_WAIT: Duration = Duration::from_secs(5);
/// How many times a SET is tried before it counts as failed: with
/// [`SET_RETRY_SLEEP`] between tries, at least 100 ms.
const SET_TRIES: u32 = 100;
/// The sleep between tries of a SET.
const SET_RETRY_SLEEP: Duration = Duration::from_millis(1);

/// Whether the eviction count rises above `before` within
/// [`EVICTION_COUNT_WAIT`].
fn eviction_counted_after(cache: &SegCache, before: u64) -> bool {
    let deadline = std::time::Instant::now() + EVICTION_COUNT_WAIT;
    loop {
        if evictions(cache) > before {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// With several writers on a heap where each segment is the only one of
/// its bucket: a SET answered OK is readable right after it, unless an
/// eviction was counted in between, and no read returns another value than
/// the writer's last.
///
/// This checks the retry after another writer takes the freed segment. It
/// does not detect an eviction that sweeps a segment before a SET publishes
/// into it: that eviction is counted. The interpose tests in `cache-core`
/// cover that race.
///
/// An eviction is counted after its sweep, so a read can miss before the
/// count of the eviction that swept it: a miss waits up to
/// [`EVICTION_COUNT_WAIT`] for the count. And a SET fails when every
/// segment it could take is held by a writer that is not running, which on
/// a loaded machine can last a scheduler time slice or more: a failed SET is
/// retried, after a sleep, up to [`SET_TRIES`] times, and only a SET that
/// fails every try counts against the limit. A cache that cannot evict a
/// sole segment fails every try; the writers stop once the limit is
/// reached, so that such a cache fails the test in seconds.
#[test]
fn concurrent_sets_are_readable_or_counted_as_evicted() {
    const THREADS: u64 = 4;
    const SETS: u64 = 5000;
    const LIMIT: u64 = THREADS * SETS / 20;
    let cache = Arc::new(cache(8, EvictionPolicy::RandomFifo));
    let failed = Arc::new(AtomicU64::new(0));
    let handles: Vec<_> = (0..THREADS)
        .map(|t| {
            let cache = Arc::clone(&cache);
            let failed = Arc::clone(&failed);
            std::thread::spawn(move || {
                let mut value = vec![7u8; 1000];
                for i in 0..SETS {
                    if failed.load(Ordering::Relaxed) >= LIMIT {
                        break;
                    }
                    let key = format!("t{t}k{}", i % 500);
                    value[..8].copy_from_slice(&i.to_le_bytes());
                    let mut tries = 0;
                    let before = loop {
                        let before = evictions(&cache);
                        if Cache::set(&*cache, key.as_bytes(), &value, ttl((i + t) % 3)).is_ok() {
                            break Some(before);
                        }
                        tries += 1;
                        if tries == SET_TRIES {
                            break None;
                        }
                        std::thread::sleep(SET_RETRY_SLEEP);
                    };
                    let Some(before) = before else {
                        failed.fetch_add(1, Ordering::Relaxed);
                        continue;
                    };
                    let read = cache.with_value(key.as_bytes(), |v| {
                        u64::from_le_bytes(v[..8].try_into().unwrap())
                    });
                    match read {
                        Some(x) => assert_eq!(x, i, "{key}: read another value than the last SET"),
                        None => assert!(
                            eviction_counted_after(&cache, before),
                            "{key}: SET {i} answered OK, and no eviction was counted within \
                             {EVICTION_COUNT_WAIT:?} of its read missing"
                        ),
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
        failed < LIMIT,
        "{failed} of {} SETs failed (the writers stop at {LIMIT})",
        THREADS * SETS
    );
    assert!(evictions(&cache) > 0, "the heap was meant to evict");
}
