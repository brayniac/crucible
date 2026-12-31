//! Spare segments are kept only by the strategies that use them.
//!
//! A spare is a segment `MemoryPool::reserve` never hands out; only a merge
//! pass (`reserve_spare`) takes one. A TTL layer whose strategy never merges
//! must keep none, or those segments sit empty however full the cache is.

use cache_core::{CacheLayer, EvictionStrategy, MemoryPool, MergeConfig, RamPool, Segment, State};
use segcache::{EvictionPolicy, SegCache, SegCacheBuilder};
use std::time::Duration;

const SEGMENT_SIZE: usize = 64 * 1024;
const SEGMENTS: usize = 8;
const VALUE_LEN: usize = 200;

fn builder() -> SegCacheBuilder {
    SegCacheBuilder::new()
        .heap_size(SEGMENTS * SEGMENT_SIZE)
        .segment_size(SEGMENT_SIZE)
        .hashtable_power(16)
        .eviction_seed(7)
}

/// Write unique keys until the heap has turned over four times.
fn fill(cache: &SegCache) {
    let value = vec![b'v'; VALUE_LEN];
    let items = SEGMENTS * SEGMENT_SIZE / VALUE_LEN * 4;
    for i in 0..items {
        let _ = cache.set(
            format!("key-{i:08}").as_bytes(),
            &value,
            Duration::from_secs(3600),
        );
    }
}

fn holding_items(pool: &MemoryPool) -> usize {
    (0..pool.segment_count() as u32)
        .filter_map(|id| pool.get(id))
        .filter(|s| !matches!(s.state(), State::Free | State::Reserved) && s.live_items() > 0)
        .count()
}

/// The main (TTL) layer's pool.
fn main_pool(cache: &SegCache) -> &MemoryPool {
    (0..cache.layer_count())
        .find_map(|i| match cache.layer(i)? {
            CacheLayer::Ttl(l) => Some(l.pool()),
            _ => None,
        })
        .expect("a TTL layer")
}

/// Once full, a single-layer cache whose policy never merges holds items in
/// every segment but the two eviction keeps free; on main it held them in
/// two of eight, the other four being spares nothing ever took.
#[test]
fn a_policy_that_never_merges_keeps_no_spare_segments() {
    for (name, policy) in [
        ("randomfifo", EvictionPolicy::RandomFifo),
        ("random", EvictionPolicy::Random),
        ("fifo", EvictionPolicy::Fifo),
        ("cte", EvictionPolicy::Cte),
    ] {
        let cache = builder().eviction_policy(policy).build().unwrap();
        fill(&cache);
        let pool = main_pool(&cache);
        let holding = holding_items(pool);
        assert!(
            holding >= SEGMENTS - 2,
            "{name}: {holding} of {SEGMENTS} segments hold items, {} are spares",
            pool.spare_count()
        );
        assert_eq!(pool.spare_capacity(), 0, "{name}");
    }
}

/// The s3fifo main cache follows its own strategy: none for one that never
/// merges, the pool default for merge.
#[test]
fn the_s3fifo_main_cache_keeps_spares_only_when_it_merges() {
    for (strategy, spares) in [
        (EvictionStrategy::Fifo, 0),
        (EvictionStrategy::RandomFifo, 0),
        (EvictionStrategy::Merge(MergeConfig::default()), 2),
        (EvictionStrategy::Clock, 2),
    ] {
        let cache = builder().s3fifo().main_eviction(strategy).build().unwrap();
        // 8 segments: 3 for the small queue, 5 for the main cache, of
        // which at most 5 - 3 can be spares.
        assert_eq!(main_pool(&cache).spare_capacity(), spares, "{strategy:?}");
    }
}

/// Merge is unchanged: it keeps the pool default of 4 spares.
#[test]
fn merge_keeps_its_spare_segments() {
    let cache = SegCacheBuilder::new()
        .heap_size(64 * SEGMENT_SIZE)
        .segment_size(SEGMENT_SIZE)
        .hashtable_power(16)
        .eviction_policy(EvictionPolicy::Merge(MergeConfig::default()))
        .build()
        .unwrap();
    assert_eq!(main_pool(&cache).spare_capacity(), 4);
}
