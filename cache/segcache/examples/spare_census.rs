//! Census of the segments each eviction policy puts to use.
//!
//! For every segment policy, fills a cache and counts, per layer, the
//! segments configured, the spares held back for compaction, and the
//! segments that hold items. Three workloads:
//!
//! - `fill`: unique keys, four times what the heap holds;
//! - `overwrite`: cache-aside over a key space twice what the heap holds,
//!   with half the hits also overwritten;
//! - `delete`: cache-aside over the same key space, with one op in five a
//!   DELETE.
//!
//! For the last two it also reports the live items at the end and the miss
//! ratio of the GETs. Deterministic: the eviction seed and the key sequence
//! are fixed.
//!
//! ```text
//! cargo run --release -p segcache --example spare_census
//! ```

use cache_core::{CacheLayer, EvictionStrategy, MemoryPool, MergeConfig, RamPool, Segment, State};
use segcache::{EvictionPolicy, SegCache, SegCacheBuilder};
use std::time::Duration;

const SEGMENT_SIZE: usize = 64 * 1024;
const VALUE_LEN: usize = 200;
/// Bytes an item takes in a segment, roughly: header, key, value.
const ITEM_BYTES: usize = VALUE_LEN + 32;
const TTL: Duration = Duration::from_secs(3600);

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

#[derive(Clone, Copy)]
enum Policy {
    Single(&'static str),
    S3Fifo(&'static str),
}

fn build(policy: Policy, segments: usize) -> SegCache {
    let builder = SegCacheBuilder::new()
        .heap_size(segments * SEGMENT_SIZE)
        .segment_size(SEGMENT_SIZE)
        .hashtable_power(18)
        .eviction_seed(7);
    let builder = match policy {
        Policy::Single(name) => builder.eviction_policy(match name {
            "randomfifo" => EvictionPolicy::RandomFifo,
            "random" => EvictionPolicy::Random,
            "fifo" => EvictionPolicy::Fifo,
            "cte" => EvictionPolicy::Cte,
            "merge" => EvictionPolicy::Merge(MergeConfig::default()),
            _ => unreachable!(),
        }),
        Policy::S3Fifo(main) => builder
            .eviction_policy(EvictionPolicy::S3Fifo {
                small_queue_percent: 10,
                demotion_threshold: 1,
            })
            .main_eviction(match main {
                "merge" => EvictionStrategy::Merge(MergeConfig::default()),
                "fifo" => EvictionStrategy::Fifo,
                _ => unreachable!(),
            }),
    };
    builder.build().expect("cache builds")
}

/// (configured, spares, holding items) for one pool.
fn census(pool: &MemoryPool) -> (usize, u32, usize) {
    let holding = (0..pool.segment_count() as u32)
        .filter_map(|id| pool.get(id))
        .filter(|s| !matches!(s.state(), State::Free | State::Reserved) && s.live_items() > 0)
        .count();
    (pool.segment_count(), pool.spare_count(), holding)
}

fn layers(cache: &SegCache) -> String {
    (0..cache.layer_count())
        .filter_map(|i| match cache.layer(i)? {
            CacheLayer::Fifo(l) => Some(("small", census(l.pool()))),
            CacheLayer::Ttl(l) => Some(("main", census(l.pool()))),
            _ => None,
        })
        .map(|(name, (n, spares, holding))| format!("{name} {n}/{spares}/{holding}"))
        .collect::<Vec<_>>()
        .join(" ")
}

fn key(i: u64) -> [u8; 16] {
    let mut k = *b"key-000000000000";
    let digits = format!("{i:012}");
    k[4..].copy_from_slice(digits.as_bytes());
    k
}

fn capacity_items(segments: usize) -> u64 {
    (segments * SEGMENT_SIZE / ITEM_BYTES) as u64
}

/// Unique keys until the heap has turned over four times.
fn fill(policy: Policy, segments: usize) -> String {
    let cache = build(policy, segments);
    let value = vec![b'v'; VALUE_LEN];
    let n = capacity_items(segments) * 4;
    for i in 0..n {
        let _ = cache.set(&key(i), &value, TTL);
    }
    let live = (0..n).filter(|&i| cache.contains(&key(i))).count();
    format!("{} live={live}", layers(&cache))
}

/// Cache-aside over twice the heap; `delete_one_in` ops (if nonzero) are a
/// DELETE, and half of the other hits are also overwritten.
fn mixed(policy: Policy, segments: usize, delete_one_in: u64) -> String {
    let cache = build(policy, segments);
    let value = vec![b'v'; VALUE_LEN];
    let space = capacity_items(segments) * 2;
    let ops = space * 30;
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let (mut gets, mut misses) = (0u64, 0u64);
    for _ in 0..ops {
        // Skewed: half the ops go to the first tenth of the key space.
        let k = if rng.below(2) == 0 {
            rng.below(space / 10)
        } else {
            rng.below(space)
        };
        let k = key(k);
        if delete_one_in != 0 && rng.below(delete_one_in) == 0 {
            cache.delete(&k);
            continue;
        }
        gets += 1;
        if cache.get(&k).is_none() {
            misses += 1;
            let _ = cache.set(&k, &value, TTL);
        } else if rng.below(2) == 0 {
            let _ = cache.set(&k, &value, TTL);
        }
    }
    let live = (0..space).filter(|&i| cache.contains(&key(i))).count();
    format!(
        "{} live={live} miss={:.4}",
        layers(&cache),
        misses as f64 / gets as f64
    )
}

fn main() {
    let policies = [
        ("randomfifo", Policy::Single("randomfifo")),
        ("random", Policy::Single("random")),
        ("fifo", Policy::Single("fifo")),
        ("cte", Policy::Single("cte")),
        ("merge", Policy::Single("merge")),
        ("s3fifo", Policy::S3Fifo("merge")),
        ("s3fifo/main=fifo", Policy::S3Fifo("fifo")),
    ];
    println!("layer N/S/H = segments configured / spares / segments holding items");
    for segments in [8usize, 64] {
        for (name, policy) in policies {
            if matches!(policy, Policy::S3Fifo(_)) && segments < 8 {
                continue;
            }
            println!(
                "{segments:>3} {name:<17} fill:      {}",
                fill(policy, segments)
            );
            println!(
                "{segments:>3} {name:<17} overwrite: {}",
                mixed(policy, segments, 0)
            );
            println!(
                "{segments:>3} {name:<17} delete:    {}",
                mixed(policy, segments, 5)
            );
        }
    }
}
