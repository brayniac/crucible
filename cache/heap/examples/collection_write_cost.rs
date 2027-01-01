//! CPU time of HSET, LPUSH and SADD, per write, for comparing builds.
//!
//! ```text
//! cargo run --release -p heap-cache --example collection_write_cost [runs]
//! ```
//!
//! Time is the thread's time on a CPU, from `/proc/thread-self/schedstat`,
//! so other load on the host waiting for a CPU does not count (what it does
//! to the caches still does). Each case runs `runs` times (default 9) and
//! prints the least and the median, in ns per write, and the spread (most
//! less least) over the median. On a loaded host the least is the steadier.
//! Compare two builds by running each more than once, alternately: the
//! difference of one build's runs with each other is the floor below which a
//! difference between the builds is not measured.
//!
//! Cases, on 1,000 keys of 12 bytes with 8-byte elements:
//! - `*_new`: each key gets 10 new elements, one write each, then is
//!   deleted; the deletes are in the time, spread over the writes.
//! - `hset_over`, `sadd_dup`: a write to an existing field, or of an
//!   existing member, of a hash or set of 10.

use cache_core::{Cache, HashCache, ListCache, SetCache};
use heap_cache::{EvictionPolicy, HeapCache};

const KEYS: usize = 1000;
const ELEMENTS: usize = 10;
const ROUNDS: usize = 20;

/// This thread's time on a CPU, in nanoseconds.
fn cpu_ns() -> u64 {
    let stat = std::fs::read_to_string("/proc/thread-self/schedstat").expect("read schedstat");
    stat.split_whitespace()
        .next()
        .and_then(|s| s.parse().ok())
        .expect("parse schedstat")
}

fn cache() -> HeapCache {
    HeapCache::builder()
        .memory_limit(1 << 30)
        .hashtable_power(14)
        .eviction_policy(EvictionPolicy::S3Fifo)
        .data_structures(true)
        .build()
        .expect("build cache")
}

/// Fill each key with every element: `write` once per (key, element).
fn fill(c: &HeapCache, keys: &[Vec<u8>], elems: &[Vec<u8>], write: Write) {
    for k in keys {
        for e in elems {
            write(c, k, e);
        }
    }
}

type Write = fn(&HeapCache, &[u8], &[u8]);

const HSET: Write = |c, k, e| {
    c.hset(k, e, e, None).unwrap();
};
const LPUSH: Write = |c, k, e| {
    c.lpush(k, &[e], None).unwrap();
};
const SADD: Write = |c, k, e| {
    c.sadd(k, &[e], None).unwrap();
};

fn main() {
    let runs: usize = std::env::args()
        .nth(1)
        .map(|s| s.parse().expect("runs"))
        .unwrap_or(9);
    let keys: Vec<Vec<u8>> = (0..KEYS)
        .map(|i| format!("key:{i:08}").into_bytes())
        .collect();
    let elems: Vec<Vec<u8>> = (0..ELEMENTS)
        .map(|j| format!("e{j:07}").into_bytes())
        .collect();

    // (name, write, whether the keys are filled before the time starts)
    let cases: [(&str, Write, bool); 5] = [
        ("hset_new", HSET, false),
        ("lpush_new", LPUSH, false),
        ("sadd_new", SADD, false),
        ("hset_over", HSET, true),
        ("sadd_dup", SADD, true),
    ];

    println!(
        "{:<10} {:>8} {:>8} {:>8}",
        "case", "min", "median", "spread"
    );
    for (name, write, prefill) in cases {
        let mut samples: Vec<f64> = (0..runs)
            .map(|_| {
                let c = cache();
                if prefill {
                    fill(&c, &keys, &elems, write);
                }
                let start = cpu_ns();
                for _ in 0..ROUNDS {
                    fill(&c, &keys, &elems, write);
                    if !prefill {
                        for k in &keys {
                            c.delete(k);
                        }
                    }
                }
                let ns = cpu_ns() - start;
                ns as f64 / (KEYS * ELEMENTS * ROUNDS) as f64
            })
            .collect();
        samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let median = samples[samples.len() / 2];
        let spread = (samples[samples.len() - 1] - samples[0]) / median;
        println!(
            "{name:<10} {:>8.1} {median:>8.1} {:>7.1}%",
            samples[0],
            spread * 100.0
        );
    }
}
