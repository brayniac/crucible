//! Compares what `bytes_used` counts for hashes, lists and sets with the
//! growth of the process's resident memory.
//!
//! ```text
//! cargo run --release -p heap-cache --example collection_memory
//! cargo run --release -p heap-cache --features jemalloc --example collection_memory
//! ```
//!
//! Without arguments it runs itself once per case (type, elements per
//! collection), so each case starts from a fresh heap, and prints a table of
//! counted bytes, the growth of RSS, and their ratio. With the `jemalloc`
//! feature jemalloc is the global allocator, as in the server built with its
//! `jemalloc` feature; otherwise it is the system's (glibc's) malloc.
//!
//! With arguments `<type> <elements> [collections]` it runs one case and
//! prints one line: `type elements collections counted_bytes rss_bytes`.
//!
//! Each case fills about the same number of elements in all, so the heap
//! grows by tens of MiB and page-granular noise is small. Elements are 8
//! bytes, as are a hash's fields and values; keys are 12 bytes. Before the
//! collections, as many strings are stored and kept, to fault in the
//! hashtable, which is allocated when the cache is built and not counted.
//! With jemalloc, the growth of its allocated, active, metadata and resident
//! bytes is printed to stderr as well.

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use cache_core::{Cache, HashCache, ListCache, SetCache};
use heap_cache::{EvictionPolicy, HeapCache};
use std::process::Command;

/// Elements in all per case, spread over its collections.
const TOTAL_ELEMENTS: usize = 1 << 19;

/// Resident bytes of this process, from `/proc/self/statm`.
fn rss() -> usize {
    let statm = std::fs::read_to_string("/proc/self/statm").expect("read /proc/self/statm");
    let pages: usize = statm
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .expect("parse statm");
    pages * 4096
}

/// jemalloc's allocated, active, metadata and resident bytes, or 0s under
/// another allocator.
fn allocated() -> [usize; 4] {
    #[cfg(feature = "jemalloc")]
    {
        use tikv_jemalloc_ctl::{epoch, stats};
        epoch::advance().unwrap();
        [
            stats::allocated::read().unwrap(),
            stats::active::read().unwrap(),
            stats::metadata::read().unwrap(),
            stats::resident::read().unwrap(),
        ]
    }
    #[cfg(not(feature = "jemalloc"))]
    [0; 4]
}

fn run_case(kind: &str, elements: usize, collections: usize) {
    // A quarter of the hashtable's slots go to each kind of collection,
    // and the table holds as many strings again (see below) at a load of
    // at most a half.
    let mut power = 4;
    while (1usize << power) * 8 / 4 < collections {
        power += 1;
    }
    let cache = HeapCache::builder()
        .memory_limit(1 << 40)
        .hashtable_power(power)
        // LFU evicts only under the memory limit, which this never reaches.
        .eviction_policy(EvictionPolicy::Lfu)
        .data_structures(true)
        .build()
        .expect("build cache");

    let elems: Vec<Vec<u8>> = (0..elements)
        .map(|j| format!("e{j:07}").into_bytes())
        .collect();
    let values: Vec<Vec<u8>> = (0..elements)
        .map(|j| format!("v{j:07}").into_bytes())
        .collect();
    let keys: Vec<Vec<u8>> = (0..collections)
        .map(|i| format!("key:{i:08}").into_bytes())
        .collect();

    // Fault in the hashtable's pages first, with strings kept for the
    // run: the table is allocated when the cache is built and is not
    // counted, but jemalloc's pages for it are resident only once written.
    // Kept rather than deleted, so the collections cannot reuse their memory.
    for i in 0..collections {
        let k = format!("warm:{i:08}");
        cache.set(k.as_bytes(), b"v", None).unwrap();
    }
    let counted_before = cache.bytes_used();
    let allocated_before = allocated();
    let rss_before = rss();
    for key in &keys {
        for (elem, value) in elems.iter().zip(&values) {
            let result = match kind {
                "hash" => cache.hset(key, elem, value, None),
                "list" => cache.rpush(key, &[elem.as_slice()], None),
                "set" => cache.sadd(key, &[elem.as_slice()], None),
                _ => panic!("unknown type {kind}"),
            };
            result.expect("write");
        }
    }
    let rss_grown = rss().saturating_sub(rss_before);
    let counted = cache.bytes_used() - counted_before;
    let after = allocated();
    if cfg!(feature = "jemalloc") {
        eprintln!(
            "{kind} {elements}: jemalloc allocated/active/metadata/resident grew {:?}",
            [0, 1, 2, 3].map(|i| after[i] as isize - allocated_before[i] as isize)
        );
    }
    println!("{kind} {elements} {collections} {counted} {rss_grown}");

    for key in &keys {
        cache.delete(key);
    }
    for i in 0..collections {
        cache.delete(format!("warm:{i:08}").as_bytes());
    }
    assert_eq!(
        cache.bytes_used(),
        0,
        "bytes left after every key is deleted"
    );
    drop(keys);
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if !args.is_empty() {
        let elements: usize = args[1].parse().expect("elements");
        let collections = args
            .get(2)
            .map(|s| s.parse().expect("collections"))
            .unwrap_or(TOTAL_ELEMENTS / elements);
        run_case(&args[0], elements, collections);
        return;
    }

    let exe = std::env::current_exe().expect("current exe");
    println!(
        "{:<5} {:>8} {:>11} {:>12} {:>12} {:>7}",
        "type", "elements", "collections", "counted MiB", "RSS MiB", "RSS/cnt"
    );
    let mut worst: f64 = 1.0;
    for kind in ["hash", "list", "set"] {
        for elements in [1, 10, 100] {
            let out = Command::new(&exe)
                .args([kind, &elements.to_string()])
                .output()
                .expect("run case");
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
            eprint!("{}", String::from_utf8_lossy(&out.stderr));
            let line = String::from_utf8(out.stdout).expect("utf8");
            let f: Vec<&str> = line.split_whitespace().collect();
            let collections: usize = f[2].parse().unwrap();
            let counted: f64 = f[3].parse().unwrap();
            let grown: f64 = f[4].parse().unwrap();
            let ratio = grown / counted;
            worst = worst.max(ratio).max(1.0 / ratio);
            println!(
                "{:<5} {:>8} {:>11} {:>12.1} {:>12.1} {:>7.2}",
                kind,
                elements,
                collections,
                counted / 1048576.0,
                grown / 1048576.0,
                ratio
            );
        }
    }
    println!("worst factor either way: {worst:.2}");
}
