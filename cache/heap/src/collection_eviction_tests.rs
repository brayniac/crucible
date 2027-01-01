//! Hashes, lists and sets are evicted as strings are (CRUCIBLE-109): their
//! writes make room under the memory limit, S3-FIFO tracks them, and a create
//! that finds its type's slots all taken evicts one of the type.

use super::*;
use crate::alloc_size::boxed_bytes;

const POLICIES: [EvictionPolicy; 3] = [
    EvictionPolicy::S3Fifo,
    EvictionPolicy::Lfu,
    EvictionPolicy::Random,
];

const LIMIT: usize = 4 * 1024 * 1024;

fn cache(policy: EvictionPolicy, power: u8, limit: usize) -> HeapCache {
    let cache = HeapCache::builder()
        .eviction_policy(policy)
        .hashtable_power(power)
        .memory_limit(limit)
        .data_structures(true)
        .build()
        .expect("cache");
    // Past the calibration of the first write: with the `jemalloc` feature it
    // reads the statistics of an allocator these tests do not use, and sets
    // the ratio to its most, 300%.
    cache.ops_counter.store(1, Ordering::Relaxed);
    cache
}

/// The most the estimate may pass the limit by after single-threaded writes:
/// the memory limit is checked before each write with its largest growth, so
/// nothing should pass it at all. One item of slack covers a create's base
/// bytes, made room for separately.
fn assert_within_limit(cache: &HeapCache, item: usize, label: &str) {
    let used = cache.estimated_memory_used();
    assert!(
        used <= LIMIT + item,
        "{label}: {used} bytes estimated, limit {LIMIT}"
    );
}

/// Each collection write type, as a write of one 10 KB element to a key.
type CollectionWrite = (
    &'static str,
    fn(&HeapCache, &[u8], &[u8]) -> CacheResult<()>,
);

const WRITES: [CollectionWrite; 3] = [
    ("hset", |c, k, v| c.hset(k, b"field", v, None).map(|_| ())),
    ("lpush", |c, k, v| c.lpush(k, &[v], None).map(|_| ())),
    ("sadd", |c, k, v| c.sadd(k, &[v], None).map(|_| ())),
];

/// The reviewer's case, for every policy and collection type: 2000 writes of
/// 10 KB to a 4 MB cache all succeed, memory stays at the limit, and a SET
/// answered OK afterwards is readable.
#[test]
fn collections_written_past_the_limit_are_evicted() {
    let value = vec![0xA5u8; 10 * 1024];
    for policy in POLICIES {
        for (name, write) in WRITES {
            let label = format!("{policy:?} {name}");
            let cache = cache(policy, 16, LIMIT);
            for i in 0..2000 {
                let key = format!("c{i:05}");
                write(&cache, key.as_bytes(), &value)
                    .unwrap_or_else(|e| panic!("{label}: write {i} refused: {e}"));
                assert_within_limit(&cache, value.len() + 64, &label);
            }
            let kept = cache.hash_count() + cache.list_count() + cache.set_count();
            assert!(kept < 2000, "{label}: nothing evicted");
            assert!(kept > 0, "{label}: everything evicted");

            Cache::set(&cache, b"s", b"v", None).expect("SET");
            let got = Cache::get(&cache, b"s").map(|g| g.value().to_vec());
            assert_eq!(got.as_deref(), Some(&b"v"[..]), "{label}: SET lost");

            // Every byte counted is freed with its item.
            cache.flush();
            assert_eq!(cache.len(), 0, "{label}: slots leaked");
            assert_eq!(cache.bytes_used(), 0, "{label}: bytes leaked");
        }
    }
}

/// A collection grows after its create: each write makes room for what it
/// adds, so one hash that grows past what the strings leave evicts them.
#[test]
fn a_growing_collection_evicts_to_stay_at_the_limit() {
    let value = vec![0x3Cu8; 10 * 1024];
    for policy in POLICIES {
        let label = format!("{policy:?}");
        let cache = cache(policy, 16, LIMIT);
        for i in 0..300 {
            Cache::set(&cache, format!("s{i}").as_bytes(), &value, None).expect("SET");
        }
        for i in 0..300 {
            let field = format!("f{i}");
            cache
                .hset(b"grow", field.as_bytes(), &value, None)
                .unwrap_or_else(|e| panic!("{label}: HSET {i} refused: {e}"));
            assert_within_limit(&cache, value.len() + 64, &label);
            // The field just written is there: room is made before it.
            assert_eq!(
                cache.hget(b"grow", field.as_bytes()).expect("HGET"),
                Some(value.clone()),
                "{label}: field {i}"
            );
        }
        assert!(cache.string_count() < 300, "{label}: no string evicted");
    }
}

/// With every slot of a type taken, a create evicts a collection of the type
/// rather than refusing: 2048 hashes into 512 hash slots all succeed.
#[test]
fn a_full_collection_table_evicts_one_of_its_type() {
    const SLOTS: usize = (1 << 8) * 8;
    for policy in POLICIES {
        for (name, write) in WRITES {
            let label = format!("{policy:?} {name}");
            let cache = cache(policy, 8, 64 * 1024 * 1024);
            for i in 0..SLOTS {
                let key = format!("c{i:05}");
                write(&cache, key.as_bytes(), b"value")
                    .unwrap_or_else(|e| panic!("{label}: write {i} refused: {e}"));
                // The collection just created is readable.
                assert!(
                    cache.collection_type(key.as_bytes()).is_some(),
                    "{label}: {key} missing after its write"
                );
            }
            let kept = cache.hash_count() + cache.list_count() + cache.set_count();
            assert!(kept <= SLOTS / 4, "{label}: {kept} kept");
            cache.flush();
            assert_eq!(cache.bytes_used(), 0, "{label}: bytes leaked");
        }
    }
}

/// S3-FIFO tracks a collection from its create: a cache of hashes alone
/// evicts by its queues, before memory is short, as it does strings.
#[test]
fn s3fifo_queues_track_collections() {
    let cache = cache(EvictionPolicy::S3Fifo, 8, 64 * 1024 * 1024);
    // The small queue's target is 10% of 2048 slots: 204 entries.
    for i in 0..400 {
        cache
            .sadd(format!("k{i}").as_bytes(), &[b"m"], None)
            .expect("SADD");
    }
    assert!(
        cache.set_count() < 400,
        "{} sets kept: the queues do not track sets",
        cache.set_count()
    );
    // A set read in the small queue is promoted rather than evicted.
    let cache = self::cache(EvictionPolicy::S3Fifo, 8, 64 * 1024 * 1024);
    cache.sadd(b"hot", &[b"m"], None).expect("SADD");
    for _ in 0..3 {
        assert!(cache.sismember(b"hot", b"m").expect("SISMEMBER"));
    }
    for i in 0..400 {
        cache
            .sadd(format!("k{i}").as_bytes(), &[b"m"], None)
            .expect("SADD");
    }
    assert!(
        cache.sismember(b"hot", b"m").expect("SISMEMBER"),
        "hot set evicted"
    );
}

/// Writers, removers and evictions of the same collections, at the memory
/// limit: no write is refused, and once they stop every byte counted is
/// freed with its item, so `bytes_used` never wrapped below what is stored.
#[test]
fn concurrent_collection_writes_at_the_limit_account_every_byte() {
    for policy in POLICIES {
        let cache = Arc::new(cache(policy, 10, 256 * 1024));
        let threads: Vec<_> = (0..4u32)
            .map(|t| {
                let cache = Arc::clone(&cache);
                std::thread::spawn(move || {
                    let value = vec![t as u8; 700];
                    for i in 0..3000u32 {
                        let key = format!("k{}", (i * 7 + t) % 64);
                        let key = key.as_bytes();
                        let field = format!("f{}", i % 5);
                        let res = match i % 6 {
                            0 => cache.hset(key, field.as_bytes(), &value, None).map(|_| ()),
                            1 => cache.hdel(key, &[field.as_bytes()]).map(|_| ()),
                            2 => cache.lpush(key, &[&value], None).map(|_| ()),
                            3 => cache
                                .sadd(key, &[&value[..(i % 50) as usize]], None)
                                .map(|_| ()),
                            4 => {
                                Cache::delete(&*cache, key);
                                Ok(())
                            }
                            _ => Cache::set(&*cache, key, &value, None),
                        };
                        match res {
                            Ok(()) | Err(CacheError::WrongType) => {}
                            Err(e) => panic!("{policy:?}: write refused: {e}"),
                        }
                        // Far above anything stored: a wrapped count.
                        assert!(cache.bytes_used() < 1 << 40, "{policy:?}: wrapped");
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().expect("thread");
        }
        assert!(
            cache.estimated_memory_used() <= 256 * 1024 + 4 * 4 * 1024,
            "{policy:?}: {} bytes estimated",
            cache.estimated_memory_used()
        );
        cache.flush();
        assert_eq!(cache.len(), 0, "{policy:?}: slots leaked");
        assert_eq!(cache.bytes_used(), 0, "{policy:?}: bytes leaked");
    }
}

/// A growing write, repeated: `setup` makes what it needs, and `write` is
/// its `i`th write of a 10 KB value, each adding about 10 KB.
struct GrowingWrite {
    name: &'static str,
    setup: fn(&HeapCache),
    write: fn(&HeapCache, usize, &[u8]) -> CacheResult<()>,
}

/// The limit of the tests of each growing write: smaller than [`LIMIT`], so
/// that the table of writes, run under every policy, stays quick under
/// ThreadSanitizer.
const SMALL_LIMIT: usize = 1024 * 1024;

/// Writes of 10 KB per growing write: 750 KB, under [`SMALL_LIMIT`] alone,
/// over it with the strings written first.
const GROWS: usize = 75;

fn no_setup(_: &HeapCache) {}

fn a_list(c: &HeapCache) {
    c.rpush(b"grow", &[b"x"], None).expect("RPUSH");
}

fn a_list_of_ones(c: &HeapCache) {
    let ones: Vec<&[u8]> = vec![b"x"; GROWS];
    c.rpush(b"grow", &ones, None).expect("RPUSH");
}

fn field(i: usize) -> Vec<u8> {
    format!("f{i}").into_bytes()
}

const GROWING_WRITES: [GrowingWrite; 10] = [
    GrowingWrite {
        name: "hset",
        setup: no_setup,
        write: |c, i, v| c.hset(b"grow", &field(i), v, None).map(|_| ()),
    },
    GrowingWrite {
        name: "hmset",
        setup: no_setup,
        write: |c, i, v| {
            c.hmset(
                b"grow",
                &[
                    (&field(i), &v[..v.len() / 2]),
                    (&field(i + GROWS), &v[v.len() / 2..]),
                ],
                None,
            )
            .map(|_| ())
        },
    },
    GrowingWrite {
        name: "hsetnx",
        setup: no_setup,
        write: |c, i, v| c.hsetnx(b"grow", &field(i), v, None).map(|_| ()),
    },
    GrowingWrite {
        // A 10 KB field name: the value is a number.
        name: "hincrby",
        setup: no_setup,
        write: |c, i, v| {
            let mut name = v.to_vec();
            name.extend_from_slice(&field(i));
            c.hincrby(b"grow", &name, 1).map(|_| ())
        },
    },
    GrowingWrite {
        name: "lpush",
        setup: no_setup,
        write: |c, _, v| c.lpush(b"grow", &[v], None).map(|_| ()),
    },
    GrowingWrite {
        name: "rpush",
        setup: no_setup,
        write: |c, _, v| c.rpush(b"grow", &[v], None).map(|_| ()),
    },
    GrowingWrite {
        name: "lpushx",
        setup: a_list,
        write: |c, _, v| c.lpushx(b"grow", &[v]).map(|_| ()),
    },
    GrowingWrite {
        name: "rpushx",
        setup: a_list,
        write: |c, _, v| c.rpushx(b"grow", &[v]).map(|_| ()),
    },
    GrowingWrite {
        name: "lset",
        setup: a_list_of_ones,
        write: |c, i, v| c.lset(b"grow", i as i64, v),
    },
    GrowingWrite {
        name: "sadd",
        setup: no_setup,
        write: |c, i, v| {
            let mut member = v.to_vec();
            member.extend_from_slice(&field(i));
            c.sadd(b"grow", &[&member], None).map(|_| ())
        },
    },
];

/// Every write that grows a hash, list or set makes room for its growth
/// before it writes: one collection grown past what the strings leave
/// evicts them, and the estimate never passes the limit. Once the strings
/// and the collection are freed, `bytes_used` is back to zero, so each write
/// counted what it added (an LSET too).
#[test]
fn every_growing_write_makes_room_at_the_limit() {
    let value = vec![0x5Au8; 10 * 1024 - 64];
    for policy in POLICIES {
        for grow in &GROWING_WRITES {
            let label = format!("{policy:?} {}", grow.name);
            let cache = cache(policy, 16, SMALL_LIMIT);
            for i in 0..100 {
                Cache::set(&cache, format!("s{i}").as_bytes(), &value, None).expect("SET");
            }
            (grow.setup)(&cache);
            for i in 0..GROWS {
                (grow.write)(&cache, i, &value)
                    .unwrap_or_else(|e| panic!("{label}: write {i} refused: {e}"));
                let used = cache.estimated_memory_used();
                assert!(
                    used <= SMALL_LIMIT,
                    "{label}: {used} bytes estimated after write {i}"
                );
            }
            assert!(cache.string_count() < 100, "{label}: no string evicted");
            // The collection was not evicted for its own write: it holds
            // every value written.
            if policy != EvictionPolicy::S3Fifo {
                let bytes = cache.bytes_used();
                assert!(
                    bytes > GROWS * value.len(),
                    "{label}: {bytes} bytes counted"
                );
            }
            assert!(Cache::delete(&cache, b"grow"), "{label}: no collection");
            cache.flush();
            assert_eq!(cache.bytes_used(), 0, "{label}: bytes counted wrong");
        }
    }
}

/// An LSET to a shorter value counts the bytes it frees: once the list is
/// deleted, `bytes_used` is back to zero.
#[test]
fn an_lset_to_a_shorter_value_counts_what_it_frees() {
    let value = vec![0x11u8; 10 * 1024];
    for policy in POLICIES {
        let cache = cache(policy, 16, LIMIT);
        cache.rpush(b"l", &[&value, &value], None).expect("RPUSH");
        let before = cache.bytes_used();
        cache.lset(b"l", 0, b"y").expect("LSET");
        // Each element is counted as the allocator sizes its box.
        let freed = boxed_bytes(value.len()) - boxed_bytes(1);
        assert_eq!(cache.bytes_used(), before - freed, "{policy:?}");
        cache.lset(b"l", 1, &value[..20]).expect("LSET");
        assert!(Cache::delete(&cache, b"l"));
        assert_eq!(cache.bytes_used(), 0, "{policy:?}: bytes counted wrong");
    }
}

/// LFU and random eviction pass over the collection being written: a hash
/// that alone fills the cache is refused its next field rather than evicted
/// to make room for it.
#[test]
fn lfu_and_random_do_not_evict_the_collection_being_written() {
    let value = vec![0x22u8; 10 * 1024];
    for policy in [EvictionPolicy::Lfu, EvictionPolicy::Random] {
        let cache = cache(policy, 16, LIMIT);
        let mut written = 0;
        let refused = (0..1000).find_map(|i| match cache.hset(b"h", &field(i), &value, None) {
            Ok(_) => {
                written += 1;
                None
            }
            Err(e) => Some(e),
        });
        assert_eq!(refused, Some(CacheError::OutOfMemory), "{policy:?}");
        assert_eq!(
            cache.hlen(b"h").unwrap(),
            written,
            "{policy:?}: hash evicted"
        );
    }
}

/// A full table's eviction passes over the key being created: it evicts a
/// collection of the type only if one of another key is there.
#[test]
fn a_full_table_eviction_passes_over_the_key_being_created() {
    for policy in POLICIES {
        let cache = cache(policy, 8, 64 * 1024 * 1024);
        cache.hset(b"k", b"f", b"v", None).unwrap();
        cache.lpush(b"k2", &[b"v"], None).unwrap();
        cache.sadd(b"k3", &[b"v"], None).unwrap();
        for (value_type, key) in [
            (ValueType::Hash, &b"k"[..]),
            (ValueType::List, b"k2"),
            (ValueType::Set, b"k3"),
        ] {
            assert!(
                matches!(cache.evict_collection(value_type, key), Evicted::Nothing),
                "{policy:?} {value_type:?}: evicted the key being created"
            );
            assert_eq!(cache.collection_type(key), Some(value_type), "{policy:?}");
        }
    }
}

/// A full table evicts the least read collection of its sample: with half
/// of the hashes read often, creates that evict a quarter of the table
/// leave almost every one read.
#[test]
fn a_full_table_evicts_the_least_read_of_its_sample() {
    const SLOTS: usize = (1 << 8) * 8 / 4;
    let cache = cache(EvictionPolicy::Lfu, 8, 64 * 1024 * 1024);
    for i in 0..SLOTS {
        cache
            .hset(format!("c{i}").as_bytes(), b"f", b"v", None)
            .unwrap();
    }
    assert_eq!(cache.hash_count(), SLOTS, "the table is not full");
    for _ in 0..20 {
        for i in (0..SLOTS).step_by(2) {
            cache.hget(format!("c{i}").as_bytes(), b"f").unwrap();
        }
    }
    for i in 0..SLOTS / 4 {
        cache
            .hset(format!("n{i}").as_bytes(), b"f", b"v", None)
            .unwrap();
    }
    let read_kept = (0..SLOTS)
        .step_by(2)
        .filter(|i| cache.collection_type(format!("c{i}").as_bytes()).is_some())
        .count();
    assert!(
        read_kept >= SLOTS / 2 - SLOTS / 16,
        "{read_kept} of {} hashes read kept",
        SLOTS / 2
    );
}

/// Many writers creating hashes in a full table: an eviction can lose its
/// victim to another writer's, so a create tries more than once, and none is
/// refused.
#[test]
fn concurrent_creates_in_a_full_table_are_not_refused() {
    const THREADS: u32 = 16;
    for policy in POLICIES {
        let cache = Arc::new(cache(policy, 8, 64 * 1024 * 1024));
        let start = Arc::new(std::sync::Barrier::new(THREADS as usize));
        let threads: Vec<_> = (0..THREADS)
            .map(|t| {
                let (cache, start) = (Arc::clone(&cache), Arc::clone(&start));
                std::thread::spawn(move || {
                    start.wait();
                    let mut refused = 0;
                    for i in 0..2000u32 {
                        let key = format!("t{t}-{i}");
                        if cache.hset(key.as_bytes(), b"f", b"v", None).is_err() {
                            refused += 1;
                        }
                    }
                    refused
                })
            })
            .collect();
        let refused: u32 = threads.into_iter().map(|t| t.join().unwrap()).sum();
        assert_eq!(refused, 0, "{policy:?}: {refused} creates refused");
    }
}

/// Many writers of many more collections than threads, at the memory limit:
/// an eviction whose victim another writer took, or whose create has not
/// published it yet, is tried again rather than refusing the write.
#[test]
fn concurrent_collection_writes_at_the_limit_are_not_refused() {
    const THREADS: u32 = 16;
    let value = vec![0x33u8; 1024];
    for policy in POLICIES {
        let cache = Arc::new(cache(policy, 14, 1024 * 1024));
        let start = Arc::new(std::sync::Barrier::new(THREADS as usize));
        let threads: Vec<_> = (0..THREADS)
            .map(|t| {
                let (cache, start, value) = (Arc::clone(&cache), Arc::clone(&start), value.clone());
                std::thread::spawn(move || {
                    start.wait();
                    let mut refused = 0;
                    for i in 0..3000u32 {
                        let key = format!("k{}", (i * THREADS + t) % 20_000);
                        let key = key.as_bytes();
                        let res = match i % 3 {
                            0 => cache.hset(key, b"f", &value, None).map(|_| ()),
                            1 => cache.lpush(key, &[&value], None).map(|_| ()),
                            _ => cache.sadd(key, &[&value], None).map(|_| ()),
                        };
                        match res {
                            Ok(()) | Err(CacheError::WrongType) => {}
                            Err(_) => refused += 1,
                        }
                    }
                    refused
                })
            })
            .collect();
        let refused: u32 = threads.into_iter().map(|t| t.join().unwrap()).sum();
        assert_eq!(refused, 0, "{policy:?}: {refused} writes refused");
        cache.flush();
        assert_eq!(cache.bytes_used(), 0, "{policy:?}: bytes leaked");
    }
}

/// A create makes room for its base bytes (its key and metadata) as for
/// its elements: sets of one small member under 10 KB keys keep the
/// estimate at the limit.
#[test]
fn a_create_makes_room_for_its_base_bytes() {
    for policy in POLICIES {
        let cache = cache(policy, 16, SMALL_LIMIT);
        for i in 0..500 {
            let mut key = vec![b'k'; 10 * 1024];
            key.extend_from_slice(format!("{i}").as_bytes());
            cache.sadd(&key, &[b"m"], None).expect("SADD");
            let used = cache.estimated_memory_used();
            assert!(
                used <= SMALL_LIMIT,
                "{policy:?}: {used} bytes estimated after {i}"
            );
        }
    }
}

/// Bytes are counted before the write: a DEL of the collection between its
/// write and the settling of its bytes subtracts them, and must find them
/// counted, or `bytes_used` wraps below zero.
#[test]
fn bytes_are_counted_before_the_write() {
    for policy in POLICIES {
        let cache = cache(policy, 16, LIMIT);
        PAUSE.set(Some((Pause::Settle, |c| {
            assert!(Cache::delete(c, b"h"));
            assert!(
                c.bytes_used() < 1 << 40,
                "{} bytes: wrapped",
                c.bytes_used()
            );
        })));
        cache
            .hset(b"h", b"field", &[0u8; 1000], None)
            .expect("HSET");
        assert!(PAUSE.get().is_none(), "the write did not pause");
        assert_eq!(cache.bytes_used(), 0, "{policy:?}");
    }
}

/// A write whose element fits under the limit, but not with the base bytes
/// of its collection, is refused before anything is evicted for it. The
/// longest value that fits with them is stored.
#[test]
fn a_write_that_cannot_fit_with_its_base_bytes_evicts_nothing() {
    const SMALL_LIMIT: usize = 100 * 1024;
    let key = b"key";
    let base = largest_collection_base_bytes(key.len());
    for policy in POLICIES {
        for (name, write) in WRITES {
            let label = format!("{policy:?} {name}");
            // The longest value a write to an empty cache stores. What a
            // value is counted as is rounded as the allocator rounds it, so
            // it is searched for rather than worked out.
            let stores = |n: usize| {
                // The fit does not depend on the table's size: the smallest.
                let empty = cache(policy, 4, SMALL_LIMIT);
                empty.set_fragmentation_ratio(100);
                match write(&empty, key, &vec![2u8; n]) {
                    Ok(()) => true,
                    Err(CacheError::ValueTooLong) => false,
                    Err(e) => panic!("{label}: {n} bytes: {e}"),
                }
            };
            let (mut fits, mut over) = (0, SMALL_LIMIT);
            while over - fits > 1 {
                let mid = (fits + over) / 2;
                if stores(mid) { fits = mid } else { over = mid }
            }
            assert!(
                fits + base <= SMALL_LIMIT,
                "{label}: base bytes not counted"
            );

            let cache = cache(policy, 16, SMALL_LIMIT);
            for i in 0..50 {
                Cache::set(&cache, format!("s{i}").as_bytes(), &[1u8; 1_000], None).expect("SET");
            }
            cache.set_fragmentation_ratio(100);
            for over in [1, base / 2, base] {
                assert_eq!(
                    write(&cache, key, &vec![2u8; fits + over]),
                    Err(CacheError::ValueTooLong),
                    "{label}: {over} bytes over"
                );
                assert_eq!(cache.string_count(), 50, "{label}: evicted for nothing");
            }
            write(&cache, key, &vec![2u8; fits])
                .unwrap_or_else(|e| panic!("{label}: the longest value refused: {e}"));
        }
    }
}

/// Writes to fields already there settle to what they changed, not to what
/// they reserved: `bytes_used` stays as it was.
#[test]
fn rewriting_a_field_does_not_grow_the_count() {
    for policy in POLICIES {
        let cache = cache(policy, 16, LIMIT);
        let fields: [(&[u8], &[u8]); 2] = [(b"a", &[1u8; 500]), (b"b", &[2u8; 700])];
        cache.hmset(b"h", &fields, None).expect("HMSET");
        cache.hincrby(b"h", b"n", 1).expect("HINCRBY");
        let before = cache.bytes_used();
        for _ in 0..3 {
            cache.hmset(b"h", &fields, None).expect("HMSET");
            assert_eq!(cache.bytes_used(), before, "{policy:?}: HMSET");
            cache.hset(b"h", b"a", &[3u8; 500], None).expect("HSET");
            assert_eq!(cache.bytes_used(), before, "{policy:?}: HSET");
            cache.hsetnx(b"h", b"a", &[4u8; 900], None).expect("HSETNX");
            assert_eq!(cache.bytes_used(), before, "{policy:?}: HSETNX");
            cache.hincrby(b"h", b"n", 1).expect("HINCRBY");
            assert_eq!(cache.bytes_used(), before, "{policy:?}: HINCRBY");
        }
        assert!(Cache::delete(&cache, b"h"));
        assert_eq!(cache.bytes_used(), 0, "{policy:?}: bytes counted wrong");
    }
}

/// The policies that fill a table's hash slots: S3-FIFO's queues evict
/// before they are all taken.
const FILLING_POLICIES: [EvictionPolicy; 2] = [EvictionPolicy::Lfu, EvictionPolicy::Random];

/// A table of `2^power` hashtable buckets, its hash slots all taken by `c{i}`.
fn full_table(policy: EvictionPolicy, power: u8) -> (HeapCache, usize) {
    let cache = cache(policy, power, 64 * 1024 * 1024);
    let slots = (1 << power) * 8 / 4;
    for i in 0..slots {
        cache
            .hset(format!("c{i}").as_bytes(), b"f", b"v", None)
            .unwrap();
    }
    assert_eq!(
        cache.hash_count(),
        slots,
        "{policy:?}: the table is not full"
    );
    (cache, slots)
}

/// Run `f` on a thread of its own, and fail if it has not returned within
/// a minute: a create that cannot find a slot must not spin.
fn bounded<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> R {
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || tx.send(f()).unwrap());
    rx.recv_timeout(std::time::Duration::from_secs(60))
        .expect("the create did not return")
}

/// A create in a full table takes the slot its eviction freed: no other
/// create can take it between the eviction and the create's use of it.
#[test]
fn a_create_takes_the_slot_its_eviction_freed() {
    for policy in FILLING_POLICIES {
        let (cache, slots) = full_table(policy, 4);
        // Another writer's create, between the eviction and the take.
        fn take(cache: &HeapCache) {
            assert!(
                cache.hash_storage.allocate().is_none(),
                "the slot freed is free for any create"
            );
        }
        PAUSE.set(Some((Pause::SlotFreed, take)));
        cache.hset(b"new", b"f", b"v", None).expect("HSET");
        PAUSE.set(None);
        assert_eq!(cache.hash_count(), slots, "{policy:?}");
        assert!(
            cache.hexists(b"new", b"f").unwrap(),
            "{policy:?}: the create lost"
        );
        let left = (0..slots)
            .filter(|i| cache.collection_type(format!("c{i}").as_bytes()).is_some())
            .count();
        assert_eq!(left, slots - 1, "{policy:?}: more than one evicted");
    }
}

thread_local! {
    static EVICTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Index every hash in storage that the hashtable does not, under its slot's
/// current generation.
fn republish(cache: &HeapCache) {
    for idx in 0..cache.hash_storage.capacity() as u32 {
        let generation = cache.hash_storage.get(idx).unwrap().generation();
        if let Some(key) = cache.hash_storage.get_key(idx, generation) {
            let loc = TypedLocation::with_type(ValueType::Hash, idx, generation);
            let _ = cache
                .hashtable
                .insert(&key, loc.to_location(), &cache.multi_type_verifier())
                .expect("republish");
        }
    }
}

/// Run an HSET of a new key in `cache` on a thread of its own, with
/// `on_evict` run, after republishing every hash, between each eviction's
/// sample and its unlink. Returns how many evictions it made and its
/// result.
fn create_with(
    cache: &Arc<HeapCache>,
    on_evict: fn(&HeapCache),
) -> (usize, Result<(), CacheError>) {
    let cache = Arc::clone(cache);
    bounded(move || {
        thread_local! {
            static ON_EVICT: std::cell::Cell<Option<fn(&HeapCache)>> =
                const { std::cell::Cell::new(None) };
        }
        fn sample(cache: &HeapCache) {
            republish(cache);
            PAUSE.set(Some((Pause::Evict, evict)));
        }
        fn evict(cache: &HeapCache) {
            EVICTIONS.set(EVICTIONS.get() + 1);
            ON_EVICT.get().unwrap()(cache);
            PAUSE.set(Some((Pause::Sample, sample)));
        }
        ON_EVICT.set(Some(on_evict));
        EVICTIONS.set(0);
        PAUSE.set(Some((Pause::Sample, sample)));
        let result = cache.hset(b"new", b"f", b"v", None).map(|_| ());
        PAUSE.set(None);
        (EVICTIONS.get(), result)
    })
}

/// A create whose every eviction finds its victim unlinked by another
/// write that has not yet freed its slot (here, every entry unlinked
/// between the sample and the unlink, the slots left as they are) is
/// refused after `FULL_TABLE_WAITS + 1` of them, and does not spin.
#[test]
fn a_create_whose_evictions_are_all_lost_is_refused() {
    for policy in FILLING_POLICIES {
        let (cache, _) = full_table(policy, 4);
        let (evictions, refused) = create_with(&Arc::new(cache), |cache| cache.hashtable.clear());
        assert_eq!(refused, Err(CacheError::OutOfMemory), "{policy:?}");
        assert_eq!(evictions, FULL_TABLE_WAITS + 1, "{policy:?}");
    }
}

/// A create whose every eviction loses its victim to another write that
/// frees the slot (here, every entry unlinked and every slot freed and
/// taken again, by the same key, between each sample and its unlink) passes
/// over at most the table's slot count of them, then is refused.
#[test]
fn a_create_whose_victims_are_all_freed_by_others_is_refused() {
    for policy in FILLING_POLICIES {
        let (cache, slots) = full_table(policy, 4);
        let (evictions, refused) = create_with(&Arc::new(cache), |cache| {
            cache.hashtable.clear();
            for idx in 0..cache.hash_storage.capacity() as u32 {
                let generation = cache.hash_storage.get(idx).unwrap().generation();
                let key = cache.hash_storage.get_key(idx, generation).unwrap();
                cache.hash_storage.reclaim(idx);
                cache.hash_storage.init_slot(idx, &key, None, 0);
            }
        });
        assert_eq!(refused, Err(CacheError::OutOfMemory), "{policy:?}");
        assert_eq!(evictions, slots + 1, "{policy:?}");
    }
}

/// A table whose slots are all taken by creates that have not written
/// their collections has nothing to evict: a create waits on them for
/// `FULL_TABLE_WAITS` rounds, then is refused, and does not spin.
#[test]
fn a_table_with_nothing_to_evict_refuses_a_create() {
    for policy in POLICIES {
        let cache = Arc::new(cache(policy, 8, 64 * 1024 * 1024));
        while cache.hash_storage.allocate().is_some() {}
        let (rounds, refused) = bounded({
            let cache = Arc::clone(&cache);
            move || {
                fn count(_: &HeapCache) {
                    EVICTIONS.set(EVICTIONS.get() + 1);
                    PAUSE.set(Some((Pause::Sample, count)));
                }
                EVICTIONS.set(0);
                PAUSE.set(Some((Pause::Sample, count)));
                let refused = cache.hset(b"new", b"f", b"v", None).map(|_| ());
                PAUSE.set(None);
                (EVICTIONS.get(), refused)
            }
        });
        assert_eq!(refused, Err(CacheError::OutOfMemory), "{policy:?}");
        assert_eq!(rounds, FULL_TABLE_WAITS + 1, "{policy:?}");
    }
}

/// The sample passes over a create that has written its collection but not
/// yet published it: with every slot but one held by such creates, a create
/// evicts the one collection published, in its first round.
#[test]
fn a_full_table_eviction_passes_over_unpublished_creates() {
    for policy in FILLING_POLICIES {
        let cache = cache(policy, 8, 64 * 1024 * 1024);
        cache.hset(b"published", b"f", b"v", None).unwrap();
        while let Some((idx, _)) = cache.hash_storage.allocate() {
            let key = format!("u{idx}");
            cache.hash_storage.init_slot(idx, key.as_bytes(), None, 0);
        }
        assert!(
            matches!(
                cache.evict_collection(ValueType::Hash, b"new"),
                Evicted::Slot(_)
            ),
            "{policy:?}: sampled a create not yet published"
        );
        assert_eq!(cache.collection_type(b"published"), None, "{policy:?}");
    }
}

/// `reclaim` keeps the slot off the free list for lists and sets too.
#[test]
fn a_create_of_any_type_keeps_the_slot_its_eviction_freed() {
    for (name, write) in WRITES {
        let cache = cache(EvictionPolicy::Lfu, 8, 64 * 1024 * 1024);
        let slots = (1 << 8) * 8 / 4;
        for i in 0..slots {
            write(&cache, format!("c{i}").as_bytes(), b"v").unwrap();
        }
        fn take(cache: &HeapCache) {
            let free = [
                cache.hash_storage.occupied() as usize == cache.hash_storage.capacity()
                    && cache.hash_storage.allocate().is_some(),
                cache.list_storage.occupied() as usize == cache.list_storage.capacity()
                    && cache.list_storage.allocate().is_some(),
                cache.set_storage.occupied() as usize == cache.set_storage.capacity()
                    && cache.set_storage.allocate().is_some(),
            ];
            assert_eq!(free, [false; 3], "the slot freed is free for any create");
            EVICTIONS.set(1);
        }
        EVICTIONS.set(0);
        PAUSE.set(Some((Pause::SlotFreed, take)));
        write(&cache, b"new", b"v").unwrap();
        PAUSE.set(None);
        assert_eq!(EVICTIONS.get(), 1, "{name}: no eviction kept its slot");
        let n = cache.hash_count() + cache.list_count() + cache.set_count();
        assert_eq!(n, slots, "{name}");
    }
}

/// Collection writes count towards the next calibration of the
/// fragmentation ratio, as string writes do.
#[test]
fn collection_writes_count_towards_calibration() {
    let cache = cache(EvictionPolicy::S3Fifo, 8, LIMIT);
    for (name, write) in WRITES {
        let before = cache.ops_counter.load(Ordering::Relaxed);
        write(&cache, name.as_bytes(), b"v").expect(name);
        assert!(
            cache.ops_counter.load(Ordering::Relaxed) > before,
            "{name}: not counted"
        );
    }
}
