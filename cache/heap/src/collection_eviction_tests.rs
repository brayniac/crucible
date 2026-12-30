//! Hashes, lists and sets are evicted as strings are (CRUCIBLE-109): their
//! writes make room under the memory limit, S3-FIFO tracks them, and a create
//! that finds its type's slots all taken evicts one of the type.

use super::*;

const POLICIES: [EvictionPolicy; 3] = [
    EvictionPolicy::S3Fifo,
    EvictionPolicy::Lfu,
    EvictionPolicy::Random,
];

const LIMIT: usize = 4 * 1024 * 1024;

fn cache(policy: EvictionPolicy, power: u8, limit: usize) -> HeapCache {
    HeapCache::builder()
        .eviction_policy(policy)
        .hashtable_power(power)
        .memory_limit(limit)
        .data_structures(true)
        .build()
        .expect("cache")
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
