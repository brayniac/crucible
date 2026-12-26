//! String commands on a key that holds a hash, list or set (CRUCIBLE-44).
//!
//! Each test runs once for each kind of collection. A few string keys are
//! stored first, so the collection's slot index differs from the string
//! slot index a SET of its key takes: when the two happened to be equal, a
//! SET replaced the collection even before the fix.

use super::*;
use std::sync::Barrier;

/// A collection kind: its name, its creation, and its length.
struct Kind {
    name: &'static str,
    create: fn(&HeapCache, &[u8], Option<Duration>),
    len: fn(&HeapCache, &[u8]) -> CacheResult<usize>,
    count: fn(&HeapCache) -> usize,
}

const KINDS: [Kind; 3] = [
    Kind {
        name: "hash",
        create: |c, k, ttl| {
            c.hset(k, b"f", b"v", ttl).unwrap();
        },
        len: |c, k| c.hlen(k),
        count: HeapCache::hash_count,
    },
    Kind {
        name: "list",
        create: |c, k, ttl| {
            c.rpush(k, &[b"v"], ttl).unwrap();
        },
        len: |c, k| c.llen(k),
        count: HeapCache::list_count,
    },
    Kind {
        name: "set",
        create: |c, k, ttl| {
            c.sadd(k, &[b"v"], ttl).unwrap();
        },
        len: |c, k| c.scard(k),
        count: HeapCache::set_count,
    },
];

fn cache() -> HeapCache {
    let cache = HeapCache::builder()
        .memory_limit(16 * 1024 * 1024)
        .hashtable_power(12)
        .data_structures(true)
        .build()
        .unwrap();
    for pad in [&b"pad0"[..], b"pad1", b"pad2"] {
        Cache::set(&cache, pad, b"x", None).unwrap();
    }
    cache
}

/// The cache's tracked bytes and entry count with only the padding keys.
fn baseline(cache: &HeapCache) -> (usize, usize) {
    (cache.bytes_used(), cache.len())
}

#[test]
fn reads_see_a_collection() {
    for kind in &KINDS {
        let cache = cache();
        (kind.create)(&cache, b"k", Some(Duration::from_secs(100)));
        let name = kind.name;
        assert!(Cache::get(&cache, b"k").is_none(), "{name}");
        assert!(cache.with_value(b"k", |_| ()).is_none(), "{name}");
        assert!(cache.get_value_ref(b"k").is_none(), "{name}");
        assert!(cache.get_with_cas(b"k").is_none(), "{name}");
        assert!(cache.with_value_cas(b"k", |_| ()).is_none(), "{name}");
        assert!(Cache::contains(&cache, b"k"), "{name}: EXISTS");
        assert_eq!(cache.live_type(b"k"), cache.key_type(b"k"), "{name}");
        assert_ne!(cache.live_type(b"k"), Some(ValueType::String), "{name}");
        assert!(cache.collection_type(b"k").is_some(), "{name}");
        let now = entry::current_time_secs();
        match Cache::expiry(&cache, b"k") {
            cache_core::KeyExpiry::At(at) => {
                assert!((now + 99..=now + 101).contains(&at), "{name}: TTL")
            }
            other => panic!("{name}: TTL {other:?}"),
        }
    }
}

#[test]
fn commands_that_need_a_string_answer_wrong_type() {
    for kind in &KINDS {
        let cache = cache();
        (kind.create)(&cache, b"k", None);
        let before = baseline(&cache);
        let name = kind.name;
        let wrong = |r: CacheResult<u64>, what: &str| {
            assert!(
                matches!(r, Err(CacheError::WrongType)),
                "{name}: {what} {r:?}"
            )
        };
        wrong(cache.increment(b"k", 1, Some(0), None), "INCR");
        wrong(cache.increment(b"k", 1, None, None), "incr");
        wrong(cache.decrement(b"k", 1, Some(0), None), "DECR");
        wrong(cache.append(b"k", b"x").map(|n| n as u64), "APPEND");
        wrong(cache.prepend(b"k", b"x").map(|n| n as u64), "PREPEND");
        wrong(cache.cas(b"k", b"x", None, 1).map(u64::from), "CAS");
        assert!(
            matches!(cache.add(b"k", b"x", None), Err(CacheError::KeyExists)),
            "{name}: ADD"
        );
        // Nothing was stored, and the collection is unchanged.
        assert_eq!(baseline(&cache), before, "{name}");
        assert_eq!((kind.len)(&cache, b"k").unwrap(), 1, "{name}");
    }
}

#[test]
fn set_and_replace_replace_a_collection() {
    for kind in &KINDS {
        for replace in [false, true] {
            let cache = cache();
            let (bytes, len) = baseline(&cache);
            (kind.create)(&cache, b"k", None);
            let name = kind.name;
            if replace {
                Cache::replace(&cache, b"k", b"x", None).unwrap();
            } else {
                Cache::set(&cache, b"k", b"x", None).unwrap();
            }
            // One entry, a string: the collection is gone and freed.
            assert_eq!((kind.count)(&cache), 0, "{name}");
            assert_eq!(cache.len(), len + 1, "{name}");
            assert_eq!(cache.live_type(b"k"), Some(ValueType::String), "{name}");
            assert_eq!(Cache::get(&cache, b"k").unwrap().value(), b"x", "{name}");
            assert!(
                matches!((kind.len)(&cache, b"k"), Err(CacheError::WrongType)),
                "{name}"
            );
            assert!(Cache::delete(&cache, b"k"), "{name}");
            assert_eq!((cache.bytes_used(), cache.len()), (bytes, len), "{name}");
        }
    }
}

#[test]
fn delete_removes_a_collection_and_returns_its_memory() {
    for kind in &KINDS {
        let cache = cache();
        let before = baseline(&cache);
        (kind.create)(&cache, b"k", None);
        let name = kind.name;
        assert!(cache.bytes_used() > before.0, "{name}");
        assert!(Cache::delete(&cache, b"k"), "{name}");
        assert!(!Cache::contains(&cache, b"k"), "{name}");
        assert_eq!(cache.live_type(b"k"), None, "{name}");
        assert_eq!(baseline(&cache), before, "{name}");
        assert!(!Cache::delete(&cache, b"k"), "{name}");
    }
}

/// An expired collection is absent to every string command, and is freed
/// when a write or EXISTS finds it.
#[test]
fn an_expired_collection_is_absent() {
    // Reads leave an expired item for a later write or eviction to free, as
    // they do an expired string.
    type Run = fn(&HeapCache) -> bool;
    let runs: [(&str, Run); 7] = [
        ("GET", |c| Cache::get(c, b"k").is_none()),
        ("EXISTS", |c| !Cache::contains(c, b"k")),
        ("TTL", |c| {
            Cache::expiry(c, b"k") == cache_core::KeyExpiry::Absent
        }),
        ("DEL", |c| !Cache::delete(c, b"k")),
        ("ADD", |c| Cache::add(c, b"k", b"1", None).is_ok()),
        ("INCR", |c| c.increment(b"k", 1, Some(0), None) == Ok(1)),
        ("APPEND", |c| {
            c.append(b"k", b"x") == Err(CacheError::KeyNotFound)
        }),
    ];
    // One cache per kind and command, all expiring together.
    let mut cases = Vec::new();
    for kind in &KINDS {
        for (what, run) in runs {
            let cache = cache();
            let before = baseline(&cache);
            (kind.create)(&cache, b"k", Some(Duration::from_secs(1)));
            cases.push((cache, before, kind, what, run));
        }
    }
    std::thread::sleep(Duration::from_millis(2100));
    for (cache, before, kind, what, run) in cases {
        let name = kind.name;
        assert!(run(&cache), "{name}: {what}");
        if !matches!(what, "GET" | "TTL") {
            assert_eq!((kind.count)(&cache), 0, "{name}: {what} left it");
        }
        Cache::delete(&cache, b"k");
        assert_eq!(baseline(&cache), before, "{name}: {what}");
    }
}

/// SET and DELETE of a key racing writes to its collection: no write lands
/// in a collection that is no longer indexed, the key never holds two
/// entries, and once it is deleted every byte is returned.
#[test]
fn set_and_delete_racing_collection_writes_leave_one_entry() {
    for kind in &KINDS {
        let cache = cache();
        let before = baseline(&cache);
        let name = kind.name;
        let rounds = 2000;
        let barrier = Barrier::new(3);
        std::thread::scope(|s| {
            // Collection writer: creates or extends the collection; a
            // WrongType means a string is there now.
            s.spawn(|| {
                barrier.wait();
                for i in 0..rounds {
                    let value = format!("v{i}");
                    let r = match name {
                        "hash" => cache.hset(b"k", value.as_bytes(), b"v", None).map(|_| ()),
                        "list" => cache.rpush(b"k", &[value.as_bytes()], None).map(|_| ()),
                        _ => cache.sadd(b"k", &[value.as_bytes()], None).map(|_| ()),
                    };
                    assert!(matches!(r, Ok(()) | Err(CacheError::WrongType)), "{r:?}");
                }
            });
            s.spawn(|| {
                barrier.wait();
                for i in 0..rounds {
                    if i % 2 == 0 {
                        Cache::set(&cache, b"k", b"x", None).unwrap();
                    } else {
                        Cache::delete(&cache, b"k");
                    }
                }
            });
            s.spawn(|| {
                barrier.wait();
                for _ in 0..rounds {
                    let r = cache.increment(b"k", 1, Some(0), None);
                    assert!(
                        matches!(
                            r,
                            Ok(_) | Err(CacheError::WrongType | CacheError::NotNumeric)
                        ),
                        "{r:?}"
                    );
                }
            });
        });
        assert!(cache.len() <= before.1 + 1, "{name}: two entries");
        Cache::delete(&cache, b"k");
        assert_eq!(baseline(&cache), before, "{name}");
        assert_eq!((kind.count)(&cache), 0, "{name}");
    }
}
