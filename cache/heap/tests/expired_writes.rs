//! A write to a hash, list or set that has expired replaces it with a new
//! one holding only what the write stored.
//!
//! Expiry has one-second resolution, so each test stores its keys with a
//! one-second TTL and sleeps past it once.

use cache_core::{HashCache, ListCache, SetCache};
use heap_cache::HeapCache;
use std::sync::Barrier;
use std::time::Duration;

const SHORT: Option<Duration> = Some(Duration::from_secs(1));
const LONG: Option<Duration> = Some(Duration::from_secs(3600));

fn cache() -> HeapCache {
    HeapCache::builder()
        .memory_limit(64 * 1024 * 1024)
        .hashtable_power(16)
        .data_structures(true)
        .initial_fragmentation_ratio(100)
        .build()
        .unwrap()
}

/// Sleep until items stored with the TTL `SHORT` have expired.
fn expire() {
    std::thread::sleep(Duration::from_millis(2100));
}

fn hash_with_old_fields(cache: &HeapCache, key: &[u8]) {
    cache.hset(key, b"old", b"1", SHORT).unwrap();
    cache.hset(key, b"f", b"old", SHORT).unwrap();
}

#[test]
fn hset_on_an_expired_hash_stores_a_readable_field() {
    let cache = cache();
    hash_with_old_fields(&cache, b"h");
    expire();
    assert_eq!(cache.hset(b"h", b"f", b"new", None).unwrap(), 1);
    assert_eq!(
        cache.hget(b"h", b"f").unwrap().as_deref(),
        Some(&b"new"[..])
    );
    assert_eq!(cache.hget(b"h", b"old").unwrap(), None);
    assert_eq!(cache.hlen(b"h").unwrap(), 1);
}

#[test]
fn hmset_on_an_expired_hash_stores_readable_fields() {
    let cache = cache();
    hash_with_old_fields(&cache, b"h");
    expire();
    let fields: [(&[u8], &[u8]); 2] = [(b"f", b"new"), (b"g", b"2")];
    assert_eq!(cache.hmset(b"h", &fields, None).unwrap(), 2);
    assert_eq!(
        cache.hget(b"h", b"f").unwrap().as_deref(),
        Some(&b"new"[..])
    );
    assert_eq!(cache.hget(b"h", b"g").unwrap().as_deref(), Some(&b"2"[..]));
    assert_eq!(cache.hlen(b"h").unwrap(), 2);
}

#[test]
fn hsetnx_on_an_expired_hash_stores_a_readable_field() {
    let cache = cache();
    hash_with_old_fields(&cache, b"h");
    expire();
    // `f` existed in the expired hash; `g` did not.
    assert!(cache.hsetnx(b"h", b"f", b"new", None).unwrap());
    assert!(cache.hsetnx(b"h", b"g", b"2", None).unwrap());
    assert_eq!(
        cache.hget(b"h", b"f").unwrap().as_deref(),
        Some(&b"new"[..])
    );
    assert_eq!(cache.hget(b"h", b"g").unwrap().as_deref(), Some(&b"2"[..]));
    assert_eq!(cache.hget(b"h", b"old").unwrap(), None);
    assert_eq!(cache.hlen(b"h").unwrap(), 2);
}

#[test]
fn hincrby_on_an_expired_hash_stores_a_readable_field() {
    let cache = cache();
    hash_with_old_fields(&cache, b"h");
    expire();
    // `old` held 1 in the expired hash, which no longer counts.
    assert_eq!(cache.hincrby(b"h", b"old", 5).unwrap(), 5);
    assert_eq!(
        cache.hget(b"h", b"old").unwrap().as_deref(),
        Some(&b"5"[..])
    );
    assert_eq!(cache.hget(b"h", b"f").unwrap(), None);
    assert_eq!(cache.hlen(b"h").unwrap(), 1);
}

#[test]
fn lpush_on_an_expired_list_stores_a_readable_element() {
    let cache = cache();
    cache.rpush(b"l", &[b"old1", b"old2"], SHORT).unwrap();
    expire();
    assert_eq!(cache.lpush(b"l", &[b"new"], None).unwrap(), 1);
    assert_eq!(cache.lrange(b"l", 0, -1).unwrap(), vec![b"new".to_vec()]);
}

#[test]
fn rpush_on_an_expired_list_stores_a_readable_element() {
    let cache = cache();
    cache.rpush(b"l", &[b"old1", b"old2"], SHORT).unwrap();
    expire();
    assert_eq!(cache.rpush(b"l", &[b"new"], None).unwrap(), 1);
    assert_eq!(cache.lrange(b"l", 0, -1).unwrap(), vec![b"new".to_vec()]);
}

#[test]
fn pushx_on_an_expired_list_stores_nothing() {
    let cache = cache();
    cache.rpush(b"l", &[b"old"], SHORT).unwrap();
    expire();
    assert_eq!(cache.lpushx(b"l", &[b"new"]).unwrap(), 0);
    assert_eq!(cache.rpushx(b"l", &[b"new"]).unwrap(), 0);
    assert_eq!(cache.llen(b"l").unwrap(), 0);
}

#[test]
fn sadd_on_an_expired_set_stores_a_readable_member() {
    let cache = cache();
    cache.sadd(b"s", &[b"old", b"m"], SHORT).unwrap();
    expire();
    // `m` was a member of the expired set, so it is added again.
    assert_eq!(cache.sadd(b"s", &[b"m", b"new"], None).unwrap(), 2);
    let mut members = cache.smembers(b"s").unwrap();
    members.sort();
    assert_eq!(members, vec![b"m".to_vec(), b"new".to_vec()]);
}

/// The expired structure is freed once: after the replacement is deleted,
/// the tracked bytes are back where they started.
#[test]
fn replacing_an_expired_structure_frees_its_bytes() {
    let cache = cache();
    let start = cache.bytes_used();

    hash_with_old_fields(&cache, b"h");
    cache.rpush(b"l", &[b"old1", b"old2"], SHORT).unwrap();
    cache.sadd(b"s", &[b"old1", b"old2"], SHORT).unwrap();
    expire();

    cache.hset(b"h", b"new", b"v", LONG).unwrap();
    cache.rpush(b"l", &[b"new"], LONG).unwrap();
    cache.sadd(b"s", &[b"new"], LONG).unwrap();
    assert_eq!(cache.hget(b"h", b"old").unwrap(), None);
    assert_eq!(cache.hget(b"h", b"f").unwrap(), None);
    assert_eq!(cache.hlen(b"h").unwrap(), 1);
    assert_eq!(cache.llen(b"l").unwrap(), 1);
    assert_eq!(cache.scard(b"s").unwrap(), 1);
    assert_eq!(cache.hash_count(), 1);
    assert_eq!(cache.list_count(), 1);
    assert_eq!(cache.set_count(), 1);

    // Removing the last field, element or member deletes the key.
    cache.hdel(b"h", &[b"new"]).unwrap();
    cache.lpop(b"l").unwrap();
    cache.srem(b"s", &[b"new"]).unwrap();
    assert_eq!(cache.hash_count(), 0);
    assert_eq!(cache.list_count(), 0);
    assert_eq!(cache.set_count(), 0);
    assert_eq!(cache.bytes_used(), start);
}

/// As above, for a hash and a set large enough to change representation
/// (more than 8 fields, more than 16 members), whose sizes are counted per
/// field and member like small ones.
#[test]
fn replacing_a_large_expired_structure_frees_its_bytes() {
    let cache = cache();
    let start = cache.bytes_used();

    let names: Vec<Vec<u8>> = (0..40).map(|i| format!("m{i}").into_bytes()).collect();
    let names: Vec<&[u8]> = names.iter().map(Vec::as_slice).collect();
    for name in &names {
        cache.hset(b"h", name, b"value", SHORT).unwrap();
    }
    cache.sadd(b"s", &names, SHORT).unwrap();
    expire();

    cache.hset(b"h", b"new", b"v", LONG).unwrap();
    cache.sadd(b"s", &[b"new"], LONG).unwrap();
    assert_eq!(cache.hlen(b"h").unwrap(), 1);
    assert_eq!(cache.scard(b"s").unwrap(), 1);

    cache.hdel(b"h", &[b"new"]).unwrap();
    cache.srem(b"s", &[b"new"]).unwrap();
    assert_eq!(cache.hash_count(), 0);
    assert_eq!(cache.set_count(), 0);
    assert_eq!(cache.bytes_used(), start);
}

/// Removing fields and members one by one from a large hash and set, down
/// to empty, takes back exactly what adding them counted.
#[test]
fn emptying_a_large_structure_frees_its_bytes() {
    let cache = cache();
    let start = cache.bytes_used();
    let names: Vec<Vec<u8>> = (0..40).map(|i| format!("m{i}").into_bytes()).collect();
    let names: Vec<&[u8]> = names.iter().map(Vec::as_slice).collect();
    for name in &names {
        cache.hset(b"h", name, b"value", LONG).unwrap();
    }
    cache.sadd(b"s", &names, LONG).unwrap();
    for name in &names {
        cache.hdel(b"h", &[name]).unwrap();
        cache.srem(b"s", &[name]).unwrap();
    }
    assert_eq!(cache.hash_count(), 0);
    assert_eq!(cache.set_count(), 0);
    assert_eq!(cache.bytes_used(), start);
}

const THREADS: usize = 4;
const KEYS: usize = 2000;

/// For each of `KEYS` keys, `setup` stores an item with the TTL `SHORT`.
/// After they expire, `THREADS` threads call `op(thread, key)` on each key
/// at once, and `check(key)` must hold. Panics naming the first key that
/// fails, and checks the tracked bytes once every key has been deleted with
/// `delete`.
fn race_on_expired(
    cache: &HeapCache,
    setup: impl Fn(&[u8]),
    op: impl Fn(usize, &[u8]) + Sync,
    check: impl Fn(&[u8]) -> bool,
    delete: impl Fn(&[u8]),
) {
    let start_bytes = cache.bytes_used();
    let key = |i: usize| format!("key-{i}").into_bytes();
    for i in 0..KEYS {
        setup(&key(i));
    }
    expire();
    let start = Barrier::new(THREADS);
    std::thread::scope(|s| {
        for t in 0..THREADS {
            let (start, op, key) = (&start, &op, &key);
            s.spawn(move || {
                for i in 0..KEYS {
                    start.wait();
                    op(t, &key(i));
                }
            });
        }
    });
    for i in 0..KEYS {
        assert!(check(&key(i)), "key {i}");
        delete(&key(i));
    }
    assert_eq!(cache.bytes_used(), start_bytes);
}

fn thread_field(t: usize) -> Vec<u8> {
    format!("t{t}").into_bytes()
}

#[test]
fn concurrent_hsets_on_an_expired_hash_all_land() {
    let cache = cache();
    race_on_expired(
        &cache,
        |key| hash_with_old_fields(&cache, key),
        |t, key| {
            cache.hset(key, &thread_field(t), b"v", LONG).unwrap();
        },
        |key| {
            let mut fields = cache.hkeys(key).unwrap();
            fields.sort();
            fields == (0..THREADS).map(thread_field).collect::<Vec<_>>()
        },
        |key| {
            let fields: Vec<_> = (0..THREADS).map(thread_field).collect();
            let fields: Vec<&[u8]> = fields.iter().map(Vec::as_slice).collect();
            cache.hdel(key, &fields).unwrap();
        },
    );
}

#[test]
fn concurrent_hincrby_on_an_expired_hash_all_count() {
    let cache = cache();
    race_on_expired(
        &cache,
        |key| hash_with_old_fields(&cache, key),
        |_, key| {
            cache.hincrby(key, b"old", 1).unwrap();
        },
        |key| cache.hgetall(key).unwrap() == vec![(b"old".to_vec(), THREADS.to_string().into())],
        |key| {
            cache.hdel(key, &[b"old"]).unwrap();
        },
    );
}

#[test]
fn concurrent_rpushes_on_an_expired_list_all_land() {
    let cache = cache();
    race_on_expired(
        &cache,
        |key| {
            cache.rpush(key, &[b"old1", b"old2"], SHORT).unwrap();
        },
        |t, key| {
            cache.rpush(key, &[&thread_field(t)], LONG).unwrap();
        },
        |key| {
            let mut items = cache.lrange(key, 0, -1).unwrap();
            items.sort();
            items == (0..THREADS).map(thread_field).collect::<Vec<_>>()
        },
        |key| {
            cache.lpop_count(key, THREADS).unwrap();
        },
    );
}

#[test]
fn concurrent_sadds_on_an_expired_set_all_land() {
    let cache = cache();
    race_on_expired(
        &cache,
        |key| {
            cache.sadd(key, &[b"old1", b"old2"], SHORT).unwrap();
        },
        |t, key| {
            cache.sadd(key, &[&thread_field(t)], LONG).unwrap();
        },
        |key| {
            let mut members = cache.smembers(key).unwrap();
            members.sort();
            members == (0..THREADS).map(thread_field).collect::<Vec<_>>()
        },
        |key| {
            let members: Vec<_> = (0..THREADS).map(thread_field).collect();
            let members: Vec<&[u8]> = members.iter().map(Vec::as_slice).collect();
            cache.srem(key, &members).unwrap();
        },
    );
}

/// A TTL under one second gives a structure that has expired when it is
/// created, as it gives a string. A write that creates one returns, rather
/// than replacing it again and again, and what it stored cannot be read.
#[test]
fn a_write_with_a_ttl_under_a_second_returns() {
    let (done, finished) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let cache = cache();
        let ttl = Some(Duration::from_millis(500));
        cache.hset(b"h", b"f", b"v", ttl).unwrap();
        let fields: [(&[u8], &[u8]); 1] = [(b"g", b"v")];
        cache.hmset(b"h2", &fields, ttl).unwrap();
        cache.hsetnx(b"h3", b"f", b"v", ttl).unwrap();
        cache.lpush(b"l", &[b"v"], ttl).unwrap();
        cache.rpush(b"l2", &[b"v"], ttl).unwrap();
        cache.sadd(b"s", &[b"v"], ttl).unwrap();
        assert_eq!(cache.hget(b"h", b"f").unwrap(), None);
        assert_eq!(cache.llen(b"l").unwrap(), 0);
        assert_eq!(cache.scard(b"s").unwrap(), 0);
        done.send(()).unwrap();
    });
    finished
        .recv_timeout(Duration::from_secs(30))
        .expect("a write with a TTL under a second did not return");
}
