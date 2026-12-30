//! A command that empties a hash, list or set removes it only if it is
//! still empty when it is unlinked: an element another client writes to it
//! first is kept, and a collection created again under the key is left
//! alone.
//!
//! Each race test runs two threads on one key. Thread A writes an element of
//! its own and removes it, emptying the collection. Thread B writes an
//! element of its own and then removes that element, which only B removes,
//! so the removal finds it unless the write was lost. Each test checks that
//! B lost none, and that once the key is gone no slot or byte is left.
//!
//! The threads run in rounds, each on a new cache. A slot's generation has 9
//! bits and a freed slot is the next one allocated, so a key emptied and
//! created again in a loop reuses one slot, and after 512 frees a location
//! read before them names the slot again (see `MAX_GENERATION`): it then
//! reaches the key's collection of that moment, so B's write would land and
//! not be lost. A round is short enough that no slot is freed 512 times:
//! each thread runs `ROUND` commands that can unlink the collection, so at
//! most `2 * ROUND` collections are unlinked. A create that loses to the
//! other thread's also frees the slot it took, which is not the slot the key
//! names.

use super::*;
use std::sync::Arc;
use std::sync::Barrier;

/// Iterations of each thread in a race test, over all rounds. Enough for
/// the code without the emptiness check under the unlink to lose writes in
/// each test, in debug and release builds: a release build runs each
/// iteration faster, so its threads overlap less often.
const ITERATIONS: u64 = if cfg!(debug_assertions) {
    200_000
} else {
    2_000_000
};

/// Iterations of each thread in one round. Each runs at most one command
/// per iteration that can unlink the collection, so a round unlinks at most
/// `2 * ROUND` collections; see the module doc for why no slot is freed 512
/// times.
const ROUND: u64 = 200;

fn new_cache() -> HeapCache {
    HeapCache::builder()
        .memory_limit(1024 * 1024)
        .hashtable_power(8)
        .data_structures(true)
        .build()
        .expect("cache")
}

/// Runs `a` on one thread and `b` on another, in rounds of `ROUND`
/// iterations each on a new cache, with the iteration number, and returns
/// after asserting that none of `b`'s calls reported a lost write. After
/// each round checks that `drain` leaves no slot and no byte accounted.
fn race(name: &str, a: fn(&HeapCache, u64), b: fn(&HeapCache, u64) -> bool, drain: fn(&HeapCache)) {
    let mut lost = 0u64;
    for round in 0..ITERATIONS / ROUND {
        let cache = Arc::new(new_cache());
        let start = Arc::new(Barrier::new(2));
        let a_thread = {
            let (cache, start) = (cache.clone(), start.clone());
            std::thread::spawn(move || {
                start.wait();
                for i in 0..ROUND {
                    a(&cache, i);
                }
            })
        };
        start.wait();
        for i in 0..ROUND {
            if !b(&cache, round * ROUND + i) {
                lost += 1;
            }
        }
        a_thread.join().expect("thread A");

        drain(&cache);
        assert_eq!(cache.len(), 0, "{name}: slots left occupied");
        assert_eq!(cache.bytes_used(), 0, "{name}: bytes left accounted");
    }
    assert_eq!(
        lost, 0,
        "{name}: {lost} of {ITERATIONS} acknowledged writes lost"
    );
}

fn delete_key(cache: &HeapCache) {
    cache.delete_item(b"k");
}

#[test]
fn hdel_emptying_a_hash_keeps_a_concurrent_hset() {
    race(
        "hdel",
        |c, _| {
            c.hset(b"k", b"a", b"v", None).unwrap();
            c.hdel(b"k", &[b"a"]).unwrap();
        },
        |c, i| {
            let field = i.to_be_bytes();
            assert_eq!(c.hset(b"k", &field, b"v", None).unwrap(), 1);
            c.hdel(b"k", &[&field]).unwrap() == 1
        },
        delete_key,
    );
}

#[test]
fn lpop_emptying_a_list_keeps_a_concurrent_push() {
    // A pushes to and pops from the head, B the tail, so each pops its own.
    race(
        "lpop",
        |c, _| {
            c.lpush(b"k", &[b"a"], None).unwrap();
            c.lpop(b"k").unwrap();
        },
        |c, i| {
            let value = i.to_be_bytes();
            c.rpush(b"k", &[&value], None).unwrap();
            c.rpop(b"k").unwrap().as_deref() == Some(&value[..])
        },
        delete_key,
    );
}

#[test]
fn rpop_emptying_a_list_keeps_a_concurrent_push() {
    race(
        "rpop",
        |c, _| {
            c.rpush(b"k", &[b"a"], None).unwrap();
            c.rpop(b"k").unwrap();
        },
        |c, i| {
            let value = i.to_be_bytes();
            c.lpush(b"k", &[&value], None).unwrap();
            c.lpop(b"k").unwrap().as_deref() == Some(&value[..])
        },
        delete_key,
    );
}

#[test]
fn pop_count_emptying_a_list_keeps_a_concurrent_push() {
    race(
        "lpop_count",
        |c, _| {
            c.lpush(b"k", &[b"a"], None).unwrap();
            c.lpop_count(b"k", 1).unwrap();
        },
        |c, i| {
            let value = i.to_be_bytes();
            c.rpush(b"k", &[&value], None).unwrap();
            c.rpop_count(b"k", 1).unwrap() == vec![value.to_vec()]
        },
        delete_key,
    );
}

#[test]
fn ltrim_emptying_a_list_keeps_a_concurrent_push() {
    // A's element is always the head when it trims the head off: B only
    // pushes to and pops from the tail.
    race(
        "ltrim",
        |c, _| {
            c.lpush(b"k", &[b"a"], None).unwrap();
            c.ltrim(b"k", 1, -1).unwrap();
        },
        |c, i| {
            let value = i.to_be_bytes();
            c.rpush(b"k", &[&value], None).unwrap();
            c.rpop(b"k").unwrap().as_deref() == Some(&value[..])
        },
        delete_key,
    );
}

#[test]
fn srem_emptying_a_set_keeps_a_concurrent_sadd() {
    race(
        "srem",
        |c, _| {
            c.sadd(b"k", &[b"a"], None).unwrap();
            c.srem(b"k", &[b"a"]).unwrap();
        },
        |c, i| {
            let member = i.to_be_bytes();
            assert_eq!(c.sadd(b"k", &[&member], None).unwrap(), 1);
            c.srem(b"k", &[&member]).unwrap() == 1
        },
        delete_key,
    );
}

/// SPOP takes any member, so this checks that every member added is popped
/// exactly once or is still in the set at the end of its round.
#[test]
fn spop_emptying_a_set_keeps_a_concurrent_sadd() {
    let mut lost = 0;
    for round in 0..ITERATIONS / ROUND {
        let cache = Arc::new(new_cache());
        let start = Arc::new(Barrier::new(2));
        let threads: Vec<_> = (0..2u64)
            .map(|t| {
                let (cache, start) = (cache.clone(), start.clone());
                std::thread::spawn(move || {
                    start.wait();
                    let mut popped = Vec::new();
                    for i in 0..ROUND {
                        let member = ((round * ROUND + i) * 2 + t).to_be_bytes();
                        assert_eq!(cache.sadd(b"k", &[&member], None).unwrap(), 1);
                        if t == 0 {
                            popped.extend(cache.spop(b"k").unwrap());
                        } else {
                            popped.extend(cache.spop_count(b"k", 1).unwrap());
                        }
                    }
                    popped
                })
            })
            .collect();
        let mut seen: Vec<Vec<u8>> = threads
            .into_iter()
            .flat_map(|t| t.join().expect("thread"))
            .collect();
        seen.extend(cache.smembers(b"k").unwrap());
        seen.sort();
        seen.dedup();
        lost += 2 * ROUND as usize - seen.len();

        cache.delete_item(b"k");
        assert_eq!(cache.len(), 0, "spop: slots left occupied");
        assert_eq!(cache.bytes_used(), 0, "spop: bytes left accounted");
    }
    let added = 2 * ITERATIONS;
    assert_eq!(lost, 0, "spop: {lost} of {added} acknowledged members lost");
}

/// Hashes the EXPIRE race test creates, over all rounds. Its window, while
/// the SET frees the hash, is narrow: a debug build seldom hits it, and a
/// release build hits it about once in 20,000 hashes.
const EXPIRE_HASHES: u64 = if cfg!(debug_assertions) {
    200_000
} else {
    500_000
};

/// An EXPIRE of a key whose hash a SET is replacing finds the key present,
/// as the hash or as the string: the hash's slot, which the SET frees after
/// indexing the string, is not taken for the key's.
#[test]
fn expire_against_a_set_over_a_hash_finds_the_key() {
    let mut absent = 0;
    for _ in 0..EXPIRE_HASHES / ROUND {
        let cache = Arc::new(new_cache());
        // The hash the main thread has created, 0 for none yet and
        // `u64::MAX` when the round is over; and the last one the EXPIRE
        // thread is done with.
        let created = Arc::new(AtomicU64::new(0));
        let done = Arc::new(AtomicU64::new(0));
        let expirer = {
            let (cache, created, done) = (cache.clone(), created.clone(), done.clone());
            std::thread::spawn(move || {
                let mut absent = 0;
                let mut last = 0;
                loop {
                    let n = created.load(Ordering::Acquire);
                    if n == u64::MAX {
                        return absent;
                    }
                    if n == last {
                        std::hint::spin_loop();
                        continue;
                    }
                    // The key is present until `done` says so: as the hash,
                    // then as the string that replaces it.
                    for _ in 0..3 {
                        if !cache.expire(b"k", Duration::from_secs(1000)).unwrap() {
                            absent += 1;
                        }
                    }
                    last = n;
                    done.store(n, Ordering::Release);
                }
            })
        };
        for n in 1..=ROUND {
            cache.delete_item(b"k");
            cache.hset(b"k", b"f", b"v", None).unwrap();
            created.store(n, Ordering::Release);
            // A varying delay, so the SET lands at varying points of the
            // EXPIREs.
            for _ in 0..n % 60 {
                std::hint::spin_loop();
            }
            cache.set(b"k", b"s", None).unwrap();
            while done.load(Ordering::Acquire) != n {
                std::hint::spin_loop();
            }
        }
        created.store(u64::MAX, Ordering::Release);
        absent += expirer.join().expect("expirer");

        cache.delete_item(b"k");
        assert_eq!(cache.len(), 0, "slots left occupied");
        assert_eq!(cache.bytes_used(), 0, "bytes left accounted");
    }
    assert_eq!(
        absent, 0,
        "EXPIRE of a present key answered absent {absent} times"
    );
}

/// The unlink names the collection the command emptied: one created again
/// under the key since is left alone.
#[test]
fn unlinking_an_emptied_collection_leaves_one_created_since() {
    let cache = new_cache();
    cache.hset(b"k", b"f", b"v", None).unwrap();
    let (idx, generation) = cache.lookup_typed(b"k", ValueType::Hash).unwrap().unwrap();
    let old = TypedLocation::with_type(ValueType::Hash, idx, generation);
    assert!(cache.delete_item(b"k"));
    cache.hset(b"k", b"g", b"v", None).unwrap();

    cache.unlink_if_empty(b"k", old);
    assert_eq!(cache.hget(b"k", b"g").unwrap().as_deref(), Some(&b"v"[..]));

    assert!(cache.delete_item(b"k"));
    assert_eq!(cache.len(), 0);
    assert_eq!(cache.bytes_used(), 0);
}

/// A write that lands between the removal of the last element and the
/// unlink keeps the collection.
#[test]
fn a_write_before_the_unlink_keeps_the_collection() {
    let cache = new_cache();
    cache.hset(b"k", b"f", b"v", None).unwrap();
    let (idx, generation) = cache.lookup_typed(b"k", ValueType::Hash).unwrap().unwrap();
    let loc = TypedLocation::with_type(ValueType::Hash, idx, generation);
    // HDEL's removal, without its unlink.
    let (_, freed) = cache
        .hash_storage
        .hdel(idx, generation, b"k", &[b"f"])
        .unwrap();
    cache.bytes_used.fetch_sub(freed, Ordering::Relaxed);
    assert_eq!(cache.hset(b"k", b"g", b"v", None).unwrap(), 1);

    cache.unlink_if_empty(b"k", loc);
    assert_eq!(cache.hget(b"k", b"g").unwrap().as_deref(), Some(&b"v"[..]));

    assert!(cache.delete_item(b"k"));
    assert_eq!(cache.len(), 0);
    assert_eq!(cache.bytes_used(), 0);
}

/// A DEL that frees a collection emptied but not yet unlinked answers that
/// the key was absent, as `collection_type` reports it, and the slot is
/// freed once. For a hash, a list and a set: each storage's `deallocate`
/// reads the emptiness itself.
#[test]
fn del_of_an_emptied_collection_answers_absent() {
    /// Store one element under `k`, and remove it through the storage, not
    /// the cache, so the collection is empty and still linked. Returns its
    /// location.
    type Empty = fn(&HeapCache) -> TypedLocation;
    let kinds: [(&str, Empty); 3] = [
        ("hash", |cache| {
            cache.hset(b"k", b"f", b"v", None).unwrap();
            let (idx, generation) = cache.lookup_typed(b"k", ValueType::Hash).unwrap().unwrap();
            let (_, freed) = cache
                .hash_storage
                .hdel(idx, generation, b"k", &[b"f"])
                .unwrap();
            cache.bytes_used.fetch_sub(freed, Ordering::Relaxed);
            TypedLocation::with_type(ValueType::Hash, idx, generation)
        }),
        ("list", |cache| {
            cache.rpush(b"k", &[b"v"], None).unwrap();
            let (idx, generation) = cache.lookup_typed(b"k", ValueType::List).unwrap().unwrap();
            let (_, freed) = cache.list_storage.lpop(idx, generation, b"k").unwrap();
            cache.bytes_used.fetch_sub(freed, Ordering::Relaxed);
            TypedLocation::with_type(ValueType::List, idx, generation)
        }),
        ("set", |cache| {
            cache.sadd(b"k", &[b"v"], None).unwrap();
            let (idx, generation) = cache.lookup_typed(b"k", ValueType::Set).unwrap().unwrap();
            let (_, freed) = cache
                .set_storage
                .srem(idx, generation, b"k", &[b"v"])
                .unwrap();
            cache.bytes_used.fetch_sub(freed, Ordering::Relaxed);
            TypedLocation::with_type(ValueType::Set, idx, generation)
        }),
    ];
    for (name, empty) in kinds {
        let cache = new_cache();
        let loc = empty(&cache);
        assert_eq!(cache.collection_type(b"k"), None, "{name}");

        assert!(
            !cache.delete_item(b"k"),
            "DEL of an empty {name} answered 1"
        );
        // The removal's unlink then finds nothing to free.
        cache.unlink_if_empty(b"k", loc);
        assert_eq!(cache.len(), 0, "{name}");
        assert_eq!(cache.bytes_used(), 0, "{name}");
    }
}

/// LTRIM subtracts the bytes of the elements it removes, so a list trimmed
/// to nothing leaves no byte accounted.
#[test]
fn ltrim_releases_the_bytes_it_trims() {
    let cache = new_cache();
    cache
        .rpush(b"k", &[b"a", b"bb", b"ccc", b"dddd", b"eeeee"], None)
        .unwrap();
    cache.ltrim(b"k", 1, -2).unwrap();
    assert_eq!(cache.lrange(b"k", 0, -1).unwrap().len(), 3);
    cache.ltrim(b"k", 1, 0).unwrap();
    assert_eq!(cache.collection_type(b"k"), None);
    assert_eq!(cache.len(), 0);
    assert_eq!(cache.bytes_used(), 0);
}

/// Each command that can empty a collection unlinks and frees it when it
/// does, with no DEL: no slot or byte is left.
#[test]
fn each_emptying_command_frees_the_collection() {
    type Empty = fn(&HeapCache);
    let commands: [(&str, Empty); 9] = [
        ("hdel", |c| {
            c.hset(b"k", b"f", b"v", None).unwrap();
            assert_eq!(c.hdel(b"k", &[b"f"]).unwrap(), 1);
        }),
        ("lpop", |c| {
            c.rpush(b"k", &[b"a"], None).unwrap();
            assert!(c.lpop(b"k").unwrap().is_some());
        }),
        ("rpop", |c| {
            c.rpush(b"k", &[b"a"], None).unwrap();
            assert!(c.rpop(b"k").unwrap().is_some());
        }),
        ("lpop_count", |c| {
            c.rpush(b"k", &[b"a", b"b"], None).unwrap();
            assert_eq!(c.lpop_count(b"k", 2).unwrap().len(), 2);
        }),
        ("rpop_count", |c| {
            c.rpush(b"k", &[b"a", b"b"], None).unwrap();
            assert_eq!(c.rpop_count(b"k", 2).unwrap().len(), 2);
        }),
        ("ltrim", |c| {
            c.rpush(b"k", &[b"a", b"b"], None).unwrap();
            c.ltrim(b"k", 2, -1).unwrap();
        }),
        ("srem", |c| {
            c.sadd(b"k", &[b"a"], None).unwrap();
            assert_eq!(c.srem(b"k", &[b"a"]).unwrap(), 1);
        }),
        ("spop", |c| {
            c.sadd(b"k", &[b"a"], None).unwrap();
            assert!(c.spop(b"k").unwrap().is_some());
        }),
        ("spop_count", |c| {
            c.sadd(b"k", &[b"a", b"b"], None).unwrap();
            assert_eq!(c.spop_count(b"k", 2).unwrap().len(), 2);
        }),
    ];
    for (name, empty) in commands {
        let cache = new_cache();
        empty(&cache);
        assert_eq!(cache.collection_type(b"k"), None, "{name}");
        assert_eq!(cache.len(), 0, "{name}: slot left occupied");
        assert_eq!(cache.bytes_used(), 0, "{name}: bytes left accounted");
    }
}
