//! A command that empties a hash, list or set does not remove an element
//! another client has just written to it (CRUCIBLE-124).
//!
//! The command used to see the collection empty, release its lock, then look
//! the key up again and unlink whatever collection the entry named. A write
//! that landed in between was acknowledged and then freed with the
//! collection; a collection created again under the key in between was
//! removed.
//!
//! Each race test runs two threads on one key. Thread A writes an element of
//! its own and removes it, emptying the collection. Thread B writes an
//! element of its own and then removes that element, which only B removes,
//! so the removal finds it unless the write was lost. Each test checks that
//! B lost none, and that once the key is gone no slot or byte is left.

use super::*;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

/// Iterations of each thread in a race test. Enough for the old code to
/// lose writes in each test, in debug and release builds: a release build
/// runs each iteration faster, so its threads overlap less often.
const ITERATIONS: u64 = if cfg!(debug_assertions) {
    200_000
} else {
    2_000_000
};

fn new_cache() -> HeapCache {
    HeapCache::builder()
        .memory_limit(64 * 1024 * 1024)
        .data_structures(true)
        .build()
        .expect("cache")
}

/// Runs `a` and `b` on two threads, each `ITERATIONS` times with the
/// iteration number, and returns how many of `b`'s calls reported a lost
/// write. Then checks that `drain` leaves no slot and no byte accounted.
fn race(name: &str, a: fn(&HeapCache, u64), b: fn(&HeapCache, u64) -> bool, drain: fn(&HeapCache)) {
    let cache = Arc::new(new_cache());
    let start = Arc::new(std::sync::Barrier::new(2));
    let stop = Arc::new(AtomicBool::new(false));
    let a_thread = {
        let (cache, start, stop) = (cache.clone(), start.clone(), stop.clone());
        std::thread::spawn(move || {
            start.wait();
            let mut i = 0;
            while !stop.load(Ordering::Relaxed) {
                a(&cache, i);
                i += 1;
            }
        })
    };
    start.wait();
    let mut lost = 0u64;
    for i in 0..ITERATIONS {
        if !b(&cache, i) {
            lost += 1;
        }
    }
    stop.store(true, Ordering::Relaxed);
    a_thread.join().expect("thread A");
    assert_eq!(
        lost, 0,
        "{name}: {lost} of {ITERATIONS} acknowledged writes lost"
    );

    drain(&cache);
    assert_eq!(cache.len(), 0, "{name}: slots left occupied");
    assert_eq!(cache.bytes_used(), 0, "{name}: bytes left accounted");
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
/// exactly once or is still in the set at the end.
#[test]
fn spop_emptying_a_set_keeps_a_concurrent_sadd() {
    let cache = Arc::new(new_cache());
    let start = Arc::new(std::sync::Barrier::new(2));
    let threads: Vec<_> = (0..2u64)
        .map(|t| {
            let (cache, start) = (cache.clone(), start.clone());
            std::thread::spawn(move || {
                start.wait();
                let mut popped = Vec::new();
                for i in 0..ITERATIONS {
                    let member = (i * 2 + t).to_be_bytes();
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
    let added = 2 * ITERATIONS as usize;
    seen.sort();
    seen.dedup();
    let lost = added - seen.len();
    assert_eq!(lost, 0, "spop: {lost} of {added} acknowledged members lost");

    cache.delete_item(b"k");
    assert_eq!(cache.len(), 0, "spop: slots left occupied");
    assert_eq!(cache.bytes_used(), 0, "spop: bytes left accounted");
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
    let (_, freed) = cache.hash_storage.hdel(idx, generation, &[b"f"]).unwrap();
    cache.bytes_used.fetch_sub(freed, Ordering::Relaxed);
    assert_eq!(cache.hset(b"k", b"g", b"v", None).unwrap(), 1);

    cache.unlink_if_empty(b"k", loc);
    assert_eq!(cache.hget(b"k", b"g").unwrap().as_deref(), Some(&b"v"[..]));

    assert!(cache.delete_item(b"k"));
    assert_eq!(cache.len(), 0);
    assert_eq!(cache.bytes_used(), 0);
}

/// A collection found empty is dead until it is unlinked: a write creates
/// a new collection, the unlink of the dead one leaves that one alone, and
/// each slot is freed once.
#[test]
fn a_write_after_the_emptiness_check_creates_a_new_collection() {
    for kind in ["hash", "list", "set"] {
        let cache = new_cache();
        let write = |c: &HeapCache, v: &[u8]| {
            match kind {
                "hash" => c.hset(b"k", v, b"v", None),
                "list" => c.rpush(b"k", &[v], None),
                _ => c.sadd(b"k", &[v], None),
            }
            .unwrap();
        };
        let len = |c: &HeapCache| match kind {
            "hash" => c.hlen(b"k").unwrap(),
            "list" => c.llen(b"k").unwrap(),
            _ => c.scard(b"k").unwrap(),
        };
        let value_type = match kind {
            "hash" => ValueType::Hash,
            "list" => ValueType::List,
            _ => ValueType::Set,
        };
        write(&cache, b"a");
        let (idx, generation) = cache.lookup_typed(b"k", value_type).unwrap().unwrap();
        let loc = TypedLocation::with_type(value_type, idx, generation);
        // Empty it through the storage, then run only the emptiness check
        // and kill of `unlink_if_empty`, as if its thread stopped there.
        let (freed, killed) = match kind {
            "hash" => {
                let (_, freed) = cache.hash_storage.hdel(idx, generation, &[b"a"]).unwrap();
                (freed, cache.hash_storage.kill_if_empty(idx, generation))
            }
            "list" => {
                let (_, freed) = cache.list_storage.lpop(idx, generation).unwrap();
                (freed, cache.list_storage.kill_if_empty(idx, generation))
            }
            _ => {
                let (_, freed) = cache.set_storage.srem(idx, generation, &[b"a"]).unwrap();
                (freed, cache.set_storage.kill_if_empty(idx, generation))
            }
        };
        cache
            .bytes_used
            .fetch_sub(freed + killed.expect("empty"), Ordering::Relaxed);
        // The dead collection reads as absent.
        assert_eq!(len(&cache), 0, "{kind}");
        assert_eq!(cache.collection_type(b"k"), None, "{kind}");

        write(&cache, b"b");
        assert_eq!(len(&cache), 1, "{kind}");
        // The dead entry's key no longer verifies, so the write indexed a
        // new collection beside it. The rest of `unlink_if_empty` unlinks
        // the dead one by its location and frees its slot.
        assert!(cache.hashtable.remove(b"k", loc.to_location()), "{kind}");
        cache.deallocate_typed_slot(loc);
        assert_eq!(len(&cache), 1, "{kind}");

        assert!(cache.delete_item(b"k"), "{kind}");
        assert_eq!(cache.len(), 0, "{kind}: slots left occupied");
        assert_eq!(cache.bytes_used(), 0, "{kind}: bytes left accounted");
    }
}

/// A DEL that frees a collection emptied but not yet unlinked answers that
/// the key was absent, as `collection_type` reports it, and the slot is
/// freed once.
#[test]
fn del_of_an_emptied_collection_answers_absent() {
    let cache = new_cache();
    cache.hset(b"k", b"f", b"v", None).unwrap();
    let (idx, generation) = cache.lookup_typed(b"k", ValueType::Hash).unwrap().unwrap();
    let loc = TypedLocation::with_type(ValueType::Hash, idx, generation);
    let (_, freed) = cache.hash_storage.hdel(idx, generation, &[b"f"]).unwrap();
    cache.bytes_used.fetch_sub(freed, Ordering::Relaxed);
    assert_eq!(cache.collection_type(b"k"), None);

    assert!(!cache.delete_item(b"k"), "DEL of an empty hash answered 1");
    // The HDEL's unlink then finds nothing to free.
    cache.unlink_if_empty(b"k", loc);
    assert_eq!(cache.len(), 0);
    assert_eq!(cache.bytes_used(), 0);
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
