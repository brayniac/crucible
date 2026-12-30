//! A location carries 9 bits of its slot's generation, so once a slot has
//! been freed and reused 512 times a location read before then names the
//! slot again (CRUCIBLE-108). These tests take a location, free its slot,
//! and reuse the slot until the location names it again, then use the old
//! location.
//!
//! - A hash, list or set operation checks the key under the slot's lock as
//!   well as the generation, so an old location of one key cannot read or
//!   write another key's collection. Each test calls every operation of its
//!   storage that takes a generation.
//! - A string read checks the key of the entry it reads.
//! - An S3-FIFO queue entry keeps the slot's full generation, so an entry
//!   queued for an item that has been overwritten since does not evict the
//!   key's current item when the overwrites have reused its slot 512 times.

use super::*;
use std::sync::Arc;
use std::sync::Barrier;

fn new_cache() -> HeapCache {
    HeapCache::builder()
        .memory_limit(16 * 1024 * 1024)
        .hashtable_power(8)
        .data_structures(true)
        .build()
        .expect("cache")
}

/// Create a collection of `value_type` under `b"b"` with `create`, and
/// delete it, until the one created lands on `old`. The free list is last
/// in, first out, so each create takes the slot the last delete freed; it
/// takes 512 creates.
fn reuse_until_named(
    cache: &HeapCache,
    value_type: ValueType,
    old: (u32, u16),
    create: fn(&HeapCache),
) {
    for _ in 0..1024 {
        create(cache);
        let location = cache.lookup_typed(b"b", value_type).unwrap().unwrap();
        if location == old {
            return;
        }
        assert!(cache.delete_item(b"b"));
    }
    panic!("no {value_type:?} took the location {old:?} again");
}

/// The location of `key`'s collection, after deleting it.
fn location_then_delete(cache: &HeapCache, key: &[u8], value_type: ValueType) -> (u32, u16) {
    let location = cache.lookup_typed(key, value_type).unwrap().unwrap();
    assert!(cache.delete_item(key));
    location
}

/// Fail naming each operation in `refused` that was not: `(name, refused)`.
fn assert_all_refused(kind: &str, refused: &[(&str, bool)]) {
    let accepted: Vec<&str> = refused
        .iter()
        .filter(|(_, refused)| !refused)
        .map(|(name, _)| *name)
        .collect();
    assert!(
        accepted.is_empty(),
        "{kind} operations that reached another key's {kind}: {accepted:?}"
    );
}

/// An unlink that the stale location must never reach.
fn no_unlink() -> bool {
    panic!("a stale location unlinked another key's entry")
}

#[test]
fn a_hash_location_512_hashes_old_does_not_reach_another_keys_hash() {
    let cache = new_cache();
    cache.hset(b"a", b"f", b"1", None).unwrap();
    let (idx, g) = location_then_delete(&cache, b"a", ValueType::Hash);
    reuse_until_named(&cache, ValueType::Hash, (idx, g), |c| {
        c.hset(b"b", b"g", b"2", None).unwrap();
    });
    let st = &cache.hash_storage;

    // The location names `b`'s hash; the key `a` does not. Each write is
    // allowed to write an expired hash, so only the key refuses it.
    assert!(st.hget(idx, g, b"b", b"g").is_some());
    assert_all_refused(
        "hash",
        &[
            ("hset", st.hset(idx, g, b"a", b"s", b"x", true).is_none()),
            (
                "hsetnx",
                st.hsetnx(idx, g, b"a", b"s", b"x", true).is_none(),
            ),
            ("hincrby", st.hincrby(idx, g, b"a", b"n", 1, true).is_none()),
            ("hget", st.hget(idx, g, b"a", b"g").is_none()),
            ("hgetall", st.hgetall(idx, g, b"a").is_none()),
            ("hdel", st.hdel(idx, g, b"a", &[b"g"]).is_none()),
            ("hexists", st.hexists(idx, g, b"a", b"g").is_none()),
            ("hlen", st.hlen(idx, g, b"a").is_none()),
            ("hkeys", st.hkeys(idx, g, b"a").is_none()),
            ("hvals", st.hvals(idx, g, b"a").is_none()),
            ("set_expire_at", st.set_expire_at(idx, g, b"a", 1).is_none()),
            ("expire_at", st.expire_at(idx, g, b"a").is_none()),
            ("verify_key", !st.verify_key(idx, g, b"a")),
        ],
    );
    assert_eq!(
        cache.hgetall(b"b").unwrap(),
        vec![(b"g".to_vec(), b"2".to_vec())]
    );
    assert_eq!(cache.expiry(b"b"), cache_core::KeyExpiry::Never);

    // `b`'s hash empty, then expired: the removes that check for either
    // refuse the stale key before they would unlink.
    assert_eq!(st.hdel(idx, g, b"b", &[b"g"]).map(|(n, _)| n), Some(1));
    let empty = st.remove_if_empty(idx, g, b"a", no_unlink).is_none();
    assert_eq!(st.set_expire_at(idx, g, b"b", 1), Some(true));
    let expired = st.remove_if_expired(idx, g, b"a", no_unlink) == Unlink::Gone;
    assert_all_refused(
        "hash",
        &[("remove_if_empty", empty), ("remove_if_expired", expired)],
    );
}

#[test]
fn a_list_location_512_lists_old_does_not_reach_another_keys_list() {
    let cache = new_cache();
    cache.rpush(b"a", &[b"1"], None).unwrap();
    let (idx, g) = location_then_delete(&cache, b"a", ValueType::List);
    reuse_until_named(&cache, ValueType::List, (idx, g), |c| {
        c.rpush(b"b", &[b"2", b"3"], None).unwrap();
    });
    let st = &cache.list_storage;

    assert!(st.llen(idx, g, b"b").is_some());
    assert_all_refused(
        "list",
        &[
            ("lpush", st.lpush(idx, g, b"a", &[b"s"], true).is_none()),
            ("rpush", st.rpush(idx, g, b"a", &[b"s"], true).is_none()),
            ("lpop", st.lpop(idx, g, b"a").is_none()),
            ("rpop", st.rpop(idx, g, b"a").is_none()),
            ("lpop_count", st.lpop_count(idx, g, b"a", 1).is_none()),
            ("rpop_count", st.rpop_count(idx, g, b"a", 1).is_none()),
            ("lrange", st.lrange(idx, g, b"a", 0, -1).is_none()),
            ("llen", st.llen(idx, g, b"a").is_none()),
            ("lindex", st.lindex(idx, g, b"a", 0).is_none()),
            ("lset", st.lset(idx, g, b"a", 0, b"s").is_none()),
            ("ltrim", st.ltrim(idx, g, b"a", 1, 0).is_none()),
            ("set_expire_at", st.set_expire_at(idx, g, b"a", 1).is_none()),
            ("expire_at", st.expire_at(idx, g, b"a").is_none()),
            ("verify_key", !st.verify_key(idx, g, b"a")),
        ],
    );
    assert_eq!(
        cache.lrange(b"b", 0, -1).unwrap(),
        vec![b"2".to_vec(), b"3".to_vec()]
    );
    assert_eq!(cache.expiry(b"b"), cache_core::KeyExpiry::Never);

    assert!(st.ltrim(idx, g, b"b", 1, 0).is_some());
    let empty = st.remove_if_empty(idx, g, b"a", no_unlink).is_none();
    assert_eq!(st.set_expire_at(idx, g, b"b", 1), Some(true));
    let expired = st.remove_if_expired(idx, g, b"a", no_unlink) == Unlink::Gone;
    assert_all_refused(
        "list",
        &[("remove_if_empty", empty), ("remove_if_expired", expired)],
    );
}

#[test]
fn a_set_location_512_sets_old_does_not_reach_another_keys_set() {
    let cache = new_cache();
    cache.sadd(b"a", &[b"1"], None).unwrap();
    let (idx, g) = location_then_delete(&cache, b"a", ValueType::Set);
    reuse_until_named(&cache, ValueType::Set, (idx, g), |c| {
        c.sadd(b"b", &[b"2"], None).unwrap();
    });
    let st = &cache.set_storage;

    assert!(st.scard(idx, g, b"b").is_some());
    assert_all_refused(
        "set",
        &[
            ("sadd", st.sadd(idx, g, b"a", &[b"s"], true).is_none()),
            ("srem", st.srem(idx, g, b"a", &[b"2"]).is_none()),
            ("smembers", st.smembers(idx, g, b"a").is_none()),
            ("sismember", st.sismember(idx, g, b"a", b"2").is_none()),
            ("smismember", st.smismember(idx, g, b"a", &[b"2"]).is_none()),
            ("scard", st.scard(idx, g, b"a").is_none()),
            ("spop", st.spop(idx, g, b"a").is_none()),
            ("spop_count", st.spop_count(idx, g, b"a", 1).is_none()),
            ("srandmember", st.srandmember(idx, g, b"a").is_none()),
            ("set_expire_at", st.set_expire_at(idx, g, b"a", 1).is_none()),
            ("expire_at", st.expire_at(idx, g, b"a").is_none()),
            ("verify_key", !st.verify_key(idx, g, b"a")),
        ],
    );
    assert_eq!(cache.smembers(b"b").unwrap(), vec![b"2".to_vec()]);
    assert_eq!(cache.expiry(b"b"), cache_core::KeyExpiry::Never);

    assert_eq!(st.srem(idx, g, b"b", &[b"2"]).map(|(n, _)| n), Some(1));
    let empty = st.remove_if_empty(idx, g, b"a", no_unlink).is_none();
    assert_eq!(st.set_expire_at(idx, g, b"b", 1), Some(true));
    let expired = st.remove_if_expired(idx, g, b"a", no_unlink) == Unlink::Gone;
    assert_all_refused(
        "set",
        &[("remove_if_empty", empty), ("remove_if_expired", expired)],
    );
}

/// A string read through a location 512 items old does not return the item
/// of the key now in the slot.
#[test]
fn a_string_location_512_items_old_does_not_read_another_keys_value() {
    let cache = new_cache();
    cache.set(b"a", b"1", None).unwrap();
    let verifier = cache.string_verifier();
    let (location, _) = cache.hashtable.lookup(b"a", &verifier).unwrap();
    assert!(cache.delete_item(b"a"));
    let old = SlotLocation::from_location(location);
    let mut reused = false;
    for _ in 0..1024 {
        cache.set(b"b", b"2", None).unwrap();
        let (now, _) = cache.hashtable.lookup(b"b", &verifier).unwrap();
        if now == location {
            reused = true;
            break;
        }
        assert!(cache.delete_item(b"b"));
    }
    assert!(reused, "no item took the location again");

    let slot = cache.storage.get(old.slot_index()).unwrap();
    assert!(slot.get_for(old.generation(), b"a", false).is_none());
    assert!(cache.value_ref_at(b"a", old).is_none());
    let entry = slot.get_for(old.generation(), b"b", false).unwrap();
    assert_eq!(entry.value(), b"2");
    slot.release_read();
}

/// A cache whose small queue's target is 1024 entries: the entry an insert
/// queues is taken from the small queue 1024 inserts later. With one key
/// overwritten, which alternates between two slots, the key's slot has then
/// been freed 512 times since, and the entry's location names the key's
/// current item.
fn overwrite_cache() -> HeapCache {
    let cache = HeapCache::builder()
        .memory_limit(64 * 1024 * 1024)
        // 2^9 buckets of 8 slots: 4096 slots, a quarter of them 1024.
        .hashtable_power(9)
        .small_queue_percent(25)
        .eviction_policy(EvictionPolicy::S3Fifo)
        .build()
        .expect("cache");
    let EvictionState::S3Fifo(policy) = &cache.eviction_state else {
        unreachable!("S3-FIFO was configured");
    };
    assert_eq!(policy.small_target(), 1024);
    cache
}

/// Whether `key` is indexed, without counting a read: a read raises the
/// item's frequency, and an item read in the small queue is promoted rather
/// than evicted.
fn indexed(cache: &HeapCache, key: &[u8]) -> bool {
    cache.hashtable.contains(key, &cache.string_verifier())
}

/// Overwriting one key, with the cache far below its memory limit, never
/// evicts it.
#[test]
fn overwriting_one_key_under_s3fifo_never_evicts_it() {
    let cache = overwrite_cache();
    for i in 0..10_000u32 {
        cache.set(b"k", &i.to_be_bytes(), None).unwrap();
        assert!(indexed(&cache, b"k"), "evicted after {} overwrites", i + 1);
    }
    assert_eq!(cache.len(), 1);
}

/// As [`overwriting_one_key_under_s3fifo_never_evicts_it`], with four
/// threads overwriting the key. An overwrite replaces the key's entry in one
/// step, so the key is always indexed.
#[test]
fn concurrent_overwrites_of_one_key_under_s3fifo_never_evict_it() {
    const THREADS: usize = 4;
    const SETS: u32 = if cfg!(debug_assertions) {
        50_000
    } else {
        200_000
    };
    let cache = Arc::new(overwrite_cache());
    let start = Arc::new(Barrier::new(THREADS));
    let threads: Vec<_> = (0..THREADS)
        .map(|t| {
            let (cache, start) = (cache.clone(), start.clone());
            std::thread::spawn(move || {
                start.wait();
                let mut missing = 0u32;
                for i in 0..SETS {
                    cache.set(b"k", &[t as u8, (i & 0xFF) as u8], None).unwrap();
                    if !indexed(&cache, b"k") {
                        missing += 1;
                    }
                }
                missing
            })
        })
        .collect();
    let missing: u32 = threads.into_iter().map(|t| t.join().unwrap()).sum();
    assert_eq!(missing, 0, "the key was missing after {missing} overwrites");
    assert!(indexed(&cache, b"k"));
}
