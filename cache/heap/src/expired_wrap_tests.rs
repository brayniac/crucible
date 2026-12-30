//! A command that finds a key's item expired removes the key's entry. Done
//! as two steps (read the item, then unlink the entry by its location), a
//! command paused between them, while the key was written until its live
//! item took the slot again at a generation that matches the location's 9
//! bits, unlinked that live item: an acknowledged write was lost
//! (CRUCIBLE-108). The check and the unlink are now one step
//! (`HeapCache::unlink_if_expired`), and a string's check compares the key.
//!
//! Each test pauses a command where it has its location and has not yet
//! acted on it (`PAUSE`), and, in the pause, frees and reuses the slot until
//! the location names another item: the key's live item, or another key's.

use super::*;

/// Least-frequently-used eviction, which evicts only when memory is short:
/// the overwrites below do not evict the key, under any policy's bug.
fn new_cache() -> HeapCache {
    HeapCache::builder()
        .memory_limit(16 * 1024 * 1024)
        .hashtable_power(8)
        .eviction_policy(EvictionPolicy::Lfu)
        .data_structures(true)
        .build()
        .expect("cache")
}

/// The location of `key`'s entry.
fn location(cache: &HeapCache, key: &[u8]) -> Option<cache_core::Location> {
    let verifier = cache.multi_type_verifier();
    cache.hashtable.lookup(key, &verifier).map(|(l, _)| l)
}

/// Pause the next command this thread runs, before it checks and unlinks
/// the item its location names, to run `f`.
fn pause_with(f: fn(&HeapCache)) {
    PAUSE.set(Some((Pause::Unlink, f)));
}

/// Whether the pause was reached, so the test tested what it says.
fn paused() -> bool {
    PAUSE.get().is_none()
}

/// Run `run` on each case, and fail naming every case that panics, so that
/// one failure does not hide another command's.
fn each<T>(cases: impl IntoIterator<Item = (String, T)>, run: impl Fn(T)) {
    let failed: Vec<String> = cases
        .into_iter()
        .filter_map(|(name, case)| {
            PAUSE.set(None);
            let ok = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(case))).is_ok();
            (!ok).then_some(name)
        })
        .collect();
    assert!(failed.is_empty(), "failed: {failed:?}");
}

/// Set `k`'s string item, at the location of its entry now, to have expired.
fn expire_string(cache: &HeapCache) {
    let l = SlotLocation::from_location(location(cache, b"k").unwrap());
    let slot = cache.storage.get(l.slot_index()).unwrap();
    let entry = slot.get_for(l.generation(), b"k", true).unwrap();
    entry.set_expire_at(1);
    slot.release_read();
    assert!(cache.with_item(b"k", |_| ()).is_none());
}

/// Set `k`'s hash, list or set to have expired.
fn expire_collection(cache: &HeapCache) {
    let l = TypedLocation::from_location(location(cache, b"k").unwrap());
    let (idx, generation) = (l.slot_index(), l.generation());
    let set = match l.value_type() {
        ValueType::Hash => cache.hash_storage.set_expire_at(idx, generation, b"k", 1),
        ValueType::List => cache.list_storage.set_expire_at(idx, generation, b"k", 1),
        ValueType::Set => cache.set_storage.set_expire_at(idx, generation, b"k", 1),
        ValueType::String => unreachable!(),
    };
    assert_eq!(set, Some(true));
}

/// Overwrite `k` with the string `live` until its entry names the location
/// it named at the start: a SET takes a new slot and frees the old one, and
/// the free list is last in, first out, so the overwrites alternate between
/// two slots, and each slot's generation wraps after 1024 of them.
fn overwrite_k_until_named_again(cache: &HeapCache) {
    let old = location(cache, b"k").unwrap();
    for _ in 0..2048 {
        cache.set(b"k", b"live", None).unwrap();
        if location(cache, b"k") == Some(old) {
            return;
        }
    }
    panic!("k's entry never named its old location again");
}

/// Delete `k` and write `key`'s string `live`, with no expiry, until its
/// entry names the location `k`'s named at the start.
fn reuse_for_string(cache: &HeapCache, key: &[u8]) {
    let old = location(cache, b"k").unwrap();
    assert!(cache.delete_item(b"k"));
    for _ in 0..1024 {
        cache.set(key, b"live", Some(Duration::ZERO)).unwrap();
        if location(cache, key) == Some(old) {
            return;
        }
        assert!(cache.delete_item(key));
    }
    panic!("no item took the location again");
}

/// Delete `k`'s collection and create `key`'s with `create` until its entry
/// names the location `k`'s named at the start. Each create takes the slot
/// the last delete freed.
fn reuse_for_collection(cache: &HeapCache, key: &'static [u8], create: fn(&HeapCache, &[u8])) {
    let old = location(cache, b"k").unwrap();
    // `k`'s collection has expired, so the DEL answers that it was absent.
    cache.delete_item(b"k");
    for _ in 0..1024 {
        create(cache, key);
        if location(cache, key) == Some(old) {
            return;
        }
        assert!(cache.delete_item(key));
    }
    panic!("no collection took the location again");
}

type Create = fn(&HeapCache, &[u8]);

/// One create of each kind of collection, with the element `live`.
const COLLECTIONS: [(ValueType, Create); 3] = [
    (ValueType::Hash, |c, k| {
        c.hset(k, b"f", b"live", None).unwrap();
    }),
    (ValueType::List, |c, k| {
        c.rpush(k, &[b"live"], None).unwrap();
    }),
    (ValueType::Set, |c, k| {
        c.sadd(k, &[b"live"], None).unwrap();
    }),
];

/// Whether `k` holds the live element `create` wrote.
fn holds_live_element(cache: &HeapCache, value_type: ValueType) -> bool {
    match value_type {
        ValueType::Hash => cache.hget(b"k", b"f").unwrap().as_deref() == Some(&b"live"[..]),
        ValueType::List => cache.lindex(b"k", 0).unwrap().as_deref() == Some(&b"live"[..]),
        ValueType::Set => cache.sismember(b"k", b"live").unwrap(),
        ValueType::String => unreachable!(),
    }
}

/// The commands that remove an expired item they find, each run on `k`
/// whose item has expired, paused while `k` is written until its live item
/// has the location again. Each answers for the live item and keeps it.
/// (An INCR reads a live string before any check, so it does not pause.)
type StringCommand = fn(&HeapCache);
const ON_LIVE_STRING: [(&str, StringCommand); 7] = [
    ("EXISTS", |c| assert!(c.contains(b"k"))),
    ("TYPE", |c| {
        assert_eq!(c.live_type(b"k"), Some(ValueType::String))
    }),
    ("ADD", |c| {
        assert_eq!(c.add(b"k", b"add", None), Err(CacheError::KeyExists))
    }),
    ("REPLACE", |c| {
        c.replace(b"k", b"live", None).unwrap();
    }),
    ("APPEND", |c| assert_eq!(c.append(b"k", b"+"), Ok(5))),
    ("EXPIRE", |c| {
        assert_eq!(Cache::expire(c, b"k", Duration::from_secs(100)), Ok(true))
    }),
    ("HSET", |c| {
        assert_eq!(c.hset(b"k", b"f", b"v", None), Err(CacheError::WrongType))
    }),
];

#[test]
fn a_command_that_finds_a_string_expired_keeps_the_live_item_that_took_its_location() {
    let cases = ON_LIVE_STRING.map(|(name, command)| (name.to_string(), (name, command)));
    each(cases, |(name, command)| {
        let cache = new_cache();
        cache.set(b"k", b"old", None).unwrap();
        expire_string(&cache);
        pause_with(overwrite_k_until_named_again);
        command(&cache);
        assert!(paused(), "{name}: the command did not pause");
        let value = cache.get_item(b"k");
        assert!(
            value.as_deref() == Some(b"live") || value.as_deref() == Some(b"live+"),
            "{name}: k's live item was removed"
        );
    });
}

#[test]
fn a_del_that_finds_a_string_expired_answers_for_the_live_item_it_removes() {
    let cache = new_cache();
    cache.set(b"k", b"old", None).unwrap();
    expire_string(&cache);
    let mut passes = 0;
    let deleted = cache.delete_item_with(b"k", || {
        passes += 1;
        if passes == 1 {
            overwrite_k_until_named_again(&cache);
        }
    });
    assert!(
        deleted,
        "DEL removed a live item and answered that it was absent"
    );
    assert_eq!(cache.get_item(b"k"), None);
    assert_eq!((cache.len(), cache.bytes_used()), (0, 0));
}

/// As above, for a hash, list or set: the live collection that took the
/// expired one's location is the key's, created again after the delete.
const ON_LIVE_COLLECTION: [(&str, StringCommand); 6] = [
    ("EXISTS", |c| assert!(c.contains(b"k"))),
    ("TYPE", |c| assert!(c.live_type(b"k").is_some())),
    ("ADD", |c| {
        assert_eq!(c.add(b"k", b"add", None), Err(CacheError::KeyExists))
    }),
    ("INCR", |c| {
        assert_eq!(
            c.increment(b"k", 1, Some(0), None),
            Err(CacheError::WrongType)
        )
    }),
    ("EXPIRE", |c| {
        assert_eq!(Cache::expire(c, b"k", Duration::from_secs(100)), Ok(true))
    }),
    ("HSET, RPUSH or SADD", |c| match c.key_type(b"k").unwrap() {
        ValueType::Hash => assert_eq!(c.hset(b"k", b"g", b"v", None), Ok(1)),
        ValueType::List => assert_eq!(c.rpush(b"k", &[b"v"], None), Ok(2)),
        ValueType::Set => assert_eq!(c.sadd(b"k", &[b"v"], None), Ok(1)),
        ValueType::String => unreachable!(),
    }),
];

#[test]
fn a_command_that_finds_a_collection_expired_keeps_the_live_one_that_took_its_location() {
    let cases = COLLECTIONS.iter().flat_map(|&(value_type, create)| {
        ON_LIVE_COLLECTION.map(|(name, command)| {
            (
                format!("{value_type:?} {name}"),
                (value_type, create, name, command),
            )
        })
    });
    each(cases, |(value_type, create, name, command)| {
        {
            let cache = new_cache();
            create(&cache, b"k");
            expire_collection(&cache);
            // `fn` pointers capture nothing: one per kind.
            pause_with(match value_type {
                ValueType::Hash => |c| reuse_for_collection(c, b"k", COLLECTIONS[0].1),
                ValueType::List => |c| reuse_for_collection(c, b"k", COLLECTIONS[1].1),
                ValueType::Set => |c| reuse_for_collection(c, b"k", COLLECTIONS[2].1),
                ValueType::String => unreachable!(),
            });
            command(&cache);
            assert!(paused(), "{value_type:?} {name}: the command did not pause");
            assert!(
                holds_live_element(&cache, value_type),
                "{value_type:?} {name}: k's live {value_type:?} was removed"
            );
        }
    });
}

/// The commands that check a key's string is live, each run on `k` whose
/// item is live, paused while `k` is deleted and another key's string takes
/// the location. `k` is then absent, and each answers so. (An INCR or
/// EXPIRE reads `k`'s live item before the pause, and acts on it.)
const ON_ABSENT: [(&str, StringCommand); 5] = [
    ("EXISTS", |c| assert!(!c.contains(b"k"))),
    ("TYPE", |c| assert_eq!(c.live_type(b"k"), None)),
    ("ADD", |c| c.add(b"k", b"add", None).unwrap()),
    ("REPLACE", |c| {
        assert_eq!(c.replace(b"k", b"r", None), Err(CacheError::KeyNotFound))
    }),
    ("HSET", |c| {
        assert_eq!(c.hset(b"k", b"f", b"v", None), Ok(1))
    }),
];

#[test]
fn a_string_location_that_names_another_keys_item_reads_as_absent() {
    let cases = ON_ABSENT.map(|(name, command)| (name.to_string(), (name, command)));
    each(cases, |(name, command)| {
        let cache = new_cache();
        cache.set(b"k", b"old", None).unwrap();
        pause_with(|c| reuse_for_string(c, b"b"));
        command(&cache);
        assert!(paused(), "{name}: the command did not pause");
        assert_eq!(
            cache.get_item(b"b").as_deref(),
            Some(&b"live"[..]),
            "{name}: b's item changed"
        );
        assert_eq!(cache.expiry(b"b"), cache_core::KeyExpiry::Never, "{name}");
    });
}

/// The commands that read a string through the location they looked up
/// (`Slot::get_for`), each run on `k` whose item is live, paused before the
/// read while `k` is deleted and another key's string takes the location.
/// `k` is then absent, and each answers so.
const READS: [(&str, StringCommand); 8] = [
    ("GET", |c| assert_eq!(c.get_item(b"k"), None)),
    ("with_value", |c| {
        assert_eq!(c.with_item(b"k", |v| v.to_vec()), None)
    }),
    ("get_value_ref", |c| {
        assert!(c.get_value_ref(b"k").is_none())
    }),
    ("TTL", |c| {
        assert_eq!(c.expiry(b"k"), cache_core::KeyExpiry::Absent)
    }),
    ("EXPIRE", |c| {
        assert_eq!(Cache::expire(c, b"k", Duration::from_secs(100)), Ok(false))
    }),
    ("INCR", |c| {
        assert_eq!(c.increment(b"k", 1, Some(0), None), Ok(1))
    }),
    ("GETS", |c| assert_eq!(c.get_with_cas(b"k"), None)),
    ("with_value_cas", |c| {
        assert_eq!(c.with_value_cas(b"k", |v| v.to_vec()), None)
    }),
];

#[test]
fn a_string_read_through_a_location_that_names_another_keys_item_misses() {
    let cases = READS.map(|(name, command)| (name.to_string(), (name, command)));
    each(cases, |(name, command)| {
        let cache = new_cache();
        cache.set(b"k", b"old", None).unwrap();
        PAUSE.set(Some((Pause::Read, |c| reuse_for_string(c, b"b"))));
        command(&cache);
        assert!(paused(), "{name}: the command did not pause");
        assert_eq!(
            cache.get_item(b"b").as_deref(),
            Some(&b"live"[..]),
            "{name}"
        );
        assert_eq!(cache.expiry(b"b"), cache_core::KeyExpiry::Never, "{name}");
    });
}
