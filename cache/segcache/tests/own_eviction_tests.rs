//! A read-modify-write whose own write evicts the key it read keeps the key
//! (CRUCIBLE-115).
//!
//! INCR, EXPIRE, APPEND and PREPEND read the item, write the new value and
//! publish it over the item read. On a full cache the write makes space
//! first, and under `fifo` the segment it evicts is the oldest -- the one
//! holding the key when nothing else was written to it since. The publish
//! then found the key gone: EXPIRE answered false, INCR created the counter
//! again from its initial value, and APPEND and PREPEND answered
//! `KeyNotFound`.
//!
//! Each test writes the key first, fills segments behind it, then runs the
//! command. The fill is repeated for each number of segments opened behind
//! the key's, so that for one of them the command's write is the first at
//! the eviction threshold and evicts the key's segment, whatever the
//! threshold is.

use segcache::{Cache, EvictionPolicy, SegCache, SegCacheBuilder};
use std::time::Duration;

const SEGMENT: usize = 64 * 1024;
const SEGMENTS: usize = 8;
const FILLER: usize = 6000;
const TTL: Duration = Duration::from_secs(3600);
const KEY: &[u8] = b"target";

fn cache() -> SegCache {
    SegCacheBuilder::new()
        .heap_size(SEGMENTS * SEGMENT)
        .segment_size(SEGMENT)
        .hashtable_power(12)
        .eviction_policy(EvictionPolicy::Fifo)
        .build()
        .expect("build")
}

fn evictions(cache: &SegCache) -> u64 {
    let stats = cache.internal_stats().expect("stats");
    stats.evictions + stats.hashtable_evictions
}

/// Fill `cache` behind `KEY`: fill the key's segment, then open `opened`
/// segments more, filling each but the last. Large items fill a segment
/// first, then small ones, so that no room is left for the command's new
/// item, of `new_len` bytes. Returns `false` once filling evicted
/// something: the key's segment is no longer the next to go.
///
/// Once a write leaves the free segments at the eviction threshold, the next
/// write evicts whether or not its item fits, so the command must be the
/// first write after the one that opened the last segment.
fn fill_behind(cache: &SegCache, opened: usize, new_len: usize) -> bool {
    let layer = cache.layer(0).expect("layer 0");
    let mut i = 0;
    // Keys as long as `KEY`, so a small filler is the command's item's size.
    let mut set = |len: usize| {
        let key = format!("f{i:05}");
        assert_eq!(key.len(), KEY.len());
        cache.set(key.as_bytes(), &vec![b'x'; len], TTL).unwrap();
        i += 1;
    };
    for round in 0..=opened {
        if round > 0 {
            // The segment is full: this item opens the next.
            set(new_len);
            if round == opened {
                break;
            }
        }
        while layer.write_segment_has_room(TTL, KEY.len(), FILLER, 0) {
            set(FILLER);
        }
        while layer.write_segment_has_room(TTL, KEY.len(), new_len, 0) {
            set(new_len);
        }
    }
    evictions(cache) == 0 && cache.contains(KEY)
}

/// Run `command` on a full cache for each filler count up to the one whose
/// filling evicts, after `setup` wrote `KEY`, and check it with `check`.
/// Returns how many of the runs had the command's own write evict.
///
/// `fillers` counts the segments opened behind the key's.
fn on_full_caches(
    setup: impl Fn(&SegCache),
    new_len: usize,
    command: impl Fn(&SegCache),
    check: impl Fn(&SegCache, usize),
) -> usize {
    let mut own_evictions = 0;
    for fillers in 0..SEGMENTS * 2 {
        let cache = cache();
        setup(&cache);
        if !fill_behind(&cache, fillers, new_len) {
            break;
        }
        let before = evictions(&cache);
        command(&cache);
        if evictions(&cache) > before {
            own_evictions += 1;
        }
        check(&cache, fillers);
    }
    assert!(own_evictions > 0, "no command's write evicted");
    own_evictions
}

#[test]
fn incr_keeps_the_count_when_its_write_evicts_the_counter() {
    on_full_caches(
        |cache| cache.set(KEY, b"41", TTL).unwrap(),
        2,
        |cache| {
            assert_eq!(cache.increment(KEY, 1, Some(0), Some(TTL)), Ok(42));
        },
        |cache, fillers| {
            assert_eq!(
                cache.get(KEY).as_deref(),
                Some(&b"42"[..]),
                "{fillers} fillers"
            );
        },
    );
}

#[test]
fn expire_keeps_the_key_when_its_write_evicts_it() {
    let value = vec![b'v'; 3000];
    on_full_caches(
        |cache| cache.set(KEY, &value, TTL).unwrap(),
        value.len(),
        |cache| assert_eq!(Cache::expire(cache, KEY, TTL), Ok(true)),
        |cache, fillers| {
            assert_eq!(cache.get(KEY), Some(value.clone()), "{fillers} fillers");
        },
    );
}

#[test]
fn append_keeps_the_value_when_its_write_evicts_it() {
    on_full_caches(
        |cache| cache.set(KEY, &[b'a'; 1000], TTL).unwrap(),
        1003,
        |cache| assert_eq!(cache.append(KEY, b"xyz"), Ok(1003)),
        |cache, fillers| {
            let value = cache
                .get(KEY)
                .unwrap_or_else(|| panic!("{fillers} fillers"));
            assert_eq!(value.len(), 1003);
            assert!(value.starts_with(&[b'a'; 1000]) && value.ends_with(b"xyz"));
        },
    );
}

#[test]
fn prepend_keeps_the_value_when_its_write_evicts_it() {
    on_full_caches(
        |cache| cache.set(KEY, &[b'a'; 1000], TTL).unwrap(),
        1003,
        |cache| assert_eq!(cache.prepend(KEY, b"xyz"), Ok(1003)),
        |cache, fillers| {
            let value = cache
                .get(KEY)
                .unwrap_or_else(|| panic!("{fillers} fillers"));
            assert_eq!(value.len(), 1003);
            assert!(value.starts_with(b"xyz") && value.ends_with(&[b'a'; 1000]));
        },
    );
}
