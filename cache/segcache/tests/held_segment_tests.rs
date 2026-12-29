//! SETs keep succeeding and `maintain` stays harmless while small-queue
//! segments are held, by readers mid-read as well as by streamed SETs.
//!
//! A GET holds its segment for as long as the returned guard lives (the
//! server holds one across a zero-copy send), and a streamed SET holds its
//! segment until it is committed or cancelled. Eviction condemns a held
//! segment without freeing it, so enough held segments used to leave the
//! small queue with nothing to free: every ordinary SET failed, and each
//! failure (and each `maintain` pass) evicted the main cache instead.

use segcache::{Cache, EvictionPolicy, SegCache, SegCacheBuilder};
use std::time::Duration;

const SEGMENT: usize = 1024 * 1024;
const VALUE_LEN: usize = 4000;
const STALLED_LEN: usize = 64 * 1024;
const TTL: Option<Duration> = Some(Duration::from_secs(3600));
const SEGMENTS: usize = 64;

fn cache() -> SegCache {
    SegCacheBuilder::new()
        .heap_size(SEGMENTS * SEGMENT)
        .segment_size(SEGMENT)
        .hashtable_power(18)
        .eviction_policy(EvictionPolicy::S3Fifo {
            small_queue_percent: 10,
            demotion_threshold: 1,
        })
        .build()
        .expect("build")
}

fn value(i: usize) -> Vec<u8> {
    let mut v = vec![(i % 251) as u8; VALUE_LEN];
    v[..8].copy_from_slice(&(i as u64).to_le_bytes());
    v
}

/// What a hold is taken by: a streamed SET's open reservation, or a reader's
/// `ValueRef` (as the server holds across a zero-copy send).
enum Hold {
    // The values are never read: they exist to hold their segment until drop.
    #[allow(dead_code)]
    Set(cache_core::SegmentReservation),
    #[allow(dead_code)]
    Reader(cache_core::ValueRef),
}

/// Open `held_sets` streamed-SET reservations and `held_readers` reader
/// guards, each in a different small-queue segment (a segment's worth of
/// fill SETs moves the write segment on between holds), then run
/// `SEGMENTS * 1000` ordinary SETs and count the ones that fail.
fn run_with_holds(cache: &SegCache, held_sets: usize, held_readers: usize) -> (Vec<Hold>, usize) {
    let mut holds = Vec::new();
    let mut key = 0usize;
    for h in 0..held_sets + held_readers {
        if h < held_sets {
            let r = cache
                .begin_segment_set(format!("stalled{h}").as_bytes(), STALLED_LEN, TTL)
                .expect("reserve");
            holds.push(Hold::Set(r));
        } else {
            let name = format!("read{h}");
            cache.set(name.as_bytes(), &value(h), TTL.unwrap()).expect("set");
            let value_ref = cache
                .get_value_ref(name.as_bytes())
                .expect("get just-set key");
            holds.push(Hold::Reader(value_ref));
        }
        for _ in 0..(SEGMENT / VALUE_LEN) {
            let _ = cache.set(format!("fill{key}").as_bytes(), &value(key), TTL.unwrap());
            key += 1;
        }
    }
    let mut failed = 0;
    for i in 0..SEGMENTS * 1000 {
        if cache
            .set(format!("key{i}").as_bytes(), &value(i), TTL.unwrap())
            .is_err()
        {
            failed += 1;
        }
    }
    (holds, failed)
}

/// Every `key{i}` still resident holds the value it was written with;
/// returns how many are resident.
fn resident_values_intact(cache: &SegCache, count: usize) -> usize {
    let mut resident = 0;
    for i in 0..count {
        if let Some(v) = cache.get(format!("key{i}").as_bytes()) {
            assert_eq!(v, value(i), "key{i} changed");
            resident += 1;
        }
    }
    resident
}

fn sets_succeed(held_sets: usize, held_readers: usize) {
    let c = cache();
    let (holds, failed) = run_with_holds(&c, held_sets, held_readers);
    assert_eq!(
        failed,
        0,
        "{failed} of {} SETs failed with {held_sets} held SETs and {held_readers} held readers",
        SEGMENTS * 1000
    );
    assert!(resident_values_intact(&c, SEGMENTS * 1000) > 0);
    drop(holds);
}

#[test]
fn sets_succeed_with_three_held_sets() {
    sets_succeed(3, 0);
}

#[test]
fn sets_succeed_with_three_held_sets_and_one_held_reader() {
    sets_succeed(3, 1);
}

#[test]
fn sets_succeed_with_two_held_sets_and_one_held_reader() {
    sets_succeed(2, 1);
}

#[test]
fn sets_succeed_with_two_held_sets_and_two_held_readers() {
    sets_succeed(2, 2);
}

#[test]
fn sets_succeed_with_three_held_readers() {
    sets_succeed(0, 3);
}

#[test]
fn sets_succeed_with_four_held_readers() {
    sets_succeed(0, 4);
}

/// `maintain` with a held segment does not empty the main cache.
///
/// One streamed SET holds a small-queue segment, so layer 0 can never reach
/// `maintain`'s target of 4 free segments. Each pass used to evict from
/// layer 1 instead, which cannot raise layer 0's free count, and 100 passes
/// emptied the main cache of its resident items.
#[test]
fn maintain_with_a_held_segment_does_not_empty_the_main_cache() {
    let c = cache();
    let _held = c
        .begin_segment_set(b"stalled", STALLED_LEN, TTL)
        .expect("reserve");
    // Each key is read twice so that, when its small-queue segment is
    // evicted, its frequency is above the demotion threshold (1) and it is
    // demoted into layer 1, filling the main cache.
    for i in 0..SEGMENTS * 625 {
        let key = format!("key{i}");
        c.set(key.as_bytes(), &value(i), TTL.unwrap()).expect("set");
        for _ in 0..2 {
            c.get(key.as_bytes()).expect("get just-set key");
        }
    }
    let before = c
        .internal_stats()
        .expect("internal stats")
        .resident_items;
    assert!(before > 1000, "the cache holds items before maintenance");

    for _ in 0..100 {
        c.maintain(4);
    }

    let after = c
        .internal_stats()
        .expect("internal stats")
        .resident_items;
    assert!(
        after * 2 >= before,
        "maintenance emptied the cache: {before} resident items before, {after} after"
    );
    assert!(resident_values_intact(&c, SEGMENTS * 625) > 0);
}
