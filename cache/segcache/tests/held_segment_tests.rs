//! SETs keep succeeding and `maintain` stays harmless while small-queue
//! segments are held, by readers mid-read as well as by streamed SETs.
//!
//! A GET holds its segment for as long as the returned guard lives (the
//! server holds one across a zero-copy send), and a streamed SET holds its
//! segment until it is committed or cancelled. Eviction condemns a held
//! segment without freeing it, so enough held segments leave the small
//! queue with nothing to free. Ordinary SETs must still be stored, and
//! neither they nor `maintain` may empty the main cache trying to make
//! space the small queue cannot use.

use segcache::{
    Cache, CacheError, DiskTierConfig, EvictionPolicy, IoUringDiskTierConfig, SegCache,
    SegCacheBuilder,
};
use std::time::Duration;

const SEGMENT: usize = 1024 * 1024;
const VALUE_LEN: usize = 4000;
const STALLED_LEN: usize = 64 * 1024;
const TTL: Option<Duration> = Some(Duration::from_secs(3600));
const SEGMENTS: usize = 64;

fn builder() -> SegCacheBuilder {
    SegCacheBuilder::new()
        .heap_size(SEGMENTS * SEGMENT)
        .segment_size(SEGMENT)
        .hashtable_power(18)
        .eviction_policy(EvictionPolicy::S3Fifo {
            small_queue_percent: 10,
            demotion_threshold: 1,
        })
}

fn cache() -> SegCache {
    builder().build().expect("build")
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
/// fill SETs moves the write segment on between holds).
fn hold(cache: &SegCache, held_sets: usize, held_readers: usize) -> Vec<Hold> {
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
            cache
                .set(name.as_bytes(), &value(h), TTL.unwrap())
                .expect("set");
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
    holds
}

/// [`hold`], then run `SEGMENTS * 1000` ordinary SETs and count the ones
/// that fail.
fn run_with_holds(cache: &SegCache, held_sets: usize, held_readers: usize) -> (Vec<Hold>, usize) {
    let holds = hold(cache, held_sets, held_readers);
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
/// `maintain`'s target of 4 free segments. Evicting layer 1 instead cannot
/// raise layer 0's free count, and 100 such passes would empty the main
/// cache of its resident items.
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
    let before = c.internal_stats().expect("internal stats").resident_items;
    assert!(before > 1000, "the cache holds items before maintenance");

    for _ in 0..100 {
        c.maintain(4);
    }

    let after = c.internal_stats().expect("internal stats").resident_items;
    assert!(
        after * 2 >= before,
        "maintenance emptied the cache: {before} resident items before, {after} after"
    );
    assert!(resident_values_intact(&c, SEGMENTS * 625) > 0);
}

/// Eight writers at once, each storing keys of its own, after `held_readers`
/// readers took holds; returns how many SETs failed.
fn several_writers(held_readers: usize) -> (usize, usize) {
    const THREADS: usize = 8;
    const SETS: usize = 20_000;
    let c = cache();
    let holds = hold(&c, 0, held_readers);
    let failed = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|s| {
        for t in 0..THREADS {
            let (c, failed) = (&c, &failed);
            s.spawn(move || {
                for i in 0..SETS {
                    let id = t * 1_000_000 + i;
                    if c.set(format!("key{id}").as_bytes(), &value(id), TTL.unwrap())
                        .is_err()
                    {
                        failed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                }
            });
        }
    });
    drop(holds);
    (failed.into_inner(), THREADS * SETS)
}

/// Several writers that fill the small queue's write segment together find
/// no free segment while another's eviction is still running, and those SETs
/// go to the main cache, contending for its evictions. A writer that gave up
/// after three tries failed about one SET in a hundred. A writer can still
/// lose every segment its evictions free to the others, for all of its
/// attempts; on a loaded machine that was at most a few SETs in 240,000.
#[test]
fn sets_succeed_with_several_writers() {
    let (failed, total) = several_writers(0);
    assert!(failed * 1000 <= total, "{failed} of {total} SETs failed");
}

/// As [`sets_succeed_with_several_writers`], with four readers holding
/// small-queue segments: layer 0 is left with its write segment and one
/// free segment, so many more SETs go to the main cache. A writer that gave
/// up after three tries failed about half of all SETs.
#[test]
fn sets_succeed_with_several_writers_and_four_held_readers() {
    let (failed, total) = several_writers(4);
    assert!(failed * 1000 <= total, "{failed} of {total} SETs failed");
}

/// SETs whose TTLs fall in more TTL ranges than the main cache has
/// segments, with every small-queue segment held, so every SET goes to the
/// main cache. Each range then has at most one main-cache segment, which no
/// eviction strategy takes, so a SET must evict a range's only segment.
#[test]
fn sets_over_many_ttl_ranges_succeed_with_every_small_queue_segment_held() {
    const RANGES: u64 = 100;
    let c = cache();
    let holds = hold(&c, 0, 6);
    let mut failed = 0;
    for i in 0..SEGMENTS * 1000 {
        // 8-second steps from 10 minutes: one TTL bucket each.
        let ttl = Duration::from_secs(600 + 8 * (i as u64 % RANGES));
        if c.set(format!("key{i}").as_bytes(), &value(i), ttl).is_err() {
            failed += 1;
        }
    }
    assert_eq!(failed, 0, "{failed} of {} SETs failed", SEGMENTS * 1000);
    let stats = c.internal_stats().expect("internal stats");
    assert!(
        stats.admission_bypasses > 0,
        "no SET went to the main cache"
    );
    assert!(resident_values_intact(&c, SEGMENTS * 1000) > 0);
    drop(holds);
}

/// SETs and reads with every small-queue segment held, so every SET goes to
/// the main cache and the main cache's evictions do all the demoting. Each
/// SET must make room on a full disk tier before it evicts the main cache,
/// as the small queue's evictions do; without that, about 20 demotions
/// failed for each one that reached the disk tier. With nothing held, about
/// one in five fails.
fn demotions_reach_a_full_disk_tier_with_every_small_queue_segment_held(c: SegCache) {
    let holds = hold(&c, 0, 6);
    let mut failed = 0;
    for i in 0..SEGMENTS * 1500 {
        let key = format!("key{i}");
        match c.set(key.as_bytes(), &value(i), TTL.unwrap()) {
            // A key on the io_uring tier must be read from disk before a
            // write can tell whether it is the same key; the server does
            // that read, and this test does not.
            Ok(()) | Err(CacheError::KeyUnresolved(_)) => {}
            Err(_) => failed += 1,
        }
        // Read past the demotion threshold, so evictions demote.
        for _ in 0..3 {
            let _ = c.get(key.as_bytes());
        }
        // The server's part for the io_uring tier: write buffers are
        // reused once their flush completes.
        for request in c.take_flush_queue() {
            c.complete_flush(request.segment_id);
        }
    }
    let stats = c.internal_stats().expect("internal stats");
    assert_eq!(failed, 0, "{failed} SETs failed");
    assert!(
        stats.demotions > 2 * stats.demotion_failures,
        "{} demotions, {} failed",
        stats.demotions,
        stats.demotion_failures
    );
    drop(holds);
}

#[test]
fn demotions_reach_a_full_file_disk_tier_with_every_small_queue_segment_held() {
    let dir = tempfile::tempdir().expect("tempdir");
    demotions_reach_a_full_disk_tier_with_every_small_queue_segment_held(
        builder()
            .disk_tier(DiskTierConfig::new(dir.path().join("disk"), 32 * SEGMENT))
            .build()
            .expect("build"),
    );
}

#[test]
fn demotions_reach_a_full_io_uring_disk_tier_with_every_small_queue_segment_held() {
    demotions_reach_a_full_disk_tier_with_every_small_queue_segment_held(
        builder()
            .io_uring_disk_tier(IoUringDiskTierConfig {
                segment_count: 32,
                block_size: 4096,
                promotion_threshold: 2,
                write_buffer_count: 4,
                demotion_threshold: 0,
            })
            .build()
            .expect("build"),
    );
}

/// Six readers hold all six of the small queue's segments, so it has no
/// segment to free or to write into. A streamed SET is answered
/// `Unsupported`, which tells the caller to receive the value into a buffer
/// and call `set`, and that `set` is stored. Once the readers let go,
/// streamed SETs reserve again.
#[test]
fn a_streamed_set_is_unsupported_while_every_small_queue_segment_is_held() {
    let c = cache();
    let holds = hold(&c, 0, 6);
    assert!(
        matches!(
            c.begin_segment_set(b"big", STALLED_LEN, TTL),
            Err(CacheError::Unsupported)
        ),
        "a reservation layer 0 cannot make space for"
    );
    let big = vec![b'b'; STALLED_LEN];
    c.set(b"big", &big, TTL.unwrap()).expect("set");
    assert_eq!(c.get(b"big").as_deref(), Some(&big[..]));

    drop(holds);
    c.maintain(4);
    let reservation = c
        .begin_segment_set(b"big2", STALLED_LEN, TTL)
        .expect("reserve once the readers let go");
    drop(reservation);
}

/// ADD, REPLACE and CAS keep their conditions while every small-queue
/// segment they could use is held and their writes go to the main cache.
#[test]
fn conditional_writes_keep_their_conditions_while_every_small_queue_segment_is_held() {
    let c = cache();
    let holds = hold(&c, 0, 6);
    let t = TTL.unwrap();

    c.set(b"a", &value(1), t).expect("set");
    assert!(matches!(
        c.add(b"a", &value(2), t),
        Err(CacheError::KeyExists)
    ));
    assert_eq!(c.get(b"a").as_deref(), Some(&value(1)[..]));
    c.add(b"b", &value(2), t).expect("add of an absent key");
    assert_eq!(c.get(b"b").as_deref(), Some(&value(2)[..]));

    c.replace(b"a", &value(3), t).expect("replace");
    assert!(matches!(
        c.replace(b"absent", &value(3), t),
        Err(CacheError::KeyNotFound)
    ));
    assert!(!c.contains(b"absent"));

    let (v, cas) = c.get_with_cas(b"a").expect("get with cas");
    assert_eq!(v, value(3));
    assert!(
        c.cas(b"a", &value(4), Some(TTL.unwrap()), cas)
            .expect("cas")
    );
    assert!(
        !c.cas(b"a", &value(5), Some(TTL.unwrap()), cas)
            .expect("stale cas")
    );
    assert_eq!(c.get(b"a").as_deref(), Some(&value(4)[..]));

    assert!(
        c.internal_stats()
            .expect("internal stats")
            .admission_bypasses
            > 0,
        "the writes went to the main cache"
    );
    drop(holds);
}

/// A scan of new keys while four readers hold small-queue segments leaves
/// the main cache's hot items in place. The small queue still turns over
/// with its two unheld segments, its write segment and a free one, so the
/// scan's keys stay there and only items read again are promoted.
#[test]
fn a_scan_while_four_readers_are_held_leaves_the_main_caches_hot_items() {
    const HOT: usize = 8000;
    let c = cache();
    let t = TTL.unwrap();
    // Each is read as it is written and again on later rounds, so it is
    // promoted when its small-queue segment is evicted; then they are all
    // pushed out of the small queue.
    for round in 0..6 {
        for i in 0..HOT {
            let key = format!("hot{i}");
            if round == 0 {
                c.set(key.as_bytes(), &value(i), t).expect("set");
            }
            let _ = c.get(key.as_bytes());
        }
    }
    for i in 0..3000 {
        let _ = c.set(format!("push{i}").as_bytes(), &value(i), t);
    }
    let holds = hold(&c, 0, 4);
    let resident = |c: &SegCache| {
        (0..HOT)
            .filter(|i| c.contains(format!("hot{i}").as_bytes()))
            .count()
    };
    let before = resident(&c);
    assert!(
        before > HOT / 2,
        "{before} of {HOT} hot items in the main cache"
    );

    for i in 0..SEGMENTS * 1000 {
        c.set(format!("scan{i}").as_bytes(), &value(i), t)
            .expect("set");
    }
    let after = resident(&c);
    assert!(
        after * 10 >= before * 9,
        "the scan evicted the hot items: {before} before, {after} after"
    );
    drop(holds);
}
