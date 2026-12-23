//! SETs keep succeeding while large streamed SETs are still being received.
//!
//! A streamed SET (`begin_segment_set`) holds its segment until it is
//! committed or cancelled. These tests hold reservations open while other
//! SETs run, and count the SETs that fail.

use segcache::{Cache, EvictionPolicy, MergeConfig, SegCache, SegCacheBuilder};
use std::time::Duration;

const SEGMENT: usize = 1024 * 1024;
const VALUE_LEN: usize = 4000;
const STALLED_LEN: usize = 64 * 1024;
const TTL: Option<Duration> = Some(Duration::from_secs(3600));

fn cache(segments: usize, policy: EvictionPolicy) -> SegCache {
    SegCacheBuilder::new()
        .heap_size(segments * SEGMENT)
        .segment_size(SEGMENT)
        .hashtable_power(18)
        .eviction_policy(policy)
        .build()
        .expect("build")
}

fn s3fifo() -> EvictionPolicy {
    EvictionPolicy::S3Fifo {
        small_queue_percent: 10,
        demotion_threshold: 1,
    }
}

fn merge() -> EvictionPolicy {
    EvictionPolicy::Merge(MergeConfig::default())
}

fn value(i: usize) -> Vec<u8> {
    let mut v = vec![(i % 251) as u8; VALUE_LEN];
    v[..8].copy_from_slice(&(i as u64).to_le_bytes());
    v
}

/// Open `stalled` reservations, each followed by a segment's worth of SETs
/// so that every reservation lands in a different segment, then run
/// `segments * 1000` SETs. Returns the reservations, which are still open,
/// and the number of SETs that failed.
fn run(
    cache: &SegCache,
    segments: usize,
    stalled: usize,
) -> (Vec<cache_core::SegmentReservation>, usize) {
    let mut open = Vec::new();
    let mut key = 0usize;
    for s in 0..stalled {
        let r = cache
            .begin_segment_set(format!("stalled{s}").as_bytes(), STALLED_LEN, TTL)
            .expect("reserve");
        open.push(r);
        for _ in 0..(SEGMENT / VALUE_LEN) {
            let _ = cache.set(format!("fill{key}").as_bytes(), &value(key), TTL.unwrap());
            key += 1;
        }
    }
    let mut failed = 0;
    for i in 0..segments * 1000 {
        if cache
            .set(format!("key{i}").as_bytes(), &value(i), TTL.unwrap())
            .is_err()
        {
            failed += 1;
        }
    }
    (open, failed)
}

#[test]
fn s3fifo_sets_succeed_with_no_stalled_set() {
    let c = cache(64, s3fifo());
    let (_open, failed) = run(&c, 64, 0);
    assert_eq!(failed, 0);
}

#[test]
fn s3fifo_sets_succeed_with_one_stalled_set_at_64_segments() {
    let c = cache(64, s3fifo());
    let (_open, failed) = run(&c, 64, 1);
    assert_eq!(failed, 0, "{failed} of 64000 SETs failed");
}

#[test]
fn s3fifo_sets_succeed_with_one_stalled_set_at_128_segments() {
    let c = cache(128, s3fifo());
    let (_open, failed) = run(&c, 128, 1);
    assert_eq!(failed, 0, "{failed} of 128000 SETs failed");
}

#[test]
fn s3fifo_sets_succeed_with_six_stalled_sets_at_128_segments() {
    let c = cache(128, s3fifo());
    let (_open, failed) = run(&c, 128, 6);
    assert_eq!(failed, 0, "{failed} of 128000 SETs failed");
}

#[test]
fn merge_sets_succeed_with_one_stalled_set_at_64_segments() {
    let c = cache(64, merge());
    let (_open, failed) = run(&c, 64, 1);
    assert_eq!(failed, 0, "{failed} of 64000 SETs failed");
}

#[test]
fn merge_sets_succeed_with_six_stalled_sets_at_128_segments() {
    let c = cache(128, merge());
    let (_open, failed) = run(&c, 128, 6);
    assert_eq!(failed, 0, "{failed} of 128000 SETs failed");
}

fn stalled_value(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 253) as u8 ^ 0x5a).collect()
}

/// Every `key{i}` still resident holds the value it was written with.
fn assert_resident_values_intact(cache: &SegCache, count: usize) -> usize {
    let mut resident = 0;
    for i in 0..count {
        if let Some(v) = cache.get(format!("key{i}").as_bytes()) {
            assert_eq!(v, value(i), "key{i} changed");
            resident += 1;
        }
    }
    resident
}

/// A streamed SET that outlasts its segment's time in the small queue, then
/// completes, stores its value and changes no other key.
#[test]
fn s3fifo_stalled_set_that_completes_stores_its_value_intact() {
    let c = cache(64, s3fifo());
    let other = b"other".to_vec();
    c.set(b"stalled", &other, TTL.unwrap()).expect("set");

    let mut r = c
        .begin_segment_set(b"stalled", STALLED_LEN, TTL)
        .expect("reserve");
    let segments = 64;
    for i in 0..segments * 1000 {
        c.set(format!("key{i}").as_bytes(), &value(i), TTL.unwrap())
            .expect("set while a streamed SET is open");
    }
    assert_eq!(
        c.get(b"stalled").as_deref(),
        None,
        "the earlier value of the key was evicted by the SETs that followed"
    );
    let before: Vec<Option<Vec<u8>>> = (0..segments * 1000)
        .map(|i| c.get(format!("key{i}").as_bytes()))
        .collect();

    let expected = stalled_value(STALLED_LEN);
    r.value_mut().copy_from_slice(&expected);
    c.commit_segment_set(&mut r).expect("commit");
    drop(r);

    assert_eq!(c.get(b"stalled"), Some(expected), "streamed value");
    for (i, was) in before.iter().enumerate() {
        assert_eq!(
            &c.get(format!("key{i}").as_bytes()),
            was,
            "key{i} changed when the streamed SET completed"
        );
    }
    assert!(assert_resident_values_intact(&c, segments * 1000) > 0);
}

/// The small queue keeps `MIN_UNPINNED_SEGMENTS` (3) segments free of
/// streamed SETs. Once streamed SETs hold every other segment, a further
/// `begin_segment_set` returns `Unsupported`, which tells the caller to
/// receive the value into its own buffer and `set` it, and plain SETs keep
/// succeeding.
#[test]
fn s3fifo_more_stalled_sets_than_segments_fall_back_and_sets_succeed() {
    // 64 segments: a small queue of 6, so 3 can be held.
    let segments = 64;
    let c = cache(segments, s3fifo());
    let mut open = Vec::new();
    let mut refused = Vec::new();
    let mut key = 0usize;
    for s in 0..10 {
        match c.begin_segment_set(format!("stalled{s}").as_bytes(), STALLED_LEN, TTL) {
            Ok(r) => open.push(r),
            Err(cache_core::CacheError::Unsupported) => refused.push(s),
            Err(e) => panic!("stalled{s}: {e:?}"),
        }
        for _ in 0..(SEGMENT / VALUE_LEN) {
            c.set(format!("fill{key}").as_bytes(), &value(key), TTL.unwrap())
                .expect("fill set");
            key += 1;
        }
    }
    assert_eq!(open.len(), 3, "streamed SETs accepted");
    assert_eq!(refused, (3..10).collect::<Vec<_>>());

    let mut failed = 0;
    for i in 0..segments * 1000 {
        if c.set(format!("key{i}").as_bytes(), &value(i), TTL.unwrap())
            .is_err()
        {
            failed += 1;
        }
    }
    assert_eq!(failed, 0, "{failed} of {} SETs failed", segments * 1000);
    assert!(assert_resident_values_intact(&c, segments * 1000) > 0);

    // Each held reservation still completes intact.
    for (n, mut r) in open.into_iter().enumerate() {
        let v = stalled_value(STALLED_LEN);
        r.value_mut().copy_from_slice(&v);
        c.commit_segment_set(&mut r).expect("commit");
        drop(r);
        assert_eq!(c.get(format!("stalled{n}").as_bytes()), Some(v));
    }

    // With the reservations ended, streamed SETs are accepted again.
    let r = c
        .begin_segment_set(b"after", STALLED_LEN, TTL)
        .expect("reserve after the stalled SETs ended");
    drop(r);
}

/// A streamed SET into a segment another streamed SET already holds pins no
/// further segment, so it is accepted even when no more segments can be held.
#[test]
fn s3fifo_streamed_set_into_a_held_segment_is_accepted_at_the_limit() {
    let c = cache(64, s3fifo());
    let mut open = Vec::new();
    let mut key = 0usize;
    // Hold 3 of the small queue's 6 segments, the most it allows.
    for s in 0..3 {
        open.push(
            c.begin_segment_set(format!("stalled{s}").as_bytes(), STALLED_LEN, TTL)
                .expect("reserve"),
        );
        if s < 2 {
            for _ in 0..(SEGMENT / VALUE_LEN) {
                c.set(format!("fill{key}").as_bytes(), &value(key), TTL.unwrap())
                    .expect("fill set");
                key += 1;
            }
        }
    }
    // The third is in the current segment, which this one shares.
    let shared = c
        .begin_segment_set(b"shared", 1024, TTL)
        .expect("a reservation in a segment already held");
    // A segment's worth of SETs moves the write segment on; the next
    // streamed SET would hold a 4th segment and is refused.
    for _ in 0..(SEGMENT / VALUE_LEN) {
        c.set(format!("fill{key}").as_bytes(), &value(key), TTL.unwrap())
            .expect("fill set");
        key += 1;
    }
    assert!(matches!(
        c.begin_segment_set(b"fourth", STALLED_LEN, TTL),
        Err(cache_core::CacheError::Unsupported)
    ));
    drop(shared);
    drop(open);
}
