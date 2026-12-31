//! Tests for the io_uring disk tier (DirectIO / NVMe) demotion and read path.
//!
//! These tests exercise the `IoUringDiskLayer` through the `SegCache` API to
//! verify that items are demoted to disk write buffers on eviction and can
//! be read back. They also verify that flush queue and disk read params are
//! produced correctly.
//!
//! NOTE: These tests use the in-RAM write buffer path (no actual file I/O).
//! The server handler is responsible for submitting io_uring writes/reads.

use cache_core::{Cache, LookupResult};
use segcache::{IoUringDiskTierConfig, SegCache, SegCacheBuilder};
use std::time::Duration;

/// Build a small cache with io_uring disk tier configured.
///
/// - 8MB RAM for S3-FIFO (split: ~1 small queue segment, ~7 main segments)
/// - 1MB segments
/// - 8 disk segments with 4 write buffers
fn create_small_disk_cache() -> SegCache {
    SegCacheBuilder::new()
        .heap_size(8 * 1024 * 1024) // 8MB RAM
        .segment_size(1024 * 1024) // 1MB segments
        .hashtable_power(14) // 16K buckets
        .io_uring_disk_tier(IoUringDiskTierConfig {
            segment_count: 8,
            block_size: 4096,
            promotion_threshold: 2,
            write_buffer_count: 4,
            demotion_threshold: 0,
        })
        .build()
        .expect("Failed to create cache with io_uring disk tier")
}

/// Write a deterministic value for a given key index.
fn make_value(i: usize) -> Vec<u8> {
    // 512-byte values to fit many per segment but still be non-trivial
    let seed = format!("v{:06}_", i);
    seed.as_bytes().iter().copied().cycle().take(512).collect()
}

#[test]
fn test_demotion_happens() {
    let cache = create_small_disk_cache();

    // Write enough items to fill RAM and trigger eviction. 1MB segments,
    // of which eviction keeps two free, so ~6 take items. Each item is
    // ~512B + overhead ~= 560B, so ~1800 items per segment, ~11000 total in
    // RAM. Write 16000 items to guarantee eviction.
    let num_items = 16000;
    for i in 0..num_items {
        let key = format!("k:{}", i);
        let value = make_value(i);
        cache
            .set(key.as_bytes(), &value, Duration::from_secs(3600))
            .unwrap_or_else(|e| panic!("SET failed for key {}: {:?}", i, e));
    }

    let stats = cache
        .internal_stats()
        .expect("internal_stats should be Some for segcache");

    eprintln!(
        "demotions={}, evictions={}",
        stats.demotions, stats.evictions
    );

    assert!(
        stats.demotions > 0,
        "Expected demotions > 0, got {}. Items are not being demoted to disk.",
        stats.demotions
    );
}

/// `demotion_threshold` gates which RAM evictions reach disk. A write is
/// not a read, so at 1 an item nobody read is discarded, not demoted.
#[test]
fn demotion_threshold_one_demotes_only_items_that_were_read() {
    let build = |demotion_threshold| {
        SegCacheBuilder::new()
            .heap_size(8 * 1024 * 1024)
            .segment_size(1024 * 1024)
            .hashtable_power(14)
            .io_uring_disk_tier(IoUringDiskTierConfig {
                segment_count: 8,
                block_size: 4096,
                promotion_threshold: 2,
                write_buffer_count: 4,
                demotion_threshold,
            })
            .build()
            .expect("Failed to create cache with io_uring disk tier")
    };
    let fill = |cache: &SegCache, read: usize| {
        for i in 0..16000 {
            let key = format!("k:{}", i);
            cache
                .set(key.as_bytes(), &make_value(i), Duration::from_secs(3600))
                .unwrap_or_else(|e| panic!("SET failed for key {}: {:?}", i, e));
            // Read the first `read` items once while they are still in RAM.
            if i < read {
                assert!(cache.get(key.as_bytes()).is_some());
            }
        }
        cache.internal_stats().unwrap().demotions
    };

    let unread = fill(&build(1), 0);
    assert_eq!(unread, 0, "threshold 1 demoted {unread} items nobody read");

    let read = fill(&build(1), 1000);
    assert!(
        read > 0 && read <= 1000,
        "threshold 1 should demote only the 1000 read items, demoted {read}"
    );

    let all = fill(&build(0), 0);
    assert!(
        all > 1000,
        "threshold 0 should demote unread items, demoted {all}"
    );
}

#[test]
fn test_demoted_items_readable_from_write_buffer() {
    let cache = create_small_disk_cache();

    // Phase 1: Fill the cache to trigger demotion.
    let num_items = 16000;
    for i in 0..num_items {
        let key = format!("k:{}", i);
        let value = make_value(i);
        let _ = cache.set(key.as_bytes(), &value, Duration::from_secs(3600));
    }

    let stats = cache.internal_stats().unwrap();
    eprintln!(
        "demotions={}, evictions={}",
        stats.demotions, stats.evictions
    );

    // Phase 2: Read back ALL items and classify results.
    let mut ram_hits = 0;
    let mut disk_read_requests = 0;
    let mut misses = 0;

    for i in 0..num_items {
        let key = format!("k:{}", i);
        match cache.lookup(key.as_bytes()) {
            LookupResult::Hit(_) => ram_hits += 1,
            LookupResult::DiskRead(_) => disk_read_requests += 1,
            LookupResult::Miss => misses += 1,
        }
    }

    eprintln!(
        "ram_hits={}, disk_read_requests={}, misses={} (total={})",
        ram_hits,
        disk_read_requests,
        misses,
        ram_hits + disk_read_requests + misses
    );

    // With 4 write buffers, up to 4 segments of demoted items should be
    // readable from write buffers (returned as Hit, not DiskRead).
    // Items whose write buffers were flushed+detached would be DiskRead.
    // Items that couldn't be demoted (buffer pool exhausted) are misses.
    let total_found = ram_hits + disk_read_requests;
    assert!(
        total_found > 0,
        "Expected some items found (ram_hits + disk_reads), got 0. \
         demotions={}, evictions={}",
        stats.demotions,
        stats.evictions,
    );

    // The hit rate should be significantly better than without disk tier.
    // With 2MB RAM + 4 disk write buffers (4MB), we should retain ~6MB
    // worth of items out of ~4MB written.
    let hit_pct = (total_found as f64 / num_items as f64) * 100.0;
    eprintln!(
        "effective hit rate: {:.1}% ({} / {})",
        hit_pct, total_found, num_items
    );
}

#[test]
fn test_demoted_items_have_correct_values() {
    let cache = create_small_disk_cache();

    // Write items
    let num_items = 16000;
    for i in 0..num_items {
        let key = format!("k:{}", i);
        let value = make_value(i);
        let _ = cache.set(key.as_bytes(), &value, Duration::from_secs(3600));
    }

    // Read back and verify values. Use get() which returns data for
    // RAM hits and write-buffer hits, but returns None for DiskRead.
    let mut verified = 0;
    let mut found = 0;

    for i in 0..num_items {
        let key = format!("k:{}", i);
        let expected = make_value(i);
        if let Some(got) = cache.get(key.as_bytes()) {
            found += 1;
            assert_eq!(
                got,
                expected,
                "Data corruption for key {} (len got={}, expected={})",
                i,
                got.len(),
                expected.len()
            );
            verified += 1;
        }
    }

    let stats = cache.internal_stats().unwrap();
    eprintln!(
        "found={}, verified={}, demotions={}, evictions={}",
        found, verified, stats.demotions, stats.evictions
    );

    assert!(found > 0, "Expected some items readable via get(), got 0");
    assert_eq!(found, verified, "All found items should have correct data");
}

#[test]
fn test_lookup_returns_disk_read_after_buffer_detach() {
    // This test verifies the full lifecycle:
    // 1. Items are demoted to disk write buffers
    // 2. lookup() returns Hit (from write buffer) initially
    // 3. After simulating flush completion (buffer detached), lookup returns DiskRead
    use segcache::CacheLayer;

    let cache = create_small_disk_cache();

    // Fill the cache to trigger demotion.
    let num_items = 16000;
    for i in 0..num_items {
        let key = format!("k:{}", i);
        let value = make_value(i);
        let _ = cache.set(key.as_bytes(), &value, Duration::from_secs(3600));
    }

    let stats = cache.internal_stats().unwrap();
    eprintln!(
        "demotions={}, evictions={}",
        stats.demotions, stats.evictions
    );
    assert!(stats.demotions > 0, "Expected demotions > 0");

    // Count items by lookup result before flush
    let mut hit_count = 0;
    let mut disk_read_count = 0;
    let mut miss_count = 0;

    for i in 0..num_items {
        let key = format!("k:{}", i);
        match cache.lookup(key.as_bytes()) {
            LookupResult::Hit(_) => hit_count += 1,
            LookupResult::DiskRead(_) => disk_read_count += 1,
            LookupResult::Miss => miss_count += 1,
        }
    }

    eprintln!(
        "Before flush: hits={}, disk_reads={}, misses={}",
        hit_count, disk_read_count, miss_count
    );

    // Hits should include items in both RAM and disk write buffers.
    assert!(
        hit_count > 0,
        "Expected some hits (RAM + write buffer), got 0"
    );

    // Now drain the flush queue and complete all flushes.
    // This detaches write buffers, so subsequent lookups should return DiskRead.
    let disk_idx = (0..cache.layer_count())
        .find(|&i| matches!(cache.layer(i), Some(CacheLayer::IoUringDisk(_))))
        .expect("No IoUringDisk layer found");
    let disk_layer = match cache.layer(disk_idx) {
        Some(CacheLayer::IoUringDisk(dl)) => dl,
        _ => unreachable!(),
    };

    let flush_requests = disk_layer.take_flush_queue();
    eprintln!("flush_requests: {}", flush_requests.len());

    for req in &flush_requests {
        disk_layer.complete_flush(req.segment_id);
    }

    // Now re-lookup: items that were in write buffers should now be DiskRead.
    let mut hit_after = 0;
    let mut disk_read_after = 0;
    let mut miss_after = 0;

    for i in 0..num_items {
        let key = format!("k:{}", i);
        match cache.lookup(key.as_bytes()) {
            LookupResult::Hit(_) => hit_after += 1,
            LookupResult::DiskRead(params) => {
                disk_read_after += 1;
                // Verify the DiskReadParams look sane
                assert!(params.read_len > 0, "read_len should be > 0");
                assert!(
                    params.item_offset < params.read_len,
                    "item_offset should be within read_len for key k:{}",
                    i
                );
            }
            LookupResult::Miss => miss_after += 1,
        }
    }

    eprintln!(
        "After flush: hits={}, disk_reads={}, misses={}",
        hit_after, disk_read_after, miss_after
    );

    // After detaching write buffers, we should see DiskRead results
    // for items that were previously Hit from write buffers.
    assert!(
        disk_read_after > 0,
        "Expected some DiskRead results after flush completion, got 0. \
         The flush queue had {} requests. \
         Items are not transitioning from write-buffer to disk-read.",
        flush_requests.len()
    );
}

#[test]
fn test_disk_read_params_point_to_correct_data() {
    // Verify that DiskReadParams after flush point to correct item data.
    use segcache::{BasicHeader, CacheLayer};

    let segment_size = 1024 * 1024; // must match create_small_disk_cache
    let cache = create_small_disk_cache();

    // Fill cache to trigger demotion
    let num_items = 16000;
    for i in 0..num_items {
        let key = format!("k:{}", i);
        let value = make_value(i);
        let _ = cache.set(key.as_bytes(), &value, Duration::from_secs(3600));
    }

    let stats = cache.internal_stats().unwrap();
    assert!(stats.demotions > 0, "Expected demotions > 0");

    // Get the disk layer and flush all write buffers
    let disk_idx = (0..cache.layer_count())
        .find(|&i| matches!(cache.layer(i), Some(CacheLayer::IoUringDisk(_))))
        .expect("No IoUringDisk layer found");
    let disk_layer = match cache.layer(disk_idx) {
        Some(CacheLayer::IoUringDisk(dl)) => dl,
        _ => unreachable!(),
    };

    let flush_requests = disk_layer.take_flush_queue();
    eprintln!("flush_requests: {}", flush_requests.len());

    // Save the write buffer contents before detaching (simulating what
    // the server would write to the disk file).
    let mut disk_data: Vec<u8> = vec![0u8; 8 * segment_size]; // 8 disk segments
    for req in &flush_requests {
        let src = unsafe { std::slice::from_raw_parts(req.buffer_ptr, req.data_len as usize) };
        let offset = req.disk_offset as usize;
        disk_data[offset..offset + src.len()].copy_from_slice(src);
    }

    // Complete flushes (detaches write buffers)
    for req in &flush_requests {
        disk_layer.complete_flush(req.segment_id);
    }

    // Now lookup items and use DiskReadParams to read from our saved disk_data
    let mut verified = 0;
    let mut disk_reads = 0;
    let mut tag_collisions = 0;

    for i in 0..num_items {
        let key = format!("k:{}", i);
        let expected_value = make_value(i);

        if let LookupResult::DiskRead(params) = cache.lookup(key.as_bytes()) {
            disk_reads += 1;

            // Read from our saved disk data
            let offset = params.disk_offset as usize;
            let len = params.read_len as usize;
            if offset + len > disk_data.len() {
                continue; // Skip if out of range
            }

            let block = &disk_data[offset..offset + len];
            let item_offset = params.item_offset as usize;

            // Parse BasicHeader at item_offset
            if item_offset + BasicHeader::SIZE > block.len() {
                continue;
            }
            // Decoded from a private copy: `try_from_ptr` reads the flags
            // byte through an atomic view, which needs provenance permitting
            // writes, and a `&[u8]` cannot give that.
            let mut header_bytes = [0u8; BasicHeader::SIZE];
            header_bytes.copy_from_slice(&block[item_offset..item_offset + BasicHeader::SIZE]);
            let header = match unsafe { BasicHeader::try_from_ptr(header_bytes.as_mut_ptr()) } {
                Some(h) => h,
                None => continue,
            };

            // Extract key and value from the block
            let key_start = item_offset + BasicHeader::SIZE + header.optional_len() as usize;
            let key_end = key_start + header.key_len() as usize;
            let value_start = key_end;
            let value_end = value_start + header.value_len() as usize;

            if value_end > block.len() {
                continue;
            }

            // Verify the key matches — after write buffer detach, the hashtable
            // lookup trusts the 12-bit tag match without key verification. The
            // server verifies the key after the async disk read completes; we
            // must do the same here. Tag collisions are expected and harmless.
            let actual_key = &block[key_start..key_end];
            if actual_key != key.as_bytes() {
                tag_collisions += 1;
                continue;
            }

            let actual_value = &block[value_start..value_end];
            assert_eq!(
                actual_value,
                &expected_value[..],
                "Data mismatch for key k:{} (disk_offset={}, item_offset={})",
                i,
                params.disk_offset,
                params.item_offset
            );
            verified += 1;
        }
    }

    eprintln!(
        "disk_reads={}, verified={}, tag_collisions={}, demotions={}",
        disk_reads, verified, tag_collisions, stats.demotions
    );

    assert!(
        disk_reads > 0,
        "Expected some DiskRead results after flush, got 0"
    );
    assert!(
        verified > 0,
        "Expected some items verified from disk data, got 0"
    );
    // All disk reads should either verify correctly or be tag collisions
    assert_eq!(
        disk_reads,
        verified + tag_collisions,
        "All disk reads should either verify or be tag collisions"
    );
}

/// Fill the cache with numeric values, then complete every pending flush so
/// demoted items sit on committed disk segments. Returns a key whose value
/// is now only on disk (its lookup is `DiskRead`).
fn a_counter_on_committed_disk() -> (std::sync::Arc<SegCache>, String) {
    use segcache::CacheLayer;

    let cache = std::sync::Arc::new(create_small_disk_cache());
    // "10", zero-padded so items are large enough to force demotion. The
    // padding parses: `increment` trims and reads the value as a u64.
    let value = format!("{:0>512}", 10);
    for i in 0..16000 {
        let _ = cache.set(
            format!("k:{i}").as_bytes(),
            value.as_bytes(),
            Duration::from_secs(3600),
        );
    }

    let disk_idx = (0..cache.layer_count())
        .find(|&i| matches!(cache.layer(i), Some(CacheLayer::IoUringDisk(_))))
        .expect("no io_uring disk layer");
    let Some(CacheLayer::IoUringDisk(disk)) = cache.layer(disk_idx) else {
        unreachable!()
    };
    for req in disk.take_flush_queue() {
        disk.complete_flush(req.segment_id);
    }

    let key = (0..16000)
        .map(|i| format!("k:{i}"))
        .find(|k| is_disk_read(&cache, k.as_bytes()))
        .expect("precondition: some item is on a committed disk segment");
    (cache, key)
}

/// `increment` and `decrement` must return for an item on a committed disk
/// segment, with an error rather than an answer from the wrong value.
///
/// The item's key is only on disk, so without a key read the operation
/// cannot know whether the entry is this key's: it returns `KeyUnresolved`.
/// A retry loop that read that as "transiently unreadable" would spin
/// forever, since nothing changes between retries.
///
/// `initial` is set, so a fix that read the item as absent would return 1 (a
/// fresh counter) and fail too.
#[test]
fn a_counter_on_committed_disk_does_not_hang() {
    for (name, op, want) in [("increment", true, 11u64), ("decrement", false, 9u64)] {
        let (cache, key) = a_counter_on_committed_disk();

        // The state a retry loop cannot leave: the synchronous read finds
        // nothing, and the hashtable still indexes the key. Checked directly,
        // so a timeout below is this and not some other stall.
        assert!(
            cache.get(key.as_bytes()).is_none(),
            "{key} is readable synchronously"
        );
        assert!(
            is_disk_read(&cache, key.as_bytes()),
            "{key} is no longer indexed"
        );

        let (tx, rx) = std::sync::mpsc::channel();
        {
            let (cache, key) = (cache.clone(), key.clone());
            std::thread::spawn(move || {
                let ttl = Some(Duration::from_secs(3600));
                let r = if op {
                    cache.increment(key.as_bytes(), 1, Some(0), ttl)
                } else {
                    cache.decrement(key.as_bytes(), 1, Some(0), ttl)
                };
                let _ = tx.send(r);
            });
        }

        // An error, not a guess: the key has to be read through the ring,
        // which a synchronous incr cannot drive.
        match rx.recv_timeout(Duration::from_secs(5)) {
            Err(_) => panic!("{name} on {key} did not return within 5s"),
            Ok(got) => assert!(
                matches!(got, Err(cache_core::CacheError::KeyUnresolved(_))),
                "{name} on {key} returned {got:?} (the value is 10, so success would be {want})"
            ),
        }
    }
}

/// `append` and `prepend` on an item that is only on a committed disk
/// segment return an error and leave the item alone.
///
/// The item's key is only on disk, so they return `KeyUnresolved` until it
/// is read. Reported as `KeyNotFound`, RESP APPEND treated the key as
/// deleted and stored the appended bytes as the whole value.
#[test]
fn append_on_committed_disk_does_not_replace_the_value() {
    for (name, op) in [("append", true), ("prepend", false)] {
        let (cache, key) = a_counter_on_committed_disk();
        let r = if op {
            cache.append(key.as_bytes(), b"tail")
        } else {
            cache.prepend(key.as_bytes(), b"head")
        };
        assert!(
            matches!(r, Err(cache_core::CacheError::KeyUnresolved(_))),
            "{name} on {key} returned {r:?}"
        );
        assert!(
            is_disk_read(&cache, key.as_bytes()),
            "{name} on {key} replaced the item on disk"
        );
    }
}

/// An APPEND of a key whose item is only on a committed disk segment,
/// rerun after each key read as the server reruns a suspended command, is
/// applied at most once — and exactly once when it answers Ok.
///
/// The first run stops with `KeyUnresolved` before anything is published.
/// The rerun finds the key's entry but cannot read the value, which is only
/// on disk: it answers `SegmentNotAccessible` and stores nothing, so the
/// reruns never concatenate twice. Once the value is back in RAM, the same
/// replayed APPEND stores exactly one copy of the suffix.
#[test]
fn append_on_a_disk_only_key_is_applied_once() {
    let (cache, disk_data) = committed_to_disk();
    let key = a_key_only_on_disk(&cache, &disk_data);
    let memo = cache_core::KeyMemo::new();

    // The server's replay loop: run, read the key it waits on, run again.
    let (r, reads) = with_key_reads(&cache, &disk_data, &memo, || {
        cache.append(key.as_bytes(), b"-tail")
    });
    assert!(reads > 0, "the APPEND never asked for the disk entry's key");
    assert_eq!(r, Err(cache_core::CacheError::SegmentNotAccessible));
    // Nothing was published: the entry still points at the disk item.
    let (on_disk, _) = with_key_reads(&cache, &disk_data, &memo, || {
        is_disk_read(&cache, key.as_bytes())
    });
    assert!(
        on_disk,
        "the failed APPEND replaced or removed the disk entry"
    );

    // With the value back in RAM, the same replay applies the suffix once.
    let (stored, _) = with_key_reads(&cache, &disk_data, &memo, || {
        Cache::set(
            &cache,
            key.as_bytes(),
            b"ram",
            Some(Duration::from_secs(60)),
        )
    });
    assert_eq!(stored, Ok(()));
    let (len, _) = with_key_reads(&cache, &disk_data, &memo, || {
        cache.append(key.as_bytes(), b"-tail")
    });
    assert_eq!(len, Ok(b"ram-tail".len()));
    let (value, _) = with_key_reads(&cache, &disk_data, &memo, || cache.get(key.as_bytes()));
    assert_eq!(value.as_deref(), Some(&b"ram-tail"[..]));
}

/// A cache whose demoted items sit on committed disk segments, so every key
/// check on them must read the key, and the bytes each flush would have
/// written to disk.
fn committed_to_disk() -> (SegCache, Vec<u8>) {
    commit_to_disk(create_small_disk_cache(), 0)
}

/// How many keys [`commit_to_disk`] writes before its first flush, and in
/// each later round.
const FIRST_ROUND_KEYS: usize = 8000;
const ROUND_KEYS: usize = 1000;
/// The most rounds [`commit_to_disk`] writes after the first before giving up.
const MAX_EXTRA_ROUNDS: usize = 16;
/// Every key [`commit_to_disk`] can have written is `k:i` for `i` below this.
const MAX_KEYS: usize = FIRST_ROUND_KEYS + MAX_EXTRA_ROUNDS * ROUND_KEYS;

/// Write keys `k:0`, `k:1`, ... into `cache`, a cache with 1 MB segments and
/// an 8-segment disk tier, reading each `reads` times after its SET, then
/// complete every flush, until at least one disk segment has been flushed.
/// Returns the cache and the bytes the flushes wrote.
///
/// Writes 8000 keys, then 1000 more at a time while no flush has been
/// queued, up to [`MAX_KEYS`]. A disk segment is flushed only once it is
/// sealed, and how much is demoted before one seals depends on the clock:
/// an item demoted from the main cache keeps its segment's remaining TTL,
/// which drops into the next lower disk TTL bucket once a second has passed
/// since that segment was created. With `s3fifo` and reads, 8000 keys demote
/// only about a segment and a half, so when the demotions straddle a second
/// they fill two buckets' segments halfway and seal neither.
fn commit_to_disk(cache: SegCache, reads: usize) -> (SegCache, Vec<u8>) {
    use segcache::CacheLayer;

    let segment_size = 1024 * 1024; // as `create_small_disk_cache`
    let disk_idx = (0..cache.layer_count())
        .find(|&i| matches!(cache.layer(i), Some(CacheLayer::IoUringDisk(_))))
        .expect("no io_uring disk layer");
    let mut disk_data = vec![0u8; 8 * segment_size];
    let mut written = 0;
    let mut round = FIRST_ROUND_KEYS;
    loop {
        for i in written..written + round {
            let key = format!("k:{i}");
            let _ = cache.set(key.as_bytes(), &make_value(i), Duration::from_secs(3600));
            for _ in 0..reads {
                let _ = cache.get(key.as_bytes());
            }
        }
        written += round;
        round = ROUND_KEYS;

        let Some(CacheLayer::IoUringDisk(disk)) = cache.layer(disk_idx) else {
            unreachable!()
        };
        let flushes = disk.take_flush_queue();
        let flushed = !flushes.is_empty();
        for req in flushes {
            let src = unsafe { std::slice::from_raw_parts(req.buffer_ptr, req.data_len as usize) };
            let offset = req.disk_offset as usize;
            disk_data[offset..offset + src.len()].copy_from_slice(src);
            disk.complete_flush(req.segment_id);
        }
        if flushed {
            return (cache, disk_data);
        }
        assert!(
            written < MAX_KEYS,
            "precondition: no disk segment was sealed after {written} keys"
        );
    }
}

/// Read the key at `location` from `disk_data`, as the server's key read
/// does, and record it in `memo`.
fn read_key_into(
    cache: &SegCache,
    disk_data: &[u8],
    memo: &cache_core::KeyMemo,
    location: cache_core::Location,
) {
    use segcache::BasicHeader;

    let key = cache.key_read(location).and_then(|params| {
        let block = &disk_data[params.disk_offset as usize..][..params.read_len as usize];
        let item = params.item_offset as usize;
        let mut header_bytes = [0u8; BasicHeader::SIZE];
        header_bytes.copy_from_slice(&block[item..item + BasicHeader::SIZE]);
        let header = unsafe { BasicHeader::try_from_ptr(header_bytes.as_mut_ptr()) };
        let key = header.map(|header| {
            let start = item + BasicHeader::SIZE + header.optional_len() as usize;
            block[start..start + header.key_len() as usize].to_vec()
        });
        cache.release_disk_read(params.segment_id, params.pool_id);
        key
    });
    memo.record(location, key);
}

/// Run `op` with `memo` installed, reading the key it waits on and running it
/// again until it no longer does. Returns the result and how many reads it
/// took.
fn with_key_reads<R>(
    cache: &SegCache,
    disk_data: &[u8],
    memo: &cache_core::KeyMemo,
    mut op: impl FnMut() -> R,
) -> (R, usize) {
    for reads in 0..64 {
        let result = cache_core::with_key_memo(memo, &mut op);
        match memo.unresolved() {
            None if memo.pending_resolve().is_none() => {
                memo.clear();
                return (result, reads);
            }
            None => {
                let (key, location) = memo.pending_resolve().unwrap();
                read_key_into(cache, disk_data, memo, location);
                cache_core::with_key_memo(memo, || cache.resolve_key(&key));
            }
            Some(location) => read_key_into(cache, disk_data, memo, location),
        }
    }
    panic!("an operation still waited on a key read after 64 reads");
}

/// Whether `key`'s lookup answers `DiskRead`, releasing the read's pin.
fn is_disk_read(cache: &SegCache, key: &[u8]) -> bool {
    match cache.lookup(key) {
        LookupResult::DiskRead(params) => {
            cache.release_disk_read(params.segment_id, params.pool_id);
            true
        }
        _ => false,
    }
}

/// Whether `key`'s lookup answers `Miss`, releasing any read's pin.
fn is_miss(cache: &SegCache, key: &[u8]) -> bool {
    match cache.lookup(key) {
        LookupResult::Miss => true,
        LookupResult::DiskRead(params) => {
            cache.release_disk_read(params.segment_id, params.pool_id);
            false
        }
        LookupResult::Hit(_) => false,
    }
}

/// A key whose current item is only on a committed disk segment.
fn a_key_only_on_disk(cache: &SegCache, disk_data: &[u8]) -> String {
    let memo = cache_core::KeyMemo::new();
    (0..MAX_KEYS)
        .map(|i| format!("k:{i}"))
        .find(|k| {
            with_key_reads(cache, disk_data, &memo, || {
                is_disk_read(cache, k.as_bytes())
            })
            .0
        })
        .expect("precondition: some item is on a committed disk segment")
}

/// A SET of a key whose item is only on disk reads the key, then replaces
/// the disk entry: the key has one entry, so a DELETE removes it for good.
#[test]
fn set_over_a_disk_only_key_reads_it_and_replaces_its_entry() {
    let (cache, disk_data) = committed_to_disk();
    let key = a_key_only_on_disk(&cache, &disk_data);
    let memo = cache_core::KeyMemo::new();

    let (stored, reads) = with_key_reads(&cache, &disk_data, &memo, || {
        Cache::set(
            &cache,
            key.as_bytes(),
            b"new",
            Some(Duration::from_secs(60)),
        )
    });
    assert_eq!(stored, Ok(()));
    assert!(reads > 0, "the SET did not read the disk entry's key");

    let (value, _) = with_key_reads(&cache, &disk_data, &memo, || cache.get(key.as_bytes()));
    assert_eq!(value.as_deref(), Some(&b"new"[..]));
    let (deleted, _) = with_key_reads(&cache, &disk_data, &memo, || cache.delete(key.as_bytes()));
    assert!(deleted);
    let (after, _) = with_key_reads(&cache, &disk_data, &memo, || {
        is_miss(&cache, key.as_bytes())
    });
    assert!(after, "the old disk entry came back after DELETE");
}

/// DELETE, ADD, REPLACE and contains on a key whose item is only on disk
/// read the key and answer as for a key in RAM.
#[test]
fn keyed_operations_on_a_disk_only_key_read_it() {
    let (cache, disk_data) = committed_to_disk();
    let memo = cache_core::KeyMemo::new();
    let ttl = Duration::from_secs(60);

    let key = a_key_only_on_disk(&cache, &disk_data);
    let (present, reads) =
        with_key_reads(&cache, &disk_data, &memo, || cache.contains(key.as_bytes()));
    assert!(
        present && reads > 0,
        "contains: present={present} reads={reads}"
    );
    let (added, _) = with_key_reads(&cache, &disk_data, &memo, || {
        cache.add(key.as_bytes(), b"x", ttl)
    });
    assert_eq!(added, Err(cache_core::CacheError::KeyExists));
    let (replaced, _) = with_key_reads(&cache, &disk_data, &memo, || {
        cache.replace(key.as_bytes(), b"y", ttl)
    });
    assert_eq!(replaced, Ok(()));

    let key = a_key_only_on_disk(&cache, &disk_data);
    let (deleted, reads) =
        with_key_reads(&cache, &disk_data, &memo, || cache.delete(key.as_bytes()));
    assert!(
        deleted && reads > 0,
        "delete: deleted={deleted} reads={reads}"
    );
    let (absent, _) = with_key_reads(&cache, &disk_data, &memo, || {
        is_miss(&cache, key.as_bytes())
    });
    assert!(absent, "DELETE left the disk entry");
}

/// A streamed SET's commit that must read a key is retried with the same
/// reservation, and the item is counted once.
#[test]
fn a_streamed_commit_retried_after_a_key_read_counts_its_item_once() {
    let (cache, disk_data) = committed_to_disk();
    let key = a_key_only_on_disk(&cache, &disk_data);
    let memo = cache_core::KeyMemo::new();
    let before = cache.internal_stats().unwrap();

    let mut reservation = cache
        .begin_segment_set(key.as_bytes(), 1000, Some(Duration::from_secs(60)))
        .expect("reserve");
    reservation.value_mut().fill(0xAB);
    let (committed, reads) = with_key_reads(&cache, &disk_data, &memo, || {
        cache.commit_segment_set(&mut reservation)
    });
    assert_eq!(committed, Ok(()));
    assert!(reads > 0, "the commit did not read the disk entry's key");
    drop(reservation);

    let (value, _) = with_key_reads(&cache, &disk_data, &memo, || cache.get(key.as_bytes()));
    assert_eq!(value, Some(vec![0xAB; 1000]));
    let after = cache.internal_stats().unwrap();
    assert!(
        after.resident_items <= before.resident_items + 1,
        "the item was counted {} times",
        after.resident_items.saturating_sub(before.resident_items)
    );
}

/// Once an operation in a command meets an unknown key, every later
/// operation in the same command refuses before changing anything, even on
/// another key: the command will run again from the start, as APPEND's
/// `contains` then `set` would.
#[test]
fn a_write_after_an_unknown_key_in_the_same_command_refuses() {
    let (cache, disk_data) = committed_to_disk();
    let key = a_key_only_on_disk(&cache, &disk_data);
    let memo = cache_core::KeyMemo::new();

    let stored = cache_core::with_key_memo(&memo, || {
        let present = cache.contains(key.as_bytes());
        assert!(!present, "contains answered without reading the key");
        Cache::set(
            &cache,
            b"a key never stored",
            b"new",
            Some(Duration::from_secs(60)),
        )
    });
    assert!(
        matches!(stored, Err(cache_core::CacheError::KeyUnresolved(_))),
        "the write ran after an unknown key: {stored:?}"
    );
    memo.clear();
    assert!(
        cache.get(b"a key never stored").is_none(),
        "the refused write stored its value"
    );
}

/// A key recorded in the memo is the answer for its location: an entry
/// recorded as holding another key is not read again.
#[test]
fn a_recorded_key_answers_its_location() {
    let (cache, key) = a_counter_on_committed_disk();
    let memo = cache_core::KeyMemo::new();
    let location = cache_core::with_key_memo(&memo, || match cache.lookup(key.as_bytes()) {
        LookupResult::DiskRead(params) => {
            cache.release_disk_read(params.segment_id, params.pool_id);
            params.location
        }
        _ => panic!("precondition: {key} reads from disk"),
    });
    memo.record(location, Some(b"another key".to_vec()));
    let lookup = cache_core::with_key_memo(&memo, || is_disk_read(&cache, key.as_bytes()));
    assert!(
        !lookup,
        "the lookup read an entry the memo says holds another key"
    );
}

/// Cancelling a reservation whose commit returned `KeyUnresolved` uncounts
/// the item that commit published.
#[test]
fn cancelling_an_unresolved_commit_uncounts_its_item() {
    let (cache, disk_data) = committed_to_disk();
    let key = a_key_only_on_disk(&cache, &disk_data);
    let memo = cache_core::KeyMemo::new();
    let before = cache.internal_stats().unwrap().resident_items;

    let mut reservation = cache
        .begin_segment_set(key.as_bytes(), 1000, Some(Duration::from_secs(60)))
        .expect("reserve");
    let committed = cache_core::with_key_memo(&memo, || cache.commit_segment_set(&mut reservation));
    assert!(
        matches!(committed, Err(cache_core::CacheError::KeyUnresolved(_))),
        "precondition: the commit waits on a key read, got {committed:?}"
    );
    cache.cancel_segment_set(reservation);
    memo.clear();

    assert_eq!(cache.internal_stats().unwrap().resident_items, before);
    let (on_disk, _) = with_key_reads(&cache, &disk_data, &memo, || {
        is_disk_read(&cache, key.as_bytes())
    });
    assert!(on_disk, "the cancelled commit changed the key");
}

/// With `s3fifo`, a large SET that the small queue has no segment to spare
/// for is received into a buffer, and the server stores that buffer with
/// `set`. Over a key whose item is only on disk, the store reads the key
/// and then replaces the disk entry, so only the new value remains.
#[test]
fn a_buffered_large_set_over_a_disk_only_key_replaces_its_entry() {
    let cache = SegCacheBuilder::new()
        .heap_size(8 * 1024 * 1024)
        .segment_size(1024 * 1024)
        .hashtable_power(14)
        .eviction_policy(segcache::EvictionPolicy::S3Fifo {
            small_queue_percent: 25,
            demotion_threshold: 1,
        })
        .io_uring_disk_tier(IoUringDiskTierConfig {
            segment_count: 8,
            block_size: 4096,
            promotion_threshold: 2,
            write_buffer_count: 4,
            demotion_threshold: 0,
        })
        .build()
        .unwrap();
    let (cache, disk_data) = commit_to_disk(cache, 3);
    let key = a_key_only_on_disk(&cache, &disk_data);
    let memo = cache_core::KeyMemo::new();
    let ttl = Duration::from_secs(60);

    // The small queue of this cache has fewer segments than a pin needs to
    // leave free, so a large SET is given no segment.
    let begin = cache_core::with_key_memo(&memo, || {
        cache.begin_segment_set(key.as_bytes(), 70_000, Some(ttl))
    });
    assert!(
        matches!(begin, Err(cache_core::CacheError::Unsupported)),
        "precondition: the large SET was given a segment"
    );
    memo.clear();

    // What server/src/connection.rs does with a buffered large SET.
    let mut reservation = cache_core::SetReservation::new(key.as_bytes(), 70_000, &[], ttl);
    for (i, b) in reservation.value_mut().iter_mut().enumerate() {
        *b = (i % 251) as u8;
    }
    let (stored, reads) = with_key_reads(&cache, &disk_data, &memo, || {
        Cache::set(
            &cache,
            reservation.key(),
            reservation.value(),
            Some(reservation.ttl()),
        )
    });
    assert_eq!(stored, Ok(()));
    assert!(reads > 0, "the store did not read the disk entry's key");

    let (value, _) = with_key_reads(&cache, &disk_data, &memo, || cache.get(key.as_bytes()));
    assert_eq!(value.as_deref(), Some(reservation.value()));
    let (deleted, _) = with_key_reads(&cache, &disk_data, &memo, || cache.delete(key.as_bytes()));
    assert!(deleted);
    let (after, _) = with_key_reads(&cache, &disk_data, &memo, || {
        is_miss(&cache, key.as_bytes())
    });
    assert!(after, "the old disk entry came back after DELETE");
}

/// A REPLACE that stored its value does not leave the command waiting on a
/// key read, which would discard its reply and run it again. It records the
/// duplicate resolution to finish instead, as a SET does.
///
/// The keys to test are those whose bucket holds another key's unread entry
/// with the same tag: a SET of one leaves a resolution pending, and a
/// REPLACE straight after it meets the same entry.
#[test]
fn a_stored_replace_beside_an_unread_entry_is_not_run_again() {
    let ttl = Duration::from_secs(3600);
    let mut tested = 0;
    for _ in 0..200 {
        let (cache, _) = committed_to_disk();
        for i in 0..8000 {
            let key = format!("k:{i}");
            let memo = cache_core::KeyMemo::new();
            let set = cache_core::with_key_memo(&memo, || {
                Cache::set(&cache, key.as_bytes(), b"v", Some(ttl))
            });
            if set.is_err() || memo.pending_resolve().is_none() {
                continue;
            }
            memo.clear();
            let replaced =
                cache_core::with_key_memo(&memo, || cache.replace(key.as_bytes(), b"w", ttl));
            if replaced.is_err() {
                continue;
            }
            assert_eq!(memo.unresolved(), None, "{key} would be run again");
            // Storing the item can evict the unread entry's segment; the
            // REPLACE then met no unread entry.
            tested += memo.pending_resolve().is_some() as u32;
        }
        if tested > 0 {
            return;
        }
    }
    panic!("no key met an unread entry with its tag");
}

/// INCR, DECR, APPEND and PREPEND of a key whose item is in a disk tier
/// are applied there, once, with the compare-and-swap they use in RAM: on
/// the mmap tier for every item, on the io_uring tier for one still in a
/// write buffer. Only an item already written to an io_uring segment, which
/// a synchronous call cannot read, answers `SegmentNotAccessible`. They run
/// on their own thread, so one that never returns fails the test.
#[test]
fn updates_of_a_key_in_a_disk_tier_return() {
    let ttl = Duration::from_secs(3600);
    let builder = || {
        SegCacheBuilder::new()
            .heap_size(8 * 1024 * 1024)
            .segment_size(1024 * 1024)
            .hashtable_power(14)
            .eviction_policy(segcache::EvictionPolicy::S3Fifo {
                small_queue_percent: 25,
                demotion_threshold: 1,
            })
    };
    let dir = tempfile::TempDir::new().unwrap();
    let mmap = segcache::DiskTierConfig::new(dir.path().join("disk.dat"), 8 * 1024 * 1024);
    let io_uring = IoUringDiskTierConfig {
        segment_count: 8,
        block_size: 4096,
        promotion_threshold: 2,
        write_buffer_count: 4,
        demotion_threshold: 0,
    };
    const OPS: [&str; 4] = ["incr", "decr", "append", "prepend"];
    for (tier, builder) in [
        ("mmap", builder().disk_tier(mmap)),
        ("io_uring", builder().io_uring_disk_tier(io_uring)),
    ] {
        let cache = builder.build().unwrap();
        // The number 7, padded: the counter commands trim it.
        let value = format!("{:<1000}", 7);
        for i in 0..12_000 {
            let key = format!("k:{i}");
            cache.set(key.as_bytes(), value.as_bytes(), ttl).unwrap();
            // Read, so that eviction demotes it rather than dropping it.
            for _ in 0..3 {
                let _ = cache.get(key.as_bytes());
            }
        }

        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            // Per op: applied to an item read from disk, refused.
            let (mut from_disk, mut refused) = ([0; 4], [0; 4]);
            for i in 0..12_000 {
                let key = format!("k:{i}");
                let op = i % 4;
                let disk_hits = || cache.internal_stats().unwrap().disk_hits;
                let before = disk_hits();
                let result = match op {
                    0 => Cache::increment(&cache, key.as_bytes(), 1, None, Some(ttl))
                        .map(|n| n.to_string().into_bytes()),
                    1 => Cache::decrement(&cache, key.as_bytes(), 1, None, Some(ttl))
                        .map(|n| n.to_string().into_bytes()),
                    2 => cache.append(key.as_bytes(), b"+").map(|n| {
                        assert_eq!(n, value.len() + 1, "{key}");
                        format!("{value}+").into_bytes()
                    }),
                    _ => cache.prepend(key.as_bytes(), b"+").map(|n| {
                        assert_eq!(n, value.len() + 1, "{key}");
                        format!("+{value}").into_bytes()
                    }),
                };
                let read_disk = disk_hits() > before;
                match result {
                    Ok(want) => {
                        if op < 2 {
                            let n = if op == 0 { b"8" } else { b"6" };
                            assert_eq!(want, n, "{key}");
                        }
                        // What was stored is what the call answered: the
                        // update was applied once. The write can evict it.
                        if let Some(got) = cache.get(key.as_bytes()) {
                            assert_eq!(got, want, "{key}");
                        }
                        from_disk[op] += read_disk as u32;
                    }
                    Err(cache_core::CacheError::SegmentNotAccessible) => refused[op] += 1,
                    Err(cache_core::CacheError::KeyNotFound) => {}
                    Err(e) => panic!("{key}: {e:?}"),
                }
            }
            let _ = done_tx.send((from_disk, refused));
        });
        let (from_disk, refused) = done_rx
            .recv_timeout(Duration::from_secs(60))
            .unwrap_or_else(|e| panic!("{tier}: an update did not return: {e}"));
        eprintln!("{tier}: {OPS:?} applied from disk {from_disk:?}, refused {refused:?}");
        assert!(
            from_disk.iter().all(|&n| n > 0),
            "{tier}: {OPS:?} applied from disk {from_disk:?}"
        );
        if tier == "mmap" {
            assert_eq!(refused, [0; 4], "{tier}: {OPS:?} refused");
        }
    }
}

/// The cache's io_uring disk layer.
fn io_uring_disk_layer(cache: &SegCache) -> &cache_core::IoUringDiskLayer {
    (0..cache.layer_count())
        .find_map(|i| match cache.layer(i) {
            Some(segcache::CacheLayer::IoUringDisk(disk)) => Some(disk),
            _ => None,
        })
        .expect("no io_uring disk layer")
}

/// Several workers SET into one TTL bucket while a flusher submits and
/// completes the disk tier's flushes, as the server does. Every write
/// buffer comes back to the pool: once the flushes are done, the only
/// segments still holding one are the buckets' Live write segments.
///
/// An append that seals a Live tail without queueing its flush leaves that
/// segment holding its buffer until eviction, which on the disk tier runs
/// only when no segment is free.
#[test]
fn write_buffers_return_to_the_pool_with_several_workers() {
    use cache_core::{RamPool, Segment, State};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    const WORKERS: usize = 4;
    for round in 0..5 {
        let cache = Arc::new(
            SegCacheBuilder::new()
                .heap_size(4 * 1024 * 1024)
                .segment_size(256 * 1024)
                .hashtable_power(16)
                .io_uring_disk_tier(IoUringDiskTierConfig {
                    segment_count: 512,
                    block_size: 4096,
                    promotion_threshold: 2,
                    write_buffer_count: 16,
                    demotion_threshold: 0,
                })
                .build()
                .expect("Failed to create cache with io_uring disk tier"),
        );
        let flush_all = |cache: &SegCache| {
            let disk = io_uring_disk_layer(cache);
            let requests = disk.take_flush_queue();
            for request in &requests {
                disk.complete_flush(request.segment_id);
            }
            requests.len()
        };

        let done = Arc::new(AtomicBool::new(false));
        let flushed = std::thread::scope(|s| {
            let flusher = {
                let (cache, done) = (&cache, &done);
                s.spawn(move || {
                    let mut flushed = 0;
                    while !done.load(Ordering::Acquire) {
                        flushed += flush_all(cache);
                        std::thread::yield_now();
                    }
                    flushed
                })
            };
            let workers: Vec<_> = (0..WORKERS)
                .map(|w| {
                    let cache = &cache;
                    s.spawn(move || {
                        for i in 0..6000 {
                            let key = format!("w{w}:k{i}");
                            let _ = cache.set(
                                key.as_bytes(),
                                &make_value(i),
                                Duration::from_secs(3600),
                            );
                        }
                    })
                })
                .collect();
            for worker in workers {
                worker.join().expect("worker");
            }
            done.store(true, Ordering::Release);
            flusher.join().expect("flusher") + flush_all(&cache)
        });

        let disk = io_uring_disk_layer(&cache);
        let stats = cache.internal_stats().expect("stats");
        assert!(
            stats.demotions > 1000,
            "round {round}: too few demotions ({}) to exercise the disk tier",
            stats.demotions
        );
        assert!(flushed > 0, "round {round}: nothing was flushed");

        let pool = disk.pool();
        let holding: Vec<(u32, State)> = (0..pool.segment_count() as u32)
            .filter_map(|id| {
                let segment = pool.get(id)?;
                segment.has_write_buffer().then(|| (id, segment.state()))
            })
            .collect();
        let stranded: Vec<_> = holding.iter().filter(|(_, s)| *s != State::Live).collect();
        assert!(
            stranded.is_empty(),
            "round {round}: segments hold write buffers with every flush done: {stranded:?}"
        );
        assert_eq!(
            disk.write_buffers_available() + holding.len(),
            disk.write_buffers_total(),
            "round {round}: write buffers lost"
        );
    }
}

/// Four threads that APPEND to the same keys at once, the keys' items on the
/// mmap disk tier, each land once: the compare-and-swap of an item read from
/// disk fails for all but one of the threads that read it, and those read the
/// key again. Whatever eviction does meanwhile, a key still present holds
/// the byte of every thread whose APPEND answered `Ok`, and no other.
#[test]
fn concurrent_appends_to_keys_on_the_mmap_tier_each_land_once() {
    const THREADS: usize = 4;
    const KEYS: usize = 12_000;
    let ttl = Duration::from_secs(3600);
    let dir = tempfile::TempDir::new().unwrap();
    let cache = SegCacheBuilder::new()
        .heap_size(8 * 1024 * 1024)
        .segment_size(1024 * 1024)
        .hashtable_power(14)
        .eviction_policy(segcache::EvictionPolicy::S3Fifo {
            small_queue_percent: 25,
            demotion_threshold: 1,
        })
        .disk_tier(segcache::DiskTierConfig::new(
            dir.path().join("disk.dat"),
            8 * 1024 * 1024,
        ))
        .build()
        .unwrap();
    let value = vec![b'x'; 1000];
    for i in 0..KEYS {
        let key = format!("k:{i}");
        cache.set(key.as_bytes(), &value, ttl).unwrap();
        for _ in 0..3 {
            let _ = cache.get(key.as_bytes());
        }
    }
    let disk_hits = cache.internal_stats().unwrap().disk_hits;

    let barrier = std::sync::Barrier::new(THREADS);
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let cache = std::sync::Arc::new(cache);
    {
        let cache = cache.clone();
        std::thread::spawn(move || {
            // Per thread, the keys its APPEND was applied to.
            let landed: Result<Vec<Vec<bool>>, String> = std::thread::scope(|s| {
                let handles: Vec<_> = (0..THREADS)
                    .map(|t| {
                        let (cache, barrier) = (&cache, &barrier);
                        s.spawn(move || {
                            (0..KEYS)
                                .map(|i| {
                                    barrier.wait();
                                    let key = format!("k:{i}");
                                    // A full cache with four writers can
                                    // fail a write; that APPEND publishes
                                    // nothing. Any other error is recorded,
                                    // not raised, so no thread is left at
                                    // the barrier.
                                    match cache.append(key.as_bytes(), &[b'a' + t as u8]) {
                                        Ok(_) => Ok(true),
                                        Err(
                                            cache_core::CacheError::KeyNotFound
                                            | cache_core::CacheError::OutOfMemory,
                                        ) => Ok(false),
                                        Err(e) => Err(format!("{key}: {e:?}")),
                                    }
                                })
                                // Every round runs, so that no thread
                                // waits at the barrier for one that stopped.
                                .collect::<Vec<Result<bool, String>>>()
                                .into_iter()
                                .collect::<Result<Vec<bool>, String>>()
                        })
                    })
                    .collect();
                handles.into_iter().map(|h| h.join().unwrap()).collect()
            });
            let _ = done_tx.send(landed);
        });
    }
    let landed = done_rx
        .recv_timeout(Duration::from_secs(120))
        .unwrap_or_else(|e| panic!("an APPEND did not return: {e}"))
        .unwrap_or_else(|e| panic!("an APPEND failed: {e}"));
    assert!(
        cache.internal_stats().unwrap().disk_hits > disk_hits,
        "precondition: no APPEND read its key from disk"
    );

    // Per key, the bytes of the threads whose APPEND was applied, in order.
    let wanted = (0..KEYS).map(|i| {
        (0..THREADS)
            .filter(|&t| landed[t][i])
            .map(|t| b'a' + t as u8)
            .collect::<Vec<u8>>()
    });
    let mut checked = 0;
    for (i, want) in wanted.enumerate() {
        let key = format!("k:{i}");
        let Some(got) = cache.get(key.as_bytes()) else {
            continue;
        };
        let (head, tail) = got.split_at(value.len());
        assert_eq!(head, value.as_slice(), "{key}");
        let mut tail = tail.to_vec();
        tail.sort();
        assert_eq!(tail, want, "{key}");
        checked += 1;
    }
    assert!(checked > 0, "no key was left to check");
}

/// A memcache `gets` of a key whose item is on the mmap tier finds it, with
/// a token that a `cas` can then store against, once: the second `cas` with
/// the same token does not store.
#[test]
fn gets_and_cas_of_a_key_on_the_mmap_tier() {
    let ttl = Duration::from_secs(3600);
    let dir = tempfile::TempDir::new().unwrap();
    let cache = SegCacheBuilder::new()
        .heap_size(8 * 1024 * 1024)
        .segment_size(1024 * 1024)
        .hashtable_power(14)
        .eviction_policy(segcache::EvictionPolicy::S3Fifo {
            small_queue_percent: 25,
            demotion_threshold: 1,
        })
        .disk_tier(segcache::DiskTierConfig::new(
            dir.path().join("disk.dat"),
            8 * 1024 * 1024,
        ))
        .build()
        .unwrap();
    let value = vec![b'v'; 1000];
    for i in 0..12_000 {
        let key = format!("k:{i}");
        cache.set(key.as_bytes(), &value, ttl).unwrap();
        for _ in 0..3 {
            let _ = cache.get(key.as_bytes());
        }
    }

    let mut from_disk = 0;
    for i in 0..12_000 {
        let key = format!("k:{i}");
        let before = cache.internal_stats().unwrap().disk_hits;
        let Some((got, token)) = Cache::with_value_cas(&cache, key.as_bytes(), <[u8]>::to_vec)
        else {
            continue;
        };
        if cache.internal_stats().unwrap().disk_hits == before {
            continue;
        }
        assert_eq!(got, value, "{key}");
        match Cache::cas(&cache, key.as_bytes(), b"new", Some(ttl), token) {
            Ok(true) => {}
            // The write can evict the key's own item from a full cache.
            Err(cache_core::CacheError::KeyNotFound) => continue,
            other => panic!("{key}: {other:?}"),
        }
        assert!(
            !matches!(
                Cache::cas(&cache, key.as_bytes(), b"again", Some(ttl), token),
                Ok(true)
            ),
            "{key}: a stale token stored"
        );
        if let Some(now) = cache.get(key.as_bytes()) {
            assert_eq!(now, b"new", "{key}");
        }
        from_disk += 1;
    }
    assert!(from_disk > 0, "no gets found a key on disk");
}
