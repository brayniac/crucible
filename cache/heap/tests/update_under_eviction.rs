//! A read-modify-write of an item that only fits once the old copy is gone
//! still stores, on every eviction policy.

use cache_core::Cache;
use heap_cache::{EvictionPolicy, HeapCache};
use std::time::Duration;

const TTL: Option<Duration> = Some(Duration::from_secs(3600));
const POLICIES: [EvictionPolicy; 3] = [
    EvictionPolicy::S3Fifo,
    EvictionPolicy::Lfu,
    EvictionPolicy::Random,
];

/// A 1 MiB cache holding one 500,000-byte value: there is no room for a
/// second copy of it.
fn cache_with_large_value(policy: EvictionPolicy) -> HeapCache {
    let cache = HeapCache::builder()
        .memory_limit(1024 * 1024)
        .eviction_policy(policy)
        .build()
        .unwrap();
    cache.set(b"big", &vec![b'x'; 500_000], TTL).unwrap();
    cache
}

#[test]
fn an_append_to_a_value_too_large_to_copy_stores() {
    for policy in POLICIES {
        let cache = cache_with_large_value(policy);
        assert_eq!(cache.append(b"big", b"y"), Ok(500_001), "{policy:?}");
        let value = cache
            .get(b"big")
            .expect("the value is kept")
            .value()
            .to_vec();
        assert_eq!(value.len(), 500_001, "{policy:?}");
        assert_eq!(value.last(), Some(&b'y'), "{policy:?}");
    }
}

#[test]
fn a_prepend_to_a_value_too_large_to_copy_stores() {
    for policy in POLICIES {
        let cache = cache_with_large_value(policy);
        assert_eq!(cache.prepend(b"big", b"y"), Ok(500_001), "{policy:?}");
        let value = cache
            .get(b"big")
            .expect("the value is kept")
            .value()
            .to_vec();
        assert_eq!(value.first(), Some(&b'y'), "{policy:?}");
    }
}

#[test]
fn a_cas_of_a_value_too_large_to_copy_stores() {
    for policy in POLICIES {
        let cache = cache_with_large_value(policy);
        let (_, token) = cache.get_with_cas(b"big").unwrap();
        let new = vec![b'z'; 500_000];
        assert_eq!(cache.cas(b"big", &new, TTL, token), Ok(true), "{policy:?}");
        let value = cache
            .get(b"big")
            .expect("the value is kept")
            .value()
            .to_vec();
        assert_eq!(value, new, "{policy:?}");
    }
}

/// After an update in a full cache, eviction brings memory back under the
/// limit.
#[test]
fn an_update_in_a_full_cache_stays_within_the_limit() {
    for policy in POLICIES {
        let cache = HeapCache::builder()
            .memory_limit(1024 * 1024)
            .eviction_policy(policy)
            .build()
            .unwrap();
        for i in 0..2_000 {
            cache
                .set(format!("k{i}").as_bytes(), &[b'v'; 1_000], TTL)
                .unwrap();
        }
        cache.set(b"counter", b"9", TTL).unwrap();
        // Grows the value to 400 KB, too much to fit in the slack the
        // fragmentation estimate leaves.
        for _ in 0..400 {
            cache.append(b"counter", &[b'1'; 1_000]).unwrap();
        }
        assert!(
            cache.bytes_used() <= 1024 * 1024,
            "{policy:?}: {} bytes used",
            cache.bytes_used()
        );
    }
}

/// With LFU and random eviction, an update that has to evict does not evict
/// the value it stored, though every other item is read more often.
#[test]
fn an_update_does_not_evict_its_own_value() {
    let appended = vec![b'x'; 300_000];
    for policy in [EvictionPolicy::Lfu, EvictionPolicy::Random] {
        let cache = HeapCache::builder()
            .memory_limit(1024 * 1024)
            .eviction_policy(policy)
            .build()
            .unwrap();
        for round in 0..50 {
            for i in 0..1_000 {
                let key = format!("k{i}");
                cache.set(key.as_bytes(), &[b'v'; 1_000], TTL).unwrap();
            }
            for i in (0..1_000).cycle().take(3_000) {
                let _ = cache.get(format!("k{i}").as_bytes());
            }
            cache.set(b"n", b"1234", TTL).unwrap();
            assert_eq!(cache.append(b"n", &appended), Ok(300_004), "{policy:?}");
            assert!(
                cache.get(b"n").is_some(),
                "{policy:?}, round {round}: the value is gone"
            );
            cache.delete(b"n");
        }
    }
}

/// With LFU and random eviction, an update passes over its own value and
/// evicts the only other item, also when the cache held many items before and
/// most of its slots are free.
#[test]
fn an_update_beside_one_item_evicts_that_item() {
    for policy in [EvictionPolicy::Lfu, EvictionPolicy::Random] {
        for former_items in [0, 2_000] {
            let cache = HeapCache::builder()
                .memory_limit(1024 * 1024)
                .eviction_policy(policy)
                .build()
                .unwrap();
            for i in 0..former_items {
                cache.set(format!("k{i}").as_bytes(), b"v", TTL).unwrap();
            }
            for i in 0..former_items {
                cache.delete(format!("k{i}").as_bytes());
            }
            // Each round evicts once, which moves the sampling on.
            for round in 0..200 {
                let case = format!("{policy:?}, {former_items} former items, round {round}");
                cache.set(b"other", &vec![b'v'; 500_000], TTL).unwrap();
                cache.set(b"n", b"1234", TTL).unwrap();
                cache.append(b"n", &vec![b'x'; 600_000]).unwrap();
                assert!(cache.get(b"n").is_some(), "{case}");
                assert!(cache.get(b"other").is_none(), "{case}");
                cache.delete(b"n");
            }
        }
    }
}
