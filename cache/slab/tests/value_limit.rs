//! Values the item header cannot record, and values no slab class can hold.

use std::time::Duration;

use cache_core::CacheError;
use slab_cache::{MAX_VALUE_LEN, SlabCache, SlabCacheConfig};

const TTL: Duration = Duration::from_secs(60);

/// A cache whose slabs are larger than the longest value an item records.
fn big_slab_cache() -> SlabCache {
    SlabCache::builder()
        .heap_size(64 * 1024 * 1024)
        .slab_size(32 * 1024 * 1024)
        .hashtable_power(10)
        .build()
        .unwrap()
}

#[test]
fn a_value_the_item_header_cannot_record_is_refused() {
    let cache = big_slab_cache();
    let value = vec![b'v'; MAX_VALUE_LEN + 5];
    assert!(matches!(
        cache.set_item(b"foo", &value, TTL),
        Err(CacheError::ValueTooLong)
    ));
    assert!(cache.get_item(b"foo").is_none());
    assert!(matches!(
        cache.add_item(b"bar", &value, TTL),
        Err(CacheError::ValueTooLong)
    ));
    cache.set_item(b"baz", b"old", TTL).unwrap();
    assert!(matches!(
        cache.replace_item(b"baz", &value, TTL),
        Err(CacheError::ValueTooLong)
    ));
    assert!(matches!(
        cache.begin_slab_set(b"qux", value.len(), TTL),
        Err(CacheError::ValueTooLong)
    ));
}

#[test]
fn the_longest_value_an_item_records_is_stored_whole() {
    let cache = big_slab_cache();
    let value = vec![
        b'v';
        SlabCacheConfig {
            slab_size: 32 * 1024 * 1024,
            ..Default::default()
        }
        .max_value_len(3)
    ];
    cache.set_item(b"foo", &value, TTL).unwrap();
    let got = cache.get_item(b"foo").expect("stored");
    assert_eq!(got.len(), value.len());
}

#[test]
fn max_value_len_is_what_the_largest_class_holds() {
    let config = SlabCacheConfig {
        slab_size: 1024 * 1024,
        ..Default::default()
    };
    // The largest class of a 1 MiB slab is 896,480 bytes.
    let longest = config.max_value_len(255);
    assert_eq!(longest, 896_480 - slab_cache::HEADER_SIZE - 255);
    let cache = SlabCache::builder()
        .heap_size(8 * 1024 * 1024)
        .slab_size(1024 * 1024)
        .hashtable_power(10)
        .build()
        .unwrap();
    let key = [b'k'; 255];
    cache.set_item(&key, &vec![b'v'; longest], TTL).unwrap();
    assert!(matches!(
        cache.set_item(&key, &vec![b'v'; longest + 1], TTL),
        Err(CacheError::ValueTooLong)
    ));
}
