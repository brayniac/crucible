//! Shared cache using SegCache (allocation-free, lock-free).
//!
//! A single cache instance is shared across all worker threads. SegCache uses
//! lock-free data structures internally, so concurrent access from multiple
//! threads is safe and efficient. The cache uses pre-allocated segments, so
//! after initialization there are no allocations on the hot path.
//!
//! # Values read before a write
//!
//! A GET that misses stores the value the backend sent. Its reply can be
//! handled after a write of the key on another connection, or on another
//! worker, has been answered and has removed the key: the GET then stores the
//! value it read before the write, and nothing removes it until it expires.
//! So every removal ([`SharedCache::delete`], [`SharedCache::clear`]) first
//! raises a write generation: one of [`STRIPES`] counters chosen by the key's
//! hash, or for a clear the one counter every key shares. A GET reads the
//! generations of its key ([`SharedCache::stamp`]) before it is sent, and
//! [`SharedCache::store`] stores its value only if they have not changed.
//!
//! The check and the store are not one step, so a removal can raise the
//! generation between them. The store therefore reads the generations again
//! after it, and removes the value itself if they changed. A removal raises
//! the generation and then removes; a store stores and then reads it, each
//! side with a `SeqCst` fence between its two steps. So either the store's
//! second read sees the new generation, or the removal comes after the store
//! and removes the value: the old value never stays. Between the store and
//! that removal a GET can still be answered the old value, for as long as the
//! storing thread takes to get from one to the other.
//!
//! A GET the local cache answers reads no generation: only a miss's store
//! and a write's removal touch them.

use crate::config::{CacheConfig, EvictionPolicy};
use segcache::{EvictionPolicy as SegEviction, MergeConfig, SegCache, SegCacheBuilder};
use std::sync::atomic::{AtomicU64, Ordering, fence};
use std::time::Duration;

/// The number of per-key write generations. Two keys that share one only
/// cost each other a value not stored: at `W` writes a second and a backend
/// round trip of `T` seconds, a miss's value is not stored with a
/// probability of about `2 * W * T / STRIPES`. They take 64 KiB.
pub const STRIPES: usize = 8192;

/// The write generations of one key, read before its GET is sent: see the
/// module documentation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stamp {
    stripe: usize,
    key: u64,
    all: u64,
}

/// Shared cache using SegCache (allocation-free, lock-free).
///
/// This cache is designed to be wrapped in `Arc` and shared across all worker
/// threads. All operations are thread-safe without explicit locking.
pub struct SharedCache {
    inner: Option<SegCache>,
    default_ttl: Duration,
    /// Raised by a removal of a key on the stripe.
    stripes: Box<[AtomicU64]>,
    /// Raised by a clear.
    all: AtomicU64,
    hasher: ahash::RandomState,
}

impl SharedCache {
    /// Create a new shared cache from configuration.
    ///
    /// If caching is disabled, returns a no-op cache.
    pub fn new(config: &CacheConfig) -> Self {
        if !config.enabled {
            return Self::with_inner(None, config);
        }

        let eviction = match config.eviction {
            EvictionPolicy::Random => SegEviction::Random,
            EvictionPolicy::Fifo => SegEviction::Fifo,
            EvictionPolicy::Cte => SegEviction::Cte,
            EvictionPolicy::Merge => SegEviction::Merge(MergeConfig::default()),
            EvictionPolicy::S3fifo => SegEviction::S3Fifo {
                small_queue_percent: 10,
                demotion_threshold: 1,
            },
        };

        let cache = SegCacheBuilder::new()
            .heap_size(config.heap_size)
            .segment_size(config.segment_size)
            .hashtable_power(config.hashtable_power)
            .eviction_policy(eviction)
            .build()
            .expect("failed to build segcache");

        Self::with_inner(Some(cache), config)
    }

    fn with_inner(inner: Option<SegCache>, config: &CacheConfig) -> Self {
        let stripes = match inner {
            Some(_) => (0..STRIPES).map(|_| AtomicU64::new(0)).collect(),
            None => Box::default(),
        };
        Self {
            inner,
            default_ttl: Duration::from_millis(config.ttl_ms),
            stripes,
            all: AtomicU64::new(0),
            hasher: ahash::RandomState::with_seeds(
                0x243f_6a88_85a3_08d3,
                0x1319_8a2e_0370_7344,
                0xa409_3822_299f_31d0,
                0x082e_fa98_ec4e_6c89,
            ),
        }
    }

    fn stripe(&self, key: &[u8]) -> usize {
        (self.hasher.hash_one(key) as usize) % STRIPES
    }

    fn current(&self, stripe: usize) -> Stamp {
        Stamp {
            stripe,
            key: self.stripes[stripe].load(Ordering::SeqCst),
            all: self.all.load(Ordering::SeqCst),
        }
    }

    /// Access a cached value without copying (zero-copy).
    ///
    /// Calls the provided function with the cached RESP response bytes.
    /// Returns `Some(R)` if the key exists, `None` otherwise.
    #[inline]
    pub fn with_value<F, R>(&self, key: &[u8], f: F) -> Option<R>
    where
        F: FnOnce(&[u8]) -> R,
    {
        self.inner
            .as_ref()?
            .with_item(key, |guard| f(guard.value()))
    }

    /// The write generations of `key`, to read before its GET is sent and to
    /// give [`store`](Self::store) the value it read. `None` with the cache
    /// disabled.
    #[inline]
    pub fn stamp(&self, key: &[u8]) -> Option<Stamp> {
        self.inner.as_ref()?;
        Some(self.current(self.stripe(key)))
    }

    /// Cache a value a GET read, unless a removal of the key, or a clear,
    /// came after `stamp` was read: the value may be older than the write.
    #[inline]
    pub fn store(&self, key: &[u8], value: &[u8], ttl: Duration, stamp: Stamp) {
        self.store_after(key, value, ttl, stamp, || {});
    }

    /// [`store`](Self::store), with `between` run after the first check and
    /// before the set: a test puts a removal there.
    #[inline]
    fn store_after(
        &self,
        key: &[u8],
        value: &[u8],
        ttl: Duration,
        stamp: Stamp,
        between: impl FnOnce(),
    ) {
        if self.current(stamp.stripe) != stamp {
            return;
        }
        between();
        self.set_with_ttl(key, value, ttl);
        // A removal that raised the generation after the check above may have
        // run before the set: it then removed nothing, and this does.
        fence(Ordering::SeqCst);
        if self.current(stamp.stripe) != stamp {
            self.remove(key);
        }
    }

    /// Cache a value with the default TTL, whatever the write generations.
    #[cfg(test)]
    pub fn set(&self, key: &[u8], value: &[u8]) {
        self.set_with_ttl(key, value, self.default_ttl);
    }

    fn set_with_ttl(&self, key: &[u8], value: &[u8], ttl: Duration) {
        if let Some(cache) = &self.inner
            && let Err(e) = cache.set(key, value, ttl)
        {
            crate::metrics::CACHE_SET_ERRORS.increment();
            if e.is_corruption() {
                tracing::warn!(error = %e, "local cache SET failed with corruption error");
            }
        }
    }

    /// The TTL of a value whose backend key has no expiry: `ttl_ms`.
    #[inline]
    pub fn default_ttl(&self) -> Duration {
        self.default_ttl
    }

    /// Delete a key from the cache, and keep a GET sent before this from
    /// storing the value it read: see [`store`](Self::store).
    #[inline]
    pub fn delete(&self, key: &[u8]) {
        if self.inner.is_none() {
            return;
        }
        self.stripes[self.stripe(key)].fetch_add(1, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        self.remove(key);
    }

    fn remove(&self, key: &[u8]) {
        if let Some(cache) = &self.inner {
            // Two stores at once can briefly leave two entries for the key,
            // and `delete` removes one.
            while cache.delete(key) {}
        }
    }

    /// Remove every value, and keep a GET sent before this from storing the
    /// value it read: `FLUSHALL` and `FLUSHDB` do this.
    #[inline]
    pub fn clear(&self) {
        if let Some(cache) = &self.inner {
            self.all.fetch_add(1, Ordering::SeqCst);
            fence(Ordering::SeqCst);
            segcache::Cache::flush(cache);
        }
    }

    /// Expire stale segments. Call periodically.
    ///
    /// Returns the number of segments expired.
    #[inline]
    pub fn expire(&self) -> usize {
        self.inner.as_ref().map(|c| c.expire()).unwrap_or(0)
    }

    /// Is caching enabled?
    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.inner.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> CacheConfig {
        CacheConfig {
            enabled: true,
            ttl_ms: 60_000,
            heap_size: 1024 * 1024,  // 1MB
            segment_size: 64 * 1024, // 64KB
            eviction: EvictionPolicy::Random,
            hashtable_power: 10,
        }
    }

    /// Helper to get a value from cache as Vec<u8> for testing.
    fn get_value(cache: &SharedCache, key: &[u8]) -> Option<Vec<u8>> {
        cache.with_value(key, |v| v.to_vec())
    }

    #[test]
    fn test_cache_disabled() {
        let config = CacheConfig {
            enabled: false,
            ..test_config()
        };
        let cache = SharedCache::new(&config);

        assert!(!cache.is_enabled());
        assert!(get_value(&cache, b"key").is_none());

        // These should be no-ops
        cache.set(b"key", b"value");
        cache.delete(b"key");
        assert_eq!(cache.expire(), 0);
    }

    #[test]
    fn test_cache_set_get() {
        let cache = SharedCache::new(&test_config());

        assert!(cache.is_enabled());
        assert!(get_value(&cache, b"key").is_none());

        cache.set(b"key", b"value");
        let value = get_value(&cache, b"key");
        assert_eq!(value, Some(b"value".to_vec()));
    }

    #[test]
    fn test_cache_delete() {
        let cache = SharedCache::new(&test_config());

        cache.set(b"key", b"value");
        assert!(get_value(&cache, b"key").is_some());

        cache.delete(b"key");
        assert!(get_value(&cache, b"key").is_none());
    }

    #[test]
    fn test_cache_clear() {
        let cache = SharedCache::new(&test_config());

        cache.set(b"a", b"1");
        cache.set(b"b", b"2");
        cache.clear();
        assert!(get_value(&cache, b"a").is_none());
        assert!(get_value(&cache, b"b").is_none());

        // The cache stays usable after a clear.
        cache.set(b"a", b"3");
        assert_eq!(get_value(&cache, b"a"), Some(b"3".to_vec()));
    }

    #[test]
    fn a_store_after_a_delete_of_its_key_is_dropped() {
        let cache = SharedCache::new(&test_config());
        let stamp = cache.stamp(b"key").unwrap();
        cache.delete(b"key");
        cache.store(b"key", b"old", Duration::from_secs(60), stamp);
        assert!(get_value(&cache, b"key").is_none());

        // A stamp read after the delete stores.
        let stamp = cache.stamp(b"key").unwrap();
        cache.store(b"key", b"new", Duration::from_secs(60), stamp);
        assert_eq!(get_value(&cache, b"key"), Some(b"new".to_vec()));
    }

    #[test]
    fn a_store_after_a_clear_is_dropped() {
        let cache = SharedCache::new(&test_config());
        let stamp = cache.stamp(b"key").unwrap();
        cache.clear();
        cache.store(b"key", b"old", Duration::from_secs(60), stamp);
        assert!(get_value(&cache, b"key").is_none());
    }

    /// The second check: the first one passed before the removal.
    #[test]
    fn a_removal_between_the_check_and_the_set_leaves_no_old_value() {
        let removals: [fn(&SharedCache); 2] = [|c| c.delete(b"key"), |c| c.clear()];
        for removal in removals {
            let cache = SharedCache::new(&test_config());
            let stamp = cache.stamp(b"key").unwrap();
            cache.store_after(b"key", b"old", Duration::from_secs(60), stamp, || {
                removal(&cache)
            });
            assert!(get_value(&cache, b"key").is_none());
        }
    }

    /// The first check: without it the store replaces the newer value, and
    /// the second check then removes the key.
    #[test]
    fn a_dropped_store_leaves_a_newer_value() {
        let cache = SharedCache::new(&test_config());
        let old = cache.stamp(b"key").unwrap();
        cache.delete(b"key");
        let new = cache.stamp(b"key").unwrap();
        cache.store(b"key", b"new", Duration::from_secs(60), new);
        cache.store(b"key", b"old", Duration::from_secs(60), old);
        assert_eq!(get_value(&cache, b"key"), Some(b"new".to_vec()));
    }

    #[test]
    fn a_delete_of_another_stripe_does_not_drop_a_store() {
        let cache = SharedCache::new(&test_config());
        let other = (0..)
            .map(|i: u32| format!("other:{i}"))
            .find(|k| cache.stripe(k.as_bytes()) != cache.stripe(b"key"))
            .unwrap();
        let stamp = cache.stamp(b"key").unwrap();
        cache.delete(other.as_bytes());
        cache.store(b"key", b"v", Duration::from_secs(60), stamp);
        assert_eq!(get_value(&cache, b"key"), Some(b"v".to_vec()));
    }

    #[test]
    fn a_disabled_cache_has_no_stamp() {
        let config = CacheConfig {
            enabled: false,
            ..test_config()
        };
        assert!(SharedCache::new(&config).stamp(b"key").is_none());
    }

    #[test]
    fn test_cache_overwrite() {
        let cache = SharedCache::new(&test_config());

        cache.set(b"key", b"value1");
        assert_eq!(get_value(&cache, b"key"), Some(b"value1".to_vec()));

        cache.set(b"key", b"value2");
        assert_eq!(get_value(&cache, b"key"), Some(b"value2".to_vec()));
    }

    #[test]
    fn test_eviction_policies() {
        for policy in [
            EvictionPolicy::Random,
            EvictionPolicy::Fifo,
            EvictionPolicy::Cte,
            EvictionPolicy::Merge,
            EvictionPolicy::S3fifo,
        ] {
            // S3Fifo requires a larger cache for its two-tier architecture
            let heap_size = if matches!(policy, EvictionPolicy::S3fifo) {
                4 * 1024 * 1024 // 4MB for S3Fifo
            } else {
                1024 * 1024 // 1MB for others
            };

            let config = CacheConfig {
                eviction: policy,
                heap_size,
                ..test_config()
            };
            let cache = SharedCache::new(&config);
            assert!(cache.is_enabled());

            cache.set(b"key", b"value");
            assert_eq!(get_value(&cache, b"key"), Some(b"value".to_vec()));
        }
    }
}
