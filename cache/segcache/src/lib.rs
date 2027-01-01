//! Segment-based cache with TTL buckets and configurable eviction.
//!
//! This crate provides a high-performance cache using segment-based storage
//! with TTL buckets for efficient expiration. Unlike S3-FIFO, SegCache uses
//! a single-tier architecture with configurable eviction policies.
//!
//! # Architecture
//!
//! ```text
//! +-------------------------------------------+
//! |              SegCache                     |
//! |                                           |
//! |  +-------------------------------------+  |
//! |  | TtlLayer (RAM)                      |  |
//! |  | - TTL bucket organization           |  |
//! |  | - Segment-level TTL                 |  |
//! |  | - Configurable eviction policy      |  |
//! |  |   (Random, FIFO, CTE, Merge)        |  |
//! |  +-------------------------------------+  |
//! |        ^                                  |
//! |        | all items                        |
//! +-------------------------------------------+
//! ```
//!
//! # Example
//!
//! ```ignore
//! use segcache::{SegCacheBuilder, CacheError};
//! use std::time::Duration;
//!
//! let cache = SegCacheBuilder::new()
//!     .heap_size(64 * 1024 * 1024)   // 64MB total
//!     .segment_size(1024 * 1024)      // 1MB segments
//!     .build()?;
//!
//! // Store an item
//! cache.set(b"key", b"value", Duration::from_secs(3600))?;
//!
//! // Retrieve an item
//! if let Some(value) = cache.get(b"key") {
//!     println!("Value: {:?}", value);
//! }
//! ```

#![warn(missing_docs)]
#![warn(clippy::all)]

use cache_core::{
    CasToken, DiskLayerBuilder, FifoLayerBuilder, IoUringDiskLayerBuilder, ItemGuard, LayerConfig,
    MultiChoiceHashtable, TieredCache, TieredCacheBuilder, TtlLayerBuilder,
};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

// Re-export common types from cache-core
pub use cache_core::{
    AtomicCounters, BasicHeader, BasicItemGuard, Cache, CacheError, CacheInternalStats, CacheLayer,
    CacheMetrics, CacheResult, CounterSnapshot, DEFAULT_TTL, EvictionStrategy, FrequencyDecay,
    HugepageSize, ItemLocation, LayerMetrics, LookupResult, MergeConfig, OwnedGuard, PoolMetrics,
    SyncMode, ValueRef,
};

/// Eviction policy for the segmented cache.
///
/// This determines the overall cache architecture and eviction strategy.
#[derive(Debug, Clone, Default)]
pub enum EvictionPolicy {
    /// Pick a bucket at random, weighted by segment count, and evict its
    /// oldest segment (default).
    ///
    /// Weights eviction toward the TTL ranges holding the most memory while
    /// preserving the TTL distribution. Before #156 this was the only segment
    /// policy implemented, and `Random`, `Fifo` and `Cte` were all aliases
    /// for it.
    #[default]
    RandomFifo,

    /// Evict a segment chosen uniformly at random.
    ///
    /// Simple and fast, but blind to item value. The only policy here that
    /// can take a segment from the middle of a bucket chain.
    Random,

    /// Strict FIFO segment eviction.
    ///
    /// Evicts the oldest segment in the cache, across all TTL buckets. Since
    /// segments are append-only this behaves like LRU at segment granularity.
    Fifo,

    /// Closest to expiration eviction.
    ///
    /// Evicts the segment whose items expire soonest.
    Cte,

    /// Adaptive merge eviction.
    ///
    /// Prunes low-frequency items from segments before full eviction.
    /// Can reclaim space more efficiently when segments have mixed-frequency items.
    Merge(MergeConfig),

    /// S3-FIFO: Two-tier admission filtering architecture.
    ///
    /// Uses a small FIFO queue as an admission filter (~10% of capacity)
    /// and a main cache with merge eviction (~90% of capacity).
    ///
    /// Items must be accessed multiple times to be promoted to the main cache.
    /// Provides better hit rates for workloads with one-hit wonders.
    S3Fifo {
        /// Percentage of total capacity for the small queue (1-50, default: 10).
        small_queue_percent: u8,
        /// Frequency threshold for promotion (default: 1).
        demotion_threshold: u8,
    },
}

/// Segment-based cache with single-tier architecture.
///
/// All items are stored directly in a TTL-organized layer with
/// configurable eviction policy.
pub struct SegCache {
    inner: TieredCache<MultiChoiceHashtable>,
}

impl SegCache {
    /// Create a new builder for SegCache.
    pub fn builder() -> SegCacheBuilder {
        SegCacheBuilder::new()
    }

    /// Store an item in the cache, replacing any existing item with the same key.
    #[inline]
    pub fn set(&self, key: &[u8], value: &[u8], ttl: Duration) -> CacheResult<()> {
        self.inner.set(key, value, b"", ttl)
    }

    /// Store an item in the cache with optional metadata.
    ///
    /// The optional field can be used for application-specific metadata.
    #[inline]
    pub fn set_with_optional(
        &self,
        key: &[u8],
        value: &[u8],
        optional: &[u8],
        ttl: Duration,
    ) -> CacheResult<()> {
        self.inner.set(key, value, optional, ttl)
    }

    /// Store an item only if the key does not already exist.
    ///
    /// Returns `Err(CacheError::KeyExists)` if the key already exists.
    #[inline]
    pub fn add(&self, key: &[u8], value: &[u8], ttl: Duration) -> CacheResult<()> {
        self.inner.add(key, value, b"", ttl)
    }

    /// Store an item only if the key already exists.
    ///
    /// Returns `Err(CacheError::KeyNotFound)` if the key doesn't exist.
    #[inline]
    pub fn replace(&self, key: &[u8], value: &[u8], ttl: Duration) -> CacheResult<()> {
        self.inner.replace(key, value, b"", ttl)
    }

    /// Retrieve an item's value from the cache.
    ///
    /// Returns a copy of the value as `Vec<u8>`, or `None` if not found.
    /// Accessing an item increments its frequency counter.
    #[inline]
    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.inner.get(key)
    }

    /// Execute a closure with the item if it exists.
    ///
    /// This is useful when you need to access key, value, and optional metadata
    /// without copying the value.
    #[inline]
    pub fn with_item<F, R>(&self, key: &[u8], f: F) -> Option<R>
    where
        F: FnOnce(&dyn ItemGuard<'_>) -> R,
    {
        self.inner.with_item(key, f)
    }

    /// Delete an item from the cache.
    ///
    /// Returns `true` if the item was found and deleted.
    #[inline]
    pub fn delete(&self, key: &[u8]) -> bool {
        self.inner.delete(key)
    }

    /// Check if a key exists in the cache.
    ///
    /// Does not increment the frequency counter.
    #[inline]
    pub fn contains(&self, key: &[u8]) -> bool {
        self.inner.contains(key)
    }

    /// Get the remaining TTL for an item.
    ///
    /// Returns `None` if the key doesn't exist.
    #[inline]
    pub fn ttl(&self, key: &[u8]) -> Option<Duration> {
        self.inner.ttl(key)
    }

    /// Get the frequency counter for an item.
    ///
    /// Returns `None` if the key doesn't exist (or is a ghost).
    #[inline]
    pub fn frequency(&self, key: &[u8]) -> Option<u8> {
        self.inner.frequency(key)
    }

    /// Trigger expiration scanning.
    ///
    /// Returns the number of segments expired.
    pub fn expire(&self) -> usize {
        self.inner.expire()
    }

    /// Evict a segment from the cache.
    ///
    /// Uses the configured eviction policy.
    pub fn evict(&self) -> bool {
        self.inner.evict_from(0)
    }

    /// Get a cache layer by index.
    ///
    /// Layer 0 is the admission queue (FIFO), layer 1 is the main cache (TTL),
    /// and layer 2 (if present) is the disk tier.
    pub fn layer(&self, index: usize) -> Option<&CacheLayer> {
        self.inner.layer(index)
    }

    /// Get the number of cache layers.
    pub fn layer_count(&self) -> usize {
        self.inner.layer_count()
    }

    /// Get metrics for the cache.
    pub fn metrics(&self) -> CacheMetrics {
        let layer_metrics = LayerMetrics::new(
            0,
            PoolMetrics::new(
                self.inner
                    .layer(0)
                    .map(|l| l.total_segment_count() as u64)
                    .unwrap_or(0),
                self.inner
                    .layer(0)
                    .map(|l| l.used_segment_count() as u64)
                    .unwrap_or(0),
                1024 * 1024, // Default segment size
            ),
        );

        CacheMetrics::new(vec![layer_metrics])
    }
}

/// Configuration for the disk tier.
#[derive(Debug, Clone)]
pub struct DiskTierConfig {
    /// Path to the disk cache file.
    pub path: PathBuf,
    /// Total size of disk storage in bytes.
    pub size: usize,
    /// Frequency threshold for promoting items from disk to RAM. Has no
    /// effect: it is accepted but never read, and a disk hit is served from
    /// disk without promotion.
    pub promotion_threshold: u8,
    /// Synchronization mode for disk writes.
    pub sync_mode: SyncMode,
    /// Recovery is not implemented: the tier starts empty and an existing
    /// file's contents are discarded. `true` logs a warning.
    pub recover_on_startup: bool,
    /// Reads an item evicted from RAM needs to be demoted here rather than
    /// discarded. 0 (the default) demotes every evicted item, which is how
    /// the tier has always behaved: until writes stopped counting as
    /// reads, the builder's 1 -- documented as "accessed at least once" --
    /// passed every item. 1 demotes only items read at least once. A
    /// setting, not a constant, so the two can be measured.
    pub demotion_threshold: u8,
}

/// Configuration for the io_uring-based disk tier (Direct I/O).
///
/// Unlike [`DiskTierConfig`] which uses mmap, this tier performs I/O through
/// io_uring with O_DIRECT, bypassing the page cache entirely.
/// Segment metadata is managed in-memory by [`cache_core::IoUringDiskLayer`].
#[derive(Debug, Clone)]
pub struct IoUringDiskTierConfig {
    /// Number of disk segments.
    pub segment_count: usize,
    /// I/O block size (default 4096).
    pub block_size: u32,
    /// Frequency threshold for promoting items from disk to RAM. Has no
    /// effect: it is accepted but never read, and a disk hit is served from
    /// disk without promotion.
    pub promotion_threshold: u8,
    /// Number of write buffers for staging segment data before disk flush.
    /// Under pressure, demotion degrades to discard. Default: 16.
    pub write_buffer_count: usize,
    /// Reads an item evicted from RAM needs to be demoted here rather than
    /// discarded. 0 (the default) demotes every evicted item, which is how
    /// the tier has always behaved: until writes stopped counting as
    /// reads, the builder's 1 -- documented as "accessed at least once" --
    /// passed every item. 1 demotes only items read at least once. A
    /// setting, not a constant, so the two can be measured.
    pub demotion_threshold: u8,
}

impl Default for IoUringDiskTierConfig {
    fn default() -> Self {
        Self {
            segment_count: 128,
            block_size: 4096,
            promotion_threshold: 2,
            write_buffer_count: 16,
            demotion_threshold: 0,
        }
    }
}

impl DiskTierConfig {
    /// Create a new disk tier configuration.
    pub fn new(path: impl Into<PathBuf>, size: usize) -> Self {
        Self {
            path: path.into(),
            size,
            promotion_threshold: 2,
            demotion_threshold: 0,
            sync_mode: SyncMode::default(),
            recover_on_startup: false,
        }
    }

    /// Set the promotion threshold. Has no effect; see the field.
    pub fn promotion_threshold(mut self, threshold: u8) -> Self {
        self.promotion_threshold = threshold;
        self
    }

    /// Reads an evicted item needs to be demoted to disk; see the field.
    pub fn demotion_threshold(mut self, threshold: u8) -> Self {
        self.demotion_threshold = threshold;
        self
    }

    /// Set the sync mode.
    pub fn sync_mode(mut self, mode: SyncMode) -> Self {
        self.sync_mode = mode;
        self
    }

    /// No effect except that `true` logs a warning: recovery is not implemented.
    pub fn recover_on_startup(mut self, recover: bool) -> Self {
        self.recover_on_startup = recover;
        self
    }
}

/// The fewest segments layer 0 can work with. `TieredCache` evicts until
/// layer 0 has more than its eviction threshold (1) free segments, besides
/// the one being written; with fewer, every SET fails.
const LAYER0_MIN_SEGMENTS: usize = 3;

/// Builder for [`SegCache`].
///
/// # Example
///
/// ```ignore
/// use segcache_v2::SegCacheBuilder;
///
/// let cache = SegCacheBuilder::new()
///     .heap_size(128 * 1024 * 1024)  // 128MB
///     .segment_size(1024 * 1024)      // 1MB segments
///     .hashtable_power(18)            // 256K buckets
///     .build()
///     .expect("Failed to build cache");
/// ```
pub struct SegCacheBuilder {
    /// Total heap size in bytes.
    heap_size: usize,

    /// Segment size in bytes.
    segment_size: usize,

    /// Hashtable power (2^power buckets).
    hashtable_power: u8,
    hashtable_seed: Option<[u64; 4]>,
    eviction_seed: Option<u64>,
    main_eviction: EvictionStrategy,

    /// Hugepage size preference.
    hugepage_size: HugepageSize,

    /// Enable ghost entries for evicted items.
    enable_ghosts: bool,

    /// NUMA node to bind memory to (Linux only).
    numa_node: Option<u32>,

    /// Optional NUMA node override for the hashtable (Linux only).
    /// Defaults to `numa_node` when unset.
    hashtable_numa_node: Option<u32>,

    /// Optional NUMA node override for Layer 0 (single-layer RAM pool, or
    /// S3-FIFO admission queue; Linux only). Defaults to `numa_node` when unset.
    layer0_numa_node: Option<u32>,

    /// Optional NUMA node override for Layer 1 (S3-FIFO main cache; Linux
    /// only). Defaults to `numa_node` when unset.
    layer1_numa_node: Option<u32>,

    /// Eviction policy for the cache.
    eviction_policy: EvictionPolicy,

    /// Disk tier configuration (optional, mmap-based).
    disk_tier: Option<DiskTierConfig>,

    /// io_uring disk tier configuration (optional, Direct I/O).
    io_uring_disk_tier: Option<IoUringDiskTierConfig>,
    overwrite_reclaim: cache_core::OverwriteReclaim,
}

#[cfg(test)]
thread_local! {
    /// The order `SegCacheBuilder::build` allocates its RAM pools and
    /// hashtable in, for `build_allocates_ram_layers_before_hashtable`.
    static ALLOCATION_ORDER: std::cell::RefCell<Vec<&'static str>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Record that `SegCacheBuilder::build` is about to allocate `what`. A no-op
/// outside tests.
#[inline]
fn record_allocation(what: &'static str) {
    #[cfg(test)]
    ALLOCATION_ORDER.with(|order| order.borrow_mut().push(what));
    #[cfg(not(test))]
    let _ = what;
}

/// The layer strategy a single-layer policy runs.
///
/// Lifted out of `build_single_layer` and pinned by
/// `every_single_layer_policy_maps_to_its_own_strategy`, because #156 was
/// exactly this mapping collapsing: `fifo`, `random` and `cte` were three
/// accepted names that all reached one behaviour, and nothing said so.
///
/// # Panics
///
/// On [`EvictionPolicy::S3Fifo`], which is a two-layer topology and never
/// reaches the single-layer builder.
fn single_layer_strategy(policy: &EvictionPolicy) -> EvictionStrategy {
    match policy {
        EvictionPolicy::RandomFifo => EvictionStrategy::RandomFifo,
        EvictionPolicy::Random => EvictionStrategy::Random,
        EvictionPolicy::Fifo => EvictionStrategy::Fifo,
        EvictionPolicy::Cte => EvictionStrategy::Cte,
        EvictionPolicy::Merge(config) => EvictionStrategy::Merge(*config),
        EvictionPolicy::S3Fifo { .. } => {
            unreachable!("s3fifo builds two layers, not one")
        }
    }
}

/// [`LayerConfig::new`] with the builder's eviction seed applied, if it set
/// one.
///
/// Every layer a `SegCacheBuilder` constructs goes through here, so a seeded
/// build seeds the disk tiers and the S3-FIFO admission queue too, not just
/// the main cache.
fn seeded_layer_config(seed: Option<u64>) -> LayerConfig {
    match seed {
        Some(seed) => LayerConfig::new().with_eviction_seed(seed),
        None => LayerConfig::new(),
    }
}

impl Default for SegCacheBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl SegCacheBuilder {
    /// Create a new builder with default settings.
    ///
    /// Defaults:
    /// - Heap: 64MB with 1MB segments
    /// - Hashtable: 2^16 = 64K buckets
    /// - Ghosts: disabled
    /// - Eviction: Random
    /// - Disk tier: disabled
    pub fn new() -> Self {
        Self {
            overwrite_reclaim: cache_core::OverwriteReclaim::default(),
            heap_size: 64 * 1024 * 1024, // 64MB
            segment_size: 1024 * 1024,   // 1MB
            hashtable_power: 16,         // 64K buckets
            hashtable_seed: None,
            eviction_seed: None,
            main_eviction: EvictionStrategy::Merge(MergeConfig::default()),
            hugepage_size: HugepageSize::None,
            enable_ghosts: false,
            numa_node: None,
            hashtable_numa_node: None,
            layer0_numa_node: None,
            layer1_numa_node: None,
            eviction_policy: EvictionPolicy::Random,
            disk_tier: None,
            io_uring_disk_tier: None,
        }
    }

    /// Set the total heap size in bytes.
    ///
    /// The number of segments is calculated as `heap_size / segment_size`.
    pub fn heap_size(mut self, bytes: usize) -> Self {
        self.heap_size = bytes;
        self
    }

    /// Set the segment size in bytes (default: 1MB).
    ///
    /// Smaller segments allow finer-grained eviction but increase metadata overhead.
    pub fn segment_size(mut self, bytes: usize) -> Self {
        self.segment_size = bytes;
        self
    }

    /// Set the hashtable power (2^power buckets).
    ///
    /// Each bucket holds 7 items:
    /// - power 16 = 64K buckets = 448K items
    /// - power 18 = 256K buckets = 1.8M items
    /// - power 20 = 1M buckets = 7M items
    pub fn hashtable_power(mut self, power: u8) -> Self {
        self.hashtable_power = power;
        self
    }

    /// Pin the hashtable's hash seed so key placement is reproducible.
    ///
    /// Unseeded, the table seeds from the OS and bucket occupancy differs run
    /// to run. That variance is the noise floor a measured eviction difference
    /// has to clear, so a benchmark pins it to make one run repeatable and
    /// varies it deliberately to size the floor. Leave unset in production.
    pub fn hashtable_seed(mut self, seed: [u64; 4]) -> Self {
        self.hashtable_seed = Some(seed);
        self
    }

    /// Seed every layer's eviction randomness.
    ///
    /// Which bucket `RandomFifo` picks, and which segment `Random` picks.
    /// Unset, the layers use [`DEFAULT_EVICTION_SEED`], which is fixed -- so
    /// a run is reproducible either way. Set it to sweep: a policy difference
    /// that survives a spread of seeds is a policy difference, one that does
    /// not is the luck of a single sequence. The same reason
    /// [`hashtable_seed`](Self::hashtable_seed) is exposed.
    ///
    /// [`DEFAULT_EVICTION_SEED`]: cache_core::DEFAULT_EVICTION_SEED
    pub fn eviction_seed(mut self, seed: u64) -> Self {
        self.eviction_seed = Some(seed);
        self
    }

    /// The eviction seed this builder will apply, if any.
    ///
    /// A readback, so a caller that plumbs the seed through from a config
    /// file can assert the plumbing without building a cache. A seed that
    /// parses but never reaches the builder makes a sweep over seeds report a
    /// spread of zero, which is the one failure the seed exists to rule out.
    pub fn configured_eviction_seed(&self) -> Option<u64> {
        self.eviction_seed
    }

    /// Set the hugepage size preference.
    ///
    /// - `HugepageSize::None` - Use regular 4KB pages (default)
    /// - `HugepageSize::TwoMegabyte` - Try 2MB hugepages
    /// - `HugepageSize::OneGigabyte` - Try 1GB hugepages
    pub fn hugepage_size(mut self, size: HugepageSize) -> Self {
        self.hugepage_size = size;
        self
    }

    /// Enable ghost entries for evicted items.
    ///
    /// Ghost entries preserve frequency for recently evicted items,
    /// allowing "second chance" semantics on re-insertion.
    pub fn enable_ghosts(mut self, enabled: bool) -> Self {
        self.enable_ghosts = enabled;
        self
    }

    /// Set the NUMA node to bind cache memory to (Linux only).
    ///
    /// Applies to the hashtable and all RAM layers unless overridden by
    /// [`hashtable_numa_node`](Self::hashtable_numa_node),
    /// [`layer0_numa_node`](Self::layer0_numa_node), or
    /// [`layer1_numa_node`](Self::layer1_numa_node).
    pub fn numa_node(mut self, node: u32) -> Self {
        self.numa_node = Some(node);
        self
    }

    /// Override the NUMA node for the hashtable (Linux only).
    ///
    /// Defaults to [`numa_node`](Self::numa_node) when unset. Useful for
    /// pinning indexing metadata to local DRAM while placing segment pools on
    /// CXL or remote memory.
    pub fn hashtable_numa_node(mut self, node: u32) -> Self {
        self.hashtable_numa_node = Some(node);
        self
    }

    /// Override the NUMA node for Layer 0 (Linux only).
    ///
    /// Layer 0 is the RAM segment pool for single-layer policies, or the
    /// admission queue (`FifoLayer`) for S3-FIFO. Defaults to
    /// [`numa_node`](Self::numa_node) when unset.
    pub fn layer0_numa_node(mut self, node: u32) -> Self {
        self.layer0_numa_node = Some(node);
        self
    }

    /// Override the NUMA node for Layer 1 (Linux only).
    ///
    /// Layer 1 is the main cache (`TtlLayer`) for S3-FIFO; ignored by
    /// single-layer policies. Defaults to [`numa_node`](Self::numa_node) when
    /// unset.
    pub fn layer1_numa_node(mut self, node: u32) -> Self {
        self.layer1_numa_node = Some(node);
        self
    }

    /// Effective NUMA node that will be applied to the hashtable.
    pub fn configured_hashtable_numa_node(&self) -> Option<u32> {
        self.hashtable_numa_node.or(self.numa_node)
    }

    /// Effective NUMA node that will be applied to Layer 0.
    pub fn configured_layer0_numa_node(&self) -> Option<u32> {
        self.layer0_numa_node.or(self.numa_node)
    }

    /// Effective NUMA node that will be applied to Layer 1.
    pub fn configured_layer1_numa_node(&self) -> Option<u32> {
        self.layer1_numa_node.or(self.numa_node)
    }

    /// Set the eviction policy.
    ///
    /// - `EvictionPolicy::Random` - Random segment selection (default)
    /// - `EvictionPolicy::Fifo` - Strict FIFO segment selection
    /// - `EvictionPolicy::Cte` - Closest to expiration
    /// - `EvictionPolicy::Merge(config)` - Adaptive merge eviction
    /// - `EvictionPolicy::S3Fifo { .. }` - Two-tier S3-FIFO architecture
    pub fn eviction_policy(mut self, policy: EvictionPolicy) -> Self {
        self.eviction_policy = policy;
        self
    }

    /// Choose how the S3-FIFO main cache (layer 1) reclaims segments.
    ///
    /// Defaults to adaptive merge. [`EvictionStrategy::Clock`] runs the same
    /// machinery with the chain pinned to one segment and the prune threshold
    /// pinned above the insert baseline, which is the comparison in
    /// `docs/superpowers/specs/2026-09-18-s3fifo-main-pool-experiment-design.md`.
    ///
    /// Ignored unless the eviction policy is `S3Fifo`; the single-layer
    /// policies configure their own layer directly.
    pub fn main_eviction(mut self, strategy: EvictionStrategy) -> Self {
        self.main_eviction = strategy;
        self
    }

    /// The configured disk tier's demotion threshold, or `None` with no
    /// disk tier.
    fn disk_demotion_threshold(&self) -> Option<u8> {
        self.disk_tier
            .as_ref()
            .map(|d| d.demotion_threshold)
            .or_else(|| {
                self.io_uring_disk_tier
                    .as_ref()
                    .map(|d| d.demotion_threshold)
            })
    }

    /// Use S3-FIFO eviction policy with default settings.
    ///
    /// S3-FIFO uses a small FIFO queue (10% of capacity) as an admission filter
    /// and promotes frequently accessed items to a main cache (90% of capacity).
    pub fn s3fifo(mut self) -> Self {
        self.eviction_policy = EvictionPolicy::S3Fifo {
            small_queue_percent: 10,
            demotion_threshold: 1,
        };
        self
    }

    /// Enable disk tier with the given configuration.
    ///
    /// When enabled, items evicted from RAM are demoted to disk storage
    /// instead of being discarded. With `s3fifo`, only items whose key has
    /// been read; see `docs/design.md`. A disk hit is served from disk; the
    /// item is not promoted back to RAM.
    ///
    /// # Example
    ///
    /// ```ignore
    /// use segcache::{SegCacheBuilder, DiskTierConfig};
    ///
    /// let cache = SegCacheBuilder::new()
    ///     .heap_size(4 * 1024 * 1024 * 1024)  // 4GB RAM
    ///     .disk_tier(DiskTierConfig::new("/var/cache/crucible/disk.dat", 100 * 1024 * 1024 * 1024))  // 100GB disk
    ///     .build()?;
    /// ```
    pub fn disk_tier(mut self, config: DiskTierConfig) -> Self {
        self.disk_tier = Some(config);
        self
    }

    /// Enable io_uring-based disk tier with Direct I/O.
    ///
    /// Unlike [`disk_tier`](Self::disk_tier) which uses mmap, this tier
    /// performs all I/O through io_uring with O_DIRECT. Segment metadata
    /// is managed in-memory; the server handler submits reads/writes via
    /// ringline's Direct I/O API.
    pub fn io_uring_disk_tier(mut self, config: IoUringDiskTierConfig) -> Self {
        self.io_uring_disk_tier = Some(config);
        self
    }

    /// What an overwrite does with the superseded copy's bytes.
    ///
    /// Defaults to the behaviour every overwrite path has always had:
    /// mark the old copy deleted and leave its bytes until a merge pass
    /// sweeps the segment. `delete` alone reclaims eagerly.
    pub fn overwrite_reclaim(mut self, policy: cache_core::OverwriteReclaim) -> Self {
        self.overwrite_reclaim = policy;
        self
    }

    /// Build the cache, allocating the segment pools and the hashtable.
    ///
    /// The RAM layer pools are allocated in layer order, then the hashtable. A
    /// hugepage allocation is all or nothing. If the free hugepages cover the
    /// layer pools but not the hashtable, the hashtable is on regular pages. If
    /// they do not cover the layer pools, a pool that does not fit is on
    /// regular pages, and the hashtable may still get hugepages.
    ///
    /// # Errors
    ///
    /// - The heap does not divide into enough segments for the policy.
    /// - A segment pool or the hashtable cannot be allocated, including a
    ///   `hashtable_power` whose table size overflows.
    /// - Binding a pool or the hashtable to its NUMA node fails, for example
    ///   because the host has no such node.
    ///
    /// Hugepages that are requested but unavailable do not fail the build:
    /// each allocation falls back to regular pages and logs a warning.
    pub fn build(self) -> Result<SegCache, std::io::Error> {
        // Build based on eviction policy
        let inner = match self.eviction_policy {
            EvictionPolicy::S3Fifo {
                small_queue_percent,
                demotion_threshold,
            } => self.build_s3fifo(small_queue_percent, demotion_threshold)?,

            _ => self.build_single_layer()?,
        };

        Ok(SegCache { inner })
    }

    /// Allocate the hashtable. Called after the RAM layer pools; see
    /// [`build`](Self::build).
    fn build_hashtable(&self) -> Result<Arc<MultiChoiceHashtable>, std::io::Error> {
        record_allocation("hashtable");
        let hashtable_numa_node = self.configured_hashtable_numa_node();
        Ok(Arc::new(match self.hashtable_seed {
            Some(seed) => MultiChoiceHashtable::with_seeds_and_allocation(
                self.hashtable_power,
                2,
                seed,
                self.hugepage_size,
                hashtable_numa_node,
            )?,
            None => MultiChoiceHashtable::with_allocation(
                self.hashtable_power,
                2,
                self.hugepage_size,
                hashtable_numa_node,
            )?,
        }))
    }

    /// Build a single-layer cache architecture.
    fn build_single_layer(self) -> Result<TieredCache<MultiChoiceHashtable>, std::io::Error> {
        let eviction_seed = self.eviction_seed;
        let eviction_strategy = single_layer_strategy(&self.eviction_policy);

        let segments = self.heap_size / self.segment_size;
        if segments < LAYER0_MIN_SEGMENTS {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "heap holds {segments} segments; at least {LAYER0_MIN_SEGMENTS} are needed"
                ),
            ));
        }

        // If disk tier is enabled, configure demotion to disk layer (layer 1)
        let mut layer_config = seeded_layer_config(eviction_seed)
            .with_ghosts(self.enable_ghosts)
            .with_eviction_strategy(eviction_strategy);

        if let Some(threshold) = self.disk_demotion_threshold() {
            layer_config = layer_config
                .with_next_layer(1)
                .with_demotion_threshold(threshold);
        }

        let mut layer_builder = TtlLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .config(layer_config)
            .segment_size(self.segment_size)
            .heap_size(self.heap_size)
            .hugepage_size(self.hugepage_size);

        if let Some(node) = self.configured_layer0_numa_node() {
            layer_builder = layer_builder.numa_node(node);
        }

        record_allocation("layer0");
        let layer = layer_builder.build()?;
        let hashtable = self.build_hashtable()?;

        let mut builder = TieredCacheBuilder::new(hashtable)
            .with_layer(CacheLayer::Ttl(layer))
            .overwrite_reclaim(self.overwrite_reclaim);

        // Add disk layer if configured
        if let Some(disk_config) = self.disk_tier {
            let disk_layer_config = seeded_layer_config(eviction_seed)
                .with_ghosts(self.enable_ghosts)
                .with_eviction_strategy(EvictionStrategy::RandomFifo);

            let disk_layer = DiskLayerBuilder::new()
                .layer_id(1)
                .pool_id(2) // Use pool_id 2 for disk
                .config(disk_layer_config)
                .segment_size(self.segment_size)
                .path(disk_config.path)
                .size(disk_config.size)
                .sync_mode(disk_config.sync_mode)
                .recover_on_startup(disk_config.recover_on_startup)
                .build()?;

            builder = builder.with_disk_layer(disk_layer);
        } else if let Some(io_uring_config) = self.io_uring_disk_tier {
            let disk_layer_config = seeded_layer_config(eviction_seed)
                .with_ghosts(self.enable_ghosts)
                .with_eviction_strategy(EvictionStrategy::RandomFifo);

            let io_uring_layer = IoUringDiskLayerBuilder::new()
                .layer_id(1)
                .pool_id(2)
                .config(disk_layer_config)
                .segment_size(self.segment_size)
                .segment_count(io_uring_config.segment_count)
                .block_size(io_uring_config.block_size)
                .write_buffer_count(io_uring_config.write_buffer_count)
                .build();

            builder = builder.with_io_uring_disk_layer(io_uring_layer);
        }

        Ok(builder.build())
    }

    /// Build a two-layer S3-FIFO cache architecture.
    fn build_s3fifo(
        self,
        small_queue_percent: u8,
        demotion_threshold: u8,
    ) -> Result<TieredCache<MultiChoiceHashtable>, std::io::Error> {
        let eviction_seed = self.eviction_seed;

        // Calculate segment counts
        let total_segments = self.heap_size / self.segment_size;
        let small_percent = small_queue_percent.clamp(1, 50) as usize;
        let small_queue_segments =
            ((total_segments * small_percent) / 100).max(LAYER0_MIN_SEGMENTS);
        let main_cache_segments = total_segments.saturating_sub(small_queue_segments);

        if main_cache_segments == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "heap holds {total_segments} segments; the small queue needs \
                     {small_queue_segments} and the main cache at least one"
                ),
            ));
        }

        let small_queue_size = small_queue_segments * self.segment_size;
        let main_cache_size = main_cache_segments * self.segment_size;

        // Layer 0: FIFO small queue with ghosts and demotion to layer 1
        let layer0_config = seeded_layer_config(eviction_seed)
            .with_ghosts(true)
            .with_next_layer(1)
            .with_demotion_threshold(demotion_threshold);

        let mut layer0_builder = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .config(layer0_config)
            .segment_size(self.segment_size)
            .heap_size(small_queue_size)
            .hugepage_size(self.hugepage_size);

        if let Some(node) = self.configured_layer0_numa_node() {
            layer0_builder = layer0_builder.numa_node(node);
        }

        record_allocation("layer0");
        let layer0 = layer0_builder.build()?;

        // Layer 1: TTL-organized main cache with merge eviction
        // If disk tier is enabled, configure demotion to disk layer (layer 2)
        let mut layer1_config = seeded_layer_config(eviction_seed)
            .with_ghosts(true)
            .with_eviction_strategy(self.main_eviction);

        if let Some(threshold) = self.disk_demotion_threshold() {
            layer1_config = layer1_config
                .with_next_layer(2)
                .with_demotion_threshold(threshold);
        }

        let mut layer1_builder = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .config(layer1_config)
            .segment_size(self.segment_size)
            .heap_size(main_cache_size)
            .hugepage_size(self.hugepage_size);

        if let Some(node) = self.configured_layer1_numa_node() {
            layer1_builder = layer1_builder.numa_node(node);
        }

        record_allocation("layer1");
        let layer1 = layer1_builder.build()?;
        let hashtable = self.build_hashtable()?;

        let mut builder = TieredCacheBuilder::new(hashtable)
            .with_fifo_layer(layer0)
            .with_ttl_layer(layer1);

        // Add disk layer if configured
        if let Some(disk_config) = self.disk_tier {
            let disk_layer_config = seeded_layer_config(eviction_seed)
                .with_ghosts(true)
                .with_eviction_strategy(EvictionStrategy::RandomFifo);

            let disk_layer = DiskLayerBuilder::new()
                .layer_id(2)
                .pool_id(2) // Use pool_id 2 for disk
                .config(disk_layer_config)
                .segment_size(self.segment_size)
                .path(disk_config.path)
                .size(disk_config.size)
                .sync_mode(disk_config.sync_mode)
                .recover_on_startup(disk_config.recover_on_startup)
                .build()?;

            builder = builder.with_disk_layer(disk_layer);
        } else if let Some(io_uring_config) = self.io_uring_disk_tier {
            let disk_layer_config = seeded_layer_config(eviction_seed)
                .with_ghosts(true)
                .with_eviction_strategy(EvictionStrategy::RandomFifo);

            let io_uring_layer = IoUringDiskLayerBuilder::new()
                .layer_id(2)
                .pool_id(2)
                .config(disk_layer_config)
                .segment_size(self.segment_size)
                .segment_count(io_uring_config.segment_count)
                .block_size(io_uring_config.block_size)
                .write_buffer_count(io_uring_config.write_buffer_count)
                .build();

            builder = builder.with_io_uring_disk_layer(io_uring_layer);
        }

        Ok(builder.build())
    }
}

impl Cache for SegCache {
    fn get(&self, key: &[u8]) -> Option<OwnedGuard> {
        self.inner.get(key).map(OwnedGuard::new)
    }

    fn with_value<F, R>(&self, key: &[u8], f: F) -> Option<R>
    where
        F: FnOnce(&[u8]) -> R,
    {
        self.inner.with_item(key, |guard| f(guard.value()))
    }

    fn get_value_ref(&self, key: &[u8]) -> Option<ValueRef> {
        self.inner.get_value_ref(key)
    }

    fn lookup(&self, key: &[u8]) -> LookupResult {
        self.inner.lookup(key)
    }

    fn maintain(&self, free_segments: usize) {
        self.inner.maintain(free_segments);
    }

    fn internal_stats(&self) -> Option<CacheInternalStats> {
        let (live_bytes, written_bytes, capacity_bytes) = self.inner.resident_bytes();
        Some(CacheInternalStats {
            resident_items: self.inner.resident_items(),
            free_segments: self.inner.ram_free_segment_count(),
            total_segments: self.inner.ram_total_segment_count(),
            live_bytes,
            written_bytes,
            capacity_bytes,
            occupancy_deciles: Some(self.inner.segment_occupancy()),
            ..self.inner.stats().snapshot()
        })
    }

    fn set(&self, key: &[u8], value: &[u8], ttl: Option<Duration>) -> Result<(), CacheError> {
        let ttl = ttl.unwrap_or(DEFAULT_TTL);
        self.inner.set(key, value, b"", ttl)
    }

    fn delete(&self, key: &[u8]) -> bool {
        self.inner.delete(key)
    }

    fn contains(&self, key: &[u8]) -> bool {
        self.inner.contains(key)
    }

    fn expiry(&self, key: &[u8]) -> cache_core::KeyExpiry {
        self.inner.expiry(key)
    }

    fn flush(&self) {
        self.inner.flush();
    }

    fn take_flush_queue(&self) -> Vec<cache_core::FlushRequest> {
        self.inner.take_flush_queue()
    }

    fn complete_flush(&self, segment_id: u32) {
        self.inner.complete_flush(segment_id);
    }

    fn release_disk_read(&self, segment_id: u32, pool_id: u8) {
        self.inner.release_disk_read(segment_id, pool_id);
    }

    fn key_read(&self, location: cache_core::Location) -> Option<cache_core::DiskReadParams> {
        self.inner.key_read(location)
    }

    fn resolve_key(&self, key: &[u8]) {
        self.inner.resolve_key(key);
    }

    fn add(&self, key: &[u8], value: &[u8], ttl: Option<Duration>) -> Result<(), CacheError> {
        let ttl = ttl.unwrap_or(DEFAULT_TTL);
        self.inner.add(key, value, b"", ttl)
    }

    fn replace(&self, key: &[u8], value: &[u8], ttl: Option<Duration>) -> Result<(), CacheError> {
        let ttl = ttl.unwrap_or(DEFAULT_TTL);
        self.inner.replace(key, value, b"", ttl)
    }

    fn begin_segment_set(
        &self,
        key: &[u8],
        value_len: usize,
        ttl: Option<Duration>,
    ) -> Result<cache_core::SegmentReservation, CacheError> {
        let ttl = ttl.unwrap_or(DEFAULT_TTL);
        self.inner.begin_segment_set(key, value_len, ttl)
    }

    fn commit_segment_set(
        &self,
        reservation: &mut cache_core::SegmentReservation,
    ) -> Result<(), CacheError> {
        self.inner.commit_segment_set(reservation)
    }

    fn cancel_segment_set(&self, reservation: cache_core::SegmentReservation) {
        self.inner.cancel_segment_set(reservation);
    }

    fn get_with_cas(&self, key: &[u8]) -> Option<(Vec<u8>, u64)> {
        self.inner
            .get_with_cas(key)
            .map(|(value, cas_token)| (value, cas_token.as_raw()))
    }

    fn with_value_cas<F, R>(&self, key: &[u8], f: F) -> Option<(R, u64)>
    where
        F: FnOnce(&[u8]) -> R,
    {
        self.inner
            .with_value_cas(key, f)
            .map(|(result, cas_token)| (result, cas_token.as_raw()))
    }

    fn cas(
        &self,
        key: &[u8],
        value: &[u8],
        ttl: Option<Duration>,
        cas: u64,
    ) -> Result<bool, CacheError> {
        let ttl = ttl.unwrap_or(DEFAULT_TTL);
        let cas_token = CasToken::from_raw(cas);
        self.inner.cas(key, value, b"", ttl, cas_token)
    }

    fn delete_cas(&self, key: &[u8], cas: u64) -> Result<bool, CacheError> {
        self.inner.delete_cas(key, CasToken::from_raw(cas))
    }

    fn increment(
        &self,
        key: &[u8],
        delta: u64,
        initial: Option<u64>,
        ttl: Option<Duration>,
    ) -> Result<u64, CacheError> {
        let ttl = ttl.unwrap_or(DEFAULT_TTL);
        self.inner.increment(key, delta, initial, ttl)
    }

    fn decrement(
        &self,
        key: &[u8],
        delta: u64,
        initial: Option<u64>,
        ttl: Option<Duration>,
    ) -> Result<u64, CacheError> {
        let ttl = ttl.unwrap_or(DEFAULT_TTL);
        self.inner.decrement(key, delta, initial, ttl)
    }

    fn append(&self, key: &[u8], data: &[u8]) -> Result<usize, CacheError> {
        self.inner.append(key, data)
    }

    /// Writes the value again under the new TTL, only over the item read;
    /// see [`TieredCache::expire_key`].
    fn expire(&self, key: &[u8], ttl: Duration) -> Result<bool, CacheError> {
        self.inner.expire_key(key, ttl)
    }

    fn prepend(&self, key: &[u8], data: &[u8]) -> Result<usize, CacheError> {
        self.inner.prepend(key, data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn disk_cache(path: &std::path::Path, segment_size: usize, disk: usize) -> SegCache {
        SegCacheBuilder::new()
            .heap_size(4 * 1024 * 1024)
            .segment_size(segment_size)
            .hashtable_power(14)
            .disk_tier(DiskTierConfig::new(path, disk))
            .build()
            .expect("cache with disk tier")
    }

    fn write_run(cache: &SegCache, prefix: &str, n: usize) {
        let ttl = Duration::from_secs(3600);
        let value = [b'v'; 4000];
        for i in 0..n {
            cache
                .set(format!("{prefix}:{i}").as_bytes(), &value, ttl)
                .unwrap();
        }
    }

    fn readable(cache: &SegCache, prefix: &str, n: usize) -> usize {
        (0..n)
            .filter(|i| cache.get(format!("{prefix}:{i}").as_bytes()).is_some())
            .count()
    }

    /// An existing mmap disk file starts with every segment free: a second
    /// start stores as much as the first, and nothing from the first run is
    /// readable.
    #[test]
    fn an_existing_disk_file_starts_empty_and_takes_writes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("disk.dat");
        let n = 4000; // 16 MB of values into 4 MB of RAM and a 32 MB disk tier
        {
            let cache = disk_cache(&path, 1024 * 1024, 32 * 1024 * 1024);
            write_run(&cache, "a", n);
            assert_eq!(readable(&cache, "a", n), n, "first run");
        }
        let cache = disk_cache(&path, 1024 * 1024, 32 * 1024 * 1024);
        assert_eq!(readable(&cache, "a", n), 0, "no key of the first run");
        write_run(&cache, "b", n);
        assert_eq!(readable(&cache, "b", n), n, "second run");
    }

    /// A key only on the mmap disk tier has the deadline of its disk
    /// segment: every key written is readable, three quarters of them from
    /// disk, and each has a deadline within its TTL, or none once deleted.
    #[test]
    fn expiry_of_keys_on_the_disk_tier() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cache = disk_cache(&dir.path().join("disk.dat"), 1024 * 1024, 32 * 1024 * 1024);
        let n = 4000; // 16 MB of values into 4 MB of RAM
        let before = cache_core::clock::now_unix_secs();
        write_run(&cache, "a", n);
        assert_eq!(readable(&cache, "a", n), n);
        for i in 0..n {
            let key = format!("a:{i}");
            match Cache::expiry(&cache, key.as_bytes()) {
                cache_core::KeyExpiry::At(at) => {
                    assert!(at > cache_core::clock::now_unix_secs(), "{key}");
                    assert!(at <= before + 3600, "{key} expires after its TTL");
                }
                other => panic!("{key}: {other:?}"),
            }
        }
        assert!(cache.delete(b"a:0"));
        assert_eq!(Cache::expiry(&cache, b"a:0"), cache_core::KeyExpiry::Absent);
        assert_eq!(
            Cache::expiry(&cache, b"never"),
            cache_core::KeyExpiry::Absent
        );
    }

    /// A file made with another segment size is recreated, not refused.
    #[test]
    fn a_disk_file_with_another_segment_size_is_recreated() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("disk.dat");
        let n = 2000;
        {
            let cache = disk_cache(&path, 512 * 1024, 32 * 1024 * 1024);
            write_run(&cache, "a", n);
        }
        let cache = disk_cache(&path, 1024 * 1024, 32 * 1024 * 1024);
        write_run(&cache, "b", n);
        assert_eq!(readable(&cache, "b", n), n);
        assert_eq!(readable(&cache, "a", n), 0);
    }

    /// An S3-FIFO cache whose small-queue percentage gives fewer than three
    /// segments still accepts writes: the small queue is raised to three.
    #[test]
    fn a_small_s3fifo_heap_accepts_writes() {
        for segments in [10usize, 20] {
            let cache = SegCacheBuilder::new()
                .heap_size(segments * 64 * 1024)
                .segment_size(64 * 1024)
                .hashtable_power(14)
                .eviction_policy(EvictionPolicy::S3Fifo {
                    small_queue_percent: 10,
                    demotion_threshold: 1,
                })
                .build()
                .unwrap();
            let value = vec![b'x'; 1000];
            for i in 0..5000 {
                cache
                    .set(
                        format!("k{i}").as_bytes(),
                        &value,
                        Duration::from_secs(3600),
                    )
                    .unwrap_or_else(|e| panic!("{segments} segments: set {i} failed: {e:?}"));
            }
            assert!(cache.get(b"k4999").is_some(), "{segments} segments");
        }
    }

    /// A heap too small for layer 0 to work is rejected when the cache is
    /// built, rather than building a cache whose every SET fails.
    #[test]
    fn a_heap_below_three_segments_is_rejected() {
        let single = SegCacheBuilder::new()
            .heap_size(2 * 64 * 1024)
            .segment_size(64 * 1024)
            .eviction_policy(EvictionPolicy::Fifo)
            .build();
        assert!(single.is_err(), "a two-segment single-layer heap was built");

        let s3fifo = SegCacheBuilder::new()
            .heap_size(3 * 64 * 1024)
            .segment_size(64 * 1024)
            .eviction_policy(EvictionPolicy::S3Fifo {
                small_queue_percent: 10,
                demotion_threshold: 1,
            })
            .build();
        assert!(
            s3fifo.is_err(),
            "an S3-FIFO heap with no main cache was built"
        );
    }

    fn create_test_cache() -> SegCache {
        SegCacheBuilder::new()
            .heap_size(1024 * 1024) // 1MB total
            .segment_size(64 * 1024) // 64KB segments
            .hashtable_power(10) // 1K buckets
            .build()
            .expect("Failed to create test cache")
    }

    #[test]
    fn test_cache_creation() {
        let cache = create_test_cache();
        let metrics = cache.metrics();
        assert_eq!(metrics.layers.len(), 1);
    }

    #[test]
    fn test_set_and_get() {
        let cache = create_test_cache();

        let key = b"test_key";
        let value = b"test_value";
        let ttl = Duration::from_secs(3600);

        cache.set(key, value, ttl).expect("Failed to set");

        let result = cache.get(key);
        assert!(result.is_some());
        assert_eq!(result.unwrap(), value);
    }

    #[test]
    fn test_add_existing_key() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        cache.set(b"key", b"value1", ttl).unwrap();

        let result = cache.add(b"key", b"value2", ttl);
        assert!(matches!(result, Err(CacheError::KeyExists)));
    }

    #[test]
    fn test_replace_nonexistent() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        let result = cache.replace(b"nonexistent", b"value", ttl);
        assert!(matches!(result, Err(CacheError::KeyNotFound)));
    }

    #[test]
    fn test_delete() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        cache.set(b"key", b"value", ttl).unwrap();
        assert!(cache.contains(b"key"));

        let deleted = cache.delete(b"key");
        assert!(deleted);
        assert!(!cache.contains(b"key"));
    }

    /// A disk tier reports what it cost to fill (`demoted_bytes`) and what
    /// it served (`disk_hits`), and a read served from RAM counts as neither.
    #[test]
    fn internal_stats_count_disk_tier_bytes_and_hits() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cache = SegCacheBuilder::new()
            .heap_size(4 * 1024 * 1024)
            .segment_size(1024 * 1024)
            .hashtable_power(14)
            .disk_tier(
                DiskTierConfig::new(dir.path().join("disk.dat"), 32 * 1024 * 1024)
                    .recover_on_startup(false),
            )
            .build()
            .expect("cache with disk tier");
        let ttl = Duration::from_secs(3600);
        let value = [b'v'; 512];
        let n = 8000;
        for i in 0..n {
            cache.set(format!("k:{i}").as_bytes(), &value, ttl).unwrap();
        }

        let stats = cache.internal_stats().unwrap();
        assert!(stats.demotions > 0, "precondition: something was demoted");
        // Keys are "k:0".."k:7999", 3 to 6 bytes, with no optional data.
        let (lo, hi) = (stats.demotions * (512 + 3), stats.demotions * (512 + 6));
        assert!(
            (lo..=hi).contains(&stats.demoted_bytes),
            "{} demotions wrote {} bytes, outside {lo}..={hi}",
            stats.demotions,
            stats.demoted_bytes
        );
        assert_eq!(stats.disk_hits, 0, "nothing has been read yet");

        // The newest item is in RAM.
        assert!(cache.get(format!("k:{}", n - 1).as_bytes()).is_some());
        assert_eq!(cache.internal_stats().unwrap().disk_hits, 0);

        // The oldest were demoted.
        let found = (0..100)
            .filter(|i| cache.get(format!("k:{i}").as_bytes()).is_some())
            .count() as u64;
        let hits = cache.internal_stats().unwrap().disk_hits;
        assert!(found > 0, "precondition: early items survive on disk");
        assert_eq!(hits, found, "every early item found was served from disk");
    }

    /// Merge with a disk tier demotes what it prunes, and the demoted items
    /// are readable. The layer-level tests pin *which* items go down; this
    /// pins that the builder connects merge's layer to the disk at all.
    #[test]
    fn merge_with_a_disk_tier_demotes_and_the_items_are_readable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cache = SegCacheBuilder::new()
            .heap_size(4 * 1024 * 1024)
            .segment_size(256 * 1024)
            .hashtable_power(14)
            .eviction_policy(EvictionPolicy::Merge(MergeConfig::default()))
            .disk_tier(
                DiskTierConfig::new(dir.path().join("disk.dat"), 32 * 1024 * 1024)
                    .recover_on_startup(false),
            )
            .build()
            .expect("cache with disk tier");
        let ttl = Duration::from_secs(3600);
        let value = [b'v'; 512];
        let n = 16000;
        for i in 0..n {
            cache.set(format!("k:{i}").as_bytes(), &value, ttl).unwrap();
        }

        let stats = cache.internal_stats().unwrap();
        assert!(
            stats.demotions > 0,
            "merge with a disk tier demoted nothing"
        );
        // 16000 items of ~530 bytes need twice the 4 MiB of RAM, so most of
        // the first half can only have survived on disk.
        let found = (0..n / 2)
            .filter(|i| cache.get(format!("k:{i}").as_bytes()) == Some(value.to_vec()))
            .count();
        assert!(
            found > n / 4,
            "only {found} of the first {} items readable",
            n / 2
        );
    }

    /// A cache of `policy` over 4 MiB of RAM with a 32 MiB disk tier, for
    /// the demotion tests below.
    fn policy_disk_cache(dir: &std::path::Path, policy: EvictionPolicy) -> SegCache {
        SegCacheBuilder::new()
            .heap_size(4 * 1024 * 1024)
            .segment_size(256 * 1024)
            .hashtable_power(14)
            .eviction_policy(policy)
            .disk_tier(
                DiskTierConfig::new(dir.join("disk.dat"), 32 * 1024 * 1024)
                    .recover_on_startup(false),
            )
            .build()
            .expect("cache with disk tier")
    }

    /// The S3-FIFO the server builds for `policy = "s3fifo"`.
    fn server_s3fifo() -> EvictionPolicy {
        EvictionPolicy::S3Fifo {
            small_queue_percent: 10,
            demotion_threshold: 1,
        }
    }

    /// FIFO with a disk tier demotes what it evicts, read or not, and the
    /// demoted items are readable.
    #[test]
    fn fifo_with_a_disk_tier_demotes_unread_items() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cache = policy_disk_cache(dir.path(), EvictionPolicy::Fifo);
        let ttl = Duration::from_secs(3600);
        let value = [b'v'; 512];
        let n = 16000;
        for i in 0..n {
            cache.set(format!("k:{i}").as_bytes(), &value, ttl).unwrap();
        }

        let stats = cache.internal_stats().unwrap();
        assert!(stats.demotions > 0, "fifo with a disk tier demoted nothing");
        let found = (0..n / 2)
            .filter(|i| cache.get(format!("k:{i}").as_bytes()) == Some(value.to_vec()))
            .count();
        assert!(
            found > n / 4,
            "only {found} of the first {} items readable",
            n / 2
        );
    }

    /// S3-FIFO's small queue passes on to the main cache only items whose
    /// key has been read; the rest become ghosts. Only the main cache demotes to
    /// disk, so items never read are never demoted: they are gone from the
    /// cache once the small queue evicts them, disk tier or not.
    #[test]
    fn s3fifo_with_a_disk_tier_does_not_demote_unread_items() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cache = policy_disk_cache(dir.path(), server_s3fifo());
        let ttl = Duration::from_secs(3600);
        let value = [b'v'; 512];
        let n = 16000;
        for i in 0..n {
            cache.set(format!("k:{i}").as_bytes(), &value, ttl).unwrap();
        }

        let stats = cache.internal_stats().unwrap();
        assert_eq!(stats.demotions, 0, "an unread item reached the disk tier");
        assert_eq!(stats.demoted_bytes, 0);
        // 16000 items of ~530 bytes need twice the 4 MiB of RAM: the first
        // half was evicted, and with nothing on disk none of it is readable.
        let found = (0..n / 2)
            .filter(|i| cache.get(format!("k:{i}").as_bytes()).is_some())
            .count();
        assert_eq!(found, 0, "{found} unread, evicted items still readable");
    }

    /// S3-FIFO with a disk tier demotes items that were read while in the
    /// small queue: they move to the main cache, whose evictions go to disk.
    #[test]
    fn s3fifo_with_a_disk_tier_demotes_items_read_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cache = policy_disk_cache(dir.path(), server_s3fifo());
        let ttl = Duration::from_secs(3600);
        let value = [b'v'; 512];
        let n = 16000;
        for i in 0..n {
            let key = format!("k:{i}");
            cache.set(key.as_bytes(), &value, ttl).unwrap();
            assert!(cache.get(key.as_bytes()).is_some(), "{key} just written");
        }

        let stats = cache.internal_stats().unwrap();
        assert!(
            stats.demotions > 0,
            "s3fifo demoted none of the items read once"
        );
        let found = (0..n / 2)
            .filter(|i| cache.get(format!("k:{i}").as_bytes()) == Some(value.to_vec()))
            .count();
        assert!(
            found > n / 4,
            "only {found} of the first {} items readable",
            n / 2
        );
    }

    /// The small queue's read count belongs to the key: a ghost keeps it, and a
    /// GET that misses adds to it. Keys written back after such a miss reach
    /// the disk tier, though no GET ever found them in the small queue.
    #[test]
    fn s3fifo_with_a_disk_tier_demotes_keys_written_back_after_a_miss() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cache = policy_disk_cache(dir.path(), server_s3fifo());
        let ttl = Duration::from_secs(3600);
        let value = [b'v'; 512];
        for round in 0..2 {
            for i in 0..8000 {
                let key = format!("k:{i}");
                let hit = cache.get(key.as_bytes()).is_some();
                assert!(!hit || round == 1, "{key} was never written");
                if !hit {
                    cache.set(key.as_bytes(), &value, ttl).unwrap();
                }
            }
            let demotions = cache.internal_stats().unwrap().demotions;
            if round == 0 {
                assert!(demotions < 100, "{demotions} demotions with no ghost read");
            } else {
                assert!(demotions > 1000, "only {demotions} demotions");
            }
        }
    }

    #[test]
    fn internal_stats_reports_ram_segment_fill() {
        let cache = create_test_cache();

        let before = cache.internal_stats().expect("segcache reports stats");
        assert!(
            before.total_segments > 0,
            "expected total_segments > 0 for a built cache, got {}",
            before.total_segments
        );
        assert!(
            before.free_segments <= before.total_segments,
            "free_segments ({}) must not exceed total_segments ({})",
            before.free_segments,
            before.total_segments
        );

        // Fill layer 0 (12 * 64KB segments at this heap/segment size) so at
        // least one segment moves from free to used, proving the field
        // reflects live pool state rather than a value fixed at build time.
        let ttl = Duration::from_secs(3600);
        let value = vec![b'v'; 32 * 1024];
        for i in 0..8u32 {
            let key = format!("fill_{i}");
            let _ = cache.set(key.as_bytes(), &value, ttl);
        }

        let after = cache.internal_stats().expect("segcache reports stats");
        assert_eq!(
            after.total_segments, before.total_segments,
            "total_segments should not change from writes alone"
        );
        assert!(
            after.free_segments < before.free_segments,
            "expected free_segments to drop after filling segments \
             (before={}, after={})",
            before.free_segments,
            after.free_segments
        );
    }

    #[test]
    fn internal_stats_total_segments_sums_every_layer_not_just_one() {
        // `create_test_cache()` (used above) builds a single-layer cache by
        // default -- an implementation that only ever read layer 0 would
        // still pass that test. Build explicitly with `.s3fifo()` to get the
        // FIFO admission + TTL main two-layer topology, so a wiring that
        // summed only one layer is caught here.
        let cache = SegCacheBuilder::new()
            .heap_size(1024 * 1024)
            .segment_size(64 * 1024)
            .hashtable_power(10)
            .s3fifo()
            .build()
            .expect("failed to build s3fifo test cache");

        assert_eq!(cache.layer_count(), 2);
        let expected_total = cache.layer(0).unwrap().total_segment_count() as u64
            + cache.layer(1).unwrap().total_segment_count() as u64;

        let stats = cache.internal_stats().expect("segcache reports stats");
        assert_eq!(
            stats.total_segments, expected_total,
            "total_segments must sum every RAM layer, not just one"
        );
        assert!(
            expected_total > cache.layer(0).unwrap().total_segment_count() as u64,
            "fixture must have a nonzero layer 1 for this test to be \
             meaningful"
        );
    }

    #[test]
    fn test_frequency() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        cache.set(b"key", b"value", ttl).unwrap();

        // A write is not a read.
        let freq = cache.frequency(b"key");
        assert_eq!(freq, Some(0));

        // Access increments frequency
        let _ = cache.get(b"key");
        let freq = cache.frequency(b"key");
        assert_eq!(freq, Some(1));
    }

    #[test]
    fn test_with_item() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        cache.set(b"key", b"hello", ttl).unwrap();

        let len = cache.with_item(b"key", |guard| guard.value().len());
        assert_eq!(len, Some(5));

        let missing = cache.with_item(b"missing", |guard| guard.value().len());
        assert!(missing.is_none());
    }

    #[test]
    fn a_pinned_hashtable_seed_reaches_the_table_it_builds() {
        // The behavioural consequence -- how much run-to-run spread the seed
        // accounts for -- is what the noise-floor sweep measures. What is
        // asserted here is only that the knob is wired, because a setter that
        // silently dropped its argument would make that sweep report a floor
        // of zero and every policy difference look significant.
        let builder = SegCacheBuilder::new().hashtable_seed([9, 8, 7, 6]);

        assert_eq!(builder.hashtable_seed, Some([9, 8, 7, 6]));
    }

    #[test]
    fn an_unseeded_builder_leaves_the_table_seeded_from_the_os() {
        assert_eq!(SegCacheBuilder::new().hashtable_seed, None);
    }

    /// The eviction seed has to reach every layer the builder makes, not just
    /// the main cache: a sweep over seeds that left the admission queue and
    /// the disk tier pinned would under-report the spread it is measuring.
    /// One name, one strategy, and no two names sharing one. This is the
    /// claim #156 found to be false.
    #[test]
    fn every_single_layer_policy_maps_to_its_own_strategy() {
        let cases = [
            (EvictionPolicy::RandomFifo, EvictionStrategy::RandomFifo),
            (EvictionPolicy::Random, EvictionStrategy::Random),
            (EvictionPolicy::Fifo, EvictionStrategy::Fifo),
            (EvictionPolicy::Cte, EvictionStrategy::Cte),
        ];
        for (policy, expected) in &cases {
            assert_eq!(
                single_layer_strategy(policy),
                *expected,
                "{policy:?} reached the wrong strategy"
            );
        }

        // And no two of them reach the same one -- the property that actually
        // failed, which per-case equality alone would not catch if two
        // expectations were wrong together.
        let mapped: Vec<EvictionStrategy> = cases
            .iter()
            .map(|(p, _)| single_layer_strategy(p))
            .collect();
        for i in 0..mapped.len() {
            for j in (i + 1)..mapped.len() {
                assert_ne!(
                    mapped[i], mapped[j],
                    "{:?} and {:?} resolve to the same strategy",
                    cases[i].0, cases[j].0
                );
            }
        }
    }

    #[test]
    fn a_pinned_eviction_seed_reaches_every_layer_config_the_builder_makes() {
        assert_eq!(
            seeded_layer_config(Some(42)).eviction_seed,
            42,
            "the builder's eviction seed must reach the layer config"
        );
        assert_eq!(
            seeded_layer_config(None).eviction_seed,
            cache_core::DEFAULT_EVICTION_SEED,
            "an unset seed must leave the fixed default, not zero"
        );
        assert_eq!(SegCacheBuilder::new().eviction_seed, None);
        assert_eq!(
            SegCacheBuilder::new().eviction_seed(7).eviction_seed,
            Some(7)
        );
    }

    #[test]
    fn a_seeded_builder_still_builds_a_working_cache() {
        let cache = SegCacheBuilder::new()
            .heap_size(1024 * 1024)
            .segment_size(64 * 1024)
            .hashtable_power(10)
            .hashtable_seed([1, 2, 3, 4])
            .build()
            .expect("a seeded cache must build");

        cache.set(b"k", b"v", Duration::from_secs(60)).unwrap();
        assert_eq!(cache.get(b"k").as_deref(), Some(&b"v"[..]));
    }

    #[test]
    fn the_main_cache_reclaims_with_merge_unless_told_otherwise() {
        assert_eq!(
            SegCacheBuilder::new().main_eviction,
            EvictionStrategy::Merge(MergeConfig::default())
        );
    }

    #[test]
    fn a_chosen_main_eviction_strategy_reaches_the_layer_it_builds() {
        // A setter that dropped its argument would silently run both arms of
        // the merge-vs-CLOCK comparison as merge and report that the policies
        // agree.
        let builder = SegCacheBuilder::new().main_eviction(EvictionStrategy::Clock);

        assert_eq!(builder.main_eviction, EvictionStrategy::Clock);
    }

    #[test]
    fn a_clock_main_cache_still_builds_a_working_s3fifo() {
        // 64 KiB segments so layer 0 gets 12 of them. At 1 MiB segments this
        // heap gives layer 0 a single segment, where S3-FIFO wedges and every
        // write returns OutOfMemory -- the sub-3-segment cliff.
        let cache = SegCacheBuilder::new()
            .heap_size(8 * 1024 * 1024)
            .segment_size(64 * 1024)
            .hashtable_power(12)
            .s3fifo()
            .main_eviction(EvictionStrategy::Clock)
            .build()
            .expect("a clock-main s3fifo must build");

        cache.set(b"k", b"v", Duration::from_secs(60)).unwrap();
        assert_eq!(cache.get(b"k").as_deref(), Some(&b"v"[..]));
    }

    #[test]
    fn test_builder_defaults() {
        let builder = SegCacheBuilder::new();

        assert_eq!(builder.heap_size, 64 * 1024 * 1024);
        assert_eq!(builder.segment_size, 1024 * 1024);
        assert_eq!(builder.hashtable_power, 16);
        assert!(!builder.enable_ghosts);
    }

    #[test]
    fn test_ghosts_enabled() {
        let cache = SegCacheBuilder::new()
            .heap_size(1024 * 1024)
            .segment_size(64 * 1024)
            .hashtable_power(10)
            .enable_ghosts(true)
            .build()
            .expect("Failed to create cache");

        // Just verify it builds successfully
        assert!(cache.metrics().layers.len() == 1);
    }

    #[test]
    fn test_builder_static_method() {
        let cache = SegCache::builder()
            .heap_size(1024 * 1024)
            .segment_size(64 * 1024)
            .hashtable_power(10)
            .build()
            .expect("Failed to create cache");

        assert!(cache.get(b"nonexistent").is_none());
    }

    #[test]
    fn test_builder_default() {
        let builder = SegCacheBuilder::default();
        assert_eq!(builder.heap_size, 64 * 1024 * 1024);
        assert_eq!(builder.segment_size, 1024 * 1024);
    }

    #[test]
    fn test_builder_hugepage_size() {
        let cache = SegCacheBuilder::new()
            .heap_size(1024 * 1024)
            .segment_size(64 * 1024)
            .hashtable_power(10)
            .hugepage_size(HugepageSize::None)
            .build()
            .expect("Failed to create cache");

        assert!(cache.metrics().layers.len() == 1);
    }

    #[test]
    fn numa_node_defaults_apply_to_hashtable_and_all_layers() {
        let unset = SegCacheBuilder::new();
        assert_eq!(unset.configured_hashtable_numa_node(), None);
        assert_eq!(unset.configured_layer0_numa_node(), None);
        assert_eq!(unset.configured_layer1_numa_node(), None);

        let single = SegCacheBuilder::new().numa_node(0);
        assert_eq!(single.configured_hashtable_numa_node(), Some(0));
        assert_eq!(single.configured_layer0_numa_node(), Some(0));
        assert_eq!(single.configured_layer1_numa_node(), Some(0));
    }

    #[test]
    fn per_component_numa_overrides_take_precedence_over_default() {
        // CXL default with local DRAM hashtable
        let cxl_values = SegCacheBuilder::new().numa_node(1).hashtable_numa_node(0);
        assert_eq!(cxl_values.configured_hashtable_numa_node(), Some(0));
        assert_eq!(cxl_values.configured_layer0_numa_node(), Some(1));
        assert_eq!(cxl_values.configured_layer1_numa_node(), Some(1));

        // Hot DRAM hashtable + Layer 0, cold CXL Layer 1
        let tiered = SegCacheBuilder::new().numa_node(0).layer1_numa_node(2);
        assert_eq!(tiered.configured_hashtable_numa_node(), Some(0));
        assert_eq!(tiered.configured_layer0_numa_node(), Some(0));
        assert_eq!(tiered.configured_layer1_numa_node(), Some(2));

        // Explicit per-component placement without a default numa_node
        let explicit = SegCacheBuilder::new()
            .hashtable_numa_node(0)
            .layer0_numa_node(1)
            .layer1_numa_node(2);
        assert_eq!(explicit.configured_hashtable_numa_node(), Some(0));
        assert_eq!(explicit.configured_layer0_numa_node(), Some(1));
        assert_eq!(explicit.configured_layer1_numa_node(), Some(2));
    }

    #[test]
    fn hugepage_size_reaches_the_segcache_hashtable() {
        let default_cache = SegCacheBuilder::new()
            .heap_size(1024 * 1024)
            .segment_size(64 * 1024)
            .hashtable_power(10)
            .build()
            .expect("default segcache builds");
        assert_eq!(default_cache.inner.hashtable().allocated_page_size(), None);

        for seeded in [false, true] {
            let mut builder = SegCacheBuilder::new()
                .heap_size(1024 * 1024)
                .segment_size(64 * 1024)
                .hashtable_power(10)
                .hugepage_size(HugepageSize::TwoMegabyte);
            if seeded {
                builder = builder.hashtable_seed([1, 2, 3, 4]);
            }
            let cache = builder.build().expect("hugepage segcache builds");
            assert!(
                cache.inner.hashtable().allocated_page_size().is_some(),
                "seeded={seeded}: hashtable must use HugepageAllocation backing"
            );
            cache.set(b"k", b"v", Duration::from_secs(60)).unwrap();
            assert_eq!(cache.get(b"k").as_deref(), Some(&b"v"[..]));
        }
    }

    #[test]
    fn numa_node_binds_segcache_hashtable_and_layers() {
        let result = SegCacheBuilder::new()
            .heap_size(8 * 1024 * 1024)
            .segment_size(64 * 1024)
            .hashtable_power(10)
            .s3fifo()
            .numa_node(0)
            .build();

        #[cfg(target_os = "linux")]
        let cache = match result {
            Ok(cache) => cache,
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::Unsupported
                ) =>
            {
                return;
            }
            Err(e) => panic!("unexpected error building NUMA-bound SegCache: {e}"),
        };

        #[cfg(not(target_os = "linux"))]
        let cache = result.expect("non-Linux NUMA SegCache builds cleanly");

        assert_eq!(
            cache.inner.hashtable().allocated_page_size(),
            Some(cache_core::AllocatedPageSize::Regular)
        );
        assert_eq!(cache.inner.hashtable().numa_node(), Some(0));
        assert_eq!(cache.inner.layer(0).unwrap().pool().numa_node(), Some(0));
        assert_eq!(cache.inner.layer(1).unwrap().pool().numa_node(), Some(0));
        cache.set(b"k", b"v", Duration::from_secs(60)).unwrap();
        assert_eq!(cache.get(b"k").as_deref(), Some(&b"v"[..]));
    }

    #[test]
    fn per_layer_numa_overrides_reach_built_hashtable_and_pools() {
        let build_checked = |builder: SegCacheBuilder| -> Option<SegCache> {
            let result = builder.build();
            #[cfg(target_os = "linux")]
            match result {
                Ok(cache) => Some(cache),
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::Unsupported
                    ) =>
                {
                    None
                }
                Err(e) => panic!("unexpected error building SegCache with NUMA override: {e}"),
            }
            #[cfg(not(target_os = "linux"))]
            Some(result.expect("non-Linux NUMA SegCache builds cleanly"))
        };

        // Single-layer cache with only layer0_numa_node set (base numa_node unset).
        if let Some(cache) = build_checked(
            SegCacheBuilder::new()
                .heap_size(1024 * 1024)
                .segment_size(64 * 1024)
                .hashtable_power(10)
                .layer0_numa_node(0),
        ) {
            assert_eq!(cache.inner.hashtable().numa_node(), None);
            assert_eq!(cache.inner.layer(0).unwrap().pool().numa_node(), Some(0));
        }

        // S3-FIFO with only hashtable_numa_node set.
        if let Some(cache) = build_checked(
            SegCacheBuilder::new()
                .heap_size(8 * 1024 * 1024)
                .segment_size(64 * 1024)
                .hashtable_power(10)
                .s3fifo()
                .hashtable_numa_node(0),
        ) {
            assert_eq!(cache.inner.hashtable().numa_node(), Some(0));
            assert_eq!(cache.inner.layer(0).unwrap().pool().numa_node(), None);
            assert_eq!(cache.inner.layer(1).unwrap().pool().numa_node(), None);
        }

        // S3-FIFO with only layer0_numa_node set.
        if let Some(cache) = build_checked(
            SegCacheBuilder::new()
                .heap_size(8 * 1024 * 1024)
                .segment_size(64 * 1024)
                .hashtable_power(10)
                .s3fifo()
                .layer0_numa_node(0),
        ) {
            assert_eq!(cache.inner.hashtable().numa_node(), None);
            assert_eq!(cache.inner.layer(0).unwrap().pool().numa_node(), Some(0));
            assert_eq!(cache.inner.layer(1).unwrap().pool().numa_node(), None);
        }

        // S3-FIFO with only layer1_numa_node set.
        if let Some(cache) = build_checked(
            SegCacheBuilder::new()
                .heap_size(8 * 1024 * 1024)
                .segment_size(64 * 1024)
                .hashtable_power(10)
                .s3fifo()
                .layer1_numa_node(0),
        ) {
            assert_eq!(cache.inner.hashtable().numa_node(), None);
            assert_eq!(cache.inner.layer(0).unwrap().pool().numa_node(), None);
            assert_eq!(cache.inner.layer(1).unwrap().pool().numa_node(), Some(0));
        }

        // Distinct nodes at once, on non-Linux only: `mbind` fails for a node
        // the host does not have, so Linux uses node 0 only.
        #[cfg(not(target_os = "linux"))]
        {
            let cache = SegCacheBuilder::new()
                .heap_size(8 * 1024 * 1024)
                .segment_size(64 * 1024)
                .hashtable_power(10)
                .s3fifo()
                .numa_node(1)
                .hashtable_numa_node(0)
                .layer1_numa_node(2)
                .build()
                .expect("split NUMA nodes build on non-Linux");
            assert_eq!(cache.inner.hashtable().numa_node(), Some(0));
            assert_eq!(cache.inner.layer(0).unwrap().pool().numa_node(), Some(1));
            assert_eq!(cache.inner.layer(1).unwrap().pool().numa_node(), Some(2));
        }
    }

    #[test]
    fn build_allocates_ram_layers_before_hashtable() {
        // A hugepage allocation is all or nothing, so whatever is allocated
        // last is what falls back when the hugepage pool is short. That must
        // be the hashtable, not a segment heap.
        let cases = [
            (
                SegCacheBuilder::new()
                    .heap_size(1024 * 1024)
                    .segment_size(64 * 1024)
                    .hashtable_power(10),
                vec!["layer0", "hashtable"],
            ),
            (
                SegCacheBuilder::new()
                    .heap_size(8 * 1024 * 1024)
                    .segment_size(64 * 1024)
                    .hashtable_power(10)
                    .s3fifo(),
                vec!["layer0", "layer1", "hashtable"],
            ),
        ];
        for (builder, expected) in cases {
            ALLOCATION_ORDER.with(|order| order.borrow_mut().clear());
            builder.build().expect("cache builds");
            let order = ALLOCATION_ORDER.with(|order| order.borrow().clone());
            assert_eq!(order, expected);
        }
    }

    #[test]
    fn test_set_with_optional() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        cache
            .set_with_optional(b"key", b"value", b"optional_data", ttl)
            .expect("Failed to set with optional");

        // Verify the item exists
        assert!(cache.contains(b"key"));

        // Verify we can access the optional data through with_item
        let optional = cache.with_item(b"key", |guard| guard.optional().to_vec());
        assert_eq!(optional, Some(b"optional_data".to_vec()));
    }

    #[test]
    fn test_add_new_key() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        // Add should succeed for new key
        let result = cache.add(b"new_key", b"value", ttl);
        assert!(result.is_ok());

        // Verify the value was stored
        let value = cache.get(b"new_key");
        assert_eq!(value, Some(b"value".to_vec()));
    }

    #[test]
    fn test_replace_existing() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        // First set an item
        cache.set(b"key", b"value1", ttl).unwrap();

        // Replace should succeed for existing key
        let result = cache.replace(b"key", b"value2", ttl);
        assert!(result.is_ok());

        // Verify the value was updated
        let value = cache.get(b"key");
        assert_eq!(value, Some(b"value2".to_vec()));
    }

    #[test]
    fn test_ttl() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        cache.set(b"key", b"value", ttl).unwrap();

        // Check TTL is approximately what we set (allow some tolerance)
        let remaining = cache.ttl(b"key");
        assert!(remaining.is_some());
        let secs = remaining.unwrap().as_secs();
        // TTL buckets may round, so allow a wider range
        assert!(secs > 0 && secs <= 3600);

        // Nonexistent key should return None
        assert!(cache.ttl(b"nonexistent").is_none());
    }

    #[test]
    fn test_expire() {
        let cache = create_test_cache();

        // Expire on empty/fresh cache should return 0
        let expired = cache.expire();
        assert_eq!(expired, 0);
    }

    #[test]
    fn test_evict() {
        let cache = create_test_cache();

        // Evict on empty cache should return false
        let evicted = cache.evict();
        assert!(!evicted);
    }

    #[test]
    fn test_evict_with_items() {
        // Need enough segments for eviction to work:
        // - min_free_segments = 3 reserved in free_queue
        // - At least 2 segments in a bucket for eviction to succeed
        // - So we need at least 5 segments (256KB / 32KB = 8 gives us headroom)
        let cache = SegCacheBuilder::new()
            .heap_size(256 * 1024) // 8 segments with 32KB each
            .segment_size(32 * 1024)
            .hashtable_power(8)
            .build()
            .expect("Failed to create cache");

        let ttl = Duration::from_secs(3600);
        let value = vec![b'x'; 1024];

        // Fill the cache with enough items to use multiple segments
        // Each segment holds ~31 items (32KB / 1KB)
        // We need at least 2 segments worth to enable eviction
        for i in 0..100 {
            let key = format!("key_{}", i);
            let _ = cache.set(key.as_bytes(), &value, ttl);
        }

        // Now eviction should work (bucket has 2+ segments)
        let evicted = cache.evict();
        assert!(evicted);
    }

    #[test]
    fn test_delete_nonexistent() {
        let cache = create_test_cache();

        // Delete nonexistent key should return false
        let deleted = cache.delete(b"nonexistent");
        assert!(!deleted);
    }

    #[test]
    fn test_frequency_nonexistent() {
        let cache = create_test_cache();

        // Frequency of nonexistent key should return None
        let freq = cache.frequency(b"nonexistent");
        assert!(freq.is_none());
    }

    #[test]
    fn test_contains_nonexistent() {
        let cache = create_test_cache();

        assert!(!cache.contains(b"nonexistent"));
    }

    // Tests for the Cache trait implementation

    #[test]
    fn test_cache_trait_get() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        cache.set(b"key", b"value", ttl).unwrap();

        // Use Cache trait's get method
        let result = Cache::get(&cache, b"key");
        assert!(result.is_some());
        let owned = result.unwrap();
        assert_eq!(owned.value(), b"value");

        // Nonexistent key
        let result = Cache::get(&cache, b"nonexistent");
        assert!(result.is_none());
    }

    #[test]
    fn test_cache_trait_set_with_ttl() {
        let cache = create_test_cache();

        // Use Cache trait's set with explicit TTL
        let result = Cache::set(&cache, b"key", b"value", Some(Duration::from_secs(3600)));
        assert!(result.is_ok());

        assert!(cache.contains(b"key"));
    }

    #[test]
    fn test_cache_trait_set_default_ttl() {
        let cache = create_test_cache();

        // Use Cache trait's set with None TTL (uses DEFAULT_TTL)
        let result = Cache::set(&cache, b"key", b"value", None);
        assert!(result.is_ok());

        assert!(cache.contains(b"key"));

        // The TTL should be DEFAULT_TTL (typically a large value)
        let ttl = cache.ttl(b"key");
        assert!(ttl.is_some());
    }

    #[test]
    fn test_cache_trait_delete() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        cache.set(b"key", b"value", ttl).unwrap();

        // Use Cache trait's delete
        let deleted = Cache::delete(&cache, b"key");
        assert!(deleted);
        assert!(!cache.contains(b"key"));
    }

    #[test]
    fn test_cache_trait_contains() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        assert!(!Cache::contains(&cache, b"key"));

        cache.set(b"key", b"value", ttl).unwrap();

        assert!(Cache::contains(&cache, b"key"));
    }

    #[test]
    fn test_cache_trait_flush() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        cache.set(b"key", b"value", ttl).unwrap();
        assert!(cache.contains(b"key"));

        // flush clears all items from the cache
        Cache::flush(&cache);

        // Item should no longer exist
        assert!(!cache.contains(b"key"));
    }

    /// A flushed cache accepts writes: the flushed items' segments are
    /// reclaimed by eviction as the cache refills.
    #[test]
    fn test_cache_accepts_writes_after_flush() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);
        let value = vec![b'x'; 4096];

        // Fill past the point where eviction has to run, so the chain is deep.
        for i in 0..300 {
            let key = format!("pre{i}");
            cache
                .set(key.as_bytes(), &value, ttl)
                .expect("pre-flush set");
        }

        Cache::flush(&cache);

        // The same workload must succeed again. Failing here means the layer
        // kept organization state pointing at freed segments.
        for i in 0..300 {
            let key = format!("post{i}");
            cache
                .set(key.as_bytes(), &value, ttl)
                .unwrap_or_else(|e| panic!("set {i} after flush failed: {e:?}"));
        }

        assert!(cache.contains(b"post299"));
    }

    #[test]
    fn test_metrics_structure() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        // Write some items
        for i in 0..10 {
            let key = format!("key_{}", i);
            cache.set(key.as_bytes(), b"value", ttl).unwrap();
        }

        let metrics = cache.metrics();
        assert_eq!(metrics.layers.len(), 1);

        let layer = &metrics.layers[0];
        assert_eq!(layer.layer_id, 0);
        assert!(layer.pool.total_segments > 0);
    }

    #[test]
    fn internal_stats_reports_resident_items_within_inserted_bound() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        let num_items = 20;
        for i in 0..num_items {
            let key = format!("resident_{i}");
            cache.set(key.as_bytes(), b"v", ttl).unwrap();
        }

        let stats = cache
            .internal_stats()
            .expect("internal_stats should be Some for segcache");

        assert!(
            stats.resident_items > 0,
            "expected resident_items > 0 after inserting {num_items} items, got {}",
            stats.resident_items
        );
        assert!(
            stats.resident_items <= num_items as u64,
            "expected resident_items <= {num_items} inserted items, got {}",
            stats.resident_items
        );
    }

    #[test]
    fn test_multiple_operations() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        // Set multiple items
        for i in 0..100 {
            let key = format!("key_{}", i);
            let value = format!("value_{}", i);
            cache.set(key.as_bytes(), value.as_bytes(), ttl).unwrap();
        }

        // Verify all items exist
        for i in 0..100 {
            let key = format!("key_{}", i);
            let value = format!("value_{}", i);
            assert!(cache.contains(key.as_bytes()));
            assert_eq!(cache.get(key.as_bytes()), Some(value.into_bytes()));
        }

        // Delete some items
        for i in 0..50 {
            let key = format!("key_{}", i);
            assert!(cache.delete(key.as_bytes()));
        }

        // Verify deletions
        for i in 0..50 {
            let key = format!("key_{}", i);
            assert!(!cache.contains(key.as_bytes()));
        }

        // Remaining items should still exist
        for i in 50..100 {
            let key = format!("key_{}", i);
            assert!(cache.contains(key.as_bytes()));
        }
    }

    /// A write of one new key, named for messages.
    type Write = (&'static str, fn(&SegCache, &[u8], &[u8]) -> CacheResult<()>);

    fn set_for_an_hour(cache: &SegCache, key: &[u8], value: &[u8]) -> CacheResult<()> {
        Cache::set(cache, key, value, Some(Duration::from_secs(3600)))
    }

    fn add_for_an_hour(cache: &SegCache, key: &[u8], value: &[u8]) -> CacheResult<()> {
        Cache::add(cache, key, value, Some(Duration::from_secs(3600)))
    }

    fn stream_for_an_hour(cache: &SegCache, key: &[u8], value: &[u8]) -> CacheResult<()> {
        let mut reservation =
            Cache::begin_segment_set(cache, key, value.len(), Some(Duration::from_secs(3600)))?;
        reservation.value_mut().copy_from_slice(value);
        Cache::commit_segment_set(cache, &mut reservation)
    }

    /// The writes of a new key, for the tests that write only absent keys.
    const WRITES: [Write; 3] = [
        ("set", set_for_an_hour),
        ("add", add_for_an_hour),
        ("streamed set", stream_for_an_hour),
    ];

    /// Writes `range` of distinct keys of 8 bytes with 100-byte values,
    /// asserting every write is accepted.
    fn write_distinct(cache: &SegCache, range: std::ops::Range<u32>, (name, write): Write) {
        let value = [0x5Au8; 100];
        for i in range {
            let key = format!("k{i:07}");
            write(cache, key.as_bytes(), &value)
                .unwrap_or_else(|e| panic!("{name} of key {i} refused: {e}"));
        }
    }

    /// How many of `range`'s keys are readable.
    fn readable_range(cache: &SegCache, range: std::ops::Range<u32>) -> u64 {
        range
            .filter(|i| cache.contains(format!("k{i:07}").as_bytes()))
            .count() as u64
    }

    /// A hashtable far smaller than the heap: 2^8 buckets of 8 slots
    /// (2,048 entries) over an 8 MiB heap that holds about 70,000 of these
    /// items.
    fn small_table_cache(policy: EvictionPolicy) -> SegCache {
        SegCacheBuilder::new()
            .heap_size(8 * 1024 * 1024)
            .segment_size(512 * 1024)
            .hashtable_power(8)
            .eviction_policy(policy)
            .build()
            .expect("cache")
    }

    const SMALL_TABLE_SLOTS: u32 = (1 << 8) * 8;

    /// Asserts that at least 85% of the last 5% of a table's worth of keys
    /// written, the last `SMALL_TABLE_SLOTS / 20` (102) of `writes`, are
    /// readable.
    ///
    /// An entry survives about one table's worth of later writes on average,
    /// so nearly all of them are present. How many varies with the hash
    /// seed, which is random per cache. Over 2,550 counts from 170 release
    /// runs of the two tests that call this (CRUCIBLE-202), 93 to 102 were
    /// readable, most often 100:
    ///
    /// | readable | 93 | 94 | 95 | 96 | 97  | 98  | 99  | 100 | 101 | 102 |
    /// |----------|----|----|----|----|-----|-----|-----|-----|-----|-----|
    /// | times    | 3  | 7  | 19 | 43 | 144 | 367 | 554 | 630 | 579 | 204 |
    ///
    /// The bound was 90% (92), and one CI run found 91. 85% (87) is six
    /// under the lowest count seen. Without pass 5 of the insert the writes
    /// are refused (which `write_distinct` asserts against), and with the
    /// refusals ignored none of the last keys is readable. With a pass 5
    /// that evicts the newest entry of the candidate buckets instead of the
    /// coldest, 900 counts read 63 to 84, most often 73, so the bound fails
    /// every one of them; a bound of 75% (77) would pass 152 of them.
    fn assert_recent_keys_readable(cache: &SegCache, writes: u32, label: &str) {
        let recent = SMALL_TABLE_SLOTS / 20;
        let found = readable_range(cache, writes - recent..writes);
        assert!(
            found * 100 >= u64::from(recent) * 85,
            "{label}: {found} of the last {recent} keys readable"
        );
    }

    /// With every slot of a key's candidate buckets taken, a write evicts
    /// the coldest entry there instead of being refused. Writing ten times
    /// the slot count leaves the recent keys readable and every resident
    /// item indexed.
    ///
    /// Without pass 5 of the insert, every write that finds its candidate
    /// buckets full returns `HashTableFull`, and the item it wrote stays in
    /// its segment, deleted.
    #[test]
    fn a_full_hashtable_evicts_rather_than_refusing_writes() {
        for write in WRITES {
            let name = write.0;
            let cache = small_table_cache(EvictionPolicy::default());
            let writes = 10 * SMALL_TABLE_SLOTS;
            write_distinct(&cache, 0..writes, write);

            let stats = Cache::internal_stats(&cache).expect("stats");
            assert_eq!(stats.evictions, 0, "{name}: the heap never filled");
            assert!(
                stats.hashtable_evictions >= u64::from(writes - SMALL_TABLE_SLOTS),
                "{name}: writes past the table's size evict entries: {}",
                stats.hashtable_evictions
            );

            assert_recent_keys_readable(&cache, writes, name);

            // No item is live without an entry, and none is indexed twice.
            let indexed = readable_range(&cache, 0..writes);
            assert_eq!(cache.inner.resident_items(), indexed, "{name}");
            assert_eq!(
                indexed + stats.hashtable_evictions,
                u64::from(writes),
                "{name}: every write is either indexed or was evicted from the table"
            );
            for i in 0..writes {
                cache.delete(format!("k{i:07}").as_bytes());
            }
            assert_eq!(cache.inner.resident_items(), 0, "{name}: live items leaked");
        }
    }

    /// Past the point where the heap fills, new keys are still accepted,
    /// and segment eviction removes segments whose items the hashtable had
    /// already evicted: almost no live item is lost to it.
    ///
    /// Without pass 5 of the insert, refused writes fill the heap with
    /// deleted items and segment eviction then discards live items to make
    /// room for more refused writes.
    #[test]
    fn a_full_hashtable_keeps_accepting_writes_after_the_heap_fills() {
        let policies = [
            EvictionPolicy::default(),
            EvictionPolicy::Fifo,
            EvictionPolicy::Random,
            EvictionPolicy::Merge(MergeConfig::default()),
        ];
        for (policy, write) in policies
            .into_iter()
            .flat_map(|policy| WRITES.map(|write| (policy.clone(), write)))
        {
            let label = format!("{policy:?} {}", write.0);
            let cache = small_table_cache(policy);
            // Key and value bytes alone pass twice the heap.
            let writes = 200_000;
            assert!(writes as usize * (8 + 100) > 2 * 8 * 1024 * 1024);
            write_distinct(&cache, 0..writes, write);

            // Measured when this test was written: zero segment evictions
            // for all four policies. Each evicted item is marked deleted
            // through `TtlLayer::mark_deleted`, which tries to free its
            // segment once the segment is sealed and holds no live item.
            // Not asserted; the bound on lost live items below holds either
            // way.
            let stats = Cache::internal_stats(&cache).expect("stats");

            assert_recent_keys_readable(&cache, writes, &label);

            let indexed = readable_range(&cache, 0..writes);
            assert_eq!(cache.inner.resident_items(), indexed, "{label}");

            // Every write is indexed, evicted from the table, or lost to
            // segment eviction while still live.
            //
            // Neither bound below varies by chance: over 2,040 counts from
            // 170 release runs (CRUCIBLE-202), every one found 0 live items
            // lost and all 2,048 slots indexed. Both fail when a pass-5
            // eviction also unlinks the other entries it scans (1,280 to
            // 1,457 indexed, some 186,000 lost). The bound on lost items
            // also fails without pass 5 (with the refusals ignored, they
            // count as lost) and, under `Random`, when evicted items never
            // free their segment, so segment eviction discards live ones
            // (about 5,900).
            let lost_live = u64::from(writes) - indexed - stats.hashtable_evictions;
            assert!(
                lost_live * 100 <= u64::from(SMALL_TABLE_SLOTS),
                "{label}: segment eviction discarded {lost_live} live items"
            );
            assert!(
                indexed * 10 >= u64::from(SMALL_TABLE_SLOTS) * 9,
                "{label}: the table stays full: {indexed} entries"
            );
        }
    }

    /// A new working set displaces an old one that is no longer read, once
    /// the hashtable is full.
    ///
    /// The old set fills the table and is read until its entries reach a
    /// high frequency. The new set, half a table, is then read in rounds,
    /// each miss written again as a client of a cache would. Every eviction
    /// in pass 5 lowers the frequency of the entries it scanned, so the old
    /// entries fall to the new ones' level and are evicted in turn.
    ///
    /// Without that decay the old entries keep their slots, and the new
    /// keys evict one another. The hasher is seeded per cache, so placement
    /// differs between runs; over 20 runs each, the last round read 43 to
    /// 72 of the 1,024 new keys without decay and all 1,024 with it. With
    /// 30 old reads and 50 rounds, 9 of 30 runs without decay read all
    /// 1,024, because new keys that survived long enough out-read the old
    /// ones; hence 100 and 20.
    #[test]
    fn a_new_working_set_displaces_an_old_one_in_a_full_hashtable() {
        let cache = small_table_cache(EvictionPolicy::default());
        let value = [0x5Au8; 100];
        let old = 0..SMALL_TABLE_SLOTS;
        write_distinct(&cache, old.clone(), WRITES[0]);
        for _ in 0..100 {
            for i in old.clone() {
                let _ = cache.get(format!("k{i:07}").as_bytes());
            }
        }

        let new = 1_000_000..1_000_000 + SMALL_TABLE_SLOTS / 2;
        let mut hits = 0;
        for _ in 0..20 {
            hits = 0;
            for i in new.clone() {
                let key = format!("k{i:07}");
                if cache.get(key.as_bytes()).is_some() {
                    hits += 1;
                } else {
                    set_for_an_hour(&cache, key.as_bytes(), &value).expect("set");
                }
            }
        }
        let old_left = readable_range(&cache, old);
        assert!(
            hits * 10 >= new.len() * 9,
            "{hits} of {} new keys read in the last round; {old_left} old keys left",
            new.len()
        );
        // The old keys keep only the slots the new set does not need.
        assert!(
            old_left + hits as u64 <= u64::from(SMALL_TABLE_SLOTS),
            "{old_left} old keys left beside {hits} new ones"
        );
    }

    /// Concurrent writers into a full hashtable, with reads and deletes of
    /// their recent keys, leave every live item indexed and nothing live
    /// once every indexed key is deleted.
    #[test]
    fn concurrent_writes_into_a_full_hashtable_leak_nothing() {
        const SLOTS: u32 = SMALL_TABLE_SLOTS;
        for (name, write) in WRITES {
            let cache = small_table_cache(EvictionPolicy::default());
            let writers = 4u32;
            let per_writer = 5 * SLOTS / writers;
            std::thread::scope(|scope| {
                for w in 0..writers {
                    let cache = &cache;
                    scope.spawn(move || {
                        let value = [0x5Au8; 100];
                        for i in 0..per_writer {
                            let key = format!("k{:07}", w * per_writer + i);
                            write(cache, key.as_bytes(), &value)
                                .unwrap_or_else(|e| panic!("{name} refused: {e:?}"));
                            // Read and delete recent keys, so evictions race
                            // reads that pin the item and deletes that unlink
                            // it.
                            if i >= 8 {
                                let old = format!("k{:07}", w * per_writer + i - 8);
                                let _ = cache.get(old.as_bytes());
                                if i % 5 == 0 {
                                    cache.delete(old.as_bytes());
                                }
                            }
                        }
                    });
                }
            });

            let written = writers * per_writer;
            let indexed = readable_range(&cache, 0..written);
            assert_eq!(cache.inner.resident_items(), indexed, "{name}");
            for i in 0..written {
                cache.delete(format!("k{i:07}").as_bytes());
            }
            assert_eq!(cache.inner.resident_items(), 0, "{name}: live items leaked");
        }
    }

    /// One run of four writers on a 2^16-bucket table, each reading and
    /// deleting its recent keys, so DELETEs compact segments that other
    /// writers are still writing to. Returns the number of keys that were
    /// stored, not deleted, and cannot be read, and the number of segments
    /// evicted.
    fn writes_and_deletes_on_a_large_table() -> (u64, u64) {
        // About 1.3 MB of items. An 8 MiB heap of 16 segments evicts now and
        // then, because each writer that finds a segment full allocates its
        // own replacement; 32 MiB does not.
        let cache = SegCacheBuilder::new()
            .heap_size(32 * 1024 * 1024)
            .segment_size(512 * 1024)
            .hashtable_power(16)
            .build()
            .expect("cache");
        const WRITERS: u32 = 4;
        const PER_WRITER: u32 = 2560;
        // Key `i` of a writer is deleted when the writer reaches `i + 8`,
        // unless `i + 8` is a multiple of 5. Four keys in five are deleted,
        // so sealed segments are sparse enough to compact.
        let deleted = |i: u32| i + 8 < PER_WRITER && !(i + 8).is_multiple_of(5);
        let stored: Vec<Vec<bool>> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..WRITERS)
                .map(|w| {
                    let cache = &cache;
                    scope.spawn(move || {
                        let value = [0x5Au8; 100];
                        let mut stored = vec![false; PER_WRITER as usize];
                        for i in 0..PER_WRITER {
                            let key = format!("k{:07}", w * PER_WRITER + i);
                            stored[i as usize] = cache
                                .set(key.as_bytes(), &value, Duration::from_secs(3600))
                                .is_ok();
                            if i >= 8 {
                                let old = format!("k{:07}", w * PER_WRITER + i - 8);
                                let _ = cache.get(old.as_bytes());
                                if !i.is_multiple_of(5) {
                                    cache.delete(old.as_bytes());
                                }
                            }
                        }
                        stored
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let mut lost = 0;
        for (w, stored) in stored.iter().enumerate() {
            for i in 0..PER_WRITER {
                let key = format!("k{:07}", w as u32 * PER_WRITER + i);
                if stored[i as usize] && !deleted(i) && !cache.contains(key.as_bytes()) {
                    lost += 1;
                }
            }
        }
        let evicted = cache
            .inner
            .stats()
            .evictions
            .load(std::sync::atomic::Ordering::Relaxed);
        (lost, evicted)
    }

    /// Concurrent writes and deletes on a table where nothing is evicted
    /// neither panic nor lose a stored key.
    ///
    /// The DELETEs compact segments while SETs are between reserving space in
    /// them and indexing the item. The window is narrow, so one run rarely
    /// meets it; set `CRUCIBLE_STRESS_RUNS` to repeat it.
    #[test]
    fn concurrent_writes_and_deletes_lose_no_key() {
        let runs: u32 = std::env::var("CRUCIBLE_STRESS_RUNS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(1);
        let (mut panicked, mut lossy, mut lost, mut evicting) = (0u32, 0u32, 0u64, 0u32);
        for _ in 0..runs {
            match std::panic::catch_unwind(writes_and_deletes_on_a_large_table) {
                Ok((n, evicted)) => {
                    if n > 0 {
                        lossy += 1;
                        lost += n;
                    }
                    if evicted > 0 {
                        evicting += 1;
                    }
                }
                Err(_) => panicked += 1,
            }
        }
        eprintln!("{runs} runs: {panicked} panicked, {lossy} lost {lost} keys, {evicting} evicted");
        assert_eq!(
            evicting, 0,
            "a run evicted, so its losses are not this test's"
        );
        assert_eq!((panicked, lossy), (0, 0), "{runs} runs, {lost} keys lost");
    }
}
