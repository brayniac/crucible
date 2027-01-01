//! TieredCache - orchestrating cache with multiple layers.
//!
//! [`TieredCache`] manages a hierarchy of cache layers, providing:
//! - Unified write path (writes go to Layer 0, or to Layer 1 while Layer
//!   0's segments are held)
//! - Ghost-aware insertion (preserves frequency for re-inserted keys)
//! - Synchronous eviction when space is needed
//! - Layer-based read with proper frequency tracking

use crate::cache_trait::CacheInternalStats;
use crate::cas::CasToken;
use crate::config::LayerConfig;
use crate::disk::{DiskLayer, FilePool, IoUringDiskLayer, IoUringPool};
use crate::error::{CacheError, CacheResult};
use crate::hashtable::{Hashtable, KeyVerifier, Verdict};
use crate::item::ItemGuard;
use crate::item_location::ItemLocation;
use crate::layer::{EvictResult, FifoLayer, Layer, TtlLayer};
use crate::location::Location;
use crate::memory_pool::MemoryPool;
use crate::pool::RamPool;
use crate::segment::{Segment, SegmentKeyVerify};
use crate::slice_segment::SliceSegment;
use crate::state::State;
use crate::sync::{AtomicU64, Ordering, fence};
use std::sync::Arc;
use std::time::Duration;

/// How many times a layer-0 write that failed with `OutOfMemory` makes space
/// again and retries. See `TieredCache::write_layer0_pinned`.
const WRITE_RETRIES: usize = 3;

/// How many times [`TieredCache::write_layer1_pinned`] makes space in layer 1
/// for one write before failing it with `OutOfMemory`.
///
/// More than [`WRITE_RETRIES`]: these writes are the ones layer 0 could not
/// take, and with several writers in the fallback at once an eviction
/// attempt often finds its candidates taken by another. Measured with 4
/// readers holding a small queue of 6 and 8 writers, 3 attempts failed
/// about half of all SETs.
const LAYER1_WRITE_ATTEMPTS: usize = 64;

/// How many times [`TieredCache::write_layer1_pinned`] yields, for one write,
/// to another thread's eviction of layer 1 without counting an attempt.
///
/// A backstop: each wait lasts while some eviction is in flight, and every
/// eviction ends, but new ones can start as old ones end. The evictions
/// waited for include those that find nothing. So when readers hold nearly
/// every segment of the cache, two or more writers use up their waits on each
/// other, and a SET that must fail holds its thread for all of them: tens of
/// milliseconds, or hundreds on a loaded machine. Measured with 8 writers and
/// 4 or 6 readers holding a small queue of 6: with 256 waits, up to 64 of
/// 80,000 SETs failed; with 4096, none with 4 held and at most 12 with 6.
const LAYER1_WRITE_WAITS: usize = 4096;

/// Counts a running operation in `counter` until dropped.
struct InFlight<'a>(&'a AtomicU64);

impl<'a> InFlight<'a> {
    fn enter(counter: &'a AtomicU64) -> Self {
        counter.fetch_add(1, Ordering::AcqRel);
        Self(counter)
    }
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Cache layer type enumeration.
///
/// Since the Layer trait has GAT (not object-safe), we use an enum
/// to support multiple layer types in the cache hierarchy.
pub enum CacheLayer {
    /// FIFO-organized layer (for S3FIFO admission queue).
    Fifo(FifoLayer),
    /// TTL bucket-organized layer (for main cache storage).
    Ttl(TtlLayer),
    /// Disk-backed layer (for extended capacity beyond RAM, mmap-based).
    Disk(DiskLayer),
    /// io_uring disk-backed layer (for extended capacity beyond RAM).
    IoUringDisk(IoUringDiskLayer),
}

/// Dispatches a method call to the inner layer for all CacheLayer variants.
macro_rules! dispatch {
    ($self:expr, $method:ident ( $($arg:expr),* $(,)? )) => {
        match $self {
            CacheLayer::Fifo(layer) => layer.$method($($arg),*),
            CacheLayer::Ttl(layer) => layer.$method($($arg),*),
            CacheLayer::Disk(layer) => layer.$method($($arg),*),
            CacheLayer::IoUringDisk(layer) => layer.$method($($arg),*),
        }
    };
}

impl CacheLayer {
    /// Get the layer's configuration.
    pub fn config(&self) -> &LayerConfig {
        dispatch!(self, config())
    }

    /// Set this layer's demotion target.
    pub fn set_next_layer(&mut self, layer_id: crate::config::LayerId) {
        match self {
            CacheLayer::Fifo(l) => l.set_next_layer(layer_id),
            CacheLayer::Ttl(l) => l.set_next_layer(layer_id),
            CacheLayer::Disk(l) => l.set_next_layer(layer_id),
            CacheLayer::IoUringDisk(l) => l.set_next_layer(layer_id),
        }
    }

    /// Get the layer ID.
    pub fn layer_id(&self) -> u8 {
        dispatch!(self, layer_id())
    }

    /// Get the location layout of this layer's pool.
    ///
    /// A location naming this layer's pool must be decoded with it: pools with
    /// different segment sizes or alignment factors split the bits differently.
    pub fn layout(&self) -> &crate::location_layout::LocationLayout {
        match self {
            CacheLayer::Fifo(layer) => layer.pool().layout(),
            CacheLayer::Ttl(layer) => layer.pool().layout(),
            CacheLayer::Disk(layer) => layer.pool().layout(),
            CacheLayer::IoUringDisk(layer) => layer.pool().layout(),
        }
    }

    /// Write an item to this layer.
    pub fn write_item(
        &self,
        key: &[u8],
        value: &[u8],
        optional: &[u8],
        ttl: Duration,
    ) -> CacheResult<ItemLocation> {
        dispatch!(self, write_item(key, value, optional, ttl))
    }

    /// Write an item to this layer, keeping the write's reference on its
    /// segment. See [`Layer::write_item_pinned`].
    pub fn write_item_pinned(
        &self,
        key: &[u8],
        value: &[u8],
        optional: &[u8],
        ttl: Duration,
    ) -> CacheResult<(ItemLocation, Option<crate::cache_trait::ValueRef>)> {
        dispatch!(self, write_item_pinned(key, value, optional, ttl))
    }

    /// Get an item from this layer and call the provided function with it.
    ///
    /// Returns the result of the function, or None if item not found.
    pub fn with_item<F, R>(&self, location: ItemLocation, key: &[u8], f: F) -> Option<R>
    where
        F: FnOnce(&dyn ItemGuard<'_>) -> R,
    {
        match self {
            CacheLayer::Fifo(layer) => layer.get_item(location, key).map(|guard| f(&guard)),
            CacheLayer::Ttl(layer) => layer.get_item(location, key).map(|guard| f(&guard)),
            CacheLayer::Disk(layer) => layer.get_item(location, key).map(|guard| f(&guard)),
            CacheLayer::IoUringDisk(layer) => layer.get_item(location, key).map(|guard| f(&guard)),
        }
    }

    /// Get value bytes from this layer (convenience method).
    pub fn get_value(&self, location: ItemLocation, key: &[u8]) -> Option<Vec<u8>> {
        self.with_item(location, key, |guard| guard.value().to_vec())
    }

    /// Get raw value reference pointers for zero-copy scatter-gather I/O.
    ///
    /// Returns the raw components needed to construct a `ValueRef`:
    /// - `ref_count_ptr`: Pointer to segment's ref_count (already incremented)
    /// - `value_ptr`: Pointer to value bytes in segment memory
    /// - `value_len`: Length of the value
    /// - `metadata_ptr`: Pointer to segment's packed metadata
    /// - `free_queue_ptr`: Pointer to pool's free queue
    /// - `segment_id`: Segment ID for free queue return
    ///
    /// Returns `None` if the item is not found or not accessible.
    /// Note: For disk layers, this returns pointers to mmap'd memory.
    pub fn get_value_ref_raw(
        &self,
        location: ItemLocation,
        key: &[u8],
    ) -> Option<crate::slice_segment::ValueRefRaw> {
        // Helper: shared logic for layers backed by SliceSegment pools.
        macro_rules! value_ref_from_pool {
            ($layer:expr) => {{
                let pool = $layer.pool();
                if location.pool_id() != pool.pool_id() {
                    return None;
                }
                let (_, segment_id, incarnation, offset) = location.unpack(pool.layout());
                let segment = pool.get(segment_id)?;
                let state = segment.state();
                // Condemned: hashtable entries are gone, so this location is
                // stale and the answer is a miss (#127).
                if !state.is_readable() || state.is_condemned() {
                    return None;
                }
                #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
                crate::segment::interpose::fire(crate::segment::interpose::GET_BEFORE_PIN);
                // Pinned at the location's incarnation, the key checked under
                // the pin (CRUCIBLE-129).
                segment.get_value_ref_raw(offset, key, incarnation).ok()
            }};
        }

        match self {
            CacheLayer::Fifo(layer) => value_ref_from_pool!(layer),
            CacheLayer::Ttl(layer) => value_ref_from_pool!(layer),
            CacheLayer::Disk(layer) => value_ref_from_pool!(layer),
            // io_uring disk layer doesn't support direct value ref for committed
            // segments; use read_from_buffer instead.
            CacheLayer::IoUringDisk(_) => None,
        }
    }

    /// Mark an item as deleted.
    pub fn mark_deleted(&self, location: ItemLocation) {
        dispatch!(self, mark_deleted(location))
    }

    /// Mark an item as deleted and attempt segment compaction.
    ///
    /// This is like `mark_deleted` but additionally attempts to compact the
    /// segment with its predecessor when the deletion creates enough free space.
    pub fn mark_deleted_and_compact<H: Hashtable>(
        &self,
        location: ItemLocation,
        hashtable: &H,
    ) -> bool {
        dispatch!(self, mark_deleted_and_compact(location, hashtable))
    }

    /// Mark an item deleted and free its segment if that emptied it.
    pub fn mark_deleted_and_free_empty(&self, location: ItemLocation) {
        dispatch!(self, mark_deleted_and_free_empty(location))
    }

    /// Get the remaining TTL for an item.
    pub fn item_ttl(&self, location: ItemLocation) -> Option<Duration> {
        dispatch!(self, item_ttl(location))
    }

    /// When an item expires.
    pub fn item_expiry(&self, location: ItemLocation) -> Option<crate::KeyExpiry> {
        dispatch!(self, item_expiry(location))
    }

    /// Try to evict a segment from this layer.
    pub fn evict<H: Hashtable>(&self, hashtable: &H) -> bool {
        dispatch!(self, evict(hashtable))
    }

    /// Whether an eviction pass on this layer could detach a segment right
    /// now. Advisory: a concurrent push or pop can change the answer before
    /// the pass runs, so a `true` is a hint, not a promise.
    ///
    /// A FIFO layer answers from its chain: with one segment or none, `pop`
    /// refuses (the tail stays Live), and held segments it already condemned
    /// are gone from the chain, so nothing an evictor does here can free
    /// more. Every other layer answers `true`; their eviction strategies
    /// weigh candidates themselves.
    pub fn can_evict(&self) -> bool {
        match self {
            CacheLayer::Fifo(layer) => layer.chain().segment_count() > 1,
            _ => true,
        }
    }

    /// Try to evict a segment with a demotion callback.
    ///
    /// For items that should be demoted, the callback is called with the item data
    /// to allow writing to a lower layer (e.g., disk).
    pub fn evict_with_demoter<H, F>(&self, hashtable: &H, demoter: F) -> bool
    where
        H: Hashtable,
        F: FnMut(&[u8], &[u8], &[u8], Duration, Location),
    {
        dispatch!(self, evict_with_demoter(hashtable, demoter))
    }

    /// Whether a write into this layer was refused for want of a segment
    /// since a sole segment was last evicted. A FIFO layer, which has no TTL
    /// buckets, returns `false`. See [`TtlLayer::write_refused`].
    pub fn write_refused(&self) -> bool {
        match self {
            CacheLayer::Fifo(_) => false,
            CacheLayer::Ttl(layer) => layer.write_refused(),
            CacheLayer::Disk(layer) => layer.write_refused(),
            CacheLayer::IoUringDisk(layer) => layer.write_refused(),
        }
    }

    /// Evict a segment that is its TTL bucket's only one. Only a TTL layer
    /// has buckets; every other layer returns `false`. See [`TtlLayer::evict_sole_segment`].
    pub fn evict_sole_segment<H: Hashtable>(&self, hashtable: &H) -> bool {
        match self {
            CacheLayer::Ttl(layer) => layer.evict_sole_segment(hashtable),
            _ => false,
        }
    }

    /// As [`Self::evict_sole_segment`], passing items whose fate is `Demote`
    /// to `demoter`.
    pub fn evict_sole_segment_with_demoter<H, F>(&self, hashtable: &H, demoter: F) -> bool
    where
        H: Hashtable,
        F: FnMut(&[u8], &[u8], &[u8], Duration, Location),
    {
        match self {
            CacheLayer::Ttl(layer) => layer.evict_sole_segment_with_demoter(hashtable, demoter),
            _ => false,
        }
    }

    /// Whether an item with these lengths fits in the `Live` tail it would be
    /// written to: its TTL bucket's in a TTL layer, the chain's in a FIFO
    /// layer. A disk layer returns `false`. See
    /// [`TtlLayer::write_segment_has_room`].
    pub fn write_segment_has_room(
        &self,
        ttl: Duration,
        key_len: usize,
        value_len: usize,
        optional_len: usize,
    ) -> bool {
        match self {
            CacheLayer::Ttl(layer) => {
                layer.write_segment_has_room(ttl, key_len, value_len, optional_len)
            }
            CacheLayer::Fifo(layer) => {
                layer.write_segment_has_room(key_len, value_len, optional_len)
            }
            _ => false,
        }
    }

    /// Try to evict without blocking on ref_count.
    pub fn evict_nonblocking<H: Hashtable>(&self, hashtable: &H) -> EvictResult {
        match self {
            CacheLayer::Fifo(layer) => layer.evict_nonblocking(hashtable),
            CacheLayer::Ttl(layer) => layer.evict_nonblocking(hashtable),
            // Disk layers: fall back to regular evict (disk segments rarely have readers)
            CacheLayer::Disk(layer) => {
                if layer.evict(hashtable) {
                    EvictResult::Freed
                } else {
                    EvictResult::NoCandidate
                }
            }
            CacheLayer::IoUringDisk(layer) => {
                if layer.evict(hashtable) {
                    EvictResult::Freed
                } else {
                    EvictResult::NoCandidate
                }
            }
        }
    }

    /// Try to evict without blocking, with demotion callback.
    pub fn evict_nonblocking_with_demoter<H, F>(&self, hashtable: &H, demoter: F) -> EvictResult
    where
        H: Hashtable,
        F: FnMut(&[u8], &[u8], &[u8], Duration, Location),
    {
        match self {
            CacheLayer::Fifo(layer) => layer.evict_nonblocking_with_demoter(hashtable, demoter),
            CacheLayer::Ttl(layer) => layer.evict_nonblocking_with_demoter(hashtable, demoter),
            CacheLayer::Disk(layer) => {
                if layer.evict_with_demoter(hashtable, demoter) {
                    EvictResult::Freed
                } else {
                    EvictResult::NoCandidate
                }
            }
            CacheLayer::IoUringDisk(layer) => {
                if layer.evict_with_demoter(hashtable, demoter) {
                    EvictResult::Freed
                } else {
                    EvictResult::NoCandidate
                }
            }
        }
    }

    /// Emergency eviction: find any segment with ref_count == 0 to free.
    pub fn emergency_evict<H: Hashtable>(&self, hashtable: &H) -> bool {
        match self {
            CacheLayer::Fifo(layer) => layer.try_emergency_evict(hashtable),
            CacheLayer::Ttl(layer) => layer.try_emergency_evict(hashtable),
            // Disk layers don't support emergency eviction
            CacheLayer::Disk(_) | CacheLayer::IoUringDisk(_) => false,
        }
    }

    /// Try to expire segments in this layer.
    pub fn expire<H: Hashtable>(&self, hashtable: &H) -> usize {
        dispatch!(self, expire(hashtable))
    }

    /// Get the number of free segments.
    pub fn free_segment_count(&self) -> usize {
        dispatch!(self, free_segment_count())
    }

    /// Merge passes of this layer in flight on other threads that each free
    /// a segment when they end. Zero for a layer that does not merge, or
    /// whose passes may free none (`MergeConfig::CLOCK`).
    pub(crate) fn merges_in_flight(&self) -> usize {
        match self {
            CacheLayer::Ttl(layer) => layer.freeing_merges_in_flight(),
            _ => 0,
        }
    }

    /// Wait for one of this layer's merge passes in flight to end, within
    /// the write's budget; see [`TtlLayer::await_merge_pass`].
    pub(crate) fn await_merge_pass(&self) -> bool {
        match self {
            CacheLayer::Ttl(layer) => layer.await_merge_pass(),
            _ => false,
        }
    }

    /// Get the total number of segments.
    pub fn total_segment_count(&self) -> usize {
        dispatch!(self, total_segment_count())
    }

    /// Get the number of segments in use.
    pub fn used_segment_count(&self) -> usize {
        dispatch!(self, used_segment_count())
    }

    /// Get a segment from this layer's pool by segment ID (RAM layers only).
    ///
    /// For disk layers, use `disk_pool()` instead.
    /// Returns `None` for disk layers.
    pub fn get_segment(&self, segment_id: u32) -> Option<&SliceSegment<'static>> {
        match self {
            CacheLayer::Fifo(layer) => layer.pool().get(segment_id),
            CacheLayer::Ttl(layer) => layer.pool().get(segment_id),
            CacheLayer::Disk(_) | CacheLayer::IoUringDisk(_) => None,
        }
    }

    /// The state of segment `segment_id` in this layer's pool and then its
    /// incarnation, loaded in that order, in every kind of layer.
    pub fn segment_state_and_incarnation(&self, segment_id: u32) -> Option<(State, u8)> {
        fn read<S: Segment>(segment: &S) -> (State, u8) {
            let state = segment.state();
            (state, segment.incarnation())
        }
        match self {
            CacheLayer::Fifo(layer) => layer.pool().get(segment_id).map(read),
            CacheLayer::Ttl(layer) => layer.pool().get(segment_id).map(read),
            CacheLayer::Disk(layer) => layer.pool().get(segment_id).map(read),
            CacheLayer::IoUringDisk(layer) => layer.pool().get(segment_id).map(read),
        }
    }

    /// The generation of segment `segment_id` in this layer's pool, for a
    /// CAS token. Every tier's segments bump it each time they are reserved
    /// again, so a token taken before a segment was evicted and reused does
    /// not match an item written after.
    pub fn segment_generation(&self, segment_id: u32) -> Option<u16> {
        match self {
            CacheLayer::Fifo(layer) => layer.pool().get(segment_id).map(|s| s.generation()),
            CacheLayer::Ttl(layer) => layer.pool().get(segment_id).map(|s| s.generation()),
            CacheLayer::Disk(layer) => layer.pool().get(segment_id).map(|s| s.generation()),
            CacheLayer::IoUringDisk(layer) => layer.pool().get(segment_id).map(|s| s.generation()),
        }
    }

    /// Get the memory pool for this layer (RAM layers only).
    ///
    /// # Panics
    ///
    /// Panics if called on a disk layer. Use `disk_pool()` instead.
    pub fn pool(&self) -> &MemoryPool {
        match self {
            CacheLayer::Fifo(layer) => layer.pool(),
            CacheLayer::Ttl(layer) => layer.pool(),
            CacheLayer::Disk(_) | CacheLayer::IoUringDisk(_) => {
                panic!("Cannot get MemoryPool from disk layer; use disk_pool()")
            }
        }
    }

    /// Get the disk pool for this layer (disk layers only).
    ///
    /// Returns `None` for RAM layers and IoUringDisk layers.
    pub fn disk_pool(&self) -> Option<&FilePool> {
        match self {
            CacheLayer::Fifo(_) | CacheLayer::Ttl(_) | CacheLayer::IoUringDisk(_) => None,
            CacheLayer::Disk(layer) => Some(layer.pool()),
        }
    }

    /// Get the io_uring disk pool for this layer.
    ///
    /// Returns `None` for RAM layers and mmap disk layers.
    pub fn io_uring_disk_pool(&self) -> Option<&IoUringPool> {
        match self {
            CacheLayer::IoUringDisk(layer) => Some(layer.pool()),
            _ => None,
        }
    }

    /// Check if this is a disk layer.
    pub fn is_disk(&self) -> bool {
        matches!(self, CacheLayer::Disk(_) | CacheLayer::IoUringDisk(_))
    }

    /// Get the pool ID for this layer.
    pub fn pool_id(&self) -> u8 {
        match self {
            CacheLayer::Fifo(layer) => layer.pool().pool_id(),
            CacheLayer::Ttl(layer) => layer.pool().pool_id(),
            CacheLayer::Disk(layer) => layer.pool().pool_id(),
            CacheLayer::IoUringDisk(layer) => layer.pool().pool_id(),
        }
    }

    /// Refuse an item that an empty segment of this layer cannot hold.
    pub fn check_item_fits(
        &self,
        key_len: usize,
        value_len: usize,
        optional_len: usize,
    ) -> CacheResult<()> {
        dispatch!(self, check_item_fits(key_len, value_len, optional_len))
    }

    /// Begin a two-phase write operation for zero-copy receive.
    pub fn begin_write_item(
        &self,
        key: &[u8],
        value_len: usize,
        optional: &[u8],
        ttl: Duration,
    ) -> CacheResult<(ItemLocation, *mut u8, u32, crate::cache_trait::ValueRef)> {
        dispatch!(self, begin_write_item(key, value_len, optional, ttl))
    }

    /// The state of the segment holding `location`, or `None` if the
    /// location is not in this layer's pool.
    pub fn segment_state(&self, location: ItemLocation) -> Option<State> {
        macro_rules! state_in_pool {
            ($layer:expr) => {{
                let pool = $layer.pool();
                if location.pool_id() != pool.pool_id() {
                    return None;
                }
                Some(pool.get(location.segment_id(pool.layout()))?.state())
            }};
        }
        match self {
            CacheLayer::Fifo(layer) => state_in_pool!(layer),
            CacheLayer::Ttl(layer) => state_in_pool!(layer),
            CacheLayer::Disk(layer) => state_in_pool!(layer),
            CacheLayer::IoUringDisk(layer) => state_in_pool!(layer),
        }
    }

    /// Finalize a two-phase write operation.
    pub fn finalize_write_item(&self, location: ItemLocation, item_size: u32) {
        dispatch!(self, finalize_write_item(location, item_size))
    }

    /// Cancel a two-phase write operation.
    pub fn cancel_write_item(&self, location: ItemLocation) {
        dispatch!(self, cancel_write_item(location))
    }

    /// Reset this layer to its freshly built state.
    ///
    /// Backs [`TieredCache::reset`]. This is the whole layer, not just its
    /// pool: chains and bucket lists are cleared, cached write segments are
    /// dropped, any pending disk flush is discarded, and only then is every
    /// segment returned to the free queue.
    ///
    /// This was once `reset_all_segments`, which reset the pool alone. That
    /// left each layer's organization state naming segments the pool had just
    /// recycled, so the next write's chain link failed -- surfacing as
    /// `OutOfMemory` with every segment free. Anything added here must reset
    /// the layer completely; a partial reset reproduces that bug.
    ///
    /// # Preconditions
    ///
    /// Only valid when no concurrent operation is touching the layer, and only
    /// after the hashtable has been cleared.
    pub fn reset(&self) {
        match self {
            CacheLayer::Fifo(layer) => layer.reset(),
            CacheLayer::Ttl(layer) => layer.reset(),
            CacheLayer::Disk(layer) => layer.reset(),
            CacheLayer::IoUringDisk(layer) => layer.reset(),
        }
    }
}

/// What one [`TieredCache::maintain`] call did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MaintenanceOutcome {
    /// Segments reclaimed by expiry.
    pub expired_segments: usize,
    /// Whether free space was short, so an eviction pass ran.
    pub evicted: bool,
}

/// Atomic counters for cache-internal events (demotions, evictions).
pub struct CacheStats {
    /// Items demoted from one layer to another.
    pub demotions: AtomicU64,
    /// Segments evicted entirely (items discarded).
    pub evictions: AtomicU64,
    /// Items that failed to demote (staging pool exhausted, discarded instead).
    pub demotion_failures: AtomicU64,
    /// Segments reclaimed by expiry rather than eviction.
    ///
    /// The distinction the whole TTL-bucket design exists for: an expired
    /// segment is reclaimed whole, costing nothing and destroying nothing
    /// live, while an eviction pass copies survivors and discards the rest.
    /// A cache doing the first needs less of the second, so reporting only
    /// evictions makes a working expiry look like good luck.
    pub expirations: AtomicU64,

    /// Compaction passes that actually ran.
    ///
    /// `try_compact_segment` declines far more often than it fires: it
    /// needs a sealed predecessor whose combined live set fits in 90% of
    /// one segment. A cache can therefore be configured for compaction,
    /// report nothing unusual, and never compact once -- which is
    /// indistinguishable from compaction running and not helping unless
    /// this is counted.
    pub compactions: AtomicU64,
    /// Duration of eviction passes. See [`CacheInternalStats::eviction_latency`].
    pub eviction_latency: crate::latency::LatencyHistogram,
    /// See [`CacheInternalStats::disk_hits`].
    pub disk_hits: AtomicU64,
    /// See [`CacheInternalStats::demoted_bytes`].
    pub demoted_bytes: AtomicU64,
    /// See [`CacheInternalStats::background_eviction_passes`].
    pub background_eviction_passes: AtomicU64,
    /// See [`CacheInternalStats::hashtable_evictions`].
    pub hashtable_evictions: AtomicU64,
    /// See [`CacheInternalStats::admission_bypasses`].
    pub admission_bypasses: AtomicU64,
}

impl CacheStats {
    /// Create a new zeroed stats instance.
    pub fn new() -> Self {
        Self {
            demotions: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
            demotion_failures: AtomicU64::new(0),
            compactions: AtomicU64::new(0),
            expirations: AtomicU64::new(0),
            eviction_latency: crate::latency::LatencyHistogram::new(),
            disk_hits: AtomicU64::new(0),
            demoted_bytes: AtomicU64::new(0),
            background_eviction_passes: AtomicU64::new(0),
            hashtable_evictions: AtomicU64::new(0),
            admission_bypasses: AtomicU64::new(0),
        }
    }

    /// Snapshot the current values as a `CacheInternalStats`.
    ///
    /// `CacheStats` holds only atomic counters and has no access to the
    /// layers, so it cannot report `resident_items` (a gauge over live
    /// segments, not a counter) -- callers with layer access (e.g.
    /// `SegCache::internal_stats`) must fill that field in themselves via
    /// `TieredCache::resident_items()`.
    pub fn snapshot(&self) -> CacheInternalStats {
        CacheInternalStats {
            demotions: self.demotions.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            demotion_failures: self.demotion_failures.load(Ordering::Relaxed),
            compactions: self.compactions.load(Ordering::Relaxed),
            expirations: self.expirations.load(Ordering::Relaxed),
            eviction_latency: self.eviction_latency.snapshot(),
            disk_hits: self.disk_hits.load(Ordering::Relaxed),
            demoted_bytes: self.demoted_bytes.load(Ordering::Relaxed),
            background_eviction_passes: self.background_eviction_passes.load(Ordering::Relaxed),
            hashtable_evictions: self.hashtable_evictions.load(Ordering::Relaxed),
            admission_bypasses: self.admission_bypasses.load(Ordering::Relaxed),
            ..Default::default()
        }
    }
}

impl Default for CacheStats {
    fn default() -> Self {
        Self::new()
    }
}

/// A tiered cache with multiple layers and a shared hashtable.
///
/// # Architecture
///
/// ```text
/// +------------------+
/// |    Hashtable     |  <- Key -> (Location, Frequency)
/// +--------+---------+
///          |
///          v
/// +------------------+
/// |     Layer 0      |  <- Admission queue (FIFO, per-item TTL)
/// | (FifoLayer/RAM)  |
/// +--------+---------+
///          | evict (demote hot items)
///          v
/// +------------------+
/// |     Layer 1      |  <- Main cache (TTL buckets, segment-level TTL)
/// | (TtlLayer/RAM)   |
/// +--------+---------+
///          | evict
///          v
/// +------------------+
/// |     Layer 2      |  <- (Optional) Disk tier
/// | (TtlLayer/Disk)  |
/// +------------------+
/// ```
///
/// # Write Path
///
/// 1. Writes go to Layer 0
/// 2. If Layer 0 is full, evict a segment (demoting hot items to Layer 1)
/// 3. If Layer 0 has no segment to free or to write into, because its
///    segments are held by readers or streamed SETs, write to Layer 1
/// 4. Insert into hashtable, preserving ghost frequency if present
///
/// # Read Path
///
/// 1. Look up key in hashtable to get location
/// 2. Read from the appropriate layer based on location's pool_id
/// 3. Increment frequency counter
pub struct TieredCache<H: Hashtable> {
    /// Shared hashtable for all layers.
    hashtable: Arc<H>,

    /// Cache layers (index 0 is the admission layer).
    layers: Vec<CacheLayer>,

    /// Pre-computed pool_id -> layer index mapping for O(1) lookup.
    /// Index is pool_id (0-3), value is index into layers vec.
    pool_map: [Option<usize>; 4],

    /// Minimum free segments in Layer 0 before eviction.
    eviction_threshold: usize,

    /// Maximum eviction attempts per write.
    max_eviction_attempts: usize,

    /// What an overwrite does with the superseded copy's bytes.
    overwrite_reclaim: crate::config::OverwriteReclaim,

    /// Serialises ADDs of one key around their hashtable insert; see
    /// [`crate::KeyLocks`].
    add_locks: crate::KeyLocks,
    /// Where a read-modify-write whose own write evicted the item it read
    /// meets a DELETE or a flush; see `own_eviction`.
    fallbacks: crate::own_eviction::Fallbacks,

    /// Atomic counters for demotion and eviction events.
    stats: CacheStats,

    /// Evictions of layer 1 running now. See [`Self::write_layer1_pinned`].
    layer1_evictions: AtomicU64,
}

impl<H: Hashtable> TieredCache<H> {
    /// Create a new tiered cache builder.
    pub fn builder(hashtable: Arc<H>) -> TieredCacheBuilder<H> {
        TieredCacheBuilder::new(hashtable)
    }

    /// Get the hashtable.
    pub fn hashtable(&self) -> &Arc<H> {
        &self.hashtable
    }

    /// Get the cache stats (demotions, evictions).
    pub fn stats(&self) -> &CacheStats {
        &self.stats
    }

    /// Get the number of layers.
    pub fn layer_count(&self) -> usize {
        self.layers.len()
    }

    /// Get a layer by index.
    pub fn layer(&self, index: usize) -> Option<&CacheLayer> {
        self.layers.get(index)
    }

    /// Get mutable access to a layer by index.
    pub fn layer_mut(&mut self, index: usize) -> Option<&mut CacheLayer> {
        self.layers.get_mut(index)
    }

    /// Sum live item counts across every segment of every layer.
    ///
    /// Segment IDs within a layer's pool are 0-based (see
    /// `MemoryPool::get`, which indexes `segments` directly by `id as
    /// usize`), so this iterates `0..total_segment_count()`. Disk layers
    /// have no addressable `SliceSegment` (`CacheLayer::get_segment` always
    /// returns `None` for them), so they contribute nothing here and this
    /// counts RAM-resident items only.
    ///
    /// This is a gauge, not a counter: it is read without pinning against
    /// concurrent writers/evictors, so a segment can be double- or
    /// under-counted mid-transition. See [`CacheInternalStats::resident_items`]
    /// for why an approximate figure is still worth reporting.
    pub fn resident_items(&self) -> u64 {
        let mut total = 0u64;
        for layer in &self.layers {
            for segment_id in 0..layer.total_segment_count() as u32 {
                if let Some(segment) = layer.get_segment(segment_id)
                    && !Self::is_freed(segment)
                {
                    total += segment.live_items() as u64;
                }
            }
        }
        total
    }

    /// Whether a segment is sitting in the free queue.
    ///
    /// A freed segment keeps its `live_items` and `live_bytes` until it is
    /// reserved again -- `try_reserve` zeroes them, `try_release` does not --
    /// so a walk over every addressable segment counts contents that were
    /// correctly evicted. About two segments' worth at any moment, which is
    /// 1.6% of residency on a 128-segment cache and 25.6% on a 16-segment
    /// one.
    ///
    /// Filtered here rather than zeroed at release, because zeroing after
    /// the release CAS races a concurrent `try_reserve` that has already
    /// reset the counters and begun appending, and zeroing before it would
    /// clear a segment whose CAS then fails. A free segment holds nothing
    /// by definition, so declining to count it is correct without any new
    /// ordering requirement.
    fn is_freed(segment: &SliceSegment<'_>) -> bool {
        segment.state() == crate::state::State::Free
    }

    /// Live item bytes and the segment bytes they sit in, across RAM layers.
    ///
    /// Returns `(live_bytes, written_bytes, capacity_bytes)` over RAM layers.
    ///
    /// Three numbers rather than one, because "why does this engine hold
    /// fewer items in the same heap" has two different answers that a single
    /// ratio cannot separate:
    ///
    /// - `written / capacity` is how full the segments are. Low means the
    ///   bytes are sitting there unused -- a packing problem.
    /// - `live / written` is how much of what was written is still live.
    ///   Low means the segments are full of superseded or expired items that
    ///   nothing has reclaimed -- a reclamation problem.
    ///
    /// Dividing heap size by resident items conflates those with a third
    /// possibility, that the policy simply retained fewer items on purpose,
    /// and the three have different fixes.
    ///
    /// A gauge, read without pinning exactly as `resident_items` is, so the
    /// same caveat about mid-transition segments applies.
    pub fn resident_bytes(&self) -> (u64, u64, u64) {
        let mut live = 0u64;
        let mut written = 0u64;
        let mut capacity = 0u64;
        for layer in &self.layers {
            for segment_id in 0..layer.total_segment_count() as u32 {
                if let Some(segment) = layer.get_segment(segment_id)
                    && !Self::is_freed(segment)
                {
                    live += segment.live_bytes() as u64;
                    written += segment.write_offset() as u64;
                    capacity += segment.capacity() as u64;
                }
            }
        }
        (live, written, capacity)
    }

    /// Per-segment live occupancy, as counts in ten deciles.
    ///
    /// Bucket `i` counts non-free RAM segments whose `live_bytes` falls in
    /// `[i*10%, (i+1)*10%)` of segment capacity; a completely full segment
    /// lands in bucket 9.
    ///
    /// The cache-wide `live / capacity` ratio cannot answer whether
    /// compaction is reachable, because compaction is a decision about
    /// *pairs* of adjacent segments, not about the mean.
    /// `TtlLayer::try_compact_segment` merges two sealed segments into one
    /// spare only when their combined live bytes fit in 90% of a single
    /// segment -- an average occupancy of 45% across the pair. A cache
    /// sitting at 76% live overall can still hold a compactable tail, or
    /// none at all, and the mean does not distinguish those.
    ///
    /// `live_bytes` is charged the full `item_stride`, so each count already
    /// includes header and alignment overhead rather than just payload.
    ///
    /// A gauge, read without pinning exactly as [`resident_bytes`] is.
    ///
    /// [`resident_bytes`]: Self::resident_bytes
    pub fn segment_occupancy(&self) -> [u64; 10] {
        let mut deciles = [0u64; 10];
        for layer in &self.layers {
            for segment_id in 0..layer.total_segment_count() as u32 {
                if let Some(segment) = layer.get_segment(segment_id)
                    && !Self::is_freed(segment)
                {
                    let capacity = segment.capacity();
                    if capacity == 0 {
                        continue;
                    }
                    let live = segment.live_bytes() as usize;
                    let decile = (live * 10 / capacity).min(9);
                    deciles[decile] += 1;
                }
            }
        }
        deciles
    }

    /// Sum of free segments across RAM layers only.
    ///
    /// Skips disk-backed layers the same way `resident_items` does (see its
    /// doc comment): a disk tier's fill dynamic is a different question from
    /// "did the in-memory cache reach capacity", which is what
    /// [`crate::cache_trait::CacheInternalStats::free_segments`] and
    /// [`total_segments`](crate::cache_trait::CacheInternalStats::total_segments)
    /// exist to answer.
    pub fn ram_free_segment_count(&self) -> u64 {
        self.layers
            .iter()
            .filter(|layer| !layer.is_disk())
            .map(|layer| layer.free_segment_count() as u64)
            .sum()
    }

    /// Sum of total segments across RAM layers only. See
    /// [`ram_free_segment_count`](Self::ram_free_segment_count) for why disk
    /// layers are excluded.
    pub fn ram_total_segment_count(&self) -> u64 {
        self.layers
            .iter()
            .filter(|layer| !layer.is_disk())
            .map(|layer| layer.total_segment_count() as u64)
            .sum()
    }

    /// Store an item in the cache.
    ///
    /// The item is written to Layer 0 (admission queue), or to Layer 1 when
    /// Layer 0's segments are held (see `write_layer0_pinned`). If space is
    /// needed, segments are evicted first.
    ///
    /// # Ghost Handling
    ///
    /// If a ghost entry exists for this key, its frequency is preserved
    /// when inserting. This implements "second chance" semantics where
    /// recently-evicted items get a higher initial frequency.
    pub fn set(&self, key: &[u8], value: &[u8], optional: &[u8], ttl: Duration) -> CacheResult<()> {
        self.set_at(key, value, optional, ttl).map(|_| ())
    }

    /// [`Self::set`], returning where the item was published.
    fn set_at(
        &self,
        key: &[u8],
        value: &[u8],
        optional: &[u8],
        ttl: Duration,
    ) -> CacheResult<Location> {
        if let Some(e) = crate::key_memo::refusal() {
            return Err(e);
        }

        // Ensure we have space in Layer 0
        // Write to Layer 0
        // `pin` is held until the entry is published, which keeps a
        // compaction or merge pass from relocating the segment's items before
        // the entry exists (see `Layer::write_item_pinned`).
        let (layer, location, pin) = self.write_layer0_pinned(key, value, optional, ttl)?;

        #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
        crate::segment::interpose::fire(crate::segment::interpose::SET_BEFORE_PUBLISH);

        // Create key verifier for hashtable operations
        let verifier = self.create_key_verifier();

        // Insert into hashtable (preserves ghost frequency if present)
        let inserted = self
            .hashtable
            .insert(key, location.to_location(), &verifier);
        match inserted {
            Ok(displaced) => {
                let condemned = self.unpublish_if_condemned(layer, key, location);
                drop(pin);
                self.retire_displaced(key, &displaced);
                if condemned {
                    return self.set_at(key, value, optional, ttl);
                }
            }
            Err(e) => {
                drop(pin);
                // Not indexed: `KeyUnresolved`, or another `Hashtable`
                // implementation's `HashTableFull`. `MultiChoiceHashtable`
                // evicts rather than refusing.
                layer.mark_deleted(location);
                return Err(e);
            }
        }

        Ok(location.to_location())
    }

    /// After a write published `key` at `location`, with the segment's
    /// append pin (if its layer gives one) still held: whether an evictor
    /// took the segment before the publish. If so the entry is unlinked here
    /// and the item deleted, and the caller must write the item again.
    ///
    /// Ordinary eviction takes a `Sealed` segment whatever its append pins
    /// (a streamed receive can hold one for as long as its value takes to
    /// arrive), so a writer whose segment another writer sealed can publish
    /// after the evictor's sweep passed its item. The evictor publishes its
    /// state change, fences, then reads the hashtable; this side publishes
    /// the entry, fences, then reads the state. So either the sweep saw the
    /// entry, or this load sees the state change, or a later one: a caller
    /// without a pin (the disk layers give none; both RAM layers do; the
    /// demoter writing into a disk tier is one) could see
    /// the segment freed and reused meanwhile, which the incarnation shows.
    /// State and incarnation share one word, so the incarnation, loaded
    /// second, is at least as new as the state. As in
    /// [`Self::commit_segment_set`].
    fn unpublish_if_condemned(
        &self,
        layer: &CacheLayer,
        key: &[u8],
        location: ItemLocation,
    ) -> bool {
        fence(Ordering::SeqCst);
        let (_, segment_id, incarnation, _) = location.unpack(layer.layout());
        let Some((state, current_incarnation)) = layer.segment_state_and_incarnation(segment_id)
        else {
            return false;
        };
        let current = current_incarnation == incarnation;
        if (current && matches!(state, State::Live | State::Sealed))
            || !self.hashtable.remove(key, location.to_location())
        {
            return false;
        }
        if current {
            // `mark_deleted` uncounts the item where a pass that backs out
            // returns the segment to service; it refuses a segment that is
            // draining, being cleared or condemned, where
            // `cancel_write_item` still sets the deleted flag (a disk tier,
            // the last, only for a segment it can still hold: its sweep
            // demotes nothing). A reused segment holds the item no longer:
            // both check the incarnation under a hold on the segment, as the
            // disk layers' writers hold none.
            #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
            crate::segment::interpose::fire(crate::segment::interpose::UNPUBLISH_BEFORE_MARK);
            layer.mark_deleted(location);
            layer.cancel_write_item(location);
        }
        true
    }

    /// [`Self::unpublish_if_condemned`] for a REPLACE or a CAS, with the
    /// entry watched: if it is unlinked, the returned [`Pending`] opens the
    /// window a DELETE or a flush must be seen in, as an own eviction's
    /// fallback does (see [`crate::own_eviction`]). Pass it to
    /// [`Self::store_again`]. `flushes_seen` is
    /// [`crate::own_eviction::Fallbacks::flushes_finished`], loaded before
    /// the command's lookup.
    ///
    /// [`Pending`]: crate::own_eviction::Pending
    fn unpublish_if_condemned_watched<'a>(
        &'a self,
        layer: &CacheLayer,
        key: &'a [u8],
        location: ItemLocation,
        flushes_seen: u64,
    ) -> (bool, Option<crate::own_eviction::Pending<'a>>) {
        let watch =
            crate::own_eviction::watch(location.to_location(), key, &self.fallbacks, flushes_seen);
        let condemned = self.unpublish_if_condemned(layer, key, location);
        (condemned, watch.end().pending)
    }

    /// Store `value` again for a REPLACE or a CAS that replaced the key but
    /// whose segment was taken before the publish
    /// ([`Self::unpublish_if_condemned_watched`] returned `true`). Returns
    /// whether the command stored, as [`Self::cas`] answers.
    ///
    /// From the unlink to the store again the key is absent. It is stored
    /// as an ADD: a write that created the key meanwhile ran after the
    /// command, and keeps its value; the command answers that it stored. A
    /// DELETE or a flush meanwhile found nothing to remove. It wins, as
    /// over an own eviction's fallback: the entry is taken out again and
    /// the command answers as one that lost to it. Stored as a SET, the
    /// value came back after the DELETE had returned, and overwrote a write
    /// made meanwhile.
    fn store_again(
        &self,
        key: &[u8],
        value: &[u8],
        optional: &[u8],
        ttl: Duration,
        pending: Option<crate::own_eviction::Pending<'_>>,
        verifier: &impl KeyVerifier,
    ) -> CacheResult<bool> {
        let published = match self.add_at(key, value, optional, ttl) {
            Ok(location) => location,
            Err(CacheError::KeyExists) => return Ok(true),
            Err(e) => return Err(e),
        };
        // `pending` counts the window's end when dropped, after the check.
        if pending.is_some_and(|pending| pending.removed_meanwhile()) {
            self.take_back(key, value, published, verifier);
            return Ok(false);
        }
        Ok(true)
    }

    /// Make space in layer 0 and write the item there, pinned as
    /// [`CacheLayer::write_item_pinned`] pins it.
    ///
    /// With several writers, another thread can take the segment
    /// `ensure_space` freed before this write reserves it. A write that then
    /// fails with `OutOfMemory` makes space again and retries, at most
    /// `WRITE_RETRIES` times.
    ///
    /// A segment is *held* while a reader's guard (a GET mid-send) or a
    /// streamed SET's reservation references it. Eviction condemns a held
    /// segment but cannot free it until the hold ends. Layer 0 keeps taking
    /// writes while two of its segments are not held, the write segment and
    /// a free one: when eviction cannot reach the free-segment target, the
    /// write still takes a free segment if there is one.
    ///
    /// When layer 0 has no free segment and nothing it could evict (see
    /// [`Self::layer0_is_held`]), or makes no space at all, the item is
    /// written to layer 1 instead ([`Self::write_layer1_pinned`]) and
    /// counted in `admission_bypasses`. Such an item skips admission
    /// filtering, ages by layer 1's strategy, and can evict items layer 1
    /// holds.
    fn write_layer0_pinned(
        &self,
        key: &[u8],
        value: &[u8],
        optional: &[u8],
        ttl: Duration,
    ) -> CacheResult<(
        &CacheLayer,
        ItemLocation,
        Option<crate::cache_trait::ValueRef>,
    )> {
        let layer = self.layers.first().ok_or(CacheError::OutOfMemory)?;
        // Held already: no eviction pass can help, and running one for every
        // write costs that write an expiry walk and a pass of rounds that
        // each find nothing.
        if self.layer0_is_held(layer, key.len(), value.len(), optional.len(), ttl) {
            layer.check_item_fits(key.len(), value.len(), optional.len())?;
            return self.write_layer1_pinned(key, value, optional, ttl);
        }
        let result = (|| {
            // Short of its free-segment target, layer 0 can still take the
            // item into a segment that is free: with two of its segments
            // unheld, the write segment and a free one, it keeps turning
            // over, and the main cache keeps only what layer 0 promotes.
            let made_space =
                match self.ensure_space_for(key.len(), value.len(), optional.len(), ttl) {
                    Err(CacheError::OutOfMemory) => false,
                    made_space => made_space.map(|()| true)?,
                };
            let mut retries = 0;
            loop {
                match layer.write_item_pinned(key, value, optional, ttl) {
                    Err(CacheError::OutOfMemory) if made_space && retries < WRITE_RETRIES => {
                        retries += 1;
                        self.ensure_space(None)?;
                    }
                    result => return result,
                }
            }
        })();
        match result {
            Ok((location, pin)) => Ok((layer, location, pin)),
            Err(CacheError::OutOfMemory) => self.write_layer1_pinned(key, value, optional, ttl),
            Err(e) => Err(e),
        }
    }

    /// Publish the item written at `location` if `key` is absent, as an
    /// ADD does, holding `pin` until the entry has settled; the second half
    /// of [`Self::add`].
    ///
    /// Returns where the item was published: `location`, or where it was
    /// written again if its segment was taken before the publish. Written
    /// again, it runs as a new ADD ([`Self::add_at`]), and answers
    /// `KeyExists` if another write created the key meanwhile.
    ///
    /// On an error the item is not indexed and is marked deleted, unless a
    /// racing write took it over.
    #[allow(clippy::too_many_arguments)]
    fn publish_if_absent(
        &self,
        layer: &CacheLayer,
        key: &[u8],
        value: &[u8],
        optional: &[u8],
        ttl: Duration,
        location: ItemLocation,
        pin: Option<crate::cache_trait::ValueRef>,
        verifier: &impl KeyVerifier,
    ) -> CacheResult<Location> {
        // Taken only around the insert, so that the presence check above and
        // the item write run without it: the insert checks for the key
        // again. Two unserialised ADDs can both return Ok with one value
        // kept; see `KeyLocks`. Dropped before any call that can return
        // `KeyUnresolved` to the caller, so a suspended ADD holds no lock
        // while its key is read from disk.
        let add_lock = self.add_locks.lock(key);

        // Insert into hashtable (ADD semantics). Every entry the ADD
        // unlinked to make room is released here whatever its result. `pin`
        // is held until the entry is published; see `set`.
        let (result, displaced) =
            self.hashtable
                .insert_if_absent_pinned(key, location.to_location(), verifier, |_| Some(()));
        drop(add_lock);
        // If the segment was taken before the publish, the entry is unlinked
        // and the ADD runs again from its check for the key; see `add_at`.
        let condemned = result.is_ok() && self.unpublish_if_condemned(layer, key, location);
        drop(pin);
        for old_location in displaced.locations() {
            self.supersede_at(old_location);
        }
        if displaced.evicted().is_some() {
            self.stats
                .hashtable_evictions
                .fetch_add(1, Ordering::Relaxed);
        }
        match result {
            Ok(()) => {
                crate::key_memo::clear_unresolved_after_publish();
                if condemned {
                    return self.add_at(key, value, optional, ttl);
                }
                Ok(location.to_location())
            }
            Err(e) => {
                // Not indexed. Unless another write unlinked the published
                // entry and retires the item itself, mark it deleted.
                if !displaced.own_taken() {
                    layer.mark_deleted(location);
                }
                Err(e)
            }
        }
    }

    /// Whether `layer` (layer 0) is held: it has no free segment, no
    /// eviction of it could free one, the item does not fit its write
    /// segment, and a RAM layer 1 can take the write instead.
    ///
    /// A FIFO layer with one segment or none in its chain and none free has
    /// its other segments condemned but still held, or being evicted by
    /// another thread. See [`CacheLayer::can_evict`].
    fn layer0_is_held(
        &self,
        layer: &CacheLayer,
        key_len: usize,
        value_len: usize,
        optional_len: usize,
        ttl: Duration,
    ) -> bool {
        !layer.can_evict()
            && layer.free_segment_count() == 0
            && self.layers.get(1).is_some_and(|layer| !layer.is_disk())
            && !layer.write_segment_has_room(ttl, key_len, value_len, optional_len)
    }

    /// Write the item to layer 1, evicting there by its own strategy when it
    /// is full. The fallback for a layer 0 that cannot make space; see
    /// [`Self::write_layer0_pinned`]. Only a RAM layer takes such writes: a
    /// disk layer 1 (a single RAM layer with a disk tier) stays
    /// demotion-only, and the write fails with `OutOfMemory`.
    ///
    /// Each failed write makes space once and tries again, at most
    /// [`LAYER1_WRITE_ATTEMPTS`] times:
    ///
    /// - a full disk tier is evicted first, so that layer 1's demotions
    ///   have somewhere to land, as [`Self::evict_until`] does;
    /// - then layer 1 is evicted by its strategy;
    /// - when that finds nothing and layer 1 has no free segment, a
    ///   segment that is its TTL bucket's only one is evicted, as
    ///   [`Self::evict_sole_segments`] does for layer 0; the write refused
    ///   just before is what allows it. Every strategy
    ///   takes only from buckets holding two or more segments, so with
    ///   items spread over as many TTL ranges as layer 1 has segments,
    ///   nothing else is evictable;
    /// - when that finds nothing either, the thread yields. With several
    ///   writers, an eviction finds nothing while other threads hold its
    ///   candidates (a merge in progress, a head another evictor took), and
    ///   the segments they free can be taken before this write retries.
    ///
    /// The wait ends after the last attempt even if no thread ever frees a
    /// segment: each attempt runs one bounded eviction or one yield.
    fn write_layer1_pinned(
        &self,
        key: &[u8],
        value: &[u8],
        optional: &[u8],
        ttl: Duration,
    ) -> CacheResult<(
        &CacheLayer,
        ItemLocation,
        Option<crate::cache_trait::ValueRef>,
    )> {
        let layer = self
            .layers
            .get(1)
            .filter(|layer| !layer.is_disk())
            .ok_or(CacheError::OutOfMemory)?;
        layer.check_item_fits(key.len(), value.len(), optional.len())?;
        let disk = self
            .layers
            .iter()
            .enumerate()
            .find(|(_, layer)| layer.is_disk());
        let mut attempts = 0;
        let mut waits: usize = 0;
        let mut expired = false;
        // Each attempt may wait for another thread's merge pass: bounded in
        // all for the write, or 64 attempts and 4,096 yields could each wait.
        let _wait_budget = crate::layer::MergeWaitBudget::begin();
        loop {
            match layer.write_item_pinned(key, value, optional, ttl) {
                Err(CacheError::OutOfMemory) if attempts < LAYER1_WRITE_ATTEMPTS => {}
                result => {
                    if result.is_ok() {
                        self.stats
                            .admission_bypasses
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    return result.map(|(location, pin)| (layer, location, pin));
                }
            }
            // Expiry first, as `ensure_space` does: it reclaims dead items
            // and discards nothing live.
            if !expired {
                expired = true;
                if self.expire() > 0 {
                    continue;
                }
            }
            if let Some((disk_idx, disk)) = disk
                && disk.free_segment_count() == 0
            {
                self.evict_from_layer(disk_idx);
            }
            if self.await_passes_in_flight(1, 0)
                || self.evict_from_layer(1)
                || layer.free_segment_count() > 0
                || self.evict_from_layer_by(1, true)
            {
                attempts += 1;
                continue;
            }
            // Nothing this thread could evict. While another thread's
            // eviction of layer 1 runs, its candidates are taken, and its end
            // frees segments: wait for it without spending an attempt.
            if waits < LAYER1_WRITE_WAITS && self.layer1_evictions.load(Ordering::Acquire) > 0 {
                waits += 1;
            } else {
                attempts += 1;
            }
            crate::sync::yield_now();
        }
    }

    /// After a write of `key` that stored its item: mark the item of each
    /// entry the write unlinked deleted. Such an entry is the one it
    /// replaced, a duplicate from a concurrent write, or another key's,
    /// evicted because the key's buckets were full. If the write met an
    /// entry whose key must be read first, record that the resolve is to be
    /// finished then; the command's reply stands.
    fn retire_displaced(&self, key: &[u8], displaced: &crate::Displaced<()>) {
        for old_location in displaced.locations() {
            self.supersede_at(old_location);
        }
        if displaced.evicted().is_some() {
            self.stats
                .hashtable_evictions
                .fetch_add(1, Ordering::Relaxed);
        }
        crate::key_memo::clear_unresolved_after_publish();
        if let Some(unresolved) = displaced.unresolved() {
            crate::key_memo::need_resolve(key, unresolved);
        }
    }

    /// Begin a two-phase SET for zero-copy receive.
    ///
    /// Reserves space in segment memory and returns a `SegmentReservation`
    /// with a mutable pointer to the value area. The caller writes the value
    /// directly to segment memory, then calls `commit_segment_set` to finalize.
    ///
    /// # Zero-Copy Receive Flow
    ///
    /// ```ignore
    /// // 1. Reserve segment space
    /// let mut reservation = cache.begin_segment_set(key, value_len, ttl)?;
    ///
    /// // 2. Receive value directly into segment memory
    /// socket.recv_exact(reservation.value_mut())?;
    ///
    /// // 3. Commit to finalize and update hashtable
    /// cache.commit_segment_set(&mut reservation)?;
    /// ```
    ///
    /// # Cancellation
    ///
    /// The reserved item is written deleted and stays deleted unless the
    /// reservation is committed, so dropping it (e.g., connection closed
    /// during receive) leaves nothing to clean up, unless a commit returned
    /// `KeyUnresolved`: that commit published the item, so cancel the
    /// reservation with [`Self::cancel_segment_set`] rather than dropping
    /// it. The reservation holds a reference on its segment until it is
    /// dropped.
    ///
    /// Returns `Unsupported` when a Layer 0 that cannot reuse a reserved
    /// segment until the reservation ends has too few segments left to keep
    /// evicting, and when Layer 0 cannot make space for the reservation at
    /// all; receive the value into a buffer and call [`Self::set`].
    pub fn begin_segment_set(
        &self,
        key: &[u8],
        value_len: usize,
        ttl: Duration,
    ) -> CacheResult<crate::SegmentReservation> {
        // A layer 0 that cannot make space (its segments held; see
        // `write_layer0_pinned`) answers as `begin_write_item` answers a pin
        // it must refuse: `Unsupported`, so the caller receives the value
        // into its own buffer and calls `set`, which can write to layer 1.
        // A reservation is made in layer 0 only.
        let held = |e| match e {
            CacheError::OutOfMemory => CacheError::Unsupported,
            e => e,
        };

        // Ensure we have space in Layer 0
        self.ensure_space_for(key.len(), value_len, 0, ttl)
            .map_err(held)?;

        // Reserve space in Layer 0, retrying as `write_layer0_pinned` does.
        let layer = self.layers.first().ok_or(CacheError::Unsupported)?;
        let mut retries = 0;
        let (location, value_ptr, item_size, pin) = loop {
            match layer.begin_write_item(key, value_len, &[], ttl) {
                Err(CacheError::OutOfMemory) if retries < WRITE_RETRIES => {
                    retries += 1;
                    self.ensure_space(None).map_err(held)?;
                }
                result => break result.map_err(held)?,
            }
        };

        // SAFETY: `pin` holds a reference on the segment, which keeps
        // `value_ptr..value_ptr + value_len` in it until the reservation is
        // dropped.
        Ok(unsafe {
            crate::SegmentReservation::new(
                location,
                value_ptr,
                value_len,
                key.to_vec(),
                ttl,
                item_size,
                pin,
            )
        })
    }

    /// Commit a two-phase SET operation.
    ///
    /// Finalizes the segment write and inserts the item into the hashtable.
    ///
    /// Returns `KeyUnresolved(location)` with nothing indexed when an
    /// existing entry's key must be read from disk first; record it in the
    /// installed [`crate::KeyMemo`] and call this again with the same
    /// reservation, or cancel it with [`Self::cancel_segment_set`].
    pub fn commit_segment_set(
        &self,
        reservation: &mut crate::SegmentReservation,
    ) -> CacheResult<()> {
        if let Some(e) = crate::key_memo::refusal() {
            return Err(e);
        }
        if reservation.is_set_fallback() {
            // A commit that found the segment evicted, and whose `set`
            // returned `KeyUnresolved`: retry the `set`.
            let value = reservation.value().to_vec();
            return self.set(reservation.key(), &value, &[], reservation.ttl());
        }
        let location = reservation.location();
        let item_size = reservation.item_size();

        // Publish the item (clear the deleted flag it was written with) and
        // count it, once: a commit that returned `KeyUnresolved` is retried
        // with the item already published.
        let layer = self.layers.first().ok_or(CacheError::OutOfMemory)?;
        if !reservation.is_finalized() {
            layer.finalize_write_item(location, item_size);
            reservation.mark_finalized();
        }

        // Create key verifier for hashtable operations
        let verifier = self.create_key_verifier();

        // Insert into hashtable (preserves ghost frequency if present)
        match self
            .hashtable
            .insert(reservation.key(), location.to_location(), &verifier)
        {
            Ok(displaced) => {
                self.retire_displaced(reservation.key(), &displaced);
            }
            // Nothing was indexed; the caller retries with the reservation
            // once the key is read, or cancels it.
            Err(e @ CacheError::KeyUnresolved(_)) => return Err(e),
            Err(e) => {
                // Not indexed: another `Hashtable` implementation's
                // `HashTableFull`. `MultiChoiceHashtable` evicts rather than
                // refusing.
                layer.mark_deleted(location);
                return Err(e);
            }
        }
        reservation.mark_committed();

        // The receive can outlast the segment's time in the layer. If an
        // evictor took the segment, its sweep may have run before the
        // insert above and left this entry behind, in a segment that will be
        // freed. The evictor publishes its state change, fences, then reads
        // item flags and the hashtable; this side publishes the item and the
        // entry, fences, then reads the state. So either the sweep saw the
        // entry, or this load sees the state change.
        fence(Ordering::SeqCst);
        let state = layer.segment_state(location);
        if !matches!(state, Some(State::Live | State::Sealed))
            && self
                .hashtable
                .remove(reservation.key(), location.to_location())
        {
            // The sweep did not take the entry. Write the item again from
            // the reserved bytes, which the reservation's pin keeps valid.
            // `mark_deleted` uncounts the item where a pass that backs out
            // returns the segment to service; it refuses a segment that is
            // draining, being cleared or condemned, where
            // `cancel_write_item` still sets the deleted flag.
            layer.mark_deleted(location);
            layer.cancel_write_item(location);
            reservation.mark_set_fallback();
            let value = reservation.value().to_vec();
            return self.set(reservation.key(), &value, &[], reservation.ttl());
        }

        Ok(())
    }

    /// Cancel a two-phase SET operation.
    ///
    /// Sets the deleted flag on the reserved item, which it was written with
    /// already, and drops the reservation. If a commit returned
    /// `KeyUnresolved`, the item was published and counted, and is uncounted
    /// here too. Called when a receive operation fails (e.g., connection
    /// closed during value receive), or instead of retrying such a commit.
    pub fn cancel_segment_set(&self, reservation: crate::SegmentReservation) {
        if reservation.is_committed() {
            return;
        }

        if let Some(layer) = self.layers.first() {
            if reservation.is_finalized() {
                // Published and counted by a commit that returned
                // `KeyUnresolved`. `mark_deleted` uncounts it, but refuses a
                // segment that is draining or being cleared; there the
                // flag is set below and the clear resets the counts.
                layer.mark_deleted(reservation.location());
            }
            layer.cancel_write_item(reservation.location());
        }
    }

    /// Store an item only if the key doesn't exist (ADD semantics).
    ///
    /// Returns error if key already exists.
    pub fn add(&self, key: &[u8], value: &[u8], optional: &[u8], ttl: Duration) -> CacheResult<()> {
        self.add_at(key, value, optional, ttl).map(|_| ())
    }

    /// [`Self::add`], returning where the item was published.
    ///
    /// An ADD whose segment an evictor took before the publish unlinks its
    /// entry and runs again from here, as a SET does. Between the unlink and
    /// the next insert the key is absent, and another write can create it:
    /// the ADD then answers `KeyExists`, ordered after that write. It was
    /// written again as a SET, which stored over the other write: two ADDs
    /// of an absent key both answered `Ok`, and two INCRs both answered 1.
    ///
    /// The ADD lock is dropped before the run again (see
    /// [`Self::publish_if_absent`]), so one thread never takes it twice. Each
    /// run again follows an eviction of the segment the ADD wrote to, as for
    /// a SET.
    fn add_at(
        &self,
        key: &[u8],
        value: &[u8],
        optional: &[u8],
        ttl: Duration,
    ) -> CacheResult<Location> {
        if let Some(e) = crate::key_memo::refusal() {
            return Err(e);
        }

        // Check if key exists first. An expired entry is still indexed, so it
        // is retired here rather than counted as the key existing.
        let verifier = self.create_key_verifier();
        let present = self.hashtable.contains(key, &verifier);
        if let Some(e) = self.unresolved(&verifier) {
            return Err(e);
        }
        if present && !self.remove_if_expired(key) {
            return Err(CacheError::KeyExists);
        }
        if let Some(e) = crate::key_memo::refusal() {
            return Err(e);
        }

        // Ensure we have space in Layer 0
        // Write to Layer 0
        let (layer, location, pin) = self.write_layer0_pinned(key, value, optional, ttl)?;
        #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
        crate::segment::interpose::fire(crate::segment::interpose::SET_BEFORE_PUBLISH);

        self.publish_if_absent(layer, key, value, optional, ttl, location, pin, &verifier)
    }

    /// Update an existing item (REPLACE semantics).
    ///
    /// Returns error if key doesn't exist. On a full cache the write makes
    /// space first, and can evict the item the lookup found: the key is
    /// then stored if it is still absent, as an ADD, and a DELETE or a
    /// flush meanwhile still wins (see the `own_eviction` module).
    pub fn replace(
        &self,
        key: &[u8],
        value: &[u8],
        optional: &[u8],
        ttl: Duration,
    ) -> CacheResult<()> {
        if let Some(e) = crate::key_memo::refusal() {
            return Err(e);
        }
        // Before the lookup, for the fallback and `store_again`; see
        // `own_eviction`.
        let flushes_seen = self.fallbacks.flushes_finished();
        let verifier = self.create_key_verifier();

        // Check if key exists. An expired entry is still indexed, and storing
        // over it would bring the key back.
        let present = self.hashtable.locate(key, &verifier);
        if let Some(e) = self.unresolved(&verifier) {
            return Err(e);
        }
        let Some(read_location) = present else {
            return Err(CacheError::KeyNotFound);
        };
        if self.remove_if_expired(key) {
            return Err(CacheError::KeyNotFound);
        }
        if let Some(e) = crate::key_memo::refusal() {
            return Err(e);
        }
        #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
        crate::segment::interpose::fire(crate::segment::interpose::CAS_BEFORE_WRITE);

        // Write to Layer 0. On a full cache the write evicts, and the watch
        // tells whether that eviction took the item found; see
        // `own_eviction`. A move of it needs nothing: the update below
        // replaces whatever entry the key has.
        let watch = crate::own_eviction::watch(read_location, key, &self.fallbacks, flushes_seen);
        let written = self.write_layer0_pinned(key, value, optional, ttl);
        let ended = watch.end();
        let (layer, location, pin) = written?;
        #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
        crate::segment::interpose::fire(crate::segment::interpose::SET_BEFORE_PUBLISH);

        // Update in hashtable. `pin` is held until the entry is published;
        // see `set`.
        let updated = self
            .hashtable
            .update_if_present(key, location.to_location(), &verifier);
        // Eviction leaves the entries of a flushed io_uring segment, whose
        // keys it cannot read, and the update above declines them. If this
        // write's own eviction left the entry of the item found, swap it, as
        // `cas` does: that succeeds only if the entry still names the item.
        // Not after another thread's eviction: nothing would then tell of a
        // DELETE that declined the entry too.
        let found_at = ended.location.unwrap_or(read_location);
        let updated = match updated {
            Err(CacheError::KeyNotFound)
                if !ended.taken
                    && ended.held
                    && self
                        .hashtable
                        .cas_location(key, found_at, location.to_location(), true) =>
            {
                let mut displaced = self
                    .hashtable
                    .settle(key, location.to_location(), &verifier);
                displaced.push(found_at, ());
                Ok(displaced)
            }
            updated => updated,
        };
        match updated {
            Ok(displaced) => {
                // If this replaced the item found, a DELETE may have declined
                // its entry while this write's eviction held the segment, and
                // wins. Otherwise another write created the key again since,
                // and this replaced that: the window is closed.
                // Nor can a DELETE have declined it if the eviction took
                // another segment of the item's tier.
                let window = ended
                    .pending
                    .filter(|_| ended.held && displaced.locations().any(|at| at == found_at));
                // The key was replaced; if the segment was taken before the
                // publish, it is stored again; see `store_again`.
                let (condemned, pending) =
                    self.unpublish_if_condemned_watched(layer, key, location, flushes_seen);
                drop(pin);
                self.retire_displaced(key, &displaced);
                if window.as_ref().is_some_and(|w| w.removed_meanwhile()) {
                    if !condemned {
                        self.take_back(key, value, location.to_location(), &verifier);
                    }
                    return Err(CacheError::KeyNotFound);
                }
                if condemned {
                    return match self.store_again(key, value, optional, ttl, pending, &verifier) {
                        Ok(true) => Ok(()),
                        Ok(false) => Err(CacheError::KeyNotFound),
                        Err(e) => Err(e),
                    };
                }
                Ok(())
            }
            Err(CacheError::KeyNotFound) if ended.taken => {
                // Making room for the new item evicted the item found, and
                // nothing created the key since: no other client removed
                // it. Without this the REPLACE answered that the key was
                // absent and the key was gone. Store as an ADD, as `cas`
                // does: a write that created the key since keeps its value,
                // and the REPLACE, ordered before it, answers that it
                // stored.
                let pending = ended
                    .pending
                    .expect("the hashtable announces an unlink before it");
                let published = match self
                    .publish_if_absent(layer, key, value, optional, ttl, location, pin, &verifier)
                {
                    Ok(location) => location,
                    Err(CacheError::KeyExists) => return Ok(()),
                    Err(e) => return Err(e),
                };
                #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
                crate::segment::interpose::fire(crate::segment::interpose::CAS_AFTER_FALLBACK);
                // A DELETE or a flush that found the key absent between the
                // eviction and the ADD wins: the entry is taken out again,
                // and the REPLACE answers as one that ran after it.
                if pending.removed_meanwhile() {
                    self.take_back(key, value, published, &verifier);
                    return Err(CacheError::KeyNotFound);
                }
                Ok(())
            }
            Err(e) => {
                drop(pin);
                layer.mark_deleted(location);
                Err(e)
            }
        }
    }

    /// Get an item from the cache.
    ///
    /// Returns the value as a `Vec<u8>`, or None if not found.
    /// This increments the item's frequency counter.
    pub fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        if crate::key_memo::unresolved_location().is_some() {
            return None;
        }
        let verifier = self.create_key_verifier();

        // Lookup in hashtable
        let (location, _freq) = self.hashtable.lookup(key, &verifier)?;
        let item_loc = ItemLocation::from_location(location);

        // Find the layer containing this item
        let layer_idx = self.layer_for_pool(item_loc.pool_id())?;
        let layer = self.read_layer(layer_idx)?;

        // Get value from layer
        layer.get_value(item_loc, key)
    }

    /// Get an item with full details via callback.
    ///
    /// Calls the provided function with access to the item guard,
    /// allowing access to key, value, and optional data.
    pub fn with_item<F, R>(&self, key: &[u8], f: F) -> Option<R>
    where
        F: FnOnce(&dyn ItemGuard<'_>) -> R,
    {
        if crate::key_memo::unresolved_location().is_some() {
            return None;
        }
        let verifier = self.create_key_verifier();

        // Lookup in hashtable
        let (location, _freq) = self.hashtable.lookup(key, &verifier)?;
        let item_loc = ItemLocation::from_location(location);

        // Find the layer containing this item
        let layer_idx = self.layer_for_pool(item_loc.pool_id())?;
        let layer = self.read_layer(layer_idx)?;

        // Call function with item
        layer.with_item(item_loc, key, f)
    }

    /// Get a zero-copy reference to a cached value.
    ///
    /// Returns a [`crate::ValueRef`] that holds a reference to the value directly
    /// in cache memory. The segment's ref_count is incremented to prevent
    /// eviction while the reference is held.
    ///
    /// This is the most efficient way to read values for scatter-gather I/O.
    pub fn get_value_ref(&self, key: &[u8]) -> Option<crate::cache_trait::ValueRef> {
        if crate::key_memo::unresolved_location().is_some() {
            return None;
        }
        let verifier = self.create_key_verifier();

        // Lookup in hashtable
        let (location, _freq) = self.hashtable.lookup(key, &verifier)?;
        let item_loc = ItemLocation::from_location(location);

        // Find the layer containing this item
        let layer_idx = self.layer_for_pool(item_loc.pool_id())?;
        let layer = self.read_layer(layer_idx)?;

        // Get raw pointers from layer
        let (ref_count_ptr, value_ptr, value_len, metadata_ptr, free_queue_ptr, segment_id) =
            layer.get_value_ref_raw(item_loc, key)?;

        // Safety: The layer's get_value_ref_raw has incremented ref_count and
        // validated that the pointers are valid. ValueRef will decrement ref_count on drop.
        Some(unsafe {
            crate::cache_trait::ValueRef::new(
                ref_count_ptr,
                value_ptr,
                value_len,
                metadata_ptr,
                free_queue_ptr,
                segment_id,
            )
        })
    }

    /// Look up a key, returning either an immediate hit or disk read params.
    ///
    /// For items in RAM (or in a disk segment's write buffer), returns
    /// [`crate::cache_trait::LookupResult::Hit`] with a zero-copy `ValueRef`.
    /// For items on committed disk segments, returns
    /// [`crate::cache_trait::LookupResult::DiskRead`] with parameters for
    /// submitting an io_uring read.
    /// Returns [`crate::cache_trait::LookupResult::Miss`] if not found.
    pub fn lookup(&self, key: &[u8]) -> crate::cache_trait::LookupResult {
        use crate::cache_trait::LookupResult;

        if crate::key_memo::unresolved_location().is_some() {
            return LookupResult::Miss;
        }
        let verifier = self.create_key_verifier();

        // Lookup in hashtable
        let Some((location, _freq)) = self.hashtable.lookup(key, &verifier) else {
            // An entry whose key is only on disk: read the whole item, whose
            // key the reader compares (see `LookupResult::DiskRead`).
            let Some(unresolved) = verifier.unresolved_location() else {
                return LookupResult::Miss;
            };
            let item_loc = ItemLocation::from_location(unresolved);
            if let Some(CacheLayer::IoUringDisk(disk_layer)) = self
                .layer_for_pool(item_loc.pool_id())
                .and_then(|idx| self.layers.get(idx))
                && let Some(params) =
                    disk_layer.prepare_read(item_loc, disk_layer.pool().block_size())
            {
                return LookupResult::DiskRead(params);
            }
            // The segment cannot be pinned for a read. Answer the entry as
            // another key's for this command and look again.
            if crate::key_memo::unreadable(unresolved) {
                return self.lookup(key);
            }
            return LookupResult::Miss;
        };
        let item_loc = ItemLocation::from_location(location);

        // Find the layer containing this item
        let Some(layer_idx) = self.layer_for_pool(item_loc.pool_id()) else {
            return LookupResult::Miss;
        };
        let Some(layer) = self.read_layer(layer_idx) else {
            return LookupResult::Miss;
        };

        match layer {
            CacheLayer::IoUringDisk(disk_layer) => {
                // Try synchronous read from write buffer first
                if let Some(vr) = disk_layer.read_from_buffer(item_loc, key) {
                    return LookupResult::Hit(vr);
                }
                // Need async disk read
                match disk_layer.prepare_read(item_loc, disk_layer.pool().block_size()) {
                    Some(params) => LookupResult::DiskRead(params),
                    None => LookupResult::Miss,
                }
            }
            _ => {
                // RAM layers (and mmap disk): existing zero-copy path
                match layer.get_value_ref_raw(item_loc, key) {
                    Some((
                        ref_count_ptr,
                        value_ptr,
                        value_len,
                        metadata_ptr,
                        free_queue_ptr,
                        segment_id,
                    )) => {
                        let vr = unsafe {
                            crate::cache_trait::ValueRef::new(
                                ref_count_ptr,
                                value_ptr,
                                value_len,
                                metadata_ptr,
                                free_queue_ptr,
                                segment_id,
                            )
                        };
                        LookupResult::Hit(vr)
                    }
                    None => LookupResult::Miss,
                }
            }
        }
    }

    /// Get an item from the cache with a CAS token.
    ///
    /// Returns the value as a `Vec<u8>` along with a CAS token that can be
    /// used for subsequent CAS operations. The token combines the item's
    /// location with the segment's generation counter to detect modifications.
    ///
    /// This is used for memcached GETS command.
    pub fn get_with_cas(&self, key: &[u8]) -> Option<(Vec<u8>, CasToken)> {
        if crate::key_memo::unresolved_location().is_some() {
            return None;
        }
        let verifier = self.create_key_verifier();

        // Lookup in hashtable
        let (location, _freq) = self.hashtable.lookup(key, &verifier)?;
        let item_loc = ItemLocation::from_location(location);

        // Find the layer containing this item
        let layer_idx = self.layer_for_pool(item_loc.pool_id())?;
        let layer = self.read_layer(layer_idx)?;

        // The generation of the item's segment, on any tier
        let generation = layer.segment_generation(item_loc.segment_id(layer.layout()))?;

        // Get value from layer
        let value = layer.get_value(item_loc, key)?;

        // Build CAS token from location + generation
        let cas_token = CasToken::new(location, generation);

        Some((value, cas_token))
    }

    /// Get an item with CAS token via callback (zero-copy).
    ///
    /// Calls the provided function with access to the value bytes,
    /// returning the result along with the CAS token.
    ///
    /// This is more efficient than `get_with_cas` when you only need
    /// to read or copy the value to another buffer.
    pub fn with_value_cas<F, R>(&self, key: &[u8], f: F) -> Option<(R, CasToken)>
    where
        F: FnOnce(&[u8]) -> R,
    {
        if crate::key_memo::unresolved_location().is_some() {
            return None;
        }
        let verifier = self.create_key_verifier();

        // Lookup in hashtable
        let (location, _freq) = self.hashtable.lookup(key, &verifier)?;
        let item_loc = ItemLocation::from_location(location);

        // Find the layer containing this item
        let layer_idx = self.layer_for_pool(item_loc.pool_id())?;
        let layer = self.read_layer(layer_idx)?;

        // The generation of the item's segment, on any tier
        let generation = layer.segment_generation(item_loc.segment_id(layer.layout()))?;

        // Call function with value
        let result = layer.with_item(item_loc, key, |guard| f(guard.value()))?;

        // Build CAS token from location + generation
        let cas_token = CasToken::new(location, generation);

        Some((result, cas_token))
    }

    /// Compare-and-swap: update an item only if the CAS token matches.
    ///
    /// This implements memcached CAS semantics:
    /// - If the key doesn't exist, returns `Err(CacheError::KeyNotFound)`
    /// - If the CAS token doesn't match (item was modified), returns `Ok(false)`
    /// - If the CAS token matches, updates the item and returns `Ok(true)`,
    ///   also when making space for the new value evicted the item the token
    ///   names: the new value is then stored if the key is still absent
    ///   (see the `own_eviction` module)
    ///
    /// # Arguments
    /// * `key` - The key to update
    /// * `value` - The new value
    /// * `optional` - Optional metadata (e.g., flags)
    /// * `ttl` - Time-to-live for the new item
    /// * `cas_token` - The CAS token from a previous GETS operation
    pub fn cas(
        &self,
        key: &[u8],
        value: &[u8],
        optional: &[u8],
        ttl: Duration,
        cas_token: CasToken,
    ) -> CacheResult<bool> {
        if let Some(e) = crate::key_memo::refusal() {
            return Err(e);
        }

        // Before the lookup: a flush that has not ended by now may clear the
        // key after this call's own write unlinks it; see `own_eviction`.
        let flushes_seen = self.fallbacks.flushes_finished();

        // A token taken while the item was live still matches after it
        // expires, and CAS never reads the item; storing would bring it back.
        if self.remove_if_expired(key) {
            return Err(CacheError::KeyNotFound);
        }

        let verifier = self.create_key_verifier();

        // Lookup current item
        let Some((current_location, _freq)) = self.hashtable.lookup(key, &verifier) else {
            return Err(self
                .unresolved(&verifier)
                .unwrap_or(CacheError::KeyNotFound));
        };

        let item_loc = ItemLocation::from_location(current_location);

        // Find the layer containing this item
        let layer_idx = self
            .layer_for_pool(item_loc.pool_id())
            .ok_or(CacheError::KeyNotFound)?;
        let layer = self.layers.get(layer_idx).ok_or(CacheError::KeyNotFound)?;

        // The generation of the item's segment, on any tier
        let current_generation = layer
            .segment_generation(item_loc.segment_id(layer.layout()))
            .ok_or(CacheError::KeyNotFound)?;

        // Build current CAS token and compare
        let current_cas = CasToken::new(current_location, current_generation);
        if current_cas != cas_token {
            // CAS mismatch - item was modified
            return Ok(false);
        }

        #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
        crate::segment::interpose::fire(crate::segment::interpose::CAS_BEFORE_WRITE);

        // CAS matches - perform the update (same as replace but we've already verified)
        // Write to Layer 0. On a full cache the write evicts, and the watch
        // tells whether that eviction took the item read, or moved it; see
        // `own_eviction`.
        let watch =
            crate::own_eviction::watch(current_location, key, &self.fallbacks, flushes_seen);
        let written = self.write_layer0_pinned(key, value, optional, ttl);
        let ended = watch.end();
        let (write_layer, new_location, pin) = written?;
        #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
        crate::segment::interpose::fire(crate::segment::interpose::SET_BEFORE_PUBLISH);

        // Publish by swapping the slot only if it still holds the location we
        // checked the token against — this is the linearization point. A
        // plain replace (update_if_present) would overwrite whatever entry is
        // current, silently losing a write that raced in between the token
        // check and the publish. If the write's own space-making moved the
        // item (a demotion or a compaction), it is the same version, now
        // there.
        // `pin` is held until the entry has settled, which can publish it
        // again; see `set`.
        let read_location = ended.location.unwrap_or(current_location);
        let published =
            self.hashtable
                .cas_location(key, read_location, new_location.to_location(), true);
        if published {
            let displaced = self
                .hashtable
                .settle(key, new_location.to_location(), &verifier);
            let (condemned, pending) =
                self.unpublish_if_condemned_watched(write_layer, key, new_location, flushes_seen);
            drop(pin);
            self.supersede_at(read_location);
            self.retire_displaced(key, &displaced);
            // This write's own eviction may have locked the disk segment
            // holding the item without unlinking its entry. A DELETE that
            // declined the entry meanwhile answered that there was no key,
            // and wins. If the eviction took another segment of the tier,
            // no DELETE declined the entry.
            if ended.held
                && ended
                    .pending
                    .as_ref()
                    .is_some_and(|w| w.removed_meanwhile())
            {
                if !condemned {
                    self.take_back(key, value, new_location.to_location(), &verifier);
                }
                return Ok(false);
            }
            if condemned {
                // The CAS won; its segment was taken before the publish, so
                // the value is stored again.
                return self.store_again(key, value, optional, ttl, pending, &verifier);
            }
            return Ok(true);
        }

        if ended.taken {
            // Making room for the new item evicted the item read: the entry
            // the swap was to replace is gone, though no other client removed
            // it. Without this the update failed as if the key had been
            // deleted, and the caller's retry found it absent. Store the new
            // item as an ADD: if another write created the key since the
            // eviction, it ran after this update and keeps its value, and
            // the update answers that it stored (it is ordered before that
            // write).
            //
            // An item that expired since it was read, and that this write's
            // own space-making reclaimed, is stored too: had the write found
            // room, the swap would have replaced it all the same, and the
            // update is ordered at its read, when the item was live.
            let pending = ended
                .pending
                .expect("the hashtable announces an unlink before it");
            let published = match self.publish_if_absent(
                write_layer,
                key,
                value,
                optional,
                ttl,
                new_location,
                pin,
                &verifier,
            ) {
                Ok(location) => location,
                Err(CacheError::KeyExists) => return Ok(true),
                Err(e) => return Err(e),
            };
            #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
            crate::segment::interpose::fire(crate::segment::interpose::CAS_AFTER_FALLBACK);
            // While the key was absent, between this call's unlink and the
            // ADD, a DELETE or a flush found nothing to remove. It wins: take
            // the entry out again, and answer as a swap that lost to it. The
            // caller's retry then finds the key absent, as after a DELETE.
            if pending.removed_meanwhile() {
                self.take_back(key, value, published, &verifier);
                return Ok(false);
            }
            return Ok(true);
        }
        drop(pin);

        // `cas_location` retries the slot itself while it keeps publishing
        // `current_location`, so a failure here means the entry genuinely
        // stopped being the one whose token we checked — somebody else
        // published over it. This used to be a retry loop guarding against
        // spurious failures from a concurrent reader's frequency bump, which
        // `try_cas_in_bucket` now absorbs.
        write_layer.mark_deleted(new_location);
        Ok(false)
    }

    /// Remove the entry this thread published for `key` at `published`, whose
    /// item holds `value`. A compaction, a merge or a demotion can have moved
    /// the item since the publish; it is then removed where it is now.
    ///
    /// An entry that holds another value is a later write's, and stays. One
    /// that holds the same value cannot be told from this thread's own, and
    /// is removed, which an eviction could have done too. One whose item is
    /// only on a flushed io_uring segment cannot be read here: it is removed
    /// only if the key memo holds its key, read for this command; otherwise
    /// the lookup finds nothing (it records the entry as unresolved) and the
    /// entry stays.
    fn take_back(
        &self,
        key: &[u8],
        value: &[u8],
        published: Location,
        verifier: &impl KeyVerifier,
    ) {
        let mut at = published;
        while !self.hashtable.remove(key, at) {
            let Some((now_at, _freq)) = self.hashtable.lookup(key, verifier) else {
                return;
            };
            let item = ItemLocation::from_location(now_at);
            let ours = self
                .layer_for_pool(item.pool_id())
                .and_then(|i| self.layers.get(i))
                .and_then(|layer| layer.with_item(item, key, |guard| guard.value() == value));
            if now_at == at || ours == Some(false) {
                return;
            }
            at = now_at;
        }
        self.mark_deleted_at(at);
    }

    /// Delete an item from the cache.
    ///
    /// Returns true if the item was found and deleted.
    pub fn delete(&self, key: &[u8]) -> bool {
        if crate::key_memo::unresolved_location().is_some() {
            return false;
        }
        let verifier = self.create_key_verifier();

        // A read-modify-write whose own write evicted the item it read can be
        // about to publish the key again; this makes it, or the second
        // removal, take that out. See `own_eviction`.
        let begun = self.fallbacks.delete_begin();
        let mut removed = self.remove_entry(key, &verifier);
        #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
        crate::segment::interpose::fire(crate::segment::interpose::DELETE_BEFORE_SECOND_LOOK);
        if self.fallbacks.delete_must_look_again(begun, key) {
            removed |= self.remove_entry(key, &verifier);
            if removed {
                // The key is removed. An entry that either lookup could not
                // tell without a disk read must not have the caller run the
                // DELETE again: it would then answer that there was no key.
                crate::key_memo::clear_unresolved_after_publish();
            }
        }
        removed
    }

    /// Unlink `key`'s entry and mark its item deleted, returning whether
    /// there was one.
    fn remove_entry(&self, key: &[u8], verifier: &impl KeyVerifier) -> bool {
        // Loops while another write moves the entry between the lookup and
        // the remove: EXPIRE, INCR or a merge relink can rewrite a key in
        // place, and a DEL that then answered false would leave it.
        loop {
            let Some((location, _freq)) = self.hashtable.lookup(key, verifier) else {
                return false;
            };

            if self.hashtable.remove(key, location) {
                // Mark as deleted in the layer and try to compact
                self.mark_deleted_at_with_compact(location);
                return true;
            }
        }
    }

    /// Check if a key exists in the cache.
    ///
    /// Does not increment frequency counter.
    pub fn contains(&self, key: &[u8]) -> bool {
        if crate::key_memo::unresolved_location().is_some() {
            return false;
        }
        let verifier = self.create_key_verifier();
        self.hashtable.contains(key, &verifier)
    }

    /// Get the remaining TTL for an item.
    pub fn ttl(&self, key: &[u8]) -> Option<Duration> {
        if crate::key_memo::unresolved_location().is_some() {
            return None;
        }
        let verifier = self.create_key_verifier();

        let (mut location, _freq) = self.hashtable.lookup(key, &verifier)?;
        loop {
            let item_loc = ItemLocation::from_location(location);
            let layer_idx = self.layer_for_pool(item_loc.pool_id())?;
            let layer = self.layers.get(layer_idx)?;
            if let Some(ttl) = layer.item_ttl(item_loc) {
                return Some(ttl);
            }
            // `None` also when the segment was condemned or reused since the
            // lookup; compaction or demotion may have moved the item.
            let (now_at, _freq) = self.hashtable.lookup(key, &verifier)?;
            if now_at == location {
                return None;
            }
            location = now_at;
        }
    }

    /// When `key` stops being served because it expires; see
    /// [`crate::Cache::expiry`].
    ///
    /// An item's deadline is its segment's, or the item's own in a per-item
    /// TTL segment. A key whose entry is only on
    /// disk is unresolved as for any other read: the key memo records the
    /// location and this answers `Absent`, to be asked again once the key
    /// is read.
    pub fn expiry(&self, key: &[u8]) -> crate::KeyExpiry {
        if crate::key_memo::unresolved_location().is_some() {
            return crate::KeyExpiry::Absent;
        }
        let verifier = self.create_key_verifier();
        let mut last = None;
        while let Some((location, _freq)) = self.hashtable.lookup(key, &verifier) {
            if last == Some(location) {
                break;
            }
            last = Some(location);
            let item_loc = ItemLocation::from_location(location);
            if let Some(expiry) = self
                .layer_for_pool(item_loc.pool_id())
                .and_then(|idx| self.layers.get(idx))
                .and_then(|layer| layer.item_expiry(item_loc))
            {
                return expiry;
            }
        }
        crate::KeyExpiry::Absent
    }

    /// Get the frequency counter for an item.
    pub fn frequency(&self, key: &[u8]) -> Option<u8> {
        if crate::key_memo::unresolved_location().is_some() {
            return None;
        }
        let verifier = self.create_key_verifier();
        self.hashtable.get_frequency(key, &verifier)
    }

    /// Run expiration on all layers.
    ///
    /// Returns total number of segments expired.
    pub fn expire(&self) -> usize {
        let mut total = 0;
        for layer in &self.layers {
            total += layer.expire(self.hashtable.as_ref());
        }
        self.stats
            .expirations
            .fetch_add(total as u64, Ordering::Relaxed);
        total
    }

    /// Force eviction from a specific layer.
    ///
    /// Returns true if a segment was evicted.
    pub fn evict_from(&self, layer_idx: usize) -> bool {
        if let Some(layer) = self.layers.get(layer_idx) {
            layer.evict(self.hashtable.as_ref())
        } else {
            false
        }
    }

    /// Atomically increment a numeric value stored as ASCII decimal.
    ///
    /// Reads the current value with its CAS token and publishes the new
    /// value via [`Self::cas`], retrying if a concurrent write lands in
    /// between — concurrent increments cannot lose updates. Each retry
    /// re-reads the value (and counts as a hit for frequency purposes).
    ///
    /// If the key doesn't exist and `initial` is provided, creates the key
    /// with `initial + delta` (insert-if-absent; a concurrent creation
    /// triggers a retry). If `initial` is `None` and the key doesn't exist,
    /// returns `Err(CacheError::KeyNotFound)`.
    ///
    /// # Returns
    /// * `Ok(new_value)` - The value after incrementing
    /// * `Err(CacheError::KeyNotFound)` - Key doesn't exist and no initial provided
    /// * `Err(CacheError::NotNumeric)` - Value exists but isn't a valid ASCII number
    /// * `Err(CacheError::Overflow)` - Operation would overflow u64
    pub fn increment(
        &self,
        key: &[u8],
        delta: u64,
        initial: Option<u64>,
        ttl: Duration,
    ) -> CacheResult<u64> {
        loop {
            // Read the current value and its CAS token in one step,
            // parsing as ASCII decimal under the item guard.
            let current = self.with_value_cas(key, |v| {
                std::str::from_utf8(v)
                    .ok()
                    .and_then(|s| s.trim().parse::<u64>().ok())
            });

            match current {
                Some((Some(current), token)) => {
                    let new_value = current.checked_add(delta).ok_or(CacheError::Overflow)?;
                    match self.cas(key, new_value.to_string().as_bytes(), &[], ttl, token) {
                        Ok(true) => return Ok(new_value),
                        // Raced with another writer, or the key was deleted
                        // in between; re-read and retry.
                        Ok(false) | Err(CacheError::KeyNotFound) => continue,
                        Err(e) => return Err(e),
                    }
                }
                Some((None, _)) => return Err(CacheError::NotNumeric),
                None => {
                    if let Some(e) = crate::key_memo::refusal() {
                        return Err(e);
                    }
                    // with_value_cas returns None when the key is absent, and
                    // also for three states of a key the hashtable still
                    // indexes. Only a transient one is worth a retry.
                    if self.retry_unreadable(key)? {
                        continue;
                    }
                    match initial {
                        Some(init) => {
                            let new_value = init.checked_add(delta).ok_or(CacheError::Overflow)?;
                            match self.add(key, new_value.to_string().as_bytes(), &[], ttl) {
                                Ok(()) => return Ok(new_value),
                                // Lost the creation race; re-read and retry.
                                Err(CacheError::KeyExists) => continue,
                                Err(e) => return Err(e),
                            }
                        }
                        None => return Err(CacheError::KeyNotFound),
                    }
                }
            }
        }
    }

    /// Give `key` the TTL `ttl` from now, keeping its value, as Redis
    /// `EXPIRE` does. An item's deadline cannot change in place, so the
    /// value is written again under the new TTL.
    ///
    /// The rewrite is a [`Self::cas`] on the version read, retried as
    /// [`Self::increment`] retries: a write of the key in between is kept,
    /// and a key a DEL or flush removed in between stays removed.
    ///
    /// # Returns
    /// * `Ok(true)` - The key's TTL was set
    /// * `Ok(false)` - The key is absent or has expired
    /// * `Err(CacheError::SegmentNotAccessible)` - The item is only on a
    ///   committed io_uring disk segment, which this call cannot read
    pub fn expire_key(&self, key: &[u8], ttl: Duration) -> CacheResult<bool> {
        loop {
            match self.with_value_cas(key, <[u8]>::to_vec) {
                Some((value, token)) => match self.cas(key, &value, &[], ttl, token) {
                    Ok(true) => return Ok(true),
                    // Another write changed or removed the key; read again.
                    Ok(false) | Err(CacheError::KeyNotFound) => continue,
                    Err(e) => return Err(e),
                },
                None => {
                    if let Some(e) = crate::key_memo::refusal() {
                        return Err(e);
                    }
                    if self.retry_unreadable(key)? {
                        continue;
                    }
                    return Ok(false);
                }
            }
        }
    }

    /// Retire `key`'s hashtable entry if the item it points at has expired,
    /// returning whether it did.
    ///
    /// The hashtable does not check expiry: it indexes an expired item until
    /// its segment is reclaimed, so "is the key present" answers yes for a
    /// key every read treats as gone. Anything that decides on presence --
    /// ADD, REPLACE, incr and decr -- asks this first.
    ///
    /// The entry is removed only if it still points at the expired item, so
    /// a concurrent write is never lost; the item is then marked deleted, as
    /// `delete` does. Looking the key up here does not count as a read.
    fn remove_if_expired(&self, key: &[u8]) -> bool {
        let verifier = self.create_key_verifier();
        let Some((_, packed)) = self.hashtable.lookup_for_tracking(key, &verifier) else {
            return false;
        };
        let location = crate::hashtable_impl::Hashbucket::location(packed);
        let item_loc = ItemLocation::from_location(location);
        let Some(layer) = self
            .layer_for_pool(item_loc.pool_id())
            .and_then(|idx| self.layers.get(idx))
        else {
            return false;
        };
        // `item_ttl` is `None` for an item that is expired or not found, and
        // the hashtable has just located it.
        if layer.item_ttl(item_loc).is_some() || !self.hashtable.remove(key, location) {
            return false;
        }
        self.mark_deleted_at(location);
        true
    }

    /// The value, remaining TTL and CAS token of `key`'s item, read under
    /// one guard, for a read-modify-write that publishes with [`Self::cas`].
    ///
    /// Returns `None` when the key is absent — and in the indexed states a
    /// caller tells apart with [`Self::retry_unreadable`], as for
    /// [`Self::with_value_cas`], which this is with the remaining TTL added.
    fn read_for_cas_update(&self, key: &[u8]) -> Option<(Vec<u8>, Duration, CasToken)> {
        if crate::key_memo::unresolved_location().is_some() {
            return None;
        }
        let verifier = self.create_key_verifier();

        let (location, _freq) = self.hashtable.lookup(key, &verifier)?;
        let item_loc = ItemLocation::from_location(location);

        let layer_idx = self.layer_for_pool(item_loc.pool_id())?;
        let layer = self.read_layer(layer_idx)?;

        // The generation is read before the value, as `with_value_cas`
        // reads it: a reuse of the segment between the two changes the
        // generation, so the stale token fails the compare-and-swap.
        let generation = layer.segment_generation(item_loc.segment_id(layer.layout()))?;

        // The TTL is read inside the guard so it is the read item's own.
        let read = layer.with_item(item_loc, key, |guard| {
            let value = guard.value().to_vec();
            let remaining_ttl = layer
                .item_ttl(item_loc)
                .unwrap_or(Duration::from_secs(3600));
            (value, remaining_ttl)
        })?;

        let (value, ttl) = read;
        Some((value, ttl, CasToken::new(location, generation)))
    }

    /// Decide what a read-modify-write loop does about a key it could not
    /// read: `Ok(true)` to retry, `Ok(false)` to treat the key as absent, or
    /// an error.
    ///
    /// Retrying blindly whenever the hashtable still indexes the key spun
    /// forever in two states nothing between retries would change:
    ///
    /// - **Expired, not yet reclaimed.** The read path refuses it and the
    ///   hashtable, which does not check expiry, still indexes it. Absent is
    ///   the right answer, so the stale entry is removed -- matched on its
    ///   exact location, so a concurrent overwrite is never lost -- and the
    ///   caller retries into its absent path.
    /// - **Only on a committed io_uring disk segment.** That read has to go
    ///   through the ring, which a synchronous caller cannot drive. Reported
    ///   as `SegmentNotAccessible` rather than guessed at.
    ///
    /// Anything else indexed is mid-move (a merge relink, a drain) and a
    /// retry will find it.
    fn retry_unreadable(&self, key: &[u8]) -> CacheResult<bool> {
        if self.remove_if_expired(key) {
            return Ok(true);
        }
        let verifier = self.create_key_verifier();
        let Some((location, _)) = self.hashtable.lookup(key, &verifier) else {
            return match self.unresolved(&verifier) {
                Some(e) => Err(e),
                None => Ok(false),
            };
        };
        let item_loc = ItemLocation::from_location(location);
        let Some(layer) = self
            .layer_for_pool(item_loc.pool_id())
            .and_then(|idx| self.layers.get(idx))
        else {
            return Ok(true);
        };

        if let CacheLayer::IoUringDisk(disk) = layer
            && disk
                .pool()
                .get_meta(item_loc.segment_id(disk.pool().layout()))
                .is_some_and(|meta| !meta.has_write_buffer())
        {
            return Err(CacheError::SegmentNotAccessible);
        }

        Ok(true)
    }

    /// Atomically decrement a numeric value stored as ASCII decimal.
    ///
    /// Reads the current value with its CAS token and publishes the new
    /// value via [`Self::cas`], retrying if a concurrent write lands in
    /// between — concurrent decrements cannot lose updates. Each retry
    /// re-reads the value (and counts as a hit for frequency purposes).
    ///
    /// If the key doesn't exist and `initial` is provided, creates the key
    /// with `initial.saturating_sub(delta)` (insert-if-absent; a concurrent
    /// creation triggers a retry). If `initial` is `None` and the key
    /// doesn't exist, returns `Err(CacheError::KeyNotFound)`.
    ///
    /// Underflow clamps to 0 (saturating subtraction) per memcache semantics.
    ///
    /// # Returns
    /// * `Ok(new_value)` - The value after decrementing (clamped to 0 on underflow)
    /// * `Err(CacheError::KeyNotFound)` - Key doesn't exist and no initial provided
    /// * `Err(CacheError::NotNumeric)` - Value exists but isn't a valid ASCII number
    pub fn decrement(
        &self,
        key: &[u8],
        delta: u64,
        initial: Option<u64>,
        ttl: Duration,
    ) -> CacheResult<u64> {
        loop {
            // Read the current value and its CAS token in one step,
            // parsing as ASCII decimal under the item guard.
            let current = self.with_value_cas(key, |v| {
                std::str::from_utf8(v)
                    .ok()
                    .and_then(|s| s.trim().parse::<u64>().ok())
            });

            match current {
                Some((Some(current), token)) => {
                    // Saturating subtraction (clamp to 0)
                    let new_value = current.saturating_sub(delta);
                    match self.cas(key, new_value.to_string().as_bytes(), &[], ttl, token) {
                        Ok(true) => return Ok(new_value),
                        // Raced with another writer, or the key was deleted
                        // in between; re-read and retry.
                        Ok(false) | Err(CacheError::KeyNotFound) => continue,
                        Err(e) => return Err(e),
                    }
                }
                Some((None, _)) => return Err(CacheError::NotNumeric),
                None => {
                    if let Some(e) = crate::key_memo::refusal() {
                        return Err(e);
                    }
                    // with_value_cas returns None when the key is absent, and
                    // also for three states of a key the hashtable still
                    // indexes. Only a transient one is worth a retry.
                    if self.retry_unreadable(key)? {
                        continue;
                    }
                    match initial {
                        Some(init) => {
                            let new_value = init.saturating_sub(delta);
                            match self.add(key, new_value.to_string().as_bytes(), &[], ttl) {
                                Ok(()) => return Ok(new_value),
                                // Lost the creation race; re-read and retry.
                                Err(CacheError::KeyExists) => continue,
                                Err(e) => return Err(e),
                            }
                        }
                        None => return Err(CacheError::KeyNotFound),
                    }
                }
            }
        }
    }

    /// Append data to an existing value.
    ///
    /// Concatenates `data` to the end of the existing value for `key`.
    /// The new item takes the time left of the item read; it is filed under
    /// a TTL bucket no later than that, so it can expire somewhat sooner. If
    /// the key doesn't exist, returns `Err(CacheError::KeyNotFound)`.
    ///
    /// Reads the current value with its CAS token and publishes the new
    /// value via [`Self::cas`], retrying if a concurrent write lands in
    /// between, as [`Self::increment`] does — concurrent appends cannot
    /// lose updates. An item on a disk tier is read there and replaced in
    /// RAM, as by a SET.
    ///
    /// # Returns
    /// * `Ok(new_length)` - The length of the value after appending
    /// * `Err(CacheError::KeyNotFound)` - The key is absent or has expired
    /// * `Err(CacheError::SegmentNotAccessible)` - The item is only on a
    ///   committed io_uring disk segment, which this call cannot read
    pub fn append(&self, key: &[u8], data: &[u8]) -> CacheResult<usize> {
        self.concat(key, data, false)
    }

    /// Prepend data to an existing value.
    ///
    /// Concatenates `data` to the beginning of the existing value for
    /// `key`. The new item takes the time left of the item read, as for
    /// [`Self::append`]. If the key doesn't exist, returns
    /// `Err(CacheError::KeyNotFound)`.
    ///
    /// Publishes with a retried compare-and-swap exactly as
    /// [`Self::append`] does; see there for the error cases.
    pub fn prepend(&self, key: &[u8], data: &[u8]) -> CacheResult<usize> {
        self.concat(key, data, true)
    }

    /// Concatenate `data` onto `key`'s value — before it when `prepend`,
    /// after it otherwise — and publish the result with [`Self::cas`],
    /// retrying when another write changes the key in between.
    ///
    /// A caller that reruns the command after `KeyUnresolved` never applies
    /// the concatenation twice. Before the swap, nothing is published. After
    /// it, `KeyUnresolved` can come from the SET that [`Self::cas`] writes
    /// again when its segment was condemned before the publish: the swap's
    /// entry was withdrawn then and the swap had superseded the item read,
    /// so the rerun finds the key absent. It can also come from the ADD that
    /// [`Self::cas`] publishes when its own write evicted the item read
    /// (see `own_eviction`), if another key's entry on a committed io_uring
    /// segment shares the key's tag: the ADD is not published, and the item
    /// read is gone, so here too the rerun finds the key absent. Either way
    /// the old value and the APPEND are both lost, and nothing is applied
    /// twice; an INCR or EXPIRE rerun the same way finds the key absent too,
    /// and an INCR starts again from its initial value. Both need a write
    /// whose segment is taken, or whose own eviction takes the item read,
    /// at the moment it publishes.
    fn concat(&self, key: &[u8], data: &[u8], prepend: bool) -> CacheResult<usize> {
        loop {
            match self.read_for_cas_update(key) {
                Some((current, ttl, token)) => {
                    let mut new_value = Vec::with_capacity(current.len() + data.len());
                    let (first, second) = if prepend {
                        (data, current.as_slice())
                    } else {
                        (current.as_slice(), data)
                    };
                    new_value.extend_from_slice(first);
                    new_value.extend_from_slice(second);
                    let new_len = new_value.len();
                    match self.cas(key, &new_value, &[], ttl, token) {
                        Ok(true) => return Ok(new_len),
                        // Another write changed or removed the key; read
                        // again.
                        Ok(false) | Err(CacheError::KeyNotFound) => continue,
                        Err(e) => return Err(e),
                    }
                }
                None => {
                    if let Some(e) = crate::key_memo::refusal() {
                        return Err(e);
                    }
                    // The key is absent, or the hashtable still indexes it
                    // in a state the read cannot reach; only a transient
                    // one is worth a retry.
                    if self.retry_unreadable(key)? {
                        continue;
                    }
                    return Err(CacheError::KeyNotFound);
                }
            }
        }
    }

    /// Background upkeep: expire what has expired, then evict until layer 0
    /// has more than `free_segments` free segments.
    ///
    /// For a maintenance thread that runs this on an interval, so writes
    /// find space already made rather than making it inline. A `set` evicts
    /// only when layer 0 is at `eviction_threshold` free segments; keeping
    /// `free_segments` above that means the inline pass -- merge's stall in
    /// the write tail -- runs only when writes outpace the thread.
    ///
    /// Expiry runs on every call, whether or not space is short: it is the
    /// proactive expiration that otherwise runs only under write pressure,
    /// and it costs one walk of the TTL bucket heads.
    ///
    /// Safe to call concurrently with writes: every worker already evicts
    /// from its own `set`, and this is one more caller of the same paths.
    pub fn maintain(&self, free_segments: usize) -> MaintenanceOutcome {
        let expired_segments = self.expire();
        let short = self
            .layers
            .first()
            .is_some_and(|layer| layer.free_segment_count() <= free_segments);
        if !short {
            return MaintenanceOutcome {
                expired_segments,
                evicted: false,
            };
        }
        self.evict_until(free_segments);
        self.stats
            .background_eviction_passes
            .fetch_add(1, Ordering::Relaxed);
        MaintenanceOutcome {
            expired_segments,
            evicted: true,
        }
    }

    /// Refuse an item that no Layer 0 segment can hold, then make space for it.
    ///
    /// The size check comes first so that an item that can never fit is
    /// refused with `ItemTooLarge` before an eviction pass discards live
    /// items to make room it cannot use.
    fn ensure_space_for(
        &self,
        key_len: usize,
        value_len: usize,
        optional_len: usize,
        ttl: Duration,
    ) -> CacheResult<()> {
        let layer = self.layers.first().ok_or(CacheError::OutOfMemory)?;
        layer.check_item_fits(key_len, value_len, optional_len)?;
        self.ensure_space(Some(&|| {
            layer.write_segment_has_room(ttl, key_len, value_len, optional_len)
        }))
    }

    /// Ensure Layer 0 has space for a new item.
    ///
    /// Uses cascading eviction: before evicting from a layer that demotes to a
    /// downstream layer, ensure the downstream layer has free space first.
    /// This works bottom-up: disk → Layer 1 → Layer 0.
    ///
    /// When ordinary eviction frees too little and `fits` says the item fits
    /// the segment it will be written to, nothing more is evicted. Otherwise
    /// a segment that is its TTL bucket's only one is evicted
    /// ([`Self::evict_sole_segments`]).
    fn ensure_space(&self, fits: Option<&dyn Fn() -> bool>) -> CacheResult<()> {
        let layer = self.layers.first().ok_or(CacheError::OutOfMemory)?;

        // Check if we need to evict
        if layer.free_segment_count() > self.eviction_threshold {
            return Ok(());
        }

        // Nothing to evict, and the item needs no segment: a pass would find
        // nothing and still cost this write an expiry walk. It runs when a
        // write next needs a segment. This is the steady state of a FIFO
        // layer 0 with two of its segments unheld; see `write_layer0_pinned`.
        if !layer.can_evict() && fits.is_some_and(|fits| fits()) {
            return Ok(());
        }

        // Timed from here, after the free-segment early return above, so the
        // histogram holds eviction passes rather than every `set`. Timing the
        // early return too would bury a rare multi-millisecond stall under
        // millions of ~0 ns samples.
        //
        // `std::time::Instant`, deliberately, and NOT `clocksource::coarse`
        // which this crate uses for every TTL: coarse is 1-second resolution,
        // so a sub-millisecond pass would measure as 0 or as exactly one
        // second -- a plausible-looking number that is pure artifact.
        let started = std::time::Instant::now();

        // Expiry first, because it is free and eviction is not.
        //
        // An expired segment is reclaimed whole: nothing is copied and
        // nothing live is discarded. An eviction pass copies the survivors
        // of a chain and throws the rest away. Reaching for the second
        // while the first would have sufficed destroys live data to make
        // room that dead data was already holding -- which is precisely the
        // advantage TTL-bucketed segments exist to provide, and it was
        // unreachable before this: `expire()` is a public method nothing
        // called internally, so unless pressure triggers it, proactive
        // expiration never runs at all. Both engines measured in this
        // program had it switched off for that reason.
        //
        // Not free to attempt, and measured. `try_expire_segments` checks
        // the head of every one of the 1024 TTL buckets on each call -- it
        // does not stop early -- so a pass that expires nothing still pays
        // that walk. Measured at cluster4/128MB the walk is small against
        // the pass it sits in: space-making passes averaged 1572us with
        // expiry and 1546us without, which is inside the difference between
        // two pi4b boards.
        //
        // What it does *not* buy, on that trace: anything measurable. The
        // eviction counter falls 428 -> 119, but the number of passes is
        // identical at 402, and miss ratio, residency and the write tail
        // (p99.99 2539us against 2523us) are unchanged. Expiry changes how
        // a pass resolves, not how often one happens, and this workload's
        // expired bytes were going to be reclaimed by the next merge
        // anyway. It is kept because reclaiming dead data before live data
        // is right regardless, and because a workload with real expiry
        // pressure is exactly the one this trace is not.
        if self.expire() > 0 && layer.free_segment_count() > self.eviction_threshold {
            self.stats
                .eviction_latency
                .record(started.elapsed().as_nanos() as u64);
            return Ok(());
        }

        // Try to evict until we have enough space. When other threads' merge
        // passes hold what this one could take, or will free enough, it
        // gives up at once, as `evict_until` did when it lost a claim: the
        // write may fit the segment being written, and those passes free a
        // segment for the next one. Only a write that does not fit waits
        // for them, within its budget, or evicts a segment whole. Waiting
        // or evicting whole first, every writer that found the layer short
        // did so, and the cache evicted more than one pass's worth, hot
        // items included (CRUCIBLE-179).
        let wait_budget = crate::layer::MergeWaitBudget::begin_deferring();
        let made_space = self.evict_until(self.eviction_threshold)
            || fits.is_some_and(|fits| fits())
            || (wait_budget.contended() && {
                wait_budget.stop_deferring();
                self.evict_until(self.eviction_threshold)
            })
            || self.evict_sole_segments()
            // Nothing this write could do gave it space, and its budget for
            // waiting is spent, while other threads' merge passes hold what
            // it could take: wait once more for one of them, bounded by
            // `MERGE_WAIT_LAST`, rather than refuse the SET. Each call does,
            // so a write that retries is given it again: given once per
            // write, more SETs were refused (CRUCIBLE-179).
            || (layer.merges_in_flight() > 0 && {
                wait_budget.extend_for_last_wait();
                #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
                crate::segment::interpose::fire(crate::segment::interpose::ENSURE_SPACE_LAST_WAIT);
                layer.await_merge_pass()
                    && (self.evict_until(self.eviction_threshold)
                        || fits.is_some_and(|fits| fits()))
            });
        drop(wait_budget);

        // Timed whether or not it succeeded: a pass that ran the full attempt
        // budget and failed is the longest stall a `set` can absorb, and
        // excluding it would understate the tail precisely where it is worst.
        self.stats
            .eviction_latency
            .record(started.elapsed().as_nanos() as u64);
        if made_space {
            Ok(())
        } else {
            Err(CacheError::OutOfMemory)
        }
    }

    /// When the merge passes in flight on layer `layer_idx` will free enough
    /// for it to hold more than `target` free segments, wait for one of them
    /// to end rather than start another, and return `true`: the caller
    /// checks again. `false` at once when they will not, or when the write's
    /// budget for waiting is spent.
    ///
    /// Every writer that finds the layer short of free segments evicts.
    /// With several at once each used to start a pass of its own, though
    /// one pass frees the segment they all need: the rest evicted more than
    /// was needed, the hot items of the segments they took included, and
    /// the miss ratio rose with the number of threads (CRUCIBLE-179). When
    /// all but one lost their claim, as before, their SETs were refused.
    fn await_passes_in_flight(&self, layer_idx: usize, target: usize) -> bool {
        let Some(layer) = self.layers.get(layer_idx) else {
            return false;
        };
        let in_flight = layer.merges_in_flight();
        in_flight > 0 && layer.free_segment_count() + in_flight > target && layer.await_merge_pass()
    }

    /// Evict layer 0's sole bucket segments until it has more than
    /// `eviction_threshold` free segments, for at most
    /// `max_eviction_attempts` segments. Returns whether it got there.
    ///
    /// For `ensure_space` once ordinary eviction has freed too little. Every
    /// eviction strategy of a TTL layer takes segments only from buckets that
    /// hold two or more, so when each segment in use is the only one of a
    /// different TTL bucket, nothing is evictable and every write that needs
    /// space fails with `OutOfMemory`. This takes one of those segments
    /// instead. For layer 0 it runs only here, so a short heap is not
    /// emptied by a background pass. Layer 1's sole segments are evicted by
    /// [`Self::evict_until`] and [`Self::write_layer1_pinned`], and a disk
    /// tier's by its own evictor, only when its strategy finds nothing and a
    /// write into it was refused for want of a segment
    /// ([`crate::TtlBuckets::evict_oldest_sole_segment_if_refused`]).
    fn evict_sole_segments(&self) -> bool {
        let Some(layer) = self.layers.first() else {
            return false;
        };
        for _ in 0..self.max_eviction_attempts {
            // A concurrent writer can give a bucket a second segment, which
            // makes the sole-segment scan decline and ordinary eviction
            // possible again; so each round tries both.
            let _ = self.evict_from_layer_by(0, true) || self.evict_from_layer(0);
            if layer.free_segment_count() > self.eviction_threshold {
                return true;
            }
        }
        false
    }

    /// Run the eviction cascade until layer 0 has more than `target` free
    /// segments, for at most `max_eviction_attempts` rounds. Returns whether
    /// it got there.
    ///
    /// Shared by the inline path (`ensure_space`, on behalf of a `set`) and
    /// the background one (`maintain`); the two differ only in the target.
    fn evict_until(&self, target: usize) -> bool {
        let Some(layer) = self.layers.first() else {
            return false;
        };
        let disk_layer_idx = self.layers.iter().position(|l| l.is_disk());

        for _ in 0..self.max_eviction_attempts {
            // Downstream evictions make room for this round's demotions.
            // Each layer has its own pool, so they free no layer-0 segment
            // themselves: when layer 0 has nothing to evict they are
            // skipped. Otherwise a target that held segments put out of
            // layer 0's reach would discard a layer-1 segment every round.
            if !layer.can_evict() {
                // A concurrent release (a reader dropping the last reference
                // to a condemned segment) can still get layer 0 there.
                if layer.free_segment_count() > target {
                    return true;
                }
                continue;
            }

            // Passes of other writers that will free enough: wait for one.
            if self.await_passes_in_flight(0, target) {
                if layer.free_segment_count() > target {
                    return true;
                }
                continue;
            }
            if crate::layer::deferred_contended() {
                return false;
            }

            // Cascading: ensure downstream layers have space (bottom-up)
            // 1. Evict from disk if full (frees disk segments)
            if let Some(disk_idx) = disk_layer_idx
                && let Some(disk) = self.layers.get(disk_idx)
                && disk.free_segment_count() == 0
            {
                self.evict_from_layer(disk_idx);
            }

            // 2. Evict from Layer 1 if full, so layer 0's demotions have
            //    somewhere to land.
            //
            //    This was `len() > 2`, which asked whether layer 1 has a disk
            //    tier to demote *into*. That is the wrong question: the reason
            //    to reclaim layer 1 is that layer 0 demotes into *it*, which is
            //    true in every tiered topology. Gated on a disk tier, the
            //    two-layer S3-FIFO default never reclaimed its main cache at
            //    all -- layer 1 filled once and froze, `write_item` failed for
            //    every subsequent promotion, and the demoter discarded each one
            //    (80-92% of them under pressure). Nothing failed loudly: the
            //    admission filter kept selecting hot items and the cache kept
            //    throwing them away.
            //
            //    A terminal layer 1 is fine here -- `evict_from_layer` falls
            //    through to its discard path when there is no next layer.
            //
            //    When layer 1's strategy finds nothing, because each of its
            //    segments is the only one of its TTL bucket, and a demotion
            //    into it was refused, one such segment is evicted (and
            //    demoted, if there is a disk tier) instead. Otherwise layer 1
            //    never frees a segment again: every promotion is discarded,
            //    nothing reaches a disk tier, and the hit rate falls to what
            //    layer 0 holds (CRUCIBLE-138). Not for being full alone: each
            //    range's one segment can still have room, and evicting
            //    one every pass loses hot items of a cache that is not
            //    stuck.
            //
            //    A write that defers gives up on layer 1 at once when other
            //    threads' passes hold what it could take there, and goes on
            //    to layer 0, as it did when it lost a claim: layer 0's
            //    demotions then find no room and are dropped. Ending the
            //    round there instead left layer 0 full, and every such write
            //    waited in the second round.
            if self.layers.len() > 1
                && let Some(layer1) = self.layers.get(1)
                && layer1.free_segment_count() == 0
            {
                let contended = crate::layer::deferred_contended();
                // Deferring, the wait gives up at once and records it: then
                // those passes free layer 1's segment, and this one merges
                // no other run.
                if !self.await_passes_in_flight(1, 0)
                    && !crate::layer::deferred_contended()
                    && !self.evict_from_layer(1)
                {
                    self.evict_from_layer_by(1, true);
                }
                if !contended {
                    crate::layer::clear_deferred_contended();
                }
            }

            // 3. Evict from Layer 0 (demotes to Layer 1). A deferring write
            //    that gave up here for other passes ends at the next round's
            //    check above.
            self.evict_from_layer(0);

            if layer.free_segment_count() > target {
                return true;
            }
        }
        false
    }

    /// Evict from a specific layer, demoting items to the layer's configured `next_layer`.
    ///
    /// Uses non-blocking eviction: if the policy-selected segment has active readers,
    /// it is deferred (AwaitingRelease) and an emergency eviction of a different
    /// ref_count==0 segment is attempted instead.
    fn evict_from_layer(&self, layer_idx: usize) -> bool {
        self.evict_from_layer_by(layer_idx, false)
    }

    /// As [`Self::evict_from_layer`]; with `sole`, the segment evicted is one
    /// that is its TTL bucket's only one ([`CacheLayer::evict_sole_segment`]).
    fn evict_from_layer_by(&self, layer_idx: usize, sole: bool) -> bool {
        let layer = match self.layers.get(layer_idx) {
            Some(l) => l,
            None => return false,
        };
        // Layer 0 is made space for before its write (`ensure_space`). A
        // later layer takes writes while it is full, as long as its buckets'
        // tails have room: its only segments are evicted once a write into
        // it was refused, and not for being full, which would evict hot
        // items of a cache that is not stuck.
        if sole && layer_idx > 0 && !layer.write_refused() {
            return false;
        }
        let _evicting = (layer_idx == 1).then(|| InFlight::enter(&self.layer1_evictions));

        // Use the layer's configured next_layer as demotion target
        if let Some(next_idx) = layer.config().next_layer
            && let Some(target_layer) = self.layers.get(next_idx as usize)
        {
            let hashtable = self.hashtable.as_ref();

            // Create demoter callback that writes to target layer and updates hashtable
            let stats = &self.stats;
            let demoter = |key: &[u8],
                           value: &[u8],
                           optional: &[u8],
                           ttl: Duration,
                           old_location: Location| {
                // Write item to target layer
                if let Ok((new_location, pin)) =
                    target_layer.write_item_pinned(key, value, optional, ttl)
                {
                    #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
                    crate::segment::interpose::fire(crate::segment::interpose::SET_BEFORE_PUBLISH);
                    // Atomically update hashtable to point to new location
                    // preserve_freq=true to keep the frequency counter.
                    // `pin` is held until the entry is published; see `set`.
                    let moved =
                        hashtable.cas_location(key, old_location, new_location.to_location(), true);
                    // The disk layers give no pin, so an evictor of the
                    // target (one of its only segments, say) can sweep the
                    // segment before the entry is published: unlink an entry
                    // that names a segment taken meanwhile, as `set` does.
                    let lost =
                        moved && self.unpublish_if_condemned(target_layer, key, new_location);
                    drop(pin);
                    if !moved {
                        // The entry was replaced or unlinked since the item
                        // was read, so the copy is not indexed. Delete and
                        // uncount it, as the slab disk demoter does.
                        target_layer.mark_deleted(new_location);
                    }
                    if lost {
                        stats.demotion_failures.fetch_add(1, Ordering::Relaxed);
                        return;
                    }
                    stats.demotions.fetch_add(1, Ordering::Relaxed);
                    stats.demoted_bytes.fetch_add(
                        (key.len() + value.len() + optional.len()) as u64,
                        Ordering::Relaxed,
                    );
                } else {
                    // Target write failed (no free segment or write buffer, or
                    // the item is larger than a target segment): discard the
                    // item
                    stats.demotion_failures.fetch_add(1, Ordering::Relaxed);
                    hashtable.remove(key, old_location);
                }
            };

            if sole {
                return layer.evict_sole_segment_with_demoter(hashtable, demoter);
            }
            return match layer.evict_nonblocking_with_demoter(hashtable, demoter) {
                EvictResult::Freed | EvictResult::Waited => true,
                EvictResult::Deferred => {
                    // Segment was pinned by readers — try emergency evict of a different segment
                    layer.emergency_evict(hashtable)
                }
                EvictResult::NoCandidate => false,
            };
        }

        // No next layer — just evict (discard items)
        if sole {
            let evicted = layer.evict_sole_segment(self.hashtable.as_ref());
            if evicted {
                self.stats.evictions.fetch_add(1, Ordering::Relaxed);
            }
            return evicted;
        }
        let result = match layer.evict_nonblocking(self.hashtable.as_ref()) {
            EvictResult::Freed => true,
            EvictResult::Deferred => {
                // Segment was pinned by readers — try emergency evict
                layer.emergency_evict(self.hashtable.as_ref())
            }
            EvictResult::NoCandidate => false,
            // Another thread's merge pass ended, which may have freed
            // space: the caller checks again. This one evicted nothing.
            EvictResult::Waited => return true,
        };
        if result {
            self.stats.evictions.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    /// Mark an item as deleted at the given location.
    /// Supersede an item, reclaiming its space according to the configured
    /// policy.
    ///
    /// The four overwrite paths -- `set`, `replace`, `cas` and a committed
    /// streaming set -- all route through here so they cannot drift apart
    /// from each other, which is how the deferred behaviour came to differ
    /// from `delete` in the first place.
    fn supersede_at(&self, location: Location) {
        match self.overwrite_reclaim {
            crate::config::OverwriteReclaim::Deferred => self.mark_deleted_at(location),
            crate::config::OverwriteReclaim::FreeEmpty => self.mark_deleted_at_free_empty(location),
            crate::config::OverwriteReclaim::Compact => self.mark_deleted_at_with_compact(location),
        }
    }

    /// Mark deleted and free the segment if that emptied it, without
    /// attempting predecessor compaction.
    fn mark_deleted_at_free_empty(&self, location: Location) {
        let item_loc = ItemLocation::from_location(location);
        if let Some(layer_idx) = self.layer_for_pool(item_loc.pool_id())
            && let Some(layer) = self.layers.get(layer_idx)
        {
            layer.mark_deleted_and_free_empty(item_loc);
        }
    }

    fn mark_deleted_at(&self, location: Location) {
        let item_loc = ItemLocation::from_location(location);
        if let Some(layer_idx) = self.layer_for_pool(item_loc.pool_id())
            && let Some(layer) = self.layers.get(layer_idx)
        {
            layer.mark_deleted(item_loc);
        }
    }

    /// Mark an item as deleted and attempt segment compaction.
    ///
    /// This is called from `delete` to allow eager segment reclamation.
    fn mark_deleted_at_with_compact(&self, location: Location) {
        let item_loc = ItemLocation::from_location(location);
        if let Some(layer_idx) = self.layer_for_pool(item_loc.pool_id())
            && let Some(layer) = self.layers.get(layer_idx)
            && layer.mark_deleted_and_compact(item_loc, self.hashtable.as_ref())
        {
            self.stats.compactions.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// The layer a read resolved to, counting it in `disk_hits` when that
    /// layer is on disk.
    #[inline]
    fn read_layer(&self, layer_idx: usize) -> Option<&CacheLayer> {
        let layer = self.layers.get(layer_idx)?;
        if layer.is_disk() {
            self.stats.disk_hits.fetch_add(1, Ordering::Relaxed);
        }
        Some(layer)
    }

    /// Find the layer index for a given pool_id.
    ///
    /// Uses pre-computed O(1) lookup instead of linear scan.
    #[inline]
    fn layer_for_pool(&self, pool_id: u8) -> Option<usize> {
        if pool_id < 4 {
            self.pool_map[pool_id as usize]
        } else {
            None
        }
    }

    /// `KeyUnresolved` for an entry whose key must be read from disk before
    /// the operation can decide: one `verifier` met, or one an earlier
    /// operation in the same command met (see [`crate::key_memo`]).
    fn unresolved(&self, verifier: &CacheKeyVerifier<'_>) -> Option<CacheError> {
        verifier
            .unresolved_location()
            .or_else(crate::key_memo::unresolved_location)
            .map(CacheError::KeyUnresolved)
    }

    /// Create a key verifier for hashtable operations.
    fn create_key_verifier(&self) -> CacheKeyVerifier<'_> {
        // Pre-compute direct pool references indexed by pool_id
        // This avoids layer lookup and enum matching in the hot path
        let mut pools: [Option<(PoolRef<'_>, bool)>; 4] = [None; 4];

        for (pool_id, layer_idx) in self.pool_map.iter().enumerate() {
            if let Some(idx) = layer_idx
                && let Some(layer) = self.layers.get(*idx)
            {
                match layer {
                    CacheLayer::Fifo(l) => {
                        let pool = l.pool();
                        pools[pool_id] = Some((PoolRef::Memory(pool), pool.is_per_item_ttl()));
                    }
                    CacheLayer::Ttl(l) => {
                        let pool = l.pool();
                        pools[pool_id] = Some((PoolRef::Memory(pool), pool.is_per_item_ttl()));
                    }
                    CacheLayer::Disk(l) => {
                        let pool = l.pool();
                        // Disk pools always use segment-level TTL
                        pools[pool_id] = Some((PoolRef::Disk(pool), false));
                    }
                    CacheLayer::IoUringDisk(l) => {
                        let pool = l.pool();
                        // IoUringDisk pools always use segment-level TTL
                        pools[pool_id] = Some((PoolRef::IoUring(pool), false));
                    }
                }
            }
        }

        CacheKeyVerifier {
            pools,
            unresolved: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Where to read the key of the entry at `location`, with its segment
    /// pinned for the read. Hold the pin until the command that needed the
    /// key finishes and [`crate::KeyMemo::clear`] drops the key, then release
    /// it with [`Self::release_disk_read`]: while it is held the segment
    /// cannot be reused, so the recorded key stays the key at `location`.
    ///
    /// `None` if the location is not on an io_uring disk segment that can be
    /// pinned for a read: freed, condemned, expired, of another incarnation,
    /// or with its write buffer still attached. The caller then records the
    /// entry as not holding the key, with [`crate::KeyMemo::record`].
    pub fn key_read(&self, location: Location) -> Option<crate::disk::DiskReadParams> {
        let item_loc = ItemLocation::from_location(location);
        let Some(CacheLayer::IoUringDisk(disk_layer)) = self
            .layer_for_pool(item_loc.pool_id())
            .and_then(|idx| self.layers.get(idx))
        else {
            return None;
        };
        // The header, then optional data and key of at most 255 bytes each.
        let read_size = (crate::BasicHeader::SIZE + 2 * 255) as u32;
        disk_layer.prepare_read(item_loc, read_size)
    }

    /// Finish the duplicate resolution a write left pending in the installed
    /// [`crate::KeyMemo`] (see [`crate::KeyMemo::pending_resolve`]): unlink
    /// every entry for `key` except the one at the highest slot position and
    /// retire each. If an entry's key still has to be read, the memo records
    /// it as unresolved and the resolve stays pending.
    pub fn resolve_key(&self, key: &[u8]) {
        let verifier = self.create_key_verifier();
        let displaced = self.hashtable.resolve(key, &verifier, |_| ());
        crate::key_memo::clear_unresolved_after_publish();
        for old_location in displaced.locations() {
            self.supersede_at(old_location);
        }
        match displaced.unresolved() {
            Some(unresolved) => {
                crate::key_memo::need_resolve(key, unresolved);
            }
            None => crate::key_memo::resolve_done(),
        }
    }

    /// Drain the io_uring disk tier's flush queue.
    ///
    /// Returns all pending flush requests. The server submits each as an
    /// io_uring write and calls `complete_flush` when the write completes.
    pub fn take_flush_queue(&self) -> Vec<crate::FlushRequest> {
        for layer in &self.layers {
            if let CacheLayer::IoUringDisk(disk_layer) = layer {
                return disk_layer.take_flush_queue();
            }
        }
        Vec::new()
    }

    /// Signal that a disk flush completed for the given segment.
    ///
    /// Detaches the write buffer and returns it to the buffer pool.
    pub fn complete_flush(&self, segment_id: u32) {
        for layer in &self.layers {
            if let CacheLayer::IoUringDisk(disk_layer) = layer {
                disk_layer.complete_flush(segment_id);
                return;
            }
        }
    }

    /// Release a disk segment's ref_count after an async read completes.
    pub fn release_disk_read(&self, segment_id: u32, pool_id: u8) {
        let Some(layer_idx) = self.layer_for_pool(pool_id) else {
            return;
        };
        let Some(CacheLayer::IoUringDisk(disk_layer)) = self.layers.get(layer_idx) else {
            return;
        };
        disk_layer.release_read(segment_id);
    }

    /// Remove every item from the cache.
    ///
    /// Clears the hashtable, so no item is reachable once it returns.
    /// Segments keep their bytes until eviction or expiry reclaims them,
    /// through the same paths that reclaim any other segment, so nothing is
    /// freed under a concurrent read or write. A write that runs concurrently
    /// with the flush may survive it.
    ///
    /// Until eviction or expiry reclaims a flushed item's segment, the item
    /// is still counted by the residency stats (`resident_items`,
    /// `live_bytes`, `occupancy_deciles`).
    pub fn flush(&self) {
        // A read-modify-write whose own write evicted the item it read, and
        // that this clear could miss, takes its publish out; see
        // `own_eviction`.
        self.fallbacks.flush_begin();
        self.hashtable.clear();
        self.fallbacks.flush_end();
    }

    /// Reset the cache to its freshly built state: an empty hashtable, and
    /// every layer's segments free.
    ///
    /// # Preconditions
    ///
    /// Only valid when no other operation is in flight on this cache: the
    /// layers' resets free segments without waiting for readers. Under
    /// traffic, use [`Self::flush`].
    pub fn reset(&self) {
        self.hashtable.clear();

        // Reset each layer completely -- organization state and pool both, or
        // the chains keep naming segments the pool has just recycled.
        for layer in &self.layers {
            layer.reset();
        }
    }
}

/// Reference to either a memory pool or a file pool.
///
/// Used by CacheKeyVerifier to support both RAM and disk layers.
#[derive(Clone, Copy)]
enum PoolRef<'a> {
    Memory(&'a MemoryPool),
    Disk(&'a FilePool),
    IoUring(&'a IoUringPool),
}

/// Key verifier for TieredCache.
///
/// Stores pre-computed direct pool references indexed by pool_id,
/// avoiding layer lookup and enum matching in the hot verify path.
struct CacheKeyVerifier<'a> {
    /// Direct pool references with is_per_item_ttl flag, indexed by pool_id.
    pools: [Option<(PoolRef<'a>, bool)>; 4],
    /// The raw location plus one of the first entry a check answered
    /// [`Verdict::Unknown`] for, or 0.
    unresolved: std::sync::atomic::AtomicU64,
}

impl CacheKeyVerifier<'_> {
    /// The first location a check answered [`Verdict::Unknown`] for.
    fn unresolved_location(&self) -> Option<Location> {
        match self.unresolved.load(std::sync::atomic::Ordering::Relaxed) {
            0 => None,
            raw => Some(Location::new(raw - 1)),
        }
    }
}

impl KeyVerifier for CacheKeyVerifier<'_> {
    #[inline(always)]
    fn prefetch(&self, location: Location) {
        // pool_id sits at a fixed position and decodes without a layout; the
        // rest of the split is per-pool, so resolve the pool first and let its
        // layout decode segment_id and offset.
        let item_loc = ItemLocation::from_location(location);
        let pool_id = item_loc.pool_id();

        // Direct pool lookup - pool_id is 2 bits (0-3), pools is [_; 4]
        // SAFETY: pool_id is extracted from ItemLocation which stores it in 2 bits
        let Some((pool_ref, _)) = (unsafe { *self.pools.get_unchecked(pool_id as usize) }) else {
            return;
        };

        // Get data pointer based on pool type
        let ptr = match pool_ref {
            PoolRef::Memory(pool) => {
                let (_, segment_id, incarnation, offset) = item_loc.unpack(pool.layout());
                let Some(segment) = pool.get(segment_id) else {
                    return;
                };
                // Do not prefetch off a stale location either: the address it
                // names belongs to a later incarnation's item.
                //
                // Deliberately NOT under a read guard, unlike `verify`. A
                // prefetch reads no bytes -- it computes an address and issues
                // a hardware hint -- and pool memory stays mapped for the
                // pool's lifetime, so a recycled segment's address is still
                // valid to hint on. Taking a guard here would add three atomics
                // to an operation whose whole point is being nearly free.
                if segment.incarnation() != incarnation {
                    return;
                }
                unsafe { segment.data_ptr().add(offset as usize) }
            }
            PoolRef::Disk(pool) => {
                let (_, segment_id, incarnation, offset) = item_loc.unpack(pool.layout());
                let Some(segment) = pool.get(segment_id) else {
                    return;
                };
                if segment.incarnation() != incarnation {
                    return;
                }
                unsafe { segment.data_ptr().add(offset as usize) }
            }
            PoolRef::IoUring(pool) => {
                let (_, segment_id, incarnation, offset) = item_loc.unpack(pool.layout());
                let Some(meta) = pool.get_meta(segment_id) else {
                    return;
                };
                if meta.incarnation() != incarnation {
                    return;
                }
                let Some(data_ptr) = meta.write_buffer_ptr() else {
                    return;
                };
                unsafe { data_ptr.add(offset as usize) }
            }
        };

        // Use platform-specific prefetch intrinsics
        #[cfg(all(target_arch = "x86_64", target_feature = "sse"))]
        unsafe {
            // PREFETCHT0 - prefetch to all cache levels
            std::arch::x86_64::_mm_prefetch::<{ std::arch::x86_64::_MM_HINT_T0 }>(ptr as *const i8);
        }

        // `not(miri)`: as in `prefetch_bucket` -- inline asm Miri cannot run,
        // and a prefetch has no semantic effect.
        #[cfg(all(target_arch = "aarch64", not(miri)))]
        unsafe {
            // PRFM PLDL1KEEP - prefetch for load, L1 cache, keep in cache
            std::arch::asm!(
                "prfm pldl1keep, [{ptr}]",
                ptr = in(reg) ptr,
                options(nostack, preserves_flags)
            );
        }

        // On other platforms, this is a no-op
        // `miri` lands here too: both prefetch arms are compiled out under it.
        #[cfg(any(
            miri,
            not(any(
                all(target_arch = "x86_64", target_feature = "sse"),
                target_arch = "aarch64"
            ))
        ))]
        let _ = ptr;
    }

    fn check(&self, key: &[u8], location: Location, allow_deleted: bool) -> Verdict {
        let item_loc = ItemLocation::from_location(location);
        let pool_id = item_loc.pool_id();
        // SAFETY: as in `verify`.
        if let Some((PoolRef::IoUring(pool), _)) =
            unsafe { *self.pools.get_unchecked(pool_id as usize) }
        {
            let (_, segment_id, incarnation, offset) = item_loc.unpack(pool.layout());
            let Some(meta) = pool.get_meta(segment_id) else {
                return Verdict::Mismatch;
            };
            return meta.check_key_guarded(location, offset, key, allow_deleted, incarnation);
        }
        if self.verify(key, location, allow_deleted) {
            Verdict::Match
        } else {
            Verdict::Mismatch
        }
    }

    fn unresolved(&self, location: Location) {
        let _ = self.unresolved.compare_exchange(
            0,
            location.as_raw() + 1,
            std::sync::atomic::Ordering::Relaxed,
            std::sync::atomic::Ordering::Relaxed,
        );
        crate::key_memo::need(location);
    }

    #[inline(always)]
    fn verify(&self, key: &[u8], location: Location, allow_deleted: bool) -> bool {
        // pool_id sits at a fixed position and decodes without a layout; the
        // rest of the split is per-pool, so resolve the pool first and let its
        // layout decode segment_id and offset.
        let item_loc = ItemLocation::from_location(location);
        let pool_id = item_loc.pool_id();

        // Direct pool lookup - pool_id is 2 bits (0-3), pools is [_; 4]
        // SAFETY: pool_id is extracted from ItemLocation which stores it in 2 bits
        let Some((pool_ref, _is_per_item_ttl)) =
            (unsafe { *self.pools.get_unchecked(pool_id as usize) })
        else {
            return false;
        };

        // Branch based on pool type
        // Use verify_key_at_offset from SegmentKeyVerify trait
        match pool_ref {
            PoolRef::Memory(pool) => {
                let (_, segment_id, incarnation, offset) = item_loc.unpack(pool.layout());
                let Some(segment) = pool.get(segment_id) else {
                    return false;
                };
                // Guard, then check the incarnation, then read -- see
                // `SegmentKeyVerify::verify_key_guarded`. The guard stops the
                // segment being recycled underneath the byte reads (#109).
                segment.verify_key_guarded(offset, key, allow_deleted, incarnation)
            }
            PoolRef::Disk(pool) => {
                let (_, segment_id, incarnation, offset) = item_loc.unpack(pool.layout());
                let Some(segment) = pool.get(segment_id) else {
                    return false;
                };
                // Guard, then check the incarnation, then read -- see
                // `SegmentKeyVerify::verify_key_guarded`. The guard stops the
                // segment being recycled underneath the byte reads (#109).
                segment.verify_key_guarded(offset, key, allow_deleted, incarnation)
            }
            PoolRef::IoUring(pool) => {
                let (_, segment_id, incarnation, offset) = item_loc.unpack(pool.layout());
                let Some(meta) = pool.get_meta(segment_id) else {
                    return false;
                };
                // Guard, then check the incarnation, then read -- see
                // `SegmentKeyVerify::verify_key_guarded`. The guard stops the
                // segment being recycled underneath the byte reads (#109).
                meta.verify_key_guarded(offset, key, allow_deleted, incarnation)
            }
        }
    }
}

/// Builder for [`TieredCache`].
pub struct TieredCacheBuilder<H: Hashtable> {
    hashtable: Arc<H>,
    layers: Vec<CacheLayer>,
    pool_map: [Option<usize>; 4],
    eviction_threshold: usize,
    max_eviction_attempts: usize,
    overwrite_reclaim: crate::config::OverwriteReclaim,
}

impl<H: Hashtable> TieredCacheBuilder<H> {
    /// Create a new builder with the given hashtable.
    pub fn new(hashtable: Arc<H>) -> Self {
        Self {
            hashtable,
            layers: Vec::new(),
            pool_map: [None; 4],
            overwrite_reclaim: crate::config::OverwriteReclaim::default(),
            eviction_threshold: 1,
            max_eviction_attempts: 10,
        }
    }

    /// Add a FIFO layer (admission queue).
    pub fn with_fifo_layer(mut self, layer: FifoLayer) -> Self {
        let pool_id = layer.pool().pool_id();
        let layer_idx = self.layers.len();
        self.layers.push(CacheLayer::Fifo(layer));
        if pool_id < 4 {
            self.pool_map[pool_id as usize] = Some(layer_idx);
        }
        self
    }

    /// Add a TTL bucket layer (main cache).
    pub fn with_ttl_layer(mut self, layer: TtlLayer) -> Self {
        let pool_id = layer.pool().pool_id();
        let layer_idx = self.layers.len();
        self.layers.push(CacheLayer::Ttl(layer));
        if pool_id < 4 {
            self.pool_map[pool_id as usize] = Some(layer_idx);
        }
        self
    }

    /// Add a disk layer (extended capacity tier).
    pub fn with_disk_layer(mut self, layer: DiskLayer) -> Self {
        let pool_id = layer.pool().pool_id();
        let layer_idx = self.layers.len();
        self.layers.push(CacheLayer::Disk(layer));
        if pool_id < 4 {
            self.pool_map[pool_id as usize] = Some(layer_idx);
        }
        self
    }

    /// Add an io_uring disk layer (extended capacity tier).
    pub fn with_io_uring_disk_layer(mut self, layer: IoUringDiskLayer) -> Self {
        let pool_id = layer.pool().pool_id();
        let layer_idx = self.layers.len();
        self.layers.push(CacheLayer::IoUringDisk(layer));
        if pool_id < 4 {
            self.pool_map[pool_id as usize] = Some(layer_idx);
        }
        self
    }

    /// Add a layer (generic).
    pub fn with_layer(mut self, layer: CacheLayer) -> Self {
        let pool_id = layer.pool_id();
        let layer_idx = self.layers.len();
        self.layers.push(layer);
        if pool_id < 4 {
            self.pool_map[pool_id as usize] = Some(layer_idx);
        }
        self
    }

    /// Set the eviction threshold (minimum free segments before eviction).
    pub fn eviction_threshold(mut self, threshold: usize) -> Self {
        self.eviction_threshold = threshold;
        self
    }

    /// Set the maximum eviction attempts per write.
    pub fn max_eviction_attempts(mut self, attempts: usize) -> Self {
        self.max_eviction_attempts = attempts;
        self
    }

    /// What an overwrite does with the superseded copy's bytes.
    ///
    /// Defaults to `Deferred`, which is the behaviour every overwrite path
    /// has always had: mark the old copy deleted and leave its bytes until a
    /// merge pass sweeps the segment. `delete` alone reclaims eagerly.
    pub fn overwrite_reclaim(mut self, policy: crate::config::OverwriteReclaim) -> Self {
        self.overwrite_reclaim = policy;
        self
    }

    /// Build the tiered cache.
    pub fn build(mut self) -> TieredCache<H> {
        // Wire each layer to demote into the next one added, unless the caller
        // already chose a target.
        //
        // `LayerConfig::next_layer` defaults to `None`, and
        // `determine_item_fate` only demotes when it is set. Leaving it unset on
        // a multi-layer cache produces one where the lower tiers are
        // unreachable by demotion: every eviction discards its items instead of
        // promoting hot ones, while `layer_count()` and the metrics still report
        // every layer and `demotions` stays 0 forever. A tier nothing can reach
        // is indistinguishable at runtime from one that is merely cold, which is
        // why this defaults rather than being left to each caller (#116, and the
        // cause of the flake in #105).
        //
        // The last layer keeps `None`: there is nothing below it.
        for i in 0..self.layers.len().saturating_sub(1) {
            if self.layers[i].config().next_layer.is_none() {
                self.layers[i].set_next_layer((i + 1) as crate::config::LayerId);
            }
        }

        TieredCache {
            hashtable: self.hashtable,
            layers: self.layers,
            pool_map: self.pool_map,
            eviction_threshold: self.eviction_threshold,
            max_eviction_attempts: self.max_eviction_attempts,
            overwrite_reclaim: self.overwrite_reclaim,
            add_locks: crate::KeyLocks::new(),
            fallbacks: crate::own_eviction::Fallbacks::new(),
            stats: CacheStats::new(),
            layer1_evictions: AtomicU64::new(0),
        }
    }
}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::*;
    use crate::config::{EvictionStrategy, MergeConfig, OverwriteReclaim};
    use crate::hashtable_impl::MultiChoiceHashtable;
    use crate::layer::{FifoLayerBuilder, TtlLayerBuilder};

    /// A tiered cache must wire a demotion path by default.
    ///
    /// `determine_item_fate` only demotes when `config.next_layer.is_some()`,
    /// and `LayerConfig::next_layer` defaults to `None`. A caller who adds two
    /// layers and does not set it by hand gets a cache where layer 1 is
    /// unreachable by demotion: every eviction from layer 0 discards its items
    /// instead of promoting hot ones. It is a FIFO-with-discard cache that
    /// presents as S3-FIFO -- `layer_count()` says 2, the metrics show two
    /// layers, and `demotions` simply stays 0 forever.
    ///
    /// That is not hypothetical: it is what made #105 flaky.
    #[test]
    fn test_builder_wires_a_demotion_path_between_adjacent_layers() {
        let cache = create_test_cache_without_explicit_demotion();

        assert_eq!(
            cache.layers[0].config().next_layer,
            Some(1),
            "layer 0 must demote into layer 1 by default, or layer 1 is dead weight"
        );
        assert_eq!(
            cache.layers[1].config().next_layer,
            None,
            "the last layer has nowhere to demote to"
        );
    }

    /// An explicit `with_next_layer` must win over the default wiring.
    #[test]
    fn test_builder_does_not_override_an_explicit_demotion_target() {
        let hashtable = Arc::new(MultiChoiceHashtable::new(10));
        let fifo = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024)
            .heap_size(256 * 1024)
            .spare_capacity(0)
            // Deliberately points past the adjacent layer.
            .config(LayerConfig::new().with_next_layer(0))
            .build()
            .expect("fifo layer");
        let ttl = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(64 * 1024)
            .heap_size(512 * 1024)
            .spare_capacity(0)
            .build()
            .expect("ttl layer");

        let cache = TieredCacheBuilder::new(hashtable)
            .with_fifo_layer(fifo)
            .with_ttl_layer(ttl)
            .build();

        assert_eq!(
            cache.layers[0].config().next_layer,
            Some(0),
            "an explicit demotion target must not be overwritten"
        );
    }

    /// A two-layer cache whose layer 0 turns over every few dozen SETs: four
    /// 64KB segments, demoting anything read to a large layer 1.
    fn create_small_layer0_cache() -> TieredCache<MultiChoiceHashtable> {
        let hashtable = Arc::new(MultiChoiceHashtable::new(12));
        let fifo = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024)
            .heap_size(4 * 64 * 1024)
            .spare_capacity(0)
            .config(
                LayerConfig::new()
                    .with_ghosts(true)
                    .with_next_layer(1)
                    .with_demotion_threshold(1),
            )
            .build()
            .expect("fifo layer");
        let ttl = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(64 * 1024)
            .heap_size(64 * 64 * 1024)
            .spare_capacity(0)
            .config(LayerConfig::new().with_ghosts(true))
            .build()
            .expect("ttl layer");
        TieredCacheBuilder::new(hashtable)
            .with_fifo_layer(fifo)
            .with_ttl_layer(ttl)
            .eviction_threshold(1)
            .build()
    }

    /// A streamed SET survives its segment being evicted while the value is
    /// still arriving.
    ///
    /// Filler SETs cycle layer 0 between `begin_segment_set` and the write of
    /// the value, so for some filler counts the reservation's segment is
    /// evicted mid-receive. Without the pin the segment is freed and reused,
    /// the value bytes land in another item, and the committed key reads back
    /// as a miss.
    #[test]
    fn a_streamed_set_survives_its_segment_being_evicted() {
        let ttl = Duration::from_secs(3600);
        let filler = vec![0x11u8; 1000];
        for fillers in (0..400).step_by(10) {
            let cache = create_small_layer0_cache();
            let mut reservation = cache.begin_segment_set(b"big", 1000, ttl).expect("reserve");
            for i in 0..fillers {
                let _ = cache.set(format!("f{i}").as_bytes(), &filler, b"", ttl);
            }
            reservation.value_mut().fill(0xEE);
            cache.commit_segment_set(&mut reservation).expect("commit");

            assert_eq!(
                cache.get(b"big"),
                Some(vec![0xEE; 1000]),
                "{fillers} fillers: the streamed value is not readable"
            );
            let damaged = (0..fillers)
                .filter(|i| {
                    cache
                        .get(format!("f{i}").as_bytes())
                        .is_some_and(|v| v != filler)
                })
                .count();
            assert_eq!(
                damaged, 0,
                "{fillers} fillers: {damaged} filler values were overwritten"
            );
        }
    }

    /// A reservation dropped without commit or cancel leaves nothing readable
    /// and releases its pin on the segment.
    #[test]
    fn a_dropped_reservation_leaves_no_item_and_releases_its_segment() {
        let ttl = Duration::from_secs(3600);
        let cache = create_small_layer0_cache();
        let mut reservation = cache.begin_segment_set(b"big", 1000, ttl).expect("reserve");
        let location = reservation.location();
        let layer = &cache.layers[0];
        let segment_id = location.segment_id(layer.layout());
        let segment = layer.get_segment(segment_id).expect("segment");
        assert_ne!(segment.ref_count(), 0, "the reservation pins its segment");

        reservation.value_mut().fill(0xEE);
        drop(reservation);
        assert_eq!(
            segment.ref_count(),
            0,
            "dropping the reservation releases the pin"
        );
        assert_eq!(cache.get(b"big"), None);
    }

    /// A two-layer cache built without touching `LayerConfig`.
    fn create_test_cache_without_explicit_demotion() -> TieredCache<MultiChoiceHashtable> {
        let hashtable = Arc::new(MultiChoiceHashtable::new(10));
        let fifo = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024)
            .heap_size(256 * 1024)
            .spare_capacity(0)
            .build()
            .expect("fifo layer");
        let ttl = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(64 * 1024)
            .heap_size(512 * 1024)
            .spare_capacity(0)
            .build()
            .expect("ttl layer");

        TieredCacheBuilder::new(hashtable)
            .with_fifo_layer(fifo)
            .with_ttl_layer(ttl)
            .build()
    }

    /// A TTL layer 0 of four segments, demoting items read at least twice
    /// into a TTL layer 1. A SET that needs a segment while layer 0 has one
    /// free must evict.
    fn two_ttl_layer_cache() -> TieredCache<MultiChoiceHashtable> {
        let layer = |id: u8, segments: usize| {
            TtlLayerBuilder::new()
                .layer_id(id)
                .pool_id(id)
                .segment_size(64 * 1024)
                .heap_size(segments * 64 * 1024)
                .spare_capacity(0)
                .config(LayerConfig::new().with_demotion_threshold(2))
                .build()
                .expect("ttl layer")
        };
        TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(10)))
            .with_ttl_layer(layer(0, 4))
            .with_ttl_layer(layer(1, 8))
            .eviction_threshold(1)
            .build()
    }

    // Day-scale so no key expires while the test runs: CI runs these tests
    // under Miri with `-Zmiri-disable-isolation`, where the real clock keeps
    // ticking while one test takes minutes. The values only need to land in
    // distinct TTL buckets.
    fn bucket_ttl(i: u64) -> Duration {
        Duration::from_secs(86_400 * (1 + i))
    }

    /// With each segment of layer 0 the only one of its TTL bucket, the
    /// sole segment `ensure_space` evicts demotes its read items to layer 1.
    /// Every item is read, as an unread segment would be taken first.
    #[test]
    fn a_sole_segment_evicted_for_a_set_demotes_to_the_next_layer() {
        let cache = two_ttl_layer_cache();
        for i in 0..3 {
            let key = format!("k{i}");
            cache
                .set(key.as_bytes(), b"value", b"", bucket_ttl(i))
                .expect("set");
        }
        for i in 0..3 {
            for _ in 0..3 {
                assert!(cache.get(format!("k{i}").as_bytes()).is_some());
            }
        }
        // A fourth bucket needs a segment, and no bucket holds two.
        cache.set(b"k3", b"value", b"", bucket_ttl(3)).expect("set");

        assert_eq!(cache.stats().demotions.load(Ordering::Relaxed), 1);
        let verifier = cache.create_key_verifier();
        let demoted = ["k0", "k1", "k2"]
            .iter()
            .filter(|key| {
                let (location, _) = cache
                    .hashtable
                    .lookup(key.as_bytes(), &verifier)
                    .expect("key kept");
                ItemLocation::from_location(location).pool_id() == 1
            })
            .count();
        assert_eq!(demoted, 1);
        for key in ["k0", "k1", "k2", "k3"] {
            assert_eq!(
                cache.get(key.as_bytes()).as_deref(),
                Some(&b"value"[..]),
                "{key}"
            );
        }
    }

    /// Stuck as above, an unread sole segment goes before one whose item
    /// was read, though it is younger.
    #[test]
    fn a_set_that_needs_a_sole_segment_takes_an_unread_one() {
        let cache = two_ttl_layer_cache();
        for i in 0..3 {
            let key = format!("k{i}");
            cache
                .set(key.as_bytes(), b"value", b"", bucket_ttl(i))
                .expect("set");
        }
        for key in ["k0", "k2"] {
            for _ in 0..3 {
                assert!(cache.get(key.as_bytes()).is_some());
            }
        }
        cache.set(b"k3", b"value", b"", bucket_ttl(3)).expect("set");

        assert!(!cache.contains(b"k1"), "the unread k1 was kept");
        for key in ["k0", "k2", "k3"] {
            assert!(cache.contains(key.as_bytes()), "{key}");
        }
    }

    /// While an item fits the tail of its bucket, a SET at the free-segment
    /// threshold evicts nothing, even when ordinary eviction finds nothing.
    #[test]
    fn a_set_that_fits_its_bucket_tail_evicts_no_sole_segment() {
        let cache = two_ttl_layer_cache();
        for i in 0..3 {
            let key = format!("k{i}");
            cache
                .set(key.as_bytes(), b"value", b"", bucket_ttl(i))
                .expect("set");
        }
        assert_eq!(cache.layers[0].free_segment_count(), 1);
        // Fewer writes under Miri, which interprets ~100x slower: the extra
        // iterations repeat the same paths, and this test once took 20 of the
        // CI shard's 75 minutes. Three per bucket still exercises the
        // tail-fit check in every bucket.
        let more = if cfg!(miri) { 12u64 } else { 100 };
        for i in 0..more {
            let key = format!("more{i}");
            cache
                .set(key.as_bytes(), &[b'm'; 100], b"", bucket_ttl(i % 3))
                .expect("set");
        }
        assert_eq!(cache.stats().demotions.load(Ordering::Relaxed), 0);
        assert_eq!(cache.stats().demotion_failures.load(Ordering::Relaxed), 0);
        for i in 0..3 {
            assert!(cache.contains(format!("k{i}").as_bytes()), "k{i}");
        }
        for i in 0..more {
            assert!(cache.contains(format!("more{i}").as_bytes()), "more{i}");
        }
    }

    /// After `flush()`, no item written before it is readable, and a full
    /// cache refills through ordinary eviction: the flushed items' segments
    /// are reclaimed by the paths that reclaim any segment, so a value read
    /// before the flush and still held is not overwritten by the refill.
    #[test]
    fn test_flush_hides_every_item_and_the_cache_refills() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);
        let value = vec![b'v'; 4096];
        // 1.2MB through 768KB of segments, so the cache is full.
        for i in 0..300 {
            cache
                .set(format!("pre{i:03}").as_bytes(), &value, b"", ttl)
                .unwrap_or_else(|e| panic!("pre set {i}: {e:?}"));
        }
        let held = cache.get_value_ref(b"pre299").expect("pre299 is readable");

        cache.flush();

        for i in 0..300 {
            assert!(
                cache.get(format!("pre{i:03}").as_bytes()).is_none(),
                "pre{i:03} survived the flush"
            );
        }
        for i in 0..300 {
            cache
                .set(format!("post{i:03}").as_bytes(), &value, b"", ttl)
                .unwrap_or_else(|e| panic!("post set {i}: {e:?}"));
        }
        assert_eq!(cache.get(b"post299"), Some(value.clone()));
        assert_eq!(
            held.as_ref(),
            &value[..],
            "a value held across the flush was overwritten"
        );
    }

    /// Every layer type accepts writes after `reset()`, which resets each
    /// layer's organization state -- the FIFO chain, the TTL bucket chains,
    /// the cached write segments -- along with its pool. A chain left naming
    /// recycled segments makes the next write fail to link, which
    /// `allocate_segment` reports as `OutOfMemory`.
    ///
    /// Written against the layers directly rather than through `set`, which
    /// only ever reaches layer 0: each `CacheLayer::reset` arm needs its own
    /// proof, and three of the four are otherwise unexercised.
    /// Not run under Miri: building a `DiskLayer` maps a file, and Miri does
    /// not support file-backed memory mappings. The `--skip disk::` filters in
    /// CI do not cover this test because it lives in `cache::tests`, so the
    /// exclusion has to be stated here.
    #[test]
    #[cfg_attr(miri, ignore = "file-backed mmap is unsupported under Miri")]
    fn test_reset_leaves_every_layer_type_writable() {
        use crate::disk::{DiskLayerBuilder, IoUringDiskLayerBuilder};

        let dir = tempfile::tempdir().expect("temp dir");

        let fifo_layer = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024)
            .heap_size(640 * 1024)
            .spare_capacity(0)
            .build()
            .expect("fifo layer");
        let ttl_layer = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(64 * 1024)
            .heap_size(640 * 1024)
            .spare_capacity(0)
            .build()
            .expect("ttl layer");
        let disk_layer = DiskLayerBuilder::new()
            .layer_id(2)
            .pool_id(2)
            .segment_size(64 * 1024)
            .path(dir.path().join("disk.dat"))
            .size(640 * 1024)
            .build()
            .expect("disk layer");
        let io_uring_layer = IoUringDiskLayerBuilder::new()
            .layer_id(3)
            .pool_id(3)
            .segment_size(64 * 1024)
            .segment_count(10)
            .build();

        let cache: TieredCache<MultiChoiceHashtable> =
            TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(10)))
                .with_fifo_layer(fifo_layer)
                .with_ttl_layer(ttl_layer)
                .with_disk_layer(disk_layer)
                .with_io_uring_disk_layer(io_uring_layer)
                .build();

        let ttl = Duration::from_secs(3600);
        let value = vec![b'v'; 4096];

        // Deep enough that each layer chains more than one segment, so the
        // tail a reset must clear is not also the head.
        let fill = |phase: &str| {
            for layer in &cache.layers {
                for i in 0..24 {
                    let key = format!("{phase}{i:03}");
                    let written = match layer {
                        CacheLayer::Fifo(l) => l.write_item(key.as_bytes(), &value, b"", ttl),
                        CacheLayer::Ttl(l) => l.write_item(key.as_bytes(), &value, b"", ttl),
                        CacheLayer::Disk(l) => l.write_item(key.as_bytes(), &value, b"", ttl),
                        CacheLayer::IoUringDisk(l) => {
                            l.write_item_with_buffers(key.as_bytes(), &value, b"", ttl)
                        }
                    };
                    written.unwrap_or_else(|e| {
                        panic!(
                            "layer {} ({phase}) write {i} failed: {e:?}",
                            layer.layer_id()
                        )
                    });
                }
            }
        };

        fill("pre");

        for layer in &cache.layers {
            let chained = match layer {
                CacheLayer::Fifo(l) => l.chain().segment_count(),
                CacheLayer::Ttl(l) => l.buckets().total_segment_count(),
                CacheLayer::Disk(l) => l.buckets().total_segment_count(),
                CacheLayer::IoUringDisk(l) => l.buckets().total_segment_count(),
            };
            assert!(
                chained > 1,
                "layer {} must chain more than one segment for this to test the link",
                layer.layer_id()
            );
        }

        cache.reset();

        for layer in &cache.layers {
            let chained = match layer {
                CacheLayer::Fifo(l) => l.chain().segment_count(),
                CacheLayer::Ttl(l) => l.buckets().total_segment_count(),
                CacheLayer::Disk(l) => l.buckets().total_segment_count(),
                CacheLayer::IoUringDisk(l) => l.buckets().total_segment_count(),
            };
            assert_eq!(
                chained,
                0,
                "layer {} kept organization state naming segments reset freed",
                layer.layer_id()
            );
        }

        // The same workload again. A failure here is the flushed-server bug.
        fill("post");
    }

    /// The largest item an empty segment of `layer` holds, and the header size
    /// its writes use.
    fn layer_item_limits(layer: &CacheLayer) -> (usize, usize) {
        use crate::item::{BasicHeader, TtlHeader};
        use crate::pool::RamPool;
        use crate::segment::Segment;

        // Each layer's pool is built with 64 KiB segments, which every stride
        // divides, so an item of `max_item_size` bytes fills a segment exactly.
        let (max, capacity, header) = match layer {
            CacheLayer::Fifo(l) => {
                let s = l.pool().get(0).expect("segment");
                (s.max_item_size(), s.capacity(), TtlHeader::SIZE)
            }
            CacheLayer::Ttl(l) => {
                let s = l.pool().get(0).expect("segment");
                (s.max_item_size(), s.capacity(), BasicHeader::SIZE)
            }
            CacheLayer::Disk(l) => {
                let s = l.pool().get(0).expect("segment");
                (s.max_item_size(), s.capacity(), BasicHeader::SIZE)
            }
            CacheLayer::IoUringDisk(l) => {
                let s = l.pool().get(0).expect("segment");
                (s.max_item_size(), s.capacity(), BasicHeader::SIZE)
            }
        };
        assert_eq!(max, capacity, "the test needs a stride-aligned capacity");
        (max, header)
    }

    fn write_to(layer: &CacheLayer, key: &[u8], value: &[u8]) -> CacheResult<ItemLocation> {
        let ttl = Duration::from_secs(3600);
        match layer {
            CacheLayer::IoUringDisk(l) => l.write_item_with_buffers(key, value, b"", ttl),
            _ => layer.write_item(key, value, b"", ttl),
        }
    }

    /// An item one byte larger than an empty segment holds is refused with
    /// `ItemTooLarge`, takes no segment, and leaves the resident item
    /// readable; an item of exactly that size is accepted.
    fn check_oversized_item_is_refused(layer: CacheLayer) {
        let id = layer.layer_id();
        let (max, header) = layer_item_limits(&layer);
        let key = b"oversized";

        let resident = write_to(&layer, b"resident", b"value").expect("resident write");
        let free_before = layer.free_segment_count();
        assert!(free_before > 1, "layer {id}: the test needs free segments");

        let too_big = vec![b'v'; max - header - key.len() + 1];
        let refused = write_to(&layer, key, &too_big);
        assert_eq!(
            layer.free_segment_count(),
            free_before,
            "layer {id}: a refused write must not take segments"
        );
        assert_eq!(
            refused,
            Err(CacheError::ItemTooLarge { size: max + 1, max }),
            "layer {id}: an item one byte over a segment must be refused by size"
        );
        if !matches!(layer, CacheLayer::IoUringDisk(_)) {
            assert!(
                matches!(
                    layer.begin_write_item(key, too_big.len(), b"", Duration::from_secs(3600)),
                    Err(CacheError::ItemTooLarge { .. })
                ),
                "layer {id}: a reservation one byte over a segment must be refused by size"
            );
            assert_eq!(layer.free_segment_count(), free_before);
        }
        assert_eq!(
            layer.with_item(resident, b"resident", |item| item.value().to_vec()),
            Some(b"value".to_vec()),
            "layer {id}: the resident item must still be readable"
        );

        let exact = vec![b'v'; max - header - key.len()];
        let location = write_to(&layer, key, &exact)
            .unwrap_or_else(|e| panic!("layer {id}: an exactly-full item was refused: {e:?}"));
        assert_eq!(
            layer.with_item(location, key, |item| item.value().len()),
            Some(exact.len()),
            "layer {id}: the exactly-full item must read back"
        );
    }

    #[test]
    fn test_fifo_layer_refuses_item_larger_than_a_segment() {
        let layer = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024)
            .heap_size(640 * 1024)
            .spare_capacity(0)
            .build()
            .expect("fifo layer");
        check_oversized_item_is_refused(CacheLayer::Fifo(layer));
    }

    #[test]
    fn test_ttl_layer_refuses_item_larger_than_a_segment() {
        let layer = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(64 * 1024)
            .heap_size(640 * 1024)
            .spare_capacity(0)
            .build()
            .expect("ttl layer");
        check_oversized_item_is_refused(CacheLayer::Ttl(layer));
    }

    /// Not run under Miri: building a `DiskLayer` maps a file.
    #[test]
    #[cfg_attr(miri, ignore = "file-backed mmap is unsupported under Miri")]
    fn test_disk_layer_refuses_item_larger_than_a_segment() {
        let dir = tempfile::tempdir().expect("temp dir");
        let layer = crate::disk::DiskLayerBuilder::new()
            .layer_id(2)
            .pool_id(2)
            .segment_size(64 * 1024)
            .path(dir.path().join("disk.dat"))
            .size(640 * 1024)
            .build()
            .expect("disk layer");
        check_oversized_item_is_refused(CacheLayer::Disk(layer));
    }

    /// Not run under Miri, like the `disk::io_uring` modules CI skips there.
    #[test]
    #[cfg_attr(
        miri,
        ignore = "builds an IoUringPool; disk::io_uring is skipped under Miri"
    )]
    fn test_io_uring_disk_layer_refuses_item_larger_than_a_segment() {
        let layer = crate::disk::IoUringDiskLayerBuilder::new()
            .layer_id(3)
            .pool_id(3)
            .segment_size(64 * 1024)
            .segment_count(10)
            .build();
        check_oversized_item_is_refused(CacheLayer::IoUringDisk(layer));
    }

    /// Through the cache, an oversized write is refused before the eviction
    /// pass, so a full layer 0 loses no items to make room the item cannot
    /// use, and no segment is taken. `write` makes the
    /// oversized write against a cache whose layer 0 is at its eviction
    /// threshold and which holds the key `resident0000`.
    fn check_oversized_write_evicts_nothing(
        what: &str,
        write: impl Fn(&TieredCache<MultiChoiceHashtable>, &[u8]) -> CacheResult<()>,
    ) {
        let cache = create_test_cache();
        let value = vec![b'v'; 4096];

        // Fill layer 0 down to the eviction threshold, so the next write
        // would run an eviction pass.
        let mut keys = Vec::new();
        while keys.is_empty() || cache.layers[0].free_segment_count() > cache.eviction_threshold {
            let key = format!("resident{:04}", keys.len());
            cache
                .set(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                .expect("fill");
            keys.push(key);
        }
        let evictions_before = cache.stats().evictions.load(Ordering::Relaxed);
        let free_before: Vec<usize> = cache
            .layers
            .iter()
            .map(|l| l.free_segment_count())
            .collect();

        let too_big = vec![b'v'; 64 * 1024];
        let refused = write(&cache, &too_big);
        assert!(
            matches!(refused, Err(CacheError::ItemTooLarge { .. })),
            "{what}: an oversized write must be refused by size, got {refused:?}"
        );

        assert_eq!(
            cache.stats().evictions.load(Ordering::Relaxed),
            evictions_before,
            "{what}: a refused write must not evict"
        );
        let free_after: Vec<usize> = cache
            .layers
            .iter()
            .map(|l| l.free_segment_count())
            .collect();
        assert_eq!(
            free_after, free_before,
            "{what}: a refused write must not take segments"
        );
        for key in &keys {
            assert_eq!(
                cache.get(key.as_bytes()),
                Some(value.clone()),
                "{what}: {key} was lost to a refused write"
            );
        }
    }

    #[test]
    fn test_set_refuses_item_larger_than_a_segment_without_evicting() {
        let ttl = Duration::from_secs(3600);
        check_oversized_write_evicts_nothing("set", |cache, value| {
            cache.set(b"oversized", value, b"", ttl)
        });
        check_oversized_write_evicts_nothing("begin_segment_set", |cache, value| {
            cache
                .begin_segment_set(b"oversized", value.len(), ttl)
                .map(|_| ())
        });
        check_oversized_write_evicts_nothing("add", |cache, value| {
            cache.add(b"oversized", value, b"", ttl)
        });
        check_oversized_write_evicts_nothing("replace", |cache, value| {
            cache.replace(b"resident0000", value, b"", ttl)
        });
        check_oversized_write_evicts_nothing("cas", |cache, value| {
            let (_, token) = cache.get_with_cas(b"resident0000").expect("resident");
            cache
                .cas(b"resident0000", value, b"", ttl, token)
                .map(|_| ())
        });
    }

    /// The disk arms of the hot-path verifier reject a stale tag too.
    ///
    /// `test_stale_location_is_rejected_after_recycle` drives the Memory arm
    /// through a real recycle; the two disk arms need a disk pool, which the
    /// cache's own `set` never writes to directly. Here the recycle is staged
    /// on the pool and the location built from the live one, so the key really
    /// is at that offset and only the tag distinguishes them.
    /// Not run under Miri: building a `DiskLayer` maps a file, and Miri does
    /// not support file-backed memory mappings. The `--skip disk::` filters in
    /// CI do not cover this test because it lives in `cache::tests`, so the
    /// exclusion has to be stated here.
    #[test]
    #[cfg_attr(miri, ignore = "file-backed mmap is unsupported under Miri")]
    fn test_stale_location_is_rejected_on_the_disk_arms() {
        use crate::disk::{DiskLayerBuilder, IoUringDiskLayerBuilder};
        use crate::pool::RamPool;
        use crate::segment::Segment;

        let dir = tempfile::tempdir().expect("temp dir");

        let fifo_layer = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024)
            .heap_size(256 * 1024)
            .spare_capacity(0)
            .build()
            .expect("fifo layer");
        let disk_layer = DiskLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(64 * 1024)
            .path(dir.path().join("disk.dat"))
            .size(256 * 1024)
            .build()
            .expect("disk layer");
        let io_uring_layer = IoUringDiskLayerBuilder::new()
            .layer_id(2)
            .pool_id(2)
            .segment_size(64 * 1024)
            .segment_count(4)
            .build();

        // Age every disk segment through a used incarnation before anything is
        // written, so the tag a write stamps is non-zero.
        for _ in 0..disk_layer.pool().segment_count() {
            let id = disk_layer.pool().reserve().expect("free segment");
            let segment = disk_layer.pool().get(id).expect("segment");
            assert!(segment.cas_metadata(State::Reserved, State::Locked, None, None));
            disk_layer.pool().release(id);
        }
        for _ in 0..io_uring_layer.pool().segment_count() {
            let id = io_uring_layer.pool().reserve().expect("free segment");
            let segment = io_uring_layer.pool().get(id).expect("segment");
            assert!(segment.cas_metadata(State::Reserved, State::Locked, None, None));
            io_uring_layer.pool().release(id);
        }

        let ttl = Duration::from_secs(3600);
        let disk_live = disk_layer
            .write_item(b"key", b"value", b"", ttl)
            .expect("disk write");
        let io_uring_live = io_uring_layer
            .write_item_with_buffers(b"key", b"value", b"", ttl)
            .expect("io_uring write");

        let disk_layout = *disk_layer.pool().layout();
        let io_uring_layout = *io_uring_layer.pool().layout();

        let cache: TieredCache<MultiChoiceHashtable> =
            TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(10)))
                .with_fifo_layer(fifo_layer)
                .with_disk_layer(disk_layer)
                .with_io_uring_disk_layer(io_uring_layer)
                .build();

        for (label, live, layout) in [
            ("Disk", disk_live, disk_layout),
            ("IoUring", io_uring_live, io_uring_layout),
        ] {
            let (pool_id, segment_id, tag, offset) = live.unpack(&layout);
            assert_ne!(
                tag, 0,
                "{label}: the segment must be past its first incarnation"
            );
            let stale = ItemLocation::new(&layout, pool_id, segment_id, tag - 1, offset);

            assert!(
                cache
                    .create_key_verifier()
                    .verify(b"key", live.to_location(), false),
                "{label}: the current incarnation must resolve"
            );
            assert!(
                !cache
                    .create_key_verifier()
                    .verify(b"key", stale.to_location(), false),
                "{label}: a location from a previous incarnation must not resolve"
            );
        }
    }

    /// A cache whose FIFO layer holds one big item per segment, so writing the
    /// same key repeatedly cycles segments and eventually reuses one.
    fn create_recycling_test_cache() -> TieredCache<MultiChoiceHashtable> {
        let hashtable = Arc::new(MultiChoiceHashtable::new(10));

        let fifo_layer = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(1024)
            .heap_size(4 * 1024) // 4 segments
            .spare_capacity(0)
            .build()
            .expect("Failed to create FIFO layer");

        TieredCacheBuilder::new(hashtable)
            .with_fifo_layer(fifo_layer)
            .eviction_threshold(1)
            .build()
    }

    /// A location held across a segment recycle must stop resolving.
    ///
    /// This is the crucible#88 hazard, and the shape matters: segments are
    /// append-only from a fixed start, so with uniform item sizes the n-th item
    /// of every incarnation lands at the same offset. A stale location does not
    /// merely point at free space -- it points at a *different live item*, and
    /// here at one with the very same key. The key compare alone would resolve
    /// it. Only the incarnation tag can tell the two apart.
    #[test]
    fn test_stale_location_is_rejected_after_recycle() {
        let cache = create_recycling_test_cache();
        let ttl = Duration::from_secs(60);

        // One item per segment: 600 bytes of value leaves no room for a second.
        let value = vec![b'v'; 600];

        cache.set(b"key", &value, b"", ttl).unwrap();
        let (stale_raw, _) = cache
            .hashtable
            .lookup(b"key", &cache.create_key_verifier())
            .expect("key should be present");
        let stale = ItemLocation::from_location(stale_raw);

        // Sanity: it resolves now, so a later rejection means something.
        assert!(
            cache.create_key_verifier().verify(b"key", stale_raw, false),
            "the location must resolve before any recycle"
        );

        let pool = match &cache.layers[0] {
            CacheLayer::Fifo(layer) => layer.pool(),
            _ => unreachable!("layer 0 is the FIFO layer"),
        };
        let (_, stale_segment, stale_tag, stale_offset) = stale.unpack(pool.layout());

        // Rewrite the same key until the pool cycles back to that segment.
        // Four segments and one item each, so a handful of rounds suffices;
        // the loop is bounded generously and the guards below prove it ran.
        let mut recycled = false;
        for _ in 0..64 {
            cache.set(b"key", &value, b"", ttl).unwrap();

            let segment = pool
                .get(stale_segment)
                .expect("segment id came from a location");
            if segment.incarnation() != stale_tag
                && segment.verify_key_at_offset(stale_offset, b"key", false)
            {
                recycled = true;
                break;
            }
        }

        // Vacuity guards. Without the first, a loop that never recycled the
        // segment would pass while proving nothing. Without the second, the
        // rejection could come from the key compare rather than the tag.
        assert!(
            recycled,
            "no recycle placed a matching key back at that offset; the test is vacuous"
        );
        let segment = pool.get(stale_segment).expect("segment");
        assert_ne!(
            segment.incarnation(),
            stale_tag,
            "the segment was not recycled; the test is vacuous"
        );
        assert!(
            segment.verify_key_at_offset(stale_offset, b"key", false),
            "the offset must hold a live matching key, or the key compare alone \
             would reject and this test proves nothing"
        );

        assert!(
            !cache.create_key_verifier().verify(b"key", stale_raw, false),
            "a location from a previous incarnation must not resolve"
        );

        // ...and the live location still does.
        let live = ItemLocation::new(
            pool.layout(),
            pool.pool_id(),
            stale_segment,
            segment.incarnation(),
            stale_offset,
        );
        assert!(
            cache
                .create_key_verifier()
                .verify(b"key", live.to_location(), false),
            "the current incarnation must still resolve"
        );

        // Retiring the stale location leaves the item now at its offset.
        cache.supersede_at(stale_raw);
        assert!(
            cache
                .create_key_verifier()
                .verify(b"key", live.to_location(), false),
            "a stale location's delete reached the current item"
        );
    }

    fn create_test_cache_with_reclaim(
        policy: OverwriteReclaim,
    ) -> TieredCache<MultiChoiceHashtable> {
        let hashtable = Arc::new(MultiChoiceHashtable::new(10));
        let fifo_config = LayerConfig::new()
            .with_next_layer(1)
            // 0: promote every item. These fixtures test the main layer, not
            // admission, and a write no longer counts as a read (it did when
            // this was 1).
            .with_demotion_threshold(0);
        let fifo_layer = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024)
            .heap_size(256 * 1024)
            .spare_capacity(0)
            .config(fifo_config)
            .build()
            .expect("fifo layer");
        let ttl_layer = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(64 * 1024)
            .heap_size(512 * 1024)
            .spare_capacity(0)
            .build()
            .expect("ttl layer");
        TieredCacheBuilder::new(hashtable)
            .with_fifo_layer(fifo_layer)
            .with_ttl_layer(ttl_layer)
            .eviction_threshold(1)
            .overwrite_reclaim(policy)
            .build()
    }

    /// Frequency counts reads. A write stores the item; it is not evidence
    /// that anyone wants it back.
    ///
    /// Every threshold in the cache is `freq >= n` or `freq > n` against
    /// this counter -- S3-FIFO promotion, disk demotion, CLOCK's "touched
    /// since admission". Inserts used to start at 1, so an item nobody ever
    /// read already passed a threshold of 1: S3-FIFO's admission queue
    /// promoted every write and filtered nothing.
    /// An expired counter is absent to incr and decr, not a key to wait on.
    ///
    /// The hashtable does not check expiry, so it indexes an expired item
    /// until its segment is reclaimed, while every read refuses it. The
    /// read-modify-write loops retried on "indexed but unreadable", and
    /// nothing between retries reclaims the segment: they never returned.
    #[test]
    fn incr_and_decr_treat_an_expired_counter_as_absent() {
        // (op, initial, expected). Without `initial` an absent key is
        // KeyNotFound (memcache); with it, a fresh counter (Redis).
        type Op = fn(&TieredCache<MultiChoiceHashtable>, Option<u64>) -> CacheResult<u64>;
        let incr: Op = |c, init| c.increment(b"c", 1, init, Duration::from_secs(60));
        let decr: Op = |c, init| c.decrement(b"c", 1, init, Duration::from_secs(60));
        let cases: [(&str, Op, Option<u64>, CacheResult<u64>); 4] = [
            ("increment", incr, None, Err(CacheError::KeyNotFound)),
            ("increment", incr, Some(0), Ok(1)),
            ("decrement", decr, None, Err(CacheError::KeyNotFound)),
            ("decrement", decr, Some(5), Ok(4)),
        ];
        for (name, op, initial, want) in cases {
            let cache = Arc::new(create_test_cache());
            let (tx, rx) = std::sync::mpsc::channel();
            let worker = cache.clone();
            std::thread::spawn(move || {
                // The virtual clock is per thread, so it is set here.
                crate::clock::set_virtual_now(1_000_000);
                worker
                    .set(b"c", b"10", b"", Duration::from_secs(60))
                    .unwrap();
                crate::clock::set_virtual_now(1_000_061);
                assert!(worker.get(b"c").is_none(), "precondition: expired");
                let got = op(&worker, initial);
                let after = worker.get(b"c");
                let _ = tx.send((got, after));
            });
            // Generous under Miri, which runs this orders of magnitude slower
            // against the real clock; a hang is still a hang at ten minutes.
            let deadline = Duration::from_secs(if cfg!(miri) { 600 } else { 5 });
            let (got, after) = rx.recv_timeout(deadline).unwrap_or_else(|_| {
                panic!("{name} {initial:?} on an expired counter did not return")
            });
            assert_eq!(got, want, "{name} with initial {initial:?}");
            let want_after = want.ok().map(|v| v.to_string().into_bytes());
            assert_eq!(
                after, want_after,
                "{name} with initial {initial:?} left the wrong value"
            );
        }
    }

    /// A two-layer cache with room for maintenance to work: 16 admission
    /// segments over a larger main layer.
    fn create_maintenance_test_cache() -> TieredCache<MultiChoiceHashtable> {
        let hashtable = Arc::new(MultiChoiceHashtable::new(14));
        let fifo = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .config(
                LayerConfig::new()
                    .with_next_layer(1)
                    .with_demotion_threshold(0),
            )
            .segment_size(64 * 1024)
            .heap_size(1024 * 1024)
            .spare_capacity(0)
            .build()
            .expect("fifo layer");
        let ttl = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(64 * 1024)
            .heap_size(2 * 1024 * 1024)
            .spare_capacity(0)
            .build()
            .expect("ttl layer");
        TieredCacheBuilder::new(hashtable)
            .with_fifo_layer(fifo)
            .with_ttl_layer(ttl)
            .eviction_threshold(1)
            .build()
    }

    fn layer0_free(cache: &TieredCache<MultiChoiceHashtable>) -> usize {
        cache.layer(0).expect("layer 0").free_segment_count()
    }

    /// Maintenance makes space ahead of writes, so the writes that follow do
    /// not evict inline -- which is the point of running it.
    #[test]
    fn maintain_makes_space_that_writes_then_use_without_evicting() {
        let _clock = crate::clock::TestClock::start();
        let cache = create_maintenance_test_cache();
        let ttl = Duration::from_secs(3600);
        let value = vec![b'v'; 1024];
        let mut i = 0;
        while layer0_free(&cache) > 1 {
            cache
                .set(format!("k{i}").as_bytes(), &value, b"", ttl)
                .unwrap();
            i += 1;
        }

        let outcome = cache.maintain(6);
        assert!(
            outcome.evicted,
            "space was short, so maintenance must evict"
        );
        assert!(layer0_free(&cache) > 6, "only {} free", layer0_free(&cache));
        assert_eq!(cache.stats().snapshot().background_eviction_passes, 1);

        // Two segments' worth of writes fit in the space it made.
        let inline_before = cache.stats().eviction_latency.snapshot().count();
        for j in 0..100 {
            cache
                .set(format!("after{j}").as_bytes(), &value, b"", ttl)
                .unwrap();
        }
        assert_eq!(
            cache.stats().eviction_latency.snapshot().count(),
            inline_before,
            "a write evicted inline despite maintenance having made space"
        );
    }

    /// With space to spare, maintenance expires but does not evict.
    #[test]
    fn maintain_with_space_to_spare_does_not_evict() {
        let _clock = crate::clock::TestClock::start();
        let cache = create_maintenance_test_cache();
        cache
            .set(b"k", b"v", b"", Duration::from_secs(3600))
            .unwrap();
        let outcome = cache.maintain(4);
        assert_eq!(
            outcome,
            MaintenanceOutcome {
                expired_segments: 0,
                evicted: false
            }
        );
        assert_eq!(cache.stats().snapshot().background_eviction_passes, 0);
        assert_eq!(cache.get(b"k").as_deref(), Some(&b"v"[..]));
    }

    /// Expired segments are reclaimed by maintenance alone, with no write to
    /// trigger it -- expiry otherwise runs only under write pressure.
    ///
    /// A single TTL layer, as the segment backend's default (merge) builds:
    /// TTL-layer segments expire whole. The S3-FIFO admission layer does not
    /// expire segments at all; its items carry their own TTLs, checked on read.
    #[test]
    fn maintain_expires_without_any_write() {
        let clock = crate::clock::TestClock::start();
        let ttl_layer = TtlLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024)
            .heap_size(1024 * 1024)
            .spare_capacity(0)
            .build()
            .expect("ttl layer");
        let cache = TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(14)))
            .with_ttl_layer(ttl_layer)
            .build();
        let value = vec![b'v'; 1024];
        for i in 0..200 {
            cache
                .set(
                    format!("k{i}").as_bytes(),
                    &value,
                    b"",
                    Duration::from_secs(60),
                )
                .unwrap();
        }
        let free_before = layer0_free(&cache);
        assert_eq!(
            cache.maintain(0).expired_segments,
            0,
            "nothing has expired yet"
        );

        crate::clock::set_virtual_now(clock.now() + 61);
        let outcome = cache.maintain(0);
        assert!(outcome.expired_segments > 0, "{outcome:?}");
        assert!(layer0_free(&cache) > free_before, "expiry freed nothing");
        assert!(cache.get(b"k0").is_none());
    }

    /// Maintenance on its own thread, concurrent with writes and reads. The
    /// point is that nothing breaks: eviction is already concurrent (every
    /// worker evicts from its own `set`), and this adds one more caller.
    #[test]
    fn maintain_runs_concurrently_with_writes() {
        use std::sync::atomic::AtomicBool;

        let cache = Arc::new(create_maintenance_test_cache());
        let stop = Arc::new(AtomicBool::new(false));
        let background = {
            let (cache, stop) = (cache.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    cache.maintain(4);
                    std::thread::yield_now();
                }
            })
        };

        let ttl = Duration::from_secs(3600);
        let n = if cfg!(miri) { 300 } else { 20_000 };
        for i in 0..n {
            let value = format!("value{i}").into_bytes();
            cache
                .set(format!("k{i}").as_bytes(), &value, b"", ttl)
                .unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        background.join().expect("maintenance thread panicked");

        // The newest writes cannot have been evicted yet, and must read back
        // as written.
        for i in n - 20..n {
            assert_eq!(
                cache.get(format!("k{i}").as_bytes()),
                Some(format!("value{i}").into_bytes()),
                "k{i}"
            );
        }
    }

    /// ADD stores over an expired key, and REPLACE refuses one.
    ///
    /// The hashtable does not check expiry: it indexes an expired item until
    /// its segment is reclaimed. Both used its "is the key present" answer
    /// as-is, so ADD refused a key that is gone and REPLACE brought one back.
    #[test]
    fn add_and_replace_treat_an_expired_key_as_absent() {
        let clock = crate::clock::TestClock::start();
        let ttl = Duration::from_secs(60);

        let cache = create_test_cache();
        cache.set(b"k", b"old", b"", ttl).unwrap();
        crate::clock::set_virtual_now(clock.now() + 61);
        assert_eq!(
            cache.add(b"k", b"new", b"", ttl),
            Ok(()),
            "ADD refused an expired key"
        );
        assert_eq!(cache.get(b"k").as_deref(), Some(&b"new"[..]));

        let cache = create_test_cache();
        crate::clock::set_virtual_now(clock.now());
        cache.set(b"k", b"old", b"", ttl).unwrap();
        crate::clock::set_virtual_now(clock.now() + 61);
        assert_eq!(
            cache.replace(b"k", b"new", b"", ttl),
            Err(CacheError::KeyNotFound),
            "REPLACE stored over an expired key"
        );
        assert_eq!(cache.get(b"k"), None, "REPLACE brought an expired key back");
    }

    /// A CAS that replaces one of two entries for its key leaves one. A SET
    /// that published beside another write's entry leaves both when a CAS
    /// replaces its entry before it scans, so the CAS must scan.
    #[test]
    fn a_cas_unlinks_a_duplicate_entry() {
        let cache = create_test_cache_with_reclaim(OverwriteReclaim::default());
        let ttl = Duration::from_secs(3600);
        cache.set(b"key", b"old", b"", ttl).unwrap();
        let (duplicate, pin) = cache.layers[0]
            .write_item_pinned(b"key", b"other", b"", ttl)
            .unwrap();
        cache
            .hashtable()
            .publish_unscanned(b"key", duplicate.to_location());
        drop(pin);

        let (_, token) = cache.get_with_cas(b"key").unwrap();
        assert_eq!(cache.cas(b"key", b"new", b"", ttl, token), Ok(true));
        assert_eq!(cache.get(b"key").as_deref(), Some(&b"new"[..]));
        assert!(
            cache.layers[0]
                .with_item(duplicate, b"key", |_| ())
                .is_none(),
            "the duplicate's item was not marked deleted"
        );
        assert!(cache.delete(b"key"));
        assert_eq!(cache.get(b"key"), None, "a second entry was left");
    }

    /// CAS on a key that expired after its GETS is NOT_FOUND, not a store.
    ///
    /// CAS checks that the token's location and generation still match and
    /// never reads the item, so the expired item's still-matching token let
    /// it store over the key and bring it back.
    #[test]
    fn cas_on_a_key_that_expired_since_its_gets_is_not_found() {
        let clock = crate::clock::TestClock::start();
        let ttl = Duration::from_secs(60);
        let cache = create_test_cache();
        cache.set(b"k", b"old", b"", ttl).unwrap();
        let (_, token) = cache.get_with_cas(b"k").expect("live at GETS");
        crate::clock::set_virtual_now(clock.now() + 61);
        assert_eq!(
            cache.cas(b"k", b"new", b"", ttl, token),
            Err(CacheError::KeyNotFound)
        );
        assert_eq!(cache.get(b"k"), None, "CAS brought an expired key back");

        // The control: the same CAS before expiry stores.
        crate::clock::set_virtual_now(clock.now());
        let cache = create_test_cache();
        cache.set(b"k", b"old", b"", ttl).unwrap();
        let (_, token) = cache.get_with_cas(b"k").expect("live at GETS");
        assert_eq!(cache.cas(b"k", b"new", b"", ttl, token), Ok(true));
        assert_eq!(cache.get(b"k").as_deref(), Some(&b"new"[..]));
    }

    /// The control: on a live key ADD still refuses and REPLACE still stores.
    #[test]
    fn add_and_replace_on_a_live_key_are_unchanged() {
        let _clock = crate::clock::TestClock::start();
        let ttl = Duration::from_secs(60);
        let cache = create_test_cache();
        cache.set(b"k", b"old", b"", ttl).unwrap();
        assert_eq!(
            cache.add(b"k", b"new", b"", ttl),
            Err(CacheError::KeyExists)
        );
        assert_eq!(cache.get(b"k").as_deref(), Some(&b"old"[..]));
        assert_eq!(cache.replace(b"k", b"new", b"", ttl), Ok(()));
        assert_eq!(cache.get(b"k").as_deref(), Some(&b"new"[..]));
        assert_eq!(cache.add(b"absent", b"v", b"", ttl), Ok(()));
        assert_eq!(
            cache.replace(b"missing", b"v", b"", ttl),
            Err(CacheError::KeyNotFound)
        );
    }

    /// A live key that a read could not reach is retried and left alone.
    ///
    /// Asked directly, because incr only asks after a failed read, and a live
    /// key reads fine: a rule that dropped live keys as if expired would pass
    /// every incr test and delete items caught mid-move.
    #[test]
    fn an_unreadable_live_key_is_retried_not_removed() {
        let _clock = crate::clock::TestClock::start();
        let cache = create_test_cache();
        cache
            .set(b"c", b"10", b"", Duration::from_secs(60))
            .unwrap();
        assert_eq!(cache.retry_unreadable(b"c"), Ok(true));
        assert_eq!(
            cache.get(b"c").as_deref(),
            Some(&b"10"[..]),
            "a live key was dropped"
        );
        assert_eq!(
            cache.retry_unreadable(b"missing"),
            Ok(false),
            "absent is not a retry"
        );
    }

    /// The control: a live counter is not mistaken for an expired one.
    #[test]
    fn incr_on_a_live_counter_is_unchanged() {
        let _clock = crate::clock::TestClock::start();
        let cache = create_test_cache();
        cache
            .set(b"c", b"10", b"", Duration::from_secs(60))
            .unwrap();
        assert_eq!(
            cache.increment(b"c", 1, Some(0), Duration::from_secs(60)),
            Ok(11)
        );
        assert_eq!(
            cache.decrement(b"c", 2, None, Duration::from_secs(60)),
            Ok(9)
        );
    }

    #[test]
    fn a_write_is_not_an_access() {
        let clock = crate::clock::TestClock::start();
        let cache = create_test_cache();
        cache
            .set(b"k", b"v", b"", Duration::from_secs(3600))
            .unwrap();
        assert_eq!(
            cache.frequency(b"k"),
            Some(0),
            "a fresh write has not been read"
        );
        cache
            .set(b"k", b"v2", b"", Duration::from_secs(3600))
            .unwrap();
        assert_eq!(cache.frequency(b"k"), Some(0), "nor has an overwrite");
        clock.tick();
        let _ = cache.get(b"k");
        assert_eq!(cache.frequency(b"k"), Some(1), "one read is one access");
    }

    /// An item set with a TTL of 2^32 + 5 seconds is still readable later:
    /// layer 0 stamps its deadline per item.
    #[test]
    fn a_ttl_past_u32_max_does_not_expire_a_layer_0_item() {
        let clock = crate::clock::TestClock::start();
        let cache = create_test_cache();
        cache
            .set(b"long", b"v", b"", Duration::from_secs((1 << 32) + 5))
            .unwrap();
        for _ in 0..10 {
            clock.tick();
        }
        assert!(cache.get(b"long").is_some());
    }

    /// An item with a TTL past `u32::MAX` seconds is still readable after it
    /// is demoted to layer 1, which buckets it by its remaining TTL.
    #[test]
    #[cfg_attr(
        miri,
        ignore = "hundreds of writes to force a demotion; checks TTL arithmetic, not unsafe code"
    )]
    fn a_ttl_past_u32_max_survives_demotion() {
        let clock = crate::clock::TestClock::start();
        let cache = create_test_cache();
        cache
            .set(b"long", b"v", b"", Duration::from_secs(1 << 33))
            .unwrap();
        let pool_of = |cache: &TieredCache<MultiChoiceHashtable>| {
            let verifier = cache.create_key_verifier();
            cache
                .hashtable
                .lookup(b"long", &verifier)
                .map(|(location, _)| ItemLocation::from_location(location).pool_id())
        };
        let value = vec![0u8; 1024];
        let mut fillers = 0u32;
        while pool_of(&cache) == Some(0) && fillers < 2000 {
            let _ = cache.set(
                format!("f{fillers}").as_bytes(),
                &value,
                b"",
                Duration::from_secs(3600),
            );
            fillers += 1;
        }
        assert_eq!(pool_of(&cache), Some(1), "the item was not demoted");
        for _ in 0..10 {
            clock.tick();
        }
        assert!(cache.get(b"long").is_some());
    }

    fn create_test_cache() -> TieredCache<MultiChoiceHashtable> {
        let hashtable = Arc::new(MultiChoiceHashtable::new(10)); // 2^10 = 1024 buckets

        // Layer 0 must name layer 1 as its demotion target, matching how
        // `SegCacheBuilder` wires the s3fifo topology. Without it,
        // `determine_item_fate` can never demote -- it requires
        // `next_layer.is_some()` -- so eviction discards every item instead
        // of promoting hot ones, making this a FIFO-with-discard cache that
        // only looks like S3-FIFO.
        let fifo_config = LayerConfig::new()
            .with_next_layer(1)
            // 0: promote every item. These fixtures test the main layer, not
            // admission, and a write no longer counts as a read (it did when
            // this was 1).
            .with_demotion_threshold(0);

        let fifo_layer = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024)
            .heap_size(256 * 1024)
            .spare_capacity(0) // No spare for tests
            .config(fifo_config)
            .build()
            .expect("Failed to create FIFO layer");

        let ttl_layer = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(64 * 1024)
            .heap_size(512 * 1024)
            .spare_capacity(0) // No spare for tests
            .build()
            .expect("Failed to create TTL layer");

        TieredCacheBuilder::new(hashtable)
            .with_fifo_layer(fifo_layer)
            .with_ttl_layer(ttl_layer)
            .eviction_threshold(1)
            .build()
    }

    /// Drive a two-layer cache well past capacity, reading each key once so it
    /// qualifies for demotion, and report what the cascade did.
    ///
    /// Reads matter: `determine_item_fate` demotes only at
    /// `freq >= demotion_threshold`, and a write leaves frequency at zero, so
    /// a write-only workload ghosts everything and exercises nothing.
    fn drive_past_capacity(cache: &TieredCache<MultiChoiceHashtable>) -> CacheInternalStats {
        let value = vec![0xABu8; 1024];
        for i in 0..3000u32 {
            let key = format!("key-{i:08}");
            if cache
                .set(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                .is_ok()
            {
                // Raise the frequency so this item is worth promoting.
                let _ = cache.get(key.as_bytes());
            }
        }
        cache.stats().snapshot()
    }

    /// The stall crucible#152 is about is the one a `set` absorbs, so the
    /// histogram times the eviction path rather than every `ensure_space`
    /// call. Most calls return immediately on the free-segment check; timing
    /// those would bury the stall under millions of ~0 ns samples and make
    /// every percentile below the maximum meaningless.
    #[test]
    fn an_eviction_pass_is_timed() {
        let cache = create_test_cache();

        let stats = drive_past_capacity(&cache);

        let samples = stats.eviction_latency.count();
        assert!(
            samples > 0,
            "no eviction pass was timed despite {} demotions and {} evictions",
            stats.demotions,
            stats.evictions,
        );
        assert!(
            stats.eviction_latency.max_ns().is_some(),
            "a timed pass must produce a readable maximum"
        );
    }

    /// The control: a cache under no pressure must record nothing, or the
    /// histogram is measuring `set` rather than eviction and its percentiles
    /// describe the fast path.
    #[test]
    fn a_cache_that_never_evicted_records_no_eviction_latency() {
        let cache = create_test_cache();

        cache
            .set(b"k", b"v", b"", Duration::from_secs(3600))
            .unwrap();

        let stats = cache.stats().snapshot();
        assert_eq!(stats.eviction_latency.count(), 0);
        assert_eq!(stats.eviction_latency.max_ns(), None);
    }

    #[test]
    fn a_two_layer_cache_evicts_from_its_main_layer_once_that_layer_fills() {
        let cache = create_test_cache();

        let stats = drive_past_capacity(&cache);

        // `stats.evictions` only counts a layer with no demotion target, which
        // in this topology is layer 1 alone. Zero means layer 1 was never
        // evicted from at all: it filled once and froze, and every later
        // promotion had nowhere to land.
        assert!(
            stats.evictions > 0,
            "layer 1 never evicted (evictions={}, demotions={}, failures={}); \
             a main cache that stops reclaiming is not a policy, it is a stall",
            stats.evictions,
            stats.demotions,
            stats.demotion_failures,
        );
    }

    #[test]
    fn most_items_chosen_for_demotion_reach_the_main_layer() {
        let cache = create_test_cache();

        let stats = drive_past_capacity(&cache);

        // The demoter discards an item whose target write fails. If the main
        // layer is never reclaimed, that is most of them -- the admission
        // filter keeps selecting hot items and the cache keeps throwing them
        // away, which looks like a working S3-FIFO from the outside.
        assert!(
            stats.demotions > stats.demotion_failures,
            "more demotions were discarded than landed \
             (demotions={}, failures={})",
            stats.demotions,
            stats.demotion_failures,
        );
    }

    #[test]
    fn test_cache_creation() {
        let cache = create_test_cache();
        assert_eq!(cache.layer_count(), 2);
    }

    #[test]
    fn test_set_and_get() {
        let cache = create_test_cache();

        let key = b"test_key";
        let value = b"test_value";

        // Set item
        cache
            .set(key, value, b"", Duration::from_secs(3600))
            .unwrap();

        // Get item
        let result = cache.get(key);
        assert!(result.is_some());
        assert_eq!(result.unwrap(), value);
    }

    #[test]
    fn test_delete() {
        let cache = create_test_cache();

        let key = b"delete_me";
        cache
            .set(key, b"value", b"", Duration::from_secs(3600))
            .unwrap();

        assert!(cache.contains(key));
        assert!(cache.delete(key));
        assert!(!cache.contains(key));
    }

    #[test]
    fn test_add_existing_key() {
        let cache = create_test_cache();

        let key = b"unique_key";
        cache
            .set(key, b"value1", b"", Duration::from_secs(3600))
            .unwrap();

        // ADD should fail for existing key
        let result = cache.add(key, b"value2", b"", Duration::from_secs(3600));
        assert!(matches!(result, Err(CacheError::KeyExists)));
    }

    #[test]
    fn test_replace_nonexistent_key() {
        let cache = create_test_cache();

        let key = b"nonexistent";

        // REPLACE should fail for nonexistent key
        let result = cache.replace(key, b"value", b"", Duration::from_secs(3600));
        assert!(matches!(result, Err(CacheError::KeyNotFound)));
    }

    #[test]
    fn test_replace_existing_key() {
        let cache = create_test_cache();

        let key = b"replace_me";
        cache
            .set(key, b"value1", b"", Duration::from_secs(3600))
            .unwrap();

        // REPLACE should succeed
        cache
            .replace(key, b"value2", b"", Duration::from_secs(3600))
            .unwrap();

        let result = cache.get(key);
        assert_eq!(result.unwrap(), b"value2");
    }

    #[test]
    fn test_contains() {
        let cache = create_test_cache();

        let key = b"exists";
        assert!(!cache.contains(key));

        cache
            .set(key, b"value", b"", Duration::from_secs(3600))
            .unwrap();
        assert!(cache.contains(key));
    }

    #[test]
    fn test_multiple_items() {
        let cache = create_test_cache();

        for i in 0..100 {
            let key = format!("key_{}", i);
            let value = format!("value_{}", i);
            cache
                .set(
                    key.as_bytes(),
                    value.as_bytes(),
                    b"",
                    Duration::from_secs(3600),
                )
                .unwrap();
        }

        for i in 0..100 {
            let key = format!("key_{}", i);
            let value = format!("value_{}", i);
            let result = cache.get(key.as_bytes());
            assert!(result.is_some(), "Key {} not found", key);
            assert_eq!(result.unwrap(), value.as_bytes());
        }
    }

    #[test]
    fn test_ttl() {
        let cache = create_test_cache();

        let key = b"ttl_test";
        cache
            .set(key, b"value", b"", Duration::from_secs(3600))
            .unwrap();

        let ttl = cache.ttl(key);
        assert!(ttl.is_some());
        // TTL should be approximately 3600 seconds (within bucket granularity)
    }

    #[test]
    fn test_with_item() {
        let cache = create_test_cache();

        let key = b"with_item_test";
        let value = b"test_value";
        let optional = b"opt";

        cache
            .set(key, value, optional, Duration::from_secs(3600))
            .unwrap();

        let result = cache.with_item(key, |guard| {
            (
                guard.key().to_vec(),
                guard.value().to_vec(),
                guard.optional().to_vec(),
            )
        });

        assert!(result.is_some());
        let (k, v, o) = result.unwrap();
        assert_eq!(k, key);
        assert_eq!(v, value);
        assert_eq!(o, optional);
    }

    #[test]
    fn test_builder_pattern() {
        let hashtable = Arc::new(MultiChoiceHashtable::new(10));
        let cache = TieredCache::builder(hashtable.clone())
            .eviction_threshold(2)
            .max_eviction_attempts(5)
            .build();

        assert_eq!(cache.layer_count(), 0);
        assert!(Arc::ptr_eq(&cache.hashtable, &hashtable));
    }

    #[test]
    fn test_hashtable_accessor() {
        let cache = create_test_cache();
        let _ht = cache.hashtable();
    }

    #[test]
    fn test_layer_accessors() {
        let cache = create_test_cache();

        // Test layer()
        assert!(cache.layer(0).is_some());
        assert!(cache.layer(1).is_some());
        assert!(cache.layer(2).is_none());
    }

    #[test]
    fn test_layer_mut_accessor() {
        let mut cache = create_test_cache();

        // Test layer_mut()
        assert!(cache.layer_mut(0).is_some());
        assert!(cache.layer_mut(1).is_some());
        assert!(cache.layer_mut(2).is_none());
    }

    #[test]
    fn test_cache_layer_config() {
        let cache = create_test_cache();

        let layer0 = cache.layer(0).unwrap();
        let _config = layer0.config();
    }

    #[test]
    fn test_cache_layer_id() {
        let cache = create_test_cache();

        let layer0 = cache.layer(0).unwrap();
        assert_eq!(layer0.layer_id(), 0);

        let layer1 = cache.layer(1).unwrap();
        assert_eq!(layer1.layer_id(), 1);
    }

    #[test]
    fn test_cache_layer_segment_counts() {
        let cache = create_test_cache();

        let layer0 = cache.layer(0).unwrap();
        let total = layer0.total_segment_count();
        let free = layer0.free_segment_count();
        let used = layer0.used_segment_count();

        assert!(total > 0);
        assert_eq!(total, free + used);
    }

    #[test]
    fn test_cache_layer_pool_id() {
        let cache = create_test_cache();

        let layer0 = cache.layer(0).unwrap();
        assert_eq!(layer0.pool_id(), 0);

        let layer1 = cache.layer(1).unwrap();
        assert_eq!(layer1.pool_id(), 1);
    }

    #[test]
    fn test_evict_from() {
        let cache = create_test_cache();

        // Add enough items to use segments
        for i in 0..50 {
            let key = format!("evict_key_{}", i);
            let value = format!("evict_value_{}", i);
            cache
                .set(
                    key.as_bytes(),
                    value.as_bytes(),
                    b"",
                    Duration::from_secs(3600),
                )
                .unwrap();
        }

        // Try evicting from layer 0
        let _ = cache.evict_from(0);

        // Try evicting from layer 1
        let _ = cache.evict_from(1);

        // Try evicting from nonexistent layer
        assert!(!cache.evict_from(99));
    }

    #[test]
    fn test_expire() {
        let cache = create_test_cache();

        // Add some items
        for i in 0..10 {
            let key = format!("expire_key_{}", i);
            cache
                .set(key.as_bytes(), b"value", b"", Duration::from_secs(3600))
                .unwrap();
        }

        // Run expiration (shouldn't expire anything with 1 hour TTL)
        let expired = cache.expire();
        assert_eq!(expired, 0);
    }

    /// Every reclamation policy must preserve the live set.
    ///
    /// This pins correctness, not benefit. The benefit is a capacity effect
    /// that needs a realistic segment count to appear: at this fixture's
    /// eight segments in layer 1, all three policies return identical
    /// survivor and free-segment counts, because merge already reclaims
    /// everything the workload frees. The measurement that motivated the
    /// policy ran 128 segments on a real trace, and belongs on the rig
    /// rather than here -- a unit test tuned until it showed a difference
    /// would be measuring the tuning.
    #[test]
    fn every_reclamation_policy_preserves_the_live_set() {
        fn survivors(policy: OverwriteReclaim) -> u64 {
            let cache = create_test_cache_with_reclaim(policy);
            let value = vec![0xABu8; 1024];
            for i in 0..200u32 {
                let key = format!("key-{i:08}");
                if cache
                    .set(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                    .is_ok()
                {
                    let _ = cache.get(key.as_bytes());
                }
            }
            // Rewrite repeatedly: every one of these supersedes a copy that
            // is still resident, which is the path that never reclaimed.
            let bigger = vec![0xCDu8; 1024];
            for _round in 0..20 {
                for i in 0..200u32 {
                    let key = format!("key-{i:08}");
                    let _ = cache.set(key.as_bytes(), &bigger, b"", Duration::from_secs(3600));
                }
            }
            let mut alive = 0u64;
            for i in 0..200u32 {
                let key = format!("key-{i:08}");
                if let Some(v) = cache.get(key.as_bytes()) {
                    // The survivor must be the copy written last, or a
                    // policy could "preserve" the live set by serving a
                    // superseded copy.
                    let bytes: &[u8] = &v;
                    assert_eq!(bytes[0], 0xCD, "{policy:?} served a superseded copy");
                    alive += 1;
                }
            }
            alive
        }

        let deferred = survivors(OverwriteReclaim::Deferred);
        for policy in [OverwriteReclaim::FreeEmpty, OverwriteReclaim::Compact] {
            assert_eq!(
                survivors(policy),
                deferred,
                "{policy:?} lost live items the deferred policy kept"
            );
        }
    }

    /// Compaction must relocate items without touching their frequency.
    ///
    /// The counterpart to `a_merge_pass_resets_the_frequency_of_the_items_it_keeps`.
    /// A merge pass judges items and resets what it keeps, which is
    /// Segcache's substitute for aging. Compaction judges nothing -- it
    /// relocates every live item to reclaim dead bytes -- so resetting
    /// there would charge items for a maintenance pass, repeatedly
    /// flattening the frequencies the eviction policy depends on, and more
    /// often the more fragmented the cache is.
    ///
    /// Added because mutating the compaction path to reset left all 607
    /// other tests passing: the distinction was asserted only in a comment.
    #[test]
    fn compaction_relocates_items_without_resetting_their_frequency() {
        // A purpose-built cache rather than the shared fixture. Compaction
        // needs three segments in one TTL bucket, a sealed predecessor, a
        // spare to copy into, and a combined live set under 90% of one
        // segment -- and the shared fixture's eight spare-less segments
        // never satisfy all four, so the first version of this test passed
        // without compacting once.
        let hashtable = Arc::new(MultiChoiceHashtable::new(12));
        let fifo_layer = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(16 * 1024)
            .heap_size(64 * 1024)
            .spare_capacity(0)
            .config(
                LayerConfig::new()
                    .with_next_layer(1)
                    // 0: promote every item. These fixtures test the main layer, not
                    // admission, and a write no longer counts as a read (it did when
                    // this was 1).
                    .with_demotion_threshold(0),
            )
            .build()
            .expect("fifo layer");
        let ttl_layer = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(16 * 1024)
            .heap_size(1024 * 1024)
            .spare_capacity(4)
            .build()
            .expect("ttl layer");
        let cache = TieredCacheBuilder::new(hashtable)
            .with_fifo_layer(fifo_layer)
            .with_ttl_layer(ttl_layer)
            .eviction_threshold(1)
            .overwrite_reclaim(OverwriteReclaim::Compact)
            .build();
        let value = vec![0xABu8; 512];
        let mut keys = Vec::new();
        for i in 0..400u32 {
            let key = format!("comp-{i:08}");
            if cache
                .set(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                .is_ok()
            {
                keys.push(key);
            }
        }
        assert!(!keys.is_empty(), "the fixture must store something");

        // Warm every key well clear of 1. `get` bumps the counter, so the
        // reads are the warming.
        for key in &keys {
            for _ in 0..6 {
                let _ = cache.get(key.as_bytes());
            }
        }

        // Delete most of them. `delete` runs the compaction path directly,
        // and draining segments this hard is what puts adjacent pairs under
        // the combined-live bound so a pass can actually fire.
        let survivors: Vec<&String> = keys.iter().step_by(8).collect();
        for key in &keys {
            if !survivors.contains(&key) {
                cache.delete(key.as_bytes());
            }
        }

        // The survivors are what compaction relocated. Their frequency must
        // be whatever the warming reads left it at, never reset to 1. Read
        // through `frequency`, not `get`, which would bump it.
        let mut checked = 0;
        let mut at_floor = 0;
        for key in survivors {
            if let Some(freq) = cache.frequency(key.as_bytes()) {
                checked += 1;
                if freq <= 1 {
                    at_floor += 1;
                }
            }
        }
        // Without this the test is vacuous: if no compaction ran, nothing
        // was relocated and every frequency is trivially intact. The
        // mutation that resets frequency during compaction passed the first
        // version of this test for exactly that reason.
        assert!(
            cache.stats().snapshot().compactions > 0,
            "no compaction ran, so this fixture proves nothing about what \
             compaction does to frequencies"
        );
        assert!(checked > 0, "some untouched keys must still be resident");
        assert_eq!(
            at_floor, 0,
            "{at_floor} of {checked} untouched items came back at frequency \
             1 or below: compaction reset what it merely relocated"
        );
    }

    /// The compaction counter must count compactions, not delete calls.
    ///
    /// `delete` runs the compaction path on every call regardless of
    /// `OverwriteReclaim`, so "a delete happened" and "a compaction ran" are
    /// easy to conflate -- and a counter incremented once per delete passes
    /// every test that only asks whether it is above zero. That matters
    /// because this counter is what answers "is compaction reachable on
    /// this workload at all", where a false yes is worse than no counter.
    ///
    /// The control is a working set too small to fill three segments.
    /// `try_compact_segment` needs a segment with a sealed *predecessor*
    /// that is not the bucket tail, so it returns early when
    /// `bucket.segment_count() < 3` -- while the deletes still run exactly
    /// as they do in the other arm.
    ///
    /// An earlier version used a layer with no spare capacity, on the
    /// assumption that compaction could not reserve a destination. It can:
    /// the pool hands out free segments, and that arm compacted nine times.
    #[test]
    fn the_compaction_counter_counts_passes_not_deletes() {
        let build = || {
            let hashtable = Arc::new(MultiChoiceHashtable::new(12));
            let fifo_layer = FifoLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(16 * 1024)
                .heap_size(64 * 1024)
                .spare_capacity(0)
                .config(
                    LayerConfig::new()
                        .with_next_layer(1)
                        // 0: promote every item. These fixtures test the main layer, not
                        // admission, and a write no longer counts as a read (it did when
                        // this was 1).
                        .with_demotion_threshold(0),
                )
                .build()
                .expect("fifo layer");
            let ttl_layer = TtlLayerBuilder::new()
                .layer_id(1)
                .pool_id(1)
                .segment_size(16 * 1024)
                .heap_size(1024 * 1024)
                .spare_capacity(4)
                .build()
                .expect("ttl layer");
            TieredCacheBuilder::new(hashtable)
                .with_fifo_layer(fifo_layer)
                .with_ttl_layer(ttl_layer)
                .eviction_threshold(1)
                .overwrite_reclaim(OverwriteReclaim::Compact)
                .build()
        };

        // (compactions, deletes issued, segments released)
        let run = |n_items: u32| -> (u64, u64, u64) {
            let cache = build();
            let value = vec![0xABu8; 512];
            let mut keys = Vec::new();
            for i in 0..n_items {
                let key = format!("cnt-{i:08}");
                if cache
                    .set(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                    .is_ok()
                {
                    keys.push(key);
                }
            }
            for key in &keys {
                for _ in 0..6 {
                    let _ = cache.get(key.as_bytes());
                }
            }
            let survivors: Vec<&String> = keys.iter().step_by(8).collect();
            let free_before = cache.ram_free_segment_count();
            let mut deletes = 0u64;
            for key in &keys {
                if !survivors.contains(&key) {
                    cache.delete(key.as_bytes());
                    deletes += 1;
                }
            }
            let released = cache.ram_free_segment_count().saturating_sub(free_before);
            (cache.stats().snapshot().compactions, deletes, released)
        };

        let (many, deletes, released) = run(400);
        let (few, deletes_control, _) = run(16);

        assert!(deletes > 0 && deletes_control > 0, "both arms must delete");
        assert!(
            many > 0,
            "the large arm must actually compact, or the control proves nothing"
        );
        assert_eq!(
            few, 0,
            "a working set under three segments cannot compact -- {few} were \
             counted across {deletes_control} deletes, so the counter is \
             tracking delete calls rather than compaction passes"
        );
        // A real pass retires two segments and takes one spare, so it nets
        // one release. Deletes release segments too, by emptying them, which
        // only makes this a looser bound -- and it still catches a count
        // that reports a pass whenever it merely reaches the call site,
        // which is what "compaction happened" degrades into otherwise.
        assert!(
            many <= released,
            "each compaction nets one released segment, so {many} passes \
             cannot be reconciled with {released} segments released across \
             {deletes} deletes -- the counter is reporting attempts, not passes"
        );
    }

    /// Every allocating write must reach expiry, not just `set`.
    ///
    /// `ensure_space` is where expiry is attempted, and it is called by
    /// `set`, `begin_segment_set`, `add`, `replace` and `cas` -- with
    /// `append` and `prepend` reaching it through `set`. That list is easy
    /// to read off the code and easy to be wrong about: a write path added
    /// later that allocates without calling `ensure_space` would evict
    /// live data while expired data sat there, and nothing would say so.
    ///
    /// So this exercises the paths rather than reading them.
    #[test]
    fn every_allocating_write_path_expires_before_it_evicts() {
        type Cache = TieredCache<MultiChoiceHashtable>;
        // (name, prepare, exercise). Anything the op needs in place runs in
        // `prepare`, before the TTL lapses, so the only write happening
        // against an all-expired cache is the one under test. Doing that
        // setup afterwards consumes the expired supply itself, and the op is
        // then measured evicting for space its own preamble used -- which is
        // what the first version did, and it read as `append` bypassing
        // expiry entirely.
        type Op = (
            &'static str,
            fn(&Cache, &[u8], &[u8]),
            fn(&Cache, &[u8], &[u8]) -> bool,
        );
        let ops: &[Op] = &[
            (
                "set",
                |_, _, _| {},
                |c, k, v| c.set(k, v, b"", Duration::from_secs(3600)).is_ok(),
            ),
            (
                "add",
                |_, _, _| {},
                |c, k, v| c.add(k, v, b"", Duration::from_secs(3600)).is_ok(),
            ),
            (
                "append",
                |c, k, v| {
                    let _ = c.set(k, v, b"", Duration::from_secs(3600));
                },
                |c, k, v| c.append(k, v).is_ok(),
            ),
            (
                "replace",
                |c, k, v| {
                    let _ = c.set(k, v, b"", Duration::from_secs(3600));
                },
                |c, k, v| c.replace(k, v, b"", Duration::from_secs(3600)).is_ok(),
            ),
        ];

        for (name, prepare, exercise) in ops {
            let clock = crate::clock::TestClock::start();
            let hashtable = Arc::new(MultiChoiceHashtable::new(12));
            let ttl_layer = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(16 * 1024)
                .heap_size(256 * 1024)
                .spare_capacity(2)
                .build()
                .expect("ttl layer");
            let cache = TieredCacheBuilder::new(hashtable)
                .with_ttl_layer(ttl_layer)
                .eviction_threshold(1)
                .overwrite_reclaim(OverwriteReclaim::Deferred)
                .build();
            let value = vec![0xEEu8; 512];

            for i in 0..2000u32 {
                let key = format!("{name}-{i:08}");
                let _ = cache.set(key.as_bytes(), &value, b"", Duration::from_secs(60));
            }
            // Whatever the op needs present, written while nothing has
            // expired yet.
            for i in 0..200u32 {
                let key = format!("{name}-after-{i:08}");
                prepare(&cache, key.as_bytes(), &value);
            }

            let evictions_before = cache.stats().snapshot().evictions;
            let expirations_before = cache.stats().snapshot().expirations;
            for _ in 0..600 {
                clock.tick();
            }

            let mut applied = 0;
            for i in 0..200u32 {
                let key = format!("{name}-after-{i:08}");
                if exercise(&cache, key.as_bytes(), &value) {
                    applied += 1;
                }
            }
            assert!(applied > 0, "{name} never succeeded, so it proved nothing");

            let after = cache.stats().snapshot();
            assert!(
                after.expirations > expirations_before,
                "{name} made space without reaching expiry: expirations stayed \
                 at {expirations_before}"
            );
            assert_eq!(
                after.evictions, evictions_before,
                "{name} evicted live data while expired data was available"
            );
        }
    }

    /// A TTL is a ceiling: an item may expire early, never be served late.
    ///
    /// A TTL layer judges expiry per segment, so a segment's deadline is
    /// what every item in it gets. A bucket covers a range of TTLs and
    /// stamps its segments with one of them; if that is above the range's
    /// minimum, an item whose TTL sits at the bottom of its bucket is served
    /// past it. The first item into a fresh segment is written in the
    /// second the segment is stamped, so it exposes any excess exactly.
    #[test]
    fn a_ttl_bucket_never_rounds_a_ttl_up() {
        let _clock = crate::clock::TestClock::start();
        const T0: u32 = 1_000_000;
        // Exact multiples of each tier's width: the bottom of their bucket.
        for ttl in [8u32, 64, 128, 2048, 32768] {
            crate::clock::set_virtual_now(T0);
            let hashtable = Arc::new(MultiChoiceHashtable::new(12));
            let ttl_layer = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(64 * 1024)
                .heap_size(1024 * 1024)
                .build()
                .expect("ttl layer");
            let cache = TieredCacheBuilder::new(hashtable)
                .with_ttl_layer(ttl_layer)
                .build();

            cache
                .set(b"exact", b"v", b"", Duration::from_secs(ttl.into()))
                .expect("set");
            crate::clock::set_virtual_now(T0 + ttl - 1);
            assert!(
                cache.get(b"exact").is_some(),
                "a {ttl}s item expired before its TTL, so this is not testing the ceiling"
            );
            crate::clock::set_virtual_now(T0 + ttl);
            assert!(
                cache.get(b"exact").is_none(),
                "an item with a {ttl}s TTL was served {ttl}s after it was written"
            );
        }
    }

    /// Memory pressure must try expiry before it evicts.
    ///
    /// Reclaiming an expired segment costs nothing and destroys nothing
    /// live; an eviction pass copies survivors and discards the rest. So a
    /// cache whose contents have all expired should make room by expiring,
    /// and evict not at all. Doing it the other way round throws away live
    /// data to make space that dead data was already holding.
    ///
    /// This is also what makes proactive expiration reachable at all in a
    /// benchmark. `expire()` is a public method neither engine calls
    /// internally, so unless pressure triggers it, the TTL-bucket design's
    /// whole advantage is switched off in every measurement.
    #[test]
    fn memory_pressure_expires_before_it_evicts() {
        let clock = crate::clock::TestClock::start();
        // A single TTL layer, matching `policy = "merge"`. The shared
        // tiered fixture will not do: its layer 0 is a FIFO layer whose
        // `expire` returns 0 by construction ("items are checked on read"),
        // and items only reach the TTL layer by demotion, which needs a
        // frequency above the threshold. Nothing here is ever read, so in
        // the tiered shape every item stays where expiry cannot see it.
        let hashtable = Arc::new(MultiChoiceHashtable::new(12));
        let ttl_layer = TtlLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(16 * 1024)
            .heap_size(256 * 1024)
            .spare_capacity(2)
            .build()
            .expect("ttl layer");
        let cache = TieredCacheBuilder::new(hashtable)
            .with_ttl_layer(ttl_layer)
            .eviction_threshold(1)
            .overwrite_reclaim(OverwriteReclaim::Deferred)
            .build();
        let value = vec![0xEEu8; 512];

        // Enough to fill the heap several times over. A fixture that merely
        // fits never calls the space-making path at all, so expiry is never
        // reached and the test reads as "expiry does not run" when what it
        // showed was "there was nothing to reclaim".
        let mut stored = 0u32;
        for i in 0..2000u32 {
            let key = format!("exp-{i:08}");
            if cache
                .set(key.as_bytes(), &value, b"", Duration::from_secs(60))
                .is_ok()
            {
                stored += 1;
            }
        }
        assert!(stored > 0, "the fixture must store something");

        let evictions_before = cache.stats().snapshot().evictions;

        // Everything is now dead. The next write needs space, and there is
        // a segment's worth of expired bytes to take it from.
        for _ in 0..600 {
            clock.tick();
        }
        // A batch, not a single write: whether any one `set` meets pressure
        // depends on where the fill happened to leave the free count, and a
        // write that simply fits never reaches the space-making path at all.
        for i in 0..200u32 {
            let key = format!("after-{i:08}");
            cache
                .set(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                .expect("a write must succeed when every resident item has expired");
        }

        let after = cache.stats().snapshot();
        assert!(
            after.expirations > 0,
            "pressure against a cache of expired items must reclaim by \
             expiry: {} expirations",
            after.expirations
        );
        assert_eq!(
            after.evictions, evictions_before,
            "and must not evict to do it: evictions went from \
             {evictions_before} to {}",
            after.evictions
        );
    }

    /// Occupancy must be reported per segment, not as a cache-wide mean.
    ///
    /// Compaction pairs two adjacent sealed segments, so what decides
    /// whether it can fire is where individual segments sit, not the
    /// average. A version of this that returned `live / capacity` over the
    /// whole cache would report the same single number for a cache of
    /// uniformly half-full segments and for one holding full segments
    /// beside empty ones -- and only the second has pairs to compact.
    ///
    /// Not covered here: the `is_freed` filter. Nothing in this fixture
    /// reaches the free queue, so a version counting freed segments passes.
    /// That filter is exercised by the resident-byte tests instead.
    #[test]
    fn segment_occupancy_locates_segments_rather_than_averaging_them() {
        let cache = create_test_cache_with_reclaim(OverwriteReclaim::Deferred);
        let value = vec![0xCDu8; 1024];
        let mut stored = Vec::new();
        for i in 0..150u32 {
            let key = format!("occ-{i:08}");
            if cache
                .set(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                .is_ok()
            {
                stored.push(key);
            }
        }
        assert!(!stored.is_empty(), "the fixture must store something");

        let full = cache.segment_occupancy();
        let occupied: u64 = full.iter().sum();
        assert!(occupied > 0, "a filled cache has non-free segments");
        assert_eq!(
            occupied,
            full.iter().sum::<u64>(),
            "every counted segment lands in exactly one decile"
        );
        // Freshly written segments are densely packed, so the mass sits high.
        let high: u64 = full[5..].iter().sum();
        assert!(
            high > 0,
            "freshly filled segments should sit in the upper deciles: {full:?}"
        );

        // Items are appended in order, so deleting a prefix of the keys
        // empties the earliest segments and leaves the later ones untouched.
        // That is deliberately bimodal: drained segments at the bottom, full
        // ones at the top, and nothing in between.
        for key in stored.iter().take(stored.len() / 2) {
            cache.delete(key.as_bytes());
        }
        let sparse = cache.segment_occupancy();

        // The load-bearing assertion. Any cache-wide ratio -- however it is
        // computed -- is a single number, so it can only ever populate a
        // single bucket. Two modes several deciles apart cannot come from a
        // mean, which is what makes this reject the averaged version rather
        // than merely agreeing with it.
        let occupied: Vec<usize> = (0..10).filter(|&i| sparse[i] > 0).collect();
        let span = occupied.last().unwrap() - occupied.first().unwrap();
        assert!(
            span >= 5,
            "draining a prefix leaves emptied segments far below untouched \
             ones, and a mean could not show that spread: {full:?} became \
             {sparse:?}"
        );
        // ...and the spread has to be caused by the deletions, not merely
        // present beforehand. The partially-filled tail segment already sits
        // well below the sealed ones, so a version reading `write_offset`
        // instead of `live_bytes` would satisfy the span check while being
        // blind to every delete.
        assert!(
            sparse[0] > full[0],
            "emptied segments must fall into the bottom decile, which bytes \
             written rather than bytes live would never show: {full:?} \
             became {sparse:?}"
        );
    }

    /// The three byte figures must tell apart the two things that look
    /// identical in a resident-item count.
    ///
    /// Overwriting the same keys leaves superseded copies behind: the
    /// segments stay just as full of written bytes, but fewer of those bytes
    /// are live. A resident-item count cannot see that -- the live set is
    /// unchanged -- while `live / written` drops. That is the distinction
    /// the metric exists to make.
    #[test]
    fn written_and_live_bytes_separate_packing_from_reclamation() {
        let cache = create_test_cache_with_reclaim(OverwriteReclaim::Deferred);
        let value = vec![0xABu8; 1024];
        for i in 0..150u32 {
            let key = format!("key-{i:08}");
            if cache
                .set(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                .is_ok()
            {
                let _ = cache.get(key.as_bytes());
            }
        }
        let (live_before, written_before, capacity) = cache.resident_bytes();
        assert!(capacity > 0, "a built cache has segment capacity");
        assert!(
            live_before > 0 && written_before >= live_before,
            "live {live_before} cannot exceed written {written_before}"
        );

        // Same keys, same sizes: the live set does not grow, but each write
        // appends a new copy and strands the previous one.
        for _round in 0..12 {
            for i in 0..150u32 {
                let key = format!("key-{i:08}");
                let _ = cache.set(key.as_bytes(), &value, b"", Duration::from_secs(3600));
            }
        }
        let (live_after, written_after, _) = cache.resident_bytes();

        let before = live_before as f64 / written_before as f64;
        let after = live_after as f64 / written_after as f64;
        assert!(
            after < before,
            "overwriting should lower the live share of written bytes: \
             {after:.3} against {before:.3}"
        );
    }

    /// Every resident item must be reachable through the hashtable.
    ///
    /// A lookup that loses an item it still holds produces exactly the
    /// signature that is otherwise hard to explain: residency unchanged,
    /// miss ratio higher. The item stays live in its segment, counted by
    /// `resident_items`, while reads for it miss -- so capacity looks fine
    /// and hit ratio does not.
    ///
    /// Sized to fit without eviction, so any shortfall is the index losing
    /// track rather than the policy discarding.
    #[test]
    fn every_resident_item_is_reachable_by_lookup() {
        let cache = create_test_cache();
        let value = vec![0xABu8; 256];

        let mut stored = 0u64;
        for i in 0..400u32 {
            let key = format!("reach-{i:08}");
            if cache
                .set(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                .is_ok()
            {
                stored += 1;
            }
        }

        let mut found = 0u64;
        for i in 0..400u32 {
            let key = format!("reach-{i:08}");
            if cache.get(key.as_bytes()).is_some() {
                found += 1;
            }
        }

        let resident = cache.resident_items();
        assert_eq!(
            found,
            resident,
            "{resident} items are resident but only {found} read back; \
             {} are held but unreachable",
            resident.saturating_sub(found)
        );
        assert_eq!(found, stored, "{stored} stored, {found} read back");
    }

    /// The same invariant after items have been relocated.
    ///
    /// This failed alongside `every_resident_item_should_be_reachable_after_merge`
    /// until `resident_items` stopped counting freed segments; that fix is
    /// what either test now guards.
    ///
    /// Merge copies survivors into a new segment and demotion moves them
    /// between layers; both must re-point the index. A relocation that
    /// updated the segment but not the hashtable would leave the item live
    /// and counted while reads for it miss, and the unpressured case above
    /// would never catch it because nothing moves there.
    #[test]
    fn resident_items_stay_reachable_after_eviction_and_demotion() {
        let cache = create_test_cache();
        let value = vec![0xABu8; 1024];

        // Well past capacity, reading each key so it carries a frequency
        // and demotes rather than being discarded out of layer 0.
        for i in 0..3000u32 {
            let key = format!("moved-{i:08}");
            if cache
                .set(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                .is_ok()
            {
                let _ = cache.get(key.as_bytes());
            }
        }

        let stats = cache.stats().snapshot();
        assert!(
            stats.evictions > 0,
            "the fixture must actually evict for this to test anything"
        );

        let mut found = 0u64;
        for i in 0..3000u32 {
            let key = format!("moved-{i:08}");
            if cache.get(key.as_bytes()).is_some() {
                found += 1;
            }
        }
        let resident = cache.resident_items();

        assert_eq!(
            found,
            resident,
            "after {} evictions and {} demotions: {resident} resident but {found} \
             reachable, so {} are held and unreachable",
            stats.evictions,
            stats.demotions,
            resident.saturating_sub(found)
        );
    }

    /// Every item the cache reports as resident should be reachable.
    ///
    /// Single layer with merge eviction and no demotion, which is the shape
    /// `policy = "merge"` builds. `resident_items` used to count segments
    /// sitting in the free queue, whose counters survive until they are
    /// reserved again, so it over-reported by about two segments' worth --
    /// roughly 126 items regardless of heap size. The items were evicted
    /// correctly; the count was wrong.
    ///
    /// Sixteen segments, because the gap is a near-constant absolute number
    /// and so is largest, relatively, on the smallest cache: 25.6% of
    /// residency here against 1.6% at 128 segments. Two thousand writes is
    /// about twice what the heap holds, enough to keep eviction running.
    /// Reinstating the bug (`is_freed` always false) fails this at 982
    /// resident, 858 reachable. It is also a twelfth of the work of the
    /// 128-segment version this replaced, which Miri could not finish
    /// inside the CI job's timeout.
    ///
    /// See `report_unreachable_resident_items_by_heap_size` for the numbers.
    #[test]
    fn every_resident_item_should_be_reachable_after_merge() {
        let hashtable = Arc::new(MultiChoiceHashtable::new(16));
        let layer = TtlLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024)
            .heap_size(1024 * 1024)
            .spare_capacity(4)
            .config(
                LayerConfig::new()
                    .with_eviction_strategy(EvictionStrategy::Merge(MergeConfig::default())),
            )
            .build()
            .expect("ttl layer");
        let cache = TieredCacheBuilder::new(hashtable)
            .with_ttl_layer(layer)
            .eviction_threshold(1)
            .build();

        let value = vec![0xABu8; 1024];
        for i in 0..2000u32 {
            let key = format!("k-{i:08}");
            if cache
                .set(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                .is_ok()
            {
                let _ = cache.get(key.as_bytes());
            }
        }
        let mut found = 0u64;
        for i in 0..2000u32 {
            let key = format!("k-{i:08}");
            if cache.get(key.as_bytes()).is_some() {
                found += 1;
            }
        }
        let resident = cache.resident_items();
        assert_eq!(
            found,
            resident,
            "{resident} resident but {found} reachable: {} items held outside the index",
            resident.saturating_sub(found)
        );
    }

    /// Does capacity drift away over many eviction cycles?
    ///
    /// The freed-segment counters were an accounting fault, not a leak --
    /// those segments are in the free queue and get reused. This checks
    /// that claim the only way that matters: run far more eviction cycles
    /// than the cache has segments and see whether usable capacity, or the
    /// items it holds, decays.
    #[test]
    #[ignore = "diagnostic: run explicitly with --ignored"]
    fn report_capacity_drift_over_eviction_cycles() {
        let hashtable = Arc::new(MultiChoiceHashtable::new(16));
        let layer = TtlLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024)
            .heap_size(8 * 1024 * 1024)
            .spare_capacity(4)
            .config(
                LayerConfig::new()
                    .with_eviction_strategy(EvictionStrategy::Merge(MergeConfig::default())),
            )
            .build()
            .expect("ttl layer");
        let cache = TieredCacheBuilder::new(hashtable)
            .with_ttl_layer(layer)
            .eviction_threshold(1)
            .build();

        let value = vec![0xABu8; 1024];
        let mut written = 0u32;
        eprintln!(
            "  {:>9}{:>12}{:>11}{:>12}{:>10}",
            "writes", "evictions", "resident", "live MiB", "free segs"
        );
        for round in 1..=6u32 {
            for _ in 0..20000 {
                let key = format!("k-{written:08}");
                if cache
                    .set(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                    .is_ok()
                {
                    let _ = cache.get(key.as_bytes());
                }
                written += 1;
            }
            let (live, _w, _c) = cache.resident_bytes();
            eprintln!(
                "  {:>9}{:>12}{:>11}{:>12.2}{:>10}",
                round * 20000,
                cache.stats().snapshot().evictions,
                cache.resident_items(),
                live as f64 / (1024.0 * 1024.0),
                cache.ram_free_segment_count()
            );
        }
    }

    /// Where the unreachable items actually live, by segment state.
    ///
    /// `resident_items` walks every segment the pool addresses, so anything
    /// holding live items counts regardless of whether the chain still
    /// points at it. This says which state the strays are parked in, which
    /// is the difference between "pending release" and "leaked".
    #[test]
    #[ignore = "diagnostic: run explicitly with --ignored"]
    fn report_stranded_items_by_segment_state() {
        let hashtable = Arc::new(MultiChoiceHashtable::new(16));
        let layer = TtlLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024)
            .heap_size(8 * 1024 * 1024)
            .spare_capacity(4)
            .config(
                LayerConfig::new()
                    .with_eviction_strategy(EvictionStrategy::Merge(MergeConfig::default())),
            )
            .build()
            .expect("ttl layer");
        let cache = TieredCacheBuilder::new(hashtable)
            .with_ttl_layer(layer)
            .eviction_threshold(1)
            .build();

        let value = vec![0xABu8; 1024];
        for i in 0..24000u32 {
            let key = format!("k-{i:08}");
            if cache
                .set(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                .is_ok()
            {
                let _ = cache.get(key.as_bytes());
            }
        }
        let mut found = 0u64;
        for i in 0..24000u32 {
            let key = format!("k-{i:08}");
            if cache.get(key.as_bytes()).is_some() {
                found += 1;
            }
        }

        let layer = cache.layer(0).expect("layer 0");
        let mut by_state: std::collections::BTreeMap<String, (u32, u32)> =
            std::collections::BTreeMap::new();
        for id in 0..layer.total_segment_count() as u32 {
            if let Some(seg) = layer.get_segment(id) {
                let items = seg.live_items();
                if items == 0 {
                    continue;
                }
                let e = by_state
                    .entry(format!("{:?}", seg.state()))
                    .or_insert((0, 0));
                e.0 += 1;
                e.1 += items;
            }
        }
        eprintln!(
            "  resident {} / reachable {found} -> {} unreachable",
            cache.resident_items(),
            cache.resident_items().saturating_sub(found)
        );
        for (state, (segs, items)) in by_state {
            eprintln!("    {state:<16} {segs:>4} segments, {items:>7} live items");
        }
    }

    /// How many resident items are unreachable, across heap sizes.
    ///
    /// Single layer with merge eviction and no demotion -- the shape
    /// `policy = "merge"` actually builds. Reports rather than asserts,
    /// because the question being answered is whether the shortfall scales
    /// with the segment count or is an artifact of a cramped fixture.
    #[test]
    #[ignore = "diagnostic: run explicitly with --ignored"]
    fn report_unreachable_resident_items_by_heap_size() {
        for (heap_mb, power) in [(1usize, 12u8), (4, 14), (8, 16)] {
            let hashtable = Arc::new(MultiChoiceHashtable::new(power));
            let layer = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(64 * 1024)
                .heap_size(heap_mb * 1024 * 1024)
                .spare_capacity(4)
                .config(
                    LayerConfig::new()
                        .with_eviction_strategy(EvictionStrategy::Merge(MergeConfig::default())),
                )
                .build()
                .expect("ttl layer");
            let cache = TieredCacheBuilder::new(hashtable)
                .with_ttl_layer(layer)
                .eviction_threshold(1)
                .build();

            let value = vec![0xABu8; 1024];
            let n = heap_mb as u32 * 3000;
            for i in 0..n {
                let key = format!("k-{i:08}");
                if cache
                    .set(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                    .is_ok()
                {
                    let _ = cache.get(key.as_bytes());
                }
            }
            let mut found = 0u64;
            for i in 0..n {
                let key = format!("k-{i:08}");
                if cache.get(key.as_bytes()).is_some() {
                    found += 1;
                }
            }
            let resident = cache.resident_items();
            let evictions = cache.stats().snapshot().evictions;
            let segments = heap_mb * 1024 / 64;
            eprintln!(
                "  {heap_mb} MiB ({segments} segments, {evictions} evictions): \
                 {resident} resident, {found} reachable, {} unreachable ({:.1}%)",
                resident.saturating_sub(found),
                100.0 * resident.saturating_sub(found) as f64 / resident.max(1) as f64
            );
        }
    }

    #[test]
    fn test_frequency() {
        let cache = create_test_cache();

        let key = b"freq_test";
        cache
            .set(key, b"value", b"", Duration::from_secs(3600))
            .unwrap();

        // Access to increment frequency
        let _ = cache.get(key);
        let _ = cache.get(key);

        let freq = cache.frequency(key);
        assert!(freq.is_some());
    }

    #[test]
    fn test_get_nonexistent() {
        let cache = create_test_cache();
        assert!(cache.get(b"nonexistent").is_none());
    }

    #[test]
    fn test_delete_nonexistent() {
        let cache = create_test_cache();
        assert!(!cache.delete(b"nonexistent"));
    }

    #[test]
    fn test_ttl_nonexistent() {
        let cache = create_test_cache();
        assert!(cache.ttl(b"nonexistent").is_none());
    }

    #[test]
    fn test_frequency_nonexistent() {
        let cache = create_test_cache();
        assert!(cache.frequency(b"nonexistent").is_none());
    }

    #[test]
    fn test_with_item_nonexistent() {
        let cache = create_test_cache();
        let result: Option<()> = cache.with_item(b"nonexistent", |_| ());
        assert!(result.is_none());
    }

    #[test]
    fn test_add_new_key() {
        let cache = create_test_cache();

        let key = b"add_new";
        let result = cache.add(key, b"value", b"", Duration::from_secs(3600));
        assert!(result.is_ok());

        assert!(cache.contains(key));
    }

    #[test]
    fn test_set_overwrites() {
        let cache = create_test_cache();

        let key = b"overwrite";
        cache
            .set(key, b"value1", b"", Duration::from_secs(3600))
            .unwrap();
        cache
            .set(key, b"value2", b"", Duration::from_secs(3600))
            .unwrap();

        let result = cache.get(key);
        assert_eq!(result.unwrap(), b"value2");
    }

    #[test]
    fn test_builder_with_layer() {
        let hashtable = Arc::new(MultiChoiceHashtable::new(10));

        let fifo_layer = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024)
            .heap_size(256 * 1024)
            .spare_capacity(0) // No spare for tests
            .build()
            .expect("Failed to create FIFO layer");

        let cache = TieredCacheBuilder::new(hashtable)
            .with_layer(CacheLayer::Fifo(fifo_layer))
            .build();

        assert_eq!(cache.layer_count(), 1);
    }

    // TTL layer specific tests to improve coverage

    fn create_ttl_only_cache() -> TieredCache<MultiChoiceHashtable> {
        let hashtable = Arc::new(MultiChoiceHashtable::new(10));

        let ttl_layer = TtlLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024)
            .heap_size(256 * 1024)
            .spare_capacity(0) // No spare for tests
            .build()
            .expect("Failed to create TTL layer");

        TieredCacheBuilder::new(hashtable)
            .with_ttl_layer(ttl_layer)
            .eviction_threshold(1)
            .build()
    }

    #[test]
    fn test_ttl_layer_write_item() {
        let cache = create_ttl_only_cache();

        let key = b"ttl_key";
        cache
            .set(key, b"value", b"", Duration::from_secs(3600))
            .unwrap();

        assert!(cache.contains(key));
    }

    #[test]
    fn test_ttl_layer_get_item() {
        let cache = create_ttl_only_cache();

        let key = b"ttl_get";
        cache
            .set(key, b"value", b"", Duration::from_secs(3600))
            .unwrap();

        let result = cache.get(key);
        assert!(result.is_some());
    }

    #[test]
    fn test_ttl_layer_with_item() {
        let cache = create_ttl_only_cache();

        let key = b"ttl_with";
        cache
            .set(key, b"value", b"opt", Duration::from_secs(3600))
            .unwrap();

        let result = cache.with_item(key, |guard| guard.value().to_vec());
        assert_eq!(result.unwrap(), b"value");
    }

    #[test]
    fn test_ttl_layer_mark_deleted() {
        let cache = create_ttl_only_cache();

        let key = b"ttl_delete";
        cache
            .set(key, b"value", b"", Duration::from_secs(3600))
            .unwrap();

        assert!(cache.delete(key));
        assert!(!cache.contains(key));
    }

    #[test]
    fn test_ttl_layer_item_ttl() {
        let cache = create_ttl_only_cache();

        let key = b"ttl_check";
        cache
            .set(key, b"value", b"", Duration::from_secs(3600))
            .unwrap();

        let ttl = cache.ttl(key);
        assert!(ttl.is_some());
    }

    #[test]
    fn test_ttl_layer_segment_counts() {
        let cache = create_ttl_only_cache();

        let layer = cache.layer(0).unwrap();
        let total = layer.total_segment_count();
        let free = layer.free_segment_count();
        let used = layer.used_segment_count();

        assert!(total > 0);
        assert_eq!(total, free + used);
    }

    #[test]
    fn test_ttl_layer_evict() {
        let cache = create_ttl_only_cache();

        // Fill up with items
        for i in 0..100 {
            let key = format!("ttl_evict_{}", i);
            let _ = cache.set(key.as_bytes(), b"value", b"", Duration::from_secs(3600));
        }

        // Try evict
        let _ = cache.evict_from(0);
    }

    #[test]
    fn test_ttl_layer_expire() {
        let cache = create_ttl_only_cache();

        for i in 0..10 {
            let key = format!("ttl_expire_{}", i);
            cache
                .set(key.as_bytes(), b"value", b"", Duration::from_secs(3600))
                .unwrap();
        }

        let expired = cache.expire();
        assert_eq!(expired, 0);
    }

    #[test]
    fn test_ttl_layer_config() {
        let cache = create_ttl_only_cache();

        let layer = cache.layer(0).unwrap();
        let _config = layer.config();
    }

    #[test]
    fn test_ttl_layer_pool_id() {
        let cache = create_ttl_only_cache();

        let layer = cache.layer(0).unwrap();
        assert_eq!(layer.pool_id(), 0);
    }

    #[test]
    fn test_ttl_layer_get_segment() {
        let cache = create_ttl_only_cache();

        // Add item to allocate a segment
        cache
            .set(b"seg_test", b"value", b"", Duration::from_secs(3600))
            .unwrap();

        let layer = cache.layer(0).unwrap();
        // Segment 0 should exist after writing
        let _segment = layer.get_segment(0);
    }

    #[test]
    fn resident_items_counts_inserted_small_items_without_overcounting() {
        let cache = create_ttl_only_cache();

        let num_items = 20;
        for i in 0..num_items {
            let key = format!("resident_{i}");
            cache
                .set(key.as_bytes(), b"v", b"", Duration::from_secs(3600))
                .unwrap();
        }

        let resident = cache.resident_items();
        assert!(
            resident > 0,
            "expected resident_items > 0 after inserting {num_items} items, got {resident}"
        );
        assert!(
            resident <= num_items as u64,
            "expected resident_items <= {num_items} inserted items, got {resident}"
        );
    }

    #[test]
    fn ram_segment_counts_report_free_and_total_across_ram_layers() {
        let cache = create_test_cache();

        let total = cache.ram_total_segment_count();
        let free = cache.ram_free_segment_count();

        assert!(total > 0);
        assert!(free <= total);
        assert_eq!(
            total,
            cache.layer(0).unwrap().total_segment_count() as u64
                + cache.layer(1).unwrap().total_segment_count() as u64
        );

        // Write until layer 0 has a used segment, so free < total proves the
        // method reads live state rather than a value cached at construction.
        cache
            .set(b"k", b"v", b"", Duration::from_secs(3600))
            .unwrap();
        assert!(
            cache.ram_free_segment_count() < total,
            "expected a write to reduce free segments below the total"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "file-backed mmap is unsupported under Miri")]
    fn ram_segment_counts_exclude_disk_layers() {
        use crate::disk::DiskLayerBuilder;

        let dir = tempfile::tempdir().expect("temp dir");

        let fifo_layer = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024)
            .heap_size(256 * 1024) // 4 segments
            .spare_capacity(0)
            .build()
            .expect("fifo layer");
        let ttl_layer = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(64 * 1024)
            .heap_size(512 * 1024) // 8 segments
            .spare_capacity(0)
            .build()
            .expect("ttl layer");
        // Deliberately far larger than the RAM total (12 segments): if the
        // disk layer leaked into the RAM-only sum, this test would fail by a
        // large margin rather than an easily-missed small one.
        let disk_layer = DiskLayerBuilder::new()
            .layer_id(2)
            .pool_id(2)
            .segment_size(64 * 1024)
            .path(dir.path().join("disk.dat"))
            .size(64 * 64 * 1024) // 64 segments
            .build()
            .expect("disk layer");

        let cache: TieredCache<MultiChoiceHashtable> =
            TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(10)))
                .with_fifo_layer(fifo_layer)
                .with_ttl_layer(ttl_layer)
                .with_disk_layer(disk_layer)
                .build();

        let ram_total = cache.ram_total_segment_count();
        let expected_ram_total = cache.layer(0).unwrap().total_segment_count() as u64
            + cache.layer(1).unwrap().total_segment_count() as u64;
        let disk_total = cache.layer(2).unwrap().total_segment_count() as u64;

        assert_eq!(ram_total, expected_ram_total);
        assert!(
            ram_total < disk_total,
            "fixture must make the disk layer's segment count dwarf the RAM \
             total for this test to be meaningful (ram={ram_total}, disk={disk_total})"
        );
    }

    #[test]
    fn test_cas_token_lifecycle() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        // Missing key fails with KeyNotFound
        assert_eq!(
            cache.cas(b"counter", b"v1", b"", ttl, CasToken::from_raw(0)),
            Err(CacheError::KeyNotFound)
        );

        cache.set(b"counter", b"v1", b"", ttl).unwrap();
        let (value, token) = cache.get_with_cas(b"counter").unwrap();
        assert_eq!(value, b"v1");

        // A fresh token round-trips
        assert_eq!(cache.cas(b"counter", b"v2", b"", ttl, token), Ok(true));
        assert_eq!(cache.get(b"counter").unwrap(), b"v2");

        // The consumed token is now stale and must not match
        assert_eq!(cache.cas(b"counter", b"v3", b"", ttl, token), Ok(false));
        assert_eq!(cache.get(b"counter").unwrap(), b"v2");

        // A token invalidated by an intervening set fails and leaves the
        // newer value in place
        let (_, token) = cache.get_with_cas(b"counter").unwrap();
        cache.set(b"counter", b"v4", b"", ttl).unwrap();
        assert_eq!(cache.cas(b"counter", b"v5", b"", ttl, token), Ok(false));
        assert_eq!(cache.get(b"counter").unwrap(), b"v4");
    }

    #[test]
    fn test_increment_decrement_semantics() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        // Missing key, no initial
        assert_eq!(
            cache.increment(b"n", 1, None, ttl),
            Err(CacheError::KeyNotFound)
        );
        assert_eq!(
            cache.decrement(b"n", 1, None, ttl),
            Err(CacheError::KeyNotFound)
        );

        // Missing key, initial provided: created with initial + delta
        assert_eq!(cache.increment(b"n", 2, Some(10), ttl), Ok(12));
        assert_eq!(cache.get(b"n").unwrap(), b"12");

        // Existing key: initial is ignored
        assert_eq!(cache.increment(b"n", 3, Some(100), ttl), Ok(15));

        // Decrement, including saturation at zero
        assert_eq!(cache.decrement(b"n", 5, None, ttl), Ok(10));
        assert_eq!(cache.decrement(b"n", 100, None, ttl), Ok(0));
        assert_eq!(cache.get(b"n").unwrap(), b"0");

        // Decrement creation saturates too
        assert_eq!(cache.decrement(b"m", 5, Some(3), ttl), Ok(0));

        // Non-numeric value
        cache.set(b"s", b"not a number", b"", ttl).unwrap();
        assert_eq!(
            cache.increment(b"s", 1, None, ttl),
            Err(CacheError::NotNumeric)
        );

        // Overflow
        cache
            .set(b"max", u64::MAX.to_string().as_bytes(), b"", ttl)
            .unwrap();
        assert_eq!(
            cache.increment(b"max", 1, None, ttl),
            Err(CacheError::Overflow)
        );
    }

    // Concurrent increments must not lose updates. This exercises both the
    // increment retry loop and the cas() publish linearization: with the
    // old get-then-set increment, or with cas() publishing via a plain
    // replace, concurrent updates are lost and the final count comes up
    // short (measured ~30-45% of updates surviving before the fix).
    #[test]
    fn test_increment_concurrent_no_lost_updates() {
        use std::sync::Arc as StdArc;

        const THREADS: usize = 4;
        const PER_THREAD: u64 = 250;

        let cache = StdArc::new(create_test_cache());
        let ttl = Duration::from_secs(3600);

        cache.set(b"counter", b"0", b"", ttl).unwrap();

        let handles: Vec<_> = (0..THREADS)
            .map(|_| {
                let cache = StdArc::clone(&cache);
                std::thread::spawn(move || {
                    for _ in 0..PER_THREAD {
                        cache.increment(b"counter", 1, None, ttl).unwrap();
                    }
                })
            })
            .collect();

        for handle in handles {
            handle.join().unwrap();
        }

        // Eviction would invalidate the premise: `increment` with no initial
        // value correctly reports KeyNotFound for a key the cache discarded,
        // so an evicted counter surfaces as a confusing KeyNotFound panic in a
        // worker rather than as a wrong total here. Assert the precondition so
        // that failure names itself.
        //
        // This is what made the test flaky: the fixture built two layers but
        // left layer 0's `next_layer` unset, so `determine_item_fate` could
        // never demote and eviction discarded the counter outright.
        assert_eq!(
            cache.stats().evictions.load(Ordering::Relaxed),
            0,
            "the counter was evicted, so this run cannot say anything about lost updates"
        );

        let value = cache.get(b"counter").unwrap();
        let value: u64 = std::str::from_utf8(&value).unwrap().parse().unwrap();
        assert_eq!(value, THREADS as u64 * PER_THREAD);
    }

    /// A read-modify-write whose own write evicts the item it read keeps
    /// the key, and a DELETE or an expiry between the read and the write
    /// still wins (CRUCIBLE-115). segcache's `own_eviction_tests` cover each
    /// command keeping its value; these drive the races by hand.
    #[cfg(not(feature = "shuttle"))]
    mod own_eviction_races {
        use super::*;
        use crate::config::EvictionStrategy;
        use crate::segment::interpose;

        const SEGMENT: usize = 16 * 1024;
        const FILLER: usize = 1500;
        const TTL: Duration = Duration::from_secs(3600);
        const KEY: &[u8] = b"target";

        /// segcache's `fifo`: one TTL layer evicting its oldest segment.
        fn fifo_cache() -> TieredCache<MultiChoiceHashtable> {
            let ttl = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(8 * SEGMENT)
                .config(LayerConfig::new().with_eviction_strategy(EvictionStrategy::Fifo))
                // `fill_behind` is counted for four usable segments of the
                // eight.
                .spare_capacity(4)
                .build()
                .expect("ttl layer");
            // A small table: Miri takes seconds to make a large one.
            TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(8)))
                .with_ttl_layer(ttl)
                .build()
        }

        fn evictions(cache: &TieredCache<MultiChoiceHashtable>) -> u64 {
            cache.stats().evictions.load(Ordering::Relaxed)
        }

        /// As segcache's `fill_behind`: fill `KEY`'s segment, then open
        /// `opened` segments more, filling each but the last, with items as
        /// large as the command's, of `new_len` bytes, last. Returns `false`
        /// once filling evicted something.
        fn fill_behind(
            cache: &TieredCache<MultiChoiceHashtable>,
            opened: usize,
            new_len: usize,
        ) -> bool {
            let layer = &cache.layers[0];
            let mut i = 0;
            let mut set = |len: usize| {
                let key = format!("f{i:05}");
                cache
                    .set(key.as_bytes(), &vec![b'x'; len], b"", TTL)
                    .unwrap();
                i += 1;
            };
            for round in 0..=opened {
                if round > 0 {
                    set(new_len);
                    if round == opened {
                        break;
                    }
                }
                // Falling sizes, so that few items fill the segment: Miri, which
                // runs these tests too, is slow at each write.
                for len in [FILLER, FILLER / 8] {
                    while layer.write_segment_has_room(TTL, KEY.len(), len, 0) {
                        set(len);
                    }
                }
                while layer.write_segment_has_room(TTL, KEY.len(), new_len, 0) {
                    set(new_len);
                }
            }
            evictions(cache) == 0 && cache.contains(KEY)
        }

        /// For each fill of a fresh cache holding `KEY`, run `race` at
        /// `CAS_BEFORE_WRITE` of the first compare-and-swap, then `command`,
        /// and check what it did with `check`. Asserts that the command's
        /// write evicted for some fill if `writes_evict`, else for none.
        fn on_full_caches(
            new_len: usize,
            writes_evict: bool,
            race: impl Fn(&TieredCache<MultiChoiceHashtable>) + Clone + 'static,
            command: impl Fn(&TieredCache<MultiChoiceHashtable>),
            check: impl Fn(&TieredCache<MultiChoiceHashtable>),
        ) {
            let own_evictions = on_full_caches_at(
                interpose::CAS_BEFORE_WRITE,
                new_len,
                race,
                command,
                |cache, _| check(cache),
            )
            .0;
            assert_eq!(
                own_evictions > 0,
                writes_evict,
                "{own_evictions} writes evicted"
            );
        }

        /// As [`on_full_caches`], with `race` run at `phase`, and `check`
        /// told whether the command's own write evicted the item read, so
        /// that it fell back to an ADD. Returns how many commands' writes
        /// evicted, and how many fell back.
        fn on_full_caches_at(
            phase: u8,
            new_len: usize,
            race: impl Fn(&TieredCache<MultiChoiceHashtable>) + Clone + 'static,
            command: impl Fn(&TieredCache<MultiChoiceHashtable>),
            check: impl Fn(&TieredCache<MultiChoiceHashtable>, bool),
        ) -> (usize, usize) {
            let (mut own_evictions, mut fallbacks) = (0, 0);
            for opened in 0..16 {
                let cache = fifo_cache();
                cache.set(KEY, b"41", b"", TTL).unwrap();
                if !fill_behind(&cache, opened, new_len) {
                    break;
                }
                let before = evictions(&cache);
                let started = cache.fallbacks.started_count();
                let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
                let race = race.clone();
                let mut ran = false;
                let hook = interpose::install(Box::new(move |fired| {
                    if fired == phase && !ran {
                        ran = true;
                        // SAFETY: `cache` outlives `hook`, which uninstalls this.
                        race(unsafe { &*cache_ptr });
                    }
                }));
                command(&cache);
                drop(hook);
                if evictions(&cache) > before {
                    own_evictions += 1;
                }
                let fell_back = cache.fallbacks.started_count() > started;
                fallbacks += usize::from(fell_back);
                check(&cache, fell_back);
            }
            (own_evictions, fallbacks)
        }

        /// One step of a test, run on its cache.
        type Step = fn(&TieredCache<MultiChoiceHashtable>);

        /// The commands, each with what it must do once a DELETE or flush
        /// removed `KEY` before its publish: run as on an absent key.
        fn after_a_removal() -> [(&'static str, Step, Step); 4] {
            [
                (
                    "INCR",
                    |cache| assert_eq!(cache.increment(KEY, 1, Some(0), TTL), Ok(1)),
                    |cache| assert_eq!(cache.get(KEY).as_deref(), Some(&b"1"[..])),
                ),
                (
                    "EXPIRE",
                    |cache| assert_eq!(cache.expire_key(KEY, TTL), Ok(false)),
                    |cache| assert_eq!(cache.get(KEY), None),
                ),
                (
                    "APPEND",
                    |cache| assert_eq!(cache.append(KEY, b"x"), Err(CacheError::KeyNotFound)),
                    |cache| assert_eq!(cache.get(KEY), None),
                ),
                (
                    "REPLACE",
                    |cache| {
                        assert_eq!(
                            cache.replace(KEY, b"43", b"", TTL),
                            Err(CacheError::KeyNotFound)
                        )
                    },
                    |cache| assert_eq!(cache.get(KEY), None),
                ),
            ]
        }

        /// The removals, run where the command's own write has evicted
        /// the item read and its ADD has not yet published: the key is
        /// absent, so a DELETE finds nothing, or a SET's value, and a flush
        /// clears nothing of it. The removal still wins.
        fn removals() -> [(&'static str, Step); 3] {
            [
                ("DEL", |cache| {
                    cache.delete(KEY);
                }),
                ("SET then DEL", |cache| {
                    cache.set(KEY, b"7", b"", TTL).unwrap();
                    assert!(cache.delete(KEY));
                }),
                ("flush", |cache| cache.flush()),
            ]
        }

        #[test]
        fn a_removal_between_the_own_eviction_and_the_publish_wins() {
            for (removal, remove) in removals() {
                for (name, command, check) in after_a_removal() {
                    // An APPEND's item is longer than the counter's.
                    let new_len = if name == "APPEND" { 3 } else { 2 };
                    let (_, fallbacks) = on_full_caches_at(
                        interpose::SET_BEFORE_PUBLISH,
                        new_len,
                        remove,
                        command,
                        |cache, _| check(cache),
                    );
                    assert!(fallbacks > 0, "{name} after {removal}: no fallback ran");
                }
            }
        }

        /// A write that creates the key again after the command's own
        /// eviction keeps its value: the command is ordered before it, and
        /// answers that it stored.
        #[test]
        fn a_set_between_the_own_eviction_and_the_publish_is_kept() {
            let answers = std::cell::RefCell::new(Vec::new());
            let (_, fallbacks) = on_full_caches_at(
                interpose::SET_BEFORE_PUBLISH,
                2,
                |cache| cache.set(KEY, b"100", b"", TTL).unwrap(),
                |cache| {
                    answers
                        .borrow_mut()
                        .push(cache.increment(KEY, 1, Some(0), TTL))
                },
                |cache, fell_back| {
                    let answer = answers.borrow_mut().pop().unwrap();
                    if fell_back {
                        assert_eq!(answer, Ok(42));
                        assert_eq!(cache.get(KEY).as_deref(), Some(&b"100"[..]));
                    } else {
                        // The swap lost to the SET; the retry reads it.
                        assert_eq!(answer, Ok(101));
                        assert_eq!(cache.get(KEY).as_deref(), Some(&b"101"[..]));
                    }
                },
            );
            assert!(fallbacks > 0);
        }

        /// A DELETE of another key that shares the key's kill word, run
        /// after the fallback published, does not make the command take its
        /// entry out: the counter keeps its count.
        #[test]
        fn a_delete_of_another_key_in_the_window_keeps_the_count() {
            let (_, fallbacks) = on_full_caches_at(
                interpose::CAS_AFTER_FALLBACK,
                2,
                |cache| {
                    cache.delete(&crate::own_eviction::same_stripe(KEY));
                },
                |cache| assert_eq!(cache.increment(KEY, 1, Some(0), TTL), Ok(42)),
                |cache, _| assert_eq!(cache.get(KEY).as_deref(), Some(&b"42"[..])),
            );
            assert!(fallbacks > 0);
        }

        /// One command against one DELETE of the same key, on a full cache,
        /// round after round for about two seconds: an EXPIRE or APPEND
        /// leaves the key absent, an INCR absent or created again from its
        /// initial value. Each round fills a fresh cache behind the key as
        /// [`fill_behind`] does, cycling through the fills, so that the
        /// command's write evicts the key in some of them, and delays the
        /// DELETE by a time that varies by round, so that it lands at every
        /// point of the command.
        #[test]
        fn a_delete_racing_a_command_whose_write_evicts_wins() {
            use std::sync::atomic::AtomicBool;
            use std::sync::{Barrier, Mutex};

            type Shared = Arc<TieredCache<MultiChoiceHashtable>>;
            let current: Arc<Mutex<Option<Shared>>> = Arc::new(Mutex::new(None));
            let barrier = Arc::new(Barrier::new(2));
            let stop = Arc::new(AtomicBool::new(false));
            let deleter = {
                let (current, barrier, stop) = (current.clone(), barrier.clone(), stop.clone());
                std::thread::spawn(move || {
                    for r in 0u64.. {
                        barrier.wait();
                        if stop.load(Ordering::Acquire) {
                            return;
                        }
                        let cache = current.lock().unwrap().clone().unwrap();
                        for _ in 0..(r.wrapping_mul(0x9e37_79b9) >> 7) % 16384 {
                            std::hint::spin_loop();
                        }
                        cache.delete(KEY);
                        drop(cache);
                        barrier.wait();
                    }
                })
            };
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            let (mut rounds, mut fallbacks) = (0u64, 0u64);
            let mut opened = 0;
            // On a loaded machine two seconds may bring no fallback: go on
            // until one ran, for a minute at most.
            let last = deadline + Duration::from_secs(60);
            while std::time::Instant::now() < deadline
                || (fallbacks == 0 && !cfg!(miri) && std::time::Instant::now() < last)
            {
                let command = rounds % 3;
                let cache: Shared = Arc::new(fifo_cache());
                cache.set(KEY, b"41", b"", TTL).unwrap();
                opened = (opened + 1) % 16;
                if !fill_behind(&cache, opened, if command == 2 { 3 } else { 2 }) {
                    opened = 0;
                    continue;
                }
                *current.lock().unwrap() = Some(cache.clone());
                barrier.wait();
                match command {
                    0 => {
                        let _ = cache.expire_key(KEY, TTL);
                    }
                    1 => {
                        let _ = cache.increment(KEY, 1, Some(0), TTL);
                    }
                    _ => {
                        let _ = cache.append(KEY, b"x");
                    }
                }
                barrier.wait();
                let after = cache.get(KEY);
                if command == 1 {
                    assert!(
                        matches!(after.as_deref(), None | Some(b"1")),
                        "round {rounds}: INCR left {after:?}"
                    );
                } else {
                    assert_eq!(after, None, "round {rounds}, command {command}");
                }
                fallbacks += cache.fallbacks.started_count();
                rounds += 1;
            }
            stop.store(true, Ordering::Release);
            barrier.wait();
            deleter.join().unwrap();
            eprintln!("{rounds} rounds, {fallbacks} fallbacks");
            assert!(
                fallbacks > 0 || cfg!(miri),
                "no command's own write evicted its key"
            );
        }

        /// A DELETE in the fallback's window, and then another client's
        /// writes and DELETEs that compact the segment the fallback published
        /// into, so that its item moves before the fallback checks for
        /// removals: it takes the item out where it is now.
        #[test]
        fn a_delete_wins_though_the_published_item_moved_before_the_check() {
            let mut moves = 0;
            // The item moves at 21 in the present layout. Miri, slow at each
            // write, runs that count and its neighbours.
            let counts = if cfg!(miri) { 20..23u32 } else { 12..32 };
            for others in counts {
                let cache = fifo_cache();
                cache.set(KEY, b"41", b"", TTL).unwrap();
                assert!(fill_behind(&cache, 2, 2));
                let started = cache.fallbacks.started_count();
                let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
                let moved = std::rc::Rc::new(std::cell::Cell::new(false));
                let (mut deleted, mut ran, flag) = (false, false, moved.clone());
                let hook = interpose::install(Box::new(move |phase| {
                    // SAFETY: the cache outlives the hook, dropped below.
                    let cache = unsafe { &*cache_ptr };
                    if phase == interpose::SET_BEFORE_PUBLISH && !deleted {
                        deleted = true;
                        cache.delete(KEY);
                    }
                    if phase != interpose::CAS_AFTER_FALLBACK || ran {
                        return;
                    }
                    ran = true;
                    let verifier = cache.create_key_verifier();
                    let location = || cache.hashtable.lookup(KEY, &verifier).map(|found| found.0);
                    let published = location();
                    let other = |i: u32| format!("g{i:05}");
                    for i in 0..others {
                        cache
                            .set(other(i).as_bytes(), &[b'y'; FILLER], b"", TTL)
                            .unwrap();
                    }
                    for i in 0..others {
                        cache.delete(other(i).as_bytes());
                        let now = location();
                        if now != published {
                            flag.set(now.is_some());
                            break;
                        }
                    }
                }));
                let answer = cache.expire_key(KEY, TTL);
                drop(hook);
                if cache.fallbacks.started_count() > started && moved.get() {
                    moves += 1;
                    assert_eq!(answer, Ok(false), "{others} others");
                    assert_eq!(cache.get(KEY), None, "{others} others");
                }
            }
            assert!(moves > 0, "the published item never moved");
        }

        /// A flush that ended before the command read its key is no reason to
        /// take the entry out again: the counter keeps its count.
        #[test]
        fn a_flush_before_the_command_does_not_restart_the_count() {
            let mut fallbacks = 0;
            for opened in 0..16 {
                let cache = fifo_cache();
                cache.flush();
                cache.set(KEY, b"41", b"", TTL).unwrap();
                if !fill_behind(&cache, opened, 2) {
                    break;
                }
                let started = cache.fallbacks.started_count();
                assert_eq!(cache.increment(KEY, 1, Some(0), TTL), Ok(42));
                fallbacks += cache.fallbacks.started_count() - started;
            }
            assert!(fallbacks > 0, "no command's own write evicted its key");
        }

        /// A DELETE of the key after the fallback published, before it
        /// checks: removed by the DELETE, and the command, told of it,
        /// answers as after it. (Without a fallback the race does not run.)
        #[test]
        fn a_delete_of_the_key_after_the_fallback_published_wins() {
            let answers = std::cell::RefCell::new(Vec::new());
            let (_, fallbacks) = on_full_caches_at(
                interpose::CAS_AFTER_FALLBACK,
                2,
                |cache| assert!(cache.delete(KEY)),
                |cache| {
                    answers
                        .borrow_mut()
                        .push(cache.increment(KEY, 1, Some(0), TTL))
                },
                |cache, fell_back| {
                    let (answer, value) = if fell_back {
                        (1, &b"1"[..])
                    } else {
                        (42, &b"42"[..])
                    };
                    assert_eq!(answers.borrow_mut().pop().unwrap(), Ok(answer));
                    assert_eq!(cache.get(KEY).as_deref(), Some(value));
                },
            );
            assert!(fallbacks > 0);
        }

        /// A DELETE that removed its key while a fallback may be running
        /// looks the key up again. On the io_uring tier that second lookup
        /// can meet another key's entry with the same tag whose key is on a
        /// flushed segment and not yet read: the lookup records it in the key
        /// memo, and the command would be run again after the read, its
        /// DELETE then answering that there was no key. The key was removed,
        /// so the DELETE clears that record and answers true.
        #[test]
        fn a_delete_whose_second_lookup_meets_an_unread_entry_answers_once() {
            use crate::disk::IoUringDiskLayerBuilder;

            let ram = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(8 * SEGMENT)
                .config(LayerConfig::new().with_eviction_strategy(EvictionStrategy::Fifo))
                .build()
                .expect("ttl layer");
            let disk = IoUringDiskLayerBuilder::new()
                .layer_id(1)
                .pool_id(2)
                .segment_size(SEGMENT)
                .segment_count(4)
                .build();
            let cache = TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::with_choices(8, 1)))
                .with_ttl_layer(ram)
                .with_io_uring_disk_layer(disk)
                .build();

            // `KEY` first, so that a lookup of it meets its own entry before
            // the other key's.
            cache.set(KEY, b"v", b"", TTL).expect("set");
            let Some(CacheLayer::IoUringDisk(disk)) = cache.layer(1) else {
                panic!("no io_uring tier");
            };
            let unread = disk
                .write_item_with_buffers(b"other", b"o", b"", TTL)
                .expect("write");
            // Under `KEY`'s tag, as a key that shares it would be.
            cache.hashtable.publish_unscanned(KEY, unread.to_location());
            let segment_id = unread.segment_id(disk.pool().layout());
            disk.seal_and_queue_flush(segment_id);
            assert_eq!(disk.take_flush_queue().len(), 1);
            disk.complete_flush(segment_id);

            // A fallback in its window, so that the DELETE looks twice.
            let watch = crate::own_eviction::watch(
                Location::new(3),
                KEY,
                &cache.fallbacks,
                cache.fallbacks.flushes_finished(),
            );
            crate::own_eviction::before_remove(Location::new(3).as_raw());
            let pending = watch.end().pending.expect("entered");

            let memo = crate::KeyMemo::new();
            let deleted = crate::with_key_memo(&memo, || cache.delete(KEY));
            drop(pending);
            assert!(deleted, "the DELETE removed the key");
            assert_eq!(memo.unresolved(), None, "the DELETE would be run again");

            // Not vacuous: a lookup of the key now meets the unread entry.
            let memo = crate::KeyMemo::new();
            assert_eq!(crate::with_key_memo(&memo, || cache.get(KEY)), None);
            assert_eq!(memo.unresolved(), Some(unread.to_location()));
        }

        /// A `fifo` RAM layer that demotes everything to a small disk tier.
        fn disk_cache(mmap: bool, dir: &std::path::Path) -> TieredCache<MultiChoiceHashtable> {
            use crate::disk::{DiskLayerBuilder, IoUringDiskLayerBuilder};
            let config = LayerConfig::new()
                .with_eviction_strategy(EvictionStrategy::Fifo)
                .with_next_layer(1)
                .with_demotion_threshold(0);
            let ram = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(4 * SEGMENT)
                .config(config)
                .build()
                .expect("ttl layer");
            // Fixed seeds, and a `TestClock` in each test: which items a small
            // table drops, and which TTL bucket of the tier an item goes to
            // once a second has passed, decide which write evicts what.
            let table = MultiChoiceHashtable::with_seeds(8, 2, [1, 2, 3, 4]);
            let cache = TieredCacheBuilder::new(Arc::new(table)).with_ttl_layer(ram);
            if mmap {
                let disk = DiskLayerBuilder::new()
                    .layer_id(1)
                    .pool_id(2)
                    .segment_size(SEGMENT)
                    .path(dir.join("tier"))
                    .size(6 * SEGMENT)
                    .build()
                    .expect("disk layer");
                cache.with_disk_layer(disk).build()
            } else {
                let disk = IoUringDiskLayerBuilder::new()
                    .layer_id(1)
                    .pool_id(2)
                    .segment_size(SEGMENT)
                    .segment_count(6)
                    .write_buffer_count(6)
                    .build();
                cache.with_io_uring_disk_layer(disk).build()
            }
        }

        fn fill(cache: &TieredCache<MultiChoiceHashtable>, items: usize) {
            for i in 0..items {
                let _ = cache.set(format!("f{i:05}").as_bytes(), &[b'x'; FILLER], b"", TTL);
            }
        }

        /// The commands, and the value they leave if a DELETE came before.
        fn commands() -> [(&'static str, Step, Option<&'static [u8]>); 4] {
            [
                (
                    "INCR",
                    |cache| assert!(cache.increment(KEY, 1, Some(0), TTL).is_ok()),
                    Some(b"1"),
                ),
                ("EXPIRE", |cache| _ = cache.expire_key(KEY, TTL), None),
                ("APPEND", |cache| _ = cache.append(KEY, b"3"), None),
                (
                    "REPLACE",
                    |cache| _ = cache.replace(KEY, b"43", b"", TTL),
                    None,
                ),
            ]
        }

        /// The command's own write evicts the disk segment holding the item
        /// read. A disk layer locks the segment before it unlinks the items:
        /// a DELETE in between is told that there is no key, and the command
        /// must not bring it back.
        #[test]
        #[cfg_attr(miri, ignore = "file-backed mmap is unsupported under Miri")]
        fn a_delete_while_the_own_eviction_holds_a_disk_segment_wins() {
            let _clock = crate::clock::TestClock::start();
            for mmap in [true, false] {
                for (name, command, left) in commands() {
                    let mut declined = 0;
                    for items in 0..140 {
                        let dir = tempfile::tempdir().unwrap();
                        let cache = disk_cache(mmap, dir.path());
                        cache.set(KEY, b"41", b"", TTL).unwrap();
                        fill(&cache, items);
                        if cache.get(KEY).is_none() {
                            break;
                        }
                        let deleted = std::rc::Rc::new(std::cell::Cell::new(None));
                        let answer = deleted.clone();
                        let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
                        let hook = interpose::install(Box::new(move |fired| {
                            if fired == interpose::DISK_SEGMENT_CLAIMED && answer.get().is_none() {
                                // SAFETY: `cache` outlives `hook`.
                                answer.set(Some(unsafe { &*cache_ptr }.delete(KEY)));
                            }
                        }));
                        command(&cache);
                        drop(hook);
                        if let Some(found) = deleted.get() {
                            declined += usize::from(!found);
                            assert_eq!(
                                cache.get(KEY).as_deref(),
                                left,
                                "{name}, mmap {mmap}, {items} items, DELETE answered {found}"
                            );
                        }
                    }
                    assert!(declined > 0, "{name}, mmap {mmap}: no DELETE was declined");
                }
            }
        }

        /// A cache on whose io_uring tier KEY's item is in a flushed segment.
        struct Flushed {
            cache: TieredCache<MultiChoiceHashtable>,
            /// Holds KEY's key, as after the server read it.
            memo: crate::KeyMemo,
            segment: u32,
            token: CasToken,
        }

        /// KEY's item, `older` items before it and `newer` after it, each
        /// segment flushed as soon as it is sealed. `None` if the item is
        /// not in a flushed segment then.
        fn flushed(older: usize, newer: usize) -> Option<Flushed> {
            let cache = disk_cache(false, std::path::Path::new(""));
            let set = |key: &[u8], value: &[u8]| {
                let _ = cache.set(key, value, b"", TTL);
                for flush in cache.take_flush_queue() {
                    cache.complete_flush(flush.segment_id);
                }
            };
            (0..older).for_each(|i| set(format!("p{i:05}").as_bytes(), &[b'x'; FILLER]));
            set(KEY, b"41");
            (0..newer).for_each(|i| set(format!("f{i:05}").as_bytes(), &[b'x'; FILLER]));
            // As the server does: read the key of an unread entry.
            let memo = crate::KeyMemo::new();
            crate::with_key_memo(&memo, || cache.contains(KEY));
            let at = memo.unresolved()?;
            memo.record(at, Some(KEY.to_vec()));
            if !crate::with_key_memo(&memo, || cache.contains(KEY)) {
                return None;
            }
            let segment = ItemLocation::from_location(at).segment_id(cache.layers[1].layout());
            let generation = cache.layers[1].segment_generation(segment).unwrap();
            Some(Flushed {
                token: CasToken::new(at, generation),
                cache,
                memo,
                segment,
            })
        }

        impl Flushed {
            /// memcache `cas` or `replace` of KEY to 43.
            fn write(&self, cas: bool) -> CacheResult<bool> {
                crate::with_key_memo(&self.memo, || match cas {
                    true => self.cache.cas(KEY, b"43", b"", TTL, self.token),
                    false => self.cache.replace(KEY, b"43", b"", TTL).map(|()| true),
                })
            }

            /// Run `write` with `at` called at each hook, and return its
            /// answer and whether it claimed the segment of KEY's item.
            fn write_with(
                &self,
                cas: bool,
                mut at: impl FnMut(&Self, u8) + 'static,
            ) -> (CacheResult<bool>, bool) {
                let claimed = std::rc::Rc::new(std::cell::Cell::new(false));
                let claim = claimed.clone();
                let this: *const Self = self;
                let hook = interpose::install(Box::new(move |fired| {
                    // SAFETY: `self` outlives `hook`.
                    let this = unsafe { &*this };
                    if fired == interpose::DISK_SEGMENT_CLAIMED && this.locked() {
                        claim.set(true);
                    }
                    at(this, fired);
                }));
                let answer = self.write(cas);
                drop(hook);
                (answer, claimed.get())
            }

            /// Whether an eviction holds the segment of KEY's item.
            fn locked(&self) -> bool {
                let (state, _) = self.cache.layers[1]
                    .segment_state_and_incarnation(self.segment)
                    .unwrap();
                state == crate::state::State::Locked
            }
        }

        /// The io_uring tier leaves the entries of a flushed segment it
        /// evicts. The command's update declines the entry, and must store
        /// all the same; a DELETE that was told there is no key wins.
        #[test]
        #[cfg_attr(miri, ignore = "slow under Miri: hundreds of filled caches")]
        fn a_command_whose_write_evicts_its_item_on_a_flushed_segment_stores() {
            let _clock = crate::clock::TestClock::start();
            // Where the DELETE runs: a lookup declines the entries of a
            // flushed segment as soon as it left its bucket, before the
            // claim.
            let deletes = [
                None,
                Some(interpose::DISK_SEGMENT_DETACHED),
                Some(interpose::DISK_SEGMENT_CLAIMED),
            ];
            let cases = deletes.map(|delete| [(false, delete), (true, delete)]);
            for (cas, delete) in cases.into_iter().flatten() {
                let (mut evicted, mut declined) = (0, 0);
                for (items, state) in (0..140).filter_map(|n| Some((n, flushed(0, n)?))) {
                    let deleted = std::rc::Rc::new(std::cell::Cell::new(None));
                    let answer = deleted.clone();
                    let (stored, claimed) = state.write_with(cas, move |state, fired| {
                        if delete == Some(fired) && answer.get().is_none() {
                            // Another client's, with its own memo.
                            let theirs = crate::KeyMemo::new();
                            let found = crate::with_key_memo(&theirs, || state.cache.delete(KEY));
                            if theirs.unresolved().is_none() {
                                answer.set(Some(found));
                            }
                        }
                    });
                    evicted += usize::from(claimed);
                    declined += usize::from(deleted.get() == Some(false));
                    let context = format!(
                        "cas {cas}, {items} items, DELETE at {delete:?}: {:?}",
                        deleted.get()
                    );
                    if deleted.get().is_some() {
                        assert_ne!(stored, Ok(true), "{context}");
                        assert_eq!(state.cache.get(KEY), None, "{context}");
                    } else {
                        assert_eq!(stored, Ok(true), "{context}");
                        let value = state.cache.get(KEY);
                        assert_eq!(value.as_deref(), Some(&b"43"[..]), "{context}");
                    }
                }
                assert!(
                    evicted > 0,
                    "cas {cas}: no write evicted the item's segment"
                );
                assert!(
                    delete.is_none() || declined > 0,
                    "cas {cas}, {delete:?}: no DELETE was declined"
                );
            }
        }

        /// The command's write evicts another segment of the tier than the
        /// item's. DELETEs of another key on KEY's stripe look like one of
        /// KEY then, and must not make the command take KEY out.
        #[test]
        #[cfg_attr(miri, ignore = "slow under Miri: hundreds of filled caches")]
        fn a_command_whose_write_evicts_another_segment_keeps_its_key() {
            let _clock = crate::clock::TestClock::start();
            let other = crate::own_eviction::same_stripe(KEY);
            for cas in [false, true] {
                let mut raced = 0;
                for (items, state) in (0..140).filter_map(|n| Some((n, flushed(30, n)?))) {
                    let ran = std::rc::Rc::new(std::cell::Cell::new(false));
                    let (runs, other) = (ran.clone(), other.clone());
                    let (stored, claimed) = state.write_with(cas, move |state, fired| {
                        if fired == interpose::DISK_SEGMENT_CLAIMED && !runs.replace(true) {
                            for _ in 0..2 {
                                let theirs = crate::KeyMemo::new();
                                crate::with_key_memo(&theirs, || state.cache.delete(&other));
                            }
                        }
                    });
                    if ran.get() && !claimed {
                        raced += 1;
                        assert_eq!(stored, Ok(true), "cas {cas}, {items} items");
                        let value = state.cache.get(KEY);
                        assert_eq!(value.as_deref(), Some(&b"43"[..]), "cas {cas}, {items}");
                    }
                }
                assert!(raced > 0, "cas {cas}: no write evicted another segment");
            }
        }

        /// A DELETE's first lookup cannot tell a flushed entry without a disk
        /// read; another client's command then evicts that segment and stores
        /// the key, and the DELETE's second lookup removes it. The DELETE
        /// must say so, and not have the server run it again, to answer that
        /// there was no key.
        #[test]
        #[cfg_attr(miri, ignore = "slow under Miri: hundreds of filled caches")]
        fn a_delete_that_removes_the_key_at_its_second_look_says_so() {
            let _clock = crate::clock::TestClock::start();
            for cas in [false, true] {
                let mut raced = 0;
                for (items, state) in (0..140).filter_map(|n| Some((n, flushed(0, n)?))) {
                    // Whether the command evicts the item's segment.
                    if !flushed(0, items).unwrap().write_with(cas, |_, _| {}).1 {
                        continue;
                    }
                    let stored = std::rc::Rc::new(std::cell::Cell::new(None));
                    let answer = stored.clone();
                    let this: *const Flushed = &state;
                    let hook = interpose::install(Box::new(move |fired| {
                        if fired == interpose::DELETE_BEFORE_SECOND_LOOK && answer.get().is_none() {
                            // SAFETY: `state` outlives `hook`.
                            answer.set(Some(unsafe { &*this }.write(cas) == Ok(true)));
                        }
                    }));
                    let theirs = crate::KeyMemo::new();
                    let deleted = crate::with_key_memo(&theirs, || state.cache.delete(KEY));
                    drop(hook);
                    raced += usize::from(stored.get() == Some(true));
                    let context = format!("cas {cas}, {items} items, stored {:?}", stored.get());
                    assert!(deleted, "{context}");
                    assert!(theirs.unresolved().is_none(), "{context}");
                    assert_eq!(state.cache.get(KEY), None, "{context}");
                }
                assert!(raced > 0, "cas {cas}: no command stored");
            }
        }

        /// A SET that creates the key after a REPLACE's fallback found it
        /// absent keeps its value: the REPLACE is ordered before it, and
        /// answers that it stored.
        #[test]
        fn a_set_during_a_replaces_fallback_is_kept() {
            let (_, fallbacks) = on_full_caches_at(
                interpose::ADD_AFTER_CHECK,
                2,
                |cache| cache.set(KEY, b"100", b"", TTL).unwrap(),
                |cache| assert_eq!(cache.replace(KEY, b"43", b"", TTL), Ok(())),
                |cache, fell_back| {
                    let kept: &[u8] = if fell_back { b"100" } else { b"43" };
                    assert_eq!(cache.get(KEY).as_deref(), Some(kept));
                },
            );
            assert!(fallbacks > 0);
        }

        /// memcache `replace` and RESP `SET XX` (CRUCIBLE-155): the update
        /// found the entry its own write evicted gone, and the key was lost.
        #[test]
        fn a_replace_whose_write_evicts_the_item_stores() {
            on_full_caches(
                2,
                true,
                |_| {},
                |cache| assert_eq!(cache.replace(KEY, b"43", b"", TTL), Ok(())),
                |cache| assert_eq!(cache.get(KEY).as_deref(), Some(&b"43"[..])),
            );
        }

        /// A DELETE or a flush of the key after the REPLACE found it, before
        /// its write: the write evicts nothing of the key, and the REPLACE
        /// finds it absent.
        #[test]
        fn a_removal_before_a_replaces_write_wins() {
            for (removal, remove) in removals() {
                let (_, fallbacks) = on_full_caches_at(
                    interpose::CAS_BEFORE_WRITE,
                    2,
                    remove,
                    |cache| {
                        assert_eq!(
                            cache.replace(KEY, b"43", b"", TTL),
                            Err(CacheError::KeyNotFound),
                            "after {removal}"
                        )
                    },
                    |cache, _| assert_eq!(cache.get(KEY), None, "after {removal}"),
                );
                assert_eq!(fallbacks, 0, "{removal}: the write took the key");
            }
        }

        /// A DELETE or a flush after a REPLACE's fallback published, before
        /// it checks: the key is absent after, and the REPLACE answers as one
        /// that ran after the removal. Without a fallback it ran after the
        /// REPLACE, which stored.
        #[test]
        fn a_removal_after_a_replaces_fallback_published_wins() {
            let answers = std::cell::RefCell::new(Vec::new());
            for (removal, remove) in [
                ("DEL", (|cache| assert!(cache.delete(KEY))) as Step),
                ("flush", |cache| cache.flush()),
            ] {
                let (_, fallbacks) = on_full_caches_at(
                    interpose::CAS_AFTER_FALLBACK,
                    2,
                    remove,
                    |cache| {
                        answers
                            .borrow_mut()
                            .push(cache.replace(KEY, b"43", b"", TTL))
                    },
                    |cache, fell_back| {
                        let answer = answers.borrow_mut().pop().unwrap();
                        if fell_back {
                            assert_eq!(answer, Err(CacheError::KeyNotFound), "{removal}");
                            assert_eq!(cache.get(KEY), None, "{removal}");
                        } else {
                            assert_eq!(answer, Ok(()), "{removal}");
                            assert_eq!(cache.get(KEY).as_deref(), Some(&b"43"[..]));
                        }
                    },
                );
                assert!(fallbacks > 0, "{removal}: no fallback ran");
            }
        }

        /// A SET that creates the key again between a REPLACE's own eviction
        /// and its publish is replaced: the REPLACE finds it present.
        #[test]
        fn a_set_between_a_replaces_own_eviction_and_its_publish_is_replaced() {
            let (_, fallbacks) = on_full_caches_at(
                interpose::SET_BEFORE_PUBLISH,
                2,
                |cache| cache.set(KEY, b"100", b"", TTL).unwrap(),
                |cache| assert_eq!(cache.replace(KEY, b"43", b"", TTL), Ok(())),
                |cache, _| assert_eq!(cache.get(KEY).as_deref(), Some(&b"43"[..])),
            );
            assert!(fallbacks > 0);
        }

        #[test]
        fn an_incr_whose_write_evicts_the_counter_keeps_the_count() {
            on_full_caches(
                2,
                true,
                |_| {},
                |cache| assert_eq!(cache.increment(KEY, 1, Some(0), TTL), Ok(42)),
                |cache| assert_eq!(cache.get(KEY).as_deref(), Some(&b"42"[..])),
            );
        }

        /// memcache `cas`: the token is the client's, and the swap stores.
        #[test]
        fn a_cas_whose_write_evicts_the_item_stores() {
            on_full_caches(
                2,
                true,
                |_| {},
                |cache| {
                    let ((), token) = cache.with_value_cas(KEY, |_| ()).expect("read");
                    assert_eq!(cache.cas(KEY, b"43", b"", TTL, token), Ok(true));
                },
                |cache| assert_eq!(cache.get(KEY).as_deref(), Some(&b"43"[..])),
            );
        }

        #[test]
        fn a_delete_between_the_read_and_the_write_still_wins() {
            let delete = |cache: &TieredCache<MultiChoiceHashtable>| assert!(cache.delete(KEY));
            on_full_caches(
                2,
                true,
                delete,
                |cache| assert_eq!(cache.expire_key(KEY, TTL), Ok(false)),
                |cache| assert_eq!(cache.get(KEY), None),
            );
            on_full_caches(
                3,
                true,
                delete,
                |cache| assert_eq!(cache.append(KEY, b"x"), Err(CacheError::KeyNotFound)),
                |cache| assert_eq!(cache.get(KEY), None),
            );
        }

        /// An expiry pass run by another caller between the read and the
        /// write reclaims the key, and the command finds it absent.
        #[test]
        fn a_key_expired_by_another_caller_between_the_read_and_the_write_stays_expired() {
            let clock = crate::clock::TestClock::start();
            let now = clock.now();
            on_full_caches(
                2,
                false,
                move |cache| {
                    crate::clock::set_virtual_now(now + 2 * TTL.as_secs() as u32);
                    assert!(cache.expire() > 0);
                },
                |cache| assert_eq!(cache.expire_key(KEY, TTL), Ok(false)),
                |cache| {
                    assert_eq!(cache.get(KEY), None);
                    crate::clock::set_virtual_now(now);
                },
            );
        }
    }

    /// Conditional writes whose segment an evictor takes between the write
    /// and the publish (CRUCIBLE-132), driven by hand through
    /// `segment::interpose`. The write's append pin holds the segment, so
    /// the eviction condemns it, and the write unlinks its entry and stores
    /// again. Small tables and few writes: Miri runs these too.
    #[cfg(not(feature = "shuttle"))]
    mod condemned_publish_races {
        use super::*;
        use crate::segment::interpose;
        use std::cell::{Cell, RefCell};
        use std::rc::Rc;

        const SEGMENT: usize = 16 * 1024;
        const TTL: Duration = Duration::from_secs(3600);
        /// The TTL of the conditional write's item: another TTL bucket than
        /// `TTL`'s, so that evicting the write's segment leaves the key's
        /// earlier item, which `TTL`'s bucket's only segment holds.
        const WRITE_TTL: Duration = Duration::from_secs(4 * 3600);
        const KEY: &[u8] = b"target";

        /// segcache's `fifo`, on 8 segments and 256 buckets.
        fn fifo_cache() -> TieredCache<MultiChoiceHashtable> {
            let ttl = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(8 * SEGMENT)
                .config(LayerConfig::new().with_eviction_strategy(EvictionStrategy::Fifo))
                .build()
                .expect("ttl layer");
            TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(8)))
                .with_ttl_layer(ttl)
                .build()
        }

        /// Seal the segment of `ttl`'s bucket that a write waiting to
        /// publish appended to, with two items of the same TTL, and evict it.
        /// The write's append pin holds it, so it is condemned and not
        /// freed. An eviction by `ensure_space` instead would also take the
        /// key's earlier item, its bucket's only segment, to keep segments
        /// free.
        fn condemn_the_write_segment(cache: &TieredCache<MultiChoiceHashtable>, ttl: Duration) {
            for i in 0..2 {
                cache
                    .set(
                        format!("big{i}").as_bytes(),
                        &[b'b'; SEGMENT - 1024],
                        b"",
                        ttl,
                    )
                    .unwrap();
            }
            let layer = cache.layer(0).expect("layer 0");
            assert_eq!(
                cache.stats().evictions.load(Ordering::Relaxed),
                0,
                "the fills evicted"
            );
            assert!(
                matches!(
                    layer.evict_nonblocking(cache.hashtable.as_ref()),
                    EvictResult::Deferred
                ),
                "the write's segment was not condemned"
            );
        }

        /// Run `command` with `first` run at its first publish of a write
        /// and `then` at the next, which is the write again if the first
        /// was condemned. Returns the command's result; asserts that the
        /// write ran again.
        fn with_a_condemned_publish<R>(
            cache: &TieredCache<MultiChoiceHashtable>,
            first: impl Fn(&TieredCache<MultiChoiceHashtable>) + 'static,
            then: impl Fn(&TieredCache<MultiChoiceHashtable>) + 'static,
            command: impl FnOnce(&TieredCache<MultiChoiceHashtable>) -> R,
        ) -> R {
            let cache_ptr: *const TieredCache<MultiChoiceHashtable> = cache;
            let fired = Rc::new(Cell::new(0u32));
            let f = Rc::clone(&fired);
            let hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::SET_BEFORE_PUBLISH {
                    return;
                }
                f.set(f.get() + 1);
                // SAFETY: `cache` outlives `hook`, which uninstalls this.
                let cache = unsafe { &*cache_ptr };
                match f.get() {
                    1 => first(cache),
                    2 => then(cache),
                    _ => {}
                }
            }));
            let result = command(cache);
            drop(hook);
            assert!(fired.get() >= 2, "the write did not run again");
            result
        }

        /// Of two ADDs of an absent key, the first one's segment condemned
        /// before its publish and the second run before it stores again,
        /// one succeeds, and the key holds its value. The first was stored
        /// again as a SET, over the second: both answered `Ok`.
        #[test]
        fn of_two_adds_of_an_absent_key_one_succeeds_when_the_first_is_condemned() {
            let cache = fifo_cache();
            let second = Rc::new(RefCell::new(None));
            let s = Rc::clone(&second);
            let first = with_a_condemned_publish(
                &cache,
                |cache| condemn_the_write_segment(cache, TTL),
                move |cache| *s.borrow_mut() = Some(cache.add(KEY, b"second", b"", TTL)),
                |cache| cache.add(KEY, b"first", b"", TTL),
            );
            let second = second.borrow_mut().take().expect("the second ADD ran");
            assert_eq!(
                (first.is_ok(), second.is_ok()),
                (false, true),
                "first {first:?}, second {second:?}"
            );
            assert_eq!(first, Err(CacheError::KeyExists));
            assert_eq!(cache.get(KEY).as_deref(), Some(&b"second"[..]));
        }

        /// Two INCRs of an absent key, as above, leave 2. They both answered
        /// 1 and left 1.
        #[test]
        fn two_incrs_of_an_absent_key_leave_2_when_the_first_is_condemned() {
            let cache = fifo_cache();
            let second = Rc::new(RefCell::new(None));
            let s = Rc::clone(&second);
            let first = with_a_condemned_publish(
                &cache,
                |cache| condemn_the_write_segment(cache, TTL),
                move |cache| *s.borrow_mut() = Some(cache.increment(KEY, 1, Some(0), TTL)),
                |cache| cache.increment(KEY, 1, Some(0), TTL),
            );
            let second = second.borrow_mut().take().expect("the second INCR ran");
            assert_eq!((first, second), (Ok(2), Ok(1)));
            assert_eq!(cache.get(KEY).as_deref(), Some(&b"2"[..]));
        }

        /// The conditional writes of a present key, each with what it
        /// answers once it stored.
        type Command = fn(&TieredCache<MultiChoiceHashtable>) -> CacheResult<bool>;
        fn updates() -> [(&'static str, Command); 2] {
            [
                ("REPLACE", |cache| {
                    match cache.replace(KEY, b"new", b"", WRITE_TTL) {
                        Ok(()) => Ok(true),
                        Err(CacheError::KeyNotFound) => Ok(false),
                        Err(e) => Err(e),
                    }
                }),
                ("CAS", |cache| {
                    let (_, token) = cache.get_with_cas(KEY).expect("the key is present");
                    cache.cas(KEY, b"new", b"", WRITE_TTL, token)
                }),
            ]
        }

        /// A DELETE or a flush between a REPLACE's or a CAS's unlink of its
        /// condemned entry and its store again wins: the key stays absent,
        /// and the command answers as one that lost to it. The value was
        /// stored again as a SET, after the DELETE had returned.
        #[test]
        fn a_removal_before_a_condemned_update_stores_again_wins() {
            type Removal = fn(&TieredCache<MultiChoiceHashtable>);
            let removals: [(&str, Removal); 3] = [
                ("DEL", |cache| assert!(!cache.delete(KEY))),
                ("SET then DEL", |cache| {
                    cache.set(KEY, b"7", b"", TTL).unwrap();
                    assert!(cache.delete(KEY));
                }),
                ("flush", |cache| cache.flush()),
            ];
            for (removal, remove) in removals {
                for (name, command) in updates() {
                    let cache = fifo_cache();
                    cache.set(KEY, b"old", b"", TTL).unwrap();
                    let answer = with_a_condemned_publish(
                        &cache,
                        |cache| condemn_the_write_segment(cache, WRITE_TTL),
                        remove,
                        command,
                    );
                    assert_eq!(answer, Ok(false), "{name} after {removal}");
                    assert_eq!(cache.get(KEY), None, "{name} after {removal}");
                    let f = &cache.fallbacks;
                    assert_eq!(
                        f.delete_begin(),
                        f.started_count(),
                        "{name}: a window never ended"
                    );
                }
            }
        }

        /// A SET between a REPLACE's or a CAS's unlink of its condemned
        /// entry and its store again keeps its value: the command is
        /// ordered before it, and answers that it stored. The SET's value
        /// was overwritten.
        #[test]
        fn a_set_before_a_condemned_update_stores_again_is_kept() {
            for (name, command) in updates() {
                let cache = fifo_cache();
                cache.set(KEY, b"old", b"", TTL).unwrap();
                let answer = with_a_condemned_publish(
                    &cache,
                    |cache| condemn_the_write_segment(cache, WRITE_TTL),
                    |cache| cache.set(KEY, b"set", b"", TTL).unwrap(),
                    command,
                );
                assert_eq!(answer, Ok(true), "{name}");
                assert_eq!(cache.get(KEY).as_deref(), Some(&b"set"[..]), "{name}");
            }
        }

        /// With nothing between, a REPLACE or a CAS whose entry was
        /// condemned stores its value again.
        #[test]
        fn a_condemned_update_stores_again() {
            for (name, command) in updates() {
                let cache = fifo_cache();
                cache.set(KEY, b"old", b"", TTL).unwrap();
                let answer = with_a_condemned_publish(
                    &cache,
                    |cache| condemn_the_write_segment(cache, WRITE_TTL),
                    |_| {},
                    command,
                );
                assert_eq!(answer, Ok(true), "{name}");
                assert_eq!(cache.get(KEY).as_deref(), Some(&b"new"[..]), "{name}");
                let f = &cache.fallbacks;
                assert_eq!(
                    f.delete_begin(),
                    f.started_count(),
                    "{name}: a window never ended"
                );
            }
        }

        /// Two ADDs of an absent key, the second run on another thread
        /// after the first's check for the key, and a SET of the key after
        /// the first's publish, which replaces one ADD's entry in place and
        /// unlinks the other's. The ADD lock (`KeyLocks`) keeps the second
        /// ADD from inserting until the first has settled, so one ADD
        /// succeeds. Without it both answered `Ok`.
        ///
        /// One choice of bucket, so that the second ADD's entry takes the
        /// lower slot and the SET replaces it in place, then withdraws for
        /// the first ADD's higher entry and replaces that in place too. The
        /// first ADD waits for the second for at most `WAIT`: with the lock
        /// the second cannot finish meanwhile, and without it it finishes at
        /// once.
        #[test]
        fn the_add_lock_keeps_two_adds_of_an_absent_key_from_both_succeeding() {
            const WAIT: Duration = Duration::from_millis(500);
            let ttl = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(8 * SEGMENT)
                .config(LayerConfig::new().with_eviction_strategy(EvictionStrategy::Fifo))
                .build()
                .expect("ttl layer");
            let cache = TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::with_choices(8, 1)))
                .with_ttl_layer(ttl)
                .build();
            let cache_addr = &cache as *const TieredCache<MultiChoiceHashtable> as usize;
            type Second = std::thread::JoinHandle<CacheResult<()>>;
            let second: Rc<RefCell<Option<Second>>> = Rc::new(RefCell::new(None));
            let s = Rc::clone(&second);
            let phases = Rc::new(Cell::new((false, false)));
            let p = Rc::clone(&phases);
            let hook = interpose::install(Box::new(move |phase| {
                let (checked, settled) = p.get();
                if phase == interpose::ADD_AFTER_CHECK && !checked {
                    p.set((true, settled));
                    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
                    let d = Arc::clone(&done);
                    *s.borrow_mut() = Some(std::thread::spawn(move || {
                        // SAFETY: the test joins this thread before `cache`
                        // drops.
                        let cache =
                            unsafe { &*(cache_addr as *const TieredCache<MultiChoiceHashtable>) };
                        let result = cache.add(KEY, b"second", b"", TTL);
                        d.store(true, Ordering::SeqCst);
                        result
                    }));
                    let start = std::time::Instant::now();
                    while !done.load(Ordering::SeqCst) && start.elapsed() < WAIT {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                } else if phase == interpose::ADD_BEFORE_SETTLE && checked && !settled {
                    p.set((true, true));
                    // SAFETY: `cache` outlives `hook`, which uninstalls this.
                    let cache =
                        unsafe { &*(cache_addr as *const TieredCache<MultiChoiceHashtable>) };
                    cache.set(KEY, b"set", b"", TTL).unwrap();
                }
            }));
            let first = cache.add(KEY, b"first", b"", TTL);
            drop(hook);
            let second = second
                .borrow_mut()
                .take()
                .expect("the second ADD ran")
                .join()
                .expect("the second ADD returned");
            assert_eq!(phases.get(), (true, true));
            assert!(
                !(first.is_ok() && second.is_ok()),
                "both ADDs succeeded: first {first:?}, second {second:?}"
            );
            assert_eq!(cache.get(KEY).as_deref(), Some(&b"set"[..]));
        }

        /// A DEL after a SET of a key returned, while an ADD of the key has
        /// published an entry it will withdraw, removes the SET's value
        /// (CRUCIBLE-217). The ADD's entry is unsettled until it settles,
        /// and the DEL's lookup passes over it. Before, a DEL whose lookup
        /// met the ADD's entry first removed it alone and answered `true`;
        /// the ADD then found its entry gone beside the SET's and answered
        /// `KeyExists`, and the SET's value stayed.
        ///
        /// One choice of bucket. The SET takes the slot after another
        /// key's, which is then deleted, so the ADD's entry takes the first
        /// slot and a lookup meets it first.
        #[test]
        fn a_del_beside_an_add_that_withdraws_removes_the_sets_value() {
            let ttl = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(8 * SEGMENT)
                .config(LayerConfig::new().with_eviction_strategy(EvictionStrategy::Fifo))
                .build()
                .expect("ttl layer");
            let cache = TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::with_choices(8, 1)))
                .with_ttl_layer(ttl)
                .build();
            // Another key in the key's one bucket.
            let other = (0u32..)
                .map(|i| format!("other{i}").into_bytes())
                .find(|k| cache.hashtable.first_bucket(k) == cache.hashtable.first_bucket(KEY))
                .unwrap();
            cache.set(&other, b"x", b"", TTL).unwrap();
            let cache_addr = &cache as *const TieredCache<MultiChoiceHashtable> as usize;
            let deleted = Rc::new(Cell::new(None));
            let d = Rc::clone(&deleted);
            let set = Cell::new(None);
            let hook = interpose::install(Box::new(move |phase| {
                // SAFETY: `cache` outlives `hook`, which uninstalls this.
                let cache = unsafe { &*(cache_addr as *const TieredCache<MultiChoiceHashtable>) };
                if phase == interpose::ADD_AFTER_CHECK && d.get().is_none() {
                    cache.set(KEY, b"set", b"", TTL).unwrap();
                    assert!(cache.delete(&other));
                    let verifier = cache.create_key_verifier();
                    set.set(cache.hashtable.lookup(KEY, &verifier).map(|(l, _)| l));
                    d.set(Some(None));
                } else if phase == interpose::ADD_BEFORE_SETTLE && d.get() == Some(None) {
                    let order = cache.hashtable.entries_in_lookup_order(KEY);
                    assert_eq!(order.len(), 2);
                    assert_eq!(
                        Some(order[1]),
                        set.get(),
                        "the ADD's entry is not first; the test checks nothing"
                    );
                    d.set(Some(Some(cache.delete(KEY))));
                }
            }));
            let add = cache.add(KEY, b"add", b"", TTL);
            drop(hook);
            assert_eq!(
                deleted.get(),
                Some(Some(true)),
                "the DEL did not run, or missed"
            );
            // The DEL ran after the SET, and the ADD after the DEL.
            assert_eq!(add, Ok(()));
            assert_eq!(cache.get(KEY).as_deref(), Some(&b"add"[..]));
        }

        /// A CAS releases the copy it superseded: one key, one live item.
        #[test]
        fn a_cas_releases_the_item_it_superseded() {
            let cache = fifo_cache();
            cache.set(KEY, b"old", b"", TTL).unwrap();
            let (_, token) = cache.get_with_cas(KEY).expect("the key is present");
            assert_eq!(cache.cas(KEY, b"new", b"", TTL, token), Ok(true));
            assert_eq!(cache.get(KEY).as_deref(), Some(&b"new"[..]));
            assert_eq!(cache.resident_items(), 1, "the superseded copy is live");
        }
    }

    /// Races between a writer and a compaction pass, driven by hand through
    /// `segment::interpose`.
    #[cfg(not(feature = "shuttle"))]
    mod compaction_races {
        use super::*;
        use crate::segment::interpose;
        use std::cell::Cell;
        use std::rc::Rc;

        const SEGMENT: usize = 64 * 1024;
        const TTL: Duration = Duration::from_secs(3600);

        /// segcache's default shape: one TTL layer and nothing behind it.
        fn single_ttl_layer_cache() -> TieredCache<MultiChoiceHashtable> {
            let ttl = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(16 * SEGMENT)
                .spare_capacity(2)
                .config(LayerConfig::new().with_ghosts(true))
                .build()
                .expect("ttl layer");
            TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(12)))
                .with_ttl_layer(ttl)
                .build()
        }

        /// SET `key` into a segment that also holds `pad`, with a sole-segment
        /// eviction of layer 0 run between the append and the publish of its
        /// entry. Returns whether that eviction took a segment.
        fn set_with_a_sole_eviction_before_publish(
            cache: &TieredCache<MultiChoiceHashtable>,
        ) -> bool {
            cache.set(b"pad", &[b'p'; 4096], b"", TTL).expect("pad");
            let evicted = Rc::new(Cell::new(None));
            let result = Rc::clone(&evicted);
            let cache_ptr: *const TieredCache<MultiChoiceHashtable> = cache;
            let hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::SET_BEFORE_PUBLISH || result.get().is_some() {
                    return;
                }
                // SAFETY: `cache` outlives `hook`, which uninstalls this.
                result.set(Some(unsafe { &*cache_ptr }.evict_from_layer_by(0, true)));
            }));
            cache.set(b"key", b"v1", b"", TTL).expect("set");
            drop(hook);
            evicted.get().expect("the hook must have run")
        }

        #[test]
        fn a_set_is_readable_when_sole_segment_eviction_runs_before_its_publish() {
            let cache = single_ttl_layer_cache();
            assert!(
                !set_with_a_sole_eviction_before_publish(&cache),
                "the segment holds the SET's append pin"
            );
            assert_eq!(cache.get(b"key").as_deref(), Some(&b"v1"[..]));
            assert_eq!(cache.get(b"pad").map(|v| v.len()), Some(4096));

            // With the pin released, the same eviction takes the segment.
            assert!(cache.evict_from_layer_by(0, true));
            assert_eq!(cache.get(b"key"), None);
            assert_eq!(cache.stats().evictions.load(Ordering::Relaxed), 1);
        }

        /// Ordinary eviction takes a `Sealed` head without counting its
        /// append pins: checking them in `TtlLayer::detach` would make a head
        /// held by a streamed receive unevictable, which with one TTL bucket
        /// stops every write until the receive ends. The SET whose segment
        /// was taken finds so after its publish and writes again.
        #[test]
        fn a_set_is_readable_when_its_segment_is_sealed_and_evicted_before_its_publish() {
            let cache = single_ttl_layer_cache();
            cache.set(b"pad", &[b'p'; 4096], b"", TTL).expect("pad");
            let first = segment_of(&cache, b"pad").expect("pad's segment");
            let evicted = Rc::new(Cell::new(None));
            let result = Rc::clone(&evicted);
            let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
            let hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::SET_BEFORE_PUBLISH || result.get().is_some() {
                    return;
                }
                // SAFETY: `cache` outlives `hook`, which uninstalls this.
                let cache = unsafe { &*cache_ptr };
                // Too large for what is left of the segment: the bucket gets
                // a second segment and the first is sealed.
                cache
                    .set(b"big", &[b'b'; SEGMENT - 1024], b"", TTL)
                    .expect("big");
                result.set(Some(cache.evict_from(0)));
            }));
            cache.set(b"key", b"v1", b"", TTL).expect("set");
            drop(hook);
            assert_ne!(segment_of(&cache, b"big"), Some(first));
            assert_eq!(
                evicted.get(),
                Some(true),
                "ordinary eviction takes the sealed head despite the append pin"
            );
            assert_eq!(cache.get(b"pad"), None, "the head was evicted");
            assert_eq!(cache.get(b"key").as_deref(), Some(&b"v1"[..]));
            assert_ne!(segment_of(&cache, b"key"), Some(first));
        }

        /// A demotion into an mmap tier whose segment an evictor takes before
        /// the entry is published unlinks the entry and marks the item
        /// deleted. The demoter holds no pin on a disk segment, so the
        /// segment can finish being swept and be reused before the mark: the
        /// mark must then not touch the item another key now has at that
        /// offset. Before, `DiskLayer::cancel_write_item` set its deleted
        /// flag, a bit of that key's header, unchecked (CRUCIBLE-138).
        #[test]
        #[cfg_attr(miri, ignore = "file-backed mmap is unsupported under Miri")]
        fn a_demotion_unpublished_after_a_reuse_marks_no_other_item() {
            let dir = tempfile::tempdir().unwrap();
            let main = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(8 * SEGMENT)
                .spare_capacity(2)
                .config(
                    LayerConfig::new()
                        .with_next_layer(1)
                        .with_demotion_threshold(0),
                )
                .build()
                .expect("ttl layer");
            let disk = crate::disk::DiskLayerBuilder::new()
                .layer_id(1)
                .pool_id(2)
                .segment_size(SEGMENT)
                .path(dir.path().join("disk"))
                .size(4 * SEGMENT)
                .build()
                .expect("disk layer");
            let cache = TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(12)))
                .with_ttl_layer(main)
                .with_disk_layer(disk)
                .build();
            cache.set(b"pad", &[b'p'; 4096], b"", TTL).expect("set");
            cache.set(b"key", b"v1", b"", TTL).expect("set");

            let ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
            let publishes = Rc::new(Cell::new(0));
            let taken = Rc::new(Cell::new(None));
            let victim = Rc::new(std::cell::RefCell::new(None));
            let (publishes2, taken2, victim2) = (publishes.clone(), taken.clone(), victim.clone());
            let hook = interpose::install(Box::new(move |phase| {
                // SAFETY: the cache outlives the hook, dropped below.
                let cache = unsafe { &*ptr };
                let CacheLayer::Disk(disk) = cache.layer(1).unwrap() else {
                    panic!("no mmap tier");
                };
                if phase == interpose::SET_BEFORE_PUBLISH {
                    publishes2.set(publishes2.get() + 1);
                    if publishes2.get() == 2 {
                        // Another thread's evictor detaches the segment the
                        // demotion of `key` wrote to...
                        taken2.set(disk.buckets().evict_oldest_sole_segment(disk.pool()));
                        assert!(taken2.get().is_some());
                    }
                } else if phase == interpose::UNPUBLISH_BEFORE_MARK && victim2.borrow().is_none() {
                    // ...and finishes, and writers reuse the segment.
                    let id = taken2.get().expect("a segment was taken");
                    disk.process_evicted_segment(id, cache.hashtable.as_ref());
                    for i in 0..4u64 {
                        let key = format!("new{i}");
                        let ttl = Duration::from_secs(5000 + 200 * i);
                        let location = disk
                            .write_item(key.as_bytes(), &[0u8; 30 * 1024], b"", ttl)
                            .expect("write");
                        if location.segment_id(disk.pool().layout()) == id {
                            *victim2.borrow_mut() = Some((key, location));
                            break;
                        }
                    }
                    assert!(victim2.borrow().is_some(), "the segment was not reused");
                }
            }));
            assert!(cache.evict_from_layer_by(0, true));
            drop(hook);
            let CacheLayer::Disk(disk) = cache.layer(1).unwrap() else {
                panic!("no mmap tier");
            };
            let (key, location) = victim.borrow().clone().expect("the mark was reached");
            let guard = disk
                .get_item(location, key.as_bytes())
                .expect("the other key's item was deleted");
            assert!(
                guard.value().iter().all(|&b| b == 0),
                "the other key's value was changed"
            );
        }

        /// A demotion into a disk tier whose segment an evictor detaches,
        /// sweeps and frees between the demoter's write and its publish. The
        /// disk layers give the demoter no pin, so the sweep passes the item
        /// before its entry exists: the demoter must unlink the entry it
        /// publishes, or it names a freed segment, and count the demotion
        /// as failed (CRUCIBLE-138).
        fn a_demotion_into_a_segment_freed_before_its_publish_is_unlinked(io_uring: bool) {
            let dir = tempfile::tempdir().unwrap();
            let main = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(8 * SEGMENT)
                .spare_capacity(2)
                .config(
                    LayerConfig::new()
                        .with_next_layer(1)
                        .with_demotion_threshold(0),
                )
                .build()
                .expect("ttl layer");
            let builder = TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(12)))
                .with_ttl_layer(main);
            let cache = if io_uring {
                builder.with_io_uring_disk_layer(
                    crate::disk::IoUringDiskLayerBuilder::new()
                        .layer_id(1)
                        .pool_id(2)
                        .segment_size(SEGMENT)
                        .segment_count(4)
                        .build(),
                )
            } else {
                builder.with_disk_layer(
                    crate::disk::DiskLayerBuilder::new()
                        .layer_id(1)
                        .pool_id(2)
                        .segment_size(SEGMENT)
                        .path(dir.path().join("disk"))
                        .size(4 * SEGMENT)
                        .build()
                        .expect("disk layer"),
                )
            }
            .build();
            cache.set(b"key", b"v1", b"", TTL).expect("set");

            let ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
            let freed = Rc::new(Cell::new(None));
            let freed2 = Rc::clone(&freed);
            let hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::SET_BEFORE_PUBLISH || freed2.get().is_some() {
                    return;
                }
                // SAFETY: the cache outlives the hook, dropped below.
                let cache = unsafe { &*ptr };
                let hashtable = cache.hashtable.as_ref();
                let id = match cache.layer(1).unwrap() {
                    CacheLayer::Disk(disk) => {
                        let id = disk.buckets().evict_oldest_sole_segment(disk.pool());
                        id.inspect(|&id| disk.process_evicted_segment(id, hashtable))
                    }
                    CacheLayer::IoUringDisk(disk) => {
                        let id = disk.buckets().evict_oldest_sole_segment(disk.pool());
                        id.inspect(|&id| disk.process_evicted_segment(id, hashtable))
                    }
                    _ => panic!("no disk tier"),
                };
                freed2.set(Some(id.expect("the demotion's segment was taken")));
            }));
            assert!(cache.evict_from_layer_by(0, true));
            drop(hook);
            let freed = freed.get().expect("the demoter published");
            let disk = cache.layer(1).unwrap();
            assert_eq!(
                disk.segment_state_and_incarnation(freed).map(|(s, _)| s),
                Some(State::Free)
            );
            for incarnation in 0..=u8::MAX {
                let location = ItemLocation::new(disk.layout(), 2, freed, incarnation, 0);
                assert!(
                    cache
                        .hashtable
                        .get_item_frequency(b"key", location.to_location())
                        .is_none(),
                    "the entry names the freed segment {freed}"
                );
            }
            assert_eq!(cache.get(b"key"), None);
            assert_eq!(cache.stats().demotion_failures.load(Ordering::Relaxed), 1);
        }

        #[test]
        #[cfg_attr(miri, ignore = "file-backed mmap is unsupported under Miri")]
        fn a_demotion_into_an_mmap_segment_freed_before_its_publish_is_unlinked() {
            a_demotion_into_a_segment_freed_before_its_publish_is_unlinked(false);
        }

        #[test]
        fn a_demotion_into_an_io_uring_segment_freed_before_its_publish_is_unlinked() {
            a_demotion_into_a_segment_freed_before_its_publish_is_unlinked(true);
        }

        /// An `s3fifo` cache: a small queue of 4 segments and a main cache of 8.
        fn s3fifo_cache() -> TieredCache<MultiChoiceHashtable> {
            let fifo = FifoLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(4 * SEGMENT)
                .config(LayerConfig::new().with_ghosts(true))
                .build()
                .expect("fifo layer");
            let main = TtlLayerBuilder::new()
                .layer_id(1)
                .pool_id(1)
                .segment_size(SEGMENT)
                .heap_size(8 * SEGMENT)
                .spare_capacity(2)
                .config(LayerConfig::new())
                .build()
                .expect("ttl layer");
            TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(12)))
                .with_fifo_layer(fifo)
                .with_ttl_layer(main)
                .build()
        }

        /// Run `read` on a cache that holds `key`, and between its lookup and
        /// its pin move the item: SETs of other keys evict its segment, and a
        /// SET of `key` after each keeps it present throughout.
        fn read_while_the_item_moves<R>(
            read: impl FnOnce(&TieredCache<MultiChoiceHashtable>) -> R,
        ) -> R {
            let cache = s3fifo_cache();
            cache.set(b"key", b"value", b"", TTL).expect("set");
            let locate = |cache: &TieredCache<MultiChoiceHashtable>| {
                let verifier = cache.create_key_verifier();
                let (location, _) = cache.hashtable.lookup(b"key", &verifier).expect("present");
                location
            };
            let before = locate(&cache);

            let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
            let ran = Rc::new(Cell::new(false));
            let r = Rc::clone(&ran);
            let hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::GET_BEFORE_PIN || r.replace(true) {
                    return;
                }
                // SAFETY: `cache` outlives `hook`, which uninstalls this.
                let cache = unsafe { &*cache_ptr };
                for i in 0..8 {
                    let filler = format!("fill{i}");
                    cache
                        .set(filler.as_bytes(), &[b'f'; SEGMENT - 1024], b"", TTL)
                        .expect("fill");
                    cache.set(b"key", b"value", b"", TTL).expect("set");
                }
            }));
            let result = read(&cache);
            drop(hook);
            assert!(ran.get());
            assert_ne!(locate(&cache), before, "the item must have moved");
            let layer = cache.layer(0).expect("layer 0");
            assert_eq!(
                layer.item_ttl(ItemLocation::from_location(before)),
                None,
                "its first segment must have been reused; the test is vacuous"
            );
            result
        }

        /// A TTL read whose item moves between the lookup and the pin finds
        /// it at its new place: the key was never absent.
        #[test]
        fn a_ttl_read_finds_an_item_that_moved_after_its_lookup() {
            let ttl = read_while_the_item_moves(|cache| cache.ttl(b"key"));
            assert!(ttl.is_some(), "ttl: a present key is absent");
            let expiry = read_while_the_item_moves(|cache| cache.expiry(b"key"));
            assert!(
                matches!(expiry, crate::KeyExpiry::At(_)),
                "expiry: a present key is {expiry:?}"
            );
        }

        /// Under `s3fifo`, the small-queue segment a SET appended to is
        /// evicted between the append and the publish, and then reused 0, 1
        /// or 64 times. The SET is still readable: its append pin is held
        /// until the publish, so the eviction condemns the segment and the
        /// SET writes again. Without the pin held that long, the segment is
        /// freed and reused, and after 64 reuses its 6-bit incarnation is the
        /// one the location names again, so the publish names a slot of the
        /// new incarnation and the item is lost.
        #[test]
        fn an_s3fifo_set_is_readable_when_its_segment_is_evicted_before_its_publish() {
            for reuses in [0usize, 1, 64] {
                let cache = s3fifo_cache();
                cache.set(b"pad", &[b'p'; 4096], b"", TTL).expect("pad");
                let first = segment_of(&cache, b"pad").expect("pad's segment");
                let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
                let ran = Rc::new(Cell::new(false));
                let r = Rc::clone(&ran);
                let hook = interpose::install(Box::new(move |phase| {
                    if phase != interpose::SET_BEFORE_PUBLISH || r.replace(true) {
                        return;
                    }
                    // SAFETY: `cache` outlives `hook`, which uninstalls this.
                    let cache = unsafe { &*cache_ptr };
                    let segment = cache.layer(0).unwrap().get_segment(first).unwrap();
                    let incarnation = segment.incarnation();
                    // Each SET fills a segment, so every 4 cycle the queue.
                    for i in 0..(4 + 4 * reuses) {
                        let _ = cache.set(
                            format!("big{i}").as_bytes(),
                            &[b'b'; SEGMENT - 1024],
                            b"",
                            TTL,
                        );
                        if reuses == 64
                            && i > 8
                            && segment.incarnation() == incarnation
                            && segment.state() == State::Live
                        {
                            break;
                        }
                    }
                }));
                let result = cache.set(b"key", b"v1", b"", TTL);
                drop(hook);
                assert!(ran.get(), "the hook must have run");
                assert!(result.is_ok(), "reuses {reuses}: {result:?}");
                assert_eq!(
                    cache.get(b"key").as_deref(),
                    Some(&b"v1"[..]),
                    "reuses {reuses}"
                );
            }
        }

        /// Under `s3fifo`, a SET that fits the small queue's tail is stored
        /// while every sealed segment of the queue is held: the write needs no
        /// new segment.
        #[test]
        fn a_set_that_fits_the_small_queues_tail_needs_no_eviction() {
            let cache = s3fifo_cache();
            let layer = cache.layer(0).expect("layer 0");

            // Hold a reference on each segment as it fills, until the queue
            // is down to its last free segment.
            let mut held = Vec::new();
            for i in 0..3 {
                let key = format!("fill{i}");
                layer
                    .write_item_pinned(key.as_bytes(), &[b'f'; SEGMENT - 8192], b"", TTL)
                    .map(|(_, pin)| held.push(pin))
                    .expect("fill");
            }
            assert_eq!(layer.free_segment_count(), 1);

            for i in 0..8 {
                let key = format!("small{i}");
                cache
                    .set(key.as_bytes(), b"value", b"", TTL)
                    .unwrap_or_else(|e| panic!("{key} fits the tail: {e:?}"));
                assert_eq!(cache.get(key.as_bytes()).as_deref(), Some(&b"value"[..]));
            }
        }

        /// Under `s3fifo`, with every small-queue segment held, a SET is
        /// written to the main cache; when that segment is sealed and
        /// evicted between the write and the publish, the SET writes again
        /// and stays readable.
        #[test]
        fn a_set_sent_to_the_main_cache_is_readable_when_its_segment_is_evicted_before_its_publish()
        {
            let cache = s3fifo_cache();
            let layer = cache.layer(0).expect("layer 0");
            let mut held = Vec::new();
            for i in 0..4 {
                let key = format!("fill{i}");
                layer
                    .write_item_pinned(key.as_bytes(), &[b'f'; SEGMENT - 8192], b"", TTL)
                    .map(|(_, pin)| held.push(pin))
                    .expect("fill");
            }
            assert_eq!(layer.free_segment_count(), 0);

            let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
            let ran = Rc::new(Cell::new(false));
            let r = Rc::clone(&ran);
            let hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::SET_BEFORE_PUBLISH || r.replace(true) {
                    return;
                }
                // SAFETY: `cache` outlives `hook`, which uninstalls this.
                let cache = unsafe { &*cache_ptr };
                // Each SET fills a main-cache segment of the same TTL, so the
                // key's segment is sealed and, with the main cache's 8
                // segments, evicted.
                for i in 0..16 {
                    let _ = cache.set(
                        format!("big{i}").as_bytes(),
                        &[b'b'; SEGMENT - 1024],
                        b"",
                        TTL,
                    );
                }
            }));
            // Larger than what the fills left in layer 0's write segment.
            let value = [b'v'; 16384];
            let result = cache.set(b"key", &value, b"", TTL);
            drop(hook);
            assert!(ran.get(), "the hook must have run");
            assert!(result.is_ok(), "{result:?}");
            assert!(
                cache.stats.admission_bypasses.load(Ordering::Relaxed) > 0,
                "the SET went to the main cache"
            );
            assert_eq!(cache.get(b"key").as_deref(), Some(&value[..]));
            drop(held);
        }

        /// Under `s3fifo`, `maintain` with a target layer 0 cannot reach
        /// evicts nothing from a full layer 1. Layer 1's evictions make room
        /// for layer 0's demotions, and layer 0 has nothing to evict, so they
        /// could only discard the main cache, a segment a round.
        #[test]
        fn maintain_toward_a_target_layer_0_cannot_reach_leaves_a_full_layer_1() {
            let cache = s3fifo_cache();
            let main = cache.layer(1).expect("layer 1");
            let mut i = 0;
            while main.free_segment_count() > 0 {
                main.write_item(
                    format!("main{i}").as_bytes(),
                    &[b'm'; SEGMENT - 1024],
                    b"",
                    TTL,
                )
                .expect("fill layer 1");
                i += 1;
            }
            let before = cache.stats().snapshot().evictions;
            for _ in 0..10 {
                // Layer 0 has 4 segments, so it can never have more than 4
                // free.
                cache.maintain(4);
            }
            assert_eq!(cache.stats().snapshot().evictions, before);
            assert_eq!(main.free_segment_count(), 0);
        }

        /// As [`a_set_sent_to_the_main_cache_is_readable_when_its_segment_is_evicted_before_its_publish`],
        /// with the key's main-cache segment numbered past the small queue's
        /// segments, so the re-check must ask the layer that was written.
        #[test]
        fn a_set_sent_to_the_main_cache_is_rechecked_there_when_its_segment_id_is_not_layer_0s() {
            let cache = s3fifo_cache();
            let layer = cache.layer(0).expect("layer 0");
            let mut held = Vec::new();
            for i in 0..4 {
                let key = format!("fill{i}");
                layer
                    .write_item_pinned(key.as_bytes(), &[b'f'; SEGMENT - 8192], b"", TTL)
                    .map(|(_, pin)| held.push(pin))
                    .expect("fill");
            }
            let main = cache.layer(1).expect("layer 1");
            for i in 0..5 {
                main.write_item(
                    format!("m{i}").as_bytes(),
                    &[b'm'; SEGMENT - 1024],
                    b"",
                    TTL,
                )
                .expect("fill layer 1");
            }
            let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
            let ran = Rc::new(Cell::new(false));
            let r = Rc::clone(&ran);
            let hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::SET_BEFORE_PUBLISH || r.replace(true) {
                    return;
                }
                // SAFETY: `cache` outlives `hook`, which uninstalls this.
                let cache = unsafe { &*cache_ptr };
                for i in 0..16 {
                    let _ = cache.set(
                        format!("big{i}").as_bytes(),
                        &[b'b'; SEGMENT - 1024],
                        b"",
                        TTL,
                    );
                }
            }));
            let value = [b'v'; 16384];
            let result = cache.set(b"key", &value, b"", TTL);
            drop(hook);
            assert!(ran.get());
            assert!(result.is_ok(), "{result:?}");
            assert_eq!(cache.get(b"key").as_deref(), Some(&value[..]));
            drop(held);
        }

        /// `maintain` over held small-queue segments: each is condemned
        /// without freeing one, and layer 1 loses at most the segment that
        /// makes room for demotions.
        #[test]
        fn maintain_over_held_segments_evicts_at_most_one_layer_1_segment() {
            let cache = s3fifo_cache();
            let layer = cache.layer(0).expect("layer 0");
            let main = cache.layer(1).expect("layer 1");
            let mut held = Vec::new();
            for i in 0..4 {
                layer
                    .write_item_pinned(
                        format!("fill{i}").as_bytes(),
                        &[b'f'; SEGMENT - 8192],
                        b"",
                        TTL,
                    )
                    .map(|(_, pin)| held.push(pin))
                    .expect("fill");
            }
            let mut i = 0;
            while main.free_segment_count() > 0 {
                main.write_item(
                    format!("main{i}").as_bytes(),
                    &[b'm'; SEGMENT - 1024],
                    b"",
                    TTL,
                )
                .expect("fill layer 1");
                i += 1;
            }
            let before = cache.stats().snapshot().evictions;
            cache.maintain(1);
            let evictions = cache.stats().snapshot().evictions - before;
            assert!(evictions <= 1, "{evictions} evictions");
            drop(held);
        }

        /// Several writers on one TTL bucket that keeps evicting: no SET
        /// answered OK leaves an entry naming a segment that was evicted.
        /// Each key is written once, so an entry that resolves to nothing
        /// at the end is one whose segment was swept before its publish.
        #[test]
        #[cfg_attr(
            miri,
            ignore = "a stress test, too slow under Miri; the interpose test above covers the race"
        )]
        fn concurrent_sets_leave_no_entry_in_an_evicted_segment() {
            const THREADS: usize = 8;
            // Few segments per bucket, so a segment just sealed is soon its
            // bucket's head and the one eviction takes.
            const BUCKETS: usize = 6;
            let sets: usize = 20_000;
            let ttl = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(16 * SEGMENT)
                .spare_capacity(2)
                .config(LayerConfig::new().with_ghosts(true))
                .build()
                .expect("ttl layer");
            let cache = Arc::new(
                TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(18)))
                    .with_ttl_layer(ttl)
                    .build(),
            );
            let handles: Vec<_> = (0..THREADS)
                .map(|t| {
                    let cache = Arc::clone(&cache);
                    std::thread::spawn(move || {
                        let value = [b'v'; 1000];
                        for i in 0..sets {
                            let key = format!("t{t}k{i}");
                            let ttl = TTL * (1 + (i % BUCKETS) as u32);
                            cache.set(key.as_bytes(), &value, b"", ttl).expect("set");
                        }
                    })
                })
                .collect();
            for handle in handles {
                handle.join().unwrap();
            }
            // The cache's verifier reads the key at the entry's location,
            // which a lost entry no longer holds; this one takes the tag's
            // word for it, so a lost entry is found.
            struct AnyKey;
            impl KeyVerifier for AnyKey {
                fn verify(&self, _: &[u8], _: Location, _: bool) -> bool {
                    true
                }
            }
            let layer = &cache.layers[0];
            let mut lost = 0;
            for t in 0..THREADS {
                for i in 0..sets {
                    let key = format!("t{t}k{i}");
                    let Some((location, _)) = cache.hashtable.lookup(key.as_bytes(), &AnyKey)
                    else {
                        continue;
                    };
                    let location = ItemLocation::from_location(location);
                    let (_, segment_id, incarnation, _) = location.unpack(layer.layout());
                    let held = layer.get_segment(segment_id).is_some_and(|segment| {
                        segment.incarnation() == incarnation
                            && matches!(segment.state(), State::Live | State::Sealed)
                    });
                    if !held {
                        lost += 1;
                    }
                }
            }
            assert!(cache.stats().evictions.load(Ordering::Relaxed) > 0);
            assert_eq!(lost, 0, "{lost} of {} SETs lost", THREADS * sets);
        }

        /// The same writers under the `merge` policy, with DELETEs driving
        /// compaction: merge passes, compaction and the fallback sweep all
        /// scan sealed segments while appends run, where the sweep-only test
        /// above never leaves whole-segment eviction. The deterministic
        /// tests in this module pin the back-outs one interleaving at a
        /// time; this one's value is the interleavings CI's TSan job
        /// explores. No SET answered OK may leave an entry naming a segment
        /// that was merged, compacted or evicted away.
        #[test]
        #[cfg_attr(
            miri,
            ignore = "a stress test, too slow under Miri; the interpose tests in this module cover the back-outs"
        )]
        fn concurrent_sets_and_deletes_under_merge_leave_no_dangling_entry() {
            const THREADS: usize = 8;
            // Few TTL buckets, so each holds a chain long enough to offer
            // merge candidates.
            const BUCKETS: usize = 3;
            let sets: usize = 20_000;
            let ttl = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(16 * SEGMENT)
                .spare_capacity(2)
                .config(
                    LayerConfig::new()
                        .with_ghosts(true)
                        .with_eviction_strategy(EvictionStrategy::Merge(MergeConfig::default())),
                )
                .build()
                .expect("ttl layer");
            let cache = Arc::new(
                TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(18)))
                    .with_ttl_layer(ttl)
                    .build(),
            );
            let merges = Arc::new(AtomicU64::new(0));
            let refused = Arc::new(AtomicU64::new(0));
            let handles: Vec<_> = (0..THREADS)
                .map(|t| {
                    let cache = Arc::clone(&cache);
                    let merges = Arc::clone(&merges);
                    let refused = Arc::clone(&refused);
                    std::thread::spawn(move || {
                        // Compaction reaches this phase too, but only from a
                        // DELETE: no key is written twice.
                        let in_set = Rc::new(Cell::new(false));
                        let flag = Rc::clone(&in_set);
                        let _hook = interpose::install(Box::new(move |phase| {
                            if phase == interpose::RELOCATE_BEFORE_SPLICE && flag.get() {
                                merges.fetch_add(1, Ordering::Relaxed);
                            }
                        }));
                        let value = [b'v'; 1000];
                        for i in 0..sets {
                            let key = format!("t{t}k{i}");
                            let ttl = TTL * (1 + (i % BUCKETS) as u32);
                            in_set.set(true);
                            let set = cache.set(key.as_bytes(), &value, b"", ttl);
                            in_set.set(false);
                            match set {
                                Ok(_) => {}
                                // A SET can be refused while other writers
                                // run. The key is then not stored, which the
                                // check below skips; the count is bounded
                                // after the join.
                                Err(CacheError::OutOfMemory) => {
                                    refused.fetch_add(1, Ordering::Relaxed);
                                }
                                Err(e) => panic!("set: {e:?}"),
                            }
                            // A key 16 sets back on this thread is about two
                            // segments back across all eight, so it sits in a
                            // sealed segment with a sealed predecessor --
                            // what `mark_deleted_and_compact` needs. Three
                            // deletes per four sets empty those segments to
                            // where the pair fits compaction's combined-live
                            // bound.
                            if i % 4 == 0 && i >= 64 {
                                for d in 16..19 {
                                    let old = format!("t{t}k{}", i - d);
                                    cache.delete(old.as_bytes());
                                }
                            }
                        }
                    })
                })
                .collect();
            for handle in handles {
                handle.join().unwrap();
            }
            // See `concurrent_sets_leave_no_entry_in_an_evicted_segment` on
            // taking the tag's word for the key.
            struct AnyKey;
            impl KeyVerifier for AnyKey {
                fn verify(&self, _: &[u8], _: Location, _: bool) -> bool {
                    true
                }
            }
            let layer = &cache.layers[0];
            let mut lost = 0;
            for t in 0..THREADS {
                for i in 0..sets {
                    let key = format!("t{t}k{i}");
                    let Some((location, _)) = cache.hashtable.lookup(key.as_bytes(), &AnyKey)
                    else {
                        continue;
                    };
                    let location = ItemLocation::from_location(location);
                    let (_, segment_id, incarnation, _) = location.unpack(layer.layout());
                    let held = layer.get_segment(segment_id).is_some_and(|segment| {
                        segment.incarnation() == incarnation
                            && matches!(segment.state(), State::Live | State::Sealed)
                    });
                    if !held {
                        lost += 1;
                    }
                }
            }
            // About 1200 per run at this tuning, so a zero is a broken
            // workload, not an unlucky one.
            assert!(
                cache.stats().compactions.load(Ordering::Relaxed) > 0,
                "no compaction ran, so this run cannot say anything about its scans"
            );
            assert!(
                merges.load(Ordering::Relaxed) > 0,
                "no merge pass ran, so this run cannot say anything about its scans"
            );
            assert_eq!(
                lost,
                0,
                "{lost} of {} SETs left a dangling entry",
                THREADS * sets
            );
            let refused = refused.load(Ordering::Relaxed);
            assert!(
                refused < (THREADS * sets / 10) as u64,
                "{refused} of {} SETs refused",
                THREADS * sets
            );
            // With the other writers gone nothing may refuse a SET. A
            // corrupted segment chain keeps refusing them (CRUCIBLE-103).
            // Twice the heap, so that these SETs evict.
            for i in 0..2 * 16 * SEGMENT / 1000 {
                let key = format!("after{i}");
                cache
                    .set(key.as_bytes(), &[b'v'; 1000], b"", TTL)
                    .expect("a SET with no other writer running");
            }
        }

        #[test]
        fn a_deleted_key_stays_deleted_when_sole_segments_are_reused() {
            let cache = single_ttl_layer_cache();
            set_with_a_sole_eviction_before_publish(&cache);
            cache.delete(b"key");
            assert_eq!(cache.get(b"key"), None);
            // One small item per use of a segment, so the bytes of `key`
            // survive. The location's incarnation tag has 6 bits: 64 reuses
            // of a segment make an entry left in it valid again. Under Miri
            // (~100x slower) two wraps of the tag are enough; natively the
            // loop covers 31.
            let reuses = if cfg!(miri) { 130 } else { 2000 };
            for i in 0..reuses {
                cache.set(b"r", b"x", b"", TTL * 2).expect("set");
                assert_eq!(cache.get(b"key"), None, "deleted key read at reuse {i}");
                cache.evict_from_layer_by(0, true);
            }
        }

        fn segment_of(cache: &TieredCache<MultiChoiceHashtable>, key: &[u8]) -> Option<u32> {
            let verifier = cache.create_key_verifier();
            let (location, _) = cache.hashtable.lookup(key, &verifier)?;
            Some(ItemLocation::from_location(location).segment_id(cache.layers[0].layout()))
        }

        /// Two segments in one bucket: `s1` sealed and `s2` live, each
        /// holding one live 4 KiB item, so the pair is well under
        /// compaction's combined-live bound. Returns `s2` and the key of its
        /// live item.
        fn two_sparse_segments(cache: &TieredCache<MultiChoiceHashtable>) -> (u32, String) {
            let value = vec![b'v'; 4096];
            let keys: Vec<String> = (0..20).map(|i| format!("fill{i:02}")).collect();
            for key in &keys {
                cache.set(key.as_bytes(), &value, b"", TTL).expect("set");
            }
            let s1 = segment_of(cache, keys[0].as_bytes()).expect("first key");
            let s2 = segment_of(cache, keys[19].as_bytes()).expect("last key");
            assert_ne!(s1, s2, "the fill must span two segments");
            let (in_s1, in_s2): (Vec<_>, Vec<_>) = keys
                .iter()
                .partition(|k| segment_of(cache, k.as_bytes()) == Some(s1));
            assert!(
                in_s2
                    .iter()
                    .all(|k| segment_of(cache, k.as_bytes()) == Some(s2))
            );
            // With two segments in the bucket these deletes cannot compact.
            for key in in_s1[1..].iter().chain(&in_s2[1..]) {
                assert!(cache.delete(key.as_bytes()));
            }
            assert_eq!(segment_of(cache, in_s1[0].as_bytes()), Some(s1));
            (s2, in_s2[0].clone())
        }

        /// Seal `s2` with a SET too large for what is left of it, then
        /// delete its last live item, which compacts it with `s1`.
        fn seal_and_compact(cache: &TieredCache<MultiChoiceHashtable>, s2: u32, last_in_s2: &str) {
            cache
                .set(b"big", &vec![b'b'; SEGMENT - 1024], b"", TTL)
                .expect("big set");
            assert_ne!(segment_of(cache, b"big"), Some(s2));
            assert!(cache.delete(last_in_s2.as_bytes()));
        }

        /// Run `seal_and_compact` from inside the SET of `parked`, at the
        /// interpose point `at`.
        fn compact_under_a_set(at: u8) -> TieredCache<MultiChoiceHashtable> {
            let cache = single_ttl_layer_cache();
            let (s2, last_in_s2) = two_sparse_segments(&cache);
            let ran = Rc::new(Cell::new(false));
            let flag = Rc::clone(&ran);
            let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
            let hook = interpose::install(Box::new(move |phase| {
                if phase != at || flag.get() {
                    return;
                }
                flag.set(true);
                // SAFETY: `cache` outlives `hook`, which uninstalls this.
                seal_and_compact(unsafe { &*cache_ptr }, s2, &last_in_s2);
            }));
            cache
                .set(b"parked", &[b'p'; 512], b"", TTL)
                .expect("parked set");
            drop(hook);
            assert!(ran.get(), "the hook must have run");
            assert_eq!(cache.get(b"big").map(|v| v.len()), Some(SEGMENT - 1024));
            cache
        }

        /// A DELETE that compacts the segment a SET has reserved space in,
        /// before the SET has written its header, must not copy the
        /// unwritten bytes.
        ///
        /// The SET of `parked` is stopped between `reserve_space` and the
        /// header write. Meanwhile a large SET seals its segment and a DELETE
        /// of the segment's other item compacts it with its sealed
        /// predecessor. Scanning to `write_offset`, which covers the
        /// reservation, the compaction would parse the zeroed header there as
        /// an item with an empty key, which fails `append_item`'s assertion
        /// and aborts a release build. It backs out on the SET's append pin
        /// instead; it must, because this hook runs on the SET's own thread,
        /// where waiting for the append (`settled_write_offset`) would never
        /// return.
        #[test]
        fn delete_does_not_compact_a_segment_with_a_reservation_unwritten() {
            let cache = compact_under_a_set(interpose::APPEND_AFTER_RESERVE);
            assert_eq!(cache.get(b"parked").as_deref(), Some(&[b'p'; 512][..]));
        }

        /// A DELETE that compacts the segment a SET has written to, before
        /// the SET has published its hashtable entry, must not lose the item.
        ///
        /// A compaction that ran would find no entry for `parked`, leave it
        /// out of the spare and free the segment. The SET would then publish
        /// an entry into the freed segment and return `Ok`.
        #[test]
        fn delete_does_not_compact_away_an_item_not_yet_published() {
            let cache = compact_under_a_set(interpose::SET_BEFORE_PUBLISH);
            assert_eq!(cache.get(b"parked").as_deref(), Some(&[b'p'; 512][..]));
        }

        /// A `merge` eviction pass that reaches a segment holding an item
        /// whose SET has not indexed it yet must not lose the item.
        ///
        /// Three sealed segments are the merge candidates, the last holding
        /// `parked`, which no entry names yet. The pass merges the first two
        /// and leaves the held one in place.
        #[test]
        fn merge_eviction_does_not_drop_an_item_not_yet_published() {
            let ttl = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(16 * SEGMENT)
                .spare_capacity(2)
                .config(
                    LayerConfig::new().with_ghosts(true).with_eviction_strategy(
                        EvictionStrategy::Merge(
                            MergeConfig::new()
                                .with_target_ratio(0.1)
                                .with_min_segments(3),
                        ),
                    ),
                )
                .build()
                .expect("ttl layer");
            let cache = TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(12)))
                .with_ttl_layer(ttl)
                .build();
            let value = vec![b'v'; 4096];
            for i in 0..35 {
                let key = format!("fill{i:02}");
                cache.set(key.as_bytes(), &value, b"", TTL).expect("set");
            }
            let s2 = segment_of(&cache, b"fill34").expect("last key");
            assert_ne!(segment_of(&cache, b"fill15"), Some(s2));

            let ran = Rc::new(Cell::new(false));
            let flag = Rc::clone(&ran);
            let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
            let hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::SET_BEFORE_PUBLISH || flag.get() {
                    return;
                }
                flag.set(true);
                // SAFETY: `cache` outlives `hook`, which uninstalls this.
                let cache = unsafe { &*cache_ptr };
                cache
                    .set(b"big", &vec![b'b'; SEGMENT - 1024], b"", TTL)
                    .expect("big set");
                assert_ne!(segment_of(cache, b"big"), Some(s2));
                assert!(cache.evict_from_layer(0), "the merge pass must run");
            }));
            cache
                .set(b"parked", &[b'p'; 512], b"", TTL)
                .expect("parked set");
            drop(hook);
            assert!(ran.get(), "the hook must have run");
            assert_eq!(cache.get(b"parked").as_deref(), Some(&[b'p'; 512][..]));
            assert!(cache.contains(b"fill34"), "the held segment is not merged");
        }

        /// A DELETE that empties the head segment must not free the spare a
        /// compaction put in its place.
        ///
        /// The DELETE of `s1`'s last item passes `try_free_empty_segment`'s
        /// checks. Before it detaches `s1`, a DELETE in `s2` compacts the
        /// pair, and the spare holding `s2`'s survivor becomes the head.
        /// Freeing the spare would leave its items' entries pointing at a
        /// freed segment.
        #[test]
        fn freeing_an_empty_head_does_not_free_the_spare_that_replaced_it() {
            let cache = single_ttl_layer_cache();
            let value = vec![b'v'; 4096];
            let keys: Vec<String> = (0..20).map(|i| format!("fill{i:02}")).collect();
            for key in &keys {
                cache.set(key.as_bytes(), &value, b"", TTL).expect("set");
            }
            let s1 = segment_of(&cache, keys[0].as_bytes()).expect("first key");
            let s2 = segment_of(&cache, keys[19].as_bytes()).expect("last key");
            assert_ne!(s1, s2, "the fill must span two segments");
            let (in_s1, in_s2): (Vec<_>, Vec<_>) = keys
                .iter()
                .partition(|k| segment_of(&cache, k.as_bytes()) == Some(s1));
            // `s2` is live and the bucket holds two segments, so none of
            // these deletes compacts.
            for key in in_s1[1..].iter().chain(&in_s2[2..]) {
                assert!(cache.delete(key.as_bytes()));
            }
            cache
                .set(b"big", &vec![b'b'; SEGMENT - 1024], b"", TTL)
                .expect("big set");
            assert_ne!(segment_of(&cache, b"big"), Some(s2));

            let ran = Rc::new(Cell::new(false));
            let flag = Rc::clone(&ran);
            let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
            let compacting = in_s2[0].clone();
            let hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::FREE_EMPTY_BEFORE_DETACH || flag.get() {
                    return;
                }
                flag.set(true);
                // SAFETY: `cache` outlives `hook`, which uninstalls this.
                let cache = unsafe { &*cache_ptr };
                let before = cache.stats().compactions.load(Ordering::Relaxed);
                assert!(cache.delete(compacting.as_bytes()));
                assert_eq!(
                    cache.stats().compactions.load(Ordering::Relaxed),
                    before + 1,
                    "the DELETE in s2 must compact it with s1"
                );
            }));
            assert!(cache.delete(in_s1[0].as_bytes()));
            drop(hook);
            assert!(ran.get(), "the hook must have run");

            let survivor = in_s2[1].as_bytes();
            assert_eq!(
                cache.get(survivor).map(|v| v.len()),
                Some(value.len()),
                "the survivor relocated to the spare must stay readable"
            );
            assert_eq!(cache.get(b"big").map(|v| v.len()), Some(SEGMENT - 1024));
        }

        /// `compact_under_a_set` for any write: `prepare` runs first, then
        /// `write` with the compaction at `SET_BEFORE_PUBLISH`.
        fn compact_under_a_write(
            prepare: impl FnOnce(&TieredCache<MultiChoiceHashtable>),
            write: impl FnOnce(&TieredCache<MultiChoiceHashtable>),
        ) {
            let cache = single_ttl_layer_cache();
            prepare(&cache);
            let (s2, last_in_s2) = two_sparse_segments(&cache);
            let ran = Rc::new(Cell::new(false));
            let flag = Rc::clone(&ran);
            let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
            let hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::SET_BEFORE_PUBLISH || flag.replace(true) {
                    return;
                }
                // SAFETY: `cache` outlives `hook`, which uninstalls this.
                seal_and_compact(unsafe { &*cache_ptr }, s2, &last_in_s2);
            }));
            write(&cache);
            drop(hook);
            assert!(ran.get(), "the hook must have run");
            assert_eq!(cache.get(b"parked").as_deref(), Some(&[b'p'; 512][..]));
        }

        /// An ADD refused because a SET published the key first frees the
        /// item it wrote.
        #[test]
        fn a_refused_add_leaves_no_live_item() {
            let cache = single_ttl_layer_cache();
            let ran = Rc::new(Cell::new(false));
            let flag = Rc::clone(&ran);
            let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
            let hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::SET_BEFORE_PUBLISH || flag.replace(true) {
                    return;
                }
                // SAFETY: `cache` outlives `hook`, which uninstalls this.
                let cache = unsafe { &*cache_ptr };
                cache.set(b"key", b"set", b"", TTL).expect("set");
            }));
            assert_eq!(
                cache.add(b"key", b"add", b"", TTL),
                Err(CacheError::KeyExists)
            );
            drop(hook);
            assert!(ran.get(), "the hook must have run");
            assert_eq!(cache.get(b"key").as_deref(), Some(&b"set"[..]));
            assert_eq!(cache.resident_items(), 1);
        }

        /// Retiring a location whose segment has been evicted and refilled
        /// leaves the item now at its offset, under every reclaim policy.
        #[test]
        fn a_stale_location_does_not_delete_the_item_that_reused_its_offset() {
            let cache = single_ttl_layer_cache();
            let value = vec![b'v'; 4096];
            cache.set(b"k000000", &value, b"", TTL).expect("set");
            let (stale, _) = cache
                .hashtable
                .lookup(b"k000000", &cache.create_key_verifier())
                .expect("present");
            let CacheLayer::Ttl(layer) = &cache.layers[0] else {
                unreachable!("layer 0 is the TTL layer");
            };
            let item = ItemLocation::from_location(stale);
            let (_, segment_id, incarnation, offset) = item.unpack(layer.pool().layout());
            let segment = layer.pool().get(segment_id).expect("segment");
            // Keys of one length, so items land at the same offsets.
            let reused_by = (1..10_000)
                .map(|i| format!("k{i:06}"))
                .find(|key| {
                    cache.set(key.as_bytes(), &value, b"", TTL).expect("set");
                    segment.incarnation() != incarnation
                        && segment.verify_key_at_offset(offset, key.as_bytes(), false)
                })
                .expect("the segment was refilled");

            let resident = cache.resident_items();
            cache.mark_deleted_at(stale);
            cache.mark_deleted_at_free_empty(stale);
            cache.mark_deleted_at_with_compact(stale);
            assert_eq!(cache.resident_items(), resident);
            assert!(cache.contains(reused_by.as_bytes()));
        }

        #[test]
        fn delete_does_not_compact_away_an_added_item_not_yet_published() {
            compact_under_a_write(
                |_| {},
                |c| c.add(b"parked", &[b'p'; 512], b"", TTL).expect("add"),
            );
        }

        #[test]
        fn delete_does_not_compact_away_a_replacement_not_yet_published() {
            compact_under_a_write(
                |c| c.set(b"parked", b"old", b"", TTL).expect("set"),
                |c| {
                    c.replace(b"parked", &[b'p'; 512], b"", TTL)
                        .expect("replace")
                },
            );
        }

        #[test]
        fn delete_does_not_compact_away_a_cas_not_yet_published() {
            compact_under_a_write(
                |c| c.set(b"parked", b"old", b"", TTL).expect("set"),
                |c| {
                    let (_, token) = c.get_with_cas(b"parked").expect("gets");
                    let stored = c.cas(b"parked", &[b'p'; 512], b"", TTL, token);
                    assert_eq!(stored, Ok(true));
                },
            );
        }

        /// A demotion's copy in the main layer is held like a SET's item.
        #[test]
        fn delete_does_not_compact_away_a_demoted_item_not_yet_published() {
            let small = FifoLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(4 * SEGMENT)
                .config(
                    LayerConfig::new()
                        .with_next_layer(1)
                        .with_demotion_threshold(1),
                )
                .build()
                .expect("fifo layer");
            let main = TtlLayerBuilder::new()
                .layer_id(1)
                .pool_id(1)
                .segment_size(SEGMENT)
                .heap_size(16 * SEGMENT)
                .spare_capacity(2)
                .build()
                .expect("ttl layer");
            let cache = TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(12)))
                .with_fifo_layer(small)
                .with_ttl_layer(main)
                .build();
            let put = |cache: &TieredCache<MultiChoiceHashtable>, key: &[u8], value: &[u8]| {
                let loc = cache.layers[1]
                    .write_item(key, value, b"", TTL)
                    .expect("write");
                let verifier = cache.create_key_verifier();
                let _ = cache
                    .hashtable
                    .insert(key, loc.to_location(), &verifier)
                    .expect("insert");
                loc.segment_id(cache.layers[1].layout())
            };
            let value = vec![b'v'; 4096];
            let keys: Vec<(String, u32)> = (0..20)
                .map(|i| {
                    let key = format!("fill{i:02}");
                    let segment = put(&cache, key.as_bytes(), &value);
                    (key, segment)
                })
                .collect();
            let (s1, s2) = (keys[0].1, keys[19].1);
            assert_ne!(s1, s2);
            for (key, _) in keys[1..19].iter() {
                assert!(cache.delete(key.as_bytes()));
            }

            cache.set(b"parked", &[b'p'; 512], b"", TTL).expect("set");
            for _ in 0..4 {
                assert!(cache.get(b"parked").is_some());
            }
            cache
                .set(b"seal", &vec![b'b'; SEGMENT - 256], b"", TTL)
                .expect("seal");

            let ran = Rc::new(Cell::new(false));
            let flag = Rc::clone(&ran);
            let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
            let hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::SET_BEFORE_PUBLISH || flag.replace(true) {
                    return;
                }
                // SAFETY: `cache` outlives `hook`, which uninstalls this.
                let cache = unsafe { &*cache_ptr };
                assert_ne!(put(cache, b"big", &vec![b'b'; SEGMENT - 1024]), s2);
                assert!(cache.delete(b"fill19"));
            }));
            assert!(cache.evict_from_layer(0));
            drop(hook);
            assert!(ran.get(), "the demoter must have run");
            assert_eq!(cache.get(b"parked").as_deref(), Some(&[b'p'; 512][..]));
        }

        /// A transition whose state still matches is made although another
        /// field of the word changed between the read and the CAS.
        #[test]
        fn cas_metadata_survives_a_concurrent_chain_pointer_change() {
            let cache = single_ttl_layer_cache();
            let CacheLayer::Ttl(layer) = &cache.layers[0] else {
                unreachable!()
            };
            let segment = layer.pool().get(0).expect("segment");
            assert!(segment.try_reserve());
            let ptr: *const SliceSegment<'static> = segment;
            let ran = Rc::new(Cell::new(false));
            let flag = Rc::clone(&ran);
            let hook = interpose::install(Box::new(move |phase| {
                if phase == interpose::CAS_AFTER_LOAD && !flag.replace(true) {
                    // SAFETY: the pool outlives `hook`.
                    unsafe { &*ptr }.set_chain_ids(None, Some(5));
                }
            }));
            assert!(segment.cas_metadata(State::Reserved, State::Relinking, None, None));
            drop(hook);
            assert!(ran.get());
            assert_eq!(
                (segment.state(), segment.prev()),
                (State::Relinking, Some(5))
            );
        }

        /// A chain pointer rewrite is made although the segment's state
        /// changed between the read and the CAS.
        #[test]
        fn set_chain_ids_survives_a_concurrent_state_change() {
            let cache = single_ttl_layer_cache();
            let CacheLayer::Ttl(layer) = &cache.layers[0] else {
                unreachable!()
            };
            let segment = layer.pool().get(0).expect("segment");
            assert!(segment.try_reserve());
            let ptr: *const SliceSegment<'static> = segment;
            let ran = Rc::new(Cell::new(false));
            let flag = Rc::clone(&ran);
            let hook = interpose::install(Box::new(move |phase| {
                if phase == interpose::CAS_AFTER_LOAD && !flag.replace(true) {
                    // SAFETY: the pool outlives `hook`.
                    let segment = unsafe { &*ptr };
                    assert!(segment.cas_metadata(State::Reserved, State::Relinking, None, None));
                }
            }));
            segment.set_chain_ids(None, Some(5));
            drop(hook);
            assert!(ran.get());
            assert_eq!(
                (segment.state(), segment.prev()),
                (State::Relinking, Some(5))
            );
        }

        /// A merge pass that meets a held segment starts the next pass after
        /// it. Otherwise every pass until the holder lets go meets it again
        /// and evicts the bucket's head whole.
        #[test]
        fn a_held_segment_does_not_stop_later_merge_passes() {
            let ttl = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(16 * SEGMENT)
                .spare_capacity(2)
                .config(
                    LayerConfig::new()
                        .with_ghosts(true)
                        .with_eviction_strategy(EvictionStrategy::Merge(MergeConfig::new())),
                )
                .build()
                .expect("ttl layer");
            let cache = TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(12)))
                .with_ttl_layer(ttl)
                .build();
            let value = vec![b'v'; 4096];
            let keys: Vec<String> = (0..150).map(|i| format!("fill{i:03}")).collect();
            let mut held = None;
            for (i, key) in keys.iter().enumerate() {
                if i == 35 {
                    held = Some(cache.begin_segment_set(b"open", 512, TTL).expect("reserve"));
                }
                cache.set(key.as_bytes(), &value, b"", TTL).expect("set");
            }
            // Read by location order: segment -> its keys.
            let mut chain: Vec<(u32, Vec<&String>)> = Vec::new();
            for key in &keys {
                let id = segment_of(&cache, key.as_bytes()).expect("indexed");
                match chain.last_mut() {
                    Some((last, held)) if *last == id => held.push(key),
                    _ => chain.push((id, vec![key])),
                }
            }
            assert!(chain.len() >= 9);
            // The first pass merges segments 0 and 1 and leaves the cursor
            // on segment 2; hold it.
            assert!(cache.evict_from_layer(0));
            let open = held.as_ref().expect("reserved").location();
            assert_eq!(open.segment_id(cache.layers[0].layout()), chain[2].0);
            for _ in 0..3 {
                assert!(cache.evict_from_layer(0));
            }
            let kept = chain
                .iter()
                .filter(|(_, keys)| keys.iter().any(|k| cache.contains(k.as_bytes())))
                .count();
            drop(held);
            // One whole-segment eviction, of the head the first pass wrote,
            // then two merges, which keep some of every segment.
            assert_eq!(kept, chain.len() - 2, "segments with a surviving key");
        }

        /// A predecessor recycled into another bucket before compaction
        /// claims it is not taken for the predecessor.
        #[test]
        fn compaction_backs_out_when_its_predecessor_was_recycled() {
            let cache = single_ttl_layer_cache();
            let value = vec![b'v'; 4096];
            let keys: Vec<String> = (0..20).map(|i| format!("fill{i:02}")).collect();
            for key in &keys {
                cache.set(key.as_bytes(), &value, b"", TTL).expect("set");
            }
            let s1 = segment_of(&cache, keys[0].as_bytes()).expect("first key");
            let (in_s1, in_s2): (Vec<_>, Vec<_>) = keys
                .iter()
                .partition(|k| segment_of(&cache, k.as_bytes()) == Some(s1));
            for key in in_s1[1..].iter().chain(&in_s2[2..]) {
                assert!(cache.delete(key.as_bytes()));
            }
            cache
                .set(b"big", &vec![b'b'; SEGMENT - 1024], b"", TTL)
                .expect("big");
            let ran = Rc::new(Cell::new(false));
            let flag = Rc::clone(&ran);
            let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
            let last_in_s1 = in_s1[0].clone();
            let hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::RELOCATE_BEFORE_CLAIM || flag.replace(true) {
                    return;
                }
                // SAFETY: `cache` outlives `hook`, which uninstalls this.
                let cache = unsafe { &*cache_ptr };
                assert!(cache.delete(last_in_s1.as_bytes()));
                let CacheLayer::Ttl(layer) = &cache.layers[0] else {
                    unreachable!()
                };
                // Reserve segments until the freed one comes round.
                let mut others = Vec::new();
                loop {
                    let id = layer.pool().reserve().expect("a free segment");
                    if id == s1 {
                        break;
                    }
                    others.push(id);
                }
                let other_ttl = Duration::from_secs(100);
                let index = layer.buckets().get_bucket_index(other_ttl);
                let bucket = layer.buckets().get_bucket_by_index(index);
                for id in [s1, others.pop().expect("a second segment")] {
                    let segment = layer.pool().get(id).expect("segment");
                    segment.set_expire_at(crate::clock::now_unix_secs() + 100);
                    segment.set_bucket_id(index as u16);
                    bucket.append_segment(id, layer.pool()).expect("append");
                    if id == s1 {
                        let loc = layer.write_item(b"other", b"value", b"", other_ttl);
                        let verifier = cache.create_key_verifier();
                        let _ = cache
                            .hashtable
                            .insert(b"other", loc.expect("write").to_location(), &verifier)
                            .expect("insert");
                        assert_eq!(segment_of(cache, b"other"), Some(s1));
                    }
                }
                for id in others {
                    layer.pool().release(id);
                }
            }));
            assert!(cache.delete(in_s2[0].as_bytes()));
            drop(hook);
            assert!(ran.get(), "the hook must have run");
            assert_eq!(cache.get(b"other").as_deref(), Some(&b"value"[..]));
            assert!(cache.contains(in_s2[1].as_bytes()), "s2's survivor");
        }

        /// An item committed to a source between the size check and the
        /// claim can make the live items too large for the spare.
        #[test]
        fn compaction_backs_out_when_its_sources_outgrew_the_spare() {
            let cache = single_ttl_layer_cache();
            let value = vec![b'v'; 4096];
            let keys: Vec<String> = (0..20).map(|i| format!("fill{i:02}")).collect();
            for key in &keys {
                cache.set(key.as_bytes(), &value, b"", TTL).expect("set");
            }
            let s1 = segment_of(&cache, keys[0].as_bytes()).expect("first key");
            let (in_s1, in_s2): (Vec<_>, Vec<_>) = keys
                .iter()
                .partition(|k| segment_of(&cache, k.as_bytes()) == Some(s1));
            for key in in_s1[8..].iter().chain(&in_s2[2..]) {
                assert!(cache.delete(key.as_bytes()));
            }
            let mut streamed = cache
                .begin_segment_set(b"streamed", 40 * 1024, TTL)
                .expect("reserve");
            cache
                .set(b"big", &vec![b'b'; SEGMENT - 1024], b"", TTL)
                .expect("big");
            let ran = Rc::new(Cell::new(false));
            let flag = Rc::clone(&ran);
            let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
            let mut streamed = Some({
                streamed.value_mut().fill(b's');
                streamed
            });
            let hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::RELOCATE_BEFORE_CLAIM || flag.replace(true) {
                    return;
                }
                // SAFETY: `cache` outlives `hook`, which uninstalls this.
                let cache = unsafe { &*cache_ptr };
                let mut streamed = streamed.take().expect("once");
                cache.commit_segment_set(&mut streamed).expect("commit");
            }));
            assert!(cache.delete(in_s2[0].as_bytes()));
            drop(hook);
            assert!(ran.get(), "the hook must have run");
            assert_eq!(cache.get(b"streamed").map(|v| v.len()), Some(40 * 1024));
            for key in in_s1[..8].iter().chain([&in_s2[1]]) {
                assert!(cache.contains(key.as_bytes()), "{key}");
            }
        }

        /// An empty head freed and reused as a compaction's spare, and the
        /// head again, is not freed by the DELETE that saw it empty.
        #[test]
        fn freeing_an_empty_head_does_not_free_it_after_it_was_reused() {
            let cache = single_ttl_layer_cache();
            let value = vec![b'v'; 4096];
            let keys: Vec<String> = (0..40).map(|i| format!("fill{i:02}")).collect();
            let mut chain: Vec<(u32, Vec<String>)> = Vec::new();
            for key in &keys {
                cache.set(key.as_bytes(), &value, b"", TTL).expect("set");
                let id = segment_of(&cache, key.as_bytes()).expect("indexed");
                match chain.last_mut() {
                    Some((last, held)) if *last == id => held.push(key.clone()),
                    _ => chain.push((id, vec![key.clone()])),
                }
            }
            assert_eq!(chain.len(), 3);
            cache
                .set(b"big", &vec![b'b'; SEGMENT - 1024], b"", TTL)
                .expect("big");
            // Leave one item in s1; s2 keeps nine and s3 all, too many to
            // compact until the hook's deletes.
            for key in &chain[0].1[1..] {
                assert!(cache.delete(key.as_bytes()));
            }
            let s1 = chain[0].0;
            let ran = Rc::new(Cell::new(false));
            let flag = Rc::clone(&ran);
            let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
            let (in_s2, in_s3) = (chain[1].1.clone(), chain[2].1.clone());
            let survivor = in_s3.last().expect("a key").clone();
            let hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::FREE_EMPTY_BEFORE_DETACH || flag.replace(true) {
                    return;
                }
                // SAFETY: `cache` outlives `hook`, which uninstalls this.
                let cache = unsafe { &*cache_ptr };
                let CacheLayer::Ttl(layer) = &cache.layers[0] else {
                    unreachable!()
                };
                // Another thread frees the empty segment first.
                assert!(layer.try_emergency_evict(cache.hashtable.as_ref()));
                assert_ne!(layer.pool().get(s1).unwrap().state(), State::Sealed);
                // It is the next one a compaction reserves.
                let mut others = Vec::new();
                loop {
                    let id = layer.pool().reserve().expect("a free segment");
                    if id == s1 {
                        break;
                    }
                    others.push(id);
                }
                layer.pool().release(s1);
                for key in &in_s2[1..] {
                    if layer.pool().get(s1).unwrap().state() == State::Sealed {
                        break;
                    }
                    cache.delete(key.as_bytes());
                }
                for key in &in_s3[..in_s3.len() - 1] {
                    if layer.pool().get(s1).unwrap().state() == State::Sealed {
                        break;
                    }
                    cache.delete(key.as_bytes());
                }
                assert_eq!(layer.pool().get(s1).unwrap().state(), State::Sealed);
                let index = layer.pool().get(s1).unwrap().bucket_id().unwrap();
                let bucket = layer.buckets().get_bucket_by_index(index as usize);
                assert_eq!(bucket.head(), Some(s1), "reused as the head");
                for id in others {
                    layer.pool().release(id);
                }
            }));
            assert!(cache.delete(chain[0].1[0].as_bytes()));
            drop(hook);
            assert!(ran.get(), "the hook must have run");
            assert!(
                cache.contains(survivor.as_bytes()),
                "an item in the reused segment"
            );
        }

        /// A write still open in the predecessor alone stops the compaction.
        #[test]
        fn delete_does_not_compact_a_predecessor_with_an_open_write() {
            let cache = single_ttl_layer_cache();
            let mut open = cache.begin_segment_set(b"open", 512, TTL).expect("reserve");
            let (s2, last_in_s2) = two_sparse_segments(&cache);
            assert_ne!(open.location().segment_id(cache.layers[0].layout()), s2);
            cache.set(b"kept", b"value", b"", TTL).expect("set");
            assert_eq!(segment_of(&cache, b"kept"), Some(s2));
            seal_and_compact(&cache, s2, &last_in_s2);
            assert_eq!(cache.stats().compactions.load(Ordering::Relaxed), 0);
            open.value_mut().fill(b'o');
            cache.commit_segment_set(&mut open).expect("commit");
            assert_eq!(cache.get(b"open").as_deref(), Some(&[b'o'; 512][..]));
        }

        /// A SET that finishes while the pass checks its sources, after the
        /// size check before the claim, is counted in the size check or stops
        /// the pass. Its item does not fit the spare.
        #[test]
        fn compaction_counts_an_item_finished_during_its_checks() {
            let cache = single_ttl_layer_cache();
            let value = vec![b'v'; 4096];
            let keys: Vec<String> = (0..20).map(|i| format!("fill{i:02}")).collect();
            for key in &keys {
                cache.set(key.as_bytes(), &value, b"", TTL).expect("set");
            }
            let s1 = segment_of(&cache, keys[0].as_bytes()).expect("first key");
            let (in_s1, in_s2): (Vec<_>, Vec<_>) = keys
                .iter()
                .partition(|k| segment_of(&cache, k.as_bytes()) == Some(s1));
            for key in &in_s1[8..] {
                assert!(cache.delete(key.as_bytes()));
            }
            let (parked_tx, parked_rx) = std::sync::mpsc::channel();
            let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
            let (done_tx, done_rx) = std::sync::mpsc::channel();
            std::thread::scope(|scope| {
                let writer_cache = &cache;
                scope.spawn(move || {
                    let mut parked = false;
                    let hook = interpose::install(Box::new(move |phase| {
                        if phase == interpose::APPEND_AFTER_RESERVE && !parked {
                            parked = true;
                            parked_tx.send(()).unwrap();
                            // An error means the main thread is unwinding.
                            let _ = go_rx.recv();
                        }
                    }));
                    let stored = writer_cache.set(b"parked", &[b'p'; 20 * 1024], b"", TTL);
                    drop(hook);
                    let _ = done_tx.send(stored);
                });
                parked_rx.recv().unwrap();
                cache
                    .set(b"big", &vec![b'b'; SEGMENT - 1024], b"", TTL)
                    .expect("big");
                let ran = Rc::new(Cell::new(false));
                let flag = Rc::clone(&ran);
                let hook = interpose::install(Box::new(move |phase| {
                    if phase == interpose::COMPACT_AFTER_PINS && !flag.replace(true) {
                        go_tx.send(()).unwrap();
                        done_rx.recv().unwrap().expect("parked set");
                    }
                }));
                assert!(cache.delete(in_s2[0].as_bytes()));
                drop(hook);
                assert!(ran.get(), "the hook must have run");
            });
            assert_eq!(cache.get(b"parked").map(|v| v.len()), Some(20 * 1024));
            for key in in_s1[..8].iter().chain(&in_s2[1..]) {
                assert!(cache.contains(key.as_bytes()), "{key}");
            }
        }

        /// 2^20 readers of a segment, as many as an append pin adds, do not
        /// read as none.
        #[test]
        #[cfg_attr(miri, ignore = "a million references")]
        fn a_segment_with_as_many_readers_as_a_pin_weighs_is_not_freed() {
            let cache = single_ttl_layer_cache();
            cache.set(b"held", &[b'h'; 1024], b"", TTL).expect("set");
            let id = segment_of(&cache, b"held").expect("indexed");
            let CacheLayer::Ttl(layer) = &cache.layers[0] else {
                unreachable!()
            };
            let segment = layer.pool().get(id).expect("segment");
            let held: Vec<_> = (0..1 << 20)
                .map(|_| cache.get_value_ref(b"held").expect("hit"))
                .collect();
            assert_ne!(segment.ref_count(), 0);
            assert_ne!(segment.ref_count_seqcst(), 0);
            let value = vec![b'v'; 4096];
            for i in 0..600 {
                let _ = cache.set(format!("fill{i:03}").as_bytes(), &value, b"", TTL);
            }
            assert!(!cache.contains(b"held"), "the segment was evicted");
            assert_eq!(&held[0][..], &[b'h'; 1024][..]);
            drop(held);
            assert_eq!(segment.state(), State::Free, "the last reader frees it");
        }

        /// A segment with `MAX_APPEND_PINS` streamed SETs open takes no more:
        /// the next one goes to another segment.
        #[test]
        fn a_segment_takes_a_bounded_number_of_open_writes() {
            let ttl = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(8 * SEGMENT)
                .heap_size(32 * SEGMENT)
                .build()
                .expect("ttl layer");
            let cache = TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(12)))
                .with_ttl_layer(ttl)
                .build();
            let max = crate::slice_segment::MAX_APPEND_PINS as usize;
            let open: Vec<_> = (0..max + 1)
                .map(|i| {
                    cache
                        .begin_segment_set(format!("open{i:04}").as_bytes(), 8, TTL)
                        .expect("reserve")
                })
                .collect();
            let segment = |i: usize| open[i].location().segment_id(cache.layers[0].layout());
            assert_eq!(segment(0), segment(max - 1));
            assert_ne!(segment(0), segment(max));
        }

        /// The spare takes the expiry its sources have once claimed: a source
        /// can be freed and reused, with another expiry, before that.
        #[test]
        fn compaction_takes_the_expiry_of_the_claimed_sources() {
            let cache = single_ttl_layer_cache();
            let (s2, last_in_s2) = two_sparse_segments(&cache);
            cache.set(b"kept", b"value", b"", TTL).expect("set");
            assert_eq!(segment_of(&cache, b"kept"), Some(s2));
            let CacheLayer::Ttl(layer) = &cache.layers[0] else {
                unreachable!()
            };
            let source: *const SliceSegment<'static> = layer.pool().get(s2).expect("segment");
            let earlier = layer.pool().get(s2).expect("segment").expire_at() - 1000;
            let hook = interpose::install(Box::new(move |phase| {
                if phase == interpose::RELOCATE_BEFORE_CLAIM {
                    // SAFETY: the pool outlives `hook`.
                    unsafe { &*source }.set_expire_at(earlier);
                }
            }));
            seal_and_compact(&cache, s2, &last_in_s2);
            drop(hook);
            let spare = segment_of(&cache, b"kept").expect("indexed");
            assert_ne!(spare, s2, "compacted");
            assert_eq!(layer.pool().get(spare).unwrap().expire_at(), earlier);
        }

        /// As `compaction_takes_the_expiry_of_the_claimed_sources`, for a merge.
        #[test]
        fn a_merge_takes_the_expiry_of_the_claimed_candidates() {
            let (cache, segments, _open) = merge_cache(2, 3);
            let CacheLayer::Ttl(layer) = &cache.layers[0] else {
                unreachable!()
            };
            let candidate: *const SliceSegment<'static> =
                layer.pool().get(segments[1]).expect("segment");
            let earlier = layer.pool().get(segments[1]).unwrap().expire_at() - 1000;
            let hook = interpose::install(Box::new(move |phase| {
                if phase == interpose::RELOCATE_BEFORE_CLAIM {
                    // SAFETY: the pool outlives `hook`.
                    unsafe { &*candidate }.set_expire_at(earlier);
                }
            }));
            assert!(cache.evict_from_layer(0));
            drop(hook);
            let index = layer.buckets().get_bucket_index(TTL);
            let bucket = layer.buckets().get_bucket_by_index(index);
            let head = bucket.head().expect("head");
            assert!(!segments.contains(&head), "the head is the merged segment");
            assert_eq!(layer.pool().get(head).unwrap().expire_at(), earlier);
        }

        /// A streamed SET whose commit meets a claimed segment stores its item
        /// again, and leaves nothing counted in the segment the pass gives back.
        #[test]
        fn a_commit_that_writes_again_uncounts_its_first_item() {
            let cache = single_ttl_layer_cache();
            let mut open = cache
                .begin_segment_set(b"open", 2048, TTL)
                .expect("reserve");
            open.value_mut().fill(b'o');
            let id = open.location().segment_id(cache.layers[0].layout());
            cache
                .set(b"big", &vec![b'b'; SEGMENT - 1024], b"", TTL)
                .expect("big");
            let CacheLayer::Ttl(layer) = &cache.layers[0] else {
                unreachable!()
            };
            let segment = layer.pool().get(id).expect("segment");
            assert!(segment.cas_metadata(State::Sealed, State::Relinking, None, None));
            cache.commit_segment_set(&mut open).expect("commit");
            assert!(segment.cas_metadata(State::Relinking, State::Sealed, None, None));
            assert_ne!(segment_of(&cache, b"open"), Some(id));
            assert_eq!(cache.get(b"open").as_deref(), Some(&[b'o'; 2048][..]));
            assert_eq!((segment.live_items(), segment.live_bytes()), (0, 0));
        }

        /// A `merge` cache whose first bucket holds four full segments and a
        /// live one. Returns it with the first four segments, oldest first, and
        /// a write left open in segment `held`.
        fn merge_cache(
            min_segments: usize,
            held: usize,
        ) -> (
            TieredCache<MultiChoiceHashtable>,
            Vec<u32>,
            crate::SegmentReservation,
        ) {
            let merge = MergeConfig::new()
                .with_target_ratio(0.3)
                .with_min_segments(min_segments);
            let ttl = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(16 * SEGMENT)
                .spare_capacity(2)
                .config(
                    LayerConfig::new()
                        .with_ghosts(true)
                        .with_eviction_strategy(EvictionStrategy::Merge(merge)),
                )
                .build()
                .expect("ttl layer");
            let cache = TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(12)))
                .with_ttl_layer(ttl)
                .build();
            let value = vec![b'v'; 4096];
            let mut segments: Vec<u32> = Vec::new();
            let mut open = None;
            for i in 0..65 {
                if i == held * 15 + 5 {
                    open = Some(cache.begin_segment_set(b"open", 512, TTL).expect("reserve"));
                }
                let key = format!("fill{i:02}");
                cache.set(key.as_bytes(), &value, b"", TTL).expect("set");
                let id = segment_of(&cache, key.as_bytes()).expect("indexed");
                if segments.last() != Some(&id) {
                    segments.push(id);
                }
            }
            assert_eq!(segments.len(), 5);
            segments.pop();
            let open = open.expect("reserved");
            assert_eq!(
                open.location().segment_id(cache.layers[0].layout()),
                segments[held]
            );
            (cache, segments, open)
        }

        /// With one usable candidate left a pass evicts a whole segment, which
        /// frees one; merging one segment into a spare would free none.
        #[test]
        fn a_merge_left_with_one_candidate_still_frees_a_segment() {
            let (cache, _, _open) = merge_cache(2, 1);
            let CacheLayer::Ttl(layer) = &cache.layers[0] else {
                unreachable!()
            };
            let index = layer.buckets().get_bucket_index(TTL);
            let bucket = layer.buckets().get_bucket_by_index(index);
            let before = bucket.segment_count();
            assert!(cache.evict_from_layer(0));
            assert_eq!(bucket.segment_count(), before - 1);
        }

        /// The merged segment expires with the candidates it was made from,
        /// not with a held one that stayed in place.
        #[test]
        fn a_merge_does_not_take_the_expiry_of_a_held_candidate() {
            let (cache, segments, _open) = merge_cache(3, 2);
            let CacheLayer::Ttl(layer) = &cache.layers[0] else {
                unreachable!()
            };
            let held = layer.pool().get(segments[2]).expect("segment");
            let expire_at = layer.pool().get(segments[0]).expect("segment").expire_at();
            held.set_expire_at(expire_at - 1000);
            assert!(cache.evict_from_layer(0));
            let index = layer.buckets().get_bucket_index(TTL);
            let head = layer
                .buckets()
                .get_bucket_by_index(index)
                .head()
                .expect("head");
            assert!(!segments.contains(&head), "the head is the merged segment");
            assert!(layer.pool().get(head).expect("head").expire_at() >= expire_at);
        }

        /// A GET still reading a candidate does not stop a merge: the merged
        /// segment is condemned and its last reader frees it.
        #[test]
        fn a_reader_does_not_stop_a_merge() {
            let (cache, segments, open) = merge_cache(2, 3);
            let read = cache.layers[0].get_segment(segments[1]).expect("segment");
            assert!(read.try_acquire_read());
            assert!(cache.evict_from_layer(0));
            read.release_read();
            drop(open);
            assert!(
                (0..15).any(|i| cache.contains(format!("fill{i:02}").as_bytes())),
                "the pass prunes the oldest segment, and does not evict it whole"
            );
        }

        /// A candidate recycled into another bucket before a merge claims it
        /// is not merged.
        #[test]
        fn a_merge_leaves_out_a_candidate_that_was_recycled() {
            let (cache, segments, open) = merge_cache(3, 3);
            let ran = Rc::new(Cell::new(false));
            let flag = Rc::clone(&ran);
            let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
            let recycled = segments[2];
            let hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::RELOCATE_BEFORE_CLAIM || flag.replace(true) {
                    return;
                }
                // SAFETY: `cache` outlives `hook`, which uninstalls this.
                let cache = unsafe { &*cache_ptr };
                let CacheLayer::Ttl(layer) = &cache.layers[0] else {
                    unreachable!()
                };
                for i in 0..65 {
                    let key = format!("fill{i:02}");
                    if segment_of(cache, key.as_bytes()) == Some(recycled) {
                        cache.delete(key.as_bytes());
                    }
                }
                let mut others = Vec::new();
                loop {
                    let id = layer.pool().reserve_spare().expect("a free segment");
                    if id == recycled {
                        break;
                    }
                    others.push(id);
                }
                let other_ttl = Duration::from_secs(100);
                let index = layer.buckets().get_bucket_index(other_ttl);
                let bucket = layer.buckets().get_bucket_by_index(index);
                for id in [recycled, others.pop().expect("a second segment")] {
                    let segment = layer.pool().get(id).expect("segment");
                    segment.set_expire_at(crate::clock::now_unix_secs() + 100);
                    segment.set_bucket_id(index as u16);
                    bucket.append_segment(id, layer.pool()).expect("append");
                    if id == recycled {
                        let loc = layer.write_item(b"other", b"value", b"", other_ttl);
                        let verifier = cache.create_key_verifier();
                        let _ = cache
                            .hashtable
                            .insert(b"other", loc.expect("write").to_location(), &verifier)
                            .expect("insert");
                    }
                }
                for id in others {
                    layer.pool().release(id);
                }
            }));
            assert!(cache.evict_from_layer(0));
            drop(hook);
            drop(open);
            assert!(ran.get(), "the hook must have run");
            assert_eq!(cache.get(b"other").as_deref(), Some(&b"value"[..]));
            assert!((0..15).any(|i| cache.contains(format!("fill{i:02}").as_bytes())));
        }

        /// A layer-0 demotion whose key is deleted between the copy into
        /// layer 1 and the move of its entry leaves no live, unindexed copy.
        ///
        /// The demoter's `cas_location` fails because the entry is gone, and
        /// the demoter marks the copy deleted. Without that, layer 1 counts
        /// the copy as live and no entry names it.
        #[test]
        fn a_demotion_whose_key_is_deleted_meanwhile_leaves_no_live_copy() {
            let cache = create_test_cache();
            let value = vec![b'v'; 4096];
            // 4 KiB items, 15 per 64 KiB segment: two segments' worth, each
            // read once so that it demotes.
            for i in 0..30 {
                let key = format!("fill{i:02}");
                cache.set(key.as_bytes(), &value, b"", TTL).expect("set");
                assert!(cache.get(key.as_bytes()).is_some());
            }
            assert_eq!(cache.resident_items(), 30);

            // FIFO eviction takes the oldest segment, whose first item is
            // `fill00`: the first demotion is of that key.
            let ran = Rc::new(Cell::new(false));
            let flag = Rc::clone(&ran);
            let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
            let hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::SET_BEFORE_PUBLISH || flag.replace(true) {
                    return;
                }
                // SAFETY: `cache` outlives `hook`, which uninstalls this.
                assert!(unsafe { &*cache_ptr }.delete(b"fill00"));
            }));
            assert!(cache.evict_from_layer(0), "layer 0 must evict");
            drop(hook);
            assert!(ran.get(), "the hook must have run");

            assert!(cache.get(b"fill00").is_none());
            let readable = (0..30)
                .filter(|i| cache.contains(format!("fill{i:02}").as_bytes()))
                .count() as u64;
            assert_eq!(readable, 29, "only the deleted key is gone");
            assert_eq!(cache.resident_items(), readable);
        }
    }

    /// Several threads that need space at once under `merge` are all given
    /// it while segments can be evicted (CRUCIBLE-179).
    ///
    /// They all chose the same bucket's two oldest segments. The first
    /// claimed them and merged; each other one lost the claim and gave up
    /// its eviction attempt at once, and used up its ten while the first
    /// pass ran: the SET failed with `OutOfMemory`, with every segment but
    /// the two in the pass evictable. On 48e512e this test failed ten runs
    /// of ten, debug build, with 6 to 53 of the 12,000 SETs refused. Sixteen
    /// segments and eight writers, so all of a chain can be held by passes
    /// at once and a write may have to wait for one to end.
    #[test]
    #[cfg_attr(
        miri,
        ignore = "eight threads contending for eviction: too slow under Miri to contend"
    )]
    fn concurrent_merge_evictions_do_not_refuse_sets() {
        const SEGMENT: usize = 64 * 1024;
        const THREADS: usize = 8;
        const SETS: usize = 1500;
        let ttl = TtlLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(SEGMENT)
            .heap_size(16 * SEGMENT)
            .config(
                LayerConfig::new()
                    .with_ghosts(true)
                    .with_eviction_strategy(EvictionStrategy::Merge(MergeConfig::default())),
            )
            .build()
            .expect("ttl layer");
        let cache = TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(12)))
            .with_ttl_layer(ttl)
            .build();
        let value = vec![b'v'; 2048];
        let ttl = Duration::from_secs(3600);
        let start = std::sync::Barrier::new(THREADS);
        let refused: usize = std::thread::scope(|s| {
            let writers: Vec<_> = (0..THREADS)
                .map(|t| {
                    let (cache, value, start) = (&cache, &value, &start);
                    s.spawn(move || {
                        start.wait();
                        (0..SETS)
                            .filter(|i| {
                                let key = format!("t{t}-{i:05}");
                                cache.set(key.as_bytes(), value, b"", ttl).is_err()
                            })
                            .count()
                    })
                })
                .collect();
            writers.into_iter().map(|w| w.join().expect("writer")).sum()
        });
        assert_eq!(refused, 0, "{refused} of {} SETs refused", THREADS * SETS);
    }

    /// A writer that finds the layer short of space while other writers'
    /// merge passes will free enough waits for one of them, and evicts
    /// nothing of its own (CRUCIBLE-179): each starting a pass of its own
    /// evicted more than was needed, hot items included.
    #[test]
    #[cfg_attr(
        miri,
        ignore = "waits on another thread for up to a millisecond per try"
    )]
    fn a_writer_waits_for_passes_in_flight_that_will_free_enough() {
        const SEGMENT: usize = 64 * 1024;
        let build = || {
            let ttl = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(8 * SEGMENT)
                .config(
                    LayerConfig::new()
                        .with_eviction_strategy(EvictionStrategy::Merge(MergeConfig::default())),
                )
                .build()
                .expect("ttl layer");
            let cache = TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(8)))
                .with_ttl_layer(ttl)
                .build();
            let value = vec![b'v'; 16 * 1024];
            for i in 0..4 * 8 {
                cache
                    .set(
                        format!("k{i}").as_bytes(),
                        &value,
                        b"",
                        Duration::from_secs(3600),
                    )
                    .expect("set");
            }
            cache
        };
        // The thread that ends passes may not run within a wait's
        // millisecond on a loaded machine: then the writer evicts, and the
        // next try is on a new cache.
        let waited = (0..20).any(|_| {
            let cache = build();
            let CacheLayer::Ttl(layer) = &cache.layers[0] else {
                panic!("a TTL layer");
            };
            let free = layer.free_segment_count();
            let evicted = cache.stats().evictions.load(Ordering::Relaxed);
            let stop = std::sync::atomic::AtomicBool::new(false);
            let made_space = std::thread::scope(|s| {
                s.spawn(|| {
                    let _held = crate::layer::MergeInFlight::enter(layer);
                    while !stop.load(Ordering::Relaxed) {
                        drop(crate::layer::MergeInFlight::enter(layer));
                        std::thread::yield_now();
                    }
                });
                while layer.merges_in_flight() == 0 {
                    std::thread::yield_now();
                }
                // Short of one segment, with one pass in flight to free it.
                let made_space = cache.evict_until(free);
                stop.store(true, Ordering::Relaxed);
                made_space
            });
            !made_space
                && cache.stats().evictions.load(Ordering::Relaxed) == evicted
                && layer.free_segment_count() == free
        });
        assert!(waited, "the writer evicted in each of 20 tries");
    }

    /// An eviction that waited for another thread's merge pass to end
    /// evicted nothing itself, and is not counted as an eviction.
    #[test]
    #[cfg_attr(
        miri,
        ignore = "waits on another thread for up to a millisecond per try"
    )]
    fn a_wait_for_another_pass_is_not_counted_as_an_eviction() {
        const SEGMENT: usize = 64 * 1024;
        const TTL: Duration = Duration::from_secs(3600);
        let ttl = TtlLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(SEGMENT)
            .heap_size(8 * SEGMENT)
            .config(
                LayerConfig::new()
                    .with_eviction_strategy(EvictionStrategy::Merge(MergeConfig::default())),
            )
            .build()
            .expect("ttl layer");
        let cache = TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(8)))
            .with_ttl_layer(ttl)
            .build();
        let CacheLayer::Ttl(layer) = &cache.layers[0] else {
            panic!("a TTL layer");
        };
        let value = vec![b'v'; 30_000];
        for i in 0..6 {
            cache
                .set(format!("k{i}").as_bytes(), &value, b"", TTL)
                .expect("set");
        }
        layer.claim_all_but_tail_for_test(TTL);
        let evicted = cache.stats().evictions.load(Ordering::Relaxed);
        let stop = std::sync::atomic::AtomicBool::new(false);
        let waited = std::thread::scope(|s| {
            s.spawn(|| {
                let _held = crate::layer::MergeInFlight::enter(layer);
                while !stop.load(Ordering::Relaxed) {
                    drop(crate::layer::MergeInFlight::enter(layer));
                    std::thread::yield_now();
                }
            });
            while layer.merges_in_flight() == 0 {
                std::thread::yield_now();
            }
            let waited = (0..100).any(|_| self::tests_evict_layer0(&cache));
            stop.store(true, Ordering::Relaxed);
            waited
        });
        assert!(waited, "no eviction waited");
        assert_eq!(cache.stats().evictions.load(Ordering::Relaxed), evicted);
    }

    fn tests_evict_layer0(cache: &TieredCache<MultiChoiceHashtable>) -> bool {
        cache.evict_from_layer(0)
    }

    /// An `s3fifo`-shaped cache for the contended-merge tests: a FIFO small
    /// queue of 4 segments and a `merge` main cache of 8 (2 of them
    /// spares), both filled, no item indexed.
    fn contended_two_layers() -> TieredCache<MultiChoiceHashtable> {
        const SEGMENT: usize = 64 * 1024;
        let fifo = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(SEGMENT)
            .heap_size(4 * SEGMENT)
            .config(LayerConfig::new().with_next_layer(1))
            .build()
            .expect("fifo layer");
        let main = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(SEGMENT)
            .heap_size(8 * SEGMENT)
            .spare_capacity(2)
            .config(
                LayerConfig::new()
                    .with_eviction_strategy(EvictionStrategy::Merge(MergeConfig::default())),
            )
            .build()
            .expect("ttl layer");
        let cache = TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(8)))
            .with_fifo_layer(fifo)
            .with_ttl_layer(main)
            .build();
        let value = vec![b'v'; 30_000];
        for (l, layer) in cache.layers.iter().enumerate() {
            for i in 0.. {
                if layer.free_segment_count() == usize::from(l == 0) {
                    break;
                }
                layer
                    .write_item(format!("l{l}-{i}").as_bytes(), &value, b"", CONTENDED_TTL)
                    .expect("write");
            }
        }
        cache
    }

    const CONTENDED_TTL: Duration = Duration::from_secs(3600);

    fn main_cache(cache: &TieredCache<MultiChoiceHashtable>) -> &crate::layer::TtlLayer {
        let CacheLayer::Ttl(layer) = &cache.layers[1] else {
            panic!("a TTL main cache");
        };
        layer
    }

    /// A deferring write that finds layer 1 full while another thread's
    /// merge pass there will free a segment gives up on layer 1 at once,
    /// and merges no other run of it: that pass frees the segment layer 0's
    /// demotions need. Merging another run too evicted more of the main
    /// cache than was needed (CRUCIBLE-179: the miss ratio of `s3fifo` was
    /// 0.5 points worse than main's with 16 threads).
    #[test]
    fn a_deferring_write_merges_no_more_of_layer_1_round_a_pass_in_flight() {
        let cache = contended_two_layers();
        let main = main_cache(&cache);
        assert_eq!(main.free_segment_count(), 0, "layer 1 full");
        main.claim_head_for_test(CONTENDED_TTL, 2);
        let _pass = crate::layer::MergeInFlight::enter(main);
        let before = main.chain_states_for_test(CONTENDED_TTL);
        assert!(before.len() >= 5, "{before:?}");
        let free = cache.layers[0].free_segment_count();
        {
            let _budget = crate::layer::MergeWaitBudget::begin_deferring();
            cache.evict_until(free);
        }
        assert_eq!(
            main.chain_states_for_test(CONTENDED_TTL),
            before,
            "layer 1 merged another run"
        );
    }

    /// A single layer of 16 segments merging by `merge`, filled with one TTL
    /// range's items, none indexed, until `free` segments are left.
    fn filled_layer0(merge: MergeConfig, free: usize) -> TieredCache<MultiChoiceHashtable> {
        const SEGMENT: usize = 64 * 1024;
        let ttl = TtlLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(SEGMENT)
            .heap_size(16 * SEGMENT)
            .config(LayerConfig::new().with_eviction_strategy(EvictionStrategy::Merge(merge)))
            .build()
            .expect("ttl layer");
        let cache = TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(8)))
            .with_ttl_layer(ttl)
            .build();
        let value = vec![b'v'; 30_000];
        for i in 0.. {
            if cache.layers[0].free_segment_count() == free {
                break;
            }
            cache.layers[0]
                .write_item(format!("k{i}").as_bytes(), &value, b"", CONTENDED_TTL)
                .expect("write");
        }
        cache
    }

    fn ttl_layer0(cache: &TieredCache<MultiChoiceHashtable>) -> &crate::layer::TtlLayer {
        let CacheLayer::Ttl(layer) = &cache.layers[0] else {
            panic!("a TTL layer");
        };
        layer
    }

    /// A deferring write that finds passes in flight on layer 0 that will
    /// free enough gives up at once, evicting nothing: those passes free
    /// the segment the next write needs. Going on to merge another run, or
    /// to evict layer 1, evicted more than was needed (CRUCIBLE-179).
    #[test]
    fn a_deferring_write_evicts_nothing_round_passes_that_will_free_enough() {
        // One free segment: a spare for a pass of its own.
        let cache = filled_layer0(MergeConfig::default(), 1);
        let layer = ttl_layer0(&cache);
        layer.claim_head_for_test(CONTENDED_TTL, 2);
        let _pass = crate::layer::MergeInFlight::enter(layer);
        let before = layer.chain_states_for_test(CONTENDED_TTL);
        let free = layer.free_segment_count();
        let made_space = {
            let _budget = crate::layer::MergeWaitBudget::begin_deferring();
            cache.evict_until(free)
        };
        assert!(!made_space);
        assert_eq!(layer.chain_states_for_test(CONTENDED_TTL), before);
        assert_eq!(layer.free_segment_count(), free);
    }

    /// 6b26c76: a `MergeConfig::CLOCK` pass in flight, which may free no
    /// segment, is neither waited on nor given up for: a deferring write
    /// evicts at once. Taken for one that frees a segment, it left the
    /// write with nothing freed.
    #[test]
    fn a_deferring_write_does_not_give_up_for_a_clock_pass() {
        let cache = filled_layer0(MergeConfig::CLOCK, 0);
        let layer = ttl_layer0(&cache);
        let _pass = crate::layer::MergeInFlight::enter(layer);
        assert_eq!(cache.layers[0].merges_in_flight(), 0);
        let free = layer.free_segment_count();
        let made_space = {
            let _budget = crate::layer::MergeWaitBudget::begin_deferring();
            cache.evict_until(free)
        };
        assert!(made_space, "nothing evicted");
        assert!(layer.free_segment_count() > free);
    }

    /// dce6707: contention in layer 1 does not end a deferring write's
    /// round: layer 0 is evicted, and the next round runs. Ended there,
    /// layer 0 stayed short and every such write waited in its second
    /// round.
    #[test]
    fn contention_in_layer_1_does_not_end_a_deferring_round() {
        let cache = contended_two_layers();
        let main = main_cache(&cache);
        main.claim_head_for_test(CONTENDED_TTL, 2);
        let _pass = crate::layer::MergeInFlight::enter(main);
        // Two rounds' worth: one layer-0 eviction is not enough.
        let target = cache.layers[0].free_segment_count() + 1;
        let made_space = {
            let _budget = crate::layer::MergeWaitBudget::begin_deferring();
            cache.evict_until(target)
        };
        assert!(made_space, "the round ended at layer 1's contention");
        assert!(cache.layers[0].free_segment_count() > target);
    }

    /// A write into layer 1 waits for passes in flight there within one
    /// budget of `MERGE_WAIT`, whatever number of its 64 attempts and 4,096
    /// yields reach the wait: every wait ends at the same deadline. With no
    /// budget of its own each attempt could wait `MERGE_WAIT`.
    ///
    /// Red proof: remove the `MergeWaitBudget::begin` of
    /// `write_layer1_pinned`; the wait then runs outside any budget.
    #[cfg(not(feature = "shuttle"))]
    #[test]
    #[cfg_attr(
        miri,
        ignore = "a wait runs on the clock to its deadline: too slow under Miri"
    )]
    fn a_write_into_layer_1_waits_within_one_budget() {
        use crate::segment::interpose;
        const OTHER_TTL: Duration = Duration::from_secs(60);
        let cache = contended_two_layers();
        let main = main_cache(&cache);
        assert_eq!(main.free_segment_count(), 0, "layer 1 full");
        // Every run held by another thread's pass, which never ends.
        main.claim_all_but_tail_for_test(CONTENDED_TTL);
        let pass = crate::layer::MergeInFlight::enter(main);
        let deadlines = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
        let seen = std::rc::Rc::clone(&deadlines);
        let hook = interpose::install(Box::new(move |phase| {
            if phase == interpose::MERGE_WAIT_YIELD {
                seen.borrow_mut()
                    .push(crate::layer::merge_wait_deadline_for_test());
            }
        }));
        let _ = cache.write_layer1_pinned(b"key", &[b'v'; 30_000], b"", OTHER_TTL);
        drop(hook);
        drop(pass);
        let deadlines = deadlines.borrow();
        assert!(!deadlines.is_empty(), "never waited: the test is vacuous");
        let first = deadlines[0];
        assert!(
            matches!(first, Some(Some(_))),
            "waited outside a budget: {first:?}"
        );
        assert!(
            deadlines.iter().all(|&d| d == first),
            "waits of more than one budget: {deadlines:?}"
        );
        assert_eq!(crate::layer::merge_wait_deadline_for_test(), None);
    }

    /// After its last wait for a pass in flight, a reservation that no
    /// eviction gave space is made if its item now fits the segment being
    /// written: another writer may have opened one while it waited. Refused,
    /// the server receives the value into a buffer; a SET writes its item
    /// whatever `ensure_space` answers.
    #[cfg(not(feature = "shuttle"))]
    #[test]
    #[cfg_attr(
        miri,
        ignore = "a wait runs on the clock to its deadline: too slow under Miri"
    )]
    fn a_reservation_that_fits_after_its_last_wait_is_made() {
        use crate::segment::interpose;
        const OTHER_TTL: Duration = Duration::from_secs(60);
        let cache = filled_layer0(MergeConfig::default(), 1);
        let layer = ttl_layer0(&cache);
        layer.claim_all_but_tail_for_test(CONTENDED_TTL);
        let pass = crate::layer::MergeInFlight::enter(layer);
        let cache_ptr: *const TieredCache<MultiChoiceHashtable> = &cache;
        let (mut last, mut opened) = (false, false);
        let hook = interpose::install(Box::new(move |phase| {
            // SAFETY: `cache` outlives `hook`, which uninstalls this.
            let cache = unsafe { &*cache_ptr };
            match phase {
                interpose::ENSURE_SPACE_LAST_WAIT => last = true,
                interpose::MERGE_WAIT_YIELD if last => {
                    // Another writer opens a segment of the write's TTL
                    // range with the layer's last free one.
                    if !std::mem::replace(&mut opened, true) {
                        cache.layers[0]
                            .write_item(b"other", b"v", b"", OTHER_TTL)
                            .expect("write");
                    }
                    drop(crate::layer::MergeInFlight::enter(ttl_layer0(cache)));
                }
                _ => {}
            }
        }));
        let result = cache.begin_segment_set(b"key", 5, OTHER_TTL);
        drop(hook);
        drop(pass);
        assert!(result.is_ok(), "{:?}", result.err());
    }
}
