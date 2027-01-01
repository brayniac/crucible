//! Disk-backed layer implementation.
//!
//! [`DiskLayer`] provides a disk tier for the cache hierarchy,
//! using mmap'd file storage for segments.

use crate::config::{EvictionStrategy, LayerConfig};
use crate::disk::config::DiskConfig;
use crate::disk::file_pool::{FilePool, FilePoolBuilder};
use crate::error::{CacheError, CacheResult};
use crate::eviction::{ItemFate, determine_item_fate};
use crate::hashtable::Hashtable;
use crate::item::{BasicHeader, BasicItemGuard};
use crate::item_location::ItemLocation;
use crate::layer::Layer;
use crate::location::Location;
use crate::organization::TtlBuckets;
use crate::pool::RamPool;
use crate::segment::{Segment, SegmentGuard, SegmentKeyVerify};
use crate::slice_segment::MAX_APPEND_PINS;
use crate::state::State;
use std::path::Path;
use std::time::Duration;

/// A disk-backed layer for extended cache capacity.
///
/// DiskLayer provides a storage tier backed by memory-mapped files,
/// allowing cache sizes larger than available RAM. It uses the same
/// segment organization as RAM layers but with file-backed storage.
///
/// # Use Case
///
/// Layer 2 or lower in a tiered cache hierarchy:
/// - Receives items demoted from RAM layers (Layer 0/1)
/// - A read is served from disk. The layer promotes nothing to RAM itself,
///   and `TieredCache` does not either; `slab-cache` does, by its own
///   `promotion_threshold`
/// - Provides larger but slower storage tier
///
/// # File Layout
///
/// The disk layer stores segments in a single file:
/// ```text
/// +------------------+
/// | FilePoolHeader   |  64 bytes
/// +------------------+
/// | Segment 0        |  segment_size bytes
/// | Segment 1        |  segment_size bytes
/// | ...              |
/// +------------------+
/// ```
pub struct DiskLayer {
    /// Layer identifier.
    layer_id: u8,

    /// Layer configuration.
    config: LayerConfig,

    /// File-backed segment pool.
    pool: FilePool,

    /// TTL bucket organization.
    buckets: TtlBuckets,

    /// Current write segment ID per bucket.
    current_write_segments: Vec<std::sync::atomic::AtomicU32>,
}

impl DiskLayer {
    /// Whether a write into this tier was refused for want of a segment
    /// since a segment that is its bucket's only one was last evicted. See
    /// [`crate::TtlBuckets::evict_oldest_sole_segment_if_refused`].
    pub fn write_refused(&self) -> bool {
        self.buckets.refused()
    }

    /// Create a new disk layer builder.
    pub fn builder() -> DiskLayerBuilder {
        DiskLayerBuilder::new()
    }

    /// Set this layer's demotion target.
    ///
    /// Called by `TieredCacheBuilder::build` to wire each layer to the next one
    /// added, so a tiered cache has a demotion path by default. Without one,
    /// `determine_item_fate` can never demote and eviction discards items
    /// instead of promoting hot ones.
    pub fn set_next_layer(&mut self, layer_id: crate::config::LayerId) {
        self.config.next_layer = Some(layer_id);
    }

    /// Get a reference to the segment pool.
    pub fn pool(&self) -> &FilePool {
        &self.pool
    }

    /// Get the TTL buckets.
    pub fn buckets(&self) -> &TtlBuckets {
        &self.buckets
    }

    /// Sync dirty segments to disk.
    pub fn sync(&self) -> std::io::Result<usize> {
        self.pool.sync()
    }

    /// Async sync dirty segments to disk.
    pub fn sync_async(&self) -> std::io::Result<usize> {
        self.pool.sync_async()
    }

    /// Get current time as coarse seconds.
    fn now_secs() -> u32 {
        // The cache's clock, as every RAM layer reads it -- not the system
        // clock, which a trace replay does not drive.
        crate::clock::now_unix_secs()
    }

    /// Reset the layer to its freshly built state: empty TTL buckets, no
    /// cached write segments, and every segment free.
    ///
    /// Backs [`crate::cache::TieredCache::reset`]. Resetting the pool alone is
    /// not enough: the buckets and the per-bucket write-segment cache would
    /// keep naming segments the pool had just recycled, and the next append
    /// onto that stale tail fails -- reported as `OutOfMemory` even with every
    /// segment free.
    ///
    /// Organization state is cleared before the pool so that a reader following
    /// a bucket chain during the window reaches segments that are still live
    /// rather than ones already back on the free queue.
    ///
    /// # Preconditions
    ///
    /// Only valid when no concurrent operation is touching this layer, and only
    /// after the hashtable has been cleared. Same precondition as
    /// [`crate::disk::FileSegment::force_free`], which this reaches through `reset_all`.
    pub fn reset(&self) {
        self.buckets.reset();
        for slot in &self.current_write_segments {
            slot.store(u32::MAX, std::sync::atomic::Ordering::Release);
        }
        self.pool.reset_all();
    }

    /// Allocate a new segment and add it to the specified bucket.
    fn allocate_segment_for_bucket(&self, bucket_index: usize, ttl: Duration) -> CacheResult<u32> {
        let Some(segment_id) = self.pool.reserve() else {
            // Lets an eviction take a segment that is its bucket's only one.
            self.buckets.note_refused();
            return Err(CacheError::OutOfMemory);
        };

        let segment = self.pool.get(segment_id).ok_or(CacheError::OutOfMemory)?;

        // Set segment expiration time
        let expire_at = crate::clock::deadline(Self::now_secs(), ttl);
        segment.set_expire_at(expire_at);
        // The bucket a cached write segment must still belong to, checked
        // by `get_or_allocate_write_segment` and the append.
        segment.set_bucket_id(bucket_index as u16);

        // Add to bucket
        let bucket = self.buckets.get_bucket_by_index(bucket_index);
        match bucket.append_segment(segment_id, &self.pool) {
            Ok(()) => {
                if bucket_index < self.current_write_segments.len() {
                    self.current_write_segments[bucket_index]
                        .store(segment_id, std::sync::atomic::Ordering::Release);
                }
                Ok(segment_id)
            }
            Err(_) => {
                self.pool.release(segment_id);
                Err(CacheError::OutOfMemory)
            }
        }
    }

    /// Get or allocate the write segment for a TTL.
    ///
    /// An expired tail is not written to: an item written to it is a miss on
    /// its first read. A new segment is appended instead, which seals the
    /// expired one so expiry can reclaim it. A cached segment must still
    /// belong to the bucket, since it can have been evicted and given to
    /// another bucket since it was cached.
    fn get_or_allocate_write_segment(&self, ttl: Duration) -> CacheResult<u32> {
        let bucket_index = self.buckets.get_bucket_index(ttl);
        let bucket = self.buckets.get_bucket_by_index(bucket_index);
        let now = Self::now_secs();
        let unexpired = |segment: &_| {
            let expire_at = crate::segment::Segment::expire_at(segment);
            expire_at == 0 || now < expire_at
        };

        // Check cached write segment first
        if bucket_index < self.current_write_segments.len() {
            let cached_id = self.current_write_segments[bucket_index]
                .load(std::sync::atomic::Ordering::Acquire);
            if cached_id != u32::MAX
                && let Some(segment) = self.pool.get(cached_id)
                && segment.bucket_id() == Some(bucket_index as u16)
                && unexpired(segment)
                && segment.state() == State::Live
            {
                return Ok(cached_id);
            }
        }

        // Check bucket tail
        if let Some(tail_id) = bucket.tail()
            && let Some(segment) = self.pool.get(tail_id)
            && unexpired(segment)
            && segment.state() == State::Live
        {
            if bucket_index < self.current_write_segments.len() {
                self.current_write_segments[bucket_index]
                    .store(tail_id, std::sync::atomic::Ordering::Release);
            }
            return Ok(tail_id);
        }

        // Need to allocate new segment
        self.allocate_segment_for_bucket(bucket_index, bucket.ttl())
    }

    /// Remove all hashtable entries for items in a segment, without releasing.
    fn drain_segment_from_hashtable<H: Hashtable>(&self, segment_id: u32, hashtable: &H) {
        let segment = match self.pool.get(segment_id) {
            Some(s) => s,
            None => return,
        };

        let mut offset = 0u32;
        let write_offset = segment.settled_write_offset();

        while offset < write_offset {
            if let Some(data) = segment.header_ptr(offset, BasicHeader::SIZE) {
                if let Some(header) = unsafe { BasicHeader::try_from_ptr(data) } {
                    // The segment's stride, not the 8-byte padded body size: a scan
                    // that advances by anything but what the append advanced by
                    // desyncs after the first item on a coarser-aligned pool.
                    let item_size = segment.item_stride(header.padded_size());

                    let key_start =
                        offset as usize + BasicHeader::SIZE + header.optional_len() as usize;
                    let key_len = header.key_len() as usize;

                    if let Some(key) = segment.data_slice(key_start as u32, key_len)
                        && !header.is_deleted()
                    {
                        let location = ItemLocation::new(
                            self.pool.layout(),
                            self.pool.pool_id(),
                            segment_id,
                            segment.incarnation(),
                            offset,
                        );
                        hashtable.remove(key, location.to_location());
                    }

                    offset += item_size;
                } else {
                    break;
                }
            } else {
                break;
            }
        }
    }

    /// Process items in an evicted segment.
    pub(crate) fn process_evicted_segment<H: Hashtable>(&self, segment_id: u32, hashtable: &H) {
        let segment = match self.pool.get(segment_id) {
            Some(s) => s,
            None => return,
        };

        // Pairs with the fence in `TieredCache::commit_segment_set`: either
        // the sweeps below see a streamed item that commit published, or
        // commit sees the segment out of `Sealed` and writes the item again.
        crate::sync::fence(std::sync::atomic::Ordering::SeqCst);

        // Claim before counting (#133). `Draining` still admits key-verify
        // readers, so reading `ref_count` first and CASing to `Locked` only if
        // it was zero leaves a window for a pin to land in between -- and the
        // clearing loop below then runs under it. `Locked` refuses every fresh
        // reader, so a zero read after the claim is final. See
        // `layer::try_claim_for_clear`.
        //
        // From the claim on, a DELETE declines the segment's entries: a
        // command on this thread that read one must know of it.
        crate::own_eviction::before_claim(|watched| {
            let watched = ItemLocation::from_location(watched);
            watched.pool_id() == self.pool.pool_id()
                && watched.segment_id(self.pool.layout()) == segment_id
                && watched.incarnation(self.pool.layout()) == segment.incarnation()
        });
        let claimed = crate::layer::try_claim_for_clear(segment);
        #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
        crate::segment::interpose::fire(crate::segment::interpose::DISK_SEGMENT_CLAIMED);
        if !claimed || segment.ref_count_seqcst() > 0 {
            // Drain hashtable entries and defer to the last reference out.
            // The sweep here removes entries outright and consults no
            // verifier, so it is indifferent to the claim.
            self.drain_segment_from_hashtable(segment_id, hashtable);
            let held = if claimed {
                State::Locked
            } else {
                State::Draining
            };
            // Unlike the old code this also runs the race fix, so a last
            // reader that dropped during the condemn window cannot strand the
            // segment in `AwaitingRelease` with `ref_count == 0`.
            crate::layer::condemn_and_reclaim(segment, held);
            return;
        }

        // Process each item in the segment
        let mut offset = 0u32;
        let write_offset = segment.settled_write_offset();

        while offset < write_offset {
            if let Some(data) = segment.header_ptr(offset, BasicHeader::SIZE) {
                if let Some(header) = unsafe { BasicHeader::try_from_ptr(data) } {
                    // The segment's stride, not the 8-byte padded body size: a scan
                    // that advances by anything but what the append advanced by
                    // desyncs after the first item on a coarser-aligned pool.
                    let item_size = segment.item_stride(header.padded_size());

                    let key_start =
                        offset as usize + BasicHeader::SIZE + header.optional_len() as usize;
                    let key_len = header.key_len() as usize;

                    if let Some(key) = segment.data_slice(key_start as u32, key_len)
                        && !header.is_deleted()
                    {
                        let location = ItemLocation::new(
                            self.pool.layout(),
                            self.pool.pool_id(),
                            segment_id,
                            segment.incarnation(),
                            offset,
                        );

                        // Location-matched, not verifier-backed (#138). This
                        // arm runs under the `Locked` claim taken above, and
                        // `State::admits_verify_reader` refuses `Locked` --
                        // so `get_frequency`, which resolves the key through
                        // `SinglePoolVerifier`, can only ever return `None`
                        // here and the `unwrap_or(0)` turned that refusal into
                        // a plausible-looking zero. Nothing failed and nothing
                        // logged; the frequency was simply always 0.
                        //
                        // `get_item_frequency` matches on the location alone,
                        // needs no verifier and is honest under any segment
                        // state. Its `None` now means what it says -- no live
                        // entry names this slot -- and 0 is the right answer
                        // for that, because both arms below are themselves
                        // location-matched and no-op on exactly the same
                        // condition.
                        let freq = hashtable
                            .get_item_frequency(key, location.to_location())
                            .unwrap_or(0);

                        let fate = determine_item_fate(freq, &self.config);

                        match fate {
                            ItemFate::Ghost => {
                                hashtable.convert_to_ghost(key, location.to_location());
                            }
                            ItemFate::Demote | ItemFate::Discard => {
                                // Disk is the last tier, so demote = discard
                                hashtable.remove(key, location.to_location());
                            }
                        }
                    }

                    offset += item_size;
                } else {
                    break;
                }
            } else {
                break;
            }
        }

        segment.cas_metadata(State::Locked, State::Reserved, None, None);
        self.pool.release(segment_id);
    }

    /// Try to evict expired segments.
    fn try_expire_segments<H: Hashtable>(&self, hashtable: &H) -> usize {
        let now = Self::now_secs();
        let mut expired_count = 0;

        for bucket in self.buckets.iter() {
            if let Some(head_id) = bucket.head()
                && let Some(segment) = self.pool.get(head_id)
            {
                let expire_at = segment.expire_at();
                // Checked again under the bucket's chain mutex, which also
                // seals the head if it is the bucket's only segment: writers
                // stop choosing a segment once it has expired, so a bucket
                // that receives no further writes would otherwise keep it.
                if expire_at > 0
                    && now >= expire_at
                    && let Ok(evicted_id) = bucket.evict_expired_head(&self.pool, now)
                {
                    self.process_evicted_segment(evicted_id, hashtable);
                    expired_count += 1;
                }
            }
        }

        expired_count
    }

    /// Default eviction: weighted random bucket selection.
    ///
    /// When no bucket holds two segments and a write into the tier was
    /// refused for want of a segment, the oldest segment that is its
    /// bucket's only one is evicted instead. Otherwise a tier whose segments
    /// are spread one to a TTL bucket evicts nothing, every demotion into it
    /// fails, and it keeps what it holds until that expires. Not without a
    /// refusal: a tier with free segments, or whose segments still have
    /// room, needs no eviction, and a pass that found nothing in RAM would
    /// empty it.
    fn evict_randomfifo<H: Hashtable>(&self, hashtable: &H) -> bool {
        let segment_id = match self.buckets.select_bucket_for_eviction() {
            Some((_, bucket)) => bucket.evict_head_segment(&self.pool).ok(),
            None => self
                .buckets
                .evict_oldest_sole_segment_if_refused(&self.pool),
        };
        match segment_id {
            Some(segment_id) => {
                self.process_evicted_segment(segment_id, hashtable);
                true
            }
            None => false,
        }
    }
}

impl Layer for DiskLayer {
    type Guard<'a> = BasicItemGuard<'a>;

    fn config(&self) -> &LayerConfig {
        &self.config
    }

    fn layer_id(&self) -> u8 {
        self.layer_id
    }

    fn write_item(
        &self,
        key: &[u8],
        value: &[u8],
        optional: &[u8],
        ttl: Duration,
    ) -> CacheResult<ItemLocation> {
        if key.is_empty() {
            return Err(CacheError::EmptyKey);
        }
        if key.len() > BasicHeader::MAX_KEY_LEN {
            return Err(CacheError::KeyTooLong);
        }
        if optional.len() > BasicHeader::MAX_OPTIONAL_LEN {
            return Err(CacheError::OptionalTooLong);
        }
        self.check_item_fits(key.len(), value.len(), optional.len())?;

        loop {
            let segment_id = self.get_or_allocate_write_segment(ttl)?;
            #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
            crate::segment::interpose::fire(crate::segment::interpose::WRITE_BEFORE_APPEND);

            if let Some(segment) = self.pool.get(segment_id) {
                let bucket_index = self.buckets.get_bucket_index(ttl);
                // Pinned, then re-checked: expiry can free the segment chosen
                // above and give it to another bucket before this append
                // runs, and a pinned segment is not freed until the pin is
                // released.
                if segment.inner().try_pin_for_append() {
                    let expire_at = segment.expire_at();
                    let unexpired = expire_at == 0 || Self::now_secs() < expire_at;
                    let appended = (segment.bucket_id() == Some(bucket_index as u16) && unexpired)
                        .then(|| segment.append_item(key, value, optional))
                        .flatten()
                        .map(|offset| {
                            ItemLocation::new(
                                self.pool.layout(),
                                self.pool.pool_id(),
                                segment_id,
                                segment.incarnation(),
                                offset,
                            )
                        });
                    segment.inner().unpin_for_append();
                    if let Some(location) = appended {
                        return Ok(location);
                    }
                }

                // Full, or no longer this bucket's writable segment: clear
                // the cached write segment and allocate a new one.
                if bucket_index < self.current_write_segments.len() {
                    self.current_write_segments[bucket_index]
                        .store(u32::MAX, std::sync::atomic::Ordering::Release);
                }
            }

            // Allocate a new segment
            let bucket_index = self.buckets.get_bucket_index(ttl);
            let bucket = self.buckets.get_bucket_by_index(bucket_index);
            self.allocate_segment_for_bucket(bucket_index, bucket.ttl())?;
        }
    }

    fn check_item_fits(
        &self,
        key_len: usize,
        value_len: usize,
        optional_len: usize,
    ) -> CacheResult<()> {
        crate::layer::check_item_fits(
            self.pool.get(0),
            BasicHeader::SIZE,
            key_len,
            value_len,
            optional_len,
        )
    }

    fn get_item(&self, location: ItemLocation, key: &[u8]) -> Option<Self::Guard<'_>> {
        if location.pool_id() != self.pool.pool_id() {
            return None;
        }

        let (_, segment_id, incarnation, offset) = location.unpack(self.pool.layout());
        let segment = self.pool.get(segment_id)?;

        let state = segment.state();
        // Condemned: stale location, answer is a miss (#127).
        if !state.is_readable() || state.is_condemned() {
            return None;
        }

        #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
        crate::segment::interpose::fire(crate::segment::interpose::GET_BEFORE_PIN);

        // Pin the location's incarnation, then check the segment's TTL, the
        // key and deletion under the pin (CRUCIBLE-129): see
        // `FifoLayer::get_item`.
        segment.get_item_at(offset, key, incarnation).ok()
    }

    fn mark_deleted(&self, location: ItemLocation) {
        if location.pool_id() != self.pool.pool_id() {
            return;
        }

        // A location from an earlier incarnation of the segment names
        // whatever item the refilled segment now holds at that offset,
        // likely another key's; marking it would delete that item.
        let (_, segment_id, incarnation, offset) = location.unpack(self.pool.layout());
        let Some(segment) = self.pool.get(segment_id) else {
            return;
        };
        crate::layer::mark_if_current(segment, incarnation, || {
            if let Some(data) = segment.header_ptr(offset, BasicHeader::SIZE)
                && let Some(header) = unsafe { BasicHeader::try_from_ptr(data) }
            {
                let key_start =
                    offset as usize + BasicHeader::SIZE + header.optional_len() as usize;
                let key_len = header.key_len() as usize;
                if let Some(key) = segment.data_slice(key_start as u32, key_len) {
                    let _ = segment.mark_deleted(offset, key);
                }
            }
        });
    }

    fn item_ttl(&self, location: ItemLocation) -> Option<Duration> {
        if location.pool_id() != self.pool.pool_id() {
            return None;
        }

        let (_, segment_id, incarnation, _) = location.unpack(self.pool.layout());
        let segment = self.pool.get(segment_id)?;
        let now = Self::now_secs();
        // Under a pin of the location's incarnation: a reused segment's
        // deadline is another item's (CRUCIBLE-129).
        crate::layer::read_if_current(segment, incarnation, || segment.segment_ttl(now))
    }

    fn item_expiry(&self, location: ItemLocation) -> Option<crate::KeyExpiry> {
        if location.pool_id() != self.pool.pool_id() {
            return None;
        }

        let (_, segment_id, incarnation, _) = location.unpack(self.pool.layout());
        let segment = self.pool.get(segment_id)?;
        // Reads treat a segment deadline of 0 as none.
        crate::layer::read_if_current(segment, incarnation, || {
            Some(crate::KeyExpiry::from_deadline(
                segment.expire_at(),
                Self::now_secs(),
            ))
        })
    }

    fn evict<H: Hashtable>(&self, hashtable: &H) -> bool {
        if self.try_expire_segments(hashtable) > 0 {
            return true;
        }

        match &self.config.eviction_strategy {
            EvictionStrategy::Merge(merge_config) => {
                // For disk tier, use simpler eviction (merge adds complexity)
                let _ = merge_config;
                self.evict_randomfifo(hashtable)
            }
            _ => self.evict_randomfifo(hashtable),
        }
    }

    fn evict_with_demoter<H, F>(&self, hashtable: &H, _demoter: F) -> bool
    where
        H: Hashtable,
        F: FnMut(&[u8], &[u8], &[u8], Duration, Location),
    {
        // Disk is the last tier, so there's nowhere to demote to.
        // Just use normal eviction.
        self.evict(hashtable)
    }

    fn expire<H: Hashtable>(&self, hashtable: &H) -> usize {
        self.try_expire_segments(hashtable)
    }

    fn free_segment_count(&self) -> usize {
        self.pool.free_count()
    }

    fn total_segment_count(&self) -> usize {
        self.pool.segment_count()
    }

    fn begin_write_item(
        &self,
        key: &[u8],
        value_len: usize,
        optional: &[u8],
        ttl: Duration,
    ) -> CacheResult<(ItemLocation, *mut u8, u32, crate::cache_trait::ValueRef)> {
        if key.is_empty() {
            return Err(CacheError::EmptyKey);
        }
        if key.len() > BasicHeader::MAX_KEY_LEN {
            return Err(CacheError::KeyTooLong);
        }
        if optional.len() > BasicHeader::MAX_OPTIONAL_LEN {
            return Err(CacheError::OptionalTooLong);
        }
        self.check_item_fits(key.len(), value_len, optional.len())?;

        loop {
            let segment_id = self.get_or_allocate_write_segment(ttl)?;

            if let Some(segment) = self.pool.get(segment_id) {
                // Pin before reserving: the writer holds the space across
                // several receives, and the pin keeps the segment from being
                // freed and reused underneath it.
                if !segment.inner().try_pin_for_append() {
                    // Sealed since `get_or_allocate_write_segment` saw it.
                    continue;
                }

                let reserved = (segment.inner().append_pins_seqcst() <= MAX_APPEND_PINS)
                    .then(|| segment.begin_append(key, value_len, optional))
                    .flatten();
                if let Some((offset, item_size, value_ptr)) = reserved {
                    let location = ItemLocation::new(
                        self.pool.layout(),
                        self.pool.pool_id(),
                        segment_id,
                        segment.incarnation(),
                        offset,
                    );
                    // SAFETY: hands over the pin taken above; the value bytes
                    // were just reserved in this segment.
                    let pin = unsafe { segment.inner().value_ref_for_append(value_ptr, value_len) };
                    return Ok((location, value_ptr, item_size, pin));
                }
                segment.inner().unpin_for_append();

                let bucket_index = self.buckets.get_bucket_index(ttl);
                if bucket_index < self.current_write_segments.len() {
                    self.current_write_segments[bucket_index]
                        .store(u32::MAX, std::sync::atomic::Ordering::Release);
                }
            }

            let bucket_index = self.buckets.get_bucket_index(ttl);
            let bucket = self.buckets.get_bucket_by_index(bucket_index);
            self.allocate_segment_for_bucket(bucket_index, bucket.ttl())?;
        }
    }

    fn finalize_write_item(&self, location: ItemLocation, item_size: u32) {
        if location.pool_id() != self.pool.pool_id() {
            return;
        }

        let (_, segment_id, _, offset) = location.unpack(self.pool.layout());
        if let Some(segment) = self.pool.get(segment_id) {
            segment.finalize_append(offset, item_size);
        }
    }

    fn cancel_write_item(&self, location: ItemLocation) {
        if location.pool_id() != self.pool.pool_id() {
            return;
        }

        // As `mark_deleted`: the writer holds no pin on a disk segment, so
        // the segment can have been evicted and reused since the write, and
        // the offset now names another key's item. The flag is set only
        // under a hold on the location's incarnation. A segment that cannot
        // be held (draining, condemned) is being swept, and its entry is
        // already unlinked by the caller.
        let (_, segment_id, incarnation, offset) = location.unpack(self.pool.layout());
        if let Some(segment) = self.pool.get(segment_id) {
            crate::layer::mark_if_current(segment, incarnation, || {
                segment.mark_deleted_at_offset(offset);
            });
        }
    }

    fn mark_deleted_and_compact<H: Hashtable>(
        &self,
        location: ItemLocation,
        _hashtable: &H,
    ) -> bool {
        // Disk layer doesn't do compaction - just mark deleted
        self.mark_deleted(location);
        // A disk layer reclaims by rewriting whole segments, not by pairing them.
        false
    }

    fn mark_deleted_and_free_empty(&self, location: ItemLocation) {
        // Nor does it reclaim a file region early: space here is recovered
        // when the whole region is rewritten, so there is nothing an
        // overwrite can free on its own.
        self.mark_deleted(location);
    }
}

/// Builder for [`DiskLayer`].
pub struct DiskLayerBuilder {
    layer_id: u8,
    config: LayerConfig,
    pool_id: u8,
    segment_size: usize,
    path: std::path::PathBuf,
    size: usize,
    recover_on_startup: bool,
    sync_mode: crate::disk::SyncMode,
}

impl DiskLayerBuilder {
    /// Create a new builder with default values.
    pub fn new() -> Self {
        Self {
            layer_id: 2,
            config: LayerConfig::new()
                .with_ghosts(true)
                .with_promotion_threshold(2),
            pool_id: 2,
            segment_size: 8 * 1024 * 1024, // 8MB
            path: std::path::PathBuf::from("/var/cache/crucible/disk.dat"),
            size: 10 * 1024 * 1024 * 1024, // 10GB
            recover_on_startup: false,
            sync_mode: crate::disk::SyncMode::default(),
        }
    }

    /// Set the layer ID.
    pub fn layer_id(mut self, id: u8) -> Self {
        self.layer_id = id;
        self
    }

    /// Set the layer configuration.
    pub fn config(mut self, config: LayerConfig) -> Self {
        self.config = config;
        self
    }

    /// Set the pool ID (0-3).
    pub fn pool_id(mut self, id: u8) -> Self {
        self.pool_id = id;
        self
    }

    /// Set the segment size in bytes.
    pub fn segment_size(mut self, size: usize) -> Self {
        self.segment_size = size;
        self
    }

    /// Set the path for the disk cache file.
    pub fn path(mut self, path: impl AsRef<Path>) -> Self {
        self.path = path.as_ref().to_path_buf();
        self
    }

    /// Set the total disk storage size in bytes.
    pub fn size(mut self, size: usize) -> Self {
        self.size = size;
        self
    }

    /// No effect except that `true` logs a warning: recovery is not implemented.
    pub fn recover_on_startup(mut self, recover: bool) -> Self {
        self.recover_on_startup = recover;
        self
    }

    /// Set the sync mode for disk writes.
    pub fn sync_mode(mut self, mode: crate::disk::SyncMode) -> Self {
        self.sync_mode = mode;
        self
    }

    /// Build from disk config.
    pub fn from_config(config: &DiskConfig, default_segment_size: usize) -> Self {
        let segment_size = config.segment_size.unwrap_or(default_segment_size);
        Self {
            layer_id: 2,
            config: LayerConfig::new()
                .with_ghosts(true)
                .with_promotion_threshold(config.promotion_threshold),
            pool_id: 2,
            segment_size,
            path: config.path.clone(),
            size: config.size,
            recover_on_startup: config.recover_on_startup,
            sync_mode: config.sync_mode,
        }
    }

    /// Build the disk layer.
    pub fn build(self) -> std::io::Result<DiskLayer> {
        if self.recover_on_startup {
            tracing::warn!(
                path = %self.path.display(),
                "recover_on_startup = true has no effect: disk tier recovery is not implemented, \
                 so the tier starts empty and the contents of an existing file are discarded"
            );
        }
        let pool = FilePoolBuilder::new(self.pool_id)
            .per_item_ttl(false) // Disk layer uses segment-level TTL
            .segment_size(self.segment_size)
            .path(&self.path)
            .size(self.size)
            .sync_mode(self.sync_mode)
            .build()?;

        // Initialize cached write segments
        let bucket_count = crate::organization::MAX_TTL_BUCKETS;
        let current_write_segments: Vec<_> = (0..bucket_count)
            .map(|_| std::sync::atomic::AtomicU32::new(u32::MAX))
            .collect();

        let buckets = TtlBuckets::with_seed(self.config.eviction_seed);

        Ok(DiskLayer {
            layer_id: self.layer_id,
            config: self.config,
            pool,
            buckets,
            current_write_segments,
        })
    }
}

impl Default for DiskLayerBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::*;
    use crate::hashtable::KeyVerifier;
    use crate::hashtable_impl::MultiChoiceHashtable;
    use crate::item::ItemGuard;
    use tempfile::tempdir;

    /// Resolve a key against this layer's pool, the way `TieredCache`'s own
    /// verifier would.
    ///
    /// This lives in the tests since #138. It used to sit beside the layer
    /// because `process_evicted_segment`'s exclusive arm looked frequencies up
    /// through it -- under the `Locked` claim, where
    /// `State::admits_verify_reader` refuses it, so every one of those lookups
    /// silently returned `None`. That call is location-matched now, and no
    /// production path in this layer resolves a key: `TieredCache` owns the
    /// hashtable and brings its own verifier.
    struct SinglePoolVerifier<'a> {
        pool: &'a FilePool,
    }

    impl KeyVerifier for SinglePoolVerifier<'_> {
        fn verify(&self, key: &[u8], location: Location, allow_deleted: bool) -> bool {
            let item_loc = ItemLocation::from_location(location);
            let (_, segment_id, incarnation, offset) = item_loc.unpack(self.pool.layout());
            if let Some(segment) = self.pool.get(segment_id) {
                // Guard, then check the incarnation, then read -- see
                // `SegmentKeyVerify::verify_key_guarded`. The guard stops the
                // segment being recycled underneath the byte reads (#109).
                segment.verify_key_guarded(offset, key, allow_deleted, incarnation)
            } else {
                false
            }
        }
    }

    fn create_test_layer() -> (tempfile::TempDir, DiskLayer) {
        let dir = tempdir().expect("Failed to create temp dir");
        let path = dir.path().join("test_disk_layer.dat");

        let layer = DiskLayerBuilder::new()
            .layer_id(2)
            .pool_id(2)
            .segment_size(64 * 1024) // 64KB
            .path(&path)
            .size(640 * 1024) // 640KB = 10 segments
            .config(LayerConfig::new().with_ghosts(true))
            .build()
            .expect("Failed to create test layer");

        (dir, layer)
    }

    /// Fill one segment with `ITEMS` items and index them, returning the keys
    /// and the segment they share.
    fn fill_one_segment(layer: &DiskLayer, hashtable: &MultiChoiceHashtable) -> (Vec<String>, u32) {
        let verifier = SinglePoolVerifier { pool: &layer.pool };
        let ttl = Duration::from_secs(3600);

        const ITEMS: usize = 5;
        let mut keys = Vec::new();
        let mut segment_id = None;
        for i in 0..ITEMS {
            let key = format!("key_{i:02}");
            let location = layer
                .write_item(key.as_bytes(), b"value", b"", ttl)
                .expect("write");
            let _ = hashtable
                .insert(key.as_bytes(), location.to_location(), &verifier)
                .expect("insert");
            let id = location.segment_id(layer.pool.layout());
            assert_eq!(
                *segment_id.get_or_insert(id),
                id,
                "all items must share one segment for this to test the walk"
            );
            keys.push(key);
        }
        (keys, segment_id.expect("at least one item"))
    }

    fn assert_all_removed(layer: &DiskLayer, hashtable: &MultiChoiceHashtable, keys: &[String]) {
        let verifier = SinglePoolVerifier { pool: &layer.pool };
        for key in keys {
            assert!(
                hashtable.lookup(key.as_bytes(), &verifier).is_none(),
                "{key} survived the walk -- it stopped short of that item"
            );
        }
    }

    /// The demotion threshold the frequency tests configure their layer with.
    const DEMOTION_THRESHOLD: u8 = 4;

    /// A layer wired to a tier *below* it.
    ///
    /// This is what makes the frequency the exclusive eviction arm reads
    /// observable at all. With no `next_layer`, `determine_item_fate` never
    /// reaches its frequency comparison, so the arm's answer is the same for
    /// every value -- which is why the silent zero of #138 was latent, and why
    /// a test built on the default layer cannot tell a correct frequency from
    /// a constant. `set_next_layer` is the same call `TieredCacheBuilder::build`
    /// makes when a layer is added below this one.
    fn create_demoting_test_layer() -> (tempfile::TempDir, DiskLayer) {
        let dir = tempdir().expect("Failed to create temp dir");
        let path = dir.path().join("test_disk_layer.dat");

        let mut layer = DiskLayerBuilder::new()
            .layer_id(2)
            .pool_id(2)
            .segment_size(64 * 1024)
            .path(&path)
            .size(640 * 1024)
            .config(
                LayerConfig::new()
                    .with_ghosts(true)
                    .with_demotion_threshold(DEMOTION_THRESHOLD),
            )
            .build()
            .expect("Failed to create test layer");
        layer.set_next_layer(3);
        assert!(
            layer.config.next_layer.is_some(),
            "without a next layer `determine_item_fate` ignores the frequency \
             and this test proves nothing"
        );

        (dir, layer)
    }

    /// Write one item, read it back `reads` times to build frequency, then run
    /// it through the exclusive arm of `process_evicted_segment`.
    ///
    /// Returns the frequency the hashtable held going in, and the ghost
    /// frequency left behind afterwards -- `None` meaning the entry was
    /// removed outright, which on this layer is what demotion looks like
    /// (disk is the last tier, so `Demote` and `Discard` share an arm).
    ///
    /// One item, one hashtable: `get_ghost_frequency` matches on the 12-bit
    /// tag alone, so a second key in the table could answer for the first.
    fn evict_one_item(layer: &DiskLayer, reads: usize) -> (u8, Option<u8>) {
        let hashtable = MultiChoiceHashtable::new(10);
        let verifier = SinglePoolVerifier { pool: &layer.pool };
        let key = b"solo";

        let location = layer
            .write_item(key, b"value", b"", Duration::from_secs(3600))
            .expect("write");
        let _ = hashtable
            .insert(key, location.to_location(), &verifier)
            .expect("insert");

        // Reads go through the verifier, which is fine here -- the segment is
        // still `Live`, so `admits_verify_reader` allows it.
        for _ in 0..reads {
            assert!(
                hashtable.lookup(key, &verifier).is_some(),
                "the warming read must hit, or no frequency accrues"
            );
        }
        let freq = hashtable
            .get_item_frequency(key, location.to_location())
            .expect("the item must be indexed before eviction");

        // The evictor hands `process_evicted_segment` a segment already
        // unlinked into `Draining`.
        let segment_id = location.segment_id(layer.pool.layout());
        let segment = layer.pool.get(segment_id).expect("segment");
        let state = segment.state();
        assert!(segment.cas_metadata(state, State::Draining, None, None));

        layer.process_evicted_segment(segment_id, &hashtable);

        assert!(
            hashtable
                .get_item_frequency(key, location.to_location())
                .is_none(),
            "the item must not still be indexed as live at a segment that has \
             been recycled"
        );
        (freq, hashtable.get_ghost_frequency(key))
    }

    /// An item hot enough to demote must be *removed*, not ghosted.
    ///
    /// This is #138's red proof. The exclusive arm runs under the `Locked`
    /// claim it took a few lines earlier, and `State::admits_verify_reader`
    /// refuses `Locked` -- so `get_frequency`, which resolves the key through
    /// `SinglePoolVerifier`, returns `None` there every single time and the
    /// `unwrap_or(0)` that followed it turned the refusal into a
    /// plausible-looking zero. A zero is below any threshold, so a hot item
    /// took the ghost arm instead of the demote arm.
    ///
    /// Red proof: restore
    /// `hashtable.get_frequency(key, &SinglePoolVerifier { pool: &self.pool })`
    /// in place of the location-matched lookup and this fails with a ghost.
    #[test]
    fn eviction_demotes_an_item_whose_frequency_clears_the_threshold() {
        let (_dir, layer) = create_demoting_test_layer();

        let (freq, ghost) = evict_one_item(&layer, DEMOTION_THRESHOLD as usize + 2);

        assert!(
            freq >= DEMOTION_THRESHOLD,
            "the warming reads must carry the item past the threshold for this \
             to test the demote arm, got {freq}"
        );
        assert_eq!(
            ghost, None,
            "a hot item was ghosted instead of demoted -- the exclusive arm \
             read its frequency through the key verifier, which its own \
             `Locked` claim refuses, and `unwrap_or(0)` turned that into a \
             zero (#138)"
        );
    }

    /// The control: a cold item must still be ghosted.
    ///
    /// Without this the test above passes for any fix that reports every item
    /// as hot -- including replacing the lookup with a constant 255.
    #[test]
    fn eviction_ghosts_an_item_whose_frequency_is_below_the_threshold() {
        let (_dir, layer) = create_demoting_test_layer();

        let (freq, ghost) = evict_one_item(&layer, 0);

        assert!(
            freq < DEMOTION_THRESHOLD,
            "an unread item must sit below the threshold for this to test the \
             ghost arm, got {freq}"
        );
        assert_eq!(
            ghost,
            Some(freq),
            "a cold item must become a ghost, carrying its frequency with it"
        );
    }

    /// Tests that drive a race by hand through `segment::interpose`.
    ///
    /// Gated off under the model checkers for the same reason the hook itself
    /// is: a `std` thread-local inside a loom or shuttle execution is state
    /// the checker cannot see.
    #[cfg(all(not(feature = "loom"), not(feature = "shuttle")))]
    mod interposed {
        use super::*;
        use crate::segment::interpose;
        use std::cell::Cell;
        use std::rc::Rc;

        /// A GET stalled before its pin, while its segment is evicted and
        /// reused, does not answer the item now at its offset.
        #[test]
        fn a_get_stalled_before_its_pin_does_not_read_a_reused_segment() {
            const SEGMENT: usize = 64 * 1024;
            let ttl = Duration::from_secs(3600);
            let (_dir, layer) = create_test_layer();
            let hashtable = MultiChoiceHashtable::new(10);
            // One item fills each segment (8-byte keys).
            let full_len = (SEGMENT - BasicHeader::SIZE - 8) & !7;
            let victim = layer
                .write_item(b"victim..", &vec![b'v'; full_len], b"", ttl)
                .expect("victim");
            for i in 0..layer.pool.segment_count() - 1 {
                let key = format!("fill{i:04}");
                layer
                    .write_item(key.as_bytes(), &vec![b'f'; full_len], b"", ttl)
                    .expect("fill");
            }
            assert_eq!(layer.free_segment_count(), 0);

            let reused = Rc::new(Cell::new(None));
            let value = {
                let reused = Rc::clone(&reused);
                let layer_ptr: *const DiskLayer = &layer;
                let hashtable_ptr: *const MultiChoiceHashtable = &hashtable;
                let _hook = interpose::install(Box::new(move |phase| {
                    if phase != interpose::GET_BEFORE_PIN || reused.get().is_some() {
                        return;
                    }
                    // SAFETY: both outlive the hook guard.
                    let (layer, hashtable) = unsafe { (&*layer_ptr, &*hashtable_ptr) };
                    assert!(layer.evict(hashtable), "the victim's segment is the oldest");
                    let location = layer
                        .write_item(b"other...", &vec![b'o'; full_len], b"", ttl)
                        .expect("reuse");
                    reused.set(Some(location));
                }));
                layer
                    .get_item(victim, b"victim..")
                    .map(|guard| guard.value().to_vec())
            };

            let layout = layer.pool.layout();
            let (_, victim_segment, _, victim_offset) = victim.unpack(layout);
            let (_, reused_segment, _, reused_offset) =
                reused.get().expect("the hook must run").unpack(layout);
            assert_eq!(
                (reused_segment, reused_offset),
                (victim_segment, victim_offset),
                "the replacement must land where the victim was; the test is vacuous"
            );
            if let Some(value) = value {
                assert!(
                    value.iter().all(|&b| b == b'v'),
                    "a stale GET answered bytes of the reused segment"
                );
            }
            assert_eq!(layer.item_ttl(victim), None, "the TTL of another item");
            assert_eq!(
                layer.item_expiry(victim),
                None,
                "the expiry of another item"
            );
        }

        /// A segment pinned during the evictor's claim window must not be
        /// recycled -- the disk tier's copy of #133.
        ///
        /// Red proof: swap the two lines in
        /// `DiskLayer::process_evicted_segment` so the count is read before
        /// the claim.
        #[test]
        fn eviction_does_not_recycle_a_segment_pinned_while_it_was_claiming() {
            let (_dir, layer) = create_test_layer();
            let hashtable = MultiChoiceHashtable::new(10);
            let ttl = Duration::from_secs(3600);
            let value = vec![b'v'; 4096];
            for i in 0..24 {
                let key = format!("k{i:03}");
                let loc = layer
                    .write_item(key.as_bytes(), &value, b"", ttl)
                    .expect("write");
                let verifier = SinglePoolVerifier { pool: &layer.pool };
                let _ = hashtable.insert(key.as_bytes(), loc.to_location(), &verifier);
            }

            let pinned = Rc::new(Cell::new(None));
            {
                let flag = Rc::clone(&pinned);
                let pool_ptr: *const FilePool = &layer.pool;
                let _hook = interpose::install(Box::new(move |phase| {
                    if phase != interpose::CLAIM_BEFORE_CAS || flag.get().is_some() {
                        return;
                    }
                    // SAFETY: `layer` outlives this hook guard.
                    let pool = unsafe { &*pool_ptr };
                    for id in 0..pool.segment_count() as u32 {
                        if let Some(seg) = pool.get(id)
                            && seg.state() == State::Draining
                        {
                            assert!(seg.try_acquire_read());
                            flag.set(Some(id));
                            return;
                        }
                    }
                    panic!("the claim window must be entered with the segment still Draining");
                }));

                layer.evict(&hashtable);
            }

            let id = pinned.get().expect("the hook must have run");
            let seg = layer.pool.get(id).expect("segment");
            assert_eq!(seg.ref_count(), 1, "the reader is still pinned");
            assert_eq!(
                seg.state(),
                State::AwaitingRelease,
                "the disk evictor recycled a segment pinned during its claim -- its \
                 count was read before the claim, so the arrival was invisible (#133)"
            );
            seg.release_read();
            assert_eq!(
                seg.state(),
                State::Free,
                "the last reference out owes the AwaitingRelease -> Free handoff -- \
                 before #133 this path condemned without a race fix at all, so a reader \
                 that left during the condemn window stranded the segment"
            );
        }

        /// The eviction sweep of a segment holding a writer's append pin
        /// takes the drain path, and the drain's scan waits for the append
        /// mid-copy (CRUCIBLE-80).
        ///
        /// The writer is parked between `reserve_space` and its header write,
        /// and the segment is moved to `Draining` under it, as eviction
        /// leaves its victim. The writer's pin keeps `ref_count` nonzero, so
        /// `process_evicted_segment` drains rather than walking item fates.
        ///
        /// Red proof: scan to `write_offset()` in
        /// `drain_segment_from_hashtable`: the drain parses the reservation's
        /// zeroed bytes instead of waiting, and returns inside the timeout.
        #[test]
        fn the_eviction_drain_waits_for_an_append_mid_copy() {
            use std::sync::mpsc;
            use std::time::Duration as StdDuration;

            let (_dir, layer) = create_test_layer();
            let hashtable = MultiChoiceHashtable::new(10);
            let (keys, segment_id) = fill_one_segment(&layer, &hashtable);
            let segment = layer.pool.get(segment_id).expect("segment");

            let (parked_tx, parked_rx) = mpsc::channel();
            let (go_tx, go_rx) = mpsc::channel::<()>();
            let (done_tx, done_rx) = mpsc::channel();
            std::thread::scope(|scope| {
                let writer = &layer;
                scope.spawn(move || {
                    let hook = interpose::install(Box::new(move |phase| {
                        if phase == interpose::APPEND_AFTER_RESERVE {
                            parked_tx.send(()).unwrap();
                            let _ = go_rx.recv();
                        }
                    }));
                    writer
                        .write_item(b"parked", b"value", b"", Duration::from_secs(3600))
                        .expect("write");
                    drop(hook);
                });
                // Owned by this closure, so a failed assertion below drops it
                // while unwinding and the parked writer finishes; otherwise
                // the scope would wait on the writer forever.
                let go_tx = go_tx;
                parked_rx.recv().unwrap();

                // Eviction detaches and condemns without counting append
                // pins; `Draining` is the state it hands to
                // `process_evicted_segment`.
                let state = segment.state();
                assert!(segment.cas_metadata(state, State::Draining, None, None));

                let drainer = &layer;
                let drain_hashtable = &hashtable;
                scope.spawn(move || {
                    drainer.process_evicted_segment(segment_id, drain_hashtable);
                    done_tx.send(()).unwrap();
                });
                assert!(
                    done_rx.recv_timeout(StdDuration::from_millis(200)).is_err(),
                    "the drain must wait while the append is mid-copy"
                );
                go_tx.send(()).unwrap();
                done_rx.recv().unwrap();
            });

            assert_all_removed(&layer, &hashtable, &keys);
        }
    }

    /// A layer must accept writes again after `reset()`.
    ///
    /// `reset()` backs `TieredCache::reset`. Resetting the pool alone leaves the TTL
    /// buckets -- and the per-bucket write-segment cache -- naming segments
    /// that are now `Free`, so `append_segment` cannot link onto that stale
    /// tail and the failure is reported as `OutOfMemory` even though every
    /// segment is free.
    #[test]
    fn test_layer_accepts_writes_after_reset() {
        let (_dir, layer) = create_test_layer();
        let ttl = Duration::from_secs(3600);
        let value = vec![b'v'; 4096];

        // Deep enough that the bucket chain spans several segments, so the
        // tail the reset must clear is not also the head.
        for i in 0..24 {
            let key = format!("pre{i:03}");
            layer
                .write_item(key.as_bytes(), &value, b"", ttl)
                .expect("pre-reset write");
        }
        assert!(
            layer.buckets.total_segment_count() > 1,
            "the fill must chain more than one segment for this to test the link"
        );

        layer.reset();

        assert_eq!(
            layer.buckets.total_segment_count(),
            0,
            "every bucket chain must be emptied"
        );
        assert!(
            layer
                .current_write_segments
                .iter()
                .all(|s| s.load(std::sync::atomic::Ordering::Acquire) == u32::MAX),
            "no bucket may keep a cached write segment across a reset"
        );

        for i in 0..24 {
            let key = format!("post{i:03}");
            layer
                .write_item(key.as_bytes(), &value, b"", ttl)
                .unwrap_or_else(|e| panic!("write {i} after reset failed: {e:?}"));
        }
    }

    /// Draining a pinned segment must visit every item, at the pool's stride.
    ///
    /// Disk pools align items to 512 bytes while `BasicHeader::padded_size()`
    /// rounds to 8. A walk that advances by the latter lands mid-item on its
    /// second iteration, reads a garbage header and stops -- silently, since
    /// both quantities are `u32`. Hashtable entries left behind after the
    /// segment is recycled is what that failure looks like from the outside.
    #[test]
    fn test_draining_a_segment_walks_every_item_at_the_disk_stride() {
        let (_dir, layer) = create_test_layer();
        assert_eq!(
            layer.pool.layout().align_bytes(),
            512,
            "disk pools align to a sector"
        );

        let hashtable = MultiChoiceHashtable::new(10);
        let (keys, segment_id) = fill_one_segment(&layer, &hashtable);

        layer.drain_segment_from_hashtable(segment_id, &hashtable);
        assert_all_removed(&layer, &hashtable, &keys);
    }

    /// The same for the unpinned path, which walks the segment itself rather
    /// than deferring to `drain_segment_from_hashtable`.
    #[test]
    fn test_evicting_a_segment_walks_every_item_at_the_disk_stride() {
        let (_dir, layer) = create_test_layer();

        let hashtable = MultiChoiceHashtable::new(10);
        let (keys, segment_id) = fill_one_segment(&layer, &hashtable);

        // The eviction path leaves its victim in `Draining`, which is the
        // state `process_evicted_segment` expects.
        let segment = layer.pool.get(segment_id).expect("segment");
        let state = segment.state();
        assert!(segment.cas_metadata(state, State::Draining, None, None));

        layer.process_evicted_segment(segment_id, &hashtable);
        assert_all_removed(&layer, &hashtable, &keys);
    }

    /// A write whose chosen segment expires, is freed and is given to another
    /// bucket before the append does not append into it.
    #[test]
    #[cfg(not(feature = "shuttle"))]
    fn a_write_does_not_append_into_a_segment_reused_after_it_was_chosen() {
        use crate::segment::interpose;
        use std::cell::Cell;
        use std::rc::Rc;

        let clock = crate::clock::TestClock::start();
        let (_dir, layer) = create_test_layer();
        let hashtable = crate::hashtable_impl::MultiChoiceHashtable::new(10);
        let segments = layer.free_segment_count();
        // Long-lived buckets of one segment each, and one short-lived
        // segment, fill the layer.
        for i in 0..segments as u64 - 1 {
            layer
                .write_item(b"long", b"v", b"", Duration::from_secs(500 + 8 * i))
                .expect("write");
        }
        let short = Duration::from_secs(4);
        let first = layer.write_item(b"short", b"v", b"", short).expect("write");
        let chosen = first.segment_id(layer.pool.layout());
        assert_eq!(layer.free_segment_count(), 0);

        // The write below chooses `chosen`, still unexpired, and stalls here.
        let other = Rc::new(Cell::new(None));
        {
            let other = Rc::clone(&other);
            let layer_ptr: *const DiskLayer = &layer;
            let ht: *const crate::hashtable_impl::MultiChoiceHashtable = &hashtable;
            let now = clock.now();
            let _hook = interpose::install(Box::new(move |phase| {
                if phase == interpose::WRITE_BEFORE_APPEND && other.get().is_none() {
                    // SAFETY: both outlive the hook guard.
                    let (layer, ht) = unsafe { (&*layer_ptr, &*ht) };
                    crate::clock::set_virtual_now(now + 100);
                    assert_eq!(layer.expire(ht), 1);
                    let location = layer
                        .write_item(b"other", b"v", b"", Duration::from_secs(3600))
                        .expect("write");
                    other.set(Some(location));
                }
            }));
            let _ = layer.write_item(b"stalled", b"v", b"", short);
        }

        let other = other.get().expect("the hook ran");
        assert_eq!(
            other.segment_id(layer.pool.layout()),
            chosen,
            "the other bucket did not reuse the freed segment; the test is vacuous"
        );
        assert_eq!(
            layer.pool.get(chosen).expect("segment").live_items(),
            1,
            "the stalled write appended into a segment another bucket owns"
        );
    }

    /// A write to a bucket whose tail has expired goes to a new segment and
    /// is readable.
    #[test]
    fn a_write_after_the_tail_expires_is_readable() {
        let clock = crate::clock::TestClock::start();
        let (_dir, layer) = create_test_layer();
        let ttl = Duration::from_secs(10);
        let first = layer.write_item(b"a", b"v", b"", ttl).expect("write");
        for _ in 0..120 {
            clock.tick();
        }
        let second = layer.write_item(b"b", b"v", b"", ttl).expect("write");
        assert!(
            layer.get_item(second, b"b").is_some(),
            "a fresh write is unreadable"
        );
        assert_ne!(
            first.segment_id(layer.pool.layout()),
            second.segment_id(layer.pool.layout()),
            "the write went to the expired segment"
        );
    }

    /// Expiry reclaims a bucket's only segment once it has expired, so
    /// segments that are each the expired sole segment of a bucket do not
    /// hold the layer full.
    #[test]
    fn expiry_reclaims_a_bucket_whose_only_segment_has_expired() {
        let clock = crate::clock::TestClock::start();
        let (_dir, layer) = create_test_layer();
        let hashtable = MultiChoiceHashtable::new(10);
        let segments = layer.free_segment_count();
        // TTLs eight seconds apart, one bucket each.
        for i in 0..segments as u64 {
            layer
                .write_item(
                    format!("k{i}").as_bytes(),
                    b"v",
                    b"",
                    Duration::from_secs(8 * i + 4),
                )
                .expect("write");
        }
        assert_eq!(layer.free_segment_count(), 0);
        for _ in 0..1000 {
            clock.tick();
        }
        assert_eq!(layer.expire(&hashtable), segments);
        assert_eq!(layer.free_segment_count(), segments);
    }

    /// Expiry runs on the cache's clock, the one every RAM layer uses. On the
    /// system clock instead, a trace replay (which drives the cache's clock
    /// from record timestamps) stamped disk deadlines in wall time and
    /// served demoted items long past their TTL.
    #[test]
    fn a_disk_item_expires_on_the_cache_clock() {
        let clock = crate::clock::TestClock::start();
        let (_dir, layer) = create_test_layer();
        let ttl = Duration::from_secs(60);
        let loc = layer.write_item(b"key", b"value", b"", ttl).expect("write");

        let segment = layer
            .pool
            .get(loc.segment_id(layer.pool.layout()))
            .expect("segment");
        assert!(
            segment.expire_at() <= clock.now() + 60,
            "deadline {} is past now + ttl ({})",
            segment.expire_at(),
            clock.now() + 60
        );
        assert!(
            layer.get_item(loc, b"key").is_some(),
            "unexpired item missing"
        );

        crate::clock::set_virtual_now(clock.now() + 61);
        assert!(
            layer.get_item(loc, b"key").is_none(),
            "served 61s into a 60s TTL"
        );
    }

    /// A location from a previous incarnation must not resolve, even though
    /// the key really is at that offset.
    ///
    /// That is the whole hazard: segments are append-only from a fixed start,
    /// so the n-th item of the new incarnation lands where the n-th item of the
    /// old one was. The key compare alone says yes; only the tag says no.
    #[test]
    fn test_verifier_rejects_a_stale_incarnation() {
        let (_dir, layer) = create_test_layer();
        let pool = &layer.pool;

        // Age every segment through a used incarnation, so the tag the write
        // stamps is non-zero and a predecessor tag exists to test against.
        let ids: Vec<u32> = (0..pool.segment_count())
            .map(|_| pool.reserve().expect("pool must have a free segment"))
            .collect();
        for &id in &ids {
            let segment = pool.get(id).expect("segment id came from the pool");
            assert!(segment.cas_metadata(State::Reserved, State::Locked, None, None));
            pool.release(id);
        }

        let live = layer
            .write_item(b"key", b"value", b"", Duration::from_secs(3600))
            .expect("write");
        let layout = pool.layout();
        let (pool_id, segment_id, tag, offset) = live.unpack(layout);
        assert_ne!(tag, 0, "the segment must be past its first incarnation");

        // Same segment, same offset, previous tag.
        let stale = ItemLocation::new(layout, pool_id, segment_id, tag - 1, offset);
        let verifier = SinglePoolVerifier { pool };

        assert!(
            verifier.verify(b"key", live.to_location(), false),
            "the current incarnation must resolve"
        );
        assert!(
            !verifier.verify(b"key", stale.to_location(), false),
            "a location from a previous incarnation must not resolve"
        );
    }

    /// `mark_deleted` with a location from a previous incarnation leaves the
    /// item now at that offset alone. A writer marks the old item deleted
    /// after unlinking its entry; by then the segment can have been evicted
    /// and refilled, and the item at that offset is another write's.
    #[test]
    fn mark_deleted_ignores_a_stale_incarnation() {
        let (_dir, layer) = create_test_layer();
        let pool = &layer.pool;
        let ids: Vec<u32> = (0..pool.segment_count())
            .map(|_| pool.reserve().expect("pool must have a free segment"))
            .collect();
        for &id in &ids {
            let segment = pool.get(id).expect("segment id came from the pool");
            assert!(segment.cas_metadata(State::Reserved, State::Locked, None, None));
            pool.release(id);
        }

        let live = layer
            .write_item(b"key", b"value", b"", Duration::from_secs(3600))
            .expect("write");
        let layout = pool.layout();
        let (pool_id, segment_id, tag, offset) = live.unpack(layout);
        assert_ne!(tag, 0, "the segment must be past its first incarnation");
        let stale = ItemLocation::new(layout, pool_id, segment_id, tag - 1, offset);

        layer.mark_deleted(stale);
        assert!(
            layer.get_item(live, b"key").is_some(),
            "a stale location deleted the current item"
        );
        layer.mark_deleted(live);
        assert!(layer.get_item(live, b"key").is_none());
    }

    #[test]
    fn test_layer_creation() {
        let (_dir, layer) = create_test_layer();
        assert_eq!(layer.layer_id(), 2);
        assert_eq!(layer.total_segment_count(), 10);
        assert_eq!(layer.free_segment_count(), 10);
    }

    #[test]
    fn test_empty_key_is_refused() {
        let (_dir, layer) = create_test_layer();
        let ttl = Duration::from_secs(60);

        let result = layer.write_item(b"", b"value", b"", ttl);
        assert!(matches!(result, Err(CacheError::EmptyKey)));
        let result = layer.begin_write_item(b"", 5, b"", ttl);
        assert!(matches!(result, Err(CacheError::EmptyKey)));
    }

    #[test]
    fn test_write_and_get_item() {
        let (_dir, layer) = create_test_layer();

        let key = b"test_key";
        let value = b"test_value";
        let ttl = Duration::from_secs(3600);

        let location = layer.write_item(key, value, b"", ttl).unwrap();
        assert_eq!(location.pool_id(), 2);

        let guard = layer.get_item(location, key);
        assert!(guard.is_some());

        let guard = guard.unwrap();
        assert_eq!(guard.key(), key);
        assert_eq!(guard.value(), value);
    }

    #[test]
    fn test_mark_deleted() {
        let (_dir, layer) = create_test_layer();

        let key = b"delete_me";
        let location = layer
            .write_item(key, b"value", b"", Duration::from_secs(3600))
            .unwrap();

        layer.mark_deleted(location);

        // Item may no longer be retrievable (depending on implementation)
    }

    #[test]
    fn test_sync() {
        let (_dir, layer) = create_test_layer();

        let _location = layer
            .write_item(b"key", b"value", b"", Duration::from_secs(3600))
            .unwrap();

        let synced = layer.sync().expect("Sync should succeed");
        assert!(synced >= 1);
    }

    #[test]
    fn test_builder_defaults() {
        let builder = DiskLayerBuilder::default();
        assert_eq!(builder.layer_id, 2);
        assert_eq!(builder.pool_id, 2);
    }

    #[test]
    fn test_builder_static_method() {
        let dir = tempdir().expect("Failed to create temp dir");
        let path = dir.path().join("builder_test.dat");

        let layer = DiskLayer::builder()
            .layer_id(3)
            .pool_id(3)
            .segment_size(64 * 1024)
            .path(&path)
            .size(128 * 1024)
            .build()
            .expect("Should build");

        assert_eq!(layer.layer_id(), 3);
        assert_eq!(layer.pool().pool_id(), 3);
    }

    /// A TTL in range 1 of the TTL buckets (128 s wide), one bucket per
    /// `bucket`.
    fn ttl_of_bucket(bucket: usize) -> Duration {
        Duration::from_secs(2048 + 128 * bucket as u64 + 64)
    }

    /// Writes spread over more TTL buckets than the layer has segments leave
    /// every segment the only one of its bucket. Eviction then evicts the
    /// oldest of them, so each write that finds the layer full makes room,
    /// and an evicted item's entry is gone from the hashtable while every
    /// other entry still resolves (CRUCIBLE-138).
    #[test]
    fn writes_spread_over_more_ttl_buckets_than_segments_keep_evicting() {
        let (_dir, layer) = create_test_layer();
        let hashtable = MultiChoiceHashtable::new(12);
        let verifier = SinglePoolVerifier { pool: &layer.pool };
        let segments = layer.pool.segment_count();
        let buckets = 2 * segments;
        let value = vec![b'v'; 4096];

        let mut evictions = 0;
        let mut written = Vec::new();
        for i in 0..40 * buckets {
            let key = format!("key_{i:05}");
            let ttl = ttl_of_bucket(i % buckets);
            let location = loop {
                match layer.write_item(key.as_bytes(), &value, b"", ttl) {
                    Ok(location) => break location,
                    Err(CacheError::OutOfMemory) => {
                        let counts: Vec<usize> =
                            layer.buckets.iter().map(|b| b.segment_count()).collect();
                        assert!(
                            counts.iter().all(|&n| n <= 1),
                            "write {i}: a bucket holds two segments: {counts:?}"
                        );
                        assert!(
                            layer.evict(&hashtable),
                            "write {i}: the layer is full, every segment is its TTL \
                             bucket's only one, and eviction found nothing after \
                             {evictions} evictions"
                        );
                        evictions += 1;
                    }
                    Err(e) => panic!("write {i}: {e:?}"),
                }
            };
            let _ = hashtable
                .insert(key.as_bytes(), location.to_location(), &verifier)
                .expect("insert");
            written.push((key, location));
        }
        assert!(
            evictions >= 4 * segments,
            "the test must evict many times: {evictions}"
        );

        // Every entry left in the hashtable names an item this layer can
        // still read, and the newest writes, in the segments evicted last,
        // are readable.
        let mut indexed = 0;
        for (key, location) in &written {
            if hashtable
                .get_item_frequency(key.as_bytes(), location.to_location())
                .is_some()
            {
                indexed += 1;
                assert!(
                    layer.get_item(*location, key.as_bytes()).is_some(),
                    "{key} is indexed at an evicted location"
                );
            }
        }
        for (key, location) in &written[written.len() - (segments - 1)..] {
            assert!(
                layer.get_item(*location, key.as_bytes()).is_some(),
                "{key}, one of the newest writes, is gone"
            );
        }
        assert!(indexed < written.len(), "nothing was evicted");
    }

    /// A tier whose every segment is its TTL bucket's only one evicts none
    /// of them while it has a free segment, nor once full while each still
    /// has room: only after a write was refused for want of a segment, and
    /// then one (CRUCIBLE-138). Before, a pass that found nothing in RAM
    /// emptied a disk tier that had room.
    #[test]
    fn sole_segments_are_evicted_only_after_a_refused_write() {
        let (_dir, layer) = create_test_layer();
        let hashtable = MultiChoiceHashtable::new(12);
        let segments = layer.pool.segment_count();

        for bucket in 0..segments {
            let key = format!("first_{bucket}");
            layer
                .write_item(key.as_bytes(), b"v", b"", ttl_of_bucket(bucket))
                .expect("write");
            assert!(
                !layer.evict(&hashtable),
                "evicted a sole segment with {} free segments",
                layer.free_segment_count()
            );
        }
        assert_eq!(layer.free_segment_count(), 0);

        // Full, and every bucket's segment has room.
        for bucket in 0..segments {
            let key = format!("second_{bucket}");
            layer
                .write_item(key.as_bytes(), b"v", b"", ttl_of_bucket(bucket))
                .expect("a full tier whose segments have room takes the write");
        }
        assert!(!layer.evict(&hashtable), "evicted a full tier with room");
        assert_eq!(layer.free_segment_count(), 0);

        // A write into another bucket is refused, which allows one eviction.
        let ttl = ttl_of_bucket(segments);
        assert!(matches!(
            layer.write_item(b"new", b"v", b"", ttl),
            Err(CacheError::OutOfMemory)
        ));
        assert!(layer.evict(&hashtable), "a refused write evicted nothing");
        layer
            .write_item(b"new", b"v", b"", ttl)
            .expect("the write after the eviction");
        assert!(!layer.evict(&hashtable), "one refusal evicted twice");
    }

    /// A reset forgets a refused write. Otherwise the emptied tier, once
    /// full again of segments that are each their bucket's only one, would
    /// evict one with no write refused since (CRUCIBLE-138).
    #[test]
    fn a_reset_forgets_a_refused_write() {
        let (_dir, layer) = create_test_layer();
        let hashtable = MultiChoiceHashtable::new(12);
        let segments = layer.pool.segment_count();
        let fill = |round: &str| {
            for bucket in 0..segments {
                let key = format!("{round}_{bucket}");
                layer
                    .write_item(key.as_bytes(), b"v", b"", ttl_of_bucket(bucket))
                    .expect("write");
            }
        };
        fill("first");
        assert!(matches!(
            layer.write_item(b"new", b"v", b"", ttl_of_bucket(segments)),
            Err(CacheError::OutOfMemory)
        ));
        assert!(layer.write_refused());

        layer.reset();
        assert!(!layer.write_refused(), "the reset kept the refusal");
        fill("second");
        assert!(
            !layer.evict(&hashtable),
            "evicted a sole segment with no write refused since the reset"
        );
    }

    /// A reader's guard on a segment that is its bucket's only one does not
    /// stop the eviction of that segment: the scan skips segments with an
    /// append pin, and a `FileSegment` counts only those, not readers
    /// (`append_pins_seqcst`). Counting readers too would let one long
    /// read on the oldest segment freeze the tier again (CRUCIBLE-138).
    #[test]
    fn a_read_guard_does_not_stop_a_sole_eviction() {
        let (_dir, layer) = create_test_layer();
        let hashtable = MultiChoiceHashtable::new(12);
        let segments = layer.pool.segment_count();

        let mut locations = Vec::new();
        for bucket in 0..segments {
            let key = format!("k_{bucket}");
            locations.push(
                layer
                    .write_item(key.as_bytes(), b"v", b"", ttl_of_bucket(bucket))
                    .expect("write"),
            );
        }
        let oldest = locations[0].segment_id(layer.pool.layout());
        let guard = layer.get_item(locations[0], b"k_0").expect("read");

        assert!(matches!(
            layer.write_item(b"new", b"v", b"", ttl_of_bucket(segments)),
            Err(CacheError::OutOfMemory)
        ));
        assert!(layer.evict(&hashtable), "a read guard stopped the eviction");
        assert_ne!(
            layer.pool.get(oldest).unwrap().state(),
            State::Live,
            "the eviction took another segment than the oldest"
        );
        drop(guard);
        layer
            .write_item(b"new", b"v", b"", ttl_of_bucket(segments))
            .expect("the write after the eviction");
    }

    #[test]
    fn test_evict_empty_layer() {
        use crate::hashtable_impl::MultiChoiceHashtable;

        let (_dir, layer) = create_test_layer();
        let hashtable = MultiChoiceHashtable::new(10);

        let evicted = layer.evict(&hashtable);
        assert!(!evicted);
    }
}
