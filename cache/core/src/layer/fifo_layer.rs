//! FIFO-organized layer for admission queues.
//!
//! [`FifoLayer`] combines a [`MemoryPool`] with [`FifoChain`] organization
//! for use as an admission filter (S3FIFO small queue).
//!
//! # Characteristics
//!
//! - FIFO eviction order (oldest segment first)
//! - Per-item TTL storage (uses [`TtlHeader`])
//! - Ghost creation for evicted cold items
//! - Demotion of hot items to next layer

use crate::config::LayerConfig;
use crate::error::{CacheError, CacheResult};
use crate::eviction::{ItemFate, determine_item_fate};
use crate::hashtable::Hashtable;
#[cfg(all(test, not(feature = "loom")))]
use crate::hashtable::KeyVerifier;
use crate::item::{BasicItemGuard, TtlHeader};
use crate::item_location::ItemLocation;
use crate::layer::Layer;
use crate::location::Location;
use crate::memory_pool::{MemoryPool, MemoryPoolBuilder};
use crate::organization::FifoChain;
use crate::pool::RamPool;
use crate::segment::{Segment, SegmentGuard, SegmentKeyVerify};
use crate::slice_segment::MAX_APPEND_PINS;
use crate::state::State;
use std::time::Duration;

/// Segments a two-phase write leaves free of append pins.
///
/// A pinned segment cannot be reused until the write ends, and evicting it
/// only condemns it. One writer leaves eviction working with three segments
/// free of append pins: the `Live` tail, a `Sealed` head that eviction can
/// free (`FifoChain::pop` refuses when head and tail are the same segment),
/// and a free segment, so that freeing the head lifts the free count above
/// `TieredCache`'s default eviction threshold of one. With two, the layer
/// still turns over, a write taking the free segment when eviction cannot
/// reach the threshold; with one or none, `TieredCache` writes SETs to the
/// main cache, past admission (`TieredCache::write_layer0_pinned`). So
/// `begin_write_item` refuses a pin that would leave fewer than three with
/// `CacheError::Unsupported`, which callers answer by receiving the value
/// into their own buffer and calling `set`.
///
/// The count has limits:
///
/// - Readers that hold a segment are not counted. A read is never refused
///   for it; the write path above copes with the segments they hold.
/// - Concurrent writers that fill the tail together can still briefly find
///   no free segment.
/// - A higher `TieredCacheBuilder::eviction_threshold`, or
///   `TieredCache::maintain` with a target above one, needs one more
///   segment for each step above one.
const MIN_UNPINNED_SEGMENTS: usize = 3;

/// A FIFO-organized layer for admission filtering.
///
/// This layer uses a simple FIFO chain for segment organization.
/// Items are appended to the tail segment; when full, a new segment
/// is allocated. Eviction removes the head (oldest) segment.
///
/// # Use Case
///
/// S3FIFO small queue (Layer 0):
/// - All new items enter here first
/// - Items with freq > threshold are demoted to main cache
/// - Items with freq <= threshold become ghosts
pub struct FifoLayer {
    /// Layer identifier.
    layer_id: u8,

    /// Layer configuration.
    config: LayerConfig,

    /// Segment pool.
    pool: MemoryPool,

    /// FIFO segment chain.
    chain: FifoChain,
}

impl FifoLayer {
    /// Create a new FIFO layer builder.
    pub fn builder() -> FifoLayerBuilder {
        FifoLayerBuilder::new()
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
    pub fn pool(&self) -> &MemoryPool {
        &self.pool
    }

    /// Get a reference to the FIFO segment chain.
    pub fn chain(&self) -> &FifoChain {
        &self.chain
    }

    /// Reset the layer to its freshly built state: an empty chain and every
    /// segment free.
    ///
    /// Backs [`crate::cache::TieredCache::reset`]. Resetting the pool alone is
    /// not enough: the chain would keep naming segments the pool had just
    /// recycled, and the next `push` onto that stale tail fails -- reported as
    /// `OutOfMemory` even with every segment free.
    ///
    /// The chain is cleared before the pool so that a reader following the
    /// chain during the window reaches segments that are still live rather than
    /// ones already back on the free queue.
    ///
    /// # Preconditions
    ///
    /// Only valid when no concurrent operation is touching this layer, and only
    /// after the hashtable has been cleared. Same precondition as
    /// [`crate::slice_segment::SliceSegment::force_free`], which this reaches
    /// through `reset_all`.
    pub fn reset(&self) {
        self.chain.reset();
        self.pool.reset_all();
    }

    /// Try to allocate a new segment and add it to the chain.
    fn allocate_segment(&self) -> CacheResult<u32> {
        // Try to reserve a segment from the pool
        let segment_id = self.pool.reserve().ok_or(CacheError::OutOfMemory)?;

        // Push onto the chain
        match self.chain.push(segment_id, &self.pool) {
            Ok(()) => Ok(segment_id),
            Err(_) => {
                // Failed to push, release the segment
                self.pool.release(segment_id);
                Err(CacheError::OutOfMemory)
            }
        }
    }

    /// Get the current write segment, allocating if needed.
    fn get_or_allocate_write_segment(&self) -> CacheResult<u32> {
        // Check if we have a tail segment that's Live
        if let Some(tail_id) = self.chain.tail()
            && let Some(segment) = self.pool.get(tail_id)
            && segment.state() == State::Live
        {
            return Ok(tail_id);
        }

        // Need to allocate a new segment
        self.allocate_segment()
    }

    /// Whether an item with these lengths fits in the `Live` tail, so writing
    /// it needs no new segment.
    ///
    /// Read without a pin or the chain mutex, so a concurrent writer can fill
    /// or seal the tail before the item is written; the write then reserves
    /// a segment as it would have otherwise.
    pub fn write_segment_has_room(
        &self,
        key_len: usize,
        value_len: usize,
        optional_len: usize,
    ) -> bool {
        let size = TtlHeader::SIZE + key_len + value_len + optional_len;
        let Some(segment) = self.chain.tail().and_then(|id| self.pool.get(id)) else {
            return false;
        };
        segment.state() == State::Live
            && segment.write_offset() as usize + segment.item_stride(size) as usize
                <= segment.capacity()
    }

    /// Whether at least `n` of this layer's segments hold no append pin.
    ///
    /// Scans the pool and stops at the `n`th, so it costs about `n` loads
    /// unless most segments are pinned.
    fn has_unpinned_segments(&self, n: usize) -> bool {
        (0..self.pool.segment_count() as u32)
            .filter_map(|id| self.pool.get(id))
            .filter(|segment| segment.append_pins_seqcst() == 0)
            .nth(n.saturating_sub(1))
            .is_some()
    }

    /// Get current time as coarse seconds.
    fn now_secs() -> u32 {
        crate::clock::now_unix_secs()
    }

    /// Evict a detached segment: sweep its items out of the hashtable, then
    /// return it to the pool, or condemn it for the last reference to free.
    /// Never waits for readers.
    ///
    /// Items whose fate is `Demote` go to `demoter` when one is given and are
    /// unlinked otherwise.
    ///
    /// Returns `true` if the segment went back to the pool, `false` if it
    /// was condemned or another thread owns the claim.
    ///
    /// # Order of operations
    ///
    /// 1. fence, pairing with `TieredCache::commit_segment_set`: the caller
    ///    has already moved the segment to `Draining`, so either the sweep
    ///    sees a streamed item that commit published, or commit sees
    ///    `Draining` and writes the item again;
    /// 2. sweep under `Draining`;
    /// 3. claim `Draining -> Locked`, which refuses every fresh reader;
    /// 4. *then* read `ref_count` (#133: counting first lets a key-verify
    ///    reader pin between the zero and the claim).
    ///
    /// A segment with references is condemned rather than waited on: the
    /// references can be held across a zero-copy send or a streamed
    /// receive, which only the holder's event loop can finish.
    ///
    /// Frequencies are read with `get_item_frequency`, which matches the
    /// entry by location and needs no verifier (#140).
    fn evict_segment<H, F>(&self, segment_id: u32, hashtable: &H, mut demoter: Option<F>) -> bool
    where
        H: Hashtable,
        F: FnMut(&[u8], &[u8], &[u8], Duration, Location),
    {
        let segment = match self.pool.get(segment_id) {
            Some(s) => s,
            None => return true,
        };

        // Every caller detached the segment with its `Sealed -> Draining`
        // CAS. In any other state it belongs to another thread (#142):
        // sweeping it would demote its items a second time.
        if segment.state() != State::Draining {
            return false;
        }

        crate::sync::fence(std::sync::atomic::Ordering::SeqCst);
        crate::c161::L0_EVICTIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        let now = Self::now_secs();
        let mut offset = 0u32;
        let write_offset = segment.settled_write_offset();

        while offset < write_offset {
            let Some(data) = segment.header_ptr(offset, TtlHeader::SIZE) else {
                break;
            };
            let Some(header) = (unsafe { TtlHeader::try_from_ptr(data) }) else {
                break;
            };
            // The segment's stride, not the 8-byte padded body size: a scan
            // that advances by anything but what the append advanced by
            // desyncs after the first item on a coarser-aligned pool.
            let item_size = segment.item_stride(header.padded_size());

            if !header.is_deleted() && !header.is_expired(now) {
                let optional_start = offset as usize + TtlHeader::SIZE;
                let optional_len = header.optional_len() as usize;
                let key_start = optional_start + optional_len;
                let key_len = header.key_len() as usize;
                let value_start = key_start + key_len;
                let value_len = header.value_len() as usize;

                if let Some(key) = segment.data_slice(key_start as u32, key_len) {
                    let location = ItemLocation::new(
                        self.pool.layout(),
                        self.pool.pool_id(),
                        segment_id,
                        segment.incarnation(),
                        offset,
                    )
                    .to_location();

                    // An item the hashtable no longer names (overwritten, deleted, or
                    // unlinked by a flush) has nothing to ghost, demote or remove.
                    let Some(freq) = hashtable.get_item_frequency(key, location) else {
                        offset += item_size;
                        continue;
                    };
                    match determine_item_fate(freq, &self.config) {
                        ItemFate::Ghost => {
                            hashtable.convert_to_ghost(key, location);
                            crate::c161::GHOSTED
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                        ItemFate::Demote => match demoter.as_mut() {
                            Some(demoter) => {
                                let optional = segment
                                    .data_slice(optional_start as u32, optional_len)
                                    .unwrap_or(&[]);
                                let value = segment
                                    .data_slice(value_start as u32, value_len)
                                    .unwrap_or(&[]);
                                let remaining_secs = header.expire_at().saturating_sub(now);
                                let ttl = Duration::from_secs(remaining_secs as u64);
                                demoter(key, value, optional, ttl, location);
                            }
                            None => {
                                hashtable.remove(key, location);
                            }
                        },
                        ItemFate::Discard => {
                            hashtable.remove(key, location);
                            crate::c161::L0_DISCARDED
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                    }
                }
            }

            offset += item_size;
        }

        // Claim before counting (#133).
        let claimed = super::try_claim_for_clear(segment);
        if claimed && segment.ref_count_seqcst() == 0 {
            segment.cas_metadata(State::Locked, State::Reserved, None, None);
            self.pool.release(segment_id);
            return true;
        }

        // Either the claim was lost (someone else owns the segment) or readers
        // are still holding it. Nothing was cleared either way; hand the
        // segment to whoever drops the last reference.
        let held = if claimed {
            State::Locked
        } else {
            State::Draining
        };
        super::condemn_and_reclaim(segment, held)
    }

    /// Emergency eviction: find any Sealed segment with ref_count == 0 and evict it.
    ///
    /// This is called when the policy-selected segment was deferred due to active readers.
    /// Scans the pool for an alternative segment that can be freed immediately.
    ///
    /// Plain `ref_count()` on purpose. This scan publishes no state transition
    /// of its own, so there is nothing for the load to be ordered against --
    /// it only picks a candidate. The exclusive claim happens downstream, in
    /// `try_remove`'s `Sealed -> Draining` CAS and `evict_segment`'s claim,
    /// which is where the Dekker pair actually lives. A stale answer here
    /// costs at most one wasted candidate.
    fn emergency_evict<H: Hashtable>(&self, hashtable: &H) -> bool {
        let num_segments = self.pool.segment_count();
        for i in 0..num_segments {
            if let Some(segment) = self.pool.get(i as u32)
                && segment.state() == State::Sealed
                && segment.ref_count() == 0
            {
                // Try to remove this specific segment from the chain
                if self.chain.try_remove(i as u32, &self.pool).is_ok() {
                    self.process_evicted_segment(i as u32, hashtable);
                    return true;
                }
            }
        }
        false
    }

    /// Evict a detached segment, unlinking items whose fate is `Demote`.
    /// See [`Self::evict_segment`].
    fn process_evicted_segment<H: Hashtable>(&self, segment_id: u32, hashtable: &H) -> bool {
        self.evict_segment(segment_id, hashtable, None::<super::NoDemoter>)
    }

    /// Evict a detached segment, passing items whose fate is `Demote` to
    /// `demoter`. See [`Self::evict_segment`].
    fn process_evicted_segment_with_demoter<H, F>(
        &self,
        segment_id: u32,
        hashtable: &H,
        demoter: F,
    ) -> bool
    where
        H: Hashtable,
        F: FnMut(&[u8], &[u8], &[u8], Duration, Location),
    {
        self.evict_segment(segment_id, hashtable, Some(demoter))
    }
}

/// Helper struct for verifying keys in segments
#[cfg(all(test, not(feature = "loom")))]
struct SinglePoolVerifier<'a> {
    pool: &'a MemoryPool,
}

#[cfg(all(test, not(feature = "loom")))]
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

impl Layer for FifoLayer {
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
        self.write_item_pinned(key, value, optional, ttl)
            .map(|(location, _pin)| location)
    }

    fn write_item_pinned(
        &self,
        key: &[u8],
        value: &[u8],
        optional: &[u8],
        ttl: Duration,
    ) -> CacheResult<(ItemLocation, Option<crate::cache_trait::ValueRef>)> {
        // Validate inputs
        if key.is_empty() {
            return Err(CacheError::EmptyKey);
        }
        if key.len() > TtlHeader::MAX_KEY_LEN {
            return Err(CacheError::KeyTooLong);
        }
        if optional.len() > TtlHeader::MAX_OPTIONAL_LEN {
            return Err(CacheError::OptionalTooLong);
        }
        self.check_item_fits(key.len(), value.len(), optional.len())?;

        // Try to append to current write segment
        loop {
            let segment_id = self.get_or_allocate_write_segment()?;
            #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
            crate::segment::interpose::fire(crate::segment::interpose::WRITE_BEFORE_APPEND);

            if let Some(segment) = self.pool.get(segment_id) {
                // Pinned, then appended. Without the pin, a writer stalled
                // here can reserve space in a segment eviction has freed and
                // copy its item in after the segment is reused, overwriting
                // the new incarnation's items.
                // `try_pin_for_append` admits only a `Live` segment, and
                // eviction condemns a pinned segment instead of freeing it,
                // so the append's bytes stay this incarnation's.
                if segment.try_pin_for_append() {
                    // Calculate expiration
                    let expire_at = crate::clock::deadline(Self::now_secs(), ttl);

                    // Try to append with per-item TTL
                    if let Some(offset) =
                        segment.append_item_with_ttl(key, value, optional, expire_at)
                    {
                        let location = ItemLocation::new(
                            self.pool.layout(),
                            self.pool.pool_id(),
                            segment_id,
                            segment.incarnation(),
                            offset,
                        );
                        // Kept, not released: until the caller publishes the
                        // location, an eviction of this segment condemns it
                        // instead of freeing it. The caller then sees the
                        // state change and writes the item again. Without the
                        // pin the segment could be reused, and after 64 reuses
                        // its 6-bit incarnation matches again and the item is
                        // lost.
                        // SAFETY: `append_item_with_ttl` returned `offset`,
                        // so it lies in this segment; the pin taken above is
                        // handed over.
                        let pin = unsafe {
                            let item = segment.data_ptr().add(offset as usize);
                            segment.value_ref_for_append(item, 0)
                        };
                        return Ok((location, Some(pin)));
                    }

                    // Segment is full, need to allocate a new one
                    segment.unpin_for_append();
                } else {
                    // Sealed or freed since `get_or_allocate_write_segment`
                    // saw it: re-check the tail, which allocates only if no
                    // writable tail exists, so a refused pin cannot pile up
                    // segments.
                    continue;
                }
            }

            // Allocate a new segment
            self.allocate_segment()?;
        }
    }

    fn check_item_fits(
        &self,
        key_len: usize,
        value_len: usize,
        optional_len: usize,
    ) -> CacheResult<()> {
        // Every segment of this layer stores per-item TTL headers.
        super::check_item_fits(
            self.pool.get(0),
            TtlHeader::SIZE,
            key_len,
            value_len,
            optional_len,
        )
    }

    fn get_item(&self, location: ItemLocation, key: &[u8]) -> Option<Self::Guard<'_>> {
        // Verify pool ID matches
        if location.pool_id() != self.pool.pool_id() {
            return None;
        }

        let (_, segment_id, incarnation, offset) = location.unpack(self.pool.layout());
        let segment = self.pool.get(segment_id)?;

        // Check segment state. Condemned is excluded: the hashtable entries are
        // already gone, so this location is stale and the answer is a miss (#127).
        let state = segment.state();
        if !state.is_readable() || state.is_condemned() {
            return None;
        }

        #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
        crate::segment::interpose::fire(crate::segment::interpose::GET_BEFORE_PIN);

        // Pin the location's incarnation, then check the key, deletion and
        // expiry under the pin. Checking the key first left a window in which
        // the segment could be evicted and reused, and the guard then served
        // the next incarnation's bytes at `offset` (CRUCIBLE-129).
        segment.get_item_at(offset, key, incarnation).ok()
    }

    fn mark_deleted(&self, location: ItemLocation) {
        if location.pool_id() != self.pool.pool_id() {
            return;
        }

        let (_, segment_id, incarnation, offset) = location.unpack(self.pool.layout());
        let Some(segment) = self.pool.get(segment_id) else {
            return;
        };
        super::mark_if_current(segment, incarnation, || {
            if let Some(data) = segment.header_ptr(offset, TtlHeader::SIZE)
                && let Some(header) = unsafe { TtlHeader::try_from_ptr(data) }
            {
                let key_start = offset as usize + TtlHeader::SIZE + header.optional_len() as usize;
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

        let (_, segment_id, incarnation, offset) = location.unpack(self.pool.layout());
        let segment = self.pool.get(segment_id)?;
        let now = Self::now_secs();
        super::read_if_current(segment, incarnation, || segment.item_ttl(offset, now))
    }

    fn item_expiry(&self, location: ItemLocation) -> Option<crate::KeyExpiry> {
        if location.pool_id() != self.pool.pool_id() {
            return None;
        }

        let (_, segment_id, incarnation, offset) = location.unpack(self.pool.layout());
        let segment = self.pool.get(segment_id)?;
        super::read_if_current(segment, incarnation, || {
            segment.item_expiry(offset, Self::now_secs())
        })
    }

    fn evict<H: Hashtable>(&self, hashtable: &H) -> bool {
        // Try to pop head segment from chain
        match self.chain.pop(&self.pool) {
            Ok(segment_id) => {
                // Process items in the evicted segment
                self.process_evicted_segment(segment_id, hashtable);
                true
            }
            Err(_) => false,
        }
    }

    fn evict_with_demoter<H, F>(&self, hashtable: &H, demoter: F) -> bool
    where
        H: Hashtable,
        F: FnMut(&[u8], &[u8], &[u8], Duration, Location),
    {
        // Try to pop head segment from chain
        match self.chain.pop(&self.pool) {
            Ok(segment_id) => {
                // Process items with demoter callback
                self.process_evicted_segment_with_demoter(segment_id, hashtable, demoter);
                true
            }
            Err(_) => false,
        }
    }

    fn expire<H: Hashtable>(&self, _hashtable: &H) -> usize {
        // FIFO layer uses per-item TTL, so segment-level expiration
        // doesn't apply. Items are checked on read.
        // We could scan for fully-expired segments here.
        0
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
        // Validate inputs
        if key.is_empty() {
            return Err(CacheError::EmptyKey);
        }
        if key.len() > TtlHeader::MAX_KEY_LEN {
            return Err(CacheError::KeyTooLong);
        }
        if optional.len() > TtlHeader::MAX_OPTIONAL_LEN {
            return Err(CacheError::OptionalTooLong);
        }
        self.check_item_fits(key.len(), value_len, optional.len())?;

        // Try to reserve space in current write segment
        loop {
            let segment_id = self.get_or_allocate_write_segment()?;

            if let Some(segment) = self.pool.get(segment_id) {
                // Pin before reserving: the writer holds the space across
                // several receives, and the pin keeps the segment from being
                // freed and reused underneath it.
                if !segment.try_pin_for_append() {
                    // Sealed since `get_or_allocate_write_segment` saw it.
                    continue;
                }

                // Counted after the pin, so of two writers racing for the last
                // segments at least one sees the other's pin, and they cannot
                // both take them.
                // Spares are never pinned and `reserve` never hands one out,
                // so the scan must find that many more unpinned segments.
                let spares = self.pool.spare_capacity() as usize;
                if !self.has_unpinned_segments(MIN_UNPINNED_SEGMENTS + spares) {
                    segment.unpin_for_append();
                    return Err(CacheError::Unsupported);
                }

                // Calculate expiration
                let expire_at = crate::clock::deadline(Self::now_secs(), ttl);

                // Try to reserve space for the item
                let reserved = (segment.append_pins_seqcst() <= MAX_APPEND_PINS)
                    .then(|| segment.begin_append_with_ttl(key, value_len, optional, expire_at))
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
                    let pin = unsafe { segment.value_ref_for_append(value_ptr, value_len) };
                    return Ok((location, value_ptr, item_size, pin));
                }

                // Segment is full, need to allocate a new one
                segment.unpin_for_append();
            }

            // Allocate a new segment
            self.allocate_segment()?;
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

        let (_, segment_id, _, offset) = location.unpack(self.pool.layout());
        if let Some(segment) = self.pool.get(segment_id) {
            segment.mark_deleted_at_offset(offset);
        }
    }

    fn mark_deleted_and_compact<H: Hashtable>(
        &self,
        location: ItemLocation,
        _hashtable: &H,
    ) -> bool {
        // FIFO layer doesn't do compaction - just mark deleted
        self.mark_deleted(location);
        // The admission queue has no compaction path: it is FIFO-organised, so pairing neighbours would reorder the queue it exists to preserve.
        false
    }

    fn mark_deleted_and_free_empty(&self, location: ItemLocation) {
        // Same reason: this layer reclaims by evicting whole segments in
        // order, so there is no partial reclamation to do here.
        self.mark_deleted(location);
    }
}

/// Result of a non-blocking eviction attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvictResult {
    /// Segment was freed immediately (ref_count was 0).
    Freed,
    /// Segment was deferred (ref_count > 0, transitioned to AwaitingRelease).
    Deferred,
    /// No segment could be evicted at all.
    NoCandidate,
}

/// Non-blocking eviction methods for FifoLayer.
impl FifoLayer {
    /// Try to evict without blocking on ref_count.
    ///
    /// Returns `EvictResult::Freed` if a segment was freed,
    /// `EvictResult::Deferred` if the segment was condemned but not yet freed,
    /// `EvictResult::NoCandidate` if no segment could be evicted.
    pub fn evict_nonblocking<H: Hashtable>(&self, hashtable: &H) -> EvictResult {
        match self.chain.pop(&self.pool) {
            Ok(segment_id) => {
                if self.process_evicted_segment(segment_id, hashtable) {
                    EvictResult::Freed
                } else {
                    EvictResult::Deferred
                }
            }
            Err(_) => EvictResult::NoCandidate,
        }
    }

    /// Try to evict without blocking, with demotion callback.
    pub fn evict_nonblocking_with_demoter<H, F>(&self, hashtable: &H, demoter: F) -> EvictResult
    where
        H: Hashtable,
        F: FnMut(&[u8], &[u8], &[u8], Duration, Location),
    {
        match self.chain.pop(&self.pool) {
            Ok(segment_id) => {
                if self.process_evicted_segment_with_demoter(segment_id, hashtable, demoter) {
                    EvictResult::Freed
                } else {
                    EvictResult::Deferred
                }
            }
            Err(_) => EvictResult::NoCandidate,
        }
    }

    /// Emergency eviction: find any Sealed segment with ref_count == 0.
    pub fn try_emergency_evict<H: Hashtable>(&self, hashtable: &H) -> bool {
        self.emergency_evict(hashtable)
    }
}

/// Builder for [`FifoLayer`].
pub struct FifoLayerBuilder {
    layer_id: u8,
    config: LayerConfig,
    pool_id: u8,
    segment_size: usize,
    heap_size: usize,
    numa_node: Option<u32>,
    hugepage_size: crate::hugepage::HugepageSize,
    spare_capacity: Option<u32>,
}

impl FifoLayerBuilder {
    /// Create a new builder with default values.
    pub fn new() -> Self {
        Self {
            layer_id: 0,
            config: LayerConfig::new().with_ghosts(true),
            pool_id: 0,
            segment_size: 1024 * 1024,   // 1MB
            heap_size: 64 * 1024 * 1024, // 64MB
            numa_node: None,
            hugepage_size: crate::hugepage::HugepageSize::None,
            spare_capacity: None, // None: no spares; see `build`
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

    /// Set the total heap size in bytes.
    pub fn heap_size(mut self, size: usize) -> Self {
        self.heap_size = size;
        self
    }

    /// Set the NUMA node to bind memory to (Linux only).
    pub fn numa_node(mut self, node: u32) -> Self {
        self.numa_node = Some(node);
        self
    }

    /// Set the hugepage size preference.
    pub fn hugepage_size(mut self, size: crate::hugepage::HugepageSize) -> Self {
        self.hugepage_size = size;
        self
    }

    /// Set the spare capacity (segments reserved for compaction).
    ///
    /// Default 0: this layer never compacts, and a spare is a segment normal
    /// allocation cannot use.
    pub fn spare_capacity(mut self, capacity: u32) -> Self {
        self.spare_capacity = Some(capacity);
        self
    }

    /// Build the FIFO layer.
    pub fn build(self) -> Result<FifoLayer, std::io::Error> {
        let mut builder = MemoryPoolBuilder::new(self.pool_id)
            .per_item_ttl(true) // FIFO layer uses per-item TTL
            .segment_size(self.segment_size)
            .heap_size(self.heap_size)
            .hugepage_size(self.hugepage_size);

        if let Some(node) = self.numa_node {
            builder = builder.numa_node(node);
        }

        // No spares unless asked for: only compaction draws on the spare
        // queue, this layer never compacts, and `MemoryPool::reserve` does
        // not use it, so a spare here is a segment no write can use.
        builder = builder.spare_capacity(self.spare_capacity.unwrap_or(0));

        let pool = builder.build()?;

        Ok(FifoLayer {
            layer_id: self.layer_id,
            config: self.config,
            pool,
            chain: FifoChain::new(),
        })
    }
}

impl Default for FifoLayerBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::*;
    use crate::item::ItemGuard;

    fn create_test_layer() -> FifoLayer {
        FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024) // 64KB
            .heap_size(640 * 1024) // 640KB = 10 segments
            .config(LayerConfig::new().with_ghosts(true))
            .spare_capacity(0) // No spare for tests
            .build()
            .expect("Failed to create test layer")
    }

    /// The frequency the eviction sweep reads, and the fate it picks from it.
    ///
    /// The sweep reads each item's frequency with `get_item_frequency`, which
    /// matches the hashtable entry by location (#140). A lookup by key finds
    /// the key's current entry, which after an overwrite is a newer copy, so
    /// the sweep would decide the old copy's fate from the new copy's
    /// frequency.
    ///
    /// These tests do not use `segment::interpose`, but they are gated the
    /// same way as the module that does: they run a whole eviction pass over a
    /// real pool, which is not a model the checkers should be asked to
    /// explore.
    #[cfg(all(not(feature = "loom"), not(feature = "shuttle")))]
    mod eviction_frequency {
        use super::*;
        use crate::hashtable_impl::MultiChoiceHashtable;

        /// The demotion threshold these tests configure their layer with.
        pub(super) const DEMOTION_THRESHOLD: u8 = 4;

        /// The single key each test stages. One item per hashtable is
        /// deliberate: `get_ghost_frequency` matches on the 12-bit tag alone,
        /// so a second key in the table could answer for the first.
        pub(super) const KEY: &[u8] = b"solo";

        /// A layer wired to a tier *below* it.
        ///
        /// This is what makes the frequency observable at all.
        /// `determine_item_fate` reaches its frequency comparison only when
        /// `next_layer.is_some()`; without it every frequency produces the
        /// same fate and a test proves nothing. `set_next_layer` is the same
        /// call `TieredCacheBuilder::build` makes for any layer with a tier
        /// below it.
        pub(super) fn create_demoting_test_layer() -> FifoLayer {
            let mut layer = FifoLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(64 * 1024)
                .heap_size(640 * 1024)
                .config(
                    LayerConfig::new()
                        .with_ghosts(true)
                        .with_demotion_threshold(DEMOTION_THRESHOLD),
                )
                .spare_capacity(0)
                .build()
                .expect("Failed to create test layer");
            layer.set_next_layer(1);
            assert!(
                layer.config.next_layer.is_some(),
                "without a next layer `determine_item_fate` ignores the \
                 frequency and this test proves nothing"
            );
            layer
        }

        /// One item, warmed with `reads` hits, in a segment already unlinked
        /// into `Draining` -- which is the state the evictor hands
        /// `evict_segment`.
        pub(super) struct Staged {
            pub(super) hashtable: MultiChoiceHashtable,
            /// The frequency the hashtable holds for the item going in.
            pub(super) freq: u8,
            /// Where the item sits, which is what both fate arms match on.
            pub(super) location: ItemLocation,
            pub(super) segment_id: u32,
        }

        pub(super) fn stage_one_item(layer: &FifoLayer, reads: usize) -> Staged {
            let hashtable = MultiChoiceHashtable::new(10);
            let verifier = SinglePoolVerifier { pool: layer.pool() };

            let location = layer
                .write_item(KEY, b"value", b"", Duration::from_secs(3600))
                .expect("write");
            let _ = hashtable
                .insert(KEY, location.to_location(), &verifier)
                .expect("insert");

            // The warming reads go through the verifier, which is fine here --
            // the segment is still `Live`, so `admits_verify_reader` allows it.
            for _ in 0..reads {
                assert!(
                    hashtable.lookup(KEY, &verifier).is_some(),
                    "the warming read must hit, or no frequency accrues"
                );
            }
            let freq = hashtable
                .get_item_frequency(KEY, location.to_location())
                .expect("the item must be indexed before eviction");

            let segment_id = location.segment_id(layer.pool().layout());
            let segment = layer.pool().get(segment_id).expect("segment");
            let state = segment.state();
            assert!(
                segment.cas_metadata(state, State::Draining, None, None),
                "the evictor hands these paths a segment already in `Draining`"
            );

            Staged {
                hashtable,
                freq,
                location,
                segment_id,
            }
        }

        /// A hot item must be *removed* by the non-demoting path, not ghosted.
        #[test]
        fn eviction_demotes_an_item_over_the_threshold() {
            let layer = create_demoting_test_layer();
            let staged = stage_one_item(&layer, DEMOTION_THRESHOLD as usize + 2);
            assert!(
                staged.freq >= DEMOTION_THRESHOLD,
                "the warming reads must carry the item past the threshold for \
                 this to test the demote arm, got {}",
                staged.freq
            );

            layer.process_evicted_segment(staged.segment_id, &staged.hashtable);

            assert!(
                staged
                    .hashtable
                    .get_item_frequency(KEY, staged.location.to_location())
                    .is_none(),
                "the item must not still be indexed as live at a segment that \
                 has been recycled"
            );
            assert_eq!(
                staged.hashtable.get_ghost_frequency(KEY),
                None,
                "a hot item was ghosted instead of demoted"
            );
        }

        /// The control: a cold item must still be ghosted.
        ///
        /// Without this the test above passes for any "fix" that reports every
        /// item as hot -- including replacing the lookup with a constant 255.
        #[test]
        fn eviction_ghosts_an_item_under_the_threshold() {
            let layer = create_demoting_test_layer();
            let staged = stage_one_item(&layer, 0);
            assert!(
                staged.freq < DEMOTION_THRESHOLD,
                "an unread item must sit below the threshold for this to test \
                 the ghost arm, got {}",
                staged.freq
            );

            layer.process_evicted_segment(staged.segment_id, &staged.hashtable);

            assert!(
                staged
                    .hashtable
                    .get_item_frequency(KEY, staged.location.to_location())
                    .is_none(),
                "the item must not still be indexed as live at a segment that \
                 has been recycled"
            );
            assert_eq!(
                staged.hashtable.get_ghost_frequency(KEY),
                Some(staged.freq),
                "a cold item must become a ghost, carrying its frequency with it"
            );
        }

        /// The demoting twin: `ItemFate::Demote` is the only arm that invokes
        /// the callback.
        #[test]
        fn demoting_eviction_hands_a_hot_item_to_the_demoter() {
            let layer = create_demoting_test_layer();
            let staged = stage_one_item(&layer, DEMOTION_THRESHOLD as usize + 2);
            assert!(
                staged.freq >= DEMOTION_THRESHOLD,
                "the warming reads must carry the item past the threshold for \
                 this to test the demote arm, got {}",
                staged.freq
            );

            let mut demoted: Vec<Vec<u8>> = Vec::new();
            layer.process_evicted_segment_with_demoter(
                staged.segment_id,
                &staged.hashtable,
                |key, _value, _optional, _ttl, _location| demoted.push(key.to_vec()),
            );

            assert_eq!(
                demoted,
                vec![KEY.to_vec()],
                "a hot item was not handed to the demoter"
            );
        }

        /// The control for the demoting twin: a cold item must be ghosted and
        /// the callback must not fire for it.
        #[test]
        fn demoting_eviction_ghosts_a_cold_item() {
            let layer = create_demoting_test_layer();
            let staged = stage_one_item(&layer, 0);
            assert!(
                staged.freq < DEMOTION_THRESHOLD,
                "an unread item must sit below the threshold for this to test \
                 the ghost arm, got {}",
                staged.freq
            );

            let mut demoted: Vec<Vec<u8>> = Vec::new();
            layer.process_evicted_segment_with_demoter(
                staged.segment_id,
                &staged.hashtable,
                |key, _value, _optional, _ttl, _location| demoted.push(key.to_vec()),
            );

            assert!(
                demoted.is_empty(),
                "a cold item must not be demoted, got {demoted:?}"
            );
            assert_eq!(
                staged.hashtable.get_ghost_frequency(KEY),
                Some(staged.freq),
                "a cold item must become a ghost, carrying its frequency with it"
            );
        }

        /// An old copy of a key that has since been overwritten is not
        /// demoted, however hot the key is; the current copy is.
        ///
        /// Both copies sit in the evicted segment. Red proof: read the
        /// frequency by key, `hashtable.get_frequency(key, &verifier)`, in
        /// `evict_segment`. The key's current entry carries the key's
        /// frequency, so the old copy is handed to the demoter too.
        #[test]
        fn demoting_eviction_skips_an_overwritten_copy() {
            let layer = create_demoting_test_layer();
            let hashtable = MultiChoiceHashtable::new(10);
            let verifier = SinglePoolVerifier { pool: layer.pool() };
            let ttl = Duration::from_secs(3600);

            let old = layer.write_item(KEY, b"old", b"", ttl).expect("write");
            let _ = hashtable
                .insert(KEY, old.to_location(), &verifier)
                .expect("insert");
            for _ in 0..DEMOTION_THRESHOLD as usize + 2 {
                assert!(hashtable.lookup(KEY, &verifier).is_some());
            }
            let newer = layer.write_item(KEY, b"newer", b"", ttl).expect("write");
            let _ = hashtable
                .insert(KEY, newer.to_location(), &verifier)
                .expect("overwrite");

            let segment_id = old.segment_id(layer.pool().layout());
            assert_eq!(segment_id, newer.segment_id(layer.pool().layout()));
            let segment = layer.pool().get(segment_id).expect("segment");
            let state = segment.state();
            assert!(segment.cas_metadata(state, State::Draining, None, None));

            let mut demoted: Vec<Vec<u8>> = Vec::new();
            layer.process_evicted_segment_with_demoter(
                segment_id,
                &hashtable,
                |_key, value, _optional, _ttl, _location| demoted.push(value.to_vec()),
            );

            assert_eq!(
                demoted,
                vec![b"newer".to_vec()],
                "only the current copy may be demoted"
            );
        }
    }

    /// An eviction handed a segment another thread has claimed must leave it
    /// alone.
    ///
    /// Unreachable in production today -- every caller is gated on a
    /// `Sealed -> Draining` CAS that admits exactly one thread -- so this
    /// drives the path directly. The hazards it pins: sweeping the other
    /// thread's segment demotes or unlinks its items a second time, and
    /// (#142) the tail's `Locked -> Reserved` CAS *succeeds* for a loser,
    /// because the winner is what put the segment in `Locked`, so a loser
    /// that carries on returns the winner's segment to the pool mid-clear.
    #[cfg(all(not(feature = "loom"), not(feature = "shuttle")))]
    mod lost_claim {
        use super::eviction_frequency::*;
        use super::*;

        /// Red proof: drop the `Draining` check at the top of
        /// `evict_segment` and this fails: the sweep unlinks the item.
        #[test]
        fn an_eviction_handed_a_claimed_segment_touches_nothing() {
            let layer = create_demoting_test_layer();
            let staged = stage_one_item(&layer, 0);

            let segment = layer.pool().get(staged.segment_id).expect("segment");

            // Stand in for the thread that won: it holds `Locked` and is
            // partway through clearing.
            assert!(
                segment.cas_metadata(State::Draining, State::Locked, None, None),
                "the winner takes the claim"
            );
            let free_before = layer.pool().free_count();

            layer.process_evicted_segment(staged.segment_id, &staged.hashtable);

            assert_eq!(
                segment.state(),
                State::Locked,
                "the loser must not advance the winner's segment out of `Locked`"
            );
            assert_eq!(
                staged
                    .hashtable
                    .get_item_frequency(KEY, staged.location.to_location()),
                Some(staged.freq),
                "the loser must not sweep the winner's items"
            );
            assert_eq!(
                layer.pool().free_count(),
                free_before,
                "the loser must not return the winner's segment to the pool"
            );
        }

        /// The demoting twin: with the `Draining` check gone, the sweep
        /// hands the item to the demoter.
        #[test]
        fn a_demoting_eviction_handed_a_claimed_segment_touches_nothing() {
            let layer = create_demoting_test_layer();
            let staged = stage_one_item(&layer, DEMOTION_THRESHOLD as usize + 2);

            let segment = layer.pool().get(staged.segment_id).expect("segment");
            assert!(
                segment.cas_metadata(State::Draining, State::Locked, None, None),
                "the winner takes the claim"
            );
            let free_before = layer.pool().free_count();

            let mut demoted = 0usize;
            layer.process_evicted_segment_with_demoter(
                staged.segment_id,
                &staged.hashtable,
                |_, _, _, _, _| demoted += 1,
            );

            assert_eq!(
                segment.state(),
                State::Locked,
                "the loser must not advance the winner's segment out of `Locked`"
            );
            assert_eq!(
                layer.pool().free_count(),
                free_before,
                "the loser must not return the winner's segment to the pool"
            );
            assert_eq!(demoted, 0, "a lost claim demotes nothing");
        }
    }

    /// Tests that drive a race by hand through `segment::interpose`.
    ///
    /// Gated off under the model checkers for the same reason the hook itself
    /// is: a `std` thread-local inside a loom or shuttle execution is state
    /// the checker cannot see.
    #[cfg(all(not(feature = "loom"), not(feature = "shuttle")))]
    mod interposed {
        use super::*;
        use crate::hashtable_impl::MultiChoiceHashtable;
        use crate::segment::interpose;

        // ---- claim before count, and the deferral tail (#133 / #134) --------

        /// A `FifoLayer` holding `count` items keyed `k{i:03}`, all registered in
        /// the returned hashtable.
        fn filled_layer(count: usize, value_len: usize) -> (FifoLayer, MultiChoiceHashtable) {
            let layer = create_test_layer();
            let hashtable = MultiChoiceHashtable::new(10);
            let value = vec![b'v'; value_len];
            for i in 0..count {
                let key = format!("k{i:03}");
                let loc = layer
                    .write_item(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                    .expect("write");
                let verifier = SinglePoolVerifier { pool: layer.pool() };
                let _ = hashtable.insert(key.as_bytes(), loc.to_location(), &verifier);
            }
            (layer, hashtable)
        }

        /// The recycle must be gated on a count read *after* the exclusive claim,
        /// never before it (#133).
        ///
        /// The reader here arrives at the one instant that separates the two
        /// orders: after the evictor has decided to claim, before the claim is
        /// published. The segment is still `Draining`, which admits a key-verify
        /// reader on purpose, so the pin succeeds -- and a count read taken
        /// *earlier* cannot see it.
        ///
        /// Claim first, and the count that follows does see the pin, so the
        /// evictor defers. Count first, and the evictor believes the segment is
        /// unreferenced, takes `Locked`, and recycles it while the reader is
        /// inside `verify_key_at_offset`.
        ///
        /// Red proof: swap the two lines in
        /// `evict_segment` to
        ///
        /// ```ignore
        /// let unpinned = segment.ref_count_seqcst() == 0;
        /// let claimed = super::try_claim_for_clear(segment);
        /// if claimed && unpinned {
        /// ```
        ///
        /// and the segment is recycled out from under the pin.
        #[test]
        fn eviction_does_not_recycle_a_segment_pinned_while_it_was_claiming() {
            let (layer, hashtable) = filled_layer(24, 4096);
            assert!(
                layer.chain.segment_count() > 1,
                "the fill must chain more than one segment, or there is nothing to evict"
            );
            let head = layer.chain.head().expect("a chain head to evict");

            let pinned = std::rc::Rc::new(std::cell::Cell::new(false));
            {
                let flag = std::rc::Rc::clone(&pinned);
                let pool_ptr: *const MemoryPool = layer.pool();
                let _hook = interpose::install(Box::new(move |phase| {
                    if phase == interpose::CLAIM_BEFORE_CAS && !flag.get() {
                        // SAFETY: `layer` outlives the hook guard, which is
                        // dropped at the end of this block.
                        let seg = unsafe { &*pool_ptr }.get(head).expect("head segment");
                        assert_eq!(
                            seg.state(),
                            State::Draining,
                            "the claim window is entered with the segment still Draining"
                        );
                        assert!(
                            seg.try_acquire_read(),
                            "Draining admits a key-verify reader -- that is the whole \
                             reason it is not an exclusive claim"
                        );
                        flag.set(true);
                    }
                }));

                let _ = layer.evict_nonblocking(&hashtable);
            }

            assert!(pinned.get(), "the hook must have run");

            let seg = layer.pool().get(head).expect("head segment");
            assert_eq!(seg.ref_count(), 1, "the reader is still pinned");
            assert_ne!(
                seg.state(),
                State::Reserved,
                "the evictor recycled a segment while a reader was pinned -- its count was \
                 read before the claim, so the reader's arrival was invisible (#133)"
            );
            assert_ne!(
                seg.state(),
                State::Free,
                "the evictor published a pinned segment on the free queue (#133)"
            );
            assert_eq!(
                seg.state(),
                State::AwaitingRelease,
                "the evictor must defer to the last reference out instead"
            );

            // And the deferral completes when the reader leaves.
            seg.release_read();
            assert_eq!(seg.ref_count(), 0);
            assert_eq!(
                seg.state(),
                State::Free,
                "the last reference out owes the AwaitingRelease -> Free handoff"
            );
        }

        /// The same inversion on the demoting eviction path.
        ///
        /// `evict_nonblocking_with_demoter` is the path `TieredCache` uses for
        /// any layer with a `next_layer` -- the one that produces the disk
        /// tier's demotions. It reaches the count gate in `evict_segment`
        /// through `process_evicted_segment_with_demoter`.
        ///
        /// Red proof: swap the two lines in `evict_segment`.
        #[test]
        fn demoting_eviction_does_not_recycle_a_segment_pinned_while_it_was_claiming() {
            let (layer, hashtable) = filled_layer(24, 4096);
            assert!(layer.chain.segment_count() > 1, "need something to evict");
            let head = layer.chain.head().expect("head");

            let pinned = std::rc::Rc::new(std::cell::Cell::new(false));
            {
                let flag = std::rc::Rc::clone(&pinned);
                let pool_ptr: *const MemoryPool = layer.pool();
                let _hook = interpose::install(Box::new(move |phase| {
                    if phase == interpose::CLAIM_BEFORE_CAS && !flag.get() {
                        // SAFETY: `layer` outlives this hook guard.
                        let seg = unsafe { &*pool_ptr }.get(head).expect("head segment");
                        assert_eq!(seg.state(), State::Draining);
                        assert!(seg.try_acquire_read());
                        flag.set(true);
                    }
                }));

                let _ = layer.evict_nonblocking_with_demoter(&hashtable, |_, _, _, _, _| {});
            }

            assert!(pinned.get(), "the hook must have run");
            let seg = layer.pool().get(head).expect("head segment");
            assert_eq!(seg.ref_count(), 1, "the reader is still pinned");
            assert_eq!(
                seg.state(),
                State::AwaitingRelease,
                "the demoting evictor recycled a segment pinned during its claim (#133)"
            );
            seg.release_read();
            assert_eq!(seg.state(), State::Free);
        }

        // ---- a SET stalled between choosing its segment and copying (#105) --

        /// A GET that stalls after resolving its location, while the segment is
        /// evicted and reused, answers a miss -- not the bytes the segment's
        /// next incarnation holds at that offset (CRUCIBLE-129).
        ///
        /// The victim and its replacement have the same header shape at offset
        /// 0 of the same segment, so a guard built from the victim's header
        /// over the reused segment's bytes reads as a valid item: the
        /// replacement's value under the victim's key.
        #[test]
        fn a_get_stalled_before_its_pin_does_not_read_a_reused_segment() {
            use std::cell::Cell;
            use std::rc::Rc;

            const SEGMENT: usize = 64 * 1024;
            let ttl = Duration::from_secs(3600);
            let layer = FifoLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(2 * SEGMENT)
                .spare_capacity(0)
                .build()
                .expect("layer");
            let hashtable = MultiChoiceHashtable::new(10);

            // One item fills each segment exactly (8-byte keys, and
            // `TtlHeader::SIZE` is a multiple of 8).
            let full_len = SEGMENT - TtlHeader::SIZE - 8;
            let victim = layer
                .write_item(b"victim..", &vec![b'v'; full_len], b"", ttl)
                .expect("victim");
            layer
                .write_item(b"fill-b..", &vec![b'b'; full_len], b"", ttl)
                .expect("fill B");
            let layout = layer.pool().layout();
            let (_, victim_segment, _, victim_offset) = victim.unpack(layout);
            assert_eq!(victim_offset, 0);

            let reused = Rc::new(Cell::new(None));
            let guard = {
                let reused = Rc::clone(&reused);
                let layer_ptr: *const FifoLayer = &layer;
                let hashtable_ptr: *const MultiChoiceHashtable = &hashtable;
                let _hook = interpose::install(Box::new(move |phase| {
                    if phase != interpose::GET_BEFORE_PIN || reused.get().is_some() {
                        return;
                    }
                    // SAFETY: `layer` and `hashtable` outlive the hook guard.
                    let (layer, hashtable) = unsafe { (&*layer_ptr, &*hashtable_ptr) };
                    assert_eq!(
                        layer.evict_nonblocking(hashtable),
                        EvictResult::Freed,
                        "the victim's segment must be freed"
                    );
                    let location = layer
                        .write_item(b"other...", &vec![b'o'; full_len], b"", ttl)
                        .expect("reuse");
                    reused.set(Some(location));
                }));
                layer
                    .get_item(victim, b"victim..")
                    .map(|guard| guard.value().to_vec())
            };

            let reused = reused.get().expect("the hook must run");
            let (_, reused_segment, _, reused_offset) = reused.unpack(layout);
            assert_eq!(
                (reused_segment, reused_offset),
                (victim_segment, 0),
                "the replacement must land where the victim was; the test is vacuous"
            );
            if let Some(value) = guard {
                assert!(
                    value.iter().all(|&b| b == b'v'),
                    "a stale GET answered bytes of the reused segment (CRUCIBLE-129)"
                );
            }
            assert_eq!(layer.item_ttl(victim), None, "the TTL of another item");
            assert_eq!(
                layer.item_expiry(victim),
                None,
                "the expiry of another item"
            );
        }

        /// A writer stalled after choosing its write segment must not damage
        /// the items a reuse of that segment wrote.
        ///
        /// The hook plays the rest of the system against the stalled writer,
        /// in the order the reviewer of #94 reproduced:
        ///
        /// 1. at `WRITE_BEFORE_APPEND`, with the writer's segment chosen but
        ///    nothing pinned or reserved yet: seal that segment (by writing an
        ///    item too large for it, which pushes a new tail), then evict the
        ///    chain's two sealed segments, so the chosen segment is `Free` --
        ///    its `write_offset` keeps the old incarnation's value until
        ///    `try_reserve` resets it;
        /// 2. at `APPEND_AFTER_RESERVE`, with the stalled writer's space
        ///    reserved: reuse the freed segments -- one large item and a run
        ///    of small ones, whose offsets in the reused segment cover the
        ///    stalled reservation.
        ///
        /// Without the pin, the stall reserves space in the
        /// freed segment at its stale `write_offset` and the copy then lands
        /// in the middle of the new incarnation's items. Pinned, the
        /// `WRITE_BEFORE_APPEND` eviction makes `try_pin_for_append` refuse
        /// the freed segment, the writer re-chooses, and its reservation and
        /// copy stay in a segment that is still its own.
        ///
        /// Red proof: append without `try_pin_for_append` and return no pin,
        /// and one of the small items of the reused segment reads back as the
        /// stalled key's bytes.
        #[test]
        fn a_stalled_write_does_not_overwrite_a_reused_segments_items() {
            use std::cell::Cell;
            use std::cell::RefCell;
            use std::rc::Rc;

            const SEGMENT: usize = 64 * 1024;
            let ttl = Duration::from_secs(3600);
            let layer = FifoLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(3 * SEGMENT)
                .spare_capacity(0)
                .build()
                .expect("layer");
            let hashtable = MultiChoiceHashtable::new(10);

            // Segment A, filled exactly. Keys are 8 bytes and `TtlHeader::SIZE`
            // is a multiple of 8, so the item meets the capacity with no pad.
            let full_len = SEGMENT - TtlHeader::SIZE - 8;
            layer
                .write_item(b"fill-a..", &vec![b'a'; full_len], b"", ttl)
                .expect("fill A");

            // Segment B, the chain's tail and the stalled writer's choice,
            // with two items already in it so the stale offset is not zero.
            let small = vec![b's'; 1016];
            let first = layer
                .write_item(b"presmal0", &small, b"", ttl)
                .expect("presmal0");
            let second = layer
                .write_item(b"presmal1", &small, b"", ttl)
                .expect("presmal1");
            let layout = layer.pool().layout();
            assert_ne!(first.segment_id(layout), 0, "B is a second segment");
            assert_eq!(first.segment_id(layout), second.segment_id(layout));
            let stride = (second.unpack(layout).3 - first.unpack(layout).3) as usize;
            // Too large for what is left of B, so writing it pushes a new
            // tail C and seals B; small enough that one small item still fits
            // after it, so the fixed path's re-chosen writes have somewhere
            // to go without another allocation.
            let seal_len = SEGMENT - TtlHeader::SIZE - 8 - stride;

            let evicted = Rc::new(Cell::new(false));
            let reused = Rc::new(Cell::new(false));
            /// Each item written to the reused segments: key, value, location.
            type Written = Vec<(Vec<u8>, Vec<u8>, ItemLocation)>;
            let written: Rc<RefCell<Written>> = Rc::new(RefCell::new(Vec::new()));
            {
                let evicted = Rc::clone(&evicted);
                let reused = Rc::clone(&reused);
                let written = Rc::clone(&written);
                let layer_ptr: *const FifoLayer = &layer;
                let hashtable_ptr: *const MultiChoiceHashtable = &hashtable;
                let _hook = interpose::install(Box::new(move |phase| {
                    // SAFETY: `layer` and `hashtable` outlive the hook guard.
                    let layer = unsafe { &*layer_ptr };
                    let hashtable = unsafe { &*hashtable_ptr };
                    let record = |key: &[u8], value: &[u8]| {
                        let location = layer.write_item(key, value, b"", ttl).expect("hook write");
                        written
                            .borrow_mut()
                            .push((key.to_vec(), value.to_vec(), location));
                    };
                    if phase == interpose::WRITE_BEFORE_APPEND && !evicted.get() {
                        evicted.set(true);
                        record(b"seal-b..", &vec![b'c'; seal_len]);
                        assert_eq!(
                            layer.evict_nonblocking(hashtable),
                            EvictResult::Freed,
                            "A must be freed"
                        );
                        assert_eq!(
                            layer.evict_nonblocking(hashtable),
                            EvictResult::Freed,
                            "B, the stalled writer's segment, must be freed"
                        );
                    }
                    if phase == interpose::APPEND_AFTER_RESERVE && !reused.get() {
                        assert!(evicted.get(), "the reserve comes after the choice");
                        reused.set(true);
                        // Reuse both freed segments: the large item takes the
                        // first, the small ones then fill the second -- B --
                        // from offset 0 past the stalled reservation.
                        record(b"reuse-b.", &vec![b'r'; seal_len]);
                        for i in 0..6u8 {
                            record(format!("reuse-s{i}").as_bytes(), &vec![b'0' + i; 1016]);
                        }
                    }
                }));

                layer
                    .write_item(b"stalled.", &vec![b'X'; 512], b"", ttl)
                    .expect("the stalled write itself succeeds");
            }

            assert!(evicted.get(), "the eviction half of the hook must run");
            assert!(reused.get(), "the reuse half of the hook must run");

            // Every item of the reused incarnations must read back as
            // written: the stalled copy must not have landed among them.
            for (key, value, location) in written.borrow().iter() {
                let guard = layer.get_item(*location, key).unwrap_or_else(|| {
                    panic!(
                        "item {:?} of the reused segment was overwritten by \
                         the stalled SET (#105)",
                        String::from_utf8_lossy(key)
                    )
                });
                assert_eq!(guard.value(), &value[..], "value of {key:?}");
            }
        }

        /// The exclusive claim must refuse every class of fresh reader.
        ///
        /// This is what makes a post-claim count read final: `Draining` admits
        /// key-verify readers, so only `Locked` can carry the claim.
        #[test]
        fn the_clear_claim_refuses_every_fresh_reader() {
            let (layer, _hashtable) = filled_layer(4, 64);
            let head = layer.chain.head().expect("head");
            let seg = layer.pool().get(head).expect("segment");

            assert!(seg.cas_metadata(State::Live, State::Sealed, None, None));
            assert!(seg.cas_metadata(State::Sealed, State::Draining, None, None));
            assert!(
                seg.try_acquire_read(),
                "Draining admits the key-verify reader the demoter needs"
            );
            seg.release_read();

            assert!(crate::layer::try_claim_for_clear(seg), "the claim must win");
            assert_eq!(seg.state(), State::Locked);
            assert!(
                !seg.try_acquire_read(),
                "a claimed segment must admit no fresh key-verify reader -- otherwise the \
                 count read after the claim can still go stale"
            );
            assert!(
                seg.get_item(0, b"k000").is_err(),
                "nor a fresh guard reader"
            );
            assert_eq!(seg.ref_count(), 0, "a refused acquire leaks no reference");
        }

        /// The deferral tail must reclaim a segment whose last reader left during
        /// the condemn window, rather than stranding it.
        ///
        /// `AwaitingRelease` with `ref_count == 0` is a permanent leak: nothing
        /// sweeps it, and the reader that would have discharged the handoff saw a
        /// state that was not yet `AwaitingRelease` and declined.
        ///
        /// This is the one call a test can make directly, which is the point of
        /// hoisting the tail out of its four copies: on `main` the branch was only
        /// reachable through a race.
        ///
        /// Red proof: replace the second line of `layer::condemn_and_reclaim` with
        /// `false` -- the "delete the evictor's post-CAS race fix" mutation -- and
        /// the segment strands.
        #[test]
        fn condemn_and_reclaim_discharges_the_handoff_when_the_last_reader_already_left() {
            let (layer, _hashtable) = filled_layer(4, 64);
            let head = layer.chain.head().expect("head");
            let seg = layer.pool().get(head).expect("segment");

            assert!(seg.cas_metadata(State::Live, State::Sealed, None, None));
            assert!(seg.cas_metadata(State::Sealed, State::Draining, None, None));
            assert_eq!(seg.ref_count(), 0, "the reader has already gone");

            assert!(
                crate::layer::condemn_and_reclaim(seg, State::Draining),
                "with no reader left, the condemner itself owes the free"
            );
            assert_eq!(
                seg.state(),
                State::Free,
                "the segment stranded in AwaitingRelease with ref_count == 0 -- nothing \
                 sweeps that state, so this is a permanent leak of one segment"
            );
        }

        /// The same tail, entered from the `Locked` claim rather than `Draining`.
        ///
        /// #133's order makes this the common deferral: the evictor claims, finds
        /// readers, and hands the segment back from `Locked`. The transition must
        /// still publish `AwaitingRelease`, and must **not** advance the
        /// incarnation on the way -- the readers' pins are still good and nothing
        /// has been cleared, so the incarnation has not ended.
        ///
        /// Red proof: restore `cas_metadata`'s old bump rule
        /// (`state == Locked && new_state != Locked`).
        #[test]
        fn condemning_from_a_claim_does_not_end_the_incarnation() {
            let (layer, _hashtable) = filled_layer(4, 64);
            let head = layer.chain.head().expect("head");
            let seg = layer.pool().get(head).expect("segment");

            assert!(seg.cas_metadata(State::Live, State::Sealed, None, None));
            assert!(seg.cas_metadata(State::Sealed, State::Draining, None, None));
            assert!(seg.try_acquire_read(), "pin it before the claim");
            let incarnation = seg.incarnation();

            assert!(crate::layer::try_claim_for_clear(seg));
            assert!(
                !crate::layer::condemn_and_reclaim(seg, State::Locked),
                "a reader is still in, so the last reference out owes the free"
            );
            assert_eq!(seg.state(), State::AwaitingRelease);
            assert_eq!(
                seg.incarnation(),
                incarnation,
                "the deferral hands a claim back; it is not the end of the segment's life. \
                 Bumping here would make every location the still-pinned readers hold stop \
                 resolving, and would burn the 6-bit tag twice per lifetime"
            );

            seg.release_read();
            assert_eq!(seg.state(), State::Free);
            assert_ne!(
                seg.incarnation(),
                incarnation,
                "the incarnation ends at AwaitingRelease -> Free, exactly once"
            );
        }
    }

    /// A layer must accept writes again after `reset()`.
    ///
    /// `reset()` backs `TieredCache::reset`. Resetting the pool alone leaves the FIFO
    /// chain naming segments that are now `Free`, so `FifoChain::push` cannot
    /// link onto that stale tail -- and `allocate_segment` reports the failure
    /// as `OutOfMemory` even though every segment is free.
    #[test]
    fn test_layer_accepts_writes_after_reset() {
        let layer = create_test_layer();
        let ttl = Duration::from_secs(3600);
        let value = vec![b'v'; 4096];

        // Deep enough that the chain spans several segments, so the tail the
        // reset must clear is not also the head.
        for i in 0..48 {
            let key = format!("pre{i:03}");
            layer
                .write_item(key.as_bytes(), &value, b"", ttl)
                .expect("pre-reset write");
        }
        assert!(
            layer.chain.segment_count() > 1,
            "the fill must chain more than one segment for this to test the link"
        );

        layer.reset();

        assert_eq!(layer.chain.segment_count(), 0, "chain must be emptied");
        assert!(
            layer.chain.tail().is_none(),
            "tail must not name a free segment"
        );

        for i in 0..48 {
            let key = format!("post{i:03}");
            layer
                .write_item(key.as_bytes(), &value, b"", ttl)
                .unwrap_or_else(|e| panic!("write {i} after reset failed: {e:?}"));
        }
    }

    #[test]
    fn test_written_location_carries_the_segments_incarnation() {
        let layer = create_test_layer();
        let pool = layer.pool();

        // A fresh pool hands out incarnation 0, and a location stamped with a
        // hardcoded 0 would match that by accident. Cycle every segment through
        // a used incarnation first, so whichever one the layer picks for the
        // write carries a non-zero tag.
        let ids: Vec<u32> = (0..pool.segment_count())
            .map(|_| pool.reserve().expect("pool must have a free segment"))
            .collect();
        for &id in &ids {
            let segment = pool.get(id).expect("segment id came from the pool");
            assert!(segment.cas_metadata(State::Reserved, State::Locked, None, None));
            pool.release(id);
            assert_ne!(segment.incarnation(), 0, "leaving Locked must bump the tag");
        }

        let location = layer
            .write_item(b"key", b"value", b"", Duration::from_secs(3600))
            .expect("write must succeed");

        let (_, segment_id, incarnation, _) = location.unpack(pool.layout());
        assert_ne!(
            incarnation, 0,
            "the published tag must come from the segment, not a constant"
        );
        assert_eq!(
            incarnation,
            pool.get(segment_id).unwrap().incarnation(),
            "a location must carry the tag of the segment its item was written into"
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
        let layer = create_test_layer();
        let pool = layer.pool();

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

    #[test]
    fn test_layer_creation() {
        let layer = create_test_layer();
        assert_eq!(layer.layer_id(), 0);
        assert_eq!(layer.total_segment_count(), 10);
        assert_eq!(layer.free_segment_count(), 10);
    }

    #[test]
    fn test_write_and_get_item() {
        let layer = create_test_layer();

        let key = b"test_key";
        let value = b"test_value";
        let ttl = Duration::from_secs(3600);

        // Write item
        let location = layer.write_item(key, value, b"", ttl).unwrap();
        assert_eq!(location.pool_id(), 0);

        // Get item
        let guard = layer.get_item(location, key);
        assert!(guard.is_some());

        let guard = guard.unwrap();
        assert_eq!(guard.key(), key);
        assert_eq!(guard.value(), value);
    }

    #[test]
    fn test_empty_key_is_refused() {
        let layer = create_test_layer();
        let ttl = Duration::from_secs(60);

        let result = layer.write_item(b"", b"value", b"", ttl);
        assert!(matches!(result, Err(CacheError::EmptyKey)));
        let result = layer.begin_write_item(b"", 5, b"", ttl);
        assert!(matches!(result, Err(CacheError::EmptyKey)));
    }

    #[test]
    fn test_key_too_long() {
        let layer = create_test_layer();

        let key = vec![0u8; 256]; // 256 bytes, exceeds 255 limit
        let result = layer.write_item(&key, b"value", b"", Duration::from_secs(60));

        assert!(matches!(result, Err(CacheError::KeyTooLong)));
    }

    #[test]
    fn test_mark_deleted() {
        let layer = create_test_layer();

        let key = b"delete_me";
        let location = layer
            .write_item(key, b"value", b"", Duration::from_secs(3600))
            .unwrap();

        // Mark deleted
        layer.mark_deleted(location);

        // Item should still be retrievable but marked as deleted
        // (the header flag is set, but get_item doesn't check it)
    }

    #[test]
    fn test_used_segment_count() {
        let layer = create_test_layer();

        assert_eq!(layer.used_segment_count(), 0);

        // Write an item to allocate a segment
        layer
            .write_item(b"key", b"value", b"", Duration::from_secs(60))
            .unwrap();

        assert_eq!(layer.used_segment_count(), 1);
        assert_eq!(layer.free_segment_count(), 9);
    }

    #[test]
    fn test_builder_default() {
        let builder = FifoLayerBuilder::default();
        let layer = builder
            .segment_size(64 * 1024)
            .heap_size(128 * 1024)
            .build()
            .expect("Should build");
        assert_eq!(layer.layer_id(), 0); // Default layer_id
    }

    #[test]
    fn test_builder_custom_config() {
        let config = LayerConfig::new().with_ghosts(false);
        let layer = FifoLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .config(config)
            .segment_size(64 * 1024)
            .heap_size(128 * 1024)
            .spare_capacity(0) // No spare for tests
            .build()
            .expect("Should build");

        assert_eq!(layer.layer_id(), 1);
        assert!(!layer.config().create_ghosts);
    }

    #[test]
    fn test_get_item_wrong_pool_id() {
        let layer = create_test_layer();

        let key = b"test_key";
        let location = layer
            .write_item(key, b"value", b"", Duration::from_secs(3600))
            .unwrap();

        // Create a location with wrong pool_id (must be 0-3)
        // Same segment, same incarnation -- only the pool is wrong, which is
        // what this test is about.
        let layout = layer.pool().layout();
        let (_, segment_id, incarnation, offset) = location.unpack(layout);
        let wrong_location = ItemLocation::new(layout, 1, segment_id, incarnation, offset);

        let guard = layer.get_item(wrong_location, key);
        assert!(guard.is_none());
    }

    #[test]
    fn test_get_item_wrong_key() {
        let layer = create_test_layer();

        let key = b"correct_key";
        let wrong_key = b"wrong_key";
        let location = layer
            .write_item(key, b"value", b"", Duration::from_secs(3600))
            .unwrap();

        // Try to get with wrong key
        let guard = layer.get_item(location, wrong_key);
        assert!(guard.is_none());
    }

    #[test]
    fn test_item_ttl() {
        let layer = create_test_layer();

        let key = b"ttl_test";
        let ttl = Duration::from_secs(3600);
        let location = layer.write_item(key, b"value", b"", ttl).unwrap();

        // Item TTL should be approximately the requested TTL
        let remaining = layer.item_ttl(location);
        assert!(remaining.is_some());
        // Should be close to 3600 seconds
        let secs = remaining.unwrap().as_secs();
        assert!((3590..=3600).contains(&secs));
    }

    #[test]
    fn test_item_ttl_wrong_pool_id() {
        let layer = create_test_layer();

        let key = b"test_key";
        let location = layer
            .write_item(key, b"value", b"", Duration::from_secs(3600))
            .unwrap();

        // Pool_id must be 0-3, use 1 which is different from layer's pool_id of 0
        // Same segment, same incarnation -- only the pool is wrong, which is
        // what this test is about.
        let layout = layer.pool().layout();
        let (_, segment_id, incarnation, offset) = location.unpack(layout);
        let wrong_location = ItemLocation::new(layout, 1, segment_id, incarnation, offset);
        let ttl = layer.item_ttl(wrong_location);
        assert!(ttl.is_none());
    }

    #[test]
    fn test_mark_deleted_wrong_pool_id() {
        let layer = create_test_layer();

        let key = b"test_key";
        let location = layer
            .write_item(key, b"value", b"", Duration::from_secs(3600))
            .unwrap();

        // Pool_id must be 0-3, use 1 which is different from layer's pool_id of 0
        // Same segment, same incarnation -- only the pool is wrong, which is
        // what this test is about.
        let layout = layer.pool().layout();
        let (_, segment_id, incarnation, offset) = location.unpack(layout);
        let wrong_location = ItemLocation::new(layout, 1, segment_id, incarnation, offset);
        // Should not panic, just be a no-op
        layer.mark_deleted(wrong_location);
    }

    /// A segment whose size is not a multiple of the item alignment holds an
    /// item of at most its size rounded down.
    #[test]
    fn test_item_between_the_stride_and_the_capacity_is_refused() {
        let max = 64 * 1024;
        let layer = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(max + 7)
            .heap_size(10 * (max + 7))
            .spare_capacity(0)
            .build()
            .expect("Failed to create test layer");
        let free = layer.free_segment_count();
        let ttl = Duration::from_secs(60);
        let value = vec![b'v'; max - TtlHeader::SIZE];

        assert_eq!(
            layer.write_item(b"k", &value, b"", ttl),
            Err(CacheError::ItemTooLarge { size: max + 1, max })
        );
        assert_eq!(layer.free_segment_count(), free);
        assert!(layer.write_item(b"k", &value[1..], b"", ttl).is_ok());
    }

    #[test]
    fn test_optional_too_long() {
        let layer = create_test_layer();

        let ttl = Duration::from_secs(60);
        let result = layer.write_item(b"key", b"value", &[0; 64], ttl);
        assert!(matches!(result, Err(CacheError::OptionalTooLong)));
        let result = layer.begin_write_item(b"key", 5, &[0; 64], ttl);
        assert!(matches!(result, Err(CacheError::OptionalTooLong)));

        assert!(layer.write_item(b"key", b"value", &[0; 63], ttl).is_ok());
    }

    #[test]
    fn test_write_with_optional() {
        let layer = create_test_layer();

        let key = b"key_with_opt";
        let value = b"value";
        let optional = b"optional_data";
        let ttl = Duration::from_secs(3600);

        let location = layer.write_item(key, value, optional, ttl).unwrap();

        let guard = layer.get_item(location, key).unwrap();
        assert_eq!(guard.key(), key);
        assert_eq!(guard.value(), value);
        assert_eq!(guard.optional(), optional);
    }

    #[test]
    fn test_multiple_items_same_segment() {
        let layer = create_test_layer();
        let ttl = Duration::from_secs(60);

        let loc1 = layer.write_item(b"key1", b"value1", b"", ttl).unwrap();
        let loc2 = layer.write_item(b"key2", b"value2", b"", ttl).unwrap();
        let loc3 = layer.write_item(b"key3", b"value3", b"", ttl).unwrap();

        // All items should be in the same segment (FIFO chain)
        let layout = layer.pool().layout();
        assert_eq!(loc1.segment_id(layout), loc2.segment_id(layout));
        assert_eq!(loc2.segment_id(layout), loc3.segment_id(layout));

        // All items should be retrievable
        assert!(layer.get_item(loc1, b"key1").is_some());
        assert!(layer.get_item(loc2, b"key2").is_some());
        assert!(layer.get_item(loc3, b"key3").is_some());
    }

    #[test]
    fn test_pool_accessor() {
        let layer = create_test_layer();

        assert_eq!(layer.pool().pool_id(), 0);
        assert_eq!(layer.pool().segment_count(), 10);
    }

    #[test]
    fn test_config_accessor() {
        let layer = create_test_layer();
        assert!(layer.config().create_ghosts);
    }

    #[test]
    fn test_different_ttls() {
        let layer = create_test_layer();

        // Write items with different TTLs
        let loc1 = layer
            .write_item(b"key1", b"value1", b"", Duration::from_secs(60))
            .unwrap();
        let loc2 = layer
            .write_item(b"key2", b"value2", b"", Duration::from_secs(3600))
            .unwrap();

        // Both should be accessible
        assert!(layer.get_item(loc1, b"key1").is_some());
        assert!(layer.get_item(loc2, b"key2").is_some());

        // Check individual TTLs
        let ttl1 = layer.item_ttl(loc1).unwrap();
        let ttl2 = layer.item_ttl(loc2).unwrap();

        // TTLs should differ significantly
        assert!(ttl2.as_secs() > ttl1.as_secs() + 1000);
    }

    #[test]
    fn test_builder_static_method() {
        let layer = FifoLayer::builder()
            .layer_id(3)
            .pool_id(3)
            .segment_size(64 * 1024)
            .heap_size(128 * 1024)
            .build()
            .expect("Should build");

        assert_eq!(layer.layer_id(), 3);
    }

    #[test]
    fn test_evict_empty_layer() {
        use crate::hashtable_impl::MultiChoiceHashtable;

        let layer = create_test_layer();
        let hashtable = MultiChoiceHashtable::new(10);

        // Evict on empty layer should return false
        let evicted = layer.evict(&hashtable);
        assert!(!evicted);
    }

    #[test]
    fn test_expire_returns_zero() {
        use crate::hashtable_impl::MultiChoiceHashtable;

        let layer = create_test_layer();
        let hashtable = MultiChoiceHashtable::new(10);

        // FIFO layer expire always returns 0 (no-op)
        let expired = layer.expire(&hashtable);
        assert_eq!(expired, 0);
    }

    #[test]
    fn test_evict_with_items() {
        use crate::hashtable_impl::MultiChoiceHashtable;

        // Create layer with small segments to trigger eviction
        let layer = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(4 * 1024) // 4KB segments
            .heap_size(16 * 1024) // Only 4 segments
            .spare_capacity(0) // No spare for tests
            .build()
            .expect("Failed to create layer");

        let hashtable = MultiChoiceHashtable::new(10);

        // Fill segments with items
        let value = vec![b'x'; 512];
        for i in 0..20 {
            let key = format!("evict_key_{}", i);
            let _ = layer.write_item(key.as_bytes(), &value, b"", Duration::from_secs(60));
        }

        // Evict should work
        let evicted = layer.evict(&hashtable);
        assert!(evicted);
    }

    #[test]
    fn test_fill_and_allocate_new_segment() {
        let layer = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(4 * 1024) // 4KB segments
            .heap_size(20 * 1024) // 5 segments
            .spare_capacity(0) // No spare for tests
            .build()
            .expect("Failed to create layer");

        let initial_free = layer.free_segment_count();

        // Fill the first segment
        let value = vec![b'x'; 512];
        for i in 0..10 {
            let key = format!("fill_key_{}", i);
            let _ = layer.write_item(key.as_bytes(), &value, b"", Duration::from_secs(60));
        }

        // Should have allocated at least one segment
        assert!(layer.used_segment_count() >= 1);
        assert!(layer.free_segment_count() < initial_free);
    }

    #[test]
    fn test_segment_exhaustion() {
        // Create layer with minimal segments
        let layer = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(1024) // 1KB segments
            .heap_size(2048) // Only 2 segments
            .spare_capacity(0) // No spare for tests
            .build()
            .expect("Failed to create layer");

        // Fill both segments with large items
        let value = vec![b'x'; 512];
        let mut count = 0;
        for i in 0..10 {
            let key = format!("exhaust_key_{}", i);
            if layer
                .write_item(key.as_bytes(), &value, b"", Duration::from_secs(60))
                .is_ok()
            {
                count += 1;
            }
        }

        // Should have written at least some items
        assert!(count > 0);
    }

    #[test]
    fn test_get_item_invalid_segment() {
        let layer = create_test_layer();

        // Create a location with an invalid segment ID
        let invalid_location = ItemLocation::new(layer.pool().layout(), 0, 999, 0, 0);
        let guard = layer.get_item(invalid_location, b"key");
        assert!(guard.is_none());
    }

    #[test]
    fn test_item_ttl_invalid_segment() {
        let layer = create_test_layer();

        // Create a location with an invalid segment ID
        let invalid_location = ItemLocation::new(layer.pool().layout(), 0, 999, 0, 0);
        let ttl = layer.item_ttl(invalid_location);
        assert!(ttl.is_none());
    }

    #[test]
    fn test_mark_deleted_invalid_segment() {
        let layer = create_test_layer();

        // Create a location with an invalid segment ID
        let invalid_location = ItemLocation::new(layer.pool().layout(), 0, 999, 0, 0);
        // Should not panic, just be a no-op
        layer.mark_deleted(invalid_location);
    }

    #[test]
    fn test_value_too_large_for_segment() {
        let layer = FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(1024) // 1KB segments
            .heap_size(4096) // 4 segments
            .spare_capacity(0) // No spare for tests
            .build()
            .expect("Failed to create layer");

        // Try to write a value that's too large for a segment
        let key = b"big_key";
        let value = vec![b'x'; 2048]; // 2KB value, larger than segment size
        let result = layer.write_item(key, &value, b"", Duration::from_secs(60));

        // This should eventually fail when all segments are exhausted
        // or return an error
        assert!(result.is_err());
    }

    #[test]
    fn test_write_item_zero_ttl() {
        let layer = create_test_layer();

        let key = b"zero_ttl";
        let location = layer
            .write_item(key, b"value", b"", Duration::from_secs(0))
            .unwrap();

        // Item with zero TTL should be immediately expired
        let guard = layer.get_item(location, key);
        assert!(guard.is_none());
    }

    /// A layer of ten 64 KiB segments with `spares` spare segments.
    fn pin_test_layer(spares: u32) -> FifoLayer {
        FifoLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024)
            .heap_size(640 * 1024)
            .config(LayerConfig::new())
            .spare_capacity(spares)
            .build()
            .expect("Failed to create test layer")
    }

    /// A value too large for two to share a 64 KiB segment, so each
    /// two-phase write pins a segment of its own.
    const PIN_VALUE_LEN: usize = 40 * 1024;

    /// Begin two-phase writes until one is refused, and return the writes
    /// that were given space, still open, and the refusal.
    fn pin_until_refused(
        layer: &FifoLayer,
    ) -> (
        Vec<(ItemLocation, *mut u8, u32, crate::cache_trait::ValueRef)>,
        CacheError,
    ) {
        let ttl = Duration::from_secs(60);
        let mut open = Vec::new();
        loop {
            let key = format!("pinned{}", open.len());
            match layer.begin_write_item(key.as_bytes(), PIN_VALUE_LEN, b"", ttl) {
                Ok(write) => open.push(write),
                Err(e) => return (open, e),
            }
            assert!(
                open.len() <= 10,
                "more writes than segments were given space"
            );
        }
    }

    /// Open two-phase writes leave `MIN_UNPINNED_SEGMENTS` segments without a
    /// pin besides the spares, which no write can use: of ten segments with
    /// two spares, five can be pinned; with none, seven.
    #[test]
    fn open_writes_leave_three_segments_besides_the_spares() {
        for (spares, pinned) in [(0, 7), (2, 5)] {
            let layer = pin_test_layer(spares);
            let (open, refusal) = pin_until_refused(&layer);
            assert!(
                matches!(refusal, CacheError::Unsupported),
                "spares {spares}: {refusal:?}"
            );
            assert_eq!(open.len(), pinned, "spares {spares}");
            for (location, ..) in open {
                layer.cancel_write_item(location);
            }
        }
    }

    /// Writers racing to begin two-phase writes cannot together leave fewer
    /// than `MIN_UNPINNED_SEGMENTS` segments without a pin: each counts after
    /// taking its own pin, so of two racing for the last segments at least
    /// one sees the other's.
    ///
    /// Fewer rounds under Miri, where each takes about a second.
    #[cfg(not(feature = "shuttle"))]
    #[test]
    fn racing_writes_leave_three_segments_without_a_pin() {
        use std::sync::{Arc, Barrier};
        const THREADS: usize = 8;
        let rounds = if cfg!(miri) { 10 } else { 200 };
        for round in 0..rounds {
            let layer = Arc::new(pin_test_layer(0));
            let barrier = Arc::new(Barrier::new(THREADS));
            let handles: Vec<_> = (0..THREADS)
                .map(|t| {
                    let layer = Arc::clone(&layer);
                    let barrier = Arc::clone(&barrier);
                    std::thread::spawn(move || {
                        barrier.wait();
                        let key = format!("racer{t}");
                        layer
                            .begin_write_item(
                                key.as_bytes(),
                                PIN_VALUE_LEN,
                                b"",
                                Duration::from_secs(60),
                            )
                            .ok()
                            .map(|(location, _, _, pin)| (location, pin))
                    })
                })
                .collect();
            let open: Vec<_> = handles
                .into_iter()
                .filter_map(|h| h.join().unwrap())
                .collect();
            let unpinned = (0..layer.pool.segment_count() as u32)
                .filter_map(|id| layer.pool.get(id))
                .filter(|segment| segment.append_pins_seqcst() == 0)
                .count();
            assert!(
                unpinned >= MIN_UNPINNED_SEGMENTS,
                "round {round}: {} writes left {unpinned} segments without a pin",
                open.len()
            );
            for (location, _) in open {
                layer.cancel_write_item(location);
            }
        }
    }

    /// A stalled append and the small queue's sweep across real threads, for
    /// CI's TSan job.
    ///
    /// The interpose tests above drive both sides of each race from one
    /// thread, which proves the logic but gives ThreadSanitizer nothing to
    /// see: a data race is a pair of unordered accesses from two threads.
    /// These tests put the racing accesses on two threads.
    #[cfg(all(not(feature = "loom"), not(feature = "shuttle")))]
    mod cross_thread_races {
        use super::*;
        use crate::hashtable_impl::MultiChoiceHashtable;
        use crate::segment::interpose;
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

        /// A writer stalled between choosing its segment and copying, with the
        /// segment's eviction and reuse run by another thread meanwhile.
        ///
        /// The same staging as
        /// `a_stalled_write_does_not_overwrite_a_reused_segments_items`, split
        /// so the stalled copy and the reuse's copies come from different
        /// threads. The `reserved`/`reused` handshake is `Relaxed` on
        /// purpose: in production nothing orders a stalled writer's copy
        /// against the segment's reuse, and an acquire/release pair here
        /// would order the accesses for TSan and hide the race it exists to
        /// show. Without the pin, the stalled copy and the
        /// reuse's copies write the same bytes with nothing between them:
        /// TSan reports the pair, and the readback sees the overwrite.
        /// Pinned, the eviction makes `try_pin_for_append` refuse the freed
        /// segment and the two threads never share item bytes.
        #[test]
        fn a_stalled_writers_copy_shares_no_bytes_with_the_segments_reuse() {
            const SEGMENT: usize = 64 * 1024;
            let ttl = Duration::from_secs(3600);
            let layer = FifoLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(3 * SEGMENT)
                .spare_capacity(0)
                .build()
                .expect("layer");
            let hashtable = MultiChoiceHashtable::new(10);

            // Segment A, filled exactly; segment B, the tail the stalled
            // writer will choose, holding two items so its offset is not 0.
            let full_len = SEGMENT - TtlHeader::SIZE - 8;
            layer
                .write_item(b"fill-a..", &vec![b'a'; full_len], b"", ttl)
                .expect("fill A");
            let small = vec![b's'; 1016];
            let first = layer
                .write_item(b"presmal0", &small, b"", ttl)
                .expect("presmal0");
            let second = layer
                .write_item(b"presmal1", &small, b"", ttl)
                .expect("presmal1");
            let layout = layer.pool().layout();
            let stride = (second.unpack(layout).3 - first.unpack(layout).3) as usize;
            let seal_len = SEGMENT - TtlHeader::SIZE - 8 - stride;

            let chosen = AtomicBool::new(false);
            let evicted = AtomicBool::new(false);
            let reserved = AtomicBool::new(false);
            let reused = AtomicBool::new(false);

            std::thread::scope(|s| {
                let victim = s.spawn(|| {
                    let chosen_ptr: *const AtomicBool = &chosen;
                    let evicted_ptr: *const AtomicBool = &evicted;
                    let reserved_ptr: *const AtomicBool = &reserved;
                    let reused_ptr: *const AtomicBool = &reused;
                    let _hook = interpose::install(Box::new(move |phase| {
                        // SAFETY: the flags outlive the scope this thread
                        // runs in, and the hook guard drops before it ends.
                        let (chosen, evicted, reserved, reused) =
                            unsafe { (&*chosen_ptr, &*evicted_ptr, &*reserved_ptr, &*reused_ptr) };
                        if phase == interpose::WRITE_BEFORE_APPEND
                            && !chosen.swap(true, Ordering::Release)
                        {
                            // Stalled with the segment chosen: the other
                            // thread evicts it. Acquire/Release here only
                            // sequences the staging; the racing accesses
                            // come later.
                            while !evicted.load(Ordering::Acquire) {
                                std::hint::spin_loop();
                            }
                        }
                        if phase == interpose::APPEND_AFTER_RESERVE
                            && !reserved.swap(true, Ordering::Relaxed)
                        {
                            // Stalled with space reserved: the other thread
                            // reuses the segment. Relaxed, as production
                            // orders nothing here.
                            while !reused.load(Ordering::Relaxed) {
                                std::hint::spin_loop();
                            }
                        }
                    }));
                    layer
                        .write_item(b"stalled.", &vec![b'X'; 512], b"", ttl)
                        .expect("the stalled write itself succeeds")
                });

                // If this thread panics before it releases the victim, the
                // scope would wait on the victim's spin forever; release it
                // on the way out so the test fails instead.
                struct Release<'a>(&'a AtomicBool, &'a AtomicBool);
                impl Drop for Release<'_> {
                    fn drop(&mut self) {
                        self.0.store(true, Ordering::Release);
                        self.1.store(true, Ordering::Relaxed);
                    }
                }
                let _release = Release(&evicted, &reused);

                while !chosen.load(Ordering::Acquire) {
                    assert!(!victim.is_finished(), "the victim ended before it chose");
                    std::hint::spin_loop();
                }
                // Seal B by writing an item too large for what is left of it
                // (which pushes a new tail C), then evict A and B.
                let mut written = Vec::new();
                let mut record = |key: &[u8], value: Vec<u8>| {
                    let location = layer.write_item(key, &value, b"", ttl).expect("write");
                    written.push((key.to_vec(), value, location));
                };
                record(b"seal-b..", vec![b'c'; seal_len]);
                assert_eq!(
                    layer.evict_nonblocking(&hashtable),
                    EvictResult::Freed,
                    "A must be freed"
                );
                assert_eq!(
                    layer.evict_nonblocking(&hashtable),
                    EvictResult::Freed,
                    "B, the stalled writer's segment, must be freed"
                );
                evicted.store(true, Ordering::Release);

                while !reserved.load(Ordering::Relaxed) {
                    assert!(!victim.is_finished(), "the victim ended before it reserved");
                    std::hint::spin_loop();
                }
                // Reuse both freed segments: the large item takes the first,
                // the small ones then fill the second -- B -- from offset 0
                // past where the stalled writer reserved.
                record(b"reuse-b.", vec![b'r'; seal_len]);
                for i in 0..6u8 {
                    record(format!("reuse-s{i}").as_bytes(), vec![b'0' + i; 1016]);
                }
                reused.store(true, Ordering::Relaxed);

                victim.join().expect("victim thread");

                for (key, value, location) in &written {
                    let guard = layer.get_item(*location, key).unwrap_or_else(|| {
                        panic!(
                            "item {:?} of the reused segment was overwritten \
                             by the stalled write",
                            String::from_utf8_lossy(key)
                        )
                    });
                    assert_eq!(guard.value(), &value[..], "value of {key:?}");
                }
            });
        }

        /// Concurrent SETs while the small queue seals, sweeps and reuses its
        /// segments: after the writers join, no surviving key may answer
        /// another item's bytes.
        ///
        /// The deterministic tests pin single interleavings; this one's value
        /// is the interleavings CI's TSan job explores. The eviction sweep in
        /// `evict_segment` reads items of a segment other writers were
        /// appending to when it was sealed, so a sweep bounded by a plain
        /// `write_offset` load instead of `settled_write_offset` reads bytes
        /// an append is still copying -- revert that bound and this test is
        /// where TSan reports it.
        ///
        /// The keys are verified after the join, not with a GET racing the
        /// writers: the read path verifies the key before pinning the
        /// segment, so a GET concurrent with the segment's recycling can
        /// answer the new incarnation's bytes, a separate defect this test
        /// must not fail on.
        #[test]
        #[cfg_attr(miri, ignore = "a stress test, too slow under Miri")]
        fn concurrent_sets_while_the_small_queue_evicts_corrupt_no_value() {
            use crate::cache::{TieredCache, TieredCacheBuilder};
            use crate::layer::TtlLayerBuilder;
            use std::sync::Arc;

            const SEGMENT: usize = 64 * 1024;
            const THREADS: usize = 8;
            const SETS: usize = 8_000;
            let ttl = Duration::from_secs(3600);

            // segcache's `s3fifo` shape in miniature: a FIFO small queue that
            // demotes hot items to a TTL-organized main cache. Four small
            // segments make the small queue seal, sweep and reuse constantly.
            let fifo = FifoLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(SEGMENT)
                .heap_size(4 * SEGMENT)
                .config(
                    LayerConfig::new()
                        .with_ghosts(true)
                        .with_next_layer(1)
                        .with_demotion_threshold(1),
                )
                .spare_capacity(0)
                .build()
                .expect("fifo layer");
            let main = TtlLayerBuilder::new()
                .layer_id(1)
                .pool_id(1)
                .segment_size(SEGMENT)
                .heap_size(16 * SEGMENT)
                .spare_capacity(2)
                .config(LayerConfig::new().with_ghosts(true))
                .build()
                .expect("ttl layer");
            let cache: Arc<TieredCache<MultiChoiceHashtable>> = Arc::new(
                TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(18)))
                    .with_fifo_layer(fifo)
                    .with_ttl_layer(main)
                    .build(),
            );

            // A key's value is derived from its id alone, so every write of a
            // shared key stores the same bytes and any key is checkable
            // afterwards. The value starts with the id, so a wrong answer
            // names what it holds. Every fourth set is of a key shared by all
            // threads, so overwrites, concurrent writes of one key, and the
            // ghost second chance all run alongside the evictions.
            let key_of = |t: usize, i: usize| {
                let id = if i % 4 == 0 { i } else { t * SETS * 8 + i };
                (format!("k{id}"), id as u64)
            };
            let value_of = |id: u64| {
                let mut value = vec![(id % 251) as u8; 1000];
                value[..8].copy_from_slice(&id.to_le_bytes());
                value
            };

            let refused = Arc::new(AtomicU64::new(0));
            let handles: Vec<_> = (0..THREADS)
                .map(|t| {
                    let cache = Arc::clone(&cache);
                    let refused = Arc::clone(&refused);
                    std::thread::spawn(move || {
                        for i in 0..SETS {
                            let (key, id) = key_of(t, i);
                            match cache.set(key.as_bytes(), &value_of(id), b"", ttl) {
                                Ok(()) => {}
                                // A SET can be refused while other writers
                                // hold the last segments; the key is then a
                                // miss, which the sweep below skips.
                                Err(CacheError::OutOfMemory) => {
                                    refused.fetch_add(1, Ordering::Relaxed);
                                }
                                Err(e) => panic!("set {key}: {e:?}"),
                            }
                        }
                    })
                })
                .collect();
            for handle in handles {
                handle.join().unwrap();
            }
            // The writes are ~50 times the whole heap, so the run holds its
            // refusal count low only by evicting the small queue's segments
            // over and over. (`stats().evictions` counts only layers with no
            // demotion target, so it cannot witness this layer's turnover;
            // with no GETs no frequency accrues, so neither can demotions.)
            assert!(
                refused.load(Ordering::Relaxed) < (THREADS * SETS / 2) as u64,
                "most sets were refused, so the small queue stopped evicting"
            );
            // Keys answer only their own bytes once the writers joined: a hit
            // may come from either layer, and a stalled write that landed in
            // a reused segment leaves bytes this sweep sees.
            for t in 0..THREADS {
                for i in 0..SETS {
                    let (key, id) = key_of(t, i);
                    let Some(read) = cache.get(key.as_bytes()) else {
                        continue;
                    };
                    assert_eq!(
                        read,
                        value_of(id),
                        "{key} answered another item's bytes (#105)"
                    );
                }
            }
        }
    }
}
