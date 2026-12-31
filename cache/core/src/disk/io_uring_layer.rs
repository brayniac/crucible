//! io_uring-based disk layer implementation.
//!
//! [`IoUringDiskLayer`] replaces the mmap-based [`DiskLayer`] with an
//! io_uring-driven approach:
//!
//! - **Writes**: Items are written to RAM write buffers. When a segment
//!   is sealed, it's queued for flushing to disk via io_uring.
//! - **Reads**: If the segment's write buffer is still attached (not yet
//!   flushed), reads go to RAM (synchronous). Otherwise, the caller must
//!   perform an io_uring read from disk.
//!
//! # Integration
//!
//! The server handler calls:
//! - `write_item()` to write demoted items
//! - `read_from_buffer()` for synchronous reads from write buffers
//! - `prepare_read()` to get parameters for io_uring disk reads
//! - `take_flush_queue()` on each tick to submit pending flushes
//! - `complete_flush()` when io_uring write completes
//! - `release_read()` after a disk read completes

use crate::config::LayerConfig;
use crate::disk::DiskSegmentMeta;
use crate::error::{CacheError, CacheResult};
use crate::eviction::{ItemFate, determine_item_fate};
use crate::hashtable::Hashtable;
use crate::item::BasicHeader;
use crate::item_location::ItemLocation;
use crate::layer::Layer;
use crate::location::Location;
use crate::organization::{Appended, TtlBuckets};
use crate::pool::RamPool;
use crate::segment::{Segment, SegmentKeyVerify};
use crate::state::State;
use crate::sync::*;
use std::sync::Mutex;
use std::time::Duration;

use super::aligned_buffer::AlignedBufferPool;
use super::io_uring_pool::IoUringPool;

/// Parameters for submitting an io_uring read of a disk segment item.
///
/// Returned by [`IoUringDiskLayer::prepare_read`] when an item is on a
/// committed disk segment (write buffer already detached).
#[derive(Debug)]
pub struct DiskReadParams {
    /// Block-aligned byte offset to read from on the device/file.
    pub disk_offset: u64,
    /// Block-aligned read length in bytes.
    pub read_len: u32,
    /// Item's byte offset within the read buffer after the read completes.
    pub item_offset: u32,
    /// Segment ID (for releasing ref_count after read).
    pub segment_id: u32,
    /// Pool ID.
    pub pool_id: u8,
    /// Byte offset on the device/file where the item's segment ends. An item
    /// never extends past it, so no read for the item needs to either.
    pub segment_end: u64,
    /// The hashtable location of the item being read.
    pub location: crate::Location,
}

/// A sealed segment that needs to be flushed to disk via io_uring.
///
/// Created when a write segment fills up and is sealed. The server handler
/// picks these up on each tick and submits io_uring writes.
pub struct FlushRequest {
    /// Segment ID being flushed.
    pub segment_id: u32,
    /// Block-aligned byte offset on the device/file.
    pub disk_offset: u64,
    /// Number of bytes written to the segment (write_offset at seal time).
    pub data_len: u32,
    /// Pointer to the segment's write buffer data.
    pub buffer_ptr: *const u8,
    /// Block-aligned length for the I/O operation.
    pub buffer_len: u32,
}

// SAFETY: `buffer_ptr` points into a write buffer on which the request holds
// a pin and a segment reference, taken in `queue_flush`. The buffer cannot
// return to the pool before `complete_flush` or `cancel_flush` drops that pin.
unsafe impl Send for FlushRequest {}

/// io_uring-based disk layer for the cache hierarchy.
///
/// Replaces the mmap-based `DiskLayer` with explicit I/O operations:
/// - Items are written to RAM write buffers (synchronous)
/// - Sealed segments are flushed to disk via io_uring (async)
/// - Reads from committed segments require io_uring reads (async)
/// - Reads from segments with write buffers are synchronous
pub struct IoUringDiskLayer {
    /// Layer identifier.
    layer_id: u8,

    /// Layer configuration.
    config: LayerConfig,

    /// Pool of disk segment metadata.
    pool: IoUringPool,

    /// TTL bucket organization.
    buckets: TtlBuckets,

    /// Current write segment ID per bucket.
    current_write_segments: Vec<AtomicU32>,

    /// Queue of sealed segments pending flush to disk.
    flush_queue: Mutex<Vec<FlushRequest>>,

    /// Pool of page-aligned write buffers for staging segment data. Shared
    /// with every segment, which returns its buffer here when the last pin on
    /// a detached buffer is released.
    buffer_pool: std::sync::Arc<Mutex<AlignedBufferPool>>,
}

impl IoUringDiskLayer {
    /// Whether a write into this tier was refused for want of a segment
    /// since a segment that is its bucket's only one was last evicted. See
    /// [`crate::TtlBuckets::evict_oldest_sole_segment_if_refused`].
    pub fn write_refused(&self) -> bool {
        self.buckets.refused()
    }

    /// Create a new builder for IoUringDiskLayer.
    pub fn builder() -> IoUringDiskLayerBuilder {
        IoUringDiskLayerBuilder::new()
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
    pub fn pool(&self) -> &IoUringPool {
        &self.pool
    }

    /// Get the TTL buckets.
    pub fn buckets(&self) -> &TtlBuckets {
        &self.buckets
    }

    /// Write buffers in the pool, attached to no segment.
    pub fn write_buffers_available(&self) -> usize {
        self.buffer_pool.lock().unwrap().available()
    }

    /// Write buffers the layer was built with.
    pub fn write_buffers_total(&self) -> usize {
        self.buffer_pool.lock().unwrap().total()
    }

    /// Get current time as coarse seconds.
    fn now_secs() -> u32 {
        // The cache's clock, as every RAM layer reads it -- not the system
        // clock, which a trace replay does not drive.
        crate::clock::now_unix_secs()
    }

    /// Write an item to the disk layer.
    ///
    /// Writes to the current write segment's RAM buffer. If the segment
    /// is full, seals it (pushes to flush queue) and allocates a new one.
    /// Write buffers are allocated from the internal buffer pool.
    pub fn write_item_with_buffers(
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
                // The append pins the write buffer, and every buffer pin is
                // held under a segment reference, so the segment cannot be
                // freed and re-attached while the copy runs.
                //
                // The re-check under the reference: expiry can free the
                // segment chosen above and give it to another bucket before
                // the reference is taken.
                //
                // And `Live` under it: `TtlBucket::evict_sole_segment` seals
                // a bucket's only segment and then counts references, both
                // `SeqCst`, as are the pin's increment and its re-check of
                // the state. So either the evictor sees the reference and
                // puts the segment back, or the re-check, and this later
                // load, see it sealed and the write backs out.
                let bucket_index = self.buckets.get_bucket_index(ttl);
                let appended = if self.pin_for_read(segment) {
                    let expire_at = segment.expire_at();
                    let ours = segment.state() == State::Live
                        && segment.bucket_id() == Some(bucket_index as u16)
                        && (expire_at == 0 || Self::now_secs() < expire_at);
                    let appended = ours.then(|| segment.append_item(key, value, optional));
                    let appended = appended.flatten().map(|offset| {
                        ItemLocation::new(
                            self.pool.layout(),
                            self.pool.pool_id(),
                            segment_id,
                            segment.incarnation(),
                            offset,
                        )
                    });
                    // Full, or sealed since the check above: seal it, if no
                    // one has, and queue its flush, under this reference, so
                    // the segment the flush pins is the one sealed. Neither is
                    // a refused write: the loop chooses another segment.
                    if ours && appended.is_none() {
                        self.seal_pinned_and_queue_flush(segment_id, segment);
                    }
                    self.release_segment_ref(segment);
                    ours.then_some(appended)
                } else {
                    None
                };
                // `None`: being evicted, or no longer this bucket's writable
                // segment. `Some(None)`: sealed above.
                if let Some(Some(location)) = appended {
                    return Ok(location);
                }

                // Reset cached write segment for this bucket
                if bucket_index < self.current_write_segments.len() {
                    self.current_write_segments[bucket_index].store(u32::MAX, Ordering::Release);
                }
            }

            // Loop will allocate a new segment on next iteration, unless
            // another writer that found the same segment unwritable has
            // already appended one.
            let bucket_index = self.buckets.get_bucket_index(ttl);
            let bucket = self.buckets.get_bucket_by_index(bucket_index);
            self.allocate_segment_for_bucket(bucket_index, bucket.ttl(), Some(segment_id))?;
        }
    }

    /// Try to read an item synchronously from a segment's write buffer.
    ///
    /// Returns a `ValueRef` into the write buffer, holding a segment
    /// reference and a buffer pin until it drops. Returns `None` if the
    /// buffer is detached (the data is on disk), the location is from an
    /// earlier incarnation, or the key does not match.
    pub fn read_from_buffer(
        &self,
        location: ItemLocation,
        key: &[u8],
    ) -> Option<crate::cache_trait::ValueRef> {
        if location.pool_id() != self.pool.pool_id() {
            return None;
        }

        let (_, segment_id, incarnation, offset) = location.unpack(self.pool.layout());
        let segment = self.pool.get(segment_id)?;

        let state = segment.state();
        // Condemned: hashtable entries are gone, so this location is stale and
        // the answer is a miss (#127).
        if !state.is_readable() || state.is_condemned() {
            return None;
        }

        // Only works if write buffer is still attached
        if !segment.has_write_buffer() {
            return None;
        }

        // Check segment-level TTL
        let now = Self::now_secs();
        let expire_at = segment.expire_at();
        if expire_at > 0 && now as u64 >= expire_at as u64 {
            return None;
        }

        // Pin the segment and resolve its staging buffer. Both back-outs in
        // here return the reference; see `pin_for_buffer_read`.
        let ref_count_ptr = segment.ref_count_ptr();
        let data_ptr = self.pin_for_buffer_read(segment)?;
        // A location from an earlier incarnation can still match the key in
        // bytes the segment's next owner is about to overwrite.
        if segment.incarnation() != incarnation {
            self.release_buffer_read(segment);
            return None;
        }

        // Parse header
        if offset as usize + BasicHeader::SIZE > segment.capacity() {
            self.release_buffer_read(segment);
            return None;
        }

        let header = unsafe { BasicHeader::from_ptr(data_ptr.add(offset as usize)) };

        if header.is_deleted() {
            self.release_buffer_read(segment);
            return None;
        }

        // A bounds check on the item's actual bytes, not a stride: the padding
        // past `padded_size()` is dead space the last item in a segment need
        // not own, so checking the stride here would reject a valid read.
        let item_size = header.padded_size();
        if offset as usize + item_size > segment.capacity() {
            self.release_buffer_read(segment);
            return None;
        }

        // Verify key
        let key_start = offset as usize + BasicHeader::SIZE + header.optional_len() as usize;
        let key_end = key_start + header.key_len() as usize;
        if key_end > segment.capacity() {
            self.release_buffer_read(segment);
            return None;
        }

        let stored_key = unsafe {
            std::slice::from_raw_parts(data_ptr.add(key_start), header.key_len() as usize)
        };
        if stored_key != key {
            self.release_buffer_read(segment);
            return None;
        }

        // Build ValueRefRaw
        let value_start = key_end;
        let value_len = header.value_len() as usize;
        let value_ptr = unsafe { data_ptr.add(value_start) };

        // SAFETY: the segment reference and buffer pin taken above are handed
        // to the `ValueRef`: its release hook drops the buffer pin, then its
        // drop releases the reference. `segment` lives in the pool's segment
        // array, which outlives every `ValueRef` the cache issues.
        Some(unsafe {
            crate::cache_trait::ValueRef::new(
                ref_count_ptr,
                value_ptr,
                value_len,
                segment.metadata_ptr(),
                segment.free_queue_ptr(),
                segment.id(),
            )
            .with_release_hook(
                unpin_write_buffer_hook,
                segment as *const DiskSegmentMeta as *const (),
                0,
            )
        })
    }

    /// Prepare parameters for an io_uring disk read.
    ///
    /// If the segment has a write buffer, returns `None` (caller should
    /// use `read_from_buffer()` instead). If the segment is committed to
    /// disk, increments ref_count and returns the disk read parameters.
    ///
    /// # Parameters
    /// - `location`: Item location from hashtable
    /// - `read_size`: How many bytes to read (typically one block)
    pub fn prepare_read(&self, location: ItemLocation, read_size: u32) -> Option<DiskReadParams> {
        if location.pool_id() != self.pool.pool_id() {
            return None;
        }

        let (_, segment_id, incarnation, offset) = location.unpack(self.pool.layout());
        let segment = self.pool.get(segment_id)?;

        let state = segment.state();
        // Condemned: hashtable entries are gone, so this location is stale and
        // the answer is a miss (#127).
        if !state.is_readable() || state.is_condemned() {
            return None;
        }

        // If write buffer is present, caller should use read_from_buffer()
        if segment.has_write_buffer() {
            return None;
        }

        // Check segment-level TTL
        let now = Self::now_secs();
        let expire_at = segment.expire_at();
        if expire_at > 0 && now as u64 >= expire_at as u64 {
            return None;
        }

        // Pin the segment so it cannot be evicted while the read is in
        // flight; `release_read` drops this again on completion.
        if !self.pin_for_read(segment) {
            return None;
        }
        // Checked under the pin, which stops the segment being reused: a
        // location of an earlier incarnation names another item's bytes.
        if segment.incarnation() != incarnation {
            self.release_read(segment_id);
            return None;
        }

        // Compute block-aligned read range
        let (disk_offset, read_len, item_offset) =
            self.pool.item_disk_range(segment_id, offset, read_size);

        Some(DiskReadParams {
            disk_offset,
            read_len,
            item_offset,
            segment_id,
            pool_id: self.pool.pool_id(),
            segment_end: self.pool.segment_disk_offset(segment_id)
                + self.pool.segment_size() as u64,
            location: location.to_location(),
        })
    }

    /// Reset the layer to its freshly built state: empty TTL buckets, no
    /// cached write segments, no pending flushes, and every segment free.
    ///
    /// Backs [`crate::cache::TieredCache::reset`]. Resetting the pool alone is
    /// not enough, for two reasons:
    ///
    /// - The buckets and the per-bucket write-segment cache would keep naming
    ///   segments the pool had just recycled, and the next append onto that
    ///   stale tail fails -- reported as `OutOfMemory` even with every segment
    ///   free.
    /// - A queued [`FlushRequest`] names a segment id and the disk offset that
    ///   segment owned when it was sealed. Submitting it after the flush would
    ///   write a recycled segment's bytes at the old segment's offset, so the
    ///   queue is dropped rather than carried across.
    ///
    /// Every write buffer is detached and returned to the buffer pool; the
    /// buffers behind the dropped flush requests are exactly those, and
    /// `DiskSegmentMeta::reset` does not release them.
    ///
    /// Organization state is cleared before the pool so that a reader following
    /// a bucket chain during the window reaches segments that are still live
    /// rather than ones already back on the free queue.
    ///
    /// # Preconditions
    ///
    /// Only valid when no concurrent operation is touching this layer, no
    /// in-flight io_uring write still references a write buffer, and only after
    /// the hashtable has been cleared.
    pub fn reset(&self) {
        // Cancel pending flushes, dropping their segment references and
        // buffer pins, before anything can renumber the segments they name.
        let queued = std::mem::take(&mut *self.flush_queue.lock().unwrap());
        for request in &queued {
            self.cancel_flush(request);
        }

        self.buckets.reset();
        for slot in &self.current_write_segments {
            slot.store(u32::MAX, Ordering::Release);
        }

        // `DiskSegmentMeta::reset` leaves the write buffer attached, so
        // reclaim them here or the buffer pool drains one flush at a time.
        for id in 0..self.pool.segment_count() as u32 {
            if let Some(segment) = self.pool.get(id)
                && let Some(buf) = segment.take_write_buffer_for_reset()
            {
                self.buffer_pool.lock().unwrap().release(buf);
            }
        }

        self.pool.reset_all();
    }

    /// Drain the flush queue, returning all pending flush requests.
    ///
    /// Called by the server handler on each tick to submit io_uring writes.
    pub fn take_flush_queue(&self) -> Vec<FlushRequest> {
        let mut queue = self.flush_queue.lock().unwrap();
        std::mem::take(&mut *queue)
    }

    /// Complete a flush operation.
    ///
    /// Called once per [`FlushRequest`], when its io_uring write completes.
    /// Detaches the write buffer, so reads go to disk from now on and key
    /// checks on the segment's items answer [`crate::Verdict::Unknown`] until
    /// the key is read (see [`crate::KeyMemo`]); the buffer returns to the
    /// pool when the last reader still holding it unpins. Then drops the
    /// buffer pin and segment reference the request held.
    pub fn complete_flush(&self, segment_id: u32) {
        if let Some(segment) = self.pool.get(segment_id) {
            segment.detach_write_buffer();
            segment.unpin_write_buffer();
            self.release_segment_ref(segment);
        }
    }

    /// Drop the buffer pin and segment reference held by a flush request
    /// that will not be submitted.
    fn cancel_flush(&self, request: &FlushRequest) {
        if let Some(segment) = self.pool.get(request.segment_id) {
            segment.unpin_write_buffer();
            self.release_segment_ref(segment);
        }
    }

    /// Pin a segment against eviction for a read, re-validating the state
    /// after the increment.
    ///
    /// Returns `false` -- reference already dropped -- if the segment stopped
    /// being readable, or was condemned, in the window between the caller's
    /// first look at the state and the increment.
    ///
    /// The protocol itself lives in [`crate::segment::try_acquire_pin`], where
    /// every other acquire in the crate already went (#134). This was the last
    /// hand-rolled copy in the tree -- its own `fetch_add` followed by its own
    /// `state_seqcst()` re-check, with no interposition point, which is exactly
    /// why that re-check could be deleted and the whole suite stay green.
    /// Routing through the shared body puts this site behind
    /// `interpose::ACQUIRE_AFTER_INCREMENT`, so a test can condemn the segment
    /// inside the window by hand; see
    /// `a_pin_that_loses_the_condemn_race_completes_the_free`.
    ///
    /// [`State::admits_guard_reader`] is the predicate, not the wider
    /// key-verify one: these are value reads, so `Draining` must refuse them.
    /// It is the same `is_readable() && !is_condemned()` pair this used to
    /// spell out by hand.
    ///
    /// The back-out goes through `release_segment_ref` rather than a bare
    /// `fetch_sub`, because a back-out that drops the last reference on an
    /// already-condemned segment owes it the `AwaitingRelease -> Free`
    /// handoff -- the condemner that saw this reference has already declined
    /// it (#131).
    fn pin_for_read(&self, segment: &DiskSegmentMeta) -> bool {
        // SAFETY: both pointers name this segment's own atomics, which live as
        // long as the pool and therefore outlive the call.
        unsafe {
            crate::segment::try_acquire_pin(
                &*segment.ref_count_ptr(),
                &*segment.metadata_ptr(),
                State::admits_guard_reader,
                || self.release_segment_ref(segment),
            )
        }
    }

    /// Pin a segment and resolve the staging buffer a RAM read will be served
    /// out of.
    ///
    /// Returns `None` -- reference already dropped -- when the segment stopped
    /// being readable, and equally when the buffer went away: `complete_flush`
    /// detaches it, and can land between the caller's `has_write_buffer()`
    /// check and this resolve.
    ///
    /// That second back-out is why the pin and the resolve are one call. Both
    /// callers used to resolve the pointer themselves with `?`, returning with
    /// the reference still held (#130), and a segment that loses one never
    /// reads `ref_count() == 0` again -- the evictor's gate never opens for it
    /// again, so it is pinned for the life of the process: never evicted,
    /// never condemned, never recycled. Handing the reference back through
    /// `release_segment_ref` rather than a bare `fetch_sub` is the other half:
    /// a back-out that drops the last reference on an already-condemned
    /// segment owes it the free handoff (#131).
    ///
    /// On success the caller holds a segment reference and a write-buffer
    /// pin, and releases both with [`Self::release_buffer_read`] (or hands the
    /// pin to a `ValueRef` or item guard release hook).
    fn pin_for_buffer_read(&self, segment: &DiskSegmentMeta) -> Option<*const u8> {
        if !self.pin_for_read(segment) {
            return None;
        }

        match segment.pin_write_buffer() {
            Some(pin) => Some(pin.into_raw() as *const u8),
            None => {
                self.release_segment_ref(segment);
                None
            }
        }
    }

    /// Release the buffer pin and segment reference taken by
    /// [`Self::pin_for_buffer_read`], in that order.
    fn release_buffer_read(&self, segment: &DiskSegmentMeta) {
        segment.unpin_write_buffer();
        self.release_segment_ref(segment);
    }

    /// Drop one reference taken by a synchronous read path, completing the
    /// condemned handoff if we were the last reader.
    ///
    /// A back-out can now land on a condemned segment (see #127); the last one
    /// out has to release it or nobody will.
    fn release_segment_ref(&self, segment: &DiskSegmentMeta) {
        // SeqCst -- the release half of the handoff Dekker pair; see
        // `SliceSegment::release_ref` and `Segment::ref_count_seqcst` (#129).
        let prev = unsafe { (*segment.ref_count_ptr()).fetch_sub(1, Ordering::SeqCst) };
        if prev == 1 {
            self.free_condemned_returning_buffer(segment);
        }
    }

    /// The condemned handoff for a disk segment, detaching its staging buffer
    /// on the way out.
    ///
    /// `process_evicted_segment` detaches the buffer before it condemns the
    /// segment, and readers unpin the buffer before they drop their segment
    /// reference, so by the time the last reference leaves the buffer is
    /// back in the pool. The detach in `try_free_condemned`'s `on_freed` hook
    /// is a no-op on every production path; it covers a segment condemned
    /// with its buffer attached, which only tests construct.
    ///
    /// The hook runs only for the caller whose CAS won, and *before* the push
    /// to the free queue, so no thread can reserve the segment and attach a
    /// fresh buffer in between and have that one detached instead.
    ///
    /// Returns `true` iff this call performed the `AwaitingRelease -> Free`
    /// transition, which is what lets it stand in for
    /// `Segment::release_condemned` as `layer::condemn_and_reclaim_with`'s
    /// reclaim.
    fn free_condemned_returning_buffer(&self, segment: &DiskSegmentMeta) -> bool {
        // SAFETY: the pointers come from this segment and outlive the call;
        // `free_queue_ptr` is the pool's queue and `id` names this segment.
        unsafe {
            crate::segment::try_free_condemned(
                &*segment.ref_count_ptr(),
                &*segment.metadata_ptr(),
                segment.free_queue_ptr(),
                segment.id(),
                || segment.detach_write_buffer(),
            )
        }
    }

    /// Release a segment's ref_count after a disk read completes.
    ///
    /// Called when the server handler finishes processing a disk read.
    pub fn release_read(&self, segment_id: u32) {
        if let Some(segment) = self.pool.get(segment_id) {
            let ref_count_ptr = segment.ref_count_ptr();
            // SeqCst -- the release half of the handoff Dekker pair; see
            // `SliceSegment::release_ref` and `Segment::ref_count_seqcst`.
            let prev = unsafe { (*ref_count_ptr).fetch_sub(1, Ordering::SeqCst) };

            // Check if this was the last reader and segment is condemned.
            // The state check and the `prev == 1` re-validation live in
            // `free_condemned_returning_buffer`.
            if prev == 1 {
                self.free_condemned_returning_buffer(segment);
            }
        }
    }

    /// Seal a segment and queue it for flushing to disk, as a writer that
    /// found it full does.
    #[cfg(all(test, not(feature = "loom")))]
    pub(crate) fn seal_and_queue_flush(&self, segment_id: u32) {
        let Some(segment) = self.pool.get(segment_id) else {
            return;
        };
        if self.pin_for_read(segment) {
            self.seal_pinned_and_queue_flush(segment_id, segment);
            self.release_segment_ref(segment);
        }
    }

    /// Seal `segment`, on which the caller holds a reference, and queue its
    /// flush; nothing if it is not `Live`.
    ///
    /// The reference is what makes the flush pin the segment sealed: without
    /// it, the segment can be evicted, freed and reused by another bucket
    /// between the seal and the flush's pin, and the flush pins, snapshots
    /// and later detaches the buffer of a `Live` segment (CRUCIBLE-139).
    fn seal_pinned_and_queue_flush(&self, segment_id: u32, segment: &DiskSegmentMeta) {
        // `SeqCst` (`transition_excludes_readers`): the seal half of the
        // pair `DiskSegmentMeta::enter_live` completes.
        if !segment.cas_metadata(State::Live, State::Sealed, None, None) {
            return; // Already sealed or in wrong state
        }
        self.queue_flush(segment_id, segment, segment.generation());
    }

    /// Queue the flush of `segment`, which the caller has just moved from
    /// `Live` to `Sealed` in the incarnation numbered `generation`.
    ///
    /// Exactly one caller makes that move for each seal, so each sealed
    /// segment is queued once: [`Self::seal_pinned_and_queue_flush`], or the
    /// append in [`Self::allocate_segment_for_bucket`] that sealed the
    /// bucket's Live tail by linking a segment after it.
    ///
    /// The second holds no reference on the tail, which can be evicted, freed
    /// and reused before the pin below. The pin then holds the next
    /// incarnation, whose generation differs, and nothing is queued: the
    /// incarnation sealed is gone, and the flush would snapshot a segment
    /// still taking appends and detach its buffer under them.
    fn queue_flush(&self, segment_id: u32, segment: &DiskSegmentMeta, generation: u16) {
        #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
        crate::segment::interpose::fire(crate::segment::interpose::FLUSH_BEFORE_PIN);
        // The request holds a segment reference and a buffer pin until
        // `complete_flush`: eviction cannot free the segment, nor return the
        // buffer to the pool, while the kernel reads from it.
        if !self.pin_for_read(segment) {
            return;
        }
        // Under the pin the generation is fixed: it changes only when a free
        // segment is reserved.
        if segment.generation() != generation || segment.state() != State::Sealed {
            self.release_segment_ref(segment);
            return;
        }
        let Some(pin) = segment.pin_write_buffer() else {
            self.release_segment_ref(segment);
            return;
        };
        {
            let buf_ptr = pin.into_raw() as *const u8;
            // Every item below this offset is whole, value included: this
            // layer takes only one-shot appends, which hold the append gate
            // until the value is copied. A streamed SET, which leaves the
            // gate before its value arrives and so could be snapshotted
            // half-received, never lands here -- `begin_write_item` refuses
            // it, and `TieredCache::begin_segment_set` reserves in layer 0
            // only. And no append reserves at or past it: one that enters
            // the gate after the seal sees it and backs out, and the wait
            // here outlasts every one that entered before (CRUCIBLE-139).
            let write_offset = segment.settled_write_offset();
            let block_size = self.pool.block_size() as u64;

            // Align the write length up to block boundary
            let aligned_len = ((write_offset as u64 + block_size - 1) & !(block_size - 1)) as u32;

            segment.set_flushed_len(write_offset);
            let request = FlushRequest {
                segment_id,
                disk_offset: segment.disk_offset(),
                data_len: write_offset,
                buffer_ptr: buf_ptr,
                buffer_len: aligned_len,
            };

            let mut queue = self.flush_queue.lock().unwrap();
            queue.push(request);
        }
    }

    /// Make sure the bucket's tail is writable after a writer found
    /// `seen_tail` full or unwritable, and return the segment to write to: a
    /// new segment appended to the bucket, or the writable tail another
    /// writer appended since.
    ///
    /// `seen_tail` is the segment the writer found full or could not write
    /// to; `None` accepts any writable tail. The tail is checked again
    /// under the bucket's chain mutex, so of several writers that found the
    /// same segment full, or the bucket empty, one appends and the rest use
    /// its segment. If each appended a segment of its own, each append would
    /// seal the one before it nearly empty.
    fn allocate_segment_for_bucket(
        &self,
        bucket_index: usize,
        ttl: Duration,
        seen_tail: Option<u32>,
    ) -> CacheResult<u32> {
        let bucket = self.buckets.get_bucket_by_index(bucket_index);
        let now = Self::now_secs();
        let writable = |segment: &DiskSegmentMeta| {
            let expire_at = segment.expire_at();
            segment.state() == State::Live
                && segment.has_write_buffer()
                && (expire_at == 0 || now < expire_at)
        };
        let cache_write_segment = |segment_id: u32| {
            if bucket_index < self.current_write_segments.len() {
                self.current_write_segments[bucket_index].store(segment_id, Ordering::Release);
            }
        };

        // Checked before reserving too, so a writer that lost the race takes
        // neither a segment nor a write buffer, and does not fail when the
        // pool has none.
        if let Some(tail) = bucket.tail()
            && Some(tail) != seen_tail
            && self.pool.get(tail).is_some_and(writable)
        {
            cache_write_segment(tail);
            return Ok(tail);
        }

        let Some(segment_id) = self.pool.reserve() else {
            // Lets an eviction take a segment that is its bucket's only one.
            self.buckets.note_refused();
            return Err(CacheError::OutOfMemory);
        };

        let segment = match self.pool.get(segment_id) {
            Some(s) => s,
            None => {
                self.pool.release(segment_id);
                return Err(CacheError::OutOfMemory);
            }
        };

        // Allocate a write buffer from the dedicated buffer pool
        let buf = match self.buffer_pool.lock().unwrap().allocate() {
            Some(buf) => buf,
            None => {
                self.pool.release(segment_id);
                // Every buffer is held by a segment not yet flushed. This is
                // no want of a segment, so it does not raise the flag: the
                // segments an eviction takes are the oldest, flushed and
                // holding no buffer.
                return Err(CacheError::OutOfMemory);
            }
        };
        segment.attach_write_buffer(buf);

        // Set segment expiration time
        let expire_at = crate::clock::deadline(now, ttl);
        segment.set_expire_at(expire_at);
        // The bucket a cached write segment must still belong to, checked
        // by `get_or_allocate_write_segment` and the append.
        segment.set_bucket_id(bucket_index as u16);

        // Add to bucket
        match bucket.append_segment_after_reporting(segment_id, seen_tail, &self.pool, writable) {
            Ok(Appended::Linked { sealed_tail }) => {
                // The link sealed a Live tail: no writer sealed it, so none
                // queued its flush. Only an expired one is left unqueued --
                // its items are already misses, and expiry reclaims it and
                // its buffer.
                if let Some((tail_id, generation)) = sealed_tail
                    && let Some(tail) = self.pool.get(tail_id)
                {
                    let expire_at = tail.expire_at();
                    if expire_at == 0 || now < expire_at {
                        self.queue_flush(tail_id, tail, generation);
                    }
                }
                cache_write_segment(segment_id);
                Ok(segment_id)
            }
            Ok(Appended::UseTail(tail)) => {
                // Another writer appended first.
                segment.detach_write_buffer();
                self.pool.release(segment_id);
                cache_write_segment(tail);
                Ok(tail)
            }
            Err(_) => {
                // Return write buffer and release segment
                segment.detach_write_buffer();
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
            let cached_id = self.current_write_segments[bucket_index].load(Ordering::Acquire);
            if cached_id != u32::MAX
                && let Some(segment) = self.pool.get(cached_id)
                && segment.bucket_id() == Some(bucket_index as u16)
                && unexpired(segment)
                && segment.state() == State::Live
                && segment.has_write_buffer()
            {
                return Ok(cached_id);
            }
        }

        // Check bucket tail
        if let Some(tail_id) = bucket.tail()
            && let Some(segment) = self.pool.get(tail_id)
            && unexpired(segment)
            && segment.state() == State::Live
            && segment.has_write_buffer()
        {
            if bucket_index < self.current_write_segments.len() {
                self.current_write_segments[bucket_index].store(tail_id, Ordering::Release);
            }
            return Ok(tail_id);
        }

        // Need to allocate new segment. Any writable tail will do: one
        // that was still `Linking` above is `Live` under the chain mutex.
        self.allocate_segment_for_bucket(bucket_index, bucket.ttl(), None)
    }

    /// Remove all hashtable entries for items in a segment.
    fn drain_segment_from_hashtable<H: Hashtable>(&self, segment_id: u32, hashtable: &H) {
        let segment = match self.pool.get(segment_id) {
            Some(s) => s,
            None => return,
        };

        // Can only drain if write buffer is present (need data access)
        // Held across the walk, which reads the buffer.
        let Some(_pin) = segment.pin_write_buffer() else {
            return;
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
    ///
    /// # Claim, then count (#133)
    ///
    /// The claim `Draining -> Locked` comes first and the `ref_count` read
    /// second. The other way round -- which is what this was -- leaves a
    /// window: `Draining` deliberately still admits key-verify readers, so a
    /// reader can pin between the observation of zero and the claim, and this
    /// thread then rewrites the segment's bytes and recycles it while that
    /// reader is inside `verify_key_at_offset`. Every access involved is
    /// already `SeqCst` and the bad outcome is still reachable under a full SC
    /// total order, because it is a TOCTOU and not a Dekker pair. See
    /// [`crate::layer::try_claim_for_clear`].
    ///
    /// Either failure -- losing the claim, or winning it and finding readers
    /// -- takes the deferral arm, which clears nothing and hands the segment
    /// to whoever drops the last reference.
    pub(crate) fn process_evicted_segment<H: Hashtable>(&self, segment_id: u32, hashtable: &H) {
        #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
        crate::segment::interpose::fire(crate::segment::interpose::DISK_SEGMENT_DETACHED);
        let segment = match self.pool.get(segment_id) {
            Some(s) => s,
            None => return,
        };

        // Cancel any queued flush for this segment. Its segment reference
        // would force the deferral arm, and the segment is being discarded,
        // so the write would be wasted.
        let cancelled: Vec<FlushRequest> = {
            let mut queue = self.flush_queue.lock().unwrap();
            let (cancelled, kept) = std::mem::take(&mut *queue)
                .into_iter()
                .partition(|req| req.segment_id == segment_id);
            *queue = kept;
            cancelled
        };
        for request in &cancelled {
            self.cancel_flush(request);
        }

        // Claim before counting (#133). `try_claim_for_clear` publishes
        // `Locked`, the only state that refuses every class of fresh reader;
        // only then is a `ref_count` read final, because from here the count
        // can only fall. `ref_count_seqcst` because the claim CAS is the store
        // half of the Dekker pair this load completes (#129).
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
            self.drain_segment_from_hashtable(segment_id, hashtable);
            // Returned to the pool once the readers still holding it unpin,
            // which they do before their last segment reference drops.
            segment.detach_write_buffer();

            // Nothing was cleared on this arm, so the segment's bytes are
            // intact and the readers still in it stay valid. The condemn and
            // its race fix live in `condemn_and_reclaim_with`. The buffer was
            // detached above and returns to the pool on its last unpin.
            let held = if claimed {
                State::Locked
            } else {
                State::Draining
            };
            crate::layer::condemn_and_reclaim_with(segment, held, |s| {
                self.free_condemned_returning_buffer(s)
            });
            return;
        }

        // Process each item
        if let Some(_pin) = segment.pin_write_buffer() {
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

                            // Location-matched, not verifier-backed (#138).
                            // This arm runs under the `Locked` claim taken
                            // above, and `State::admits_verify_reader`
                            // refuses `Locked` -- so `get_frequency`, which
                            // resolves the key through `IoUringPoolVerifier`,
                            // can only ever return `None` here and the
                            // `unwrap_or(0)` turned that refusal into a
                            // plausible-looking zero. Nothing failed and
                            // nothing logged; the frequency was simply always
                            // 0.
                            //
                            // `get_item_frequency` matches on the location
                            // alone, needs no verifier and is honest under any
                            // segment state. Its `None` now means what it says
                            // -- no live entry names this slot -- and 0 is the
                            // right answer for that, because both arms below
                            // are themselves location-matched and no-op on
                            // exactly the same condition.
                            let freq = hashtable
                                .get_item_frequency(key, location.to_location())
                                .unwrap_or(0);
                            let fate = determine_item_fate(freq, &self.config);

                            match fate {
                                ItemFate::Ghost => {
                                    hashtable.convert_to_ghost(key, location.to_location());
                                }
                                ItemFate::Demote | ItemFate::Discard => {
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
        }

        // Return write buffer before releasing segment
        segment.detach_write_buffer();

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
        // Detaching a segment makes it `Draining`, and from then on a DELETE
        // declines the entries of a flushed one: a command on this thread
        // that read an item of this tier must know of it. Which segment is
        // evicted is not known yet.
        crate::own_eviction::before_detach(|watched| {
            ItemLocation::from_location(watched).pool_id() == self.pool.pool_id()
        });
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

impl Layer for IoUringDiskLayer {
    type Guard<'a> = crate::item::BasicItemGuard<'a>;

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
        self.write_item_with_buffers(key, value, optional, ttl)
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
        // For IoUringDiskLayer, synchronous get is only possible from write buffer.
        // The full async path is handled by the server handler via prepare_read().
        if location.pool_id() != self.pool.pool_id() {
            return None;
        }

        let (_, segment_id, incarnation, offset) = location.unpack(self.pool.layout());
        let segment = self.pool.get(segment_id)?;
        let state = segment.state();
        // Condemned: hashtable entries are gone, so this location is stale and
        // the answer is a miss (#127).
        if !state.is_readable() || state.is_condemned() || !segment.has_write_buffer() {
            return None;
        }

        let now = Self::now_secs();
        let expire_at = segment.expire_at();
        if expire_at > 0 && now as u64 >= expire_at as u64 {
            return None;
        }

        // Build a BasicItemGuard from the write buffer data. Both back-outs
        // in here return the reference; see `pin_for_buffer_read`.
        let ref_count_ptr = segment.ref_count_ptr();
        let data_ptr = self.pin_for_buffer_read(segment)?;
        // A location from an earlier incarnation can still match the key in
        // bytes the segment's next owner is about to overwrite.
        if segment.incarnation() != incarnation {
            self.release_buffer_read(segment);
            return None;
        }
        // The key is checked under the pin, after the tag: checked before,
        // it described the item at `offset` in whatever incarnation the
        // segment held then (CRUCIBLE-129).
        let Some(header_info) = segment.verify_key_unexpired(offset, key, now) else {
            self.release_buffer_read(segment);
            return None;
        };

        let (key_len, optional_len, value_len) = header_info;

        let optional_start = offset as usize + BasicHeader::SIZE;
        let optional_end = optional_start + optional_len as usize;
        let key_start = optional_end;
        let key_end = key_start + key_len as usize;
        let value_start = key_end;
        let value_end = value_start + value_len as usize;

        if value_end > segment.capacity() {
            self.release_buffer_read(segment);
            return None;
        }

        unsafe {
            let key_slice = std::slice::from_raw_parts(data_ptr.add(key_start), key_len as usize);
            let value_slice =
                std::slice::from_raw_parts(data_ptr.add(value_start), value_len as usize);
            let optional_slice =
                std::slice::from_raw_parts(data_ptr.add(optional_start), optional_len as usize);

            Some(
                crate::item::BasicItemGuard::new(
                    &*ref_count_ptr,
                    key_slice,
                    value_slice,
                    optional_slice,
                    &*segment.metadata_ptr(),
                    segment.free_queue_ptr(),
                    segment.id(),
                )
                .with_release_hook(
                    unpin_write_buffer_hook,
                    segment as *const DiskSegmentMeta as *const (),
                    0,
                ),
            )
        }
    }

    fn mark_deleted(&self, location: ItemLocation) {
        if location.pool_id() != self.pool.pool_id() {
            return;
        }

        let (_, segment_id, incarnation, offset) = location.unpack(self.pool.layout());
        // Can only mark deleted if write buffer is present. The flag write
        // pins the buffer, which needs a segment reference held around it;
        // see the `buffer_pin` module.
        if let Some(segment) = self.pool.get(segment_id)
            && segment.has_write_buffer()
            && self.pin_for_read(segment)
        {
            // The segment can have been rewritten since `location` was read.
            if segment.incarnation() == incarnation {
                segment.mark_deleted_at_offset(offset);
            }
            self.release_segment_ref(segment);
        }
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
        self.evict_randomfifo(hashtable)
    }

    fn evict_with_demoter<H, F>(&self, hashtable: &H, _demoter: F) -> bool
    where
        H: Hashtable,
        F: FnMut(&[u8], &[u8], &[u8], Duration, Location),
    {
        // Disk is the last tier — no demotion.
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
        _key: &[u8],
        _value_len: usize,
        _optional: &[u8],
        _ttl: Duration,
    ) -> CacheResult<(ItemLocation, *mut u8, u32, crate::cache_trait::ValueRef)> {
        // Streaming writes not supported for disk layer
        Err(CacheError::Unsupported)
    }

    fn finalize_write_item(&self, _location: ItemLocation, _item_size: u32) {}
    fn cancel_write_item(&self, _location: ItemLocation) {}

    fn mark_deleted_and_compact<H: Hashtable>(
        &self,
        location: ItemLocation,
        _hashtable: &H,
    ) -> bool {
        // Disk layer doesn't compact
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

/// Builder for [`IoUringDiskLayer`].
pub struct IoUringDiskLayerBuilder {
    layer_id: u8,
    config: LayerConfig,
    pool_id: u8,
    segment_size: usize,
    segment_count: usize,
    block_size: u32,
    write_buffer_count: usize,
}

impl IoUringDiskLayerBuilder {
    /// Create a new builder with defaults.
    pub fn new() -> Self {
        Self {
            layer_id: 2,
            config: LayerConfig::new()
                .with_ghosts(true)
                .with_demotion_threshold(2),
            pool_id: 2,
            segment_size: 8 * 1024 * 1024, // 8MB
            segment_count: 128,
            block_size: 4096,
            write_buffer_count: 16,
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

    /// Set the pool ID.
    pub fn pool_id(mut self, id: u8) -> Self {
        self.pool_id = id;
        self
    }

    /// Set the segment size in bytes.
    pub fn segment_size(mut self, size: usize) -> Self {
        self.segment_size = size;
        self
    }

    /// Set the number of segments.
    pub fn segment_count(mut self, count: usize) -> Self {
        self.segment_count = count;
        self
    }

    /// Set the I/O block size.
    pub fn block_size(mut self, size: u32) -> Self {
        self.block_size = size;
        self
    }

    /// Set the number of write buffers for staging segment data before flush.
    ///
    /// Under pressure, demotion degrades to discard. Default: 16.
    pub fn write_buffer_count(mut self, count: usize) -> Self {
        self.write_buffer_count = count;
        self
    }

    /// Build the IoUringDiskLayer.
    pub fn build(self) -> IoUringDiskLayer {
        let pool = IoUringPool::new(
            self.pool_id,
            self.segment_count,
            self.segment_size,
            self.block_size,
        );

        let num_buckets = crate::organization::MAX_TTL_BUCKETS;
        let buckets = TtlBuckets::with_seed(self.config.eviction_seed);

        let current_write_segments = (0..num_buckets).map(|_| AtomicU32::new(u32::MAX)).collect();

        let buffer_pool = std::sync::Arc::new(Mutex::new(AlignedBufferPool::new(
            self.write_buffer_count,
            self.segment_size,
            4096,
        )));
        for id in 0..pool.segment_count() as u32 {
            if let Some(segment) = pool.get_meta(id) {
                segment.set_buffer_pool(buffer_pool.clone());
            }
        }

        IoUringDiskLayer {
            layer_id: self.layer_id,
            config: self.config,
            pool,
            buckets,
            current_write_segments,
            flush_queue: Mutex::new(Vec::new()),
            buffer_pool,
        }
    }
}

impl Default for IoUringDiskLayerBuilder {
    fn default() -> Self {
        Self::new()
    }
}

/// Release hook for a value served from a disk segment's write buffer:
/// `ctx` is the `DiskSegmentMeta`.
unsafe fn unpin_write_buffer_hook(ctx: *const (), _arg: u64) {
    // SAFETY: `read_from_buffer` and `get_item` pass a segment that outlives
    // the reference they issue.
    unsafe { (*(ctx as *const DiskSegmentMeta)).unpin_write_buffer() };
}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::*;
    use crate::hashtable::KeyVerifier;
    use crate::hashtable_impl::MultiChoiceHashtable;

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
    struct IoUringPoolVerifier<'a> {
        pool: &'a IoUringPool,
    }

    impl KeyVerifier for IoUringPoolVerifier<'_> {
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

        fn check(&self, key: &[u8], location: Location, allow_deleted: bool) -> crate::Verdict {
            let item_loc = ItemLocation::from_location(location);
            let (_, segment_id, incarnation, offset) = item_loc.unpack(self.pool.layout());
            match self.pool.get(segment_id) {
                Some(segment) => {
                    segment.check_key_guarded(location, offset, key, allow_deleted, incarnation)
                }
                None => crate::Verdict::Mismatch,
            }
        }
    }

    /// Fill one segment with items and index them, returning keys, their
    /// locations and the segment id.
    ///
    /// The locations are what lets a test ask whether an entry is still in the
    /// hashtable *without* going through the verifier:
    /// `Hashtable::get_item_frequency` matches on the location alone, so its
    /// answer does not depend on the segment's state. A `lookup` would be
    /// refused outright once the segment is `Locked` or `AwaitingRelease`, and
    /// an assertion built on one is vacuous exactly when it matters.
    fn fill_one_segment(
        layer: &IoUringDiskLayer,
        hashtable: &MultiChoiceHashtable,
    ) -> (Vec<String>, Vec<ItemLocation>, u32) {
        let verifier = IoUringPoolVerifier { pool: &layer.pool };
        let ttl = Duration::from_secs(3600);

        const ITEMS: usize = 5;
        let mut keys = Vec::new();
        let mut locations = Vec::new();
        let mut segment_id = None;
        for i in 0..ITEMS {
            let key = format!("key_{i:02}");
            let location = layer
                .write_item_with_buffers(key.as_bytes(), b"value", b"", ttl)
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
            locations.push(location);
        }
        (keys, locations, segment_id.expect("at least one item"))
    }

    /// Assert that none of `locations` is still indexed.
    ///
    /// Location-matched, so unlike [`assert_all_removed`] this stays honest on
    /// a segment whose state the key verifier refuses.
    ///
    /// Only `mod interposed` uses this, and that module is compiled out under
    /// the model checkers, so the helper has to carry the same gate or it is
    /// dead code there.
    #[cfg(all(not(feature = "loom"), not(feature = "shuttle")))]
    fn assert_none_indexed(
        hashtable: &MultiChoiceHashtable,
        keys: &[String],
        locations: &[ItemLocation],
    ) {
        for (key, location) in keys.iter().zip(locations) {
            assert!(
                hashtable
                    .get_item_frequency(key.as_bytes(), location.to_location())
                    .is_none(),
                "{key} is still indexed at a segment that is being taken away -- \
                 the sweep did not run"
            );
        }
    }

    fn assert_all_removed(
        layer: &IoUringDiskLayer,
        hashtable: &MultiChoiceHashtable,
        keys: &[String],
    ) {
        let verifier = IoUringPoolVerifier { pool: &layer.pool };
        for key in keys {
            assert!(
                hashtable.lookup(key.as_bytes(), &verifier).is_none(),
                "{key} survived the walk -- it stopped short of that item"
            );
        }
    }

    /// Two keys that share a hashtable tag and bucket. Hashed with the
    /// hashtable's seeds: `MultiChoiceHashtable` takes its tag from bits
    /// 32..44 of the key hash and, with one choice, its bucket from the low
    /// bits.
    fn colliding_keys(seeds: [u64; 4], power: u8) -> (Vec<u8>, Vec<u8>) {
        let state = ahash::RandomState::with_seeds(seeds[0], seeds[1], seeds[2], seeds[3]);
        let mask = (1u64 << power) - 1;
        let slot = |key: &[u8]| {
            let hash = state.hash_one(key);
            (((hash >> 32) & 0xFFF).max(1), hash & mask)
        };
        let first = b"collide:0".to_vec();
        let target = slot(&first);
        let second = (1u64..)
            .map(|i| format!("collide:{i}").into_bytes())
            .find(|key| slot(key) == target)
            .expect("a colliding key");
        (first, second)
    }

    /// Once a segment is flushed, a key with the same tag in the same bucket
    /// cannot be told from the stored one until the stored key is read: a
    /// write of it returns `KeyUnresolved` and changes nothing. With the
    /// stored key recorded, the other key does not resolve to its entry: a
    /// lookup misses, and an insert adds a second entry instead of replacing
    /// the first.
    #[test]
    fn a_flushed_entry_does_not_match_a_key_that_shares_its_tag() {
        let seeds = [1, 2, 3, 4];
        let hashtable = MultiChoiceHashtable::with_seeds(4, 1, seeds);
        let (stored, other) = colliding_keys(seeds, 4);
        let layer = test_layer();
        let verifier = IoUringPoolVerifier { pool: &layer.pool };
        let ttl = Duration::from_secs(3600);

        // Accepts every tag match, so a hit here shows the two keys share a
        // tag and bucket in this hashtable; otherwise the test is vacuous.
        struct AnyKey;
        impl KeyVerifier for AnyKey {
            fn verify(&self, _: &[u8], _: Location, _: bool) -> bool {
                true
            }
        }

        let location = layer
            .write_item_with_buffers(&stored, b"value", b"", ttl)
            .expect("write");
        let _ = hashtable
            .insert(&stored, location.to_location(), &verifier)
            .expect("insert");
        let segment_id = location.segment_id(layer.pool.layout());
        assert_eq!(
            hashtable.lookup(&other, &AnyKey).map(|(l, _)| l),
            Some(location.to_location()),
            "the keys do not collide in this hashtable; the test is vacuous"
        );
        layer.seal_and_queue_flush(segment_id);
        assert_eq!(layer.take_flush_queue().len(), 1);
        layer.complete_flush(segment_id);
        assert!(!layer.pool.get(segment_id).unwrap().has_write_buffer());

        let other_location = layer
            .write_item_with_buffers(&other, b"other", b"", ttl)
            .expect("write");
        assert_eq!(
            hashtable.insert(&other, other_location.to_location(), &verifier),
            Err(CacheError::KeyUnresolved(location.to_location())),
            "an insert decided without reading the flushed entry's key"
        );

        let memo = crate::KeyMemo::new();
        memo.record(location.to_location(), Some(stored.clone()));
        crate::with_key_memo(&memo, || {
            assert_eq!(
                hashtable.lookup(&stored, &verifier).map(|(l, _)| l),
                Some(location.to_location())
            );
            assert!(
                hashtable.lookup(&other, &verifier).is_none(),
                "a key resolved to another key's flushed entry"
            );
            assert_eq!(
                hashtable
                    .insert(&other, other_location.to_location(), &verifier)
                    .expect("insert"),
                crate::Displaced::new(),
                "the insert replaced another key's flushed entry"
            );
            assert_eq!(
                hashtable.lookup(&stored, &verifier).map(|(l, _)| l),
                Some(location.to_location()),
                "the flushed key lost its entry"
            );
        });
    }

    /// The flush hands `[0, settled_write_offset)` to the kernel, which is
    /// whole only because every item in an io_uring segment was copied in
    /// one shot, under the append gate. A streamed write, whose value is
    /// received after it leaves the gate, would let a flush write a
    /// half-received value to disk, so the layer must keep refusing one.
    #[test]
    fn the_layer_refuses_a_streamed_write_so_a_flush_sees_only_whole_items() {
        let layer = test_layer();
        let result = layer.begin_write_item(b"key", 4096, b"", Duration::from_secs(60));
        assert!(
            matches!(result, Err(CacheError::Unsupported)),
            "a streamed write must not reach a segment the flush snapshots"
        );
    }

    fn test_layer() -> IoUringDiskLayer {
        IoUringDiskLayerBuilder::new()
            .pool_id(2)
            .segment_size(64 * 1024)
            .segment_count(4)
            .build()
    }

    /// A value served zero-copy from the write buffer stays intact across the
    /// flush completing. `complete_flush` detaches the buffer, but it returns
    /// to the pool, where the next segment writes over it, only when the
    /// `ValueRef` drops.
    #[test]
    fn a_buffer_read_outlives_the_flush_of_its_segment() {
        let layer = test_layer();
        let hashtable = MultiChoiceHashtable::new(10);
        let (keys, locations, segment_id) = fill_one_segment(&layer, &hashtable);
        let segment = layer.pool.get(segment_id).expect("segment");
        let free_before = layer.buffer_pool.lock().unwrap().available();

        layer.seal_and_queue_flush(segment_id);
        let requests = layer.take_flush_queue();
        assert_eq!(requests.len(), 1);

        let value = layer
            .read_from_buffer(locations[0], keys[0].as_bytes())
            .expect("served from the write buffer");
        layer.complete_flush(segment_id);

        assert!(!segment.has_write_buffer(), "reads go to disk from now on");
        assert_eq!(
            layer.buffer_pool.lock().unwrap().available(),
            free_before,
            "the buffer went back to the pool under a live ValueRef"
        );
        assert_eq!(&value[..], b"value");

        drop(value);
        assert_eq!(
            layer.buffer_pool.lock().unwrap().available(),
            free_before + 1
        );
        assert_eq!(segment.ref_count(), 0);
    }

    /// A condemned segment freed by the last plain reader returns its write
    /// buffer to the pool.
    #[test]
    fn the_last_reader_of_a_condemned_segment_returns_its_buffer() {
        let layer = test_layer();
        let hashtable = MultiChoiceHashtable::new(10);
        let (keys, locations, segment_id) = fill_one_segment(&layer, &hashtable);
        let segment = layer.pool.get(segment_id).expect("segment");
        let free_before = layer.buffer_pool.lock().unwrap().available();

        let value = layer
            .read_from_buffer(locations[0], keys[0].as_bytes())
            .expect("served from the write buffer");
        let state = segment.state();
        assert!(segment.cas_metadata(state, State::Draining, None, None));
        layer.process_evicted_segment(segment_id, &hashtable);
        assert_eq!(segment.state(), State::AwaitingRelease);
        assert_eq!(
            layer.buffer_pool.lock().unwrap().available(),
            free_before,
            "the buffer went back to the pool under a live ValueRef"
        );

        drop(value);
        assert_eq!(segment.state(), State::Free);
        assert_eq!(
            layer.buffer_pool.lock().unwrap().available(),
            free_before + 1,
            "the buffer leaked when a reader freed the segment"
        );
    }

    /// The layer keeps accepting writes once it is full: each eviction frees a
    /// segment and the next write lands in it. The layer seals a full
    /// segment itself before it appends the next, so the bucket chain must
    /// link a tail that is already sealed; without that link the first
    /// eviction left the bucket with no head, and every later eviction failed
    /// and every write after it was `OutOfMemory`.
    #[test]
    fn writes_continue_through_repeated_eviction() {
        let layer = test_layer();
        let hashtable = MultiChoiceHashtable::new(12);
        let verifier = IoUringPoolVerifier { pool: &layer.pool };
        let ttl = Duration::from_secs(3600);
        let value = vec![b'v'; 4096];

        let mut evictions = 0;
        for i in 0..400 {
            let key = format!("key_{i:04}");
            let location = loop {
                match layer.write_item_with_buffers(key.as_bytes(), &value, b"", ttl) {
                    Ok(location) => break location,
                    Err(CacheError::OutOfMemory) => {
                        for request in layer.take_flush_queue() {
                            layer.complete_flush(request.segment_id);
                        }
                        assert!(
                            layer.evict(&hashtable),
                            "write {i}: the layer is full and eviction found nothing \
                             after {evictions} evictions"
                        );
                        evictions += 1;
                    }
                    Err(e) => panic!("write {i}: {e:?}"),
                }
            };
            let _ = hashtable
                .insert(key.as_bytes(), location.to_location(), &verifier)
                .expect("insert");
        }
        assert!(
            evictions > 4,
            "the test must evict more than once: {evictions}"
        );
    }

    /// Writes spread over more TTL buckets than the layer has segments leave
    /// every segment the only one of its bucket, its Live write segment.
    /// Eviction then evicts the oldest of them, write buffer and all, so
    /// each write that finds the layer full makes room (CRUCIBLE-138).
    #[test]
    fn writes_spread_over_more_ttl_buckets_than_segments_keep_evicting() {
        let layer = test_layer();
        let hashtable = MultiChoiceHashtable::new(12);
        let verifier = IoUringPoolVerifier { pool: &layer.pool };
        let segments = layer.pool.segment_count();
        let buckets = 2 * segments;
        let value = vec![b'v'; 4096];
        let buffers = layer.write_buffers_available();

        let mut evictions = 0;
        let mut written = Vec::new();
        for i in 0..40 * buckets {
            let key = format!("key_{i:05}");
            // Range 1 of the TTL buckets is 128 s wide.
            let ttl = Duration::from_secs(2048 + 128 * (i % buckets) as u64 + 64);
            let location = loop {
                match layer.write_item_with_buffers(key.as_bytes(), &value, b"", ttl) {
                    Ok(location) => break location,
                    Err(CacheError::OutOfMemory) => {
                        for request in layer.take_flush_queue() {
                            layer.complete_flush(request.segment_id);
                        }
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

        // The newest writes, in the segments evicted last, are readable
        // from their write buffers.
        for (key, location) in &written[written.len() - (segments - 1)..] {
            assert!(
                layer.read_from_buffer(*location, key.as_bytes()).is_some(),
                "{key}, one of the newest writes, is gone"
            );
        }

        // Every evicted segment returned its write buffer.
        for request in layer.take_flush_queue() {
            layer.complete_flush(request.segment_id);
        }
        // Each refused write allows one sole eviction: empty the tier.
        layer.buckets.note_refused();
        while layer.evict(&hashtable) {
            layer.buckets.note_refused();
        }
        assert_eq!(
            layer.write_buffers_available(),
            buffers,
            "an evicted sole segment kept its write buffer"
        );
    }

    /// A range 1 TTL, one TTL bucket per `bucket` (range 1 is 128 s wide).
    fn ttl_of_bucket(bucket: usize) -> Duration {
        Duration::from_secs(2048 + 128 * bucket as u64 + 64)
    }

    /// As the mmap tier's test of that name: with every segment its TTL
    /// bucket's only one, none is evicted while the tier has a free
    /// segment, nor once full while each still has room; a refused write
    /// allows one eviction (CRUCIBLE-138).
    #[test]
    fn sole_segments_are_evicted_only_after_a_refused_write() {
        let layer = IoUringDiskLayerBuilder::new()
            .pool_id(2)
            .segment_size(64 * 1024)
            .segment_count(4)
            .write_buffer_count(4)
            .build();
        let hashtable = MultiChoiceHashtable::new(12);
        let segments = layer.pool.segment_count();

        for bucket in 0..segments {
            let key = format!("first_{bucket}");
            layer
                .write_item_with_buffers(key.as_bytes(), b"v", b"", ttl_of_bucket(bucket))
                .expect("write");
            assert!(
                !layer.evict(&hashtable),
                "evicted a sole segment with {} free segments",
                layer.free_segment_count()
            );
        }
        assert_eq!(layer.free_segment_count(), 0);
        for bucket in 0..segments {
            let key = format!("second_{bucket}");
            layer
                .write_item_with_buffers(key.as_bytes(), b"v", b"", ttl_of_bucket(bucket))
                .expect("a full tier whose segments have room takes the write");
        }
        assert!(!layer.evict(&hashtable), "evicted a full tier with room");

        let ttl = ttl_of_bucket(segments);
        assert!(matches!(
            layer.write_item_with_buffers(b"new", b"v", b"", ttl),
            Err(CacheError::OutOfMemory)
        ));
        assert!(layer.evict(&hashtable), "a refused write evicted nothing");
        layer
            .write_item_with_buffers(b"new", b"v", b"", ttl)
            .expect("the write after the eviction");
        assert!(!layer.evict(&hashtable), "one refusal evicted twice");
    }

    /// One TTL range with every flush held back: each sealed segment holds
    /// its buffer until its flush completes. A write that then finds no
    /// buffer is refused without raising the flag that lets a sole segment
    /// be evicted, and writes go on once the flushes complete
    /// (CRUCIBLE-138). `TieredCache` evicts a disk tier only when it has no
    /// free segment, so it evicts nothing here
    /// (`ttl_spread_tests::a_slow_disk_does_not_empty_an_io_uring_tier_with_room`).
    #[test]
    fn flushes_in_flight_holding_every_buffer_raise_no_flag() {
        let layer = IoUringDiskLayerBuilder::new()
            .pool_id(2)
            .segment_size(64 * 1024)
            .segment_count(32)
            .write_buffer_count(4)
            .build();
        let ttl = Duration::from_secs(3600);
        let value = vec![b'v'; 4096];
        let mut written = 0;
        loop {
            let key = format!("k_{written}");
            match layer.write_item_with_buffers(key.as_bytes(), &value, b"", ttl) {
                Ok(_) => written += 1,
                Err(CacheError::OutOfMemory) => break,
                Err(e) => panic!("{e:?}"),
            }
        }
        assert!(written > 0);
        assert_eq!(layer.write_buffers_available(), 0);
        let free = layer.free_segment_count();
        assert!(free > 0);
        assert!(!layer.write_refused(), "a buffer refusal raised the flag");
        assert_eq!(layer.free_segment_count(), free);

        let flushes = layer.take_flush_queue();
        assert_eq!(flushes.len(), layer.write_buffers_total());
        for request in flushes {
            layer.complete_flush(request.segment_id);
        }
        layer
            .write_item_with_buffers(b"after", &value, b"", ttl)
            .expect("the write after the flushes");
    }

    /// A reset cancels queued flushes, dropping the segment reference each
    /// holds. A reference left behind keeps the segment from ever reaching
    /// `ref_count == 0`, so its next eviction condemns it and nothing frees it.
    #[test]
    fn reset_drops_the_references_of_queued_flushes() {
        let layer = test_layer();
        let hashtable = MultiChoiceHashtable::new(10);
        let (_keys, _locations, segment_id) = fill_one_segment(&layer, &hashtable);
        let segment = layer.pool.get(segment_id).expect("segment");

        layer.seal_and_queue_flush(segment_id);
        assert_eq!(segment.ref_count(), 1, "the queued flush holds the segment");

        layer.reset();
        assert_eq!(segment.ref_count(), 0);
        let pool = layer.buffer_pool.lock().unwrap();
        assert_eq!(pool.available(), pool.total(), "every buffer is back");
    }

    /// A buffer read through a location from an earlier incarnation misses
    /// and hands back its pin and reference: the bytes at that offset belong
    /// to the segment's next owner.
    #[test]
    fn a_buffer_read_rejects_a_stale_incarnation() {
        let layer = test_layer();
        let hashtable = MultiChoiceHashtable::new(10);
        let (keys, locations, segment_id) = fill_one_segment(&layer, &hashtable);
        let segment = layer.pool.get(segment_id).expect("segment");

        let (pool_id, _, incarnation, offset) = locations[0].unpack(layer.pool.layout());
        let stale = ItemLocation::new(
            layer.pool.layout(),
            pool_id,
            segment_id,
            incarnation.wrapping_add(1) & 0x3F,
            offset,
        );
        assert!(layer.read_from_buffer(stale, keys[0].as_bytes()).is_none());
        assert_eq!(segment.ref_count(), 0);
        assert!(
            layer
                .read_from_buffer(locations[0], keys[0].as_bytes())
                .is_some(),
            "the current location still reads"
        );
    }

    /// A flush in flight holds its segment: eviction condemns rather than
    /// frees it, and the flush's completion frees it.
    #[test]
    fn eviction_waits_out_an_in_flight_flush() {
        let layer = test_layer();
        let hashtable = MultiChoiceHashtable::new(10);
        let (_keys, _locations, segment_id) = fill_one_segment(&layer, &hashtable);
        let segment = layer.pool.get(segment_id).expect("segment");
        let free_before = layer.buffer_pool.lock().unwrap().available();

        layer.seal_and_queue_flush(segment_id);
        let requests = layer.take_flush_queue();
        assert_eq!(requests.len(), 1, "the flush is in flight");

        let state = segment.state();
        assert!(segment.cas_metadata(state, State::Draining, None, None));
        layer.process_evicted_segment(segment_id, &hashtable);
        assert_eq!(segment.state(), State::AwaitingRelease);
        assert_eq!(
            layer.buffer_pool.lock().unwrap().available(),
            free_before,
            "the buffer went back to the pool while the kernel reads from it"
        );

        layer.complete_flush(segment_id);
        assert_eq!(segment.state(), State::Free);
        assert_eq!(
            layer.buffer_pool.lock().unwrap().available(),
            free_before + 1
        );
    }

    /// A full segment whose `prev` link is rewritten between the seal's read
    /// of its metadata and its CAS -- the bucket's head being evicted under
    /// the chain mutex, say -- is still sealed and queued for flush. A seal
    /// that gave up on the changed word would leave the segment to be sealed
    /// by the next append, which queues no flush, so its items would never
    /// reach the disk.
    #[test]
    #[cfg(not(feature = "shuttle"))]
    fn a_seal_racing_a_chain_pointer_rewrite_still_queues_the_flush() {
        use crate::segment::interpose;
        use std::cell::Cell;
        use std::rc::Rc;

        let layer = test_layer();
        let location = layer
            .write_item(b"key", b"value", b"", Duration::from_secs(60))
            .expect("write");
        let segment_id = location.segment_id(layer.pool.layout());
        let segment = layer.pool.get(segment_id).expect("segment");
        assert_eq!(segment.state(), State::Live);
        assert_eq!(segment.prev(), None);

        let ran = Rc::new(Cell::new(false));
        {
            let flag = Rc::clone(&ran);
            let ptr: *const DiskSegmentMeta = segment;
            let _hook = interpose::install(Box::new(move |phase| {
                if phase == interpose::CAS_AFTER_LOAD && !flag.replace(true) {
                    // SAFETY: the layer outlives the hook.
                    unsafe { &*ptr }.set_chain_ids(None, Some(3));
                }
            }));
            layer.seal_and_queue_flush(segment_id);
        }
        assert!(ran.get(), "the chain pointer must have been rewritten");
        assert_eq!((segment.state(), segment.prev()), (State::Sealed, Some(3)));
        let requests = layer.take_flush_queue();
        assert_eq!(
            requests.iter().map(|r| r.segment_id).collect::<Vec<_>>(),
            vec![segment_id],
            "the sealed segment was not queued for flush"
        );
        layer.complete_flush(segment_id);
    }

    /// Every segment that is sealed and still holds its write buffer, with
    /// how many of `queued` name it. A sealed segment is flushed once: none
    /// is a segment whose buffer is never returned, two is a double free.
    fn sealed_flush_counts(layer: &IoUringDiskLayer, queued: &[FlushRequest]) -> Vec<(u32, usize)> {
        (0..layer.pool.segment_count() as u32)
            .filter(|&id| {
                let segment = layer.pool.get(id).expect("segment");
                segment.state() == State::Sealed && segment.has_write_buffer()
            })
            .map(|id| (id, queued.iter().filter(|r| r.segment_id == id).count()))
            .collect()
    }

    /// A writer whose segment an evictor seals (the first step of
    /// `TtlBucket::evict_sole_segment`) between choosing it and appending
    /// writes to another segment: without the `Live` check under its
    /// reference, it appended into a segment the evictor was about to sweep
    /// and free (CRUCIBLE-138).
    #[test]
    #[cfg(not(feature = "shuttle"))]
    fn a_write_that_finds_its_segment_sealed_appends_elsewhere() {
        use crate::segment::interpose;
        use std::cell::Cell;
        use std::rc::Rc;

        let layer = test_layer();
        let ttl = Duration::from_secs(3600);
        let first = layer
            .write_item(b"a", b"v", b"", ttl)
            .expect("write")
            .segment_id(layer.pool.layout());
        let layer_ptr: *const IoUringDiskLayer = &layer;
        let ran = Rc::new(Cell::new(false));
        let flag = Rc::clone(&ran);
        let hook = interpose::install(Box::new(move |phase| {
            if phase == interpose::WRITE_BEFORE_APPEND && !flag.replace(true) {
                // SAFETY: the layer outlives the hook, dropped below.
                let layer = unsafe { &*layer_ptr };
                assert!(layer.pool.get(first).unwrap().cas_metadata(
                    State::Live,
                    State::Sealed,
                    None,
                    None
                ));
            }
        }));
        let second = layer
            .write_item(b"b", b"v", b"", ttl)
            .expect("write")
            .segment_id(layer.pool.layout());
        drop(hook);
        assert!(ran.get());
        assert_ne!(
            first, second,
            "appended into a segment the evictor had sealed"
        );
    }

    /// Two writers that find one segment full: the first seals it and
    /// appends a new one, and the second, whose seal then fails, writes to
    /// the new one rather than appending a third after it. The pool has two
    /// segments, so a writer that reserved one before looking at the tail
    /// would fail.
    #[test]
    #[cfg(not(feature = "shuttle"))]
    fn two_writers_on_a_full_segment_leave_no_segment_sealed_without_a_flush() {
        use crate::segment::interpose;
        use std::cell::Cell;
        use std::rc::Rc;

        let layer = IoUringDiskLayerBuilder::new()
            .pool_id(2)
            .segment_size(64 * 1024)
            .segment_count(2)
            .build();
        let ttl = Duration::from_secs(60);
        // 40 KiB in a 64 KiB segment, so neither 30 KiB write fits after it,
        // and both fit in the next segment.
        let first = layer
            .write_item(b"a", &[0u8; 40 * 1024], b"", ttl)
            .expect("write");
        let full = first.segment_id(layer.pool.layout());
        let value = vec![0u8; 30 * 1024];

        // The outer write chooses `full` and stalls; the nested one finds
        // it full too, seals it and appends the next segment.
        let other = Rc::new(Cell::new(None));
        let outer = {
            let other = Rc::clone(&other);
            let ptr: *const IoUringDiskLayer = &layer;
            let _hook = interpose::install(Box::new(move |phase| {
                if phase == interpose::WRITE_BEFORE_APPEND && other.get().is_none() {
                    // SAFETY: the layer outlives the hook guard.
                    let layer = unsafe { &*ptr };
                    let value = [0u8; 30 * 1024];
                    other.set(Some(
                        layer.write_item(b"b", &value, b"", ttl).expect("write"),
                    ));
                }
            }));
            layer.write_item(b"c", &value, b"", ttl).expect("write")
        };
        let other = other.get().expect("the hook ran");
        let next = other.segment_id(layer.pool.layout());
        assert_ne!(next, full, "the nested write did not find the segment full");

        let queued = layer.take_flush_queue();
        assert_eq!(
            sealed_flush_counts(&layer, &queued),
            vec![(full, 1)],
            "a segment was sealed without a flush, or flushed twice"
        );
        assert_eq!(
            outer.segment_id(layer.pool.layout()),
            next,
            "the stalled write did not use the segment the other appended"
        );
        for request in &queued {
            layer.complete_flush(request.segment_id);
        }
    }

    /// An append that seals the bucket's Live tail by linking after it --
    /// the tail no writer found full -- queues the tail's flush, since no
    /// writer did.
    #[test]
    fn an_append_that_seals_a_live_tail_queues_its_flush() {
        let layer = test_layer();
        let ttl = Duration::from_secs(60);
        let location = layer.write_item(b"a", b"v", b"", ttl).expect("write");
        let tail = location.segment_id(layer.pool.layout());
        let bucket_index = layer.buckets.get_bucket_index(ttl);
        let bucket_ttl = layer.buckets.get_bucket_by_index(bucket_index).ttl();

        // As a writer whose look at the tail found it unwritable, though it
        // is writable now: it was still `Linking`, say.
        let next = layer
            .allocate_segment_for_bucket(bucket_index, bucket_ttl, Some(tail))
            .expect("allocate");
        assert_ne!(next, tail);
        assert_eq!(layer.pool.get(tail).unwrap().state(), State::Sealed);

        let queued = layer.take_flush_queue();
        assert_eq!(sealed_flush_counts(&layer, &queued), vec![(tail, 1)]);
        assert_eq!(
            queued[0].data_len,
            layer.pool.get(tail).unwrap().settled_write_offset()
        );
        layer.complete_flush(tail);
        assert!(!layer.pool.get(tail).unwrap().has_write_buffer());
    }

    /// An append that seals an expired Live tail queues no flush: its items
    /// are already misses. Expiry takes it and returns its buffer.
    #[test]
    fn an_append_that_seals_an_expired_tail_leaves_it_to_expiry() {
        let clock = crate::clock::TestClock::start();
        let layer = test_layer();
        let hashtable = MultiChoiceHashtable::new(10);
        let ttl = Duration::from_secs(10);
        let location = layer.write_item(b"a", b"v", b"", ttl).expect("write");
        let tail = location.segment_id(layer.pool.layout());
        let free_buffers = layer.write_buffers_available();

        crate::clock::set_virtual_now(clock.now() + 100);
        layer.write_item(b"b", b"v", b"", ttl).expect("write");
        assert_eq!(layer.pool.get(tail).unwrap().state(), State::Sealed);
        assert!(layer.take_flush_queue().is_empty());

        assert_eq!(layer.expire(&hashtable), 1);
        assert_eq!(layer.write_buffers_available(), free_buffers);
    }

    /// Several writers on one bucket: every segment sealed is queued for
    /// flush exactly once. An append that seals a Live tail without queueing
    /// its flush leaves that segment holding its write buffer.
    #[test]
    #[cfg(not(feature = "shuttle"))]
    fn concurrent_writers_on_one_bucket_queue_one_flush_per_sealed_segment() {
        const THREADS: usize = 4;
        const ROUNDS: usize = 20;
        let ttl = Duration::from_secs(600);
        for round in 0..ROUNDS {
            // Room for every item, so nothing is evicted.
            let layer = IoUringDiskLayerBuilder::new()
                .pool_id(2)
                .segment_size(64 * 1024)
                .segment_count(256)
                .write_buffer_count(256)
                .build();
            std::thread::scope(|s| {
                for t in 0..THREADS {
                    let layer = &layer;
                    s.spawn(move || {
                        let value = [0u8; 4000];
                        for i in 0..1000 / THREADS {
                            layer
                                .write_item(format!("{t}-{i}").as_bytes(), &value, b"", ttl)
                                .expect("write");
                        }
                    });
                }
            });
            let queued = layer.take_flush_queue();
            let counts = sealed_flush_counts(&layer, &queued);
            let wrong: Vec<_> = counts.iter().filter(|(_, n)| *n != 1).collect();
            assert!(
                wrong.is_empty(),
                "round {round}: sealed segments not queued exactly once: {wrong:?}"
            );
            assert_eq!(
                counts.len(),
                queued.len(),
                "round {round}: a queued segment is not sealed"
            );
            for request in &queued {
                layer.complete_flush(request.segment_id);
            }
            // The bucket's tail is the only segment left with a buffer.
            assert_eq!(
                layer.write_buffers_available(),
                layer.write_buffers_total() - 1,
                "round {round}"
            );
        }
    }

    /// The key check a lookup makes at `location`.
    #[cfg(not(feature = "shuttle"))]
    fn check_at(layer: &IoUringDiskLayer, location: ItemLocation, key: &[u8]) -> crate::Verdict {
        let (_, id, incarnation, offset) = location.unpack(layer.pool.layout());
        layer.pool.get(id).expect("segment").check_key_guarded(
            location.to_location(),
            offset,
            key,
            false,
            incarnation,
        )
    }

    /// A small write that has seen its segment `Live`, and stalls before its
    /// append enters the gate while a larger write seals the segment and
    /// takes the flush's snapshot, appends to another segment. It appended
    /// past the snapshot, was answered Ok, and was a miss once the flush
    /// completed (CRUCIBLE-139).
    #[test]
    #[cfg(not(feature = "shuttle"))]
    fn a_write_stalled_across_a_seal_does_not_append_past_the_flush_snapshot() {
        use crate::segment::interpose;
        use std::cell::Cell;
        use std::rc::Rc;

        let layer = test_layer();
        let ttl = Duration::from_secs(60);
        // 40 KiB in a 64 KiB segment: a 30 KiB write does not fit after it,
        // a small one does.
        let first = layer
            .write_item(b"a", &[0u8; 40 * 1024], b"", ttl)
            .expect("write");
        let full = first.segment_id(layer.pool.layout());

        let ran = Rc::new(Cell::new(false));
        let small = {
            let ran = Rc::clone(&ran);
            let ptr: *const IoUringDiskLayer = &layer;
            let _hook = interpose::install(Box::new(move |phase| {
                if phase == interpose::APPEND_BEFORE_ENTER && !ran.replace(true) {
                    // SAFETY: the layer outlives the hook guard.
                    let layer = unsafe { &*ptr };
                    layer
                        .write_item(b"b", &[0u8; 30 * 1024], b"", ttl)
                        .expect("write");
                }
            }));
            layer.write_item(b"c", b"small", b"", ttl).expect("write")
        };
        assert!(ran.get(), "the hook did not run; the test is vacuous");

        let queued = layer.take_flush_queue();
        assert_eq!(sealed_flush_counts(&layer, &queued), vec![(full, 1)]);
        let (_, id, _, offset) = small.unpack(layer.pool.layout());
        assert!(
            !(id == full && offset >= queued[0].data_len),
            "appended at {offset}, past the flush snapshot of {}",
            queued[0].data_len
        );
        layer.complete_flush(full);
        assert_eq!(
            check_at(&layer, small, b"c"),
            crate::Verdict::Match,
            "the write answered Ok is lost once the flush completes"
        );
    }

    /// The segments a flush request in `queued` names that are not sealed.
    #[cfg(not(feature = "shuttle"))]
    fn flushes_of_unsealed_segments(layer: &IoUringDiskLayer, queued: &[FlushRequest]) -> Vec<u32> {
        queued
            .iter()
            .map(|r| r.segment_id)
            .filter(|&id| layer.pool.get(id).expect("segment").state() != State::Sealed)
            .collect()
    }

    /// A writer that found its segment full seals it, and stalls before the
    /// flush pins it, while expiry frees the segment and another bucket
    /// reuses it. The flush pinned the new incarnation: it queued the
    /// flush of a `Live` segment, and its completion detached the buffer
    /// that segment's writes still go to (CRUCIBLE-139).
    #[test]
    #[cfg(not(feature = "shuttle"))]
    fn a_seal_by_a_writer_does_not_flush_a_segment_reused_before_the_pin() {
        use crate::segment::interpose;
        use std::cell::Cell;
        use std::rc::Rc;

        let clock = crate::clock::TestClock::start();
        let layer = test_layer();
        let hashtable = MultiChoiceHashtable::new(10);
        let segments = layer.free_segment_count();
        // Long-lived buckets of one segment each, and one short-lived
        // segment, fill the layer.
        for i in 0..segments as u64 - 1 {
            layer
                .write_item(b"long", b"v", b"", Duration::from_secs(500 + 8 * i))
                .expect("write");
        }
        let short = Duration::from_secs(4);
        let sealed = layer
            .write_item(b"a", &[0u8; 40 * 1024], b"", short)
            .expect("write")
            .segment_id(layer.pool.layout());
        assert_eq!(layer.free_segment_count(), 0);

        let other = Rc::new(Cell::new(None));
        {
            let other = Rc::clone(&other);
            let ran = Cell::new(false);
            let layer_ptr: *const IoUringDiskLayer = &layer;
            let ht: *const MultiChoiceHashtable = &hashtable;
            let now = clock.now();
            let _hook = interpose::install(Box::new(move |phase| {
                if phase == interpose::FLUSH_BEFORE_PIN && !ran.replace(true) {
                    // SAFETY: both outlive the hook guard.
                    let (layer, ht) = unsafe { (&*layer_ptr, &*ht) };
                    crate::clock::set_virtual_now(now + 100);
                    layer.expire(ht);
                    // Reuses the sealed segment if expiry freed it.
                    other.set(
                        layer
                            .write_item(b"other", b"v", b"", Duration::from_secs(3600))
                            .ok(),
                    );
                }
            }));
            // Does not fit: seals the segment. Nothing is left to write it
            // to, so the write itself may fail.
            let _ = layer.write_item(b"b", &[0u8; 30 * 1024], b"", short);
        }

        let queued = layer.take_flush_queue();
        assert_eq!(
            flushes_of_unsealed_segments(&layer, &queued),
            Vec::<u32>::new(),
            "a flush was queued for a segment that is not sealed"
        );
        for request in &queued {
            layer.complete_flush(request.segment_id);
        }
        if let Some(other) = other.get()
            && other.segment_id(layer.pool.layout()) == sealed
        {
            assert!(
                layer.pool.get(sealed).unwrap().has_write_buffer(),
                "the reused segment lost the buffer its writes go to"
            );
        }
    }

    /// The same window for a tail sealed by the append that links a segment
    /// after it, which holds no reference on the tail: evicted, freed and
    /// reused by another bucket before the flush pins it, the tail is pinned
    /// in its next incarnation, and no flush may be queued for that.
    #[test]
    #[cfg(not(feature = "shuttle"))]
    fn a_seal_by_a_link_does_not_flush_a_segment_reused_before_the_pin() {
        use crate::segment::interpose;
        use std::cell::Cell;
        use std::rc::Rc;

        let layer = test_layer();
        let hashtable = MultiChoiceHashtable::new(10);
        let segments = layer.free_segment_count();
        let ttl = Duration::from_secs(60);
        let tail = layer
            .write_item(b"a", b"v", b"", ttl)
            .expect("write")
            .segment_id(layer.pool.layout());
        // Buckets of one segment each fill all but one segment.
        for i in 0..segments as u64 - 2 {
            layer
                .write_item(b"long", b"v", b"", Duration::from_secs(500 + 8 * i))
                .expect("write");
        }
        assert_eq!(layer.free_segment_count(), 1);
        let bucket_index = layer.buckets.get_bucket_index(ttl);
        let bucket_ttl = layer.buckets.get_bucket_by_index(bucket_index).ttl();

        let other = Rc::new(Cell::new(None));
        {
            let other = Rc::clone(&other);
            let ran = Cell::new(false);
            let layer_ptr: *const IoUringDiskLayer = &layer;
            let ht: *const MultiChoiceHashtable = &hashtable;
            let _hook = interpose::install(Box::new(move |phase| {
                if phase == interpose::FLUSH_BEFORE_PIN && !ran.replace(true) {
                    // SAFETY: both outlive the hook guard.
                    let (layer, ht) = unsafe { (&*layer_ptr, &*ht) };
                    // The tail's bucket is the only one with two segments,
                    // so its head, the tail just sealed, is evicted.
                    assert!(layer.evict(ht), "nothing evicted");
                    other.set(Some(
                        layer
                            .write_item(b"other", b"v", b"", Duration::from_secs(3600))
                            .expect("write"),
                    ));
                }
            }));
            // As a writer whose look at the tail found it unwritable.
            layer
                .allocate_segment_for_bucket(bucket_index, bucket_ttl, Some(tail))
                .expect("allocate");
        }

        let other = other.get().expect("the hook ran");
        assert_eq!(
            other.segment_id(layer.pool.layout()),
            tail,
            "the other bucket did not reuse the evicted tail; the test is vacuous"
        );
        let queued = layer.take_flush_queue();
        assert_eq!(
            flushes_of_unsealed_segments(&layer, &queued),
            Vec::<u32>::new(),
            "a flush was queued for a segment that is not sealed"
        );
        for request in &queued {
            layer.complete_flush(request.segment_id);
        }
        assert!(layer.pool.get(tail).unwrap().has_write_buffer());
        assert_eq!(check_at(&layer, other, b"other"), crate::Verdict::Match);
    }

    /// As above, with the reused tail sealed by its new bucket's writer before
    /// the flush pins it: the state is `Sealed` again, and only the generation
    /// tells that this seal's flush is already queued.
    #[test]
    #[cfg(not(feature = "shuttle"))]
    fn a_seal_by_a_link_does_not_flush_again_a_segment_reused_and_sealed() {
        use crate::segment::interpose;
        use std::cell::Cell;
        use std::rc::Rc;

        let layer = test_layer();
        let hashtable = MultiChoiceHashtable::new(10);
        let segments = layer.free_segment_count();
        let ttl = Duration::from_secs(60);
        let tail = layer
            .write_item(b"a", b"v", b"", ttl)
            .expect("write")
            .segment_id(layer.pool.layout());
        // Buckets of one segment each fill all but one segment.
        for i in 0..segments as u64 - 2 {
            layer
                .write_item(b"long", b"v", b"", Duration::from_secs(500 + 8 * i))
                .expect("write");
        }
        assert_eq!(layer.free_segment_count(), 1);
        let bucket_index = layer.buckets.get_bucket_index(ttl);
        let bucket_ttl = layer.buckets.get_bucket_by_index(bucket_index).ttl();

        let other = Rc::new(Cell::new(None));
        {
            let other = Rc::clone(&other);
            let ran = Cell::new(false);
            let layer_ptr: *const IoUringDiskLayer = &layer;
            let ht: *const MultiChoiceHashtable = &hashtable;
            let _hook = interpose::install(Box::new(move |phase| {
                if phase == interpose::FLUSH_BEFORE_PIN && !ran.replace(true) {
                    // SAFETY: both outlive the hook guard.
                    let (layer, ht) = unsafe { (&*layer_ptr, &*ht) };
                    // The tail's bucket is the only one with two segments,
                    // so its head, the tail just sealed, is evicted.
                    assert!(layer.evict(ht), "nothing evicted");
                    other.set(Some(
                        layer
                            .write_item(b"other", &[0u8; 40 * 1024], b"", Duration::from_secs(3600))
                            .expect("write"),
                    ));
                    // Does not fit: seals the reused segment and queues its
                    // flush. No segment is free, so the write itself fails.
                    let _ =
                        layer.write_item(b"big", &[0u8; 30 * 1024], b"", Duration::from_secs(3600));
                }
            }));
            // As a writer whose look at the tail found it unwritable.
            layer
                .allocate_segment_for_bucket(bucket_index, bucket_ttl, Some(tail))
                .expect("allocate");
        }

        let other = other.get().expect("the hook ran");
        assert_eq!(
            other.segment_id(layer.pool.layout()),
            tail,
            "the other bucket did not reuse the evicted tail; the test is vacuous"
        );
        let queued = layer.take_flush_queue();
        assert_eq!(
            sealed_flush_counts(&layer, &queued),
            vec![(tail, 1)],
            "the reused segment was sealed once and must be flushed once"
        );
        for request in &queued {
            layer.complete_flush(request.segment_id);
        }
    }

    /// Four writers of mixed sizes on one bucket: no item answered Ok is at
    /// or past the length its segment's flush writes. Writes of one size
    /// never met the window (CRUCIBLE-139): an item that did not fit seals
    /// the segment while a smaller one that still fits is on its way in.
    #[test]
    #[cfg(not(feature = "shuttle"))]
    #[cfg_attr(miri, ignore = "thousands of threaded writes are too slow under Miri")]
    fn concurrent_mixed_size_writers_append_nothing_past_a_flush_snapshot() {
        const THREADS: usize = 4;
        const ROUNDS: usize = 10;
        const WRITES: usize = 500;
        let sizes = [100usize, 1000, 4000, 500, 8000];
        let ttl = Duration::from_secs(600);
        let mut late = Vec::new();
        for _ in 0..ROUNDS {
            // Room for every item, so nothing is evicted.
            let layer = IoUringDiskLayerBuilder::new()
                .pool_id(2)
                .segment_size(64 * 1024)
                .segment_count(256)
                .write_buffer_count(256)
                .build();
            let locations: Vec<ItemLocation> = std::thread::scope(|s| {
                let writers: Vec<_> = (0..THREADS)
                    .map(|t| {
                        let layer = &layer;
                        s.spawn(move || {
                            let value = [0u8; 8000];
                            (0..WRITES)
                                .map(|i| {
                                    let len = sizes[(i * 7 + t) % sizes.len()];
                                    layer
                                        .write_item(
                                            format!("{t}-{i}").as_bytes(),
                                            &value[..len],
                                            b"",
                                            ttl,
                                        )
                                        .expect("write")
                                })
                                .collect::<Vec<_>>()
                        })
                    })
                    .collect();
                writers
                    .into_iter()
                    .flat_map(|w| w.join().unwrap())
                    .collect()
            });
            let queued = layer.take_flush_queue();
            assert_eq!(
                flushes_of_unsealed_segments(&layer, &queued),
                Vec::<u32>::new()
            );
            let data_len: std::collections::HashMap<u32, u32> =
                queued.iter().map(|r| (r.segment_id, r.data_len)).collect();
            late.extend(locations.iter().filter_map(|location| {
                let (_, id, _, offset) = location.unpack(layer.pool.layout());
                data_len
                    .get(&id)
                    .is_some_and(|&len| offset >= len)
                    .then(|| (id, offset, data_len[&id]))
            }));
            for request in &queued {
                layer.complete_flush(request.segment_id);
            }
        }
        assert!(
            late.is_empty(),
            "items past their flush (segment, offset, data_len): {late:?}"
        );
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
        let layer = test_layer();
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
            let layer_ptr: *const IoUringDiskLayer = &layer;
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
        let layer = test_layer();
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
        let layer = test_layer();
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

    /// Deadlines are stamped on the cache's clock, as on every RAM layer.
    /// See `DiskLayer`'s `a_disk_item_expires_on_the_cache_clock`.
    #[test]
    fn a_disk_segment_deadline_is_on_the_cache_clock() {
        let clock = crate::clock::TestClock::start();
        let layer = test_layer();
        let loc = layer
            .write_item(b"key", b"value", b"", Duration::from_secs(60))
            .expect("write");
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
    fn demoting_test_layer() -> IoUringDiskLayer {
        let mut layer = IoUringDiskLayerBuilder::new()
            .pool_id(2)
            .segment_size(64 * 1024)
            .segment_count(4)
            .config(
                LayerConfig::new()
                    .with_ghosts(true)
                    .with_demotion_threshold(DEMOTION_THRESHOLD),
            )
            .build();
        layer.set_next_layer(3);
        assert!(
            layer.config.next_layer.is_some(),
            "without a next layer `determine_item_fate` ignores the frequency \
             and this test proves nothing"
        );
        layer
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
    fn evict_one_item(layer: &IoUringDiskLayer, reads: usize) -> (u8, Option<u8>) {
        let hashtable = MultiChoiceHashtable::new(10);
        let verifier = IoUringPoolVerifier { pool: &layer.pool };
        let key = b"solo";

        let location = layer
            .write_item_with_buffers(key, b"value", b"", Duration::from_secs(3600))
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
        assert!(
            segment.has_write_buffer(),
            "the exclusive arm only walks items while the staging buffer holds \
             them, so this test needs one attached"
        );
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
    /// This is #138's red proof on the io_uring tier. The exclusive arm runs
    /// under the `Locked` claim it took a few lines earlier, and
    /// `State::admits_verify_reader` refuses `Locked` -- so `get_frequency`,
    /// which resolves the key through `IoUringPoolVerifier`, returns `None`
    /// there every single time and the `unwrap_or(0)` that followed it turned
    /// the refusal into a plausible-looking zero. A zero is below any
    /// threshold, so a hot item took the ghost arm instead of the demote arm.
    ///
    /// Red proof: restore
    /// `hashtable.get_frequency(key, &IoUringPoolVerifier { pool: &self.pool })`
    /// in place of the location-matched lookup and this fails with a ghost.
    #[test]
    fn eviction_demotes_an_item_whose_frequency_clears_the_threshold() {
        let layer = demoting_test_layer();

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
        let layer = demoting_test_layer();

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

    #[test]
    fn test_empty_key_is_refused() {
        let layer = test_layer();
        let result = layer.write_item_with_buffers(b"", b"value", b"", Duration::from_secs(60));
        assert!(matches!(result, Err(CacheError::EmptyKey)));
    }

    /// A layer must accept writes again after `reset()`, with nothing left
    /// pointing at the segments it just recycled.
    ///
    /// `reset()` backs `TieredCache::reset`. Three things go stale at once here:
    ///
    /// - the TTL buckets and the per-bucket write-segment cache, which would
    ///   name `Free` segments and make the next append fail as `OutOfMemory`;
    /// - the flush queue, whose requests pair a segment id with the disk offset
    ///   that segment held when it was sealed -- submitting one after a flush
    ///   writes a recycled segment's bytes over the old segment's extent;
    /// - the write buffers, which `DiskSegmentMeta::reset` leaves attached, so
    ///   the buffer pool drains a segment's worth per flush.
    #[test]
    fn test_layer_accepts_writes_after_reset() {
        let layer = test_layer();
        let ttl = Duration::from_secs(3600);
        let value = vec![b'v'; 4096];
        let buffers_total = layer.buffer_pool.lock().unwrap().total();

        // Deep enough to fill and seal at least one segment, so the chain has
        // more than one link and the flush queue is not empty.
        for i in 0..30 {
            let key = format!("pre{i:03}");
            layer
                .write_item_with_buffers(key.as_bytes(), &value, b"", ttl)
                .expect("pre-reset write");
        }
        assert!(
            layer.buckets.total_segment_count() > 1,
            "the fill must chain more than one segment for this to test the link"
        );
        assert!(
            !layer.flush_queue.lock().unwrap().is_empty(),
            "the fill must seal a segment for this to test the flush queue"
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
                .all(|s| s.load(Ordering::Acquire) == u32::MAX),
            "no bucket may keep a cached write segment across a reset"
        );
        assert!(
            layer.take_flush_queue().is_empty(),
            "a queued flush names a recycled segment and the offset the old one \
             owned -- submitting it would corrupt that extent"
        );
        assert_eq!(
            layer.buffer_pool.lock().unwrap().available(),
            buffers_total,
            "every write buffer must return to the pool, or repeated flushes \
             starve it"
        );

        for i in 0..30 {
            let key = format!("post{i:03}");
            layer
                .write_item_with_buffers(key.as_bytes(), &value, b"", ttl)
                .unwrap_or_else(|e| panic!("write {i} after reset failed: {e:?}"));
        }
    }

    /// `release_read` must complete the condemned handoff, and the staging
    /// buffer must come back only on the path that actually frees the
    /// segment (#129).
    ///
    /// Three things are pinned here, all of which used to be hand-rolled in
    /// this file and now ride on `segment::try_free_condemned`:
    ///
    /// - the evictor's `release_condemned` race fix declines while a
    ///   reference is live, so the segment is not recycled under a reader;
    /// - the buffer is *not* returned on that declining path -- a live reader
    ///   may still pin it;
    /// - the last reference out frees the segment and returns the buffer.
    ///
    /// Before this, `release_read` detached the buffer on `prev == 1` alone,
    /// without even checking the state.
    #[test]
    fn release_read_completes_the_handoff_and_returns_the_buffer_once() {
        let layer = test_layer();
        let hashtable = MultiChoiceHashtable::new(10);
        let (_keys, _locations, segment_id) = fill_one_segment(&layer, &hashtable);

        let segment = layer.pool.get(segment_id).expect("segment");
        assert!(
            segment.has_write_buffer(),
            "the item is still staged in RAM"
        );
        let buffers_free_before = layer.buffer_pool.lock().unwrap().available();

        // A reader pins the segment, the way a buffer read does.
        unsafe { (*segment.ref_count_ptr()).fetch_add(1, Ordering::SeqCst) };

        // The evictor seals, claims and condemns it.
        let state = segment.state();
        assert!(segment.cas_metadata(state, State::Sealed, None, None));
        assert!(segment.cas_metadata(State::Sealed, State::Draining, None, None));
        assert!(segment.cas_metadata(State::Draining, State::AwaitingRelease, None, None));

        // Its race fix must decline: the reader is still in.
        assert!(
            !segment.release_condemned(),
            "recycled a disk segment out from under a live reference"
        );
        assert_eq!(segment.state(), State::AwaitingRelease);
        assert!(
            segment.has_write_buffer(),
            "the staging buffer must not be returned while a reader is              resolving write_buffer_ptr() into it"
        );
        assert_eq!(
            layer.buffer_pool.lock().unwrap().available(),
            buffers_free_before
        );

        // The last reference out owes the free.
        layer.release_read(segment_id);
        assert_eq!(
            segment.state(),
            State::Free,
            "release_read must complete the handoff, not strand the segment"
        );
        assert!(!segment.has_write_buffer());
        assert_eq!(
            layer.buffer_pool.lock().unwrap().available(),
            buffers_free_before + 1,
            "the staging buffer returns to the pool exactly once"
        );
    }

    /// A RAM read that loses the race with the flush must hand its reference
    /// back (#130).
    ///
    /// `read_from_buffer` and `get_item` check `has_write_buffer()`, pin the
    /// segment, and only then resolve the pointer -- and `complete_flush`
    /// detaches the buffer, so it can land inside that window. Both used to
    /// resolve it with `?` and return with the pin still held. A segment that
    /// loses a reference that way never reads `ref_count() == 0` again, so the
    /// evictor's gate never opens for it: not evicted, not condemned, not
    /// recycled, for the life of the process.
    ///
    /// The window itself cannot be opened from a single thread -- it takes a
    /// concurrent detach -- so the proof is on `pin_for_buffer_read`, the one
    /// call both entry points now make for the pin and the resolve together.
    #[test]
    fn a_buffer_read_that_loses_the_flush_race_hands_its_reference_back() {
        let layer = test_layer();
        let hashtable = MultiChoiceHashtable::new(10);
        let (_keys, _locations, segment_id) = fill_one_segment(&layer, &hashtable);
        let segment = layer.pool.get(segment_id).expect("segment");

        // What the flush does when it lands in the window: the buffer goes
        // away while the segment is still live and perfectly readable.
        assert!(segment.has_write_buffer(), "the item is staged in RAM");
        segment.detach_write_buffer();
        assert!(segment.state().is_readable());
        assert_eq!(segment.ref_count(), 0, "nothing holds this segment yet");

        assert!(
            layer.pin_for_buffer_read(segment).is_none(),
            "there is no buffer left to read out of"
        );
        assert_eq!(
            segment.ref_count(),
            0,
            "the backed-out read kept its reference -- this segment can never \
             satisfy the evictor's ref_count == 0 gate again"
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
        let layer = test_layer();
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
            .write_item_with_buffers(b"key", b"value", b"", Duration::from_secs(3600))
            .expect("write");
        let layout = pool.layout();
        let (pool_id, segment_id, tag, offset) = live.unpack(layout);
        assert_ne!(tag, 0, "the segment must be past its first incarnation");

        // Same segment, same offset, previous tag.
        let stale = ItemLocation::new(layout, pool_id, segment_id, tag - 1, offset);
        let verifier = IoUringPoolVerifier { pool };

        assert!(
            verifier.verify(b"key", live.to_location(), false),
            "the current incarnation must resolve"
        );
        assert!(
            !verifier.verify(b"key", stale.to_location(), false),
            "a location from a previous incarnation must not resolve"
        );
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
        let layer = test_layer();
        assert_eq!(
            layer.pool.layout().align_bytes(),
            512,
            "disk pools align to a sector"
        );

        let hashtable = MultiChoiceHashtable::new(10);
        let (keys, _locations, segment_id) = fill_one_segment(&layer, &hashtable);

        layer.drain_segment_from_hashtable(segment_id, &hashtable);
        assert_all_removed(&layer, &hashtable, &keys);
    }

    /// The same for the unpinned path, which walks the segment itself rather
    /// than deferring to `drain_segment_from_hashtable`.
    #[test]
    fn test_evicting_a_segment_walks_every_item_at_the_disk_stride() {
        let layer = test_layer();
        let hashtable = MultiChoiceHashtable::new(10);
        let (keys, _locations, segment_id) = fill_one_segment(&layer, &hashtable);

        // The eviction path leaves its victim in `Draining`, which is the
        // state `process_evicted_segment` expects.
        let segment = layer.pool.get(segment_id).expect("segment");
        let state = segment.state();
        assert!(segment.cas_metadata(state, State::Draining, None, None));

        layer.process_evicted_segment(segment_id, &hashtable);
        assert_all_removed(&layer, &hashtable, &keys);
    }

    /// `pin_for_read` is a *value* read, so it must refuse `Draining`.
    ///
    /// `Draining` is exactly the state the two acquire predicates disagree
    /// about: it still admits key-verify readers, which is what lets the
    /// demoter resolve keys on a segment it is draining, and it refuses guard
    /// readers, because the evictor is about to rewrite the bytes. Widening
    /// this site to [`State::admits_verify_reader`] would let a RAM read hold
    /// a reference across the clear.
    ///
    /// Red proof: swap `State::admits_guard_reader` for
    /// `State::admits_verify_reader` in `pin_for_read`.
    #[test]
    fn pin_for_read_refuses_a_draining_segment() {
        let layer = test_layer();
        let hashtable = MultiChoiceHashtable::new(10);
        let (_keys, _locations, segment_id) = fill_one_segment(&layer, &hashtable);
        let segment = layer.pool.get(segment_id).expect("segment");

        let state = segment.state();
        assert!(segment.cas_metadata(state, State::Sealed, None, None));
        assert!(
            layer.pin_for_read(segment),
            "a sealed segment is still readable"
        );
        layer.release_segment_ref(segment);

        assert!(segment.cas_metadata(State::Sealed, State::Draining, None, None));
        assert!(
            !layer.pin_for_read(segment),
            "a draining segment is being processed for eviction -- only the \
             key-verify acquire may hold it, never a value read"
        );
        assert_eq!(segment.ref_count(), 0, "a refused pin leaks no reference");
    }

    /// A read that backs out of a *live* segment must leave its staging
    /// buffer alone.
    ///
    /// `free_condemned_returning_buffer` is reached from every `prev == 1`
    /// decrement, condemned or not -- `release_segment_ref` runs it on the
    /// back-outs in `read_from_buffer` and `get_item`, which happen on live
    /// segments the writer is still appending to. That is why the buffer
    /// return has to sit inside `try_free_condemned`'s `on_freed` hook and not
    /// in a line before the call: detaching unconditionally hands a live
    /// segment's staging buffer back to the pool, which then issues it to
    /// another segment while the first is still writing into it.
    ///
    /// Red proof, in production: move the detach out of `on_freed` to ahead of
    /// `try_free_condemned`.
    #[test]
    fn a_read_that_backs_out_of_a_live_segment_keeps_its_staging_buffer() {
        let layer = test_layer();
        let hashtable = MultiChoiceHashtable::new(10);
        let (_keys, _locations, segment_id) = fill_one_segment(&layer, &hashtable);
        let segment = layer.pool.get(segment_id).expect("segment");
        let buffers_free_before = layer.buffer_pool.lock().unwrap().available();

        assert!(
            layer.pin_for_read(segment),
            "a live segment admits a value read"
        );
        assert_eq!(segment.ref_count(), 1);
        layer.release_segment_ref(segment);

        assert_eq!(segment.ref_count(), 0, "the reference came back");
        assert_eq!(
            segment.state(),
            State::Live,
            "nothing condemned this segment"
        );
        assert!(
            segment.has_write_buffer(),
            "the last reader leaving a live segment took its staging buffer -- the \
             writer is still appending into that allocation"
        );
        assert_eq!(
            layer.buffer_pool.lock().unwrap().available(),
            buffers_free_before,
            "a live segment's buffer must not be handed back to the pool"
        );
    }

    /// Tests that drive a race by hand through `segment::interpose`.
    ///
    /// Every window in this file is only *entered* when the other side moves
    /// inside it, which no single-threaded test can arrange and no
    /// multi-threaded one can arrange deterministically. This tier has no
    /// coverage on Linux-only paths from macOS either, so the hook is the only
    /// route to these branches at all.
    ///
    /// Gated off under the model checkers for the same reason the hook itself
    /// is: a `std` thread-local inside a loom or shuttle execution is state the
    /// checker cannot see.
    #[cfg(all(not(feature = "loom"), not(feature = "shuttle")))]
    mod interposed {
        use super::*;
        use crate::segment::interpose;

        /// A read whose pin lands *inside* the condemn window must hand its
        /// reference back, and complete the free if it was the last one out.
        ///
        /// This is the post-increment re-check, and until this test it was the
        /// last deletable-and-green guard in the tree. The version this
        /// replaces condemned the segment *before* calling `pin_for_read`, so
        /// the pre-increment check answered and the re-check never ran -- a
        /// pre-check test wearing a post-check name, which is precisely how
        /// #134's mutation survived. The hook now condemns at
        /// `ACQUIRE_AFTER_INCREMENT`: the reference is already taken, the
        /// pre-check has already passed on a `Live` segment, and only the
        /// re-check can still see the condemn.
        ///
        /// Red proofs, both in production:
        ///
        /// - delete the post-increment re-check in `segment::try_acquire_pin`
        ///   -- the pin is granted on a condemned segment and never released;
        /// - back out with a bare `fetch_sub` instead of
        ///   `release_segment_ref` -- the condemner already declined the free
        ///   on seeing this reference, so the segment strands in
        ///   `AwaitingRelease` forever (#131).
        #[test]
        fn a_pin_that_loses_the_condemn_race_completes_the_free() {
            let layer = test_layer();
            let hashtable = MultiChoiceHashtable::new(10);
            let (_keys, _locations, segment_id) = fill_one_segment(&layer, &hashtable);
            let segment = layer.pool.get(segment_id).expect("segment");
            let buffers_free_before = layer.buffer_pool.lock().unwrap().available();
            assert_eq!(
                segment.state(),
                State::Live,
                "the pre-increment check must pass, or the window is never entered"
            );

            let condemned = std::rc::Rc::new(std::cell::Cell::new(false));
            {
                let flag = std::rc::Rc::clone(&condemned);
                let seg_ptr: *const DiskSegmentMeta = segment;
                let _hook = interpose::install(Box::new(move |phase| {
                    if phase == interpose::ACQUIRE_AFTER_INCREMENT && !flag.get() {
                        // SAFETY: `layer` owns the pool this segment lives in
                        // and outlives the hook guard, which is dropped at the
                        // end of this block.
                        let seg = unsafe { &*seg_ptr };
                        assert!(seg.cas_metadata(State::Live, State::Sealed, None, None));
                        assert!(seg.cas_metadata(State::Sealed, State::Draining, None, None));
                        assert!(seg.cas_metadata(
                            State::Draining,
                            State::AwaitingRelease,
                            None,
                            None
                        ));
                        flag.set(true);
                    }
                }));

                assert!(
                    !layer.pin_for_read(segment),
                    "the segment was condemned between the increment and the re-check; \
                     its hashtable entries are gone, so the read is a miss"
                );
            }

            assert!(condemned.get(), "the hook must have run");
            assert_eq!(
                segment.ref_count(),
                0,
                "the backed-out read kept its reference -- this segment can never \
                 satisfy the evictor's ref_count == 0 gate again"
            );
            assert_eq!(
                segment.state(),
                State::Free,
                "the last reference out owes the condemned segment its free"
            );
            assert_eq!(
                layer.buffer_pool.lock().unwrap().available(),
                buffers_free_before + 1,
                "the staging buffer rides back out with the free"
            );
        }

        /// The recycle must be gated on a count read taken *after* the
        /// exclusive claim, never before it (#133).
        ///
        /// The reader here arrives at the one instant that separates the two
        /// orders: after the evictor has decided to claim, before the claim is
        /// published. The segment is still `Draining`, which admits a
        /// key-verify reader on purpose, so the pin succeeds -- and a count
        /// read taken *earlier* cannot see it.
        ///
        /// Claim first and the count that follows does see the pin, so the
        /// evictor defers. Count first and the evictor believes the segment is
        /// unreferenced, takes `Locked`, rewrites the segment's bytes and
        /// hands it back to the pool while the reader is inside
        /// `verify_key_at_offset`.
        ///
        /// Red proof, in production: put the count back in front of the claim
        /// in `process_evicted_segment` --
        ///
        /// ```ignore
        /// let unpinned = segment.ref_count_seqcst() == 0;
        /// let claimed = crate::layer::try_claim_for_clear(segment);
        /// if !claimed || !unpinned {
        /// ```
        ///
        /// -- and the segment is recycled out from under the pin.
        #[test]
        fn eviction_does_not_recycle_a_segment_pinned_while_it_was_claiming() {
            let layer = test_layer();
            let hashtable = MultiChoiceHashtable::new(10);
            let (keys, locations, segment_id) = fill_one_segment(&layer, &hashtable);
            let segment = layer.pool.get(segment_id).expect("segment");
            let buffers_free_before = layer.buffer_pool.lock().unwrap().available();

            // The eviction path leaves its victim `Draining`, which is the
            // state `process_evicted_segment` expects.
            let state = segment.state();
            assert!(segment.cas_metadata(state, State::Draining, None, None));

            let pinned = std::rc::Rc::new(std::cell::Cell::new(false));
            {
                let flag = std::rc::Rc::clone(&pinned);
                let seg_ptr: *const DiskSegmentMeta = segment;
                let _hook = interpose::install(Box::new(move |phase| {
                    if phase == interpose::CLAIM_BEFORE_CAS && !flag.get() {
                        // SAFETY: `layer` outlives the hook guard.
                        let seg = unsafe { &*seg_ptr };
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
                        // A reader that goes on to read the staged bytes pins
                        // the buffer too.
                        assert!(seg.pin_write_buffer().map(|pin| pin.into_raw()).is_some());
                        flag.set(true);
                    }
                }));

                layer.process_evicted_segment(segment_id, &hashtable);
            }

            assert!(pinned.get(), "the hook must have run");

            // The deferred arm owes the sweep: the segment is going away and
            // every location naming it has to come out of the hashtable first,
            // or the entries outlive the incarnation they point into.
            assert_none_indexed(&hashtable, &keys, &locations);

            assert_eq!(segment.ref_count(), 1, "the reader is still pinned");
            assert_ne!(
                segment.state(),
                State::Reserved,
                "the evictor recycled a segment while a reader was pinned -- its count \
                 was read before the claim, so the reader's arrival was invisible (#133)"
            );
            assert_ne!(
                segment.state(),
                State::Free,
                "the evictor published a pinned segment on the free queue (#133)"
            );
            assert_eq!(
                segment.state(),
                State::AwaitingRelease,
                "the evictor must defer to the last reference out instead"
            );
            assert!(
                !segment.has_write_buffer(),
                "the evictor detaches the buffer, so no new read resolves it"
            );
            assert_eq!(
                layer.buffer_pool.lock().unwrap().available(),
                buffers_free_before,
                "the staging buffer must not go back to the pool while a reader \
                 holds a pin on it"
            );

            // The buffer returns when the reader unpins it, and the segment
            // when the reader releases its reference.
            segment.unpin_write_buffer();
            assert_eq!(
                layer.buffer_pool.lock().unwrap().available(),
                buffers_free_before + 1,
                "the last unpin returns the detached buffer"
            );
            layer.release_read(segment_id);
            assert_eq!(
                segment.state(),
                State::Free,
                "the last reference out owes the AwaitingRelease -> Free handoff"
            );
            assert!(!segment.has_write_buffer());
            assert_eq!(
                layer.buffer_pool.lock().unwrap().available(),
                buffers_free_before + 1,
                "the staging buffer returns to the pool exactly once"
            );
        }

        /// The staging buffer must be back in the pool *before* the freed
        /// segment is published to the free queue.
        ///
        /// This is the ordering constraint no other condemn site in the tree
        /// has. Once the segment is on the free queue it is anybody's: another
        /// worker reserves it and stages a fresh buffer in it. A detach that
        /// runs after that point takes the *new* owner's buffer and hands it
        /// back to the pool, which will then issue it to a third segment while
        /// the second is still writing into it -- and the original buffer is
        /// leaked, because nothing ever detaches it.
        ///
        /// `free_condemned_returning_buffer` puts the release inside
        /// `segment::try_free_condemned`'s `on_freed` hook, which runs after
        /// the winning CAS and before the push, which is the only instant that
        /// is both exactly-once and still exclusive.
        ///
        /// Red proof, in production: move the release out of the hook to after
        /// the call --
        ///
        /// ```ignore
        /// let freed = unsafe { crate::segment::try_free_condemned(.., || {}) };
        /// if freed {
        ///     segment.detach_write_buffer();
        /// }
        /// freed
        /// ```
        ///
        /// -- and the segment comes out of this test with no buffer at all.
        #[test]
        fn the_staging_buffer_is_returned_before_the_segment_is_published() {
            let layer = test_layer();
            let hashtable = MultiChoiceHashtable::new(10);
            let (_keys, _locations, segment_id) = fill_one_segment(&layer, &hashtable);
            let segment = layer.pool.get(segment_id).expect("segment");
            assert!(segment.has_write_buffer(), "the items are staged in RAM");

            // Empty the free queue, so the only id the racing reserve below
            // can pick up is the one this free is about to publish.
            let mut drained = Vec::new();
            while let Some(id) = layer.pool.reserve() {
                assert_ne!(id, segment_id, "this segment is not free yet");
                drained.push(id);
            }
            assert!(!drained.is_empty(), "the pool had other free segments");

            // A reader holds the segment while the evictor condemns it, so the
            // free is deferred to `release_read` below.
            unsafe { (*segment.ref_count_ptr()).fetch_add(1, Ordering::SeqCst) };
            let state = segment.state();
            assert!(segment.cas_metadata(state, State::Sealed, None, None));
            assert!(segment.cas_metadata(State::Sealed, State::Draining, None, None));
            assert!(segment.cas_metadata(State::Draining, State::AwaitingRelease, None, None));

            let buffers_free_before = layer.buffer_pool.lock().unwrap().available();

            // The instant the free queue accepts the segment, another worker
            // reserves it and stages a fresh buffer in it -- which is exactly
            // what a late detach would then hand back to the pool.
            let restaged = std::rc::Rc::new(std::cell::Cell::new(std::ptr::null::<u8>()));
            {
                let cell = std::rc::Rc::clone(&restaged);
                let layer_ptr: *const IoUringDiskLayer = &layer;
                let _hook = interpose::install(Box::new(move |phase| {
                    if phase == interpose::FREE_AFTER_PUBLISH && cell.get().is_null() {
                        // SAFETY: `layer` outlives the hook guard.
                        let layer = unsafe { &*layer_ptr };
                        let id = layer
                            .pool
                            .reserve()
                            .expect("the segment was just published to the free queue");
                        assert_eq!(id, segment_id, "the queue was drained to this one id");
                        let buf = layer
                            .buffer_pool
                            .lock()
                            .unwrap()
                            .allocate()
                            .expect("a spare staging buffer");
                        cell.set(buf.as_ptr());
                        layer
                            .pool
                            .get(id)
                            .expect("segment")
                            .attach_write_buffer(buf);
                    }
                }));

                // The last reference out frees the segment.
                layer.release_read(segment_id);
            }

            let fresh = restaged.get();
            assert!(!fresh.is_null(), "the hook must have run");
            assert!(
                segment.has_write_buffer(),
                "the free returned the buffer after publishing the segment, so it took \
                 the buffer its next owner had already staged"
            );
            assert_eq!(
                segment.write_buffer_ptr(),
                Some(fresh),
                "the segment must still hold the buffer its new owner attached"
            );
            assert_eq!(
                layer.buffer_pool.lock().unwrap().available(),
                buffers_free_before,
                "one buffer out to the new owner, one back from the free"
            );
        }

        /// Park a writer between its reservation and its header write, in a
        /// scoped thread. The hook is thread-local, so only the writer is
        /// interposed. Runs `scan` on a second thread once the writer is
        /// parked; it must not finish until the writer is released.
        fn a_parked_append_must_block(
            layer: &IoUringDiskLayer,
            scan: impl FnOnce() + Send,
            what: &str,
        ) {
            use std::sync::mpsc;
            use std::time::Duration as StdDuration;

            let (parked_tx, parked_rx) = mpsc::channel();
            let (go_tx, go_rx) = mpsc::channel::<()>();
            let (done_tx, done_rx) = mpsc::channel();
            std::thread::scope(|scope| {
                scope.spawn(move || {
                    let hook = interpose::install(Box::new(move |phase| {
                        if phase == interpose::APPEND_AFTER_RESERVE {
                            parked_tx.send(()).unwrap();
                            let _ = go_rx.recv();
                        }
                    }));
                    layer
                        .write_item_with_buffers(
                            b"parked",
                            b"value",
                            b"",
                            Duration::from_secs(3600),
                        )
                        .expect("write");
                    drop(hook);
                });
                // Owned by this closure, so a failed assertion below drops it
                // while unwinding and the parked writer finishes; otherwise
                // the scope would wait on the writer forever.
                let go_tx = go_tx;
                parked_rx.recv().unwrap();

                scope.spawn(move || {
                    scan();
                    done_tx.send(()).unwrap();
                });
                assert!(
                    done_rx.recv_timeout(StdDuration::from_millis(200)).is_err(),
                    "{what} must wait while the append is mid-copy"
                );
                go_tx.send(()).unwrap();
                done_rx.recv().unwrap();
            });
        }

        /// The flush snapshot waits for an append mid-copy: the kernel is
        /// handed `[0, settled_write_offset)`, never a half-written item
        /// (CRUCIBLE-80). The seal itself does not count append pins, so a
        /// writer can be mid-copy when it lands.
        ///
        /// Red proof: snapshot `write_offset()` in `queue_flush`:
        /// the request is queued inside the timeout, covering the
        /// reservation's unwritten bytes.
        #[test]
        fn the_flush_snapshot_waits_for_an_append_mid_copy() {
            let layer = test_layer();
            let hashtable = MultiChoiceHashtable::new(10);
            let (_keys, _locations, segment_id) = fill_one_segment(&layer, &hashtable);
            let segment = layer.pool.get(segment_id).expect("segment");

            a_parked_append_must_block(
                &layer,
                || layer.seal_and_queue_flush(segment_id),
                "the flush snapshot",
            );

            let queue = layer.flush_queue.lock().unwrap();
            assert_eq!(queue.len(), 1, "the seal must have queued one flush");
            assert_eq!(
                queue[0].data_len,
                segment.write_offset(),
                "the snapshot covers the parked item once its append finished"
            );
        }

        /// The eviction sweep of a segment holding a writer's reference takes
        /// the drain path, and the drain's scan waits for the append mid-copy
        /// (CRUCIBLE-80).
        ///
        /// Red proof: scan to `write_offset()` in
        /// `drain_segment_from_hashtable`: the drain parses the reservation's
        /// zeroed bytes instead of waiting, and returns inside the timeout.
        #[test]
        fn the_eviction_drain_waits_for_an_append_mid_copy() {
            let layer = test_layer();
            let hashtable = MultiChoiceHashtable::new(10);
            let (keys, locations, segment_id) = fill_one_segment(&layer, &hashtable);
            let segment = layer.pool.get(segment_id).expect("segment");

            a_parked_append_must_block(
                &layer,
                || {
                    // Eviction detaches and condemns without counting append
                    // pins; `Draining` is the state it hands to
                    // `process_evicted_segment`. The writer's reference keeps
                    // `ref_count` nonzero, so the sweep drains rather than
                    // walking item fates.
                    let state = segment.state();
                    assert!(segment.cas_metadata(state, State::Draining, None, None));
                    layer.process_evicted_segment(segment_id, &hashtable);
                },
                "the eviction drain",
            );

            assert_none_indexed(&hashtable, &keys, &locations);
        }
    }
}
