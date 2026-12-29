//! Pool managing disk segment metadata for io_uring-based disk I/O.
//!
//! [`IoUringPool`] holds an array of [`DiskSegmentMeta`] entries — the
//! in-RAM metadata for segments whose data lives on disk. It manages
//! segment allocation via a lock-free free queue, and provides disk
//! offset calculations for reading/writing segment data.

use crate::location_layout::LocationLayout;
use crate::pool::RamPool;
use crate::segment::Segment;

use super::disk_segment_meta::DiskSegmentMeta;

/// Offset alignment factor for io_uring disk pools.
///
/// 512, a disk sector, matching [`crate::disk::FilePool`]. Locations store
/// `offset / align_bytes`, so this is what gives a disk pool 32 TiB of
/// addressable capacity against 512 GiB at 8; it also stops items straddling an
/// I/O block, which `item_disk_range` would otherwise pay for with a second
/// block read. Segments append at this stride -- see `Segment::item_stride`.
const DEFAULT_ALIGN_BYTES: usize = 512;

/// Pool of disk segment metadata entries.
///
/// Each entry tracks the state machine, chain pointers, and statistics
/// for a disk-backed segment. The actual segment data resides on disk
/// (or in a temporary write buffer attached to the metadata).
///
/// # Disk Layout
///
/// Segments are laid out sequentially on the device/file:
/// ```text
/// [Segment 0: segment_size bytes]
/// [Segment 1: segment_size bytes]
/// ...
/// [Segment N-1: segment_size bytes]
/// ```
///
/// The byte offset of segment `i` is `i * segment_size`.
pub struct IoUringPool {
    /// In-RAM metadata for each disk segment.
    segments: Vec<DiskSegmentMeta>,
    /// Lock-free free queue for segment allocation.
    ///
    /// `Arc`, not `Box`: see `MemoryPool::free_queue`. Segments hold raw
    /// pointers into this queue and push themselves back on release, and a
    /// `Box` deref asserts unique ownership, which pops those pointers off the
    /// borrow stack.
    free_queue: std::sync::Arc<crossbeam_deque::Injector<u32>>,
    /// Spare queue for segments that need special handling.
    #[allow(dead_code)]
    spare_queue: std::sync::Arc<crossbeam_deque::Injector<u32>>,
    /// Pool ID (0-3).
    pool_id: u8,
    /// Size of each segment in bytes.
    segment_size: usize,
    /// I/O block size (typically 4096).
    block_size: u32,
    /// Total number of segments.
    segment_count: usize,
    /// Bit split for locations naming this pool.
    layout: LocationLayout,
}

// SAFETY: All internal state is either immutable after construction
// (segments vec, pool_id, sizes) or thread-safe (Injector queues,
// atomic fields in DiskSegmentMeta).
unsafe impl Send for IoUringPool {}
unsafe impl Sync for IoUringPool {}

impl IoUringPool {
    /// Create a new io_uring pool.
    ///
    /// # Parameters
    /// - `pool_id`: Pool ID (0-3)
    /// - `segment_count`: Number of segments
    /// - `segment_size`: Size of each segment in bytes
    /// - `block_size`: I/O block size (typically 4096)
    ///
    /// # Panics
    ///
    /// Panics if any argument is out of range, or if `segment_size` and the
    /// pool's alignment factor (512 bytes) do not yield a usable
    /// [`LocationLayout`] -- for instance a segment so small that more segment
    /// id bits remain than a `u32` id can hold -- or if `segment_size` is not a
    /// multiple of `block_size`, which would leave every segment after the
    /// first unaligned for O_DIRECT.
    pub fn new(pool_id: u8, segment_count: usize, segment_size: usize, block_size: u32) -> Self {
        assert!(pool_id <= 3, "pool_id must be 0-3");
        assert!(segment_count > 0, "segment_count must be > 0");
        assert!(segment_size > 0, "segment_size must be > 0");
        assert!(
            block_size > 0 && block_size.is_power_of_two(),
            "block_size must be a power of two"
        );
        assert!(
            segment_size.is_multiple_of(block_size as usize),
            "segment_size ({segment_size}) must be a multiple of block_size ({block_size})"
        );

        // Consistent with the surrounding constructor, which asserts rather
        // than returning a Result: `IoUringPool` has no builder, and
        // `IoUringDiskLayerBuilder::build` is infallible.
        let layout = LocationLayout::new(segment_size, DEFAULT_ALIGN_BYTES)
            .unwrap_or_else(|e| panic!("invalid location layout for this pool: {e}"));
        assert!(
            layout.validate_segment_count(segment_count).is_ok(),
            "segment_count {segment_count} exceeds the {} a pool on this layout holds; \
             reduce the disk tier's size or raise segment_size",
            layout.max_pool_segments()
        );
        // Aligning coarser than the I/O block buys nothing on the read path:
        // `item_disk_range` already rounds reads down to a block boundary.
        assert!(
            layout.align_bytes() <= block_size,
            "align_bytes ({}) must not exceed block_size ({block_size})",
            layout.align_bytes()
        );

        // `Arc`, not `Box`: see `MemoryPool::free_queue`. Segments hold raw
        // pointers into this queue, and a `Box` deref would invalidate them.
        let free_queue = std::sync::Arc::new(crossbeam_deque::Injector::new());
        let spare_queue = std::sync::Arc::new(crossbeam_deque::Injector::new());

        let free_queue_ptr = std::sync::Arc::as_ptr(&free_queue);

        let mut segments = Vec::with_capacity(segment_count);
        for i in 0..segment_count {
            let disk_offset = i as u64 * segment_size as u64;
            let meta = DiskSegmentMeta::new(
                pool_id,
                i as u32,
                segment_size as u32,
                disk_offset,
                free_queue_ptr,
                // From the layout, so the stride a segment appends by and the
                // alignment a location is packed with cannot drift apart.
                layout.align_bytes() as usize,
            );
            segments.push(meta);

            // All segments start as free
            free_queue.push(i as u32);
        }

        Self {
            segments,
            free_queue,
            spare_queue,
            pool_id,
            segment_size,
            block_size,
            segment_count,
            layout,
        }
    }

    /// Get a reference to a disk segment metadata entry.
    #[inline]
    pub fn get_meta(&self, id: u32) -> Option<&DiskSegmentMeta> {
        self.segments.get(id as usize)
    }

    /// Get the byte offset of a segment on the device/file.
    #[inline]
    pub fn segment_disk_offset(&self, id: u32) -> u64 {
        id as u64 * self.segment_size as u64
    }

    /// Compute the block-aligned disk read range for an item.
    ///
    /// Given an item's location within a segment, returns the byte range
    /// (offset, length) to read from disk, aligned to block boundaries.
    ///
    /// # Parameters
    /// - `segment_id`: The segment containing the item
    /// - `item_offset`: The item's byte offset within the segment
    /// - `read_size`: How many bytes to read (typically block_size for first read)
    ///
    /// # Returns
    /// `(disk_offset, aligned_len, offset_within_block)` where:
    /// - `disk_offset`: Block-aligned byte offset to start reading from
    /// - `aligned_len`: Block-aligned number of bytes to read, at most
    ///   `read_size` rounded up to a block plus one block (the item can start
    ///   anywhere in its first block), and never past the end of the segment
    /// - `offset_within_block`: Item's offset within the read buffer
    pub fn item_disk_range(
        &self,
        segment_id: u32,
        item_offset: u32,
        read_size: u32,
    ) -> (u64, u32, u32) {
        let segment_offset = self.segment_disk_offset(segment_id);
        let abs_offset = segment_offset + item_offset as u64;

        let block_mask = self.block_size as u64 - 1;
        let aligned_start = abs_offset & !block_mask;
        let offset_within_block = (abs_offset - aligned_start) as u32;

        // Compute aligned read length covering the requested range, stopping
        // at the segment's end. A read past the last segment can run past the
        // end of the file or device, and Direct I/O then returns fewer bytes
        // than asked.
        let end = abs_offset + read_size as u64;
        let segment_end = segment_offset + self.segment_size as u64;
        let aligned_end = ((end + block_mask) & !block_mask).min(segment_end);
        let aligned_len = (aligned_end - aligned_start) as u32;

        (aligned_start, aligned_len, offset_within_block)
    }

    /// Get the I/O block size.
    #[inline]
    pub fn block_size(&self) -> u32 {
        self.block_size
    }

    /// Get the segment size.
    #[inline]
    pub fn segment_size(&self) -> usize {
        self.segment_size
    }

    /// Reset all segments to Free state and rebuild the free queue.
    ///
    /// Used by [`crate::disk::IoUringDiskLayer::reset`] on flush.
    ///
    /// The queue is drained before it is rebuilt, matching `MemoryPool` and
    /// `FilePool`. Appending without draining leaves the ids that were already
    /// free listed twice; `reserve` shrugs those off -- `try_reserve` fails on
    /// the second sighting -- but the queue then grows by a segment's worth of
    /// entries per flush and never gives them back.
    pub fn reset_all(&self) {
        loop {
            match self.free_queue.steal() {
                crossbeam_deque::Steal::Empty => break,
                crossbeam_deque::Steal::Retry => continue,
                crossbeam_deque::Steal::Success(_) => continue,
            }
        }

        for segment in &self.segments {
            segment.reset();
        }
        // Re-populate free queue
        for i in 0..self.segment_count {
            self.free_queue.push(i as u32);
        }
    }
}

impl RamPool for IoUringPool {
    type Segment = DiskSegmentMeta;

    #[inline]
    fn pool_id(&self) -> u8 {
        self.pool_id
    }

    fn get(&self, id: u32) -> Option<&DiskSegmentMeta> {
        self.segments.get(id as usize)
    }

    #[inline]
    fn segment_count(&self) -> usize {
        self.segment_count
    }

    #[inline]
    fn segment_size(&self) -> usize {
        self.segment_size
    }

    #[inline]
    fn layout(&self) -> &LocationLayout {
        &self.layout
    }

    fn reserve(&self) -> Option<u32> {
        loop {
            match self.free_queue.steal() {
                crossbeam_deque::Steal::Success(id) => {
                    let segment = &self.segments[id as usize];
                    if segment.try_reserve() {
                        return Some(id);
                    }
                    // Someone else grabbed it, try again
                }
                crossbeam_deque::Steal::Empty => return None,
                crossbeam_deque::Steal::Retry => continue,
            }
        }
    }

    fn release(&self, id: u32) {
        let segment = &self.segments[id as usize];

        // Only enqueue if this call actually moved the segment to Free.
        // `try_release` returns false when it was already Free, and pushing
        // regardless leaves a duplicate id: `reserve` re-checks with
        // `try_reserve` and skips it, so nothing is double-allocated, but the
        // queue grows on every such release and nothing removes the entries.
        // `MemoryPool::release` and `FilePool::release` both guard on this.
        if segment.try_release() {
            self.free_queue.push(id);
        }
    }

    fn free_count(&self) -> usize {
        // Approximate count by checking segment states
        self.segments
            .iter()
            .filter(|s| s.state() == crate::state::State::Free)
            .count()
    }
}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::*;

    /// Releasing a segment that is already Free must not enqueue it twice.
    ///
    /// `try_release` returns false when the segment is already Free -- that is
    /// how it says "I did not move this segment". Pushing regardless leaves a
    /// duplicate id in the queue. `MemoryPool::release` and `FilePool::release`
    /// both guard on the result; this pool was the odd one out.
    ///
    /// Not a double-allocation: `reserve` re-checks with `try_reserve` and
    /// skips the second sighting. The cost is a queue that grows every time an
    /// already-free segment is released, plus a wasted `reserve` iteration per
    /// stale entry. Same shape as #89 -- a lock-free operation's "did not
    /// happen" read as success.
    #[test]
    fn test_releasing_an_already_free_segment_does_not_enqueue_a_duplicate() {
        let pool = IoUringPool::new(0, 4, 64 * 1024, 4096);
        let id = pool.reserve().expect("a fresh pool has a free segment");
        assert_eq!(pool.free_queue.len(), 3, "reserve removes one entry");

        pool.release(id);
        assert_eq!(pool.free_queue.len(), 4, "release returns it once");

        // The segment is already Free, so this release moves nothing.
        pool.release(id);
        assert_eq!(
            pool.free_queue.len(),
            4,
            "releasing an already-free segment enqueued a duplicate"
        );

        // And the pool still hands out exactly its four segments.
        let mut ids = Vec::new();
        while let Some(got) = pool.reserve() {
            ids.push(got);
        }
        ids.sort_unstable();
        assert_eq!(ids, vec![0, 1, 2, 3], "every segment exactly once");
    }

    /// A reset must rebuild the free queue, not append to it.
    ///
    /// Every flush goes through here. Pushing all ids onto a queue that still
    /// lists the free ones leaves duplicates: harmless to `reserve`, which
    /// rejects the second sighting, but the queue grows by `segment_count`
    /// entries per flush and nothing ever removes them.
    #[test]
    fn test_reset_all_rebuilds_the_free_queue_rather_than_appending() {
        let pool = IoUringPool::new(0, 4, 64 * 1024, 4096);
        assert_eq!(
            pool.free_queue.len(),
            4,
            "a fresh pool lists each segment once"
        );

        for _ in 0..3 {
            pool.reset_all();
            assert_eq!(
                pool.free_queue.len(),
                4,
                "reset must leave one entry per segment, however many times it runs"
            );
        }
    }

    #[test]
    fn test_pool_creation() {
        let pool = IoUringPool::new(2, 10, 1024 * 1024, 4096);
        assert_eq!(pool.pool_id(), 2);
        assert_eq!(pool.segment_count(), 10);
        assert_eq!(pool.segment_size(), 1024 * 1024);
        assert_eq!(pool.block_size(), 4096);
    }

    #[test]
    fn test_segment_disk_offset() {
        let pool = IoUringPool::new(0, 4, 8 * 1024 * 1024, 4096);

        assert_eq!(pool.segment_disk_offset(0), 0);
        assert_eq!(pool.segment_disk_offset(1), 8 * 1024 * 1024);
        assert_eq!(pool.segment_disk_offset(2), 16 * 1024 * 1024);
    }

    #[test]
    fn test_item_disk_range_aligned() {
        let pool = IoUringPool::new(0, 4, 1024 * 1024, 4096);

        // Item at offset 0 in segment 0 — already aligned
        let (offset, len, within) = pool.item_disk_range(0, 0, 4096);
        assert_eq!(offset, 0);
        assert_eq!(len, 4096);
        assert_eq!(within, 0);
    }

    #[test]
    fn test_item_disk_range_unaligned() {
        let pool = IoUringPool::new(0, 4, 1024 * 1024, 4096);

        // Item at offset 100 in segment 0 — needs alignment
        let (offset, len, within) = pool.item_disk_range(0, 100, 4096);
        assert_eq!(offset, 0); // Aligned down
        assert_eq!(within, 100); // 100 bytes into the block
        assert_eq!(len, 8192); // Need 2 blocks to cover 100..4196
    }

    /// A read starting at the last block of a segment stops at the segment's
    /// end, so a read of the last segment does not run past the end of the
    /// file or device.
    #[test]
    fn test_item_disk_range_stops_at_the_segment_end() {
        let segment_size = 64 * 1024;
        let pool = IoUringPool::new(0, 2, segment_size, 4096);
        let last_item = segment_size as u32 - 512;

        let (offset, len, within) = pool.item_disk_range(1, last_item, 4096);
        assert_eq!(offset, (2 * segment_size - 4096) as u64);
        assert_eq!(within, 4096 - 512);
        assert_eq!(len, 4096, "the read ran past the segment");
    }

    /// `DiskSegmentMeta`'s chain pointers are 24 bits with
    /// `INVALID_SEGMENT_ID` as the end mark, so a pool of more than
    /// `MAX_SEGMENT_COUNT` segments must be refused even where the layout
    /// addresses more. The check runs before any segment is allocated, so
    /// the refused pool costs nothing; the accepted boundary is checked on
    /// the same layout rather than by allocating 2^24 - 1 segments.
    #[test]
    #[should_panic(expected = "a pool on this layout holds")]
    fn test_new_refuses_more_segments_than_a_chain_names() {
        let max = crate::slice_segment::SliceSegment::MAX_SEGMENT_COUNT;
        let layout = LocationLayout::new(64 * 1024, DEFAULT_ALIGN_BYTES).unwrap();
        assert!(layout.max_segment_count() as usize > max);
        assert!(layout.validate_segment_count(max).is_ok());
        assert!(layout.validate_segment_count(max + 1).is_err());
        let _ = IoUringPool::new(0, max + 1, 64 * 1024, 4096);
    }

    #[test]
    fn test_reserve_release() {
        // 64 KiB segments, not 4 KiB: at the 512-byte disk alignment a 4 KiB
        // segment leaves more segment-id bits than a u32 id can hold, and the
        // layout rejects it. The size was never what this test is about.
        let pool = IoUringPool::new(0, 3, 64 * 1024, 4096);
        assert_eq!(pool.free_count(), 3);

        let id1 = pool.reserve().unwrap();
        let id2 = pool.reserve().unwrap();
        let id3 = pool.reserve().unwrap();
        assert!(pool.reserve().is_none()); // Exhausted

        pool.release(id1);
        let id4 = pool.reserve().unwrap();
        assert_eq!(id4, id1);

        pool.release(id2);
        pool.release(id3);
        pool.release(id4);
    }

    #[test]
    fn test_get_meta() {
        let pool = IoUringPool::new(1, 5, 1024 * 1024, 4096);

        let meta = pool.get_meta(0).unwrap();
        assert_eq!(meta.id(), 0);
        assert_eq!(meta.pool_id(), 1);
        assert_eq!(meta.disk_offset(), 0);

        let meta = pool.get_meta(4).unwrap();
        assert_eq!(meta.id(), 4);
        assert_eq!(meta.disk_offset(), 4 * 1024 * 1024);

        assert!(pool.get_meta(5).is_none());
    }
}
