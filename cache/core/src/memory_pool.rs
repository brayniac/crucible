//! In-memory pool backed by hugepage allocation.
//!
//! [`MemoryPool`] manages a collection of [`SliceSegment`]s backed by a
//! contiguous memory region, optionally using hugepages for better TLB
//! performance.
//!
//! # Two-Queue Design
//!
//! The pool maintains two separate free queues:
//! - **free_queue**: For normal segment allocation
//! - **spare_queue**: Reserved for compaction operations
//!
//! This separation ensures compaction always has segments available,
//! even under high memory pressure from normal allocation.

use crate::hugepage::{HugepageAllocation, HugepageSize, allocate_on_node};
use crate::location_layout::LocationLayout;
use crate::pool::RamPool;
use crate::segment::Segment;
use crate::slice_segment::SliceSegment;
use crate::sync::{AtomicU32, Ordering};

/// Take one segment id off `queue` and move that segment `Free -> Reserved`
/// with `try_reserve`, or return `None` if the queue is empty.
///
/// This is the free-queue half of every pool's `reserve` (`MemoryPool`, both
/// of `MemoryPool::reserve_spare`'s queues, `FilePool`, `IoUringPool`).
///
/// * `Steal::Retry` is not an attempt. `Injector::steal` returns it when its
///   compare-and-swap on the queue head lost to another thread's steal (or, a
///   weak CAS, failed spuriously), and says nothing about whether the queue
///   holds anything. Counting it against a budget is what made the pools
///   report "no free segment" while most of their segments were free: with 16
///   threads in `reserve`/`release` on 256 segments, 1.6% of calls. The loop
///   is still lock-free -- a real `Retry` means another thread's steal
///   succeeded -- so it needs no bound.
/// * An id whose segment is not `Free` is dropped, not pushed back. Every push
///   onto a free queue follows that segment's own transition to `Free`, so
///   such an entry is a stale duplicate: the segment was reserved through
///   another entry, or directly (`recovery::warm_from_pool`), and will be
///   pushed again when it is next freed. Pushing it back kept it cycling
///   through the queue forever, and each `reserve` that met it again counted
///   it against the same budget as `Retry`. Dropping it means each such entry
///   is seen at most once, so this needs no bound either. `IoUringPool`
///   already worked this way.
///
/// `try_reserve` is called once per id taken off the queue, whether or not
/// it succeeds, so a caller that counts the queue's entries
/// (`MemoryPool::spare_count`) can count them there.
#[inline]
pub(crate) fn reserve_from_queue(
    queue: &crossbeam_deque::Injector<u32>,
    mut try_reserve: impl FnMut(u32) -> bool,
) -> Option<u32> {
    loop {
        match queue.steal() {
            crossbeam_deque::Steal::Success(id) => {
                if try_reserve(id) {
                    return Some(id);
                }
            }
            crossbeam_deque::Steal::Retry => continue,
            crossbeam_deque::Steal::Empty => return None,
        }
    }
}

/// A pool of segments backed by in-memory allocation.
///
/// The pool allocates a contiguous memory region at construction time
/// and partitions it into fixed-size segments. Two lock-free free lists
/// track available segments: one for normal allocation, one reserved
/// for compaction.
///
/// # Thread Safety
///
/// MemoryPool is `Send + Sync`. All operations use lock-free atomics.
pub struct MemoryPool {
    /// Backing memory allocation (handles deallocation on drop).
    heap: HugepageAllocation,

    /// Segment metadata.
    segments: Vec<SliceSegment<'static>>,

    /// Lock-free free list for normal allocation.
    ///
    /// `Arc`, not `Box`, and that is load-bearing: every segment holds a raw
    /// pointer into this queue and pushes itself back on release. Dereferencing
    /// a `Box` asserts unique ownership, which under Stacked Borrows pops every
    /// pointer derived from it — so each of the pool's own `free_queue.push()`
    /// calls invalidated the pointer all the segments were holding. An `Arc` is
    /// a shared owner and makes no such assertion.
    free_queue: std::sync::Arc<crossbeam_deque::Injector<u32>>,

    /// Lock-free free list reserved for compaction operations.
    ///
    /// `Arc` for the same reason as `free_queue`.
    spare_queue: std::sync::Arc<crossbeam_deque::Injector<u32>>,

    /// Target capacity for spare queue (typically = num_workers).
    spare_capacity: u32,

    /// Current count of segments in spare queue (for fast checking).
    spare_count: AtomicU32,

    /// Pool ID (0-3).
    pool_id: u8,

    /// Whether this pool uses per-item TTL (TtlHeader) or segment-level TTL (BasicHeader).
    is_per_item_ttl: bool,

    /// Size of each segment in bytes.
    segment_size: usize,

    /// Bit split for locations naming this pool.
    layout: LocationLayout,

    /// NUMA node requested when allocating this pool, if any.
    numa_node: Option<u32>,
}

// SAFETY: MemoryPool is safe to send/share between threads because:
// 1. heap is allocated once and never moved until Drop
// 2. All segment access uses atomic operations
// 3. free_queue and spare_queue (Injector) are already Send + Sync
unsafe impl Send for MemoryPool {}
unsafe impl Sync for MemoryPool {}

impl MemoryPool {
    /// Get the page size that was actually used for the allocation.
    pub fn page_size(&self) -> crate::hugepage::AllocatedPageSize {
        self.heap.page_size()
    }

    /// Get the NUMA node requested when allocating this pool, if any.
    pub fn numa_node(&self) -> Option<u32> {
        self.numa_node
    }

    /// Check if this pool uses per-item TTL (TtlHeader) or segment-level TTL (BasicHeader).
    #[inline]
    pub fn is_per_item_ttl(&self) -> bool {
        self.is_per_item_ttl
    }

    /// Reserve a segment from the spare queue (for compaction operations).
    ///
    /// This should only be called by compaction code. The spare queue is
    /// reserved specifically for compaction to ensure segments are always
    /// available even under high memory pressure.
    ///
    /// If the spare queue is empty, falls back to the main free queue.
    /// This ensures compaction can proceed even if spare capacity is
    /// temporarily exhausted.
    ///
    /// # Returns
    /// `Some(segment_id)` if a segment was available, `None` otherwise.
    pub fn reserve_spare(&self) -> Option<u32> {
        // Every id taken off the spare queue leaves it, reserved or dropped
        // as stale, so `spare_count` goes down for each.
        reserve_from_queue(&self.spare_queue, |id| {
            self.spare_count.fetch_sub(1, Ordering::Relaxed);
            self.segments[id as usize].try_reserve()
        })
        // Fall back to the main free queue if the spare queue is empty.
        .or_else(|| self.reserve_normal())
    }

    /// Reserve a segment from the main free queue.
    fn reserve_normal(&self) -> Option<u32> {
        reserve_from_queue(&self.free_queue, |id| {
            self.segments[id as usize].try_reserve()
        })
    }

    /// Release a segment back to the appropriate queue with automatic balancing.
    ///
    /// Like [`RamPool::release`], but replenishes the spare queue first when it
    /// is below target capacity. It has no production callers today: the
    /// guard-drop path a previous version of this doc described goes through
    /// `SliceSegment::release_condemned`, not here.
    ///
    /// # Panics
    ///
    /// Calls `try_release`, which panics on any state but `Free`, `Reserved`,
    /// `Linking` or `Locked` -- `AwaitingRelease` included, despite the name.
    pub fn release_segment(&self, id: u32) {
        let id_usize = id as usize;

        if id_usize >= self.segments.len() {
            return; // Invalid ID, ignore
        }

        let segment = &self.segments[id_usize];

        // Transition to Free state
        if !segment.try_release() {
            return; // Already free or invalid state
        }

        // Replenish spare queue if below target, else go to main queue
        let spare_count = self.spare_count.load(Ordering::Relaxed);
        if spare_count < self.spare_capacity {
            self.spare_queue.push(id);
            self.spare_count.fetch_add(1, Ordering::Relaxed);
        } else {
            self.free_queue.push(id);
        }
    }

    /// Get the current spare queue count.
    #[inline]
    pub fn spare_count(&self) -> u32 {
        self.spare_count.load(Ordering::Relaxed)
    }

    /// Get the configured spare capacity.
    #[inline]
    pub fn spare_capacity(&self) -> u32 {
        self.spare_capacity
    }
}

impl Drop for MemoryPool {
    fn drop(&mut self) {
        // Clear segments first to drop any references to heap memory
        self.segments.clear();
        // HugepageAllocation handles deallocation automatically
    }
}

impl RamPool for MemoryPool {
    type Segment = SliceSegment<'static>;

    fn pool_id(&self) -> u8 {
        self.pool_id
    }

    fn get(&self, id: u32) -> Option<&SliceSegment<'static>> {
        self.segments.get(id as usize)
    }

    fn segment_count(&self) -> usize {
        self.segments.len()
    }

    fn segment_size(&self) -> usize {
        self.segment_size
    }

    fn layout(&self) -> &LocationLayout {
        &self.layout
    }

    fn reserve(&self) -> Option<u32> {
        // Normal allocation only uses free_queue, never spare_queue.
        self.reserve_normal()
    }

    fn release(&self, id: u32) {
        let id_usize = id as usize;

        if id_usize >= self.segments.len() {
            panic!("Invalid segment ID: {id}");
        }

        let segment = &self.segments[id_usize];

        // Transition to Free state
        if segment.try_release() {
            // Replenish spare queue if below target, else go to main queue
            let spare_count = self.spare_count.load(Ordering::Relaxed);
            if spare_count < self.spare_capacity {
                self.spare_queue.push(id);
                self.spare_count.fetch_add(1, Ordering::Relaxed);
            } else {
                self.free_queue.push(id);
            }
        }
        // If already Free, don't push again (would create duplicate)
    }

    fn free_count(&self) -> usize {
        // Only count free_queue since spare_queue isn't available for normal allocation.
        // This ensures ensure_space() triggers eviction when free_queue is empty.
        self.free_queue.len()
    }
}

impl MemoryPool {
    /// Reset all segments to Free state and rebuild the free queues.
    ///
    /// Used by a layer reset (`TieredCache::reset`) to reset the entire pool.
    /// All segments are reset to their initial state and distributed
    /// between the free queue and spare queue.
    ///
    /// # Safety
    ///
    /// This should only be called when no concurrent operations are accessing
    /// the segments (e.g., after the hashtable has been cleared).
    pub fn reset_all(&self) {
        // Drain both queues first (discard all current entries)
        loop {
            match self.free_queue.steal() {
                crossbeam_deque::Steal::Empty => break,
                crossbeam_deque::Steal::Retry => continue,
                crossbeam_deque::Steal::Success(_) => continue,
            }
        }
        loop {
            match self.spare_queue.steal() {
                crossbeam_deque::Steal::Empty => break,
                crossbeam_deque::Steal::Retry => continue,
                crossbeam_deque::Steal::Success(_) => continue,
            }
        }

        // Reset spare count
        self.spare_count.store(0, Ordering::Relaxed);

        // Reset each segment and distribute between queues
        for (id, segment) in self.segments.iter().enumerate() {
            segment.force_free();

            // First spare_capacity segments go to spare queue
            if (id as u32) < self.spare_capacity {
                self.spare_queue.push(id as u32);
                self.spare_count.fetch_add(1, Ordering::Relaxed);
            } else {
                self.free_queue.push(id as u32);
            }
        }
    }
}

/// Builder for creating a MemoryPool.
pub struct MemoryPoolBuilder {
    pool_id: u8,
    is_per_item_ttl: bool,
    segment_size: usize,
    heap_size: usize,
    hugepage_size: HugepageSize,
    numa_node: Option<u32>,
    spare_capacity: u32,
    align_bytes: usize,
}

impl MemoryPoolBuilder {
    /// Create a new builder with the given pool ID.
    ///
    /// Pool IDs should be in the range 0-3 (2 bits).
    pub fn new(pool_id: u8) -> Self {
        debug_assert!(pool_id <= 3, "pool_id must be 0-3");
        Self {
            pool_id,
            is_per_item_ttl: false,
            segment_size: 1024 * 1024,   // 1MB default
            heap_size: 64 * 1024 * 1024, // 64MB default
            hugepage_size: HugepageSize::None,
            numa_node: None,
            spare_capacity: 4, // Default: 4 spare segments for compaction
            align_bytes: 8,    // Default: the item alignment
        }
    }

    /// Set the spare capacity (number of segments reserved for compaction).
    ///
    /// The spare queue is reserved for compaction operations to ensure
    /// segments are always available even under high memory pressure.
    /// Recommended value: number of worker threads.
    ///
    /// Default: 4
    pub fn spare_capacity(mut self, capacity: u32) -> Self {
        self.spare_capacity = capacity;
        self
    }

    /// Configure segments to use per-item TTL headers.
    ///
    /// - `false` (default): Segment-level TTL using `BasicHeader`
    /// - `true`: Per-item TTL using `TtlHeader`
    pub fn per_item_ttl(mut self, enabled: bool) -> Self {
        self.is_per_item_ttl = enabled;
        self
    }

    /// Set the segment size in bytes (default: 1MB).
    pub fn segment_size(mut self, size: usize) -> Self {
        self.segment_size = size;
        self
    }

    /// Set the offset alignment factor in bytes.
    ///
    /// Locations store `offset / align_bytes`, so this is the only lever on a
    /// pool's addressable capacity: `2^36 * align_bytes`. Memory pools default
    /// to 8, matching the item alignment, because a minimal item is 8 bytes and
    /// coarser alignment would round small items up. Must be a power of two, at
    /// least 8, and no larger than `segment_size`.
    ///
    /// Segments append at this stride and every scan advances by it -- see
    /// `Segment::item_stride` -- so raising it costs up to `align_bytes - 1`
    /// bytes of padding per item. Disk pools take that trade for the block
    /// alignment it buys; RAM pools have nothing to gain from it.
    pub fn align_bytes(mut self, align: usize) -> Self {
        self.align_bytes = align;
        self
    }

    /// Set the total heap size in bytes (default: 64MB).
    ///
    /// The number of segments is `heap_size / segment_size`.
    pub fn heap_size(mut self, size: usize) -> Self {
        self.heap_size = size;
        self
    }

    /// Set the hugepage size preference.
    ///
    /// - `HugepageSize::None` - Regular 4KB pages (default)
    /// - `HugepageSize::TwoMegabyte` - Try 2MB hugepages
    /// - `HugepageSize::OneGigabyte` - Try 1GB hugepages
    ///
    /// Falls back to regular pages if hugepages are unavailable.
    pub fn hugepage_size(mut self, size: HugepageSize) -> Self {
        self.hugepage_size = size;
        self
    }

    /// Set the NUMA node to bind memory to (Linux only).
    ///
    /// When set, the allocated memory will be bound to the specified NUMA node
    /// using `mbind()`. This ensures memory locality for CPUs on that node.
    ///
    /// # Example
    /// ```ignore
    /// let pool = MemoryPoolBuilder::new(0)
    ///     .heap_size(1024 * 1024 * 1024)  // 1GB
    ///     .numa_node(0)  // Bind to NUMA node 0
    ///     .build()?;
    /// ```
    pub fn numa_node(mut self, node: u32) -> Self {
        self.numa_node = Some(node);
        self
    }

    /// Build the memory pool.
    pub fn build(self) -> Result<MemoryPool, std::io::Error> {
        let num_segments = self.heap_size / self.segment_size;
        if num_segments == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "heap_size must be >= segment_size",
            ));
        }

        let layout = LocationLayout::new(self.segment_size, self.align_bytes)?;
        // Also bounds the count by the 24-bit segment id; see
        // `LocationLayout::max_pool_segments`.
        layout.validate_segment_count(num_segments)?;

        // Ensure spare_capacity doesn't consume all segments.
        // We need at least 3 segments in free_queue for the cache to function:
        // - 1 segment for writing (Live state)
        // - 1 segment that can be Sealed (so eviction can work: head != tail)
        // - 1 extra so free_count > eviction_threshold (default=1) after first allocation
        let min_free_segments = 3;
        let max_spare = num_segments.saturating_sub(min_free_segments) as u32;
        let spare_capacity = self.spare_capacity.min(max_spare);

        let actual_size = num_segments * self.segment_size;

        // Allocate backing memory (optionally bound to NUMA node)
        let heap = allocate_on_node(actual_size, self.hugepage_size, self.numa_node)?;

        // Create both queues. `Arc` for a stable address AND for provenance
        // that survives the pool's own use of the queue -- see the field docs.
        let free_queue = std::sync::Arc::new(crossbeam_deque::Injector::new());
        let spare_queue = std::sync::Arc::new(crossbeam_deque::Injector::new());

        // Pointer to free_queue for segments (guards push here on release).
        // `Arc::as_ptr`, not `&*free_queue`: a shared reference would narrow
        // the provenance to read-only, and pushing through it later needs
        // write access to the queue's interior.
        let free_queue_ptr: *const crossbeam_deque::Injector<u32> =
            std::sync::Arc::as_ptr(&free_queue);

        // Initialize segments with pointer to free_queue
        let mut segments = Vec::with_capacity(num_segments);

        for id in 0..num_segments {
            let offset = id * self.segment_size;
            let segment_ptr = unsafe { heap.as_ptr().add(offset) };

            let segment = unsafe {
                SliceSegment::new(
                    self.pool_id,
                    self.is_per_item_ttl,
                    id as u32,
                    segment_ptr,
                    self.segment_size,
                    free_queue_ptr,
                    // From the layout, not the builder field, so the stride a
                    // segment appends by and the alignment a location is
                    // packed with cannot drift apart.
                    layout.align_bytes() as usize,
                )
            };

            segments.push(segment);

            // Distribute segments between queues
            if (id as u32) < spare_capacity {
                spare_queue.push(id as u32);
            } else {
                free_queue.push(id as u32);
            }
        }

        Ok(MemoryPool {
            heap,
            segments,
            free_queue,
            spare_queue,
            spare_capacity,
            spare_count: AtomicU32::new(spare_capacity),
            pool_id: self.pool_id,
            is_per_item_ttl: self.is_per_item_ttl,
            segment_size: self.segment_size,
            layout,
            numa_node: self.numa_node,
        })
    }
}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::*;
    use crate::state::State;

    fn create_test_pool() -> MemoryPool {
        MemoryPoolBuilder::new(0)
            .segment_size(64 * 1024) // 64KB
            .heap_size(640 * 1024) // 640KB = 10 segments
            .spare_capacity(0) // No spare capacity for tests
            .build()
            .expect("Failed to create test pool")
    }

    #[test]
    fn test_pool_exposes_a_layout_matching_its_segment_size() {
        let pool = MemoryPoolBuilder::new(0)
            .heap_size(4 * 1024 * 1024)
            .segment_size(1024 * 1024)
            .build()
            .unwrap();
        assert_eq!(pool.layout().offset_bits(), 17);
        assert_eq!(pool.layout().align_bytes(), 8);
    }

    #[test]
    fn test_pool_rejects_more_segments_than_the_layout_addresses() {
        // 128 MB segments leave 12 segment bits (4095 issuable ids). Ask for
        // more and construction must fail by name rather than alias silently.
        let err = MemoryPoolBuilder::new(0)
            .heap_size(5000 * 128 * 1024 * 1024)
            .segment_size(128 * 1024 * 1024)
            .build()
            .err()
            .expect("layout must reject a pool with more segments than it addresses");
        assert!(
            err.to_string().contains("holds at most"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_pool_rejects_more_segments_than_a_segment_id_names() {
        // 4 KB segments leave 27 segment bits, so the layout alone would
        // accept 2^24 segments; the segment chain's ids are 24 bits with
        // `INVALID_SEGMENT_ID` as the end mark, so the pool must refuse one
        // past `MAX_SEGMENT_COUNT` rather than issue the end mark as an id.
        // The check runs before the heap is allocated.
        let layout = LocationLayout::new(4096, 8).unwrap();
        assert!(layout.max_segment_count() as usize > SliceSegment::MAX_SEGMENT_COUNT);
        assert!(
            layout
                .validate_segment_count(SliceSegment::MAX_SEGMENT_COUNT)
                .is_ok()
        );
        let count = SliceSegment::MAX_SEGMENT_COUNT + 1;
        let err = MemoryPoolBuilder::new(0)
            .heap_size(count * 4096)
            .segment_size(4096)
            .build()
            .err()
            .expect("a pool past the 24-bit segment id must be rejected");
        assert!(
            err.to_string().contains("holds at most 16777215"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn test_pool_rejects_alignment_below_item_alignment() {
        let err = MemoryPoolBuilder::new(0)
            .heap_size(4 * 1024 * 1024)
            .segment_size(1024 * 1024)
            .align_bytes(4)
            .build()
            .err()
            .expect("layout must reject alignment below the item alignment");
        assert!(err.to_string().contains("at least 8"), "unexpected: {err}");
    }

    #[test]
    fn test_pool_creation() {
        let pool = create_test_pool();
        assert_eq!(pool.segment_count(), 10);
        assert_eq!(pool.segment_size(), 64 * 1024);
        assert_eq!(pool.pool_id(), 0);
    }

    #[test]
    fn test_reserve_and_release() {
        let pool = create_test_pool();

        // Reserve all segments
        let mut reserved = Vec::new();
        for _ in 0..10 {
            let id = pool.reserve();
            assert!(id.is_some());
            reserved.push(id.unwrap());
        }

        // No more segments available
        assert!(pool.reserve().is_none());

        // Release one
        pool.release(reserved[0]);

        // Can reserve again
        let id = pool.reserve();
        assert!(id.is_some());
    }

    #[test]
    fn test_segment_state() {
        let pool = create_test_pool();

        let id = pool.reserve().unwrap();
        let segment = pool.get(id).unwrap();

        assert_eq!(segment.state(), State::Reserved);
        assert_eq!(segment.id(), id);
        assert_eq!(segment.pool_id(), 0);

        pool.release(id);
        assert_eq!(segment.state(), State::Free);
    }

    #[test]
    fn test_per_item_ttl_flag() {
        let pool = MemoryPoolBuilder::new(1)
            .per_item_ttl(true)
            .segment_size(64 * 1024)
            .heap_size(128 * 1024)
            .spare_capacity(0) // No spare capacity for tests
            .build()
            .expect("Failed to create per-item TTL pool");

        let id = pool.reserve().unwrap();
        let segment = pool.get(id).unwrap();

        assert!(segment.is_per_item_ttl());
        assert_eq!(segment.pool_id(), 1);
    }

    #[test]
    fn test_get_invalid_id() {
        let pool = create_test_pool();
        assert!(pool.get(999).is_none());
    }

    #[test]
    #[should_panic(expected = "Invalid segment ID")]
    fn test_release_invalid_id() {
        let pool = create_test_pool();
        pool.release(999);
    }

    #[test]
    fn test_double_release_is_idempotent() {
        let pool = create_test_pool();

        let id = pool.reserve().unwrap();
        pool.release(id);

        // Second release should be a no-op (segment already Free)
        pool.release(id);

        // Should still be able to reserve it
        let id2 = pool.reserve();
        assert!(id2.is_some());
    }

    #[test]
    fn test_segment_append() {
        let pool = create_test_pool();
        let id = pool.reserve().unwrap();
        let segment = pool.get(id).unwrap();

        let offset = segment.append_item(b"key", b"value", b"");
        assert!(offset.is_some());
        assert_eq!(segment.live_items(), 1);
    }

    // =========================================================================
    // Spare capacity tests
    // =========================================================================

    fn create_pool_with_spare(spare_capacity: u32) -> MemoryPool {
        MemoryPoolBuilder::new(0)
            .segment_size(64 * 1024) // 64KB
            .heap_size(640 * 1024) // 640KB = 10 segments
            .spare_capacity(spare_capacity)
            .build()
            .expect("Failed to create test pool")
    }

    #[test]
    fn test_spare_capacity_initial_distribution() {
        let pool = create_pool_with_spare(3);

        // Should have 3 in spare, 7 in free_queue
        assert_eq!(pool.spare_count(), 3);
        assert_eq!(pool.spare_capacity(), 3);
        assert_eq!(pool.free_count(), 7); // Only free_queue, not spare
    }

    #[test]
    fn test_reserve_spare_basic() {
        let pool = create_pool_with_spare(3);

        // Reserve from spare queue
        let id = pool.reserve_spare();
        assert!(id.is_some());

        // Spare count should decrease
        assert_eq!(pool.spare_count(), 2);

        // Segment should be in Reserved state
        let segment = pool.get(id.unwrap()).unwrap();
        assert_eq!(segment.state(), State::Reserved);
    }

    #[test]
    fn test_reserve_does_not_use_spare() {
        let pool = create_pool_with_spare(3);

        // Reserve all from normal queue (should be 7 segments)
        let mut reserved = Vec::new();
        for _ in 0..7 {
            let id = pool.reserve();
            assert!(id.is_some(), "Should have segments in free_queue");
            reserved.push(id.unwrap());
        }

        // Normal reserve should now return None (spare queue untouched)
        assert!(pool.reserve().is_none());

        // Spare queue should still have all 3 segments
        assert_eq!(pool.spare_count(), 3);
    }

    #[test]
    fn test_reserve_spare_fallback_to_free() {
        let pool = create_pool_with_spare(2);

        // Exhaust spare queue
        let spare1 = pool.reserve_spare();
        let spare2 = pool.reserve_spare();
        assert!(spare1.is_some());
        assert!(spare2.is_some());
        assert_eq!(pool.spare_count(), 0);

        // reserve_spare should fall back to free_queue
        let fallback = pool.reserve_spare();
        assert!(fallback.is_some());

        // Segment should be Reserved
        let segment = pool.get(fallback.unwrap()).unwrap();
        assert_eq!(segment.state(), State::Reserved);
    }

    #[test]
    fn test_release_replenishes_spare() {
        let pool = create_pool_with_spare(3);

        // Exhaust spare queue
        let spare1 = pool.reserve_spare().unwrap();
        let spare2 = pool.reserve_spare().unwrap();
        let spare3 = pool.reserve_spare().unwrap();
        assert_eq!(pool.spare_count(), 0);

        // Release one - should go to spare queue (below capacity)
        pool.release(spare1);
        assert_eq!(pool.spare_count(), 1);

        // Release another - should also go to spare
        pool.release(spare2);
        assert_eq!(pool.spare_count(), 2);

        // Release last - should go to spare (now at capacity)
        pool.release(spare3);
        assert_eq!(pool.spare_count(), 3);
    }

    #[test]
    fn test_release_to_free_when_spare_full() {
        let pool = create_pool_with_spare(2);

        // Spare is already at capacity (2)
        assert_eq!(pool.spare_count(), 2);

        // Reserve from free queue
        let id = pool.reserve().unwrap();

        // Release should go to free_queue (spare is full)
        let free_before = pool.free_queue.len();
        pool.release(id);

        // Spare count unchanged, free_queue increased
        assert_eq!(pool.spare_count(), 2);
        assert_eq!(pool.free_queue.len(), free_before + 1);
    }

    #[test]
    fn test_spare_exhaustion_then_normal_exhaustion() {
        let pool = create_pool_with_spare(3);

        // Reserve all spare (3)
        for _ in 0..3 {
            assert!(pool.reserve_spare().is_some());
        }
        assert_eq!(pool.spare_count(), 0);

        // Reserve all normal (7)
        for _ in 0..7 {
            assert!(pool.reserve().is_some());
        }

        // Both queues exhausted
        assert!(pool.reserve().is_none());
        assert!(pool.reserve_spare().is_none());
    }

    #[test]
    fn test_release_segment_method() {
        let pool = create_pool_with_spare(2);

        // Exhaust spare
        let spare1 = pool.reserve_spare().unwrap();
        let spare2 = pool.reserve_spare().unwrap();
        assert_eq!(pool.spare_count(), 0);

        // Use release_segment (alternative release path)
        pool.release_segment(spare1);
        assert_eq!(pool.spare_count(), 1);

        pool.release_segment(spare2);
        assert_eq!(pool.spare_count(), 2);
    }

    #[test]
    fn test_reset_all_with_spare_capacity() {
        let pool = create_pool_with_spare(4);

        // Reserve some segments
        let _id1 = pool.reserve().unwrap();
        let _id2 = pool.reserve_spare().unwrap();

        // Reset all
        pool.reset_all();

        // Should be back to initial distribution
        // 10 segments total, 4 spare, 6 in free_queue
        assert_eq!(pool.spare_count(), 4);
        assert_eq!(pool.free_count(), 6); // Only free_queue, not spare
    }

    #[test]
    fn test_spare_capacity_capped_to_preserve_free_segments() {
        // Request more spare capacity than available after reserving min_free_segments
        let pool = MemoryPoolBuilder::new(0)
            .segment_size(64 * 1024)
            .heap_size(128 * 1024) // Only 2 segments
            .spare_capacity(10) // Request 10, but need to keep 3 free for cache operation
            .build()
            .expect("Failed to create pool");

        // With 2 segments total and min 3 required in free_queue,
        // max_spare = max(0, 2-3) = 0, so spare_capacity = 0
        assert_eq!(pool.spare_capacity(), 0);
        assert_eq!(pool.spare_count(), 0);
        assert_eq!(pool.segment_count(), 2);

        // All segments should be in free queue
        assert_eq!(pool.free_count(), 2);
    }

    #[test]
    fn test_spare_capacity_with_sufficient_segments() {
        // With enough segments, spare_capacity is honored
        let pool = MemoryPoolBuilder::new(0)
            .segment_size(64 * 1024)
            .heap_size(384 * 1024) // 6 segments
            .spare_capacity(3) // Request 3 spare
            .build()
            .expect("Failed to create pool");

        // With 6 segments and min 3 required, max_spare = 3
        // We requested 3, so spare_capacity = min(3, 3) = 3
        assert_eq!(pool.spare_capacity(), 3);
        assert_eq!(pool.spare_count(), 3);
        assert_eq!(pool.segment_count(), 6);
        assert_eq!(pool.free_count(), 3); // Only free_queue (6 - 3 spare)
    }

    /// `reserve` must not report the pool empty while it holds free segments,
    /// however many threads are stealing from its queue at once.
    ///
    /// Each thread holds at most one segment, so at least
    /// `SEGMENTS - THREADS` are free at every moment and every `reserve` must
    /// return a segment. Before the fix, `Steal::Retry` -- which means only
    /// that another thread's steal won the race -- counted against a budget of
    /// 64, and running out of it returned `None`: measured at 1.6% of calls
    /// with 16 threads on 256 segments and enough idle cores. It needs threads
    /// that really run at once, so on a loaded or small machine it can pass
    /// without the fix (0 misses in 280M calls with 12 CPUs at a load average
    /// of 200), and under Miri it is a smoke run.
    #[test]
    fn test_contended_reserve_never_reports_free_segments_missing() {
        #[cfg(not(miri))]
        const THREADS: usize = 16;
        #[cfg(not(miri))]
        const ITERS: usize = 100_000;
        #[cfg(miri)]
        const THREADS: usize = 3;
        #[cfg(miri)]
        const ITERS: usize = 20;
        const SEGMENTS: usize = 256;

        let pool = MemoryPoolBuilder::new(0)
            .segment_size(4096)
            .heap_size(SEGMENTS * 4096)
            .spare_capacity(0)
            .build()
            .expect("Failed to create pool");
        let misses = AtomicU32::new(0);
        // Without it the first threads finish before the last ones start.
        let start = std::sync::Barrier::new(THREADS);

        std::thread::scope(|s| {
            for _ in 0..THREADS {
                s.spawn(|| {
                    start.wait();
                    for _ in 0..ITERS {
                        match pool.reserve() {
                            Some(id) => pool.release(id),
                            None => {
                                misses.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                });
            }
        });

        let misses = misses.load(Ordering::Relaxed);
        assert_eq!(
            misses,
            0,
            "reserve returned None {misses} times in {} calls with at least {} of {SEGMENTS} segments free",
            THREADS * ITERS,
            SEGMENTS - THREADS,
        );
        assert_eq!(pool.free_count(), SEGMENTS);
    }

    /// A queue entry whose segment is no longer `Free` is a stale duplicate:
    /// the segment was reserved some other way and will be pushed again when
    /// it is freed. `reserve` drops it and goes on to a free segment.
    ///
    /// Before the fix it pushed such an entry back and counted it against the
    /// same 64-attempt budget as `Retry`, so 64 stale entries at the head of
    /// the queue made `reserve` report the pool empty with segments free, and
    /// the entries stayed in the queue to do it again.
    #[test]
    fn test_reserve_skips_stale_entries_to_reach_a_free_segment() {
        const SEGMENTS: u32 = 80;
        const STALE: u32 = 70;

        let pool = MemoryPoolBuilder::new(0)
            .segment_size(4096)
            .heap_size(SEGMENTS as usize * 4096)
            .spare_capacity(0)
            .build()
            .expect("Failed to create pool");

        // Reserve the segments at the head of the queue without taking their
        // ids off it, as `recovery::warm_from_pool` does on a `FilePool`.
        for id in 0..STALE {
            assert!(pool.get(id).unwrap().try_reserve());
        }

        for _ in STALE..SEGMENTS {
            let id = pool.reserve().expect("free segments remain");
            assert!(
                id >= STALE,
                "reserve handed out segment {id}, which is reserved"
            );
        }
        assert!(pool.reserve().is_none());
        assert_eq!(pool.free_queue.len(), 0, "stale entries are dropped");

        // A stale segment freed the normal way is pushed again and reserved.
        pool.release(0);
        assert_eq!(pool.reserve(), Some(0));
    }

    /// The spare queue drops stale entries too, and `spare_count` follows the
    /// queue's length, not the number of segments it handed out.
    #[test]
    fn test_reserve_spare_drops_stale_entries_and_keeps_spare_count() {
        let pool = MemoryPoolBuilder::new(0)
            .segment_size(64 * 1024)
            .heap_size(640 * 1024) // 10 segments
            .spare_capacity(3)
            .build()
            .expect("Failed to create pool");
        assert_eq!(pool.spare_count(), 3);

        // Segments 0..3 are the spare queue's; make the first two stale.
        assert!(pool.get(0).unwrap().try_reserve());
        assert!(pool.get(1).unwrap().try_reserve());

        assert_eq!(pool.reserve_spare(), Some(2));
        assert_eq!(pool.spare_count(), 0);
        assert_eq!(pool.spare_queue.len(), 0);
    }
}
