//! TTL bucket-organized layer for main cache storage.
//!
//! [`TtlLayer`] combines a [`MemoryPool`] with [`TtlBuckets`] organization
//! for use as the main storage tier in an S3FIFO or Segcache configuration.
//!
//! # Characteristics
//!
//! - Segment-level TTL (all items in a segment share expiration)
//! - TTL bucket organization (logarithmic time ranges)
//! - Weighted random eviction by bucket segment count
//! - Optional merge eviction for segment compaction

use crate::config::{EvictionStrategy, LayerConfig};
use crate::error::{CacheError, CacheResult};
use crate::eviction::{ItemFate, determine_item_fate};
use crate::hashtable::Hashtable;
#[cfg(all(test, not(feature = "loom")))]
use crate::hashtable::KeyVerifier;
use crate::item::{BasicHeader, BasicItemGuard};
use crate::item_location::ItemLocation;
use crate::layer::Layer;
use crate::layer::fifo_layer::EvictResult;
use crate::location::Location;
use crate::memory_pool::{MemoryPool, MemoryPoolBuilder};
use crate::organization::{MERGE_WALK_MAX, TtlBucket, TtlBuckets};
use crate::pool::RamPool;
use crate::segment::{Segment, SegmentGuard, SegmentKeyVerify};
use crate::slice_segment::{MAX_APPEND_PINS, SliceSegment};
use crate::state::State;
use std::time::Duration;

/// A TTL bucket-organized layer for main cache storage.
///
/// This layer organizes segments by their expiration time using logarithmic
/// TTL buckets. Items are appended to the tail segment of the appropriate
/// bucket; when full, a new segment is allocated.
///
/// # Use Case
///
/// S3FIFO main queue (Layer 1) or Segcache single-tier:
/// - Receives items demoted from admission queue (S3FIFO)
/// - Or receives all items directly (Segcache)
/// - Segments grouped by TTL for efficient expiration
/// - Eviction selects bucket weighted by segment count
pub struct TtlLayer {
    /// Layer identifier.
    layer_id: u8,

    /// Layer configuration.
    config: LayerConfig,

    /// Segment pool.
    pool: MemoryPool,

    /// TTL bucket organization.
    buckets: TtlBuckets,

    /// Current write segment ID per bucket (optimization to avoid walking chain).
    /// Uses u32::MAX to indicate no current write segment.
    current_write_segments: Vec<std::sync::atomic::AtomicU32>,

    /// Merge passes that have claimed their candidates and not yet ended.
    merges_in_flight: std::sync::atomic::AtomicU32,

    /// Merge passes that have ended since the layer was built, committed or
    /// not. What [`TtlLayer::await_merge_pass`] waits to see change.
    merges_ended: std::sync::atomic::AtomicU64,
}

/// A merge pass that has claimed its candidates, counted in
/// `merges_in_flight` from its claim until it is dropped, when the pass
/// ends by any path.
pub(crate) struct MergeInFlight<'a>(&'a TtlLayer);

impl<'a> MergeInFlight<'a> {
    pub(crate) fn enter(layer: &'a TtlLayer) -> Self {
        layer
            .merges_in_flight
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Self(layer)
    }
}

impl MergeInFlight<'_> {
    /// For a pass that lost its claim: uncounted, and not counted as a pass
    /// that ended, since it freed nothing a waiter could take.
    fn abandon(self) {
        self.0
            .merges_in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        std::mem::forget(self);
    }
}

impl Drop for MergeInFlight<'_> {
    fn drop(&mut self) {
        // Ended first, so a waiter that sees none in flight and then reads
        // `merges_ended` sees this pass counted.
        self.0
            .merges_ended
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        self.0
            .merges_in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// The most one write waits, in all, for merge passes in flight to end
/// ([`TtlLayer::await_merge_pass`]).
///
/// A pass copies the survivors of a few segments, so it ends in far less on
/// an unloaded core: the bound is for a pass whose thread is descheduled.
/// The budget is the write's, not the wait's: `TieredCache::ensure_space`
/// makes up to ten eviction rounds, and `evict_sole_segments` ten more, and
/// `write_layer1_pinned` up to 64 attempts and 4,096 yields, each of which
/// may reach the wait, and a write that fails after making space makes it
/// again up to three times. The write opens one budget
/// ([`MergeWaitBudget`]), in `write_layer0_pinned` or `begin_segment_set`,
/// which all of those share: one SET waits at most this, and
/// [`MERGE_WAIT_LAST`] once more when `ensure_space` would refuse it
/// otherwise, plus one scheduler time slice for each of the two when the
/// clock is read after a `yield_now` that returned late. Once it is spent a pass evicts a segment
/// whole instead of waiting. A call of the layer outside such a budget
/// waits at most this long.
///
/// The server retries a refused SET for 1 ms, every 50 us
/// (`server/src/connection.rs`).
const MERGE_WAIT: Duration = Duration::from_millis(1);

/// This thread's write in progress, as far as waiting for merge passes of
/// other threads goes; see [`MergeWaitBudget`].
#[derive(Clone, Copy)]
struct WriteWait {
    /// When its waits must end; `None` before the first.
    deadline: Option<std::time::Instant>,
    /// Whether, finding its candidates held by other passes, the write
    /// gives up at once instead of waiting or evicting a segment whole.
    deferring: bool,
    /// Whether it gave up so since deferring was set.
    contended: bool,
    /// Whether it was given [`MERGE_WAIT_LAST`] already.
    last_wait: bool,
}

/// How much more a write waits for a merge pass in flight to end when it
/// would be refused otherwise: when it has spent [`MERGE_WAIT`], and neither
/// a merge, a whole-segment eviction nor a TTL range's only segment gave it
/// space, while other threads' passes hold what it could take. Those passes
/// free a segment when they end; on a loaded host their threads can be off
/// a core for longer than `MERGE_WAIT`. Measured on a loaded host: 0 or 1
/// such waits in 1.6M SETs with 8 threads, and 49 to 77 in 3.2M SETs with
/// 16 threads on 8 MB segments and a 128 MB heap.
pub(crate) const MERGE_WAIT_LAST: Duration = Duration::from_millis(10);

std::thread_local! {
    /// `None` outside a [`MergeWaitBudget`].
    static WRITE_WAIT: std::cell::Cell<Option<WriteWait>> = const { std::cell::Cell::new(None) };
}

/// One write's budget of [`MERGE_WAIT`] for waiting on merge passes of other
/// threads, on this thread, until dropped. Nested budgets share the
/// outermost one's deadline and its [`MERGE_WAIT_LAST`], so a write that
/// makes space again to retry waits no longer in all: each nested one sets
/// only whether the write defers, until it is dropped.
///
/// Begun [`deferring`](Self::begin_deferring), a merge pass that finds
/// every run it could take held by other passes, or no spare, gives up at
/// once, and so does a wait for passes in flight: the write can then check
/// whether its item fits the segment being written before it waits for a
/// segment or evicts one whole ([`Self::stop_deferring`]).
pub(crate) struct MergeWaitBudget {
    /// `None` for the outermost budget, else the enclosing one's
    /// `deferring` and `contended`, restored on drop.
    enclosing: Option<(bool, bool)>,
}

impl MergeWaitBudget {
    pub(crate) fn begin() -> Self {
        Self::open(false)
    }

    pub(crate) fn begin_deferring() -> Self {
        Self::open(true)
    }

    fn open(deferring: bool) -> Self {
        let enclosing = WRITE_WAIT.with(|wait| {
            let enclosing = wait.get();
            wait.set(Some(match enclosing {
                None => WriteWait {
                    deadline: None,
                    deferring,
                    contended: false,
                    last_wait: false,
                },
                Some(w) => WriteWait {
                    deferring,
                    contended: false,
                    ..w
                },
            }));
            enclosing.map(|w| (w.deferring, w.contended))
        });
        Self { enclosing }
    }

    /// Whether, deferring, the write gave up because other passes held what
    /// it could take.
    pub(crate) fn contended(&self) -> bool {
        WRITE_WAIT.with(|wait| wait.get().is_some_and(|w| w.contended))
    }

    /// Give the write [`MERGE_WAIT_LAST`] more to wait, from now, and stop
    /// deferring: for a write that would be refused otherwise. Once per
    /// write: `false`, and nothing given, if it had it already.
    pub(crate) fn extend_for_last_wait(&self) -> bool {
        let deadline = std::time::Instant::now() + MERGE_WAIT_LAST;
        WRITE_WAIT.with(|wait| match wait.get() {
            Some(w) if !w.last_wait => {
                #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
                WAITS_GRANTED.with(|g| g.set((g.get().0, g.get().1 + 1)));
                wait.set(Some(WriteWait {
                    deadline: Some(deadline),
                    deferring: false,
                    contended: false,
                    last_wait: true,
                }));
                true
            }
            _ => false,
        })
    }

    /// From now on the write waits, and evicts a segment whole, as a write
    /// in a budget begun with [`Self::begin`] does.
    pub(crate) fn stop_deferring(&self) {
        WRITE_WAIT.with(|wait| {
            if let Some(w) = wait.get() {
                wait.set(Some(WriteWait {
                    deferring: false,
                    contended: false,
                    ..w
                }));
            }
        });
    }
}

impl Drop for MergeWaitBudget {
    fn drop(&mut self) {
        WRITE_WAIT.with(|wait| match (self.enclosing, wait.get()) {
            (Some((deferring, contended)), Some(w)) => wait.set(Some(WriteWait {
                deferring,
                contended,
                ..w
            })),
            _ => wait.set(None),
        });
    }
}

#[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
std::thread_local! {
    /// Budgets of waiting given on this thread: of [`MERGE_WAIT`] (a
    /// deadline set) and of [`MERGE_WAIT_LAST`]. Counted, so that a test
    /// shows how often a write is given one without reading the clock.
    static WAITS_GRANTED: std::cell::Cell<(u32, u32)> = const { std::cell::Cell::new((0, 0)) };
}

/// Take this thread's count of budgets given ([`MERGE_WAIT`],
/// [`MERGE_WAIT_LAST`]) and reset it.
#[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
pub(crate) fn take_waits_granted() -> (u32, u32) {
    WAITS_GRANTED.with(|g| g.replace((0, 0)))
}

/// If this thread's write is deferring ([`MergeWaitBudget::begin_deferring`]),
/// record that it gave up for passes of other threads, and return `true`.
pub(crate) fn defer_contended() -> bool {
    WRITE_WAIT.with(|wait| match wait.get() {
        Some(w) if w.deferring => {
            wait.set(Some(WriteWait {
                contended: true,
                ..w
            }));
            true
        }
        _ => false,
    })
}

/// Forget that this thread's write gave up for passes of other threads.
pub(crate) fn clear_deferred_contended() {
    WRITE_WAIT.with(|wait| {
        if let Some(w) = wait.get() {
            wait.set(Some(WriteWait {
                contended: false,
                ..w
            }));
        }
    });
}

/// Whether this thread's write is deferring and has given up for passes of
/// other threads.
pub(crate) fn deferred_contended() -> bool {
    WRITE_WAIT.with(|wait| wait.get().is_some_and(|w| w.deferring && w.contended))
}

/// [`EvictResult::Freed`] if `freed`, else [`EvictResult::NoCandidate`].
fn freed_if(freed: bool) -> EvictResult {
    if freed {
        EvictResult::Freed
    } else {
        EvictResult::NoCandidate
    }
}

/// The most segments that are their TTL bucket's only one that a review
/// looks at ([`TtlLayer::review_sole_segments`]).
const SOLE_REVIEW_MAX: usize = 4;

/// How many runs of candidates one merge pass tries to claim before it
/// evicts one segment whole instead (see `TtlLayer::try_merge_eviction`).
///
/// A run is lost only to another pass that claimed one of its segments
/// between the walk and the claim, and the next walk steps over what that
/// pass holds, so a second round nearly always wins. The bound keeps a
/// thread from walking chains while other threads keep taking what it
/// finds.
const MERGE_CLAIM_ROUNDS: usize = 4;

/// A reviewed sole segment counts as read if more than 1/this of its live
/// bytes were.
const SOLE_COLD_DIVISOR: u64 = 8;

/// A segment that is its TTL bucket's only one, as a review found it. Once
/// its age is another, a second thread has reviewed or reused it, and the
/// review that holds this leaves it alone.
#[derive(Clone, Copy, Default)]
struct SoleSegment {
    seq: u32,
    bucket: u16,
    id: u32,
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

/// Where the parts of a `BasicHeader` item sit inside its segment.
///
/// Both halves of a merge pass need this: the scan reads the key to look the
/// frequency up, and the copy reads the key, value and optional bytes back
/// out. Parsing is a handful of loads from segment memory, which is why the
/// pass memoizes the *frequency* -- a hashtable probe -- and not this.
#[derive(Clone, Copy)]
struct BasicItemSpan {
    optional_start: u32,
    optional_len: usize,
    key_start: u32,
    key_len: usize,
    value_start: u32,
    value_len: usize,
    /// Bytes from this item's start to the next item's start.
    stride: u32,
    deleted: bool,
}

impl BasicItemSpan {
    fn parse<S: Segment + ?Sized>(segment: &S, offset: u32) -> Option<Self> {
        let data = segment.header_ptr(offset, BasicHeader::SIZE)?;
        let header = unsafe { BasicHeader::try_from_ptr(data) }?;

        // The segment's stride, not the 8-byte padded body size: a scan that
        // advances by anything but what the append advanced by desyncs after
        // the first item on a coarser-aligned pool.
        let stride = segment.item_stride(header.padded_size());

        let optional_start = offset as usize + BasicHeader::SIZE;
        let optional_len = header.optional_len() as usize;
        let key_start = optional_start + optional_len;
        let key_len = header.key_len() as usize;
        let value_start = key_start + key_len;
        let value_len = header.value_len() as usize;

        Some(Self {
            optional_start: optional_start as u32,
            optional_len,
            key_start: key_start as u32,
            key_len,
            value_start: value_start as u32,
            value_len,
            stride,
            deleted: header.is_deleted(),
        })
    }
}

/// One live item a merge pass found, with the frequency it probed for.
struct ScannedItem {
    /// Index into the pass's candidate list, not a segment id.
    candidate: u32,
    offset: u32,
    freq: u8,
    /// The hashtable's read count, or `None` when it no longer indexes the
    /// item. `freq` is a retention rank and cannot answer the demotion
    /// question, which is asked in reads and never of a lost item.
    reads: Option<u8>,
    /// Bytes this item occupies, including header, key and alignment --
    /// what `append_item` will consume in the spare. Kept from the scan so
    /// the ranking pass need not re-parse the span.
    stride: u32,
}

/// The demoter type of a merge pass that has nowhere to demote to.
type NoDemoter = fn(&[u8], &[u8], &[u8], Duration, Location);

/// Rank an item for retention: `frequency * (mean_stride / stride)^e`.
///
/// At `e == 0.0` the rank is the raw frequency, so the size-aware path
/// collapses to what crucible did before this existed -- bit-identical,
/// which is what makes it usable as the control arm of an A/B rather than
/// merely a similar setting. That holds either way: `powf(0.0)` is exactly
/// 1.0 for any finite positive base, so the early return skips the float
/// work rather than guarding the result.
///
/// Live items are floored at rank 1. Class 0 means "the hashtable no longer
/// knows about this item", which the prune threshold and the straddle rule
/// both rely on; letting a large cold item round down into it would put a
/// live item in the dead class.
fn retention_rank(freq: u8, stride: u32, mean_stride: f64, exponent: f64) -> u8 {
    if freq == 0 {
        return 0;
    }
    if exponent == 0.0 {
        return freq;
    }
    // `!(x > 0.0)` rather than `x <= 0.0`: the negated form is true for
    // NaN and the comparison form is not. Not load-bearing on its own --
    // `!ranked.is_finite()` below catches a NaN that reached `powf` -- but
    // it also rejects a non-positive mean, which would otherwise produce a
    // negative multiplier and clamp every item to rank 1 rather than
    // falling back to the frequency. Kept as the earlier and more explicit
    // of the two guards.
    #[allow(clippy::neg_cmp_op_on_partial_ord)]
    if !(mean_stride > 0.0) || stride == 0 {
        return freq;
    }
    let multiplier = (mean_stride / stride as f64).powf(exponent);
    let ranked = (freq as f64 * multiplier).round();
    if !ranked.is_finite() {
        return freq;
    }
    ranked.clamp(1.0, u8::MAX as f64) as u8
}

/// The lowest prune threshold whose retained bytes still fit `budget`, and
/// the bytes that threshold retains.
///
/// An item survives when `freq > threshold`, so the retained set is a suffix
/// of the frequency classes. Accumulate from the hottest class downwards and
/// stop at the first class that would not fit whole: the threshold returned
/// is then guaranteed to fit. Empty classes cost nothing, so the walk passes
/// straight over them and stops at the first *populated* class that
/// overflows -- the class that straddles the budget.
///
/// Frequency-zero items are never retained: the threshold cannot go below
/// zero and survival is strict.
///
/// The threshold returned is the class the walk stopped at, so it names the
/// straddling class directly -- and when nothing at all fits, it is the
/// hottest populated class and the retained bytes are zero.
fn threshold_for_budget(class_bytes: &[u64; 256], budget: u64) -> (u8, u64) {
    let mut retained = 0u64;
    let mut threshold = u8::MAX;
    for freq in (1..=u8::MAX).rev() {
        let class = class_bytes[freq as usize];
        if retained + class > budget {
            break;
        }
        retained += class;
        threshold = freq - 1;
    }
    (threshold, retained)
}

impl TtlLayer {
    /// Create a new TTL layer builder.
    pub fn builder() -> TtlLayerBuilder {
        TtlLayerBuilder::new()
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

    /// Get the TTL buckets.
    pub fn buckets(&self) -> &TtlBuckets {
        &self.buckets
    }

    /// Get current time as coarse seconds.
    fn now_secs() -> u32 {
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
    /// [`crate::slice_segment::SliceSegment::force_free`], which this reaches through `reset_all`.
    pub fn reset(&self) {
        self.buckets.reset();
        for slot in &self.current_write_segments {
            slot.store(u32::MAX, std::sync::atomic::Ordering::Release);
        }
        self.pool.reset_all();
    }

    /// Make sure the bucket's tail is writable after a writer found
    /// `seen_tail` full or unwritable, and return the segment to write to:
    /// a new segment appended to the bucket, or the tail another writer
    /// appended since `seen_tail` was read.
    fn allocate_segment_for_bucket(
        &self,
        bucket_index: usize,
        ttl: Duration,
        seen_tail: Option<u32>,
    ) -> CacheResult<u32> {
        let bucket = self.buckets.get_bucket_by_index(bucket_index);
        let now = Self::now_secs();
        let writable = |segment: &SliceSegment<'static>| Self::is_writable(segment, now);
        let cache_write_segment = |segment_id: u32| {
            if bucket_index < self.current_write_segments.len() {
                self.current_write_segments[bucket_index]
                    .store(segment_id, std::sync::atomic::Ordering::Release);
            }
        };

        // Checked before reserving too, so a writer that lost the race does
        // not take a segment from the pool, or fail when it is empty.
        if let Some(tail) = bucket.tail()
            && Some(tail) != seen_tail
            && self.pool.get(tail).is_some_and(writable)
        {
            cache_write_segment(tail);
            return Ok(tail);
        }

        // Reserve a segment from the pool
        let Some(segment_id) = self.pool.reserve() else {
            // Lets an eviction take a segment that is its bucket's only one.
            self.buckets.note_refused();
            return Err(CacheError::OutOfMemory);
        };

        let segment = self.pool.get(segment_id).ok_or(CacheError::OutOfMemory)?;

        // Set segment expiration time
        let expire_at = crate::clock::deadline(now, ttl);
        segment.set_expire_at(expire_at);

        // Track which bucket this segment belongs to
        segment.set_bucket_id(bucket_index as u16);

        match bucket.append_segment_after(segment_id, seen_tail, &self.pool, writable) {
            Ok(None) => {
                cache_write_segment(segment_id);
                Ok(segment_id)
            }
            Ok(Some(tail)) => {
                // Another writer appended first.
                self.pool.release(segment_id);
                cache_write_segment(tail);
                Ok(tail)
            }
            Err(_) => {
                // Failed to add to bucket, release the segment
                self.pool.release(segment_id);
                Err(CacheError::OutOfMemory)
            }
        }
    }

    /// Whether new items can go in `segment`: it is `Live`, and its
    /// segment-level expiry has not passed. An item written to an expired
    /// segment is a miss on its first read.
    fn is_writable(segment: &SliceSegment<'static>, now: u32) -> bool {
        let expire_at = segment.expire_at();
        segment.state() == State::Live && (expire_at == 0 || now < expire_at)
    }

    /// Whether an item with `ttl` and these lengths fits in the Live tail of
    /// its bucket, so writing it needs no new segment.
    ///
    /// Read without a pin or the chain mutex, so a concurrent writer can fill
    /// or seal the tail before the item is written; the write then reserves
    /// a segment as it would have otherwise.
    pub fn write_segment_has_room(
        &self,
        ttl: Duration,
        key_len: usize,
        value_len: usize,
        optional_len: usize,
    ) -> bool {
        let size = BasicHeader::SIZE + key_len + value_len + optional_len;
        let bucket_index = self.buckets.get_bucket_index(ttl);
        let bucket = self.buckets.get_bucket_by_index(bucket_index);
        let Some(segment) = bucket.tail().and_then(|id| self.pool.get(id)) else {
            return false;
        };
        segment.bucket_id() == Some(bucket_index as u16)
            && Self::is_writable(segment, Self::now_secs())
            && segment.write_offset() as usize + segment.item_stride(size) as usize
                <= segment.capacity()
    }

    /// Get or allocate the write segment for a TTL.
    ///
    /// An expired tail is not written to: a new segment is appended, which
    /// seals the expired one so expiry can reclaim it.
    fn get_or_allocate_write_segment(&self, ttl: Duration) -> CacheResult<u32> {
        let bucket_index = self.buckets.get_bucket_index(ttl);
        let bucket = self.buckets.get_bucket_by_index(bucket_index);
        let now = Self::now_secs();

        // Check cached write segment first
        if bucket_index < self.current_write_segments.len() {
            let cached_id = self.current_write_segments[bucket_index]
                .load(std::sync::atomic::Ordering::Acquire);
            // The cached segment can have been evicted, freed and given to
            // another bucket since it was cached.
            if cached_id != u32::MAX
                && let Some(segment) = self.pool.get(cached_id)
                && segment.bucket_id() == Some(bucket_index as u16)
                && Self::is_writable(segment, now)
            {
                return Ok(cached_id);
            }
        }

        // Check bucket tail
        if let Some(tail_id) = bucket.tail()
            && let Some(segment) = self.pool.get(tail_id)
            && Self::is_writable(segment, now)
        {
            // Update cache
            if bucket_index < self.current_write_segments.len() {
                self.current_write_segments[bucket_index]
                    .store(tail_id, std::sync::atomic::Ordering::Release);
            }
            return Ok(tail_id);
        }

        // Need to allocate new segment - use bucket's TTL
        self.allocate_segment_for_bucket(bucket_index, bucket.ttl(), bucket.tail())
    }

    /// Evict a detached segment: sweep its items out of the hashtable, then
    /// return it to the pool, or condemn it for the last reference to free.
    /// Never waits for readers.
    ///
    /// Items whose fate is `Demote` go to `demoter`, with the segment's
    /// remaining TTL, when one is given and are unlinked otherwise.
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

        let remaining_secs = segment.expire_at().saturating_sub(Self::now_secs());
        let segment_ttl = Duration::from_secs(remaining_secs as u64);
        let mut offset = 0u32;
        let write_offset = segment.settled_write_offset();

        while offset < write_offset {
            let Some(data) = segment.header_ptr(offset, BasicHeader::SIZE) else {
                break;
            };
            let Some(header) = (unsafe { BasicHeader::try_from_ptr(data) }) else {
                break;
            };
            // The segment's stride, not the 8-byte padded body size: a scan
            // that advances by anything but what the append advanced by
            // desyncs after the first item on a coarser-aligned pool.
            let item_size = segment.item_stride(header.padded_size());

            let optional_start = offset as usize + BasicHeader::SIZE;
            let optional_len = header.optional_len() as usize;
            let key_start = optional_start + optional_len;
            let key_len = header.key_len() as usize;
            let value_start = key_start + key_len;
            let value_len = header.value_len() as usize;

            if let Some(key) = segment.data_slice(key_start as u32, key_len)
                && !header.is_deleted()
            {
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
                    }
                    ItemFate::Demote => match demoter.as_mut() {
                        Some(demoter) => {
                            let optional = segment
                                .data_slice(optional_start as u32, optional_len)
                                .unwrap_or(&[]);
                            let value = segment
                                .data_slice(value_start as u32, value_len)
                                .unwrap_or(&[]);
                            demoter(key, value, optional, segment_ttl, location);
                        }
                        None => {
                            hashtable.remove(key, location);
                        }
                    },
                    ItemFate::Discard => {
                        hashtable.remove(key, location);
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
    /// Plain `ref_count()` on purpose -- see `FifoLayer::emergency_evict`.
    /// The scan publishes no transition of its own, so the load is ordered
    /// against nothing; the exclusive claim is downstream in
    /// `evict_head_segment`/`remove_segment` and `process_evicted_segment`.
    fn emergency_evict_from_buckets<H: Hashtable>(&self, hashtable: &H) -> bool {
        let num_segments = self.pool.segment_count();
        for i in 0..num_segments {
            if let Some(segment) = self.pool.get(i as u32)
                && segment.state() == State::Sealed
                && segment.ref_count() == 0
            {
                // Get bucket to remove from
                let bucket_id = match segment.bucket_id() {
                    Some(id) => id as usize,
                    None => continue,
                };
                let bucket = self.buckets.get_bucket_by_index(bucket_id);

                // Try to remove from bucket
                let removed_id = if bucket.head() == Some(i as u32) {
                    bucket.evict_head_segment(&self.pool).ok()
                } else {
                    bucket.remove_segment(i as u32, &self.pool).ok()
                };

                if let Some(id) = removed_id {
                    self.process_evicted_segment(id, hashtable);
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

    /// Try to compact a segment with its predecessor using a free segment.
    ///
    /// If the segment (src_b) and its predecessor (src_a) can fit their combined
    /// live items in one segment, takes a free segment, copies all live items
    /// from both sources to the spare, updates the hashtable, and replaces the
    /// two sources in the chain with the spare.
    ///
    /// This uses the spare segment approach (like SSD garbage collection) to avoid
    /// trying to fill gaps in sequential segments.
    ///
    /// # Arguments
    /// * `segment_id` - The segment where deletion occurred (src_b)
    /// * `hashtable` - Hashtable for updating item locations during compaction
    ///
    /// # Returns
    /// `true` if compaction occurred, `false` otherwise.
    fn try_compact_segment<H: Hashtable>(&self, segment_id: u32, hashtable: &H) -> bool {
        // src_b = segment where deletion occurred
        let src_b = match self.pool.get(segment_id) {
            Some(s) => s,
            None => return false,
        };

        // Source must be Sealed (not Live - can't compact active segment)
        if src_b.state() != State::Sealed {
            return false;
        }

        // Get the bucket this segment belongs to
        let bucket_id = match src_b.bucket_id() {
            Some(id) => id as usize,
            None => return false,
        };

        let bucket = self.buckets.get_bucket_by_index(bucket_id);

        // Need at least 3 segments: head + src_a + src_b + tail (or more)
        // Because we need src_b to have a predecessor (src_a) and src_b can't be tail
        if bucket.segment_count() < 3 {
            return false;
        }

        // src_b cannot be the tail (tail is Live)
        if bucket.tail() == Some(segment_id) {
            return false;
        }

        // Get predecessor (src_a)
        let src_a_id = match src_b.prev() {
            Some(id) => id,
            None => return false,
        };

        let src_a = match self.pool.get(src_a_id) {
            Some(s) => s,
            None => return false,
        };

        // src_a must also be Sealed
        if src_a.state() != State::Sealed {
            return false;
        }

        // Check if combined live bytes fit in one segment
        let src_a_live = src_a.live_bytes();
        let src_b_live = src_b.live_bytes();
        let segment_capacity = self.pool.segment_size() as u32;

        // Conservative check: live_bytes doesn't include headers, so we need some margin
        // Use 90% of capacity to account for header overhead
        let max_combined = (segment_capacity * 9) / 10;
        if src_a_live + src_b_live > max_combined {
            return false;
        }

        // Try to take a free segment (gracefully degrade if none available)
        let spare_id = match self.pool.reserve() {
            Some(id) => id,
            None => return false,
        };

        let spare = match self.pool.get(spare_id) {
            Some(s) => s,
            None => {
                self.pool.release(spare_id);
                return false;
            }
        };

        #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
        crate::segment::interpose::fire(crate::segment::interpose::RELOCATE_BEFORE_CLAIM);

        // Transition src_a and src_b to Relinking (allows reads, signals modification)
        if !src_a.cas_metadata(State::Sealed, State::Relinking, None, None) {
            self.pool.release(spare_id);
            return false;
        }
        if !src_b.cas_metadata(State::Sealed, State::Relinking, None, None) {
            // Rollback src_a
            src_a.cas_metadata(State::Relinking, State::Sealed, None, None);
            self.pool.release(spare_id);
            return false;
        }
        // Pairs with the fence in `TieredCache::commit_segment_set`: either
        // the item reads below see a streamed item that commit published, or
        // commit sees this state change and writes the item again.
        crate::sync::fence(std::sync::atomic::Ordering::SeqCst);

        // A writer pins a segment while it is `Live` and holds the pin until
        // its item's hashtable entry is published (`write_item_pinned`), so
        // a source sealed under a writer can still hold a reservation whose
        // header is unwritten, or an item no entry names yet. The scan below
        // would copy the first as an item with an empty key and drop the
        // second. Back out; compaction is opportunistic and the next delete
        // retries it. A reader does not stop the pass: the source is condemned
        // and its last reader frees it.
        //
        // The other half of a Dekker pair with `try_acquire_pin`: a pin taken
        // before the seal is seen here, and a pin released before this load
        // published its entry first.
        //
        // The rest repeats checks made before the claim. `src_a` can have
        // been freed and reused elsewhere since, which would fail the splice
        // after the items had moved, and a writer can have added an item that
        // no longer fits the spare. `live` is read after the pins: a writer
        // adds its item to it before it releases its pin.
        let pinned = src_a.append_pins_seqcst() > 0 || src_b.append_pins_seqcst() > 0;
        #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
        crate::segment::interpose::fire(crate::segment::interpose::COMPACT_AFTER_PINS);
        let live = src_a.live_bytes() + src_b.live_bytes();
        if pinned
            || src_a.next() != Some(segment_id)
            || src_b.bucket_id() != Some(bucket.index())
            || live > max_combined
        {
            src_a.cas_metadata(State::Relinking, State::Sealed, None, None);
            src_b.cas_metadata(State::Relinking, State::Sealed, None, None);
            self.pool.release(spare_id);
            return false;
        }

        // Taken from the claimed sources, which cannot be reused now.
        spare.set_expire_at(src_a.expire_at().min(src_b.expire_at()));
        spare.set_bucket_id(bucket.index());

        // Helper to copy items from a source segment to the spare
        let copy_items = |src: &SliceSegment<'static>, src_id: u32| {
            let header_size = BasicHeader::SIZE;
            let mut offset = 0u32;
            let write_offset = src.settled_write_offset();

            while offset < write_offset {
                if let Some(data) = src.header_ptr(offset, header_size) {
                    if let Some(header) = unsafe { BasicHeader::try_from_ptr(data) } {
                        // The segment's stride, not the 8-byte padded body size: a scan
                        // that advances by anything but what the append advanced by
                        // desyncs after the first item on a coarser-aligned pool.
                        let item_size = src.item_stride(header.padded_size());

                        // Skip deleted items
                        if !header.is_deleted() {
                            let optional_start = offset as usize + header_size;
                            let optional_len = header.optional_len() as usize;
                            let key_start = optional_start + optional_len;
                            let key_len = header.key_len() as usize;
                            let value_start = key_start + key_len;
                            let value_len = header.value_len() as usize;

                            if let (Some(key), Some(value), Some(optional)) = (
                                src.data_slice(key_start as u32, key_len),
                                src.data_slice(value_start as u32, value_len),
                                src.data_slice(optional_start as u32, optional_len),
                            ) && let Some(new_offset) = spare.append_item(key, value, optional)
                            {
                                let old_loc = ItemLocation::new(
                                    self.pool.layout(),
                                    self.pool.pool_id(),
                                    src_id,
                                    src.incarnation(),
                                    offset,
                                );
                                let new_loc = ItemLocation::new(
                                    self.pool.layout(),
                                    self.pool.pool_id(),
                                    spare_id,
                                    spare.incarnation(),
                                    new_offset,
                                );

                                // Update hashtable (preserve frequency)
                                if !hashtable.cas_location(
                                    key,
                                    old_loc.to_location(),
                                    new_loc.to_location(),
                                    true,
                                ) {
                                    // The entry was unlinked or replaced
                                    // since the copy: delete the copy and
                                    // uncount it. `mark_deleted_at_offset`
                                    // sets the flag but leaves the copy in
                                    // `live_items`, which `append_item`
                                    // counted it in.
                                    let _ = spare.mark_deleted(new_offset, key);
                                }
                            }
                            // If spare is full, just stop (partial copy is fine)
                        }

                        offset += item_size;
                    } else {
                        break;
                    }
                } else {
                    break;
                }
            }
        };

        // `Relinking` while it is filled, so a GET or SET of a relocated key
        // resolves its entry in the spare (see `try_merge_eviction`).
        if !spare.cas_metadata(State::Reserved, State::Relinking, None, None) {
            src_a.cas_metadata(State::Relinking, State::Sealed, None, None);
            src_b.cas_metadata(State::Relinking, State::Sealed, None, None);
            self.pool.release(spare_id);
            return false;
        }

        // Copy items from src_a first (older), then src_b
        copy_items(src_a, src_a_id);
        copy_items(src_b, segment_id);

        #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
        crate::segment::interpose::fire(crate::segment::interpose::RELOCATE_BEFORE_SPLICE);

        // Replace src_a and src_b with spare in the chain
        // This transitions src_a and src_b to AwaitingRelease
        if bucket
            .replace_adjacent_segments(src_a_id, segment_id, spare_id, &self.pool)
            .is_err()
        {
            // Rollback: restore states and discard the spare
            src_a.cas_metadata(State::Relinking, State::Sealed, None, None);
            src_b.cas_metadata(State::Relinking, State::Sealed, None, None);
            self.discard_unspliced_spare(spare_id, hashtable);
            return false;
        }

        // Compaction successful!
        // src_a and src_b are now in AwaitingRelease state.
        // They will be returned to the free pool when their last reader drops.
        true
    }

    /// Discard a spare that items were relocated into but that could not be
    /// spliced into its bucket.
    ///
    /// The relocated items' index entries point into the spare and readers
    /// may hold it, so it cannot go straight back to the pool. It is evicted
    /// like any detached segment: swept out of the index, then freed, or
    /// condemned for the last reader to free.
    fn discard_unspliced_spare<H: Hashtable>(&self, spare_id: u32, hashtable: &H) {
        if let Some(spare) = self.pool.get(spare_id)
            && spare.cas_metadata(State::Relinking, State::Draining, None, None)
        {
            self.process_evicted_segment(spare_id, hashtable);
        }
    }

    /// Mark the item at `location` deleted. Returns its segment, or `None`
    /// if `location` is another pool's or from an earlier incarnation of the
    /// segment.
    fn mark_item_deleted(&self, location: ItemLocation) -> Option<u32> {
        if location.pool_id() != self.pool.pool_id() {
            return None;
        }
        let (_, segment_id, incarnation, offset) = location.unpack(self.pool.layout());
        let segment = self.pool.get(segment_id)?;
        super::mark_if_current(segment, incarnation, || {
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
        })
        .then_some(segment_id)
    }

    /// Try to free a segment if it has no live items.
    ///
    /// This is called after `mark_deleted` to eagerly reclaim segments that
    /// become empty due to overwrites or deletes, rather than waiting for
    /// the next eviction cycle.
    ///
    /// Returns `true` if the segment was freed.
    fn try_free_empty_segment(&self, segment_id: u32) -> bool {
        let segment = match self.pool.get(segment_id) {
            Some(s) => s,
            None => return false,
        };

        // Segment must be Sealed to be removed (Live segments are still being written to)
        if segment.state_seqcst() != State::Sealed {
            return false;
        }

        // This function frees without sweeping, so it must not take a
        // segment holding a streamed SET. The SET pins the segment while it is
        // `Live` and publishes its item before releasing the pin, so the
        // order of these checks matters: state, then `ref_count`, then
        // `live_items`. A pin taken while `Live` is seen by the `ref_count`
        // load; a pin already released published its item first, and the
        // pin's `SeqCst` release orders that increment before the
        // `live_items` load.
        if segment.ref_count_seqcst() > 0 {
            return false;
        }

        // Only proceed if segment is truly empty
        if segment.live_items() > 0 {
            return false;
        }

        // Get the bucket this segment belongs to
        let bucket_id = match segment.bucket_id() {
            Some(id) => id as usize,
            None => return false,
        };

        let bucket = self.buckets.get_bucket_by_index(bucket_id);

        // A sole segment is left to expiry.
        if bucket.segment_count() < 2 {
            return false;
        }

        // The checks above are repeated under the chain mutex: since then the
        // segment can have been freed and reused, and hold live items that
        // nothing below would sweep.
        #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
        crate::segment::interpose::fire(crate::segment::interpose::FREE_EMPTY_BEFORE_DETACH);
        let removed_id = bucket.detach_empty_segment(&self.pool, segment_id).ok();

        if let Some(id) = removed_id {
            if let Some(seg) = self.pool.get(id) {
                // Claim before counting (#133), exactly as the eviction paths
                // do: `Draining` still admits key-verify readers, so a zero
                // read under it can be invalidated by an arrival before the
                // `Locked` CAS. There are no live items to sweep here -- that
                // is this function's precondition -- so the claim is the whole
                // of it.
                let claimed = super::try_claim_for_clear(seg);
                if claimed && seg.ref_count_seqcst() == 0 {
                    seg.cas_metadata(State::Locked, State::Reserved, None, None);
                    self.pool.release(id);
                } else {
                    // Active readers (or a lost claim): defer to the last
                    // reference out.
                    let held = if claimed {
                        State::Locked
                    } else {
                        State::Draining
                    };
                    super::condemn_and_reclaim(seg, held);
                }
            } else {
                self.pool.release(id);
            }
            return true;
        }

        false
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

    /// Try to evict expired segments.
    fn try_expire_segments<H: Hashtable>(&self, hashtable: &H) -> usize {
        let now = Self::now_secs();
        let mut expired_count = 0;

        // Check each bucket for expired segments
        for bucket in self.buckets.iter() {
            // Check if head segment is expired
            if let Some(head_id) = bucket.head()
                && let Some(segment) = self.pool.get(head_id)
            {
                let expire_at = segment.expire_at();
                if expire_at > 0 && now >= expire_at {
                    #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
                    crate::segment::interpose::fire(crate::segment::interpose::EXPIRE_BEFORE_EVICT);
                    // Checked again under the bucket's chain mutex: the head
                    // can have been freed and reused since it was read here.
                    if let Ok(evicted_id) = bucket.evict_expired_head(&self.pool, now) {
                        self.process_evicted_segment(evicted_id, hashtable);
                        expired_count += 1;
                    }
                }
            }
        }

        expired_count
    }

    // --- Victim selection (#156) ---------------------------------------
    //
    // One function per eviction strategy, each answering the same question:
    // which segment goes next. They were one function until #156 -- `Fifo`,
    // `Random` and `Cte` were three config names for `evict_randomfifo`, and
    // a sweep measured all three byte-identical at every heap size.

    /// The segment the configured strategy would evict next, or `None` if
    /// nothing is evictable.
    fn pick_victim(&self) -> Option<u32> {
        match self.config.eviction_strategy {
            EvictionStrategy::Fifo => self.pick_fifo(),
            EvictionStrategy::Cte => self.pick_cte(),
            EvictionStrategy::Random => self.pick_uniform(self.buckets.next_random()),
            // Merge and Clock reach `evict` through `try_merge_eviction` and
            // only land here when it declines; random-FIFO is the fallback
            // they have always had.
            EvictionStrategy::RandomFifo => self.pick_randomfifo(self.buckets.next_random()),
            EvictionStrategy::Merge(_) | EvictionStrategy::Clock => {
                self.pick_unclaimed(self.buckets.next_random())
            }
        }
    }

    /// Visit every segment eviction may legally take right now.
    ///
    /// Three conditions, and all three matter:
    ///
    /// - `Sealed`, so the segment is neither the bucket's Live write target
    ///   nor mid-transition in someone else's merge;
    /// - still carrying a bucket id, so there is a chain to unlink it from;
    /// - in a bucket holding at least two segments. A bucket's only segment
    ///   is usually its Live tail, which the `Sealed` check already
    ///   excludes; a sole segment, `Sealed` or not, is left to expiry and to
    ///   [`Self::review_sole_segments`].
    ///
    /// The scan is over the pool rather than the chains, because `Random`,
    /// `Fifo` and `Cte` all rank segments layer-wide and a chain walk would
    /// visit the same segments plus 1024 bucket headers. It is still O(pool
    /// segments) per eviction, against O(1024) for `RandomFifo`, so on a
    /// large heap these three rules cost more per eviction than the default
    /// does -- the price of ranking every candidate, and the same price
    /// cache-rs pays for them.
    fn for_each_evictable<F>(&self, mut visit: F)
    where
        F: FnMut(u32, &SliceSegment<'static>, &TtlBucket),
    {
        for id in 0..self.pool.segment_count() as u32 {
            let Some(segment) = self.pool.get(id) else {
                continue;
            };
            if segment.state() != State::Sealed {
                continue;
            }
            let Some(bucket_id) = segment.bucket_id() else {
                continue;
            };
            let bucket = self.buckets.get_bucket_by_index(bucket_id as usize);
            if bucket.segment_count() < 2 {
                continue;
            }
            visit(id, segment, bucket);
        }
    }

    /// The oldest segment in the layer, across every bucket.
    ///
    /// Age is [`SliceSegment::create_seq`]: the order segments entered
    /// service, which for a merge destination is the merge. Unlike
    /// [`pick_randomfifo`], the bucket a segment lives in has no say.
    ///
    /// [`pick_randomfifo`]: Self::pick_randomfifo
    fn pick_fifo(&self) -> Option<u32> {
        let mut best: Option<(u32, u32)> = None;
        self.for_each_evictable(|id, segment, _| {
            let seq = segment.create_seq();
            if best.is_none_or(|(best_seq, _)| crate::slice_segment::is_older(seq, best_seq)) {
                best = Some((seq, id));
            }
        });
        best.map(|(_, id)| id)
    }

    /// The segment whose items expire soonest.
    ///
    /// `expire_at == 0` means the segment carries no segment-level expiry, so
    /// it sorts last rather than first. Ties -- and a bucket's segments share
    /// an `expire_at` to within the second they were allocated in -- go to
    /// the older segment, which keeps the choice deterministic and makes CTE
    /// degrade to FIFO within a TTL range rather than to scan order.
    fn pick_cte(&self) -> Option<u32> {
        let mut best: Option<(u32, u32, u32)> = None;
        self.for_each_evictable(|id, segment, _| {
            let expire_at = match segment.expire_at() {
                0 => u32::MAX,
                at => at,
            };
            let seq = segment.create_seq();
            let better = match best {
                None => true,
                Some((best_expire, best_seq, _)) => {
                    expire_at < best_expire
                        || (expire_at == best_expire
                            && crate::slice_segment::is_older(seq, best_seq))
                }
            };
            if better {
                best = Some((expire_at, seq, id));
            }
        });
        best.map(|(_, _, id)| id)
    }

    /// An evictable segment chosen uniformly at random.
    ///
    /// Uniform over segments, not over buckets, and with no preference for
    /// chain heads -- so this is the one rule that can take a segment out of
    /// the middle of a chain. Two passes, because the candidate count is not
    /// known until the first one finishes and materialising the list would
    /// allocate on every eviction.
    fn pick_uniform(&self, draw: u64) -> Option<u32> {
        let mut count = 0u64;
        self.for_each_evictable(|_, _, _| count += 1);
        if count == 0 {
            return None;
        }

        let target = draw % count;
        let mut seen = 0u64;
        let mut chosen = None;
        self.for_each_evictable(|id, _, _| {
            if seen == target {
                chosen = Some(id);
            }
            seen += 1;
        });
        chosen
    }

    /// The head of a bucket chosen at random, weighted by segment count.
    ///
    /// This is what the layer did for every non-merge strategy before #156.
    fn pick_randomfifo(&self, draw: u64) -> Option<u32> {
        let (_, bucket) = self.buckets.select_bucket_for_eviction_with(draw)?;
        bucket.head()
    }

    /// Merge's whole-segment choice: [`pick_randomfifo`]'s bucket, and its
    /// oldest segment no merge pass holds; failing that, the layer's oldest
    /// such segment ([`pick_fifo`]).
    ///
    /// With one thread evicting this is [`pick_randomfifo`]: a chosen
    /// bucket holds two or more segments, and its head is `Sealed`. With
    /// several, the head is often what another thread's pass has claimed,
    /// and a whole-segment eviction is what a pass falls back to when it
    /// finds every run of candidates claimed or no spare to merge into.
    /// Taking the head there failed the eviction as the lost claim had
    /// (CRUCIBLE-179). The walk is bounded by `MERGE_WALK_MAX` and reads
    /// the chain without its mutex; [`detach`] checks the segment again
    /// under it.
    ///
    /// [`pick_randomfifo`]: Self::pick_randomfifo
    /// [`pick_fifo`]: Self::pick_fifo
    /// [`detach`]: Self::detach
    fn pick_unclaimed(&self, draw: u64) -> Option<u32> {
        if let Some((_, bucket)) = self.buckets.select_bucket_for_eviction_with(draw) {
            let tail = bucket.tail();
            let mut current = bucket.head();
            let mut steps = 0;
            while let Some(id) = current
                && Some(id) != tail
                && steps < MERGE_WALK_MAX
            {
                steps += 1;
                let Some(segment) = self.pool.get(id) else {
                    break;
                };
                if segment.state() == State::Sealed {
                    return Some(id);
                }
                current = segment.next();
            }
        }
        self.pick_fifo()
    }

    /// Unlink `segment_id` from its bucket chain, leaving it Draining.
    fn detach(&self, segment_id: u32) -> Option<u32> {
        let segment = self.pool.get(segment_id)?;
        let bucket = self
            .buckets
            .get_bucket_by_index(segment.bucket_id()? as usize);
        if bucket.head() == Some(segment_id) {
            bucket.evict_head_segment(&self.pool).ok()
        } else {
            bucket.remove_segment(segment_id, &self.pool).ok()
        }
    }

    /// Detach a segment that is its bucket's only one, for a write that needs
    /// a segment: the one [`Self::review_sole_segments`] chooses, or else,
    /// when no bucket holds two or more, the oldest
    /// ([`TtlBuckets::evict_oldest_sole_segment`]).
    fn detach_sole_segment<H: Hashtable>(&self, hashtable: &H) -> Option<u32> {
        self.review_sole_segments(hashtable, true)
            .or_else(|| self.buckets.evict_oldest_sole_segment(&self.pool))
    }

    /// Sweep the segment an unforced [`Self::review_sole_segments`]
    /// detaches, passing items whose fate is `Demote` to `demoter`.
    /// Returns `None` if it detached none, else whether it was freed (a
    /// segment with readers is freed when they finish).
    fn evict_reviewed<H, F>(&self, hashtable: &H, demoter: Option<F>) -> Option<bool>
    where
        H: Hashtable,
        F: FnMut(&[u8], &[u8], &[u8], Duration, Location),
    {
        let id = self.review_sole_segments(hashtable, false)?;
        Some(self.evict_segment(id, hashtable, demoter))
    }

    /// Visit the items of a segment that are not marked deleted, with their
    /// locations and strides, until `f` returns false. Holds a reference on
    /// the segment meanwhile, so that it is not reused under the reads;
    /// returns whether it could take one.
    fn for_each_live_item<F>(&self, segment_id: u32, mut f: F) -> bool
    where
        F: FnMut(&[u8], Location, u32) -> bool,
    {
        let Some(segment) = self.pool.get(segment_id) else {
            return false;
        };
        let incarnation = segment.incarnation();
        crate::layer::read_if_current(segment, incarnation, || {
            let mut offset = 0u32;
            let write_offset = segment.settled_write_offset();
            while offset < write_offset {
                let Some(span) = BasicItemSpan::parse(segment, offset) else {
                    break;
                };
                if !span.deleted {
                    let Some(key) = segment.data_slice(span.key_start, span.key_len) else {
                        break;
                    };
                    let location = ItemLocation::new(
                        self.pool.layout(),
                        self.pool.pool_id(),
                        segment_id,
                        incarnation,
                        offset,
                    )
                    .to_location();
                    if !f(key, location, span.stride) {
                        break;
                    }
                }
                offset += span.stride;
            }
            Some(())
        })
        .is_some()
    }

    /// The bytes of a segment's items whose frequency is not 0, counted
    /// until they pass `enough`. `None` if the segment is gone.
    fn sole_read_bytes<H: Hashtable>(
        &self,
        segment_id: u32,
        hashtable: &H,
        enough: u64,
    ) -> Option<u64> {
        let mut read = 0u64;
        self.for_each_live_item(segment_id, |key, location, stride| {
            if hashtable
                .get_item_frequency(key, location)
                .is_some_and(|freq| freq > 0)
            {
                read += stride as u64;
            }
            read <= enough
        })
        .then_some(read)
    }

    /// The most read bytes with which a sole segment counts as not read.
    fn sole_cold_bytes(segment: &SliceSegment<'static>) -> u64 {
        segment.live_bytes() as u64 / SOLE_COLD_DIVISOR
    }

    /// What tells a later review that a sole segment took no writes: its
    /// age, which no other segment has, and how far it is written.
    fn sole_mark(segment: &SliceSegment<'static>) -> u64 {
        ((segment.create_seq() as u64) << 32) | segment.settled_write_offset() as u64
    }

    /// Whether `sole`'s range has stopped writing to it: it is sealed, so the
    /// range's next write appends a segment after it, or it took no writes
    /// since its last review.
    fn sole_is_idle(&self, sole: SoleSegment, segment: &SliceSegment<'static>) -> bool {
        let bucket = self.buckets.get_bucket_by_index(sole.bucket as usize);
        segment.state() == State::Sealed || bucket.review_mark() == Self::sole_mark(segment)
    }

    /// Keep a reviewed segment until the layer has turned over around it
    /// again: make it the layer's youngest, and mark it for
    /// [`Self::sole_is_idle`]. With `clear_reads`, set its items'
    /// frequencies to 0, so that the next review sees only later reads.
    ///
    /// The age changes first: a thread that finds the frequencies at 0 while
    /// it reviews the same segment then also finds that its age has changed.
    fn sole_second_chance<H: Hashtable>(
        &self,
        sole: SoleSegment,
        segment: &SliceSegment<'static>,
        hashtable: &H,
        clear_reads: bool,
    ) {
        if segment.create_seq() != sole.seq {
            return;
        }
        segment.renew_create_seq();
        self.buckets
            .get_bucket_by_index(sole.bucket as usize)
            .set_review_mark(Self::sole_mark(segment));
        if clear_reads {
            self.for_each_live_item(sole.id, |key, location, _| {
                hashtable.clear_item_frequency(key, location);
                true
            });
        }
    }

    fn detach_sole(&self, sole: SoleSegment) -> Option<u32> {
        if self.pool.get(sole.id)?.create_seq() != sole.seq {
            return None;
        }
        let id = self
            .buckets
            .get_bucket_by_index(sole.bucket as usize)
            .evict_sole_segment(&self.pool, sole.id)
            .ok()?;
        self.buckets.note_sole_evicted();
        Some(id)
    }

    /// Detach one old segment that is its TTL bucket's only one, if its
    /// items are not read and its range no longer writes to it. The caller
    /// sweeps it.
    ///
    /// The eviction strategies take segments only from buckets that hold two
    /// or more. Without this, a range's only segment stays until it expires,
    /// however little it holds, and enough of them leave the other ranges
    /// almost no segments (CRUCIBLE-165).
    ///
    /// A sole segment is due once it is older than the oldest segment the
    /// strategy could take next. Of the [`SOLE_REVIEW_MAX`] oldest that are
    /// due, in order of age:
    ///
    /// - one its range still writes to is kept: the range would take a new
    ///   segment at once, so evicting it frees nothing;
    /// - the first that is idle has its items' frequencies looked up. It is
    ///   detached if at most 1/[`SOLE_COLD_DIVISOR`] of its live bytes were
    ///   read, and kept otherwise. Either way the review ends, so that an
    ///   eviction looks at the items of one segment at most.
    ///
    /// One that is kept is not due again until the layer has turned over
    /// around it.
    ///
    /// When no bucket holds two, nothing is due. With `forced`, for a write
    /// that needs a segment, one is then detached all the same
    /// ([`Self::detach_least_read_sole`]).
    fn review_sole_segments<H: Hashtable>(&self, hashtable: &H, forced: bool) -> Option<u32> {
        let (oldest, found, chain) = self.oldest_sole_segments();
        let oldest = &oldest[..found];
        let Some(chain) = chain else {
            return if forced {
                self.detach_least_read_sole(oldest, hashtable)
            } else {
                None
            };
        };
        let first = oldest.first()?;
        if !crate::slice_segment::is_older(first.seq, chain) {
            return None;
        }
        let chain = self.oldest_in_chains(chain, first.seq)?;
        for &sole in oldest {
            if !crate::slice_segment::is_older(sole.seq, chain) {
                return None;
            }
            let Some(segment) = self.pool.get(sole.id) else {
                continue;
            };
            if segment.create_seq() != sole.seq {
                continue;
            }
            if !self.sole_is_idle(sole, segment) {
                self.sole_second_chance(sole, segment, hashtable, false);
                continue;
            }
            let cold = Self::sole_cold_bytes(segment);
            let Some(read) = self.sole_read_bytes(sole.id, hashtable, cold) else {
                continue;
            };
            if read <= cold {
                return self.detach_sole(sole);
            }
            self.sole_second_chance(sole, segment, hashtable, true);
            return None;
        }
        None
    }

    /// The oldest [`SOLE_REVIEW_MAX`] sole segments with no append pin,
    /// oldest first, how many there are, and the age of the oldest segment
    /// the strategy could take next, by the heads of the chains only
    /// ([`Self::oldest_in_chains`]): `None` when no bucket holds two.
    fn oldest_sole_segments(&self) -> ([SoleSegment; SOLE_REVIEW_MAX], usize, Option<u32>) {
        use crate::slice_segment::is_older;
        let cte = matches!(self.config.eviction_strategy, EvictionStrategy::Cte);
        let mut oldest = [SoleSegment::default(); SOLE_REVIEW_MAX];
        let mut found = 0usize;
        // The expiry, under `cte` only, and the age.
        let mut chain: Option<(u32, u32)> = None;
        for (index, bucket) in self.buckets.iter().enumerate() {
            let count = bucket.segment_count();
            if count == 0 {
                continue;
            }
            let Some(head) = bucket.head() else {
                continue;
            };
            let Some(segment) = self.pool.get(head) else {
                continue;
            };
            let seq = segment.create_seq();
            if count >= 2 {
                // `cte` takes the segment that expires first, and may never
                // get to the oldest.
                let expiry = match segment.expire_at() {
                    at if cte && at != 0 => at,
                    _ => u32::MAX,
                };
                if chain.is_none_or(|(best_expiry, best)| {
                    expiry < best_expiry || (expiry == best_expiry && is_older(seq, best))
                }) {
                    chain = Some((expiry, seq));
                }
                continue;
            }
            if segment.append_pins_seqcst() > 0 {
                continue;
            }
            let mut at = found;
            while at > 0 && is_older(seq, oldest[at - 1].seq) {
                at -= 1;
            }
            if at < SOLE_REVIEW_MAX {
                let end = found.min(SOLE_REVIEW_MAX - 1);
                oldest.copy_within(at..end, at + 1);
                oldest[at] = SoleSegment {
                    seq,
                    bucket: index as u16,
                    id: head,
                };
                found = (found + 1).min(SOLE_REVIEW_MAX);
            }
        }
        (oldest, found, chain.map(|(_, seq)| seq))
    }

    /// The age of the oldest segment in any bucket of two or more, given the
    /// oldest head's; `None` once one is found that is older than `sole`.
    ///
    /// Only a merge pass leaves a head younger than the segments after it: it
    /// puts its destination, which is new, at the head, and several threads
    /// put several there. So the other strategies need no walk, and `merge`
    /// only when a sole segment is older than every head.
    fn oldest_in_chains(&self, head: u32, sole: u32) -> Option<u32> {
        use crate::slice_segment::is_older;
        let mut oldest = head;
        if self.config.eviction_strategy.merge_params().is_none() {
            return Some(oldest);
        }
        for bucket in self.buckets.iter() {
            let count = bucket.segment_count();
            if count < 2 {
                continue;
            }
            // Bounded, as another thread can relink a segment meanwhile.
            let mut at = bucket.head();
            for _ in 0..count {
                let Some(segment) = at.and_then(|id| self.pool.get(id)) else {
                    break;
                };
                let seq = segment.create_seq();
                if is_older(seq, sole) {
                    return None;
                }
                if is_older(seq, oldest) {
                    oldest = seq;
                }
                at = segment.next();
            }
        }
        Some(oldest)
    }

    /// Detach the least read of `soles` that are idle, or of all if none is,
    /// and give the others that are read or written a second chance.
    fn detach_least_read_sole<H: Hashtable>(
        &self,
        soles: &[SoleSegment],
        hashtable: &H,
    ) -> Option<u32> {
        // With a hot set over 9 or 10 TTL ranges in a 16-segment main cache,
        // taking the least read whether idle or not doubled the evictions.
        let idle = |sole: SoleSegment| {
            self.pool
                .get(sole.id)
                .is_some_and(|segment| self.sole_is_idle(sole, segment))
        };
        let mut is_idle = [false; SOLE_REVIEW_MAX];
        for (i, &sole) in soles.iter().enumerate() {
            is_idle[i] = idle(sole);
        }
        let any_idle = is_idle.contains(&true);
        let mut reads = [None; SOLE_REVIEW_MAX];
        let mut least: Option<(u64, usize)> = None;
        for (i, &sole) in soles.iter().enumerate() {
            if any_idle && !is_idle[i] {
                continue;
            }
            reads[i] = self.sole_read_bytes(sole.id, hashtable, u64::MAX);
            if let Some(read) = reads[i]
                && least.is_none_or(|(best, _)| read < best)
            {
                least = Some((read, i));
            }
        }
        let (_, victim) = least?;
        let detached = self.detach_sole(soles[victim]);
        for (i, &sole) in soles.iter().enumerate() {
            let Some(segment) = self.pool.get(sole.id) else {
                continue;
            };
            let hot = reads[i].is_some_and(|read| read > Self::sole_cold_bytes(segment));
            if i != victim && (hot || !is_idle[i]) {
                self.sole_second_chance(sole, segment, hashtable, hot);
            }
        }
        detached
    }

    /// Whether a write into this layer found its bucket's tail full and the
    /// pool empty since a sole segment was last evicted. See
    /// [`TtlBuckets::evict_oldest_sole_segment_if_refused`].
    pub fn write_refused(&self) -> bool {
        self.buckets.refused()
    }

    /// Evict a segment that is its bucket's only one: an old one whose items
    /// are not read, or, when no bucket holds two, the least read of a few.
    /// Items whose fate is `Demote` are unlinked.
    ///
    /// For `TieredCache::ensure_space`, after ordinary eviction freed too
    /// little. Returns whether a segment was evicted.
    pub fn evict_sole_segment<H: Hashtable>(&self, hashtable: &H) -> bool {
        match self.detach_sole_segment(hashtable) {
            Some(segment_id) => {
                self.process_evicted_segment(segment_id, hashtable);
                true
            }
            None => false,
        }
    }

    /// As [`Self::evict_sole_segment`], passing items whose fate is `Demote`
    /// to `demoter`.
    pub fn evict_sole_segment_with_demoter<H, F>(&self, hashtable: &H, demoter: F) -> bool
    where
        H: Hashtable,
        F: FnMut(&[u8], &[u8], &[u8], Duration, Location),
    {
        match self.detach_sole_segment(hashtable) {
            Some(segment_id) => {
                self.process_evicted_segment_with_demoter(segment_id, hashtable, demoter);
                true
            }
            None => false,
        }
    }

    /// Evict whichever segment the configured strategy chose.
    fn evict_selected<H: Hashtable>(&self, hashtable: &H) -> bool {
        match self.pick_victim().and_then(|id| self.detach(id)) {
            Some(segment_id) => {
                self.process_evicted_segment(segment_id, hashtable);
                true
            }
            None => false,
        }
    }

    /// [`evict_selected`] with a demotion callback.
    ///
    /// [`evict_selected`]: Self::evict_selected
    fn evict_selected_with_demoter<H, F>(&self, hashtable: &H, demoter: F) -> bool
    where
        H: Hashtable,
        F: FnMut(&[u8], &[u8], &[u8], Duration, Location),
    {
        match self.pick_victim().and_then(|id| self.detach(id)) {
            Some(segment_id) => {
                self.process_evicted_segment_with_demoter(segment_id, hashtable, demoter);
                true
            }
            None => false,
        }
    }

    /// Merge's whole-segment fallback, demoting when the pass has a demoter.
    fn evict_selected_or_demote<H, F>(&self, hashtable: &H, demoter: Option<F>) -> bool
    where
        H: Hashtable,
        F: FnMut(&[u8], &[u8], &[u8], Duration, Location),
    {
        match demoter {
            Some(demoter) => self.evict_selected_with_demoter(hashtable, demoter),
            None => self.evict_selected(hashtable),
        }
    }

    /// The segments of the chain of TTL `ttl`, head first, with their states.
    #[cfg(all(test, not(feature = "loom")))]
    pub(crate) fn chain_states_for_test(&self, ttl: Duration) -> Vec<(u32, State)> {
        let mut chain = Vec::new();
        let mut current = self.buckets.get_bucket(ttl).head();
        while let Some(id) = current {
            let segment = self.pool.get(id).expect("segment");
            chain.push((id, segment.state()));
            current = segment.next();
        }
        chain
    }

    /// Claim the first `n` segments of the chain of TTL `ttl`, as a merge
    /// pass of another thread would.
    #[cfg(all(test, not(feature = "loom")))]
    pub(crate) fn claim_head_for_test(&self, ttl: Duration, n: usize) {
        for (id, _) in self.chain_states_for_test(ttl).into_iter().take(n) {
            let segment = self.pool.get(id).expect("segment");
            assert!(segment.cas_metadata(State::Sealed, State::Relinking, None, None));
        }
    }

    /// Claim every segment of the chain of TTL `ttl` but its tail, as merge
    /// passes of other threads would.
    #[cfg(all(test, not(feature = "loom")))]
    pub(crate) fn claim_all_but_tail_for_test(&self, ttl: Duration) {
        let bucket = self.buckets.get_bucket(ttl);
        let mut current = bucket.head();
        while let Some(id) = current
            && Some(id) != bucket.tail()
        {
            let segment = self.pool.get(id).expect("segment");
            assert!(segment.cas_metadata(State::Sealed, State::Relinking, None, None));
            current = segment.next();
        }
    }

    /// Merge passes counted in flight: claiming their candidates, or past
    /// the claim and not yet ended.
    pub(crate) fn merges_in_flight(&self) -> usize {
        self.merges_in_flight
            .load(std::sync::atomic::Ordering::Acquire) as usize
    }

    /// [`Self::merges_in_flight`] when each pass frees a segment as it
    /// ends, else 0: a pass frees one only when it merges two or more
    /// segments into its spare. `MergeConfig::CLOCK` takes one, and its
    /// pass may free none, so a write does not wait on it, or give up for
    /// it, as for one that will free space.
    pub(crate) fn freeing_merges_in_flight(&self) -> usize {
        match self.config.eviction_strategy.merge_params() {
            Some(merge) if merge.min_segments >= 2 => self.merges_in_flight(),
            _ => 0,
        }
    }

    /// Wait for a merge pass in flight to end, within the write's budget of
    /// [`MERGE_WAIT`] ([`MergeWaitBudget`]). Returns whether one ended;
    /// `false` at once when none is in flight or the budget is spent.
    ///
    /// For a merge pass that found every run it could claim held by other
    /// passes, or no spare to merge into. Yields rather than spins: the pass
    /// being waited for may need this core.
    pub(crate) fn await_merge_pass(&self) -> bool {
        use std::sync::atomic::Ordering::Acquire;
        let ended = self.merges_ended.load(Acquire);
        let one_ended = || self.merges_ended.load(Acquire) != ended;
        if self.merges_in_flight.load(Acquire) == 0 {
            // Ended between the two loads, or none was in flight.
            return one_ended();
        }
        if defer_contended() {
            return false;
        }
        let now = std::time::Instant::now();
        let deadline = WRITE_WAIT.with(|wait| match wait.get() {
            None => now + MERGE_WAIT,
            Some(w @ WriteWait { deadline: None, .. }) => {
                #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
                WAITS_GRANTED.with(|g| g.set((g.get().0 + 1, g.get().1)));
                wait.set(Some(WriteWait {
                    deadline: Some(now + MERGE_WAIT),
                    ..w
                }));
                now + MERGE_WAIT
            }
            Some(WriteWait {
                deadline: Some(at), ..
            }) => at,
        });
        if now >= deadline {
            return one_ended();
        }
        loop {
            crate::sync::yield_now();
            #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
            crate::segment::interpose::fire(crate::segment::interpose::MERGE_WAIT_YIELD);
            if one_ended() {
                return true;
            }
            if self.merges_in_flight.load(Acquire) == 0 {
                return one_ended();
            }
            if std::time::Instant::now() >= deadline {
                return false;
            }
        }
    }

    /// Claim every candidate of a merge pass, `Sealed -> Relinking`, in
    /// order. On a lost claim, the ones already claimed go back to `Sealed`
    /// and this returns `false`.
    fn claim_merge_candidates(&self, candidates: &[u32]) -> bool {
        // A pass is counted before it holds anything a waiter could wait
        // on: one counted only after its claim, descheduled in between,
        // leaves every waiter with candidates claimed and nothing to wait
        // for, and each evicts a segment whole.
        debug_assert!(
            self.merges_in_flight
                .load(std::sync::atomic::Ordering::Relaxed)
                > 0,
            "a merge pass claims before it is counted in flight"
        );
        for (i, &cand_id) in candidates.iter().enumerate() {
            let won = self
                .pool
                .get(cand_id)
                .is_some_and(|seg| seg.cas_metadata(State::Sealed, State::Relinking, None, None));
            if !won {
                // Rollback previously transitioned candidates
                for &prev_id in &candidates[..i] {
                    if let Some(prev) = self.pool.get(prev_id) {
                        prev.cas_metadata(State::Relinking, State::Sealed, None, None);
                    }
                }
                return false;
            }
        }
        true
    }

    /// Merge eviction: SSD garbage-collection style.
    ///
    /// Selects N candidate segments from the head of a bucket, reserves a spare,
    /// copies high-frequency items into the spare, frees the candidates.
    ///
    /// The retained set has to fit *one* spare, which is `1/N` of the chain's
    /// capacity, so the threshold is chosen before anything is copied:
    ///
    /// - **Phase A** walks the chain once and memoizes each live item's
    ///   frequency, accumulating bytes per frequency class as it goes. That
    ///   is one hashtable probe per item, and the only one the pass makes.
    /// - **Phase B** reads the threshold off the histogram: the lowest one
    ///   whose retained bytes fit the spare, floored by `initial_threshold`
    ///   and capped further by `target_ratio`.
    /// - **Phase C** copies the memoized survivors.
    ///
    /// Reacting to the retention ratio *after* each segment, as this used to,
    /// commits the pass to overshooting before it can adapt; the spare then
    /// fills mid-chain and the remainder is discarded by position rather than
    /// by frequency (#154). Choosing up front, in bytes, makes the capacity
    /// bound structural: position can now only decide *within* the single
    /// class that straddles the boundary, where order is arbitrary anyway.
    ///
    /// With a `demoter`, a pruned item goes to it rather than being dropped,
    /// if its reads meet the layer's `demotion_threshold`: the layer below
    /// gets what merge ranked cold, and the fallbacks demote too. Without
    /// one, pruned items are discarded.
    fn try_merge_eviction<H, F>(
        &self,
        merge_config: &crate::config::MergeConfig,
        hashtable: &H,
        mut demoter: Option<F>,
    ) -> EvictResult
    where
        H: Hashtable,
        F: FnMut(&[u8], &[u8], &[u8], Duration, Location),
    {
        // Claim a run of candidates. Several threads that need space at once
        // start from the same bucket, and all but one used to lose the claim
        // and give up their attempt at once, while the winner's pass ran:
        // with ten attempts per write, SETs were refused (CRUCIBLE-179). A
        // thread that loses one takes the next unclaimed run of the bucket,
        // or of another bucket, for `MERGE_CLAIM_ROUNDS` rounds, keeping its
        // spare. One that finds none, or no spare, waits, bounded, for a
        // pass in flight to end, and only then evicts one unclaimed segment
        // whole (`pick_unclaimed`).
        let mut spare_id = None;
        // Whether a run was claimed by another pass, or no spare was left:
        // a whole-segment eviction, then the wait, instead of the merge.
        let mut contended = false;
        let mut claimed = None;
        for _ in 0..MERGE_CLAIM_ROUNDS {
            // Select a bucket for eviction (weighted by segment count)
            let Some((bucket_idx, bucket)) = self.buckets.select_bucket_for_eviction() else {
                break;
            };

            // Get N candidates from the bucket's cursor or head, past any
            // run another pass holds.
            let (candidates, skipped) = self.buckets.select_unclaimed_merge_candidates(
                bucket_idx,
                merge_config.min_segments,
                &self.pool,
            );

            // Need at least min_segments candidates
            if candidates.len() < merge_config.min_segments {
                if skipped {
                    contended = true;
                    continue;
                }
                if let Some(spare_id) = spare_id {
                    self.pool.release(spare_id);
                }
                // Fall back to random eviction
                return freed_if(self.evict_selected_or_demote(hashtable, demoter));
            }

            // Reserve a spare segment for compaction
            let id = match spare_id {
                Some(id) => id,
                None => match self.pool.reserve_spare() {
                    Some(id) => *spare_id.insert(id),
                    None => {
                        contended = true;
                        break;
                    }
                },
            };
            if self.pool.get(id).is_none() {
                self.pool.release(id);
                return EvictResult::NoCandidate;
            }

            #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
            crate::segment::interpose::fire(crate::segment::interpose::RELOCATE_BEFORE_CLAIM);

            // Counted in flight before the claim, so that a waiter never sees
            // the candidates claimed and no pass in flight to wait for.
            let in_flight = MergeInFlight::enter(self);
            // Transition all candidates: Sealed → Relinking
            if self.claim_merge_candidates(&candidates) {
                claimed = Some((bucket, candidates, in_flight));
                break;
            }
            in_flight.abandon();
            contended = true;
        }
        let Some((bucket, mut candidates, _in_flight)) = claimed else {
            if let Some(spare_id) = spare_id {
                self.pool.release(spare_id);
            }
            if !contended {
                return EvictResult::NoCandidate;
            }
            // Deferring, the write gives up for passes in flight, which free
            // space when they end. With none in flight, nothing else will:
            // no spare was left, and a segment is evicted whole at once.
            if self.freeing_merges_in_flight() > 0 && defer_contended() {
                return EvictResult::NoCandidate;
            }
            // Other passes hold the runs this one could merge, or the spares
            // it could merge into. Each frees space when it ends, keeping the
            // hot items of its run: wait for one rather than evict a segment
            // whole, hot items included. Only when none is in flight, or the
            // write's budget for waiting is spent, is a segment evicted whole
            // (`pick_unclaimed`).
            if self.await_merge_pass() {
                return EvictResult::Waited;
            }
            return freed_if(self.evict_selected_or_demote(hashtable, demoter));
        };
        let (Some(spare_id), Some(spare)) = (spare_id, spare_id.and_then(|id| self.pool.get(id)))
        else {
            unreachable!("a claimed pass has reserved its spare, and checked it");
        };

        // Pairs with the fence in `TieredCache::commit_segment_set`: either
        // the item reads below see a streamed item that commit published, or
        // commit sees this state change and writes the item again.
        crate::sync::fence(std::sync::atomic::Ordering::SeqCst);

        // A candidate with an append pin may hold a writer's reservation or an
        // item whose entry is not published yet, which the scan below would
        // misparse or drop (see `try_compact_segment`). Only the prefix
        // before the first one is merged; the rest go back to `Sealed`.
        // A prefix keeps the run contiguous, which `replace_segments` needs.
        let pinned = candidates
            .iter()
            .enumerate()
            .position(|(i, &id)| {
                // A candidate freed and reused since the chain was walked is
                // no longer the one after its predecessor.
                let relinked = i > 0
                    && self
                        .pool
                        .get(candidates[i - 1])
                        .is_some_and(|prev| prev.next() != Some(id));
                self.pool.get(id).is_some_and(|s| {
                    relinked || s.bucket_id() != Some(bucket.index()) || s.append_pins_seqcst() > 0
                })
            })
            .unwrap_or(candidates.len());
        if pinned < candidates.len() {
            for &cand_id in &candidates[pinned..] {
                if let Some(seg) = self.pool.get(cand_id) {
                    seg.cas_metadata(State::Relinking, State::Sealed, None, None);
                }
            }
            let after = self.pool.get(candidates[pinned]).and_then(|s| s.next());
            candidates.truncate(pinned);
            if candidates.len() < merge_config.min_segments.min(2) {
                // The next pass starts after the held segment, or every pass
                // until its holder lets go would stop here again.
                if let Some(next) = after
                    && let Some(seg) = self.pool.get(next)
                {
                    bucket.set_merge_cursor(next, seg.generation());
                }
                for &cand_id in &candidates {
                    if let Some(seg) = self.pool.get(cand_id) {
                        seg.cas_metadata(State::Relinking, State::Sealed, None, None);
                    }
                }
                self.pool.release(spare_id);
                return freed_if(self.evict_selected_or_demote(hashtable, demoter));
            }
        }

        // Taken from the claimed candidates that are left, which cannot be
        // reused now.
        let min_expire = candidates
            .iter()
            .filter_map(|&id| self.pool.get(id))
            .map(|seg| seg.expire_at())
            .min()
            .unwrap_or(u32::MAX);
        spare.set_expire_at(min_expire);
        spare.set_bucket_id(bucket.index());

        // ---- Phase A: scan the chain once, memoizing every live item.
        //
        // One `get_frequency` probe per item, here and nowhere else. The
        // probe resolves the key through the hashtable and back into segment
        // memory, so it dominates the pass; phase C reads the frequency back
        // out of this vector rather than asking again.
        let estimated_items: usize = candidates
            .iter()
            .filter_map(|&id| self.pool.get(id))
            .map(|seg| seg.live_items() as usize)
            .sum();
        let mut scanned: Vec<ScannedItem> = Vec::with_capacity(estimated_items);
        // Bytes per frequency class. Frequency is a `u8`, so every class has
        // a slot and no bucketing is needed.
        // One histogram per candidate, not one for the chain. A shared
        // histogram lets a hot candidate spend the whole allowance and
        // leaves the next with nothing, and it calibrates the threshold
        // against bytes from candidates a pass that stops early will never
        // reach. cache-rs budgets per segment for the same reason.
        let mut class_bytes = vec![[0u64; 256]; candidates.len()];

        for (cand_idx, &cand_id) in candidates.iter().enumerate() {
            let segment = match self.pool.get(cand_id) {
                Some(s) => s,
                None => continue,
            };

            let mut offset = 0u32;
            let write_offset = segment.settled_write_offset();

            while offset < write_offset {
                let span = match BasicItemSpan::parse(segment, offset) {
                    Some(s) => s,
                    None => break,
                };

                if span.deleted {
                    offset += span.stride;
                    continue;
                }

                let key = match segment.data_slice(span.key_start, span.key_len) {
                    Some(k) => k,
                    None => break,
                };

                // 0 means the hashtable no longer indexes this item, and a
                // lost item is never carried forward. An indexed one is
                // counted as its reads + 1: the counter now starts at 0 on
                // insert (a write is not an access), and rank 0 is "never
                // retained" throughout this pass -- `threshold_for_budget`
                // counts classes 1..=255 and `retention_rank` maps 0 to 0.
                // Ranking an unread item at 0 would discard it even with
                // budget to spare, and conflate it with a lost one. Shifted
                // here, every budget, threshold and straddle decision is
                // what it was when inserts started at 1, and CLOCK's floor
                // of 1 still means "untouched since admission is pruned".
                //
                // Looked up by location, not key: after a flush and a refill,
                // the key's entry names its new copy, and scoring this copy
                // by it would carry a copy nothing indexes.
                let location = ItemLocation::new(
                    self.pool.layout(),
                    self.pool.pool_id(),
                    cand_id,
                    segment.incarnation(),
                    offset,
                )
                .to_location();
                let reads = hashtable.get_item_frequency(key, location);
                let freq = reads.map_or(0, |f| f.saturating_add(1));

                scanned.push(ScannedItem {
                    candidate: cand_idx as u32,
                    offset,
                    freq,
                    reads,
                    stride: span.stride,
                });

                offset += span.stride;
            }
        }

        // ---- Phase A2: rank the scanned items, then bucket them by rank.
        //
        // The mean is taken over the items this pass actually scanned rather
        // than from segment headers, so dead bytes do not drag it and the
        // ranking is relative to the live population being merged. It needs
        // the whole scan before any item can be ranked, which is why this is
        // a second loop over the vector rather than part of phase A -- the
        // vector is already materialised, so it costs no extra I/O.
        let mean_stride = if scanned.is_empty() {
            0.0
        } else {
            scanned.iter().map(|i| i.stride as f64).sum::<f64>() / scanned.len() as f64
        };
        for item in &mut scanned {
            item.freq = retention_rank(
                item.freq,
                item.stride,
                mean_stride,
                merge_config.cost_exponent,
            );
            class_bytes[item.candidate as usize][item.freq as usize] += item.stride as u64;
        }

        // ---- Phase B: a threshold per candidate, then how many fit.
        //
        // Each candidate is held to `target_ratio` of a segment's capacity,
        // exactly as cache-rs holds each to `data.len() * target_ratio`.
        // The spare's capacity is enforced separately, by consuming whole
        // candidates only while they fit -- never by raising a threshold,
        // which would answer a policy question with arithmetic.
        let spare_budget = spare.free_space() as u64;
        let per_budget = (self.pool.segment_size() as f64 * merge_config.target_ratio) as u64;

        let mut thresholds = vec![0u8; candidates.len()];
        let mut straddles = vec![0u64; candidates.len()];
        let mut retained = vec![0u64; candidates.len()];
        for idx in 0..candidates.len() {
            let (bound_threshold, bound_bytes) =
                threshold_for_budget(&class_bytes[idx], per_budget);
            // `initial_threshold` is a floor under the bound, which is what
            // keeps `MergeConfig::CLOCK` a fixed rule rather than a budget.
            let threshold = merge_config.initial_threshold.max(bound_threshold);
            // The bound stops at a whole class, leaving a slice of the
            // budget unspent; that slice goes to the straddling class and
            // only to it. Those items share a frequency, so taking them in
            // scan order discards nothing the ordering had to say (#154).
            let straddle = if threshold == bound_threshold && threshold > 0 {
                per_budget.saturating_sub(bound_bytes)
            } else {
                0
            };
            thresholds[idx] = threshold;
            straddles[idx] = straddle;
            retained[idx] = bound_bytes.min(per_budget) + straddle;
        }

        // Whole candidates only: stopping midway would leave half a
        // candidate's survivors in the spare and half still in place, with
        // the chain claiming both.
        let mut consumed = 0usize;
        let mut consumed_bytes = 0u64;
        for bytes in &retained {
            if consumed_bytes + bytes > spare_budget {
                break;
            }
            consumed_bytes += bytes;
            consumed += 1;
        }

        // A chain pass only reclaims when two or more candidates collapse
        // into one spare, so one is no progress and the caller would loop.
        // `MergeConfig::CLOCK` asks for exactly one on purpose, and holding
        // it to two turns every CLOCK pass into the whole-segment fallback.
        let min_consume = merge_config.min_segments.min(2);
        if consumed < min_consume {
            for &cand_id in &candidates {
                if let Some(seg) = self.pool.get(cand_id) {
                    seg.cas_metadata(State::Relinking, State::Sealed, None, None);
                }
            }
            self.pool.release(spare_id);
            return freed_if(self.evict_selected_or_demote(hashtable, demoter));
        }

        // The survivors' index entries move to the spare in phase C, so it has
        // to be readable from then on: a GET resolves them there, and a SET
        // of one of those keys finds and replaces the entry instead of
        // inserting a second one. `Relinking` admits readers and is not
        // picked by eviction; `replace_segments` seals it.
        if !spare.cas_metadata(State::Reserved, State::Relinking, None, None) {
            for &cand_id in &candidates {
                if let Some(seg) = self.pool.get(cand_id) {
                    seg.cas_metadata(State::Relinking, State::Sealed, None, None);
                }
            }
            self.pool.release(spare_id);
            return EvictResult::NoCandidate;
        }

        // ---- Phase C: copy the survivors, in the order they were scanned.
        let now = Self::now_secs();
        for item in &scanned {
            // Candidates past the prefix were never reached. Skipping them
            // here is what leaves them whole -- they stay Sealed, stay
            // linked, and lose nothing, including their coldest items.
            if item.candidate as usize >= consumed {
                continue;
            }
            let cand_id = candidates[item.candidate as usize];
            let segment = match self.pool.get(cand_id) {
                Some(s) => s,
                None => continue,
            };
            let span = match BasicItemSpan::parse(segment, item.offset) {
                Some(s) => s,
                None => continue,
            };
            let key = match segment.data_slice(span.key_start, span.key_len) {
                Some(k) => k,
                None => continue,
            };
            let old_loc = ItemLocation::new(
                self.pool.layout(),
                self.pool.pool_id(),
                cand_id,
                segment.incarnation(),
                item.offset,
            );

            // The memoized frequency -- probing again here would double the
            // hashtable work the pass does for no new information. The
            // threshold is this candidate's own, so a hot segment and a
            // cold one beside it are each judged against their own budget.
            let idx = item.candidate as usize;
            let threshold = thresholds[idx];
            let retain = if item.freq > threshold {
                true
            } else if item.freq == threshold && straddles[idx] >= span.stride as u64 {
                straddles[idx] -= span.stride as u64;
                true
            } else {
                false
            };

            if retain {
                let optional = segment
                    .data_slice(span.optional_start, span.optional_len)
                    .unwrap_or(&[]);
                let value = segment
                    .data_slice(span.value_start, span.value_len)
                    .unwrap_or(&[]);

                if let Some(new_offset) = spare.append_item(key, value, optional) {
                    let new_loc = ItemLocation::new(
                        self.pool.layout(),
                        self.pool.pool_id(),
                        spare_id,
                        spare.incarnation(),
                        new_offset,
                    );

                    // Relocate, preserving the frequency.
                    //
                    // Segcache 3.6.3 says to reset it -- "Segcache resets
                    // the frequency of retained objects during evictions,
                    // which has a similar effect as window-based
                    // frequency" -- and its own reference implementation
                    // does not: cache-rs relinks with `preserve_freq: true`
                    // at `segments/segment.rs:460`.
                    //
                    // Resetting was tried and measured worse. cluster4 at
                    // 128MB, everything else held: miss 0.4846 with the
                    // reset against 0.4829 without, and 0.4844 against
                    // 0.4832 at cost_exponent 1.0. Both directions agree
                    // and the gap is roughly five times the 0.0003 noise
                    // floor. A 10M-record window is short enough that an
                    // un-reset counter has no time to ossify, so the reset
                    // only discards information the ranking could use.
                    //
                    // Kept here rather than made a knob: a paper-faithful
                    // option nobody would turn on, that the reference does
                    // not implement and the measurement rejects, is a knob
                    // with one correct setting.
                    if !hashtable.cas_location(
                        key,
                        old_loc.to_location(),
                        new_loc.to_location(),
                        true,
                    ) {
                        // The entry was unlinked or replaced since the copy
                        // (an overwrite, a delete, or an insert evicting it
                        // from a full bucket): delete the copy and uncount
                        // it, as in `try_compact_segment`.
                        let _ = spare.mark_deleted(new_offset, key);
                    }
                    continue;
                }
                // Unreachable in the common case: phase B sized the retained
                // set against the spare, so the appends fit by construction.
                // A concurrent writer racing the same spare is the only way
                // here, and dropping the item is the safe answer.
            }

            // Pruned: below the threshold, or the defensive overflow above.
            //
            // Demoted if there is a layer below and the item has the reads
            // to earn it, exactly as whole-segment eviction decides. The TTL
            // handed down is what remains of *this candidate's* deadline --
            // not the spare's, which is the chain's earliest, and never the
            // item's original TTL, which would extend it.
            if let (Some(demote), Some(reads)) = (demoter.as_mut(), item.reads)
                && matches!(determine_item_fate(reads, &self.config), ItemFate::Demote)
            {
                let optional = segment
                    .data_slice(span.optional_start, span.optional_len)
                    .unwrap_or(&[]);
                let value = segment
                    .data_slice(span.value_start, span.value_len)
                    .unwrap_or(&[]);
                let remaining = Duration::from_secs(segment.expire_at().saturating_sub(now) as u64);
                demote(key, value, optional, remaining, old_loc.to_location());
                continue;
            }
            if self.config.create_ghosts {
                hashtable.convert_to_ghost(key, old_loc.to_location());
            } else {
                hashtable.remove(key, old_loc.to_location());
            }
        }

        #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
        crate::segment::interpose::fire(crate::segment::interpose::RELOCATE_BEFORE_SPLICE);

        // Only the prefix the pass actually consumed leaves the chain. The
        // rest go back to Sealed and stay linked behind the spare, to be
        // considered again by the next pass -- `replace_segments`
        // verifies contiguity from the head, which a prefix satisfies.
        for &cand_id in &candidates[consumed..] {
            if let Some(seg) = self.pool.get(cand_id) {
                seg.cas_metadata(State::Relinking, State::Sealed, None, None);
            }
        }

        if bucket
            .replace_segments(&candidates[..consumed], spare_id, &self.pool)
            .is_err()
        {
            // Rollback: restore the consumed prefix too. The tail was
            // already restored above, and restoring it twice is a failed
            // CAS rather than a corruption, but keeping the two disjoint
            // says which segments this path is responsible for.
            for &cand_id in &candidates[..consumed] {
                if let Some(seg) = self.pool.get(cand_id) {
                    seg.cas_metadata(State::Relinking, State::Sealed, None, None);
                }
            }
            self.discard_unspliced_spare(spare_id, hashtable);
            // Only a committed merge advances the cursor, so a pass that
            // rolled back would leave it on the position that just failed and
            // the next pass would start in the same place. Sending it back to
            // the head costs one pass of locality and cannot livelock.
            bucket.clear_merge_cursor();
            return EvictResult::NoCandidate;
        }

        // Successfully freed N-1 segments (N candidates replaced by 1 spare)
        EvictResult::Freed
    }
}

impl Layer for TtlLayer {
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
        if key.len() > BasicHeader::MAX_KEY_LEN {
            return Err(CacheError::KeyTooLong);
        }
        if optional.len() > BasicHeader::MAX_OPTIONAL_LEN {
            return Err(CacheError::OptionalTooLong);
        }
        self.check_item_fits(key.len(), value.len(), optional.len())?;

        // Try to append to current write segment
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
                if segment.try_pin_for_append() {
                    let appended = (segment.bucket_id() == Some(bucket_index as u16)
                        && Self::is_writable(segment, Self::now_secs()))
                    .then(|| segment.append_item(key, value, optional))
                    .flatten();
                    if let Some(offset) = appended {
                        let location = ItemLocation::new(
                            self.pool.layout(),
                            self.pool.pool_id(),
                            segment_id,
                            segment.incarnation(),
                            offset,
                        );
                        // Kept, not released: until the caller publishes the
                        // location, a pass that relocates this segment's
                        // items would find no entry for this one and drop
                        // it. The pin makes such a pass back out.
                        // SAFETY: `append_item` returned `offset`, so it lies
                        // in this segment; the pin taken above is handed over.
                        let pin = unsafe {
                            let item = segment.data_ptr().add(offset as usize);
                            segment.value_ref_for_append(item, 0)
                        };
                        return Ok((location, Some(pin)));
                    }
                    segment.unpin_for_append();
                }

                // Full, or no longer this bucket's writable segment: clear
                // the cached write segment and allocate a new one.
                if bucket_index < self.current_write_segments.len() {
                    self.current_write_segments[bucket_index]
                        .store(u32::MAX, std::sync::atomic::Ordering::Release);
                }
            }

            // Allocate a new segment (next iteration will use it)
            let bucket_index = self.buckets.get_bucket_index(ttl);
            let bucket = self.buckets.get_bucket_by_index(bucket_index);
            self.allocate_segment_for_bucket(bucket_index, bucket.ttl(), Some(segment_id))?;
        }
    }

    fn check_item_fits(
        &self,
        key_len: usize,
        value_len: usize,
        optional_len: usize,
    ) -> CacheResult<()> {
        super::check_item_fits(
            self.pool.get(0),
            BasicHeader::SIZE,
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

        // Pin the location's incarnation, then check the segment's TTL, the
        // key and deletion under the pin. Checking the key first left a
        // window in which the segment could be evicted and reused, and the
        // guard then served the next incarnation's bytes at `offset`
        // (CRUCIBLE-129).
        segment.get_item_at(offset, key, incarnation).ok()
    }

    fn mark_deleted(&self, location: ItemLocation) {
        self.mark_deleted_and_free_empty(location);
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
        // First try to expire any segments
        if self.try_expire_segments(hashtable) > 0 {
            return true;
        }

        if self.evict_reviewed(hashtable, None::<NoDemoter>).is_some() {
            return true;
        }

        // Merge and Clock run the same machinery, differing only in the
        // parameters `merge_params` hands over -- see `EvictionStrategy::Clock`
        // on why CLOCK is not a second implementation.
        if let Some(merge_config) = self.config.eviction_strategy.merge_params() {
            // `true` when a segment was freed: not after a wait for
            // another pass, which freed none.
            return matches!(
                self.try_merge_eviction(&merge_config, hashtable, None::<NoDemoter>),
                EvictResult::Freed
            );
        }

        self.evict_selected(hashtable)
    }

    fn evict_with_demoter<H, F>(&self, hashtable: &H, demoter: F) -> bool
    where
        H: Hashtable,
        F: FnMut(&[u8], &[u8], &[u8], Duration, Location),
    {
        // First try to expire any segments (no demotion for expired items)
        if self.try_expire_segments(hashtable) > 0 {
            return true;
        }

        let mut demoter = demoter;
        if self.evict_reviewed(hashtable, Some(&mut demoter)).is_some() {
            return true;
        }

        if let Some(merge_config) = self.config.eviction_strategy.merge_params() {
            return matches!(
                self.try_merge_eviction(&merge_config, hashtable, Some(demoter)),
                EvictResult::Freed
            );
        }

        self.evict_selected_with_demoter(hashtable, demoter)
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
        // Validate inputs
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

        // Try to reserve space in current write segment
        loop {
            let segment_id = self.get_or_allocate_write_segment(ttl)?;

            if let Some(segment) = self.pool.get(segment_id) {
                // Pin before reserving: the writer holds the space across
                // several receives, and the pin keeps the segment from being
                // freed and reused underneath it.
                if !segment.try_pin_for_append() {
                    // Sealed since `get_or_allocate_write_segment` saw it.
                    continue;
                }

                // Try to reserve space for the item (no per-item TTL)
                let reserved = (segment.append_pins_seqcst() <= MAX_APPEND_PINS)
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
                    let pin = unsafe { segment.value_ref_for_append(value_ptr, value_len) };
                    return Ok((location, value_ptr, item_size, pin));
                }
                segment.unpin_for_append();

                // Segment is full, clear cached write segment
                let bucket_index = self.buckets.get_bucket_index(ttl);
                if bucket_index < self.current_write_segments.len() {
                    self.current_write_segments[bucket_index]
                        .store(u32::MAX, std::sync::atomic::Ordering::Release);
                }
            }

            // Allocate a new segment
            let bucket_index = self.buckets.get_bucket_index(ttl);
            let bucket = self.buckets.get_bucket_by_index(bucket_index);
            self.allocate_segment_for_bucket(bucket_index, bucket.ttl(), Some(segment_id))?;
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

    fn mark_deleted_and_free_empty(&self, location: ItemLocation) {
        if let Some(segment_id) = self.mark_item_deleted(location) {
            // Whole segments only. Compacting a partly-used segment into
            // its predecessor is the expensive half and is what
            // `mark_deleted_and_compact` adds.
            self.try_free_empty_segment(segment_id);
        }
    }

    /// Returns whether a compaction pass actually ran, so the caller can
    /// count it. `try_compact_segment` declines far more often than it
    /// fires -- it needs a sealed predecessor and a combined live set that
    /// fits one segment -- and discarding the answer made "is compaction
    /// reachable on this workload" unanswerable from a running cache.
    fn mark_deleted_and_compact<H: Hashtable>(
        &self,
        location: ItemLocation,
        hashtable: &H,
    ) -> bool {
        let Some(segment_id) = self.mark_item_deleted(location) else {
            return false;
        };
        !self.try_free_empty_segment(segment_id) && self.try_compact_segment(segment_id, hashtable)
    }
}

/// Non-blocking eviction methods for TtlLayer.
impl TtlLayer {
    /// Try to evict without blocking on ref_count.
    pub fn evict_nonblocking<H: Hashtable>(&self, hashtable: &H) -> EvictResult {
        // First try to expire any segments (these are typically ref_count == 0)
        if self.try_expire_segments(hashtable) > 0 {
            return EvictResult::Freed;
        }

        if let Some(freed) = self.evict_reviewed(hashtable, None::<NoDemoter>) {
            return if freed {
                EvictResult::Freed
            } else {
                EvictResult::Deferred
            };
        }

        // Dispatch based on eviction strategy. Merge and Clock share this
        // path; they differ only in the parameters `merge_params` returns.
        if let Some(merge_config) = self.config.eviction_strategy.merge_params() {
            // Merge eviction prunes items in-place without reclaiming whole segments,
            // so it is inherently non-blocking (no ref_count wait needed).
            return self.try_merge_eviction(&merge_config, hashtable, None::<NoDemoter>);
        }

        // Whole-segment eviction. The strategy chooses the victim exactly as
        // it does for `evict` (#156).
        match self.pick_victim().and_then(|id| self.detach(id)) {
            Some(segment_id) => {
                if self.process_evicted_segment(segment_id, hashtable) {
                    EvictResult::Freed
                } else {
                    EvictResult::Deferred
                }
            }
            None => EvictResult::NoCandidate,
        }
    }

    /// Try to evict without blocking, with demotion callback.
    pub fn evict_nonblocking_with_demoter<H, F>(&self, hashtable: &H, demoter: F) -> EvictResult
    where
        H: Hashtable,
        F: FnMut(&[u8], &[u8], &[u8], Duration, Location),
    {
        // First try to expire any segments
        if self.try_expire_segments(hashtable) > 0 {
            return EvictResult::Freed;
        }

        let mut demoter = demoter;
        if let Some(freed) = self.evict_reviewed(hashtable, Some(&mut demoter)) {
            return if freed {
                EvictResult::Freed
            } else {
                EvictResult::Deferred
            };
        }

        // The path `TieredCache` drives when a layer has one below it. Before
        // merge took a demoter, this went straight to whole-segment eviction,
        // so configuring a disk tier silently swapped merge for random-FIFO.
        if let Some(merge_config) = self.config.eviction_strategy.merge_params() {
            return self.try_merge_eviction(&merge_config, hashtable, Some(demoter));
        }

        match self.pick_victim().and_then(|id| self.detach(id)) {
            Some(segment_id) => {
                if self.process_evicted_segment_with_demoter(segment_id, hashtable, demoter) {
                    EvictResult::Freed
                } else {
                    EvictResult::Deferred
                }
            }
            None => EvictResult::NoCandidate,
        }
    }

    /// Emergency eviction: find any Sealed segment with ref_count == 0.
    pub fn try_emergency_evict<H: Hashtable>(&self, hashtable: &H) -> bool {
        self.emergency_evict_from_buckets(hashtable)
    }
}

/// Builder for [`TtlLayer`].
pub struct TtlLayerBuilder {
    layer_id: u8,
    config: LayerConfig,
    pool_id: u8,
    segment_size: usize,
    heap_size: usize,
    numa_node: Option<u32>,
    hugepage_size: crate::hugepage::HugepageSize,
    spare_capacity: Option<u32>,
}

impl TtlLayerBuilder {
    /// Create a new builder with default values.
    pub fn new() -> Self {
        Self {
            layer_id: 1,
            config: LayerConfig::new().with_ghosts(true),
            pool_id: 1,
            segment_size: 1024 * 1024,    // 1MB
            heap_size: 256 * 1024 * 1024, // 256MB
            numa_node: None,
            hugepage_size: crate::hugepage::HugepageSize::None,
            spare_capacity: None, // By strategy; see `spare_capacity`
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

    /// Set the spare capacity: segments held back for a merge pass to copy
    /// into.
    ///
    /// The default depends on the eviction strategy. A merge pass
    /// (`Merge`, `Clock`) is the only caller of `MemoryPool::reserve_spare`,
    /// so those keep `MemoryPoolBuilder`'s default of 4 (capped so that 3
    /// segments stay in the free queue), and every other strategy keeps
    /// none: a spare is a segment normal allocation never hands out, and
    /// they would never use it. Compaction after a DELETE or an overwrite
    /// (`try_compact_segment`) takes its destination from the free queue,
    /// so it does not need spares either.
    pub fn spare_capacity(mut self, capacity: u32) -> Self {
        self.spare_capacity = Some(capacity);
        self
    }

    /// Build the TTL layer.
    pub fn build(self) -> Result<TtlLayer, std::io::Error> {
        let mut builder = MemoryPoolBuilder::new(self.pool_id)
            .per_item_ttl(false) // TTL layer uses segment-level TTL
            .segment_size(self.segment_size)
            .heap_size(self.heap_size)
            .hugepage_size(self.hugepage_size);

        if let Some(node) = self.numa_node {
            builder = builder.numa_node(node);
        }

        // Only a merge pass draws on the spare queue (`reserve_spare`), and
        // `reserve` never hands a spare out, so for any other strategy the
        // pool default of 4 spares would be segments no item can use: half
        // of an 8-segment heap. See `spare_capacity`.
        let spare = self.spare_capacity.or_else(|| {
            self.config
                .eviction_strategy
                .merge_params()
                .is_none()
                .then_some(0)
        });
        if let Some(spare) = spare {
            builder = builder.spare_capacity(spare);
        }

        let pool = builder.build()?;

        // Initialize cached write segments (one per bucket)
        let bucket_count = crate::organization::MAX_TTL_BUCKETS;
        let current_write_segments: Vec<_> = (0..bucket_count)
            .map(|_| std::sync::atomic::AtomicU32::new(u32::MAX))
            .collect();

        let buckets = TtlBuckets::with_seed(self.config.eviction_seed);

        Ok(TtlLayer {
            layer_id: self.layer_id,
            config: self.config,
            pool,
            buckets,
            current_write_segments,
            merges_in_flight: std::sync::atomic::AtomicU32::new(0),
            merges_ended: std::sync::atomic::AtomicU64::new(0),
        })
    }
}

impl Default for TtlLayerBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::*;
    use crate::item::ItemGuard;

    fn create_test_layer() -> TtlLayer {
        TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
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
        pub(super) fn create_demoting_test_layer() -> TtlLayer {
            let mut layer = TtlLayerBuilder::new()
                .layer_id(1)
                .pool_id(1)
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
            layer.set_next_layer(2);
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

        pub(super) fn stage_one_item(layer: &TtlLayer, reads: usize) -> Staged {
            let hashtable = MultiChoiceHashtable::new(10);
            let verifier = SinglePoolVerifier { pool: &layer.pool };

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

        /// Two writers that found the same tail full write to one new segment.
        #[test]
        fn writers_that_found_the_same_tail_full_share_a_new_segment() {
            let layer = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(64 * 1024)
                .heap_size(8 * 64 * 1024)
                .spare_capacity(0)
                .build()
                .expect("layer");
            let ttl = Duration::from_secs(3600);
            let bucket = layer.buckets.get_bucket_index(ttl);
            let first = layer
                .allocate_segment_for_bucket(bucket, ttl, None)
                .unwrap();
            let free = layer.free_segment_count();
            let second = layer
                .allocate_segment_for_bucket(bucket, ttl, Some(first))
                .unwrap();
            assert_ne!(second, first);
            assert_eq!(
                layer.allocate_segment_for_bucket(bucket, ttl, Some(first)),
                Ok(second)
            );
            assert_eq!(layer.free_segment_count(), free - 1);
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

        /// An item the hashtable does not name -- here because the table was
        /// cleared, as a flush does -- is not handed to the demoter, even at a
        /// demotion threshold of 0, where an unread indexed item is.
        #[test]
        fn demoting_eviction_skips_an_item_the_hashtable_does_not_name() {
            let mut layer = TtlLayerBuilder::new()
                .layer_id(1)
                .pool_id(1)
                .segment_size(64 * 1024)
                .heap_size(640 * 1024)
                .config(LayerConfig::new().with_demotion_threshold(0))
                .spare_capacity(0)
                .build()
                .expect("Failed to create test layer");
            layer.set_next_layer(2);
            let staged = stage_one_item(&layer, 0);
            staged.hashtable.clear();

            let mut demoted = 0;
            layer.process_evicted_segment_with_demoter(
                staged.segment_id,
                &staged.hashtable,
                |_key, _value, _optional, _ttl, _location| demoted += 1,
            );
            assert_eq!(demoted, 0, "an item no entry names was demoted");
        }

        /// An old copy of a key that has since been overwritten is not
        /// demoted, however hot the key is.
        ///
        /// Red proof: read the frequency by key,
        /// `hashtable.get_frequency(key, &verifier)`, in `evict_segment`. The
        /// key's current entry is the overwrite, which carries the key's
        /// frequency, so the old copy is handed to the demoter.
        #[test]
        fn demoting_eviction_skips_an_overwritten_copy() {
            let layer = create_demoting_test_layer();
            let staged = stage_one_item(&layer, DEMOTION_THRESHOLD as usize + 2);
            assert!(staged.freq >= DEMOTION_THRESHOLD);

            // The staged segment is `Draining`, so this lands in another one.
            let newer = layer
                .write_item(KEY, b"newer", b"", Duration::from_secs(3600))
                .expect("write");
            let verifier = SinglePoolVerifier { pool: &layer.pool };
            let _ = staged
                .hashtable
                .insert(KEY, newer.to_location(), &verifier)
                .expect("overwrite");

            let mut demoted: Vec<Vec<u8>> = Vec::new();
            layer.process_evicted_segment_with_demoter(
                staged.segment_id,
                &staged.hashtable,
                |_key, value, _optional, _ttl, _location| demoted.push(value.to_vec()),
            );

            assert!(
                demoted.is_empty(),
                "the overwritten copy was demoted: {demoted:?}"
            );
            assert!(
                staged
                    .hashtable
                    .get_item_frequency(KEY, newer.to_location())
                    .is_some(),
                "the current entry must be untouched"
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
        use std::cell::Cell;
        use std::rc::Rc;

        fn filled_layer(count: usize, value_len: usize) -> (TtlLayer, MultiChoiceHashtable) {
            let layer = create_test_layer();
            let hashtable = MultiChoiceHashtable::new(10);
            let value = vec![b'v'; value_len];
            for i in 0..count {
                let key = format!("k{i:03}");
                let loc = layer
                    .write_item(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                    .expect("write");
                let verifier = SinglePoolVerifier { pool: &layer.pool };
                let _ = hashtable.insert(key.as_bytes(), loc.to_location(), &verifier);
            }
            (layer, hashtable)
        }

        /// Install a reader that pins whichever segment is `Draining` at the
        /// instant the evictor reaches its claim -- the one moment that
        /// separates claim-before-count from count-before-claim. Returns the
        /// cell naming the segment it pinned, and the hook guard, which must
        /// outlive the call under test.
        fn pin_inside_the_claim_window(
            pool: &MemoryPool,
        ) -> (Rc<Cell<Option<u32>>>, interpose::Installed) {
            let pinned = Rc::new(Cell::new(None));
            let flag = Rc::clone(&pinned);
            let pool_ptr: *const MemoryPool = pool;
            let hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::CLAIM_BEFORE_CAS || flag.get().is_some() {
                    return;
                }
                // SAFETY: the caller keeps the layer alive at least as long as
                // the returned guard, and the guard uninstalls this closure.
                let pool = unsafe { &*pool_ptr };
                for id in 0..pool.segment_count() as u32 {
                    if let Some(seg) = pool.get(id)
                        && seg.state() == State::Draining
                    {
                        assert!(
                            seg.try_acquire_read(),
                            "Draining admits a key-verify reader -- that is the whole \
                             reason it is not an exclusive claim"
                        );
                        flag.set(Some(id));
                        return;
                    }
                }
                panic!("the claim window must be entered with the segment still Draining");
            }));
            (pinned, hook)
        }

        /// A segment pinned during the claim window must not be recycled.
        ///
        /// Red proof: swap the two lines in
        /// `TtlLayer::evict_segment` so the count is
        /// read before the claim.
        #[test]
        fn eviction_does_not_recycle_a_segment_pinned_while_it_was_claiming() {
            let (layer, hashtable) = filled_layer(24, 4096);
            assert!(
                layer.buckets.total_segment_count() > 1,
                "the fill must chain more than one segment"
            );

            let id;
            {
                let (pinned, _hook) = pin_inside_the_claim_window(&layer.pool);
                let _ = layer.evict_nonblocking(&hashtable);
                id = pinned.get().expect("the hook must have run");
            }

            let seg = layer.pool.get(id).expect("segment");
            assert_eq!(seg.ref_count(), 1, "the reader is still pinned");
            assert_eq!(
                seg.state(),
                State::AwaitingRelease,
                "the evictor recycled a segment pinned during its claim -- its count was \
                 read before the claim, so the arrival was invisible (#133)"
            );
            seg.release_read();
            assert_eq!(
                seg.state(),
                State::Free,
                "the last reference out owes the AwaitingRelease -> Free handoff"
            );
        }

        /// The same inversion on the demoting eviction path, which carried its
        /// own copy of the count gate.
        ///
        /// Red proof: swap the two lines in
        /// `TtlLayer::evict_segment`.
        #[test]
        fn demoting_eviction_does_not_recycle_a_segment_pinned_while_it_was_claiming() {
            let (layer, hashtable) = filled_layer(24, 4096);
            assert!(layer.buckets.total_segment_count() > 1);

            let id;
            {
                let (pinned, _hook) = pin_inside_the_claim_window(&layer.pool);
                let _ = layer.evict_nonblocking_with_demoter(&hashtable, |_, _, _, _, _| {});
                id = pinned.get().expect("the hook must have run");
            }

            let seg = layer.pool.get(id).expect("segment");
            assert_eq!(seg.ref_count(), 1);
            assert_eq!(
                seg.state(),
                State::AwaitingRelease,
                "the demoting evictor recycled a segment pinned during its claim (#133)"
            );
            seg.release_read();
            assert_eq!(seg.state(), State::Free);
        }

        /// And on the eager empty-segment reclaim, a third copy of the same
        /// gate.
        ///
        /// Red proof: swap the two lines in `TtlLayer::try_free_empty_segment`.
        #[test]
        fn freeing_an_empty_segment_does_not_recycle_it_while_pinned_during_the_claim() {
            let (layer, _hashtable) = filled_layer(24, 4096);
            assert!(layer.buckets.total_segment_count() > 1);

            // `try_free_empty_segment` only acts on a Sealed segment with no
            // live items, so empty the head by hand -- going through the
            // layer's own `mark_deleted` would trip the reclaim before the
            // hook is installed.
            let bucket = layer
                .buckets
                .iter()
                .find(|b| b.segment_count() > 1)
                .expect("a bucket whose head is sealed");
            let head = bucket.head().expect("head");
            let seg = layer.pool.get(head).expect("segment");
            let mut offset = 0u32;
            while offset < seg.write_offset() {
                let Some(data) = seg.header_ptr(offset, BasicHeader::SIZE) else {
                    break;
                };
                let Some(header) = (unsafe { BasicHeader::try_from_ptr(data) }) else {
                    break;
                };
                let stride = seg.item_stride(header.padded_size());
                let key_start =
                    offset as usize + BasicHeader::SIZE + header.optional_len() as usize;
                let key = seg
                    .data_slice(key_start as u32, header.key_len() as usize)
                    .expect("key bytes")
                    .to_vec();
                seg.mark_deleted(offset, &key).expect("mark deleted");
                offset += stride;
            }
            assert_eq!(seg.live_items(), 0, "the head must be empty");
            assert_eq!(seg.state(), State::Sealed);

            let id;
            {
                let (pinned, _hook) = pin_inside_the_claim_window(&layer.pool);
                layer.try_free_empty_segment(head);
                id = pinned.get().expect("the hook must have run");
            }
            assert_eq!(id, head);

            assert_eq!(seg.ref_count(), 1);
            assert_eq!(
                seg.state(),
                State::AwaitingRelease,
                "the eager reclaim recycled a segment pinned during its claim (#133)"
            );
            seg.release_read();
            assert_eq!(seg.state(), State::Free);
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
        let layer = create_test_layer();
        let ttl = Duration::from_secs(3600);
        let value = vec![b'v'; 4096];

        // Deep enough that the bucket chain spans several segments, so the
        // tail the reset must clear is not also the head.
        for i in 0..48 {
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
        assert_eq!(layer.layer_id(), 1);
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
        assert_eq!(location.pool_id(), 1);

        // Get item
        let guard = layer.get_item(location, key);
        assert!(guard.is_some());

        let guard = guard.unwrap();
        assert_eq!(guard.key(), key);
        assert_eq!(guard.value(), value);
    }

    /// A write to a bucket whose tail has expired goes to a new segment, and
    /// is readable.
    #[test]
    fn a_write_after_the_tail_expires_is_readable() {
        let clock = crate::clock::TestClock::start();
        let layer = create_test_layer();
        let ttl = Duration::from_secs(10);
        let first = layer.write_item(b"a", b"v", b"", ttl).unwrap();
        for _ in 0..120 {
            clock.tick();
        }
        let second = layer.write_item(b"b", b"v", b"", ttl).unwrap();
        assert!(
            layer.get_item(second, b"b").is_some(),
            "a fresh write is unreadable"
        );
        assert_ne!(
            first.unpack(layer.pool.layout()).1,
            second.unpack(layer.pool.layout()).1,
            "the write went to the expired segment"
        );
    }

    /// Expiry that saw a bucket's head expired, while another expire freed
    /// it and a write to the same bucket reused it, leaves the reused
    /// segment and its fresh item alone.
    #[test]
    #[cfg(not(feature = "shuttle"))]
    fn expiry_does_not_evict_a_head_reused_since_it_was_seen_expired() {
        use crate::segment::interpose;
        use std::cell::Cell;
        use std::rc::Rc;

        let clock = crate::clock::TestClock::start();
        let layer = create_test_layer();
        let hashtable = crate::hashtable_impl::MultiChoiceHashtable::new(10);
        // Nine long-lived buckets of one segment each, and one short-lived
        // segment, fill the ten segments.
        for i in 0..9u64 {
            layer
                .write_item(b"long", b"v", b"", Duration::from_secs(500 + 8 * i))
                .unwrap();
        }
        let short = Duration::from_secs(4);
        let first = layer.write_item(b"short", b"v", b"", short).unwrap();
        assert_eq!(layer.free_segment_count(), 0);
        for _ in 0..20 {
            clock.tick();
        }

        let fresh = Rc::new(Cell::new(None));
        {
            let fresh = Rc::clone(&fresh);
            let layer_ptr: *const TtlLayer = &layer;
            let ht: *const crate::hashtable_impl::MultiChoiceHashtable = &hashtable;
            let _hook = interpose::install(Box::new(move |phase| {
                if phase == interpose::EXPIRE_BEFORE_EVICT && fresh.get().is_none() {
                    // SAFETY: both outlive the hook guard.
                    let (layer, ht) = unsafe { (&*layer_ptr, &*ht) };
                    assert_eq!(layer.expire(ht), 1);
                    fresh.set(Some(layer.write_item(b"fresh", b"v", b"", short).unwrap()));
                }
            }));
            assert_eq!(layer.expire(&hashtable), 0);
        }

        let fresh = fresh.get().expect("the hook ran");
        assert_eq!(
            fresh.unpack(layer.pool.layout()).1,
            first.unpack(layer.pool.layout()).1,
            "the fresh write did not reuse the expired segment"
        );
        assert!(
            layer.get_item(fresh, b"fresh").is_some(),
            "a fresh, unexpired item was evicted by expiry"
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
        let layer = create_test_layer();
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
            let layer_ptr: *const TtlLayer = &layer;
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

    /// A GET that stalls after resolving its location, while the segment
    /// expires, is freed and is reused, answers a miss -- not the bytes the
    /// segment's next incarnation holds at that offset (CRUCIBLE-129).
    #[test]
    #[cfg(not(feature = "shuttle"))]
    fn a_get_stalled_before_its_pin_does_not_read_a_reused_segment() {
        use crate::segment::interpose;
        use std::cell::Cell;
        use std::rc::Rc;

        let clock = crate::clock::TestClock::start();
        let layer = create_test_layer();
        let hashtable = crate::hashtable_impl::MultiChoiceHashtable::new(10);
        // Long-lived buckets of one segment each fill all but one segment,
        // so the victim's is the only one the replacement can be given.
        let segments = layer.free_segment_count();
        for i in 0..segments as u64 - 1 {
            layer
                .write_item(b"long", b"v", b"", Duration::from_secs(500 + 8 * i))
                .expect("write");
        }
        // Same key length and value length: the replacement's header has
        // the victim's shape, so the victim's header over its bytes reads as
        // a valid item.
        let victim = layer
            .write_item(b"victim", &[b'v'; 1000], b"", Duration::from_secs(4))
            .expect("victim");
        let (_, victim_segment, _, victim_offset) = victim.unpack(layer.pool.layout());

        let reused = Rc::new(Cell::new(None));
        let value = {
            let reused = Rc::clone(&reused);
            let layer_ptr: *const TtlLayer = &layer;
            let ht: *const crate::hashtable_impl::MultiChoiceHashtable = &hashtable;
            let now = clock.now();
            let _hook = interpose::install(Box::new(move |phase| {
                if phase != interpose::GET_BEFORE_PIN || reused.get().is_some() {
                    return;
                }
                // SAFETY: both outlive the hook guard.
                let (layer, ht) = unsafe { (&*layer_ptr, &*ht) };
                crate::clock::set_virtual_now(now + 100);
                assert_eq!(layer.expire(ht), 1, "the victim's segment must be freed");
                crate::clock::set_virtual_now(now);
                let location = layer
                    .write_item(b"other.", &[b'o'; 1000], b"", Duration::from_secs(3600))
                    .expect("reuse");
                reused.set(Some(location));
            }));
            layer
                .get_item(victim, b"victim")
                .map(|guard| guard.value().to_vec())
        };

        let reused = reused.get().expect("the hook must run");
        let (_, reused_segment, _, reused_offset) = reused.unpack(layer.pool.layout());
        assert_eq!(
            (reused_segment, reused_offset),
            (victim_segment, victim_offset),
            "the replacement must land where the victim was; the test is vacuous"
        );
        if let Some(value) = value {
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

    /// A bucket's cached write segment, expired, freed and then given to
    /// another bucket, is not written to by the first bucket.
    #[test]
    fn a_write_does_not_go_to_a_cached_segment_now_in_another_bucket() {
        let clock = crate::clock::TestClock::start();
        let layer = create_test_layer();
        let hashtable = crate::hashtable_impl::MultiChoiceHashtable::new(10);
        let segment_of = |location: ItemLocation| location.unpack(layer.pool.layout()).1;
        let ttls: Vec<_> = (0..10u64).map(|i| Duration::from_secs(8 * i + 4)).collect();
        let first: Vec<_> = ttls
            .iter()
            .map(|&ttl| segment_of(layer.write_item(b"k", b"v", b"", ttl).unwrap()))
            .collect();
        for _ in 0..200 {
            clock.tick();
        }
        assert_eq!(layer.expire(&hashtable), 10);

        let reused = segment_of(
            layer
                .write_item(b"k", b"v", b"", Duration::from_secs(3600))
                .unwrap(),
        );
        let old_bucket = first.iter().position(|&id| id == reused).unwrap();
        let location = layer.write_item(b"k", b"v", b"", ttls[old_bucket]).unwrap();
        assert_ne!(
            segment_of(location),
            reused,
            "the write went to a segment of another bucket"
        );
    }

    /// Expiry reclaims a bucket's only segment once it has expired. With
    /// every segment the expired tail of its own bucket, nothing else can
    /// free memory.
    #[test]
    fn expiry_reclaims_a_bucket_whose_only_segment_has_expired() {
        let clock = crate::clock::TestClock::start();
        let layer = create_test_layer();
        let hashtable = crate::hashtable_impl::MultiChoiceHashtable::new(10);
        // Ten TTLs eight seconds apart, one per bucket, fill the ten segments.
        for i in 0..10u64 {
            layer
                .write_item(
                    format!("k{i}").as_bytes(),
                    b"v",
                    b"",
                    Duration::from_secs(8 * i + 4),
                )
                .unwrap();
        }
        assert_eq!(layer.free_segment_count(), 0);
        for _ in 0..200 {
            clock.tick();
        }
        assert_eq!(layer.expire(&hashtable), 10);
        assert_eq!(layer.free_segment_count(), 10);
        let location = layer
            .write_item(b"after", b"v", b"", Duration::from_secs(4))
            .unwrap();
        assert!(layer.get_item(location, b"after").is_some());
    }

    /// An item with a TTL of 2^31 seconds goes in the last bucket, whose
    /// segments expire after 8,355,840 s, so it is still readable 100 s later.
    #[test]
    fn a_ttl_past_i32_max_is_readable_100s_later() {
        let clock = crate::clock::TestClock::start();
        let layer = create_test_layer();
        let location = layer
            .write_item(b"k", b"v", b"", Duration::from_secs(1 << 31))
            .unwrap();
        for _ in 0..100 {
            clock.tick();
        }
        assert!(layer.get_item(location, b"k").is_some());
    }

    #[test]
    fn test_ttl_bucket_assignment() {
        let layer = create_test_layer();

        // Items with different TTLs should go to different buckets
        let key1 = b"key1";
        let key2 = b"key2";

        let loc1 = layer
            .write_item(key1, b"value", b"", Duration::from_secs(10))
            .unwrap();
        let loc2 = layer
            .write_item(key2, b"value", b"", Duration::from_secs(5000))
            .unwrap();

        // Both should be accessible
        assert!(layer.get_item(loc1, key1).is_some());
        assert!(layer.get_item(loc2, key2).is_some());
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

        // Item should no longer be retrievable (depending on implementation)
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
    fn test_item_ttl() {
        let layer = create_test_layer();

        let key = b"ttl_test";
        let ttl = Duration::from_secs(3600);
        let location = layer.write_item(key, b"value", b"", ttl).unwrap();

        // Item TTL should be approximately the segment's TTL
        let remaining = layer.item_ttl(location);
        assert!(remaining.is_some());
        // Should be close to 3600 seconds (within the bucket's granularity)
    }

    #[test]
    fn test_builder_default() {
        let builder = TtlLayerBuilder::default();
        let layer = builder
            .segment_size(64 * 1024)
            .heap_size(128 * 1024)
            .build()
            .expect("Should build");
        assert_eq!(layer.layer_id(), 1); // Default layer_id
    }

    #[test]
    fn test_builder_custom_config() {
        let config = LayerConfig::new().with_ghosts(false);
        let layer = TtlLayerBuilder::new()
            .layer_id(2)
            .pool_id(2)
            .config(config)
            .segment_size(64 * 1024)
            .heap_size(128 * 1024)
            .spare_capacity(0) // No spare for tests
            .build()
            .expect("Should build");

        assert_eq!(layer.layer_id(), 2);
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
        let wrong_location = ItemLocation::new(layout, 0, segment_id, incarnation, offset);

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
    fn test_item_ttl_wrong_pool_id() {
        let layer = create_test_layer();

        let key = b"test_key";
        let location = layer
            .write_item(key, b"value", b"", Duration::from_secs(3600))
            .unwrap();

        // Pool_id must be 0-3, use 0 which is different from layer's pool_id of 1
        // Same segment, same incarnation -- only the pool is wrong, which is
        // what this test is about.
        let layout = layer.pool().layout();
        let (_, segment_id, incarnation, offset) = location.unpack(layout);
        let wrong_location = ItemLocation::new(layout, 0, segment_id, incarnation, offset);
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

        // Pool_id must be 0-3, use 0 which is different from layer's pool_id of 1
        // Same segment, same incarnation -- only the pool is wrong, which is
        // what this test is about.
        let layout = layer.pool().layout();
        let (_, segment_id, incarnation, offset) = location.unpack(layout);
        let wrong_location = ItemLocation::new(layout, 0, segment_id, incarnation, offset);
        // Should not panic, just be a no-op
        layer.mark_deleted(wrong_location);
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

        // All items should be in the same segment (same TTL bucket)
        let layout = layer.pool().layout();
        assert_eq!(loc1.segment_id(layout), loc2.segment_id(layout));
        assert_eq!(loc2.segment_id(layout), loc3.segment_id(layout));

        // All items should be retrievable
        assert!(layer.get_item(loc1, b"key1").is_some());
        assert!(layer.get_item(loc2, b"key2").is_some());
        assert!(layer.get_item(loc3, b"key3").is_some());
    }

    #[test]
    fn test_pool_and_buckets_accessors() {
        let layer = create_test_layer();

        // Test pool accessor
        assert_eq!(layer.pool().pool_id(), 1);
        assert_eq!(layer.pool().segment_count(), 10);

        // Test buckets accessor
        assert_eq!(layer.buckets().bucket_count(), 1024);
    }

    #[test]
    fn test_config_accessor() {
        let layer = create_test_layer();
        assert!(layer.config().create_ghosts);
    }

    #[test]
    fn test_builder_static_method() {
        let layer = TtlLayer::builder()
            .layer_id(3)
            .pool_id(3)
            .segment_size(64 * 1024)
            .heap_size(128 * 1024)
            .build()
            .expect("Should build");

        assert_eq!(layer.layer_id(), 3);
        assert_eq!(layer.pool().pool_id(), 3);
    }

    #[test]
    fn test_evict_empty_layer() {
        use crate::hashtable_impl::MultiChoiceHashtable;

        let layer = create_test_layer();
        let hashtable = MultiChoiceHashtable::new(10);

        // Evict from empty layer should return false
        let evicted = layer.evict(&hashtable);
        assert!(!evicted);
    }

    #[test]
    fn test_expire_empty_layer() {
        use crate::hashtable_impl::MultiChoiceHashtable;

        let layer = create_test_layer();
        let hashtable = MultiChoiceHashtable::new(10);

        // Expire on empty layer should return 0
        let expired = layer.expire(&hashtable);
        assert_eq!(expired, 0);
    }

    #[test]
    fn test_evict_with_items() {
        use crate::hashtable_impl::MultiChoiceHashtable;

        let layer = create_test_layer();
        let hashtable = MultiChoiceHashtable::new(10);

        // Fill up segments to trigger eviction
        for i in 0..500 {
            let key = format!("evict_key_{}", i);
            let value = format!("evict_value_{}", i);
            let _ = layer.write_item(
                key.as_bytes(),
                value.as_bytes(),
                b"",
                Duration::from_secs(60),
            );
        }

        // Try to evict
        let _ = layer.evict(&hashtable);
    }

    #[test]
    fn test_different_ttls() {
        let layer = create_test_layer();

        // Write items with very different TTLs.
        //
        // The short TTL is minutes, not seconds, on purpose: this test writes
        // three items and then reads all three back, and `get_item` honours
        // expiry (`now >= expire_at` misses). A five-second TTL made that a
        // wall-clock race -- fine natively, but under miri on a loaded runner
        // the two intervening writes can take longer than the TTL, and the
        // read legitimately misses. The buckets are 8s/128s/2048s/32768s
        // intervals, so 120s/300s/86400s still land in distinct buckets, which
        // is what the test is actually about.
        let short_ttl = Duration::from_secs(120);
        let medium_ttl = Duration::from_secs(300);
        let long_ttl = Duration::from_secs(86400);

        let loc1 = layer
            .write_item(b"short", b"value", b"", short_ttl)
            .unwrap();
        let loc2 = layer
            .write_item(b"medium", b"value", b"", medium_ttl)
            .unwrap();
        let loc3 = layer.write_item(b"long", b"value", b"", long_ttl).unwrap();

        // All should be retrievable
        assert!(layer.get_item(loc1, b"short").is_some());
        assert!(layer.get_item(loc2, b"medium").is_some());
        assert!(layer.get_item(loc3, b"long").is_some());

        // They should potentially be in different segments due to different TTL buckets
        // (depends on bucket organization)
    }

    #[test]
    fn test_fill_and_allocate_new_segment() {
        let layer = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(1024) // Small segments for testing
            .heap_size(10 * 1024) // 10 segments
            .spare_capacity(0) // No spare for tests
            .build()
            .expect("Failed to create test layer");

        let ttl = Duration::from_secs(60);

        // Fill up one segment by writing many items
        let mut locations = Vec::new();
        for i in 0..50 {
            let key = format!("fill_key_{:04}", i);
            let value = format!("fill_value_{:04}", i);
            if let Ok(loc) = layer.write_item(key.as_bytes(), value.as_bytes(), b"", ttl) {
                locations.push((key, loc));
            }
        }

        // Should have used multiple segments
        assert!(layer.used_segment_count() >= 1);
    }

    #[test]
    fn test_segment_exhaustion() {
        // Create a very small layer
        let layer = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(1024)
            .heap_size(2 * 1024) // Only 2 segments
            .spare_capacity(0) // No spare for tests
            .build()
            .expect("Failed to create test layer");

        let ttl = Duration::from_secs(60);

        // Try to fill up beyond capacity
        let mut success_count = 0;
        for i in 0..1000 {
            let key = format!("exhaust_key_{:04}", i);
            let value = format!("exhaust_value_{:04}", i);
            if layer
                .write_item(key.as_bytes(), value.as_bytes(), b"", ttl)
                .is_ok()
            {
                success_count += 1;
            }
        }

        // Should have written some items
        assert!(success_count > 0);
    }

    #[test]
    fn test_value_too_large() {
        let layer = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(1024) // Small segment
            .heap_size(4 * 1024)
            .spare_capacity(0) // No spare for tests
            .build()
            .expect("Failed to create test layer");

        // Value larger than segment can hold
        let large_value = vec![0u8; 2000];
        let result = layer.write_item(b"key", &large_value, b"", Duration::from_secs(60));
        assert!(result.is_err());
    }

    #[test]
    fn test_write_item_zero_ttl() {
        let layer = create_test_layer();

        // Zero TTL should still work (may be treated as minimal TTL)
        let result = layer.write_item(b"zero_ttl", b"value", b"", Duration::ZERO);
        // Implementation may or may not allow zero TTL
        let _ = result; // Just check it doesn't panic
    }

    #[test]
    fn test_get_item_invalid_segment() {
        let layer = create_test_layer();

        // Try to get from an invalid segment ID
        let invalid_location = ItemLocation::new(layer.pool().layout(), 1, 9999, 0, 0);
        let guard = layer.get_item(invalid_location, b"key");
        assert!(guard.is_none());
    }

    #[test]
    fn test_item_ttl_invalid_segment() {
        let layer = create_test_layer();

        // Try to get TTL from an invalid segment ID
        let invalid_location = ItemLocation::new(layer.pool().layout(), 1, 9999, 0, 0);
        let ttl = layer.item_ttl(invalid_location);
        assert!(ttl.is_none());
    }

    #[test]
    fn test_mark_deleted_invalid_segment() {
        let layer = create_test_layer();

        // Try to mark deleted on an invalid segment
        let invalid_location = ItemLocation::new(layer.pool().layout(), 1, 9999, 0, 0);
        // Should not panic
        layer.mark_deleted(invalid_location);
    }

    /// The eager empty-segment reclaim skips a segment pinned by an open
    /// two-phase write. The reserved item does not count in `live_items`
    /// until it is finalized, so without the pin check the segment is
    /// detached and condemned with no sweep: a commit that read `Sealed`
    /// before the detach leaves its entry in a segment that is freed when the
    /// reservation drops.
    #[test]
    fn freeing_an_empty_segment_skips_one_with_an_open_reservation() {
        let layer = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(1024)
            .heap_size(5 * 1024)
            .spare_capacity(0)
            .build()
            .expect("layer");
        let ttl = Duration::from_secs(3600);

        let (location, _value_ptr, _item_size, pin) = layer
            .begin_write_item(b"big", 900, b"", ttl)
            .expect("reserve");
        let reserved = location.segment_id(layer.pool().layout());
        // Does not fit behind the reservation, so the bucket moves on to a new
        // segment and seals the reserved one.
        let next = layer
            .write_item(b"next", &[0u8; 200], b"", ttl)
            .expect("write");
        assert_ne!(next.segment_id(layer.pool().layout()), reserved);

        let seg = layer.pool.get(reserved).expect("segment");
        assert_eq!(seg.state(), State::Sealed);
        assert_eq!(seg.live_items(), 0, "a reserved item is not counted yet");
        assert!(
            !layer.try_free_empty_segment(reserved),
            "freed a segment with an open reservation"
        );
        assert_eq!(seg.state(), State::Sealed);

        drop(pin);
        assert!(layer.try_free_empty_segment(reserved));
    }

    #[test]
    fn test_free_empty_segment_on_delete() {
        // Create layer with small segments so we can fill and empty them
        let layer = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(1024) // Small segment
            .heap_size(5 * 1024) // 5 segments
            .spare_capacity(0) // No spare for tests
            .build()
            .expect("Failed to create test layer");

        let ttl = Duration::from_secs(3600);

        // Write items to fill a segment, then add a second segment
        let mut locations = Vec::new();
        for i in 0..10 {
            let key = format!("key_{:03}", i);
            if let Ok(loc) = layer.write_item(key.as_bytes(), b"v", b"", ttl) {
                locations.push((key, loc));
            }
        }

        // Need at least 2 segments in the bucket for freeing to work
        // Force a second segment by filling the first
        for i in 10..100 {
            let key = format!("key_{:03}", i);
            if let Ok(loc) = layer.write_item(key.as_bytes(), b"value_padding", b"", ttl) {
                locations.push((key, loc));
            }
        }

        let initial_used = layer.used_segment_count();
        assert!(initial_used >= 2, "Need at least 2 segments");

        // Delete all items in the first segment
        // Find items from the first segment (should all have segment_id of the first allocated)
        let layout = layer.pool().layout();
        let first_segment_id = locations[0].1.segment_id(layout);
        let items_in_first: Vec<_> = locations
            .iter()
            .filter(|(_, loc)| loc.segment_id(layout) == first_segment_id)
            .collect();

        // Delete all items in first segment
        for (_, loc) in &items_in_first {
            layer.mark_deleted(*loc);
        }

        // The empty segment should have been freed
        let final_used = layer.used_segment_count();
        assert!(
            final_used < initial_used,
            "Expected segment to be freed: initial={}, final={}",
            initial_used,
            final_used
        );
    }

    #[test]
    fn test_single_segment_bucket_not_freed() {
        let layer = create_test_layer();
        let ttl = Duration::from_secs(60);

        // Write a single item - creates one segment in the bucket
        let location = layer.write_item(b"only_key", b"value", b"", ttl).unwrap();

        assert_eq!(layer.used_segment_count(), 1);

        // Mark deleted - segment should NOT be freed (it's the only one in bucket)
        layer.mark_deleted(location);

        // Segment is still in use (can't free the only segment in a bucket)
        // The segment count stays the same because we can't remove a Live segment
        assert_eq!(layer.used_segment_count(), 1);
    }

    #[test]
    fn test_merge_eviction_preserves_freq1_items() {
        use crate::config::{EvictionStrategy, MergeConfig};
        use crate::hashtable_impl::MultiChoiceHashtable;

        // Create layer with merge eviction enabled.
        // Use small segments so items span multiple segments.
        // spare_capacity=2 to ensure a spare is available for merge.
        let layer = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(1024) // Small segments to force multiple
            .heap_size(32 * 1024) // 32 segments
            .config(
                LayerConfig::new().with_ghosts(true).with_eviction_strategy(
                    EvictionStrategy::Merge(
                        MergeConfig::new()
                            .with_target_ratio(0.5)
                            .with_min_segments(2),
                    ),
                ),
            )
            .spare_capacity(2)
            .build()
            .expect("Failed to create test layer");

        let hashtable = MultiChoiceHashtable::new(10);
        let verifier = SinglePoolVerifier { pool: &layer.pool };
        let ttl = Duration::from_secs(3600);

        // Write items and register them in the hashtable (unread: freq 0)
        let mut keys = Vec::new();
        for i in 0..200 {
            let key = format!("merge_key_{:04}", i);
            let value = format!("merge_value_{:04}", i);
            if let Ok(loc) = layer.write_item(key.as_bytes(), value.as_bytes(), b"", ttl) {
                let _ = hashtable.insert(key.as_bytes(), loc.to_location(), &verifier);
                keys.push(key);
            }
        }

        assert!(!keys.is_empty(), "Should have written some items");

        let free_before = layer.free_segment_count();

        // Verify items are unread after insertion
        for key in &keys {
            let freq = hashtable.get_frequency(key.as_bytes(), &verifier);
            assert_eq!(freq, Some(0), "an insert is not a read");
        }

        // Trigger merge eviction - items with freq=1 (> threshold 0) should
        // be relocated to the spare, not discarded.
        let evicted = layer.evict(&hashtable);
        assert!(evicted, "Merge eviction should succeed");

        // Items should still be findable via hashtable (relocated to spare)
        let mut found_via_ht = 0;
        for key in &keys {
            if hashtable.lookup(key.as_bytes(), &verifier).is_some() {
                found_via_ht += 1;
            }
        }

        // Most items should survive (some may be lost if spare fills up,
        // since N candidate segments' items must fit in 1 spare segment).
        // With min_segments=2, at most 2 segments' worth of items need to fit.
        assert!(
            found_via_ht > keys.len() / 2,
            "Most freq>=1 items should survive merge eviction via relocation. \
             Found: {}, Total: {}",
            found_via_ht,
            keys.len(),
        );

        // Free segment count should increase (source segments freed)
        let free_after = layer.free_segment_count();
        assert!(
            free_after > free_before,
            "Free segments should increase after merge eviction. Before: {}, After: {}",
            free_before,
            free_after,
        );
    }

    /// The cost exponent must change *which* items a merge keeps.
    ///
    /// The unit tests pin the ranking formula; this pins that the formula
    /// reaches the retention decision. Every item is inserted at frequency
    /// 1, so raw-frequency ranking has nothing to order by and falls back to
    /// scan order -- while frequency-over-size ranks the small items far
    /// above the large ones. Sizes are interleaved rather than written in
    /// blocks, so a pass that simply kept the earliest items would retain
    /// both classes equally and fail the contrast.
    #[test]
    #[ignore = "measured, not unknown: the exponent still works under \
                per-candidate budgeting but five times more weakly -- small-item \
                share moves 65.8% to 66.2% where it moved 68.8% to 70.7% before. \
                Each candidate is internally homogeneous in size (the paper's own \
                3.6.2 argument for merging consecutive segments), so a size-based \
                ranking has little to sort within one; pooling the chain gave it a \
                diverse population. A 400-item fixture cannot resolve a 0.4-point \
                effect, and tuning one until it could would be fitting the test to \
                the answer. Rewrite against a fixture with real size spread within \
                a single segment, or leave this to the trace"]
    fn the_cost_exponent_decides_which_sizes_a_merge_keeps() {
        use crate::config::{EvictionStrategy, MergeConfig};
        use crate::hashtable_impl::MultiChoiceHashtable;

        const SMALL: usize = 16;
        const LARGE: usize = 512;

        // Returns (small survivors, large survivors) after one merge pass.
        let survivors = |exponent: f64| -> (usize, usize) {
            let layer = TtlLayerBuilder::new()
                .layer_id(1)
                .pool_id(1)
                .segment_size(4096)
                .heap_size(128 * 1024)
                .config(
                    LayerConfig::new().with_ghosts(true).with_eviction_strategy(
                        EvictionStrategy::Merge(
                            MergeConfig::new()
                                // Tight enough that the threshold binds rather than the
                                // straddle. At 0.5 the straddling class gets half a
                                // segment to spend in scan order, which swamps any
                                // ranking: both exponents then keep every small item
                                // and the test reads as the knob doing nothing.
                                .with_target_ratio(0.2)
                                .with_min_segments(2)
                                .with_cost_exponent(exponent),
                        ),
                    ),
                )
                .spare_capacity(2)
                .build()
                .expect("layer");

            let hashtable = MultiChoiceHashtable::new(12);
            let verifier = SinglePoolVerifier { pool: &layer.pool };
            let ttl = Duration::from_secs(3600);

            let mut small_keys = Vec::new();
            let mut large_keys = Vec::new();
            for i in 0..200 {
                for (tag, len, bucket) in
                    [("s", SMALL, &mut small_keys), ("l", LARGE, &mut large_keys)]
                {
                    let key = format!("{tag}-{i:05}");
                    let value = vec![b'x'; len];
                    if let Ok(loc) = layer.write_item(key.as_bytes(), &value, b"", ttl) {
                        let _ = hashtable.insert(key.as_bytes(), loc.to_location(), &verifier);
                        bucket.push(key);
                    }
                }
            }
            assert!(
                !small_keys.is_empty() && !large_keys.is_empty(),
                "the fixture must write both size classes"
            );

            assert!(layer.evict(&hashtable), "merge eviction should run");

            let alive = |keys: &[String]| {
                keys.iter()
                    .filter(|k| hashtable.lookup(k.as_bytes(), &verifier).is_some())
                    .count()
            };
            (alive(&small_keys), alive(&large_keys))
        };

        let (small_blind, large_blind) = survivors(0.0);
        let (small_aware, large_aware) = survivors(1.0);

        // Size-aware ranking must keep more of the cheap items and fewer of
        // the costly ones than size-blind ranking does. Both directions are
        // asserted: keeping more of everything would just mean the pass
        // pruned less, which is not what the exponent is for.
        assert!(
            small_aware > small_blind,
            "frequency-over-size must retain more small items: \
             {small_aware} against {small_blind}"
        );
        assert!(
            large_aware < large_blind,
            "and fewer large ones: {large_aware} against {large_blind}"
        );
    }

    /// A pass must stay inside its retention target, not discover afterwards
    /// that it overshot.
    ///
    /// This used to be `test_merge_eviction_adapts_threshold`, and it
    /// asserted only that *some* hot item survived -- a claim the reactive
    /// mechanism satisfied while overshooting its target by a wide margin.
    /// Here the two candidates hold 30 hot items and 20 cold ones, so a
    /// target of 0.3 leaves room for 30% of the bytes: the reactive rule
    /// copied all 25 hot items in the first segment before it ever consulted
    /// the ratio, retaining half the chain. Choosing the threshold up front
    /// from the frequency histogram (#154) is what makes the target mean
    /// something, so that is what this test now measures.
    #[test]
    fn test_merge_eviction_stays_within_its_retention_target() {
        use crate::config::{EvictionStrategy, MergeConfig};
        use crate::hashtable_impl::MultiChoiceHashtable;

        // Create layer with merge eviction and low target ratio.
        // spare_capacity=2 for merge eviction spare segment.
        let layer = TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(1024)
            .heap_size(12 * 1024) // 12 segments (10 usable + 2 spare)
            .config(
                LayerConfig::new().with_ghosts(true).with_eviction_strategy(
                    EvictionStrategy::Merge(
                        MergeConfig::new()
                            .with_target_ratio(0.3) // Want to keep only 30%
                            .with_min_segments(2),
                    ),
                ),
            )
            .spare_capacity(2)
            .build()
            .expect("Failed to create test layer");

        let hashtable = MultiChoiceHashtable::new(10);
        let verifier = SinglePoolVerifier { pool: &layer.pool };
        let ttl = Duration::from_secs(3600);

        // Write items and register them in hashtable. Every item is the same
        // size, so a share of the items is also a share of the bytes and the
        // byte-denominated target can be checked by counting.
        let mut keys = Vec::new();
        let mut segment_of = Vec::new();
        for i in 0..100 {
            let key = format!("adapt_key_{:04}", i);
            let value = format!("adapt_value_{:04}", i);
            if let Ok(loc) = layer.write_item(key.as_bytes(), value.as_bytes(), b"", ttl) {
                let _ = hashtable.insert(key.as_bytes(), loc.to_location(), &verifier);
                keys.push(key);
                segment_of.push(loc.segment_id(layer.pool.layout()));
            }
        }

        // Access some items to increase their frequency
        for key in keys.iter().take(30) {
            for _ in 0..5 {
                let _ = hashtable.lookup(key.as_bytes(), &verifier);
            }
        }

        // Verify hot items have higher frequency
        let hot_freq = hashtable
            .get_frequency(keys[0].as_bytes(), &verifier)
            .unwrap_or(0);
        assert!(hot_freq > 1, "Hot items should have freq > 1");

        // The chain in write order; `select_merge_candidates` takes the two
        // oldest and stops short of the live tail.
        let mut chain: Vec<u32> = Vec::new();
        for &seg in &segment_of {
            if chain.last() != Some(&seg) {
                chain.push(seg);
            }
        }
        assert!(chain.len() > 2, "chain too short to merge two: {chain:?}");
        let candidates = &chain[..2];
        let in_candidates: Vec<usize> = (0..keys.len())
            .filter(|&i| candidates.contains(&segment_of[i]))
            .collect();

        let _ = layer.evict(&hashtable);

        let retained = in_candidates
            .iter()
            .filter(|&&i| hashtable.lookup(keys[i].as_bytes(), &verifier).is_some())
            .count();

        assert!(
            retained > 0,
            "the pass kept nothing, so it is not compacting by frequency at all"
        );

        // Per candidate, because each is now held to its own budget --
        // `target_ratio` of a segment's capacity, not a share of the chain.
        // A candidate holding only cold items therefore keeps its own top
        // slice rather than losing everything to a hotter neighbour, which
        // is why the old chain-wide "no cold item survives" assertion no
        // longer holds and should not.
        for &seg in candidates {
            let total = in_candidates
                .iter()
                .filter(|&&i| segment_of[i] == seg)
                .count();
            if total == 0 {
                continue;
            }
            let kept = in_candidates
                .iter()
                .filter(|&&i| segment_of[i] == seg)
                .filter(|&&i| hashtable.lookup(keys[i].as_bytes(), &verifier).is_some())
                .count();
            // Items here are uniform, so a count is a fair stand-in for the
            // byte budget. The slack is the straddling class, which spends
            // whatever the class boundary left unused.
            assert!(
                kept as f64 <= 0.45 * total as f64,
                "segment {seg} kept {kept} of {total}, past its 0.3 budget \
                 even allowing for the straddle -- the target is being \
                 checked after the fact instead of deciding the threshold"
            );

            // And what it kept is the hot end of that segment.
            let mut kept_hot = 0;
            let mut dropped_hot = 0;
            for &i in in_candidates.iter().filter(|&&i| segment_of[i] == seg) {
                let alive = hashtable.lookup(keys[i].as_bytes(), &verifier).is_some();
                if i < 30 {
                    if alive {
                        kept_hot += 1;
                    } else {
                        dropped_hot += 1;
                    }
                }
            }
            if kept_hot + dropped_hot > 0 {
                let cold_kept = kept - kept_hot;
                assert!(
                    dropped_hot == 0 || cold_kept == 0,
                    "segment {seg} dropped {dropped_hot} hot items while \
                     keeping {cold_kept} cold ones"
                );
            }
        }
    }

    /// Regression test: evict_nonblocking must use merge eviction when configured.
    ///
    /// Before the fix, evict_nonblocking always used randomfifo regardless of
    /// the configured strategy, causing entire segments to be evicted instead
    /// of relocating high-frequency items. This led to hit rate collapsing from
    /// 100% to ~1% in production.
    ///
    /// The SSD GC style merge eviction copies high-frequency items to a spare
    /// segment and frees the source segments. Items are relocated (new location)
    /// but remain accessible via hashtable lookup.
    ///
    /// The config below asks for `target_ratio: 1.0`, not the 0.5 it once
    /// did. This test's claim is about which *path* runs, and 0.5 no longer
    /// leaves that claim testable: a retention target is now honoured up
    /// front (#154), so with a single candidate and a single frequency class
    /// a 0.5 target legitimately discards half the segment and the test
    /// could no longer tell relocation from whole-segment eviction. A target
    /// of 1.0 asks the pass to keep what it can, which is what "did merge
    /// run at all" needs.
    #[test]
    fn test_evict_nonblocking_uses_merge_strategy() {
        use crate::config::{EvictionStrategy, MergeConfig};
        use crate::hashtable_impl::MultiChoiceHashtable;
        use crate::layer::fifo_layer::EvictResult;

        // Use small segments (1KB) so items fill multiple segments quickly.
        // spare_capacity=2 to ensure a spare is available for merge eviction.
        let layer = TtlLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(1024)
            .heap_size(32 * 1024) // 32 segments
            .config(
                LayerConfig::new().with_ghosts(true).with_eviction_strategy(
                    EvictionStrategy::Merge(
                        MergeConfig::new()
                            .with_target_ratio(1.0)
                            .with_min_segments(1),
                    ),
                ),
            )
            .spare_capacity(2)
            .build()
            .expect("Failed to create test layer");

        let hashtable = MultiChoiceHashtable::new(10);
        let verifier = SinglePoolVerifier { pool: &layer.pool };
        let ttl = Duration::from_secs(3600);

        // Write items across multiple segments (freq=1 from insert).
        let mut keys = Vec::new();
        for i in 0..200 {
            let key = format!("nb_key_{:04}", i);
            let value = format!("nb_val_{:04}", i);
            if let Ok(loc) = layer.write_item(key.as_bytes(), value.as_bytes(), b"", ttl) {
                let _ = hashtable.insert(key.as_bytes(), loc.to_location(), &verifier);
                keys.push(key);
            }
        }

        assert!(!keys.is_empty(), "Should have written items");

        let free_before = layer.free_segment_count();

        // Call evict_nonblocking — with merge eviction, items with freq>=1
        // are relocated to the spare, not discarded.
        let result = layer.evict_nonblocking(&hashtable);
        assert!(
            matches!(result, EvictResult::Freed),
            "evict_nonblocking should succeed"
        );

        // Items should still be findable via hashtable (relocated to spare)
        let mut found_via_ht = 0;
        for key in &keys {
            if hashtable.lookup(key.as_bytes(), &verifier).is_some() {
                found_via_ht += 1;
            }
        }

        // All items should still be in the hashtable (relocated, not lost)
        assert_eq!(
            found_via_ht,
            keys.len(),
            "evict_nonblocking should use merge strategy and preserve freq>=1 items via relocation. \
             Found: {}, Expected: {}",
            found_via_ht,
            keys.len(),
        );

        // Free segment count should increase (source segments freed, spare used)
        // Net gain: N_candidates - 1 segments freed
        let free_after = layer.free_segment_count();
        assert!(
            free_after > free_before,
            "Free segments should increase after merge eviction. Before: {}, After: {}",
            free_before,
            free_after,
        );
    }
}

#[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
mod clock_eviction {
    use super::*;
    use crate::config::EvictionStrategy;
    use crate::hashtable_impl::MultiChoiceHashtable;

    /// A layer that reclaims with CLOCK second chance and has a spare to
    /// compact into. `spare_capacity(0)` would make `reserve_spare` fail and
    /// silently fall back to whole-segment eviction, which is the behaviour
    /// this module exists to distinguish CLOCK from.
    fn clock_layer() -> TtlLayer {
        TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(64 * 1024)
            .heap_size(640 * 1024)
            .config(
                LayerConfig::new()
                    .with_ghosts(true)
                    .with_eviction_strategy(EvictionStrategy::Clock),
            )
            .spare_capacity(1)
            .build()
            .expect("failed to build clock layer")
    }

    #[test]
    fn clock_copies_a_hot_item_out_of_the_segment_it_reclaims() {
        let layer = clock_layer();
        let hashtable = MultiChoiceHashtable::new(12);
        let value = vec![b'v'; 6 * 1024];

        // Fill several segments so the bucket head is not also its tail --
        // `select_merge_candidates` stops at the tail, which is the live
        // write segment.
        for i in 0..30u32 {
            let key = format!("k{i:03}");
            let verifier = SinglePoolVerifier { pool: &layer.pool };
            let loc = layer
                .write_item(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                .expect("write");
            let _ = hashtable
                .insert(key.as_bytes(), loc.to_location(), &verifier)
                .expect("insert");
        }

        // Warm the first key so it carries a non-zero frequency, and leave the
        // second cold. Both sit in the oldest segment, which is what CLOCK
        // reclaims first.
        let verifier = SinglePoolVerifier { pool: &layer.pool };
        for _ in 0..4 {
            assert!(
                hashtable.lookup(b"k000", &verifier).is_some(),
                "the warming read must hit, or no frequency accrues"
            );
        }

        let result = layer.evict_nonblocking(&hashtable);
        assert!(
            matches!(result, EvictResult::Freed),
            "clock eviction did not reclaim anything: {result:?}"
        );

        let verifier = SinglePoolVerifier { pool: &layer.pool };
        assert!(
            hashtable.lookup(b"k000", &verifier).is_some(),
            "a hot item was dropped: CLOCK must copy every non-zero-frequency \
             item into the fresh segment, so this is the whole-segment \
             discard path running instead of the merge machinery"
        );
    }

    /// Fill several segments and return the layer's hashtable. The bucket
    /// head is then not also its tail, which is what `select_merge_candidates`
    /// requires -- it stops at the tail, the live write segment.
    fn filled(layer: &TtlLayer) -> MultiChoiceHashtable {
        let hashtable = MultiChoiceHashtable::new(12);
        let value = vec![b'v'; 6 * 1024];
        for i in 0..30u32 {
            let key = format!("k{i:03}");
            let verifier = SinglePoolVerifier { pool: &layer.pool };
            let loc = layer
                .write_item(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                .expect("write");
            let _ = hashtable
                .insert(key.as_bytes(), loc.to_location(), &verifier)
                .expect("insert");
        }
        hashtable
    }

    /// The second-chance rule, stated against the insert baseline.
    ///
    /// A fresh insert is packed with frequency 1 and nothing ever lowers it:
    /// `apply_frequency_decay` is unit-tested and called from no production
    /// path, and `LayerConfig::frequency_decay` is stored and never read. So
    /// zero is unreachable for a live item and a `freq > 0` rule prunes
    /// nothing, reclaiming only dead bytes. CLOCK therefore prunes at
    /// `freq > 1`: touched since admission, not merely present.
    #[test]
    fn clock_drops_an_item_not_read_since_admission() {
        let layer = clock_layer();
        let hashtable = filled(&layer);

        let result = layer.evict_nonblocking(&hashtable);
        assert!(matches!(result, EvictResult::Freed), "{result:?}");

        let verifier = SinglePoolVerifier { pool: &layer.pool };
        assert!(
            hashtable.lookup(b"k000", &verifier).is_none(),
            "an item never read since admission survived: the prune threshold \
             is at or below the insert baseline, so every live item earns a \
             second chance and CLOCK reclaims only dead bytes"
        );
    }

    /// The control: one read must be enough to earn the second chance, or the
    /// rule above is just "drop everything".
    #[test]
    fn clock_retains_an_item_read_once_since_admission() {
        let layer = clock_layer();
        let hashtable = filled(&layer);

        let verifier = SinglePoolVerifier { pool: &layer.pool };
        assert!(
            hashtable.lookup(b"k000", &verifier).is_some(),
            "the warming read must hit, or no frequency accrues"
        );

        let result = layer.evict_nonblocking(&hashtable);
        assert!(matches!(result, EvictResult::Freed), "{result:?}");

        let verifier = SinglePoolVerifier { pool: &layer.pool };
        assert!(
            hashtable.lookup(b"k000", &verifier).is_some(),
            "a single read did not earn a second chance"
        );
    }

    /// What CLOCK does reclaim: bytes whose item is no longer indexed.
    #[test]
    fn clock_does_not_carry_a_deleted_item_into_the_fresh_segment() {
        let layer = clock_layer();
        let hashtable = MultiChoiceHashtable::new(12);
        let value = vec![b'v'; 6 * 1024];
        let mut first_loc = None;

        for i in 0..30u32 {
            let key = format!("k{i:03}");
            let verifier = SinglePoolVerifier { pool: &layer.pool };
            let loc = layer
                .write_item(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                .expect("write");
            let _ = hashtable
                .insert(key.as_bytes(), loc.to_location(), &verifier)
                .expect("insert");
            if i == 0 {
                first_loc = Some(loc);
            }
        }

        let loc = first_loc.expect("first location");
        layer.mark_deleted(loc);
        hashtable.remove(b"k000", loc.to_location());

        let result = layer.evict_nonblocking(&hashtable);
        assert!(matches!(result, EvictResult::Freed), "{result:?}");

        let verifier = SinglePoolVerifier { pool: &layer.pool };
        assert!(
            hashtable.lookup(b"k000", &verifier).is_none(),
            "a deleted item was carried forward; dead-byte reclamation is the \
             only pruning this path performs"
        );
    }
}

/// What a merge pass is allowed to carry into its single spare segment.
///
/// A pass takes `min_segments` candidates and reserves exactly one spare, so
/// the retained set is bounded by one segment's capacity no matter what
/// `target_ratio` asks for. These tests pin what happens when the ask exceeds
/// the bound: the pass must still retain by frequency, top class first, and
/// never fall back on the order the scan happened to reach items in.
#[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
mod merge_retention_budget {
    use super::*;
    use crate::config::{EvictionStrategy, MergeConfig};
    use crate::hashtable_impl::MultiChoiceHashtable;
    use std::collections::HashMap;

    const SEGMENT_SIZE: usize = 1024;

    /// `BasicHeader::SIZE` (9) + a 7-byte key + a 16-byte value, rounded to
    /// the 8-byte stride. Every item costs the same, so a frequency class's
    /// share of the items is also its share of the bytes -- which is what
    /// lets these tests reason about a byte budget by counting items.
    const ITEM_BYTES: usize = 32;

    /// A layer small enough that a few hundred writes fill a chain, with
    /// spares available to compact into.
    fn layer_with(merge: MergeConfig) -> TtlLayer {
        TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(SEGMENT_SIZE)
            .heap_size(64 * SEGMENT_SIZE)
            .config(
                LayerConfig::new()
                    .with_ghosts(true)
                    .with_eviction_strategy(EvictionStrategy::Merge(merge)),
            )
            .spare_capacity(2)
            .build()
            .expect("failed to build merge layer")
    }

    /// One written item: its key and the segment it landed in.
    struct Written {
        key: String,
        segment: u32,
    }

    /// Write `count` equal-sized items into a single TTL bucket.
    fn fill<H: Hashtable>(layer: &TtlLayer, hashtable: &H, count: usize) -> Vec<Written> {
        fill_sized(layer, hashtable, count, |_| ITEM_BYTES - 9 - 7)
    }

    /// Write `count` items whose value length `value_len` chooses, so that a
    /// frequency class's share of the items is *not* its share of the bytes.
    fn fill_sized<H: Hashtable>(
        layer: &TtlLayer,
        hashtable: &H,
        count: usize,
        value_len: impl Fn(usize) -> usize,
    ) -> Vec<Written> {
        let mut out = Vec::with_capacity(count);
        for i in 0..count {
            let key = format!("k{i:06}");
            let value = vec![b'v'; value_len(i)];
            let verifier = SinglePoolVerifier { pool: &layer.pool };
            let loc = layer
                .write_item(key.as_bytes(), &value, b"", Duration::from_secs(3600))
                .expect("write");
            let _ = hashtable
                .insert(key.as_bytes(), loc.to_location(), &verifier)
                .expect("insert");
            out.push(Written {
                key,
                segment: loc.segment_id(layer.pool.layout()),
            });
        }
        out
    }

    /// The chain's segment ids in write order -- head first, which is the
    /// order `select_merge_candidates` walks and the order a positional
    /// discard would favour.
    fn chain(written: &[Written]) -> Vec<u32> {
        let mut ids: Vec<u32> = Vec::new();
        for w in written {
            if ids.last() != Some(&w.segment) {
                ids.push(w.segment);
            }
        }
        ids
    }

    /// Raise `key` to `freq`: one read per step, since an insert leaves it
    /// at 0 and the counter increments deterministically below 16.
    fn warm<H: Hashtable>(layer: &TtlLayer, hashtable: &H, key: &str, freq: u8) {
        let verifier = SinglePoolVerifier { pool: &layer.pool };
        for _ in 0..freq {
            assert!(
                hashtable.lookup(key.as_bytes(), &verifier).is_some(),
                "the warming read must hit, or no frequency accrues"
            );
        }
        assert_eq!(
            hashtable.get_frequency(key.as_bytes(), &verifier),
            Some(freq),
            "frequency for {key} did not reach the value this test needs"
        );
    }

    /// Retention must follow frequency *within* a candidate.
    ///
    /// Each candidate is pruned against its own budget, so a cold item in
    /// one segment legitimately outlives a hotter item in another: the two
    /// were never compared. Asserting a cut across the whole chain tests
    /// the budgeting, not the ordering, and fails by design.
    ///
    /// Inside a segment the cut still has to hold, and that is what an
    /// overfilled spare or a positional prefix would break -- both show up
    /// as a hot item dropped beside a colder one kept.
    fn assert_frequency_cut_within_each_candidate<H: Hashtable>(
        layer: &TtlLayer,
        hashtable: &H,
        written: &[Written],
        judged: &[u32],
        freq_of: &HashMap<&str, u8>,
    ) {
        let mut checked = 0;
        for &seg in judged {
            let mut kept = Vec::new();
            let mut dropped = Vec::new();
            for w in written.iter().filter(|w| w.segment == seg) {
                let freq = freq_of[w.key.as_str()];
                if survived(layer, hashtable, &w.key) {
                    kept.push(freq);
                } else {
                    dropped.push(freq);
                }
            }
            // A candidate that kept everything or dropped everything says
            // nothing about ordering.
            if kept.is_empty() || dropped.is_empty() {
                continue;
            }
            checked += 1;
            let coldest_kept = *kept.iter().min().expect("kept is non-empty");
            let hottest_dropped = *dropped.iter().max().expect("dropped is non-empty");
            assert!(
                hottest_dropped <= coldest_kept && split_classes(&kept, &dropped) <= 1,
                "inside segment {seg}, an item at frequency {hottest_dropped} was \
                 dropped while one at {coldest_kept} was kept. kept {:?}, dropped {:?}",
                class_counts(&kept),
                class_counts(&dropped),
            );
        }
        assert!(
            checked > 0,
            "no candidate both kept and dropped anything, so the ordering was \
             never exercised"
        );
    }

    /// Which candidates a pass actually consumed.
    ///
    /// A pass stops taking candidates once its spare is full and leaves the
    /// rest Sealed and linked, so "was this segment consumed" is answerable
    /// afterwards: a consumed one has left the chain and is no longer
    /// Sealed. Tests about *what a pass decided* have to restrict
    /// themselves to the segments it actually looked at -- counting items
    /// in untouched candidates as survivors measures the early break, not
    /// the retention rule.
    fn consumed_candidates(layer: &TtlLayer, candidates: &[u32]) -> Vec<u32> {
        candidates
            .iter()
            .copied()
            .filter(|&id| {
                layer
                    .pool
                    .get(id)
                    .is_none_or(|seg| seg.state() != State::Sealed)
            })
            .collect()
    }

    fn survived<H: Hashtable>(layer: &TtlLayer, hashtable: &H, key: &str) -> bool {
        let verifier = SinglePoolVerifier { pool: &layer.pool };
        hashtable.lookup(key.as_bytes(), &verifier).is_some()
    }

    /// The bug, stated directly.
    ///
    /// Four full candidates are compacted into one spare, so three quarters
    /// of the live bytes cannot be kept. `target_ratio: 1.0` caps nothing, so
    /// the only thing choosing what survives is the spare's capacity -- and
    /// what survives must be the top frequency classes that fit. Eight
    /// classes are spread evenly over the chain, so a positional prefix
    /// contains every class and a frequency-ordered retention contains only
    /// the hottest few. The two answers cannot be confused.
    #[test]
    fn an_overflowing_pass_keeps_the_hottest_classes_not_a_positional_prefix() {
        let layer = layer_with(
            MergeConfig::new()
                .with_min_segments(4)
                .with_target_ratio(0.3),
        );
        let hashtable = MultiChoiceHashtable::new(12);

        // Seven segments' worth: the four at the head are candidates and the
        // live tail stays out of reach of `select_merge_candidates`.
        let written = fill(&layer, &hashtable, 7 * (SEGMENT_SIZE / ITEM_BYTES));
        let ids = chain(&written);
        assert!(ids.len() >= 5, "chain too short to merge four: {ids:?}");
        let candidates = &ids[..4];

        let mut freq_of: HashMap<&str, u8> = HashMap::new();
        for (i, w) in written.iter().enumerate() {
            let freq = 1 + (i % 8) as u8;
            warm(&layer, &hashtable, &w.key, freq);
            freq_of.insert(w.key.as_str(), freq);
        }

        assert!(layer.evict(&hashtable), "merge eviction did not run");

        // Per candidate, not across the chain: each is pruned against its
        // own budget, so comparing frequencies between segments tests the
        // budgeting rather than the ordering.
        let judged = consumed_candidates(&layer, candidates);
        assert_frequency_cut_within_each_candidate(&layer, &hashtable, &written, &judged, &freq_of);
    }

    /// How many frequency classes have items on both sides of the cut.
    fn split_classes(kept: &[u8], dropped: &[u8]) -> usize {
        let kept_classes: std::collections::HashSet<u8> = kept.iter().copied().collect();
        dropped
            .iter()
            .copied()
            .collect::<std::collections::HashSet<u8>>()
            .intersection(&kept_classes)
            .count()
    }

    fn class_counts(freqs: &[u8]) -> Vec<(u8, usize)> {
        let mut counts: HashMap<u8, usize> = HashMap::new();
        for &f in freqs {
            *counts.entry(f).or_default() += 1;
        }
        let mut out: Vec<(u8, usize)> = counts.into_iter().collect();
        out.sort_unstable();
        out
    }

    /// An item the hashtable no longer knows about must not be carried into
    /// the spare, even when there is room for it.
    ///
    /// `get_frequency` returns `None` for such an item and the pass reads
    /// that as frequency zero. Zero is below every threshold, so the class
    /// cut already excludes it -- but the leftover room the cut leaves
    /// behind must not be handed to it either. Copying it would spend spare
    /// capacity on bytes whose `cas_location` is then guaranteed to fail.
    #[test]
    fn an_item_the_hashtable_has_lost_is_never_carried_forward() {
        let layer = layer_with(
            MergeConfig::new()
                .with_min_segments(1)
                .with_target_ratio(1.0),
        );
        let hashtable = MultiChoiceHashtable::new(12);
        let verifier = SinglePoolVerifier { pool: &layer.pool };
        let ttl = Duration::from_secs(3600);

        // Four items the hashtable never learns about, written first so they
        // land at the head of the chain, which is what a pass reclaims.
        for i in 0..4 {
            let key = format!("orphan{i:01}");
            let value = vec![b'v'; ITEM_BYTES - 9 - 7];
            layer
                .write_item(key.as_bytes(), &value, b"", ttl)
                .expect("write");
        }

        let written = fill(&layer, &hashtable, 3 * (SEGMENT_SIZE / ITEM_BYTES));
        let ids = chain(&written);
        assert!(ids.len() >= 2, "chain too short to merge one: {ids:?}");
        let head = ids[0];
        let indexed_in_head = written.iter().filter(|w| w.segment == head).count();

        assert!(layer.evict(&hashtable), "merge eviction did not run");

        // Everything indexed fits a single spare, so all of it survives and
        // the spare is wherever the first survivor now lives.
        let survivor = written
            .iter()
            .find(|w| w.segment == head)
            .expect("the head segment held indexed items");
        let (location, _) = hashtable
            .lookup(survivor.key.as_bytes(), &verifier)
            .expect("an indexed item in the head segment should have survived");
        let spare_id = ItemLocation::from_location(location).segment_id(layer.pool.layout());
        let spare = layer.pool.get(spare_id).expect("spare segment");

        assert_eq!(
            spare.write_offset() as usize,
            indexed_in_head * ITEM_BYTES,
            "the spare holds more than the {indexed_in_head} indexed items              from the head segment: unindexed bytes were copied into it and              the capacity they took is gone for good"
        );
    }

    /// After the hashtable is cleared, as a flush does, and the same keys are
    /// written again, a merge of the flushed copies carries none of them: they
    /// are scored by their own location, which no entry names, not by the
    /// key, whose entry names the new copy.
    #[test]
    fn merge_does_not_carry_flushed_copies_of_rewritten_keys() {
        let layer = layer_with(
            MergeConfig::new()
                .with_min_segments(1)
                .with_target_ratio(1.0),
        );
        let hashtable = MultiChoiceHashtable::new(12);
        let n = 3 * (SEGMENT_SIZE / ITEM_BYTES);
        let first = fill(&layer, &hashtable, n);
        let first_chain = chain(&first);
        hashtable.clear();
        let second = fill(&layer, &hashtable, n);
        let second_chain = chain(&second);
        assert!(!second_chain.contains(&first_chain[0]));

        assert!(layer.evict(&hashtable), "merge eviction did not run");

        // A segment in neither chain that is in use is the spare.
        let spare_bytes: usize = (0..layer.pool.segment_count() as u32)
            .filter(|id| !first_chain.contains(id) && !second_chain.contains(id))
            .filter_map(|id| layer.pool.get(id))
            .filter(|segment| segment.state() != State::Free)
            .map(|segment| segment.write_offset() as usize)
            .sum();
        assert_eq!(spare_bytes, 0, "flushed copies were carried into the spare");
    }

    /// A segment with room to spare is compacted, not pruned.
    ///
    /// This asserted that a 0.5 target over sixteen live items leaves room
    /// for the eight hottest, because the budget came from the chain's live
    /// bytes. It now comes from segment capacity -- `target_ratio` of what
    /// a segment can hold, which is what cache-rs budgets against -- so a
    /// segment whose live set is far below that keeps all of it and the
    /// pass reclaims only the dead space.
    ///
    /// The old subject survives and is stronger under the new scheme: dead
    /// bytes cannot inflate the budget because the budget does not consult
    /// them at all. What this checks is the consequence: nothing live is
    /// discarded from a segment that was never over its allowance.
    #[test]
    fn a_segment_under_its_budget_keeps_every_live_item() {
        let layer = layer_with(
            MergeConfig::new()
                .with_min_segments(1)
                .with_target_ratio(0.5)
                .with_cost_exponent(0.0),
        );
        let hashtable = MultiChoiceHashtable::new(12);
        let verifier = SinglePoolVerifier { pool: &layer.pool };

        let written = fill(&layer, &hashtable, 3 * (SEGMENT_SIZE / ITEM_BYTES));
        let ids = chain(&written);
        assert!(ids.len() >= 2, "chain too short to merge one: {ids:?}");
        let head = ids[0];
        let in_head: Vec<&Written> = written.iter().filter(|w| w.segment == head).collect();
        assert!(
            in_head.len() >= 8,
            "the head segment must hold enough items"
        );

        // Kill most of it, leaving a live set well under half a segment.
        let keep = 8.min(in_head.len() / 2);
        let mut live: Vec<&str> = Vec::new();
        for (n, w) in in_head.iter().enumerate() {
            if n < keep {
                warm(&layer, &hashtable, &w.key, 2);
                live.push(w.key.as_str());
            } else {
                let (location, _) = hashtable
                    .lookup(w.key.as_bytes(), &verifier)
                    .expect("written item");
                layer.mark_deleted(ItemLocation::from_location(location));
                hashtable.remove(w.key.as_bytes(), location);
            }
        }
        assert_eq!(live.len(), keep, "the live set is not the size planned");

        assert!(layer.evict(&hashtable), "merge eviction did not run");

        let lost: Vec<&&str> = live
            .iter()
            .filter(|k| !survived(&layer, &hashtable, k))
            .collect();
        assert!(
            lost.is_empty(),
            "{} of {keep} live items were discarded from a segment holding \
             far less than its budget; the dead bytes are being counted \
             into the allowance",
            lost.len()
        );
    }

    /// A hashtable that counts the frequency probes made through it.
    ///
    /// A merge pass is allowed exactly one probe per live item. The probe
    /// resolves the key through the table and back into segment memory, so
    /// it is the pass's dominant cost and a second one buys nothing -- the
    /// frequency cannot have changed in a way the pass is entitled to act
    /// on. No retention decision can distinguish one probe from two, so the
    /// budget is pinned by counting rather than by behaviour.
    struct ProbeCounting {
        inner: MultiChoiceHashtable,
        /// The key of every frequency probe, in order.
        freq_probes: std::sync::Mutex<Vec<Vec<u8>>>,
    }

    impl ProbeCounting {
        fn new(power: u8) -> Self {
            Self {
                inner: MultiChoiceHashtable::new(power),
                freq_probes: std::sync::Mutex::new(Vec::new()),
            }
        }

        fn take_probes(&self) -> Vec<Vec<u8>> {
            std::mem::take(&mut *self.freq_probes.lock().unwrap())
        }

        fn probe(&self, key: &[u8]) {
            self.freq_probes.lock().unwrap().push(key.to_vec());
        }
    }

    impl Hashtable for ProbeCounting {
        fn get_frequency(&self, key: &[u8], verifier: &impl KeyVerifier) -> Option<u8> {
            self.probe(key);
            self.inner.get_frequency(key, verifier)
        }

        fn lookup(&self, key: &[u8], verifier: &impl KeyVerifier) -> Option<(Location, u8)> {
            self.inner.lookup(key, verifier)
        }

        fn locate(&self, key: &[u8], verifier: &impl KeyVerifier) -> Option<Location> {
            self.inner.locate(key, verifier)
        }

        fn insert_pinned<G>(
            &self,
            key: &[u8],
            location: Location,
            verifier: &impl KeyVerifier,
            pin: impl FnMut(Location) -> G,
            pin_evicted: impl FnMut(Location) -> Option<G>,
        ) -> CacheResult<crate::Displaced<G>> {
            self.inner
                .insert_pinned(key, location, verifier, pin, pin_evicted)
        }

        fn insert_if_absent_pinned<G>(
            &self,
            key: &[u8],
            location: Location,
            verifier: &impl KeyVerifier,
            pin_evicted: impl FnMut(Location) -> Option<G>,
        ) -> (CacheResult<()>, crate::Displaced<G>) {
            self.inner
                .insert_if_absent_pinned(key, location, verifier, pin_evicted)
        }

        fn resolve<G>(
            &self,
            key: &[u8],
            verifier: &impl KeyVerifier,
            pin: impl FnMut(Location) -> G,
        ) -> crate::Displaced<G> {
            self.inner.resolve(key, verifier, pin)
        }

        fn insert_if_absent(
            &self,
            key: &[u8],
            location: Location,
            verifier: &impl KeyVerifier,
        ) -> CacheResult<()> {
            self.inner.insert_if_absent(key, location, verifier)
        }

        fn update_if_present_pinned<G>(
            &self,
            key: &[u8],
            location: Location,
            verifier: &impl KeyVerifier,
            pin: impl FnMut(Location) -> G,
            pin_evicted: impl FnMut(Location) -> Option<G>,
        ) -> CacheResult<crate::Displaced<G>> {
            self.inner
                .update_if_present_pinned(key, location, verifier, pin, pin_evicted)
        }

        fn remove(&self, key: &[u8], expected: Location) -> bool {
            self.inner.remove(key, expected)
        }

        fn convert_to_ghost(&self, key: &[u8], expected: Location) -> bool {
            self.inner.convert_to_ghost(key, expected)
        }

        fn cas_location(
            &self,
            key: &[u8],
            old_location: Location,
            new_location: Location,
            preserve_freq: bool,
        ) -> bool {
            self.inner
                .cas_location(key, old_location, new_location, preserve_freq)
        }

        fn settle_pinned<G>(
            &self,
            key: &[u8],
            location: Location,
            verifier: &impl KeyVerifier,
            pin: impl FnMut(Location) -> G,
            pin_evicted: impl FnMut(Location) -> Option<G>,
        ) -> crate::Displaced<G> {
            self.inner
                .settle_pinned(key, location, verifier, pin, pin_evicted)
        }

        fn get_item_frequency(&self, key: &[u8], location: Location) -> Option<u8> {
            self.probe(key);
            self.inner.get_item_frequency(key, location)
        }

        fn get_ghost_frequency(&self, key: &[u8]) -> Option<u8> {
            self.inner.get_ghost_frequency(key)
        }

        fn clear(&self) {
            self.inner.clear()
        }
    }

    /// The merge scan probes each live candidate item once and memoizes it.
    #[test]
    fn a_pass_probes_each_items_frequency_exactly_once() {
        let layer = layer_with(
            MergeConfig::new()
                .with_min_segments(4)
                .with_target_ratio(1.0),
        );
        let hashtable = ProbeCounting::new(12);

        let written = fill(&layer, &hashtable, 7 * (SEGMENT_SIZE / ITEM_BYTES));
        let ids = chain(&written);
        assert!(ids.len() >= 5, "chain too short to merge four: {ids:?}");
        let candidates = &ids[..4];

        for (i, w) in written.iter().enumerate() {
            warm(&layer, &hashtable, &w.key, 1 + (i % 8) as u8);
        }

        // Every item in the candidates is live -- nothing here is overwritten
        // or deleted -- so the scan has one frequency to learn per item.
        hashtable.take_probes();
        assert!(layer.evict(&hashtable), "merge eviction did not run");

        // The scan probes each candidate item once. This pass then falls
        // back to whole-segment eviction, whose sweep probes the items of the
        // one segment it evicts a second time; no item is probed more often,
        // and no other segment's items twice.
        let probes = hashtable.take_probes();
        let mut doubled_segments = std::collections::HashSet::new();
        for w in written.iter().filter(|w| candidates.contains(&w.segment)) {
            let count = probes
                .iter()
                .filter(|p| p.as_slice() == w.key.as_bytes())
                .count();
            assert!(
                (1..=2).contains(&count),
                "{} was probed {count} times: the scan memoizes frequency",
                w.key
            );
            if count == 2 {
                doubled_segments.insert(w.segment);
            }
        }
        assert!(
            doubled_segments.len() <= 1,
            "items of {doubled_segments:?} were probed twice: the scan probed \
             an item more than once"
        );
    }

    /// The same claim with items of two different sizes, which is where a
    /// retention budget counted in *items* comes apart from the constraint,
    /// which is in bytes.
    ///
    /// Frequency and size are assigned on different cycles, so no frequency
    /// class has the same byte weight as its item count suggests. A budget
    /// that counts items therefore mispredicts what the spare holds --
    /// admitting more than fits, which the copy can only resolve by dropping
    /// whatever it reaches last.
    ///
    /// The retention budget is per candidate, not spread across the chain.
    ///
    /// A chain-wide budget lets one candidate spend the whole allowance:
    /// give the first segment hot items and the second cold ones, and a
    /// single threshold over their combined histogram keeps the first
    /// entirely and the second not at all. That is defensible by frequency
    /// alone, and it is incoherent with a pass that stops when its spare
    /// fills -- the threshold gets calibrated against bytes from candidates
    /// the pass will never reach, so it retains too much from the ones it
    /// does and consumes fewer of them.
    ///
    /// Measured: chain-wide calibration at four candidates gave miss 0.4859
    /// against 0.4829 for the pre-early-break code, and needed 270 passes
    /// against 119.
    ///
    /// Each candidate therefore gets its own budget, which is what cache-rs
    /// does (`to_keep = data.len() * target_ratio`, per segment).
    #[test]
    fn each_candidate_is_pruned_against_its_own_budget() {
        let layer = layer_with(
            MergeConfig::new()
                .with_min_segments(2)
                .with_target_ratio(0.5)
                .with_cost_exponent(0.0),
        );
        let hashtable = MultiChoiceHashtable::new(12);

        let written = fill_sized(&layer, &hashtable, 400, |_| 64);
        let ids = chain(&written);
        assert!(ids.len() >= 3, "chain too short: {ids:?}");
        let candidates = &ids[..2];

        // Everything in the first candidate hotter than everything in the
        // second. Under a chain-wide budget the first survives whole and
        // the second is wiped; under per-candidate budgets both lose their
        // own coldest half.
        for w in &written {
            let freq = if w.segment == candidates[0] { 8 } else { 2 };
            warm(&layer, &hashtable, &w.key, freq);
        }
        assert!(layer.evict(&hashtable), "merge eviction did not run");

        let judged = consumed_candidates(&layer, candidates);
        assert_eq!(judged.len(), 2, "both candidates must have been judged");

        let kept_in = |seg: u32| {
            written
                .iter()
                .filter(|w| w.segment == seg)
                .filter(|w| survived(&layer, &hashtable, &w.key))
                .count()
        };
        let total_in = |seg: u32| written.iter().filter(|w| w.segment == seg).count();

        let (hot_kept, hot_all) = (kept_in(candidates[0]), total_in(candidates[0]));
        let (cold_kept, cold_all) = (kept_in(candidates[1]), total_in(candidates[1]));
        assert!(
            hot_all > 0 && cold_all > 0,
            "both candidates must hold items"
        );

        assert!(
            cold_kept > 0,
            "the colder candidate lost everything ({cold_kept} of {cold_all}), \
             so the hotter one spent the whole chain's budget"
        );
        assert!(
            hot_kept < hot_all,
            "the hotter candidate kept everything ({hot_kept} of {hot_all}), \
             so it was never held to a budget of its own"
        );
    }

    /// A pass must stop consuming candidates once the spare is full.
    ///
    /// Crucible used to prune however hard was needed to force every
    /// candidate into one spare. That is the wrong side of the trade: the
    /// retention level is policy (`target_ratio`), and how many segments
    /// fit at that level is arithmetic. Compressing four segments into one
    /// means pruning to 25% whatever the policy asked for, and the items
    /// that die are the coldest -- which on this corpus are the small ones.
    ///
    /// cache-rs stops consuming when its spare fills and leaves the rest of
    /// the chain linked. This asserts the same: a candidate the pass never
    /// reached must lose nothing at all, not even its coldest items.
    #[test]
    fn a_pass_leaves_the_candidates_it_never_reached_untouched() {
        // A ratio that prunes, and frequencies that vary, so the threshold
        // lands mid-distribution and roughly half the chain survives it.
        // At ratio 1.0 the threshold is zero and a single full candidate
        // fills the spare on its own, so the pass cannot make progress and
        // falls back to whole-segment eviction -- which this test passed
        // against, for the wrong reason, until the fallback was spotted.
        let layer = layer_with(
            MergeConfig::new()
                .with_min_segments(4)
                .with_target_ratio(0.5)
                .with_cost_exponent(0.0),
        );
        let hashtable = MultiChoiceHashtable::new(12);

        let written = fill_sized(&layer, &hashtable, 400, |_| 64);
        let ids = chain(&written);
        assert!(ids.len() >= 5, "chain too short to merge four: {ids:?}");
        let candidates = &ids[..4];

        for (i, w) in written.iter().enumerate() {
            warm(&layer, &hashtable, &w.key, 1 + (i % 8) as u8);
        }
        assert!(layer.evict(&hashtable), "merge eviction did not run");

        let judged = consumed_candidates(&layer, candidates);
        assert!(
            judged.len() >= 2,
            "the pass consumed {} candidates, so it fell back to whole-segment \
             eviction rather than merging: nothing here tested the early break",
            judged.len()
        );
        assert!(
            judged.len() < candidates.len(),
            "all {} candidates fitted, so the pass never had to stop",
            candidates.len()
        );

        // Candidates the pass never reached must lose nothing -- not even
        // their coldest items, which a chain-wide prune would have taken.
        let untouched: Vec<&Written> = written
            .iter()
            .filter(|w| candidates.contains(&w.segment) && !judged.contains(&w.segment))
            .collect();
        assert!(!untouched.is_empty(), "no candidate was left unreached");
        let lost = untouched
            .iter()
            .filter(|w| !survived(&layer, &hashtable, &w.key))
            .count();
        assert_eq!(
            lost,
            0,
            "{lost} of {} items died in candidates the pass never reached",
            untouched.len()
        );
    }

    /// A merge pass must carry the frequency of what it keeps.
    ///
    /// Segcache 3.6.3 says the opposite -- "Segcache resets the frequency
    /// of retained objects during evictions, which has a similar effect as
    /// window-based frequency" -- and its own reference implementation does
    /// not do it: cache-rs relinks with `preserve_freq: true`.
    ///
    /// Resetting was implemented, measured and removed. cluster4 at 128MB
    /// with everything else held: miss 0.4846 resetting against 0.4829
    /// preserving, and 0.4844 against 0.4832 at cost_exponent 1.0 -- both
    /// directions agreeing, at roughly five times the 0.0003 noise floor.
    /// The aging the reset provides needs a window long enough for stale
    /// frequencies to ossify, and a 10M-record replay is not one, so it
    /// only discards information the ranking could have used.
    ///
    /// This test is the guard against re-deriving the paper's rule from the
    /// paper and quietly reintroducing it, which is exactly what happened
    /// once.
    #[test]
    fn a_merge_pass_carries_the_frequency_of_the_items_it_keeps() {
        let layer = layer_with(
            MergeConfig::new()
                .with_min_segments(4)
                .with_target_ratio(1.0)
                .with_cost_exponent(0.0),
        );
        let hashtable = MultiChoiceHashtable::new(12);
        let verifier = SinglePoolVerifier { pool: &layer.pool };

        let written = fill_sized(&layer, &hashtable, 220, |_| 64);
        let ids = chain(&written);
        assert!(ids.len() >= 5, "chain too short to merge four: {ids:?}");
        let candidates = &ids[..4];

        // Warm everything well clear of 1, so a survivor that was reset is
        // unmistakable.
        for w in &written {
            warm(&layer, &hashtable, &w.key, 9);
        }
        assert!(layer.evict(&hashtable), "merge eviction did not run");

        // Read survival through `get_frequency`, not `survived`. The latter
        // goes through `lookup`, which bumps the counter it is being used to
        // inspect -- a correctly reset item reads back as 2, and the test
        // measures its own probe. `get_frequency` does not match ghosts, so
        // `Some` still means the item is live.
        let mut checked = 0;
        for w in written.iter().filter(|w| candidates.contains(&w.segment)) {
            if let Some(freq) = hashtable.get_frequency(w.key.as_bytes(), &verifier) {
                assert_eq!(
                    freq, 9,
                    "{} survived the merge carrying frequency 9 and must \
                     still hold it; a reset would show as 1",
                    w.key
                );
                checked += 1;
            }
        }
        eprintln!(
            "DEBUG checked={checked} candidates={candidates:?} written={}",
            written.len()
        );
        assert!(checked > 0, "a ratio of 1.0 must retain something to check");
    }

    /// Pinned to `cost_exponent: 0.0` deliberately. The subject here is the
    /// budget's *currency* -- bytes against items -- and the assertion that
    /// exposes a miscounted budget is that the retained set stays a clean
    /// frequency cut. Size-aware ranking breaks that property on purpose: at
    /// the default exponent a small item at frequency 2 legitimately
    /// outranks a large one at frequency 8, so the cut is by rank and not by
    /// frequency. Holding the exponent at zero keeps this test measuring the
    /// budget rather than the ranking. The frequency-cut property is
    /// therefore *not* an invariant of merge at the default settings.
    #[test]
    fn a_budget_counted_in_items_cannot_hold_with_items_of_mixed_size() {
        let layer = layer_with(
            MergeConfig::new()
                .with_min_segments(4)
                .with_target_ratio(0.3)
                .with_cost_exponent(0.0),
        );
        let hashtable = MultiChoiceHashtable::new(12);

        // 32-byte and 128-byte items alternating on a 3-cycle against an
        // 8-cycle of frequencies: 24 items per repeat, no class uniform.
        let value_len = |i: usize| if i.is_multiple_of(3) { 112 } else { 16 };
        let written = fill_sized(&layer, &hashtable, 220, value_len);
        let ids = chain(&written);
        assert!(ids.len() >= 5, "chain too short to merge four: {ids:?}");
        let candidates = &ids[..4];

        let mut freq_of: HashMap<&str, u8> = HashMap::new();
        for (i, w) in written.iter().enumerate() {
            let freq = 1 + (i % 8) as u8;
            warm(&layer, &hashtable, &w.key, freq);
            freq_of.insert(w.key.as_str(), freq);
        }

        assert!(layer.evict(&hashtable), "merge eviction did not run");

        // Per candidate, not across the chain: each is pruned against its
        // own budget, so comparing frequencies between segments tests the
        // budgeting rather than the ordering.
        let judged = consumed_candidates(&layer, candidates);
        assert_frequency_cut_within_each_candidate(&layer, &hashtable, &written, &judged, &freq_of);
    }

    /// A hot candidate late in the chain must not be penalised for being
    /// late.
    ///
    /// This asserted something stronger and now false: that no hot item
    /// dies while any cold one lives. Each candidate is pruned against its
    /// own budget, so an all-cold segment keeps its own top slice rather
    /// than losing everything to a hotter neighbour -- the two are never
    /// compared, by design. Ordering inside a segment is checked by
    /// `assert_frequency_cut_within_each_candidate`.
    ///
    /// What still has to hold is that position confers no disadvantage: a
    /// segment of hot items at the chain's end must retain at least as
    /// large a share of itself as the cold segments ahead of it do. It is
    /// also the least likely to be reached at all, since a pass consumes a
    /// prefix -- and an unreached candidate keeps everything.
    #[test]
    fn a_hot_candidate_at_the_end_of_the_chain_is_not_penalised_for_position() {
        let layer = layer_with(
            MergeConfig::new()
                .with_min_segments(4)
                .with_target_ratio(0.5)
                .with_cost_exponent(0.0),
        );
        let hashtable = MultiChoiceHashtable::new(12);

        let written = fill(&layer, &hashtable, 7 * (SEGMENT_SIZE / ITEM_BYTES));
        let ids = chain(&written);
        assert!(ids.len() >= 5, "chain too short to merge four: {ids:?}");
        let candidates = &ids[..4];
        let last = candidates[3];

        for w in &written {
            let freq = if w.segment == last { 5 } else { 1 };
            warm(&layer, &hashtable, &w.key, freq);
        }
        assert!(layer.evict(&hashtable), "merge eviction did not run");

        let rate = |seg: u32| -> Option<f64> {
            let all: Vec<&Written> = written.iter().filter(|w| w.segment == seg).collect();
            if all.is_empty() {
                return None;
            }
            let kept = all
                .iter()
                .filter(|w| survived(&layer, &hashtable, &w.key))
                .count();
            Some(kept as f64 / all.len() as f64)
        };

        let hot_rate = rate(last).expect("the last candidate must hold items");
        for &seg in &candidates[..3] {
            if let Some(cold_rate) = rate(seg) {
                assert!(
                    hot_rate + 1e-9 >= cold_rate,
                    "the hot candidate at the chain's end retained {hot_rate:.3} \
                     of itself while the cold candidate {seg} ahead of it \
                     retained {cold_rate:.3}: position is deciding, not frequency"
                );
            }
        }
    }

    /// After a pass commits, the next one must not be handed the segment it
    /// just wrote.
    ///
    /// Asserted on the candidate list rather than on the cursor field,
    /// because the cursor is a mechanism and the candidate list is the
    /// behaviour: a future implementation that skips the fresh segment some
    /// other way should still pass this.
    ///
    /// Without it the frequency test only ever runs on the oldest region of
    /// a chain, which is evicting oldest-first with extra copying -- on a
    /// trace with no reuse it measures identically to
    /// [`EvictionStrategy::Fifo`], to four decimals on both miss ratios.
    #[test]
    fn a_merge_pass_does_not_re_offer_the_segment_the_last_one_wrote() {
        const TTL: Duration = Duration::from_secs(3600);

        let layer = layer_with(MergeConfig::default());
        let hashtable = MultiChoiceHashtable::new(12);

        let written = fill(&layer, &hashtable, 5 * (SEGMENT_SIZE / ITEM_BYTES));
        assert!(
            chain(&written).len() >= 4,
            "chain too short for a second pass to have anywhere else to go: {:?}",
            chain(&written)
        );

        assert!(layer.evict(&hashtable), "merge pass did not run");

        let idx = layer.buckets.get_bucket_index(TTL);
        let bucket = layer.buckets.get_bucket(TTL);
        let head = bucket.head().expect("bucket emptied");
        let next = layer.buckets.select_merge_candidates(idx, 2, &layer.pool);

        assert!(!next.is_empty(), "no candidates for the second pass");
        assert_ne!(
            next[0], head,
            "the freshly written head was offered straight back"
        );
    }

    /// CLOCK is `{min_segments: 1, target_ratio: 1.0, initial_threshold: 1}`.
    ///
    /// One candidate into one spare always fits, so the capacity-derived
    /// threshold is 0; `target_ratio: 1.0` caps nothing; and the floor is 1.
    /// The effective threshold must therefore stay exactly 1 -- prune what was
    /// never read since admission, keep everything else.
    #[test]
    fn clock_parameters_prune_exactly_the_items_untouched_since_admission() {
        let layer = layer_with(MergeConfig::CLOCK);
        let hashtable = MultiChoiceHashtable::new(12);

        let written = fill(&layer, &hashtable, 3 * (SEGMENT_SIZE / ITEM_BYTES));
        let ids = chain(&written);
        assert!(ids.len() >= 2, "chain too short to merge one: {ids:?}");
        let head = ids[0];

        let mut touched: Vec<&str> = Vec::new();
        let mut untouched: Vec<&str> = Vec::new();
        for (i, w) in written.iter().enumerate() {
            if w.segment != head {
                continue;
            }
            if i % 3 == 0 {
                warm(&layer, &hashtable, &w.key, 2);
                touched.push(w.key.as_str());
            } else {
                untouched.push(w.key.as_str());
            }
        }
        assert!(!touched.is_empty() && !untouched.is_empty());

        assert!(layer.evict(&hashtable), "clock eviction did not run");

        let lost = touched
            .iter()
            .filter(|k| !survived(&layer, &hashtable, k))
            .count();
        let kept = untouched
            .iter()
            .filter(|k| survived(&layer, &hashtable, k))
            .count();
        assert_eq!(
            (lost, kept),
            (0, 0),
            "CLOCK must prune at exactly the insert baseline: {lost} of {} \
             items read since admission were dropped, and {kept} of {} never \
             read survived",
            touched.len(),
            untouched.len(),
        );
    }

    /// `target_ratio` is a policy cap layered on the capacity bound, not a
    /// replacement for it: it must still prune further than capacity alone
    /// requires.
    ///
    /// One candidate always fits one spare -- a segment's live bytes cannot
    /// exceed its own capacity -- so the capacity bound asks for nothing here
    /// and everything would survive on its own account. Four equal-sized
    /// frequency classes and a ratio of 0.3 leave room for the hottest class
    /// and a sliver of the next.
    #[test]
    fn target_ratio_prunes_further_than_the_capacity_bound_requires() {
        let layer = layer_with(
            MergeConfig::new()
                .with_min_segments(1)
                .with_target_ratio(0.3),
        );
        let hashtable = MultiChoiceHashtable::new(12);

        let written = fill(&layer, &hashtable, 3 * (SEGMENT_SIZE / ITEM_BYTES));
        let ids = chain(&written);
        assert!(ids.len() >= 2, "chain too short to merge one: {ids:?}");
        let head = ids[0];

        let mut freq_of: HashMap<&str, u8> = HashMap::new();
        let mut in_head: Vec<&Written> = Vec::new();
        for w in written.iter().filter(|w| w.segment == head) {
            in_head.push(w);
        }
        for (j, w) in in_head.iter().enumerate() {
            let freq = 1 + (j % 4) as u8;
            warm(&layer, &hashtable, &w.key, freq);
            freq_of.insert(w.key.as_str(), freq);
        }

        assert!(layer.evict(&hashtable), "merge eviction did not run");

        let mut kept: Vec<u8> = Vec::new();
        let mut dropped: Vec<u8> = Vec::new();
        for w in &in_head {
            let freq = freq_of[w.key.as_str()];
            if survived(&layer, &hashtable, &w.key) {
                kept.push(freq);
            } else {
                dropped.push(freq);
            }
        }

        // Capacity alone would have kept every one of these, so anything
        // pruned here is the policy cap doing work.
        assert!(
            !dropped.is_empty(),
            "the pass kept the whole candidate: `target_ratio` is being \
             ignored once the capacity bound is satisfied"
        );
        // The coldest class is a quarter of the bytes and the budget is
        // three tenths, so no frequency-1 item can be reached -- the cap has
        // to bite before the scan ever gets there.
        assert_eq!(
            dropped.iter().filter(|&&f| f == 1).count(),
            in_head
                .iter()
                .filter(|w| freq_of[w.key.as_str()] == 1)
                .count(),
            "frequency-1 items survived a 0.3 retention target; kept {:?}, \
             dropped {:?}",
            class_counts(&kept),
            class_counts(&dropped),
        );

        // What survives is still a frequency cut, and it is inside the
        // budget: at most three tenths of the bytes, which with equal-sized
        // items is at most three tenths of the count.
        let coldest_kept = *kept.iter().min().expect("kept is non-empty");
        let hottest_dropped = *dropped.iter().max().expect("dropped is non-empty");
        assert!(
            hottest_dropped <= coldest_kept && split_classes(&kept, &dropped) <= 1,
            "retention under the policy cap is not a frequency cut: kept {:?}, \
             dropped {:?}",
            class_counts(&kept),
            class_counts(&dropped),
        );
        assert!(
            kept.len() as f64 <= 0.3 * in_head.len() as f64,
            "the pass kept {} of {} items, over its 0.3 retention target",
            kept.len(),
            in_head.len(),
        );
    }

    /// The issue in one test (#155): reclaiming dead bytes must not cost
    /// live items.
    ///
    /// Four candidate segments are four fifths dead, so everything still
    /// live in them fits inside the single spare with room to spare. There
    /// is therefore no capacity reason to discard anything: the pass can
    /// free four segments and give one back holding every live item. Under
    /// the old `target_ratio` default of 0.5 the policy cap halved the
    /// budget anyway and threw away the colder half of the live set, which
    /// is the only reason a compaction ever lost data.
    ///
    /// The config below takes `MergeConfig`'s default ratio on purpose --
    /// that default is what this test is about.
    #[test]
    fn a_fragmented_chain_whose_live_set_fits_the_spare_keeps_every_live_item() {
        // Explicit rather than inherited: this test is about compaction,
        // which is what target_ratio 1.0 expresses. The default is 0.5
        // (see #155) and the claim here must not move when it changes.
        let layer = layer_with(
            MergeConfig::new()
                .with_min_segments(4)
                .with_target_ratio(1.0),
        );
        let hashtable = MultiChoiceHashtable::new(12);
        let verifier = SinglePoolVerifier { pool: &layer.pool };

        let per_segment = SEGMENT_SIZE / ITEM_BYTES;
        let written = fill(&layer, &hashtable, 7 * per_segment);
        let ids = chain(&written);
        assert!(ids.len() >= 5, "chain too short to merge four: {ids:?}");
        let candidates = &ids[..4];

        // Keep one item in five and delete the rest, so the chain is mostly
        // dead bytes. Two frequency classes among the survivors, so a budget
        // that cannot hold them both has to drop one of them entirely and
        // the loss is unmistakable.
        let mut live: Vec<(&str, u8)> = Vec::new();
        for (i, w) in written
            .iter()
            .filter(|w| candidates.contains(&w.segment))
            .enumerate()
        {
            if i % 5 == 0 {
                let freq = 1 + (live.len() % 2) as u8;
                warm(&layer, &hashtable, &w.key, freq);
                live.push((w.key.as_str(), freq));
            } else {
                let (location, _) = hashtable
                    .lookup(w.key.as_bytes(), &verifier)
                    .expect("written item");
                layer.mark_deleted(ItemLocation::from_location(location));
                hashtable.remove(w.key.as_bytes(), location);
            }
        }

        let live_bytes = live.len() * ITEM_BYTES;
        assert!(
            live_bytes <= SEGMENT_SIZE,
            "the live set ({live_bytes} bytes) must fit one spare \
             ({SEGMENT_SIZE} bytes) or the premise of this test is gone"
        );
        assert!(
            live.iter().any(|&(_, f)| f == 1) && live.iter().any(|&(_, f)| f == 2),
            "both frequency classes must be populated"
        );

        let free_before = layer.free_segment_count();
        assert!(layer.evict(&hashtable), "merge eviction did not run");

        let lost: Vec<(&str, u8)> = live
            .iter()
            .copied()
            .filter(|&(k, _)| !survived(&layer, &hashtable, k))
            .collect();
        assert!(
            lost.is_empty(),
            "{} of {} live items were discarded by a pass that had room for \
             all of them: {:?}. Reclaiming dead bytes must not cost live \
             data (#155)",
            lost.len(),
            live.len(),
            class_counts(&lost.iter().map(|&(_, f)| f).collect::<Vec<u8>>()),
        );

        // And the dead bytes really were reclaimed: four candidates went
        // back to the pool and one spare came out of it.
        let free_after = layer.free_segment_count();
        assert!(
            free_after > free_before,
            "no segment was reclaimed: free went {free_before} -> {free_after}"
        );

        // The spare holds the live set and nothing else.
        let (location, _) = hashtable
            .lookup(live[0].0.as_bytes(), &verifier)
            .expect("a survivor");
        let spare_id = ItemLocation::from_location(location).segment_id(layer.pool.layout());
        let spare = layer.pool.get(spare_id).expect("spare segment");
        assert_eq!(
            spare.write_offset() as usize,
            live_bytes,
            "the compacted segment holds {} bytes, not the {live_bytes} the \
             live set weighs",
            spare.write_offset(),
        );
    }

    /// A chain that overflows the spare must consume less, never overfill.
    ///
    /// This asserted the opposite until the early break landed: that the
    /// pass prunes to whatever the spare holds, forcing every candidate in.
    /// It no longer does -- `target_ratio` sets the retention level and the
    /// pass takes whole candidates while they fit -- so the old claim is
    /// not a weaker version of the new behaviour, it is the behaviour that
    /// was removed.
    ///
    /// What the old capacity bound was protecting is still worth holding,
    /// and that is what this checks now: nothing above the threshold is
    /// ever lost. An overfilled spare shows up as `append_item` refusing
    /// items and the pass dropping whichever it happened to reach last --
    /// including its hottest, which is how the bug this replaced was
    /// found. The straddle is the path that can overfill, because it spends
    /// policy leftover that the consumed-prefix arithmetic has not
    /// accounted for.
    #[test]
    fn a_chain_that_overflows_the_spare_consumes_less_rather_than_overfilling() {
        let layer = layer_with(
            MergeConfig::new()
                .with_min_segments(4)
                .with_target_ratio(0.5)
                .with_cost_exponent(0.0),
        );
        let hashtable = MultiChoiceHashtable::new(12);

        let written = fill_sized(&layer, &hashtable, 400, |_| 64);
        let ids = chain(&written);
        assert!(ids.len() >= 5, "chain too short to merge four: {ids:?}");
        let candidates = &ids[..4];

        let mut freq_of: HashMap<&str, u8> = HashMap::new();
        for (i, w) in written.iter().enumerate() {
            let freq = 1 + (i % 8) as u8;
            warm(&layer, &hashtable, &w.key, freq);
            freq_of.insert(w.key.as_str(), freq);
        }
        assert!(layer.evict(&hashtable), "merge eviction did not run");

        let judged = consumed_candidates(&layer, candidates);
        assert!(
            (2..candidates.len()).contains(&judged.len()),
            "the pass consumed {} of {} candidates; it either fell back or \
             took everything, and neither exercises the spare bound",
            judged.len(),
            candidates.len()
        );

        // Retention inside the judged set must follow frequency. An
        // overfilled spare breaks that signature rather than any count:
        // `append_item` starts refusing, and what it refuses is whatever
        // was scanned last, hot or not.
        // Per candidate, not across the chain: each is pruned against its
        // own budget, so comparing frequencies between segments tests the
        // budgeting rather than the ordering.
        assert_frequency_cut_within_each_candidate(&layer, &hashtable, &written, &judged, &freq_of);
    }
}

/// Direct tests for the threshold choice, which the end-to-end merge tests
/// can only observe through a whole eviction pass.
#[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
mod threshold_choice {
    use super::{retention_rank, threshold_for_budget};

    fn histogram(classes: &[(u8, u64)]) -> [u64; 256] {
        let mut out = [0u64; 256];
        for &(freq, bytes) in classes {
            out[freq as usize] = bytes;
        }
        out
    }

    #[test]
    fn a_budget_that_holds_everything_prunes_only_the_unindexed() {
        let hist = histogram(&[(0, 500), (1, 100), (4, 200)]);
        // Frequency 0 is excluded by the `freq > threshold` rule itself, so
        // the budget only has to cover the 300 bytes that are still indexed.
        assert_eq!(threshold_for_budget(&hist, 300), (0, 300));
    }

    /// The control arm has to be exact, not merely similar.
    ///
    /// `cost_exponent: 0.0` is how the pre-GDSF behaviour is reproduced for
    /// an A/B, so it must return the raw frequency for every input rather
    /// than something that rounds to it -- asserted with `assert_eq`, not a
    /// tolerance, because a rank is a class index and being one class out
    /// moves an item across the prune threshold.
    ///
    /// Removing the `exponent == 0.0` early return does not break this, and
    /// should not: `powf(0.0)` is exactly 1.0, so both routes agree. The
    /// property is what is pinned here, not the branch that implements it.
    #[test]
    fn a_zero_cost_exponent_ranks_by_raw_frequency_exactly() {
        for &freq in &[0u8, 1, 2, 17, 128, 255] {
            for &stride in &[8u32, 64, 1024, 1 << 20] {
                for &mean in &[8.0f64, 512.0, 1.0e6] {
                    assert_eq!(
                        retention_rank(freq, stride, mean, 0.0),
                        freq,
                        "freq {freq} stride {stride} mean {mean} must rank as itself"
                    );
                }
            }
        }
    }

    /// At exponent 1 the ranking must invert a raw-frequency comparison.
    ///
    /// This is the whole point of the knob, so the case is chosen to be one
    /// where the two disagree: a small item that is *less* frequently used
    /// than a large one still outranks it, because it costs a fraction as
    /// much to keep. A version that weighted in the wrong direction, or that
    /// weighted too weakly to cross the boundary, ranks them the other way.
    #[test]
    fn a_unit_cost_exponent_ranks_a_cheap_warm_item_above_a_costly_hot_one() {
        let mean = 512.0;
        // 8x smaller than the mean, referenced 4 times.
        let small = retention_rank(4, 64, mean, 1.0);
        // 8x larger than the mean, referenced 16 times -- four times as
        // popular, sixty-four times as expensive to hold.
        let large = retention_rank(16, 4096, mean, 1.0);
        assert!(
            small > large,
            "frequency-over-size must prefer the small item: {small} against {large}"
        );
        // And the size-blind ranking disagrees, which is what makes this a
        // test of the weighting rather than of the fixture.
        assert!(
            retention_rank(4, 64, mean, 0.0) < retention_rank(16, 4096, mean, 0.0),
            "raw frequency must rank these the other way round"
        );
    }

    /// A live item must never be ranked into class 0.
    ///
    /// Class 0 means "the hashtable no longer knows about this item". The
    /// prune threshold and the straddle rule both depend on that, so a huge
    /// cold item whose weighted rank rounds below 1 has to be floored rather
    /// than filed with the dead.
    #[test]
    fn a_live_item_is_never_ranked_into_the_dead_class() {
        // A megabyte item against an 8-byte mean: the multiplier is ~7.6e-6.
        assert_eq!(retention_rank(1, 1 << 20, 8.0, 1.0), 1);
        assert_eq!(retention_rank(255, 1 << 20, 8.0, 1.0), 1);
        // Frequency 0 *is* the dead class and must stay there.
        assert_eq!(retention_rank(0, 8, 4096.0, 1.0), 0);
    }

    /// Degenerate inputs fall back to the raw frequency rather than to zero.
    ///
    /// An empty scan gives a mean of 0.0, which would make the multiplier
    /// infinite; a zero stride would divide by zero. Neither can be ranked
    /// meaningfully, and returning 0 would file live items with the dead.
    #[test]
    fn a_degenerate_mean_or_stride_falls_back_to_frequency() {
        assert_eq!(retention_rank(7, 64, 0.0, 1.0), 7);
        assert_eq!(retention_rank(7, 0, 512.0, 1.0), 7);
        assert_eq!(retention_rank(7, 64, f64::NAN, 1.0), 7);
    }

    #[test]
    fn a_budget_too_small_for_the_hottest_class_retains_nothing() {
        let hist = histogram(&[(1, 100), (9, 200)]);
        // The threshold names the class that did not fit, and no whole class
        // is retained. Nothing has a frequency above 9, so on its own this
        // keeps nothing -- what the spare's leftover room then goes to is
        // class 9, the straddling class.
        assert_eq!(threshold_for_budget(&hist, 199), (9, 0));
    }

    #[test]
    fn the_cut_falls_at_the_first_class_that_does_not_fit_whole() {
        let hist = histogram(&[(1, 400), (2, 300), (3, 200), (4, 100)]);
        // 100 + 200 fits in 350; adding 300 does not.
        assert_eq!(threshold_for_budget(&hist, 350), (2, 300));
    }

    #[test]
    fn empty_classes_between_populated_ones_cost_nothing() {
        let hist = histogram(&[(1, 400), (200, 100)]);
        // The walk must pass over classes 255..201 and stop at 1, not give up
        // at the first empty class it meets.
        assert_eq!(threshold_for_budget(&hist, 150), (1, 100));
    }

    #[test]
    fn bytes_decide_the_cut_rather_than_item_counts() {
        // Class 3 has the most items but the fewest bytes; class 2 is one
        // large item. A count-based rule would keep class 3 and stop, a
        // byte-based one keeps both.
        let hist = histogram(&[(2, 100), (3, 60)]);
        assert_eq!(threshold_for_budget(&hist, 160), (0, 160));
        // And a budget that admits the small class but not the large one
        // must stop at the large one.
        assert_eq!(threshold_for_budget(&hist, 100), (2, 60));
    }
}

/// Which segment each eviction strategy takes, and why they are four rules
/// rather than one.
///
/// Before #156 `Fifo`, `Random` and `Cte` were three names for
/// `evict_randomfifo`: the config layer kept them apart, the eviction path
/// never looked. A sweep measured them byte-identical -- same miss ratio,
/// same resident count, same eviction count -- at every heap size. These
/// tests pin each rule to a state where the rules must disagree.
#[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
mod eviction_strategy_selection {
    use super::*;
    use crate::config::EvictionStrategy;
    use crate::hashtable_impl::MultiChoiceHashtable;
    use std::collections::BTreeSet;

    const SEGMENT_SIZE: usize = 1024;
    const SEGMENTS: usize = 32;

    /// Two TTLs far enough apart to land in different buckets with different
    /// bucket TTLs, so a segment's chain also fixes its `expire_at`.
    const LONG_TTL: u64 = 10_000;
    const SHORT_TTL: u64 = 10;

    /// Four TTLs in four buckets, for the tests that want several chains.
    ///
    /// Every test here holds a [`TestClock`] for its whole body, because
    /// every eviction entry point expires before it selects, and ten seconds
    /// is short enough to lapse mid-test on the real clock: under Miri these
    /// tests take a minute or two, and the TTL-10 segments were taken ahead
    /// of FIFO order partway through, at a point that moved with wall time.
    /// The helpers take no clock of their own -- the override is one
    /// thread-local, and an inner clock dropping would unfreeze the outer.
    ///
    /// [`TestClock`]: crate::clock::TestClock
    const TTLS: [u64; 4] = [10, 100, 1000, 10_000];

    fn layer_with(strategy: EvictionStrategy) -> TtlLayer {
        layer_seeded(strategy, crate::config::DEFAULT_EVICTION_SEED)
    }

    fn layer_seeded(strategy: EvictionStrategy, seed: u64) -> TtlLayer {
        TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(SEGMENT_SIZE)
            .heap_size(SEGMENTS * SEGMENT_SIZE)
            .config(
                LayerConfig::new()
                    .with_ghosts(false)
                    .with_eviction_strategy(strategy)
                    .with_eviction_seed(seed),
            )
            .spare_capacity(0)
            .build()
            .expect("failed to build layer")
    }

    /// Write `count` equal-sized items at `ttl`. Eight fit in a segment, so
    /// the counts below translate directly into chain lengths.
    fn write_n(
        layer: &TtlLayer,
        hashtable: &MultiChoiceHashtable,
        prefix: char,
        ttl: u64,
        count: usize,
    ) {
        let value = vec![b'v'; 100];
        for i in 0..count {
            let key = format!("{prefix}{i:06}");
            let verifier = SinglePoolVerifier { pool: &layer.pool };
            let loc = layer
                .write_item(key.as_bytes(), &value, b"", Duration::from_secs(ttl))
                .expect("write");
            let _ = hashtable
                .insert(key.as_bytes(), loc.to_location(), &verifier)
                .expect("insert");
        }
    }

    /// The segment ids in one bucket's chain, head (oldest) first.
    fn chain_of(layer: &TtlLayer, ttl: u64) -> Vec<u32> {
        let bucket = layer.buckets.get_bucket(Duration::from_secs(ttl));
        let mut out = Vec::new();
        let mut cur = bucket.head();
        while let Some(id) = cur {
            out.push(id);
            cur = layer.pool.get(id).and_then(|s| s.next());
        }
        out
    }

    /// Every chain head in the layer -- the only segments a head-based rule
    /// can name.
    fn heads(layer: &TtlLayer) -> BTreeSet<u32> {
        layer.buckets.iter().filter_map(|b| b.head()).collect()
    }

    /// Two chains whose age order and expiry order disagree: the long-TTL
    /// bucket is written first, so it holds the layer's oldest segments, and
    /// the short-TTL bucket is written after, so its segments expire first.
    ///
    /// Returns `(long_chain, short_chain)`, each head first. The last entry
    /// of each is the Live write segment and is not evictable.
    fn two_bucket_state(
        layer: &TtlLayer,
        hashtable: &MultiChoiceHashtable,
        long_items: usize,
        short_items: usize,
    ) -> (Vec<u32>, Vec<u32>) {
        write_n(layer, hashtable, 'L', LONG_TTL, long_items);
        write_n(layer, hashtable, 'S', SHORT_TTL, short_items);
        (chain_of(layer, LONG_TTL), chain_of(layer, SHORT_TTL))
    }

    /// Write `per_ttl` items into each of the four TTL buckets, **longest TTL
    /// first**.
    ///
    /// The order is load-bearing. Written shortest-first, the oldest segments
    /// would also be the soonest-expiring ones and FIFO and CTE would agree
    /// on every victim -- truthfully, but the agreement would say nothing
    /// about whether they are the same rule. Reversed, age order and expiry
    /// order are opposites and the two rules drain the layer from opposite
    /// ends.
    fn fill_four(layer: &TtlLayer, hashtable: &MultiChoiceHashtable, per_ttl: usize) {
        for (t, ttl) in TTLS.iter().rev().enumerate() {
            let prefix = (b'a' + t as u8) as char;
            write_n(layer, hashtable, prefix, *ttl, per_ttl);
        }
    }

    /// Every segment the pool has handed out and not taken back.
    fn occupied(layer: &TtlLayer) -> BTreeSet<u32> {
        (0..layer.pool.segment_count() as u32)
            .filter(|&id| layer.pool.get(id).is_some_and(|s| s.state() != State::Free))
            .collect()
    }

    /// The one segment `before` holds that `after` does not.
    fn sole_difference(before: &BTreeSet<u32>, after: &BTreeSet<u32>) -> u32 {
        let mut gone = before.difference(after);
        let id = *gone
            .next()
            .expect("an eviction must free exactly one segment");
        assert!(
            gone.next().is_none(),
            "an eviction must free exactly one segment"
        );
        id
    }

    /// One eviction, driven through one of the layer's four entry points.
    type EvictOnce = dyn Fn(&TtlLayer, &MultiChoiceHashtable) -> bool;

    /// The segments `count` evictions took, in order.
    fn victims(layer: &TtlLayer, hashtable: &MultiChoiceHashtable, count: usize) -> Vec<u32> {
        victims_via(layer, hashtable, count, &|l, h| l.evict(h))
    }

    /// [`victims`], driven through a chosen entry point.
    fn victims_via(
        layer: &TtlLayer,
        hashtable: &MultiChoiceHashtable,
        count: usize,
        evict_once: &EvictOnce,
    ) -> Vec<u32> {
        let mut out = Vec::with_capacity(count);
        for n in 0..count {
            let before = occupied(layer);
            assert!(evict_once(layer, hashtable), "eviction {n} found no victim");
            let after = occupied(layer);
            out.push(sole_difference(&before, &after));
        }
        out
    }

    /// The whole eviction sequence a strategy produces from an identical
    /// starting state.
    fn sequence(strategy: EvictionStrategy, count: usize) -> Vec<u32> {
        sequence_seeded(strategy, crate::config::DEFAULT_EVICTION_SEED, count)
    }

    fn sequence_seeded(strategy: EvictionStrategy, seed: u64, count: usize) -> Vec<u32> {
        sequence_via(strategy, seed, count, &|l, h| l.evict(h))
    }

    fn sequence_via(
        strategy: EvictionStrategy,
        seed: u64,
        count: usize,
        evict_once: &EvictOnce,
    ) -> Vec<u32> {
        let layer = layer_seeded(strategy, seed);
        let hashtable = MultiChoiceHashtable::new(12);
        fill_four(&layer, &hashtable, 56);
        victims_via(&layer, &hashtable, count, evict_once)
    }

    /// **The bug, stated directly.**
    ///
    /// Three policy names, one code path. Given the same starting state the
    /// four rules must not produce the same sequence of victims -- that
    /// identity is exactly what the leaderboard sweep measured.
    #[test]
    fn the_segment_policies_no_longer_evict_the_same_segments() {
        let _clock = crate::clock::TestClock::start();
        let fifo = sequence(EvictionStrategy::Fifo, 12);
        let cte = sequence(EvictionStrategy::Cte, 12);
        let random = sequence(EvictionStrategy::Random, 12);
        let random_fifo = sequence(EvictionStrategy::RandomFifo, 12);

        for (a, an, b, bn) in [
            (&fifo, "fifo", &cte, "cte"),
            (&fifo, "fifo", &random, "random"),
            (&fifo, "fifo", &random_fifo, "randomfifo"),
            (&cte, "cte", &random, "random"),
            (&cte, "cte", &random_fifo, "randomfifo"),
            (&random, "random", &random_fifo, "randomfifo"),
        ] {
            assert_ne!(
                a, b,
                "{an} and {bn} evicted the same segments in the same order: \
                 they are still one rule wearing two names"
            );
        }
    }

    /// The single-decision form of the same claim: one state, three rules,
    /// three answers -- and `Random` can name a segment no head-based rule
    /// can reach at all.
    #[test]
    fn fifo_cte_and_random_choose_different_victims_from_one_state() {
        let _clock = crate::clock::TestClock::start();
        let layer = layer_with(EvictionStrategy::RandomFifo);
        let hashtable = MultiChoiceHashtable::new(12);
        let (long, short) = two_bucket_state(&layer, &hashtable, 17, 9);
        assert_eq!(
            long.len(),
            3,
            "the long chain must be [sealed, sealed, live]"
        );
        assert_eq!(short.len(), 2, "the short chain must be [sealed, live]");
        let (oldest, middle, soonest) = (long[0], long[1], short[0]);

        let fifo = layer.pick_fifo().expect("fifo found no victim");
        let cte = layer.pick_cte().expect("cte found no victim");

        assert_eq!(
            fifo, oldest,
            "Fifo must take the oldest segment in the layer"
        );
        assert_eq!(
            cte, soonest,
            "Cte must take the segment whose items expire soonest"
        );
        assert_ne!(fifo, cte, "Fifo and Cte cannot both be right here");

        // Sweeping the draw space says what each randomised rule *can*
        // reach, rather than sampling it once.
        let uniform: BTreeSet<u32> = (0..64).filter_map(|d| layer.pick_uniform(d)).collect();
        let random_fifo: BTreeSet<u32> = (0..64).filter_map(|d| layer.pick_randomfifo(d)).collect();

        assert_eq!(
            uniform,
            BTreeSet::from([oldest, middle, soonest]),
            "Random must be able to reach every evictable segment, including \
             {middle}, which sits in the middle of a chain"
        );
        assert_eq!(
            random_fifo,
            BTreeSet::from([oldest, soonest]),
            "RandomFifo only ever takes a chain head"
        );
        assert!(
            !random_fifo.contains(&middle),
            "RandomFifo reached a mid-chain segment, which is Random's job"
        );
    }

    /// CTE means closest to expiration, so the victim is the minimum
    /// `expire_at` -- wherever it sits in a chain.
    #[test]
    fn cte_evicts_the_soonest_expiring_segment_not_a_chain_head() {
        let _clock = crate::clock::TestClock::start();
        let layer = layer_with(EvictionStrategy::Cte);
        let hashtable = MultiChoiceHashtable::new(12);
        let (long, short) = two_bucket_state(&layer, &hashtable, 17, 9);
        let (head, middle, other) = (long[0], long[1], short[0]);

        // Put the earliest expiry on the mid-chain segment: no head-based
        // rule can name it, and the maximum is a different segment again.
        let now = TtlLayer::now_secs();
        layer.pool.get(head).unwrap().set_expire_at(now + 4000);
        layer.pool.get(middle).unwrap().set_expire_at(now + 1000);
        layer.pool.get(other).unwrap().set_expire_at(now + 2000);

        assert_eq!(
            layer.pick_cte(),
            Some(middle),
            "Cte took something other than the minimum expire_at"
        );
    }

    /// `expire_at == 0` is "no segment-level expiry", not "expires at the
    /// epoch": a segment that never expires is never the closest to it.
    #[test]
    fn a_segment_with_no_expiry_is_never_the_closest_to_expiring() {
        let _clock = crate::clock::TestClock::start();
        let layer = layer_with(EvictionStrategy::Cte);
        let hashtable = MultiChoiceHashtable::new(12);
        let (long, short) = two_bucket_state(&layer, &hashtable, 17, 9);
        let (head, middle, other) = (long[0], long[1], short[0]);

        let now = TtlLayer::now_secs();
        layer.pool.get(head).unwrap().set_expire_at(0);
        layer.pool.get(middle).unwrap().set_expire_at(now + 5000);
        layer.pool.get(other).unwrap().set_expire_at(now + 9000);

        assert_eq!(
            layer.pick_cte(),
            Some(middle),
            "a segment with no expiry was treated as expiring first"
        );
    }

    /// FIFO is the oldest segment in the layer. RandomFifo is the oldest
    /// segment of a randomly chosen bucket. Stack the short bucket with most
    /// of the segments and the two rules part company: the random draw goes
    /// to the short bucket most of the time, FIFO never does.
    #[test]
    fn fifo_evicts_the_oldest_segment_in_the_layer_not_a_random_buckets_head() {
        let _clock = crate::clock::TestClock::start();
        let layer = layer_with(EvictionStrategy::Fifo);
        let hashtable = MultiChoiceHashtable::new(12);
        let (long, short) = two_bucket_state(&layer, &hashtable, 17, 81);
        assert!(short.len() > long.len(), "the short chain must dominate");

        assert_eq!(
            layer.pick_fifo(),
            Some(long[0]),
            "Fifo must take the layer's oldest segment, which is the head of \
             the chain that was written first"
        );

        let random_fifo: BTreeSet<u32> = (0..64).filter_map(|d| layer.pick_randomfifo(d)).collect();
        assert!(
            random_fifo.contains(&short[0]),
            "RandomFifo must be able to reach the busier bucket's head"
        );
        assert!(
            random_fifo.len() > 1,
            "RandomFifo must not be pinned to one bucket, or this comparison \
             says nothing"
        );
    }

    /// Age is the order segments entered service, so evicting the oldest
    /// repeatedly walks the chain that was written first, oldest out.
    #[test]
    fn fifo_takes_the_next_oldest_segment_on_each_pass() {
        let _clock = crate::clock::TestClock::start();
        let layer = layer_with(EvictionStrategy::Fifo);
        let hashtable = MultiChoiceHashtable::new(12);
        let (long, short) = two_bucket_state(&layer, &hashtable, 33, 17);

        // Sealed segments of the long chain, oldest first, then the short
        // chain's -- exactly the order Fifo must produce.
        let mut expected: Vec<u32> = long[..long.len() - 1].to_vec();
        expected.extend_from_slice(&short[..short.len() - 1]);

        assert_eq!(
            victims(&layer, &hashtable, expected.len()),
            expected,
            "Fifo did not drain the layer oldest-first"
        );
    }

    /// A chain is written oldest-first, so the tickets along it must
    /// increase. If reservation stopped stamping them they would all read
    /// zero and every age comparison would silently become "whichever the
    /// scan reached first".
    #[test]
    fn a_segment_allocated_later_carries_a_newer_ticket() {
        let _clock = crate::clock::TestClock::start();
        let layer = layer_with(EvictionStrategy::Fifo);
        let hashtable = MultiChoiceHashtable::new(12);
        write_n(&layer, &hashtable, 'L', LONG_TTL, 8 * 5);

        let chain = chain_of(&layer, LONG_TTL);
        assert!(chain.len() >= 3, "need a chain to compare along");
        let tickets: Vec<u32> = chain
            .iter()
            .map(|&id| layer.pool.get(id).expect("segment").create_seq())
            .collect();

        assert!(
            tickets
                .windows(2)
                .all(|w| crate::slice_segment::is_older(w[0], w[1])),
            "tickets along the chain are not strictly increasing: {tickets:?}"
        );
    }

    /// The same recycled-id state for FIFO. Ranking by scan order instead of
    /// by the creation ticket gives the right answer only while segment ids
    /// happen to be issued in age order, which stops being true after the
    /// first eviction.
    #[test]
    fn fifo_ranks_by_age_not_by_segment_id() {
        let _clock = crate::clock::TestClock::start();
        let (layer, hashtable, oldest, first_scanned) = recycled_id_state();
        assert_ne!(
            oldest, first_scanned,
            "the fixture must put the oldest segment somewhere other than the \
             front of the scan, or this test cannot see the difference"
        );
        let _ = &hashtable;

        assert_eq!(
            layer.pick_fifo(),
            Some(oldest),
            "Fifo took the first segment in scan order rather than the oldest"
        );
    }

    /// A layer whose lowest segment ids have been evicted and re-issued, so
    /// the pool scan no longer visits segments in age order.
    ///
    /// Returns the layer, its hashtable (which must outlive it for the
    /// locations to stay valid), the id of the oldest evictable segment and
    /// the id of the first one the scan reaches.
    fn recycled_id_state() -> (TtlLayer, MultiChoiceHashtable, u32, u32) {
        let layer = layer_with(EvictionStrategy::Fifo);
        let hashtable = MultiChoiceHashtable::new(12);

        // Fill the pool but for one segment, evict three so their ids return
        // to the free queue, then write again so those ids are re-issued to
        // the newest segments.
        write_n(&layer, &hashtable, 'L', LONG_TTL, 8 * (SEGMENTS - 1));
        victims(&layer, &hashtable, 3);
        write_n(&layer, &hashtable, 'M', LONG_TTL, 8 * 4);

        let mut ages: Vec<(u32, u32)> = Vec::new();
        layer.for_each_evictable(|id, segment, _| ages.push((id, segment.create_seq())));
        let oldest = ages
            .iter()
            .copied()
            .min_by(|a, b| a.1.cmp(&b.1))
            .expect("some segment must be evictable")
            .0;
        let first_scanned = ages[0].0;
        (layer, hashtable, oldest, first_scanned)
    }

    /// Segment ids are recycled, so scan order stops tracking age as soon as
    /// anything has been evicted. A CTE tie then has to be broken by age
    /// explicitly; falling through to scan order would silently evict the
    /// *newest* segment of a TTL range whose ids happened to come back first.
    ///
    /// The state is built by evicting with FIFO until the lowest ids are back
    /// in the free queue, then writing again so they are re-issued to the
    /// newest segments.
    #[test]
    fn cte_breaks_an_expiry_tie_by_age_not_by_scan_order() {
        let _clock = crate::clock::TestClock::start();
        let (layer, hashtable, oldest, first_scanned) = recycled_id_state();
        assert_ne!(
            oldest, first_scanned,
            "the fixture must put the oldest segment somewhere other than the \
             front of the scan, or this test cannot see the tie-break"
        );
        let _ = &hashtable;

        // One expiry for every segment, exactly, so the tie is the only thing
        // left to decide on.
        let now = TtlLayer::now_secs();
        layer.for_each_evictable(|_, segment, _| segment.set_expire_at(now + 5000));

        assert_eq!(
            layer.pick_cte(),
            Some(oldest),
            "with every expiry equal, Cte must fall back to age, not to the \
             order the pool happens to be scanned in"
        );
    }

    /// The behaviour that used to answer to three other names still exists,
    /// under its own: pick a bucket weighted by segment count, take its head.
    #[test]
    fn random_fifo_still_takes_a_bucket_head_weighted_by_segment_count() {
        let _clock = crate::clock::TestClock::start();
        let layer = layer_with(EvictionStrategy::RandomFifo);
        let hashtable = MultiChoiceHashtable::new(12);
        let (long, short) = two_bucket_state(&layer, &hashtable, 17, 9);

        let reachable: BTreeSet<u32> = (0..64).filter_map(|d| layer.pick_randomfifo(d)).collect();
        assert_eq!(
            reachable,
            BTreeSet::from([long[0], short[0]]),
            "RandomFifo must reach exactly the two chain heads"
        );

        // Five segments, three of them in the long chain, so three draws in
        // five land there. That weighting is the whole point of the rule.
        let long_draws = (0..5)
            .filter(|&d| layer.pick_randomfifo(d) == Some(long[0]))
            .count();
        assert_eq!(
            long_draws, 3,
            "the bucket choice must stay weighted by segment count"
        );
    }

    /// End-to-end preservation: driven through `evict`, the default strategy
    /// never takes a mid-chain segment.
    #[test]
    fn the_default_strategy_evicts_only_chain_heads() {
        let _clock = crate::clock::TestClock::start();
        let layer = layer_with(EvictionStrategy::default());
        let hashtable = MultiChoiceHashtable::new(12);
        fill_four(&layer, &hashtable, 56);

        for n in 0..12 {
            let before = occupied(&layer);
            let chain_heads = heads(&layer);
            assert!(layer.evict(&hashtable), "eviction {n} found no victim");
            let victim = sole_difference(&before, &occupied(&layer));
            assert!(
                chain_heads.contains(&victim),
                "eviction {n} took {victim}, which was not a chain head"
            );
        }
    }

    /// And `Random` is the rule that does not respect chain heads -- the
    /// mirror image of the test above, so neither passes by accident.
    #[test]
    fn random_eventually_evicts_a_segment_that_was_not_a_chain_head() {
        let _clock = crate::clock::TestClock::start();
        let layer = layer_with(EvictionStrategy::Random);
        let hashtable = MultiChoiceHashtable::new(12);
        fill_four(&layer, &hashtable, 56);

        let mut took_a_non_head = false;
        for n in 0..12 {
            let before = occupied(&layer);
            let chain_heads = heads(&layer);
            assert!(layer.evict(&hashtable), "eviction {n} found no victim");
            let victim = sole_difference(&before, &occupied(&layer));
            took_a_non_head |= !chain_heads.contains(&victim);
        }
        assert!(
            took_a_non_head,
            "Random never left a chain head in 12 evictions, so it is not \
             choosing uniformly over segments"
        );
    }

    /// The layer has four eviction entry points, and the one `TieredCache`
    /// actually drives is `evict_nonblocking`, not `evict`. Before #156 the
    /// strategy was consulted in `evict` alone and the other three hardcoded
    /// random-FIFO, so a policy could be honoured in a unit test and ignored
    /// in production. All four must agree.
    #[test]
    fn every_eviction_entry_point_honours_the_strategy() {
        let _clock = crate::clock::TestClock::start();
        let seed = crate::config::DEFAULT_EVICTION_SEED;
        let reference = sequence_via(EvictionStrategy::Fifo, seed, 12, &|l, h| l.evict(h));

        let entry_points: [(&str, &EvictOnce); 3] = [
            ("evict_nonblocking", &|l, h| {
                matches!(l.evict_nonblocking(h), EvictResult::Freed)
            }),
            ("evict_with_demoter", &|l, h| {
                l.evict_with_demoter(h, |_, _, _, _, _| {})
            }),
            ("evict_nonblocking_with_demoter", &|l, h| {
                matches!(
                    l.evict_nonblocking_with_demoter(h, |_, _, _, _, _| {}),
                    EvictResult::Freed
                )
            }),
        ];

        for (name, evict_once) in entry_points {
            assert_eq!(
                sequence_via(EvictionStrategy::Fifo, seed, 12, evict_once),
                reference,
                "{name} did not evict what Fifo asked for"
            );
            assert_ne!(
                sequence_via(EvictionStrategy::Cte, seed, 12, evict_once),
                reference,
                "{name} gave Cte the same victims as Fifo, so it is not \
                 reading the strategy"
            );
        }
    }

    /// A fixed seed makes a randomised policy reproducible, and a single
    /// arbitrary sample of itself. The way to tell a real policy difference
    /// from one sequence's luck is to re-run across seeds, so the seed has to
    /// actually reach the draws.
    #[test]
    fn a_different_eviction_seed_takes_different_victims() {
        let _clock = crate::clock::TestClock::start();
        for strategy in [EvictionStrategy::Random, EvictionStrategy::RandomFifo] {
            let a = sequence_seeded(strategy, crate::config::DEFAULT_EVICTION_SEED, 12);
            let b = sequence_seeded(strategy, 0x5EED_5EED_5EED_5EED, 12);
            assert_ne!(
                a, b,
                "{strategy:?} evicted the same segments under two different                  seeds: the seed is not reaching the random draws, so a sweep                  over seeds would measure nothing"
            );
        }
    }

    /// And the seed must reach *only* the random draws: a deterministic rule
    /// that moved with it would be drawing randomness it has no business
    /// drawing.
    #[test]
    fn the_eviction_seed_does_not_move_a_deterministic_policy() {
        let _clock = crate::clock::TestClock::start();
        for strategy in [EvictionStrategy::Fifo, EvictionStrategy::Cte] {
            assert_eq!(
                sequence_seeded(strategy, crate::config::DEFAULT_EVICTION_SEED, 12),
                sequence_seeded(strategy, 0x5EED_5EED_5EED_5EED, 12),
                "{strategy:?} changed with the eviction seed"
            );
        }
    }

    /// Reproducibility is the property every measurement in this project
    /// leans on, and an eviction policy seeded from the wall clock does not
    /// have it: the same trace replayed twice takes different victims.
    #[test]
    fn the_same_workload_evicts_the_same_segments_on_every_run() {
        let _clock = crate::clock::TestClock::start();
        for strategy in [
            EvictionStrategy::Fifo,
            EvictionStrategy::Cte,
            EvictionStrategy::Random,
            EvictionStrategy::RandomFifo,
        ] {
            assert_eq!(
                sequence(strategy, 12),
                sequence(strategy, 12),
                "two identical runs of {strategy:?} took different victims: \
                 eviction is drawing its randomness from something that is \
                 not the cache's own state"
            );
        }
    }
}

/// Merge with a layer below: what it prunes goes down, what it keeps stays.
///
/// Before merge took a demoter, a layer with a next layer skipped merge
/// entirely and evicted whole segments, so a disk tier silently turned merge
/// into random-FIFO.
#[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
mod merge_demotion {
    use super::*;
    use crate::config::{EvictionStrategy, MergeConfig};
    use crate::hashtable_impl::MultiChoiceHashtable;

    const SEGMENT_SIZE: usize = 1024;
    /// Header (9) + 7-byte key + 16-byte value: 32 items to a segment.
    const ITEM_BYTES: usize = 32;
    const TTL: Duration = Duration::from_secs(3600);

    /// Merge keeping a quarter of each candidate: 8 of its 32 items.
    fn layer(demotion_threshold: u8) -> TtlLayer {
        TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(SEGMENT_SIZE)
            .heap_size(64 * SEGMENT_SIZE)
            .config(
                LayerConfig::new()
                    .with_ghosts(true)
                    .with_next_layer(2)
                    .with_demotion_threshold(demotion_threshold)
                    .with_eviction_strategy(EvictionStrategy::Merge(
                        MergeConfig::new()
                            .with_min_segments(2)
                            .with_target_ratio(0.25)
                            .with_cost_exponent(0.0),
                    )),
            )
            .spare_capacity(2)
            .build()
            .expect("failed to build merge layer")
    }

    /// Reads given to item `i`: every fourth is hot (3) and fills its
    /// candidate's budget exactly, every fourth is read once, the rest never.
    fn reads(i: usize) -> u8 {
        match i % 4 {
            0 => 3,
            1 => 1,
            _ => 0,
        }
    }

    /// Fill four segments, warm them, move the clock 100s on and run one
    /// pass through `evict`. Returns each demoted key with the TTL it was
    /// handed.
    fn run(
        demotion_threshold: u8,
        orphans: usize,
        evict: impl Fn(&TtlLayer, &MultiChoiceHashtable, &mut dyn FnMut(&[u8], Duration)),
    ) -> (Vec<(String, Duration)>, MultiChoiceHashtable, TtlLayer) {
        let clock = crate::clock::TestClock::start();
        let layer = layer(demotion_threshold);
        let hashtable = MultiChoiceHashtable::new(12);
        let verifier = SinglePoolVerifier { pool: &layer.pool };
        let value = vec![b'v'; ITEM_BYTES - 9 - 7];

        // Items the hashtable never learns about, at the head of the chain.
        for i in 0..orphans {
            layer
                .write_item(format!("o{i:06}").as_bytes(), &value, b"", TTL)
                .expect("write");
        }
        for i in 0..4 * (SEGMENT_SIZE / ITEM_BYTES) - orphans {
            let key = format!("k{i:06}");
            let loc = layer
                .write_item(key.as_bytes(), &value, b"", TTL)
                .expect("write");
            let _ = hashtable
                .insert(key.as_bytes(), loc.to_location(), &verifier)
                .expect("insert");
            for _ in 0..reads(i) {
                assert!(hashtable.lookup(key.as_bytes(), &verifier).is_some());
            }
        }

        crate::clock::set_virtual_now(clock.now() + 100);
        let mut demoted = Vec::new();
        evict(&layer, &hashtable, &mut |key, ttl| {
            demoted.push((String::from_utf8(key.to_vec()).unwrap(), ttl));
        });
        drop(clock);
        (demoted, hashtable, layer)
    }

    fn nonblocking(l: &TtlLayer, h: &MultiChoiceHashtable, d: &mut dyn FnMut(&[u8], Duration)) {
        let result = l.evict_nonblocking_with_demoter(h, |k, _, _, ttl, _| d(k, ttl));
        assert!(matches!(result, EvictResult::Freed), "{result:?}");
    }

    fn blocking(l: &TtlLayer, h: &MultiChoiceHashtable, d: &mut dyn FnMut(&[u8], Duration)) {
        assert!(l.evict_with_demoter(h, |k, _, _, ttl, _| d(k, ttl)));
    }

    fn index(key: &str) -> usize {
        key[1..].parse().unwrap()
    }

    /// At threshold 0 everything merge prunes goes down, and nothing it
    /// keeps does. Both entry points, since `TieredCache` drives one and the
    /// `Layer` trait exposes the other.
    #[test]
    fn merge_demotes_what_it_prunes_and_nothing_it_keeps() {
        for (name, evict) in [
            (
                "nonblocking",
                nonblocking as fn(&_, &_, &mut dyn FnMut(&[u8], Duration)),
            ),
            ("blocking", blocking),
        ] {
            let (demoted, hashtable, layer) = run(0, 0, evict);
            let verifier = SinglePoolVerifier { pool: &layer.pool };

            // Merge consumed at least the two head candidates: 64 items, of
            // which the 16 hot ones were kept.
            assert!(
                demoted.len() >= 48,
                "{name}: only {} demoted",
                demoted.len()
            );
            assert_eq!(demoted.len() % 24, 0, "{name}: part of a candidate demoted");
            for (key, _) in &demoted {
                assert_ne!(reads(index(key)), 3, "{name}: kept item {key} was demoted");
            }
            // And a whole-segment eviction would have demoted the hot items
            // too: they are still indexed in RAM.
            for i in (0..demoted.len() / 24 * 32).step_by(4) {
                assert!(
                    hashtable
                        .lookup(format!("k{i:06}").as_bytes(), &verifier)
                        .is_some(),
                    "{name}: hot item {i} is not in RAM"
                );
            }
        }
    }

    /// While merge relocates the items it keeps, they stay readable, and a
    /// SET of one of those keys replaces its entry rather than adding a
    /// second one. A spare left in `Reserved` refuses readers: the GET
    /// misses, the SET inserts a duplicate, and after the merge one DELETE
    /// leaves the key readable at its old value.
    #[test]
    fn a_key_relocated_by_merge_stays_readable_and_single() {
        use crate::segment::interpose;
        use std::cell::Cell;
        use std::rc::Rc;

        let clock = crate::clock::TestClock::start();
        let layer = layer(0);
        let hashtable = MultiChoiceHashtable::new(12);
        let verifier = SinglePoolVerifier { pool: &layer.pool };
        let value = vec![b'v'; ITEM_BYTES - 9 - 7];
        for i in 0..4 * (SEGMENT_SIZE / ITEM_BYTES) {
            let key = format!("k{i:06}");
            let loc = layer
                .write_item(key.as_bytes(), &value, b"", TTL)
                .expect("write");
            let _ = hashtable
                .insert(key.as_bytes(), loc.to_location(), &verifier)
                .expect("insert");
            for _ in 0..reads(i) {
                assert!(hashtable.lookup(key.as_bytes(), &verifier).is_some());
            }
        }
        // k000000 is hot, so merge keeps it. Its next value, written now and
        // indexed inside the window.
        let key = b"k000000";
        let newer = layer.write_item(key, &value, b"", TTL).expect("write");

        crate::clock::set_virtual_now(clock.now() + 100);
        let seen = Rc::new(Cell::new(None));
        {
            let seen = Rc::clone(&seen);
            let ht: *const MultiChoiceHashtable = &hashtable;
            let pool: *const MemoryPool = &layer.pool;
            let _hook = interpose::install(Box::new(move |phase| {
                if phase == interpose::RELOCATE_BEFORE_SPLICE && seen.get().is_none() {
                    // SAFETY: both outlive the hook guard.
                    let (ht, pool) = unsafe { (&*ht, &*pool) };
                    let verifier = SinglePoolVerifier { pool };
                    let readable = ht.lookup(key, &verifier).is_some();
                    let replaced = ht
                        .insert(key, newer.to_location(), &verifier)
                        .expect("insert")
                        .len()
                        == 1;
                    seen.set(Some((readable, replaced)));
                }
            }));
            assert!(layer.evict_with_demoter(&hashtable, |_, _, _, _, _| {}));
        }
        drop(clock);

        assert_eq!(
            seen.get(),
            Some((true, true)),
            "(readable, replaced) inside the relocation window"
        );
        let (location, _) = hashtable.lookup(key, &verifier).expect("indexed");
        assert_eq!(location, newer.to_location());
        assert!(hashtable.remove(key, location));
        assert!(
            hashtable.lookup(key, &verifier).is_none(),
            "a second entry for the key survived its delete"
        );
    }

    /// The compaction twin of `a_key_relocated_by_merge_stays_readable_and_single`.
    #[test]
    fn a_key_relocated_by_compaction_stays_readable_and_single() {
        use crate::segment::interpose;
        use std::cell::Cell;
        use std::rc::Rc;

        let _clock = crate::clock::TestClock::start();
        let layer = layer(0);
        let hashtable = MultiChoiceHashtable::new(12);
        let verifier = SinglePoolVerifier { pool: &layer.pool };
        let value = vec![b'v'; ITEM_BYTES - 9 - 7];
        let per = SEGMENT_SIZE / ITEM_BYTES;
        let mut locations = Vec::new();
        for i in 0..4 * per {
            let key = format!("k{i:06}");
            let loc = layer
                .write_item(key.as_bytes(), &value, b"", TTL)
                .expect("write");
            let _ = hashtable
                .insert(key.as_bytes(), loc.to_location(), &verifier)
                .expect("insert");
            locations.push(loc);
        }
        // Empty the first two segments but for their first items, so the two
        // compact into one spare.
        let layout = layer.pool.layout();
        for (i, loc) in locations.iter().enumerate().take(2 * per) {
            if i % per == 0 {
                continue;
            }
            let key = format!("k{i:06}");
            assert!(hashtable.remove(key.as_bytes(), loc.to_location()));
            let segment = layer.pool.get(loc.segment_id(layout)).expect("segment");
            segment
                .mark_deleted(loc.offset(layout), key.as_bytes())
                .expect("mark deleted");
        }
        let second = locations[per].segment_id(layout);
        let key = b"k000000";
        let newer = layer.write_item(key, &value, b"", TTL).expect("write");

        let seen = Rc::new(Cell::new(None));
        {
            let seen = Rc::clone(&seen);
            let ht: *const MultiChoiceHashtable = &hashtable;
            let pool: *const MemoryPool = &layer.pool;
            let _hook = interpose::install(Box::new(move |phase| {
                if phase == interpose::RELOCATE_BEFORE_SPLICE && seen.get().is_none() {
                    // SAFETY: both outlive the hook guard.
                    let (ht, pool) = unsafe { (&*ht, &*pool) };
                    let verifier = SinglePoolVerifier { pool };
                    let readable = ht.lookup(key, &verifier).is_some();
                    let replaced = ht
                        .insert(key, newer.to_location(), &verifier)
                        .expect("insert")
                        .len()
                        == 1;
                    seen.set(Some((readable, replaced)));
                }
            }));
            assert!(
                layer.try_compact_segment(second, &hashtable),
                "compaction ran"
            );
        }

        assert_eq!(
            seen.get(),
            Some((true, true)),
            "(readable, replaced) inside the relocation window"
        );
        let (location, _) = hashtable.lookup(key, &verifier).expect("indexed");
        assert_eq!(location, newer.to_location());
        assert!(hashtable.remove(key, location));
        assert!(
            hashtable.lookup(key, &verifier).is_none(),
            "a second entry for the key survived its delete"
        );
    }

    /// At threshold 1 an item nobody read is pruned but not demoted.
    #[test]
    fn a_demotion_threshold_filters_what_merge_prunes() {
        let (demoted, _, _) = run(1, 0, nonblocking);
        assert!(!demoted.is_empty(), "nothing demoted");
        for (key, _) in &demoted {
            assert_eq!(
                reads(index(key)),
                1,
                "{key} demoted with {} reads",
                reads(index(key))
            );
        }
    }

    /// A demoted item keeps what is left of its segment's deadline. Handing
    /// down the original TTL would extend it by the 100s already spent.
    #[test]
    fn a_demoted_item_is_handed_its_remaining_ttl() {
        let (demoted, _, _) = run(0, 0, nonblocking);
        assert!(!demoted.is_empty(), "nothing demoted");
        for (key, ttl) in &demoted {
            assert!(
                *ttl <= TTL - Duration::from_secs(100),
                "{key} was handed {ttl:?}, past its deadline"
            );
            assert!(!ttl.is_zero(), "{key} was handed an expired TTL");
        }
    }

    /// An item the hashtable has lost has nothing to point at the copy, so
    /// demoting it would only spend the lower layer's space.
    #[test]
    fn an_item_the_hashtable_has_lost_is_never_demoted() {
        let (demoted, _, _) = run(0, 8, nonblocking);
        assert!(!demoted.is_empty(), "nothing demoted");
        for (key, _) in &demoted {
            assert!(key.starts_with('k'), "lost item {key} was demoted");
        }
    }
}

/// [`TtlLayer::review_sole_segments`] (CRUCIBLE-165).
#[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
mod sole_segment_review {
    use super::*;
    use crate::config::{EvictionStrategy, MergeConfig};
    use crate::hashtable_impl::MultiChoiceHashtable;

    const SEGMENT_SIZE: usize = 1024;
    const SEGMENTS: usize = 16;
    /// The bucket of the one rare item, and the bucket of the chain.
    const RARE_TTL: u64 = 40_000;
    const CHAIN_TTL: u64 = 10_000;

    fn layer_with(strategy: EvictionStrategy) -> TtlLayer {
        TtlLayerBuilder::new()
            .layer_id(1)
            .pool_id(1)
            .segment_size(SEGMENT_SIZE)
            .heap_size(SEGMENTS * SEGMENT_SIZE)
            .config(
                LayerConfig::new()
                    .with_ghosts(false)
                    .with_eviction_strategy(strategy),
            )
            .spare_capacity(0)
            .build()
            .expect("failed to build layer")
    }

    fn strategies() -> [EvictionStrategy; 5] {
        [
            EvictionStrategy::RandomFifo,
            EvictionStrategy::Random,
            EvictionStrategy::Fifo,
            EvictionStrategy::Cte,
            EvictionStrategy::Merge(MergeConfig::default()),
        ]
    }

    /// Write `keys` at `ttl`, eight to a segment, and index them.
    fn write(layer: &TtlLayer, hashtable: &MultiChoiceHashtable, keys: &[String], ttl: u64) {
        let value = vec![b'v'; 100];
        for key in keys {
            let verifier = SinglePoolVerifier { pool: &layer.pool };
            let loc = layer
                .write_item(key.as_bytes(), &value, b"", Duration::from_secs(ttl))
                .expect("write");
            let _ = hashtable
                .insert(key.as_bytes(), loc.to_location(), &verifier)
                .expect("insert");
        }
    }

    fn keys(prefix: &str, count: usize) -> Vec<String> {
        (0..count).map(|i| format!("{prefix}{i:05}")).collect()
    }

    fn location(layer: &TtlLayer, hashtable: &MultiChoiceHashtable, key: &str) -> Option<Location> {
        let verifier = SinglePoolVerifier { pool: &layer.pool };
        hashtable
            .lookup(key.as_bytes(), &verifier)
            .map(|(location, _)| location)
    }

    /// Where `key` is, read off the bucket's only segment without a lookup,
    /// which would count a read.
    fn location_unread(layer: &TtlLayer, key: &str) -> Location {
        let id = layer
            .buckets
            .get_bucket(Duration::from_secs(RARE_TTL))
            .head()
            .expect("rare segment");
        let mut found = None;
        layer.for_each_live_item(id, |k, location, _| {
            if k == key.as_bytes() {
                found = Some(location);
            }
            true
        });
        found.expect("key in the rare segment")
    }

    /// Four items, half a segment, in a bucket of their own, written first,
    /// then a chain of three segments in another bucket. Returns the rare
    /// items' segment.
    fn rare_then_chain(layer: &TtlLayer, hashtable: &MultiChoiceHashtable) -> u32 {
        write(layer, hashtable, &keys("rare", 4), RARE_TTL);
        write(layer, hashtable, &keys("chain", 8 * 3), CHAIN_TTL);
        let rare = layer
            .buckets
            .get_bucket(Duration::from_secs(RARE_TTL))
            .head()
            .expect("rare segment");
        assert_eq!(
            layer
                .buckets
                .get_bucket(Duration::from_secs(CHAIN_TTL))
                .segment_count(),
            3
        );
        rare
    }

    /// Rounds of the chain turning over: each writes a segment's worth into
    /// the chain, then `also`, then evicts once. Returns the round after
    /// which `key` is no longer indexed at `at`, if it left.
    fn turn_over(
        layer: &TtlLayer,
        hashtable: &MultiChoiceHashtable,
        rounds: usize,
        key: &str,
        at: Location,
        also: impl FnMut(usize),
    ) -> Option<usize> {
        turn_over_by(layer, hashtable, rounds, key, at, also, |layer, ht| {
            layer.evict(ht)
        })
    }

    /// [`turn_over`], evicting with `evict`.
    fn turn_over_by(
        layer: &TtlLayer,
        hashtable: &MultiChoiceHashtable,
        rounds: usize,
        key: &str,
        at: Location,
        mut also: impl FnMut(usize),
        evict: fn(&TtlLayer, &MultiChoiceHashtable) -> bool,
    ) -> Option<usize> {
        for round in 0..rounds {
            write(
                layer,
                hashtable,
                &keys(&format!("more{round}_"), 8),
                CHAIN_TTL,
            );
            also(round);
            assert!(evict(layer, hashtable), "nothing evicted");
            if hashtable.get_item_frequency(key.as_bytes(), at).is_none() {
                return Some(round);
            }
        }
        None
    }

    /// The first review of an unread sole segment marks it, and the next,
    /// a turnover later, finds it unwritten and evicts it, though a bucket
    /// holds two or more.
    #[test]
    fn an_idle_unread_sole_segment_goes_after_a_turnover() {
        let _clock = crate::clock::TestClock::start();
        type Evict = fn(&TtlLayer, &MultiChoiceHashtable) -> bool;
        let ways: [(&str, Evict); 4] = [
            ("evict", |layer, ht| layer.evict(ht)),
            ("evict_with_demoter", |layer, ht| {
                layer.evict_with_demoter(ht, |key, _, _, _, at| {
                    ht.remove(key, at);
                })
            }),
            ("evict_nonblocking", |layer, ht| {
                matches!(layer.evict_nonblocking(ht), EvictResult::Freed)
            }),
            ("evict_nonblocking_with_demoter", |layer, ht| {
                let demote = |key: &[u8], _: &[u8], _: &[u8], _, at| {
                    ht.remove(key, at);
                };
                matches!(
                    layer.evict_nonblocking_with_demoter(ht, demote),
                    EvictResult::Freed
                )
            }),
        ];
        for strategy in strategies() {
            for (way, evict) in ways {
                let layer = layer_with(strategy);
                let hashtable = MultiChoiceHashtable::new(8);
                write(&layer, &hashtable, &keys("rare", 1), RARE_TTL);
                write(&layer, &hashtable, &keys("chain", 8 * 3), CHAIN_TTL);
                let at = location_unread(&layer, "rare00000");
                layer.buckets.note_refused();

                // Random evicts from anywhere in a chain, so a chain head can
                // be older than the rare segment for a while.
                let gone = turn_over_by(&layer, &hashtable, 24, "rare00000", at, |_| {}, evict);
                assert!(gone.is_some(), "{strategy:?}, {way}: it stayed");
                assert!(
                    layer
                        .buckets
                        .get_bucket(Duration::from_secs(RARE_TTL))
                        .is_empty(),
                    "{strategy:?}, {way}"
                );
                assert!(!layer.write_refused(), "{strategy:?}, {way}");
            }
        }
    }

    /// `cte` never takes an older chain whose items expire later than
    /// others, and that chain does not keep the sole segments.
    #[test]
    fn under_cte_an_old_chain_that_expires_late_keeps_no_sole_segment() {
        let _clock = crate::clock::TestClock::start();
        let layer = layer_with(EvictionStrategy::Cte);
        let hashtable = MultiChoiceHashtable::new(8);
        write(&layer, &hashtable, &keys("late", 8 * 2), 600_000);
        write(&layer, &hashtable, &keys("rare", 1), RARE_TTL);
        write(&layer, &hashtable, &keys("chain", 8 * 3), CHAIN_TTL);
        let at = location_unread(&layer, "rare00000");
        let gone = turn_over(&layer, &hashtable, 24, "rare00000", at, |_| {});
        assert!(gone.is_some(), "it stayed");
    }

    /// How little a range holds does not matter: read all the time, it stays.
    #[test]
    fn a_sole_segment_of_one_item_read_all_the_time_is_kept() {
        let _clock = crate::clock::TestClock::start();
        for strategy in strategies() {
            let layer = layer_with(strategy);
            let hashtable = MultiChoiceHashtable::new(8);
            write(&layer, &hashtable, &keys("rare", 1), RARE_TTL);
            write(&layer, &hashtable, &keys("chain", 8 * 3), CHAIN_TTL);
            let at = location_unread(&layer, "rare00000");
            let gone = turn_over(&layer, &hashtable, 24, "rare00000", at, |_| {
                location(&layer, &hashtable, "rare00000");
            });
            assert_eq!(gone, None, "{strategy:?}");
        }
    }

    /// An eviction clears, and so has looked at, one read segment at most.
    #[test]
    fn an_eviction_looks_at_the_items_of_one_sole_segment() {
        let _clock = crate::clock::TestClock::start();
        let layer = layer_with(EvictionStrategy::Fifo);
        let hashtable = MultiChoiceHashtable::new(8);
        let ttls = [40_000u64, 50_000, 60_000];
        let mut items = Vec::new();
        for ttl in ttls {
            let key = keys(&format!("k{ttl}_"), 1);
            write(&layer, &hashtable, &key, ttl);
            let bucket = layer.buckets.get_bucket(Duration::from_secs(ttl));
            let segment = layer.pool.get(bucket.head().unwrap()).unwrap();
            segment.cas_metadata(State::Live, State::Sealed, None, None);
            let at = location(&layer, &hashtable, &key[0]).expect("item");
            items.push((key[0].clone(), at));
        }
        write(&layer, &hashtable, &keys("chain", 8 * 3), CHAIN_TTL);
        assert!(layer.evict(&hashtable));
        let cleared = items
            .iter()
            .filter(|(key, at)| hashtable.get_item_frequency(key.as_bytes(), *at) == Some(0))
            .count();
        assert_eq!(cleared, 1);
    }

    /// Several merge passes can each put a new segment at the front of a
    /// chain. While an older one is behind them, the layer has not turned
    /// over around a sole segment younger than that.
    #[test]
    fn under_merge_new_segments_at_the_front_make_no_sole_segment_due() {
        let _clock = crate::clock::TestClock::start();
        let layer = layer_with(EvictionStrategy::Merge(MergeConfig::default()));
        let hashtable = MultiChoiceHashtable::new(8);
        write(&layer, &hashtable, &keys("chain", 8 * 4), CHAIN_TTL);
        write(&layer, &hashtable, &keys("rare", 1), RARE_TTL);
        let rare = layer.buckets.get_bucket(Duration::from_secs(RARE_TTL));
        let rare = rare.head().expect("rare segment");
        let segment = layer.pool.get(rare).expect("segment");
        segment.cas_metadata(State::Live, State::Sealed, None, None);
        let chain = layer.buckets.get_bucket(Duration::from_secs(CHAIN_TTL));
        assert_eq!(chain.segment_count(), 4);
        let mut at = chain.head();
        for left in (0..4).rev() {
            let segment = layer.pool.get(at.expect("in the chain")).unwrap();
            segment.renew_create_seq();
            at = segment.next();
            let due = layer.review_sole_segments(&hashtable, false);
            assert_eq!(due, (left == 0).then_some(rare), "{left} older segments");
        }
    }

    /// Items read between any two rounds of writes stay, however many
    /// threads write and evict: a review does not act on what another
    /// thread's review has changed.
    #[test]
    #[cfg_attr(miri, ignore = "too slow")]
    fn sole_segments_read_all_the_time_are_kept_with_several_threads() {
        const THREADS: usize = 4;
        const HEAP: usize = 64;
        const RANGES: usize = 8;
        for strategy in strategies() {
            let layer = TtlLayerBuilder::new()
                .layer_id(1)
                .pool_id(1)
                .segment_size(SEGMENT_SIZE)
                .heap_size(HEAP * SEGMENT_SIZE)
                .config(
                    LayerConfig::new()
                        .with_ghosts(false)
                        .with_eviction_strategy(strategy),
                )
                .spare_capacity(0)
                .build()
                .expect("failed to build layer");
            let hashtable = MultiChoiceHashtable::new(12);
            let hot: Vec<String> = (0..RANGES)
                .flat_map(|range| {
                    let of_range = keys(&format!("hot{range}_"), 6);
                    write(
                        &layer,
                        &hashtable,
                        &of_range,
                        RARE_TTL + 5_000 * range as u64,
                    );
                    of_range
                })
                .collect();
            for round in 0..60 {
                std::thread::scope(|s| {
                    for thread in 0..THREADS {
                        let (layer, hashtable) = (&layer, &hashtable);
                        s.spawn(move || {
                            let verifier = SinglePoolVerifier { pool: &layer.pool };
                            // A quarter of the heap a round, over all threads.
                            for key in keys(&format!("c{round}_{thread}_"), HEAP * 8 / 4 / THREADS)
                            {
                                let ttl = Duration::from_secs(CHAIN_TTL);
                                let at = loop {
                                    match layer.write_item(key.as_bytes(), &[b'v'; 100], b"", ttl) {
                                        Ok(at) => break at.to_location(),
                                        Err(_) => layer.evict(hashtable),
                                    };
                                };
                                let _ = hashtable.insert(key.as_bytes(), at, &verifier);
                            }
                        });
                    }
                });
                let kept = hot
                    .iter()
                    .filter(|key| location(&layer, &hashtable, key).is_some())
                    .count();
                assert_eq!(kept, hot.len(), "{strategy:?}, round {round}");
            }
        }
    }

    fn draining(layer: &TtlLayer) -> usize {
        (0..layer.pool.segment_count() as u32)
            .filter(|&id| layer.pool.get(id).unwrap().state() == State::Draining)
            .count()
    }

    /// Another thread can give a bucket a second segment before a forced
    /// eviction, which then frees every segment it detaches.
    #[test]
    fn a_forced_eviction_frees_what_it_detaches() {
        let _clock = crate::clock::TestClock::start();
        let layer = layer_with(EvictionStrategy::Fifo);
        let hashtable = MultiChoiceHashtable::new(8);
        for ttl in [40_000u64, 50_000, 60_000, 70_000] {
            write(&layer, &hashtable, &keys(&format!("k{ttl}_"), 1), ttl);
            let bucket = layer.buckets.get_bucket(Duration::from_secs(ttl));
            let segment = layer.pool.get(bucket.head().unwrap()).unwrap();
            segment.cas_metadata(State::Live, State::Sealed, None, None);
        }
        write(&layer, &hashtable, &keys("chain", 8 * 3), CHAIN_TTL);
        let free = layer.free_segment_count();
        assert!(layer.evict_sole_segment(&hashtable));
        assert_eq!(layer.free_segment_count(), free + 1);
        assert_eq!(draining(&layer), 0);
    }

    /// Reviews against evictions, reuse and writes in other threads: no
    /// segment is lost, and under ThreadSanitizer no read of a segment races
    /// with its next use.
    #[test]
    #[cfg_attr(miri, ignore = "too slow")]
    fn reviews_race_evictions_and_writes() {
        const THREADS: usize = 4;
        const WRITES: usize = 4_000;
        for strategy in strategies() {
            let layer = layer_with(strategy);
            let hashtable = MultiChoiceHashtable::new(12);
            std::thread::scope(|s| {
                for thread in 0..THREADS {
                    let (layer, hashtable) = (&layer, &hashtable);
                    s.spawn(move || {
                        let verifier = SinglePoolVerifier { pool: &layer.pool };
                        for i in 0..WRITES {
                            // Every fifth write to one of 8 rare ranges.
                            let ttl = match i % 5 {
                                0 => RARE_TTL + 5_000 * (i as u64 / 5 % 8),
                                _ => CHAIN_TTL,
                            };
                            let key = format!("k{thread}_{:03}", i % 500);
                            let ttl = Duration::from_secs(ttl);
                            for _ in 0..8 {
                                match layer.write_item(key.as_bytes(), &[b'v'; 100], b"", ttl) {
                                    Ok(at) => {
                                        let _ = hashtable.insert(
                                            key.as_bytes(),
                                            at.to_location(),
                                            &verifier,
                                        );
                                        break;
                                    }
                                    Err(_) => {
                                        let _ = layer.evict(hashtable)
                                            || layer.evict_sole_segment(hashtable);
                                    }
                                }
                            }
                            if i % 3 == 0 {
                                let _ = hashtable.lookup(key.as_bytes(), &verifier);
                            }
                        }
                    });
                }
            });
            assert_eq!(draining(&layer), 0, "{strategy:?}: segments lost");
        }
    }

    /// A sole segment its range still writes to is kept, read or not:
    /// evicting it would free nothing, as the next write takes a segment.
    #[test]
    fn a_sole_segment_still_written_to_is_kept() {
        let _clock = crate::clock::TestClock::start();
        for strategy in strategies() {
            let layer = layer_with(strategy);
            let hashtable = MultiChoiceHashtable::new(8);
            write(&layer, &hashtable, &keys("rare", 1), RARE_TTL);
            write(&layer, &hashtable, &keys("chain", 8 * 3), CHAIN_TTL);
            let at = location_unread(&layer, "rare00000");

            let gone = turn_over(&layer, &hashtable, 6, "rare00000", at, |round| {
                write(
                    &layer,
                    &hashtable,
                    &keys(&format!("rare{round}_"), 1),
                    RARE_TTL,
                )
            });
            assert_eq!(
                gone, None,
                "{strategy:?}: a sole segment still written to went"
            );
        }
    }

    /// A sole segment whose items were read is not the first victim. Its
    /// reads are cleared and its age renewed, so it is reviewed again only
    /// after the layer has turned over around it, and evicted then if it
    /// was not read again meanwhile.
    #[test]
    fn a_read_sole_segment_gets_a_second_chance_and_no_third() {
        let _clock = crate::clock::TestClock::start();
        for strategy in strategies() {
            let layer = layer_with(strategy);
            let hashtable = MultiChoiceHashtable::new(8);
            let rare = rare_then_chain(&layer, &hashtable);
            let seg = layer.pool.get(rare).expect("segment");
            // Its range's next write would append after it.
            seg.cas_metadata(State::Live, State::Sealed, None, None);
            // Each lookup counts a read.
            for key in keys("rare", 4) {
                location(&layer, &hashtable, &key).expect("rare item");
            }
            let read_at = location(&layer, &hashtable, "rare00000").expect("rare item");
            let before = seg.create_seq();

            assert!(layer.evict(&hashtable), "{strategy:?}: nothing evicted");
            // `get_item_frequency` counts no read, as a lookup would.
            assert!(
                hashtable
                    .get_item_frequency(b"rare00000", read_at)
                    .is_some(),
                "{strategy:?}: a read sole segment was the first victim"
            );
            assert!(
                crate::slice_segment::is_older(before, seg.create_seq()),
                "{strategy:?}: the second chance did not renew its age"
            );
            assert_eq!(
                hashtable.get_item_frequency(b"rare00000", read_at),
                Some(0),
                "{strategy:?}: the second chance did not clear its reads"
            );
            // Younger than every chain segment now, so not reviewed.
            assert_eq!(layer.review_sole_segments(&hashtable, false), None);

            // Unread since its second chance and not written, it goes once
            // the layer has turned over around it.
            let gone = turn_over(&layer, &hashtable, 8, "rare00000", read_at, |_| {});
            assert!(
                gone.is_some(),
                "{strategy:?}: an unread sole segment stayed through 8 evictions"
            );
        }
    }

    /// With no bucket of two, the segment taken for a write that needs one
    /// is the least read of the oldest idle ones, not the oldest. Sealed
    /// segments are idle: their ranges' next writes append after them.
    #[test]
    fn stuck_the_least_read_idle_sole_segment_goes() {
        let _clock = crate::clock::TestClock::start();
        let layer = layer_with(EvictionStrategy::Fifo);
        let hashtable = MultiChoiceHashtable::new(8);
        // Three buckets with one full segment each, oldest first, then a
        // fourth item that seals them all (8 items fill a segment).
        let ttls = [40_000u64, 50_000, 60_000];
        for (b, ttl) in ttls.iter().enumerate() {
            write(&layer, &hashtable, &keys(&format!("b{b}_"), 8), *ttl);
        }
        let ids: Vec<u32> = ttls
            .iter()
            .map(|&t| {
                layer
                    .buckets
                    .get_bucket(Duration::from_secs(t))
                    .head()
                    .expect("head")
            })
            .collect();
        for &id in &ids {
            let seg = layer.pool.get(id).expect("segment");
            // Seal: as the next write to a full tail would.
            seg.cas_metadata(State::Live, State::Sealed, None, None);
        }
        // All of the oldest read, half of the second, one item of the
        // newest: each holds read bytes, and the newest the fewest.
        let read = |key: &str| {
            let _ = location(&layer, &hashtable, key);
        };
        for i in 0..8 {
            read(&format!("b0_{i:05}"));
        }
        for i in 0..4 {
            read(&format!("b1_{i:05}"));
        }
        read("b2_00000");
        assert!(layer.evict_sole_segment(&hashtable), "nothing evicted");
        let alive = |b: usize| location(&layer, &hashtable, &format!("b{b}_00001")).is_some();
        assert!(alive(0), "the oldest, all read, was taken");
        assert!(alive(1), "the second, half read, was taken");
        assert!(!alive(2), "the least read was kept");
    }

    /// Stuck, a tail its range is still writing to is passed over for an
    /// idle segment, even one more read: it is the segment its range would
    /// ask for again at once.
    #[test]
    fn stuck_a_tail_still_written_to_is_passed_over() {
        let _clock = crate::clock::TestClock::start();
        let layer = layer_with(EvictionStrategy::Fifo);
        let hashtable = MultiChoiceHashtable::new(8);
        write(&layer, &hashtable, &keys("full_", 8), 40_000);
        let full = layer
            .buckets
            .get_bucket(Duration::from_secs(40_000))
            .head()
            .expect("head");
        let seg = layer.pool.get(full).expect("segment");
        seg.cas_metadata(State::Live, State::Sealed, None, None);
        for key in keys("full_", 8) {
            let _ = location(&layer, &hashtable, &key);
        }
        // An unread tail of two items, not reviewed yet: not known idle.
        write(&layer, &hashtable, &keys("tail_", 2), 50_000);

        assert!(layer.evict_sole_segment(&hashtable), "nothing evicted");
        assert!(
            location(&layer, &hashtable, "tail_00000").is_some(),
            "the tail still written to was taken"
        );
        assert!(
            location(&layer, &hashtable, "full_00000").is_none(),
            "the idle segment was kept"
        );
    }
}

/// Each way a merge pass steps round the segments other passes hold
/// (CRUCIBLE-179).
#[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
mod contended_merge {
    use super::*;
    use crate::MultiChoiceHashtable;
    use crate::segment::interpose;
    use std::sync::Arc;
    use std::sync::atomic::Ordering::Relaxed;

    const TTL: Duration = Duration::from_secs(3600);

    /// A merge layer with `n` segments in one chain, and their ids, oldest
    /// first. The last is the live tail.
    fn chain(n: usize) -> (Arc<TtlLayer>, MultiChoiceHashtable, Vec<u32>) {
        let layer = TtlLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024)
            .heap_size(16 * 64 * 1024)
            .spare_capacity(2)
            .config(
                LayerConfig::new()
                    .with_eviction_strategy(EvictionStrategy::Merge(Default::default())),
            )
            .build()
            .expect("layer");
        let value = vec![b'v'; 30_000];
        let bucket = layer.buckets.get_bucket(TTL);
        for i in 0.. {
            if bucket.segment_count() == n {
                break;
            }
            layer
                .write_item(format!("k{i}").as_bytes(), &value, b"", TTL)
                .expect("write");
        }
        let mut ids = vec![bucket.head().unwrap()];
        while let Some(next) = layer.pool.get(*ids.last().unwrap()).unwrap().next() {
            ids.push(next);
        }
        assert_eq!(ids.len(), n);
        (Arc::new(layer), MultiChoiceHashtable::new(10), ids)
    }

    /// Claim `ids` as another pass would.
    fn claim(layer: &TtlLayer, ids: &[u32]) {
        for &id in ids {
            assert!(layer.pool.get(id).unwrap().cas_metadata(
                State::Sealed,
                State::Relinking,
                None,
                None
            ));
        }
    }

    fn free(layer: &TtlLayer) -> usize {
        layer.pool.free_count() + layer.pool.spare_count() as usize
    }

    fn state(layer: &TtlLayer, id: u32) -> State {
        layer.pool.get(id).unwrap().state()
    }

    fn ended(layer: &TtlLayer) -> u64 {
        layer.merges_ended.load(Relaxed)
    }

    /// The walk: a pass merges the run after one another pass holds.
    #[test]
    fn a_pass_merges_the_run_after_one_another_pass_holds() {
        let (layer, hashtable, ids) = chain(8);
        claim(&layer, &ids[..2]);
        let before = free(&layer);
        assert!(matches!(
            layer.evict_nonblocking(&hashtable),
            EvictResult::Freed
        ));
        assert_eq!(free(&layer), before + 1);
        assert_eq!(ended(&layer), 1, "a merge pass ran");
        for &id in &ids[2..4] {
            assert_ne!(state(&layer, id), State::Sealed, "{id} was not merged");
        }
        for &id in &ids[4..7] {
            assert_eq!(state(&layer, id), State::Sealed);
        }
    }

    /// The rounds: a claim lost after the walk is tried again on the next
    /// run, with the same spare. The lost claim is not a pass that ended.
    #[test]
    fn a_pass_that_loses_its_claim_merges_another_run() {
        let (layer, hashtable, ids) = chain(8);
        let before = free(&layer);
        let (rival, taken) = (Arc::clone(&layer), ids[..2].to_vec());
        let mut first = true;
        let _hook = interpose::install(Box::new(move |phase| {
            if phase == interpose::RELOCATE_BEFORE_CLAIM && std::mem::take(&mut first) {
                claim(&rival, &taken);
            }
        }));
        assert!(matches!(
            layer.evict_nonblocking(&hashtable),
            EvictResult::Freed
        ));
        assert_eq!(free(&layer), before + 1);
        assert_eq!(state(&layer, ids[4]), State::Sealed);
        assert_ne!(
            state(&layer, ids[3]),
            State::Sealed,
            "merged, not evicted whole"
        );
        assert_eq!(ended(&layer), 1, "the lost claim counted as a pass");
        assert_eq!(layer.merges_in_flight.load(Relaxed), 0);
    }

    /// `pick_unclaimed`: with no two neighbours free and no pass in flight
    /// to wait for, the oldest unclaimed segment is evicted whole.
    #[test]
    fn a_pass_that_finds_no_run_evicts_an_unclaimed_segment() {
        let (layer, hashtable, ids) = chain(6);
        claim(&layer, &[ids[0], ids[1], ids[3]]);
        let before = free(&layer);
        assert!(matches!(
            layer.evict_nonblocking(&hashtable),
            EvictResult::Freed | EvictResult::Deferred
        ));
        assert_eq!(free(&layer), before + 1);
        assert_ne!(state(&layer, ids[2]), State::Sealed, "evicted whole");
    }

    /// Passes that keep ending on another thread while one more stays in
    /// flight, until `stop`.
    fn passes_ending(layer: &TtlLayer, stop: &std::sync::atomic::AtomicBool) {
        let _held = MergeInFlight::enter(layer);
        while !stop.load(Relaxed) {
            drop(MergeInFlight::enter(layer));
            std::thread::yield_now();
        }
    }

    /// The wait: with no run to claim and a pass in flight, a pass waits
    /// for it rather than evict a segment whole, hot items included; the
    /// wait is not an eviction.
    #[test]
    #[cfg_attr(
        miri,
        ignore = "another thread ends passes while this one waits on the clock: too slow under Miri"
    )]
    fn a_pass_waits_for_one_in_flight_before_it_evicts_a_segment_whole() {
        // On a loaded machine the thread that ends passes may not run
        // within the wait's millisecond: some runs evict whole, each on a
        // new layer, and one that waits is what is asked for.
        let waited = (0..50).any(|_| {
            let (layer, hashtable, ids) = chain(6);
            claim(&layer, &[ids[0], ids[1], ids[3]]);
            let before = free(&layer);
            let stop = std::sync::atomic::AtomicBool::new(false);
            let result = std::thread::scope(|s| {
                s.spawn(|| passes_ending(&layer, &stop));
                while layer.merges_in_flight.load(Relaxed) == 0 {
                    std::thread::yield_now();
                }
                let result = layer.evict_nonblocking(&hashtable);
                stop.store(true, Relaxed);
                result
            });
            let waited = matches!(result, EvictResult::Waited);
            if waited {
                assert_eq!(free(&layer), before, "a wait evicts nothing");
                assert_eq!(state(&layer, ids[2]), State::Sealed, "evicted whole");
                assert_eq!(state(&layer, ids[4]), State::Sealed, "evicted whole");
            }
            waited
        });
        assert!(waited, "no pass waited in 50 runs");
    }

    /// With every segment held and nothing to evict whole, the pass waits
    /// for one to end, within its bound, and keeps no spare.
    #[test]
    #[cfg_attr(
        miri,
        ignore = "another thread ends passes while this one waits on the clock: too slow under Miri"
    )]
    fn a_pass_that_finds_every_segment_held_waits_for_one_to_end() {
        let (layer, hashtable, ids) = chain(6);
        claim(&layer, &ids[..5]);
        let before = free(&layer);
        assert!(
            matches!(
                layer.evict_nonblocking(&hashtable),
                EvictResult::NoCandidate
            ),
            "no pass in flight: nothing to wait for"
        );
        assert_eq!(free(&layer), before, "the spare was not given back");
        let pass = MergeInFlight::enter(&layer);
        let started = std::time::Instant::now();
        assert!(matches!(
            layer.evict_nonblocking(&hashtable),
            EvictResult::NoCandidate
        ));
        assert!(started.elapsed() >= MERGE_WAIT, "did not wait");
        drop(pass);
        // A write's budget is spent by its first wait: the next returns at
        // once.
        let pass = MergeInFlight::enter(&layer);
        {
            let _budget = MergeWaitBudget::begin();
            assert!(!layer.await_merge_pass());
            let started = std::time::Instant::now();
            assert!(!layer.await_merge_pass());
            assert!(started.elapsed() < MERGE_WAIT, "waited past the budget");
        }
        drop(pass);
        let stop = std::sync::atomic::AtomicBool::new(false);
        let woke = std::thread::scope(|s| {
            s.spawn(|| passes_ending(&layer, &stop));
            let woke = (0..10_000)
                .any(|_| matches!(layer.evict_nonblocking(&hashtable), EvictResult::Waited));
            stop.store(true, Relaxed);
            woke
        });
        assert!(woke);
        assert_eq!(free(&layer), before);
    }

    /// da0e191: a deferring write whose pass finds no spare, with no pass
    /// in flight to free one, evicts a segment whole at once: nothing else
    /// will free space. Giving up for contention there, the write waited
    /// and made a second round for nothing.
    #[test]
    fn a_deferring_pass_with_no_spare_and_none_in_flight_evicts_whole() {
        let (layer, hashtable, ids) = chain(6);
        let mut reserved = Vec::new();
        while let Some(id) = layer.pool.reserve_spare() {
            reserved.push(id);
        }
        assert!(!reserved.is_empty());
        let result = {
            let _budget = MergeWaitBudget::begin_deferring();
            layer.evict_nonblocking(&hashtable)
        };
        assert!(
            matches!(result, EvictResult::Freed | EvictResult::Deferred),
            "{result:?}"
        );
        assert_ne!(state(&layer, ids[0]), State::Sealed, "evicted whole");
        for id in reserved {
            layer.pool.release(id);
        }
    }

    /// The layer's `evict` answers `true` only when it freed a segment: not
    /// after a wait for another thread's pass, which freed none.
    #[test]
    #[cfg_attr(
        miri,
        ignore = "another thread ends passes while this one waits on the clock: too slow under Miri"
    )]
    fn evict_is_false_after_a_wait_that_freed_nothing() {
        let (layer, hashtable, ids) = chain(6);
        claim(&layer, &ids[..5]);
        let before = free(&layer);
        let stop = std::sync::atomic::AtomicBool::new(false);
        let evicted = std::thread::scope(|s| {
            s.spawn(|| passes_ending(&layer, &stop));
            while layer.merges_in_flight.load(Relaxed) == 0 {
                std::thread::yield_now();
            }
            let evicted = (0..1_000).filter(|_| layer.evict(&hashtable)).count();
            stop.store(true, Relaxed);
            evicted
        });
        assert_eq!(evicted, 0);
        assert_eq!(free(&layer), before);
    }

    /// A write that finds other passes holding every run it could merge,
    /// and that fits the segment being written, is stored without a wait or
    /// an eviction: those passes free the segment the next write needs.
    /// Evicting a segment whole first, as each writer did that found the
    /// layer short, evicted more than was needed, hot items included.
    #[test]
    fn a_write_that_fits_evicts_nothing_round_passes_of_other_threads() {
        use crate::cache::{CacheLayer, TieredCacheBuilder};
        let layer = TtlLayerBuilder::new()
            .layer_id(0)
            .pool_id(0)
            .segment_size(64 * 1024)
            .heap_size(16 * 64 * 1024)
            .config(
                LayerConfig::new()
                    .with_eviction_strategy(EvictionStrategy::Merge(Default::default())),
            )
            .build()
            .expect("layer");
        let cache = TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(10)))
            .with_ttl_layer(layer)
            .build();
        let Some(CacheLayer::Ttl(layer)) = cache.layer(0) else {
            panic!("a TTL layer");
        };
        let value = vec![b'v'; 30_000];
        let mut i = 0;
        while layer.free_segment_count() > 1 {
            cache
                .set(format!("k{i}").as_bytes(), &value, b"", TTL)
                .expect("fill");
            i += 1;
        }
        let bucket = layer.buckets.get_bucket(TTL);
        let mut ids = vec![bucket.head().unwrap()];
        while let Some(next) = layer.pool.get(*ids.last().unwrap()).unwrap().next() {
            ids.push(next);
        }
        assert!(ids.len() >= 5, "{ids:?}");
        // Every segment but the tail and the third is held by other passes,
        // so no run of two is left, and the third could be evicted whole.
        let held: Vec<u32> = ids[..ids.len() - 1]
            .iter()
            .enumerate()
            .filter(|&(i, _)| i != 2)
            .map(|(_, &id)| id)
            .collect();
        claim(layer, &held);
        let _passes = MergeInFlight::enter(layer);
        let evicted = cache.stats().evictions.load(Relaxed);
        cache.set(b"small", b"x", b"", TTL).expect("the write fits");
        assert_eq!(cache.stats().evictions.load(Relaxed), evicted);
        assert_eq!(state(layer, ids[2]), State::Sealed, "evicted whole");
        assert!(cache.get(b"small").is_some());
    }

    /// A write that needs a new segment, while other threads' passes hold
    /// every one it could take for longer than its budget of `MERGE_WAIT`,
    /// waits once more, for up to `MERGE_WAIT_LAST`, for one of them to
    /// end, rather than be refused.
    #[test]
    #[cfg_attr(
        miri,
        ignore = "another thread ends passes while this one waits on the clock: too slow under Miri"
    )]
    fn a_write_that_would_be_refused_waits_once_more_for_a_pass() {
        use crate::cache::{CacheLayer, TieredCacheBuilder};
        use std::sync::atomic::AtomicBool;
        let stored = (0..10).any(|_| {
            let layer = TtlLayerBuilder::new()
                .layer_id(0)
                .pool_id(0)
                .segment_size(64 * 1024)
                .heap_size(16 * 64 * 1024)
                .config(
                    LayerConfig::new()
                        .with_eviction_strategy(EvictionStrategy::Merge(Default::default())),
                )
                .build()
                .expect("layer");
            let cache = TieredCacheBuilder::new(Arc::new(MultiChoiceHashtable::new(10)))
                .with_ttl_layer(layer)
                .build();
            let Some(CacheLayer::Ttl(layer)) = cache.layer(0) else {
                panic!("a TTL layer");
            };
            let value = vec![b'v'; 30_000];
            let mut i = 0;
            while layer.free_segment_count() > 1 || layer.write_segment_has_room(TTL, 3, 60_000, 0)
            {
                cache
                    .set(format!("k{i}").as_bytes(), &value, b"", TTL)
                    .expect("fill");
                i += 1;
            }
            let bucket = layer.buckets.get_bucket(TTL);
            let mut ids = vec![bucket.head().unwrap()];
            while let Some(next) = layer.pool.get(*ids.last().unwrap()).unwrap().next() {
                ids.push(next);
            }
            let held = ids[..ids.len() - 1].to_vec();
            claim(layer, &held);
            // The spares of the passes in flight: no free segment is left.
            let spares: Vec<u32> = std::iter::from_fn(|| layer.pool.reserve_spare()).collect();
            let spares = &spares;
            let (waiting, stop) = (Arc::new(AtomicBool::new(false)), AtomicBool::new(false));
            std::thread::scope(|s| {
                let (stop, held) = (&stop, &held);
                let helper_waiting = Arc::clone(&waiting);
                let in_flight = MergeInFlight::enter(layer);
                s.spawn(move || {
                    // A pass that ends once the writer is in its last wait,
                    // and gives its candidates back; another stays in flight.
                    let _other = MergeInFlight::enter(layer);
                    while !helper_waiting.load(Relaxed) && !stop.load(Relaxed) {
                        std::thread::yield_now();
                    }
                    std::thread::sleep(Duration::from_millis(1));
                    for &id in held {
                        layer.pool.get(id).unwrap().cas_metadata(
                            State::Relinking,
                            State::Sealed,
                            None,
                            None,
                        );
                    }
                    for &id in spares {
                        layer.pool.release(id);
                    }
                    drop(in_flight);
                    while !stop.load(Relaxed) {
                        std::thread::yield_now();
                    }
                });
                let _hook = interpose::install(Box::new(move |phase| {
                    if phase == interpose::ENSURE_SPACE_LAST_WAIT {
                        waiting.store(true, Relaxed);
                    }
                }));
                let stored = cache.set(b"big", &[b'b'; 60_000], b"", TTL).is_ok();
                stop.store(true, Relaxed);
                stored
            })
        });
        assert!(stored, "refused in each of 10 tries");
    }

    /// A pass that loses every round gives its spare back before it evicts
    /// a segment whole.
    #[test]
    fn a_pass_that_loses_every_claim_gives_its_spare_back() {
        let (layer, hashtable, ids) = chain(12);
        let before = free(&layer);
        let (rival, chain_ids) = (Arc::clone(&layer), ids.clone());
        let mut round = 0;
        let _hook = interpose::install(Box::new(move |phase| {
            if phase == interpose::RELOCATE_BEFORE_CLAIM {
                claim(&rival, &chain_ids[2 * round..2 * round + 2]);
                round += 1;
            }
        }));
        assert!(layer.evict(&hashtable));
        assert_eq!(free(&layer), before + 1);
        assert_eq!(ended(&layer), 0, "no pass ran");
        assert_eq!(layer.merges_in_flight.load(Relaxed), 0);
    }
}
