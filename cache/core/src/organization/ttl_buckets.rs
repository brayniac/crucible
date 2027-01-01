//! TTL-based segment organization with doubly-linked bucket chains.
//!
//! This module organizes segments by their expiration time (TTL) using 1024 buckets
//! with logarithmic time ranges. Each bucket maintains a doubly-linked list of
//! segments ordered by expiration time.
//!
//! # Bucket Structure
//!
//! The 1024 buckets are organized in 4 ranges with different granularities:
//!
//! ```text
//! Range 0: Buckets 0-255   (256 buckets, 8s each)    = TTLs 0-2047s
//! Range 1: Buckets 256-511 (256 buckets, 128s each)  = TTLs 2048-34815s
//! Range 2: Buckets 512-767 (256 buckets, 2048s each) = TTLs 34816-559103s
//! Range 3: Buckets 768-1023(256 buckets, 32768s each)= TTLs 559104-8947711s
//! ```
//!
//! # Segment Chain
//!
//! Each bucket maintains a doubly-linked list of segments:
//!
//! ```text
//! TtlBucket
//! +--------+     +------------+     +------------+     +------------+
//! | head --|---->| Segment A  |<--->| Segment B  |<--->| Segment C  |
//! | tail --|------------------------------- ... ----->| (Live)     |
//! +--------+     | (Sealed)   |     | (Sealed)   |     +------------+
//!                | oldest     |     |            |     | newest     |
//!                +------------+     +------------+     +------------+
//! ```
//!
//! - Head: oldest segment (expires first, evicted first)
//! - Tail: newest segment; Live and accepting writes until it fills or its
//!   segment-level expiry passes

use crate::pool::RamPool;
use crate::segment::Segment;
use crate::state::{INVALID_SEGMENT_ID, State};
use crate::sync::{AtomicU32, AtomicU64, Ordering};
use parking_lot::Mutex;
use std::time::Duration;

// TTL bucket configuration constants
const N_BUCKET_PER_STEP_N_BIT: usize = 8;
const N_BUCKET_PER_STEP: usize = 1 << N_BUCKET_PER_STEP_N_BIT; // 256 buckets per step

const TTL_BUCKET_INTERVAL_N_BIT_1: usize = 3; // 8 second intervals
const TTL_BUCKET_INTERVAL_N_BIT_2: usize = 7; // 128 second intervals
const TTL_BUCKET_INTERVAL_N_BIT_3: usize = 11; // 2048 second intervals
const TTL_BUCKET_INTERVAL_N_BIT_4: usize = 15; // 32768 second intervals

const TTL_BUCKET_INTERVAL_1: usize = 1 << TTL_BUCKET_INTERVAL_N_BIT_1; // 8
const TTL_BUCKET_INTERVAL_2: usize = 1 << TTL_BUCKET_INTERVAL_N_BIT_2; // 128
const TTL_BUCKET_INTERVAL_3: usize = 1 << TTL_BUCKET_INTERVAL_N_BIT_3; // 2048
const TTL_BUCKET_INTERVAL_4: usize = 1 << TTL_BUCKET_INTERVAL_N_BIT_4; // 32768

const TTL_BOUNDARY_1: i32 = 1 << (TTL_BUCKET_INTERVAL_N_BIT_1 + N_BUCKET_PER_STEP_N_BIT); // 2048
const TTL_BOUNDARY_2: i32 = 1 << (TTL_BUCKET_INTERVAL_N_BIT_2 + N_BUCKET_PER_STEP_N_BIT); // 32768
const TTL_BOUNDARY_3: i32 = 1 << (TTL_BUCKET_INTERVAL_N_BIT_3 + N_BUCKET_PER_STEP_N_BIT); // 524288

/// Total number of TTL buckets.
pub const MAX_TTL_BUCKETS: usize = N_BUCKET_PER_STEP * 4; // 1024 total buckets
const MAX_TTL_BUCKET_IDX: usize = MAX_TTL_BUCKETS - 1;

/// Error type for TTL bucket operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TtlBucketError {
    /// Segment ID was invalid or not found in pool.
    InvalidSegmentId,
    /// Segment is not in the expected state.
    InvalidState,
    /// Failed to transition segment state.
    StateTransitionFailed,
    /// Bucket is empty.
    EmptyBucket,
    /// The head is the bucket's only segment, which only expiry and
    /// [`TtlBucket::evict_sole_segment`] evict.
    CannotEvictLiveSegment,
    /// Cannot remove head segment directly (use evict_head instead).
    CannotRemoveHead,
    /// Segment has active readers.
    ActiveReaders,
}

/// A [`TtlBucket::next_to_merge`] that means "no cursor -- start at the head".
///
/// Not zero: zero is a legitimate `(generation 0, segment 0)` pair.
pub const NO_MERGE_CURSOR: u64 = u64::MAX;

/// The step splitmix64 advances its state by. Any odd constant does; this one
/// is the golden-ratio word the algorithm is usually written with.
const RNG_STEP: u64 = 0x9E37_79B9_7F4A_7C15;

/// TTL buckets manager for organizing segments by expiration time.
pub struct TtlBuckets {
    buckets: Box<[TtlBucket]>,

    /// State for the eviction-time random choices, seeded by the layer.
    ///
    /// This used to be `SystemTime::now().as_nanos()`, read fresh inside
    /// `select_bucket_for_eviction`. A wall clock in the eviction path makes
    /// every randomised policy irreproducible: the same trace replayed twice
    /// takes different victims, so miss ratios stop being comparable between
    /// runs, machines and builds. A counter stepped by the cache's own
    /// operations gives the same spread and replays identically (#156).
    rng: AtomicU64,

    /// Nonzero once a write found its bucket's tail full and the pool empty,
    /// until a sole segment is next evicted or the buckets are reset. See
    /// [`Self::evict_oldest_sole_segment_if_refused`].
    ///
    /// Nothing else clears it: it outlives an ordinary eviction or an
    /// expiry that freed a segment after the refusal. That costs at most
    /// one sole eviction later, once the layer has no free segment again and
    /// no bucket holds two, and the one that eviction clears it.
    refused: AtomicU32,
}

impl TtlBuckets {
    /// Create a new set of TTL buckets with the default eviction seed.
    pub fn new() -> Self {
        Self::with_seed(crate::config::DEFAULT_EVICTION_SEED)
    }

    /// Create a new set of TTL buckets seeding eviction randomness with
    /// `seed`.
    ///
    /// See [`LayerConfig::with_eviction_seed`] for why this is a knob rather
    /// than a constant.
    ///
    /// [`LayerConfig::with_eviction_seed`]: crate::config::LayerConfig::with_eviction_seed
    pub fn with_seed(seed: u64) -> Self {
        let intervals = [
            TTL_BUCKET_INTERVAL_1,
            TTL_BUCKET_INTERVAL_2,
            TTL_BUCKET_INTERVAL_3,
            TTL_BUCKET_INTERVAL_4,
        ];

        let mut buckets = Vec::with_capacity(intervals.len() * N_BUCKET_PER_STEP);

        for (i, interval) in intervals.iter().enumerate() {
            for j in 0..N_BUCKET_PER_STEP {
                // The bottom of the range this bucket holds, which is the
                // shortest TTL any of its items carries: a TTL layer judges
                // expiry per segment, so stamping a segment with anything
                // longer serves those items past their TTL. Bucket 0 holds
                // 0..interval, and 1 keeps its segments' deadline in the
                // future rather than at the moment they are created.
                let ttl_secs = (interval * j).max(1) as u64;
                let ttl = Duration::from_secs(ttl_secs);
                let index = (i * N_BUCKET_PER_STEP + j) as u16;
                let bucket = TtlBucket::new(ttl, index);
                buckets.push(bucket);
            }
        }

        let buckets = buckets.into_boxed_slice();
        Self {
            buckets,
            rng: AtomicU64::new(seed),
            refused: AtomicU32::new(0),
        }
    }

    /// Record that a write into this layer was refused for want of a
    /// segment: its bucket's tail had no room and the pool had no free
    /// segment. Not for any other refusal: the io_uring tier's want of a
    /// write buffer is answered by a flush, not an eviction.
    pub fn note_refused(&self) {
        self.refused.store(1, Ordering::Relaxed);
    }

    /// Record that a sole segment was evicted, which answers any refusal
    /// recorded before it. For an eviction of a sole segment that did not
    /// go through [`Self::evict_oldest_sole_segment`].
    pub fn note_sole_evicted(&self) {
        self.refused.store(0, Ordering::Relaxed);
    }

    /// Whether a write was refused since a sole segment was last evicted
    /// (or the buckets were reset).
    pub fn refused(&self) -> bool {
        self.refused.load(Ordering::Relaxed) != 0
    }

    /// The next value in this instance's eviction randomness stream.
    ///
    /// A Weyl step plus splitmix64's finalizer: one `fetch_add`, so
    /// concurrent callers get distinct inputs rather than racing a
    /// load-modify-store, and a single-threaded replay gets the same
    /// sequence every time.
    pub fn next_random(&self) -> u64 {
        let mut z = self.rng.fetch_add(RNG_STEP, Ordering::Relaxed);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Get the bucket index for a given TTL duration.
    pub fn get_bucket_index(&self, ttl: Duration) -> usize {
        // `as i32` alone wraps a TTL of 2^31 s or more negative; clamped,
        // every TTL from 8,355,840 s up maps to the last bucket.
        let ttl_secs = ttl.as_secs().min(i32::MAX as u64) as i32;

        if ttl_secs <= 0 {
            return 0; // A zero TTL uses the first bucket.
        }

        // Branchless bucket index calculation
        let idx1 = (ttl_secs >> TTL_BUCKET_INTERVAL_N_BIT_1) as usize;
        let idx2 = (ttl_secs >> TTL_BUCKET_INTERVAL_N_BIT_2) as usize + N_BUCKET_PER_STEP;
        let idx3 = (ttl_secs >> TTL_BUCKET_INTERVAL_N_BIT_3) as usize + N_BUCKET_PER_STEP * 2;
        let idx4 = (ttl_secs >> TTL_BUCKET_INTERVAL_N_BIT_4) as usize + N_BUCKET_PER_STEP * 3;

        let mask1 = ((ttl_secs < TTL_BOUNDARY_1) as usize).wrapping_neg();
        let mask2 = ((TTL_BOUNDARY_1..TTL_BOUNDARY_2).contains(&ttl_secs) as usize).wrapping_neg();
        let mask3 = ((TTL_BOUNDARY_2..TTL_BOUNDARY_3).contains(&ttl_secs) as usize).wrapping_neg();
        let mask4 = ((ttl_secs >= TTL_BOUNDARY_3) as usize).wrapping_neg();

        let result = (idx1 & mask1) | (idx2 & mask2) | (idx3 & mask3) | (idx4 & mask4);
        result.min(MAX_TTL_BUCKET_IDX)
    }

    /// Get the bucket for a given TTL duration.
    pub fn get_bucket(&self, ttl: Duration) -> &TtlBucket {
        let idx = self.get_bucket_index(ttl);
        &self.buckets[idx]
    }

    /// Get a bucket by its index.
    pub fn get_bucket_by_index(&self, index: usize) -> &TtlBucket {
        &self.buckets[index.min(MAX_TTL_BUCKET_IDX)]
    }

    /// Get the number of buckets.
    pub fn bucket_count(&self) -> usize {
        self.buckets.len()
    }

    /// Iterate over all buckets.
    pub fn iter(&self) -> impl Iterator<Item = &TtlBucket> {
        self.buckets.iter()
    }

    /// Count total segments across all buckets.
    pub fn total_segment_count(&self) -> usize {
        self.buckets.iter().map(|b| b.segment_count()).sum()
    }

    /// Select a bucket for eviction using weighted random selection.
    ///
    /// Buckets with more segments are more likely to be selected.
    /// Returns the bucket index and reference, or None if all buckets are empty.
    pub fn select_bucket_for_eviction(&self) -> Option<(usize, &TtlBucket)> {
        self.select_bucket_for_eviction_with(self.next_random())
    }

    /// [`select_bucket_for_eviction`] with the random draw supplied.
    ///
    /// Splitting the draw out lets a test sweep the whole draw space and say
    /// which buckets the rule can and cannot reach, instead of asserting on
    /// one sample of it.
    ///
    /// [`select_bucket_for_eviction`]: Self::select_bucket_for_eviction
    pub fn select_bucket_for_eviction_with(&self, draw: u64) -> Option<(usize, &TtlBucket)> {
        // First pass: count total segments
        let total: usize = self.buckets.iter().map(|b| b.segment_count()).sum();
        if total == 0 {
            return None;
        }

        // Simple random selection weighted by segment count
        let random = (draw % total as u64) as usize;

        // Walk through buckets accumulating counts until we hit the random target
        let mut accumulated = 0;
        for (idx, bucket) in self.buckets.iter().enumerate() {
            let count = bucket.segment_count();
            accumulated += count;
            if accumulated > random && count > 0 {
                // Need at least 2 segments to evict (keep tail Live)
                if count >= 2 {
                    return Some((idx, bucket));
                }
            }
        }

        // Fallback: find any bucket with >= 2 segments
        for (idx, bucket) in self.buckets.iter().enumerate() {
            if bucket.segment_count() >= 2 {
                return Some((idx, bucket));
            }
        }

        None
    }

    /// Detach the oldest segment that is its bucket's only one, when no
    /// bucket holds two or more, leaving it `Draining` for the caller to
    /// sweep and free. Returns `None` when some bucket holds two (ordinary
    /// eviction can take from it), when every bucket is empty, and when the
    /// chosen segment could not be taken.
    ///
    /// [`Self::select_bucket_for_eviction`] picks only from buckets holding
    /// two or more segments, so when each segment in use is the only one of
    /// a different TTL bucket, it finds nothing and a full layer can evict
    /// nothing until one of those segments expires. A segment of items with
    /// no TTL never does. Items whose TTLs drift (each APPEND files its item
    /// one bucket lower) or a workload with many TTLs reach that state.
    ///
    /// Age is [`Segment::create_seq`]. A segment with an append pin is
    /// skipped, and [`TtlBucket::evict_sole_segment`] checks again after
    /// sealing. That protects a writer only while it holds its pin until its
    /// entry is published, as the RAM layers' writers do. The disk layers
    /// drop it when their append returns, so a demotion into a disk tier can
    /// publish after the sweep passed its item; `TieredCache`'s demoter then
    /// sees the segment taken and unlinks the entry, and the item is lost as
    /// the rest of the segment is.
    pub fn evict_oldest_sole_segment<P: RamPool>(&self, pool: &P) -> Option<u32>
    where
        P::Segment: Segment,
    {
        let mut oldest: Option<(u32, usize, u32)> = None;
        for (index, bucket) in self.buckets.iter().enumerate() {
            match bucket.segment_count() {
                0 => continue,
                1 => {}
                _ => return None,
            }
            let Some(head) = bucket.head() else {
                continue;
            };
            let Some(segment) = pool.get(head) else {
                continue;
            };
            if segment.append_pins_seqcst() > 0 {
                continue;
            }
            let seq = segment.create_seq();
            if oldest.is_none_or(|(best, _, _)| crate::slice_segment::is_older(seq, best)) {
                oldest = Some((seq, index, head));
            }
        }
        let (_, index, head) = oldest?;
        let evicted = self
            .get_bucket_by_index(index)
            .evict_sole_segment(pool, head)
            .ok();
        if evicted.is_some() {
            self.refused.store(0, Ordering::Relaxed);
        }
        evicted
    }

    /// As [`Self::evict_oldest_sole_segment`], only when a write was refused
    /// since a sole segment was last evicted ([`Self::note_refused`]).
    ///
    /// For a layer that is written to when it is full: layer 1 and the disk
    /// tiers. A layer with no free segment can still take writes while its
    /// buckets' tails have room, so "no free segment" is not a reason to
    /// evict a segment that is its bucket's only one: with items spread over
    /// as many TTL ranges as there are segments, every such pass would evict
    /// the oldest, hot items included, and a disk tier with free segments
    /// would be emptied by a pass that found nothing in RAM. A refused write
    /// is: without the eviction every later one is refused too. The record
    /// is not cleared by an ordinary eviction or an expiry (see the field
    /// `refused`), so it can allow one sole eviction more than the refusals
    /// since need, or one per thread when several evict at once.
    pub fn evict_oldest_sole_segment_if_refused<P: RamPool>(&self, pool: &P) -> Option<u32>
    where
        P::Segment: Segment,
    {
        if !self.refused() {
            return None;
        }
        self.evict_oldest_sole_segment(pool)
    }

    /// Return every bucket to its freshly constructed state.
    ///
    /// For a reset only. The caller must have already made the segments
    /// unreachable -- this drops the buckets' references to them without
    /// touching their state, so calling it while the chains are live would
    /// strand every segment they name.
    pub fn reset(&self) {
        for bucket in self.buckets.iter() {
            bucket.reset();
        }
        // A write refused before the reset says nothing of the empty layer.
        self.refused.store(0, Ordering::Relaxed);
    }

    /// Select merge candidates from a bucket.
    ///
    /// Returns the N oldest segment IDs from the given bucket.
    /// Used for merge eviction which combines multiple segments.
    ///
    /// The N are consecutive `Sealed` segments: a segment another pass has
    /// claimed (`Relinking`) is stepped over, with the run started again
    /// after it, and the walk stops after 64 segments. Fewer than N are
    /// returned when the walk finds no such run.
    pub fn select_merge_candidates<P: RamPool>(
        &self,
        bucket_index: usize,
        count: usize,
        pool: &P,
    ) -> Vec<u32>
    where
        P::Segment: Segment,
    {
        self.select_unclaimed_merge_candidates(bucket_index, count, pool)
            .0
    }

    /// As [`Self::select_merge_candidates`], and whether a segment that was
    /// not `Sealed` was stepped over to find them.
    ///
    /// Several threads that need space at once all pick the same bucket's
    /// cursor or head. Returning the same two segments to each made every
    /// one but the first lose its claim and give up its eviction attempt,
    /// for the length of the first one's pass (CRUCIBLE-179). Stepping over
    /// the claimed run gives each the next run instead. The walk is bounded
    /// by `MERGE_WALK_MAX` segments, and reads the chain without its
    /// mutex, as the walk always has: every candidate is checked again
    /// after it is claimed.
    ///
    /// With the flag set and too few candidates, the bucket had segments to
    /// merge that other passes hold; the caller can look elsewhere rather
    /// than fall back as it does for a short chain.
    pub(crate) fn select_unclaimed_merge_candidates<P: RamPool>(
        &self,
        bucket_index: usize,
        count: usize,
        pool: &P,
    ) -> (Vec<u32>, bool)
    where
        P::Segment: Segment,
    {
        let bucket = &self.buckets[bucket_index.min(MAX_TTL_BUCKET_IDX)];
        let index = bucket.index();

        let head = match bucket.head() {
            Some(id) => id,
            None => return (Vec::new(), false),
        };
        let tail = bucket.tail().unwrap_or(INVALID_SEGMENT_ID);
        let skipped = std::cell::Cell::new(false);

        // Walk to `count` consecutive `Sealed` segments from `start`,
        // stopping before the live tail. A segment in any other state is
        // claimed by another pass or mid-transition, and its claim would
        // fail; the run starts again after it.
        let walk = |start: u32| {
            let mut candidates = Vec::with_capacity(count);
            let mut current = start;
            let mut steps = 0;
            while candidates.len() < count
                && current != INVALID_SEGMENT_ID
                && current != tail
                && steps < MERGE_WALK_MAX
            {
                steps += 1;
                let Some(segment) = pool.get(current) else {
                    break;
                };
                if segment.state() == State::Sealed {
                    candidates.push(current);
                } else {
                    candidates.clear();
                    skipped.set(true);
                }
                current = segment.next().unwrap_or(INVALID_SEGMENT_ID);
            }
            candidates
        };

        // The cursor is a hint, never a promise: it is read without the chain
        // mutex, and the segment it names can have been merged away, released
        // or reserved into another bucket since it was written. Every way of
        // being wrong ends the same -- start at the head instead.
        if let Some((id, generation)) = bucket.merge_cursor() {
            // No explicit "is it the tail" check: a walk starting on the tail
            // stops before pushing anything, and the length guard below turns
            // that into a wrap. Testing it here would be a branch no input can
            // distinguish.
            let usable = pool.get(id).is_some_and(|segment| {
                segment.generation() == generation && segment.bucket_id() == Some(index)
            });

            if usable {
                let candidates = walk(id);
                // The cursor is only worth following if it can supply the
                // whole pass. Near the tail it has run out of chain, and a
                // short pass frees less than a full one from the head, so
                // wrap instead of spending the pass there.
                //
                // `count`, not a literal 2: CLOCK merges one segment at a
                // time, and a literal would make its cursor unusable -- every
                // pass would fall back to the head and re-sweep the same
                // segment, which is the opposite of a clock hand.
                if candidates.len() >= count {
                    return (candidates, skipped.get());
                }
            } else {
                // Stale. Clear it so the next pass does not pay the lookup
                // again to reach the same conclusion.
                bucket.clear_merge_cursor();
            }
        }

        let candidates = walk(head);
        (candidates, skipped.get())
    }
}

/// How many segments [`TtlBuckets::select_unclaimed_merge_candidates`]
/// walks to find a run it can claim.
///
/// Each thread evicting at once holds one run of `min_segments` (two by
/// default), so 64 steps over the runs of 16 such threads at two segments
/// and of 8 at four. A longer walk finds a run in a chain held further
/// along, at the cost of reading more segment headers without the chain's
/// mutex; a thread that finds none waits, bounded, for a pass in flight to
/// end, and only then evicts one whole segment.
pub(crate) const MERGE_WALK_MAX: usize = 64;

impl Default for TtlBuckets {
    fn default() -> Self {
        Self::new()
    }
}

/// A single TTL bucket containing a chain of segments.
pub struct TtlBucket {
    /// The TTL duration for this bucket (minimum TTL for items in this bucket).
    ttl: Duration,
    /// Bucket index (0-1023).
    index: u16,
    /// Head of the segment chain (oldest segment).
    head: AtomicU32,
    /// Tail of the segment chain (newest segment).
    tail: AtomicU32,
    /// Number of segments in this bucket.
    segment_count: AtomicU32,
    /// Where the next merge pass should start, as `(generation << 32) | id`.
    ///
    /// [`NO_MERGE_CURSOR`] means "start at the head". A merge advances this
    /// to the segment immediately tailward of the one it just wrote, so the
    /// next pass does not re-judge what the last pass just kept.
    ///
    /// # Why this is not optional
    ///
    /// The merge spare is installed at the head, so without a cursor every
    /// pass re-judges the same oldest region and the retention test -- a
    /// frequency test -- never reaches the rest of the chain. That is
    /// evicting oldest-first with extra copying: on a trace with no reuse
    /// (zero judged items at frequency >= 16, and a miss ratio identical at
    /// 4MB and 8MB) it measured the same as [`EvictionStrategy::Fifo`] to
    /// four decimals on both miss ratios.
    ///
    /// With the cursor the same test sweeps the whole chain. On a trace
    /// where 36% of judged items reach frequency 16, `Fifo`, head-always
    /// merge and this measured 0.7666 / 0.7524 / 0.5899 miss: running the
    /// test at all bought 0.0142, letting it sweep bought a further 0.1625.
    ///
    /// Across 18 evicting positions on 9 traces, heaps 4MB-215MB, the cursor
    /// improved request miss on 14 and byte miss on 15, median -0.0196 and
    /// -0.0227. Sorting those positions by the share of judged items at
    /// frequency >= 16 separates the sign with no overlap: the three that
    /// preferred head-always sit at 0.00%, 0.00% and 0.67%, and every
    /// position at 3.09% or above preferred the cursor. A workload below
    /// that line has no reuse for merge to find and wants
    /// [`EvictionStrategy::Fifo`], not a merge policy.
    ///
    /// [`EvictionStrategy::Fifo`]: crate::config::EvictionStrategy::Fifo
    ///
    /// The generation is carried because a bare segment id is an ABA hazard:
    /// the segment can be released and reserved into a different bucket
    /// before the cursor is read again. [`Segment::generation`] is bumped on
    /// every `Free -> Reserved` transition, so a mismatch means the id was
    /// reused and the cursor is stale. It is 16 bits and does wrap, but a
    /// false match also has to survive the bucket and state checks in
    /// [`TtlBuckets::select_merge_candidates`], and the only cost of getting
    /// it wrong is starting a merge in the wrong place.
    next_to_merge: AtomicU64,
    /// What a TTL layer's review of this bucket's only segment last saw of
    /// it, so the next review can tell whether it took writes since: see
    /// [`Self::review_mark`]. 0 when none.
    review_mark: AtomicU64,
    /// Mutex for serializing chain modifications.
    chain_mutex: Mutex<()>,
}

/// What [`TtlBucket::append_segment_after_reporting`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Appended {
    /// The segment was linked as the new tail.
    Linked {
        /// The old tail and its generation, read under the chain mutex, if
        /// the link moved it from `Live` to `Sealed`. A caller acting on
        /// the seal after the mutex is released checks the generation: the
        /// tail can have been evicted and reused since.
        sealed_tail: Option<(u32, u16)>,
    },
    /// Nothing was linked: another writer appended this writable tail since
    /// `seen_tail` was read. The caller still owns its segment.
    UseTail(u32),
}

impl TtlBucket {
    /// Create a new TTL bucket.
    fn new(ttl: Duration, index: u16) -> Self {
        Self {
            ttl,
            index,
            head: AtomicU32::new(INVALID_SEGMENT_ID),
            tail: AtomicU32::new(INVALID_SEGMENT_ID),
            segment_count: AtomicU32::new(0),
            next_to_merge: AtomicU64::new(NO_MERGE_CURSOR),
            review_mark: AtomicU64::new(0),
            chain_mutex: Mutex::new(()),
        }
    }

    /// Get the TTL duration for this bucket.
    pub fn ttl(&self) -> Duration {
        self.ttl
    }

    /// Get the bucket index.
    pub fn index(&self) -> u16 {
        self.index
    }

    /// Get the head segment ID.
    pub fn head(&self) -> Option<u32> {
        let h = self.head.load(Ordering::Acquire);
        if h == INVALID_SEGMENT_ID {
            None
        } else {
            Some(h)
        }
    }

    /// Get the tail segment ID.
    pub fn tail(&self) -> Option<u32> {
        let t = self.tail.load(Ordering::Acquire);
        if t == INVALID_SEGMENT_ID {
            None
        } else {
            Some(t)
        }
    }

    /// Get the number of segments in this bucket.
    pub fn segment_count(&self) -> usize {
        self.segment_count.load(Ordering::Relaxed) as usize
    }

    /// Where the next merge pass should start, if the cursor is set.
    ///
    /// Returns `(segment_id, generation)`. The caller must still check that
    /// the segment is in this bucket and mergeable -- see
    /// [`TtlBuckets::select_merge_candidates`].
    pub fn merge_cursor(&self) -> Option<(u32, u16)> {
        let packed = self.next_to_merge.load(Ordering::Acquire);
        if packed == NO_MERGE_CURSOR {
            return None;
        }
        Some((packed as u32, (packed >> 32) as u16))
    }

    /// Point the cursor at `segment_id`, stamped with `generation`.
    pub fn set_merge_cursor(&self, segment_id: u32, generation: u16) {
        if segment_id == INVALID_SEGMENT_ID {
            self.clear_merge_cursor();
            return;
        }
        let packed = ((generation as u64) << 32) | segment_id as u64;
        self.next_to_merge.store(packed, Ordering::Release);
    }

    /// Send the next merge pass back to the head.
    pub fn clear_merge_cursor(&self) {
        self.next_to_merge.store(NO_MERGE_CURSOR, Ordering::Release);
    }

    /// Check if the bucket is empty.
    pub fn is_empty(&self) -> bool {
        self.head.load(Ordering::Acquire) == INVALID_SEGMENT_ID
    }

    /// Return this bucket to its freshly constructed state.
    ///
    /// For a reset only. The caller must have already made the segments
    /// unreachable -- this drops the chain's references to them without
    /// touching their state, so calling it while the chain is live would
    /// strand every segment it names.
    pub fn reset(&self) {
        let _guard = self.chain_mutex.lock();
        self.head.store(INVALID_SEGMENT_ID, Ordering::Release);
        self.tail.store(INVALID_SEGMENT_ID, Ordering::Release);
        self.next_to_merge.store(NO_MERGE_CURSOR, Ordering::Release);
        self.review_mark.store(0, Ordering::Relaxed);
        self.segment_count.store(0, Ordering::Relaxed);
    }

    /// The mark the last review of this bucket's only segment left
    /// ([`Self::set_review_mark`]), or 0.
    ///
    /// A TTL layer records which segment it reviewed and how far it was
    /// written, and evicts a sole segment only when a later review finds
    /// the same mark: a range still written to would take a new segment as
    /// soon as its only one went, so evicting it frees nothing and loses
    /// its items. Read and written without the chain mutex: the mark
    /// holds the segment's age, so one left by another review matches
    /// nothing.
    pub fn review_mark(&self) -> u64 {
        self.review_mark.load(Ordering::Relaxed)
    }

    /// Record the mark for [`Self::review_mark`].
    pub fn set_review_mark(&self, mark: u64) {
        self.review_mark.store(mark, Ordering::Relaxed);
    }

    /// Append a segment to the tail of this bucket's chain.
    ///
    /// The segment must be in Reserved state. It will be transitioned
    /// through Linking to Live state.
    pub fn append_segment<P: RamPool>(
        &self,
        segment_id: u32,
        pool: &P,
    ) -> Result<(), TtlBucketError>
    where
        P::Segment: Segment,
    {
        let _guard = self.chain_mutex.lock();
        self.append_locked(segment_id, pool).map(|_| ())
    }

    /// As [`Self::append_segment`], unless the tail is no longer
    /// `seen_tail` and `writable` accepts it. Then nothing is linked and the
    /// tail's id is returned; the caller still owns `segment_id`.
    ///
    /// For a writer that found `seen_tail` full or unwritable: another
    /// writer that found the same can have appended a segment since, and
    /// appending a second one leaves the first nearly empty in the chain.
    /// The check is made under the chain mutex, so of several such writers
    /// one appends and the rest use its segment.
    pub fn append_segment_after<P: RamPool>(
        &self,
        segment_id: u32,
        seen_tail: Option<u32>,
        pool: &P,
        writable: impl Fn(&P::Segment) -> bool,
    ) -> Result<Option<u32>, TtlBucketError>
    where
        P::Segment: Segment,
    {
        match self.append_segment_after_reporting(segment_id, seen_tail, pool, writable)? {
            Appended::Linked { .. } => Ok(None),
            Appended::UseTail(tail) => Ok(Some(tail)),
        }
    }

    /// As [`Self::append_segment_after`], and when the segment is linked,
    /// says which tail, if any, the link moved from `Live` to `Sealed`.
    ///
    /// For a layer that must act on every seal of a segment it writes to:
    /// the io_uring disk layer queues a flush for each, and a tail sealed
    /// here was sealed by no writer, so no writer queued it.
    pub fn append_segment_after_reporting<P: RamPool>(
        &self,
        segment_id: u32,
        seen_tail: Option<u32>,
        pool: &P,
        writable: impl Fn(&P::Segment) -> bool,
    ) -> Result<Appended, TtlBucketError>
    where
        P::Segment: Segment,
    {
        let _guard = self.chain_mutex.lock();
        if let Some(tail) = self.tail()
            && Some(tail) != seen_tail
            && pool.get(tail).is_some_and(&writable)
        {
            return Ok(Appended::UseTail(tail));
        }
        self.append_locked(segment_id, pool)
            .map(|sealed_tail| Appended::Linked { sealed_tail })
    }

    /// [`Self::append_segment`]'s body, with the chain mutex held.
    ///
    /// Returns the old tail and its generation if the link moved it from
    /// `Live` to `Sealed`.
    fn append_locked<P: RamPool>(
        &self,
        segment_id: u32,
        pool: &P,
    ) -> Result<Option<(u32, u16)>, TtlBucketError>
    where
        P::Segment: Segment,
    {
        let segment = pool
            .get(segment_id)
            .ok_or(TtlBucketError::InvalidSegmentId)?;

        // Verify segment is Reserved
        if segment.state() != State::Reserved {
            return Err(TtlBucketError::InvalidState);
        }

        let current_tail = self.tail.load(Ordering::Acquire);

        if current_tail == INVALID_SEGMENT_ID {
            // Empty bucket - this segment becomes both head and tail
            // Transition: Reserved -> Linking
            if !segment.cas_metadata(
                State::Reserved,
                State::Linking,
                Some(INVALID_SEGMENT_ID),
                Some(INVALID_SEGMENT_ID),
            ) {
                return Err(TtlBucketError::StateTransitionFailed);
            }

            self.head.store(segment_id, Ordering::Release);
            self.tail.store(segment_id, Ordering::Release);

            // Transition: Linking -> Live
            segment.cas_metadata(State::Linking, State::Live, None, None);
            self.segment_count.fetch_add(1, Ordering::Relaxed);

            Ok(None)
        } else {
            // Non-empty bucket - append after current tail
            let tail_segment = pool
                .get(current_tail)
                .ok_or(TtlBucketError::InvalidSegmentId)?;

            // Link the old tail to the new segment, sealing it if it is Live.
            // A tail already sealed by its writer -- the io_uring disk layer
            // seals a full segment before it allocates the next -- still
            // needs the link, or the chain ends at it and eviction loses
            // every segment after the head.
            // The tail's state can change under the CAS (merge takes
            // `Sealed -> Relinking` outside this mutex), so re-read and retry.
            let linked = (0..8).find_map(|_| {
                let old_tail_state = tail_segment.state();
                let new_tail_state = if old_tail_state == State::Live {
                    State::Sealed
                } else {
                    old_tail_state
                };
                tail_segment
                    .cas_metadata(old_tail_state, new_tail_state, Some(segment_id), None)
                    .then_some(old_tail_state == State::Live)
            });
            let Some(sealed_live_tail) = linked else {
                return Err(TtlBucketError::StateTransitionFailed);
            };

            // Set up new segment: Reserved -> Linking with prev pointing to old tail
            if !segment.cas_metadata(
                State::Reserved,
                State::Linking,
                Some(INVALID_SEGMENT_ID),
                Some(current_tail),
            ) {
                return Err(TtlBucketError::StateTransitionFailed);
            }

            // Update tail pointer
            self.tail.store(segment_id, Ordering::Release);

            // Transition: Linking -> Live
            segment.cas_metadata(State::Linking, State::Live, None, None);
            self.segment_count.fetch_add(1, Ordering::Relaxed);

            // Read under the mutex: the old tail is in this chain, so not
            // free, and its generation is the incarnation just sealed.
            Ok(sealed_live_tail.then(|| (current_tail, tail_segment.generation())))
        }
    }

    /// Evict and remove the head segment from this bucket.
    ///
    /// The head must be `Sealed` and must not be the bucket's only segment:
    /// a sole segment is the newest in the bucket, and only expiry
    /// ([`Self::evict_expired_head`]) or [`Self::evict_sole_segment`] takes
    /// it.
    ///
    /// Returns the segment ID in Draining state (ready for clearing).
    /// The caller is responsible for waiting for readers, clearing items,
    /// and transitioning to Free state.
    pub fn evict_head_segment<P: RamPool>(&self, pool: &P) -> Result<u32, TtlBucketError>
    where
        P::Segment: Segment,
    {
        let _guard = self.chain_mutex.lock();
        self.evict_head_locked(pool, false)
    }

    /// Detach `segment_id` if it is a sealed segment of this bucket with no
    /// live items and no references.
    ///
    /// For a caller that frees the segment without sweeping it. The checks
    /// are made under the chain mutex, which every link and unlink of the
    /// bucket's segments takes, so the segment cannot be reused after them.
    pub fn detach_empty_segment<P: RamPool>(
        &self,
        pool: &P,
        segment_id: u32,
    ) -> Result<u32, TtlBucketError>
    where
        P::Segment: Segment,
    {
        let _guard = self.chain_mutex.lock();
        let segment = pool
            .get(segment_id)
            .ok_or(TtlBucketError::InvalidSegmentId)?;
        // The state before the bucket id, as in `remove_locked`.
        if segment.state() != State::Sealed
            || segment.bucket_id() != Some(self.index)
            || segment.ref_count_seqcst() > 0
            || segment.live_items() > 0
        {
            return Err(TtlBucketError::InvalidState);
        }
        if self.head.load(Ordering::Acquire) == segment_id {
            self.evict_head_locked(pool, false)
        } else {
            self.remove_locked(segment_id, pool)
        }
    }

    /// Evict the head segment if its segment-level expiry has passed at
    /// `now`, sealing it first if it is the bucket's only segment.
    ///
    /// The expiry is read under the chain mutex. `append_segment` links a
    /// segment under the same mutex after its `expire_at` is set, so a head
    /// freed and reused by this bucket since the caller looked at it is seen
    /// with its new expiry and left alone.
    ///
    /// Returns the segment ID in Draining state, as `evict_head_segment`.
    pub fn evict_expired_head<P: RamPool>(&self, pool: &P, now: u32) -> Result<u32, TtlBucketError>
    where
        P::Segment: Segment,
    {
        let _guard = self.chain_mutex.lock();

        let head = self.head.load(Ordering::Acquire);
        if head == INVALID_SEGMENT_ID {
            return Err(TtlBucketError::EmptyBucket);
        }
        let segment = pool.get(head).ok_or(TtlBucketError::InvalidSegmentId)?;
        let expire_at = segment.expire_at();
        if expire_at == 0 || now < expire_at {
            return Err(TtlBucketError::InvalidState);
        }
        // The only segment is the bucket's write target. Writers stop
        // choosing it once it has expired, so seal it here; otherwise a
        // bucket that receives no further writes keeps it allocated.
        if head == self.tail.load(Ordering::Acquire) {
            segment.cas_metadata(State::Live, State::Sealed, None, None);
        }
        self.evict_head_locked(pool, true)
    }

    /// Evict `segment_id` if it is this bucket's only segment, sealing it
    /// first if it is the Live write target.
    ///
    /// A writer that finds the segment sealed allocates a new one for the
    /// bucket.
    ///
    /// A writer holds an append pin from its append until its hashtable
    /// entry is published; a sweep in between would leave that entry naming
    /// a freed segment. So the segment is sealed first and its append pins
    /// counted after. A writer pins (`SeqCst` add) and then loads the state
    /// (`SeqCst`); the seal is a `SeqCst` CAS and the count a `SeqCst` load,
    /// so either the writer sees `Sealed` and backs out, or the count sees
    /// its pin. With a pin, a segment sealed here is put back to `Live` and
    /// `ActiveReaders` returned. The chain mutex is held throughout, so the
    /// segment is still the tail when it is put back.
    ///
    /// Returns the segment ID in Draining state, as `evict_head_segment`.
    pub fn evict_sole_segment<P: RamPool>(
        &self,
        pool: &P,
        segment_id: u32,
    ) -> Result<u32, TtlBucketError>
    where
        P::Segment: Segment,
    {
        let _guard = self.chain_mutex.lock();

        let head = self.head.load(Ordering::Acquire);
        if head == INVALID_SEGMENT_ID {
            return Err(TtlBucketError::EmptyBucket);
        }
        if head != segment_id || head != self.tail.load(Ordering::Acquire) {
            return Err(TtlBucketError::InvalidState);
        }
        let segment = pool.get(head).ok_or(TtlBucketError::InvalidSegmentId)?;
        let sealed = segment.cas_metadata(State::Live, State::Sealed, None, None);
        if segment.append_pins_seqcst() > 0 {
            if sealed {
                segment.cas_metadata(State::Sealed, State::Live, None, None);
            }
            return Err(TtlBucketError::ActiveReaders);
        }
        self.evict_head_locked(pool, true)
    }

    /// Evict the head with the chain mutex already held. A sole segment is
    /// evicted only with `allow_sole`, which leaves the bucket empty.
    fn evict_head_locked<P: RamPool>(
        &self,
        pool: &P,
        allow_sole: bool,
    ) -> Result<u32, TtlBucketError>
    where
        P::Segment: Segment,
    {
        let head = self.head.load(Ordering::Acquire);
        let tail = self.tail.load(Ordering::Acquire);

        if head == INVALID_SEGMENT_ID {
            return Err(TtlBucketError::EmptyBucket);
        }

        if head == tail && !allow_sole {
            return Err(TtlBucketError::CannotEvictLiveSegment);
        }

        let segment = pool.get(head).ok_or(TtlBucketError::InvalidSegmentId)?;

        // Can only evict Sealed segments
        if segment.state() != State::Sealed {
            return Err(TtlBucketError::InvalidState);
        }

        // Get next segment before we start modifying state
        let next_id = segment.next().unwrap_or(INVALID_SEGMENT_ID);

        // Transition: Sealed -> Draining
        if !segment.cas_metadata(State::Sealed, State::Draining, None, None) {
            return Err(TtlBucketError::StateTransitionFailed);
        }

        // Update chain: new head is next segment
        if next_id != INVALID_SEGMENT_ID
            && let Some(next_segment) = pool.get(next_id)
        {
            // Update next's prev pointer to INVALID (it's now the head)
            next_segment.set_chain_ids(None, Some(INVALID_SEGMENT_ID));
        }

        self.head.store(next_id, Ordering::Release);
        if head == tail {
            self.tail.store(INVALID_SEGMENT_ID, Ordering::Release);
        }
        self.segment_count.fetch_sub(1, Ordering::Relaxed);

        // Clear evicted segment's chain links
        segment.cas_metadata(
            State::Draining,
            State::Draining,
            Some(INVALID_SEGMENT_ID),
            Some(INVALID_SEGMENT_ID),
        );

        Ok(head)
    }

    /// Remove a specific segment from this bucket's chain.
    ///
    /// The segment must be in Sealed state and must not be the head.
    /// For head eviction, use `evict_head_segment` instead.
    ///
    /// Returns the segment ID in Draining state.
    pub fn remove_segment<P: RamPool>(
        &self,
        segment_id: u32,
        pool: &P,
    ) -> Result<u32, TtlBucketError>
    where
        P::Segment: Segment,
    {
        let _guard = self.chain_mutex.lock();
        self.remove_locked(segment_id, pool)
    }

    /// [`Self::remove_segment`] with the chain mutex already held.
    fn remove_locked<P: RamPool>(&self, segment_id: u32, pool: &P) -> Result<u32, TtlBucketError>
    where
        P::Segment: Segment,
    {
        let head = self.head.load(Ordering::Acquire);
        if segment_id == head {
            return Err(TtlBucketError::CannotRemoveHead);
        }

        let segment = pool
            .get(segment_id)
            .ok_or(TtlBucketError::InvalidSegmentId)?;

        // Must be Sealed. Read before the bucket id: a segment on the free
        // queue keeps the id of its last bucket, so an id read first can be
        // out of date by the time the state is read.
        if segment.state() != State::Sealed {
            return Err(TtlBucketError::InvalidState);
        }
        #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
        crate::segment::interpose::fire(crate::segment::interpose::REMOVE_BETWEEN_CHECKS);
        // The caller read `bucket_id()` without the mutex, so the segment can
        // be in another bucket now. Removing it here would change that
        // bucket's chain and this bucket's count (CRUCIBLE-103).
        if segment.bucket_id() != Some(self.index) {
            return Err(TtlBucketError::InvalidState);
        }

        // Get chain links
        let prev_id = segment.prev().unwrap_or(INVALID_SEGMENT_ID);
        let next_id = segment.next().unwrap_or(INVALID_SEGMENT_ID);

        // Transition: Sealed -> Draining
        if !segment.cas_metadata(State::Sealed, State::Draining, None, None) {
            return Err(TtlBucketError::StateTransitionFailed);
        }

        // Update prev's next pointer
        if prev_id != INVALID_SEGMENT_ID
            && let Some(prev_segment) = pool.get(prev_id)
        {
            prev_segment.set_chain_ids(Some(next_id), None);
        }

        // Update next's prev pointer
        if next_id != INVALID_SEGMENT_ID {
            if let Some(next_segment) = pool.get(next_id) {
                next_segment.set_chain_ids(None, Some(prev_id));
            }
        } else {
            // This was the tail
            self.tail.store(prev_id, Ordering::Release);
        }

        self.segment_count.fetch_sub(1, Ordering::Relaxed);

        // Clear evicted segment's chain links
        segment.cas_metadata(
            State::Draining,
            State::Draining,
            Some(INVALID_SEGMENT_ID),
            Some(INVALID_SEGMENT_ID),
        );

        Ok(segment_id)
    }

    /// Replace two adjacent segments with a single spare segment.
    ///
    /// This is used for segment compaction. The two source segments (src_a and src_b)
    /// must be adjacent in the chain (src_a.next == src_b), and src_b must not be the tail.
    ///
    /// After this operation:
    /// - src_a and src_b are transitioned to AwaitingRelease state
    /// - spare is inserted in their place in the chain with state Sealed
    /// - Chain pointers are updated atomically
    ///
    /// # Arguments
    /// * `src_a_id` - First segment to replace (the older one, closer to head)
    /// * `src_b_id` - Second segment to replace (src_a.next)
    /// * `spare_id` - The spare segment to insert in their place
    /// * `pool` - The segment pool
    ///
    /// # Returns
    /// `Ok(())` on success, `Err` with reason on failure.
    pub fn replace_adjacent_segments<P: RamPool>(
        &self,
        src_a_id: u32,
        src_b_id: u32,
        spare_id: u32,
        pool: &P,
    ) -> Result<(), TtlBucketError>
    where
        P::Segment: Segment,
    {
        let _guard = self.chain_mutex.lock();

        let src_a = pool.get(src_a_id).ok_or(TtlBucketError::InvalidSegmentId)?;
        let src_b = pool.get(src_b_id).ok_or(TtlBucketError::InvalidSegmentId)?;
        let spare = pool.get(spare_id).ok_or(TtlBucketError::InvalidSegmentId)?;

        // Verify src_a and src_b are adjacent
        if src_a.next() != Some(src_b_id) {
            return Err(TtlBucketError::InvalidState);
        }

        // Both must be in Relinking state (set by caller after copying items)
        if src_a.state() != State::Relinking || src_b.state() != State::Relinking {
            return Err(TtlBucketError::InvalidState);
        }

        // src_b cannot be the tail (tail is Live)
        let tail = self.tail.load(Ordering::Acquire);
        if src_b_id == tail {
            return Err(TtlBucketError::InvalidState);
        }

        // Spare must be in Reserved, Relinking (filled while readable) or
        // Sealed state
        let spare_state = spare.state();
        if !matches!(
            spare_state,
            State::Reserved | State::Relinking | State::Sealed
        ) {
            return Err(TtlBucketError::InvalidState);
        }

        // Get chain links
        let prev_of_a = src_a.prev().unwrap_or(INVALID_SEGMENT_ID);
        let next_of_b = src_b.next().unwrap_or(INVALID_SEGMENT_ID);

        // Set up spare's chain pointers and transition to Sealed
        if !spare.cas_metadata(spare_state, State::Sealed, Some(next_of_b), Some(prev_of_a)) {
            return Err(TtlBucketError::StateTransitionFailed);
        }

        // Update prev segment's next pointer (or head if src_a was head)
        let head = self.head.load(Ordering::Acquire);
        if src_a_id == head {
            self.head.store(spare_id, Ordering::Release);
        } else if prev_of_a != INVALID_SEGMENT_ID
            && let Some(prev_segment) = pool.get(prev_of_a)
        {
            prev_segment.set_chain_ids(Some(spare_id), None);
        }

        // Update next segment's prev pointer
        if next_of_b != INVALID_SEGMENT_ID
            && let Some(next_segment) = pool.get(next_of_b)
        {
            next_segment.set_chain_ids(None, Some(spare_id));
        }

        // Transition src_a and src_b to AwaitingRelease
        // Clear their chain pointers
        src_a.cas_metadata(
            State::Relinking,
            State::AwaitingRelease,
            Some(INVALID_SEGMENT_ID),
            Some(INVALID_SEGMENT_ID),
        );
        src_b.cas_metadata(
            State::Relinking,
            State::AwaitingRelease,
            Some(INVALID_SEGMENT_ID),
            Some(INVALID_SEGMENT_ID),
        );

        // Race fix: if readers dropped during the transition window above,
        // the segments would be stuck in AwaitingRelease with ref_count == 0.
        //
        // `ref_count_seqcst`: the condemner half of the Dekker pair. These
        // loads must be ordered after the `Relinking -> AwaitingRelease` CASes
        // above in the SC total order, or they can miss a decrement the last
        // reader had already published -- and nothing sweeps AwaitingRelease,
        // so the segment leaks (#129).
        if src_a.ref_count_seqcst() == 0 {
            src_a.release_condemned();
        }
        if src_b.ref_count_seqcst() == 0 {
            src_b.release_condemned();
        }

        // Update segment count: removed 2, added 1 = net -1
        self.segment_count.fetch_sub(1, Ordering::Relaxed);

        Ok(())
    }

    /// Replace N contiguous segments with a single spare segment.
    ///
    /// This is used for merge eviction (SSD GC style). The source segments
    /// must be contiguous (each source's next == the following source) and
    /// all in Relinking state, but they need not start at the head: a merge
    /// resuming from [`TtlBucket::merge_cursor`] splices mid-chain.
    ///
    /// After this operation:
    /// - All source segments are transitioned to AwaitingRelease
    /// - The spare takes their place in the chain with state Sealed
    /// - Chain pointers are updated under the chain mutex
    /// - The bucket's merge cursor advances to the segment tailward of the
    ///   spare, so the next pass does not re-judge what this one just kept
    ///
    /// # Arguments
    /// * `source_ids` - Contiguous segment IDs to replace, oldest first
    /// * `spare_id` - The spare segment to splice in
    /// * `pool` - The segment pool
    pub fn replace_segments<P: RamPool>(
        &self,
        source_ids: &[u32],
        spare_id: u32,
        pool: &P,
    ) -> Result<(), TtlBucketError>
    where
        P::Segment: Segment,
    {
        let _guard = self.chain_mutex.lock();

        if source_ids.is_empty() {
            return Err(TtlBucketError::EmptyBucket);
        }

        let head = self.head.load(Ordering::Acquire);
        let tail = self.tail.load(Ordering::Acquire);

        // Verify all sources are contiguous and in Relinking state
        for i in 0..source_ids.len() {
            let src = pool
                .get(source_ids[i])
                .ok_or(TtlBucketError::InvalidSegmentId)?;

            if src.state() != State::Relinking {
                return Err(TtlBucketError::InvalidState);
            }

            // No source can be the tail (tail is Live)
            if source_ids[i] == tail {
                return Err(TtlBucketError::InvalidState);
            }

            // Verify adjacency: src[i].next == src[i+1]
            if i + 1 < source_ids.len() && src.next() != Some(source_ids[i + 1]) {
                return Err(TtlBucketError::InvalidState);
            }
        }

        let spare = pool.get(spare_id).ok_or(TtlBucketError::InvalidSegmentId)?;

        // Spare must be in Reserved, Relinking (filled while readable) or
        // Sealed state
        let spare_state = spare.state();
        if !matches!(
            spare_state,
            State::Reserved | State::Relinking | State::Sealed
        ) {
            return Err(TtlBucketError::InvalidState);
        }

        // Get the segment after the last source
        let last_src = pool
            .get(*source_ids.last().unwrap())
            .ok_or(TtlBucketError::InvalidSegmentId)?;
        let next_of_last = last_src.next().unwrap_or(INVALID_SEGMENT_ID);

        // The predecessor of the range, which is INVALID exactly when the
        // range starts at the head.
        let first_src = pool
            .get(source_ids[0])
            .ok_or(TtlBucketError::InvalidSegmentId)?;
        let prev_of_first = first_src.prev().unwrap_or(INVALID_SEGMENT_ID);

        // Set spare's chain pointers and transition it to Sealed.
        if !spare.cas_metadata(
            spare_state,
            State::Sealed,
            Some(next_of_last),
            Some(prev_of_first),
        ) {
            return Err(TtlBucketError::StateTransitionFailed);
        }

        // Update the segment after the last source to point back to spare
        if next_of_last != INVALID_SEGMENT_ID
            && let Some(next_segment) = pool.get(next_of_last)
        {
            next_segment.set_chain_ids(None, Some(spare_id));
        }

        // Splice the spare in: either it is the new head, or the segment
        // before the range now points at it.
        if source_ids[0] == head {
            self.head.store(spare_id, Ordering::Release);
        } else if prev_of_first != INVALID_SEGMENT_ID
            && let Some(prev_segment) = pool.get(prev_of_first)
        {
            prev_segment.set_chain_ids(Some(spare_id), None);
        }

        // Transition all sources to AwaitingRelease with cleared chain pointers
        for &src_id in source_ids {
            if let Some(src) = pool.get(src_id) {
                src.cas_metadata(
                    State::Relinking,
                    State::AwaitingRelease,
                    Some(INVALID_SEGMENT_ID),
                    Some(INVALID_SEGMENT_ID),
                );

                // Race fix: if last reader dropped during the transition window,
                // the segment would be stuck in AwaitingRelease with ref_count == 0.
                //
                // `ref_count_seqcst`: ordered after the
                // `Relinking -> AwaitingRelease` CAS just above -- see the
                // matching note in `replace_pair_with_spare` and
                // `Segment::ref_count_seqcst` (#129).
                if src.ref_count_seqcst() == 0 {
                    src.release_condemned();
                }
            }
        }

        // Update segment count: removed N sources, added 1 spare = net -(N-1)
        let n = source_ids.len() as u32;
        if n > 1 {
            self.segment_count.fetch_sub(n - 1, Ordering::Relaxed);
        }

        // Point the next pass past the segment this one just wrote. Leaving
        // the cursor at the spare would hand every item it just kept straight
        // back to the retention test, which is what starting at the head
        // always did: survivors get re-judged pass after pass and the hot ones
        // eventually lose a roll they did not need to take.
        match pool.get(next_of_last) {
            Some(next_segment) if next_of_last != INVALID_SEGMENT_ID && next_of_last != tail => {
                self.set_merge_cursor(next_of_last, next_segment.generation());
            }
            // The spare is the last mergeable segment in the chain. There is
            // nothing tailward to advance to, so wrap.
            _ => self.clear_merge_cursor(),
        }

        Ok(())
    }

    /// Walk the chain and count segments (up to max_count).
    pub fn chain_len<P: RamPool>(&self, max_count: usize, pool: &P) -> usize
    where
        P::Segment: Segment,
    {
        let head = match self.head() {
            Some(h) => h,
            None => return 0,
        };

        let mut count = 0;
        let mut current = head;

        while current != INVALID_SEGMENT_ID && count < max_count {
            count += 1;
            if let Some(segment) = pool.get(current) {
                match segment.next() {
                    Some(next) if next != INVALID_SEGMENT_ID => current = next,
                    _ => break,
                }
            } else {
                break;
            }
        }

        count
    }
}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::*;
    use crate::memory_pool::MemoryPoolBuilder;

    fn create_test_pool() -> crate::memory_pool::MemoryPool {
        MemoryPoolBuilder::new(0)
            .per_item_ttl(false)
            .segment_size(64 * 1024) // 64KB
            .heap_size(640 * 1024) // 640KB = 10 segments
            .spare_capacity(0) // No spare capacity for tests
            .build()
            .expect("Failed to create test pool")
    }

    #[test]
    fn test_bucket_index_calculation() {
        let buckets = TtlBuckets::new();

        // Test various TTLs map to expected bucket ranges
        assert!(buckets.get_bucket_index(Duration::from_secs(1)) < 256);
        assert!(buckets.get_bucket_index(Duration::from_secs(100)) < 256);
        assert!(buckets.get_bucket_index(Duration::from_secs(2048)) >= 256);
        assert!(buckets.get_bucket_index(Duration::from_secs(2048)) < 512);
    }

    /// A writer that found `seen_tail` full and reserved a replacement uses
    /// the tail another writer appended since, rather than appending a
    /// second segment behind it, which would leave the first nearly empty.
    #[test]
    fn append_segment_after_uses_a_tail_appended_since() {
        let pool = create_test_pool();
        let bucket = TtlBucket::new(Duration::from_secs(8), 0);
        let live =
            |segment: &crate::slice_segment::SliceSegment<'static>| segment.state() == State::Live;
        let first = pool.reserve().unwrap();
        bucket.append_segment(first, &pool).unwrap();

        // The first writer to find `first` full appends.
        let second = pool.reserve().unwrap();
        assert_eq!(
            bucket.append_segment_after(second, Some(first), &pool, live),
            Ok(None)
        );
        // Another writer that found `first` full uses `second`.
        let third = pool.reserve().unwrap();
        assert_eq!(
            bucket.append_segment_after(third, Some(first), &pool, live),
            Ok(Some(second))
        );
        assert_eq!(bucket.segment_count(), 2);
        assert_eq!(bucket.tail(), Some(second));

        // A writer that found `second` itself full appends after it.
        assert_eq!(
            bucket.append_segment_after(third, Some(second), &pool, live),
            Ok(None)
        );
        assert_eq!(bucket.tail(), Some(third));
    }

    /// The reporting append names the tail it moved from `Live` to `Sealed`,
    /// and only that: not for an empty bucket, and not for a tail its writer
    /// already sealed.
    #[test]
    fn append_segment_after_reporting_names_a_live_tail_it_sealed() {
        let pool = create_test_pool();
        let bucket = TtlBucket::new(Duration::from_secs(8), 0);
        let never = |_: &crate::slice_segment::SliceSegment<'static>| false;
        let append = |id| bucket.append_segment_after_reporting(id, None, &pool, never);

        let first = pool.reserve().unwrap();
        assert_eq!(append(first), Ok(Appended::Linked { sealed_tail: None }));
        let second = pool.reserve().unwrap();
        assert_eq!(
            append(second),
            Ok(Appended::Linked {
                sealed_tail: Some((first, pool.get(first).unwrap().generation()))
            })
        );
        assert_eq!(pool.get(first).unwrap().state(), State::Sealed);

        // Sealed by its writer before the append: the append seals nothing.
        let s = pool.get(second).unwrap();
        assert!(s.cas_metadata(State::Live, State::Sealed, None, None));
        let third = pool.reserve().unwrap();
        assert_eq!(append(third), Ok(Appended::Linked { sealed_tail: None }));
        assert_eq!(s.next(), Some(third));
    }

    #[test]
    fn test_ttl_buckets_creation() {
        let buckets = TtlBuckets::new();
        assert_eq!(buckets.bucket_count(), MAX_TTL_BUCKETS);
    }

    #[test]
    fn test_empty_bucket() {
        let bucket = TtlBucket::new(Duration::from_secs(8), 0);
        assert!(bucket.is_empty());
        assert_eq!(bucket.head(), None);
        assert_eq!(bucket.tail(), None);
        assert_eq!(bucket.segment_count(), 0);
    }

    #[test]
    fn test_bucket_ttl_and_index() {
        let bucket = TtlBucket::new(Duration::from_secs(128), 16);
        assert_eq!(bucket.ttl(), Duration::from_secs(128));
        assert_eq!(bucket.index(), 16);
    }

    /// A TTL of 2^31 seconds or more maps to the last bucket.
    #[test]
    fn a_ttl_past_i32_max_maps_to_the_last_bucket() {
        let buckets = TtlBuckets::new();
        for secs in [1u64 << 31, 1 << 32, u64::MAX] {
            assert_eq!(
                buckets.get_bucket_index(Duration::from_secs(secs)),
                MAX_TTL_BUCKET_IDX,
                "{secs}s"
            );
        }
    }

    #[test]
    fn test_bucket_index_boundary_conditions() {
        let buckets = TtlBuckets::new();

        // Zero TTL should map to first bucket
        assert_eq!(buckets.get_bucket_index(Duration::from_secs(0)), 0);

        // Very large TTL should map to last bucket
        let large_ttl = Duration::from_secs(10_000_000);
        assert!(buckets.get_bucket_index(large_ttl) <= MAX_TTL_BUCKET_IDX);
    }

    #[test]
    fn test_total_segment_count_empty() {
        let buckets = TtlBuckets::new();
        assert_eq!(buckets.total_segment_count(), 0);
    }

    #[test]
    fn test_default() {
        let buckets = TtlBuckets::default();
        assert_eq!(buckets.bucket_count(), MAX_TTL_BUCKETS);
    }

    #[test]
    fn test_get_bucket() {
        let buckets = TtlBuckets::new();
        let bucket = buckets.get_bucket(Duration::from_secs(100));
        assert!(bucket.is_empty());
    }

    #[test]
    fn test_get_bucket_by_index() {
        let buckets = TtlBuckets::new();
        let bucket = buckets.get_bucket_by_index(10);
        assert_eq!(bucket.index(), 10);
    }

    #[test]
    fn test_get_bucket_by_index_clamped() {
        let buckets = TtlBuckets::new();
        // Index beyond range should be clamped
        let bucket = buckets.get_bucket_by_index(9999);
        assert_eq!(bucket.index() as usize, MAX_TTL_BUCKET_IDX);
    }

    #[test]
    fn test_iter() {
        let buckets = TtlBuckets::new();
        let count = buckets.iter().count();
        assert_eq!(count, MAX_TTL_BUCKETS);
    }

    #[test]
    fn evict_sole_segment_backs_out_of_a_segment_with_an_append_pin() {
        let pool = create_test_pool();
        let bucket = TtlBucket::new(Duration::from_secs(100), 12);
        let seg_id = pool.reserve().expect("reserve");
        bucket.append_segment(seg_id, &pool).expect("append");
        let segment = pool.get(seg_id).unwrap();

        assert!(segment.try_pin_for_append());
        assert_eq!(
            bucket.evict_sole_segment(&pool, seg_id),
            Err(TtlBucketError::ActiveReaders)
        );
        assert_eq!(segment.state(), State::Live, "the seal is undone");
        assert_eq!(bucket.segment_count(), 1);

        segment.unpin_for_append();
        assert_eq!(bucket.evict_sole_segment(&pool, seg_id), Ok(seg_id));
        assert_eq!(segment.state(), State::Draining);
        assert!(bucket.is_empty());
    }

    #[test]
    fn evict_sole_segment_refuses_a_bucket_of_two() {
        let pool = create_test_pool();
        let bucket = TtlBucket::new(Duration::from_secs(100), 12);
        let first = pool.reserve().expect("reserve");
        bucket.append_segment(first, &pool).expect("append");
        let second = pool.reserve().expect("reserve");
        bucket.append_segment(second, &pool).expect("append");

        assert_eq!(
            bucket.evict_sole_segment(&pool, first),
            Err(TtlBucketError::InvalidState)
        );
        assert_eq!(bucket.segment_count(), 2);
    }

    #[test]
    fn test_append_first_segment() {
        let pool = create_test_pool();
        let bucket = TtlBucket::new(Duration::from_secs(100), 12);

        let seg_id = pool.reserve().expect("Should reserve segment");
        bucket
            .append_segment(seg_id, &pool)
            .expect("Append should succeed");

        assert!(!bucket.is_empty());
        assert_eq!(bucket.head(), Some(seg_id));
        assert_eq!(bucket.tail(), Some(seg_id));
        assert_eq!(bucket.segment_count(), 1);

        // Segment should be Live
        let segment = pool.get(seg_id).unwrap();
        assert_eq!(segment.state(), State::Live);
    }

    #[test]
    fn test_append_multiple_segments() {
        let pool = create_test_pool();
        let bucket = TtlBucket::new(Duration::from_secs(100), 12);

        let seg1 = pool.reserve().unwrap();
        let seg2 = pool.reserve().unwrap();
        let seg3 = pool.reserve().unwrap();

        bucket.append_segment(seg1, &pool).unwrap();
        bucket.append_segment(seg2, &pool).unwrap();
        bucket.append_segment(seg3, &pool).unwrap();

        assert_eq!(bucket.segment_count(), 3);
        assert_eq!(bucket.head(), Some(seg1));
        assert_eq!(bucket.tail(), Some(seg3));

        // First should be Sealed
        let segment1 = pool.get(seg1).unwrap();
        assert_eq!(segment1.state(), State::Sealed);

        // Tail should be Live
        let segment3 = pool.get(seg3).unwrap();
        assert_eq!(segment3.state(), State::Live);
    }

    /// A tail its writer sealed before the next segment arrived is still
    /// linked to it, so eviction walks past the head. Before the link, the
    /// first eviction left the bucket with no head and every later one
    /// reported it empty.
    #[test]
    fn test_append_links_an_already_sealed_tail() {
        let pool = create_test_pool();
        let bucket = TtlBucket::new(Duration::from_secs(100), 12);

        let segs: Vec<u32> = (0..3).map(|_| pool.reserve().unwrap()).collect();
        for &seg in &segs {
            if let Some(tail) = bucket.tail() {
                let tail = pool.get(tail).unwrap();
                assert!(tail.cas_metadata(State::Live, State::Sealed, None, None));
            }
            bucket.append_segment(seg, &pool).unwrap();
        }

        assert_eq!(pool.get(segs[0]).unwrap().next(), Some(segs[1]));
        assert_eq!(pool.get(segs[1]).unwrap().next(), Some(segs[2]));
        assert_eq!(bucket.evict_head_segment(&pool), Ok(segs[0]));
        assert_eq!(bucket.head(), Some(segs[1]));
        assert_eq!(bucket.evict_head_segment(&pool), Ok(segs[1]));
        assert_eq!(bucket.head(), Some(segs[2]));
    }

    #[test]
    fn test_append_invalid_segment_id() {
        let pool = create_test_pool();
        let bucket = TtlBucket::new(Duration::from_secs(100), 12);

        let result = bucket.append_segment(999, &pool);
        assert_eq!(result, Err(TtlBucketError::InvalidSegmentId));
    }

    #[test]
    fn test_append_wrong_state() {
        let pool = create_test_pool();
        let bucket = TtlBucket::new(Duration::from_secs(100), 12);

        let seg_id = pool.reserve().unwrap();
        pool.release(seg_id); // Put back to Free

        let result = bucket.append_segment(seg_id, &pool);
        assert_eq!(result, Err(TtlBucketError::InvalidState));
    }

    #[test]
    fn test_evict_head_empty_bucket() {
        let pool = create_test_pool();
        let bucket = TtlBucket::new(Duration::from_secs(100), 12);

        let result = bucket.evict_head_segment(&pool);
        assert_eq!(result, Err(TtlBucketError::EmptyBucket));
    }

    #[test]
    fn test_evict_head_single_segment() {
        let pool = create_test_pool();
        let bucket = TtlBucket::new(Duration::from_secs(100), 12);

        let seg_id = pool.reserve().unwrap();
        bucket.append_segment(seg_id, &pool).unwrap();

        // Cannot evict single segment (it's Live)
        let result = bucket.evict_head_segment(&pool);
        assert_eq!(result, Err(TtlBucketError::CannotEvictLiveSegment));
    }

    /// An expired sole segment is sealed and evicted by expiry, which
    /// empties the bucket, and the next append starts a new chain. Eviction
    /// that is not expiry leaves a sealed sole segment alone.
    #[test]
    fn test_evict_expired_single_segment() {
        let pool = create_test_pool();
        let buckets = TtlBuckets::new();
        let bucket = buckets.get_bucket_by_index(0);

        let id = pool.reserve().unwrap();
        let segment = pool.get(id).unwrap();
        segment.set_expire_at(100);
        bucket.append_segment(id, &pool).unwrap();

        assert!(bucket.evict_expired_head(&pool, 99).is_err());
        assert_eq!(segment.state(), State::Live);
        assert!(segment.cas_metadata(State::Live, State::Sealed, None, None));
        assert_eq!(
            bucket.evict_head_segment(&pool),
            Err(TtlBucketError::CannotEvictLiveSegment)
        );
        assert!(segment.cas_metadata(State::Sealed, State::Live, None, None));

        assert_eq!(bucket.evict_expired_head(&pool, 100), Ok(id));
        assert!(bucket.is_empty());
        assert_eq!(bucket.head(), None);
        assert_eq!(bucket.tail(), None);
        assert_eq!(bucket.segment_count(), 0);

        let next = pool.reserve().unwrap();
        bucket.append_segment(next, &pool).unwrap();
        assert_eq!(bucket.head(), Some(next));
        assert_eq!(bucket.tail(), Some(next));
    }

    #[test]
    fn test_evict_head_segment() {
        let pool = create_test_pool();
        let bucket = TtlBucket::new(Duration::from_secs(100), 12);

        let seg1 = pool.reserve().unwrap();
        let seg2 = pool.reserve().unwrap();

        bucket.append_segment(seg1, &pool).unwrap();
        bucket.append_segment(seg2, &pool).unwrap();

        let evicted = bucket
            .evict_head_segment(&pool)
            .expect("Evict should succeed");
        assert_eq!(evicted, seg1);
        assert_eq!(bucket.segment_count(), 1);
        assert_eq!(bucket.head(), Some(seg2));
        assert_eq!(bucket.tail(), Some(seg2));

        // Evicted segment should be Draining
        let segment = pool.get(seg1).unwrap();
        assert_eq!(segment.state(), State::Draining);
    }

    #[test]
    fn test_chain_len() {
        let pool = create_test_pool();
        let bucket = TtlBucket::new(Duration::from_secs(100), 12);

        assert_eq!(bucket.chain_len(10, &pool), 0);

        let seg1 = pool.reserve().unwrap();
        let seg2 = pool.reserve().unwrap();
        let seg3 = pool.reserve().unwrap();

        bucket.append_segment(seg1, &pool).unwrap();
        assert_eq!(bucket.chain_len(10, &pool), 1);

        bucket.append_segment(seg2, &pool).unwrap();
        assert_eq!(bucket.chain_len(10, &pool), 2);

        bucket.append_segment(seg3, &pool).unwrap();
        assert_eq!(bucket.chain_len(10, &pool), 3);

        // Test max_count limit
        assert_eq!(bucket.chain_len(2, &pool), 2);
    }

    #[test]
    fn test_select_bucket_for_eviction_empty() {
        let buckets = TtlBuckets::new();
        assert!(buckets.select_bucket_for_eviction().is_none());
    }

    #[test]
    fn test_select_merge_candidates_empty() {
        let pool = create_test_pool();
        let buckets = TtlBuckets::new();

        let candidates = buckets.select_merge_candidates(0, 5, &pool);
        assert!(candidates.is_empty());
    }

    #[test]
    fn test_select_merge_candidates() {
        let pool = create_test_pool();
        let buckets = TtlBuckets::new();
        let bucket = buckets.get_bucket(Duration::from_secs(100));

        let seg1 = pool.reserve().unwrap();
        let seg2 = pool.reserve().unwrap();
        let seg3 = pool.reserve().unwrap();

        bucket.append_segment(seg1, &pool).unwrap();
        bucket.append_segment(seg2, &pool).unwrap();
        bucket.append_segment(seg3, &pool).unwrap();

        let bucket_idx = buckets.get_bucket_index(Duration::from_secs(100));
        let candidates = buckets.select_merge_candidates(bucket_idx, 2, &pool);

        // Should get first 2 segments (not tail which is Live)
        assert_eq!(candidates.len(), 2);
        assert_eq!(candidates[0], seg1);
        assert_eq!(candidates[1], seg2);
    }

    /// An `n`-segment chain in one bucket, tail left Live.
    ///
    /// Returns `(pool, buckets, bucket_index, ids oldest-first)`.
    fn chain_of(n: usize) -> (crate::memory_pool::MemoryPool, TtlBuckets, usize, Vec<u32>) {
        let pool = create_test_pool();
        let buckets = TtlBuckets::new();
        let idx = buckets.get_bucket_index(Duration::from_secs(100));
        let bucket = &buckets.buckets[idx];

        let mut ids = Vec::with_capacity(n);
        for _ in 0..n {
            let id = pool.reserve().unwrap();
            bucket.append_segment(id, &pool).unwrap();
            // `append_segment` does not stamp the bucket; `TtlLayer` does, on
            // every path that puts a segment into a chain. Without it here the
            // fixture would not be the state the cursor is read against.
            pool.get(id).unwrap().set_bucket_id(bucket.index());
            ids.push(id);
        }
        (pool, buckets, idx, ids)
    }

    fn chain_of_four() -> (crate::memory_pool::MemoryPool, TtlBuckets, usize, Vec<u32>) {
        chain_of(4)
    }

    /// Put `ids` and a spare into Relinking, which is the state a merge
    /// leaves them in before `replace_segments`.
    fn stage_merge(pool: &crate::memory_pool::MemoryPool, bucket: &TtlBucket, ids: &[u32]) -> u32 {
        for &id in ids {
            let seg = pool.get(id).expect("segment");
            assert!(
                seg.cas_metadata(seg.state(), State::Relinking, None, None),
                "could not stage segment {id} for relink"
            );
        }
        let spare = pool.reserve().expect("spare");
        let spare_segment = pool.get(spare).expect("spare");
        spare_segment.set_bucket_id(bucket.index());
        assert!(spare_segment.cas_metadata(State::Reserved, State::Relinking, None, None));
        spare
    }

    /// The chain read forwards from the head, and the ids read backwards from
    /// the tail. A splice that breaks either direction shows up as a mismatch.
    fn walk_both_ways(
        pool: &crate::memory_pool::MemoryPool,
        bucket: &TtlBucket,
    ) -> (Vec<u32>, Vec<u32>) {
        let mut forward = Vec::new();
        let mut cur = bucket.head().unwrap_or(INVALID_SEGMENT_ID);
        while cur != INVALID_SEGMENT_ID {
            forward.push(cur);
            assert!(forward.len() < 64, "chain does not terminate: {forward:?}");
            cur = pool
                .get(cur)
                .and_then(|s| s.next())
                .unwrap_or(INVALID_SEGMENT_ID);
        }

        let mut backward = Vec::new();
        let mut cur = bucket.tail().unwrap_or(INVALID_SEGMENT_ID);
        while cur != INVALID_SEGMENT_ID {
            backward.push(cur);
            assert!(
                backward.len() < 64,
                "chain does not terminate: {backward:?}"
            );
            cur = pool
                .get(cur)
                .and_then(|s| s.prev())
                .unwrap_or(INVALID_SEGMENT_ID);
        }
        backward.reverse();
        (forward, backward)
    }

    /// The generation the cursor has to be stamped with to be believed.
    fn gen_of(pool: &crate::memory_pool::MemoryPool, id: u32) -> u16 {
        pool.get(id).expect("segment").generation()
    }

    #[test]
    fn test_merge_cursor_absent_starts_at_head() {
        let (pool, buckets, idx, ids) = chain_of_four();
        assert_eq!(buckets.buckets[idx].merge_cursor(), None);

        let candidates = buckets.select_merge_candidates(idx, 2, &pool);
        assert_eq!(candidates, vec![ids[0], ids[1]]);
    }

    #[test]
    fn test_merge_cursor_starts_the_pass_where_it_points() {
        let (pool, buckets, idx, ids) = chain_of_four();
        let bucket = &buckets.buckets[idx];

        // Point at the second segment, as a merge over [0] would leave it.
        bucket.set_merge_cursor(ids[1], gen_of(&pool, ids[1]));

        let candidates = buckets.select_merge_candidates(idx, 2, &pool);
        assert_eq!(
            candidates,
            vec![ids[1], ids[2]],
            "the pass must begin at the cursor, not the head"
        );
    }

    #[test]
    fn test_merge_cursor_with_stale_generation_falls_back_to_head() {
        let (pool, buckets, idx, ids) = chain_of_four();
        let bucket = &buckets.buckets[idx];

        // The id is real and still in this bucket, but the stamp is from an
        // incarnation that has ended. That is the ABA case.
        bucket.set_merge_cursor(ids[2], gen_of(&pool, ids[2]).wrapping_add(1));

        let candidates = buckets.select_merge_candidates(idx, 2, &pool);
        assert_eq!(candidates, vec![ids[0], ids[1]]);
        assert_eq!(
            bucket.merge_cursor(),
            None,
            "a cursor found stale should be cleared, not re-read next pass"
        );
    }

    #[test]
    fn test_merge_cursor_into_another_bucket_falls_back_to_head() {
        let (pool, buckets, idx, ids) = chain_of_four();
        let bucket = &buckets.buckets[idx];

        // A segment that exists, at its current generation, but belongs to a
        // different chain: following it would walk out of this bucket.
        // Three segments, so walking from its head yields two mergeable ones.
        // With a shorter chain the walk would come up short and the length
        // guard would wrap for us -- and this test would pass without the
        // bucket check ever running.
        let other_idx = buckets.get_bucket_index(Duration::from_secs(9000));
        let other = &buckets.buckets[other_idx];
        let mut strangers = Vec::new();
        for _ in 0..3 {
            let id = pool.reserve().unwrap();
            other.append_segment(id, &pool).unwrap();
            pool.get(id).unwrap().set_bucket_id(other.index());
            strangers.push(id);
        }
        bucket.set_merge_cursor(strangers[0], gen_of(&pool, strangers[0]));

        let candidates = buckets.select_merge_candidates(idx, 2, &pool);
        assert_eq!(candidates, vec![ids[0], ids[1]]);
    }

    #[test]
    fn test_merge_cursor_at_the_tail_falls_back_to_head() {
        let (pool, buckets, idx, ids) = chain_of_four();
        let bucket = &buckets.buckets[idx];

        // The tail is Live and never mergeable, so a cursor there would yield
        // nothing at all -- the pass has to wrap rather than do no work.
        bucket.set_merge_cursor(ids[3], gen_of(&pool, ids[3]));

        let candidates = buckets.select_merge_candidates(idx, 2, &pool);
        assert_eq!(candidates, vec![ids[0], ids[1]]);
    }

    #[test]
    fn test_merge_cursor_too_close_to_the_tail_falls_back_to_head() {
        let (pool, buckets, idx, ids) = chain_of_four();
        let bucket = &buckets.buckets[idx];

        // From ids[2] only one segment is mergeable before the live tail,
        // short of the two this pass asked for. Wrapping is what keeps the
        // pass full.
        bucket.set_merge_cursor(ids[2], gen_of(&pool, ids[2]));

        let candidates = buckets.select_merge_candidates(idx, 2, &pool);
        assert_eq!(candidates, vec![ids[0], ids[1]]);
    }

    #[test]
    fn test_merge_cursor_is_followed_for_a_single_segment_pass() {
        let (pool, buckets, idx, ids) = chain_of(4);
        let bucket = &buckets.buckets[idx];

        // CLOCK merges one segment per pass. A cursor that needed two
        // candidates to be worth following would never fire for it, and the
        // hand would sit on the head forever.
        bucket.set_merge_cursor(ids[1], gen_of(&pool, ids[1]));

        assert_eq!(buckets.select_merge_candidates(idx, 1, &pool), vec![ids[1]]);
    }

    #[test]
    fn test_merge_advances_the_cursor_past_the_segment_it_wrote() {
        let (pool, buckets, idx, ids) = chain_of(6);
        let bucket = &buckets.buckets[idx];

        let spare = stage_merge(&pool, bucket, &ids[..2]);
        bucket
            .replace_segments(&ids[..2], spare, &pool)
            .expect("relink");

        assert_eq!(
            bucket.merge_cursor().map(|(id, _)| id),
            Some(ids[2]),
            "the cursor must point past the spare, not at it"
        );
        assert_eq!(bucket.head(), Some(spare), "spare took the head position");

        // The end this change exists for: the next pass does not re-judge the
        // items the last one just kept.
        let next = buckets.select_merge_candidates(idx, 2, &pool);
        assert_eq!(next, vec![ids[2], ids[3]]);
        assert!(!next.contains(&spare));
    }

    #[test]
    fn test_merge_clears_the_cursor_when_it_reaches_the_live_tail() {
        let (pool, buckets, idx, ids) = chain_of(4);
        let bucket = &buckets.buckets[idx];

        // Merging ids[1..3] leaves ids[3], the live tail, immediately after
        // the spare. There is nothing mergeable left to advance to.
        bucket.set_merge_cursor(ids[1], gen_of(&pool, ids[1]));
        let spare = stage_merge(&pool, bucket, &ids[1..3]);
        bucket
            .replace_segments(&ids[1..3], spare, &pool)
            .expect("relink");

        assert_eq!(
            bucket.merge_cursor(),
            None,
            "a cursor left on the tail would stall every later pass"
        );
        assert_eq!(
            buckets.select_merge_candidates(idx, 2, &pool),
            vec![ids[0], spare]
        );
    }

    #[test]
    fn test_mid_chain_merge_keeps_the_chain_walkable_both_ways() {
        let (pool, buckets, idx, ids) = chain_of(6);
        let bucket = &buckets.buckets[idx];

        let spare = stage_merge(&pool, bucket, &ids[2..4]);
        bucket
            .replace_segments(&ids[2..4], spare, &pool)
            .expect("relink");

        let expected = vec![ids[0], ids[1], spare, ids[4], ids[5]];
        let (forward, backward) = walk_both_ways(&pool, bucket);
        assert_eq!(forward, expected, "forward chain");
        assert_eq!(backward, expected, "prev pointers disagree with next");
        assert_eq!(bucket.head(), Some(ids[0]), "head must not move");
        assert_eq!(bucket.segment_count(), 5);
    }

    #[test]
    fn test_head_merge_keeps_the_chain_walkable_both_ways() {
        let (pool, buckets, idx, ids) = chain_of(6);
        let bucket = &buckets.buckets[idx];

        let spare = stage_merge(&pool, bucket, &ids[..3]);
        bucket
            .replace_segments(&ids[..3], spare, &pool)
            .expect("relink");

        let expected = vec![spare, ids[3], ids[4], ids[5]];
        let (forward, backward) = walk_both_ways(&pool, bucket);
        assert_eq!(forward, expected, "forward chain");
        assert_eq!(backward, expected, "prev pointers disagree with next");
        assert_eq!(bucket.head(), Some(spare));
        assert_eq!(bucket.segment_count(), 4);
    }

    /// `detach_empty_segment` refuses a live segment, one of another bucket
    /// and one that is held, at the head and behind it.
    #[test]
    fn detach_empty_segment_checks_bucket_state_and_references() {
        use crate::segment::SegmentKeyVerify;
        let pool = create_test_pool();
        let bucket = TtlBucket::new(Duration::from_secs(100), 12);
        let segs: Vec<u32> = (0..3).map(|_| pool.reserve().unwrap()).collect();
        for &seg in &segs {
            pool.get(seg).unwrap().set_bucket_id(12);
            bucket.append_segment(seg, &pool).unwrap();
        }
        let refused = Err(TtlBucketError::InvalidState);
        assert_eq!(bucket.detach_empty_segment(&pool, segs[2]), refused, "live");
        for &seg in &segs[..2] {
            let segment = pool.get(seg).unwrap();
            segment.set_bucket_id(13);
            assert_eq!(bucket.detach_empty_segment(&pool, seg), refused, "bucket");
            segment.set_bucket_id(12);
            assert!(segment.try_acquire_read());
            assert_eq!(bucket.detach_empty_segment(&pool, seg), refused, "held");
            segment.release_read();
        }
        assert_eq!(bucket.segment_count(), 3);
        assert_eq!(bucket.detach_empty_segment(&pool, segs[1]), Ok(segs[1]));
        assert_eq!(bucket.detach_empty_segment(&pool, segs[0]), Ok(segs[0]));
        assert_eq!(bucket.head(), Some(segs[2]));
    }

    /// `remove_segment` refuses a segment that was freed and reused into
    /// another bucket since the caller resolved its bucket (CRUCIBLE-103).
    ///
    /// `TtlLayer::detach` reads `bucket_id()` outside the chain mutex. If
    /// the segment moves to another bucket before the removal, removing it
    /// here would unlink it from the new bucket's chain and lower this
    /// bucket's count. The new bucket would keep a head it no longer holds
    /// and a count one too high.
    #[test]
    fn remove_segment_refuses_a_segment_reused_into_another_bucket() {
        let pool = create_test_pool();
        let stale = TtlBucket::new(Duration::from_secs(100), 12);
        let owner = TtlBucket::new(Duration::from_secs(200), 13);

        // `stale` holds two segments so `moved` is not its head.
        for _ in 0..2 {
            let id = pool.reserve().unwrap();
            pool.get(id).unwrap().set_bucket_id(12);
            stale.append_segment(id, &pool).unwrap();
        }

        // The segment the stale caller wants: head of `owner`'s chain of
        // three, Sealed -- exactly what a segment freed and reused into
        // another bucket looks like when the stale remove arrives.
        let segs: Vec<u32> = (0..3)
            .map(|_| {
                let id = pool.reserve().unwrap();
                pool.get(id).unwrap().set_bucket_id(13);
                owner.append_segment(id, &pool).unwrap();
                id
            })
            .collect();
        let moved = segs[0];

        assert_eq!(
            stale.remove_segment(moved, &pool),
            Err(TtlBucketError::InvalidState),
            "a segment of another bucket must be refused"
        );
        // Both buckets are unchanged.
        assert_eq!(stale.segment_count(), 2);
        assert_eq!(owner.segment_count(), 3);
        assert_eq!(owner.head(), Some(moved));
        assert_eq!(pool.get(moved).unwrap().state(), State::Sealed);
        assert_eq!(pool.get(segs[1]).unwrap().prev(), Some(moved));
    }

    /// `remove_segment` reads the state before the bucket id. The segment
    /// starts reserved, still naming this bucket, so the removal stops at the
    /// state check and the hook does not run. With the checks the other way
    /// round, the hook seals the segment in another bucket between them, and
    /// the removal would take it.
    #[cfg(not(any(feature = "loom", feature = "shuttle")))]
    #[test]
    fn remove_segment_refuses_a_segment_reused_between_its_checks() {
        use crate::segment::interpose;

        let pool = std::rc::Rc::new(create_test_pool());
        let stale = TtlBucket::new(Duration::from_secs(100), 12);
        let owner = std::rc::Rc::new(TtlBucket::new(Duration::from_secs(200), 13));
        for _ in 0..2 {
            let id = pool.reserve().unwrap();
            pool.get(id).unwrap().set_bucket_id(12);
            stale.append_segment(id, &*pool).unwrap();
        }
        let moved = pool.reserve().unwrap();
        pool.get(moved).unwrap().set_bucket_id(12);

        let reuse = {
            let (pool, owner) = (pool.clone(), owner.clone());
            move || {
                for id in [moved, pool.reserve().unwrap(), pool.reserve().unwrap()] {
                    pool.get(id).unwrap().set_bucket_id(13);
                    owner.append_segment(id, &*pool).unwrap();
                }
            }
        };
        let hook = interpose::install(Box::new(move |phase| {
            if phase == interpose::REMOVE_BETWEEN_CHECKS {
                reuse();
            }
        }));
        let removed = stale.remove_segment(moved, &*pool);
        drop(hook);

        assert_eq!(removed, Err(TtlBucketError::InvalidState));
        assert_eq!(stale.segment_count(), 2);
        assert_eq!(owner.segment_count(), 0, "the hook ran");
    }

    #[test]
    fn test_remove_segment() {
        let pool = create_test_pool();
        let bucket = TtlBucket::new(Duration::from_secs(100), 12);

        let seg1 = pool.reserve().unwrap();
        let seg2 = pool.reserve().unwrap();
        let seg3 = pool.reserve().unwrap();

        for &seg in &[seg1, seg2, seg3] {
            pool.get(seg).unwrap().set_bucket_id(12);
            bucket.append_segment(seg, &pool).unwrap();
        }

        // Remove middle segment (seg2)
        let removed = bucket
            .remove_segment(seg2, &pool)
            .expect("Remove should succeed");
        assert_eq!(removed, seg2);
        assert_eq!(bucket.segment_count(), 2);

        // Removed segment should be Draining
        let segment = pool.get(seg2).unwrap();
        assert_eq!(segment.state(), State::Draining);
    }

    #[test]
    fn test_remove_segment_cannot_remove_head() {
        let pool = create_test_pool();
        let bucket = TtlBucket::new(Duration::from_secs(100), 12);

        let seg1 = pool.reserve().unwrap();
        let seg2 = pool.reserve().unwrap();

        bucket.append_segment(seg1, &pool).unwrap();
        bucket.append_segment(seg2, &pool).unwrap();

        // Cannot remove head directly
        let result = bucket.remove_segment(seg1, &pool);
        assert_eq!(result, Err(TtlBucketError::CannotRemoveHead));
    }

    #[test]
    fn test_remove_segment_invalid_id() {
        let pool = create_test_pool();
        let bucket = TtlBucket::new(Duration::from_secs(100), 12);

        let result = bucket.remove_segment(999, &pool);
        assert_eq!(result, Err(TtlBucketError::InvalidSegmentId));
    }

    #[test]
    fn test_ttl_bucket_error_variants() {
        assert_eq!(
            TtlBucketError::InvalidSegmentId,
            TtlBucketError::InvalidSegmentId
        );
        assert_ne!(
            TtlBucketError::InvalidSegmentId,
            TtlBucketError::InvalidState
        );
        assert_ne!(
            TtlBucketError::StateTransitionFailed,
            TtlBucketError::EmptyBucket
        );
        assert_ne!(
            TtlBucketError::CannotEvictLiveSegment,
            TtlBucketError::CannotRemoveHead
        );
        assert_ne!(
            TtlBucketError::ActiveReaders,
            TtlBucketError::InvalidSegmentId
        );
    }

    #[test]
    fn test_ttl_bucket_error_debug() {
        let err = TtlBucketError::InvalidSegmentId;
        let debug_str = format!("{:?}", err);
        assert!(debug_str.contains("InvalidSegmentId"));
    }

    #[test]
    fn test_bucket_index_all_ranges() {
        let buckets = TtlBuckets::new();

        // Range 0: 0-2047s (buckets 0-255)
        let idx = buckets.get_bucket_index(Duration::from_secs(16));
        assert!(idx < 256, "16s should be in range 0, got {}", idx);

        // Range 1: 2048-34815s (buckets 256-511)
        let idx = buckets.get_bucket_index(Duration::from_secs(5000));
        assert!(
            (256..512).contains(&idx),
            "5000s should be in range 1, got {}",
            idx
        );

        // Range 2: 34816-559103s (buckets 512-767)
        let idx = buckets.get_bucket_index(Duration::from_secs(100000));
        assert!(
            (512..768).contains(&idx),
            "100000s should be in range 2, got {}",
            idx
        );

        // Range 3: 559104+ (buckets 768-1023)
        let idx = buckets.get_bucket_index(Duration::from_secs(600000));
        assert!(
            (768..1024).contains(&idx),
            "600000s should be in range 3, got {}",
            idx
        );
    }
}
