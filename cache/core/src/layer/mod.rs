//! Layer abstraction combining pool + organization + config.
//!
//! A layer is a single tier of storage in the cache hierarchy:
//!
//! - [`FifoLayer`]: FIFO-organized layer for admission queues (S3FIFO small queue)
//! - [`TtlLayer`]: TTL bucket-organized layer for main cache storage
//!
//! # Architecture
//!
//! ```text
//! +--------------------------------------------------+
//! |                     Layer                        |
//! |  +------------+  +-------------+  +-----------+  |
//! |  |    Pool    |  | Organization|  |  Config   |  |
//! |  | (segments) |  | (FIFO/TTL)  |  | (policy)  |  |
//! |  +------------+  +-------------+  +-----------+  |
//! +--------------------------------------------------+
//! ```
//!
//! Layers handle:
//! - Segment allocation and release
//! - Item storage and retrieval
//! - Eviction when space is needed
//! - Ghost/demotion decisions based on config

mod fifo_layer;
mod traits;
mod ttl_layer;

pub use fifo_layer::{EvictResult, FifoLayer, FifoLayerBuilder};
pub use traits::Layer;
#[cfg(all(test, not(feature = "loom")))]
pub(crate) use ttl_layer::MergeInFlight;
#[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
pub(crate) use ttl_layer::merge_wait_deadline_for_test;
pub(crate) use ttl_layer::{MergeWaitBudget, clear_deferred_contended, deferred_contended};
pub use ttl_layer::{TtlLayer, TtlLayerBuilder};

use crate::segment::{Segment, SegmentKeyVerify};
use crate::state::State;

/// Runs `mark` while holding a reference on `segment`, if `segment` is still
/// in the incarnation a location was issued against. Returns whether it ran.
///
/// A writer marks an item deleted after unlinking its entry. By then the
/// segment can have been evicted and refilled, with another key's item at the
/// same offset. The reference keeps the segment from being recycled between
/// the check and the mark.
pub(crate) fn mark_if_current<S: SegmentKeyVerify>(
    segment: &S,
    incarnation: u8,
    mark: impl FnOnce(),
) -> bool {
    if !segment.try_acquire_read() {
        return false;
    }
    let current = segment.incarnation() == incarnation;
    if current {
        mark();
    }
    segment.release_read();
    current
}

/// Runs `read` while holding a reference on `segment`, if `segment` is still
/// in the incarnation a location was issued against; `None` if it is not.
///
/// For the readers of a location that build no guard -- an item's TTL and
/// expiry. Unpinned, or pinned with no check of the tag, they read the
/// header or the segment deadline of whatever the segment holds now, which
/// after a reuse is another item's (CRUCIBLE-129).
pub(crate) fn read_if_current<S: SegmentKeyVerify, R>(
    segment: &S,
    incarnation: u8,
    read: impl FnOnce() -> Option<R>,
) -> Option<R> {
    #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
    crate::segment::interpose::fire(crate::segment::interpose::GET_BEFORE_PIN);
    if !segment.try_acquire_read() {
        return None;
    }
    let result = if segment.incarnation() == incarnation {
        read()
    } else {
        None
    };
    segment.release_read();
    result
}

/// Refuse an item that an empty segment of this pool cannot hold.
///
/// Returns `ItemTooLarge` when `header_size + key_len + optional_len +
/// value_len` exceeds the segment's `max_item_size`. A layer calls this
/// before its write loop, which appends to the write segment and allocates
/// another when the append fails.
///
/// `segment` is any segment of the pool (they all have the same capacity and
/// stride); `None`, an empty pool, accepts everything, which leaves the
/// write loop's `OutOfMemory` as the answer.
pub(crate) fn check_item_fits<S: Segment>(
    segment: Option<&S>,
    header_size: usize,
    key_len: usize,
    value_len: usize,
    optional_len: usize,
) -> crate::error::CacheResult<()> {
    let Some(segment) = segment else {
        return Ok(());
    };
    let size = header_size
        .saturating_add(key_len)
        .saturating_add(optional_len)
        .saturating_add(value_len);
    let max = segment.max_item_size();
    if size > max {
        return Err(crate::error::CacheError::ItemTooLarge { size, max });
    }
    Ok(())
}

/// The demoter type for an eviction that demotes nothing.
pub(crate) type NoDemoter = fn(&[u8], &[u8], &[u8], std::time::Duration, crate::location::Location);

/// Claim a drained segment for exclusive access: `Draining -> Locked`.
///
/// Returns `true` iff this caller won the claim. `Locked` is the only state
/// that refuses *every* class of fresh reader -- `Draining` deliberately still
/// admits key-verify readers, so a lookup or insert resolving an entry that
/// still points into a segment being swept can verify its key -- so it is the
/// transition past which the segment's bytes may be rewritten.
///
/// # Claim, then count. Never count, then claim (#133)
///
/// Before this existed, both non-blocking eviction paths read `ref_count`
/// first and CASed to `Locked` only if it was zero:
///
/// ```text
/// evictor: R(ref_count)   then W(state = Locked)   then clears bytes
/// reader : W(ref_count)   then R(state)            then reads bytes
/// ```
///
/// Every access there is already `SeqCst`, and the bad outcome is still
/// reachable under a full SC total order -- the reader's `fetch_add` and
/// re-check simply both land in the gap between the evictor's load and its
/// CAS. It is a TOCTOU, not a Dekker pair, so no memory ordering fixes it;
/// #131's `SeqCst` work does not touch it. The failure is not a
/// use-after-free (pool memory stays mapped) but a *wrong verify result*: a
/// reader mid-`verify_key_at_offset` while the evictor clears the segment.
///
/// Inverting the order removes it outright. Once the claim is published no
/// fresh pin is admitted, so a `ref_count` read taken after it can only be
/// invalidated downwards, and "zero" stays true. The `SeqCst` on the CAS (via
/// `state::transition_excludes_readers`) is what orders that read against a
/// reader still mid-pin.
///
/// Callers that lose the claim, or that win it and then find readers, must
/// **not** clear anything: they defer through [`condemn_and_reclaim`].
pub(crate) fn try_claim_for_clear<S: Segment>(segment: &S) -> bool {
    #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
    crate::segment::interpose::fire(crate::segment::interpose::CLAIM_BEFORE_CAS);

    segment.cas_metadata(State::Draining, State::Locked, None, None)
}

/// Condemn a segment whose readers have not all left, and reclaim it if they
/// have in the meantime.
///
/// `from` is the state this caller holds: `Locked` if it won
/// [`try_claim_for_clear`] and then found the count non-zero, `Draining` if it
/// never claimed. Either way the segment lands in `AwaitingRelease`, where no
/// fresh reference is admitted and the last one out owes the
/// `AwaitingRelease -> Free` handoff.
///
/// Returns `true` iff *this* call completed that handoff -- i.e. the segment
/// is already back on the free queue and the caller may report the eviction as
/// fully processed.
///
/// # The race fix, and why it is not optional
///
/// The `ref_count` re-read after the CAS is the condemner half of the *other*
/// Dekker pair: this thread stores `AwaitingRelease` then loads `ref_count`,
/// while the last reader's drop stores `ref_count` then loads the state. If
/// the reader's decrement landed before the CAS, its own drop saw a state that
/// was not yet `AwaitingRelease` and declined; without this re-read the
/// segment strands in `AwaitingRelease` with `ref_count == 0` and nothing
/// sweeps it. `ref_count_seqcst`, because both halves have to sit in the one
/// total order or each side can conclude the other owes the free (#129).
///
/// This was written out four times -- both layers, both non-blocking paths --
/// which is why deleting any one copy left the suite green (#134). One body
/// means one place a test can call directly:
/// `condemn_and_reclaim_discharges_the_handoff_when_the_last_reader_already_left`,
/// which reddens when the reclaim attempt is dropped.
///
/// The `ref_count_seqcst() == 0` *gate* is a fast path and nothing more, and
/// is stated as such because a mutation matrix will otherwise report it as
/// uncovered. Since #131 the load-bearing copy of that check lives inside
/// `segment::try_free_condemned`, which re-reads `ref_count` (SeqCst) after
/// loading the state and declines if a reader has pinned since. Deleting the
/// gate here therefore changes no outcome and reddens nothing -- it only saves
/// a call on the common "readers still in" path. The check that does the work
/// is pinned by
/// `segment::tests::condemned_segment_is_not_freed_while_referenced`.
pub(crate) fn condemn_and_reclaim<S: Segment>(segment: &S, from: State) -> bool {
    condemn_and_reclaim_with(segment, from, S::release_condemned)
}

/// [`condemn_and_reclaim`] with the reclaim supplied by the caller, for a
/// segment that owns something the segment type itself does not know about.
///
/// The one caller is `IoUringDiskLayer`, whose segments hold a staging buffer
/// borrowed from a layer-owned pool. It detaches the buffer before
/// condemning; buffer pins keep it out of the pool until the last reader
/// unpins. Its reclaim detaches again in `segment::try_free_condemned`'s
/// `on_freed` hook, for a segment condemned with its buffer attached. That
/// hook runs after the winning CAS and before the push to the free queue, so
/// it cannot detach a buffer attached by the segment's next owner.
pub(crate) fn condemn_and_reclaim_with<S: Segment, R: FnOnce(&S) -> bool>(
    segment: &S,
    from: State,
    reclaim: R,
) -> bool {
    segment.cas_metadata(from, State::AwaitingRelease, None, None);
    segment.ref_count_seqcst() == 0 && reclaim(segment)
}
