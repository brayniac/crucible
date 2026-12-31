//! The boundary between appends in progress and a scan of a segment's items.
//!
//! An append reserves its bytes by moving `write_offset` forward, and only
//! then copies the item in. A scan that walks `0..write_offset` can therefore
//! reach an item whose header is still being copied: it reads bytes another
//! thread is writing, which is a data race and undefined behaviour, and a
//! half-written header gives the scan a wrong stride, so it misreads every
//! item after it (CRUCIBLE-80).
//!
//! The gate is a count of appends between "about to reserve" and "header and
//! key written". An append [`enter`]s before its reservation and [`leave`]s
//! once its header, optional bytes and key are in place. A scan calls
//! [`settled_write_offset`], which waits until the count reads zero, loads
//! `write_offset`, and starts again unless the count is still zero: every item
//! below the offset it returns is then written, and the scan's loads of it
//! happen after the writes.
//!
//! # Why a count, and not a committed offset
//!
//! Appends to one segment commit out of order: the second of two concurrent
//! appends can finish its copy first. A committed *offset* that a scan can
//! stop at has to be a contiguous prefix, so each append would wait for every
//! earlier one to commit before publishing its own -- a wait on every SET,
//! behind whichever writer is slowest. The count costs an append two more
//! atomic read-modify-writes on the line its reservation already writes,
//! which writers to the same segment contend on, and
//! puts the wait on the scan, which is the rare path. It also fits:
//! `SliceSegment`'s header is one 64-byte line with no room for another
//! 32-bit field.
//!
//! # Why the wait is bounded
//!
//! An append holds the gate only across its own copies, which wait on nothing
//! (on the file tier, a copy can also wait for a page fault).
//! A streamed SET (`begin_append`) leaves the gate once its header and key are
//! written, before any of the value is received: the item is written deleted
//! and stays deleted until `finalize_append`, so a scan skips it without
//! reading the value, and a receive that stalls (CRUCIBLE-28) never holds the
//! gate. A scan therefore waits at most for the copies of the appends in
//! progress when it looks.
//!
//! Nothing that holds the gate may scan the segment it holds, or the scan
//! waits on itself.
//!
//! # Why the orderings are enough
//!
//! `enter` is sequenced before the reservation's `AcqRel` CAS. A scan's
//! `Acquire` load of `write_offset` that covers the reservation reads that CAS
//! or a later one in its release sequence (every change to `write_offset`
//! outside an exclusively-owned reset is a CAS), so `enter` happens before the
//! scan's second load of the count, which reads `enter` or a later change. Each
//! append's `leave` follows its own `enter`, so a count of zero read there
//! means that append's `leave` is already in the count's modification order;
//! every change to the count is a read-modify-write, so the `Acquire` load
//! synchronizes with that `Release` `leave`, and the append's writes happen
//! before everything the scan reads next.
//!
//! An append that reserves after the scan's load of `write_offset` is not
//! covered by the offset, and the scan does not read its bytes.
//!
//! The argument leans on every change to `write_offset` being a CAS. The
//! resets are plain `Relaxed` stores (`try_reserve` on the Free -> Reserved
//! transition, `reset`, `force_free`), and a plain store ends a release
//! sequence, so an `enter` from before a reset would not be ordered by a CAS
//! after it. The appends that hold the segment have no such `enter`.
//! The `write_item_pinned`s of `TtlLayer` and `FifoLayer`,
//! `DiskLayer::write_item` and the `begin_write_item`s of `TtlLayer`,
//! `DiskLayer` and `FifoLayer` pin with `try_pin_for_append`, which succeeds
//! only on a Live segment.
//! `IoUringDiskLayer::write_item_with_buffers` holds a segment reference via
//! `pin_for_read`. A pinned or referenced segment is not freed, so those
//! appends' `enter` and `leave` fall within one incarnation, after the reset
//! that began it. A merge destination is written by its one owner. Without
//! the pin, a writer that stalls after choosing a segment can reserve in it
//! after it is freed and copy after it is reused. The gate neither orders
//! such a copy before a scan of the new incarnation nor stops it overwriting
//! that incarnation's items, so every append path must pin.
//!
//! # An append against a seal
//!
//! A segment whose items are snapshotted when it is sealed -- the io_uring
//! disk tier flushes `[0, settled_write_offset)` and drops everything past it
//! -- needs more than a scan does: every append that reserves must be below
//! the snapshot. An append that saw the segment `Live` before the seal and
//! reserved after the snapshot was answered Ok and then lost (CRUCIBLE-139).
//!
//! So such an append enters with [`enter_fenced`] -- the increment, then a
//! `SeqCst` fence -- loads the state and backs out unless it is `Live`. The
//! sealer seals, and its [`settled_write_offset`] begins with a `SeqCst`
//! fence and loads the count before it loads the offset. The two fences are
//! in the single total order of `SeqCst` operations. If the append's comes
//! first, the sealer's load of the count reads the increment or a later
//! change: it waits until the append leaves, and the `Release` `leave` it
//! reads orders the reservation before its load of the offset. If the
//! sealer's comes first, the append's load of the state reads the seal, and
//! it backs out without reserving. A count loaded before the offset is what
//! lets an append that enters and leaves between the two loads escape the
//! snapshot, which is why the count is loaded first.
//!
//! Fences, and not only `SeqCst` accesses (the increment, the state load and
//! the seal's CAS are `SeqCst` too): loom models a `SeqCst` access as
//! `AcqRel` and a `SeqCst` fence faithfully, so only the fences let the loom
//! model below check the pairing.
//!
//! The RAM appends keep `Relaxed` [`enter`] and no fence: no RAM segment
//! drops an item past a snapshot, and their scans need only the argument
//! above.
//!
//! # What the gate does not cover: value bytes of a streamed SET
//!
//! A streamed append leaves the gate before its value is received, so the
//! offset [`settled_write_offset`] returns covers that item's header and key
//! but not its value. A scan must decide from the item's flags byte whether
//! the value is there: `finalize_append` clears the deleted bit with a
//! `Release` RMW after the value is written, and `read_flags` loads the byte
//! with `Acquire`, so a scan that sees the bit clear also sees the value. A
//! scan that sees it set skips the item and does not read its value. Any
//! new reader of value bytes found by a scan, rather than through a
//! hashtable lookup, must go through `read_flags` before the value.

use crate::sync::{AtomicU16, AtomicU32, Ordering, fence};

/// Spins before a waiting scan starts yielding its thread.
const SPINS_BEFORE_YIELD: u32 = 64;

/// Mark an append in progress. Call before reserving space.
#[inline]
pub(crate) fn enter(in_flight: &AtomicU16) {
    let previous = in_flight.fetch_add(1, Ordering::Relaxed);
    debug_assert!(previous < u16::MAX, "appends in progress overflow");
}

/// As [`enter`], for an append that then checks the segment is still `Live`
/// and backs out if it is not (`DiskSegmentMeta::append_item`).
///
/// Followed by a `SeqCst` fence, which pairs with the one that begins
/// [`settled_write_offset`]: either the append's check sees the seal and it
/// does not reserve, or the sealer's wait sees the append. See "An append
/// against a seal" in the module docs.
#[inline]
pub(crate) fn enter_fenced(in_flight: &AtomicU16) {
    let previous = in_flight.fetch_add(1, Ordering::SeqCst);
    debug_assert!(previous < u16::MAX, "appends in progress overflow");
    fence(Ordering::SeqCst);
}

/// Mark an append done: its reservation failed, or its header, optional
/// bytes and key are written.
#[inline]
pub(crate) fn leave(in_flight: &AtomicU16) {
    let previous = in_flight.fetch_sub(1, Ordering::Release);
    debug_assert!(previous > 0, "leave without enter");
}

/// The offset a scan may read items up to: `write_offset`, once no append
/// that reserved below it is still writing its header or key.
///
/// Waits for those appends. See the module docs for why the wait is bounded.
pub(crate) fn settled_write_offset(write_offset: &AtomicU32, in_flight: &AtomicU16) -> u32 {
    // Pairs with the fence in `enter_fenced`, for a sealer that sealed
    // before calling this.
    fence(Ordering::SeqCst);
    let mut spins = 0u32;
    loop {
        // Zero, then the offset, then zero again. The first zero is what a
        // sealer needs: every append that entered before it has left, and
        // its reservation is below the offset loaded after it. The second is
        // what a scan of a segment still taking appends needs: an append
        // that reserved below the offset is done writing.
        if in_flight.load(Ordering::SeqCst) == 0 {
            let offset = write_offset.load(Ordering::Acquire);
            if in_flight.load(Ordering::SeqCst) == 0 {
                return offset;
            }
        }
        if spins < SPINS_BEFORE_YIELD {
            spins += 1;
            crate::sync::spin_loop();
        } else {
            crate::sync::yield_now();
        }
    }
}

/// Loom models of the gate: two appends against one scan.
///
/// Item bytes live in loom `UnsafeCell`s, so loom reports any read of an
/// item that is not ordered after its write -- the race TSan found.
#[cfg(all(test, feature = "loom"))]
mod loom_tests {
    use super::*;
    use loom::cell::UnsafeCell;
    use loom::sync::Arc;
    use loom::thread;

    /// Items are one slot each, so `write_offset` counts slots.
    const SLOTS: usize = 2;

    struct Segment {
        write_offset: AtomicU32,
        in_flight: AtomicU16,
        slots: [UnsafeCell<u8>; SLOTS],
    }

    impl Segment {
        fn new() -> Self {
            Self {
                write_offset: AtomicU32::new(0),
                in_flight: AtomicU16::new(0),
                slots: [UnsafeCell::new(0), UnsafeCell::new(0)],
            }
        }

        /// `append_with_header`: enter, reserve one slot, write it, leave.
        fn append(&self, value: u8) {
            enter(&self.in_flight);
            let slot = self.write_offset.fetch_add(1, Ordering::AcqRel) as usize;
            self.slots[slot].with_mut(|p| unsafe { *p = value });
            leave(&self.in_flight);
        }

        /// The eviction sweep: read every slot below the bound.
        fn scan(&self, bound: u32) -> Vec<u8> {
            (0..bound as usize)
                .map(|slot| self.slots[slot].with(|p| unsafe { *p }))
                .collect()
        }
    }

    /// Preemption-bounded, as the `slice_segment` models are: the scan's
    /// wait loop makes the unbounded schedule space too large to finish.
    fn bounded() -> loom::model::Builder {
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(3);
        builder
    }

    /// A scan bounded by `settled_write_offset` reads only written items,
    /// and reads them whole.
    #[test]
    fn a_scan_reads_only_items_whose_append_finished() {
        bounded().check(|| {
            let segment = Arc::new(Segment::new());
            let writers: Vec<_> = [1u8, 2]
                .into_iter()
                .map(|value| {
                    let segment = Arc::clone(&segment);
                    thread::spawn(move || segment.append(value))
                })
                .collect();

            let bound = settled_write_offset(&segment.write_offset, &segment.in_flight);
            let items = segment.scan(bound);
            assert!(items.iter().all(|&v| v == 1 || v == 2), "{items:?}");

            for writer in writers {
                writer.join().unwrap();
            }
        });
    }

    /// The control: a scan bounded by `write_offset` alone reads an item
    /// while its append writes it. Loom reports the race as a panic.
    #[test]
    #[should_panic(expected = "Causality violation")]
    fn a_scan_to_the_reserved_offset_races_the_append() {
        bounded().check(|| {
            let segment = Arc::new(Segment::new());
            let writer = {
                let segment = Arc::clone(&segment);
                thread::spawn(move || segment.append(1))
            };

            let bound = segment.write_offset.load(Ordering::Acquire);
            let _ = segment.scan(bound);

            writer.join().unwrap();
        });
    }

    const LIVE: u8 = 0;
    const SEALED: u8 = 1;

    /// A segment whose seal snapshots its items, as the io_uring disk tier's
    /// flush does (CRUCIBLE-139).
    struct SealableSegment {
        state: loom::sync::atomic::AtomicU8,
        write_offset: AtomicU32,
        in_flight: AtomicU16,
        slots: [UnsafeCell<u8>; SLOTS],
    }

    impl SealableSegment {
        fn new() -> Self {
            Self {
                state: loom::sync::atomic::AtomicU8::new(LIVE),
                write_offset: AtomicU32::new(0),
                in_flight: AtomicU16::new(0),
                slots: [UnsafeCell::new(0), UnsafeCell::new(0)],
            }
        }

        /// `DiskSegmentMeta::append_item`: `enter_live`, reserve, write,
        /// leave. The writer saw the segment `Live` before it got here, so
        /// without `check_live` it appends whatever the state is now.
        /// Without `fenced` it enters as a RAM append does.
        fn append(&self, value: u8, check_live: bool, fenced: bool) -> Option<u32> {
            if fenced {
                enter_fenced(&self.in_flight);
            } else {
                enter(&self.in_flight);
            }
            if check_live && self.state.load(Ordering::SeqCst) != LIVE {
                leave(&self.in_flight);
                return None;
            }
            let slot = self.write_offset.fetch_add(1, Ordering::AcqRel);
            self.slots[slot as usize].with_mut(|p| unsafe { *p = value });
            leave(&self.in_flight);
            Some(slot)
        }

        /// The seal and the flush's snapshot: seal, then copy every slot
        /// below the bound `settle` returns.
        fn seal(&self, settle: impl Fn(&AtomicU32, &AtomicU16) -> u32) -> u32 {
            self.state
                .compare_exchange(LIVE, SEALED, Ordering::SeqCst, Ordering::SeqCst)
                .expect("one sealer");
            let bound = settle(&self.write_offset, &self.in_flight);
            for slot in &self.slots[..bound as usize] {
                slot.with(|p| unsafe { *p });
            }
            bound
        }
    }

    /// Runs one append against one seal, and fails if the append was
    /// answered with a slot the snapshot does not cover.
    fn append_against_seal(
        check_live: bool,
        fenced: bool,
        settle: fn(&AtomicU32, &AtomicU16) -> u32,
    ) {
        bounded().check(move || {
            let segment = Arc::new(SealableSegment::new());
            let writer = {
                let segment = Arc::clone(&segment);
                thread::spawn(move || segment.append(1, check_live, fenced))
            };
            let bound = segment.seal(settle);
            if let Some(slot) = writer.join().unwrap() {
                assert!(
                    slot < bound,
                    "an append past the snapshot: {slot} >= {bound}"
                );
            }
        });
    }

    /// An append that checks `Live` inside the gate either backs out or
    /// lands below the snapshot the seal takes, and the snapshot reads it
    /// whole.
    #[test]
    fn an_append_against_a_seal_lands_below_the_snapshot_or_backs_out() {
        append_against_seal(true, true, settled_write_offset);
    }

    /// The control: an append that does not check appends past the
    /// snapshot.
    #[test]
    #[should_panic(expected = "an append past the snapshot")]
    fn an_append_that_does_not_check_live_lands_past_the_snapshot() {
        append_against_seal(false, true, settled_write_offset);
    }

    /// The control: without the fence after the increment, the check can
    /// read `Live` while the sealer's wait reads no append in progress.
    #[test]
    #[should_panic(expected = "an append past the snapshot")]
    fn an_append_that_enters_without_the_fence_lands_past_the_snapshot() {
        append_against_seal(true, false, settled_write_offset);
    }

    /// The control: a sealer that loads the offset before the count -- as
    /// `settled_write_offset` did -- misses an append that enters before
    /// the seal and leaves between its loads, fence or no fence.
    #[test]
    #[should_panic(expected = "an append past the snapshot")]
    fn a_snapshot_that_loads_the_offset_first_misses_an_append() {
        append_against_seal(true, true, |write_offset, in_flight| {
            fence(Ordering::SeqCst);
            loop {
                let offset = write_offset.load(Ordering::Acquire);
                if in_flight.load(Ordering::Acquire) == 0 {
                    return offset;
                }
                loom::thread::yield_now();
            }
        });
    }

    /// One streamed item: its header and key, the flags byte, and the value
    /// received after the append leaves the gate.
    struct StreamedSegment {
        write_offset: AtomicU32,
        in_flight: AtomicU16,
        header: UnsafeCell<u8>,
        flags: loom::sync::atomic::AtomicU8,
        value: UnsafeCell<u8>,
    }

    const DELETED: u8 = 0x40;

    impl StreamedSegment {
        fn new() -> Self {
            Self {
                write_offset: AtomicU32::new(0),
                in_flight: AtomicU16::new(0),
                header: UnsafeCell::new(0),
                flags: loom::sync::atomic::AtomicU8::new(0),
                value: UnsafeCell::new(0),
            }
        }

        /// `begin_append`, the value's receive, then `finalize_append`.
        fn streamed_append(&self, value: u8) {
            enter(&self.in_flight);
            let slot = self.write_offset.fetch_add(1, Ordering::AcqRel);
            assert_eq!(slot, 0);
            self.header.with_mut(|p| unsafe { *p = 7 });
            // Written deleted, as part of the header copy.
            self.flags.store(DELETED, Ordering::Relaxed);
            leave(&self.in_flight);

            // The receive, outside the gate.
            self.value.with_mut(|p| unsafe { *p = value });
            // `finalize_append`.
            self.flags.fetch_and(!DELETED, Ordering::Release);
        }

        /// The sweep: decode the header below the bound, and read the value
        /// only if the flags byte, loaded with `flags_order`, says it is
        /// there.
        fn scan(&self, flags_order: Ordering) -> Option<u8> {
            let bound = settled_write_offset(&self.write_offset, &self.in_flight);
            if bound == 0 {
                return None;
            }
            let header = self.header.with(|p| unsafe { *p });
            assert_eq!(header, 7, "a scan read a header mid-copy");
            if self.flags.load(flags_order) & DELETED != 0 {
                return None;
            }
            Some(self.value.with(|p| unsafe { *p }))
        }
    }

    /// A streamed append leaves the gate before its value is received, so
    /// the scan does not wait for the receive; the flags byte, `Acquire` as
    /// `read_flags` loads it, is what orders the value before a scan that
    /// reads it.
    ///
    /// The model's flags byte is its own atomic: `read_flags` itself does
    /// not run under loom here, so this test does not fail if `read_flags`
    /// reverts to `Relaxed`. It models the protocol; the control below shows
    /// the `Relaxed` load is what breaks it.
    #[test]
    fn a_scan_reads_a_streamed_value_only_once_finalize_published_it() {
        bounded().check(|| {
            let segment = Arc::new(StreamedSegment::new());
            let writer = {
                let segment = Arc::clone(&segment);
                thread::spawn(move || segment.streamed_append(9))
            };

            if let Some(value) = segment.scan(Ordering::Acquire) {
                assert_eq!(value, 9, "a scan read a value before it was received");
            }

            writer.join().unwrap();
        });
    }

    /// The control: with a `Relaxed` flags load, a scan that sees the deleted bit clear is not ordered after the value's
    /// receive, and loom reports the read of it.
    #[test]
    #[should_panic(expected = "Causality violation")]
    fn a_relaxed_flags_load_does_not_order_a_streamed_value() {
        bounded().check(|| {
            let segment = Arc::new(StreamedSegment::new());
            let writer = {
                let segment = Arc::clone(&segment);
                thread::spawn(move || segment.streamed_append(9))
            };

            let _ = segment.scan(Ordering::Relaxed);

            writer.join().unwrap();
        });
    }
}
