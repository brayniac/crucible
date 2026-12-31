//! Whether a write's own eviction took the item its command read, and how
//! a DELETE or a flush meanwhile still wins.
//!
//! A read-modify-write -- INCR, EXPIRE, APPEND, PREPEND, memcache `cas` --
//! reads an item, writes the new value, and publishes it with a
//! compare-and-swap on the read item's location. REPLACE and SET XX find the
//! key, write, and update the entry the key has then. On a full cache the write
//! makes space first, and that eviction can take the very item that was
//! read: its entry is then gone, the swap fails, and a retry finds the key
//! absent. EXPIRE answered `:0`, INCR started the counter again from its
//! initial value, and APPEND reported the key missing, although nothing but
//! the command itself had touched the key. REPLACE answered that there was no
//! key, and it was gone.
//!
//! # The watch
//!
//! [`watch`] names the read item's location for the duration of the write.
//! The hashtable reports here every entry it is about to unlink or turn into
//! a ghost, every one it did, and every one it moves, on this thread. A
//! removal of the watched location makes [`Ended::taken`] true; a move (a
//! demotion or a compaction) watches the new location instead, which
//! [`Ended::location`] gives. The command's own write is the only thing that
//! runs on this thread while the watch is set, so a DELETE, a flush or an
//! eviction by another client never sets it. The caller then publishes the
//! new item as an ADD would (the *fallback*).
//!
//! # A DELETE or flush in the fallback's window
//!
//! From the command's own unlink of the entry to the ADD, the key is
//! absent. A DELETE then finds nothing, or removes a SET that ran meanwhile;
//! a flush clears nothing of the key. Without more the ADD then brought the
//! old key back. So the fallback and the removals meet here, through a
//! [`Fallbacks`] each cache holds:
//!
//! * The fallback, just before its unlink of the watched entry, adds one to
//!   `started` and loads the kill word of its key's stripe (`kills`). After
//!   its publish it fences and loads the kill word and `flushes_started`
//!   again. If a DELETE of its key, or any flush, ran meanwhile, it removes
//!   the entry it published, and the command answers as if its swap had
//!   lost to that removal. If the item was moved since the publish, by a
//!   compaction, a merge or a demotion, it is removed at its new place. Then
//!   it adds one to `finished`.
//! * A DELETE loads `finished`, looks the key up and removes it, fences,
//!   and loads `started`. Equal, it is done. Otherwise a fallback may be
//!   running: it raises its stripe's kill word, fences, and looks the key
//!   up again, removing what it finds.
//! * A flush raises `flushes_started`, fences, clears the hashtable, and
//!   raises `flushes_finished`. The fallback loaded `flushes_finished`
//!   before its command's first lookup.
//!
//! Why a DELETE of the key always wins (every access to the words here is
//! `SeqCst`; the hashtable's own are weaker, hence the fences):
//!
//! * If the DELETE's first lookup saw the fallback's unlink, then `started`
//!   was raised before that unlink (released by its compare-exchange and
//!   acquired by the lookup), so the DELETE's load of `started` counts it.
//!   Any fallback the load counts but whose end the DELETE's earlier load of
//!   `finished` did not count makes the two differ; one whose end it did
//!   count had published before the DELETE's lookup, which then saw the
//!   publish. So when the counts are equal, the first lookup saw the
//!   key's entry, or a state before the fallback's unlink: its removal then
//!   took the entry the fallback was to unlink, the fallback's unlink found
//!   nothing, and no fallback ran.
//! * Otherwise the DELETE raises the kill word and fences, then looks up;
//!   the fallback publishes and fences, then loads the kill word. Of the two
//!   fences one comes first in the single order of `SeqCst` operations:
//!   the DELETE's second lookup sees the publish and removes it, or the
//!   fallback's load sees the raised word and removes its own entry.
//!
//! A flush is the same exchange through `flushes_started`, with the clear
//! as the second lookup; a fallback that a flush's start precedes but whose
//! first lookup it does not (the flush was still clearing) sees
//! `flushes_started` differ from the `flushes_finished` it loaded.
//!
//! The kill word holds a count in its low [`KILL_COUNT_BITS`] bits and, in
//! the rest, the high bits of the hash of the last key a DELETE killed. A
//! fallback whose word moved on by one DELETE of another key keeps its
//! entry, so a DELETE of another key on the stripe does not restart a
//! counter. Two DELETEs on the stripe during one fallback, or one of
//! another key whose hash shares those bits, look like a DELETE of the key:
//! the command then answers as after a DELETE of the key, and an INCR
//! starts again from its initial value. That needs two DELETEs of keys of
//! one stripe of [`KILL_STRIPES`] in a window of a few microseconds, and
//! counts only if the command's own write evicted the segment of the item it
//! read: on the io_uring tier the window also opens for the eviction of
//! another segment, and the command then does not check it.
//!
//! A backend that unlinks the read item's entry itself, as the slab
//! backend's eviction does, needs no watch: it calls [`Fallbacks::enter`],
//! which does what the watch's first report does, and keeps the [`Pending`]
//! it returns. It calls it before its lookups can decline the entry, not
//! only before the unlink: the slab eviction locks a slab before it unlinks
//! the slab's items one by one, and a DELETE that finds the entry of an item
//! in a locked slab answers that the key is absent. The proof above then
//! holds with "declined the entry" beside "saw the unlink". The window then
//! lasts as long as the slab's eviction, milliseconds for a slab of many
//! small items, but still opens only when the slab holds the item read.
//!
//! A disk layer's eviction does the same to a watched entry: it locks the
//! segment before it unlinks the segment's items. [`before_claim`] opens the
//! window before that. On the io_uring tier the entries of a flushed segment
//! are declined earlier, once the segment is detached from its bucket, so
//! [`before_detach`] opens the window before an eviction picks a segment of
//! the tier that holds the item read. Nor are those entries unlinked, as
//! their keys are only on disk: they stay, and every lookup declines them.
//! The watch then ends with [`Ended::held`] but not `taken`, and the command
//! swaps the entry for its own, which succeeds only if it still names the
//! item found. A command that swapped such an entry, or one it read, must
//! check its [`Pending`] all the same: a DELETE in the window was told that
//! the key is absent.
//!
//! All this is about a command's own eviction. A DELETE that declines an
//! entry because *another* thread's eviction holds the disk segment opens no
//! window, and a compare-and-swap by a command that read the item before can
//! still store the key again. REPLACE does not swap such an entry.
//!
//! # Cost
//!
//! Outside a watch the hooks cost two thread-local loads and compares per
//! entry the hashtable removes (one before, one after), and one per entry
//! it moves; a SET pays them only for what its eviction removes or moves.
//! A DELETE adds two loads of lines written only by fallbacks, and a fence:
//! measured at about 5 ns of 210 for a DELETE that finds its key and 10 ns
//! of 175 for one that does not. A flush adds two increments. A GET adds
//! nothing.

use std::cell::Cell;

use crate::location::Location;
use crate::sync::{AtomicU64, Ordering, fence};

/// No location is watched. A ghost is never an item's location.
const NONE: u64 = Location::MAX_RAW;

/// Number of kill words. A power of two.
pub(crate) const KILL_STRIPES: usize = 1024;

/// Low bits of a kill word that count the DELETEs that raised it.
pub(crate) const KILL_COUNT_BITS: u32 = 16;
const KILL_COUNT_MASK: u64 = (1 << KILL_COUNT_BITS) - 1;

/// A counter on a cache line of its own.
#[repr(align(64))]
struct Padded(AtomicU64);

/// What the read-modify-writes, DELETEs and flushes of one cache share, so
/// that a DELETE or a flush wins against a read-modify-write whose own write
/// evicted the item it read, and which then publishes its new value as an
/// ADD. Exported as `OwnEvictionFallbacks`. The calls, in order:
///
/// * A read-modify-write: [`Self::flushes_finished`], its lookup,
///   [`Self::enter`] before its eviction can make a DELETE's lookup miss the
///   key, the unlink of the item read, the ADD, then
///   [`Pending::removed_meanwhile`]. If that is true, it removes the entry
///   it added and starts again; the [`Pending`] is dropped after that.
/// * A DELETE: [`Self::delete_begin`], its lookup and removal, then
///   [`Self::delete_must_look_again`]. If that is true, a second lookup and
///   removal.
/// * A flush: [`Self::flush_begin`], the clear, [`Self::flush_end`].
pub struct Fallbacks {
    started: Padded,
    finished: Padded,
    flushes_started: Padded,
    flushes_finished: Padded,
    kills: Box<[AtomicU64]>,
}

impl Fallbacks {
    /// Counters at zero: no fallback, DELETE or flush has run.
    pub fn new() -> Self {
        Self {
            started: Padded(AtomicU64::new(0)),
            finished: Padded(AtomicU64::new(0)),
            flushes_started: Padded(AtomicU64::new(0)),
            flushes_finished: Padded(AtomicU64::new(0)),
            kills: (0..KILL_STRIPES).map(|_| AtomicU64::new(0)).collect(),
        }
    }

    /// Called by a DELETE before its first lookup; pass the result to
    /// [`Self::delete_must_look_again`].
    #[inline]
    pub fn delete_begin(&self) -> u64 {
        self.finished.0.load(Ordering::SeqCst)
    }

    /// Called by a DELETE of `key` after its first lookup and removal:
    /// whether a fallback may be running, so that the DELETE must look the
    /// key up and remove it again. If so, it has told such fallbacks of the
    /// key to remove what they publish.
    #[inline]
    pub fn delete_must_look_again(&self, begun: u64, key: &[u8]) -> bool {
        fence(Ordering::SeqCst);
        if self.started.0.load(Ordering::SeqCst) == begun {
            return false;
        }
        let hash = crate::key_locks::key_hash(key);
        let word = &self.kills[stripe(hash)];
        let mut current = word.load(Ordering::SeqCst);
        loop {
            let next = (hash & !KILL_COUNT_MASK) | (current.wrapping_add(1) & KILL_COUNT_MASK);
            match word.compare_exchange_weak(current, next, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => break,
                Err(now) => current = now,
            }
        }
        fence(Ordering::SeqCst);
        true
    }

    /// Called by a flush before it clears the hashtable.
    pub fn flush_begin(&self) {
        self.flushes_started.0.fetch_add(1, Ordering::SeqCst);
        fence(Ordering::SeqCst);
    }

    /// Called by a flush once it cleared the hashtable.
    pub fn flush_end(&self) {
        self.flushes_finished.0.fetch_add(1, Ordering::SeqCst);
    }

    /// Called by a read-modify-write before its first lookup; pass the
    /// result to `watch`, or to [`Self::enter`].
    #[inline]
    pub fn flushes_finished(&self) -> u64 {
        self.flushes_finished.0.load(Ordering::SeqCst)
    }

    /// Open a fallback's window by hand, for a backend whose write removes
    /// the read item's entry itself rather than through the hashtable's
    /// reports to a `watch`: call it before that removal, and before any
    /// lookup can decline the entry because the item is being evicted. Drop
    /// the result if the removal finds the entry gone. `flushes_seen` is
    /// [`Self::flushes_finished`], loaded before the command's first lookup.
    /// After the ADD publishes, [`Pending::removed_meanwhile`] tells
    /// whether to take the entry out again.
    pub fn enter<'a>(&'a self, key: &'a [u8], flushes_seen: u64) -> Pending<'a> {
        self.started.0.fetch_add(1, Ordering::SeqCst);
        Pending {
            fallbacks: self,
            key,
            kills_seen: self.kills[stripe(crate::key_locks::key_hash(key))].load(Ordering::SeqCst),
            flushes_seen,
        }
    }
}

impl Default for Fallbacks {
    fn default() -> Self {
        Self::new()
    }
}

fn stripe(hash: u64) -> usize {
    (hash as usize) & (KILL_STRIPES - 1)
}

/// How many fallbacks have entered their window; for tests.
#[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
impl Fallbacks {
    pub(crate) fn started_count(&self) -> u64 {
        self.started.0.load(Ordering::SeqCst)
    }
}

/// A key other than `key` whose DELETEs raise `key`'s kill word.
#[cfg(all(test, not(feature = "loom")))]
pub(crate) fn same_stripe(key: &[u8]) -> Vec<u8> {
    let target = stripe(crate::key_locks::key_hash(key));
    (0u32..)
        .map(|i| format!("other{i}").into_bytes())
        .find(|k| k != key && stripe(crate::key_locks::key_hash(k)) == target)
        .expect("some key shares the stripe")
}

/// The watch's state beside the location.
#[derive(Clone, Copy)]
struct Context {
    taken: bool,
    /// Set once `started` was raised, with `kills_seen`.
    entered: bool,
    /// This thread's eviction took the disk segment holding the item.
    held: bool,
    kills_seen: u64,
    key: *const u8,
    key_len: usize,
    fallbacks: *const Fallbacks,
    flushes_seen: u64,
}

thread_local! {
    static WATCHED: Cell<u64> = const { Cell::new(NONE) };
    static CONTEXT: Cell<Option<Context>> = const { Cell::new(None) };
}

/// A watch on one location, from [`watch`] until [`Watch::end`].
pub(crate) struct Watch<'a> {
    previous: (u64, Option<Context>),
    /// [`Watch::end`] ran: a [`Pending`] counts the fallback's end.
    ended: bool,
    _borrows: std::marker::PhantomData<(&'a [u8], &'a Fallbacks)>,
}

/// Watch `location`, where `key`'s item was read, on this thread until the
/// returned [`Watch`] ends. `flushes_seen` is
/// [`Fallbacks::flushes_finished`], loaded before the read.
///
/// Watches do not nest in practice; a nested one restores the outer watch
/// when it ends, though removals seen meanwhile are its own.
pub(crate) fn watch<'a>(
    location: Location,
    key: &'a [u8],
    fallbacks: &'a Fallbacks,
    flushes_seen: u64,
) -> Watch<'a> {
    let context = Context {
        taken: false,
        entered: false,
        held: false,
        kills_seen: 0,
        key: key.as_ptr(),
        key_len: key.len(),
        fallbacks,
        flushes_seen,
    };
    let previous = (
        WATCHED.with(|w| w.replace(location.as_raw())),
        CONTEXT.with(|c| c.replace(Some(context))),
    );
    Watch {
        previous,
        ended: false,
        _borrows: std::marker::PhantomData,
    }
}

/// What a watch saw; see [`Watch::end`].
pub(crate) struct Ended<'a> {
    /// This thread removed the watched item's entry.
    pub(crate) taken: bool,
    /// This thread's eviction took the disk segment holding the item.
    pub(crate) held: bool,
    /// Where the watched item's entry is now, if not taken.
    pub(crate) location: Option<Location>,
    /// Set if this thread was about to remove the entry, or to take a disk
    /// segment that may hold its item (then perhaps without `taken`): held until
    /// the command has published and checked for removals, see
    /// [`Pending::removed_meanwhile`].
    pub(crate) pending: Option<Pending<'a>>,
}

impl<'a> Watch<'a> {
    /// End the watch.
    pub(crate) fn end(mut self) -> Ended<'a> {
        self.ended = true;
        let watched = WATCHED.with(Cell::get);
        let context = CONTEXT.with(Cell::get).expect("a watch is set");
        let key = std::ptr::slice_from_raw_parts(context.key, context.key_len);
        // SAFETY: both were borrowed for 'a when the watch was set.
        let (key, fallbacks): (&'a [u8], &'a Fallbacks) = unsafe { (&*key, &*context.fallbacks) };
        Ended {
            taken: context.taken,
            held: context.held,
            location: (!context.taken && watched != NONE).then(|| Location::from_raw(watched)),
            // Built only if entered: a `Pending` counts in `finished` when
            // dropped.
            pending: context.entered.then(|| Pending {
                fallbacks,
                key,
                kills_seen: context.kills_seen,
                flushes_seen: context.flushes_seen,
            }),
        }
        // `self` drops here and restores the previous watch.
    }
}

impl Drop for Watch<'_> {
    fn drop(&mut self) {
        // Dropped without `end`: the write panicked. Were `finished` left
        // behind `started`, every later DELETE would look twice.
        if !self.ended
            && let Some(context) = CONTEXT.with(Cell::get)
            && context.entered
        {
            // SAFETY: borrowed for as long as the watch.
            let fallbacks = unsafe { &*context.fallbacks };
            fallbacks.finished.0.fetch_add(1, Ordering::SeqCst);
        }
        WATCHED.with(|w| w.set(self.previous.0));
        CONTEXT.with(|c| c.set(self.previous.1));
    }
}

/// A fallback in its window, from just before a DELETE could miss the
/// watched entry; counted in `finished` when dropped. Exported as
/// `OwnEvictionPending`.
#[must_use = "the window ends when this is dropped"]
pub struct Pending<'a> {
    fallbacks: &'a Fallbacks,
    key: &'a [u8],
    kills_seen: u64,
    flushes_seen: u64,
}

impl Pending<'_> {
    /// After the fallback published: whether a DELETE of the key or a flush
    /// ran since its read, so that it must remove what it published.
    pub fn removed_meanwhile(&self) -> bool {
        fence(Ordering::SeqCst);
        if self.fallbacks.flushes_started.0.load(Ordering::SeqCst) != self.flushes_seen {
            return true;
        }
        let hash = crate::key_locks::key_hash(self.key);
        let now = self.fallbacks.kills[stripe(hash)].load(Ordering::SeqCst);
        if now == self.kills_seen {
            return false;
        }
        // One DELETE of another key moved the word on: keep the entry.
        let one_more = now & KILL_COUNT_MASK == self.kills_seen.wrapping_add(1) & KILL_COUNT_MASK;
        !(one_more && now & !KILL_COUNT_MASK != hash & !KILL_COUNT_MASK)
    }
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        self.fallbacks.finished.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// The hashtable is about to unlink the entry at `location`, or make it a
/// ghost. Must be called before the compare-exchange that does it.
#[inline]
pub(crate) fn before_remove(location: u64) {
    if WATCHED.with(Cell::get) == location && location != NONE {
        enter();
    }
}

/// An eviction on this thread is about to detach a segment of a pool, which
/// `in_pool` tells of a location, and lookups decline a detached segment's
/// entries. Must be called before the segment is detached.
pub(crate) fn before_detach(in_pool: impl FnOnce(Location) -> bool) {
    let watched = WATCHED.with(Cell::get);
    if watched != NONE && in_pool(Location::from_raw(watched)) {
        enter();
    }
}

/// An eviction on this thread is about to lock a segment, after which lookups
/// decline its entries; `holds` tells whether a location is in that segment.
/// Must be called before the segment is locked.
pub(crate) fn before_claim(holds: impl FnOnce(Location) -> bool) {
    let watched = WATCHED.with(Cell::get);
    if watched != NONE && holds(Location::from_raw(watched)) {
        enter();
        CONTEXT.with(|c| c.set(c.get().map(|x| Context { held: true, ..x })));
    }
}

#[cold]
fn enter() {
    CONTEXT.with(|c| {
        let Some(mut context) = c.get() else {
            return;
        };
        if context.entered {
            return;
        }
        // SAFETY: borrowed by the watch, which is set.
        let (fallbacks, key) = unsafe {
            (
                &*context.fallbacks,
                &*std::ptr::slice_from_raw_parts(context.key, context.key_len),
            )
        };
        fallbacks.started.0.fetch_add(1, Ordering::SeqCst);
        context.kills_seen =
            fallbacks.kills[stripe(crate::key_locks::key_hash(key))].load(Ordering::SeqCst);
        context.entered = true;
        c.set(Some(context));
    });
}

/// The hashtable unlinked the entry at `location`, or made it a ghost.
#[inline]
pub(crate) fn note_removed(location: u64) {
    WATCHED.with(|w| {
        if w.get() == location && location != NONE {
            w.set(NONE);
            CONTEXT.with(|c| {
                if let Some(mut context) = c.get() {
                    context.taken = true;
                    c.set(Some(context));
                }
            });
        }
    });
}

/// The hashtable moved the entry at `from` to `to`.
#[inline]
pub(crate) fn note_moved(from: u64, to: u64) {
    WATCHED.with(|w| {
        if w.get() == from && from != NONE {
            w.set(to);
        }
    });
}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::*;

    #[test]
    fn a_removal_of_the_watched_location_is_taken() {
        let fallbacks = Fallbacks::new();
        let w = watch(Location::new(7), b"k", &fallbacks, 0);
        before_remove(8);
        note_removed(8);
        note_moved(7, 9);
        before_remove(7);
        note_removed(7);
        let ended = w.end();
        assert!(!ended.taken, "the entry moved away from 7");
        assert!(ended.pending.is_none());
        assert_eq!(ended.location, Some(Location::new(9)));

        let w = watch(Location::new(9), b"k", &fallbacks, 0);
        before_remove(9);
        note_removed(9);
        let ended = w.end();
        assert!(ended.taken);
        assert_eq!(ended.location, None);
        assert!(ended.pending.is_some());
        assert_eq!(fallbacks.started.0.load(Ordering::SeqCst), 1);
        drop(ended);
        assert_eq!(fallbacks.finished.0.load(Ordering::SeqCst), 1);

        let w = watch(Location::new(9), b"k", &fallbacks, 0);
        assert!(!w.end().taken, "a new watch starts untaken");
    }

    #[test]
    fn a_watch_dropped_by_a_panic_counts_its_fallback_finished() {
        let fallbacks = Fallbacks::new();
        let w = watch(Location::new(5), b"k", &fallbacks, 0);
        before_remove(5);
        drop(w);
        assert!(!fallbacks.delete_must_look_again(fallbacks.delete_begin(), b"k"));
        drop(watch(Location::new(5), b"k", &fallbacks, 0));
        assert!(!fallbacks.delete_must_look_again(1, b"k"), "not entered");
    }

    #[test]
    fn nothing_is_taken_outside_a_watch() {
        before_remove(NONE);
        note_removed(NONE);
        let fallbacks = Fallbacks::new();
        let ended = watch(Location::new(1), b"k", &fallbacks, 0).end();
        assert!(!ended.taken);
        assert!(ended.pending.is_none());
    }

    fn pending_on<'a>(fallbacks: &'a Fallbacks, key: &'a [u8]) -> Pending<'a> {
        let w = watch(
            Location::new(3),
            key,
            fallbacks,
            fallbacks.flushes_finished(),
        );
        before_remove(3);
        note_removed(3);
        w.end().pending.expect("entered")
    }

    #[test]
    fn a_delete_of_the_key_kills_its_fallback_and_one_of_another_key_does_not() {
        let fallbacks = Fallbacks::new();
        let other = same_stripe(b"k");

        let pending = pending_on(&fallbacks, b"k");
        assert!(!pending.removed_meanwhile());
        assert!(fallbacks.delete_must_look_again(0, &other));
        assert!(!pending.removed_meanwhile(), "one DELETE of another key");
        assert!(fallbacks.delete_must_look_again(0, &other));
        assert!(pending.removed_meanwhile(), "two: taken as one of the key");
        drop(pending);

        let pending = pending_on(&fallbacks, b"k");
        assert!(fallbacks.delete_must_look_again(1, b"k"));
        assert!(pending.removed_meanwhile());
        drop(pending);

        let begun = fallbacks.delete_begin();
        assert_eq!(begun, 2);
        assert!(
            !fallbacks.delete_must_look_again(begun, b"k"),
            "no fallback is running"
        );
    }

    #[test]
    fn a_flush_kills_a_fallback_it_overlaps() {
        let fallbacks = Fallbacks::new();
        let pending = pending_on(&fallbacks, b"k");
        fallbacks.flush_begin();
        assert!(pending.removed_meanwhile());
        fallbacks.flush_end();
        drop(pending);

        // Started before the read, finished after it: still overlaps.
        fallbacks.flush_begin();
        let pending = pending_on(&fallbacks, b"k");
        fallbacks.flush_end();
        assert!(pending.removed_meanwhile());
        drop(pending);

        let pending = pending_on(&fallbacks, b"k");
        assert!(!pending.removed_meanwhile(), "both flushes ended before");
    }
}

/// The exchange between a fallback and a DELETE or a flush, with the
/// hashtable reduced to one slot whose orderings are `hashtable_impl`'s: 1
/// is the item the command read, 2 the fallback's ADD, 0 absent. Every
/// interleaving ends with the slot empty, whichever side's check sees the
/// other.
///
/// Without these, a `delete_must_look_again` that never asked for the
/// second look failed no test: the fallback's own check sees a DELETE of
/// its key in most interleavings, and a test drives only those.
#[cfg(all(test, feature = "loom"))]
mod loom_tests {
    use super::*;
    use loom::sync::Arc;
    use loom::thread;

    /// A DELETE's removal: unlink whatever the slot holds.
    fn unlink(slot: &AtomicU64) {
        loop {
            let v = slot.load(Ordering::Relaxed);
            if v == 0
                || slot
                    .compare_exchange(v, 0, Ordering::Release, Ordering::Relaxed)
                    .is_ok()
            {
                return;
            }
        }
    }

    /// A read-modify-write whose own eviction unlinks the item it read, then
    /// publishes as an ADD and takes the entry back if a removal ran since.
    fn fallback(fallbacks: &Fallbacks, slot: &AtomicU64, key: &[u8]) {
        let flushes_seen = fallbacks.flushes_finished();
        if slot.load(Ordering::Acquire) != 1 {
            return;
        }
        let pending = fallbacks.enter(key, flushes_seen);
        if slot
            .compare_exchange(1, 0, Ordering::Release, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        if slot
            .compare_exchange(0, 2, Ordering::Release, Ordering::Relaxed)
            .is_ok()
            && pending.removed_meanwhile()
        {
            let _ = slot.compare_exchange(2, 0, Ordering::Release, Ordering::Relaxed);
        }
    }

    #[test]
    fn loom_a_delete_wins_over_a_fallback() {
        loom::model(|| {
            let shared = Arc::new((Fallbacks::new(), AtomicU64::new(1)));
            let theirs = shared.clone();
            let t = thread::spawn(move || fallback(&theirs.0, &theirs.1, b"k"));
            let (fallbacks, slot) = &*shared;
            let begun = fallbacks.delete_begin();
            unlink(slot);
            if fallbacks.delete_must_look_again(begun, b"k") {
                unlink(slot);
            }
            t.join().unwrap();
            assert_eq!(slot.load(Ordering::SeqCst), 0, "the deleted key came back");
        });
    }

    #[test]
    fn loom_a_flush_wins_over_a_fallback() {
        loom::model(|| {
            let shared = Arc::new((Fallbacks::new(), AtomicU64::new(1)));
            let theirs = shared.clone();
            let t = thread::spawn(move || fallback(&theirs.0, &theirs.1, b"k"));
            let (fallbacks, slot) = &*shared;
            fallbacks.flush_begin();
            slot.store(0, Ordering::Release);
            fallbacks.flush_end();
            t.join().unwrap();
            assert_eq!(slot.load(Ordering::SeqCst), 0, "the flushed key came back");
        });
    }
}
