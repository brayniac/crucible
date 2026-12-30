//! Whether a write's own eviction took the item its command read.
//!
//! A read-modify-write -- INCR, EXPIRE, APPEND, PREPEND -- reads an item,
//! writes the new value, and publishes it with a compare-and-swap on the
//! read item's location. On a full cache the write makes space first, and
//! that eviction can take the very item that was read: its entry is then
//! gone, the swap fails, and a retry finds the key absent. EXPIRE answered
//! `:0`, INCR started the counter again from its initial value, and APPEND
//! reported the key missing, although nothing but the command itself had
//! touched the key.
//!
//! [`watch`] names the read item's location for the duration of the write.
//! The hashtable reports here every entry it unlinks, turns into a ghost or
//! moves on this thread; a removal of the watched location sets
//! [`Watch::taken`], and a move (a demotion or a compaction) watches the new
//! location instead. The command's own write is the only thing that runs on
//! this thread while the watch is set, so a DELETE, a flush or an eviction
//! by another client never sets it, and those still win.
//!
//! Outside a watch the hooks cost one thread-local load and a compare per
//! entry an eviction removes.

use std::cell::Cell;

use crate::location::Location;

/// No location is watched. A ghost is never an item's location.
const NONE: u64 = Location::MAX_RAW;

thread_local! {
    static WATCHED: Cell<u64> = const { Cell::new(NONE) };
    static TAKEN: Cell<bool> = const { Cell::new(false) };
}

/// A watch on one location, from [`watch`] until it is dropped.
pub(crate) struct Watch {
    previous: (u64, bool),
}

/// Watch `location` on this thread until the returned [`Watch`] is dropped.
///
/// Watches do not nest in practice; a nested one restores the outer watch
/// when it is dropped, though removals seen meanwhile are its own.
pub(crate) fn watch(location: Location) -> Watch {
    let previous = (
        WATCHED.with(|w| w.replace(location.as_raw())),
        TAKEN.with(|t| t.replace(false)),
    );
    Watch { previous }
}

impl Watch {
    /// Whether this thread removed the watched item's entry since [`watch`].
    pub(crate) fn taken(&self) -> bool {
        TAKEN.with(Cell::get)
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        WATCHED.with(|w| w.set(self.previous.0));
        TAKEN.with(|t| t.set(self.previous.1));
    }
}

/// The hashtable unlinked the entry at `location`, or made it a ghost.
#[inline]
pub(crate) fn note_removed(location: u64) {
    WATCHED.with(|w| {
        if w.get() == location && location != NONE {
            w.set(NONE);
            TAKEN.with(|t| t.set(true));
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_removal_of_the_watched_location_is_taken() {
        let watch = watch(Location::new(7));
        note_removed(8);
        assert!(!watch.taken());
        note_moved(7, 9);
        note_removed(7);
        assert!(!watch.taken(), "the entry moved away from 7");
        note_removed(9);
        assert!(watch.taken());
        drop(watch);
        let watch = super::watch(Location::new(9));
        assert!(!watch.taken(), "a new watch starts untaken");
    }

    #[test]
    fn nothing_is_taken_outside_a_watch() {
        note_removed(NONE);
        let watch = watch(Location::new(1));
        assert!(!watch.taken());
    }
}
