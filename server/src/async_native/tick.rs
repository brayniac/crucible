//! The worker's periodic checks, run from `on_tick` only while something
//! waits for them.
//!
//! Three modules keep waits that only `on_tick` ends or wakes:
//!
//! - [`send_pool`]: connections parked for send pool room, and replies in
//!   the queue for room under the cap on large copies (woken at most once a
//!   millisecond for slots freed by sends nobody awaits);
//! - [`timer`]: tasks that wait without a timer slot, and the timers of
//!   tasks dropped mid-wait, whose slots only `on_tick` can give back;
//! - [`disk_read`]: reads that wait for a pooled read buffer (ended at their
//!   deadline), and reads dropped in flight, which need a reaper.
//!
//! ringline calls `on_tick` on every pass of the worker's loop, a few
//! microseconds apart on a busy worker, and normally nothing waits. Asking
//! each module whether anything does costs about 100 instructions a pass,
//! several percent of a small GET. So a thread-local flag stands in front of
//! them: [`mark`] sets it, and [`on_tick`] runs the checks only while it is
//! set. After running them, it keeps the flag while anything still waits,
//! and clears it otherwise.
//!
//! **Every function that adds a wait to one of those lists calls [`mark`]**,
//! after adding it. A wait that did not would not be seen until another wait
//! set the flag: a task waiting without a timer slot, or parked for pool
//! room, could wait for ever. A list only ever grows by such a function, so
//! a flag that is clear means nothing waits. Debug builds check that on every
//! pass where the flag is clear, and panic, naming the module, if it does not
//! hold; each module's tests check that each of its waits sets the flag.

use super::handler::AsyncDiskIo;
use super::{disk_read, send_pool, timer};
use parking_lot::Mutex;
use std::cell::Cell;
use std::sync::Arc;

thread_local! {
    /// Whether something may wait for [`on_tick`]'s checks.
    static DUE: Cell<bool> = const { Cell::new(false) };
}

/// Have [`on_tick`] run the checks until nothing waits: for a function that
/// has just added a wait that only they end or wake.
pub(super) fn mark() {
    // `try_with`: a wait may be added, or a timer orphaned, while the thread
    // exits; `on_tick` no longer runs then.
    let _ = DUE.try_with(|d| d.set(true));
}

/// From `on_tick`: run the periodic checks of [`send_pool`], [`timer`] and
/// [`disk_read`] if something may wait for them.
///
/// Inlined, so that a pass with nothing waiting costs the test of the flag
/// alone: out of line, the function saved its registers before the test.
#[inline(always)]
pub(super) fn on_tick(disk_io: &Arc<Mutex<Option<AsyncDiskIo>>>) {
    if DUE.replace(false) {
        run_checks(disk_io);
    } else {
        #[cfg(debug_assertions)]
        check_nothing_waits();
    }
}

#[inline(never)]
fn run_checks(disk_io: &Arc<Mutex<Option<AsyncDiskIo>>>) {
    send_pool::tick();
    timer::tick();
    disk_read::tick(disk_io);
    if send_pool::waits() || timer::waits() || disk_read::waits() {
        DUE.set(true);
    }
}

/// With the flag clear, nothing may wait: else a wait was added without
/// [`mark`].
#[cfg(debug_assertions)]
fn check_nothing_waits() {
    assert!(
        !send_pool::waits(),
        "a send pool wait did not call tick::mark"
    );
    assert!(!timer::waits(), "a timer wait did not call tick::mark");
    assert!(
        !disk_read::waits(),
        "a disk read wait did not call tick::mark"
    );
}

/// Whether the flag is set, and clear it: for tests that check that a wait
/// sets it.
#[cfg(test)]
pub(super) fn take_due() -> bool {
    DUE.replace(false)
}
