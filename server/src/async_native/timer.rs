//! Short waits of the worker's tasks, on ringline's timer slots.
//!
//! A worker has a fixed number of timer slots (ringline's default, 256), and
//! `ringline::sleep` panics when none is free. Two things could use them up:
//!
//! - **Many waits at once.** Each connection task waiting to retry a SET,
//!   or for a disk read buffer, holds a slot while it waits.
//! - **Tasks dropped mid-wait.** ringline drops the task of a connection
//!   whose client leaves while the task waits, outside the poll where its
//!   driver state is installed, and `SleepFuture::drop` then returns without
//!   giving its slot back (ringline 0.6.8). Each such disconnect would lose
//!   a slot for the life of the process.
//!
//! [`pause`] handles both. It takes a slot with `ringline::try_sleep`; when
//! none is free, it parks the task with the send pool's waiters
//! ([`send_pool::parked`]), which are woken by a send completion of the
//! worker or, at most once a millisecond, by `on_tick`, and it returns once
//! the wait's time has passed. No task spins, and none panics. A wait whose
//! task is dropped hands its timer to [`ORPHANED`], and `on_tick`, where the
//! driver state is installed, drops it there, which gives the slot back.

use super::send_pool;
use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};

thread_local! {
    /// Timers of tasks dropped on this worker mid-wait, to be dropped by
    /// `on_tick`.
    static ORPHANED: RefCell<Vec<ringline::SleepFuture>> = const { RefCell::new(Vec::new()) };
}

/// Wait for `duration`, or a little longer. Never panics for want of a
/// timer slot: without one, the wait ends at the first wake of the send
/// pool's waiters after `duration`, within about a millisecond.
pub(crate) async fn pause(duration: Duration) {
    if let Ok(sleep) = ringline::try_sleep(duration) {
        let mut timer = HeldTimer(Some(sleep));
        std::future::poll_fn(|cx| {
            let sleep = timer.0.as_mut().expect("held until the wait ends");
            Pin::new(sleep).poll(cx)
        })
        .await;
        // A timer that fired has given its slot back already.
        timer.0 = None;
        return;
    }
    let start = Instant::now();
    loop {
        send_pool::parked().await;
        if start.elapsed() >= duration {
            return;
        }
    }
}

/// The timer of a [`pause`]. Dropped while the wait is pending, it hands the
/// timer to [`ORPHANED`]: see the module's doc.
struct HeldTimer(Option<ringline::SleepFuture>);

impl Drop for HeldTimer {
    fn drop(&mut self) {
        if let Some(sleep) = self.0.take() {
            // `try_with`: the thread may be exiting, when the pool goes too.
            let _ = ORPHANED.try_with(|t| t.borrow_mut().push(sleep));
        }
    }
}

/// From `on_tick`: give back the timer slots of tasks dropped mid-wait.
pub(crate) fn tick() {
    // Taken out before the drops: dropping a `SleepFuture` does not touch the
    // list.
    let timers = ORPHANED.with(|t| {
        let mut t = t.borrow_mut();
        (!t.is_empty()).then(|| std::mem::take(&mut *t))
    });
    drop(timers);
}
