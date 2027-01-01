//! Short waits of the worker's tasks, on ringline's timer slots.
//!
//! A worker has a fixed number of timer slots (ringline's default, 256), and
//! `ringline::sleep` panics when none is free. Two things could use them up:
//!
//! - **Many waits at once.** Each connection task waiting to retry a SET
//!   holds a slot while it waits.
//! - **Tasks dropped mid-wait.** ringline drops the task of a connection
//!   whose client leaves while the task waits, outside the poll where its
//!   driver state is installed, and `SleepFuture::drop` then returns without
//!   giving its slot back (ringline 0.6.12). Each such disconnect would lose
//!   a slot for the life of the process.
//!
//! [`pause`] handles both, and [`within`] the second. `pause` takes a slot
//! with `ringline::try_sleep`; when none is free, it waits in [`WAITING`],
//! which `on_tick` wakes at most once every [`WAKE_EVERY`], and returns once
//! the wait's time has passed. No task spins, and none panics. A wait whose task is dropped hands its timer
//! to [`ORPHANED`], and `on_tick`, where the driver state is installed,
//! drops it there, which gives the slot back.
//!
//! Both lists are ones that `on_tick` must see: each wait added to them calls
//! `tick::mark`, or `on_tick` would not look (see the `tick` module).

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

thread_local! {
    /// Timers of tasks dropped on this worker mid-wait, to be dropped by
    /// `on_tick`.
    static ORPHANED: RefCell<Vec<ringline::SleepFuture>> = const { RefCell::new(Vec::new()) };
    /// Tasks that wait without a timer slot.
    static WAITING: RefCell<Vec<Waker>> = const { RefCell::new(Vec::new()) };
    static LAST_WAKE: Cell<Option<Instant>> = const { Cell::new(None) };
}

/// How often `on_tick` wakes the tasks that wait without a timer slot.
/// Not on every tick: a busy worker ticks every few microseconds.
const WAKE_EVERY: Duration = Duration::from_millis(1);

/// Wait for `duration`, or a little longer. Never panics for want of a
/// timer slot: without one, the wait ends at the first [`tick`] that wakes
/// the waiting tasks after `duration`, up to about [`WAKE_EVERY`] later.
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
        woken().await;
        if start.elapsed() >= duration {
            return;
        }
    }
}

/// Await `fut` for `duration` at most: `None` when the time passed first,
/// with `fut` dropped. With no timer slot free, `fut` does not run and the
/// result is `None` at once, so a caller never waits longer than `duration`.
pub(crate) async fn within<F: Future>(duration: Duration, fut: F) -> Option<F::Output> {
    let Ok(sleep) = ringline::try_sleep(duration) else {
        return None;
    };
    let mut fut = std::pin::pin!(fut);
    let mut timer = HeldTimer(Some(sleep));
    let out = std::future::poll_fn(|cx| {
        if let Poll::Ready(out) = fut.as_mut().poll(cx) {
            return Poll::Ready(Some(out));
        }
        let sleep = timer.0.as_mut().expect("held until the wait ends");
        if Pin::new(sleep).poll(cx).is_ready() {
            return Poll::Ready(None);
        }
        Poll::Pending
    })
    .await;
    // The wait ended inside a poll, where the driver state is installed, so
    // the timer's slot is given back here.
    drop(timer.0.take());
    out
}

/// Wait in [`WAITING`] until the next wake.
fn woken() -> impl Future<Output = ()> {
    let mut registered = false;
    std::future::poll_fn(move |cx| {
        if registered {
            Poll::Ready(())
        } else {
            registered = true;
            WAITING.with(|w| w.borrow_mut().push(cx.waker().clone()));
            super::tick::mark();
            Poll::Pending
        }
    })
}

/// The timer of a [`pause`] or a [`within`]. Dropped while the wait is pending, it hands the
/// timer to [`ORPHANED`]: see the module's doc.
struct HeldTimer(Option<ringline::SleepFuture>);

impl Drop for HeldTimer {
    fn drop(&mut self) {
        if let Some(sleep) = self.0.take() {
            // `try_with`: the thread may be exiting, when the pool goes too.
            let _ = ORPHANED.try_with(|t| t.borrow_mut().push(sleep));
            super::tick::mark();
        }
    }
}

/// From `on_tick`: give back the timer slots of tasks dropped mid-wait, and
/// wake the tasks that wait without one if none were woken for
/// [`WAKE_EVERY`].
pub(crate) fn tick() {
    // Taken out first, so that the list is not borrowed while the timers are
    // dropped.
    let orphaned = ORPHANED.with(|t| {
        let mut t = t.borrow_mut();
        (!t.is_empty()).then(|| std::mem::take(&mut *t))
    });
    drop(orphaned);

    if WAITING.with(|w| w.borrow().is_empty()) {
        return;
    }
    let now = Instant::now();
    if LAST_WAKE.with(|t| t.get().is_some_and(|last| now - last < WAKE_EVERY)) {
        return;
    }
    LAST_WAKE.with(|t| t.set(Some(now)));
    let waiting = WAITING.with(|w| std::mem::take(&mut *w.borrow_mut()));
    for w in waiting {
        w.wake();
    }
}

/// Whether a task waits without a timer slot, or a timer of a dropped task
/// is yet to be dropped: whether [`tick`] has work.
pub(crate) fn waits() -> bool {
    WAITING.with(|w| !w.borrow().is_empty()) || ORPHANED.with(|o| !o.borrow().is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Wake};

    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Tasks waiting without a slot are woken by the tick, at most once
    /// every `WAKE_EVERY`.
    #[test]
    fn waits_without_a_slot_are_woken_by_the_tick() {
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&count));
        let mut cx = Context::from_waker(&waker);
        let mut futs: Vec<_> = (0..300).map(|_| Box::pin(woken())).collect();
        for f in &mut futs {
            assert!(f.as_mut().poll(&mut cx).is_pending());
        }
        // A last wake ahead of the clock is less than `WAKE_EVERY` ago however
        // long this thread is descheduled.
        LAST_WAKE.with(|t| t.set(Some(Instant::now() + Duration::from_secs(3600))));
        tick();
        assert_eq!(count.0.load(Ordering::Relaxed), 0, "woken too soon");
        LAST_WAKE.with(|t| t.set(Instant::now().checked_sub(WAKE_EVERY)));
        tick();
        assert_eq!(count.0.load(Ordering::Relaxed), 300);
        assert!(WAITING.with(|w| w.borrow().is_empty()));
        for f in &mut futs {
            assert!(f.as_mut().poll(&mut cx).is_ready());
        }
    }

    /// Each wait that only `tick` ends sets the flag in front of it, so that
    /// `on_tick` runs it: a task waiting without a slot, and the timer of a
    /// task dropped mid-wait.
    #[test]
    fn each_wait_sets_the_tick_flag() {
        let mut cx = Context::from_waker(Waker::noop());
        assert!(!super::super::tick::take_due());
        let mut wait = std::pin::pin!(woken());
        assert!(wait.as_mut().poll(&mut cx).is_pending());
        assert!(waits());
        assert!(super::super::tick::take_due(), "a wait without a slot");

        // `ringline::sleep` takes its slot when first polled: this one has
        // none, and its drop touches no driver.
        #[allow(clippy::disallowed_methods)]
        drop(HeldTimer(Some(ringline::sleep(Duration::from_secs(1)))));
        assert!(super::super::tick::take_due(), "an orphaned timer");
        LAST_WAKE.with(|t| t.set(Instant::now().checked_sub(WAKE_EVERY)));
        tick();
        assert!(!waits());
        assert!(wait.as_mut().poll(&mut cx).is_ready());
    }

    /// `on_tick` keeps running the checks while something waits, and stops
    /// once nothing does.
    #[test]
    fn the_checks_run_while_something_waits() {
        let disk_io = std::sync::Arc::new(parking_lot::Mutex::new(None));
        let mut cx = Context::from_waker(Waker::noop());
        let mut wait = std::pin::pin!(woken());
        assert!(wait.as_mut().poll(&mut cx).is_pending());
        // Not woken yet: the flag stays.
        LAST_WAKE.with(|t| t.set(Some(Instant::now() + Duration::from_secs(3600))));
        super::super::tick::on_tick(&disk_io);
        assert!(super::super::tick::take_due());
        super::super::tick::mark();
        // Woken: nothing waits, and the flag is cleared.
        LAST_WAKE.with(|t| t.set(Instant::now().checked_sub(WAKE_EVERY)));
        super::super::tick::on_tick(&disk_io);
        assert!(wait.as_mut().poll(&mut cx).is_ready());
        assert!(!super::super::tick::take_due());
    }

    /// In a debug build, a wait added without setting the flag panics at the
    /// next `on_tick`, rather than waiting for ever.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "a timer wait did not call tick::mark")]
    fn a_wait_that_does_not_set_the_flag_panics() {
        let disk_io = std::sync::Arc::new(parking_lot::Mutex::new(None));
        WAITING.with(|w| w.borrow_mut().push(Waker::noop().clone()));
        super::super::tick::on_tick(&disk_io);
    }
}
