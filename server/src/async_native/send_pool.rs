//! The worker's send copy pool, shared by its connections.
//!
//! A reply sent by copy holds pool slots until the kernel has taken all of
//! its bytes into the socket's send buffer. Two things follow, and this
//! module handles both:
//!
//! - **A full pool.** A send the pool cannot admit is not made; its reply
//!   waits. The connection then *parks* ([`parked`]) and is woken when slots
//!   may have come free: when a send of this worker's connections completes
//!   ([`wake_parked`], called by `ReplySender`), and, for sends nobody
//!   awaits any more, from `on_tick` at most once a millisecond
//!   ([`tick`]). No timer is taken per parked connection, and a worker with
//!   nothing to do does not spin: a parked task is only woken by a
//!   completion or the millisecond tick.
//! - **Clients that do not read.** A large reply sent by copy to a client
//!   that does not read holds its slots for as long as the client stays
//!   connected. So the bytes that the sends of large replies (more than one
//!   slot) may hold are capped per worker at [`large_copy_limit`], half the
//!   pool. A large reply is sent whole while the cap has room for it, else
//!   one slot at a time, each piece awaited before the next; when the cap
//!   has no room even for a piece, the reply parks like one that finds the
//!   pool full. The other half of the pool stays for replies of one slot or
//!   less: small values, errors, PING. Each connection has at most one send
//!   in flight, so only as many clients that do not read as that half has
//!   slots (4096 with the default pool) could fill it.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

thread_local! {
    static PARKED: RefCell<Vec<Waker>> = const { RefCell::new(Vec::new()) };
    static LAST_TICK_WAKE: Cell<Option<Instant>> = const { Cell::new(None) };
    static LARGE_HELD: Cell<usize> = const { Cell::new(0) };
    static LARGE_LIMIT: Cell<usize> = const { Cell::new(usize::MAX) };
}

/// How often `on_tick` wakes parked connections, for slots freed by sends
/// whose futures were dropped (their connections ended).
const TICK_WAKE: Duration = Duration::from_millis(1);

/// Set this worker's cap on bytes held by the sends of large replies: half
/// of a pool of `slots` slots of `slot_size` bytes, and at least a slot.
pub(crate) fn configure_worker(slots: usize, slot_size: usize) {
    LARGE_LIMIT.with(|l| l.set((slots * slot_size / 2).max(slot_size)));
}

/// This worker's cap on bytes held by the sends of large replies.
pub(crate) fn large_copy_limit() -> usize {
    LARGE_LIMIT.with(Cell::get)
}

/// Wait until slots may have come free. Spurious returns are fine: the
/// caller tries its send again and parks again if the pool is still full.
pub(crate) fn parked() -> impl Future<Output = ()> {
    let mut registered = false;
    std::future::poll_fn(move |cx| {
        if registered {
            Poll::Ready(())
        } else {
            registered = true;
            PARKED.with(|p| p.borrow_mut().push(cx.waker().clone()));
            Poll::Pending
        }
    })
}

/// Wake every parked connection of this worker.
pub(crate) fn wake_parked() {
    let wakers = PARKED.with(|p| {
        let mut p = p.borrow_mut();
        if p.is_empty() {
            None
        } else {
            Some(std::mem::take(&mut *p))
        }
    });
    if let Some(wakers) = wakers {
        LAST_TICK_WAKE.with(|t| t.set(Some(Instant::now())));
        for w in wakers {
            w.wake();
        }
    }
}

/// From `on_tick`: wake parked connections if none were woken for
/// [`TICK_WAKE`].
pub(crate) fn tick() {
    if PARKED.with(|p| p.borrow().is_empty()) {
        return;
    }
    let due = LAST_TICK_WAKE.with(|t| t.get().is_none_or(|last| last.elapsed() >= TICK_WAKE));
    if due {
        wake_parked();
    }
}

/// Connections parked now on this worker.
#[cfg(test)]
fn parked_count() -> usize {
    PARKED.with(|p| p.borrow().len())
}

/// A large reply's send's share of [`large_copy_limit`], held while the
/// send is in flight.
#[derive(Debug)]
pub(crate) struct LargeCopy(usize);

impl LargeCopy {
    /// Take `len` bytes of the cap, or `None` when they would pass it.
    pub(crate) fn try_take(len: usize) -> Option<LargeCopy> {
        let limit = large_copy_limit();
        LARGE_HELD.with(|h| {
            let next = h.get().checked_add(len)?;
            if next > limit {
                return None;
            }
            h.set(next);
            Some(LargeCopy(len))
        })
    }
}

impl Drop for LargeCopy {
    fn drop(&mut self) {
        LARGE_HELD.with(|h| h.set(h.get() - self.0));
    }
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

    #[test]
    fn large_copies_stay_within_half_the_pool() {
        configure_worker(8, 1000);
        let a = LargeCopy::try_take(3000).unwrap();
        assert!(LargeCopy::try_take(1001).is_none());
        let b = LargeCopy::try_take(1000).unwrap();
        assert!(LargeCopy::try_take(1).is_none());
        drop(a);
        let c = LargeCopy::try_take(3000).unwrap();
        drop((b, c));
        assert!(LargeCopy::try_take(4000).is_some());
    }

    #[test]
    fn parked_tasks_are_woken_by_a_completion_and_by_the_tick() {
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&count));
        let mut cx = Context::from_waker(&waker);
        let mut futs: Vec<_> = (0..300).map(|_| Box::pin(parked())).collect();
        for f in &mut futs {
            assert!(f.as_mut().poll(&mut cx).is_pending());
        }
        assert_eq!(parked_count(), 300);
        wake_parked();
        assert_eq!(count.0.load(Ordering::Relaxed), 300);
        assert_eq!(parked_count(), 0);
        for f in &mut futs {
            assert!(f.as_mut().poll(&mut cx).is_ready());
        }

        // The tick wakes only after a quiet millisecond.
        let mut f = Box::pin(parked());
        assert!(f.as_mut().poll(&mut cx).is_pending());
        LAST_TICK_WAKE.with(|t| t.set(Some(Instant::now())));
        tick();
        assert_eq!(parked_count(), 1);
        std::thread::sleep(TICK_WAKE * 2);
        tick();
        assert_eq!(parked_count(), 0);
        assert_eq!(count.0.load(Ordering::Relaxed), 301);
    }
}
