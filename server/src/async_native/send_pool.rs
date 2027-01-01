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
//!   connected. So the slots that the sends of large replies (more than one
//!   slot) may hold are capped per worker at [`large_copy_limit`], half the
//!   pool. A large reply is sent whole while the cap has room for it, else
//!   one slot at a time, each piece awaited before the next; when the cap
//!   has no room even for a piece, the reply waits in a queue
//!   ([`try_take_fair`]). The queue is first come, first served, so that no
//!   reply waits for ever while others take the room as it comes free, and
//!   a release wakes only the reply at its head, so that many waiting
//!   replies do not make the worker spin. The other half of the pool stays
//!   for replies of one slot or less: small values, errors, PING. Each
//!   connection has at most one send in flight, so only as many clients that
//!   do not read as that half has slots (4096 with the default pool) could
//!   fill it.
//!
//! A connection that parks, and a reply that joins the cap's queue, call
//! `tick::mark`, so that `on_tick` runs [`tick`] while they wait (see the
//! `tick` module).

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::Future;
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

thread_local! {
    static PARKED: RefCell<Vec<Waker>> = const { RefCell::new(Vec::new()) };
    static LAST_TICK_WAKE: Cell<Option<Instant>> = const { Cell::new(None) };
    static LARGE_HELD: Cell<usize> = const { Cell::new(0) };
    static LARGE_LIMIT: Cell<usize> = const { Cell::new(usize::MAX) };
    static SLOT_SIZE: Cell<usize> = const { Cell::new(1) };
    /// Replies waiting for room under the cap, first come first served: a
    /// ticket and the waker of its connection's task.
    static CAP_QUEUE: RefCell<VecDeque<(u64, Option<Waker>)>> =
        const { RefCell::new(VecDeque::new()) };
    static NEXT_TICKET: Cell<u64> = const { Cell::new(0) };
}

/// How often `on_tick` wakes parked connections, for slots freed by sends
/// whose futures were dropped (their connections ended).
const TICK_WAKE: Duration = Duration::from_millis(1);

/// Set this worker's cap on what the sends of large replies hold, in bytes
/// of whole slots: half of a pool of `slots` slots of `slot_size` bytes, and
/// at least a slot.
pub(crate) fn configure_worker(slots: usize, slot_size: usize) {
    SLOT_SIZE.with(|s| s.set(slot_size));
    LARGE_LIMIT.with(|l| l.set((slots * slot_size / 2).max(slot_size)));
}

/// This worker's cap on what the sends of large replies hold, in bytes of
/// whole slots.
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
            super::tick::mark();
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

/// From `on_tick`: wake parked connections, and the head of the cap's
/// queue, if none were woken for [`TICK_WAKE`].
pub(crate) fn tick() {
    let queued = CAP_QUEUE.with(|q| !q.borrow().is_empty());
    if !queued && PARKED.with(|p| p.borrow().is_empty()) {
        return;
    }
    let due = LAST_TICK_WAKE.with(|t| t.get().is_none_or(|last| last.elapsed() >= TICK_WAKE));
    if due {
        LAST_TICK_WAKE.with(|t| t.set(Some(Instant::now())));
        wake_parked();
        wake_queue_head();
    }
}

/// Whether a connection is parked, or a reply is in the cap's queue:
/// whether [`tick`] has work.
pub(crate) fn waits() -> bool {
    PARKED.with(|p| !p.borrow().is_empty()) || CAP_QUEUE.with(|q| !q.borrow().is_empty())
}

/// Wake the reply at the head of the cap's queue.
fn wake_queue_head() {
    let waker = CAP_QUEUE.with(|q| q.borrow_mut().front_mut().and_then(|(_, w)| w.take()));
    if let Some(w) = waker {
        w.wake();
    }
}

/// A reply's place in the cap's queue. Dropping it leaves the queue, and
/// wakes the next reply when it was at the head.
#[derive(Debug)]
pub(crate) struct CapTicket(u64);

impl CapTicket {
    fn join() -> CapTicket {
        let id = NEXT_TICKET.with(|n| {
            let id = n.get();
            n.set(id + 1);
            id
        });
        CAP_QUEUE.with(|q| q.borrow_mut().push_back((id, None)));
        super::tick::mark();
        CapTicket(id)
    }
}

impl Drop for CapTicket {
    fn drop(&mut self) {
        let was_head = CAP_QUEUE.with(|q| {
            let mut q = q.borrow_mut();
            let pos = q.iter().position(|(id, _)| *id == self.0);
            if let Some(pos) = pos {
                q.remove(pos);
            }
            pos == Some(0)
        });
        if was_head {
            wake_queue_head();
        }
    }
}

/// Take the slots of a send of `len` bytes from the cap, for a reply whose
/// place in the queue, if it has one, is `ticket`. The room goes first
/// come, first served: a reply gets it only at the head of the queue, or
/// when nobody waits. When it does not get it, it joins the queue (if it
/// is not in it yet) and must wait with [`queued`] before it tries again.
pub(crate) fn try_take_fair(len: usize, ticket: &mut Option<CapTicket>) -> Option<LargeCopy> {
    let head = CAP_QUEUE.with(|q| q.borrow().front().map(|(id, _)| *id));
    let my_turn = head.is_none() || head == ticket.as_ref().map(|t| t.0);
    let taken = if my_turn {
        LargeCopy::try_take(len)
    } else {
        None
    };
    match taken {
        Some(c) => {
            // Leave the queue; the next reply may fit too.
            *ticket = None;
            Some(c)
        }
        None => {
            if ticket.is_none() {
                *ticket = Some(CapTicket::join());
            }
            None
        }
    }
}

/// Wait until the reply of `ticket` may have room: it is at the head of the
/// queue and room came free. Spurious returns are fine.
pub(crate) fn queued(ticket: &CapTicket) -> impl Future<Output = ()> + use<> {
    let id = ticket.0;
    let mut registered = false;
    std::future::poll_fn(move |cx| {
        if registered {
            return Poll::Ready(());
        }
        let found = CAP_QUEUE.with(|q| {
            let mut q = q.borrow_mut();
            match q.iter_mut().find(|(t, _)| *t == id) {
                Some((_, w)) => {
                    *w = Some(cx.waker().clone());
                    true
                }
                None => false,
            }
        });
        if !found {
            return Poll::Ready(());
        }
        registered = true;
        Poll::Pending
    })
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
    /// Take the slots of a send of `len` bytes from the cap, or `None` when
    /// they would pass it. A send holds whole slots, so the last one counts
    /// in full.
    pub(crate) fn try_take(len: usize) -> Option<LargeCopy> {
        let len = len.checked_next_multiple_of(SLOT_SIZE.with(Cell::get))?;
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
        wake_queue_head();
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
        // A byte past a slot takes two.
        let d = LargeCopy::try_take(1001).unwrap();
        let e = LargeCopy::try_take(1001).unwrap();
        assert!(LargeCopy::try_take(1).is_none());
        drop((d, e));
        assert!(LargeCopy::try_take(4000).is_some());
    }

    #[test]
    fn the_cap_goes_first_come_first_served() {
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&count));
        let mut cx = Context::from_waker(&waker);
        configure_worker(8, 1000);
        let (mut a, mut b, mut c) = (None, None, None);
        let held = try_take_fair(4000, &mut a).unwrap();
        assert!(a.is_none());
        // Neither fits; both queue, b first.
        assert!(try_take_fair(1000, &mut b).is_none());
        assert!(try_take_fair(1000, &mut c).is_none());
        let mut wait_b = std::pin::pin!(queued(b.as_ref().unwrap()));
        let mut wait_c = std::pin::pin!(queued(c.as_ref().unwrap()));
        assert!(wait_b.as_mut().poll(&mut cx).is_pending());
        assert!(wait_c.as_mut().poll(&mut cx).is_pending());
        // A newcomer does not jump the queue, though there is room now.
        drop(held);
        assert_eq!(count.0.load(Ordering::Relaxed), 1, "only the head is woken");
        let mut d = None;
        assert!(try_take_fair(1000, &mut d).is_none());
        // c is not at the head.
        assert!(try_take_fair(1000, &mut c).is_none());
        let got_b = try_take_fair(1000, &mut b).unwrap();
        assert!(b.is_none());
        let got_c = try_take_fair(1000, &mut c).unwrap();
        // d leaves the queue: nothing is left waiting.
        drop(d);
        assert!(CAP_QUEUE.with(|q| q.borrow().is_empty()));
        drop((got_b, got_c));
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
        let mut f = std::pin::pin!(parked());
        assert!(f.as_mut().poll(&mut cx).is_pending());
        LAST_TICK_WAKE.with(|t| t.set(Some(Instant::now())));
        tick();
        assert_eq!(parked_count(), 1);
        std::thread::sleep(TICK_WAKE * 2);
        tick();
        assert_eq!(parked_count(), 0);
        assert_eq!(count.0.load(Ordering::Relaxed), 301);
    }

    /// Each wait that `tick` may have to wake sets the flag in front of it,
    /// so that `on_tick` runs it: a parked connection, and a reply in the
    /// cap's queue.
    #[test]
    fn each_wait_sets_the_tick_flag() {
        let mut cx = Context::from_waker(Waker::noop());
        assert!(!super::super::tick::take_due());
        let mut f = std::pin::pin!(parked());
        assert!(f.as_mut().poll(&mut cx).is_pending());
        assert!(waits());
        assert!(super::super::tick::take_due(), "a parked connection");
        wake_parked();
        assert!(!waits());

        configure_worker(2, 1000);
        let (mut a, mut b) = (None, None);
        let held = try_take_fair(1000, &mut a).unwrap();
        assert!(!super::super::tick::take_due(), "nothing waits");
        assert!(try_take_fair(1000, &mut b).is_none());
        assert!(waits());
        assert!(super::super::tick::take_due(), "a reply in the cap's queue");
        drop((held, b));
        assert!(!waits());
    }
}
