//! Disk reads whose buffer outlives the task that started them.
//!
//! ringline drops the task of a connection whose client leaves while the
//! task waits for a disk read, in the middle of the read. Dropping the read's
//! `DiskIoFuture` does not cancel the read (ringline 0.6.12): the kernel goes
//! on writing into the buffer until the read completes. So the buffer cannot
//! go back to the worker's pool when the task is dropped, or another read
//! could be given it while the first still writes into it. Nor can it be
//! kept for ever: a worker has a fixed number of pooled read buffers (64),
//! and each such disconnect would lose one, until every disk read on the
//! worker failed.
//!
//! [`read`] owns the buffer for as long as its read is in flight. If it is
//! dropped before the read completes, it hands the read and the buffer to
//! [`ORPHANED`]. [`tick`], from `on_tick`, runs a task that awaits each
//! orphaned read's completion and only then returns its buffer to the pool,
//! or frees it. While the worker runs, a buffer is never in the pool, nor
//! freed, while a read that writes into it is in flight. At its exit the pool
//! frees its memory without waiting for reads in flight.
//!
//! A read that finds every pooled buffer in use waits for one in
//! [`WAITERS`], first in, first out: [`release`] hands a buffer straight to
//! the read that has waited longest, and wakes it. No waiter polls, and none
//! holds a timer slot: [`tick`] gives each new waiter its deadline and ends
//! the waits whose deadline has passed, which are at the front. A GET's
//! wait is bounded, in time ([`wait_timeout`]) and in the number that wait
//! ([`max_waiters`]), so that a stalled disk does not hold every connection
//! of the worker: a GET that finds the list full misses at once.
//!
//! Key reads, which a command such as SET or DEL needs before it can run,
//! wait in a list of their own, which no count bounds (a connection waits
//! for at most one), with a longer timeout ([`key_wait_timeout`]). They are
//! served before GETs, but for one GET after every [`KEY_READS_PER_GET`]
//! while GETs wait.
//!
//! A read that starts to wait for a buffer, and a read dropped in flight,
//! call `tick::mark`, so that `on_tick` runs [`tick`] until the wait has
//! ended and the orphan has been taken up (see the `tick` module).

use super::handler::AsyncDiskIo;
use crate::disk_io::LargeReadBuffer;
use crate::metrics::DISK_READ_WAITS;
use cache_core::disk::AlignedBuffer;
use parking_lot::Mutex;
use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

/// The memory a disk read writes into.
pub(super) enum ReadBuffer {
    /// One of the worker's pooled read buffers.
    Pooled(AlignedBuffer),
    /// A buffer of the read's own, for an item that runs past a pooled one.
    Large(LargeReadBuffer),
}

impl ReadBuffer {
    pub(super) fn capacity(&self) -> usize {
        match self {
            ReadBuffer::Pooled(b) => b.capacity(),
            ReadBuffer::Large(b) => b.as_slice().len(),
        }
    }

    fn as_mut_ptr(&mut self) -> *mut u8 {
        match self {
            ReadBuffer::Pooled(b) => b.as_mut_ptr(),
            ReadBuffer::Large(b) => b.as_mut_ptr(),
        }
    }

    /// The first `len` bytes, `len` no more than the capacity.
    pub(super) fn as_slice(&self, len: usize) -> &[u8] {
        match self {
            ReadBuffer::Pooled(b) => {
                assert!(len <= b.capacity());
                // SAFETY: `len` is within the buffer, whose bytes are all
                // initialized: the pool zeroes its memory.
                unsafe { b.as_slice(len) }
            }
            ReadBuffer::Large(b) => &b.as_slice()[..len],
        }
    }
}

/// Give `buffer` back: a pooled one to the read that has waited longest for
/// one, or to the worker's pool if none waits; a large one to the allocator.
/// Only for a buffer no read in flight writes into.
pub(super) fn release(disk_io: &Mutex<Option<AsyncDiskIo>>, buffer: ReadBuffer) {
    match buffer {
        ReadBuffer::Pooled(b) => {
            if let Some(b) = hand_to_waiter(b)
                && let Some(dio) = disk_io.lock().as_mut()
            {
                dio.read_buffer_pool.release(b);
            }
        }
        ReadBuffer::Large(b) => drop(b),
    }
}

// ── Waiting for a pooled buffer ─────────────────────────────────────────

/// How long a GET's read waits for a pooled buffer before it fails, by
/// default. The wait ends at the first [`tick`] past it, up to about a tick
/// later (ringline ticks at least every millisecond).
/// At 250 ms, with 1000 clients reading from disk on one worker, p99 was
/// about 1.4 times that of missing at once, for about 2.3 times the hits.
pub(super) const DEFAULT_WAIT_TIMEOUT: Duration = Duration::from_millis(250);

/// How many GETs' reads may wait for a pooled buffer on a worker, by
/// default: one that finds this many waiting fails at once. Key reads are
/// not counted, nor bounded so: a connection waits for at most one.
pub(super) const DEFAULT_MAX_WAITERS: usize = 256;

/// How long a key read waits for a pooled buffer before it fails, by
/// default. Longer than a GET's wait: a key read that fails fails its
/// command (a SET, a DEL, ...), where a GET that fails is a miss.
pub(super) const DEFAULT_KEY_WAIT_TIMEOUT: Duration = Duration::from_secs(1);

/// While GETs wait, at most this many key reads in a row are handed a
/// buffer before a GET is: key reads go first, but a stream of them cannot
/// keep every GET waiting until its deadline.
const KEY_READS_PER_GET: usize = 3;

/// What a read waiting for a pooled buffer is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ReadKind {
    /// A GET's read of an item: it misses if it fails.
    Value,
    /// A read of an entry's key, for a command that needs it to run.
    Key,
}

/// A read waiting for a pooled buffer.
#[derive(Default)]
struct Waiter {
    /// The buffer [`release`] handed it, until the read takes it.
    buffer: Option<AlignedBuffer>,
    /// Whom to wake when it is handed a buffer or its wait ends.
    waker: Option<Waker>,
    /// Set by [`tick`] when it first sees the waiter.
    deadline: Option<Instant>,
    /// Its deadline passed: it has left the list, and gets no buffer.
    expired: bool,
}

type WaitList = VecDeque<Rc<RefCell<Waiter>>>;

/// This worker's reads waiting for a pooled buffer, each list longest
/// waiting first. Only reads that found the pool empty are here, and a
/// buffer goes back to the pool only when none is: while one waits, the
/// pool is empty.
#[derive(Default)]
struct Waiters {
    values: WaitList,
    keys: WaitList,
    /// Key reads handed a buffer in a row while a GET waited.
    keys_in_a_row: usize,
}

impl Waiters {
    fn list(&mut self, kind: ReadKind) -> &mut WaitList {
        match kind {
            ReadKind::Value => &mut self.values,
            ReadKind::Key => &mut self.keys,
        }
    }

    /// The waiter the next buffer goes to: a key read, unless GETs wait and
    /// [`KEY_READS_PER_GET`] key reads in a row were served; then a GET.
    fn next(&mut self) -> Option<Rc<RefCell<Waiter>>> {
        if self.values.is_empty() {
            self.keys_in_a_row = 0;
            return self.keys.pop_front();
        }
        if self.keys_in_a_row < KEY_READS_PER_GET
            && let Some(key) = self.keys.pop_front()
        {
            self.keys_in_a_row += 1;
            return Some(key);
        }
        self.keys_in_a_row = 0;
        self.values.pop_front()
    }

    fn is_empty(&self) -> bool {
        self.values.is_empty() && self.keys.is_empty()
    }
}

thread_local! {
    static WAITERS: RefCell<Waiters> = RefCell::new(Waiters::default());
    /// See [`max_waiters`].
    static MAX_WAITERS: Cell<usize> = const { Cell::new(DEFAULT_MAX_WAITERS) };
    /// See [`wait_timeout`].
    static WAIT_TIMEOUT: Cell<Duration> = const { Cell::new(DEFAULT_WAIT_TIMEOUT) };
    /// See [`key_wait_timeout`].
    static KEY_WAIT_TIMEOUT: Cell<Duration> = const { Cell::new(DEFAULT_KEY_WAIT_TIMEOUT) };
    /// The reaper's waker, while it waits for orphaned reads.
    static REAPER: RefCell<Option<Waker>> = const { RefCell::new(None) };
}

/// Set how many GETs' reads may wait for a pooled buffer on this worker,
/// for how long, and how long a key read waits.
pub(super) fn configure_worker(
    max_waiters: usize,
    wait_timeout: Duration,
    key_wait_timeout: Duration,
) {
    MAX_WAITERS.with(|m| m.set(max_waiters));
    WAIT_TIMEOUT.with(|t| t.set(wait_timeout));
    KEY_WAIT_TIMEOUT.with(|t| t.set(key_wait_timeout));
}

/// How long a GET's read waits for a pooled buffer on this worker before it
/// fails.
pub(super) fn wait_timeout() -> Duration {
    WAIT_TIMEOUT.with(Cell::get)
}

/// How long a key read waits for a pooled buffer on this worker before it
/// fails.
pub(super) fn key_wait_timeout() -> Duration {
    KEY_WAIT_TIMEOUT.with(Cell::get)
}

/// How many GETs' reads may wait for a pooled buffer on this worker.
pub(super) fn max_waiters() -> usize {
    MAX_WAITERS.with(Cell::get)
}

/// Hand `buffer` to the next waiting read (see [`Waiters::next`]), and wake
/// it. Gives the buffer back if none waits.
fn hand_to_waiter(buffer: AlignedBuffer) -> Option<AlignedBuffer> {
    // `try_with`: the thread may be exiting.
    let Ok(Some(waiter)) = WAITERS.try_with(|w| w.borrow_mut().next()) else {
        return Some(buffer);
    };
    let mut waiter = waiter.borrow_mut();
    waiter.buffer = Some(buffer);
    if let Some(waker) = waiter.waker.take() {
        waker.wake();
    }
    None
}

/// Wait in turn for a pooled buffer to be given back, for a read that has
/// just found the pool empty. `None` if the wait reached its deadline; or,
/// at once, for a GET's read, if [`max_waiters`] GETs already wait.
/// `give_back` is how a buffer handed to this read returns if the returned
/// future is dropped before it takes it: normally [`release`].
pub(super) async fn wait_for_buffer(
    kind: ReadKind,
    give_back: impl FnMut(AlignedBuffer),
) -> Option<AlignedBuffer> {
    let waiter = WAITERS.with(|w| {
        let mut w = w.borrow_mut();
        let list = w.list(kind);
        (kind == ReadKind::Key || list.len() < max_waiters()).then(|| {
            let waiter = Rc::new(RefCell::new(Waiter::default()));
            list.push_back(Rc::clone(&waiter));
            waiter
        })
    })?;
    // Its deadline is set, and the wait ended at it, by `tick`.
    super::tick::mark();
    DISK_READ_WAITS.increment();
    let mut wait = Wait {
        waiter: Some(waiter),
        kind,
        give_back,
    };
    std::future::poll_fn(|cx| wait.poll(cx)).await
}

/// A read's place in [`WAITERS`]. Dropped before the read has taken its
/// buffer, it leaves the list, and a buffer it was handed goes back.
struct Wait<G: FnMut(AlignedBuffer)> {
    waiter: Option<Rc<RefCell<Waiter>>>,
    kind: ReadKind,
    give_back: G,
}

impl<G: FnMut(AlignedBuffer)> Wait<G> {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Option<AlignedBuffer>> {
        let rc = self.waiter.as_ref().expect("polled after it ended");
        let mut waiter = rc.borrow_mut();
        if let Some(buffer) = waiter.buffer.take() {
            drop(waiter);
            self.waiter = None;
            return Poll::Ready(Some(buffer));
        }
        if waiter.expired {
            drop(waiter);
            self.waiter = None;
            return Poll::Ready(None);
        }
        match &mut waiter.waker {
            Some(w) => w.clone_from(cx.waker()),
            None => waiter.waker = Some(cx.waker().clone()),
        }
        Poll::Pending
    }
}

impl<G: FnMut(AlignedBuffer)> Drop for Wait<G> {
    fn drop(&mut self) {
        let Some(rc) = self.waiter.take() else {
            return;
        };
        // Handed a buffer, or expired: no longer in the list.
        let buffer = rc.borrow_mut().buffer.take();
        match buffer {
            Some(buffer) => (self.give_back)(buffer),
            None => {
                let kind = self.kind;
                let _ =
                    WAITERS.try_with(|w| w.borrow_mut().list(kind).retain(|x| !Rc::ptr_eq(x, &rc)));
            }
        }
    }
}

/// Give each waiter [`tick`] has not seen yet its deadline, `now` plus its
/// list's timeout ([`wait_timeout`] or [`key_wait_timeout`]), and end the
/// waits whose deadline is past `now`. As the waiters of a list are in the
/// order they came and all wait as long, those are at its front.
fn expire_waiters(now: Instant) {
    let (timeout, key_timeout) = (wait_timeout(), key_wait_timeout());
    WAITERS.with(|w| {
        let mut w = w.borrow_mut();
        expire_list(&mut w.values, now, timeout);
        expire_list(&mut w.keys, now, key_timeout);
    });
}

fn expire_list(list: &mut WaitList, now: Instant, timeout: Duration) {
    for waiter in list.iter().rev() {
        let mut waiter = waiter.borrow_mut();
        if waiter.deadline.is_some() {
            break;
        }
        waiter.deadline = Some(now + timeout);
    }
    while let Some(front) = list.front() {
        let mut waiter = front.borrow_mut();
        if waiter.deadline.is_some_and(|d| d > now) {
            break;
        }
        waiter.expired = true;
        if let Some(waker) = waiter.waker.take() {
            waker.wake();
        }
        drop(waiter);
        list.pop_front();
    }
}

/// How many reads of `kind` wait for a pooled buffer on this worker.
#[cfg(test)]
fn waiting_for(kind: ReadKind) -> usize {
    WAITERS.with(|w| w.borrow_mut().list(kind).len())
}

/// How many GETs' reads wait for a pooled buffer on this worker.
#[cfg(test)]
fn waiting() -> usize {
    waiting_for(ReadKind::Value)
}

/// A read whose task was dropped while it was in flight, and the buffer it
/// writes into. The buffer is in a `ManuallyDrop` so that an orphan dropped
/// before its read completes, as at the worker's exit, leaks a large buffer
/// rather than freeing memory the kernel may still write into. (A pooled
/// buffer's memory belongs to the pool.)
struct Orphan {
    read: Pin<Box<dyn Future<Output = io::Result<i32>>>>,
    buffer: ManuallyDrop<ReadBuffer>,
}

thread_local! {
    /// Reads of this worker's tasks dropped mid-read.
    static ORPHANED: RefCell<Vec<Orphan>> = const { RefCell::new(Vec::new()) };
    /// Whether an orphan was added since the reaper last polled.
    static ADDED: Cell<bool> = const { Cell::new(false) };
    /// Whether a reaper task runs.
    static REAPING: Cell<bool> = const { Cell::new(false) };
}

/// A read in flight and its buffer. Dropped before the read completes, it
/// hands both to [`ORPHANED`].
struct InFlight<F: Future<Output = io::Result<i32>> + Unpin + 'static> {
    read: Option<F>,
    buffer: Option<ReadBuffer>,
}

impl<F: Future<Output = io::Result<i32>> + Unpin + 'static> Drop for InFlight<F> {
    fn drop(&mut self) {
        let (Some(read), Some(buffer)) = (self.read.take(), self.buffer.take()) else {
            return;
        };
        let orphan = Orphan {
            read: Box::pin(read),
            buffer: ManuallyDrop::new(buffer),
        };
        // `try_with`: the thread may be exiting. The orphan is then
        // dropped, which leaks its buffer.
        let _ = ORPHANED.try_with(|o| o.borrow_mut().push(orphan));
        let _ = ADDED.try_with(|a| a.set(true));
        super::tick::mark();
        // A running reaper takes the new orphan up at once, not when a read
        // it already waits on completes: that one could be slow.
        if let Ok(Some(reaper)) = REAPER.try_with(|r| r.borrow_mut().take()) {
            reaper.wake();
        }
    }
}

/// Await `read`, which `submit` started into `buffer`, and give the buffer
/// back with the read's result. `submit` is given the buffer's address; the
/// read it submits must write only into the buffer's capacity.
///
/// If this future is dropped before the read completes, the buffer is
/// neither reused nor freed until it has: see the module's doc.
///
/// `F` is a `DiskIoFuture` but in tests.
pub(super) async fn read<F: Future<Output = io::Result<i32>> + Unpin + 'static>(
    mut buffer: ReadBuffer,
    submit: impl FnOnce(*mut u8) -> io::Result<F>,
) -> (ReadBuffer, io::Result<i32>) {
    let read = match submit(buffer.as_mut_ptr()) {
        Ok(read) => read,
        Err(e) => return (buffer, Err(e)),
    };
    let mut in_flight = InFlight {
        read: Some(read),
        buffer: Some(buffer),
    };
    let result = std::future::poll_fn(|cx| {
        let read = in_flight.read.as_mut().expect("held until it completes");
        Pin::new(read).poll(cx)
    })
    .await;
    // Completed: the kernel no longer writes into the buffer.
    in_flight.read = None;
    let buffer = in_flight
        .buffer
        .take()
        .expect("held until the read completes");
    (buffer, result)
}

/// From `on_tick`: end the waits for a pooled buffer that are past their
/// deadline, and see that the reads of dropped tasks are awaited. Starts the
/// reaper if orphans were added and none runs. A running one is woken when
/// an orphan is added.
pub(super) fn tick(disk_io: &Arc<Mutex<Option<AsyncDiskIo>>>) {
    if WAITERS.with(|w| !w.borrow().is_empty()) {
        expire_waiters(Instant::now());
    }
    if !ADDED.with(Cell::get) || REAPING.with(Cell::get) {
        return;
    }
    let disk_io = Arc::clone(disk_io);
    // On failure (no free standalone task slot) the orphans stay in the
    // list, and the next tick tries again.
    if ringline::spawn(reap(disk_io)).is_ok() {
        REAPING.with(|r| r.set(true));
    }
}

/// Whether a read waits for a pooled buffer, or an orphan was added that no
/// reaper has taken up: whether [`tick`] has work.
pub(super) fn waits() -> bool {
    WAITERS.with(|w| !w.borrow().is_empty()) || ADDED.with(Cell::get)
}

/// Await the orphaned reads, returning each one's buffer once it completes,
/// until none is left.
async fn reap(disk_io: Arc<Mutex<Option<AsyncDiskIo>>>) {
    std::future::poll_fn(|cx| poll_orphans(cx, |buffer| release(&disk_io, buffer))).await;
    REAPING.with(|r| r.set(false));
}

/// Poll each orphaned read, giving the buffer of each that has completed to
/// `release`. Ready once no orphan is left.
fn poll_orphans(cx: &mut Context<'_>, mut release: impl FnMut(ReadBuffer)) -> Poll<()> {
    ADDED.with(|a| a.set(false));
    // Taken out, so the list is not borrowed while buffers are released.
    let mut orphans = ORPHANED.with(|o| std::mem::take(&mut *o.borrow_mut()));
    orphans.retain_mut(|orphan| {
        // Polled from the reaper, the read wakes the reaper when it
        // completes.
        match orphan.read.as_mut().poll(cx) {
            Poll::Ready(_) => {
                // SAFETY: the orphan is dropped next, without its buffer.
                release(unsafe { ManuallyDrop::take(&mut orphan.buffer) });
                false
            }
            Poll::Pending => true,
        }
    });
    ORPHANED.with(|o| o.borrow_mut().append(&mut orphans));
    if ORPHANED.with(|o| o.borrow().is_empty()) {
        REAPER.with(|r| *r.borrow_mut() = None);
        Poll::Ready(())
    } else {
        REAPER.with(|r| *r.borrow_mut() = Some(cx.waker().clone()));
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cache_core::disk::AlignedBufferPool;
    use std::rc::Rc;
    use std::task::Waker;

    /// A read whose completion the test sets.
    struct FakeRead(Rc<Cell<Option<i32>>>);

    impl Future for FakeRead {
        type Output = io::Result<i32>;
        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<i32>> {
            match self.0.get() {
                Some(n) => Poll::Ready(Ok(n)),
                None => Poll::Pending,
            }
        }
    }

    /// The buffer of a read whose future is dropped in flight stays out of
    /// the pool, so no other read can be given it, until the read
    /// completes; then it goes back.
    #[test]
    fn a_dropped_read_keeps_its_buffer_until_it_completes() {
        let mut pool = AlignedBufferPool::new(1, 4096, 4096);
        let mut cx = Context::from_waker(Waker::noop());
        let done = Rc::new(Cell::new(None));
        let buffer = ReadBuffer::Pooled(pool.allocate().unwrap());
        let fake = FakeRead(Rc::clone(&done));
        let mut reading = Box::pin(read(buffer, move |_| Ok(fake)));
        assert!(reading.as_mut().poll(&mut cx).is_pending());
        // The task is dropped mid-read.
        drop(reading);
        assert!(ADDED.with(Cell::get));
        assert_eq!(ORPHANED.with(|o| o.borrow().len()), 1);

        let mut released = Vec::new();
        assert!(poll_orphans(&mut cx, |b| released.push(b)).is_pending());
        assert!(released.is_empty(), "returned while its read is in flight");
        assert!(pool.allocate().is_none(), "no buffer may be free");

        done.set(Some(4096));
        assert!(poll_orphans(&mut cx, |b| released.push(b)).is_ready());
        assert_eq!(released.len(), 1);
        for b in released {
            let ReadBuffer::Pooled(b) = b else {
                panic!("not the pooled buffer")
            };
            pool.release(b);
        }
        assert!(pool.allocate().is_some(), "the buffer came back");
        assert!(ORPHANED.with(|o| o.borrow().is_empty()));
    }

    /// A read that completes is given back with its buffer, and nothing is
    /// orphaned.
    #[test]
    fn a_completed_read_gives_its_buffer_back() {
        let mut pool = AlignedBufferPool::new(1, 4096, 4096);
        let mut cx = Context::from_waker(Waker::noop());
        let buffer = ReadBuffer::Pooled(pool.allocate().unwrap());
        let fake = FakeRead(Rc::new(Cell::new(Some(100))));
        let mut reading = Box::pin(read(buffer, move |_| Ok(fake)));
        let Poll::Ready((buffer, result)) = reading.as_mut().poll(&mut cx) else {
            panic!("a completed read is ready");
        };
        assert_eq!(result.unwrap(), 100);
        assert!(matches!(buffer, ReadBuffer::Pooled(_)));
        drop(reading);
        assert!(ORPHANED.with(|o| o.borrow().is_empty()));
    }

    /// A buffer given back goes to the waiter `hand_to_waiter` picks, or to
    /// the pool if none waits: what `release` does.
    fn give_back(pool: &RefCell<AlignedBufferPool>, buffer: AlignedBuffer) {
        if let Some(b) = hand_to_waiter(buffer) {
            pool.borrow_mut().release(b);
        }
    }

    type WaitFuture<'a> = Pin<Box<dyn Future<Output = Option<AlignedBuffer>> + 'a>>;

    /// Start a GET's wait for a buffer of `pool`, polled once.
    fn start_wait<'a>(
        pool: &'a RefCell<AlignedBufferPool>,
        cx: &mut Context<'_>,
    ) -> WaitFuture<'a> {
        start_wait_for(ReadKind::Value, pool, cx)
    }

    /// Start a wait of `kind` for a buffer of `pool`, polled once.
    fn start_wait_for<'a>(
        kind: ReadKind,
        pool: &'a RefCell<AlignedBufferPool>,
        cx: &mut Context<'_>,
    ) -> WaitFuture<'a> {
        assert!(pool.borrow_mut().allocate().is_none(), "the pool is empty");
        let mut f: WaitFuture<'a> = Box::pin(wait_for_buffer(kind, |b| give_back(pool, b)));
        assert!(f.as_mut().poll(cx).is_pending());
        f
    }

    /// Reads that find every buffer in use are given them as they come
    /// back, longest waiting first.
    #[test]
    fn waiting_reads_are_served_in_order() {
        let pool = RefCell::new(AlignedBufferPool::new(2, 4096, 4096));
        let mut cx = Context::from_waker(Waker::noop());
        let a = pool.borrow_mut().allocate().unwrap();
        let b = pool.borrow_mut().allocate().unwrap();
        let mut waits: Vec<_> = (0..4).map(|_| start_wait(&pool, &mut cx)).collect();
        assert_eq!(waiting(), 4);

        give_back(&pool, a);
        assert!(waits[1].as_mut().poll(&mut cx).is_pending());
        let Poll::Ready(Some(first)) = waits[0].as_mut().poll(&mut cx) else {
            panic!("the first to wait is served first");
        };
        give_back(&pool, b);
        assert!(waits[2].as_mut().poll(&mut cx).is_pending());
        let Poll::Ready(Some(second)) = waits[1].as_mut().poll(&mut cx) else {
            panic!("then the second");
        };
        give_back(&pool, first);
        give_back(&pool, second);
        for w in &mut waits[2..] {
            assert!(matches!(w.as_mut().poll(&mut cx), Poll::Ready(Some(_))));
        }
        assert_eq!(waiting(), 0);
        assert!(
            pool.borrow_mut().allocate().is_none(),
            "none went to the pool"
        );
    }

    /// A waiter whose task is dropped leaves the list, and a buffer handed
    /// to it before it took it goes on to the next waiter.
    #[test]
    fn a_dropped_waiter_loses_no_buffer() {
        let pool = RefCell::new(AlignedBufferPool::new(1, 4096, 4096));
        let mut cx = Context::from_waker(Waker::noop());
        let a = pool.borrow_mut().allocate().unwrap();
        let w0 = start_wait(&pool, &mut cx);
        let w1 = start_wait(&pool, &mut cx);
        let mut w2 = start_wait(&pool, &mut cx);
        // Dropped while waiting: it leaves the list.
        drop(w1);
        assert_eq!(waiting(), 2);
        // Handed the buffer, then dropped before it takes it: the buffer goes
        // to the next in turn, skipping the one gone.
        give_back(&pool, a);
        assert_eq!(waiting(), 1);
        drop(w0);
        assert_eq!(waiting(), 0);
        let Poll::Ready(Some(a)) = w2.as_mut().poll(&mut cx) else {
            panic!("the buffer went on to the next waiter");
        };
        drop(w2);
        give_back(&pool, a);
        assert!(pool.borrow_mut().allocate().is_some(), "back in the pool");
    }

    /// Past `max_waiters`, a read that finds no buffer fails at once.
    #[test]
    fn past_the_bound_a_read_fails_at_once() {
        configure_worker(2, DEFAULT_WAIT_TIMEOUT, DEFAULT_KEY_WAIT_TIMEOUT);
        let pool = RefCell::new(AlignedBufferPool::new(1, 4096, 4096));
        let mut cx = Context::from_waker(Waker::noop());
        let a = pool.borrow_mut().allocate().unwrap();
        let _w0 = start_wait(&pool, &mut cx);
        let _w1 = start_wait(&pool, &mut cx);
        let mut third = Box::pin(wait_for_buffer(ReadKind::Value, |b| give_back(&pool, b)));
        assert!(matches!(third.as_mut().poll(&mut cx), Poll::Ready(None)));
        assert_eq!(waiting(), 2);
        drop(third);
        // Key reads still wait, past the bound of GETs and more of them
        // than it.
        let mut keys: Vec<_> = (0..3)
            .map(|_| start_wait_for(ReadKind::Key, &pool, &mut cx))
            .collect();
        assert_eq!(waiting_for(ReadKind::Key), 3);
        let mut buffer = a;
        for key in &mut keys {
            give_back(&pool, buffer);
            let Poll::Ready(Some(b)) = key.as_mut().poll(&mut cx) else {
                panic!("each key read is served");
            };
            buffer = b;
        }
        pool.borrow_mut().release(buffer);
    }

    /// A key read waiting behind GETs is served before them.
    #[test]
    fn a_key_read_is_served_before_gets() {
        let pool = RefCell::new(AlignedBufferPool::new(1, 4096, 4096));
        let mut cx = Context::from_waker(Waker::noop());
        let a = pool.borrow_mut().allocate().unwrap();
        let mut get = start_wait(&pool, &mut cx);
        let mut key = start_wait_for(ReadKind::Key, &pool, &mut cx);
        give_back(&pool, a);
        assert!(get.as_mut().poll(&mut cx).is_pending());
        let Poll::Ready(Some(a)) = key.as_mut().poll(&mut cx) else {
            panic!("the key read goes first");
        };
        give_back(&pool, a);
        let Poll::Ready(Some(a)) = get.as_mut().poll(&mut cx) else {
            panic!("then the GET");
        };
        pool.borrow_mut().release(a);
    }

    /// While GETs wait, each gets its turn after `KEY_READS_PER_GET` key
    /// reads, and the key reads go first again after it.
    #[test]
    fn key_reads_do_not_starve_gets() {
        let pool = RefCell::new(AlignedBufferPool::new(1, 4096, 4096));
        let mut cx = Context::from_waker(Waker::noop());
        let mut buffer = pool.borrow_mut().allocate().unwrap();
        let mut gets: VecDeque<_> = (0..3).map(|_| start_wait(&pool, &mut cx)).collect();
        let mut keys: VecDeque<_> = (0..3 * KEY_READS_PER_GET)
            .map(|_| start_wait_for(ReadKind::Key, &pool, &mut cx))
            .collect();
        for n in 1..=3 * (KEY_READS_PER_GET + 1) {
            give_back(&pool, buffer);
            let (turn, other) = if n % (KEY_READS_PER_GET + 1) == 0 {
                (&mut gets, &mut keys)
            } else {
                (&mut keys, &mut gets)
            };
            if let Some(other) = other.front_mut() {
                assert!(other.as_mut().poll(&mut cx).is_pending(), "buffer {n}");
            }
            let mut wait = turn.pop_front().unwrap();
            let Poll::Ready(Some(b)) = wait.as_mut().poll(&mut cx) else {
                panic!("buffer {n} went to the wrong list");
            };
            buffer = b;
        }

        // A key read served while no GET waits starts the count again.
        let get = start_wait(&pool, &mut cx);
        let mut keys: VecDeque<_> = (0..KEY_READS_PER_GET + 2)
            .map(|_| start_wait_for(ReadKind::Key, &pool, &mut cx))
            .collect();
        let mut get = Some(get);
        let mut later = None;
        for n in 0..KEY_READS_PER_GET + 2 {
            if n == KEY_READS_PER_GET {
                get = None;
            }
            if n == KEY_READS_PER_GET + 1 {
                later = Some(start_wait(&pool, &mut cx));
            }
            give_back(&pool, buffer);
            let Poll::Ready(Some(b)) = keys.pop_front().unwrap().as_mut().poll(&mut cx) else {
                panic!("key read {n} goes first");
            };
            buffer = b;
        }
        drop((get, later));
        pool.borrow_mut().release(buffer);
    }

    /// `tick` ends the waits past their deadline, GETs' and key reads' each
    /// at their own timeout.
    #[test]
    fn tick_ends_waits_past_their_deadline() {
        let disk_io = Arc::new(Mutex::new(None));
        let pool = RefCell::new(AlignedBufferPool::new(1, 4096, 4096));
        let mut cx = Context::from_waker(Waker::noop());
        let a = pool.borrow_mut().allocate().unwrap();

        configure_worker(
            DEFAULT_MAX_WAITERS,
            Duration::ZERO,
            Duration::from_secs(3600),
        );
        let mut get = start_wait(&pool, &mut cx);
        let mut key = start_wait_for(ReadKind::Key, &pool, &mut cx);
        tick(&disk_io);
        assert!(matches!(get.as_mut().poll(&mut cx), Poll::Ready(None)));
        assert!(
            key.as_mut().poll(&mut cx).is_pending(),
            "a key read waits longer"
        );
        drop(key);

        configure_worker(
            DEFAULT_MAX_WAITERS,
            Duration::from_secs(3600),
            Duration::ZERO,
        );
        let mut get = start_wait(&pool, &mut cx);
        let mut key = start_wait_for(ReadKind::Key, &pool, &mut cx);
        tick(&disk_io);
        assert!(matches!(key.as_mut().poll(&mut cx), Poll::Ready(None)));
        assert!(get.as_mut().poll(&mut cx).is_pending());
        drop(get);
        assert_eq!(waiting_for(ReadKind::Key) + waiting(), 0);
        pool.borrow_mut().release(a);
    }

    /// A wait ends without a buffer at the first tick past its deadline,
    /// which the first tick to see it sets.
    #[test]
    fn a_wait_ends_at_its_deadline() {
        let pool = RefCell::new(AlignedBufferPool::new(1, 4096, 4096));
        let mut cx = Context::from_waker(Waker::noop());
        let a = pool.borrow_mut().allocate().unwrap();
        const TIMEOUT: Duration = DEFAULT_WAIT_TIMEOUT;
        let t0 = Instant::now();
        let mut w0 = start_wait(&pool, &mut cx);
        expire_waiters(t0);
        let mut w1 = start_wait(&pool, &mut cx);
        expire_waiters(t0 + TIMEOUT / 2);
        assert_eq!(waiting(), 2);
        expire_waiters(t0 + TIMEOUT);
        assert!(matches!(w0.as_mut().poll(&mut cx), Poll::Ready(None)));
        assert!(w1.as_mut().poll(&mut cx).is_pending());
        assert_eq!(waiting(), 1);
        drop(w0);
        assert_eq!(waiting(), 1, "an expired wait is no longer in the list");
        expire_waiters(t0 + TIMEOUT / 2 + TIMEOUT);
        assert!(matches!(w1.as_mut().poll(&mut cx), Poll::Ready(None)));
        assert_eq!(waiting(), 0);
        give_back(&pool, a);
        assert!(pool.borrow_mut().allocate().is_some());
    }

    /// A reaper that waits on a slow read is woken when another read is
    /// orphaned, so that one's buffer comes back when it completes.
    #[test]
    fn the_reaper_is_woken_by_a_new_orphan() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Count(AtomicUsize);
        impl std::task::Wake for Count {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&count));
        let mut cx = Context::from_waker(&waker);
        let mut pool = AlignedBufferPool::new(2, 4096, 4096);
        let slow = Rc::new(Cell::new(None));
        let mut reads = Vec::new();
        for done in [Rc::clone(&slow), Rc::new(Cell::new(None))] {
            let buffer = ReadBuffer::Pooled(pool.allocate().unwrap());
            let fake = FakeRead(Rc::clone(&done));
            let mut r = Box::pin(read(buffer, move |_| Ok(fake)));
            assert!(r.as_mut().poll(&mut cx).is_pending());
            reads.push((r, done));
        }
        let (fast, fast_done) = reads.pop().unwrap();
        let (slow_read, _) = reads.pop().unwrap();
        drop(slow_read);
        let mut released = Vec::new();
        assert!(poll_orphans(&mut cx, |b| released.push(b)).is_pending());
        assert_eq!(count.0.load(Ordering::Relaxed), 0);
        drop(fast);
        assert_eq!(count.0.load(Ordering::Relaxed), 1, "the reaper is woken");
        fast_done.set(Some(4096));
        assert!(poll_orphans(&mut cx, |b| released.push(b)).is_pending());
        assert_eq!(released.len(), 1, "the fast read's buffer is back");
        slow.set(Some(4096));
        assert!(poll_orphans(&mut cx, |b| released.push(b)).is_ready());
        assert_eq!(released.len(), 2);
        for b in released {
            let ReadBuffer::Pooled(b) = b else { panic!() };
            pool.release(b);
        }
    }

    /// Each wait that only `tick` ends or takes up sets the flag in front of
    /// it, so that `on_tick` runs it: a read waiting for a buffer, of either
    /// kind, and a read dropped in flight.
    #[test]
    fn each_wait_sets_the_tick_flag() {
        let pool = RefCell::new(AlignedBufferPool::new(1, 4096, 4096));
        let mut cx = Context::from_waker(Waker::noop());
        let a = pool.borrow_mut().allocate().unwrap();
        assert!(!super::super::tick::take_due());
        for kind in [ReadKind::Value, ReadKind::Key] {
            let w = start_wait_for(kind, &pool, &mut cx);
            assert!(waits());
            assert!(super::super::tick::take_due(), "a wait for a buffer");
            drop(w);
            assert!(!waits());
        }

        let done = Rc::new(Cell::new(None));
        let fake = FakeRead(Rc::clone(&done));
        let mut reading = Box::pin(read(ReadBuffer::Pooled(a), move |_| Ok(fake)));
        assert!(reading.as_mut().poll(&mut cx).is_pending());
        assert!(
            !super::super::tick::take_due(),
            "a read in flight waits for no tick"
        );
        drop(reading);
        assert!(waits());
        assert!(super::super::tick::take_due(), "a read dropped in flight");
        done.set(Some(4096));
        let mut released = Vec::new();
        assert!(poll_orphans(&mut cx, |b| released.push(b)).is_ready());
        assert!(!waits());
        for b in released {
            let ReadBuffer::Pooled(b) = b else {
                panic!("not the pooled buffer")
            };
            pool.borrow_mut().release(b);
        }
    }
}
