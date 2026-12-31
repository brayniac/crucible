//! Disk reads whose buffer outlives the task that started them.
//!
//! ringline drops the task of a connection whose client leaves while the
//! task waits for a disk read, in the middle of the read. Dropping the read's
//! `DiskIoFuture` does not cancel the read (ringline 0.6.8): the kernel goes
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
//! or frees it. A buffer is never in the pool, nor freed, while a read that
//! writes into it is in flight.

use super::handler::AsyncDiskIo;
use crate::disk_io::LargeReadBuffer;
use cache_core::disk::AlignedBuffer;
use parking_lot::Mutex;
use std::cell::{Cell, RefCell};
use std::future::Future;
use std::io;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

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
            // SAFETY: `len` is within the buffer, whose bytes are all
            // initialized: the pool zeroes its memory.
            ReadBuffer::Pooled(b) => unsafe { b.as_slice(len.min(b.capacity())) },
            ReadBuffer::Large(b) => &b.as_slice()[..len],
        }
    }
}

/// Give `buffer` back: a pooled one to the worker's pool, a large one to the
/// allocator. Only for a buffer no read in flight writes into.
pub(super) fn release(disk_io: &Mutex<Option<AsyncDiskIo>>, buffer: ReadBuffer) {
    match buffer {
        ReadBuffer::Pooled(b) => {
            if let Some(dio) = disk_io.lock().as_mut() {
                dio.read_buffer_pool.release(b);
            }
        }
        ReadBuffer::Large(b) => drop(b),
    }
}

/// A read whose task was dropped while it was in flight, and the buffer it
/// writes into. The buffer is in a `ManuallyDrop` so that an orphan dropped
/// before its read completes, as at the worker's exit, leaks its buffer
/// rather than freeing memory the kernel may still write into.
struct Orphan {
    read: Pin<Box<dyn Future<Output = io::Result<i32>>>>,
    buffer: ManuallyDrop<ReadBuffer>,
}

thread_local! {
    /// Reads of this worker's tasks dropped mid-read.
    static ORPHANED: RefCell<Vec<Orphan>> = const { RefCell::new(Vec::new()) };
    /// Whether an orphan was added since the reaper last polled.
    static ADDED: Cell<bool> = const { Cell::new(false) };
    /// The running reaper's waker, if one runs.
    static REAPER: RefCell<Option<Waker>> = const { RefCell::new(None) };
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

/// From `on_tick`: see that the reads of dropped tasks are awaited. Starts
/// the reaper if orphans wait and none runs, and wakes it when orphans were
/// added since it last looked.
pub(super) fn tick(disk_io: &Arc<Mutex<Option<AsyncDiskIo>>>) {
    if !ADDED.with(Cell::get) {
        return;
    }
    if REAPING.with(Cell::get) {
        if let Some(waker) = REAPER.with(|r| r.borrow().clone()) {
            waker.wake();
        }
        return;
    }
    let disk_io = Arc::clone(disk_io);
    // On failure (no free standalone task slot) the orphans stay in the
    // list, and the next tick tries again.
    if ringline::spawn(reap(disk_io)).is_ok() {
        REAPING.with(|r| r.set(true));
    }
}

/// Await the orphaned reads, returning each one's buffer once it completes,
/// until none is left.
async fn reap(disk_io: Arc<Mutex<Option<AsyncDiskIo>>>) {
    std::future::poll_fn(|cx| {
        REAPER.with(|r| *r.borrow_mut() = Some(cx.waker().clone()));
        poll_orphans(cx, |buffer| release(&disk_io, buffer))
    })
    .await;
    REAPER.with(|r| *r.borrow_mut() = None);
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
        Poll::Ready(())
    } else {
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
}
