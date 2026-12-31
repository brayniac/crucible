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
use ringline::DiskIoFuture;
use std::cell::{Cell, RefCell};
use std::future::Future;
use std::io;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Poll, Waker};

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
    read: DiskIoFuture,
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
struct InFlight {
    read: Option<DiskIoFuture>,
    buffer: Option<ReadBuffer>,
}

impl Drop for InFlight {
    fn drop(&mut self) {
        let (Some(read), Some(buffer)) = (self.read.take(), self.buffer.take()) else {
            return;
        };
        let orphan = Orphan {
            read,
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
pub(super) async fn read(
    mut buffer: ReadBuffer,
    submit: impl FnOnce(*mut u8) -> io::Result<DiskIoFuture>,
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
        ADDED.with(|a| a.set(false));
        REAPER.with(|r| *r.borrow_mut() = Some(cx.waker().clone()));
        // Taken out, so the list is not borrowed while buffers are released.
        let mut orphans = ORPHANED.with(|o| std::mem::take(&mut *o.borrow_mut()));
        orphans.retain_mut(|orphan| {
            // Polled from this task, the read wakes this task when it
            // completes.
            match Pin::new(&mut orphan.read).poll(cx) {
                Poll::Ready(_) => {
                    // SAFETY: the orphan is dropped next, without its buffer.
                    let buffer = unsafe { ManuallyDrop::take(&mut orphan.buffer) };
                    release(&disk_io, buffer);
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
    })
    .await;
    REAPER.with(|r| *r.borrow_mut() = None);
    REAPING.with(|r| r.set(false));
}
