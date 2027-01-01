//! Krio AsyncEventHandler implementation for the cache server.
//!
//! Mirrors `native/handler.rs` but uses ringline's async API (one task per connection).
//! The per-connection async task reuses `Connection::process_from()` for parsing
//! and command execution, then drains pending writes via copy sends (small
//! protocol framing) and zero-copy guard sends (large values).

use super::disk_read::{self, ReadBuffer};
use super::send_pool::{self, LargeCopy};
use super::tick;
use super::timer;
use crate::connection::{Connection, PendingDiskReadInfo, SliceRecvBuf, Suspended};
use crate::disk_io::DiskBackend;
use crate::disk_io::DiskIoWorkerConfig;
use crate::memlock::{self, ZcCharge, ZcMode};
use crate::metrics::{
    CONNECTIONS_ACCEPTED, CONNECTIONS_ACTIVE, DISK_FLUSH_ERRORS, DISK_FLUSHES, DISK_KEY_READS,
    DISK_READ_ERRORS, DISK_READ_HITS, DISK_READ_MISSES, DISK_READS, HITS, MISSES, SEND_FAILURES,
    ZC_COPY_FALLBACKS,
};
use bytes::Bytes;
use cache_core::Cache;
use cache_core::disk::AlignedBufferPool;
use parking_lot::Mutex;
use ringline::{
    AsyncEventHandler, ConnCtx, DriverCtx, GuardBox, RegionId, SendFuture, SendGuard, SendPart,
};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::Poll;

// ── Config channel ──────────────────────────────────────────────────────

/// Per-worker configuration passed to AsyncServerHandler during creation.
pub(crate) struct HandlerConfig<C: Cache> {
    pub cache: Arc<C>,
    pub shutdown: Arc<AtomicBool>,
    pub max_value_size: usize,
    pub allow_flush: bool,
    pub send_copy_slot_size: usize,
    /// Slots in the worker's send copy pool.
    pub send_copy_count: usize,
    /// Maximum time (in microseconds) to retry a SET that failed due to
    /// eviction pressure. 0 disables retry.
    pub set_retry_timeout_us: u64,
    /// How many GETs' disk reads may wait for a pooled read buffer on a
    /// worker.
    pub max_disk_read_waiters: usize,
    /// How long a GET's disk read may wait for a pooled read buffer.
    pub disk_read_wait_timeout: std::time::Duration,
    /// How long a disk read of a key may wait for a pooled read buffer.
    pub disk_key_read_wait_timeout: std::time::Duration,
    /// Disk I/O configuration. When set, workers open the device/file
    /// lazily on first accept and enable disk read support.
    pub disk_io_config: Option<DiskIoWorkerConfig>,
}

static CONFIG_CHANNEL: Mutex<Option<Box<dyn std::any::Any + Send>>> = Mutex::new(None);
static LAUNCH_MUTEX: Mutex<()> = Mutex::new(());
static WORKERS_INITIALIZED: AtomicUsize = AtomicUsize::new(0);
static WORKERS_EXPECTED: AtomicUsize = AtomicUsize::new(0);

pub(crate) fn init_config_channel<C: Cache + 'static>(
    rx: crossbeam_channel::Receiver<HandlerConfig<C>>,
    num_workers: usize,
) {
    WORKERS_INITIALIZED.store(0, Ordering::SeqCst);
    WORKERS_EXPECTED.store(num_workers, Ordering::SeqCst);
    let mut guard = CONFIG_CHANNEL.lock();
    *guard = Some(Box::new(rx));
}

fn take_config<C: Cache + 'static>() -> HandlerConfig<C> {
    let guard = CONFIG_CHANNEL.lock();
    let channel = guard.as_ref().expect("config channel not initialized");
    let rx = channel
        .downcast_ref::<crossbeam_channel::Receiver<HandlerConfig<C>>>()
        .expect("config channel type mismatch");
    let config = rx.recv().expect("no more handler configs available");
    drop(guard);
    WORKERS_INITIALIZED.fetch_add(1, Ordering::SeqCst);
    config
}

pub(crate) fn launch_lock() -> parking_lot::MutexGuard<'static, ()> {
    LAUNCH_MUTEX.lock()
}

pub(crate) fn wait_for_workers() {
    let expected = WORKERS_EXPECTED.load(Ordering::SeqCst);
    while WORKERS_INITIALIZED.load(Ordering::SeqCst) < expected {
        std::thread::yield_now();
    }
}

// ── AsyncServerHandler ──────────────────────────────────────────────────

/// Per-worker disk I/O state for the async handler.
///
/// Shared via `Rc<RefCell<...>>` so the per-connection async tasks can
/// borrow it. This is safe because ringline is single-threaded per worker.
pub(super) struct AsyncDiskIo {
    backend: DiskBackend,
    pub(super) read_buffer_pool: AlignedBufferPool,
}

/// How long a connection task reads and drops what the client sends, after
/// the server has shut its sending side down, before the connection is
/// closed: see [`linger`].
pub(super) const LINGER: std::time::Duration = std::time::Duration::from_secs(5);

/// Connections of one worker that linger at once; a connection that closes
/// while this many do is closed at once. Half of ringline's default of 256
/// timer slots, so the other half is left for the waits of
/// [`timer::pause`], which are never refused a slot by lingering connections
/// alone.
const LINGER_LIMIT: usize = 128;

thread_local! {
    /// Connections of this worker in [`linger`] now.
    static LINGERING: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// One of a worker's [`LINGERING`] connections, given back when dropped:
/// when the wait ends, or when ringline drops the task.
struct LingerSlot(());

impl LingerSlot {
    fn take() -> Option<Self> {
        LINGERING.with(|n| {
            if n.get() >= LINGER_LIMIT {
                return None;
            }
            n.set(n.get() + 1);
            Some(LingerSlot(()))
        })
    }
}

impl Drop for LingerSlot {
    fn drop(&mut self) {
        // `try_with`: the thread may be exiting.
        let _ = LINGERING.try_with(|n| n.set(n.get() - 1));
    }
}

/// Read and drop what the client sends until it closes its side, or for
/// [`LINGER`] at most, after the replies and the FIN have been queued.
///
/// Linux answers data that reaches a closed socket with a reset, and a reset
/// discards what the socket has not yet sent or has not had acknowledged. So
/// a client that sent more after a command that closes the connection
/// (`quit`, a protocol error), and whose input reaches the server after the
/// close, could lose the end of its replies (CRUCIBLE-209). Kept open and
/// read, the socket sends them all; a client that reads to the end of the
/// stream and then closes ends the wait at once.
///
/// Past [`LINGER_LIMIT`] lingering connections, or with no timer slot free,
/// the connection is closed at once, as before. So a client that never
/// closes holds its connection for [`LINGER`] at most.
async fn linger(conn: ConnCtx) {
    let Some(_slot) = LingerSlot::take() else {
        return;
    };
    timer::within(LINGER, async {
        while conn
            .with_data(|data| ringline::ParseResult::Consumed(data.len()))
            .await
            > 0
        {}
    })
    .await;
}

/// Async event handler for the cache server.
pub(crate) struct AsyncServerHandler<C: Cache> {
    cache: Arc<C>,
    shutdown: Arc<AtomicBool>,
    max_value_size: usize,
    allow_flush: bool,
    send_copy_slot_size: usize,
    set_retry_timeout_us: u64,
    /// Shared disk I/O state, lazily initialized on first accept.
    /// Uses `Arc<Mutex<...>>` because `AsyncEventHandler` requires `Send`.
    /// The Mutex is never contended (ringline is single-threaded per worker).
    disk_io: Arc<Mutex<Option<AsyncDiskIo>>>,
    /// Saved config for deferred disk I/O initialization (needs executor context).
    disk_io_config: Mutex<Option<DiskIoWorkerConfig>>,
}

impl<C: Cache + 'static> AsyncEventHandler for AsyncServerHandler<C> {
    fn on_accept(&self, conn: ConnCtx) -> impl Future<Output = ()> + 'static {
        CONNECTIONS_ACCEPTED.increment();
        let active = ActiveConnection::new();

        let cache = Arc::clone(&self.cache);
        let cfg = ConnConfig {
            max_value_size: self.max_value_size,
            allow_flush: self.allow_flush,
            slot_size: self.send_copy_slot_size,
            set_retry_timeout_us: self.set_retry_timeout_us,
        };
        let disk_io = Arc::clone(&self.disk_io);

        Box::pin(async move {
            let _active = active;
            handle_connection(conn, cache, cfg, disk_io).await;
            // The connection is closed when this task ends. Send the FIN
            // first: ringline 0.6.12 cancels its multishot receive before the
            // close, but not a one-shot fallback receive, which it uses once
            // the ring of receive buffers is empty. That receive holds the
            // socket, so the close alone sent no FIN until the client sent
            // something more (CRUCIBLE-184). The shutdown goes after the
            // replies still queued, and the close after the shutdown.
            //
            // Call it once per connection: ringline tracks one shutdown in
            // flight, and a second could reach the next connection that gets
            // the slot.
            conn.shutdown_write();
            linger(conn).await;
        })
    }

    fn on_tick(&mut self, ctx: &mut DriverCtx<'_>) {
        if self.shutdown.load(Ordering::Relaxed) {
            ctx.request_shutdown();
        }
        tick::on_tick(&self.disk_io);
    }

    fn on_start(&self) -> Option<Pin<Box<dyn Future<Output = ()> + 'static>>> {
        // Spawn a flush worker task if disk I/O is configured.
        let disk_io_config = self.disk_io_config.lock().take()?;
        let disk_io = Arc::clone(&self.disk_io);
        let cache = Arc::clone(&self.cache);
        let shutdown = Arc::clone(&self.shutdown);
        Some(Box::pin(flush_worker(
            disk_io_config,
            disk_io,
            cache,
            shutdown,
        )))
    }

    fn create_for_worker(worker_id: usize) -> Self {
        metrics::set_thread_shard(worker_id);

        let config = take_config::<C>();
        send_pool::configure_worker(config.send_copy_count, config.send_copy_slot_size);
        disk_read::configure_worker(
            config.max_disk_read_waiters,
            config.disk_read_wait_timeout,
            config.disk_key_read_wait_timeout,
        );

        AsyncServerHandler {
            cache: config.cache,
            shutdown: config.shutdown,
            max_value_size: config.max_value_size,
            allow_flush: config.allow_flush,
            send_copy_slot_size: config.send_copy_slot_size,
            set_retry_timeout_us: config.set_retry_timeout_us,
            disk_io: Arc::new(Mutex::new(None)),
            disk_io_config: Mutex::new(config.disk_io_config),
        }
    }
}

/// Background flush worker task.
///
/// Eagerly initializes disk I/O and then loops, draining the cache's flush
/// queue and submitting io_uring writes. Runs as a standalone ringline task
/// alongside per-connection tasks.
async fn flush_worker<C: Cache>(
    config: DiskIoWorkerConfig,
    disk_io: Arc<Mutex<Option<AsyncDiskIo>>>,
    cache: Arc<C>,
    shutdown: Arc<AtomicBool>,
) {
    // Initialize disk I/O eagerly so connections can read from disk immediately.
    let flush_backend = match init_async_disk_io(&config) {
        Ok(state) => {
            let backend = state.backend;
            *disk_io.lock() = Some(state);
            backend
        }
        Err(e) => {
            tracing::error!("Failed to initialize async disk I/O: {e}");
            return;
        }
    };

    const MAX_FLUSH_RETRIES: u32 = 3;

    // Requests that failed and need retrying, with attempt counts.
    let mut retry_queue: Vec<(cache_core::disk::FlushRequest, u32)> = Vec::new();

    // Loop: sleep briefly, drain flush queue, submit writes, complete flushes.
    loop {
        timer::pause(std::time::Duration::from_millis(1)).await;

        if shutdown.load(Ordering::Relaxed) {
            return;
        }

        let flush_requests = cache.take_flush_queue();
        if flush_requests.is_empty() && retry_queue.is_empty() {
            continue;
        }

        // Combine new requests (attempt 0) with retries.
        let pending: Vec<(cache_core::disk::FlushRequest, u32)> = flush_requests
            .into_iter()
            .map(|r| (r, 0))
            .chain(retry_queue.drain(..))
            .collect();

        for (req, attempt) in pending {
            let result = match &flush_backend {
                DiskBackend::DirectIo { file, .. } => unsafe {
                    match ringline::direct_io_write(
                        *file,
                        req.disk_offset,
                        req.buffer_ptr,
                        req.buffer_len,
                    ) {
                        Ok(fut) => fut
                            .await
                            .and_then(|written| full_write(written, req.buffer_len)),
                        Err(e) => Err(e),
                    }
                },
                DiskBackend::Nvme { device, block_size } => {
                    let lba = req.disk_offset / *block_size as u64;
                    let num_blocks = (req.buffer_len / *block_size) as u16;
                    // SAFETY: the flush buffer is the segment's write buffer,
                    // held by a pin until `complete_flush`, which runs after
                    // the future resolves.
                    match unsafe {
                        ringline::nvme_write(
                            *device,
                            lba,
                            num_blocks,
                            req.buffer_ptr as u64,
                            req.buffer_len,
                        )
                    } {
                        Ok(fut) => fut.await,
                        Err(e) => Err(e),
                    }
                }
            };

            DISK_FLUSHES.increment();
            match result {
                Ok(_) => {
                    // Success: detach the write buffer; it returns to the pool
                    // when the last reader unpins.
                    cache.complete_flush(req.segment_id);
                }
                Err(e) if attempt < MAX_FLUSH_RETRIES => {
                    DISK_FLUSH_ERRORS.increment();
                    tracing::warn!(
                        segment_id = req.segment_id,
                        attempt = attempt + 1,
                        max_retries = MAX_FLUSH_RETRIES,
                        "Disk flush failed, will retry: {e}"
                    );
                    retry_queue.push((req, attempt + 1));
                }
                Err(e) => {
                    DISK_FLUSH_ERRORS.increment();
                    tracing::error!(
                        segment_id = req.segment_id,
                        "Disk flush failed after {MAX_FLUSH_RETRIES} retries, \
                         data in this segment will be lost: {e}"
                    );
                    cache.complete_flush(req.segment_id);
                }
            }
        }
    }
}

/// A Direct I/O write's result as a flush outcome: an error unless it wrote
/// all `len` bytes. A short write leaves the end of the segment unwritten on
/// disk, so it is retried like a failed one.
fn full_write(written: i32, len: u32) -> io::Result<i32> {
    if written >= 0 && written as u32 == len {
        Ok(written)
    } else {
        Err(io::Error::other(format!(
            "short disk write: {written} of {len} bytes"
        )))
    }
}

/// Initialize disk I/O for this worker using ringline async free functions.
///
/// Must be called from within the executor context (e.g., during `on_start`).
fn init_async_disk_io(config: &DiskIoWorkerConfig) -> io::Result<AsyncDiskIo> {
    let backend = match &config.backend {
        cache_core::DiskIoBackend::Nvme { device_path, nsid } => {
            let device = ringline::open_nvme_device(device_path, *nsid)?;
            DiskBackend::Nvme {
                device,
                block_size: config.block_size,
            }
        }

        cache_core::DiskIoBackend::DirectIo => {
            let file = ringline::open_direct_io_file(&config.path)?;
            DiskBackend::DirectIo {
                file,
                block_size: config.block_size,
            }
        }
    };

    let read_buffer_pool = AlignedBufferPool::new(
        config.read_buffer_count,
        config.read_buffer_size,
        config.block_size as usize,
    );

    Ok(AsyncDiskIo {
        backend,
        read_buffer_pool,
    })
}

// ── Per-connection async task ───────────────────────────────────────────

/// Counts a connection in `connections_active` until its task ends or is
/// dropped: ringline drops the task of a connection whose peer leaves while
/// the task waits for something other than a read.
struct ActiveConnection;

impl ActiveConnection {
    fn new() -> Self {
        CONNECTIONS_ACTIVE.increment();
        ActiveConnection
    }
}

impl Drop for ActiveConnection {
    fn drop(&mut self) {
        CONNECTIONS_ACTIVE.decrement();
    }
}

/// Per-connection configuration cloned into each async task.
#[derive(Clone, Copy)]
struct ConnConfig {
    max_value_size: usize,
    allow_flush: bool,
    slot_size: usize,
    set_retry_timeout_us: u64,
}

/// Handle a single connection's lifetime as an async task.
///
/// Loops reading data via `with_data`, processing commands through the shared
/// `Connection::process_from()`, and draining responses via `ConnCtx::send()`.
async fn handle_connection<C: Cache>(
    conn: ConnCtx,
    cache: Arc<C>,
    cfg: ConnConfig,
    disk_io: Arc<Mutex<Option<AsyncDiskIo>>>,
) {
    let mut connection = if cfg.set_retry_timeout_us > 0 {
        Connection::with_retry(cfg.max_value_size, cfg.allow_flush)
    } else {
        Connection::with_options(cfg.max_value_size, cfg.allow_flush)
    };
    // Segment pins for the keys the current command has read; see
    // `resume_suspended`.
    let mut key_pins: Vec<DiskReadRef<'_, C>> = Vec::new();
    let mut sender = ReplySender::new(cfg.slot_size);

    loop {
        // Replies left over: the send pool was full, or the write queue is
        // (backpressure). Send them before reading more: the client may be
        // waiting for them before it sends anything else.
        if connection.has_pending_write() {
            let pending_before = connection.pending_write_len();
            let must_yield = !connection.should_read();
            if drain_pending(&conn, &mut connection, &mut sender, must_yield)
                .await
                .is_err()
            {
                break;
            }
            // No progress: the send pool or slab is full. Park until a send
            // completes and frees some of it.
            if connection.pending_write_len() >= pending_before
                && connection.has_pending_write()
                && sender.wait_for_pool().await.is_err()
            {
                break;
            }
            continue;
        }

        let key_memo = connection.key_memo.clone();
        let recv = conn.with_data(|data| {
            if data.is_empty() {
                return ringline::ParseResult::Consumed(0); // EOF
            }

            let mut buf = SliceRecvBuf::new(data);
            cache_core::with_key_memo(&key_memo, || connection.process_from(&mut buf, &*cache));
            ringline::ParseResult::Consumed(buf.consumed())
        });
        // A client waits for the reply in flight before it sends more, so
        // watch that send while waiting: if it fails, the client would
        // otherwise wait for ever.
        let Ok(consumed) = sender.while_waiting(recv).await else {
            break;
        };

        // Streaming recv sink loop: if process_from entered a streaming state
        // (large SET), bypass the accumulator by writing CQE data directly into
        // the reservation's segment/vec memory.
        while connection.is_streaming_recv() {
            if let Some((ptr, remaining)) = connection.streaming_recv_target() {
                unsafe {
                    conn.set_recv_sink(ptr, remaining);
                }
            }
            conn.recv_ready().await;
            let sink_bytes = conn.take_recv_sink();
            if sink_bytes > 0 {
                connection.advance_streaming_recv(sink_bytes);
                // The sink can take the last bytes of a value, which leaves
                // nothing for the parser to run on.
                cache_core::with_key_memo(&key_memo, || connection.commit_received_value(&*cache));
            }
            // Process any overflow data in the accumulator (trailing CRLF, next commands).
            let processed = conn.try_with_data(|data| {
                let mut buf = SliceRecvBuf::new(data);
                cache_core::with_key_memo(&key_memo, || connection.process_from(&mut buf, &*cache));
                ringline::ParseResult::Consumed(buf.consumed())
            });
            if sink_bytes == 0
                && !matches!(processed, Some(ringline::ParseResult::Consumed(n)) if n > 0)
            {
                break; // no progress — connection closed
            }
        }

        // Commands waiting on disk reads: a key read for a suspended
        // command, or a disk-tier GET's item read. Either can lead to the
        // other: a retried command can be a GET that needs its item read,
        // and a GET whose read finds another key runs again.
        let mut closed = false;
        loop {
            if connection.suspended.is_some() {
                resume_suspended(&disk_io, &*cache, &mut connection, &mut key_pins).await;
            }
            let Some(pending_info) = connection.pending_disk_read.take() else {
                break;
            };
            if disk_io.lock().is_some() {
                if submit_and_await_disk_read(
                    &disk_io,
                    &*cache,
                    &conn,
                    &mut connection,
                    pending_info,
                    &mut sender,
                    &mut key_pins,
                )
                .await
                .is_err()
                {
                    closed = true;
                    break;
                }
            } else {
                // No disk I/O configured — treat as miss.
                cache
                    .release_disk_read(pending_info.params.segment_id, pending_info.params.pool_id);
                connection.key_memo.clear();
                DISK_READ_ERRORS.increment();
                MISSES.increment();
                connection.write_miss_response(&pending_info.response_ctx);
            }
        }
        if connection.key_memo.is_empty() {
            key_pins.clear();
        }
        if closed {
            break;
        }

        // Drain pending responses.
        if connection.has_pending_write()
            && drain_pending(&conn, &mut connection, &mut sender, false)
                .await
                .is_err()
        {
            break;
        }

        // Retry eviction loop for SET that failed with OutOfMemory.
        if connection.has_pending_retry() {
            use crate::metrics::SET_RETRIES;
            use std::time::Duration;

            SET_RETRIES.increment();
            let deadline =
                ringline::Deadline::after(Duration::from_micros(cfg.set_retry_timeout_us));
            loop {
                // A key read is progress, not waiting on eviction: it does
                // not count against the deadline, and the SET is retried at
                // once.
                if let Some(location) = connection.key_memo.unresolved() {
                    if !record_key(&disk_io, &*cache, &mut connection, location, &mut key_pins)
                        .await
                    {
                        connection
                            .abandon_retry_with_error(cache_core::CacheError::SegmentNotAccessible);
                        break;
                    }
                } else {
                    timer::pause(Duration::from_micros(50)).await;
                }
                let key_memo = connection.key_memo.clone();
                if cache_core::with_key_memo(&key_memo, || connection.retry_set(&*cache)) {
                    break; // succeeded or gave up on non-retryable error
                }
                if connection.key_memo.unresolved().is_none() && deadline.remaining().is_zero() {
                    connection.abandon_retry(); // silent drop + SET_ERRORS
                    break;
                }
            }
            // A retried SET that left its duplicate resolution pending.
            if connection.suspended.is_some() {
                resume_suspended(&disk_io, &*cache, &mut connection, &mut key_pins).await;
            }
            if connection.key_memo.is_empty() {
                key_pins.clear();
            }
            // Drain the retry's response.
            if connection.has_pending_write()
                && drain_pending(&conn, &mut connection, &mut sender, false)
                    .await
                    .is_err()
            {
                break;
            }
        }

        if consumed == 0 {
            drain_all_pending(&conn, &mut connection, &mut sender).await;
            break;
        }

        if connection.should_close() {
            drain_all_pending(&conn, &mut connection, &mut sender).await;
            // `on_accept` shuts the write side down, once, and the connection
            // is closed when the task ends.
            break;
        }
    }

    connection.abandon_suspended(&*cache);
    drop(key_pins);
}

/// Run the connection's suspended command again, reading the key it waits on
/// first, until nothing is suspended or a retried GET needs its item read.
/// If the key cannot be read, the command fails with an error.
///
/// A key read's segment pin is kept in `key_pins` until the key memo is
/// empty, so the segment is not reused while the memo holds its key.
async fn resume_suspended<'c, C: Cache>(
    disk_io: &Arc<Mutex<Option<AsyncDiskIo>>>,
    cache: &'c C,
    connection: &mut Connection,
    key_pins: &mut Vec<DiskReadRef<'c, C>>,
) {
    // Whether the last round read no key: running a command again twice in
    // a row with nothing new recorded would not make progress.
    let mut nothing_new = false;
    while connection.suspended.is_some() && connection.pending_disk_read.is_none() {
        // A suspended command waits on `unresolved`; a pending resolve on the
        // location its resolution met.
        let location = connection.key_memo.unresolved().or_else(|| {
            matches!(connection.suspended, Some(Suspended::Resolve))
                .then(|| {
                    connection
                        .key_memo
                        .pending_resolve()
                        .map(|(_, location)| location)
                })
                .flatten()
        });
        match location {
            Some(location) => {
                if !record_key(disk_io, cache, connection, location, key_pins).await {
                    connection.fail_suspended(cache);
                    return;
                }
                nothing_new = false;
            }
            // A GET whose item read found another key has recorded it and
            // runs once more with nothing to read. A command that suspends
            // again without naming a key would not make progress.
            None if nothing_new && !matches!(connection.suspended, Some(Suspended::Resolve)) => {
                debug_assert!(false, "a command suspended again without an unresolved key");
                connection.fail_suspended(cache);
                return;
            }
            None => nothing_new = true,
        }
        let key_memo = connection.key_memo.clone();
        cache_core::with_key_memo(&key_memo, || connection.resume(cache));
    }
}

/// Attempts at reading a key before the command that needs it fails.
const KEY_READ_ATTEMPTS: usize = 3;

/// Read the key at `location` and record it in the connection's key memo,
/// trying up to [`KEY_READ_ATTEMPTS`] times. Returns `false` if every read
/// failed; nothing is recorded then, as recording no key would let a write
/// add an entry beside a live one.
async fn record_key<'c, C: Cache>(
    disk_io: &Arc<Mutex<Option<AsyncDiskIo>>>,
    cache: &'c C,
    connection: &mut Connection,
    location: cache_core::Location,
    key_pins: &mut Vec<DiskReadRef<'c, C>>,
) -> bool {
    for _ in 0..KEY_READ_ATTEMPTS {
        match read_key(disk_io, cache, location, key_pins).await {
            KeyRead::Key(key) => {
                connection.key_memo.record(location, Some(key));
                return true;
            }
            KeyRead::Unpinnable => {
                connection.key_memo.record(location, None);
                return true;
            }
            KeyRead::Failed => DISK_READ_ERRORS.increment(),
        }
    }
    false
}

/// The outcome of reading an entry's key from disk.
enum KeyRead {
    /// The key stored at the entry's location.
    Key(Vec<u8>),
    /// `Cache::key_read` could not pin the entry's segment: it is freed,
    /// condemned, expired or reused, so the entry holds no key.
    Unpinnable,
    /// The read failed, returned too few bytes, or its header did not parse.
    Failed,
}

/// How often, at most, a worker logs that a disk read found no read buffer.
const NO_BUFFER_LOG_EVERY: std::time::Duration = std::time::Duration::from_secs(10);

thread_local! {
    /// When this worker last logged that a disk read found no read buffer,
    /// and how many have failed so since.
    static NO_BUFFER_LOG: std::cell::Cell<(Option<std::time::Instant>, u64)> =
        const { std::cell::Cell::new((None, 0)) };
}

/// Take one of the worker's pooled read buffers, or wait in turn for one to
/// be given back if all are in use (see `disk_read`). `None` if disk I/O is
/// not initialized, or if no buffer came: too many GETs already wait, or
/// the wait reached its deadline. The latter are logged, at most once every
/// [`NO_BUFFER_LOG_EVERY`].
async fn take_read_buffer(
    disk_io: &Arc<Mutex<Option<AsyncDiskIo>>>,
    kind: disk_read::ReadKind,
) -> Option<cache_core::disk::AlignedBuffer> {
    let allocated = disk_io.lock().as_mut()?.read_buffer_pool.allocate();
    if allocated.is_some() {
        return allocated;
    }
    let taken =
        disk_read::wait_for_buffer(kind, |b| disk_read::release(disk_io, ReadBuffer::Pooled(b)))
            .await;
    if taken.is_none() {
        log_no_read_buffer(disk_io);
    }
    taken
}

/// Log that a disk read failed for want of a read buffer, unless this worker
/// logged it less than [`NO_BUFFER_LOG_EVERY`] ago.
fn log_no_read_buffer(disk_io: &Arc<Mutex<Option<AsyncDiskIo>>>) {
    let now = std::time::Instant::now();
    let (last, failed) = NO_BUFFER_LOG.with(std::cell::Cell::get);
    let failed = failed + 1;
    if last.is_some_and(|last| now.duration_since(last) < NO_BUFFER_LOG_EVERY) {
        NO_BUFFER_LOG.with(|l| l.set((last, failed)));
        return;
    }
    let total = disk_io
        .lock()
        .as_ref()
        .map_or(0, |dio| dio.read_buffer_pool.total());
    tracing::warn!(
        buffers = total,
        failed,
        "disk read failed: no read buffer free on this worker"
    );
    NO_BUFFER_LOG.with(|l| l.set((Some(now), 0)));
}

/// Read the key stored at `location`, keeping its segment pin in `key_pins`.
async fn read_key<'c, C: Cache>(
    disk_io: &Arc<Mutex<Option<AsyncDiskIo>>>,
    cache: &'c C,
    location: cache_core::Location,
    key_pins: &mut Vec<DiskReadRef<'c, C>>,
) -> KeyRead {
    let Some(params) = cache.key_read(location) else {
        return KeyRead::Unpinnable;
    };
    let pin = DiskReadRef {
        cache,
        segment_id: params.segment_id,
        pool_id: params.pool_id,
    };
    let Some(buffer) = take_read_buffer(disk_io, disk_read::ReadKind::Key).await else {
        return KeyRead::Failed;
    };
    DISK_KEY_READS.increment();
    // If this future is dropped mid-read, `read_disk` keeps the buffer out
    // of the pool until the read completes.
    let (buffer, read) = read_disk(
        disk_io,
        params.disk_offset,
        ReadBuffer::Pooled(buffer),
        params.read_len as usize,
    )
    .await;
    let key = read.ok().and_then(|valid_len| {
        let data = buffer.as_slice(valid_len);
        crate::disk_io::stored_key_from_disk_read(data, params.item_offset as usize)
            .map(<[u8]>::to_vec)
    });
    disk_read::release(disk_io, buffer);
    match key {
        Some(key) => {
            key_pins.push(pin);
            KeyRead::Key(key)
        }
        None => KeyRead::Failed,
    }
}

/// Releases a disk segment's read reference when dropped, including when
/// the disk read future is dropped before its reads complete.
struct DiskReadRef<'a, C: Cache> {
    cache: &'a C,
    segment_id: u32,
    pool_id: u8,
}

impl<C: Cache> Drop for DiskReadRef<'_, C> {
    fn drop(&mut self) {
        self.cache.release_disk_read(self.segment_id, self.pool_id);
    }
}

/// Read a disk-tier item and write the protocol response: the value, or a
/// miss if the read fails or finds another key's or a deleted item.
///
/// The first read fills a pooled buffer; an item that runs past it is read
/// again in full into a buffer of its own, whose value is sent without a
/// copy. The segment's read reference is released once the reads complete.
async fn submit_and_await_disk_read<'c, C: Cache>(
    disk_io: &Arc<Mutex<Option<AsyncDiskIo>>>,
    cache: &'c C,
    conn: &ConnCtx,
    connection: &mut Connection,
    pending_info: PendingDiskReadInfo,
    sender: &mut ReplySender,
    key_pins: &mut Vec<DiskReadRef<'c, C>>,
) -> Result<(), ()> {
    let segment_id = pending_info.params.segment_id;
    let pool_id = pending_info.params.pool_id;
    let segment_ref = DiskReadRef {
        cache,
        segment_id,
        pool_id,
    };

    let release_buffer = |buffer| disk_read::release(disk_io, buffer);
    let response_ctx = &pending_info.response_ctx;
    let miss_on_error = |connection: &mut Connection, e: &dyn std::fmt::Display| {
        connection.key_memo.clear();
        DISK_READ_ERRORS.increment();
        MISSES.increment();
        tracing::warn!(segment_id, pool_id, "Disk read failed: {e}");
        connection.write_miss_response(response_ctx);
    };

    // 1. Take a pooled read buffer, waiting in turn for one if all are in
    // use. Past the wait's bounds, the GET is a miss.
    let Some(buffer) = take_read_buffer(disk_io, disk_read::ReadKind::Value).await else {
        DISK_READ_ERRORS.increment();
        MISSES.increment();
        connection.key_memo.clear();
        connection.write_miss_response(response_ctx);
        return Ok(());
    };
    let buffer = ReadBuffer::Pooled(buffer);

    // A read longer than the buffer would have the kernel write past it.
    // `read_buffer_size` covers every read `lookup` asks for while the disk
    // tier's `block_size` is no larger than `DiskIoWorkerConfig`'s; both are
    // `DISK_BLOCK_SIZE`.
    if pending_info.params.read_len as usize > buffer.capacity() {
        DISK_READ_ERRORS.increment();
        MISSES.increment();
        tracing::warn!(
            read_len = pending_info.params.read_len,
            capacity = buffer.capacity(),
            "disk read longer than its buffer"
        );
        connection.key_memo.clear();
        connection.write_miss_response(response_ctx);
        release_buffer(buffer);
        return Ok(());
    }

    // 2. Read one block from the item's start (two blocks on disk unless the
    // item starts on a block boundary).
    let item_offset = pending_info.params.item_offset as usize;
    let read_len = pending_info.params.read_len as usize;
    let disk_offset = pending_info.params.disk_offset;
    DISK_READS.increment();
    // If this future is dropped mid-read, `read_disk` keeps the buffer out
    // of the pool until the read completes.
    let (buffer, read) = read_disk(disk_io, disk_offset, buffer, read_len).await;
    let valid_len = match read {
        Ok(n) => n,
        Err(e) => {
            miss_on_error(connection, &e);
            release_buffer(buffer);
            return Ok(());
        }
    };

    // 3. Locate the value. Only the first `valid_len` bytes of `buffer` come
    // from this read; the rest hold an earlier read's data. A value that fits
    // is copied out and the buffer returned to the pool at once. An item
    // longer than the first read is read again in full into a
    // `LargeReadBuffer`.
    let first = buffer.as_slice(valid_len);
    let key = &pending_info.key;

    // The entry was matched without its key, which is only on disk. If the
    // item holds another key, record it and run the GET again: its lookup
    // then answers this entry from the key read and moves on.
    let read_key = crate::disk_io::key_from_disk_read(first, item_offset);
    if read_key != Some(key.as_slice()) {
        connection
            .key_memo
            .record(pending_info.params.location, read_key.map(<[u8]>::to_vec));
        release_buffer(buffer);
        key_pins.push(segment_ref);
        connection.suspended = Some(Suspended::Command(pending_info.command));
        return Ok(());
    }

    let value = match crate::disk_io::item_len_from_disk_read(first, item_offset) {
        Some(item_len) if item_offset + item_len <= valid_len => {
            let value = crate::disk_io::value_range_from_disk_read(first, item_offset, key)
                .map(|range| Bytes::copy_from_slice(&first[range]));
            release_buffer(buffer);
            Ok(value)
        }
        Some(_) if !crate::disk_io::key_matches(first, item_offset, key) => {
            release_buffer(buffer);
            Ok(None)
        }
        Some(item_len) => {
            release_buffer(buffer);
            DISK_READS.increment();
            read_large_item(disk_io, &pending_info.params, item_len, key).await
        }
        None => {
            release_buffer(buffer);
            Ok(None)
        }
    };
    // Both reads have completed and the value, if any, is in a buffer of
    // this request's, not in the segment.
    drop(segment_ref);
    connection.key_memo.clear();

    match value {
        Ok(Some(value)) => {
            DISK_READ_HITS.increment();
            HITS.increment();
            connection.write_disk_read_response(&pending_info.response_ctx, value);
        }
        Ok(None) => {
            DISK_READ_MISSES.increment();
            MISSES.increment();
            connection.write_miss_response(response_ctx);
        }
        Err(e) => miss_on_error(connection, &e),
    }

    // 4. Drain the response.
    if connection.has_pending_write()
        && drain_pending(conn, connection, sender, false)
            .await
            .is_err()
    {
        return Err(());
    }
    Ok(())
}

/// Largest single NVMe passthrough read issued by `read_disk`. 128 KiB is an
/// assumed lower bound on the device's maximum data transfer size; the
/// device's actual limit is not queried. Longer reads are split into several
/// commands.
const NVME_MAX_READ: usize = 128 * 1024;

/// Read `len` bytes at `offset` into `buffer`, returning the buffer and how
/// many bytes the read produced. A Direct I/O read can return fewer bytes
/// than asked; an NVMe read either transfers everything or fails. A read
/// longer than the buffer fails without being submitted.
///
/// If this future is dropped while a read is in flight, the buffer is
/// neither returned to the pool nor freed until the read completes: see
/// `disk_read`.
async fn read_disk(
    disk_io: &Arc<Mutex<Option<AsyncDiskIo>>>,
    offset: u64,
    buffer: ReadBuffer,
    len: usize,
) -> (ReadBuffer, std::io::Result<usize>) {
    let Some(backend) = disk_io.lock().as_ref().map(|dio| dio.backend) else {
        return (
            buffer,
            Err(std::io::Error::other("disk I/O is not initialized")),
        );
    };
    if len > buffer.capacity() {
        let capacity = buffer.capacity();
        return (
            buffer,
            Err(std::io::Error::other(format!(
                "disk read of {len} bytes into a buffer of {capacity}"
            ))),
        );
    }
    match backend {
        DiskBackend::DirectIo { file, .. } => {
            // SAFETY: the buffer is aligned to the block size and holds
            // `len` bytes (checked above), and `disk_read::read` keeps it
            // until the read completes.
            let (buffer, read) = disk_read::read(buffer, |buf| unsafe {
                ringline::direct_io_read(file, offset, buf, len as u32)
            })
            .await;
            let read = read.map(|n| (n.max(0) as usize).min(len));
            (buffer, read)
        }
        DiskBackend::Nvme { device, block_size } => {
            let mut buffer = buffer;
            let mut done = 0;
            while done < len {
                let chunk = (len - done).min(NVME_MAX_READ);
                let lba = (offset + done as u64) / block_size as u64;
                let num_blocks = (chunk / block_size as usize) as u16;
                // SAFETY: as for Direct I/O; `done + chunk <= len`.
                let (b, read) = disk_read::read(buffer, |buf| unsafe {
                    ringline::nvme_read(device, lba, num_blocks, buf.add(done) as u64, chunk as u32)
                })
                .await;
                buffer = b;
                // Passthrough completes with the NVMe status: 0 is success,
                // anything else is a device error.
                match read {
                    Ok(0) => {}
                    Ok(status) => {
                        return (
                            buffer,
                            Err(std::io::Error::other(format!(
                                "NVMe read status {status:#x}"
                            ))),
                        );
                    }
                    Err(e) => return (buffer, Err(e)),
                }
                done += chunk;
            }
            (buffer, Ok(len))
        }
    }
}

/// Read an item that runs past the first read: its whole block-aligned
/// range from the first read's `disk_offset`, into a buffer of its own.
/// `item_len` is the length the item's header gave.
///
/// An item that would extend past its segment's end is an error: its header
/// is corrupt.
async fn read_large_item(
    disk_io: &Arc<Mutex<Option<AsyncDiskIo>>>,
    params: &cache_core::DiskReadParams,
    item_len: usize,
    key: &[u8],
) -> std::io::Result<Option<Bytes>> {
    let block = disk_io
        .lock()
        .as_ref()
        .map(|dio| match dio.backend {
            DiskBackend::DirectIo { block_size, .. } | DiskBackend::Nvme { block_size, .. } => {
                block_size as usize
            }
        })
        .ok_or_else(|| std::io::Error::other("disk I/O is not initialized"))?;
    let item_offset = params.item_offset as usize;
    let item_end = item_offset + item_len;
    let len = item_end.div_ceil(block) * block;
    if params.disk_offset + len as u64 > params.segment_end {
        return Err(std::io::Error::other(format!(
            "item of {item_len} bytes at offset {} extends past its segment",
            params.disk_offset + item_offset as u64
        )));
    }
    let buffer = crate::disk_io::LargeReadBuffer::new(len, block)
        .ok_or_else(|| std::io::Error::other("disk read buffer allocation failed"))?;
    // If this future is dropped mid-read, `read_disk` frees the buffer only
    // once the read completes.
    let (buffer, read) =
        read_disk(disk_io, params.disk_offset, ReadBuffer::Large(buffer), len).await;
    let ReadBuffer::Large(buffer) = buffer else {
        unreachable!("read_disk gives back the buffer it was given")
    };
    let read = read?;
    if read < item_end {
        return Ok(None);
    }
    let range =
        crate::disk_io::value_range_from_disk_read(&buffer.as_slice()[..read], item_offset, key);
    Ok(range.map(|range| Bytes::from_owner(crate::disk_io::DiskReadValue::new(buffer, range))))
}

// ── Send helpers ────────────────────────────────────────────────────────

/// Minimum part size to use zero-copy guard path instead of copy.
const GUARD_MIN_SIZE: usize = 1024;

/// Maximum iovecs in a single scatter-gather send SQE.
///
/// Mirrors ringline's internal `MAX_IOVECS` (unexported since 0.3.0). A batch
/// larger than this is rejected whole by `submit_batch`, so we split here.
const MAX_IOVECS: usize = 32;

/// Maximum zero-copy guards in a single scatter-gather send SQE.
///
/// Mirrors ringline's internal `MAX_GUARDS` (unexported since 0.3.0).
const MAX_GUARDS: usize = 8;

/// ringline sends a batch of fewer bytes than this by copy, its guards too
/// (its `send_zc_threshold`, set to this in `async_native::mod`). Such a
/// batch takes no memlock charge and no zero-copy mode: a probe sent by
/// copy would always succeed and end the pause of zero copy falsely.
pub(crate) const SEND_ZC_THRESHOLD: usize = 4096;

/// Zero-copy send guard backed by a `Bytes` handle.
///
/// The first guard of a batch carries the batch's share of the memlock
/// budget; ringline drops every guard of a batch together, when the kernel
/// has released its pages, which gives the share back.
struct BytesGuard {
    bytes: Bytes,
    _charge: Option<ZcCharge>,
}

impl SendGuard for BytesGuard {
    fn as_ptr_len(&self) -> (*const u8, u32) {
        (self.bytes.as_ptr(), self.bytes.len() as u32)
    }
    fn region(&self) -> RegionId {
        RegionId::UNREGISTERED
    }
}

/// The reply sends of one connection, kept to one in flight.
///
/// ringline keeps one send waiter per connection and wakes it at the next
/// send completion on the connection, whichever send that is. A send that
/// fails, e.g. a zero-copy send with `ENOMEM` at `RLIMIT_MEMLOCK`, drops the
/// sends queued behind it, tells only that waiter, and leaves the connection
/// open. With several sends in flight a failure can go unseen, and the
/// replies after it then answer the wrong requests. So every send this
/// handler submits is awaited before it submits the next, and a failed one
/// ends the connection: ringline does not say how many of its bytes went
/// out, so it cannot be sent again. A zero-copy send refused for want of
/// memory also pauses zero copy for the process (see [`memlock::zc_mode`]),
/// so that the replies after it go by copy. (On a TLS connection ringline
/// may split one send into several chunks of its own; it closes such a
/// connection itself when one of them fails.)
///
/// The await is lazy: the future of the last send is kept here and awaited
/// before the next send, or when the connection drains, so a reply does not
/// wait for its own completion before the next request is read. A completed
/// zero-copy send still pins its memory until the peer has acknowledged the
/// bytes, so what a client that does not read can pin is what its socket's
/// send buffer holds, plus about two sends.
///
/// Each completion wakes the connection's task: ringline registers the
/// waiter when the send is made, not when its future is polled, and a
/// future dropped to avoid the wake also drops the result. For a client
/// that sends one small GET at a time this wake is about a tenth of the
/// request's instructions. `send_nowait` would avoid it but report
/// nothing, neither a failure nor the slots it frees, and would let a
/// client that does not read hold a pool slot for each send. Awaiting only
/// every second send does not bound it either: the waiter gets the first
/// completion on the connection, which may be the other send's.
pub(crate) struct ReplySender {
    slot_size: usize,
    /// The send in flight, its share of the worker's cap on large copies
    /// when it is one, and the zero-copy mode it was sent in when it has
    /// zero-copy parts.
    last: Option<InFlight>,
    /// The connection's place in the queue for the cap on large copies,
    /// while its reply waits for room there.
    ticket: Option<send_pool::CapTicket>,
}

struct InFlight {
    fut: SendFuture,
    _large: Option<LargeCopy>,
    zc: Option<ZcMode>,
}

impl ReplySender {
    pub(crate) fn new(slot_size: usize) -> Self {
        // A batch under the threshold goes by copy in one slot.
        debug_assert!(slot_size >= SEND_ZC_THRESHOLD);
        Self {
            slot_size,
            last: None,
            ticket: None,
        }
    }

    /// The send in flight has completed: its pool slots are free, so the
    /// worker's parked connections may now be able to send.
    fn completed(&mut self, r: &io::Result<u32>) -> Result<(), ()> {
        if let Some(InFlight { zc: Some(mode), .. }) = self.last.take() {
            memlock::zc_completed(mode, r);
        }
        send_pool::wake_parked();
        match r {
            Ok(_) => Ok(()),
            Err(e) => {
                if memlock::refused(e) {
                    SEND_FAILURES.increment();
                }
                Err(())
            }
        }
    }

    /// Wait for the send in flight, if any. `Err` when it failed: the
    /// stream has a hole, so nothing more may be sent on the connection.
    async fn settle(&mut self) -> Result<(), ()> {
        if let Some(InFlight { fut, .. }) = self.last.as_mut() {
            let r = fut.await;
            return self.completed(&r);
        }
        Ok(())
    }

    /// Run `fut` while watching the send in flight. `Err` when that send
    /// fails first; nothing more may then be sent on the connection.
    async fn while_waiting<F: Future>(&mut self, fut: F) -> Result<F::Output, ()> {
        let mut fut = std::pin::pin!(fut);
        std::future::poll_fn(|cx| {
            if let Some(InFlight { fut: send, .. }) = self.last.as_mut()
                && let Poll::Ready(r) = Pin::new(send).poll(cx)
                && self.completed(&r).is_err()
            {
                return Poll::Ready(Err(()));
            }
            fut.as_mut().poll(cx).map(Ok)
        })
        .await
    }

    fn in_flight(&mut self, fut: SendFuture, large: Option<LargeCopy>, zc: Option<ZcMode>) {
        debug_assert!(self.last.is_none(), "two sends in flight");
        self.last = Some(InFlight {
            fut,
            _large: large,
            zc,
        });
        // A reply that went out without the cap's room (a part of it that
        // fits in a slot, or by zero copy) must not hold up its queue.
        self.ticket = None;
    }

    /// Wait, watching the send in flight, until the send pool, or the cap
    /// on large copies when the reply waits in its queue, may have room.
    /// `Err` when the send in flight failed.
    async fn wait_for_pool(&mut self) -> Result<(), ()> {
        match self.ticket.as_ref() {
            Some(ticket) => {
                let wait = send_pool::queued(ticket);
                self.while_waiting(wait).await
            }
            None => self.while_waiting(send_pool::parked()).await,
        }
    }
}

/// How a send submission went. `SEND_FAILURES` counts only the sends the
/// kernel refused for want of memory ([`memlock::refused`]); a client that
/// goes away in mid-reply also fails the send, with `EPIPE` or
/// `ECONNRESET`, and is not counted.
enum Submit {
    /// Submitted; its future is in the sender.
    Sent,
    /// The send pool or slab is exhausted: nothing was sent, try later.
    Full,
    /// The connection cannot send.
    Failed,
}

/// `r` is the submission of a send with zero-copy parts sent in `zc`, if it
/// has any; `Err` also when it could not be made.
fn submitted(
    r: io::Result<SendFuture>,
    sender: &mut ReplySender,
    large: Option<LargeCopy>,
    zc: Option<ZcMode>,
) -> Submit {
    match r {
        Ok(fut) => {
            sender.in_flight(fut, large, zc);
            Submit::Sent
        }
        Err(e) => {
            // Not sent: a probe decides nothing, and the next zero-copy
            // send probes.
            if let Some(mode) = zc {
                memlock::zc_not_sent(mode);
            }
            if e.kind() == io::ErrorKind::Other {
                Submit::Full
            } else {
                Submit::Failed
            }
        }
    }
}

/// Send `data` by copy: as one send when it fits in one slot, or when the
/// pool can ever hold it and the worker's cap on large copies has room for
/// it (see [`send_pool`]); else in slot-sized pieces, each awaited before
/// the next. A reply of more than one slot is charged to the cap, whole or
/// piece by piece, and when the cap has no room even for a piece it waits
/// like a reply that finds the pool full ([`Submit::Full`]). Returns the
/// bytes sent and how the last submission went.
async fn send_copy(
    conn: &ConnCtx,
    sender: &mut ReplySender,
    data: &[u8],
    await_all: bool,
) -> (usize, Result<Submit, ()>) {
    let large_reply = data.len() > sender.slot_size;
    let mut offset = 0;
    let mut whole = true;
    while offset < data.len() {
        if sender.settle().await.is_err() {
            return (offset, Err(()));
        }
        let mut large = None;
        if large_reply && whole {
            large = send_pool::try_take_fair(data.len() - offset, &mut sender.ticket);
            whole = large.is_some();
        }
        let end = if whole {
            data.len()
        } else {
            (offset + sender.slot_size).min(data.len())
        };
        if large_reply && !whole {
            large = send_pool::try_take_fair(end - offset, &mut sender.ticket);
            if large.is_none() {
                return (offset, Ok(Submit::Full));
            }
        }
        let r = conn.send(&data[offset..end]);
        if whole
            && end - offset > sender.slot_size
            && matches!(&r, Err(e) if e.kind() == io::ErrorKind::InvalidInput)
        {
            // Wider than the whole pool.
            whole = false;
            continue;
        }
        match submitted(r, sender, large, None) {
            Submit::Sent => offset = end,
            other => return (offset, Ok(other)),
        }
        if await_all && sender.settle().await.is_err() {
            return (offset, Err(()));
        }
    }
    (offset, Ok(Submit::Sent))
}

/// [`plan_batch`] for a batch that may go by zero copy: one that ringline
/// would send by copy anyway (under [`SEND_ZC_THRESHOLD`]) is planned with
/// no guards.
fn plan_zc_batch(parts: &[Bytes], slot_size: usize, max_guards: usize) -> (usize, usize, usize) {
    let plan = plan_batch(parts, slot_size, max_guards);
    if plan.1 > 0 && plan.2 < SEND_ZC_THRESHOLD {
        plan_batch(parts, slot_size, 0)
    } else {
        plan
    }
}

/// Plan the next scatter-gather batch from `parts`: how many parts it takes,
/// how many of them are zero-copy guards, and its bytes. A part goes as a
/// guard when it is large and the batch has fewer than `max_guards`; else as
/// a copy while the batch's copy budget lasts.
fn plan_batch(parts: &[Bytes], slot_size: usize, max_guards: usize) -> (usize, usize, usize) {
    let mut copy_budget = slot_size;
    let mut count = 0usize;
    let mut guards = 0usize;
    let mut bytes = 0usize;
    for part in parts {
        if count >= MAX_IOVECS {
            break;
        }
        if part.len() >= GUARD_MIN_SIZE && guards < max_guards {
            guards += 1;
        } else if part.len() <= copy_budget {
            copy_budget -= part.len();
        } else {
            break;
        }
        count += 1;
        bytes += part.len();
    }
    (count, guards, bytes)
}

/// Drain all pending response data for a connection.
///
/// Batches consecutive parts into scatter-gather SQEs with mixed copy + guard
/// parts. Small parts (< 1KB) are copy iovecs; large parts (≥ 1KB) are
/// zero-copy guards, while the process is within its memlock budget (see
/// [`crate::memlock`]); past it the batch is sent by copy. Up to MAX_IOVECS
/// parts and MAX_GUARDS guards per SQE.
///
/// Every send is awaited before the next is submitted (see [`ReplySender`]).
/// When `must_yield` is true (backpressure path), the last send is awaited
/// too before returning, so the connection paces itself against the wire
/// instead of queueing responses as fast as it can build them. Awaiting also
/// parks the task, which is what lets the worker's event loop block on a
/// completion rather than spin.
///
/// On the mio backend every send is awaited at once. Closing a connection
/// there discards the sends that have not completed, while the io_uring
/// backend closes only after they have.
///
/// `Err` means a send failed or could not be made: the caller must end the
/// connection and send nothing more on it.
async fn drain_pending(
    conn: &ConnCtx,
    connection: &mut Connection,
    sender: &mut ReplySender,
    must_yield: bool,
) -> Result<(), ()> {
    let await_all = ringline::backend() == ringline::Backend::Mio;
    let slot_size = sender.slot_size;

    loop {
        if !connection.has_pending_write() {
            break;
        }

        let parts = connection.collect_pending_writes();
        if parts.is_empty() {
            break;
        }

        let mut advanced = 0usize;
        let mut part_idx = 0;

        while part_idx < parts.len() {
            // Fast path: single small part — simple copy send.
            if parts.len() - part_idx == 1 && parts[part_idx].len() <= slot_size {
                let (n, r) = send_copy(conn, sender, &parts[part_idx], await_all).await;
                advanced += n;
                match r {
                    Err(()) | Ok(Submit::Failed) => return Err(()),
                    Ok(Submit::Full) => {
                        connection.advance_write(advanced);
                        return Ok(());
                    }
                    Ok(Submit::Sent) => {}
                }
                part_idx += 1;
                continue;
            }

            // Scatter-gather path: batch mixed copy + guard parts into one SQE.
            // Within the memlock budget, as many guards as fit; else one;
            // else this reply goes by copy. So it does while zero copy is
            // paused after a failure, and when ringline would send the
            // batch by copy anyway.
            let mut plan = plan_zc_batch(&parts[part_idx..], slot_size, MAX_GUARDS);
            let mut charge = None;
            let mut mode = ZcMode::No;
            if plan.1 > 0 {
                charge = ZcCharge::try_take(plan.2);
                if charge.is_none() && plan.1 > 1 {
                    plan = plan_zc_batch(&parts[part_idx..], slot_size, 1);
                    // With one guard it may be under the threshold: by copy.
                    if plan.1 > 0 {
                        charge = ZcCharge::try_take(plan.2);
                    }
                }
            }
            if plan.1 > 0 {
                if charge.is_some() {
                    mode = memlock::zc_mode();
                    if mode == ZcMode::No {
                        charge = None;
                    }
                }
                if charge.is_none() {
                    ZC_COPY_FALLBACKS.increment();
                    plan = plan_batch(&parts[part_idx..], slot_size, 0);
                }
            }
            let (batch_count, guard_count, batch_bytes) = plan;
            let zc = (guard_count > 0).then_some(mode);

            if batch_count == 0 {
                // Can't fit anything in a batch (a large part with no room
                // for a guard): send it by copy on its own.
                let (n, r) = send_copy(conn, sender, &parts[part_idx], await_all).await;
                advanced += n;
                match r {
                    Err(()) | Ok(Submit::Failed) => return Err(()),
                    Ok(Submit::Full) => {
                        connection.advance_write(advanced);
                        return Ok(());
                    }
                    Ok(Submit::Sent) => {}
                }
                part_idx += 1;
                continue;
            }

            let mut batch = Vec::with_capacity(batch_count);
            let mut guards = 0usize;
            for part in &parts[part_idx..part_idx + batch_count] {
                if guards < guard_count && part.len() >= GUARD_MIN_SIZE {
                    batch.push(SendPart::Guard(GuardBox::new(BytesGuard {
                        bytes: part.clone(),
                        _charge: charge.take(),
                    })));
                    guards += 1;
                } else {
                    batch.push(SendPart::Copy(part));
                }
            }

            let r = match sender.settle().await {
                Ok(()) => conn.send_parts().submit_batch_await(batch).map(|(_, f)| f),
                // The send before it failed: this one is not sent.
                Err(()) => Err(io::ErrorKind::BrokenPipe.into()),
            };
            match submitted(r, sender, None, zc) {
                Submit::Sent => {}
                Submit::Full => {
                    connection.advance_write(advanced);
                    return Ok(());
                }
                Submit::Failed => return Err(()),
            }
            if await_all && sender.settle().await.is_err() {
                return Err(());
            }

            advanced += batch_bytes;
            part_idx += batch_count;
        }

        connection.advance_write(advanced);
    }

    if must_yield {
        sender.settle().await?;
    }
    Ok(())
}

/// Drain pending responses until none are left and the last send has
/// completed, or the connection fails.
async fn drain_all_pending(conn: &ConnCtx, connection: &mut Connection, sender: &mut ReplySender) {
    while connection.has_pending_write() {
        let pending_before = connection.pending_write_len();
        if drain_pending(conn, connection, sender, true).await.is_err() {
            return;
        }
        // No progress means that the send pool or send slab is exhausted:
        // wait for completions to free it.
        if connection.pending_write_len() >= pending_before
            && connection.has_pending_write()
            && sender.wait_for_pool().await.is_err()
        {
            return;
        }
    }
    let _ = sender.settle().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parts(lens: &[usize]) -> Vec<Bytes> {
        lens.iter().map(|&n| Bytes::from(vec![b'x'; n])).collect()
    }

    /// ringline sends a batch under its threshold by copy: such a batch is
    /// planned with no guards, so that it takes no zero-copy mode, and no
    /// probe goes by copy.
    #[test]
    fn a_batch_under_the_zero_copy_threshold_has_no_guards() {
        const SLOT: usize = 16384;
        // A 2 KB reply, alone or with its header.
        assert_eq!(
            plan_zc_batch(&parts(&[2048]), SLOT, MAX_GUARDS),
            (1, 0, 2048)
        );
        assert_eq!(
            plan_zc_batch(&parts(&[8, 2048, 2]), SLOT, MAX_GUARDS),
            (3, 0, 2058)
        );
        // At the threshold it goes by zero copy.
        assert_eq!(
            plan_zc_batch(&parts(&[2048, 2048]), SLOT, MAX_GUARDS),
            (2, 2, 4096)
        );
        assert_eq!(
            plan_zc_batch(&parts(&[8, 100_000, 2]), SLOT, MAX_GUARDS),
            (3, 1, 100_010)
        );
        // With one guard the batch ends before the second large part, which
        // is too large to copy, and is under the threshold.
        assert_eq!(
            plan_zc_batch(&parts(&[2000, 20_000]), SLOT, MAX_GUARDS),
            (2, 2, 22_000)
        );
        assert_eq!(
            plan_zc_batch(&parts(&[2000, 20_000]), SLOT, 1),
            (1, 0, 2000)
        );
    }

    /// A probe that is not sent, because its submission failed or the send
    /// before it did, lets the next send probe. One test alone touches the
    /// process's pause.
    #[test]
    fn a_probe_that_is_not_sent_lets_the_next_send_probe() {
        let mut sender = ReplySender::new(16384);
        for e in [
            io::Error::other("send pool full"),
            io::ErrorKind::BrokenPipe.into(),
        ] {
            let probe = memlock::force_probe();
            assert!(matches!(probe, ZcMode::Probe(_)), "{probe:?}");
            assert!(matches!(memlock::zc_mode(), ZcMode::No));
            submitted(Err(e), &mut sender, None, Some(probe));
            assert!(
                matches!(memlock::zc_mode(), ZcMode::Probe(_)),
                "the next send does not probe"
            );
        }
    }

    /// A flush counts as done only when the write covered the whole buffer.
    #[test]
    fn a_short_flush_write_is_an_error() {
        assert_eq!(full_write(8192, 8192).unwrap(), 8192);
        assert!(full_write(4096, 8192).is_err(), "a short write passed");
        assert!(full_write(0, 8192).is_err());
        assert!(full_write(-5, 8192).is_err());
    }
}
