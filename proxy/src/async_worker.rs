//! Async proxy worker using ringline's AsyncEventHandler.
//!
//! Each client connection gets a dedicated async task that:
//! 1. Connects to backend(s) on demand via `ringline_redis::Client`
//! 2. Reads commands from the client
//! 3. Checks the local cache for GET hits
//! 4. Forwards cache misses to the typed backend client
//! 5. Caches backend responses and sends them back to the client

use crate::cache::SharedCache;
use crate::config::Config;
use crate::framing::{
    FLUSH_SYNTAX_ERROR, Framing, MAX_BULK_LEN, PARSE_OPTIONS, Scan, elements, error_reply,
    flush_args_valid,
};
use crate::pttl::{self, Outcome, PttlSupport};

use bytes::{Bytes, BytesMut};
use resp_proto::{Command, ParseError, Value};
use ringline::{AsyncEventHandler, ConnCtx, ConnToken, DriverCtx, RinglineBuilder};
use ringline_redis::Client;
use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

// ── Config channel ──────────────────────────────────────────────────────

/// Per-worker configuration passed through the config channel.
pub struct AsyncProxyWorkerConfig {
    pub worker_id: usize,
    pub config: Config,
    pub cache: Arc<SharedCache>,
    /// Whether each backend node answers `PTTL`, shared by all workers.
    pub(crate) pttl: Arc<PttlSupport>,
    pub shutdown: Arc<AtomicBool>,
    pub cpu_id: Option<usize>,
    /// The longest incomplete request a client may send: see [`MAX_REQUEST`].
    pub(crate) max_request: usize,
}

static ASYNC_CONFIG_CHANNEL: Mutex<Option<crossbeam_channel::Receiver<AsyncProxyWorkerConfig>>> =
    Mutex::new(None);

fn init_config_channel(rx: crossbeam_channel::Receiver<AsyncProxyWorkerConfig>) {
    let mut guard = ASYNC_CONFIG_CHANNEL.lock().unwrap();
    *guard = Some(rx);
}

fn recv_config() -> AsyncProxyWorkerConfig {
    let guard = ASYNC_CONFIG_CHANNEL.lock().unwrap();
    let rx = guard.as_ref().expect("config channel not initialized");
    rx.recv().expect("config channel closed")
}

// ── AsyncProxyHandler ───────────────────────────────────────────────────

/// Async proxy handler implementing ringline's AsyncEventHandler.
pub struct AsyncProxyHandler {
    #[allow(dead_code)]
    worker_id: usize,
    shutdown: Arc<AtomicBool>,
    cache: Arc<SharedCache>,
    backends: Arc<Backends>,
    ring: ketama::Ring,
    /// See [`MAX_REQUEST`].
    max_request: usize,
}

/// The backend nodes and how to connect to them.
struct Backends {
    nodes: Vec<SocketAddr>,
    password: Option<String>,
    username: Option<String>,
    tls_server_name: Option<String>,
    connect_timeout_ms: u64,
    read_timeout_ms: u64,
    /// Whether each node answers `PTTL`.
    pttl: Arc<PttlSupport>,
}

/// How long a command may wait for its reply, or `None` for no limit.
fn read_timeout(backends: &Backends) -> Option<Duration> {
    (backends.read_timeout_ms > 0).then(|| Duration::from_millis(backends.read_timeout_ms))
}

/// Connection slots per worker. This is ringline's default; it is set here
/// because [`TIMER_SLOTS`] follows from it.
const MAX_CONNECTIONS: u32 = 16_000;

/// How long a client task reads and drops what the client sends, after the
/// proxy has shut its sending side down, before the connection is closed:
/// see `linger`.
pub const LINGER: Duration = Duration::from_secs(5);

/// Read and drop what the client sends until it closes its side, or for
/// [`LINGER`] at most, after the replies and the FIN have been queued.
///
/// Linux answers data that reaches a closed socket with a reset, and a reset
/// discards what the socket has not yet sent or has not had acknowledged. So
/// a client that sent more after a request that closes the connection (QUIT,
/// broken framing, a request too large), and whose input reaches the proxy
/// after the close, could lose the end of its replies, the error that says
/// why it was disconnected among them (CRUCIBLE-209). Kept open and read, the
/// socket sends them all; a client that reads to the end of the stream and
/// then closes ends the wait at once.
///
/// With no timer slot free there is no wait ([`TIMER_SLOTS`] says why there
/// is one), so a client that never closes holds its connection for
/// [`LINGER`] at most.
async fn linger(client: ConnCtx) {
    let Ok(sleep) = ringline::try_sleep(LINGER) else {
        return;
    };
    until(sleep, async {
        while client
            .with_data(|data| ringline::ParseResult::Consumed(data.len()))
            .await
            > 0
        {}
    })
    .await;
}

/// Timer slots per worker: one per connection slot.
///
/// A timer from this pool is held only while waiting, and each holder holds a
/// connection of its own while it waits: a client task waiting on a reply in
/// [`bounded`], to a command or to the AUTH on a new connection, holds its
/// client connection, a task waiting on a late reply in
/// [`await_late_reply`] and a PTTL probe in [`probe_pttl`] hold their backend
/// connection, a client task waiting in [`Downstream::flush`] for room in the
/// send pool holds its client connection, a client task in [`linger`] holds
/// its client connection, and none of them holds two timers
/// at once. (A connect timeout
/// uses a timespec of the connection's own, not this pool.) So the timers in
/// use never outnumber the connections, as long as each timer is given back
/// when its wait ends. A client that disconnects while its command waits
/// would not give it back (ringline 0.6.12), so [`until`] hands such a timer
/// to the worker's `on_tick`, which gives it back within a tick: see
/// [`HeldTimer`]. Commands beyond the pool would wait without a limit.
///
/// A slot costs 27 bytes (a 16-byte timespec, a waker id, a generation, a
/// flag and a free-list entry): 432 KB per worker.
const TIMER_SLOTS: u32 = MAX_CONNECTIONS;

/// Late replies waited for at the same time on one worker: see [`abandon`].
/// Each waits on a backend connection for up to [`LATE_REPLY_CAP`], so without a
/// bound, clients retrying writes to a node that accepts and never answers
/// would use up the worker's connections, and the node's.
const LATE_REPLY_LIMIT: usize = 256;

/// Standalone task slots per worker, for `nodes` backend nodes: one per late
/// reply waited for ([`LATE_REPLY_LIMIT`]) and one per node for PTTL probes, of
/// which at most one per node runs at a time. Late replies are counted apart
/// ([`LATE_REPLIES`]), so they cannot take the probes' slots. A slot is an
/// empty task entry (a boxed future when in use), a free-list entry and a
/// flag, about 30 bytes.
fn task_slots(nodes: usize) -> u32 {
    (LATE_REPLY_LIMIT + nodes) as u32
}

thread_local! {
    /// Late replies this worker waits for now; at most [`LATE_REPLY_LIMIT`].
    static LATE_REPLIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// One of a worker's [`LATE_REPLIES`], given back when dropped: when the late
/// reply has been waited for, or when its task is dropped at shutdown.
struct LateReplySlot(());

impl LateReplySlot {
    /// A slot, or `None` if [`LATE_REPLY_LIMIT`] are in use.
    fn take() -> Option<Self> {
        LATE_REPLIES.with(|n| {
            if n.get() >= LATE_REPLY_LIMIT {
                return None;
            }
            n.set(n.get() + 1);
            Some(LateReplySlot(()))
        })
    }
}

impl Drop for LateReplySlot {
    fn drop(&mut self) {
        // `try_with`: the thread may be exiting.
        let _ = LATE_REPLIES.try_with(|n| n.set(n.get() - 1));
    }
}

/// How long a write or a flush that timed out is waited on for its late
/// reply, before the local cache is cleared of its key (or emptied) and its
/// connection closed. See [`abandon`].
const LATE_REPLY_CAP: Duration = Duration::from_secs(30);

/// Await `fut`, bounded by `limit` when one is set: `None` when the limit
/// passed first, with `fut` dropped. When the timer pool is exhausted, `fut`
/// runs without a limit; [`TIMER_SLOTS`] says why the pool is not exhausted.
async fn bounded<F: Future>(limit: Option<Duration>, fut: F) -> Option<F::Output> {
    let Some(limit) = limit else {
        return Some(fut.await);
    };
    let Ok(sleep) = ringline::try_sleep(limit) else {
        return Some(fut.await);
    };
    until(sleep, fut).await
}

/// Await `fut` until `sleep` ends: `None` when it ended first, with `fut`
/// dropped.
async fn until<F: Future>(sleep: ringline::SleepFuture, fut: F) -> Option<F::Output> {
    let mut fut = std::pin::pin!(fut);
    let mut timer = HeldTimer(Some(sleep));
    let out = std::future::poll_fn(|cx| {
        if let std::task::Poll::Ready(out) = fut.as_mut().poll(cx) {
            return std::task::Poll::Ready(Some(out));
        }
        let sleep = timer.0.as_mut().expect("held until the wait ends");
        if Pin::new(sleep).poll(cx).is_ready() {
            return std::task::Poll::Ready(None);
        }
        std::task::Poll::Pending
    })
    .await;
    // The wait ended inside a poll, where the driver state is installed, so
    // the timer's slot is given back here.
    drop(timer.0.take());
    out
}

/// The timer of an [`until`] wait.
///
/// When ringline drops a client's task, because the client disconnected while
/// a command was in flight, its driver state is not installed, and
/// `SleepFuture::drop` then returns without giving its slot back to the
/// worker's timer pool (ringline 0.6.12), which would run out after
/// [`TIMER_SLOTS`] such disconnects. Dropping this while the wait is pending
/// hands the timer to [`ORPHANED_TIMERS`], and the worker's `on_tick`, where
/// the driver state is installed, drops it.
struct HeldTimer(Option<ringline::SleepFuture>);

impl Drop for HeldTimer {
    fn drop(&mut self) {
        if let Some(sleep) = self.0.take() {
            // `try_with`: the thread may be exiting, when the pool goes too.
            let _ = ORPHANED_TIMERS.try_with(|timers| timers.borrow_mut().push(sleep));
        }
    }
}

thread_local! {
    /// Timers of client tasks dropped on this worker, to be dropped by
    /// `on_tick`.
    static ORPHANED_TIMERS: RefCell<Vec<ringline::SleepFuture>> =
        const { RefCell::new(Vec::new()) };
}

/// Give back the timer slots of client tasks dropped on this worker.
fn drop_orphaned_timers() {
    // Taken out before the drops: a `SleepFuture` does not touch the list, so
    // nothing is pushed to it while it is emptied.
    let timers = ORPHANED_TIMERS.with(|timers| std::mem::take(&mut *timers.borrow_mut()));
    drop(timers);
}

impl AsyncEventHandler for AsyncProxyHandler {
    fn on_accept(&self, client: ConnCtx) -> impl Future<Output = ()> + 'static {
        let cache = Arc::clone(&self.cache);
        let backends = Arc::clone(&self.backends);
        let ring = self.ring.clone();
        let max_request = self.max_request;
        Box::pin(async move {
            handle_client(client, ring, backends, cache, max_request).await;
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
            client.shutdown_write();
            linger(client).await;
        })
    }

    fn on_tick(&mut self, ctx: &mut DriverCtx<'_>) {
        finish_orphaned_connects(ctx);
        close_orphaned(ctx);
        drop_orphaned_timers();
        if self.shutdown.load(Ordering::Relaxed) {
            ctx.request_shutdown();
        }
    }

    fn create_for_worker(worker_id: usize) -> Self {
        let cfg = recv_config();

        // Pin to CPU if configured.
        if let Some(cpu) = cfg.cpu_id {
            set_cpu_affinity(cpu);
        }

        ::metrics::set_thread_shard(worker_id);

        let backends = cfg.config.backend.nodes.clone();
        assert!(!backends.is_empty(), "at least one backend node required");

        // Build ketama consistent hash ring from backend addresses.
        let server_ids: Vec<String> = backends.iter().map(|a| a.to_string()).collect();
        let ring = ketama::Ring::build(&server_ids.iter().map(|s| s.as_str()).collect::<Vec<_>>());

        info!(
            worker_id = cfg.worker_id,
            backends = ?backends,
            "Async worker starting"
        );

        AsyncProxyHandler {
            worker_id: cfg.worker_id,
            shutdown: cfg.shutdown,
            cache: cfg.cache,
            backends: Arc::new(Backends {
                nodes: backends,
                password: cfg.config.backend.password.clone(),
                username: cfg.config.backend.username.clone(),
                tls_server_name: cfg.config.backend.tls_server_name.clone(),
                connect_timeout_ms: cfg.config.backend.connect_timeout_ms,
                read_timeout_ms: cfg.config.backend.read_timeout_ms,
                pttl: cfg.pttl,
            }),
            ring,
            max_request: cfg.max_request,
        }
    }
}

// ── Client handler ──────────────────────────────────────────────────────

/// The largest piece of the replies handed to ringline in one send: 4 of the
/// send pool's default 16 KB slots. A connection has one piece in flight at a
/// time (see [`Downstream`]), so a client that does not read holds this much
/// of its worker's pool, and no more. A reply longer than the whole pool
/// (16 MB by default) could never be sent in one piece. Commands to a
/// backend longer than this are sent in such pieces too (see [`forward`]).
///
/// So about 256 clients of a worker that do not read (more when a stuck
/// piece holds fewer than its 4 slots) fill the pool, and a client whose
/// reply then finds no room for [`SEND_WAIT`] is disconnected. The proxy cannot take the
/// slots back: ringline 0.6.12 defers the close of a connection, and a
/// `shutdown_write`, until its sends have drained, which a peer that does not
/// read never lets them do. Pieces of one slot (16 KB) would take 1024 such
/// clients, but makes long replies slower.
const SEND_PIECE: usize = 64 * 1024;

/// How long a piece may wait for the worker's send pool to have room for it,
/// before the client is disconnected. This is not a limit on how long the
/// client takes to read: once a piece is in the pool, the next waits for it
/// for as long as the client takes.
const SEND_WAIT: Duration = Duration::from_secs(5);

/// How often a piece waiting for the send pool tries again.
const SEND_RETRY: Duration = Duration::from_millis(1);

/// A kept reply buffer of at most this capacity is reused for the next
/// replies; a larger one, left by a long reply, is freed once sent. An idle
/// client holds at most this much for its replies (2000 of them at most
/// 32 MB). [`free_if_drained`] applies the same limit to the proxy's buffer
/// of its requests; what ringline's receive buffer keeps is not counted.
const KEEP_CAPACITY: usize = 16 * 1024;

/// The longest incomplete request a client may send, as in `crucible-server`:
/// a client whose request has not all arrived in this many bytes is answered
/// `-ERR request too large` and disconnected. The proxy keeps what a client
/// sends until a request has all arrived, so without a limit a client could
/// take all of its memory. Requests pipelined after one another are not
/// counted together: each is taken out of the buffer once it has run.
pub const MAX_REQUEST: usize = 1 << 30;

/// The reply to a request longer than [`MAX_REQUEST`].
const REQUEST_TOO_LARGE: &[u8] = b"-ERR request too large\r\n";

/// The client connection, and the replies to it not yet sent.
///
/// [`send`](Self::send) only appends a reply to `pending`; [`flush`] sends
/// them, in pieces of at most [`SEND_PIECE`], each once the one before it has
/// been taken by the socket. [`handle_client`] flushes when a piece is
/// waiting, before a request waits for a backend, when no complete request is
/// left in what the client sent, and before a close; a request runs only while
/// less than a piece is waiting. So many small replies go out in one send, and
/// a client that does not read holds one piece of the worker's send pool,
/// which ringline shares among the worker's connections (1024 slots of 16 KB
/// by default), and at most a piece and a reply of memory.
///
/// One send at a time is in flight on the connection, and nothing else sends
/// on it. This is what makes the awaited [`ringline::SendFuture`] that send's:
/// ringline 0.6.12 keeps one send result per connection, so with two sends in
/// flight the first future could resolve with the second's result, or the
/// second's with the first's.
///
/// [`flush`]: Self::flush
struct Downstream {
    conn: ConnCtx,
    /// Replies not yet sent, in order.
    pending: RefCell<BytesMut>,
    /// The send in flight, if any: the last piece [`flush`](Self::flush)
    /// sent, awaited before the next piece is sent.
    in_flight: RefCell<Option<ringline::SendFuture>>,
}

impl Downstream {
    fn new(conn: ConnCtx) -> Self {
        Downstream {
            conn,
            pending: RefCell::new(BytesMut::new()),
            in_flight: RefCell::new(None),
        }
    }

    /// Keep `data` to be sent by [`flush`](Self::flush), after the replies
    /// before it.
    fn send(&self, data: &[u8]) {
        self.pending.borrow_mut().extend_from_slice(data);
    }

    /// [`send`](Self::send) the concatenation of `parts`.
    fn send_parts(&self, parts: &[&[u8]]) {
        let mut pending = self.pending.borrow_mut();
        pending.reserve(parts.iter().map(|part| part.len()).sum());
        for part in parts {
            pending.extend_from_slice(part);
        }
    }

    /// [`send`](Self::send) the `len` bytes `encode` writes.
    fn send_encoded(&self, len: usize, encode: impl FnOnce(&mut [u8])) {
        let mut pending = self.pending.borrow_mut();
        let start = pending.len();
        pending.resize(start + len, 0);
        encode(&mut pending[start..]);
    }

    /// Whether a piece or more is waiting to be sent.
    fn piece_waiting(&self) -> bool {
        self.pending.borrow().len() >= SEND_PIECE
    }

    /// Hand the kept replies to ringline, a piece at a time, each once the
    /// one before it has been taken by the socket. The last piece is left in
    /// flight: ringline has copied it, and the next flush waits for it before
    /// it sends. Returns false, with the rest of the replies dropped, if the
    /// client can no longer be answered: a send failed, or the pool had no
    /// room for a piece for [`SEND_WAIT`].
    async fn flush(&self) -> bool {
        // Taken out, so that a long reply's memory is freed once sent.
        let data = self.pending.take();
        let mut sent_up_to = 0;
        while sent_up_to < data.len() {
            // Taken out of the cell, so that no borrow is held across the
            // await.
            let in_flight = self.in_flight.borrow_mut().take();
            if let Some(sending) = in_flight
                && sending.await.is_err()
            {
                return false;
            }
            let piece = &data[sent_up_to..data.len().min(sent_up_to + SEND_PIECE)];
            let Ok(sending) = send_piece(self.conn, piece).await else {
                return false;
            };
            *self.in_flight.borrow_mut() = Some(sending);
            sent_up_to += piece.len();
        }
        // Nothing else sends on this connection, so `pending` is still empty.
        *self.pending.borrow_mut() = reusable(data);
        true
    }
}

/// Hand `piece`, at most [`SEND_PIECE`] long, to ringline on `conn`, waiting
/// up to [`SEND_WAIT`] for the worker's send pool to have room for it. On
/// `Err` nothing of it was sent.
async fn send_piece(conn: ConnCtx, piece: &[u8]) -> std::io::Result<ringline::SendFuture> {
    let mut deadline = None;
    loop {
        match conn.send(piece) {
            Ok(sending) => return Ok(sending),
            // The pool has no room now: nothing of it was sent.
            Err(e) if e.kind() == std::io::ErrorKind::Other => {
                let now = Instant::now();
                if now >= *deadline.get_or_insert(now + SEND_WAIT) {
                    debug!("Send waited too long for the send pool");
                    return Err(e);
                }
                let _ = bounded(Some(SEND_RETRY), std::future::pending::<()>()).await;
            }
            Err(e) => return Err(e),
        }
    }
}

/// What is kept of a reply buffer once it has been sent: the buffer itself,
/// emptied, if its capacity is at most [`KEEP_CAPACITY`], so that the next
/// replies reuse it; else an empty buffer with no memory.
fn reusable(mut data: BytesMut) -> BytesMut {
    if data.capacity() <= KEEP_CAPACITY {
        data.clear();
        data
    } else {
        BytesMut::new()
    }
}

/// Free the memory of `buf`, a client's requests, if all of them have run and
/// it has held more than [`KEEP_CAPACITY`] since it was allocated: the
/// proxy's buffer does not keep the memory of a client's longest request while
/// it is idle. `held` is the most it has held; its capacity does not tell, as
/// it leaves out what was split off.
fn free_if_drained(buf: &mut BytesMut, held: &mut usize) {
    if buf.is_empty() && *held > KEEP_CAPACITY {
        *buf = BytesMut::new();
        *held = 0;
    }
}

/// Handle a single client connection: route commands to backends via
/// ketama consistent hashing, establishing backend connections lazily.
async fn handle_client(
    client: ConnCtx,
    ring: ketama::Ring,
    backends: Arc<Backends>,
    cache: Arc<SharedCache>,
    max_request: usize,
) {
    let _connection = ClientConnection::open();
    let client = Downstream::new(client);
    let mut conns = BackendConns::default();
    let mut buf = BytesMut::with_capacity(4096);
    // Where the scan of the incomplete request at the head of `buf` stopped.
    let mut scan = Scan::default();
    // The most `buf` has held since it was last allocated.
    let mut held = 0;

    loop {
        // Wait for client data. At most `max_request` bytes are kept: what
        // does not fit is left with ringline, and taken once the requests
        // before it have run. `buf` holds less than `max_request` here (see
        // below), so something is taken.
        let got = client
            .conn
            .with_data(|data| {
                if data.is_empty() {
                    return ringline::ParseResult::Consumed(0);
                }
                let take = data.len().min(max_request - buf.len());
                buf.extend_from_slice(&data[..take]);
                ringline::ParseResult::Consumed(take)
            })
            .await;

        if got == 0 {
            // Client disconnected.
            conns.close_all();
            break;
        }
        held = held.max(buf.len());

        // Parse and process all complete commands in the buffer.
        while !buf.is_empty() {
            // A request runs only while less than a piece of replies waits.
            if client.piece_waiting() && !client.flush().await {
                conns.close_all();
                return;
            }
            match next_request(
                &buf, &mut scan, &client, &mut conns, &backends, &ring, &cache,
            )
            .await
            {
                Step::Done(consumed) => {
                    let _ = buf.split_to(consumed);
                }
                Step::Incomplete => break,
                Step::Close => {
                    client.flush().await;
                    conns.close_all();
                    return;
                }
            }
        }
        free_if_drained(&mut buf, &mut held);
        // What is left is one incomplete request: one that has not all
        // arrived in `max_request` bytes is longer than the limit.
        if buf.len() >= max_request {
            // Refused, like a request whose framing is broken, without
            // being read as a command.
            crate::metrics::PARSE_ERRORS.increment();
            warn!(limit = max_request, "Client request too large");
            client.send(REQUEST_TOO_LARGE);
            client.flush().await;
            conns.close_all();
            return;
        }
        // No complete request is left: send the replies before waiting for
        // the client.
        if !client.flush().await {
            conns.close_all();
            return;
        }
    }
}

/// Counts a client connection in `proxy_client_connections` while it lives.
struct ClientConnection;

impl ClientConnection {
    fn open() -> Self {
        crate::metrics::CLIENT_CONNECTIONS.increment();
        ClientConnection
    }
}

impl Drop for ClientConnection {
    fn drop(&mut self) {
        crate::metrics::CLIENT_CONNECTIONS.decrement();
    }
}

/// Whether `result` is a reply from the backend, counted in
/// `proxy_backend_responses`: a value, or an error the backend sent.
fn replied<T>(result: &Result<T, ringline_redis::Error>) -> bool {
    match result {
        Ok(_) => true,
        Err(e) => leaves_connection_usable(e),
    }
}

/// What [`next_request`] did with the request at the head of the buffer.
enum Step {
    /// It was answered; it ends at this offset.
    Done(usize),
    /// It has not all arrived.
    Incomplete,
    /// It was answered, if at all, and the connection is to be closed.
    Close,
}

/// The request at the head of a client's buffer, as [`head_request`] finds it.
enum Head<'a> {
    /// A command to run, and where its request ends.
    Run(Command<'a>, usize),
    /// A well-framed request of `count` elements, ending at `end`, that the
    /// parser refused with `error`.
    Refused {
        end: usize,
        count: usize,
        error: ParseError,
    },
    /// It has not all arrived.
    Incomplete,
    /// Where it ends is unknown, so nothing after it can be run.
    Malformed,
}

/// Find the request at the head of `buf`, with `parse` for its command.
///
/// A request that has all arrived when it is first seen, the usual case, is
/// parsed once. One that has not is parsed again only once its framing,
/// scanned with `scan` from where the last read's scan stopped, says it has
/// all arrived: the parser starts at the start of the request each time, so
/// parsing it after each read would cost in proportion to the square of its
/// length.
fn head_request<'a>(
    buf: &'a [u8],
    scan: &mut Scan,
    parse: impl Fn(&'a [u8]) -> Result<(Command<'a>, usize), ParseError>,
) -> Head<'a> {
    // Nothing of the request is scanned yet: it is new, or its header, at most
    // 23 bytes, has not all arrived.
    if scan.is_fresh() {
        match parse(buf) {
            // The parser returns a flush without reading its arguments, such
            // as `FLUSHALL ASYNC`: the request ends where its framing does.
            Ok((Command::FlushAll | Command::FlushDb, _)) => {}
            Ok((cmd, consumed)) => return Head::Run(cmd, consumed),
            // The parser refuses an unknown command, or wrong arguments, as
            // soon as it reads them, which can be before the whole request
            // has arrived, and does not say where the request ends; its
            // framing does.
            Err(_) => {}
        }
    }
    match scan.resume(buf, MAX_BULK_LEN) {
        // Answering now could answer one request twice.
        Framing::Incomplete => Head::Incomplete,
        Framing::Complete { end, count } => match parse(&buf[..end]) {
            Ok((cmd, _)) => Head::Run(cmd, end),
            // Not expected: the parser reads no further than the framing.
            Err(ParseError::Incomplete) => Head::Malformed,
            Err(error) => Head::Refused { end, count, error },
        },
        // The parser refuses every such request too, but can still be waiting
        // for the end of a line, so it is not asked.
        Framing::Malformed => Head::Malformed,
    }
}

/// Run the request at the head of `buf` and answer it.
async fn next_request(
    buf: &[u8],
    scan: &mut Scan,
    client: &Downstream,
    conns: &mut BackendConns,
    backends: &Arc<Backends>,
    ring: &ketama::Ring,
    cache: &Arc<SharedCache>,
) -> Step {
    match head_request(buf, scan, |data| {
        Command::parse_with_options(data, &PARSE_OPTIONS)
    }) {
        Head::Run(Command::FlushAll | Command::FlushDb, end) if !flush_args_valid(&buf[..end]) => {
            crate::metrics::CLIENT_COMMANDS.increment();
            client.send(FLUSH_SYNTAX_ERROR);
            Step::Done(end)
        }
        Head::Run(cmd, end) => {
            crate::metrics::CLIENT_COMMANDS.increment();
            run_request(&cmd, end, client, conns, backends, ring, cache).await
        }
        Head::Refused { end, count, error } => refused(&buf[..end], count, &error, client),
        Head::Incomplete => Step::Incomplete,
        Head::Malformed => {
            crate::metrics::PARSE_ERRORS.increment();
            warn!("Client parse error: malformed request");
            client.send(b"-ERR protocol error\r\n");
            Step::Close
        }
    }
}

/// Answer the well-framed request `request`, of `count` elements, that the
/// parser refused with `e`.
fn refused(request: &[u8], count: usize, e: &ParseError, client: &Downstream) -> Step {
    // QUIT, which the parser does not know, is answered and the connection
    // closed, after the replies before it, as in Redis.
    if elements(request)
        .next()
        .is_some_and(|name| name.eq_ignore_ascii_case(b"QUIT"))
    {
        crate::metrics::CLIENT_COMMANDS.increment();
        client.send(Value::OK);
        return Step::Close;
    }
    if count > 0 {
        crate::metrics::CLIENT_COMMANDS.increment();
        crate::metrics::PARSE_ERRORS.increment();
    }
    // A well-framed request is answered with an error, and the requests
    // pipelined after it are run, as Redis does. An empty array holds no
    // command and gets no reply, as in Redis.
    debug!(error = ?e, "Client command refused");
    if count > 0 {
        client.send(&error_reply(request, e));
    }
    Step::Done(request.len())
}

/// Run `cmd`, a request that ends `consumed` bytes into the buffer, and
/// answer it.
async fn run_request(
    cmd: &Command<'_>,
    consumed: usize,
    client: &Downstream,
    conns: &mut BackendConns,
    backends: &Arc<Backends>,
    ring: &ketama::Ring,
    cache: &Arc<SharedCache>,
) -> Step {
    // PING is answered here, so that it needs no backend.
    if let Command::Ping = cmd {
        client.send(Value::PONG);
        return Step::Done(consumed);
    }
    // A GET the local cache answers does not reach a backend.
    if let Command::Get { key } = cmd
        && cache.is_enabled()
    {
        if let Some(data) = cache.with_value(key, Bytes::copy_from_slice) {
            crate::metrics::CACHE_HITS.increment();
            send_bulk_string(client, &data);
            return Step::Done(consumed);
        }
        crate::metrics::CACHE_MISSES.increment();
    }
    // The replies before this request are sent before it waits for a
    // backend.
    if !client.flush().await {
        return Step::Close;
    }
    let ok = match cmd {
        // Each key of an MGET goes to its own node.
        Command::MGet { keys } => run_mget(keys, client, conns, backends, ring).await,
        // A flush, and a CONFIG that changes a node, go to every node.
        _ if backends.nodes.len() > 1 && for_every_node(cmd) => {
            run_on_every_node(cmd, client, conns, backends, cache).await
        }
        _ => {
            // Route the command to the appropriate backend.
            let endpoint_idx = route_command(cmd, ring, backends.nodes.len());
            let node = Node {
                backends,
                idx: endpoint_idx,
            };
            run_command(cmd, client, conns, node, cache).await
        }
    };
    if !ok {
        client.send(b"-ERR backend unavailable\r\n");
        return Step::Close;
    }
    Step::Done(consumed)
}

/// Run one command on its node and answer the client. Returns false, with the
/// client not answered, if no connection to the node could be made for it.
///
/// A command the connection refused to send, because the backend had closed
/// it, is sent once more over a new connection: the backend never received
/// it. A command whose connection closed after it was sent is not, since the
/// backend may have applied it; the exception is a GET pipelined with `PTTL`,
/// which is a read.
///
/// A command whose reply does not arrive within `read_timeout_ms` is answered
/// with an error. Its connection is taken out of use, because the reply may
/// still arrive, and the command is not resent, because the backend may have
/// applied it. For a write or a flush, the connection is handed to a task that
/// waits for the late reply and then clears the local cache: see [`abandon`].
async fn run_command(
    cmd: &Command<'_>,
    client: &Downstream,
    conns: &mut BackendConns,
    node: Node<'_>,
    cache: &Arc<SharedCache>,
) -> bool {
    let idx = node.idx;
    let mut resent = false;
    loop {
        let Some(backend) = conns.get_or_connect(node.backends, idx).await else {
            if resent {
                // The client is still answered, as when the first attempt
                // fails after its connection was made.
                client.send(b"-ERR backend disconnected\r\n");
                return true;
            }
            return false;
        };
        // Counted before the wait for the reply: the task ends there if the
        // client leaves.
        if reaches_backend(cmd) {
            crate::metrics::BACKEND_REQUESTS.increment();
        }
        let timed = bounded(
            read_timeout(node.backends),
            process_command(cmd, client, backend, node, cache),
        )
        .await;
        count_backend_response(timed.as_ref());
        let Some(result) = timed else {
            abandon(conns, idx, cmd, cache);
            client.send(b"-ERR backend timed out\r\n");
            return true;
        };
        match result {
            CommandResult::Responded | CommandResult::ForwardedAndResponded => {}
            CommandResult::ConnectionBroken => conns.discard(idx),
            CommandResult::NotSent if !resent => {
                conns.discard(idx);
                resent = true;
                continue;
            }
            CommandResult::NotSent | CommandResult::BackendDisconnected => {
                conns.discard(idx);
                client.send(b"-ERR backend disconnected\r\n");
            }
            CommandResult::RetryGet => {
                // The connection closed during the pipeline; send the GET
                // alone over a new one.
                conns.discard(idx);
                let Command::Get { key } = cmd else {
                    unreachable!("only a GET is retried")
                };
                let Some(backend) = conns.get_or_connect(node.backends, idx).await else {
                    client.send(b"-ERR backend disconnected\r\n");
                    return true;
                };
                crate::metrics::BACKEND_REQUESTS.increment();
                let timed = bounded(read_timeout(node.backends), backend.get(*key)).await;
                if timed.as_ref().is_some_and(replied) {
                    crate::metrics::BACKEND_RESPONSES.increment();
                }
                let Some(result) = timed else {
                    conns.discard(idx);
                    client.send(b"-ERR backend timed out\r\n");
                    return true;
                };
                match send_get_result(client, result) {
                    CommandResult::Responded | CommandResult::ForwardedAndResponded => {}
                    CommandResult::ConnectionBroken => conns.discard(idx),
                    _ => {
                        conns.discard(idx);
                        client.send(b"-ERR backend disconnected\r\n");
                    }
                }
            }
        }
        return true;
    }
}

/// Whether [`process_command`] sends `cmd` to the backend. PING, and the
/// commands the proxy does not support, are answered without it; MGET is run
/// by [`run_mget`]. A command that `process_command` gains or loses an arm for
/// must be kept in step here, or it is counted wrongly in
/// `proxy_backend_requests`.
fn reaches_backend(cmd: &Command<'_>) -> bool {
    !matches!(
        cmd,
        Command::Ping
            | Command::MGet { .. }
            | Command::Asking
            | Command::ReadOnly
            | Command::ReadWrite
            | Command::Hello { .. }
    )
}

/// Count the reply to one attempt of [`run_command`] in
/// `proxy_backend_responses`: `result` is `None` if it timed out. The request
/// was counted before the wait.
fn count_backend_response(result: Option<&CommandResult>) {
    if let Some(CommandResult::ForwardedAndResponded) = result {
        crate::metrics::BACKEND_RESPONSES.increment();
    }
}

/// Run an MGET: the keys are grouped by node, each node is sent one MGET of
/// its keys, and the replies are merged in the order the client gave the
/// keys. Returns false, with the client not answered, if no connection to a
/// node could be made.
///
/// MGET is a read, so one that was lost when its connection closed, sent or
/// not, is sent once more over a new connection.
async fn run_mget(
    keys: &[&[u8]],
    client: &Downstream,
    conns: &mut BackendConns,
    backends: &Arc<Backends>,
    ring: &ketama::Ring,
) -> bool {
    let groups = mget_groups(keys, ring, backends.nodes.len());
    let mut merged: Vec<Value> = std::iter::repeat_with(|| Value::Null)
        .take(keys.len())
        .collect();
    for (idx, positions) in groups.iter().enumerate() {
        if positions.is_empty() {
            continue;
        }
        let node_keys: Vec<&[u8]> = positions.iter().map(|&pos| keys[pos]).collect();
        let req = mget_request(&node_keys);
        let mut resent = false;
        let items = loop {
            let Some(backend) = conns.get_or_connect(backends, idx).await else {
                if resent {
                    client.send(b"-ERR backend disconnected\r\n");
                    return true;
                }
                return false;
            };
            crate::metrics::BACKEND_REQUESTS.increment();
            let timed = bounded(read_timeout(backends), backend.cmd(&req)).await;
            if timed.as_ref().is_some_and(replied) {
                crate::metrics::BACKEND_RESPONSES.increment();
            }
            let Some(result) = timed else {
                conns.discard(idx);
                client.send(b"-ERR backend timed out\r\n");
                return true;
            };
            match result {
                Ok(Value::Array(items)) if items.len() == node_keys.len() => break items,
                Ok(_) => {
                    let _ = send_result(client, Err(ringline_redis::Error::UnexpectedResponse));
                    return true;
                }
                Err(ringline_redis::Error::Io(_) | ringline_redis::Error::ConnectionClosed)
                    if !resent =>
                {
                    conns.discard(idx);
                    resent = true;
                    continue;
                }
                Err(ringline_redis::Error::Io(_) | ringline_redis::Error::ConnectionClosed) => {
                    conns.discard(idx);
                    client.send(b"-ERR backend disconnected\r\n");
                    return true;
                }
                Err(e) => {
                    if matches!(send_result(client, Err(e)), CommandResult::ConnectionBroken) {
                        conns.discard(idx);
                    }
                    return true;
                }
            }
        };
        for (&pos, value) in positions.iter().zip(items) {
            merged[pos] = value;
        }
    }
    send_value(client, &Value::Array(merged));
    true
}

/// Whether `cmd` is sent to every node, rather than to the one its key routes
/// to: a flush, and a CONFIG SET, RESETSTAT or REWRITE. Other commands without
/// a key go to node 0 alone: see [`route_command`].
fn for_every_node(cmd: &Command<'_>) -> bool {
    match cmd {
        Command::FlushAll | Command::FlushDb => true,
        Command::Config { subcommand, .. } => [&b"SET"[..], b"RESETSTAT", b"REWRITE"]
            .iter()
            .any(|name| subcommand.eq_ignore_ascii_case(name)),
        _ => false,
    }
}

/// The name a client gave `cmd`, for [`run_on_every_node`]'s errors.
fn every_node_name(cmd: &Command<'_>) -> String {
    match cmd {
        Command::FlushAll => "FLUSHALL".into(),
        Command::FlushDb => "FLUSHDB".into(),
        Command::Config { subcommand, .. } => {
            format!(
                "CONFIG {}",
                String::from_utf8_lossy(subcommand).to_uppercase()
            )
        }
        _ => unreachable!("only for_every_node commands"),
    }
}

/// Run `cmd`, one of [`for_every_node`]'s, on each node in turn, and answer
/// the client once every node has answered or failed. Always answers.
///
/// When every node answers without an error, the client gets node 0's reply
/// (`+OK`). Otherwise it gets one error, which says on how many nodes the
/// command was confirmed and what went wrong on each of the others, such as
/// `-ERR FLUSHALL confirmed by 1 of 2 nodes; 10.0.0.2:6379: backend timed
/// out`. A node that failed does not stop the command going to the next. A
/// node that timed out may still apply the command; a flush's late reply is
/// waited for as a single node's is, see [`abandon`].
///
/// The nodes are sent the command one after the other, so it can take up to
/// one `connect_timeout_ms` and two `read_timeout_ms` (the AUTH and the
/// command) per node, and more if the command is sent again. If the client
/// disconnects before the end, the nodes not yet sent the command do not get
/// it; for a flush, the local cache is still emptied.
///
/// A flush empties the local cache before the first send and again after the
/// last reply, as a flush to one node does.
async fn run_on_every_node(
    cmd: &Command<'_>,
    client: &Downstream,
    conns: &mut BackendConns,
    backends: &Arc<Backends>,
    cache: &Arc<SharedCache>,
) -> bool {
    let stale = Stale::of(cmd);
    if let Some(stale) = &stale {
        stale.clear(cache);
    }
    let clear_again = stale.is_some().then(|| ClearOnDrop { cache });
    let mut first = None;
    let mut failures = Vec::new();
    for idx in 0..backends.nodes.len() {
        match run_on_node(cmd, conns, backends, idx, cache).await {
            Ok(value) => {
                first.get_or_insert(value);
            }
            Err(e) => failures.push(format!("{}: {e}", backends.nodes[idx])),
        }
    }
    drop(clear_again);
    match first {
        Some(value) if failures.is_empty() => send_value(client, &value),
        _ => {
            let confirmed = backends.nodes.len() - failures.len();
            let msg = format!(
                "{} confirmed by {confirmed} of {} nodes; {}",
                every_node_name(cmd),
                backends.nodes.len(),
                failures.join("; ")
            );
            // A RESP error is one line.
            send_error(client, &msg.replace(['\r', '\n'], " "));
        }
    }
    true
}

/// Run `cmd` on node `idx` for [`run_on_every_node`]: its reply, or what went
/// wrong. A command the connection refused to send is sent once more over a
/// new connection, as in [`run_command`].
async fn run_on_node(
    cmd: &Command<'_>,
    conns: &mut BackendConns,
    backends: &Arc<Backends>,
    idx: usize,
    cache: &Arc<SharedCache>,
) -> Result<Value, String> {
    let mut resent = false;
    loop {
        let Some(backend) = conns.get_or_connect(backends, idx).await else {
            return Err("backend unavailable".into());
        };
        crate::metrics::BACKEND_REQUESTS.increment();
        let timed = bounded(read_timeout(backends), forward_raw_value(backend, cmd)).await;
        if timed.as_ref().is_some_and(replied) {
            crate::metrics::BACKEND_RESPONSES.increment();
        }
        let Some(result) = timed else {
            abandon(conns, idx, cmd, cache);
            return Err("backend timed out".into());
        };
        return match result {
            Ok(value) => Ok(value),
            Err(ringline_redis::Error::Io(_)) if !resent => {
                conns.discard(idx);
                resent = true;
                continue;
            }
            Err(ringline_redis::Error::Io(_) | ringline_redis::Error::ConnectionClosed) => {
                conns.discard(idx);
                Err("backend disconnected".into())
            }
            Err(e) => {
                if !leaves_connection_usable(&e) {
                    conns.discard(idx);
                }
                Err(e.to_string())
            }
        };
    }
}

/// What a write or a flush leaves stale in the local cache.
enum Stale {
    /// The key a string write changed or removed.
    Key(Vec<u8>),
    /// Every key: a flush.
    All,
}

impl Stale {
    /// What `cmd` leaves stale, or `None` if it changes no value a GET can
    /// have cached. These are the commands that remove the key (or empty the
    /// cache) both before the send and after the reply.
    fn of(cmd: &Command<'_>) -> Option<Self> {
        match cmd {
            Command::Set { key, .. }
            | Command::Del { key }
            | Command::Incr { key }
            | Command::Decr { key }
            | Command::IncrBy { key, .. }
            | Command::DecrBy { key, .. }
            | Command::Append { key, .. } => Some(Stale::Key(key.to_vec())),
            Command::FlushAll | Command::FlushDb => Some(Stale::All),
            _ => None,
        }
    }

    fn clear(&self, cache: &SharedCache) {
        match self {
            Stale::Key(key) => cache.delete(key),
            Stale::All => cache.clear(),
        }
    }
}

/// Take node `idx`'s connection out of use after `cmd` timed out on it. It
/// never carries another command, since the late reply would be read as the
/// next command's.
///
/// The timeout dropped `cmd`'s future, so the key was removed from the local
/// cache (or the cache emptied) at the timeout, not at the reply. If the
/// backend applies the write later, a GET in between can cache the old value
/// again. So for a write or a flush, the connection is handed to a task of its
/// own, which waits for the first byte of the late reply, or for the close, up
/// to [`LATE_REPLY_CAP`]; then removes the key or empties the cache, and closes
/// the connection.
///
/// Only [`LATE_REPLY_LIMIT`] late replies are waited for at the same time on a
/// worker, since each holds a backend connection. Beyond them, and if no task
/// or timer can be had, the key is removed (or the cache emptied) and the
/// connection closed at once.
///
/// The close waits for a command that is still being sent, so a node that
/// does not read keeps such a connection until it reads or closes. This holds
/// for every close here, and for a read's connection closed at its timeout.
///
/// What remains: a GET can keep the old value for up to `cache.ttl_ms` if it
/// caches it after the key was removed and before the backend applies the
/// write, in these cases:
/// - the backend applies the write after [`LATE_REPLY_CAP`];
/// - the late reply is not waited for: beyond [`LATE_REPLY_LIMIT`], or with
///   no task or timer;
/// - the client disconnects before the timeout: the key is removed at the
///   disconnect, when the command's future is dropped, and no late reply is
///   waited for.
///
/// A GET sent before a removal, whose reply is handled after it, stores
/// nothing, wherever the removal ran: each removal raises the key's write
/// generation, see `SharedCache::store`.
fn abandon(conns: &mut BackendConns, idx: usize, cmd: &Command<'_>, cache: &Arc<SharedCache>) {
    let Some(backend) = conns.take(idx) else {
        return;
    };
    let Some(stale) = Stale::of(cmd) else {
        close_backend(&backend);
        return;
    };
    let Some(slot) = LateReplySlot::take() else {
        stale.clear(cache);
        close_backend(&backend);
        return;
    };
    let conn = backend.conn();
    let task_cache = Arc::clone(cache);
    let task = ringline::spawn(async move {
        let _slot = slot;
        await_late_reply(conn).await;
        stale.clear(&task_cache);
        if conn.is_alive() {
            conn.close();
        }
    });
    if task.is_err() {
        // The task, and the slot with it, were dropped.
        if let Some(stale) = Stale::of(cmd) {
            stale.clear(cache);
        }
        close_backend(&backend);
    }
}

/// Wait until `conn` receives data or closes, for up to [`LATE_REPLY_CAP`].
/// The backend replies to a write once it has applied it, so the first byte of
/// the reply is enough. Returns at once if no timer can be had.
async fn await_late_reply(conn: ConnCtx) {
    let reply = conn.with_data(|data| ringline::ParseResult::Consumed(data.len()));
    if let Ok(capped) = ringline::try_timeout(LATE_REPLY_CAP, reply) {
        let _ = capped.await;
    }
}

/// The keys of an MGET grouped by node: element `idx` holds the positions in
/// `keys` of the keys node `idx` serves, in the order the client gave them.
fn mget_groups(keys: &[&[u8]], ring: &ketama::Ring, num_backends: usize) -> Vec<Vec<usize>> {
    let mut groups = vec![Vec::new(); num_backends];
    for (pos, key) in keys.iter().enumerate() {
        let idx = if num_backends == 1 {
            0
        } else {
            ring.route(key)
        };
        groups[idx].push(pos);
    }
    groups
}

/// `MGET key...`: the keys one node serves.
fn mget_request<'a>(keys: &[&'a [u8]]) -> resp_proto::Request<'a> {
    let mut req = resp_proto::Request::cmd(b"MGET");
    for key in keys {
        req = req.arg(key);
    }
    req
}

/// Determine the backend endpoint index for a command using the ketama ring.
fn route_command(cmd: &Command<'_>, ring: &ketama::Ring, num_backends: usize) -> usize {
    if num_backends == 1 {
        return 0;
    }
    match cmd {
        // String commands with a key
        Command::Get { key }
        | Command::Set { key, .. }
        | Command::Del { key }
        | Command::Incr { key }
        | Command::Decr { key }
        | Command::IncrBy { key, .. }
        | Command::DecrBy { key, .. }
        | Command::Append { key, .. } => ring.route(key),
        // Hash commands
        Command::HSet { key, .. }
        | Command::HGet { key, .. }
        | Command::HMGet { key, .. }
        | Command::HGetAll { key }
        | Command::HDel { key, .. }
        | Command::HExists { key, .. }
        | Command::HLen { key }
        | Command::HKeys { key }
        | Command::HVals { key }
        | Command::HSetNx { key, .. }
        | Command::HIncrBy { key, .. } => ring.route(key),
        // List commands
        Command::LPush { key, .. }
        | Command::RPush { key, .. }
        | Command::LPop { key, .. }
        | Command::RPop { key, .. }
        | Command::LRange { key, .. }
        | Command::LLen { key }
        | Command::LIndex { key, .. }
        | Command::LSet { key, .. }
        | Command::LTrim { key, .. }
        | Command::LPushX { key, .. }
        | Command::RPushX { key, .. } => ring.route(key),
        // Set commands
        Command::SAdd { key, .. }
        | Command::SRem { key, .. }
        | Command::SMembers { key }
        | Command::SIsMember { key, .. }
        | Command::SMisMember { key, .. }
        | Command::SCard { key }
        | Command::SPop { key, .. }
        | Command::SRandMember { key, .. } => ring.route(key),
        // Key commands
        Command::Type { key } => ring.route(key),
        // MGet does not come here: each of its keys goes to its own node,
        // through `run_mget`; nor do FLUSHALL, FLUSHDB, CONFIG SET, CONFIG
        // RESETSTAT and CONFIG REWRITE, which go to every node through
        // `run_on_every_node` (with one node, they come here and go to it).
        //
        // Every other command without a key goes to node 0, and the client
        // gets node 0's answer alone: CONFIG GET and the other CONFIG
        // subcommands, and CLUSTER. HELLO, ASKING, READONLY and READWRITE are
        // answered `-ERR unsupported command` by the proxy, but only once a
        // connection to node 0 is made; PING is answered without one, in
        // `next_request`. A command the proxy does not parse, such as
        // DBSIZE, INFO, KEYS or SCAN, is answered with an error without
        // reaching any node, and the connection stays open.
        _ => 0,
    }
}

/// A client's connections to the backend nodes, by node index.
///
/// When ringline drops a client's task, because the client disconnected while
/// a command was in flight, its driver state is not installed, so
/// `ConnCtx::close` would do nothing. Dropping this hands the connections
/// still held to [`ORPHANED`], and the worker's `on_tick` closes them.
#[derive(Default)]
struct BackendConns(HashMap<usize, Client>);

thread_local! {
    /// Backend connections of client tasks dropped on this worker, to be
    /// closed by `on_tick`.
    static ORPHANED: RefCell<Vec<ConnToken>> = const { RefCell::new(Vec::new()) };
}

impl BackendConns {
    /// Get the connection to node `idx`, making one if there is none.
    ///
    /// A new connection is authenticated, if credentials are configured,
    /// within `read_timeout_ms`: the AUTH is a command like any other. (The
    /// connect has `connect_timeout_ms`.) A node that does not answer the AUTH
    /// in time gets its connection closed, and `None` is returned.
    ///
    /// A connection is not in the map until it is authenticated. If the client
    /// task is dropped before then, because the client disconnected, the
    /// connection is closed by the worker's `on_tick`: a connect still in
    /// flight through [`PendingConnect`], one waiting on its AUTH through
    /// [`CloseIfDropped`].
    async fn get_or_connect(&mut self, backends: &Backends, idx: usize) -> Option<&mut Client> {
        if let std::collections::hash_map::Entry::Vacant(e) = self.0.entry(idx) {
            let addr = backends.nodes[idx];
            let mut backend = match connect(backends, idx, backends.connect_timeout_ms).await {
                Ok(backend) => backend,
                Err(e) => {
                    warn!(error = %e, backend_addr = %addr, "Backend connect failed");
                    return None;
                }
            };
            let guard = CloseIfDropped(Some(backend.conn().token()));
            let auth = bounded(read_timeout(backends), authenticate(&mut backend, backends)).await;
            guard.disarm();
            match auth {
                Some(Ok(())) => {}
                Some(Err(e)) => {
                    warn!(error = %e, backend_addr = %addr, "Backend auth failed");
                    close_backend(&backend);
                    return None;
                }
                None => {
                    warn!(backend_addr = %addr, "Backend auth timed out");
                    close_backend(&backend);
                    return None;
                }
            }
            e.insert(backend);
        }
        self.0.get_mut(&idx)
    }

    /// Remove the connection to node `idx` and give it to the caller.
    fn take(&mut self, idx: usize) -> Option<Client> {
        self.0.remove(&idx)
    }

    /// Remove and close the connection to node `idx`, which is unusable.
    fn discard(&mut self, idx: usize) {
        if let Some(conn) = self.0.remove(&idx) {
            close_backend(&conn);
        }
    }

    /// Close every connection.
    fn close_all(&mut self) {
        for (_, conn) in self.0.drain() {
            close_backend(&conn);
        }
    }
}

impl Drop for BackendConns {
    fn drop(&mut self) {
        if self.0.is_empty() {
            return;
        }
        let tokens = self.0.drain().map(|(_, conn)| conn.conn().token());
        // `try_with`: the thread may be exiting, when nothing is left to close.
        let _ = ORPHANED.try_with(|orphaned| orphaned.borrow_mut().extend(tokens));
    }
}

/// A new backend connection not yet in a [`BackendConns`]: dropped before
/// [`disarm`](Self::disarm), it hands the connection to [`ORPHANED`], for the
/// worker's `on_tick` to close, as [`BackendConns`] does when dropped.
///
/// A close from `on_tick` after the task closed the connection itself does
/// nothing: `DriverCtx::close` returns for a connection already closing, and
/// for a slot released and reused meanwhile, whose generation differs.
struct CloseIfDropped(Option<ConnToken>);

impl CloseIfDropped {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for CloseIfDropped {
    fn drop(&mut self) {
        if let Some(token) = self.0.take() {
            // `try_with`: the thread may be exiting.
            let _ = ORPHANED.try_with(|orphaned| orphaned.borrow_mut().push(token));
        }
    }
}

/// A connect in flight, whose connection is closed if this is dropped before
/// the connect resolves.
///
/// When ringline drops a client's task, because the client disconnected while
/// it waited on a connect, its driver state is not installed, and
/// `ConnectFuture::drop` then returns without clearing the waiter flag that
/// tells ringline to close a connect nobody waits for (ringline 0.6.12). The
/// connection would then complete and stay open until the node closed it.
/// Dropping this while the connect is pending hands the `ConnectFuture` to
/// [`ORPHANED_CONNECTS`], and the worker's `on_tick` polls it until it
/// resolves, and closes the connection it yields.
struct PendingConnect(Option<ringline::ConnectFuture>);

impl Future for PendingConnect {
    type Output = std::io::Result<ConnCtx>;

    fn poll(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let connecting = self.0.as_mut().expect("polled after it resolved");
        let out = std::task::ready!(Pin::new(connecting).poll(cx));
        self.0 = None;
        std::task::Poll::Ready(out)
    }
}

impl Drop for PendingConnect {
    fn drop(&mut self) {
        if let Some(connecting) = self.0.take() {
            // `try_with`: the thread may be exiting.
            let _ = ORPHANED_CONNECTS.try_with(|c| c.borrow_mut().push(connecting));
        }
    }
}

thread_local! {
    /// Connects of client tasks dropped on this worker, polled by `on_tick`
    /// until they resolve.
    static ORPHANED_CONNECTS: RefCell<Vec<ringline::ConnectFuture>> =
        const { RefCell::new(Vec::new()) };
}

/// Poll the connects of client tasks dropped on this worker, and close each
/// connection one of them yields. A connect still pending is kept for the
/// next tick: the poll registers it as waited for, so ringline keeps its
/// result for the next poll. One that fails, or times out, is dropped.
fn finish_orphaned_connects(ctx: &mut DriverCtx<'_>) {
    let pending = ORPHANED_CONNECTS.with(|c| std::mem::take(&mut *c.borrow_mut()));
    if pending.is_empty() {
        return;
    }
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    let mut still = Vec::new();
    for mut connecting in pending {
        match Pin::new(&mut connecting).poll(&mut cx) {
            std::task::Poll::Ready(Ok(conn)) => ctx.close(conn.token()),
            std::task::Poll::Ready(Err(_)) => {}
            std::task::Poll::Pending => still.push(connecting),
        }
    }
    ORPHANED_CONNECTS.with(|c| c.borrow_mut().extend(still));
}

/// Close a backend connection. Does nothing if it is closed already, or if
/// ringline has released it and its slot holds another connection:
/// `ConnCtx::close` checks the generation (ringline 0.6.10 and later).
fn close_backend(conn: &Client) {
    conn.conn().close();
}

/// Close the backend connections of client tasks dropped on this worker.
fn close_orphaned(ctx: &mut DriverCtx<'_>) {
    let tokens = ORPHANED.with(|orphaned| std::mem::take(&mut *orphaned.borrow_mut()));
    for token in tokens {
        // Checks the generation, so a connection released meanwhile is left.
        ctx.close(token);
    }
}

/// Connect to node `idx`, with TLS if configured. A `timeout_ms` of 0 sets no
/// timeout.
async fn connect(backends: &Backends, idx: usize, timeout_ms: u64) -> std::io::Result<Client> {
    let addr = backends.nodes[idx];
    let connecting = match (backends.tls_server_name.as_deref(), timeout_ms > 0) {
        (Some(sni), true) => ringline::connect_tls_with_timeout(addr, sni, timeout_ms),
        (Some(sni), false) => ringline::connect_tls(addr, sni),
        (None, true) => ringline::connect_with_timeout(addr, timeout_ms),
        (None, false) => ringline::connect(addr),
    }?;
    let conn = PendingConnect(Some(connecting)).await?;
    debug!(backend_index = conn.index(), backend_addr = %addr, "Backend connected");
    Ok(Client::new(conn))
}

/// Authenticate a new backend connection if credentials are configured.
async fn authenticate(
    backend: &mut Client,
    backends: &Backends,
) -> Result<(), ringline_redis::Error> {
    match (backends.username.as_deref(), backends.password.as_deref()) {
        (Some(user), Some(password)) => backend.auth_username(user, password).await,
        (None, Some(password)) => backend.auth(password).await,
        (_, None) => Ok(()),
    }
}

/// Send `PTTL key` to node `idx` over a new connection, and close it.
async fn probe_pttl(backends: &Backends, idx: usize, key: &[u8]) -> Outcome {
    let timeout = pttl::PROBE_TIMEOUT;
    let mut backend = match connect(backends, idx, timeout.as_millis() as u64).await {
        Ok(backend) => backend,
        Err(e) => return Outcome::Failed(e.to_string()),
    };
    let conn = backend.conn();
    let reply = ringline::try_timeout(timeout, async {
        authenticate(&mut backend, backends).await?;
        backend.cmd(&pttl_request(key)).await
    });
    let reply = match reply {
        Ok(reply) => Ok(reply.await),
        Err(no_timer) => Err(no_timer),
    };
    if conn.is_alive() {
        conn.close();
    }
    let reply = match reply {
        Ok(reply) => reply,
        Err(no_timer) => return Outcome::Failed(no_timer.to_string()),
    };
    match reply {
        Ok(Ok(Value::Integer(_))) => Outcome::Answers,
        Ok(Ok(other)) => Outcome::DoesNotAnswer(format!("{other:?}")),
        Ok(Err(ringline_redis::Error::Redis(msg))) if pttl::is_unknown_command(&msg) => {
            Outcome::DoesNotAnswer(msg)
        }
        Ok(Err(e)) => Outcome::Failed(e.to_string()),
        Err(_elapsed) => Outcome::Failed("timed out".into()),
    }
}

/// Result of processing a single command.
enum CommandResult {
    /// Response was sent directly (PING, cache hit).
    Responded,
    /// Command was forwarded to backend and response sent to client.
    ForwardedAndResponded,
    /// The connection closed after the command was sent; the client has not
    /// been answered.
    BackendDisconnected,
    /// The client was answered with an error that left the connection
    /// unusable, such as a reply that could not be parsed.
    ConnectionBroken,
    /// The connection refused the command, because it had closed; the backend
    /// never received it, and the client has not been answered.
    NotSent,
    /// The connection closed during a GET pipelined with `PTTL`; the client
    /// has not been answered, and the GET is to be sent alone over a new
    /// connection.
    RetryGet,
}

/// The backend node a command is sent to.
#[derive(Clone, Copy)]
struct Node<'a> {
    backends: &'a Arc<Backends>,
    idx: usize,
}

impl Node<'_> {
    fn answers_pttl(&self) -> bool {
        self.backends.pttl.answers(self.idx)
    }

    fn record(&self, outcome: Outcome) {
        self.backends.pttl.record(self.idx, outcome);
    }

    /// Probe the node with `PTTL key` in a task of its own, unless a probe is
    /// running or not yet due.
    fn probe_if_due(&self, key: &[u8]) {
        if !self.backends.pttl.claim_probe(self.idx) {
            return;
        }
        let backends = Arc::clone(self.backends);
        let idx = self.idx;
        let key = key.to_vec();
        let task = ringline::spawn(async move {
            let outcome = probe_pttl(&backends, idx, &key).await;
            backends.pttl.record(idx, outcome);
        });
        if let Err(e) = task {
            self.record(Outcome::Failed(e.to_string()));
        }
    }
}

/// Deletes a key from the local cache when dropped: at the end of a write, or
/// when the task is dropped because its client disconnected.
struct DeleteOnDrop<'a> {
    cache: &'a SharedCache,
    key: &'a [u8],
}

impl Drop for DeleteOnDrop<'_> {
    fn drop(&mut self) {
        self.cache.delete(self.key);
    }
}

/// Empties the local cache when dropped: at the end of a flush, or when the
/// task is dropped because its client disconnected.
struct ClearOnDrop<'a> {
    cache: &'a SharedCache,
}

impl Drop for ClearOnDrop<'_> {
    fn drop(&mut self) {
        self.cache.clear();
    }
}

/// Process a single parsed command.
async fn process_command(
    cmd: &Command<'_>,
    client: &Downstream,
    backend: &mut Client,
    node: Node<'_>,
    cache: &SharedCache,
) -> CommandResult {
    match cmd {
        // ── PING: answered in handle_client, without a backend ─────
        Command::Ping => {
            client.send(Value::PONG);
            CommandResult::Responded
        }

        // ── GET: the local cache was checked before routing ─────────
        Command::Get { key } => {
            if !cache.is_enabled() {
                return send_get_result(client, backend.get(*key).await);
            }
            if node.answers_pttl() {
                return get_with_pttl(client, backend, node, cache, key).await;
            }
            let result = backend.get(*key).await;
            if matches!(result, Ok(Some(_))) {
                node.probe_if_due(key);
            }
            send_get_result(client, result)
        }

        // ── SET: forward to backend, invalidate cache ───────────────
        Command::Set {
            key,
            value,
            ex,
            px,
            nx,
            xx,
        } => {
            let ex = ex.map(|secs| secs.to_string());
            let px = px.map(|ms| ms.to_string());
            let req = set_request(key, value, ex.as_deref(), px.as_deref(), *nx, *xx);
            // The local cache only holds values read from the backend, so a
            // SET, stored or not, removes the key and never writes it. It is
            // removed before the send, because the backend may apply the SET
            // and never reply, and again afterwards, because a GET on another
            // connection may have cached the old value meanwhile. Each removal
            // also keeps a GET sent before it, on any connection or worker,
            // from storing the value it read: see `SharedCache::store`.
            cache.delete(key);
            let delete_again = DeleteOnDrop { cache, key };
            let result = forward(backend, &req).await;
            drop(delete_again);
            send_result(client, result)
        }

        // ── DEL: forward to backend, invalidate cache ───────────────
        // DEL, INCR, DECR, INCRBY, DECRBY and APPEND change or remove a
        // string value a GET may have cached, so each removes the key as a
        // SET does: before the send, and again after the reply.
        Command::Del { key } => {
            cache.delete(key);
            let delete_again = DeleteOnDrop { cache, key };
            let result = backend.del(*key).await.map(|n| Value::Integer(n as i64));
            drop(delete_again);
            send_result(client, result)
        }

        // ── INCR/DECR/INCRBY/DECRBY ────────────────────────────────
        Command::Incr { key } => {
            cache.delete(key);
            let delete_again = DeleteOnDrop { cache, key };
            let result = backend.incr(*key).await.map(Value::Integer);
            drop(delete_again);
            send_result(client, result)
        }
        Command::Decr { key } => {
            cache.delete(key);
            let delete_again = DeleteOnDrop { cache, key };
            let result = backend.decr(*key).await.map(Value::Integer);
            drop(delete_again);
            send_result(client, result)
        }
        Command::IncrBy { key, delta } => {
            cache.delete(key);
            let delete_again = DeleteOnDrop { cache, key };
            let result = backend.incrby(*key, *delta).await.map(Value::Integer);
            drop(delete_again);
            send_result(client, result)
        }
        Command::DecrBy { key, delta } => {
            cache.delete(key);
            let delete_again = DeleteOnDrop { cache, key };
            let result = backend.decrby(*key, *delta).await.map(Value::Integer);
            drop(delete_again);
            send_result(client, result)
        }
        Command::Append { key, value } => {
            cache.delete(key);
            let delete_again = DeleteOnDrop { cache, key };
            let req = key_request(b"APPEND", key, [*value]);
            let result = forward(backend, &req).await;
            drop(delete_again);
            send_result(client, result)
        }

        // ── Hash commands ───────────────────────────────────────────
        Command::HGet { key, field } => {
            let result = backend.hget(*key, *field).await.map(|v| match v {
                Some(data) => Value::BulkString(data),
                None => Value::Null,
            });
            send_result(client, result)
        }
        Command::HSet { key, .. } => {
            cache.delete(key);
            // Sent as a raw command, so that several fields go in one round
            // trip and a long value in pieces.
            let result = forward_raw_value(backend, cmd).await;
            send_result(client, result)
        }
        Command::HGetAll { key } => {
            let result = backend.hgetall(*key).await.map(|pairs| {
                let mut arr = Vec::with_capacity(pairs.len() * 2);
                for (f, v) in pairs {
                    arr.push(Value::BulkString(f));
                    arr.push(Value::BulkString(v));
                }
                Value::Array(arr)
            });
            send_result(client, result)
        }
        Command::HMGet { key, fields } => {
            let field_slices: Vec<&[u8]> = fields.to_vec();
            let result = backend.hmget(*key, &field_slices).await.map(|values| {
                let arr: Vec<Value> = values
                    .into_iter()
                    .map(|v| match v {
                        Some(data) => Value::BulkString(data),
                        None => Value::Null,
                    })
                    .collect();
                Value::Array(arr)
            });
            send_result(client, result)
        }
        Command::HDel { key, fields } => {
            cache.delete(key);
            let field_slices: Vec<&[u8]> = fields.to_vec();
            let result = backend.hdel(*key, &field_slices).await.map(Value::Integer);
            send_result(client, result)
        }
        Command::HExists { key, field } => {
            let result = backend
                .hexists(*key, *field)
                .await
                .map(|exists| Value::Integer(if exists { 1 } else { 0 }));
            send_result(client, result)
        }
        Command::HLen { key } => {
            let result = backend.hlen(*key).await.map(Value::Integer);
            send_result(client, result)
        }
        Command::HKeys { key } => {
            let result = backend
                .hkeys(*key)
                .await
                .map(|keys| Value::Array(keys.into_iter().map(Value::BulkString).collect()));
            send_result(client, result)
        }
        Command::HVals { key } => {
            let result = backend
                .hvals(*key)
                .await
                .map(|vals| Value::Array(vals.into_iter().map(Value::BulkString).collect()));
            send_result(client, result)
        }
        Command::HSetNx { key, field, value } => {
            cache.delete(key);
            let req = key_request(b"HSETNX", key, [*field, *value]);
            let result = forward(backend, &req).await;
            send_result(client, result)
        }
        Command::HIncrBy { key, field, delta } => {
            cache.delete(key);
            let result = backend
                .hincrby(*key, *field, *delta)
                .await
                .map(Value::Integer);
            send_result(client, result)
        }

        // ── List commands ───────────────────────────────────────────
        Command::LPush { key, values } => {
            cache.delete(key);
            let req = key_request(b"LPUSH", key, values.iter().copied());
            let result = forward(backend, &req).await;
            send_result(client, result)
        }
        Command::RPush { key, values } => {
            cache.delete(key);
            let req = key_request(b"RPUSH", key, values.iter().copied());
            let result = forward(backend, &req).await;
            send_result(client, result)
        }
        // LPOP, RPOP and SPOP answer a bulk string without a count and an
        // array with one, so a count is forwarded and its reply passed
        // through.
        Command::LPop { key, count } => {
            cache.delete(key);
            let result = match count {
                Some(n) => {
                    let n = n.to_string();
                    backend.cmd(&count_request(b"LPOP", key, &n)).await
                }
                None => backend.lpop(*key).await.map(|v| match v {
                    Some(data) => Value::BulkString(data),
                    None => Value::Null,
                }),
            };
            send_result(client, result)
        }
        Command::RPop { key, count } => {
            cache.delete(key);
            let result = match count {
                Some(n) => {
                    let n = n.to_string();
                    backend.cmd(&count_request(b"RPOP", key, &n)).await
                }
                None => backend.rpop(*key).await.map(|v| match v {
                    Some(data) => Value::BulkString(data),
                    None => Value::Null,
                }),
            };
            send_result(client, result)
        }
        Command::LLen { key } => {
            let result = backend.llen(*key).await.map(Value::Integer);
            send_result(client, result)
        }
        Command::LIndex { key, index } => {
            let result = backend.lindex(*key, *index).await.map(|v| match v {
                Some(data) => Value::BulkString(data),
                None => Value::Null,
            });
            send_result(client, result)
        }
        Command::LRange { key, start, stop } => {
            let result = backend
                .lrange(*key, *start, *stop)
                .await
                .map(|items| Value::Array(items.into_iter().map(Value::BulkString).collect()));
            send_result(client, result)
        }
        Command::LTrim { key, start, stop } => {
            cache.delete(key);
            let result = backend
                .ltrim(*key, *start, *stop)
                .await
                .map(|()| Value::SimpleString(Bytes::from_static(b"OK")));
            send_result(client, result)
        }
        Command::LSet { key, index, value } => {
            cache.delete(key);
            let index = index.to_string();
            let req = key_request(b"LSET", key, [index.as_bytes(), *value]);
            let result = forward(backend, &req).await;
            send_result(client, result)
        }
        Command::LPushX { key, values } => {
            cache.delete(key);
            let req = key_request(b"LPUSHX", key, values.iter().copied());
            let result = forward(backend, &req).await;
            send_result(client, result)
        }
        Command::RPushX { key, values } => {
            cache.delete(key);
            let req = key_request(b"RPUSHX", key, values.iter().copied());
            let result = forward(backend, &req).await;
            send_result(client, result)
        }

        // ── Set commands ────────────────────────────────────────────
        Command::SAdd { key, members } => {
            cache.delete(key);
            let req = key_request(b"SADD", key, members.iter().copied());
            let result = forward(backend, &req).await;
            send_result(client, result)
        }
        Command::SRem { key, members } => {
            cache.delete(key);
            let req = key_request(b"SREM", key, members.iter().copied());
            let result = forward(backend, &req).await;
            send_result(client, result)
        }
        Command::SMembers { key } => {
            let result = backend
                .smembers(*key)
                .await
                .map(|members| Value::Array(members.into_iter().map(Value::BulkString).collect()));
            send_result(client, result)
        }
        Command::SCard { key } => {
            let result = backend.scard(*key).await.map(Value::Integer);
            send_result(client, result)
        }
        Command::SIsMember { key, member } => {
            let result = backend
                .sismember(*key, *member)
                .await
                .map(|exists| Value::Integer(if exists { 1 } else { 0 }));
            send_result(client, result)
        }
        Command::SMisMember { key, members } => {
            let mem_slices: Vec<&[u8]> = members.to_vec();
            let result = backend.smismember(*key, &mem_slices).await.map(|bools| {
                Value::Array(
                    bools
                        .into_iter()
                        .map(|b| Value::Integer(if b { 1 } else { 0 }))
                        .collect(),
                )
            });
            send_result(client, result)
        }
        Command::SPop { key, count } => {
            cache.delete(key);
            let result = match count {
                Some(n) => {
                    let n = n.to_string();
                    backend.cmd(&count_request(b"SPOP", key, &n)).await
                }
                None => backend.spop(*key).await.map(|v| match v {
                    Some(data) => Value::BulkString(data),
                    None => Value::Null,
                }),
            };
            send_result(client, result)
        }
        // SRANDMEMBER answers a bulk string without a count and an array with
        // one, so it is forwarded as the client sent it and its reply passed
        // through.
        Command::SRandMember { key, count } => {
            let result = match count {
                Some(n) => {
                    let n = n.to_string();
                    backend.cmd(&count_request(b"SRANDMEMBER", key, &n)).await
                }
                None => {
                    backend
                        .cmd(&resp_proto::Request::cmd(b"SRANDMEMBER").arg(key))
                        .await
                }
            };
            send_result(client, result)
        }

        // ── Key commands ────────────────────────────────────────────
        Command::Type { key } => {
            let result = backend
                .key_type(*key)
                .await
                .map(|t| Value::SimpleString(Bytes::from(t)));
            send_result(client, result)
        }

        // ── Server commands ─────────────────────────────────────────
        // With one node, a flush comes here; with several, it goes to each
        // through `run_on_every_node`. The local cache is emptied whole:
        // before the send, because the backend may apply the flush and never
        // reply, and again after the reply, because a GET on another
        // connection may have cached a flushed value meanwhile.
        Command::FlushDb => {
            cache.clear();
            let clear_again = ClearOnDrop { cache };
            let result = backend
                .flushdb()
                .await
                .map(|()| Value::SimpleString(Bytes::from_static(b"OK")));
            drop(clear_again);
            send_result(client, result)
        }
        Command::FlushAll => {
            cache.clear();
            let clear_again = ClearOnDrop { cache };
            let result = backend
                .flushall()
                .await
                .map(|()| Value::SimpleString(Bytes::from_static(b"OK")));
            drop(clear_again);
            send_result(client, result)
        }

        // ── Config ──────────────────────────────────────────────────
        Command::Config { .. } | Command::Cluster { .. } => {
            // Forward raw for complex admin commands.
            let result = forward_raw_value(backend, cmd).await;
            send_result(client, result)
        }

        // ── Unsupported commands ────────────────────────────────────
        _ => {
            send_error(client, "unsupported command");
            CommandResult::Responded
        }
    }
}

// ── Response helpers ────────────────────────────────────────────────────

/// Send a RESP bulk string to the client connection.
///
/// Written straight into the replies kept to be sent, with one copy of
/// `data`.
fn send_bulk_string(client: &Downstream, data: &[u8]) {
    let mut header = BytesMut::with_capacity(24);
    header.extend_from_slice(b"$");
    write_usize(&mut header, data.len());
    header.extend_from_slice(b"\r\n");
    client.send_parts(&[&header, data, b"\r\n"]);
}

/// Encode a `resp_proto::Value` into RESP wire format and send to the client.
fn send_value(client: &Downstream, value: &Value) {
    client.send_encoded(value.encoded_len(), |buf| {
        value.encode(buf);
    });
}

/// Send an error response to the client.
fn send_error(client: &Downstream, msg: &str) {
    client.send_parts(&[b"-ERR ", msg.as_bytes(), b"\r\n"]);
}

/// Convert a typed client result to a wire response and send to the client.
fn send_result(client: &Downstream, result: Result<Value, ringline_redis::Error>) -> CommandResult {
    match result {
        Ok(value) => {
            send_value(client, &value);
            CommandResult::ForwardedAndResponded
        }
        Err(ringline_redis::Error::ConnectionClosed) => CommandResult::BackendDisconnected,
        // On the paths the proxy uses, an I/O error comes only from the send,
        // which refuses the command before any of it is queued.
        Err(ringline_redis::Error::Io(_)) => CommandResult::NotSent,
        Err(e) => {
            send_error(client, &e.to_string());
            if leaves_connection_usable(&e) {
                CommandResult::ForwardedAndResponded
            } else {
                CommandResult::ConnectionBroken
            }
        }
    }
}

/// Whether the connection can carry another command after `e`: a reply the
/// backend sent as a RESP error, or a well-formed reply of the wrong type,
/// leaves the stream in step. Anything else, such as a reply that could not be
/// parsed, does not.
fn leaves_connection_usable(e: &ringline_redis::Error) -> bool {
    matches!(
        e,
        ringline_redis::Error::Redis(_) | ringline_redis::Error::UnexpectedResponse
    )
}

/// Answer the client with the result of a plain GET.
fn send_get_result(
    client: &Downstream,
    result: Result<Option<Bytes>, ringline_redis::Error>,
) -> CommandResult {
    match result {
        Ok(Some(value)) => {
            send_bulk_string(client, &value);
            CommandResult::ForwardedAndResponded
        }
        Ok(None) => {
            client.send(Value::NULL_BULK);
            CommandResult::ForwardedAndResponded
        }
        Err(e) => send_result(client, Err(e)),
    }
}

/// GET from a node that answers `PTTL`: GET and `PTTL` pipelined. The PTTL is
/// read right after the GET on the same connection, so unless another write
/// lands between the two it is the expiry of the value the GET returned.
async fn get_with_pttl(
    client: &Downstream,
    backend: &mut Client,
    node: Node<'_>,
    cache: &SharedCache,
    key: &[u8],
) -> CommandResult {
    // Read before the send: a write of the key answered after this keeps
    // the value from the local cache, see `SharedCache::store`.
    let stamp = cache.stamp(key);
    let sent = Instant::now();
    let result = backend
        .pipeline()
        .get(key)
        .cmd(&pttl_request(key))
        .execute()
        .await;
    match result.as_deref() {
        Ok([Value::BulkString(value), Value::Integer(ms)]) => {
            if let Some(ttl) = local_ttl(*ms, sent.elapsed(), cache.default_ttl())
                && let Some(stamp) = stamp
            {
                cache.store(key, value, ttl, stamp);
            }
            send_bulk_string(client, value);
            CommandResult::ForwardedAndResponded
        }
        Ok([Value::Null, _]) => {
            client.send(Value::NULL_BULK);
            CommandResult::ForwardedAndResponded
        }
        Ok([Value::BulkString(value), other]) => {
            node.record(Outcome::DoesNotAnswer(format!("{other:?}")));
            send_bulk_string(client, value);
            CommandResult::ForwardedAndResponded
        }
        Ok(_) => send_result(client, Err(ringline_redis::Error::UnexpectedResponse)),
        Err(ringline_redis::Error::Redis(msg)) => {
            // The pipeline reports one error for either command. Send the GET
            // alone: an error of its own, such as WRONGTYPE, comes back from
            // that, and a value means PTTL was the one refused.
            let msg = msg.clone();
            let get = backend.get(key).await;
            if get.is_ok() && pttl::is_unknown_command(&msg) {
                node.record(Outcome::DoesNotAnswer(msg));
            }
            send_get_result(client, get)
        }
        Err(ringline_redis::Error::ConnectionClosed) => {
            node.backends.pttl.pipeline_closed(node.idx);
            CommandResult::RetryGet
        }
        Err(_) => send_result(client, result.map(|_| Value::Null)),
    }
}

/// `PTTL key`: the milliseconds until `key` expires, -1 if it has no expiry,
/// -2 if it does not exist.
fn pttl_request(key: &[u8]) -> resp_proto::Request<'_> {
    resp_proto::Request::cmd(b"PTTL").arg(key)
}

/// How long the local cache may keep a value read from the backend, or `None`
/// if it must not keep it.
///
/// `pttl` is the backend's `PTTL` reply for the key, read after the value, and
/// `elapsed` the time since the request was sent. The backend measured `pttl`
/// after the request was sent, so the value expires no earlier than `pttl -
/// elapsed` from now. The local cache drops the fraction of a second from a
/// TTL, so a TTL under one second would be expired on arrival and is not
/// stored.
fn local_ttl(pttl: i64, elapsed: Duration, default: Duration) -> Option<Duration> {
    let ttl = match pttl {
        -1 => default,
        ms if ms >= 0 => Duration::from_millis(ms as u64)
            .checked_sub(elapsed)?
            .min(default),
        // -2: the key was deleted or expired after the GET.
        _ => return None,
    };
    (ttl >= Duration::from_secs(1)).then_some(ttl)
}

/// The SET sent to the backend for a client's SET: every option the client
/// gave, in the order EX, PX, NX, XX. The backend answers the combinations it
/// does not accept, such as EX with PX or NX with XX, with an error, as it
/// would for the client.
fn set_request<'a>(
    key: &'a [u8],
    value: &'a [u8],
    ex: Option<&'a str>,
    px: Option<&'a str>,
    nx: bool,
    xx: bool,
) -> resp_proto::Request<'a> {
    let mut req = resp_proto::Request::cmd(b"SET").arg(key).arg(value);
    if let Some(secs) = ex {
        req = req.arg(b"EX").arg(secs.as_bytes());
    }
    if let Some(ms) = px {
        req = req.arg(b"PX").arg(ms.as_bytes());
    }
    if nx {
        req = req.arg(b"NX");
    }
    if xx {
        req = req.arg(b"XX");
    }
    req
}

/// `NAME key args...`, for a write whose arguments, values or members, may
/// be long: it is sent with [`forward`], which sends a long command in pieces.
fn key_request<'a>(
    name: &'static [u8],
    key: &'a [u8],
    args: impl IntoIterator<Item = &'a [u8]>,
) -> resp_proto::Request<'a> {
    let mut req = resp_proto::Request::cmd(name).arg(key);
    for arg in args {
        req = req.arg(arg);
    }
    req
}

/// `NAME key count`: an LPOP, RPOP, SPOP or SRANDMEMBER with the count the
/// client gave.
fn count_request<'a>(
    name: &'static [u8],
    key: &'a [u8],
    count: &'a str,
) -> resp_proto::Request<'a> {
    resp_proto::Request::cmd(name)
        .arg(key)
        .arg(count.as_bytes())
}

/// Forward a command to the backend using raw `cmd()` and return the raw Value.
/// Used for commands with complex flags not covered by typed methods.
async fn forward_raw_value(
    backend: &mut Client,
    cmd: &Command<'_>,
) -> Result<Value, ringline_redis::Error> {
    forward(backend, &build_request(cmd)).await
}

/// Send `req` to the backend and read its reply, as [`Client::cmd`] does,
/// whatever its length.
///
/// `Client::cmd` hands the whole command to ringline in one send, which the
/// worker's send pool must hold at once: one longer than the pool (16 MB by
/// default) is refused, and one nearly as long takes the pool from every other
/// connection of the worker until it has been sent. A command longer than
/// [`SEND_PIECE`] is sent here instead, a piece at a time, each once the one
/// before it has been taken by the socket, as the replies to a client are (see
/// [`Downstream`]); it holds at most a piece of the pool.
///
/// The errors are those `Client::cmd` returns: `Io` if nothing of the command
/// was sent, so that it may be sent again over another connection, and
/// `ConnectionClosed` if part of it may have been, with the connection closed,
/// since the backend would read what is sent next as the rest of it. If the
/// backend had answered with an error before the send failed, such as for a
/// value over its limit, the error is that one.
async fn forward(
    backend: &mut Client,
    req: &resp_proto::Request<'_>,
) -> Result<Value, ringline_redis::Error> {
    if req.encoded_len() <= SEND_PIECE {
        return backend.cmd(req).await;
    }
    let mut encoded = vec![0u8; req.encoded_len()];
    req.encode(&mut encoded);
    let conn = backend.conn();
    // Dropped before the last piece, as at a timeout, this closes the
    // connection: the backend holds part of a command, so no late reply can
    // come, and [`abandon`] would wait for one.
    let mut unfinished = Some(CloseIfDropped(Some(conn.token())));
    let last = encoded.len().div_ceil(SEND_PIECE) - 1;
    for (i, piece) in encoded.chunks(SEND_PIECE).enumerate() {
        if i == last
            && let Some(guard) = unfinished.take()
        {
            guard.disarm();
        }
        let sent = match send_piece(conn, piece).await {
            Ok(sending) => sending.await,
            Err(e) if i == 0 => return Err(ringline_redis::Error::Io(e)),
            Err(e) => Err(e),
        };
        if sent.is_err() {
            if conn.is_alive() {
                conn.close();
            }
            // What the backend sent before it closed can still be read.
            return match read_backend_reply(conn).await {
                Err(e @ ringline_redis::Error::Redis(_)) => Err(e),
                _ => Err(ringline_redis::Error::ConnectionClosed),
            };
        }
    }
    drop(encoded);
    read_backend_reply(conn).await
}

/// Read one reply from the backend on `conn`, as `Client::cmd` reads it after
/// its send: a RESP error is `Error::Redis`, and a reply that cannot be parsed
/// closes the connection, whose stream is then out of step.
async fn read_backend_reply(conn: ConnCtx) -> Result<Value, ringline_redis::Error> {
    // The limits `ringline_redis` reads replies with: the backend is trusted
    // on the length of a value.
    const MAX_COLLECTION: usize = 1 << 20;
    let options = resp_proto::ParseOptions::new()
        .max_bulk_string_len(usize::MAX)
        .max_collection_elements(MAX_COLLECTION)
        .max_total_items(MAX_COLLECTION);
    let mut result = None;
    let n = conn
        .with_bytes(|bytes| {
            let len = bytes.len();
            match Value::parse_bytes_with_options(bytes, &options) {
                Ok((value, consumed)) => {
                    result = Some(Ok(value));
                    ringline::ParseResult::Consumed(consumed)
                }
                Err(e) if e.is_incomplete() => ringline::ParseResult::Consumed(0),
                Err(e) => {
                    result = Some(Err(ringline_redis::Error::Protocol(e)));
                    ringline::ParseResult::Consumed(len)
                }
            }
        })
        .await;
    if n == 0 {
        return result.unwrap_or(Err(ringline_redis::Error::ConnectionClosed));
    }
    match result {
        Some(Ok(Value::Error(msg))) => Err(ringline_redis::Error::Redis(
            String::from_utf8_lossy(&msg).into_owned(),
        )),
        Some(Ok(value)) => Ok(value),
        Some(Err(e)) => {
            conn.close();
            Err(e)
        }
        None => Err(ringline_redis::Error::ConnectionClosed),
    }
}

/// Build a `resp_proto::Request` from a parsed `Command`.
fn build_request<'a>(cmd: &Command<'a>) -> resp_proto::Request<'a> {
    match cmd {
        Command::Get { key } => resp_proto::Request::get(key),
        Command::Set { .. } => unreachable!("SET is sent with set_request"),
        Command::Del { key } => resp_proto::Request::del(key),
        Command::Config { subcommand, args } => {
            let mut req = resp_proto::Request::cmd(b"CONFIG").arg(subcommand);
            for arg in args {
                req = req.arg(arg);
            }
            req
        }
        Command::FlushAll => resp_proto::Request::cmd(b"FLUSHALL"),
        Command::FlushDb => resp_proto::Request::cmd(b"FLUSHDB"),
        Command::Cluster { subcommand, args } => {
            let mut req = resp_proto::Request::cmd(b"CLUSTER").arg(subcommand);
            for arg in args {
                req = req.arg(arg);
            }
            req
        }
        // Multi-field HSET
        Command::HSet { key, fields } => {
            let mut req = resp_proto::Request::cmd(b"HSET").arg(key);
            for (field, value) in fields {
                req = req.arg(field).arg(value);
            }
            req
        }
        // Multi-value LPUSHX and RPUSHX
        Command::LPushX { key, values } => {
            let mut req = resp_proto::Request::cmd(b"LPUSHX").arg(key);
            for value in values {
                req = req.arg(value);
            }
            req
        }
        Command::RPushX { key, values } => {
            let mut req = resp_proto::Request::cmd(b"RPUSHX").arg(key);
            for value in values {
                req = req.arg(value);
            }
            req
        }
        _ => resp_proto::Request::cmd(b"PING"),
    }
}

#[inline]
fn write_usize(buf: &mut BytesMut, mut n: usize) {
    if n == 0 {
        buf.extend_from_slice(b"0");
        return;
    }
    let mut digits = [0u8; 20];
    let mut i = 20;
    while n > 0 {
        i -= 1;
        digits[i] = b'0' + (n % 10) as u8;
        n /= 10;
    }
    buf.extend_from_slice(&digits[i..]);
}

// ── Public API ──────────────────────────────────────────────────────────

/// Run the proxy in async mode with the given configuration.
pub fn run_async(
    config: &Config,
    shutdown: Arc<AtomicBool>,
) -> Result<(), Box<dyn std::error::Error>> {
    run_async_tuned(config, shutdown, Tuning::default())
}

/// [`run_async`] with `timer_slots` timer slots per worker instead of one per
/// connection slot, so that tests can run the pool out. Not for production.
#[doc(hidden)]
pub fn run_async_with_timer_slots(
    config: &Config,
    shutdown: Arc<AtomicBool>,
    timer_slots: u32,
) -> Result<(), Box<dyn std::error::Error>> {
    run_async_tuned(
        config,
        shutdown,
        Tuning {
            timer_slots,
            ..Tuning::default()
        },
    )
}

/// Limits of the proxy's workers that tests set lower than the defaults, so
/// that they can reach them. Not for production.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct Tuning {
    /// Timer slots per worker: [`TIMER_SLOTS`] by default.
    pub timer_slots: u32,
    /// The longest incomplete request: [`MAX_REQUEST`] by default.
    pub max_request: usize,
    /// Each worker's send pool, as slots and the bytes of each, or `None`
    /// for ringline's default (1024 slots of 16 KB).
    pub send_pool: Option<(u16, u32)>,
}

impl Default for Tuning {
    fn default() -> Self {
        Tuning {
            timer_slots: TIMER_SLOTS,
            max_request: MAX_REQUEST,
            send_pool: None,
        }
    }
}

/// [`run_async`] with the limits in `tuning`. Not for production.
#[doc(hidden)]
pub fn run_async_tuned(
    config: &Config,
    shutdown: Arc<AtomicBool>,
    tuning: Tuning,
) -> Result<(), Box<dyn std::error::Error>> {
    assert!(tuning.max_request > 0, "max_request must be positive");
    let num_workers = config.threads();
    let cpu_affinity = config.cpu_affinity();
    let listen_addr = config.proxy.listen;

    info!(
        workers = num_workers,
        listen = %listen_addr,
        backend = ?config.backend.nodes,
        mode = "async",
        "Starting async proxy"
    );

    // Create shared cache.
    let cache = Arc::new(SharedCache::new(&config.cache));
    if cache.is_enabled() {
        info!(
            heap_size = config.cache.heap_size,
            segment_size = config.cache.segment_size,
            ttl_ms = config.cache.ttl_ms,
            eviction = ?config.cache.eviction,
            "Shared cache enabled"
        );
    }

    let pttl = Arc::new(PttlSupport::new(&config.backend.nodes));

    // Set up config channel.
    let (config_tx, config_rx) = crossbeam_channel::bounded::<AsyncProxyWorkerConfig>(num_workers);
    for worker_id in 0..num_workers {
        let cpu_id = cpu_affinity
            .as_ref()
            .map(|cpus| cpus[worker_id % cpus.len()]);

        config_tx
            .send(AsyncProxyWorkerConfig {
                worker_id,
                config: config.clone(),
                cache: Arc::clone(&cache),
                pttl: Arc::clone(&pttl),
                shutdown: Arc::clone(&shutdown),
                cpu_id,
                max_request: tuning.max_request,
            })
            .expect("failed to queue worker config");
    }
    init_config_channel(config_rx);

    // Build ringline config.
    let mut krio_config = ringline::ConfigBuilder::new()
        .recv_buffer(
            config.uring.buffer_count.next_power_of_two(),
            config.uring.buffer_size as u32,
        )
        .workers(num_workers)
        .pin_to_core(false) // We pin in create_for_worker.
        .core_offset(0)
        .sq_entries(config.uring.sq_depth)
        .tcp_nodelay(true)
        .max_connections(MAX_CONNECTIONS)
        .timer_slots(tuning.timer_slots)
        .standalone_task_capacity(task_slots(config.backend.nodes.len()))
        // No blocking pool: the proxy never calls `spawn_blocking`, and
        // ringline runs the pool's threads at `SCHED_IDLE`. On a machine
        // with no idle CPU such a thread can wait many seconds for a CPU to
        // run its exit, and the process does not end before it has. In a
        // process that runs another proxy afterwards, as the tests do, a
        // pool thread that is exiting can also hold the memory map lock (it
        // unmaps its stack) while it waits, and every page fault, mmap and
        // munmap of the process waits with it. See `tests/sched_idle.rs`.
        .blocking_threads(0);
    if let Some((count, slot_size)) = tuning.send_pool {
        krio_config = krio_config.send_pool(count, slot_size);
    }
    let krio_config = krio_config.build()?;

    // The admin server, if configured, is bound before the workers start, so
    // that an address that cannot be bound fails the start.
    let admin = match config.metrics.address {
        Some(address) => Some(::metrics::admin::start(::metrics::admin::AdminConfig {
            address,
            shutdown: Arc::clone(&shutdown),
            extra: None,
        })?),
        None => None,
    };

    // Launch ringline with async event handler.
    let launched = RinglineBuilder::new(krio_config)
        .bind(listen_addr)
        .launch::<AsyncProxyHandler>();
    let (shutdown_handle, handles) = match launched {
        Ok(launched) => launched,
        Err(e) => {
            if let Some(admin) = admin {
                admin.shutdown();
            }
            return Err(e.into());
        }
    };

    // Wait for shutdown signal.
    while !shutdown.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(100));
    }

    info!("Shutdown signal received, stopping async workers...");

    shutdown_handle.shutdown();

    let drain_timeout = Duration::from_secs(config.shutdown.drain_timeout_secs);
    let drain_start = std::time::Instant::now();
    for handle in handles {
        let remaining = drain_timeout.saturating_sub(drain_start.elapsed());
        if remaining.is_zero() {
            warn!("Drain timeout reached");
            break;
        }
        let _ = handle.join();
    }

    if let Some(admin) = admin {
        admin.shutdown();
    }

    info!("Async proxy shutdown complete");
    Ok(())
}

// ── CPU affinity ────────────────────────────────────────────────────────

#[cfg(target_os = "linux")]
fn set_cpu_affinity(cpu: usize) {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
    }
}

#[cfg(not(target_os = "linux"))]
fn set_cpu_affinity(_cpu: usize) {}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode(req: &resp_proto::Request<'_>) -> Vec<u8> {
        let mut buf = vec![0u8; req.encoded_len()];
        req.encode(&mut buf);
        buf
    }

    fn resp_array(args: &[&[u8]]) -> Vec<u8> {
        let mut out = format!("*{}\r\n", args.len()).into_bytes();
        for arg in args {
            out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            out.extend_from_slice(arg);
            out.extend_from_slice(b"\r\n");
        }
        out
    }

    /// A request that arrives one byte at a time is parsed only while its
    /// header is incomplete and once it has all arrived, not after each read,
    /// whether the parser takes it or refuses it.
    #[test]
    fn a_request_in_pieces_is_not_parsed_after_each_read() {
        for name in [b"MGET".as_slice(), b"NOSUCH", b"FLUSHALL"] {
            let mut args = vec![name];
            args.resize(1001, b"key");
            let request = resp_array(&args);
            let parses = std::cell::Cell::new(0);
            let mut scan = Scan::default();
            for len in 1..=request.len() {
                let head = head_request(&request[..len], &mut scan, |data| {
                    parses.set(parses.get() + 1);
                    Command::parse(data)
                });
                match head {
                    Head::Incomplete => assert!(len < request.len()),
                    Head::Run(_, end) | Head::Refused { end, .. } => {
                        assert_eq!((len, end), (request.len(), request.len()));
                    }
                    Head::Malformed => panic!("malformed at {len}"),
                }
            }
            // `*1001\r\n` arrives in 7 reads.
            assert!(parses.get() <= 8, "parsed {} times", parses.get());
            assert_eq!(scan, Scan::default());
        }
    }

    /// The memory of a client's requests is freed once they have all run, if
    /// they were long, and not before.
    #[test]
    fn the_memory_of_long_requests_is_freed_once_they_have_run() {
        let mut held = 100_000;
        let mut buf = BytesMut::zeroed(held);
        let _ = buf.split_to(99_999);
        free_if_drained(&mut buf, &mut held);
        assert_eq!((buf.len(), held), (1, 100_000));
        let _ = buf.split_to(1);
        free_if_drained(&mut buf, &mut held);
        assert_eq!((buf.capacity(), held), (0, 0));

        let mut held = KEEP_CAPACITY;
        let mut buf = BytesMut::zeroed(held);
        buf.clear();
        free_if_drained(&mut buf, &mut held);
        assert_eq!((buf.capacity(), held), (KEEP_CAPACITY, KEEP_CAPACITY));
    }

    /// The limit in production, which the tests of the limit set lower.
    #[test]
    fn a_request_may_be_a_gibibyte_long_by_default() {
        assert_eq!(Tuning::default().max_request, 1 << 30);
    }

    /// A reply buffer of up to [`KEEP_CAPACITY`] is kept for the next
    /// replies; the memory of a larger one is freed.
    #[test]
    fn a_small_reply_buffer_is_kept_and_a_large_one_freed() {
        for (capacity, kept) in [
            (4096, true),
            (16 * 1024, true),
            (16 * 1024 + 1, false),
            (128 * 1024, false),
        ] {
            let mut data = BytesMut::with_capacity(capacity);
            assert_eq!(data.capacity(), capacity);
            data.extend_from_slice(b"reply");
            let left = reusable(data);
            assert!(left.is_empty());
            assert_eq!(
                left.capacity(),
                if kept { capacity } else { 0 },
                "{capacity}"
            );
        }
    }

    /// A dropped [`LateReplySlot`] is given back: with all
    /// [`LATE_REPLY_LIMIT`] taken, none is left, and once they are dropped one
    /// can be taken again. (Each test runs on a thread of its own, so the
    /// count starts at 0.)
    #[test]
    fn a_late_reply_slot_is_given_back_when_dropped() {
        let slots: Vec<LateReplySlot> = (0..LATE_REPLY_LIMIT)
            .map(|i| LateReplySlot::take().unwrap_or_else(|| panic!("slot {i} refused")))
            .collect();
        assert!(LateReplySlot::take().is_none(), "a slot beyond the limit");
        drop(slots);
        assert!(
            LateReplySlot::take().is_some(),
            "no slot after all were dropped"
        );
        assert_eq!(LATE_REPLIES.with(|n| n.get()), 0);
    }

    #[test]
    fn set_request_sends_every_option() {
        for bits in 0..16u8 {
            let ex = (bits & 1 != 0).then_some("10");
            let px = (bits & 2 != 0).then_some("1500");
            let nx = bits & 4 != 0;
            let xx = bits & 8 != 0;
            let mut expected: Vec<&[u8]> = vec![b"SET", b"k", b"v"];
            if let Some(s) = ex {
                expected.extend([b"EX" as &[u8], s.as_bytes()]);
            }
            if let Some(s) = px {
                expected.extend([b"PX" as &[u8], s.as_bytes()]);
            }
            if nx {
                expected.push(b"NX");
            }
            if xx {
                expected.push(b"XX");
            }
            assert_eq!(
                encode(&set_request(b"k", b"v", ex, px, nx, xx)),
                resp_array(&expected),
                "ex={ex:?} px={px:?} nx={nx} xx={xx}"
            );
        }
    }

    #[test]
    fn count_request_sends_the_count() {
        assert_eq!(
            encode(&count_request(b"LPOP", b"k", "2")),
            resp_array(&[b"LPOP", b"k", b"2"])
        );
        assert_eq!(
            encode(&count_request(b"SRANDMEMBER", b"k", "-3")),
            resp_array(&[b"SRANDMEMBER", b"k", b"-3"])
        );
    }

    #[test]
    fn pushx_requests_send_every_value() {
        assert_eq!(
            encode(&build_request(&Command::LPushX {
                key: b"k",
                values: vec![b"a", b"b", b"c"],
            })),
            resp_array(&[b"LPUSHX", b"k", b"a", b"b", b"c"])
        );
        assert_eq!(
            encode(&build_request(&Command::RPushX {
                key: b"k",
                values: vec![b"a", b"b"],
            })),
            resp_array(&[b"RPUSHX", b"k", b"a", b"b"])
        );
    }

    #[test]
    fn mget_request_sends_every_key() {
        assert_eq!(
            encode(&mget_request(&[b"a", b"b", b"c"])),
            resp_array(&[b"MGET", b"a", b"b", b"c"])
        );
    }

    /// Every key goes to the node the ring routes it to, in client order, and
    /// each key exactly once.
    #[test]
    fn mget_groups_route_each_key_to_its_node() {
        let ring = ketama::Ring::build(&["10.0.0.1:6379", "10.0.0.2:6379", "10.0.0.3:6379"]);
        let keys: Vec<Vec<u8>> = (0..50).map(|i| format!("key:{i}").into_bytes()).collect();
        let keys: Vec<&[u8]> = keys.iter().map(|k| k.as_slice()).collect();

        let groups = mget_groups(&keys, &ring, 3);
        assert_eq!(groups.len(), 3);
        let mut seen = vec![false; keys.len()];
        for (idx, positions) in groups.iter().enumerate() {
            assert!(positions.is_sorted(), "client order is kept");
            for &pos in positions {
                assert_eq!(ring.route(keys[pos]), idx);
                assert!(!seen[pos], "a key went to two nodes");
                seen[pos] = true;
            }
        }
        assert!(seen.iter().all(|&s| s), "a key went to no node");
        // 50 keys over 3 nodes: the ring uses more than one.
        assert!(groups.iter().filter(|g| !g.is_empty()).count() > 1);
    }

    /// With one node the ring is not consulted: every key goes to node 0.
    #[test]
    fn mget_groups_with_one_node_use_it_for_every_key() {
        let ring = ketama::Ring::build(&["10.0.0.1:6379"]);
        let groups = mget_groups(&[b"a", b"b"], &ring, 1);
        assert_eq!(groups, vec![vec![0, 1]]);
    }

    const DEFAULT: Duration = Duration::from_secs(300);

    #[test]
    fn local_ttl_without_expiry_is_the_default() {
        assert_eq!(local_ttl(-1, Duration::ZERO, DEFAULT), Some(DEFAULT));
    }

    #[test]
    fn local_ttl_of_a_missing_key_is_none() {
        assert_eq!(local_ttl(-2, Duration::ZERO, DEFAULT), None);
    }

    #[test]
    fn local_ttl_is_the_backend_ttl_less_the_elapsed_time() {
        assert_eq!(
            local_ttl(5_000, Duration::from_millis(200), DEFAULT),
            Some(Duration::from_millis(4_800))
        );
    }

    #[test]
    fn local_ttl_never_exceeds_the_default() {
        assert_eq!(local_ttl(600_000, Duration::ZERO, DEFAULT), Some(DEFAULT));
    }

    #[test]
    fn local_ttl_under_a_second_is_none() {
        assert_eq!(local_ttl(999, Duration::ZERO, DEFAULT), None);
        assert_eq!(local_ttl(1_100, Duration::from_millis(200), DEFAULT), None);
        assert_eq!(local_ttl(100, Duration::from_millis(200), DEFAULT), None);
    }
}
