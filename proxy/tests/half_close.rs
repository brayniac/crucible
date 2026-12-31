//! A client that half-closes (`shutdown(SHUT_WR)`) after its requests, and
//! reads until the end of the stream, as `nc -N` does,
//! gets every reply before the proxy closes the connection. A client that is
//! gone, by a reset or a full close, is still cleaned up.
//!
//! The half-close tests are ignored: on ringline 0.6.12 they all fail, with no
//! reply at all. At the client's FIN, ringline closes the connection and drops
//! the connection's task, so the proxy cannot send what it has not sent yet.
//! ringline's release/0.6.x (#1207, not in 0.6.12) delivers what the task sends
//! in the poll the FIN woke, but a reply from the backend comes in a later
//! poll and is still lost. RINGLINE-215 asks for the fix on main, a FIN that
//! closes nothing (#809), on the 0.6 line. Run them with
//! `cargo test -p proxy --test half_close -- --include-ignored`.
//!
//! The backend is a small in-process RESP server with GET, SET and PTTL. Its
//! state is process-global, so the tests hold `TEST_MUTEX`, as `run_async`'s
//! config channel requires anyway.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use proxy::async_worker::run_async;
use ringline::{AsyncEventHandler, ConnCtx, RinglineBuilder};

static TEST_MUTEX: Mutex<()> = Mutex::new(());

// ── Fake backend ────────────────────────────────────────────────────

struct Backend {
    store: BTreeMap<Vec<u8>, Vec<u8>>,
    /// The name of every command received.
    log: Vec<Vec<u8>>,
    /// The replies to commands of this name are held until it is released.
    hold: Option<Vec<u8>>,
    /// The number of held commands received.
    held: usize,
    released: bool,
}

static BACKEND: Mutex<Backend> = Mutex::new(Backend {
    store: BTreeMap::new(),
    log: Vec::new(),
    hold: None,
    held: 0,
    released: false,
});

fn backend() -> std::sync::MutexGuard<'static, Backend> {
    BACKEND.lock().unwrap_or_else(|e| e.into_inner())
}

/// Parse one RESP array of bulk strings: its arguments and its length.
fn parse_command(data: &[u8]) -> Option<(Vec<Vec<u8>>, usize)> {
    fn line(data: &[u8], pos: usize) -> Option<(&[u8], usize)> {
        let end = data[pos..].windows(2).position(|w| w == b"\r\n")? + pos;
        Some((&data[pos..end], end + 2))
    }
    let (header, mut pos) = line(data, 0)?;
    let count: usize = std::str::from_utf8(header.strip_prefix(b"*")?)
        .ok()?
        .parse()
        .ok()?;
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        let (len, next) = line(data, pos)?;
        let len: usize = std::str::from_utf8(len.strip_prefix(b"$")?)
            .ok()?
            .parse()
            .ok()?;
        if data.len() < next + len + 2 {
            return None;
        }
        args.push(data[next..next + len].to_vec());
        pos = next + len + 2;
    }
    Some((args, pos))
}

fn bulk(value: &[u8]) -> Vec<u8> {
    let mut out = format!("${}\r\n", value.len()).into_bytes();
    out.extend_from_slice(value);
    out.extend_from_slice(b"\r\n");
    out
}

fn command(args: &[&[u8]]) -> Vec<u8> {
    let mut req = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        req.extend_from_slice(&bulk(arg));
    }
    req
}

/// Run one command: its reply, and whether it is held.
fn execute(args: Vec<Vec<u8>>) -> (Vec<u8>, bool) {
    let mut b = backend();
    let name = args[0].to_ascii_uppercase();
    b.log.push(name.clone());
    let held = b.hold.as_deref() == Some(name.as_slice());
    if held {
        b.held += 1;
    }
    let reply = match name.as_slice() {
        b"GET" => match b.store.get(&args[1]) {
            Some(value) => bulk(value),
            None => b"$-1\r\n".to_vec(),
        },
        b"PTTL" if b.store.contains_key(&args[1]) => b":-1\r\n".to_vec(),
        b"PTTL" => b":-2\r\n".to_vec(),
        b"SET" => {
            b.store.insert(args[1].clone(), args[2].clone());
            b"+OK\r\n".to_vec()
        }
        _ => b"-ERR unknown command\r\n".to_vec(),
    };
    (reply, held)
}

/// Connections to the fake backend that are open.
static OPEN_CONNECTIONS: AtomicUsize = AtomicUsize::new(0);

struct OpenConnection;

impl OpenConnection {
    fn new() -> Self {
        OPEN_CONNECTIONS.fetch_add(1, Ordering::SeqCst);
        OpenConnection
    }
}

impl Drop for OpenConnection {
    fn drop(&mut self) {
        OPEN_CONNECTIONS.fetch_sub(1, Ordering::SeqCst);
    }
}

struct FakeRedis;

impl AsyncEventHandler for FakeRedis {
    #[allow(clippy::manual_async_fn)]
    fn on_accept(&self, conn: ConnCtx) -> impl Future<Output = ()> + 'static {
        async move {
            let _open = OpenConnection::new();
            loop {
                let mut replies = Vec::new();
                let n = conn
                    .with_data(|data| {
                        let mut consumed = 0;
                        while let Some((args, len)) = parse_command(&data[consumed..]) {
                            replies.push(execute(args));
                            consumed += len;
                        }
                        ringline::ParseResult::Consumed(consumed)
                    })
                    .await;
                if n == 0 {
                    break;
                }
                for (reply, held) in replies {
                    while held && !backend().released {
                        // Ends if the proxy closes the connection meanwhile.
                        let closed = conn.with_data(|_| ringline::ParseResult::NeedMore);
                        if let Ok(0) = ringline::timeout(Duration::from_millis(1), closed).await {
                            return;
                        }
                    }
                    if conn.send(&reply).is_err() {
                        return;
                    }
                }
            }
        }
    }

    fn create_for_worker(_id: usize) -> Self {
        FakeRedis
    }
}

// ── Harness ─────────────────────────────────────────────────────────

/// A port free now, below the kernel's ephemeral range: see
/// `tests/set_options.rs`.
fn free_port() -> u16 {
    use std::sync::atomic::AtomicU32;
    static NEXT: AtomicU32 = AtomicU32::new(0);
    const LOW: u32 = 10_000;
    const SPAN: u32 = 22_000;
    let seed = std::process::id().wrapping_mul(2_654_435_761)
        ^ std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .subsec_nanos();
    for _ in 0..SPAN {
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let port = (LOW + seed.wrapping_add(n.wrapping_mul(7_919)) % SPAN) as u16;
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
    panic!("no free port below the ephemeral range");
}

fn wait_for_server(addr: &str) {
    for _ in 0..200 {
        if TcpStream::connect(addr).is_ok() {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("server did not start on {addr}");
}

fn wait_for_proxy(addr: &str, proxy: &std::thread::JoinHandle<()>) {
    let start = Instant::now();
    while TcpStream::connect(addr).is_err() {
        assert!(
            !proxy.is_finished(),
            "the proxy exited before it listened on {addr}"
        );
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "the proxy did not listen on {addr} within 60 s"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Wait until `done` returns true.
fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "waited for {what}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// A fake backend and a proxy in front of it, stopped on drop.
struct Setup {
    proxy_addr: String,
    proxy_shutdown: Arc<AtomicBool>,
    proxy: Option<std::thread::JoinHandle<()>>,
    backend_shutdown: ringline::ShutdownHandle,
    backend: Vec<std::thread::JoinHandle<Result<(), ringline::Error>>>,
    _lock: std::sync::MutexGuard<'static, ()>,
}

impl Setup {
    fn new(cache_enabled: bool) -> Self {
        let lock = TEST_MUTEX.lock().unwrap_or_else(|e| e.into_inner());
        {
            let mut b = backend();
            b.store.clear();
            b.log.clear();
            b.hold = None;
            b.held = 0;
            b.released = false;
        }
        OPEN_CONNECTIONS.store(0, Ordering::SeqCst);

        let backend_addr = format!("127.0.0.1:{}", free_port());
        let config = ringline::ConfigBuilder::new()
            .workers(1)
            .pin_to_core(false)
            .sq_entries(64)
            .recv_buffer(64, 4096)
            .max_connections(64)
            .send_pool(256, 16384)
            .build()
            .unwrap();
        let (backend_shutdown, backend) = RinglineBuilder::new(config)
            .bind(backend_addr.parse().unwrap())
            .launch::<FakeRedis>()
            .unwrap();
        wait_for_server(&backend_addr);

        let proxy_port = free_port();
        let proxy_config: proxy::Config = toml::from_str(&format!(
            r#"
[proxy]
listen = "127.0.0.1:{proxy_port}"

[backend]
nodes = ["{backend_addr}"]
read_timeout_ms = 30000

[workers]
threads = 1

[cache]
enabled = {cache_enabled}
heap_size = 4194304
segment_size = 65536
ttl_ms = 60000
hashtable_power = 10

[uring]
buffer_size = 4096
buffer_count = 64
sq_depth = 64

[logging]
level = "warn"
"#
        ))
        .unwrap();
        let proxy_shutdown = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&proxy_shutdown);
        let proxy = std::thread::spawn(move || {
            run_async(&proxy_config, flag).unwrap();
        });
        let proxy_addr = format!("127.0.0.1:{proxy_port}");
        wait_for_proxy(&proxy_addr, &proxy);
        Setup {
            proxy_addr,
            proxy_shutdown,
            proxy: Some(proxy),
            backend_shutdown,
            backend,
            _lock: lock,
        }
    }

    fn connect(&self) -> TcpStream {
        let stream = TcpStream::connect(&self.proxy_addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        stream
    }

    /// Send `request` on a new connection, then half-close it, wait `pause`,
    /// and read to the end of the stream. Returns what was read.
    fn half_close(&self, request: &[u8], pause: Duration) -> Vec<u8> {
        let mut stream = self.connect();
        stream.write_all(request).unwrap();
        stream.shutdown(Shutdown::Write).unwrap();
        std::thread::sleep(pause);
        let mut got = Vec::new();
        let mut buf = vec![0u8; 1 << 17];
        loop {
            match stream.read(&mut buf) {
                Ok(0) => return got,
                Ok(n) => got.extend_from_slice(&buf[..n]),
                Err(e) => panic!(
                    "read failed after {} bytes, before the end of the stream: {e}",
                    got.len()
                ),
            }
        }
    }

    /// Send `request` on a connection of its own and read `reply`.
    fn exchange(&self, request: &[u8], reply: &[u8]) {
        let mut stream = self.connect();
        stream.write_all(request).unwrap();
        let mut got = vec![0u8; reply.len()];
        stream.read_exact(&mut got).unwrap();
        assert_eq!(got, reply);
    }

    /// SET `key` to `value` and GET it until the local cache answers it.
    fn cache(&self, key: &[u8], value: &[u8]) {
        self.exchange(&command(&[b"SET", key, value]), b"+OK\r\n");
        wait_until("the local cache to keep the key", || {
            let gets = gets();
            self.exchange(&command(&[b"GET", key]), &bulk(value));
            gets == self::gets()
        });
    }
}

impl Drop for Setup {
    fn drop(&mut self) {
        backend().released = true;
        self.proxy_shutdown.store(true, Ordering::SeqCst);
        if let Some(proxy) = self.proxy.take() {
            let _ = proxy.join();
        }
        self.backend_shutdown.shutdown();
        for h in self.backend.drain(..) {
            let _ = h.join();
        }
    }
}

/// The number of GETs the backend has received.
fn gets() -> usize {
    backend().log.iter().filter(|name| *name == b"GET").count()
}

/// Assert that `got` is `reply` `n` times over, without printing megabytes.
fn assert_replies(got: &[u8], reply: &[u8], n: usize) {
    assert_eq!(
        got.len(),
        reply.len() * n,
        "{} of {n} replies arrived before the end of the stream",
        got.len() as f64 / reply.len() as f64
    );
    for (i, chunk) in got.chunks(reply.len()).enumerate() {
        assert!(chunk == reply, "reply {i} of {n} differs");
    }
}

/// Each case runs on this many connections: whether a reply is lost can
/// depend on timing.
const TRIES: usize = 10;

// ── Clients that half-close ─────────────────────────────────────────

/// One PING, answered by the proxy itself, then a half-close.
#[test]
#[ignore = "needs RINGLINE-215: ringline 0.6 closes the connection at the FIN"]
fn one_request_then_half_close() {
    let setup = Setup::new(false);
    for _ in 0..TRIES {
        let got = setup.half_close(&command(&[b"PING"]), Duration::ZERO);
        assert_replies(&got, b"+PONG\r\n", 1);
    }
}

/// A pipeline of PINGs, then a half-close.
#[test]
#[ignore = "needs RINGLINE-215: ringline 0.6 closes the connection at the FIN"]
fn pipeline_then_half_close() {
    let setup = Setup::new(false);
    let ping = command(&[b"PING"]);
    for _ in 0..TRIES {
        let got = setup.half_close(&ping.repeat(900), Duration::ZERO);
        assert_replies(&got, b"+PONG\r\n", 900);
    }
}

/// One GET forwarded to the backend, then a half-close.
#[test]
#[ignore = "needs RINGLINE-215: ringline 0.6 closes the connection at the FIN"]
fn one_forwarded_request_then_half_close() {
    let setup = Setup::new(false);
    setup.exchange(&command(&[b"SET", b"key", b"value"]), b"+OK\r\n");
    for _ in 0..TRIES {
        let got = setup.half_close(&command(&[b"GET", b"key"]), Duration::ZERO);
        assert_replies(&got, b"$5\r\nvalue\r\n", 1);
    }
}

/// A pipeline of SETs forwarded to the backend, then a half-close.
#[test]
#[ignore = "needs RINGLINE-215: ringline 0.6 closes the connection at the FIN"]
fn forwarded_pipeline_then_half_close() {
    let setup = Setup::new(false);
    let set = command(&[b"SET", b"key", b"value"]);
    for _ in 0..TRIES {
        let got = setup.half_close(&set.repeat(50), Duration::ZERO);
        assert_replies(&got, b"+OK\r\n", 50);
    }
}

/// One GET answered from the local cache, then a half-close.
#[test]
#[ignore = "needs RINGLINE-215: ringline 0.6 closes the connection at the FIN"]
fn one_cached_request_then_half_close() {
    let setup = Setup::new(true);
    let value = vec![b'v'; 16_000];
    setup.cache(b"key", &value);
    let gets = gets();
    for _ in 0..TRIES {
        let got = setup.half_close(&command(&[b"GET", b"key"]), Duration::ZERO);
        assert_replies(&got, &bulk(&value), 1);
    }
    assert_eq!(gets, self::gets(), "the GETs were answered by the cache");
}

/// A pipeline of GETs answered from the local cache, then a half-close.
#[test]
#[ignore = "needs RINGLINE-215: ringline 0.6 closes the connection at the FIN"]
fn cached_pipeline_then_half_close() {
    let setup = Setup::new(true);
    let value = vec![b'v'; 16_000];
    setup.cache(b"key", &value);
    let get = command(&[b"GET", b"key"]);
    for _ in 0..TRIES {
        let got = setup.half_close(&get.repeat(100), Duration::ZERO);
        assert_replies(&got, &bulk(&value), 100);
    }
}

/// A pipeline whose replies, 14.4 MB from the local cache, the client starts
/// to read only well after its half-close: the proxy has had to wait for the
/// client before it could send the rest.
#[test]
#[ignore = "needs RINGLINE-215: ringline 0.6 closes the connection at the FIN"]
fn slow_reader_then_half_close() {
    let setup = Setup::new(true);
    let value = vec![b'v'; 16_000];
    setup.cache(b"key", &value);
    let get = command(&[b"GET", b"key"]);
    let got = setup.half_close(&get.repeat(900), Duration::from_millis(300));
    assert_replies(&got, &bulk(&value), 900);
}

/// Replies forwarded and from the cache, mixed, then a half-close.
#[test]
#[ignore = "needs RINGLINE-215: ringline 0.6 closes the connection at the FIN"]
fn mixed_pipeline_then_half_close() {
    let setup = Setup::new(true);
    let value = vec![b'v'; 16_000];
    setup.cache(b"key", &value);
    let mut request = command(&[b"GET", b"key"]).repeat(5);
    request.extend_from_slice(&command(&[b"SET", b"other", b"x"]));
    let mut reply = bulk(&value).repeat(5);
    reply.extend_from_slice(b"+OK\r\n");
    for _ in 0..TRIES {
        let got = setup.half_close(&request, Duration::ZERO);
        assert_replies(&got, &reply, 1);
    }
}

// ── Clients that are gone ───────────────────────────────────────────

/// Hold the backend's replies to GET, send `GET key` on a new connection and
/// wait until the backend has it. Returns the connection.
fn get_held(setup: &Setup) -> TcpStream {
    setup.exchange(&command(&[b"SET", b"key", b"value"]), b"+OK\r\n");
    backend().hold = Some(b"GET".to_vec());
    let mut stream = setup.connect();
    stream.write_all(&command(&[b"GET", b"key"])).unwrap();
    wait_until("the GET to reach the backend", || backend().held == 1);
    stream
}

/// A client that resets its connection while its request waits for the
/// backend is cleaned up at once: the proxy closes the backend connection
/// that request was sent on, without waiting for its reply.
#[test]
fn a_client_that_resets_is_cleaned_up() {
    let setup = Setup::new(false);
    let stream = get_held(&setup);
    // The exchange's connection was closed by now; this is the GET's.
    wait_until("one backend connection", || {
        OPEN_CONNECTIONS.load(Ordering::SeqCst) == 1
    });
    // SO_LINGER with a zero timeout: close sends a reset.
    let linger = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };
    let rc = unsafe {
        libc::setsockopt(
            std::os::fd::AsRawFd::as_raw_fd(&stream),
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            &linger as *const libc::linger as *const libc::c_void,
            std::mem::size_of::<libc::linger>() as libc::socklen_t,
        )
    };
    assert_eq!(rc, 0);
    drop(stream);
    // The reply is still held.
    wait_until("the backend connection to close", || {
        OPEN_CONNECTIONS.load(Ordering::SeqCst) == 0
    });
    assert!(!backend().released);
}

/// A client that closes its connection fully with a long pipeline of
/// requests outstanding is cleaned up, at its FIN (ringline 0.6.12) or once a
/// reply finds it gone (a runtime that keeps the connection open after a FIN):
/// the proxy does not run the rest of the pipeline.
///
/// To the proxy a full close looks the same as a half-close until it sends:
/// both are a FIN. The client's kernel answers the first reply after the full
/// close with a reset, and the next send fails.
#[test]
fn a_client_that_closes_with_requests_outstanding_is_cleaned_up() {
    let setup = Setup::new(false);
    setup.exchange(&command(&[b"SET", b"key", b"value"]), b"+OK\r\n");
    backend().hold = Some(b"GET".to_vec());
    let mut stream = setup.connect();
    stream
        .write_all(&command(&[b"GET", b"key"]).repeat(900))
        .unwrap();
    wait_until("the first GET to reach the backend", || backend().held >= 1);
    drop(stream);
    std::thread::sleep(Duration::from_millis(100));
    backend().released = true;
    wait_until("the backend connections to close", || {
        OPEN_CONNECTIONS.load(Ordering::SeqCst) == 0
    });
    let gets = gets();
    assert!(gets < 100, "the proxy ran {gets} of the 900 GETs");
}
