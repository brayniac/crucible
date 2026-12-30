//! What the proxy does with its backend connections when they close, or when
//! its client goes away.
//!
//! The backend is a small in-process RESP server that keeps string keys, logs
//! every command it receives, counts its open connections, and can be told to
//! close a connection after a reply (as an idle timeout or a restart does),
//! to close it on receipt of a command, or never to answer one. Its state is
//! process-global, so the tests in this binary hold `TEST_MUTEX`, as
//! `run_async`'s config channel requires anyway. The proxy's local cache is
//! off throughout, so every command reaches the backend.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use proxy::async_worker::run_async_with_timer_slots;
use ringline::{AsyncEventHandler, ConnCtx, RinglineBuilder};

static TEST_MUTEX: Mutex<()> = Mutex::new(());

// ── Fake backend ────────────────────────────────────────────────────

struct Backend {
    store: BTreeMap<Vec<u8>, Vec<u8>>,
    /// Every command received, as its arguments.
    log: Vec<Vec<Vec<u8>>>,
    /// The number of replies after which the connection that sent them is
    /// closed, once the reply has been sent and the connection left idle.
    close_after_reply: u32,
    /// The name of a command on receipt of which the connection is closed
    /// without a reply, once.
    close_on: Option<Vec<u8>>,
    /// The name of a command never answered.
    never_answer: Option<Vec<u8>>,
}

static BACKEND: Mutex<Backend> = Mutex::new(Backend {
    store: BTreeMap::new(),
    log: Vec::new(),
    close_after_reply: 0,
    close_on: None,
    never_answer: None,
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

/// What the fake backend does with one command.
enum Reply {
    Now(Vec<u8>),
    /// Send it, then close the connection while it is idle.
    ThenClose(Vec<u8>),
    /// Never sent.
    Never,
    /// Close the connection without a reply.
    Close,
}

fn execute(args: Vec<Vec<u8>>) -> Reply {
    let mut b = backend();
    b.log.push(args.clone());
    let name = args[0].to_ascii_uppercase();
    if b.close_on.as_deref() == Some(&name[..]) {
        b.close_on = None;
        return Reply::Close;
    }
    if b.never_answer.as_deref() == Some(&name[..]) {
        return Reply::Never;
    }
    let reply = match &name[..] {
        b"GET" => match b.store.get(&args[1]) {
            Some(value) => bulk(value),
            None => b"$-1\r\n".to_vec(),
        },
        b"SET" => {
            b.store.insert(args[1].clone(), args[2].clone());
            b"+OK\r\n".to_vec()
        }
        b"INCR" => {
            let n: i64 = b
                .store
                .get(&args[1])
                .map(|v| std::str::from_utf8(v).unwrap().parse().unwrap())
                .unwrap_or(0)
                + 1;
            b.store.insert(args[1].clone(), n.to_string().into_bytes());
            format!(":{n}\r\n").into_bytes()
        }
        b"PTTL" => b":-1\r\n".to_vec(),
        _ => b"-ERR unknown command\r\n".to_vec(),
    };
    if b.close_after_reply > 0 {
        b.close_after_reply -= 1;
        return Reply::ThenClose(reply);
    }
    Reply::Now(reply)
}

/// Connections to the fake backend that are open.
static OPEN_CONNECTIONS: AtomicUsize = AtomicUsize::new(0);

/// Connections the fake backend has accepted since `Setup::new` began.
static ACCEPTED_CONNECTIONS: AtomicUsize = AtomicUsize::new(0);

struct OpenConnection;

impl OpenConnection {
    fn new() -> Self {
        ACCEPTED_CONNECTIONS.fetch_add(1, Ordering::SeqCst);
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
                for reply in replies {
                    match reply {
                        Reply::Now(bytes) => {
                            let _ = conn.send_nowait(&bytes);
                        }
                        Reply::ThenClose(bytes) => {
                            let _ = conn.send_nowait(&bytes);
                            // Let the proxy finish the command, so the
                            // connection is idle when it closes.
                            ringline::sleep(Duration::from_millis(50)).await;
                            conn.close();
                            return;
                        }
                        Reply::Never => {}
                        Reply::Close => {
                            conn.close();
                            return;
                        }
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

/// A port free now, below the kernel's ephemeral range (32768 and up by
/// default). A port from that range, as binding port 0 gives, can be taken
/// as the source port of an outgoing connection before the server binds it;
/// and a connect to it while nothing listens can pick it as its own source
/// port and connect to itself, so a wait for the server ends early and the
/// server's bind then fails.
fn free_port() -> u16 {
    use std::sync::atomic::{AtomicU32, Ordering};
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

/// Wait until the proxy started in `proxy` listens on `addr`.
///
/// A debug build of the proxy can take several seconds to start on a loaded
/// machine, so there is no fixed window for it: the wait ends when the proxy
/// listens, or fails when its thread has exited, as one that could not bind
/// its port does. The limit only keeps a proxy that hangs from hanging the
/// test.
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

/// A fake backend and a proxy in front of it, stopped on drop.
struct Setup {
    stream: TcpStream,
    proxy_addr: String,
    proxy_shutdown: Arc<AtomicBool>,
    proxy: Option<std::thread::JoinHandle<()>>,
    backend_shutdown: ringline::ShutdownHandle,
    backend: Vec<std::thread::JoinHandle<Result<(), ringline::Error>>>,
    _lock: std::sync::MutexGuard<'static, ()>,
}

impl Setup {
    fn new() -> Self {
        // These tests hold replies back on purpose; the read timeout has its
        // own tests.
        Self::with(30_000, 16_000)
    }

    /// A proxy with `read_timeout_ms` and `timer_slots` timer slots.
    fn with(read_timeout_ms: u64, timer_slots: u32) -> Self {
        let lock = TEST_MUTEX.lock().unwrap_or_else(|e| e.into_inner());
        {
            let mut b = backend();
            b.store.clear();
            b.log.clear();
            b.close_after_reply = 0;
            b.close_on = None;
            b.never_answer = None;
        }

        let backend_addr = format!("127.0.0.1:{}", free_port());
        let config = ringline::ConfigBuilder::new()
            .workers(1)
            .pin_to_core(false)
            .sq_entries(64)
            .recv_buffer(64, 4096)
            .max_connections(64)
            .send_pool(64, 16384)
            .build()
            .unwrap();
        let (backend_shutdown, backend) = RinglineBuilder::new(config)
            .bind(backend_addr.parse().unwrap())
            .launch::<FakeRedis>()
            .unwrap();
        ACCEPTED_CONNECTIONS.store(0, Ordering::SeqCst);
        wait_for_server(&backend_addr);
        // wait_for_server returns once one connection succeeds, and closes
        // it at once; wait until the backend has seen it come and go. The
        // connection is complete before the backend accepts it, so an open
        // count of zero alone can be read before the accept.
        wait_until("the backend to see its probe connection close", || {
            ACCEPTED_CONNECTIONS.load(Ordering::SeqCst) == 1
                && OPEN_CONNECTIONS.load(Ordering::SeqCst) == 0
        });

        let proxy_port = free_port();
        let proxy_config: proxy::Config = toml::from_str(&format!(
            r#"
[proxy]
listen = "127.0.0.1:{proxy_port}"

[backend]
nodes = ["{backend_addr}"]
read_timeout_ms = {read_timeout_ms}

[workers]
threads = 1

[cache]
enabled = false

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
            run_async_with_timer_slots(&proxy_config, flag, timer_slots).unwrap();
        });
        let proxy_addr = format!("127.0.0.1:{proxy_port}");
        wait_for_proxy(&proxy_addr, &proxy);

        let stream = connect(&proxy_addr);
        Setup {
            stream,
            proxy_addr,
            proxy_shutdown,
            proxy: Some(proxy),
            backend_shutdown,
            backend,
            _lock: lock,
        }
    }

    /// Send a command to the proxy and read one complete reply.
    fn send(&mut self, args: &[&[u8]]) -> String {
        send(&mut self.stream, args)
    }

    /// Another client connection to the proxy.
    fn connect(&self) -> TcpStream {
        connect(&self.proxy_addr)
    }
}

impl Drop for Setup {
    fn drop(&mut self) {
        backend().never_answer = None;
        let _ = self.stream.shutdown(std::net::Shutdown::Both);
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

fn connect(addr: &str) -> TcpStream {
    let stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
}

fn write_command(stream: &mut TcpStream, args: &[&[u8]]) {
    let mut req = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        req.extend_from_slice(&bulk(arg));
    }
    stream.write_all(&req).unwrap();
}

fn read_reply(stream: &mut TcpStream) -> String {
    let mut reply = Vec::new();
    let mut buf = [0u8; 4096];
    while !reply_complete(&reply) {
        let n = stream.read(&mut buf).unwrap();
        assert!(n > 0, "proxy closed the connection");
        reply.extend_from_slice(&buf[..n]);
    }
    String::from_utf8(reply).unwrap()
}

/// Send a command to the proxy and read one complete reply.
fn send(stream: &mut TcpStream, args: &[&[u8]]) -> String {
    write_command(stream, args);
    read_reply(stream)
}

/// Whether `reply` holds one complete RESP reply of the kinds used here.
fn reply_complete(reply: &[u8]) -> bool {
    match reply.first() {
        None => false,
        Some(b'$') => {
            let Some(end) = reply.windows(2).position(|w| w == b"\r\n") else {
                return false;
            };
            let len: i64 = std::str::from_utf8(&reply[1..end])
                .unwrap()
                .parse()
                .unwrap();
            len < 0 || reply.len() >= end + 2 + len as usize + 2
        }
        Some(_) => reply.ends_with(b"\r\n"),
    }
}

fn commands_named(name: &[u8]) -> Vec<Vec<Vec<u8>>> {
    backend()
        .log
        .iter()
        .filter(|args| args[0].eq_ignore_ascii_case(name))
        .cloned()
        .collect()
}

/// Wait until `done` returns true.
fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "waited for {what}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

// ── Tests ───────────────────────────────────────────────────────────

/// After the backend closes a connection the proxy holds for a client while
/// no command is in flight, as an idle timeout or a restart does, the
/// client's next commands succeed.
#[test]
fn commands_after_an_idle_close_succeed() {
    let mut setup = Setup::new();
    backend().close_after_reply = 1;
    assert_eq!(setup.send(&[b"SET", b"k", b"v1"]), "+OK\r\n");
    wait_until("the backend to close the connection", || {
        OPEN_CONNECTIONS.load(Ordering::SeqCst) == 0
    });
    // Let the proxy's worker see the close and release the connection.
    std::thread::sleep(Duration::from_millis(100));

    let replies = [
        setup.send(&[b"SET", b"k", b"v2"]),
        setup.send(&[b"GET", b"k"]),
    ];
    assert_eq!(replies, ["+OK\r\n", "$2\r\nv2\r\n"]);
    // Neither command reached the backend more than once.
    assert_eq!(commands_named(b"SET").len(), 2);
    assert_eq!(commands_named(b"GET").len(), 1);
}

/// A write the backend received before the connection closed, without
/// replying, is not sent again: the backend may have applied it.
#[test]
fn a_write_the_backend_may_have_received_is_not_resent() {
    let mut setup = Setup::new();
    assert_eq!(setup.send(&[b"SET", b"n", b"0"]), "+OK\r\n");
    backend().close_on = Some(b"INCR".to_vec());
    let reply = setup.send(&[b"INCR", b"n"]);
    assert!(reply.starts_with("-ERR"), "got {reply:?}");
    assert_eq!(commands_named(b"INCR").len(), 1);

    // The client's next command goes over a new connection.
    assert_eq!(setup.send(&[b"INCR", b"n"]), ":1\r\n");
    assert_eq!(commands_named(b"INCR").len(), 2);
}

/// When clients disconnect while their command is in flight, the proxy
/// closes the backend connections it held for them.
#[test]
fn no_backend_connection_outlives_a_client_that_left_mid_command() {
    let setup = Setup::new();
    backend().never_answer = Some(b"GET".to_vec());
    const CLIENTS: usize = 4;
    for i in 0..CLIENTS {
        let mut stream = setup.connect();
        write_command(&mut stream, &[b"GET", b"k"]);
        wait_until("the backend to receive the GET", || {
            commands_named(b"GET").len() == i + 1
        });
        drop(stream);
    }
    wait_until("every backend connection to close", || {
        OPEN_CONNECTIONS.load(Ordering::SeqCst) == 0
    });
}

/// When clients disconnect while their command waits for its reply, the
/// timers of their read timeouts are given back: with a pool of 4 timers,
/// a command after 8 such disconnects still times out. (Without that, the
/// first 4 disconnects would use up the pool, and the last command would wait
/// for ever.)
#[test]
fn a_client_that_left_mid_command_gives_its_timer_back() {
    const TIMER_SLOTS: u32 = 4;
    let mut setup = Setup::with(1_000, TIMER_SLOTS);
    backend().never_answer = Some(b"GET".to_vec());
    let clients = 2 * TIMER_SLOTS as usize;
    for i in 0..clients {
        let mut stream = setup.connect();
        write_command(&mut stream, &[b"GET", b"k"]);
        wait_until("the backend to receive the GET", || {
            commands_named(b"GET").len() == i + 1
        });
        drop(stream);
        // The client's backend connection is closed by the worker's on_tick,
        // as its timer is given back.
        wait_until("the client's backend connection to close", || {
            OPEN_CONNECTIONS.load(Ordering::SeqCst) == 0
        });
    }
    assert_eq!(setup.send(&[b"GET", b"k"]), "-ERR backend timed out\r\n");
}
