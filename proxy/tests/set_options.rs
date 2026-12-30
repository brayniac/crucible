//! What the proxy sends to the backend for a SET, and what its local cache
//! answers after a SET with a condition or an expiry.
//!
//! The backend is a small in-process RESP server that keeps keys with their
//! expiries and logs every command it receives. Its state is process-global,
//! so the tests in this binary hold `TEST_MUTEX`, as `run_async`'s config
//! channel requires anyway.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use proxy::async_worker::run_async;
use ringline::{AsyncEventHandler, ConnCtx, RinglineBuilder};

static TEST_MUTEX: Mutex<()> = Mutex::new(());

// ── Fake backend ────────────────────────────────────────────────────

/// How the fake backend treats `PTTL`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Pttl {
    /// Answers it, as Redis does.
    Answer,
    /// `-ERR unknown command`, and the rest of the read is discarded, as
    /// crucible-server does.
    Unknown,
    /// Never answers it.
    Silent,
    /// Closes the connection.
    Close,
    /// `-NOPERM` for a key without this prefix, as a Redis ACL limited to
    /// `~app:*` does.
    OnlyPrefix(&'static str),
}

struct Backend {
    store: BTreeMap<Vec<u8>, (Vec<u8>, Option<Instant>)>,
    /// Every command received, as its arguments.
    log: Vec<Vec<Vec<u8>>>,
    pttl: Pttl,
    /// The number of commands still to be answered `-LOADING`.
    loading: u32,
    /// The reply to the next command of this name is held until its gate is
    /// released: (name, gate).
    hold_next: Vec<(Vec<u8>, u32)>,
    /// Gates whose command has been received.
    arrived: BTreeSet<u32>,
    /// Gates released.
    released: BTreeSet<u32>,
    /// Set when a test ends, to release every held reply.
    release_all: bool,
}

static BACKEND: Mutex<Backend> = Mutex::new(Backend {
    store: BTreeMap::new(),
    log: Vec::new(),
    pttl: Pttl::Answer,
    loading: 0,
    hold_next: Vec::new(),
    arrived: BTreeSet::new(),
    released: BTreeSet::new(),
    release_all: false,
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
    /// Sent once the gate is released.
    Held(u32, Vec<u8>),
    /// Never sent.
    Never,
    /// Close the connection.
    Close,
    /// Send it and discard the rest of the read.
    DiscardRest(Vec<u8>),
}

fn execute(args: Vec<Vec<u8>>) -> Reply {
    let mut b = backend();
    b.log.push(args.clone());
    let name = args[0].to_ascii_uppercase();
    let held = b.hold_next.iter().position(|(n, _)| *n == name);
    let reply = respond(&mut b, &name, &args);
    match held {
        Some(i) => {
            let (_, gate) = b.hold_next.remove(i);
            b.arrived.insert(gate);
            match reply {
                Reply::Now(bytes) => Reply::Held(gate, bytes),
                other => other,
            }
        }
        None => reply,
    }
}

fn respond(b: &mut Backend, name: &[u8], args: &[Vec<u8>]) -> Reply {
    if b.loading > 0 {
        b.loading -= 1;
        return Reply::Now(b"-LOADING Redis is loading the dataset in memory\r\n".to_vec());
    }
    let now = Instant::now();
    b.store
        .retain(|_, (_, expires)| expires.is_none_or(|at| at > now));
    if name == b"PTTL" {
        match b.pttl {
            Pttl::Answer => {}
            Pttl::Unknown => return Reply::DiscardRest(b"-ERR unknown command\r\n".to_vec()),
            Pttl::Silent => return Reply::Never,
            Pttl::Close => return Reply::Close,
            Pttl::OnlyPrefix(prefix) => {
                if !args[1].starts_with(prefix.as_bytes()) {
                    return Reply::Now(b"-NOPERM No permissions to access a key\r\n".to_vec());
                }
            }
        }
    }
    Reply::Now(match name {
        b"GET" if args[1].starts_with(b"list:") => {
            b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_vec()
        }
        b"GET" => match b.store.get(&args[1]) {
            Some((value, _)) => bulk(value),
            None => b"$-1\r\n".to_vec(),
        },
        b"PTTL" => {
            let ms = match b.store.get(&args[1]) {
                None => -2,
                Some((_, None)) => -1,
                Some((_, Some(at))) => at.saturating_duration_since(now).as_millis() as i64,
            };
            format!(":{ms}\r\n").into_bytes()
        }
        b"SET" => 'set: {
            let (mut ex, mut px, mut nx, mut xx) = (None, None, false, false);
            let mut opts = args[3..].iter();
            while let Some(opt) = opts.next() {
                let number = |v: Option<&Vec<u8>>| -> u64 {
                    std::str::from_utf8(v.unwrap()).unwrap().parse().unwrap()
                };
                match opt.to_ascii_uppercase().as_slice() {
                    b"EX" => ex = Some(number(opts.next())),
                    b"PX" => px = Some(number(opts.next())),
                    b"NX" => nx = true,
                    b"XX" => xx = true,
                    _ => break 'set b"-ERR syntax error\r\n".to_vec(),
                }
            }
            if (nx && xx) || (ex.is_some() && px.is_some()) {
                break 'set b"-ERR syntax error\r\n".to_vec();
            }
            let exists = b.store.contains_key(&args[1]);
            if (nx && exists) || (xx && !exists) {
                break 'set b"$-1\r\n".to_vec();
            }
            let ttl = ex
                .map(Duration::from_secs)
                .or(px.map(Duration::from_millis));
            b.store
                .insert(args[1].clone(), (args[2].clone(), ttl.map(|t| now + t)));
            b"+OK\r\n".to_vec()
        }
        _ => b"-ERR unknown command\r\n".to_vec(),
    })
}

fn released(gate: u32) -> bool {
    let b = backend();
    b.release_all || b.released.contains(&gate)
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
                            let reply = execute(args);
                            consumed += len;
                            if matches!(reply, Reply::DiscardRest(_)) {
                                consumed = data.len();
                            }
                            replies.push(reply);
                            if consumed == data.len() {
                                break;
                            }
                        }
                        ringline::ParseResult::Consumed(consumed)
                    })
                    .await;
                if n == 0 {
                    break;
                }
                for reply in replies {
                    match reply {
                        Reply::Now(bytes) | Reply::DiscardRest(bytes) => {
                            let _ = conn.send_nowait(&bytes);
                        }
                        Reply::Held(gate, bytes) => {
                            while !released(gate) {
                                ringline::sleep(Duration::from_millis(1)).await;
                            }
                            let _ = conn.send_nowait(&bytes);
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
    fn new(cache_enabled: bool, answers_pttl: bool) -> Self {
        Self::with_pttl(
            cache_enabled,
            if answers_pttl {
                Pttl::Answer
            } else {
                Pttl::Unknown
            },
        )
    }

    fn with_pttl(cache_enabled: bool, pttl: Pttl) -> Self {
        let lock = TEST_MUTEX.lock().unwrap_or_else(|e| e.into_inner());
        {
            let mut b = backend();
            b.store.clear();
            b.log.clear();
            b.pttl = pttl;
            b.loading = 0;
            b.hold_next.clear();
            b.arrived.clear();
            b.released.clear();
            b.release_all = false;
        }
        OPEN_CONNECTIONS.store(0, Ordering::SeqCst);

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
        wait_for_server(&backend_addr);

        let proxy_port = free_port();
        let proxy_config: proxy::Config = toml::from_str(&format!(
            r#"
[proxy]
listen = "127.0.0.1:{proxy_port}"

[backend]
nodes = ["{backend_addr}"]
# These tests hold replies back on purpose.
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

        // Connections made by wait_for_server never sent a command, so the
        // backend has not been reached yet.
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

    fn get(&mut self, key: &str) -> String {
        self.send(&[b"GET", key.as_bytes()])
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

impl Drop for Setup {
    fn drop(&mut self) {
        backend().release_all = true;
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

/// GET `key` until the local cache answers it.
fn get_until_kept(setup: &mut Setup, key: &str, reply: &str) {
    wait_until("the local cache to keep the key", || {
        let gets = commands_named(b"GET").len();
        assert_eq!(setup.get(key), reply);
        commands_named(b"GET").len() == gets
    });
}

/// Make the node known to answer PTTL, and clear the log.
fn learn_pttl(setup: &mut Setup) {
    assert_eq!(setup.send(&[b"SET", b"warm", b"x"]), "+OK\r\n");
    get_until_kept(setup, "warm", "$1\r\nx\r\n");
    backend().log.clear();
}

// ── Tests ───────────────────────────────────────────────────────────

/// Each combination of NX, XX, EX and PX reaches the backend as the client
/// sent it.
#[test]
fn set_sends_every_option_to_the_backend() {
    let mut setup = Setup::new(false, true);
    let mut mismatches = Vec::new();
    for bits in 0..16u8 {
        let mut args: Vec<&[u8]> = vec![b"SET", b"key", b"value"];
        if bits & 1 != 0 {
            args.extend([b"EX" as &[u8], b"100"]);
        }
        if bits & 2 != 0 {
            args.extend([b"PX" as &[u8], b"100000"]);
        }
        if bits & 4 != 0 {
            args.push(b"NX");
        }
        if bits & 8 != 0 {
            args.push(b"XX");
        }
        backend().log.clear();
        let reply = setup.send(&args);
        let sent = commands_named(b"SET");
        let shown = |args: &[Vec<u8>]| {
            args.iter()
                .map(|a| String::from_utf8_lossy(a).into_owned())
                .collect::<Vec<_>>()
                .join(" ")
        };
        let wanted = shown(&args.iter().map(|a| a.to_vec()).collect::<Vec<_>>());
        if sent.len() != 1 || sent[0] != args {
            let got: Vec<String> = sent.iter().map(|a| shown(a)).collect();
            mismatches.push(format!("client sent `{wanted}`, backend got {got:?}"));
        }
        // The backend rejects EX with PX and NX with XX; the client must see
        // its error.
        if (bits & 3 == 3 || bits & 12 == 12) && !reply.starts_with('-') {
            mismatches.push(format!("`{wanted}` was answered {reply:?}"));
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

/// NX with an expiry stores a key that expires, as a lock taken with
/// `SET key value NX EX n` must.
#[test]
fn set_nx_with_expiry_expires() {
    let mut setup = Setup::new(false, true);
    assert_eq!(
        setup.send(&[b"SET", b"lock", b"a", b"NX", b"PX", b"300"]),
        "+OK\r\n"
    );
    assert_eq!(
        setup.send(&[b"SET", b"lock", b"b", b"NX", b"PX", b"300"]),
        "$-1\r\n"
    );
    std::thread::sleep(Duration::from_millis(500));
    assert_eq!(
        setup.send(&[b"SET", b"lock", b"c", b"NX", b"PX", b"300"]),
        "+OK\r\n"
    );
}

/// A value read through the local cache is not answered past the expiry
/// the SET gave it.
#[test]
fn local_cache_does_not_answer_past_the_expiry() {
    for options in [
        &[b"PX" as &[u8], b"1500"] as &[&[u8]],
        &[b"NX", b"PX", b"1500"],
        &[b"EX", b"1"],
    ] {
        let mut setup = Setup::new(true, true);
        learn_pttl(&mut setup);
        let mut args: Vec<&[u8]> = vec![b"SET", b"key", b"value"];
        args.extend(options);
        assert_eq!(setup.send(&args), "+OK\r\n", "{options:?}");
        assert_eq!(setup.get("key"), "$5\r\nvalue\r\n", "{options:?}");
        assert_eq!(setup.get("key"), "$5\r\nvalue\r\n", "{options:?}");
        std::thread::sleep(Duration::from_millis(1700));
        assert_eq!(setup.get("key"), "$-1\r\n", "{options:?}");
    }
}

/// A conditional SET the backend did not store leaves the local cache
/// answering what the backend holds.
#[test]
fn local_cache_does_not_answer_a_set_that_was_not_stored() {
    let mut setup = Setup::new(true, true);
    learn_pttl(&mut setup);
    assert_eq!(setup.send(&[b"SET", b"key", b"old"]), "+OK\r\n");
    assert_eq!(setup.get("key"), "$3\r\nold\r\n");

    assert_eq!(setup.send(&[b"SET", b"key", b"new", b"NX"]), "$-1\r\n");
    assert_eq!(setup.get("key"), "$3\r\nold\r\n");
    assert_eq!(
        setup.send(&[b"SET", b"key", b"new", b"NX", b"EX", b"100"]),
        "$-1\r\n"
    );
    assert_eq!(setup.get("key"), "$3\r\nold\r\n");

    assert_eq!(setup.send(&[b"SET", b"missing", b"new", b"XX"]), "$-1\r\n");
    assert_eq!(setup.get("missing"), "$-1\r\n");

    assert_eq!(setup.send(&[b"SET", b"key", b"new", b"XX"]), "+OK\r\n");
    assert_eq!(setup.get("key"), "$3\r\nnew\r\n");
}

/// A key with no expiry is answered from the local cache after the first
/// read from a node known to answer PTTL.
#[test]
fn local_cache_answers_a_key_without_expiry() {
    let mut setup = Setup::new(true, true);
    learn_pttl(&mut setup);
    assert_eq!(setup.send(&[b"SET", b"key", b"value"]), "+OK\r\n");
    assert_eq!(setup.get("key"), "$5\r\nvalue\r\n");
    assert_eq!(setup.get("key"), "$5\r\nvalue\r\n");
    assert_eq!(commands_named(b"GET").len(), 1);
}

/// Values from a backend that does not answer PTTL are not kept, since
/// their expiry is unknown.
#[test]
fn local_cache_skips_a_backend_without_pttl() {
    let mut setup = Setup::new(true, false);
    assert_eq!(setup.send(&[b"SET", b"key", b"value"]), "+OK\r\n");
    assert_eq!(setup.get("key"), "$5\r\nvalue\r\n");
    wait_for_pttl();
    assert_eq!(setup.get("key"), "$5\r\nvalue\r\n");
    assert_eq!(setup.get("key"), "$5\r\nvalue\r\n");
    assert_eq!(commands_named(b"GET").len(), 3);
}

// ── PTTL probe ──────────────────────────────────────────────────────

fn hold_next(name: &[u8], gate: u32) {
    backend().hold_next.push((name.to_vec(), gate));
}

fn release(gate: u32) {
    backend().released.insert(gate);
}

fn wait_for_arrival(gate: u32) {
    wait_until("a held command", || backend().arrived.contains(&gate));
}

/// Wait until the backend has received a PTTL.
fn wait_for_pttl() {
    wait_until("a PTTL", || !commands_named(b"PTTL").is_empty());
}

/// With the cache off, no PTTL is sent.
#[test]
fn no_pttl_with_the_cache_off() {
    let mut setup = Setup::new(false, true);
    assert_eq!(setup.send(&[b"SET", b"key", b"value"]), "+OK\r\n");
    assert_eq!(setup.get("key"), "$5\r\nvalue\r\n");
    assert_eq!(setup.get("key"), "$5\r\nvalue\r\n");
    assert!(commands_named(b"PTTL").is_empty());
    assert_eq!(commands_named(b"GET").len(), 2);
}

/// A backend that never answers PTTL does not hold up any command.
#[test]
fn a_backend_that_never_answers_pttl_does_not_stall_commands() {
    let mut setup = Setup::with_pttl(true, Pttl::Silent);
    assert_eq!(setup.send(&[b"PING"]), "+PONG\r\n");
    assert_eq!(setup.send(&[b"SET", b"key", b"value"]), "+OK\r\n");
    assert_eq!(setup.get("key"), "$5\r\nvalue\r\n");
    wait_for_pttl();
    // The probe is outstanding for a second. GETs do not wait for it, and
    // none starts another.
    let start = Instant::now();
    for _ in 0..5 {
        assert_eq!(setup.get("key"), "$5\r\nvalue\r\n");
    }
    assert!(
        start.elapsed() < Duration::from_millis(800),
        "{:?}",
        start.elapsed()
    );
    assert_eq!(commands_named(b"PTTL").len(), 1);
    // A client that connects now is not held up either.
    let mut other = setup.connect();
    assert_eq!(send(&mut other, &[b"PING"]), "+PONG\r\n");
    assert_eq!(send(&mut other, &[b"GET", b"key"]), "$5\r\nvalue\r\n");
}

/// A backend that closes the connection on PTTL stays usable.
#[test]
fn a_backend_that_closes_on_pttl_stays_usable() {
    let mut setup = Setup::with_pttl(true, Pttl::Close);
    assert_eq!(setup.send(&[b"SET", b"key", b"value"]), "+OK\r\n");
    for _ in 0..3 {
        assert_eq!(setup.get("key"), "$5\r\nvalue\r\n");
        wait_for_pttl();
    }
    assert_eq!(setup.send(&[b"SET", b"key", b"other"]), "+OK\r\n");
    assert_eq!(setup.get("key"), "$5\r\nother\r\n");
    assert_eq!(commands_named(b"PTTL").len(), 1);
}

/// The probe is per node for the process, not per client connection: a
/// backend without PTTL is asked once however many clients read from it.
#[test]
fn a_backend_without_pttl_is_probed_once_for_many_clients() {
    let mut setup = Setup::new(true, false);
    assert_eq!(setup.send(&[b"SET", b"key", b"value"]), "+OK\r\n");
    for _ in 0..20 {
        let mut client = setup.connect();
        assert_eq!(send(&mut client, &[b"GET", b"key"]), "$5\r\nvalue\r\n");
        wait_for_pttl();
    }
    assert_eq!(commands_named(b"PTTL").len(), 1);
    assert_eq!(commands_named(b"GET").len(), 20);
}

/// The probe uses the key of the GET, so an ACL that limits keys does not
/// refuse it for a key the client may read, and a refusal for another key
/// does not turn the cache off.
#[test]
fn the_probe_uses_the_key_of_the_get() {
    let mut setup = Setup::with_pttl(true, Pttl::OnlyPrefix("app:"));
    assert_eq!(setup.send(&[b"SET", b"app:key", b"value"]), "+OK\r\n");
    get_until_kept(&mut setup, "app:key", "$5\r\nvalue\r\n");
    assert_eq!(commands_named(b"PTTL")[0][1], b"app:key");
}

/// A `-LOADING` reply does not turn the cache off.
#[test]
fn loading_does_not_turn_the_cache_off() {
    let mut setup = Setup::new(true, true);
    assert_eq!(setup.send(&[b"SET", b"key", b"value"]), "+OK\r\n");
    backend().loading = 1;
    assert!(setup.get("key").starts_with("-ERR redis error: LOADING"));
    get_until_kept(&mut setup, "key", "$5\r\nvalue\r\n");
}

/// A refused PTTL in the GET and PTTL pipeline answers the GET's value, and
/// a GET's own error still comes back.
#[test]
fn a_refused_pttl_in_the_pipeline_answers_the_get() {
    let mut setup = Setup::new(true, true);
    learn_pttl(&mut setup);
    backend().pttl = Pttl::OnlyPrefix("app:");
    assert_eq!(setup.send(&[b"SET", b"key", b"value"]), "+OK\r\n");
    assert_eq!(setup.get("key"), "$5\r\nvalue\r\n");
    assert!(
        setup
            .get("list:x")
            .starts_with("-ERR redis error: WRONGTYPE"),
        "the GET's error"
    );
    // NOPERM is not "does not answer": a key it allows is still kept.
    assert_eq!(setup.send(&[b"SET", b"app:k", b"v"]), "+OK\r\n");
    assert_eq!(setup.get("app:k"), "$1\r\nv\r\n");
    let gets = commands_named(b"GET").len();
    assert_eq!(setup.get("app:k"), "$1\r\nv\r\n");
    assert_eq!(commands_named(b"GET").len(), gets);
}

/// A node that answered PTTL and is replaced by one that does not, such as
/// crucible-server up to 0.5.1, still answers GETs, and its values are no longer kept.
#[test]
fn a_node_that_stops_answering_pttl_is_passed_through() {
    let mut setup = Setup::new(true, true);
    learn_pttl(&mut setup);
    backend().pttl = Pttl::Unknown;
    assert_eq!(setup.send(&[b"SET", b"key", b"value"]), "+OK\r\n");
    for _ in 0..3 {
        assert_eq!(setup.get("key"), "$5\r\nvalue\r\n");
    }
    // The pipelined PTTL that was refused, then none.
    assert_eq!(commands_named(b"PTTL").len(), 1);
}

/// A node that answered PTTL and is replaced by one that closes on it still
/// answers GETs.
#[test]
fn a_node_that_starts_closing_on_pttl_still_answers() {
    let mut setup = Setup::new(true, true);
    learn_pttl(&mut setup);
    backend().pttl = Pttl::Close;
    assert_eq!(setup.send(&[b"SET", b"key", b"value"]), "+OK\r\n");
    for _ in 0..3 {
        assert_eq!(setup.get("key"), "$5\r\nvalue\r\n");
    }
}

/// A GET that read the old value before a SET and whose reply arrives while
/// the SET is in flight does not leave the old value in the local cache.
#[test]
fn a_get_in_flight_during_a_set_does_not_keep_the_old_value() {
    let mut setup = Setup::new(true, true);
    learn_pttl(&mut setup);
    assert_eq!(setup.send(&[b"SET", b"key", b"old"]), "+OK\r\n");

    let mut reader = setup.connect();
    hold_next(b"GET", 1);
    write_command(&mut reader, &[b"GET", b"key"]);
    wait_for_arrival(1);

    hold_next(b"SET", 2);
    write_command(&mut setup.stream, &[b"SET", b"key", b"new"]);
    wait_for_arrival(2);

    // The GET read "old" before the SET; its reply, and the PTTL after it,
    // reach the proxy now, and it keeps "old".
    release(1);
    assert_eq!(read_reply(&mut reader), "$3\r\nold\r\n");
    release(2);
    assert_eq!(read_reply(&mut setup.stream), "+OK\r\n");

    assert_eq!(setup.get("key"), "$3\r\nnew\r\n");
    assert_eq!(send(&mut reader, &[b"GET", b"key"]), "$3\r\nnew\r\n");
}

/// The time the PTTL reply took is taken off the TTL the local cache gives
/// the value.
#[test]
fn the_wait_for_pttl_is_taken_off_the_local_ttl() {
    let mut setup = Setup::new(true, true);
    learn_pttl(&mut setup);
    assert_eq!(
        setup.send(&[b"SET", b"key", b"value", b"PX", b"1800"]),
        "+OK\r\n"
    );
    // The backend reads PTTL as about 1800 ms and answers 1000 ms later,
    // when the key has about 800 ms left: too little to keep.
    hold_next(b"PTTL", 1);
    let releaser = std::thread::spawn(|| {
        wait_for_arrival(1);
        std::thread::sleep(Duration::from_millis(1000));
        release(1);
    });
    assert_eq!(setup.get("key"), "$5\r\nvalue\r\n");
    releaser.join().unwrap();
    let gets = commands_named(b"GET").len();
    // The key may have expired at the backend by now.
    setup.get("key");
    assert_eq!(commands_named(b"GET").len(), gets + 1, "not kept");
}

/// A SET with a value larger than one send buffer reaches the backend whole,
/// with and without options.
#[test]
fn a_large_set_reaches_the_backend() {
    let mut setup = Setup::new(false, true);
    let value: Vec<u8> = (0..100 * 1024).map(|i| (i % 251) as u8).collect();
    for options in [&[] as &[&[u8]], &[b"NX", b"EX", b"100"], &[b"XX"]] {
        let mut args: Vec<&[u8]> = vec![b"SET", b"key", &value];
        args.extend(options);
        assert_eq!(setup.send(&args), "+OK\r\n", "{options:?}");
        assert_eq!(
            backend().store.get(b"key".as_slice()).map(|(v, _)| v.len()),
            Some(value.len()),
            "{options:?}"
        );
        assert!(backend().store[b"key".as_slice()].0 == value);
        if options.first() == Some(&b"NX".as_slice()) {
            continue;
        }
        backend().store.clear();
    }
}

// ── Clients that disconnect ─────────────────────────────────────────

/// A SET the backend applied removes the key from the local cache when its
/// client closes the connection before the reply.
#[test]
fn a_set_whose_client_disconnects_removes_the_key() {
    let mut setup = Setup::new(true, true);
    learn_pttl(&mut setup);
    assert_eq!(setup.send(&[b"SET", b"key", b"old"]), "+OK\r\n");
    get_until_kept(&mut setup, "key", "$3\r\nold\r\n");

    let mut writer = setup.connect();
    hold_next(b"SET", 1);
    write_command(&mut writer, &[b"SET", b"key", b"new"]);
    // The backend has stored "new"; its reply is held.
    wait_for_arrival(1);
    drop(writer);
    std::thread::sleep(Duration::from_millis(300));
    release(1);

    assert_eq!(setup.get("key"), "$3\r\nnew\r\n");
}

/// Clients that send one GET and close before the probe is answered still
/// make the node known, and leave no backend connection open.
#[test]
fn clients_that_send_one_get_fill_the_local_cache() {
    let mut setup = Setup::new(true, true);
    assert_eq!(setup.send(&[b"SET", b"key", b"value"]), "+OK\r\n");
    hold_next(b"PTTL", 1);
    let mut client = setup.connect();
    assert_eq!(send(&mut client, &[b"GET", b"key"]), "$5\r\nvalue\r\n");
    wait_for_arrival(1);
    drop(client);
    std::thread::sleep(Duration::from_millis(50));
    release(1);

    wait_until("a client's GET to be answered locally", || {
        let gets = commands_named(b"GET").len();
        let mut client = setup.connect();
        assert_eq!(send(&mut client, &[b"GET", b"key"]), "$5\r\nvalue\r\n");
        commands_named(b"GET").len() == gets
    });
    // The connection of `setup.stream`, which sent the SET, stays open.
    wait_until("the other backend connections to close", || {
        OPEN_CONNECTIONS.load(Ordering::SeqCst) <= 1
    });
}

/// A GET that read the old value before a SET, and cached it while the SET was
/// in flight, does not leave it there when the SET's client disconnects before
/// the reply.
#[test]
fn a_set_whose_client_disconnects_removes_a_value_cached_meanwhile() {
    let mut setup = Setup::new(true, true);
    learn_pttl(&mut setup);
    assert_eq!(setup.send(&[b"SET", b"key", b"old"]), "+OK\r\n");

    hold_next(b"GET", 1);
    write_command(&mut setup.stream, &[b"GET", b"key"]);
    wait_for_arrival(1);

    let mut writer = setup.connect();
    hold_next(b"SET", 2);
    write_command(&mut writer, &[b"SET", b"key", b"new"]);
    wait_for_arrival(2);

    // The GET keeps "old" after the SET deleted the key.
    release(1);
    assert_eq!(read_reply(&mut setup.stream), "$3\r\nold\r\n");
    drop(writer);
    std::thread::sleep(Duration::from_millis(300));
    release(2);

    wait_until("the old value to be removed", || {
        setup.get("key") == "$3\r\nnew\r\n"
    });
}
