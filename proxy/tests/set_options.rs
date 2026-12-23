//! What the proxy sends to the backend for a SET, and what its local cache
//! answers after a SET with a condition or an expiry.
//!
//! The backend is a small in-process RESP server that keeps keys with their
//! expiries and logs every command it receives. Its state is process-global,
//! so the tests in this binary hold `TEST_MUTEX`, as `run_async`'s config
//! channel requires anyway.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use proxy::async_worker::run_async;
use ringline::{AsyncEventHandler, ConnCtx, RinglineBuilder};

static TEST_MUTEX: Mutex<()> = Mutex::new(());

// ── Fake backend ────────────────────────────────────────────────────

struct Backend {
    store: BTreeMap<Vec<u8>, (Vec<u8>, Option<Instant>)>,
    /// Every command received, as its arguments.
    log: Vec<Vec<Vec<u8>>>,
    /// Whether PTTL is answered; crucible-server does not answer it.
    answers_pttl: bool,
}

static BACKEND: Mutex<Backend> = Mutex::new(Backend {
    store: BTreeMap::new(),
    log: Vec::new(),
    answers_pttl: true,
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

fn execute(args: Vec<Vec<u8>>) -> Vec<u8> {
    let mut b = backend();
    b.log.push(args.clone());
    let now = Instant::now();
    b.store
        .retain(|_, (_, expires)| expires.is_none_or(|at| at > now));
    let name = args[0].to_ascii_uppercase();
    match name.as_slice() {
        b"GET" => match b.store.get(&args[1]) {
            Some((value, _)) => bulk(value),
            None => b"$-1\r\n".to_vec(),
        },
        b"PTTL" if b.answers_pttl => {
            let ms = match b.store.get(&args[1]) {
                None => -2,
                Some((_, None)) => -1,
                Some((_, Some(at))) => at.saturating_duration_since(now).as_millis() as i64,
            };
            format!(":{ms}\r\n").into_bytes()
        }
        b"SET" => {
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
                    _ => return b"-ERR syntax error\r\n".to_vec(),
                }
            }
            if (nx && xx) || (ex.is_some() && px.is_some()) {
                return b"-ERR syntax error\r\n".to_vec();
            }
            let exists = b.store.contains_key(&args[1]);
            if (nx && exists) || (xx && !exists) {
                return b"$-1\r\n".to_vec();
            }
            let ttl = ex
                .map(Duration::from_secs)
                .or(px.map(Duration::from_millis));
            b.store
                .insert(args[1].clone(), (args[2].clone(), ttl.map(|t| now + t)));
            b"+OK\r\n".to_vec()
        }
        _ => b"-ERR unknown command\r\n".to_vec(),
    }
}

struct FakeRedis;

impl AsyncEventHandler for FakeRedis {
    #[allow(clippy::manual_async_fn)]
    fn on_accept(&self, conn: ConnCtx) -> impl Future<Output = ()> + 'static {
        async move {
            loop {
                let n = conn
                    .with_data(|data| {
                        let mut consumed = 0;
                        while let Some((args, len)) = parse_command(&data[consumed..]) {
                            let _ = conn.send_nowait(&execute(args));
                            consumed += len;
                        }
                        ringline::ParseResult::Consumed(consumed)
                    })
                    .await;
                if n == 0 {
                    break;
                }
            }
        }
    }

    fn create_for_worker(_id: usize) -> Self {
        FakeRedis
    }
}

// ── Harness ─────────────────────────────────────────────────────────

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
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

/// A fake backend and a proxy in front of it, stopped on drop.
struct Setup {
    stream: TcpStream,
    proxy_shutdown: Arc<AtomicBool>,
    proxy: Option<std::thread::JoinHandle<()>>,
    backend_shutdown: ringline::ShutdownHandle,
    backend: Vec<std::thread::JoinHandle<Result<(), ringline::Error>>>,
    _lock: std::sync::MutexGuard<'static, ()>,
}

impl Setup {
    fn new(cache_enabled: bool, answers_pttl: bool) -> Self {
        let lock = TEST_MUTEX.lock().unwrap_or_else(|e| e.into_inner());
        {
            let mut b = backend();
            b.store.clear();
            b.log.clear();
            b.answers_pttl = answers_pttl;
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
        wait_for_server(&backend_addr);

        let proxy_port = free_port();
        let proxy_config: proxy::Config = toml::from_str(&format!(
            r#"
[proxy]
listen = "127.0.0.1:{proxy_port}"

[backend]
nodes = ["{backend_addr}"]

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
        wait_for_server(&proxy_addr);

        // Connections made by wait_for_server never sent a command, so the
        // backend has not been reached yet.
        let stream = TcpStream::connect(&proxy_addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        Setup {
            stream,
            proxy_shutdown,
            proxy: Some(proxy),
            backend_shutdown,
            backend,
            _lock: lock,
        }
    }

    /// Send a command to the proxy and read one complete reply.
    fn send(&mut self, args: &[&[u8]]) -> String {
        let mut req = format!("*{}\r\n", args.len()).into_bytes();
        for arg in args {
            req.extend_from_slice(&bulk(arg));
        }
        self.stream.write_all(&req).unwrap();
        let mut reply = Vec::new();
        let mut buf = [0u8; 4096];
        while !reply_complete(&reply) {
            let n = self.stream.read(&mut buf).unwrap();
            assert!(n > 0, "proxy closed the connection");
            reply.extend_from_slice(&buf[..n]);
        }
        String::from_utf8(reply).unwrap()
    }

    fn get(&mut self, key: &str) -> String {
        self.send(&[b"GET", key.as_bytes()])
    }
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
/// read.
#[test]
fn local_cache_answers_a_key_without_expiry() {
    let mut setup = Setup::new(true, true);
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
    assert_eq!(setup.get("key"), "$5\r\nvalue\r\n");
    assert_eq!(commands_named(b"GET").len(), 2);
}
