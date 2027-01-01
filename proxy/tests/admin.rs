//! The proxy's admin server: `[metrics] address` serves `/health`, `/ready`
//! and `/metrics`; without it nothing listens; an address that cannot be bound
//! fails the start.
//!
//! The tests are serialized: `run_async` passes its config to the workers
//! through a global channel, and `no_admin_server_without_an_address` looks
//! for the admin thread of the whole process.

use std::future::Future;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use proxy::async_worker::Tuning;
use ringline::{AsyncEventHandler, ConnCtx, RinglineBuilder};

mod common;

use common::PortReservation;

static TEST_MUTEX: Mutex<()> = Mutex::new(());

type ProxyResult = Result<(), String>;

/// Whether the fake backend leaves commands unanswered.
static SILENT: AtomicBool = AtomicBool::new(false);

/// The names of the commands the fake backends received, in upper case.
static RECEIVED: Mutex<Vec<Vec<u8>>> = Mutex::new(Vec::new());

fn received() -> std::sync::MutexGuard<'static, Vec<Vec<u8>>> {
    RECEIVED.lock().unwrap_or_else(|e| e.into_inner())
}

/// How many commands named `name` the fake backends received.
fn received_count(name: &[u8]) -> usize {
    received().iter().filter(|n| n.as_slice() == name).count()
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

/// The fake backend's reply to `args`: a GET finds `v`, every key of an
/// MGET too, a PTTL says the key has no expiry, anything else is `+OK`.
fn reply(args: &[Vec<u8>]) -> Vec<u8> {
    match &args[0].to_ascii_uppercase()[..] {
        b"GET" => b"$1\r\nv\r\n".to_vec(),
        b"MGET" => {
            let mut out = format!("*{}\r\n", args.len() - 1).into_bytes();
            for _ in 1..args.len() {
                out.extend_from_slice(b"$1\r\nv\r\n");
            }
            out
        }
        b"PTTL" => b":-1\r\n".to_vec(),
        _ => b"+OK\r\n".to_vec(),
    }
}

/// A backend that records each command, and answers it unless [`SILENT`].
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
                            received().push(args[0].to_ascii_uppercase());
                            if !SILENT.load(Ordering::SeqCst) {
                                let _ = conn.send_nowait(&reply(&args));
                            }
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

struct Backend {
    addr: SocketAddr,
    _port: PortReservation,
    shutdown: ringline::ShutdownHandle,
    handles: Vec<JoinHandle<Result<(), ringline::Error>>>,
}

impl Backend {
    fn start() -> Self {
        let port = PortReservation::new();
        let addr = port.addr();
        let config = common::ringline_config()
            .sq_entries(64)
            .recv_buffer(64, 4096)
            .max_connections(64)
            .send_pool(64, 16384)
            .build()
            .unwrap();
        let (shutdown, handles) = RinglineBuilder::new(config)
            .bind(addr)
            .launch::<FakeRedis>()
            .expect("backend launch failed");
        common::wait_for_listener(&addr.to_string(), || {
            handles.iter().all(|h| h.is_finished())
        });
        Backend {
            addr,
            _port: port,
            shutdown,
            handles,
        }
    }

    fn stop(self) {
        self.shutdown.shutdown();
        for h in self.handles {
            let _ = h.join();
        }
    }
}

fn proxy_config(listen: u16, backend: SocketAddr, metrics: Option<SocketAddr>) -> proxy::Config {
    config_with(listen, &[backend], metrics, false)
}

/// The proxy's config, with `nodes` as its backends and, if `cache`, its
/// local cache enabled.
fn config_with(
    listen: u16,
    nodes: &[SocketAddr],
    metrics: Option<SocketAddr>,
    cache: bool,
) -> proxy::Config {
    let metrics = match metrics {
        Some(addr) => format!("[metrics]\naddress = \"{addr}\"\n"),
        None => String::new(),
    };
    let nodes = nodes
        .iter()
        .map(|n| format!("\"{n}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let toml_str = format!(
        r#"
[proxy]
listen = "127.0.0.1:{listen}"

[backend]
nodes = [{nodes}]
pool_size = 1
read_timeout_ms = 30000

[workers]
threads = 1

[cache]
enabled = {cache}

[uring]
buffer_size = 4096
buffer_count = 64
sq_depth = 64

[shutdown]
drain_timeout_secs = 5

{metrics}
"#
    );
    toml::from_str(&toml_str).expect("proxy config")
}

fn start_proxy(config: proxy::Config, shutdown: Arc<AtomicBool>) -> JoinHandle<ProxyResult> {
    start_tuned(config, shutdown, Tuning::default())
}

fn start_tuned(
    config: proxy::Config,
    shutdown: Arc<AtomicBool>,
    tuning: Tuning,
) -> JoinHandle<ProxyResult> {
    std::thread::spawn(move || {
        proxy::async_worker::run_async_tuned(&config, shutdown, tuning).map_err(|e| e.to_string())
    })
}

/// `GET path` over HTTP/1.1: the status and the body.
fn http_get(addr: SocketAddr, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    let status = response
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    (status, body)
}

/// Send one command and read its one-line reply.
fn command(stream: &mut TcpStream, cmd: &[u8]) -> String {
    stream.write_all(cmd).unwrap();
    let mut buf = Vec::new();
    let mut byte = [0u8; 1];
    while !buf.ends_with(b"\r\n") {
        assert_eq!(stream.read(&mut byte).unwrap(), 1, "connection closed");
        buf.push(byte[0]);
    }
    String::from_utf8(buf).unwrap()
}

/// The value of the unlabelled metric `name` in a `/metrics` body.
fn value(body: &str, name: &str) -> Option<i64> {
    body.lines().find_map(|l| {
        let (n, v) = l.split_once(' ')?;
        (n == name).then(|| v.parse().ok())?
    })
}

/// Names of this process's threads.
fn thread_names() -> Vec<String> {
    std::fs::read_dir("/proc/self/task")
        .unwrap()
        .filter_map(|t| std::fs::read_to_string(t.ok()?.path().join("comm")).ok())
        .map(|n| n.trim().to_string())
        .collect()
}

#[test]
fn metrics_and_health_are_served() {
    let _lock = TEST_MUTEX.lock().unwrap_or_else(|e| e.into_inner());
    let backend = Backend::start();
    let listen_port = PortReservation::new();
    let listen = listen_port.port();
    let admin_port = PortReservation::new();
    let admin = admin_port.addr();
    let shutdown = Arc::new(AtomicBool::new(false));
    let proxy = start_proxy(
        proxy_config(listen, backend.addr, Some(admin)),
        Arc::clone(&shutdown),
    );
    let proxy_addr: SocketAddr = format!("127.0.0.1:{listen}").parse().unwrap();
    common::wait_for_proxy(&proxy_addr.to_string(), || proxy.is_finished());
    common::wait_for_listener(&admin.to_string(), || proxy.is_finished());

    // What `no_admin_server_without_an_address` looks for.
    assert!(thread_names().iter().any(|n| n == "admin"));
    assert_eq!(http_get(admin, "/health"), (200, "OK".to_string()));
    assert_eq!(http_get(admin, "/ready"), (200, "OK".to_string()));

    let (status, before) = http_get(admin, "/metrics");
    assert_eq!(status, 200);

    let mut client = TcpStream::connect(proxy_addr).unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    assert_eq!(command(&mut client, b"*1\r\n$4\r\nPING\r\n"), "+PONG\r\n");
    assert_eq!(
        command(&mut client, b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"),
        "+OK\r\n"
    );

    let (status, body) = http_get(admin, "/metrics");
    assert_eq!(status, 200);
    // The server's format: a `# TYPE` line, then the value.
    for (name, kind) in [
        ("proxy_client_connections", "gauge"),
        ("proxy_client_commands", "counter"),
        ("proxy_parse_errors", "counter"),
        ("proxy_backend_requests", "counter"),
        ("proxy_backend_responses", "counter"),
        ("proxy_cache_hits", "counter"),
        ("proxy_cache_misses", "counter"),
        ("proxy_cache_set_errors", "counter"),
        ("ringline_connections_accepted", "counter"),
        ("ringline_bytes_received", "counter"),
    ] {
        let want = format!("# TYPE {name} {kind}\n{name} ");
        assert!(body.contains(&want), "missing {name}\n{body}");
    }
    let grew = |name: &str| value(&body, name).unwrap() - value(&before, name).unwrap();
    assert_eq!(grew("proxy_client_commands"), 2, "{body}");
    assert_eq!(grew("proxy_backend_requests"), 1, "{body}");
    assert_eq!(grew("proxy_backend_responses"), 1, "{body}");
    assert!(
        value(&body, "proxy_client_connections").unwrap() >= 1,
        "{body}"
    );
    assert!(grew("ringline_connections_accepted") >= 1, "{body}");

    drop(client);
    shutdown.store(true, Ordering::SeqCst);
    proxy.join().unwrap().unwrap();
    assert!(
        TcpStream::connect(admin).is_err(),
        "the admin server outlived the proxy"
    );
    backend.stop();
}

#[test]
fn no_admin_server_without_an_address() {
    let _lock = TEST_MUTEX.lock().unwrap_or_else(|e| e.into_inner());
    let config: proxy::Config =
        toml::from_str("[backend]\nnodes = [\"127.0.0.1:6380\"]\n").unwrap();
    assert_eq!(config.metrics.address, None);

    let backend = Backend::start();
    let listen_port = PortReservation::new();
    let listen = listen_port.port();
    let shutdown = Arc::new(AtomicBool::new(false));
    let proxy = start_proxy(
        proxy_config(listen, backend.addr, None),
        Arc::clone(&shutdown),
    );
    common::wait_for_proxy(&format!("127.0.0.1:{listen}"), || proxy.is_finished());
    let threads = thread_names();
    assert!(
        !threads.iter().any(|n| n == "admin"),
        "an admin thread runs: {threads:?}"
    );

    shutdown.store(true, Ordering::SeqCst);
    proxy.join().unwrap().unwrap();
    backend.stop();
}

#[test]
fn an_address_that_cannot_be_bound_fails_the_start() {
    let _lock = TEST_MUTEX.lock().unwrap_or_else(|e| e.into_inner());
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let admin = taken.local_addr().unwrap();
    let listen_port = PortReservation::new();
    let listen = listen_port.port();
    // No backend is needed: the start fails before any connection is made.
    let backend: SocketAddr = "127.0.0.1:1".parse().unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let proxy = start_proxy(
        proxy_config(listen, backend, Some(admin)),
        Arc::clone(&shutdown),
    );
    let start = Instant::now();
    while !proxy.is_finished() {
        if start.elapsed() > Duration::from_secs(30) {
            shutdown.store(true, Ordering::SeqCst);
            panic!("the proxy started with its admin address taken");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let err = proxy.join().unwrap().unwrap_err();
    assert!(
        err.contains("admin server") && err.contains(&admin.to_string()),
        "{err}"
    );
    assert!(
        TcpStream::connect(("127.0.0.1", listen)).is_err(),
        "the proxy listens for clients though it failed"
    );
    drop(taken);
}

/// A proxy with an admin server, in front of `nodes` fake backends.
///
/// Dropped, as when a test fails, it stops them, so that a test that fails
/// leaves no admin server for the next one to find.
struct Running {
    backends: Vec<Backend>,
    proxy: Option<JoinHandle<ProxyResult>>,
    shutdown: Arc<AtomicBool>,
    addr: SocketAddr,
    admin: SocketAddr,
    _ports: [PortReservation; 2],
}

impl Running {
    fn start(nodes: usize, cache: bool) -> Self {
        Self::start_tuned(nodes, cache, Tuning::default())
    }

    fn start_tuned(nodes: usize, cache: bool, tuning: Tuning) -> Self {
        SILENT.store(false, Ordering::SeqCst);
        received().clear();
        let backends: Vec<Backend> = (0..nodes).map(|_| Backend::start()).collect();
        let addrs: Vec<SocketAddr> = backends.iter().map(|b| b.addr).collect();
        let listen_port = PortReservation::new();
        let admin_port = PortReservation::new();
        let addr = listen_port.addr();
        let admin = admin_port.addr();
        let shutdown = Arc::new(AtomicBool::new(false));
        let proxy = start_tuned(
            config_with(addr.port(), &addrs, Some(admin), cache),
            Arc::clone(&shutdown),
            tuning,
        );
        common::wait_for_proxy(&addr.to_string(), || proxy.is_finished());
        common::wait_for_listener(&admin.to_string(), || proxy.is_finished());
        Running {
            backends,
            proxy: Some(proxy),
            shutdown,
            addr,
            admin,
            _ports: [listen_port, admin_port],
        }
    }

    fn client(&self) -> TcpStream {
        let client = TcpStream::connect(self.addr).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        client
    }

    fn metrics(&self) -> Metrics {
        let (status, body) = http_get(self.admin, "/metrics");
        assert_eq!(status, 200);
        Metrics(body)
    }

    /// Wait up to 10 seconds for `done` to hold of the metrics; the last
    /// metrics read.
    fn wait_for(&self, done: impl Fn(&Metrics) -> bool) -> Metrics {
        let start = Instant::now();
        loop {
            let m = self.metrics();
            if done(&m) || start.elapsed() > Duration::from_secs(10) {
                return m;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    /// Stop the proxy and the backends; the proxy must end without an error.
    fn stop(mut self) {
        let result = self.halt();
        result.unwrap();
    }

    fn halt(&mut self) -> ProxyResult {
        SILENT.store(false, Ordering::SeqCst);
        self.shutdown.store(true, Ordering::SeqCst);
        let result = match self.proxy.take() {
            Some(proxy) => proxy
                .join()
                .unwrap_or_else(|_| Err("the proxy panicked".into())),
            None => Ok(()),
        };
        for backend in self.backends.drain(..) {
            backend.stop();
        }
        result
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.halt();
    }
}

/// A `/metrics` body.
struct Metrics(String);

impl Metrics {
    fn get(&self, name: &str) -> i64 {
        value(&self.0, name).unwrap_or_else(|| panic!("no {name}\n{}", self.0))
    }

    /// How much each of `names` grew since `before`.
    fn grew<const N: usize>(&self, before: &Metrics, names: [&str; N]) -> [i64; N] {
        names.map(|name| self.get(name) - before.get(name))
    }
}

/// Wait up to 10 seconds for `done`.
fn wait_until(done: impl Fn() -> bool) -> bool {
    let start = Instant::now();
    while !done() {
        if start.elapsed() > Duration::from_secs(10) {
            return false;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    true
}

const GET_K: &[u8] = b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n";

#[test]
fn a_request_is_counted_when_it_is_sent() {
    let _lock = TEST_MUTEX.lock().unwrap_or_else(|e| e.into_inner());
    let running = Running::start(1, false);
    SILENT.store(true, Ordering::SeqCst);
    let before = running.metrics();

    let mut client = running.client();
    client.write_all(GET_K).unwrap();
    assert!(
        wait_until(|| received_count(b"GET") == 1),
        "the backend got no GET"
    );
    // The backend has not answered, and `read_timeout_ms` is 30 s: the GET
    // is counted while it waits.
    let m = running.metrics();
    assert_eq!(
        m.grew(
            &before,
            ["proxy_backend_requests", "proxy_backend_responses"]
        ),
        [1, 0],
        "{}",
        m.0
    );

    // A client that leaves before the reply takes the GET's task with it;
    // the GET stays counted.
    drop(client);
    let m = running
        .wait_for(|m| m.get("proxy_client_connections") == before.get("proxy_client_connections"));
    assert_eq!(
        m.grew(
            &before,
            ["proxy_backend_requests", "proxy_backend_responses"]
        ),
        [1, 0],
        "{}",
        m.0
    );
    running.stop();
}

#[test]
fn a_closed_client_connection_is_no_longer_counted() {
    let _lock = TEST_MUTEX.lock().unwrap_or_else(|e| e.into_inner());
    let running = Running::start(1, false);
    let gauge = |m: &Metrics| m.get("proxy_client_connections");

    let mut client = running.client();
    assert_eq!(command(&mut client, b"*1\r\n$4\r\nPING\r\n"), "+PONG\r\n");
    // Compared with the value while the client is connected, not with one
    // read before: a connection of an earlier test's proxy, which is gone,
    // can still be taken off the gauge meanwhile.
    let open = gauge(&running.metrics());
    assert!(open >= 1, "the connection is not counted: {open}");

    drop(client);
    let m = running.wait_for(|m| gauge(m) < open);
    assert!(
        gauge(&m) < open,
        "the closed connection is still counted: {} while open, {} now",
        open,
        gauge(&m)
    );
    running.stop();
}

#[test]
fn refused_commands_and_quit_are_counted() {
    let _lock = TEST_MUTEX.lock().unwrap_or_else(|e| e.into_inner());
    let running = Running::start(1, false);
    let names = [
        "proxy_client_commands",
        "proxy_parse_errors",
        "proxy_backend_requests",
    ];
    let mut client = running.client();

    // A command the parser does not know.
    let before = running.metrics();
    let reply = command(&mut client, b"*1\r\n$7\r\nNOTACMD\r\n");
    assert!(reply.starts_with('-'), "{reply}");
    assert_eq!(running.metrics().grew(&before, names), [1, 1, 0]);

    // QUIT is a command, not an error.
    let before = running.metrics();
    assert_eq!(command(&mut client, b"*1\r\n$4\r\nQUIT\r\n"), "+OK\r\n");
    assert_eq!(running.metrics().grew(&before, names), [1, 0, 0]);
    drop(client);
    running.stop();
}

#[test]
fn a_request_over_the_size_limit_is_a_parse_error() {
    let _lock = TEST_MUTEX.lock().unwrap_or_else(|e| e.into_inner());
    let tuning = Tuning {
        max_request: 1024,
        ..Tuning::default()
    };
    let running = Running::start_tuned(1, false, tuning);
    let names = [
        "proxy_client_commands",
        "proxy_parse_errors",
        "proxy_backend_requests",
    ];
    let mut client = running.client();

    let before = running.metrics();
    let mut request = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$4096\r\n".to_vec();
    request.resize(request.len() + 2048, b'x');
    assert_eq!(command(&mut client, &request), "-ERR request too large\r\n");
    assert_eq!(running.metrics().grew(&before, names), [0, 1, 0]);
    drop(client);
    running.stop();
}

#[test]
fn the_local_cache_counts_hits_and_misses() {
    let _lock = TEST_MUTEX.lock().unwrap_or_else(|e| e.into_inner());
    let running = Running::start(1, true);
    let names = [
        "proxy_cache_hits",
        "proxy_cache_misses",
        "proxy_backend_requests",
        "proxy_backend_responses",
    ];
    let mut client = running.client();

    let before = running.metrics();
    assert_eq!(command(&mut client, GET_K), "$1\r\n");
    assert_eq!(command(&mut client, b""), "v\r\n");
    let m = running.metrics();
    assert_eq!(m.grew(&before, names), [0, 1, 1, 1], "{}", m.0);

    // The first GET probes whether the backend answers PTTL; once it has,
    // a GET is sent with its PTTL, the value read is kept, and the next GET
    // is answered from it.
    let start = Instant::now();
    loop {
        let before = running.metrics();
        assert_eq!(command(&mut client, GET_K), "$1\r\n");
        assert_eq!(command(&mut client, b""), "v\r\n");
        let m = running.metrics();
        match m.grew(&before, names) {
            [1, 0, 0, 0] => break,
            [0, 1, 1, 1] => {}
            grew => panic!("{grew:?}\n{}", m.0),
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "no GET was answered from the local cache"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    drop(client);
    running.stop();
}

#[test]
fn an_mget_counts_once_for_each_node_it_is_sent_to() {
    let _lock = TEST_MUTEX.lock().unwrap_or_else(|e| e.into_inner());
    let running = Running::start(2, false);
    let keys: Vec<String> = (0..32).map(|i| format!("key{i}")).collect();
    let mut request = format!("*{}\r\n$4\r\nMGET\r\n", keys.len() + 1);
    for key in &keys {
        request.push_str(&format!("${}\r\n{key}\r\n", key.len()));
    }
    let mut client = running.client();

    let before = running.metrics();
    assert_eq!(
        command(&mut client, request.as_bytes()),
        format!("*{}\r\n", keys.len())
    );
    for _ in &keys {
        assert_eq!(command(&mut client, b""), "$1\r\n");
        assert_eq!(command(&mut client, b""), "v\r\n");
    }
    let mgets = received_count(b"MGET") as i64;
    // 32 keys over 2 nodes: both get some.
    assert_eq!(mgets, 2);
    let m = running.metrics();
    assert_eq!(
        m.grew(
            &before,
            ["proxy_backend_requests", "proxy_backend_responses"]
        ),
        [mgets, mgets],
        "{}",
        m.0
    );
    drop(client);
    running.stop();
}

#[test]
fn a_metrics_section_without_an_address_starts_no_admin_server() {
    let config: proxy::Config =
        toml::from_str("[backend]\nnodes = [\"127.0.0.1:6380\"]\n\n[metrics]\n").unwrap();
    assert_eq!(config.metrics.address, None);
}

#[test]
fn the_admin_server_stops_when_the_launch_fails() {
    let _lock = TEST_MUTEX.lock().unwrap_or_else(|e| e.into_inner());
    // The proxy's listen address is taken, so ringline's launch fails after
    // the admin server has started.
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let listen = taken.local_addr().unwrap().port();
    let admin_port = PortReservation::new();
    let admin = admin_port.addr();
    let backend: SocketAddr = "127.0.0.1:1".parse().unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let proxy = start_proxy(
        proxy_config(listen, backend, Some(admin)),
        Arc::clone(&shutdown),
    );
    let start = Instant::now();
    while !proxy.is_finished() {
        if start.elapsed() > Duration::from_secs(30) {
            shutdown.store(true, Ordering::SeqCst);
            panic!("the proxy started with its listen address taken");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let err = proxy.join().unwrap().unwrap_err();
    assert!(!err.contains("admin server"), "{err}");
    // `admin::start` has bound the address before it returns, so a server
    // that was left running still accepts.
    assert!(
        TcpStream::connect(admin).is_err(),
        "the admin server outlived the failed start"
    );
    assert!(
        wait_until(|| !thread_names().iter().any(|n| n == "admin")),
        "the admin thread outlived the failed start"
    );
    drop(taken);
}
