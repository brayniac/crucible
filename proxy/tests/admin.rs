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

use ringline::{AsyncEventHandler, ConnCtx, RinglineBuilder};

static TEST_MUTEX: Mutex<()> = Mutex::new(());

type ProxyResult = Result<(), String>;

/// A backend that answers every command `+OK`.
struct OkBackend;

impl AsyncEventHandler for OkBackend {
    #[allow(clippy::manual_async_fn)]
    fn on_accept(&self, conn: ConnCtx) -> impl Future<Output = ()> + 'static {
        async move {
            loop {
                let n = conn
                    .with_data(|data| {
                        // One reply per command: each starts with `*`.
                        for _ in data.iter().filter(|&&b| b == b'*') {
                            let _ = conn.send_nowait(b"+OK\r\n");
                        }
                        ringline::ParseResult::Consumed(data.len())
                    })
                    .await;
                if n == 0 {
                    break;
                }
            }
        }
    }
    fn create_for_worker(_id: usize) -> Self {
        OkBackend
    }
}

/// A port free now, below the kernel's ephemeral range, held by no one: see
/// `free_port` in `async_proxy_test.rs`.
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
        if TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
    panic!("no free port below the ephemeral range");
}

struct Backend {
    addr: SocketAddr,
    shutdown: ringline::ShutdownHandle,
    handles: Vec<JoinHandle<Result<(), ringline::Error>>>,
}

impl Backend {
    fn start() -> Self {
        let addr: SocketAddr = format!("127.0.0.1:{}", free_port()).parse().unwrap();
        let config = ringline::ConfigBuilder::new()
            .workers(1)
            .pin_to_core(false)
            .sq_entries(64)
            .recv_buffer(64, 4096)
            .max_connections(64)
            .send_pool(64, 16384)
            .build()
            .unwrap();
        let (shutdown, handles) = RinglineBuilder::new(config)
            .bind(addr)
            .launch::<OkBackend>()
            .expect("backend launch failed");
        let start = Instant::now();
        while TcpStream::connect(addr).is_err() {
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "backend did not start"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        Backend {
            addr,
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
    let metrics = match metrics {
        Some(addr) => format!("[metrics]\naddress = \"{addr}\"\n"),
        None => String::new(),
    };
    let toml_str = format!(
        r#"
[proxy]
listen = "127.0.0.1:{listen}"

[backend]
nodes = ["{backend}"]
pool_size = 1
read_timeout_ms = 30000

[workers]
threads = 1

[cache]
enabled = false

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
    std::thread::spawn(move || proxy::run_async(&config, shutdown).map_err(|e| e.to_string()))
}

/// Wait until `addr` accepts, failing if the proxy exits first.
fn wait_for(addr: SocketAddr, proxy: &JoinHandle<ProxyResult>) {
    let start = Instant::now();
    while TcpStream::connect(addr).is_err() {
        assert!(
            !proxy.is_finished(),
            "the proxy exited before {addr} listened"
        );
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "{addr} did not listen within 60 s"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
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
    let listen = free_port();
    let admin: SocketAddr = format!("127.0.0.1:{}", free_port()).parse().unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let proxy = start_proxy(
        proxy_config(listen, backend.addr, Some(admin)),
        Arc::clone(&shutdown),
    );
    let proxy_addr: SocketAddr = format!("127.0.0.1:{listen}").parse().unwrap();
    wait_for(proxy_addr, &proxy);
    wait_for(admin, &proxy);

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
    let listen = free_port();
    let shutdown = Arc::new(AtomicBool::new(false));
    let proxy = start_proxy(
        proxy_config(listen, backend.addr, None),
        Arc::clone(&shutdown),
    );
    wait_for(format!("127.0.0.1:{listen}").parse().unwrap(), &proxy);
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
    let listen = free_port();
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
