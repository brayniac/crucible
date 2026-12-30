//! What the proxy does while it makes a new backend connection: the connect,
//! and the AUTH sent on it when `password` is set.
//!
//! - A node that never answers AUTH gives the client an error within
//!   `read_timeout_ms`.
//! - A client that disconnects while the proxy connects for it, or while the
//!   proxy waits on the AUTH, leaves no connection open to the node.
//!
//! Each fake node is a std TCP listener that logs the commands it receives,
//! counts its open connections and answers only the commands it is told to.
//! For the connect, the listener has a backlog of 0 and its one accept-queue
//! place is taken, so the kernel drops the proxy's SYN and the connect stays in
//! flight (SYN-SENT) until the test starts accepting: the window in which the
//! client leaves is as wide as the test wants.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::fd::FromRawFd;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use proxy::async_worker::run_async;

static TEST_MUTEX: Mutex<()> = Mutex::new(());

// ── Fake backend node ───────────────────────────────────────────────

#[derive(Default)]
struct Node {
    /// Every command received, as its arguments.
    log: Mutex<Vec<Vec<Vec<u8>>>>,
    /// Whether AUTH is answered `+OK`; if not, it is never answered.
    answer_auth: AtomicBool,
    /// Connections accepted.
    accepted: AtomicUsize,
    /// Connections open now.
    open: AtomicUsize,
    /// Set to accept connections; until then none is accepted.
    accepting: AtomicBool,
}

impl Node {
    fn commands_named(&self, name: &[u8]) -> usize {
        self.log
            .lock()
            .unwrap()
            .iter()
            .filter(|args| args[0].eq_ignore_ascii_case(name))
            .count()
    }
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

fn serve(mut stream: TcpStream, node: Arc<Node>) {
    node.open.fetch_add(1, Ordering::SeqCst);
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = match stream.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        buf.extend_from_slice(&chunk[..n]);
        while let Some((args, len)) = parse_command(&buf) {
            buf.drain(..len);
            let name = args[0].to_ascii_uppercase();
            node.log.lock().unwrap().push(args);
            let reply: &[u8] = match &name[..] {
                b"AUTH" if node.answer_auth.load(Ordering::SeqCst) => b"+OK\r\n",
                b"AUTH" => continue,
                b"GET" => b"$-1\r\n",
                _ => b"-ERR unknown command\r\n",
            };
            if stream.write_all(reply).is_err() {
                break;
            }
        }
    }
    node.open.fetch_sub(1, Ordering::SeqCst);
}

/// A listening socket on a free port with a backlog of `backlog`.
fn listen(backlog: i32) -> TcpListener {
    unsafe {
        let fd = libc::socket(libc::AF_INET, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
        assert!(fd >= 0, "socket: {}", std::io::Error::last_os_error());
        let addr = libc::sockaddr_in {
            sin_family: libc::AF_INET as libc::sa_family_t,
            sin_port: 0,
            sin_addr: libc::in_addr {
                s_addr: u32::from_ne_bytes([127, 0, 0, 1]),
            },
            sin_zero: [0; 8],
        };
        let rc = libc::bind(
            fd,
            &addr as *const libc::sockaddr_in as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
        );
        assert_eq!(rc, 0, "bind: {}", std::io::Error::last_os_error());
        let rc = libc::listen(fd, backlog);
        assert_eq!(rc, 0, "listen: {}", std::io::Error::last_os_error());
        TcpListener::from_raw_fd(fd)
    }
}

/// Start a node; it accepts once `accepting` is set. Its accept loop ends
/// when the test binary does.
fn start_node(listener: TcpListener, accepting: bool) -> (SocketAddr, Arc<Node>) {
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let node = Arc::new(Node::default());
    node.accepting.store(accepting, Ordering::SeqCst);
    let state = Arc::clone(&node);
    std::thread::spawn(move || {
        loop {
            if !state.accepting.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
                continue;
            }
            match listener.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(false).unwrap();
                    state.accepted.fetch_add(1, Ordering::SeqCst);
                    let state = Arc::clone(&state);
                    std::thread::spawn(move || serve(stream, state));
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(_) => break,
            }
        }
    });
    (addr, node)
}

/// Sockets on this host in state SYN-SENT to port `port` on 127.0.0.1.
fn syn_sent_to(port: u16) -> usize {
    sockets_to(port, "02")
}

/// Sockets on this host in state ESTABLISHED to port `port` on 127.0.0.1.
fn established_to(port: u16) -> usize {
    sockets_to(port, "01")
}

/// Sockets on this host in TCP state `state` (as `/proc/net/tcp` gives it) to
/// port `port` on 127.0.0.1.
fn sockets_to(port: u16, state: &str) -> usize {
    let tcp = std::fs::read_to_string("/proc/net/tcp").unwrap();
    let remote = format!("0100007F:{port:04X}");
    tcp.lines()
        .skip(1)
        .filter(|line| {
            let cols: Vec<&str> = line.split_whitespace().collect();
            cols.len() > 3 && cols[2] == remote && cols[3] == state
        })
        .count()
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

/// Wait until the proxy started in `proxy` listens on `addr`; see the other
/// test binaries for why there is no fixed window.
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

/// A proxy in front of one node, stopped on drop.
struct Proxy {
    addr: String,
    shutdown: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
    _lock: MutexGuard<'static, ()>,
}

impl Proxy {
    /// `backend` is the TOML of the `[backend]` table after `nodes`.
    fn start(node: SocketAddr, backend: &str) -> Self {
        let lock = TEST_MUTEX.lock().unwrap_or_else(|e| e.into_inner());
        let port = free_port();
        let config: proxy::Config = toml::from_str(&format!(
            r#"
[proxy]
listen = "127.0.0.1:{port}"

[backend]
nodes = ["{node}"]
{backend}

[workers]
threads = 1

[cache]
enabled = false

[uring]
buffer_size = 4096
buffer_count = 64
sq_depth = 64

[logging]
level = "error"
"#
        ))
        .unwrap();
        let shutdown = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&shutdown);
        let thread = std::thread::spawn(move || {
            run_async(&config, flag).unwrap();
        });
        let addr = format!("127.0.0.1:{port}");
        wait_for_proxy(&addr, &thread);
        Proxy {
            addr,
            shutdown,
            thread: Some(thread),
            _lock: lock,
        }
    }

    fn connect(&self) -> TcpStream {
        let stream = TcpStream::connect(&self.addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        stream
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn write_get(stream: &mut TcpStream) {
    stream.write_all(b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n").unwrap();
}

/// Read until a line ends, or the proxy closes the connection.
fn read_line(stream: &mut TcpStream) -> String {
    let mut reply = Vec::new();
    let mut buf = [0u8; 256];
    while !reply.ends_with(b"\r\n") {
        let n = stream.read(&mut buf).expect("no reply within 10 s");
        if n == 0 {
            break;
        }
        reply.extend_from_slice(&buf[..n]);
    }
    String::from_utf8(reply).unwrap()
}

fn wait_until(what: &str, limit: Duration, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < limit, "waited {limit:?} for {what}");
        std::thread::sleep(Duration::from_millis(1));
    }
}

const CLIENTS: usize = 4;

// ── Tests ───────────────────────────────────────────────────────────

/// A node that accepts the connection and never answers AUTH gives the
/// client an error within `read_timeout_ms`, and its connection is closed.
#[test]
fn a_node_that_never_answers_auth_times_out() {
    let (addr, node) = start_node(listen(128), true);
    let proxy = Proxy::start(addr, "password = \"secret\"\nread_timeout_ms = 500");
    let mut client = proxy.connect();
    let start = Instant::now();
    write_get(&mut client);
    let reply = read_line(&mut client);
    let elapsed = start.elapsed();
    assert_eq!(reply, "-ERR backend unavailable\r\n");
    assert!(
        elapsed >= Duration::from_millis(400),
        "answered after {elapsed:?}"
    );
    assert!(
        elapsed < Duration::from_secs(3),
        "answered after {elapsed:?}"
    );
    assert_eq!(node.commands_named(b"AUTH"), 1);
    assert_eq!(node.commands_named(b"GET"), 0);
    wait_until(
        "the node's connection to close",
        Duration::from_secs(5),
        || node.open.load(Ordering::SeqCst) == 0,
    );
}

/// A node that answers AUTH serves the client's commands after it.
#[test]
fn a_node_that_answers_auth_serves_the_command() {
    let (addr, node) = start_node(listen(128), true);
    node.answer_auth.store(true, Ordering::SeqCst);
    let proxy = Proxy::start(addr, "password = \"secret\"\nread_timeout_ms = 500");
    let mut client = proxy.connect();
    write_get(&mut client);
    assert_eq!(read_line(&mut client), "$-1\r\n");
    let log = node.log.lock().unwrap().clone();
    assert_eq!(log[0], vec![b"AUTH".to_vec(), b"secret".to_vec()]);
    assert_eq!(log[1], vec![b"GET".to_vec(), b"k".to_vec()]);
}

/// Clients that disconnect while the proxy waits on the AUTH of the
/// connection it made for them leave no connection open to the node. The
/// read timeout is far longer than the wait, so it is not what closes them.
#[test]
fn no_connection_outlives_a_client_that_left_during_auth() {
    let (addr, node) = start_node(listen(128), true);
    let proxy = Proxy::start(addr, "password = \"secret\"\nread_timeout_ms = 60000");
    let mut clients = Vec::new();
    for _ in 0..CLIENTS {
        let mut client = proxy.connect();
        write_get(&mut client);
        clients.push(client);
    }
    wait_until(
        "the node to receive every AUTH",
        Duration::from_secs(10),
        || node.commands_named(b"AUTH") == CLIENTS,
    );
    assert_eq!(node.open.load(Ordering::SeqCst), CLIENTS);
    drop(clients);
    wait_until(
        "every connection to the node to close",
        Duration::from_secs(5),
        || node.open.load(Ordering::SeqCst) == 0,
    );
    assert_eq!(node.commands_named(b"GET"), 0);
}

/// Clients that disconnect while the proxy is connecting for them leave no
/// connection open to the node, once the connects complete.
///
/// The node's listener has a backlog of 0, and a connection the test makes
/// takes its one accept-queue place, so the kernel drops the proxy's SYNs and
/// each connect stays in SYN-SENT until the test accepts. The clients leave
/// then; the connects complete on a SYN retransmit, at about 1 s and 3 s.
#[test]
fn no_connection_outlives_a_client_that_left_during_connect() {
    let listener = listen(0);
    let addr = listener.local_addr().unwrap();
    let filler = TcpStream::connect(addr).unwrap();
    let (addr, node) = start_node(listener, false);
    let proxy = Proxy::start(addr, "connect_timeout_ms = 60000\nread_timeout_ms = 60000");
    let mut clients = Vec::new();
    for _ in 0..CLIENTS {
        let mut client = proxy.connect();
        write_get(&mut client);
        clients.push(client);
    }
    wait_until(
        "the proxy's connects to be in flight",
        Duration::from_secs(10),
        || syn_sent_to(addr.port()) == CLIENTS,
    );
    drop(clients);
    // Let the proxy see the clients go and drop their tasks.
    std::thread::sleep(Duration::from_millis(200));

    node.accepting.store(true, Ordering::SeqCst);
    wait_until("the filler to be accepted", Duration::from_secs(5), || {
        node.accepted.load(Ordering::SeqCst) >= 1
    });
    drop(filler);
    // A connect ringline closes as it completes may never be accepted, so
    // the test waits for the proxy's side: no socket to the node still
    // connecting or established, and none open at the node.
    let start = Instant::now();
    loop {
        let (syn_sent, established) = (syn_sent_to(addr.port()), established_to(addr.port()));
        let open = node.open.load(Ordering::SeqCst);
        if syn_sent == 0 && established == 0 && open == 0 {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "after 20 s: {syn_sent} connects in flight, {established} connections \
             established to the node, {open} open at the node, {} accepted",
            node.accepted.load(Ordering::SeqCst) - 1,
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(node.commands_named(b"GET"), 0);
}
