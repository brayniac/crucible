//! Replies under a low `RLIMIT_MEMLOCK`.
//!
//! The kernel charges a zero-copy send's pages to `RLIMIT_MEMLOCK` until the
//! peer has acknowledged them and fails the send with `ENOMEM` at the limit.
//! The server must neither lose a reply in silence (the later replies on the
//! connection would answer the wrong requests) nor reach the limit.
//!
//! The server runs as a child process, so its limit can be set without
//! touching the test process. The allowance is shared by every process of
//! the user, so a busy machine can make these tests fail where an idle one
//! passes; a process with `CAP_IPC_LOCK` is not charged at all, and the
//! tests skip themselves there.

mod common;

use common::PortReservation;
use serial_test::serial;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

const SERVER: &str = env!("CARGO_BIN_EXE_crucible-server");

/// Low enough that a single batch of large replies is past it.
const MEMLOCK: u64 = 4 << 20;
const VALUE: usize = 900 * 1024;
const KEYS: usize = 12;

/// `CAP_IPC_LOCK` in the initial user namespace, the only one the kernel
/// exempts from the charge.
fn has_cap_ipc_lock() -> bool {
    let initial_ns = std::fs::read_to_string("/proc/self/uid_map")
        .is_ok_and(|m| m.split_whitespace().collect::<Vec<_>>() == ["0", "0", "4294967295"]);
    initial_ns
        && std::fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|s| {
                s.lines()
                    .find_map(|l| l.strip_prefix("CapEff:"))
                    .and_then(|h| u64::from_str_radix(h.trim(), 16).ok())
            })
            .is_some_and(|caps| caps & (1 << 14) != 0)
}

/// Skip, and say so, when the limit cannot bite.
fn skip() -> bool {
    if has_cap_ipc_lock() {
        eprintln!(
            "SKIPPED: this process has CAP_IPC_LOCK, so zero-copy sends are not \
             charged to RLIMIT_MEMLOCK and the test cannot reach the limit"
        );
        return true;
    }
    false
}

struct Server {
    child: Child,
    addr: SocketAddr,
    metrics: SocketAddr,
    config: std::path::PathBuf,
    /// The server's stdout and stderr.
    output: std::path::PathBuf,
    // Held for as long as the server runs: see `common`.
    _ports: [PortReservation; 2],
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.config);
        let _ = std::fs::remove_file(&self.output);
    }
}

/// Start the server with soft and hard `RLIMIT_MEMLOCK` of `memlock` bytes,
/// and `budget` as `CRUCIBLE_ZERO_COPY_BUDGET` when given.
fn start(memlock: u64, budget: Option<&str>) -> Server {
    let env: Vec<_> = budget
        .map(|b| ("CRUCIBLE_ZERO_COPY_BUDGET", b))
        .into_iter()
        .collect();
    start_with(Some(memlock), &env, SMALL_SEGMENTS)
}

/// The soft and hard limits that `memlock` stands for: both of `memlock`
/// bytes, or, with [`SOFT_BELOW_HARD`], half of this process's hard limit
/// and that hard limit.
fn limits(memlock: u64) -> (libc::rlim_t, libc::rlim_t) {
    if memlock == SOFT_BELOW_HARD {
        let mut rl = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `rl` is a valid out pointer.
        assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_MEMLOCK, &mut rl) }, 0);
        let soft = if rl.rlim_max == libc::RLIM_INFINITY {
            4 << 20
        } else {
            rl.rlim_max / 2
        };
        (soft, rl.rlim_max)
    } else {
        (memlock as libc::rlim_t, memlock as libc::rlim_t)
    }
}

/// A `memlock` that asks for a soft limit below the hard one.
const SOFT_BELOW_HARD: u64 = u64::MAX;

/// `heap_size`, `segment_size` and `max_value_size` of the cache.
type Sizes = (&'static str, &'static str, &'static str);
const SMALL_SEGMENTS: Sizes = ("64MB", "1MB", "900KB");

/// Start the server with `env` set, the cache's `sizes`, and soft and hard
/// `RLIMIT_MEMLOCK` of `memlock` bytes when given.
fn start_with(memlock: Option<u64>, env: &[(&str, &str)], sizes: Sizes) -> Server {
    // The ports are reserved (see `common`), so no other test takes them,
    // and a connection attempt before the server listens cannot be given
    // the server's port as its source port and connect to itself. A server
    // that cannot bind anyway, to a port some other process picked by hand,
    // is started again on other ports; any other failure fails the test.
    let started = Instant::now();
    for _ in 0..5 {
        match try_start(memlock, env, sizes, started) {
            Ok(server) => return server,
            Err(e) if common::is_bind_failure(&e) => eprintln!("{e}; trying other ports"),
            Err(e) => panic!("{e}"),
        }
    }
    panic!("server could not bind a port in 5 attempts");
}

fn try_start(
    memlock: Option<u64>,
    env: &[(&str, &str)],
    sizes: Sizes,
    started: Instant,
) -> Result<Server, String> {
    let (heap_size, segment_size, max_value_size) = sizes;
    let ports = [PortReservation::new(), PortReservation::new()];
    let (port, metrics) = (ports[0].port(), ports[1].port());
    let config = std::env::temp_dir().join(format!(
        "crucible-memlock-{}-{port}.toml",
        std::process::id()
    ));
    let output_path = config.with_extension("out");
    std::fs::write(
        &config,
        format!(
            r#"
[workers]
threads = 1

[cache]
backend = "segment"
policy = "fifo"
heap_size = "{heap_size}"
segment_size = "{segment_size}"
max_value_size = "{max_value_size}"
hashtable_power = 16

[[listener]]
protocol = "resp"
address = "127.0.0.1:{port}"

[metrics]
address = "127.0.0.1:{metrics}"
"#
        ),
    )
    .unwrap();
    let mut cmd = Command::new(SERVER);
    // The server logs its error to stdout, and `eprintln!`s some to stderr.
    let (stdout, stderr) = common::child_output(&output_path);
    cmd.arg(&config).stdout(stdout).stderr(stderr);
    cmd.env_remove("CRUCIBLE_ZERO_COPY_BUDGET")
        .env_remove("CRUCIBLE_ZERO_COPY_PAUSE_MS")
        .env_remove("CRUCIBLE_SEND_POOL_SLOTS");
    for (k, v) in env {
        cmd.env(k, v);
    }
    // SAFETY: setrlimit is async-signal-safe.
    if let Some((soft, hard)) = memlock.map(limits) {
        unsafe {
            cmd.pre_exec(move || {
                let rl = libc::rlimit {
                    rlim_cur: soft,
                    rlim_max: hard,
                };
                if libc::setrlimit(libc::RLIMIT_MEMLOCK, &rl) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }
    let child = cmd.spawn().expect("server starts");
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let mut server = Server {
        child,
        addr,
        metrics: format!("127.0.0.1:{metrics}").parse().unwrap(),
        config,
        output: output_path,
        _ports: ports,
    };
    common::wait_for_child(
        addr,
        common::resp_ping,
        started,
        &mut server.child,
        &server.output,
    )?;
    Ok(server)
}

fn cmd(parts: &[&[u8]]) -> Vec<u8> {
    let mut v = format!("*{}\r\n", parts.len()).into_bytes();
    for p in parts {
        v.extend_from_slice(format!("${}\r\n", p.len()).as_bytes());
        v.extend_from_slice(p);
        v.extend_from_slice(b"\r\n");
    }
    v
}

fn body(i: usize) -> Vec<u8> {
    format!("{i:04}").repeat(VALUE / 4).into_bytes()
}

fn reply(i: usize) -> Vec<u8> {
    let b = body(i);
    let mut v = format!("${}\r\n", b.len()).into_bytes();
    v.extend_from_slice(&b);
    v.extend_from_slice(b"\r\n");
    v
}

fn load(addr: SocketAddr) {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    for i in 0..=KEYS {
        s.write_all(&cmd(&[b"SET", format!("k{i}").as_bytes(), &body(i)]))
            .unwrap();
        let mut ok = [0u8; 5];
        s.read_exact(&mut ok).unwrap();
        assert_eq!(&ok, b"+OK\r\n");
    }
}

/// How a pipelined read of the replies to `GET k0 .. k{KEYS-1}` ended.
#[derive(Debug, PartialEq)]
enum End {
    /// Every byte arrived.
    Full,
    /// The server closed the connection.
    Closed,
    /// Nothing arrived for a while.
    Stalled,
}

/// Pipeline the GETs on a fresh connection and read the replies with a
/// small receive buffer. Returns the bytes received and how it ended.
fn pipelined_gets(addr: SocketAddr) -> (TcpStream, Vec<u8>, Vec<u8>, End) {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut req = Vec::new();
    let mut want = Vec::new();
    for i in 0..KEYS {
        req.extend_from_slice(&cmd(&[b"GET", format!("k{i}").as_bytes()]));
        want.extend_from_slice(&reply(i));
    }
    s.write_all(&req).unwrap();
    let mut got = Vec::with_capacity(want.len());
    let mut buf = vec![0u8; 16384];
    let end = loop {
        if got.len() >= want.len() {
            break End::Full;
        }
        match s.read(&mut buf) {
            Ok(0) => break End::Closed,
            Ok(n) => got.extend_from_slice(&buf[..n]),
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                break End::Stalled;
            }
            Err(_) => break End::Closed,
        }
    };
    (s, got, want, end)
}

/// How long a round is run again while each run meets a zero-copy send that
/// the kernel refused.
const REFUSED_LIMIT: Duration = Duration::from_secs(30);

/// Every reply arrives, in order and with the right bytes, though the
/// replies in flight are far past the limit.
///
/// The limit is shared by every process of the user: other test processes
/// can use it up, the kernel then refuses a zero-copy send, and the server
/// closes that connection. Such a refusal is counted in `send_failures`, and
/// a round that is closed after one runs again. The pause of zero copy after
/// a refusal is made short and is waited out, so each run sends by zero copy:
/// a server that goes past the limit by itself is refused in every run, and
/// the test fails. A close with no refusal counted fails at once.
/// Serial: the servers of both tests would share the user's one allowance.
#[test]
#[serial]
fn pipelined_large_replies_all_arrive_under_a_low_memlock_limit() {
    if skip() {
        return;
    }
    let server = start_with(
        Some(MEMLOCK),
        &[("CRUCIBLE_ZERO_COPY_PAUSE_MS", "1")],
        SMALL_SEGMENTS,
    );
    load(server.addr);
    for round in 0..3 {
        let started = Instant::now();
        loop {
            let failures = metric(&server, "send_failures");
            let (_s, got, want, end) = pipelined_gets(server.addr);
            assert!(
                got == want[..got.len().min(want.len())],
                "round {round}: a reply came out of place after {} bytes",
                got.iter().zip(&want).take_while(|(a, b)| a == b).count()
            );
            let arrived = got.len() as f64 / reply(0).len() as f64;
            let refused = metric(&server, "send_failures") > failures;
            if end == End::Closed && refused {
                assert!(
                    started.elapsed() < REFUSED_LIMIT,
                    "round {round}: the kernel refused a zero-copy send in every \
                     run for {REFUSED_LIMIT:?}: the server goes past the limit, \
                     or other processes of this user hold the allowance"
                );
                eprintln!(
                    "round {round}: {arrived} of {KEYS} replies arrived, a \
                     zero-copy send refused; running the round again"
                );
                // Longer than the longest pause, 64 times the first.
                std::thread::sleep(Duration::from_millis(100));
                continue;
            }
            assert_eq!(
                end,
                End::Full,
                "round {round}: {arrived} of {KEYS} replies arrived, no send refused"
            );
            break;
        }
    }
}

/// With no budget the zero-copy sends fail with `ENOMEM`. The server then
/// closes the connection: what arrived before is a prefix of the right
/// replies, and nothing comes after the failure, not even for a request
/// sent later on the same connection.
#[test]
#[serial]
fn a_failed_send_closes_the_connection_and_nothing_follows_it() {
    if skip() {
        return;
    }
    let server = start(MEMLOCK, Some("unlimited"));
    load(server.addr);
    let (mut s, got, want, end) = pipelined_gets(server.addr);
    assert!(
        got == want[..got.len().min(want.len())],
        "a reply came out of place after {} bytes",
        got.iter().zip(&want).take_while(|(a, b)| a == b).count()
    );
    assert_ne!(
        end,
        End::Full,
        "every send succeeded: the limit did not bite, so the test tested nothing"
    );
    assert_eq!(
        end,
        End::Closed,
        "the connection was left open after a failed send"
    );
    // A request after the failure gets no reply.
    let _ = s.write_all(&cmd(&[b"GET", format!("k{KEYS}").as_bytes()]));
    let mut buf = [0u8; 64];
    match s.read(&mut buf) {
        Ok(0) | Err(_) => {}
        Ok(n) => panic!("{n} bytes arrived after the failed send"),
    }
    // The server itself is fine.
    let mut p = TcpStream::connect(server.addr).unwrap();
    p.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    p.write_all(b"*1\r\n$4\r\nPING\r\n").unwrap();
    let mut b = [0u8; 7];
    p.read_exact(&mut b).unwrap();
    assert_eq!(&b, b"+PONG\r\n");
}

// ── The send pool ───────────────────────────────────────────────────────
//
// Replies sent by copy go through the worker's send pool. These tests make
// the pool small (`CRUCIBLE_SEND_POOL_SLOTS`) and send every reply by copy
// (`CRUCIBLE_ZERO_COPY_BUDGET=0`), so they do not depend on the memlock
// limit and need not skip under `CAP_IPC_LOCK`.

/// A reply sent by copy holds its pool slots until the kernel has taken all
/// its bytes into the socket, and a loopback socket takes up to
/// `net.ipv4.tcp_wmem`'s maximum, 4 MiB by default. So the replies of these
/// tests are larger than that.
const MID: usize = 5_000_000;
/// Slots of 16 KiB in which two replies of `MID` sent whole fill the pool,
/// and half of which, what the sends of large replies may hold, takes one.
const POOL_SLOTS: &str = "612";
const POOL_ENV: &[(&str, &str)] = &[
    ("CRUCIBLE_ZERO_COPY_BUDGET", "0"),
    ("CRUCIBLE_SEND_POOL_SLOTS", POOL_SLOTS),
];
const BIG_SEGMENTS: Sizes = ("256MB", "8MB", "6MB");
/// A pool of 16 slots, which replies of `MID` are wider than: they are sent
/// a slot at a time, and each client that does not read holds one slot.
const TINY_POOL_ENV: &[(&str, &str)] = &[
    ("CRUCIBLE_ZERO_COPY_BUDGET", "0"),
    ("CRUCIBLE_SEND_POOL_SLOTS", "16"),
];
/// A value whose reply takes several slots but stays under the 256 KiB of
/// pending replies past which a connection stops reading requests.
const MEDIUM: usize = 100_000;
const MID_KEYS: usize = 4;

fn mid_body(i: usize) -> Vec<u8> {
    format!("{i:04}").repeat(MID / 4).into_bytes()
}

fn mid_reply(i: usize) -> Vec<u8> {
    let b = mid_body(i);
    let mut v = format!("${}\r\n", b.len()).into_bytes();
    v.extend_from_slice(&b);
    v.extend_from_slice(b"\r\n");
    v
}

fn load_mid(addr: SocketAddr) {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    for i in 0..MID_KEYS {
        s.write_all(&cmd(&[b"SET", format!("m{i}").as_bytes(), &mid_body(i)]))
            .unwrap();
        let mut ok = [0u8; 5];
        s.read_exact(&mut ok).unwrap();
        assert_eq!(&ok, b"+OK\r\n");
    }
    s.write_all(&cmd(&[b"SET", b"small", b"v"])).unwrap();
    let mut ok = [0u8; 5];
    s.read_exact(&mut ok).unwrap();
    s.write_all(&cmd(&[b"SET", b"medium", &vec![b'm'; MEDIUM]]))
        .unwrap();
    s.read_exact(&mut ok).unwrap();
    assert_eq!(&ok, b"+OK\r\n");
}

fn medium_reply() -> Vec<u8> {
    let mut v = format!("${MEDIUM}\r\n").into_bytes();
    v.extend_from_slice(&vec![b'm'; MEDIUM]);
    v.extend_from_slice(b"\r\n");
    v
}

/// A connection with a small receive buffer, so that a large reply stays
/// in the server's send path until the client reads. Not smaller: on
/// loopback, with its 64 KiB MSS, a 4 KiB buffer drops segments, and the
/// server's kernel then backs off for seconds before it sends again.
fn small_rcvbuf_conn(addr: SocketAddr) -> TcpStream {
    use std::os::fd::FromRawFd;
    let SocketAddr::V4(v4) = addr else {
        unreachable!()
    };
    // SAFETY: plain socket calls on a descriptor this function owns.
    unsafe {
        let fd = libc::socket(libc::AF_INET, libc::SOCK_STREAM, 0);
        assert!(fd >= 0);
        let n: libc::c_int = 16384;
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_RCVBUF,
            &n as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
        let sa = libc::sockaddr_in {
            sin_family: libc::AF_INET as libc::sa_family_t,
            sin_port: v4.port().to_be(),
            sin_addr: libc::in_addr {
                s_addr: u32::from(*v4.ip()).to_be(),
            },
            sin_zero: [0; 8],
        };
        let r = libc::connect(
            fd,
            &sa as *const _ as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
        );
        assert_eq!(r, 0, "connect: {}", std::io::Error::last_os_error());
        TcpStream::from_raw_fd(fd)
    }
}

/// Clients that each GET a large value and do not read yet.
fn blocked_readers(addr: SocketAddr, n: usize) -> Vec<(usize, TcpStream)> {
    (0..n)
        .map(|c| {
            let mut s = small_rcvbuf_conn(addr);
            let i = c % MID_KEYS;
            s.write_all(&cmd(&[b"GET", format!("m{i}").as_bytes()]))
                .unwrap();
            (i, s)
        })
        .collect()
}

/// Read the reply to `GET m{i}` in full, with `timeout` between reads.
fn read_mid(s: &mut TcpStream, i: usize, timeout: Duration) -> Result<(), String> {
    s.set_read_timeout(Some(timeout)).unwrap();
    let want = mid_reply(i);
    let mut got = Vec::with_capacity(want.len());
    let mut buf = vec![0u8; 65536];
    while got.len() < want.len() {
        match s.read(&mut buf) {
            Ok(0) => return Err(format!("closed after {} bytes", got.len())),
            Ok(n) => got.extend_from_slice(&buf[..n]),
            Err(e) => return Err(format!("{e} after {} bytes", got.len())),
        }
    }
    if got != want {
        return Err("wrong bytes".into());
    }
    Ok(())
}

/// Read every reader's reply at once, each on a thread of its own: which
/// of them the server sends to first is not known, and the others wait for
/// it. Returns the failures.
fn read_all(readers: Vec<(usize, TcpStream)>) -> Vec<String> {
    let threads: Vec<_> = readers
        .into_iter()
        .enumerate()
        .map(|(c, (i, mut s))| {
            std::thread::spawn(move || {
                read_mid(&mut s, i, Duration::from_secs(20)).map_err(|e| format!("reader {c}: {e}"))
            })
        })
        .collect();
    threads
        .into_iter()
        .filter_map(|t| t.join().unwrap().err())
        .collect()
}

/// Small GETs and a PING, each on a connection of its own, are all
/// answered within a second.
fn small_requests_answered(addr: SocketAddr, n: usize) {
    for k in 0..n {
        let mut s = TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        let (req, want): (Vec<u8>, &[u8]) = if k % 2 == 0 {
            (cmd(&[b"GET", b"small"]), b"$1\r\nv\r\n")
        } else {
            (cmd(&[b"PING"]), b"+PONG\r\n")
        };
        s.write_all(&req).unwrap();
        let mut b = vec![0u8; want.len()];
        s.read_exact(&mut b)
            .unwrap_or_else(|e| panic!("small request {k} was not answered: {e}"));
        assert_eq!(b, want);
    }
}

/// Slow readers fill the part of the pool large replies may use, so the
/// replies of later ones find no room and wait. They must be sent once
/// room comes free, and the small requests of other clients are answered
/// meanwhile.
#[test]
#[serial]
fn replies_that_find_the_pool_full_are_sent_when_it_has_room() {
    let server = start_with(None, POOL_ENV, BIG_SEGMENTS);
    load_mid(server.addr);
    let readers = blocked_readers(server.addr, 6);
    std::thread::sleep(Duration::from_millis(500));
    small_requests_answered(server.addr, 20);
    // A reply of several slots, under the 256 KiB past which a connection
    // stops reading requests, so it waits while waiting for a request.
    let mut medium = TcpStream::connect(server.addr).unwrap();
    medium.write_all(&cmd(&[b"GET", b"medium"])).unwrap();
    std::thread::sleep(Duration::from_millis(200));
    let medium = std::thread::spawn(move || {
        medium
            .set_read_timeout(Some(Duration::from_secs(20)))
            .unwrap();
        let want = medium_reply();
        let mut got = vec![0u8; want.len()];
        medium.read_exact(&mut got).map(|()| got == want)
    });
    let failed = read_all(readers);
    assert!(failed.is_empty(), "{failed:#?}");
    match medium.join().unwrap() {
        Ok(true) => {}
        Ok(false) => panic!("the medium reply had the wrong bytes"),
        Err(e) => panic!("the medium reply did not arrive: {e}"),
    }
}

/// Clients that never read hold their replies' slots for as long as they
/// stay connected. Small replies and PING on other connections are still
/// answered.
#[test]
#[serial]
fn clients_that_never_read_leave_room_for_small_replies() {
    let server = start_with(None, TINY_POOL_ENV, BIG_SEGMENTS);
    load_mid(server.addr);
    // More than the pool has slots.
    let _never = blocked_readers(server.addr, 20);
    std::thread::sleep(Duration::from_millis(500));
    small_requests_answered(server.addr, 40);
}

/// The `connections_active` gauge.
fn connections_active(server: &Server) -> i64 {
    metric(server, "connections_active")
}

/// A metric of the server, as its metrics endpoint gives it.
fn metric(server: &Server, name: &str) -> i64 {
    let mut s = TcpStream::connect(server.metrics).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut body = String::new();
    s.read_to_string(&mut body).unwrap();
    let prefix = format!("{name} ");
    body.lines()
        .find_map(|l| l.strip_prefix(prefix.as_str()))
        .unwrap_or_else(|| panic!("no {name} in {body}"))
        .trim()
        .parse()
        .unwrap()
}

/// More connections park than a worker has timer slots (256), and most
/// disconnect while parked. The worker goes on answering, the connections
/// that stayed get their replies when they read, and `connections_active`
/// counts none of those that left.
#[test]
#[serial]
fn many_parked_connections_some_of_which_go_away() {
    let server = start_with(None, POOL_ENV, BIG_SEGMENTS);
    load_mid(server.addr);
    let mut readers = blocked_readers(server.addr, 300);
    std::thread::sleep(Duration::from_millis(500));
    // Close five of six, while parked. The replies of those that stay go out
    // one after another, so more of them would take long to read.
    let mut c = 0;
    readers.retain(|_| {
        c += 1;
        c % 6 == 0
    });
    std::thread::sleep(Duration::from_millis(200));
    small_requests_answered(server.addr, 10);
    let failed = read_all(readers);
    assert!(failed.is_empty(), "{failed:#?}");
    small_requests_answered(server.addr, 4);
    // Every client has left.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let active = connections_active(&server);
        if active == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "connections_active is {active} with no client connected"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// A pool of one slot, which a client that does not read holds, so that even
/// small replies find the pool full and park. More of them park than a worker
/// has timer slots (256), and each is answered once the slot comes free.
/// Every reply goes by copy, so no send is refused for want of locked memory
/// (`send_failures`): a reply that does not arrive was lost.
#[test]
#[serial]
fn many_small_replies_that_find_the_pool_full_are_sent_when_it_has_room() {
    let env = &[
        ("CRUCIBLE_ZERO_COPY_BUDGET", "0"),
        ("CRUCIBLE_SEND_POOL_SLOTS", "1"),
    ];
    let server = start_with(None, env, BIG_SEGMENTS);
    load_mid(server.addr);
    let blocker = blocked_readers(server.addr, 1);
    std::thread::sleep(Duration::from_millis(500));
    let mut small: Vec<_> = (0..300)
        .map(|_| {
            let mut s = TcpStream::connect(server.addr).unwrap();
            s.write_all(&cmd(&[b"GET", b"small"])).unwrap();
            s
        })
        .collect();
    std::thread::sleep(Duration::from_millis(500));
    // The slot is taken: nobody has a reply yet.
    small[0]
        .set_read_timeout(Some(Duration::from_millis(100)))
        .unwrap();
    assert!(
        small[0].read(&mut [0u8; 7]).is_err(),
        "the pool was not full"
    );
    let failed = read_all(blocker);
    assert!(failed.is_empty(), "{failed:#?}");
    assert_eq!(metric(&server, "send_failures"), 0);
    for (c, s) in small.iter_mut().enumerate() {
        s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        let mut b = [0u8; 7];
        s.read_exact(&mut b)
            .unwrap_or_else(|e| panic!("small reply {c} did not arrive: {e}"));
        assert_eq!(&b, b"$1\r\nv\r\n");
    }
}

/// The ordinary case without a budget: many connections, each with one GET
/// of a large value and nothing more. At the limit some sends fail, while
/// their connections wait for a request and not for the send. Each
/// connection must get its whole reply or EOF; none may stall.
#[test]
#[serial]
fn a_send_that_fails_while_the_connection_waits_for_a_request_closes_it() {
    if skip() {
        return;
    }
    let server = start(MEMLOCK, Some("unlimited"));
    load(server.addr);
    let mut conns: Vec<_> = (0..20)
        .map(|c| {
            let mut s = small_rcvbuf_conn(server.addr);
            let i = c % KEYS;
            s.write_all(&cmd(&[b"GET", format!("k{i}").as_bytes()]))
                .unwrap();
            (i, s)
        })
        .collect();
    // Let the sends pile up against the limit before anyone reads.
    std::thread::sleep(Duration::from_millis(500));
    let mut closed = 0;
    let mut stalled = Vec::new();
    for (c, (i, s)) in conns.iter_mut().enumerate() {
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let want = reply(*i);
        let mut got = Vec::with_capacity(want.len());
        let mut buf = vec![0u8; 65536];
        let end = loop {
            if got.len() >= want.len() {
                break End::Full;
            }
            match s.read(&mut buf) {
                Ok(0) => break End::Closed,
                Ok(n) => got.extend_from_slice(&buf[..n]),
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                    break End::Stalled;
                }
                Err(_) => break End::Closed,
            }
        };
        assert!(
            got == want[..got.len().min(want.len())],
            "connection {c}: wrong bytes"
        );
        match end {
            End::Full => {}
            End::Closed => closed += 1,
            End::Stalled => stalled.push((c, got.len())),
        }
    }
    assert!(
        stalled.is_empty(),
        "stalled (connection, bytes): {stalled:?}"
    );
    assert!(
        closed > 0,
        "every send succeeded: the limit did not bite, so the test tested nothing"
    );
}

/// At startup the server raises its soft limit to the hard limit.
#[test]
#[serial]
fn the_soft_limit_is_raised_to_the_hard_limit() {
    let (soft, hard) = limits(SOFT_BELOW_HARD);
    assert!(soft < hard);
    let server = start_with(Some(SOFT_BELOW_HARD), &[], SMALL_SEGMENTS);
    let limits = std::fs::read_to_string(format!("/proc/{}/limits", server.child.id())).unwrap();
    let line = limits
        .lines()
        .find(|l| l.starts_with("Max locked memory"))
        .expect("a locked-memory line");
    let fields: Vec<_> = line.split_whitespace().collect();
    // "Max locked memory <soft> <hard> bytes"
    let (now_soft, now_hard) = (fields[3], fields[4]);
    assert_eq!(now_soft, now_hard, "{line}");
}

// ── Another process holds the allowance ─────────────────────────────────
//
// Every process of the user shares the allowance, so the server's budget
// cannot keep its sends within it. These tests lower the soft limit of the
// server alone, after it has started, below what its rings are already
// charged: every zero-copy send then fails, as when other processes of the
// user hold the allowance, and the allowance itself is not touched.

/// Set the server's soft `RLIMIT_MEMLOCK` to `soft` bytes, or back to its
/// hard limit.
fn set_soft_memlock(server: &Server, soft: Option<u64>) {
    let pid = server.child.id() as libc::pid_t;
    let mut rl = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: valid pointers; a process may lower the soft limit of another
    // process of its user, and raise it back up to the hard limit.
    unsafe {
        assert_eq!(
            libc::prlimit(pid, libc::RLIMIT_MEMLOCK, std::ptr::null(), &mut rl),
            0
        );
        rl.rlim_cur = soft.map_or(rl.rlim_max, |s| s as libc::rlim_t);
        assert_eq!(
            libc::prlimit(pid, libc::RLIMIT_MEMLOCK, &rl, std::ptr::null_mut()),
            0,
            "prlimit: {}",
            std::io::Error::last_os_error()
        );
    }
}

/// One page: less than the server's rings alone are charged.
const SQUEEZED: u64 = 4096;

/// The first round of GETs after the allowance is gone: its zero-copy sends
/// fail, and its connection is closed after a prefix of the right replies.
fn first_refused_round(server: &Server) {
    let failures = metric(server, "send_failures");
    let (_s, got, want, end) = pipelined_gets(server.addr);
    assert!(
        got == want[..got.len().min(want.len())],
        "a reply came out of place after {} bytes",
        got.iter().zip(&want).take_while(|(a, b)| a == b).count()
    );
    assert_ne!(
        end,
        End::Stalled,
        "the replies stalled after {} bytes",
        got.len()
    );
    assert!(
        metric(server, "send_failures") > failures,
        "no send was refused: the limit did not bite, so the test tested nothing"
    );
}

/// Once a zero-copy send has been refused for want of memory, the large
/// replies after it go by copy: every one arrives in full and in order, and
/// no more sends fail.
#[test]
#[serial]
fn large_replies_arrive_in_full_after_a_zero_copy_send_is_refused() {
    if skip() {
        return;
    }
    // No probe during the test.
    let server = start_with(
        None,
        &[("CRUCIBLE_ZERO_COPY_PAUSE_MS", "600000")],
        SMALL_SEGMENTS,
    );
    load(server.addr);
    set_soft_memlock(&server, Some(SQUEEZED));
    first_refused_round(&server);
    let failures = metric(&server, "send_failures");
    for round in 1..4 {
        let (_s, got, want, end) = pipelined_gets(server.addr);
        assert!(
            got == want[..got.len().min(want.len())],
            "round {round}: a reply came out of place after {} bytes",
            got.iter().zip(&want).take_while(|(a, b)| a == b).count()
        );
        assert_eq!(
            end,
            End::Full,
            "round {round}: {} of {KEYS} replies arrived",
            got.len() as f64 / reply(0).len() as f64
        );
    }
    assert_eq!(metric(&server, "send_failures"), failures);
    assert_eq!(metric(&server, "zero_copy_pauses"), 1);
    assert_eq!(metric(&server, "zero_copy_resumes"), 0);
    set_soft_memlock(&server, None);
}

/// When the allowance is free again, zero copy resumes: the first send after
/// the pause probes, and `zero_copy_resumes` counts its success.
#[test]
#[serial]
fn zero_copy_resumes_once_the_allowance_is_free() {
    if skip() {
        return;
    }
    let server = start_with(
        None,
        &[("CRUCIBLE_ZERO_COPY_PAUSE_MS", "200")],
        SMALL_SEGMENTS,
    );
    load(server.addr);
    set_soft_memlock(&server, Some(SQUEEZED));
    first_refused_round(&server);
    set_soft_memlock(&server, None);
    // Other processes of the user may hold the allowance too. A refusal
    // counted then means it is not free yet: the pause starts again, and
    // only a resume counted after the last refusal shows zero copy in use.
    let mut resumes = metric(&server, "zero_copy_resumes");
    let mut refusals = 0;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        assert!(
            Instant::now() < deadline,
            "zero copy did not resume ({refusals} rounds met a refused send: \
             if this machine runs other io_uring programs as this user, they \
             share the allowance)"
        );
        std::thread::sleep(Duration::from_millis(250));
        let failures = metric(&server, "send_failures");
        let (_s, got, want, end) = pipelined_gets(server.addr);
        assert!(
            got == want[..got.len().min(want.len())],
            "a reply came out of place"
        );
        if metric(&server, "send_failures") > failures && end != End::Stalled {
            eprintln!("a zero-copy send refused: the allowance is not free yet");
            refusals += 1;
            resumes = metric(&server, "zero_copy_resumes");
            continue;
        }
        assert_eq!(end, End::Full, "a send failed with the allowance free");
        if metric(&server, "zero_copy_resumes") == resumes {
            continue;
        }
        // Zero copy is in use again: a reply within the budget is not sent
        // by copy.
        let fallbacks = metric(&server, "zero_copy_fallbacks");
        let failures = metric(&server, "send_failures");
        let mut s = TcpStream::connect(server.addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        s.write_all(&cmd(&[b"GET", b"k0"])).unwrap();
        let mut got = vec![0u8; reply(0).len()];
        let read = s.read_exact(&mut got);
        if read.is_err() && metric(&server, "send_failures") > failures {
            eprintln!("a zero-copy send refused: the allowance is not free yet");
            refusals += 1;
            resumes = metric(&server, "zero_copy_resumes");
            continue;
        }
        read.unwrap();
        assert!(got == reply(0));
        assert_eq!(metric(&server, "zero_copy_fallbacks"), fallbacks);
        break;
    }
}

/// A reply of a 2 KB value once the pause has run out: ringline sends a
/// batch that small by copy, so it must not be the probe. Were it, it would
/// succeed and end the pause though the allowance is still used up.
#[test]
#[serial]
fn a_small_reply_after_the_pause_does_not_end_it() {
    if skip() {
        return;
    }
    let server = start_with(
        None,
        &[("CRUCIBLE_ZERO_COPY_PAUSE_MS", "200")],
        SMALL_SEGMENTS,
    );
    load(server.addr);
    let small = format!("{:02048}", 7).into_bytes();
    let mut s = TcpStream::connect(server.addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(&cmd(&[b"SET", b"small", &small])).unwrap();
    let mut ok = [0u8; 5];
    s.read_exact(&mut ok).unwrap();
    assert_eq!(&ok, b"+OK\r\n");
    set_soft_memlock(&server, Some(SQUEEZED));
    first_refused_round(&server);
    assert_eq!(metric(&server, "zero_copy_pauses"), 1);
    std::thread::sleep(Duration::from_millis(400));
    let mut want = b"$2048\r\n".to_vec();
    want.extend_from_slice(&small);
    want.extend_from_slice(b"\r\n");
    for _ in 0..3 {
        s.write_all(&cmd(&[b"GET", b"small"])).unwrap();
        let mut got = vec![0u8; want.len()];
        s.read_exact(&mut got).unwrap();
        assert!(got == want, "wrong reply to the small GET");
    }
    assert_eq!(
        metric(&server, "zero_copy_resumes"),
        0,
        "a reply sent by copy ended the pause"
    );
    // The probe is still to come: a large reply takes it, is refused, and
    // the pause begins again.
    let _ = pipelined_gets(server.addr);
    assert_eq!(metric(&server, "zero_copy_pauses"), 2);
    assert_eq!(metric(&server, "zero_copy_resumes"), 0);
    set_soft_memlock(&server, None);
}
