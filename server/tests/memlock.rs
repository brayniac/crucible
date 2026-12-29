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

use serial_test::serial;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, Stdio};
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

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Server {
    child: Child,
    addr: SocketAddr,
    config: std::path::PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.config);
    }
}

/// Start the server with soft and hard `RLIMIT_MEMLOCK` of `memlock` bytes,
/// and `budget` as `CRUCIBLE_ZERO_COPY_BUDGET` when given.
fn start(memlock: u64, budget: Option<&str>) -> Server {
    // A connection attempt before the server listens can connect to itself
    // when the kernel picks the server's port as the source port, and the
    // server then cannot bind. Start again on other ports when it exits.
    for _ in 0..5 {
        if let Some(server) = try_start(memlock, budget) {
            return server;
        }
    }
    panic!("server did not come up");
}

fn try_start(memlock: u64, budget: Option<&str>) -> Option<Server> {
    let port = free_port();
    let metrics = free_port();
    let config = std::env::temp_dir().join(format!(
        "crucible-memlock-{}-{port}.toml",
        std::process::id()
    ));
    std::fs::write(
        &config,
        format!(
            r#"
[workers]
threads = 1

[cache]
backend = "segment"
policy = "fifo"
heap_size = "64MB"
segment_size = "1MB"
max_value_size = "900KB"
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
    cmd.arg(&config).stdout(Stdio::null()).stderr(Stdio::null());
    match budget {
        Some(b) => cmd.env("CRUCIBLE_ZERO_COPY_BUDGET", b),
        None => cmd.env_remove("CRUCIBLE_ZERO_COPY_BUDGET"),
    };
    // SAFETY: setrlimit is async-signal-safe.
    unsafe {
        cmd.pre_exec(move || {
            let rl = libc::rlimit {
                rlim_cur: memlock as libc::rlim_t,
                rlim_max: memlock as libc::rlim_t,
            };
            if libc::setrlimit(libc::RLIMIT_MEMLOCK, &rl) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let child = cmd.spawn().expect("server starts");
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let mut server = Server {
        child,
        addr,
        config,
    };
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(mut s) = TcpStream::connect(addr)
            && s.local_addr().ok() != Some(addr)
        {
            s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let mut b = [0u8; 7];
            if s.write_all(b"*1\r\n$4\r\nPING\r\n").is_ok()
                && s.read_exact(&mut b).is_ok()
                && &b == b"+PONG\r\n"
            {
                return Some(server);
            }
        }
        if server.child.try_wait().unwrap().is_some() || Instant::now() > deadline {
            return None;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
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

/// Every reply arrives, in order and with the right bytes, though the
/// replies in flight are far past the limit.
/// Serial: the servers of both tests would share the user's one allowance.
#[test]
#[serial]
fn pipelined_large_replies_all_arrive_under_a_low_memlock_limit() {
    if skip() {
        return;
    }
    let server = start(MEMLOCK, None);
    load(server.addr);
    for round in 0..3 {
        let (_s, got, want, end) = pipelined_gets(server.addr);
        assert!(
            got == want[..got.len()],
            "round {round}: a reply came out of place after {} bytes",
            got.iter().zip(&want).take_while(|(a, b)| a == b).count()
        );
        assert_eq!(
            end,
            End::Full,
            "round {round}: {} of {} replies arrived (if this machine runs other \
             io_uring programs as this user, they share the allowance)",
            got.len() as f64 / reply(0).len() as f64,
            KEYS
        );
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
