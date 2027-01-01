//! Waits that take a ringline timer slot: a worker has 256 by default, and
//! the server must go on answering when more connections than that wait at
//! once, or after more than that went away while waiting.
//!
//! A SET that finds no room waits and tries again until
//! `set_retry_timeout_us`. A slab cache with the eviction policy `none`
//! never makes room, so once it is full every SET of the full size class
//! waits for the whole timeout, and the test can hold many such waits at
//! once.
//!
//! The server runs as a child process: a panic of a worker in a release
//! build aborts it, and the test must see that.

mod common;

use common::PortReservation;
use serial_test::serial;
use std::cell::RefCell;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::AsRawFd;
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

const SERVER: &str = env!("CARGO_BIN_EXE_crucible-server");

/// More than ringline's default of 256 timer slots per worker.
const WAITERS: usize = 300;
/// How long a SET waits for room before it gives up (with `+OK`).
const RETRY_TIMEOUT: Duration = Duration::from_secs(4);
/// Small enough to be stored with `set`: a large value is received into a
/// reservation, which a full slab cache refuses at once.
const VALUE: usize = 1000;

struct Server {
    child: RefCell<Child>,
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
        let child = self.child.get_mut();
        let _ = child.kill();
        let _ = child.wait();
        let _ = std::fs::remove_file(&self.config);
        let _ = std::fs::remove_file(&self.output);
    }
}

impl Server {
    fn start() -> Server {
        // The ports are reserved (see `common`), so no other test takes
        // them, and a connection attempt before the server listens cannot be
        // given the server's port as its source port and connect to itself.
        // A server that cannot bind anyway, to a port some other process
        // picked by hand, is started again on other ports; any other failure
        // fails the test.
        let started = Instant::now();
        for _ in 0..5 {
            match Self::try_start(started) {
                Ok(server) => return server,
                Err(e) if common::is_bind_failure(&e) => eprintln!("{e}; trying other ports"),
                Err(e) => panic!("{e}"),
            }
        }
        panic!("server could not bind a port in 5 attempts");
    }

    fn try_start(started: Instant) -> Result<Server, String> {
        let ports = [PortReservation::new(), PortReservation::new()];
        let (port, metrics) = (ports[0].port(), ports[1].port());
        let config = std::env::temp_dir().join(format!(
            "crucible-timer-slots-{}-{port}.toml",
            std::process::id()
        ));
        let output = config.with_extension("out");
        std::fs::write(
            &config,
            format!(
                r#"
[workers]
threads = 1

[cache]
backend = "slab"
policy = "none"
heap_size = "2MB"
slab_size = "1MB"
max_value_size = "512KB"
hashtable_power = 12
set_retry_timeout_us = {}

[[listener]]
protocol = "resp"
address = "127.0.0.1:{port}"

[metrics]
address = "127.0.0.1:{metrics}"

[uring]
buffer_count = 1024
buffer_size = "4KB"
"#,
                RETRY_TIMEOUT.as_micros()
            ),
        )
        .unwrap();
        // The server logs its error to stdout, and `eprintln!`s some to
        // stderr.
        let (stdout, stderr) = common::child_output(&output);
        let child = Command::new(SERVER)
            .arg(&config)
            .env_remove("CRUCIBLE_ZERO_COPY_BUDGET")
            .env_remove("CRUCIBLE_SEND_POOL_SLOTS")
            .stdout(stdout)
            .stderr(stderr)
            .spawn()
            .expect("server starts");
        let server = Server {
            child: RefCell::new(child),
            addr: format!("127.0.0.1:{port}").parse().unwrap(),
            metrics: format!("127.0.0.1:{metrics}").parse().unwrap(),
            config,
            output,
            _ports: ports,
        };
        common::wait_for_child(
            server.addr,
            common::resp_ping,
            started,
            &mut server.child.borrow_mut(),
            &server.output,
        )?;
        Ok(server)
    }

    fn connect(&self) -> TcpStream {
        let s = TcpStream::connect(self.addr).unwrap();
        s.set_read_timeout(Some(RETRY_TIMEOUT * 5)).unwrap();
        s
    }

    /// Fill the cache, so that every further SET of the same size waits for
    /// room for the whole retry timeout.
    fn fill(&self) {
        let mut s = self.connect();
        // A SET that is answered at once was stored; one that waits found
        // the cache full.
        s.set_read_timeout(Some(Duration::from_millis(500)))
            .unwrap();
        for i in 0.. {
            assert!(i < 10_000, "the cache never filled");
            s.write_all(&set(&format!("fill:{i}"))).unwrap();
            let mut b = [0u8; 5];
            match s.read_exact(&mut b) {
                Ok(()) => {
                    if &b != b"+OK\r\n" {
                        let mut rest = [0u8; 200];
                        let n = s.read(&mut rest).unwrap_or(0);
                        panic!(
                            "fill SET {i}: {}{}",
                            String::from_utf8_lossy(&b),
                            String::from_utf8_lossy(&rest[..n])
                        );
                    }
                }
                Err(e) if is_timeout(&e) => break,
                Err(e) => panic!("fill SET {i}: {e}"),
            }
        }
    }

    /// The server is up, and a new connection is answered at once.
    fn answers(&self) {
        assert!(
            self.child_alive(),
            "the server exited: {:?}",
            self.exit_status()
        );
        let mut s = self.connect();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        assert!(ping(&mut s), "the worker did not answer a PING");
    }

    fn child_alive(&self) -> bool {
        self.child.borrow_mut().try_wait().unwrap().is_none()
    }

    /// How the server exited, if it did.
    fn exit_status(&self) -> String {
        match self.child.borrow_mut().try_wait().unwrap() {
            None => "still running".into(),
            Some(status) => match status.signal() {
                Some(sig) => format!("killed by signal {sig}"),
                None => format!("{status}"),
            },
        }
    }

    /// The metric `name`.
    fn metric(&self, name: &str) -> i64 {
        let mut s = TcpStream::connect(self.metrics).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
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

    /// Poll until the metric `name` is `n`.
    fn wait_for(&self, name: &str, n: i64) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            assert!(
                self.child_alive(),
                "the server exited: {}",
                self.exit_status()
            );
            let value = self.metric(name);
            if value == n {
                return;
            }
            assert!(Instant::now() < deadline, "{name} is {value}, not {n}");
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Poll until `connections_active` is `n`.
    fn wait_for_active(&self, n: i64) {
        self.wait_for("connections_active", n);
    }
}

fn is_timeout(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
    )
}

fn ping(s: &mut TcpStream) -> bool {
    let mut b = [0u8; 7];
    s.write_all(b"*1\r\n$4\r\nPING\r\n").is_ok()
        && s.read_exact(&mut b).is_ok()
        && &b == b"+PONG\r\n"
}

fn set(key: &str) -> Vec<u8> {
    let mut c = format!("*3\r\n$3\r\nSET\r\n${}\r\n{key}\r\n${VALUE}\r\n", key.len()).into_bytes();
    c.extend(std::iter::repeat_n(b'v', VALUE));
    c.extend_from_slice(b"\r\n");
    c
}

/// `n` connections, each with a SET sent that waits for room.
fn waiting_sets(server: &Server, n: usize) -> Vec<TcpStream> {
    let mut conns: Vec<TcpStream> = (0..n).map(|_| server.connect()).collect();
    for (i, s) in conns.iter_mut().enumerate() {
        s.write_all(&set(&format!("wait:{i}"))).unwrap();
    }
    conns
}

/// More SETs than a worker has timer slots wait for room at once. Each is
/// answered when it gives up, and the worker answers other clients
/// meanwhile.
#[test]
#[serial]
fn more_connections_wait_at_once_than_a_worker_has_timer_slots() {
    let server = Server::start();
    server.fill();
    let mut conns = waiting_sets(&server, WAITERS);
    server.wait_for_active(WAITERS as i64);
    server.answers();
    for (i, s) in conns.iter_mut().enumerate() {
        let mut b = [0u8; 5];
        s.read_exact(&mut b)
            .unwrap_or_else(|e| panic!("SET {i} got no reply: {e}"));
        assert_eq!(&b, b"+OK\r\n", "SET {i}");
    }
    // More waited than there are slots: some waited without one.
    assert!(server.metric("ringline_pool_timer_exhausted") > 0);
    server.answers();
}

/// More clients than a worker has timer slots disconnect while their SET
/// waits for room. The worker goes on answering, and a SET that waits after
/// them is answered too.
#[test]
#[serial]
fn more_clients_leave_while_waiting_than_a_worker_has_timer_slots() {
    let server = Server::start();
    server.fill();
    // In rounds, so that never more than a few wait at once: what is left
    // to run out of is the slots that the dropped waits did not give back.
    for round in 0..WAITERS / 50 {
        let retries = server.metric("cache_set_retries");
        let conns = waiting_sets(&server, 50);
        // Each wait has begun: the SETs were read and found no room.
        server.wait_for("cache_set_retries", retries + 50);
        drop(conns);
        server.wait_for_active(0);
        assert!(
            server.child_alive(),
            "the server exited in round {round}: {}",
            server.exit_status()
        );
    }
    server.answers();
    let mut s = waiting_sets(&server, 1).pop().unwrap();
    let mut b = [0u8; 5];
    s.read_exact(&mut b)
        .unwrap_or_else(|e| panic!("the SET after the disconnects got no reply: {e}"));
    assert_eq!(&b, b"+OK\r\n");
    server.answers();
    // The waits of the clients that left gave their slots back: no wait
    // went without one.
    assert_eq!(server.metric("ringline_pool_timer_exhausted"), 0);
}

/// Connections of one worker that linger at once (`LINGER_LIMIT`).
const LINGER_LIMIT: usize = 128;

/// More connections than may linger at once are closed by the server while
/// their clients stay: only so many are kept, and the others are closed at
/// once. Clients that leave, closing or with a reset, give their places
/// back, and their timer slots.
#[test]
#[serial]
fn lingering_connections_are_limited_and_give_their_places_back() {
    let server = Server::start();
    for round in 0..4 {
        let mut conns: Vec<TcpStream> = (0..LINGER_LIMIT + 40).map(|_| server.connect()).collect();
        for s in &mut conns {
            s.write_all(b"*1\r\n:1\r\n").unwrap();
            let mut reply = Vec::new();
            s.read_to_end(&mut reply).unwrap();
            assert!(reply.starts_with(b"-ERR"), "round {round}: {reply:?}");
        }
        server.wait_for_active(LINGER_LIMIT as i64);
        if round % 2 == 1 {
            for s in &conns {
                let linger = libc::linger {
                    l_onoff: 1,
                    l_linger: 0,
                };
                // SAFETY: a valid socket, and a `linger` of the length given.
                let r = unsafe {
                    libc::setsockopt(
                        s.as_raw_fd(),
                        libc::SOL_SOCKET,
                        libc::SO_LINGER,
                        (&raw const linger).cast(),
                        size_of::<libc::linger>() as libc::socklen_t,
                    )
                };
                assert_eq!(r, 0);
            }
        }
        drop(conns);
        server.wait_for_active(0);
    }
    assert_eq!(server.metric("ringline_pool_timer_exhausted"), 0);
    server.answers();
}
