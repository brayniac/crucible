//! Start-up of a server for an integration test: one port per server that no
//! other test process can take, and one wait for the server to answer.
//!
//! Every test file that starts a server uses [`TestServer::start`]. It runs
//! the server on a thread of its own and polls until the server answers a
//! probe, for up to [`START_LIMIT`]: on a loaded machine a server can take
//! many seconds to start (the test runner starts one test binary per crate,
//! each with its threads, beside whatever else the machine runs), so the
//! limit is long, and the wait returns as soon as the server answers. A
//! server thread that ends before it answers, with an error or a panic,
//! fails the test at once with that error, so a server that cannot start
//! does not cost the test the whole limit.
//!
//! Ports: a port picked by binding port 0 and closing the socket can be
//! picked again by another test process before the server binds it. Here the
//! port stays bound, by a socket with `SO_REUSEADDR` that does not listen,
//! for as long as the [`TestServer`] lives. The kernel does not give a bound
//! port to another `bind` of port 0, and refuses a `bind` of it without
//! `SO_REUSEADDR`; the server's own listener (ringline sets `SO_REUSEADDR`)
//! can still bind and listen on it, since the reserving socket is not
//! listening. A server whose bind fails anyway (a process that picked the
//! port by hand) is started again on another port.

#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

/// How long [`TestServer::start`] waits for a server to answer.
pub const START_LIMIT: Duration = Duration::from_secs(60);

/// How many times a server whose bind fails is started on another port.
const BIND_ATTEMPTS: usize = 5;

/// A port on 127.0.0.1 held for this process: see the module comment.
pub struct PortReservation {
    _socket: OwnedFd,
    port: u16,
}

impl PortReservation {
    pub fn new() -> Self {
        // SAFETY: plain socket calls on a socket this function owns; the
        // address passed to `bind` and `getsockname` is a local
        // `sockaddr_in` of the length given.
        unsafe {
            let fd = libc::socket(libc::AF_INET, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
            assert!(fd >= 0, "socket: {}", std::io::Error::last_os_error());
            let socket = OwnedFd::from_raw_fd(fd);
            let one: libc::c_int = 1;
            let ret = libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_REUSEADDR,
                &one as *const _ as *const libc::c_void,
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
            assert_eq!(ret, 0, "SO_REUSEADDR: {}", std::io::Error::last_os_error());
            let mut addr: libc::sockaddr_in = std::mem::zeroed();
            addr.sin_family = libc::AF_INET as libc::sa_family_t;
            addr.sin_addr.s_addr = u32::from(std::net::Ipv4Addr::LOCALHOST).to_be();
            addr.sin_port = 0;
            let len = std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t;
            let ret = libc::bind(
                socket.as_raw_fd(),
                &addr as *const _ as *const libc::sockaddr,
                len,
            );
            assert_eq!(ret, 0, "bind: {}", std::io::Error::last_os_error());
            let mut len = len;
            let ret = libc::getsockname(
                socket.as_raw_fd(),
                &mut addr as *mut _ as *mut libc::sockaddr,
                &mut len,
            );
            assert_eq!(ret, 0, "getsockname: {}", std::io::Error::last_os_error());
            Self {
                _socket: socket,
                port: u16::from_be(addr.sin_port),
            }
        }
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn addr(&self) -> SocketAddr {
        SocketAddr::from(([127, 0, 0, 1], self.port))
    }
}

impl Default for PortReservation {
    fn default() -> Self {
        Self::new()
    }
}

/// A check that a server is up: true when it answers on `stream`.
pub type Probe = fn(&mut TcpStream) -> bool;

/// The server accepted the connection. Enough for a server whose listener
/// is created only once its workers are ready, as ringline's is.
pub fn accepts(_stream: &mut TcpStream) -> bool {
    true
}

/// The server answers a RESP `PING` with `+PONG`.
pub fn resp_ping(stream: &mut TcpStream) -> bool {
    exchange(stream, b"*1\r\n$4\r\nPING\r\n", b"+PONG")
}

/// The server answers a memcache ASCII `version` with `VERSION`.
pub fn memcache_version(stream: &mut TcpStream) -> bool {
    exchange(stream, b"version\r\n", b"VERSION")
}

/// The server answers an HTTP request with an HTTP status line.
pub fn http(stream: &mut TcpStream) -> bool {
    exchange(
        stream,
        b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        b"HTTP/1.",
    )
}

fn exchange(stream: &mut TcpStream, request: &[u8], expected: &[u8]) -> bool {
    stream.set_nodelay(true).ok();
    stream.set_read_timeout(Some(Duration::from_secs(2))).ok();
    if stream.write_all(request).is_err() {
        return false;
    }
    let mut reply = Vec::new();
    let mut buf = [0u8; 256];
    while reply.len() < expected.len() {
        match stream.read(&mut buf) {
            Ok(0) | Err(_) => return false,
            Ok(n) => reply.extend_from_slice(&buf[..n]),
        }
    }
    reply.starts_with(expected)
}

type ServerFn = dyn Fn(u16, Arc<AtomicBool>) -> Result<(), String> + Send + Sync;

/// A server running on a thread of its own, for one test.
///
/// Dropping it sets its shutdown flag and waits a while for the thread.
pub struct TestServer {
    addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<Result<(), String>>>,
    // Dropped after the thread has been waited for: the port stays held
    // until the server has let it go.
    _port: PortReservation,
}

impl TestServer {
    /// Start a server and wait until it answers `probe`.
    ///
    /// `run` runs the server on the port it is given until the shutdown flag
    /// it is given is set, and returns the server's error if it ends with
    /// one. It is called again, on another port, if the server cannot bind
    /// its port.
    ///
    /// Panics, with the server's error, if the server thread ends before the
    /// server answers; and if the server does not answer within
    /// [`START_LIMIT`].
    pub fn start<F>(probe: Probe, run: F) -> Self
    where
        F: Fn(u16, Arc<AtomicBool>) -> Result<(), String> + Send + Sync + 'static,
    {
        Self::start_with_limit(probe, START_LIMIT, run)
    }

    /// [`TestServer::start`] with a limit other than [`START_LIMIT`].
    pub fn start_with_limit<F>(probe: Probe, limit: Duration, run: F) -> Self
    where
        F: Fn(u16, Arc<AtomicBool>) -> Result<(), String> + Send + Sync + 'static,
    {
        let run: Arc<ServerFn> = Arc::new(run);
        let started = Instant::now();
        let mut attempt = 1;
        loop {
            // One flag per attempt: dropping a server that could not bind
            // sets its flag.
            let shutdown = Arc::new(AtomicBool::new(false));
            let port = PortReservation::new();
            let addr = port.addr();
            let handle = {
                let run = run.clone();
                let shutdown = shutdown.clone();
                let port = port.port();
                thread::Builder::new()
                    .name(format!("test-server-{port}"))
                    .spawn(move || run(port, shutdown))
                    .expect("spawn server thread")
            };
            let mut server = TestServer {
                addr,
                shutdown,
                handle: Some(handle),
                _port: port,
            };
            match server.wait_until_answers(probe, started, limit) {
                Ok(()) => {
                    let took = started.elapsed();
                    if took > Duration::from_secs(5) {
                        eprintln!("server at {addr} answered after {took:?}");
                    }
                    return server;
                }
                Err(error) if is_bind_failure(&error) && attempt < BIND_ATTEMPTS => {
                    eprintln!("server at {addr} could not bind ({error}); trying another port");
                    attempt += 1;
                }
                Err(error) => panic!("{error}"),
            }
        }
    }

    fn wait_until_answers(
        &mut self,
        probe: Probe,
        started: Instant,
        limit: Duration,
    ) -> Result<(), String> {
        let addr = self.addr;
        wait_until_answers(addr, probe, started, limit, || {
            if !self.is_finished() {
                return None;
            }
            let outcome = self.handle.take().expect("handle").join();
            Some(match outcome {
                Ok(Ok(())) => {
                    format!("server thread for {addr} ended before it answered, with no error")
                }
                Ok(Err(e)) => format!("server thread for {addr} ended before it answered: {e}"),
                Err(panic) => format!(
                    "server thread for {addr} panicked before it answered: {}",
                    panic_message(&*panic)
                ),
            })
        })
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    /// A new connection to the server, with `TCP_NODELAY`.
    pub fn connect(&self) -> TcpStream {
        let stream = TcpStream::connect(self.addr)
            .unwrap_or_else(|e| panic!("connect to {}: {e}", self.addr));
        stream.set_nodelay(true).unwrap();
        stream
    }

    /// The server's shutdown flag.
    pub fn shutdown_flag(&self) -> &Arc<AtomicBool> {
        &self.shutdown
    }

    /// Set the shutdown flag; the server stops on its own after that.
    pub fn signal_shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
    }

    /// Whether the server thread has ended.
    pub fn is_finished(&self) -> bool {
        self.handle.as_ref().is_none_or(|h| h.is_finished())
    }

    /// Wait up to `limit` for the server thread to end; true if it has.
    pub fn wait_finished(&self, limit: Duration) -> bool {
        let start = Instant::now();
        while !self.is_finished() && start.elapsed() < limit {
            thread::sleep(Duration::from_millis(10));
        }
        self.is_finished()
    }

    /// Wait for the server thread to end and return how it ended: `Err`
    /// with the panic if it panicked, else what the server returned.
    pub fn join(mut self) -> thread::Result<Result<(), String>> {
        match self.handle.take() {
            Some(handle) => handle.join(),
            None => Ok(Ok(())),
        }
    }

    /// Set the shutdown flag and wait up to `limit` for the thread to end;
    /// true if it has (it is then joined).
    pub fn stop(mut self, limit: Duration) -> bool {
        self.signal_shutdown();
        let finished = self.wait_finished(limit);
        if finished && let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
        finished
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.signal_shutdown();
        if let Some(handle) = self.handle.take() {
            let start = Instant::now();
            while !handle.is_finished() && start.elapsed() < Duration::from_secs(10) {
                thread::sleep(Duration::from_millis(10));
            }
            if handle.is_finished() {
                let _ = handle.join();
            }
        }
    }
}

/// Poll until the server at `addr` answers `probe`, `ended` says the server
/// has ended, or `limit` has passed since `started`.
///
/// `ended` returns `None` while the server runs, and once it has ended, the
/// message to fail with (which should say how it ended). For a server that
/// [`TestServer`] does not run, such as a child process.
pub fn wait_until_answers(
    addr: SocketAddr,
    probe: Probe,
    started: Instant,
    limit: Duration,
    mut ended: impl FnMut() -> Option<String>,
) -> Result<(), String> {
    loop {
        if let Some(error) = ended() {
            return Err(error);
        }
        if started.elapsed() >= limit {
            return Err(format!(
                "server at {addr} did not answer within {limit:?}; it is still running"
            ));
        }
        if let Ok(mut stream) = TcpStream::connect_timeout(&addr, Duration::from_millis(100))
            && probe(&mut stream)
        {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(10));
    }
}

/// [`wait_until_answers`] for a server run as a child process, which writes
/// its stdout and stderr to `output`: when the child exits first, the error
/// gives its exit status and the end of its output.
pub fn wait_for_child(
    addr: SocketAddr,
    probe: Probe,
    started: Instant,
    child: &mut std::process::Child,
    output: &std::path::Path,
) -> Result<(), String> {
    wait_until_answers(addr, probe, started, START_LIMIT, || {
        let status = child.try_wait().unwrap()?;
        let output = std::fs::read_to_string(output).unwrap_or_default();
        let output = output.trim();
        let tail = &output[output.floor_char_boundary(output.len().saturating_sub(2000))..];
        Some(format!(
            "server process for {addr} exited before it answered, {status}: {tail}"
        ))
    })
}

/// Stdout and stderr for a child server, both to the file at `path`.
pub fn child_output(path: &std::path::Path) -> (std::process::Stdio, std::process::Stdio) {
    let file = std::fs::File::create(path).unwrap();
    (file.try_clone().unwrap().into(), file.into())
}

/// Whether a server's error says it could not bind its port.
pub fn is_bind_failure(error: &str) -> bool {
    error.contains("Address already in use") || error.contains("os error 98")
}

pub fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = panic.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = panic.downcast_ref::<String>() {
        s.clone()
    } else {
        "(not a string)".to_string()
    }
}

/// `server::async_native::run` with its error as a string, for
/// [`TestServer::start`].
pub fn run<C: cache_core::Cache + 'static>(
    config: &server::Config,
    cache: C,
    shutdown: Arc<AtomicBool>,
    drain_timeout: Duration,
) -> Result<(), String> {
    server::async_native::run(config, cache, shutdown, drain_timeout).map_err(|e| e.to_string())
}

/// A server config parsed from TOML, with the parse error's message as the
/// error. It is not validated: call `validate` where a test did before.
pub fn config(toml_str: &str) -> Result<server::Config, String> {
    toml::from_str(toml_str).map_err(|e| format!("config does not parse: {e}"))
}

/// [`config`], then `validate`.
pub fn validated_config(toml_str: &str) -> Result<server::Config, String> {
    let config = config(toml_str)?;
    config
        .validate()
        .map_err(|e| format!("config is not valid: {e}"))?;
    Ok(config)
}
