//! Start-up of the proxies and fake backends of the integration tests: a port
//! per server that no other test process can take, and one wait for a server
//! to be ready. The same scheme as `server/tests/common/mod.rs`.
//!
//! Ports: a port picked by binding a port and closing the socket can be
//! picked again by another test process before the server binds it. Here the
//! port stays bound, by a socket with `SO_REUSEADDR` that does not listen,
//! for as long as the [`PortReservation`] lives. The kernel does not give a
//! bound port to another `bind` of port 0, nor take it as the source port of
//! a connect, and refuses a `bind` of it without `SO_REUSEADDR`; the server's
//! own listener (ringline sets `SO_REUSEADDR`) can still bind and listen on
//! it, since the reserving socket is not listening.
//!
//! Fake backends built on ringline are given no blocking pool
//! ([`ringline_config`]): ringline runs that pool at `SCHED_IDLE`, and on a
//! loaded machine such a thread can hold the memory map lock of the whole
//! test process for seconds, stalling every proxy and backend in it. The
//! proxy starts no blocking pool for the same reason.

// Each test file compiles its own copy and uses part of it.
#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::thread;
use std::time::{Duration, Instant};

/// How long a test waits for a proxy or backend to be ready.
pub const START_LIMIT: Duration = Duration::from_secs(60);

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

/// A ringline config builder for a fake backend: one unpinned worker and no
/// blocking pool (see the module comment).
pub fn ringline_config() -> ringline::ConfigBuilder {
    ringline::ConfigBuilder::new()
        .workers(1)
        .pin_to_core(false)
        .blocking_threads(0)
}

/// Wait until the proxy at `addr` answers a `PING`, which it answers itself.
///
/// A connect alone is not enough: it succeeds as soon as the listener
/// exists, before the acceptor thread and the worker have run, and on a
/// loaded machine the first command could then wait for them within its own
/// read timeout. `finished` says whether the proxy's thread has ended, as
/// one that could not bind its port does; the wait then fails at once. The
/// limit only keeps a proxy that hangs from hanging the test.
pub fn wait_for_proxy(addr: &str, finished: impl Fn() -> bool) {
    wait_until_ready(addr, finished, |stream| {
        exchange(stream, b"*1\r\n$4\r\nPING\r\n", b"+PONG\r\n")
    })
}

/// Wait until a fake backend at `addr` listens. Its listener is created once
/// its worker is ready, as ringline's is.
pub fn wait_for_listener(addr: &str, finished: impl Fn() -> bool) {
    wait_until_ready(addr, finished, |_| true)
}

fn wait_until_ready(
    addr: &str,
    finished: impl Fn() -> bool,
    probe: impl Fn(&mut TcpStream) -> bool,
) {
    let target: SocketAddr = addr.parse().expect("a socket address");
    let start = Instant::now();
    loop {
        assert!(
            !finished(),
            "the server at {addr} exited before it was ready"
        );
        assert!(
            start.elapsed() < START_LIMIT,
            "the server at {addr} was not ready within {START_LIMIT:?}"
        );
        if let Ok(mut stream) = TcpStream::connect_timeout(&target, Duration::from_millis(500))
            && probe(&mut stream)
        {
            let took = start.elapsed();
            if took > Duration::from_secs(5) {
                eprintln!("the server at {addr} was ready after {took:?}");
            }
            return;
        }
        thread::sleep(Duration::from_millis(10));
    }
}

/// Send `request` and read until `expected` has arrived; false on any other
/// reply, a close or an error. The wait for each read is long: the caller
/// waits for a server that is starting.
fn exchange(stream: &mut TcpStream, request: &[u8], expected: &[u8]) -> bool {
    stream.set_nodelay(true).ok();
    stream.set_read_timeout(Some(Duration::from_secs(5))).ok();
    if stream.write_all(request).is_err() {
        return false;
    }
    let mut reply = Vec::new();
    let mut buf = [0u8; 64];
    while reply.len() < expected.len() {
        match stream.read(&mut buf) {
            Ok(0) | Err(_) => return false,
            Ok(n) => reply.extend_from_slice(&buf[..n]),
        }
    }
    reply == expected
}
