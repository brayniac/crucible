//! The shared start-up of `common`: a server that cannot start fails its
//! test at once with its error, one that does not answer fails at the limit,
//! and a reserved port is held from other processes but not from the server.

mod common;

use common::{PortReservation, TestServer, accepts, panic_message};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// A server whose thread ends with an error fails the start at once,
/// with that error in the message, rather than after the limit.
#[test]
fn a_server_that_cannot_start_fails_at_once_with_its_error() {
    let start = Instant::now();
    let result = std::panic::catch_unwind(|| {
        TestServer::start(accepts, |_port, _shutdown| {
            Err("no such cache backend \"nope\"".to_string())
        })
    });
    let panic = result.err().expect("start should fail");
    let message = panic_message(&*panic);
    assert!(
        message.contains("ended before it answered")
            && message.contains("no such cache backend \"nope\""),
        "message: {message}"
    );
    assert!(start.elapsed() < Duration::from_secs(5));
}

/// The same for a server whose thread panics.
#[test]
fn a_server_that_panics_fails_at_once_with_the_panic() {
    let start = Instant::now();
    let result = std::panic::catch_unwind(|| {
        TestServer::start(accepts, |_port, _shutdown| panic!("cache build failed"))
    });
    let message = panic_message(&*result.err().expect("start should fail"));
    assert!(
        message.contains("panicked before it answered") && message.contains("cache build failed"),
        "message: {message}"
    );
    assert!(start.elapsed() < Duration::from_secs(5));
}

/// A server that never answers fails the start with a message saying so.
#[test]
fn a_server_that_never_answers_fails_at_the_limit() {
    let result = std::panic::catch_unwind(|| {
        TestServer::start_with_limit(accepts, Duration::from_millis(300), |_port, shutdown| {
            while !shutdown.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(10));
            }
            Ok(())
        })
    });
    let message = panic_message(&*result.err().expect("start should fail"));
    assert!(
        message.contains("did not answer within") && message.contains("still running"),
        "message: {message}"
    );
}

/// A server that cannot bind its port is started again on another one, and
/// that server is not told to stop because the first was given up.
#[test]
fn a_server_that_cannot_bind_is_started_on_another_port() {
    let ports = Arc::new(Mutex::new(Vec::new()));
    let seen = ports.clone();
    let server = TestServer::start(accepts, move |port, shutdown| {
        let attempt = {
            let mut seen = seen.lock().unwrap();
            seen.push(port);
            seen.len()
        };
        if attempt == 1 {
            return Err("Address already in use (os error 98)".to_string());
        }
        let _listener = std::net::TcpListener::bind(("127.0.0.1", port)).unwrap();
        while !shutdown.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(10));
        }
        Ok(())
    });
    assert_eq!(ports.lock().unwrap().len(), 2);
    assert_eq!(server.port(), ports.lock().unwrap()[1]);
    assert!(
        !server.wait_finished(Duration::from_millis(200)),
        "the second server was stopped"
    );
    assert!(server.stop(Duration::from_secs(5)));
}

/// Dropping the server stops it and waits for it to end.
#[test]
fn a_dropped_server_has_stopped() {
    let ended = Arc::new(AtomicBool::new(false));
    let seen = ended.clone();
    let server = TestServer::start(accepts, move |port, shutdown| {
        let _listener = std::net::TcpListener::bind(("127.0.0.1", port)).unwrap();
        while !shutdown.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(10));
        }
        seen.store(true, Ordering::SeqCst);
        Ok(())
    });
    drop(server);
    assert!(ended.load(Ordering::SeqCst), "still running after the drop");
}

/// Bind `addr` with a socket that does not set `SO_REUSEADDR`.
fn bind_without_reuseaddr(addr: SocketAddr) -> std::io::Result<()> {
    let SocketAddr::V4(v4) = addr else {
        panic!("not IPv4: {addr}")
    };
    // SAFETY: plain socket calls on a socket this function owns; the address
    // is a local `sockaddr_in` of the length given.
    unsafe {
        let fd = libc::socket(libc::AF_INET, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
        assert!(fd >= 0, "socket: {}", std::io::Error::last_os_error());
        let socket = OwnedFd::from_raw_fd(fd);
        let mut sin: libc::sockaddr_in = std::mem::zeroed();
        sin.sin_family = libc::AF_INET as libc::sa_family_t;
        sin.sin_addr.s_addr = u32::from(*v4.ip()).to_be();
        sin.sin_port = v4.port().to_be();
        let len = std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t;
        let addr = &sin as *const _ as *const libc::sockaddr;
        if libc::bind(socket.as_raw_fd(), addr, len) < 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    }
}

/// A reserved port is refused to a bind without `SO_REUSEADDR`, but a
/// listener with it (std's, like ringline's) can listen on the port, and a
/// second listener cannot.
#[test]
fn a_reserved_port_is_held_but_a_server_can_listen_on_it() {
    let reserved = PortReservation::new();
    assert_eq!(
        bind_without_reuseaddr(reserved.addr()).unwrap_err().kind(),
        std::io::ErrorKind::AddrInUse
    );
    let listener = std::net::TcpListener::bind(reserved.addr()).expect("listen");
    assert!(std::net::TcpListener::bind(reserved.addr()).is_err());
    let _client = TcpStream::connect(reserved.addr()).expect("connect");
    listener.accept().expect("accept");
}

/// A real server with a configuration it cannot start with (a TLS
/// certificate that does not exist) fails its test at once, with the
/// server's own error in the message.
#[test]
fn a_real_server_with_a_bad_config_fails_at_once_with_its_error() {
    let start = Instant::now();
    let result = std::panic::catch_unwind(|| {
        TestServer::start(common::resp_ping, |port, shutdown| {
            let config = common::config(&format!(
                r#"
                [workers]
                threads = 1

                [cache]
                backend = "segment"
                heap_size = "4MB"
                segment_size = "1MB"
                hashtable_power = 10

                [[listener]]
                protocol = "resp"
                address = "127.0.0.1:{port}"

                [listener.tls]
                cert = "/nonexistent/crucible-test/cert.pem"
                key = "/nonexistent/crucible-test/key.pem"
                "#
            ))?;
            let cache = segcache::SegCache::builder()
                .heap_size(config.cache.heap_size)
                .segment_size(config.cache.segment_size)
                .hashtable_power(config.cache.hashtable_power)
                .build()
                .map_err(|e| format!("cache: {e:?}"))?;
            common::run(&config, cache, shutdown, Duration::from_secs(1))
        })
    });
    let message = panic_message(&*result.err().expect("start should fail"));
    assert!(
        message.contains("ended before it answered") && message.contains("cert.pem"),
        "message: {message}"
    );
    assert!(
        start.elapsed() < Duration::from_secs(10),
        "took {:?}",
        start.elapsed()
    );
}
