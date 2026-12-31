//! The shared start-up of `common`: a server that cannot start fails its
//! test at once with its error, one that does not answer fails at the limit,
//! and a reserved port is held from other processes but not from the server.

mod common;

use common::{PortReservation, TestServer, accepts, panic_message};
use std::net::TcpStream;
use std::sync::atomic::Ordering;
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

/// A reserved port is not handed to another bind of port 0, but a listener
/// with `SO_REUSEADDR` (std's, like ringline's) can listen on it, and a
/// second listener cannot.
#[test]
fn a_reserved_port_is_held_but_a_server_can_listen_on_it() {
    let reserved = PortReservation::new();
    for _ in 0..2000 {
        let other = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        assert_ne!(other.local_addr().unwrap().port(), reserved.port());
    }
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
