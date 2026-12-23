//! Replies on the wire that a connection must not lose or hold back:
//! a memcache binary SET whose last bytes go straight into the cache, and
//! the replies queued for a connection the server closes.

use cache_core::Cache;
use serial_test::serial;
use std::io::{ErrorKind, Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

fn get_available_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

struct TestServer {
    port: u16,
    shutdown: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl TestServer {
    fn start<C: Cache + Send + 'static>(cache: C) -> Self {
        let port = get_available_port();
        let shutdown = Arc::new(AtomicBool::new(false));
        let flag = shutdown.clone();
        let handle = thread::spawn(move || {
            let config: server::Config = toml::from_str(&format!(
                r#"
                [workers]
                threads = 1

                [cache]
                backend = "segment"
                heap_size = "16MB"
                segment_size = "1MB"
                hashtable_power = 12

                [[listener]]
                protocol = "memcache"
                address = "127.0.0.1:{port}"

                [metrics]
                address = "127.0.0.1:0"
                "#
            ))
            .unwrap();
            let _ = server::async_native::run(&config, cache, flag, Duration::from_secs(1));
        });
        // Wait for the listener.
        let deadline = Instant::now() + Duration::from_secs(5);
        while TcpStream::connect(("127.0.0.1", port)).is_err() {
            assert!(Instant::now() < deadline, "server did not start");
            thread::sleep(Duration::from_millis(20));
        }
        Self {
            port,
            shutdown,
            handle: Some(handle),
        }
    }

    fn connect(&self) -> TcpStream {
        let stream = TcpStream::connect(("127.0.0.1", self.port)).unwrap();
        stream.set_nodelay(true).unwrap();
        stream
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let deadline = Instant::now() + Duration::from_secs(5);
            while !handle.is_finished() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

fn segment_cache() -> segcache::SegCache {
    segcache::SegCache::builder()
        .heap_size(16 * 1024 * 1024)
        .segment_size(1024 * 1024)
        .hashtable_power(12)
        .build()
        .unwrap()
}

fn slab_cache() -> slab_cache::SlabCache {
    slab_cache::SlabCache::builder()
        .heap_size(16 * 1024 * 1024)
        .slab_size(1024 * 1024)
        .hashtable_power(12)
        .build()
        .unwrap()
}

fn heap_cache() -> heap_cache::HeapCache {
    heap_cache::HeapCache::builder()
        .memory_limit(64 * 1024 * 1024)
        .hashtable_power(12)
        .build()
        .unwrap()
}

/// A memcache binary SET request.
fn binary_set(key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut req = vec![0x80, 0x01];
    req.extend_from_slice(&(key.len() as u16).to_be_bytes());
    req.extend_from_slice(&[8, 0, 0, 0]);
    req.extend_from_slice(&((8 + key.len() + value.len()) as u32).to_be_bytes());
    req.extend_from_slice(&7u32.to_be_bytes());
    req.extend_from_slice(&[0; 8 + 8]);
    req.extend_from_slice(key);
    req.extend_from_slice(value);
    req
}

/// A SET of `value_len` bytes whose last bytes reach the server after it has
/// received everything before them, and nothing follows it, is answered.
fn set_whose_last_bytes_arrive_alone_is_answered(
    server: &TestServer,
    value_len: usize,
    tail: usize,
) {
    let request = binary_set(b"foo", &vec![b'v'; value_len]);
    let mut stream = server.connect();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let (head, last) = request.split_at(request.len() - tail);
    stream.write_all(head).unwrap();
    // Let the server take the head and wait for the rest of the value.
    thread::sleep(Duration::from_millis(200));
    stream.write_all(last).unwrap();

    let mut reply = [0u8; 24];
    stream
        .read_exact(&mut reply)
        .unwrap_or_else(|e| panic!("value of {value_len}, tail {tail}: no reply: {e}"));
    assert_eq!(reply[0], 0x81);
    assert_eq!(u16::from_be_bytes([reply[6], reply[7]]), 0, "status");
}

fn run_set_cases(server: &TestServer) {
    for value_len in [64 * 1024, 70_000, 500_000] {
        for tail in [1, 100, 4096] {
            set_whose_last_bytes_arrive_alone_is_answered(server, value_len, tail);
        }
    }
}

#[test]
#[serial]
fn large_binary_set_is_answered_with_the_segment_backend() {
    run_set_cases(&TestServer::start(segment_cache()));
}

#[test]
#[serial]
fn large_binary_set_is_answered_with_the_slab_backend() {
    run_set_cases(&TestServer::start(slab_cache()));
}

#[test]
#[serial]
fn large_binary_set_is_answered_with_the_heap_backend() {
    run_set_cases(&TestServer::start(heap_cache()));
}

const BIG_VALUE_LEN: usize = 900_000;

/// The reply to one `get big`.
fn big_get_reply_len() -> usize {
    format!("VALUE big 0 {BIG_VALUE_LEN}\r\n").len() + BIG_VALUE_LEN + "\r\nEND\r\n".len()
}

/// Store the big value and send `gets` GETs, then `closing`, without
/// reading anything.
fn send_gets_then(server: &TestServer, gets: usize, closing: &[u8]) -> TcpStream {
    let mut stream = server.connect();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut set = format!("set big 0 0 {BIG_VALUE_LEN}\r\n").into_bytes();
    set.extend(vec![b'x'; BIG_VALUE_LEN]);
    set.extend_from_slice(b"\r\n");
    stream.write_all(&set).unwrap();
    let mut stored = [0u8; 8];
    stream.read_exact(&mut stored).unwrap();
    assert_eq!(&stored, b"STORED\r\n");

    let mut commands = b"get big\r\n".repeat(gets);
    commands.extend_from_slice(closing);
    stream.write_all(&commands).unwrap();
    stream
}

/// Read until the server closes the connection; returns the bytes read.
fn read_to_close(stream: &mut TcpStream) -> std::io::Result<usize> {
    let mut total = 0;
    let mut chunk = vec![0u8; 64 * 1024];
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => return Ok(total),
            Ok(n) => total += n,
            Err(e) if e.kind() == ErrorKind::ConnectionReset => return Ok(total),
            Err(e) => return Err(e),
        }
    }
}

/// The replies queued ahead of a `quit` reach a client that reads them late.
#[test]
#[serial]
fn replies_queued_before_quit_are_delivered() {
    let server = TestServer::start(segment_cache());
    for gets in [1, 4] {
        let mut stream = send_gets_then(&server, gets, b"quit\r\n");
        // The client takes nothing while the server works through the commands.
        thread::sleep(Duration::from_millis(500));
        let total = read_to_close(&mut stream).expect("the server closes the connection");
        assert_eq!(total, gets * big_get_reply_len(), "{gets} GETs");
    }
}

/// A client that never reads does not keep a closing connection open.
#[test]
#[serial]
fn closing_connection_does_not_wait_for_a_stalled_client() {
    let server = TestServer::start(segment_cache());
    let mut stream = send_gets_then(&server, 4, b"quit\r\n");
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    // Longer than the server waits for a client to take its replies.
    thread::sleep(Duration::from_secs(8));
    let started = Instant::now();
    match read_to_close(&mut stream) {
        Ok(total) => assert!(total < 4 * big_get_reply_len(), "{total}"),
        Err(e) => panic!(
            "the connection was still open after {:?}: {e}",
            started.elapsed()
        ),
    }
}
