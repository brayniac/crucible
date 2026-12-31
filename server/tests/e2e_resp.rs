//! End-to-end tests for RESP protocol.
//!
//! Basic functional tests for Redis RESP protocol operations.

use serial_test::serial;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

/// Get an available port for testing.
fn get_available_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

/// Wait for the server to be ready by polling the port.
fn wait_for_server(addr: SocketAddr, timeout: Duration) -> bool {
    let start = std::time::Instant::now();
    while start.elapsed() < timeout {
        if let Ok(mut stream) = TcpStream::connect_timeout(&addr, Duration::from_millis(50)) {
            stream.set_read_timeout(Some(Duration::from_secs(2))).ok();
            if stream.write_all(b"*1\r\n$4\r\nPING\r\n").is_ok() {
                let mut buf = [0u8; 32];
                if let Ok(n) = stream.read(&mut buf)
                    && n >= 5
                    && &buf[..5] == b"+PONG"
                {
                    return true;
                }
            }
        }
        thread::sleep(Duration::from_millis(50));
    }
    false
}

/// Start a test server and return the shutdown flag.
fn start_test_server(cache_port: u16) -> (thread::JoinHandle<()>, Arc<AtomicBool>) {
    start_segment_test_server(cache_port, false)
}

/// Start a test server on the segment backend, its listener taking FLUSHALL
/// and FLUSHDB if `allow_flush`, and return the shutdown flag.
fn start_segment_test_server(
    cache_port: u16,
    allow_flush: bool,
) -> (thread::JoinHandle<()>, Arc<AtomicBool>) {
    let shutdown = Arc::new(AtomicBool::new(false));
    let shutdown_clone = shutdown.clone();

    let handle = thread::spawn(move || {
        let config_str = format!(
            r#"
            [workers]
            threads = 2

            [cache]
            backend = "segment"
            heap_size = "64MB"
            segment_size = "1MB"
            hashtable_power = 18

            [[listener]]
            protocol = "resp"
            address = "127.0.0.1:{cache_port}"
            allow_flush = {allow_flush}

            [metrics]
            address = "127.0.0.1:0"
            "#
        );

        let config: server::Config = toml::from_str(&config_str).unwrap();
        let cache = segcache::SegCache::builder()
            .heap_size(config.cache.heap_size)
            .segment_size(config.cache.segment_size)
            .hashtable_power(config.cache.hashtable_power)
            .build()
            .unwrap();

        // Use a short drain timeout for tests
        let drain_timeout = Duration::from_millis(500);
        let _ = server::async_native::run(&config, cache, shutdown_clone, drain_timeout);
    });

    (handle, shutdown)
}

/// Stop the test server and wait for it to fully shut down.
///
/// This MUST join the server thread to ensure global statics (CONFIG_CHANNEL,
/// WORKERS_INITIALIZED, CONNECTIONS_ACTIVE) are in a clean state before the
/// next `#[serial]` test starts.
fn stop_test_server(handle: thread::JoinHandle<()>, shutdown: Arc<AtomicBool>) {
    shutdown.store(true, Ordering::SeqCst);

    // Wait for the server thread to actually finish. The drain timeout in the
    // test config is 500ms, so the server should stop within ~1s.
    let start = std::time::Instant::now();
    while !handle.is_finished() && start.elapsed() < Duration::from_secs(5) {
        thread::sleep(Duration::from_millis(50));
    }

    if handle.is_finished() {
        let _ = handle.join();
    }

    // Brief pause for kernel to release the listening socket (TIME_WAIT).
    thread::sleep(Duration::from_millis(100));
}

/// Send a RESP command and read the response.
fn send_command(stream: &mut TcpStream, cmd: &[u8]) -> Vec<u8> {
    stream.write_all(cmd).unwrap();
    stream.flush().unwrap();

    let mut response = vec![0u8; 4096];
    stream
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();

    match stream.read(&mut response) {
        Ok(n) => {
            response.truncate(n);
            response
        }
        Err(_) => Vec::new(),
    }
}

/// Build a RESP SET command.
fn set_cmd(key: &str, value: &str) -> Vec<u8> {
    format!(
        "*3\r\n$3\r\nSET\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
        key.len(),
        key,
        value.len(),
        value
    )
    .into_bytes()
}

/// Build a RESP GET command.
fn get_cmd(key: &str) -> Vec<u8> {
    format!("*2\r\n$3\r\nGET\r\n${}\r\n{}\r\n", key.len(), key).into_bytes()
}

/// Build a RESP DEL command.
fn del_cmd(key: &str) -> Vec<u8> {
    format!("*2\r\n$3\r\nDEL\r\n${}\r\n{}\r\n", key.len(), key).into_bytes()
}

/// Test basic PING command.
#[test]
#[serial]
fn test_ping() {
    let cache_port = get_available_port();
    let (handle, shutdown) = start_test_server(cache_port);

    let addr: SocketAddr = format!("127.0.0.1:{}", cache_port).parse().unwrap();
    assert!(
        wait_for_server(addr, Duration::from_secs(5)),
        "Server failed to start within timeout"
    );

    let mut conn = TcpStream::connect(addr).expect("Failed to connect");
    conn.set_nodelay(true).unwrap();

    let resp = send_command(&mut conn, b"*1\r\n$4\r\nPING\r\n");
    assert_eq!(&resp, b"+PONG\r\n", "PING should return PONG");

    // Close connection before stopping server
    drop(conn);
    stop_test_server(handle, shutdown);
}

/// Test SET and GET cycle.
#[test]
#[serial]
fn test_set_get() {
    let cache_port = get_available_port();
    let (handle, shutdown) = start_test_server(cache_port);

    let addr: SocketAddr = format!("127.0.0.1:{}", cache_port).parse().unwrap();
    assert!(
        wait_for_server(addr, Duration::from_secs(5)),
        "Server failed to start within timeout"
    );

    let mut conn = TcpStream::connect(addr).expect("Failed to connect");
    conn.set_nodelay(true).unwrap();

    // SET
    let resp = send_command(&mut conn, &set_cmd("mykey", "myvalue"));
    assert_eq!(&resp, b"+OK\r\n", "SET should return OK");

    // GET
    let resp = send_command(&mut conn, &get_cmd("mykey"));
    assert_eq!(&resp, b"$7\r\nmyvalue\r\n", "GET should return the value");

    drop(conn);
    stop_test_server(handle, shutdown);
}

/// Test GET on non-existent key.
#[test]
#[serial]
fn test_get_nonexistent() {
    let cache_port = get_available_port();
    let (handle, shutdown) = start_test_server(cache_port);

    let addr: SocketAddr = format!("127.0.0.1:{}", cache_port).parse().unwrap();
    assert!(
        wait_for_server(addr, Duration::from_secs(5)),
        "Server failed to start within timeout"
    );

    let mut conn = TcpStream::connect(addr).expect("Failed to connect");
    conn.set_nodelay(true).unwrap();

    let resp = send_command(&mut conn, &get_cmd("nonexistent"));
    assert_eq!(&resp, b"$-1\r\n", "GET on missing key should return nil");

    drop(conn);
    stop_test_server(handle, shutdown);
}

/// Test DEL command.
#[test]
#[serial]
fn test_del() {
    let cache_port = get_available_port();
    let (handle, shutdown) = start_test_server(cache_port);

    let addr: SocketAddr = format!("127.0.0.1:{}", cache_port).parse().unwrap();
    assert!(
        wait_for_server(addr, Duration::from_secs(5)),
        "Server failed to start within timeout"
    );

    let mut conn = TcpStream::connect(addr).expect("Failed to connect");
    conn.set_nodelay(true).unwrap();

    // SET
    let resp = send_command(&mut conn, &set_cmd("delkey", "value"));
    assert_eq!(&resp, b"+OK\r\n");

    // DEL
    let resp = send_command(&mut conn, &del_cmd("delkey"));
    assert_eq!(&resp, b":1\r\n", "DEL should return count of deleted keys");

    // GET should return nil
    let resp = send_command(&mut conn, &get_cmd("delkey"));
    assert_eq!(&resp, b"$-1\r\n", "GET after DEL should return nil");

    drop(conn);
    stop_test_server(handle, shutdown);
}

/// Test multiple concurrent connections.
#[test]
#[serial]
fn test_concurrent_connections() {
    let cache_port = get_available_port();
    let (handle, shutdown) = start_test_server(cache_port);

    let addr: SocketAddr = format!("127.0.0.1:{}", cache_port).parse().unwrap();
    assert!(
        wait_for_server(addr, Duration::from_secs(5)),
        "Server failed to start within timeout"
    );

    // Open multiple connections
    let mut connections: Vec<TcpStream> = (0..10)
        .map(|_| {
            let conn = TcpStream::connect(addr).expect("Failed to connect");
            conn.set_nodelay(true).unwrap();
            conn
        })
        .collect();

    // Each connection sets and gets its own key
    for (i, conn) in connections.iter_mut().enumerate() {
        let key = format!("key{}", i);
        let value = format!("value{}", i);

        let resp = send_command(conn, &set_cmd(&key, &value));
        assert_eq!(&resp, b"+OK\r\n", "SET from connection {} failed", i);

        let resp = send_command(conn, &get_cmd(&key));
        let expected = format!("${}\r\n{}\r\n", value.len(), value);
        assert_eq!(
            resp,
            expected.as_bytes(),
            "GET from connection {} returned wrong value",
            i
        );
    }

    // Verify cross-connection visibility
    for (i, conn) in connections.iter_mut().enumerate() {
        let other_key = format!("key{}", (i + 5) % 10);
        let other_value = format!("value{}", (i + 5) % 10);

        let resp = send_command(conn, &get_cmd(&other_key));
        let expected = format!("${}\r\n{}\r\n", other_value.len(), other_value);
        assert_eq!(
            resp,
            expected.as_bytes(),
            "Cross-connection GET failed for key {}",
            other_key
        );
    }

    // Close all connections before stopping
    drop(connections);
    stop_test_server(handle, shutdown);
}

/// Start a test server on the heap backend with hashes, lists and sets
/// enabled.
fn start_heap_test_server(cache_port: u16) -> (thread::JoinHandle<()>, Arc<AtomicBool>) {
    let shutdown = Arc::new(AtomicBool::new(false));
    let shutdown_clone = shutdown.clone();

    let handle = thread::spawn(move || {
        let config_str = format!(
            r#"
            [workers]
            threads = 2

            [cache]
            backend = "heap"
            heap_size = "64MB"
            hashtable_power = 12
            data_structures = true

            [[listener]]
            protocol = "resp"
            address = "127.0.0.1:{cache_port}"

            [metrics]
            address = "127.0.0.1:0"
            "#
        );

        let config: server::Config = toml::from_str(&config_str).unwrap();
        config.validate().unwrap();
        let cache = heap_cache::HeapCache::builder()
            .memory_limit(config.cache.heap_size)
            .hashtable_power(config.cache.hashtable_power)
            .data_structures(config.cache.data_structures)
            .build()
            .unwrap();

        let drain_timeout = Duration::from_millis(500);
        let _ = server::async_native::run(&config, cache, shutdown_clone, drain_timeout);
    });

    (handle, shutdown)
}

/// A RESP request of the space-separated `args`.
fn request(args: &str) -> Vec<u8> {
    let args: Vec<&str> = args.split(' ').collect();
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        out.extend_from_slice(format!("${}\r\n{arg}\r\n", arg.len()).as_bytes());
    }
    out
}

/// Send `args` and read until `expected.len()` bytes have arrived, or a
/// read times out.
fn exchange(stream: &mut TcpStream, args: &str, expected: &[u8]) -> Vec<u8> {
    stream.write_all(&request(args)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut reply = Vec::new();
    let mut buf = [0u8; 4096];
    while reply.len() < expected.len() {
        match stream.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => reply.extend_from_slice(&buf[..n]),
        }
    }
    reply
}

/// The hash, list and set commands, and TYPE and DEL of each kind of key,
/// through a server on the heap backend.
#[test]
#[serial]
fn test_heap_data_structures() {
    let cache_port = get_available_port();
    let (handle, shutdown) = start_heap_test_server(cache_port);

    let addr: SocketAddr = format!("127.0.0.1:{}", cache_port).parse().unwrap();
    assert!(
        wait_for_server(addr, Duration::from_secs(5)),
        "Server failed to start within timeout"
    );

    let mut conn = TcpStream::connect(addr).expect("Failed to connect");
    conn.set_nodelay(true).unwrap();

    let wrongtype: &[u8] =
        b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
    for (args, expected) in [
        ("HSET h f1 v1 f2 v2", &b":2\r\n"[..]),
        ("HGET h f1", b"$2\r\nv1\r\n"),
        (
            "HGETALL h",
            b"*4\r\n$2\r\nf1\r\n$2\r\nv1\r\n$2\r\nf2\r\n$2\r\nv2\r\n",
        ),
        ("HINCRBY h n 5", b":5\r\n"),
        ("LPUSH l a b c", b":3\r\n"),
        ("LRANGE l 0 -1", b"*3\r\n$1\r\nc\r\n$1\r\nb\r\n$1\r\na\r\n"),
        ("RPOP l", b"$1\r\na\r\n"),
        ("LPOP nokey 2", b"*-1\r\n"),
        ("SADD s a", b":1\r\n"),
        ("SMEMBERS s", b"*1\r\n$1\r\na\r\n"),
        ("SISMEMBER s a", b":1\r\n"),
        ("SET str v", b"+OK\r\n"),
        ("HGET str f", wrongtype),
        ("LPUSH h a", wrongtype),
        ("SADD l a", wrongtype),
        ("HSET s f v", wrongtype),
        ("TYPE h", b"+hash\r\n"),
        ("TYPE l", b"+list\r\n"),
        ("TYPE s", b"+set\r\n"),
        ("TYPE str", b"+string\r\n"),
        ("DEL h", b":1\r\n"),
        ("DEL l", b":1\r\n"),
        ("DEL s", b":1\r\n"),
        ("DEL h", b":0\r\n"),
        ("TYPE h", b"+none\r\n"),
        ("HLEN h", b":0\r\n"),
    ] {
        assert_eq!(
            String::from_utf8_lossy(&exchange(&mut conn, args, expected)),
            String::from_utf8_lossy(expected),
            "{args}"
        );
    }

    drop(conn);
    stop_test_server(handle, shutdown);
}

/// Hashes written past the memory limit, through a server on the heap
/// backend, under each eviction policy (CRUCIBLE-109): every HSET is
/// stored, hashes are evicted so the cache stays at its limit, and a SET
/// answered `+OK` afterwards is readable. Before the fix, no HSET evicted,
/// so 2000 of 10 KB took 20 MB of a 4 MB limit, and under `s3fifo` a SET
/// then answered `+OK` and its GET missed.
#[test]
#[serial]
fn test_heap_hashes_past_the_memory_limit_are_evicted() {
    const LIMIT: usize = 4 * 1024 * 1024;
    const VALUE: usize = 10 * 1024;
    for policy in [
        heap_cache::EvictionPolicy::S3Fifo,
        heap_cache::EvictionPolicy::Lfu,
        heap_cache::EvictionPolicy::Random,
    ] {
        let cache_port = get_available_port();
        let cache = Arc::new(
            heap_cache::HeapCache::builder()
                .memory_limit(LIMIT)
                .hashtable_power(16)
                .eviction_policy(policy)
                .data_structures(true)
                .build()
                .unwrap(),
        );
        let shutdown = Arc::new(AtomicBool::new(false));
        let handle = {
            let (cache, shutdown) = (cache.clone(), shutdown.clone());
            thread::spawn(move || {
                let config: server::Config = toml::from_str(&format!(
                    r#"
                    [workers]
                    threads = 2

                    [cache]
                    backend = "heap"
                    heap_size = "4MB"
                    segment_size = "2MB"
                    hashtable_power = 16
                    data_structures = true

                    [[listener]]
                    protocol = "resp"
                    address = "127.0.0.1:{cache_port}"

                    [metrics]
                    address = "127.0.0.1:0"
                    "#
                ))
                .unwrap();
                config.validate().unwrap();
                let _ = server::async_native::run_shared(
                    &config,
                    cache,
                    shutdown,
                    Duration::from_millis(500),
                );
            })
        };

        let addr: SocketAddr = format!("127.0.0.1:{cache_port}").parse().unwrap();
        assert!(
            wait_for_server(addr, Duration::from_secs(5)),
            "{policy:?}: server failed to start"
        );
        let mut conn = TcpStream::connect(addr).expect("connect");
        conn.set_nodelay(true).unwrap();

        let value = "x".repeat(VALUE);
        let mut peak = 0;
        for i in 0..2000 {
            let args = format!("HSET h{i:05} f {value}");
            let reply = exchange(&mut conn, &args, b":1\r\n");
            assert_eq!(
                String::from_utf8_lossy(&reply),
                ":1\r\n",
                "{policy:?}: HSET {i}"
            );
            peak = peak.max(cache.estimated_memory_used());
        }
        // Each HSET makes room for its field before it writes it, so on one
        // connection the estimate never passes the limit; one field of slack
        // covers a create's key, made room for apart from its field.
        assert!(
            peak <= LIMIT + 2 * VALUE,
            "{policy:?}: peak {peak} bytes estimated, limit {LIMIT}"
        );
        let hashes = cache.hash_count();
        assert!(
            hashes > 0 && hashes < 2000,
            "{policy:?}: {hashes} hashes kept"
        );
        assert_eq!(
            String::from_utf8_lossy(&exchange(&mut conn, "SET s v", b"+OK\r\n")),
            "+OK\r\n",
            "{policy:?}"
        );
        assert_eq!(
            String::from_utf8_lossy(&exchange(&mut conn, "GET s", b"$1\r\nv\r\n")),
            "$1\r\nv\r\n",
            "{policy:?}: SET answered +OK and is not readable"
        );

        drop(conn);
        stop_test_server(handle, shutdown);
    }
}

/// Read from `stream` until `len` bytes have arrived, the server closes the
/// connection, or a read waits 10 seconds.
fn read_reply(stream: &mut TcpStream, len: usize) -> Vec<u8> {
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut reply = Vec::new();
    let mut buf = [0u8; 4096];
    while reply.len() < len {
        match stream.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => reply.extend_from_slice(&buf[..n]),
        }
    }
    reply
}

/// FLUSHALL and FLUSHDB with `ASYNC` or `SYNC`, in any case, flush; with any
/// other argument they are answered `-ERR syntax error` and flush nothing.
/// Each gets one reply, the commands pipelined after it are answered in
/// order, and the connection stays open, whether the request arrives whole
/// or in pieces. A flush whose argument has not all arrived does not run.
#[test]
#[serial]
fn test_flush_with_an_argument() {
    let cache_port = get_available_port();
    let (handle, shutdown) = start_segment_test_server(cache_port, true);
    let addr: SocketAddr = format!("127.0.0.1:{cache_port}").parse().unwrap();
    assert!(
        wait_for_server(addr, Duration::from_secs(60)),
        "Server failed to start within timeout"
    );

    let cases: &[(&str, bool)] = &[
        ("FLUSHALL ASYNC", true),
        ("FLUSHALL SYNC", true),
        ("flushall async", true),
        ("FLUSHDB ASYNC", true),
        ("FLUSHDB SYNC", true),
        ("FLUSHALL", true),
        ("FLUSHDB", true),
        ("FLUSHALL LATER", false),
        ("FLUSHDB NOW", false),
        ("FLUSHALL ASYNC SYNC", false),
    ];
    for &(args, flushes) in cases {
        let flush = request(args);
        // Pieces: whole; cut inside the argument; and cut after the name,
        // before the argument's length line.
        // `*N\r\n` has as many bytes for each count here.
        let name_end = request(args.split(' ').next().unwrap()).len();
        let cuts = [flush.len(), flush.len() - 3, name_end];
        for cut in cuts {
            let mut conn = TcpStream::connect(addr).expect("Failed to connect");
            conn.set_nodelay(true).unwrap();
            let mut other = TcpStream::connect(addr).expect("Failed to connect");
            other.set_nodelay(true).unwrap();

            other.write_all(&set_cmd("k", "v")).unwrap();
            assert_eq!(read_reply(&mut other, 5), b"+OK\r\n");

            let mut rest = flush[cut..].to_vec();
            rest.extend_from_slice(&get_cmd("k"));
            rest.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
            conn.write_all(&flush[..cut]).unwrap();
            if cut < flush.len() {
                // The flush has not all arrived: it has not run.
                other.write_all(&get_cmd("k")).unwrap();
                assert_eq!(
                    read_reply(&mut other, 7),
                    b"$1\r\nv\r\n",
                    "{args} cut {cut}: ran before it all arrived"
                );
            }
            conn.write_all(&rest).unwrap();

            let expected: &[u8] = if flushes {
                b"+OK\r\n$-1\r\n+PONG\r\n"
            } else {
                b"-ERR syntax error\r\n$1\r\nv\r\n+PONG\r\n"
            };
            let reply = read_reply(&mut conn, expected.len());
            assert_eq!(
                reply.escape_ascii().to_string(),
                expected.escape_ascii().to_string(),
                "{args} cut {cut}"
            );

            // The connection is still open.
            conn.write_all(b"*1\r\n$4\r\nPING\r\n").unwrap();
            assert_eq!(read_reply(&mut conn, 7), b"+PONG\r\n", "{args} cut {cut}");
        }
    }

    stop_test_server(handle, shutdown);
}
