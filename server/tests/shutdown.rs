//! Integration tests for graceful shutdown.
//!
//! Tests that the server shuts down gracefully when signaled.

mod common;

use common::TestServer;
use serial_test::serial;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

/// Start a test server and wait until it answers.
fn start_test_server() -> TestServer {
    TestServer::start(common::resp_ping, |cache_port, shutdown| {
        let config = common::config(&format!(
            r#"
            [workers]
            threads = 1

            [shutdown]
            drain_timeout_secs = 1

            [cache]
            backend = "segment"
            heap_size = "16MB"
            segment_size = "1MB"
            hashtable_power = 16

            [[listener]]
            protocol = "resp"
            address = "127.0.0.1:{cache_port}"

            [metrics]
            address = "127.0.0.1:0"
            "#
        ))?;
        let cache = segcache::SegCache::builder()
            .heap_size(config.cache.heap_size)
            .segment_size(config.cache.segment_size)
            .hashtable_power(config.cache.hashtable_power)
            .build()
            .map_err(|e| format!("cache: {e:?}"))?;

        let drain_timeout = Duration::from_secs(config.shutdown.drain_timeout_secs);
        common::run(&config, cache, shutdown, drain_timeout)
    })
}

/// Send a RESP PING command and verify the response.
fn send_ping(stream: &mut TcpStream) -> bool {
    let ping_cmd = b"*1\r\n$4\r\nPING\r\n";
    if stream.write_all(ping_cmd).is_err() {
        return false;
    }
    if stream.flush().is_err() {
        return false;
    }

    let mut response = vec![0u8; 64];
    stream.set_read_timeout(Some(Duration::from_secs(1))).ok();

    match stream.read(&mut response) {
        Ok(n) if n > 0 => {
            response.truncate(n);
            response.starts_with(b"+PONG")
        }
        _ => false,
    }
}

/// Test that server responds before shutdown.
#[test]
#[serial]
fn test_server_responds_before_shutdown() {
    let server = start_test_server();
    let addr = server.addr();

    // Verify we can connect before shutdown
    let mut conn = TcpStream::connect(addr).expect("Should connect before shutdown");
    conn.set_nodelay(true).unwrap();
    assert!(send_ping(&mut conn), "PING should work before shutdown");

    // Close connection
    drop(conn);

    // Signal shutdown
    server.signal_shutdown();

    // Wait for server to shut down (with timeout)
    let start = Instant::now();
    server.wait_finished(Duration::from_secs(3));

    // Server should have stopped
    assert!(
        server.is_finished() || start.elapsed() < Duration::from_secs(3),
        "Server should stop within drain timeout"
    );

    drop(server);
}

/// Test that shutdown happens within the configured timeout.
#[test]
#[serial]
fn test_shutdown_timeout() {
    let server = start_test_server();

    // Signal shutdown immediately
    let shutdown_time = Instant::now();
    server.signal_shutdown();

    // Wait for server to shut down
    server.wait_finished(Duration::from_secs(5));

    let shutdown_duration = shutdown_time.elapsed();

    // Server should stop within the drain timeout (1s) + some buffer
    assert!(
        shutdown_duration < Duration::from_secs(3),
        "Shutdown took too long: {:?}",
        shutdown_duration
    );

    drop(server);
}

/// Send one RESP command and read one reply.
fn resp(stream: &mut TcpStream, args: &[&[u8]]) -> Vec<u8> {
    let mut cmd = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        cmd.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        cmd.extend_from_slice(a);
        cmd.extend_from_slice(b"\r\n");
    }
    stream.write_all(&cmd).unwrap();
    let mut reply = vec![0u8; 16 * 1024];
    let n = stream.read(&mut reply).unwrap();
    reply.truncate(n);
    reply
}

/// With `[cache.maintenance]` enabled the server evicts in the background,
/// serves reads, and still shuts down promptly: the maintenance thread
/// watches the same flag and is joined on the way out.
#[test]
#[serial]
fn test_shutdown_with_background_maintenance() {
    let server = TestServer::start(common::resp_ping, |cache_port, shutdown| {
        let config = common::validated_config(&format!(
            r#"
            [workers]
            threads = 1

            [shutdown]
            drain_timeout_secs = 1

            [cache]
            backend = "segment"
            heap_size = "8MB"
            segment_size = "256KB"
            max_value_size = "64KB"
            hashtable_power = 16

            [cache.maintenance]
            enabled = true
            interval_us = 200
            free_segments = 4

            [[listener]]
            protocol = "resp"
            address = "127.0.0.1:{cache_port}"

            [metrics]
            address = "127.0.0.1:0"
            "#
        ))?;
        let cache = segcache::SegCache::builder()
            .heap_size(config.cache.heap_size)
            .segment_size(config.cache.segment_size)
            .hashtable_power(config.cache.hashtable_power)
            .build()
            .map_err(|e| format!("cache: {e:?}"))?;
        let drain = Duration::from_secs(config.shutdown.drain_timeout_secs);
        common::run(&config, cache, shutdown, drain)
    });
    let addr = server.addr();
    let mut conn = TcpStream::connect(addr).expect("connect");
    conn.set_nodelay(true).unwrap();
    conn.set_read_timeout(Some(Duration::from_secs(5))).ok();

    // 12MB of values into an 8MB heap: eviction has to run.
    let value = vec![b'v'; 4096];
    let n = 3000;
    for i in 0..n {
        let reply = resp(&mut conn, &[b"SET", format!("k{i}").as_bytes(), &value]);
        assert!(
            reply.starts_with(b"+OK"),
            "SET k{i}: {:?}",
            String::from_utf8_lossy(&reply)
        );
    }
    for i in n - 10..n {
        let reply = resp(&mut conn, &[b"GET", format!("k{i}").as_bytes()]);
        assert!(
            reply.starts_with(b"$4096\r\n"),
            "GET k{i}: {} bytes",
            reply.len()
        );
    }
    drop(conn);

    server.signal_shutdown();
    server.wait_finished(Duration::from_secs(3));
    assert!(
        server.is_finished(),
        "server with maintenance did not shut down within 3s"
    );
    let _ = server.join().expect("server thread panicked");
}
