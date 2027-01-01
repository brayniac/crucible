//! A client that sends its requests and then half-closes its connection
//! (`shutdown(SHUT_WR)`, as `nc -N` does at the end of its input) gets every
//! reply, and then the end of stream. Redis and memcached answer such a
//! client.
//!
//! The tests are ignored: on ringline 0.6.12 they fail, mostly with no reply
//! at all. At the client's FIN, ringline closes the connection once no send
//! is queued, before the task has answered what came with the FIN; the
//! task's sends are then refused and the task is dropped. The writes these
//! tests send are still stored, but not answered. ringline's release/0.6.x
//! has the fix, off by default: `ConfigBuilder::keep_open_after_peer_fin`
//! (7a695cc3, RINGLINE-215, not in 0.6.12). Once crucible is on a release with it and turns it on,
//! remove the `#[ignore]`s. Run them with
//! `cargo test -p server --test half_close -- --include-ignored`.

mod common;

use common::TestServer;
use serial_test::serial;
use std::io::{Read, Write};
use std::net::Shutdown;
use std::time::Duration;

/// How many times each exchange is run: whether the FIN reaches the server
/// with the request or after it is a matter of timing.
const ROUNDS: usize = 20;

/// A value longer than one receive buffer (16 KiB by default), so the SET
/// is received in several reads and, on the segment backend, streamed into
/// the cache.
const LARGE: usize = 100 * 1024;

fn start(protocol: &'static str, probe: common::Probe) -> TestServer {
    TestServer::start(probe, move |port, shutdown| {
        let config = common::config(&format!(
            r#"
            [workers]
            threads = 1

            [cache]
            backend = "segment"
            heap_size = "16MB"
            segment_size = "1MB"
            hashtable_power = 12

            [[listener]]
            protocol = "{protocol}"
            address = "127.0.0.1:{port}"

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
        common::run(&config, cache, shutdown, Duration::from_millis(500))
    })
}

/// Send `request`, half-close, and read until the server closes. Fails if
/// the server does not close within a few seconds.
fn send_and_half_close(server: &TestServer, request: &[u8]) -> Vec<u8> {
    let mut stream = server.connect();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(request).unwrap();
    stream.shutdown(Shutdown::Write).unwrap();
    let mut reply = Vec::new();
    stream
        .read_to_end(&mut reply)
        .unwrap_or_else(|e| panic!("no end of stream after {:?}: {e}", reply.len()));
    reply
}

/// Run `request` [`ROUNDS`] times, expecting `expected` each time.
fn check(server: &TestServer, what: &str, request: &[u8], expected: &[u8]) {
    for round in 0..ROUNDS {
        let reply = send_and_half_close(server, request);
        assert!(
            reply == expected,
            "{what}, round {round}: got {} bytes, expected {}: {:?}",
            reply.len(),
            expected.len(),
            String::from_utf8_lossy(&reply[..reply.len().min(200)]),
        );
    }
}

fn resp(args: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

fn resp_bulk(value: &[u8]) -> Vec<u8> {
    let mut out = format!("${}\r\n", value.len()).into_bytes();
    out.extend_from_slice(value);
    out.extend_from_slice(b"\r\n");
    out
}

#[test]
#[serial]
#[ignore = "ringline 0.6.12 closes the connection at the client's FIN; see the module docs"]
fn resp_replies_reach_a_client_that_half_closes() {
    let server = start("resp", common::resp_ping);

    // Not the inline `PING\r\n` that `printf 'PING\r\n' | nc -N` sends: the
    // server takes only RESP arrays, and reads a line as memcache.
    check(&server, "PING", &resp(&[b"PING"]), b"+PONG\r\n");

    // A pipeline: every reply, in order.
    let mut pipeline = resp(&[b"SET", b"hc:k", b"v1"]);
    pipeline.extend(resp(&[b"GET", b"hc:k"]));
    pipeline.extend(resp(&[b"PING"]));
    pipeline.extend(resp(&[b"GET", b"hc:missing"]));
    let mut expected = b"+OK\r\n".to_vec();
    expected.extend(resp_bulk(b"v1"));
    expected.extend_from_slice(b"+PONG\r\n$-1\r\n");
    check(&server, "pipeline", &pipeline, &expected);

    // A write sent alone before the FIN is stored, and answered.
    check(
        &server,
        "lone SET",
        &resp(&[b"SET", b"hc:lone", b"stored"]),
        b"+OK\r\n",
    );
    check(
        &server,
        "GET after lone SET",
        &resp(&[b"GET", b"hc:lone"]),
        &resp_bulk(b"stored"),
    );

    // A request longer than one receive buffer.
    let large = vec![b'x'; LARGE];
    let mut pipeline = resp(&[b"SET", b"hc:large", &large]);
    pipeline.extend(resp(&[b"GET", b"hc:large"]));
    let mut expected = b"+OK\r\n".to_vec();
    expected.extend(resp_bulk(&large));
    check(&server, "large SET and GET", &pipeline, &expected);
}

#[test]
#[serial]
#[ignore = "ringline 0.6.12 closes the connection at the client's FIN; see the module docs"]
fn memcache_replies_reach_a_client_that_half_closes() {
    let server = start("memcache", common::memcache_version);

    let version = send_and_half_close(&server, b"version\r\n");
    assert!(
        version.starts_with(b"VERSION ") && version.ends_with(b"\r\n"),
        "version: {:?}",
        String::from_utf8_lossy(&version)
    );
    check(&server, "version", b"version\r\n", &version);

    let mut pipeline = b"set hc:k 0 0 2\r\nv1\r\nget hc:k\r\nget hc:missing\r\n".to_vec();
    pipeline.extend_from_slice(b"version\r\n");
    let mut expected = b"STORED\r\nVALUE hc:k 0 2\r\nv1\r\nEND\r\nEND\r\n".to_vec();
    expected.extend_from_slice(&version);
    check(&server, "pipeline", &pipeline, &expected);

    check(
        &server,
        "lone set",
        b"set hc:lone 0 0 6\r\nstored\r\n",
        b"STORED\r\n",
    );
    check(
        &server,
        "get after lone set",
        b"get hc:lone\r\n",
        b"VALUE hc:lone 0 6\r\nstored\r\nEND\r\n",
    );

    let large = vec![b'y'; LARGE];
    let mut pipeline = format!("set hc:large 0 0 {LARGE}\r\n").into_bytes();
    pipeline.extend_from_slice(&large);
    pipeline.extend_from_slice(b"\r\nget hc:large\r\n");
    let mut expected = b"STORED\r\n".to_vec();
    expected.extend(format!("VALUE hc:large 0 {LARGE}\r\n").as_bytes());
    expected.extend_from_slice(&large);
    expected.extend_from_slice(b"\r\nEND\r\n");
    check(&server, "large set and get", &pipeline, &expected);

    // A `quit` at the end of the pipeline: the replies before it, then the
    // end of stream.
    check(
        &server,
        "get then quit",
        b"get hc:lone\r\nquit\r\n",
        b"VALUE hc:lone 0 6\r\nstored\r\nEND\r\n",
    );
}
