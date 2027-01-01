//! Replies on the wire that a connection must not lose or hold back:
//! a memcache binary SET whose last bytes go straight into the cache, and
//! the replies queued for a connection the server closes.

mod common;

use cache_core::Cache;
use common::TestServer;
use serial_test::serial;
use std::io::{ErrorKind, Read, Write};
use std::net::TcpStream;
use std::thread;
use std::time::{Duration, Instant};

/// Start a memcache server on the cache that `cache` makes, and wait until
/// it answers. `cache` is called again if the server is started again on
/// another port.
fn start<C: Cache + Send + 'static>(cache: fn() -> C) -> TestServer {
    TestServer::start(common::memcache_version, move |port, shutdown| {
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
            protocol = "memcache"
            address = "127.0.0.1:{port}"

            [metrics]
            address = "127.0.0.1:0"
            "#
        ))?;
        common::run(&config, cache(), shutdown, Duration::from_secs(1))
    })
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
    run_set_cases(&start(segment_cache));
}

#[test]
#[serial]
fn large_binary_set_is_answered_with_the_slab_backend() {
    run_set_cases(&start(slab_cache));
}

#[test]
#[serial]
fn large_binary_set_is_answered_with_the_heap_backend() {
    run_set_cases(&start(heap_cache));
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
///
/// They go by zero copy, which the kernel charges to `RLIMIT_MEMLOCK`, and
/// that limit is shared by every process of the user: other test processes
/// can use it up, the kernel then refuses a send, and the server closes that
/// connection without the rest of its replies (see `server/src/memlock.rs`).
/// Such a refusal is counted in `send_failures`, and a case that meets one
/// runs again; the refusal pauses zero copy for a second or more, so the
/// next run normally sends by copy.
#[test]
#[serial]
fn replies_queued_before_quit_are_delivered() {
    use server::metrics::SEND_FAILURES;

    const ATTEMPTS: usize = 5;
    let server = start(segment_cache);
    for gets in [1, 4] {
        let expected = gets * big_get_reply_len();
        for attempt in 1.. {
            let refused_before = SEND_FAILURES.value();
            let mut stream = send_gets_then(&server, gets, b"quit\r\n");
            // The client takes nothing while the server works through the commands.
            thread::sleep(Duration::from_millis(500));
            let total = read_to_close(&mut stream).expect("the server closes the connection");
            let refused = SEND_FAILURES.value() > refused_before;
            if total == expected || !refused {
                assert_eq!(total, expected, "{gets} GETs; {}", zero_copy_counters());
                break;
            }
            assert!(
                attempt < ATTEMPTS,
                "{gets} GETs: the kernel refused a zero-copy send in each of \
                 {ATTEMPTS} attempts; {}",
                zero_copy_counters()
            );
            eprintln!(
                "{gets} GETs: {total} of {expected} bytes, a zero-copy send refused; \
                 running the case again"
            );
        }
    }
}

/// The server's counters of zero-copy sends refused for want of locked
/// memory, for the message of a test that loses a reply.
fn zero_copy_counters() -> String {
    use server::metrics::{SEND_FAILURES, ZC_COPY_FALLBACKS, ZC_PAUSES};
    format!(
        "send_failures {}, zero_copy_pauses {}, zero_copy_fallbacks {}, \
         zero-copy bytes in flight {}, memlock {:?}",
        SEND_FAILURES.value(),
        ZC_PAUSES.value(),
        ZC_COPY_FALLBACKS.value(),
        server::memlock::in_flight(),
        server::memlock::report(),
    )
}

/// A connection with no reply waiting closes at once.
#[test]
#[serial]
fn quit_closes_the_connection_without_a_delay() {
    let server = start(segment_cache);
    for request in [&b"quit\r\n"[..], b"version\r\nquit\r\n"] {
        let mut stream = server.connect();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let started = Instant::now();
        stream.write_all(request).unwrap();
        read_to_close(&mut stream).expect("the server closes the connection");
        let elapsed = started.elapsed();
        assert!(elapsed < Duration::from_secs(2), "closed after {elapsed:?}");
    }
}

/// A connection the server closes shuts its write side down once. ringline
/// tracks one shutdown in flight, and with a second the connection's slot can
/// go to the next client before that shutdown runs, which then ends the next
/// client's connection. ringline counts a shutdown that completes after its
/// connection has gone.
#[test]
#[serial]
fn a_quit_sends_one_shutdown() {
    use ringline::metrics::{RING, ring};

    let stale = || RING.value(ring::SHUTDOWN_STALE).unwrap_or(0);
    let server = start(segment_cache);
    let before = stale();
    for _ in 0..2_000 {
        let mut stream = server.connect();
        stream.write_all(b"quit\r\n").unwrap();
        read_to_close(&mut stream).expect("the server closes the connection");
    }
    // A reply on a later connection: the closes before it are done.
    let (out, _) = exchange(&server, b"version\r\nquit\r\n");
    assert!(out.starts_with(b"VERSION"));
    assert_eq!(stale() - before, 0, "stale shutdowns in 2,000 closes");
}

/// Send `input` on a new connection and read until the server closes it or
/// three seconds pass. Returns what was read and whether the server closed
/// the connection. The server may close before it has read all of `input`,
/// so a failed write is not an error.
fn exchange(server: &TestServer, input: &[u8]) -> (Vec<u8>, bool) {
    let mut stream = server.connect();
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let _ = stream.write_all(input);
    let mut out = Vec::new();
    let mut chunk = vec![0u8; 64 * 1024];
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => return (out, true),
            Ok(n) => out.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == ErrorKind::ConnectionReset => return (out, true),
            Err(_) => return (out, false),
        }
    }
}

/// The reply to `get key` on a new connection.
fn get_reply(server: &TestServer, key: &[u8]) -> Vec<u8> {
    let mut stream = server.connect();
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let mut request = b"get ".to_vec();
    request.extend_from_slice(key);
    request.extend_from_slice(b"\r\n");
    stream.write_all(&request).unwrap();
    let mut out = Vec::new();
    let mut chunk = [0u8; 4096];
    while !out.ends_with(b"END\r\n") {
        let n = stream.read(&mut chunk).expect("a reply to get");
        assert_ne!(n, 0, "closed before the reply to get");
        out.extend_from_slice(&chunk[..n]);
    }
    out
}

/// Store `kept`, which no refused command may delete or change.
fn store_kept(server: &TestServer) {
    let (out, _) = exchange(server, b"set kept 0 0 1\r\n1\r\nquit\r\n");
    assert_eq!(out, b"STORED\r\n");
}

fn assert_kept(server: &TestServer, what: &str) {
    assert_eq!(
        get_reply(server, b"kept"),
        b"VALUE kept 0 1\r\n1\r\nEND\r\n",
        "{what}"
    );
}

/// `out` is one error reply: one line, with no other reply after it. A line
/// the parser takes as a command is answered `CLIENT_ERROR`, one it refuses
/// (an unknown verb, say) `ERROR`.
fn assert_one_error_line(out: &[u8], what: &str) {
    assert!(
        (out.starts_with(b"CLIENT_ERROR ") || out.starts_with(b"ERROR "))
            && out.ends_with(b"\r\n")
            && out.iter().filter(|&&b| b == b'\n').count() == 1,
        "{what}: {}",
        out.escape_ascii()
    );
}

/// A memcache ASCII command whose key holds a control byte is refused and
/// the connection closed: the protocol allows no control byte in a key, and
/// memcached ends a line at a bare LF, so such a line may be more than one command.
/// Nothing in the line or in its value runs, nothing is stored, and no reply
/// holds a line break from a key, even for a key a binary client stored.
#[test]
#[serial]
fn ascii_key_with_a_control_byte_is_refused_and_closes() {
    let server = start(segment_cache);
    store_kept(&server);
    // A value that holds commands; a large one, over the 64 KiB streaming
    // threshold, is received by streaming.
    let small = b"delete kept\r\n".to_vec();
    let large = b"delete kept\r\n".repeat(10_000);
    let mut cases: Vec<Vec<u8>> = Vec::new();
    for control in [b'\n', b'\r', b'\t', 0x00, 0x01, 0x1b, 0x7f] {
        for value in [&small, &large] {
            let mut input = b"set a".to_vec();
            input.push(control);
            input.extend_from_slice(format!("b 0 0 {}\r\n", value.len()).as_bytes());
            input.extend_from_slice(value);
            input.extend_from_slice(b"\r\nget kept\r\n");
            cases.push(input);
        }
        for verb in ["get", "gets", "delete", "touch", "incr"] {
            let mut input = format!("{verb} a").into_bytes();
            input.push(control);
            input.extend_from_slice(b"b 1\r\ndelete kept\r\n");
            cases.push(input);
        }
        // A key that ends with the control byte.
        let mut input = b"get kept".to_vec();
        input.push(control);
        input.extend_from_slice(b"\r\ndelete kept\r\n");
        cases.push(input);
    }
    // A control byte in the line before its CRLF has arrived, as a TLS
    // client at the wrong port sends.
    cases.push(b"\x16\x03\x01\x02\x00\x01\x00\x01\xfc\x03\x03".to_vec());
    cases.push(b"get a\nb".to_vec());
    // A whole line whose value has not arrived.
    cases.push(b"set a\nb 0 0 100\r\n".to_vec());
    cases.push(b"append a\tb 0 0 100\r\n".to_vec());

    for input in &cases {
        let what = input.escape_ascii().to_string();
        let (out, closed) = exchange(&server, input);
        assert!(closed, "{what}: not closed, {}", out.escape_ascii());
        assert_one_error_line(&out, &what);
        assert_kept(&server, &what);
    }
    for key in [&b"a"[..], b"b", b"ab"] {
        assert_eq!(get_reply(&server, key), b"END\r\n");
    }

    // A key a binary client stored with a line break in it cannot be named
    // in memcache ASCII, so no `VALUE` line repeats it.
    let mut binary = binary_set(b"x\nVALUE y", b"v");
    binary.extend_from_slice(&[0x80, 0x07, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    binary.extend_from_slice(&[0; 8]);
    let (out, _) = exchange(&server, &binary);
    assert_eq!(
        out.first(),
        Some(&0x81),
        "binary set: {}",
        out.escape_ascii()
    );
    for request in [&b"get x\nVALUE y\r\n"[..], b"get z x\nVALUE y\r\n"] {
        let (out, closed) = exchange(&server, request);
        assert!(closed);
        assert_one_error_line(&out, &request.escape_ascii().to_string());
    }
}

/// An HTTP request line that parses as a memcache command, an upper-case
/// `GET` or `DELETE` with no `Host` header after it, runs nothing, deletes
/// nothing and closes the connection, as memcached does.
#[test]
#[serial]
fn http_request_line_that_parses_runs_nothing_and_closes() {
    let server = start(segment_cache);
    store_kept(&server);
    let (out, _) = exchange(&server, b"set /kept 0 0 1\r\n1\r\nquit\r\n");
    assert_eq!(out, b"STORED\r\n");
    for input in [
        &b"GET /kept HTTP/1.1\r\n\r\ndelete kept\r\n"[..],
        b"GET /kept HTTP/1.0\r\nget kept\r\n",
        b"DELETE /kept HTTP/1.1\r\n\r\ndelete kept\r\n",
        b"DELETE kept HTTP/1.1\r\n\r\n",
    ] {
        let what = input.escape_ascii().to_string();
        let (out, closed) = exchange(&server, input);
        assert!(closed, "{what}: not closed, {}", out.escape_ascii());
        assert_eq!(
            out,
            b"CLIENT_ERROR bad command line format\r\n",
            "{what}: {}",
            out.escape_ascii()
        );
        assert_kept(&server, &what);
        assert_eq!(
            get_reply(&server, b"/kept"),
            b"VALUE /kept 0 1\r\n1\r\nEND\r\n",
            "{what}"
        );
    }
    // A lower-case `get` whose last key starts with `HTTP/` is a memcache
    // command, as it is in memcached.
    let (out, _) = exchange(&server, b"get kept HTTP/1.1\r\nquit\r\n");
    assert!(
        out.starts_with(b"VALUE kept 0 1") && out.ends_with(b"\r\n1\r\nEND\r\n"),
        "{}",
        out.escape_ascii()
    );
}

/// Send `gets` GETs of the big value and `quit`, then read slowly, and send
/// more once `after` bytes have been read, when the server may have closed
/// with much of the replies still in its socket. Returns the bytes read and
/// whether the end was a reset.
fn write_late_after_quit(server: &TestServer, gets: usize, after: usize) -> (usize, bool) {
    let mut stream = send_gets_then(server, gets, b"quit\r\n");
    thread::sleep(Duration::from_millis(20));
    let mut got = 0;
    let mut written = false;
    let mut buf = vec![0u8; 16 << 10];
    loop {
        if !written && got >= after {
            // Not a whole command: this tests the close, not what the server
            // runs after `quit`.
            let _ = stream.write_all(b"x");
            written = true;
        }
        match stream.read(&mut buf) {
            Ok(0) => return (got, false),
            Ok(n) => got += n,
            Err(e) if e.kind() == ErrorKind::ConnectionReset => return (got, true),
            Err(e) => panic!("read failed after {got} bytes: {e}"),
        }
        if got < 2 << 20 {
            thread::sleep(Duration::from_micros(200));
        }
    }
}

/// Replies still in the server's socket when it closes after `quit` reach a
/// client that sends more once the server has closed: the server reads what
/// the client sends until it closes its side (CRUCIBLE-209). Before, the
/// kernel answered the late input with a reset, which discarded the rest of
/// the replies, in every run.
#[test]
#[serial]
fn replies_reach_a_client_that_writes_after_the_close() {
    let server = start(segment_cache);
    let gets = 4;
    let expected = gets * big_get_reply_len();
    const ATTEMPTS: usize = 5;
    for run in 0..3 {
        for attempt in 1.. {
            let refused_before = server::metrics::SEND_FAILURES.value();
            let (got, reset) = write_late_after_quit(&server, gets, 3 << 20);
            // A zero-copy send the kernel refused closes the connection
            // without the rest of its replies, and the case runs again: see
            // `replies_queued_before_quit_are_delivered`.
            let refused = server::metrics::SEND_FAILURES.value() > refused_before;
            if got == expected || !refused {
                assert_eq!((got, reset), (expected, false), "run {run}");
                break;
            }
            assert!(
                attempt < ATTEMPTS,
                "run {run}: the kernel refused a zero-copy send in each of {ATTEMPTS} attempts; {}",
                zero_copy_counters()
            );
        }
    }
}

/// A client that reads its replies to the end of the stream and never closes
/// holds the connection for [`server::async_native::LINGER`], and no longer.
#[test]
#[serial]
fn a_client_that_never_closes_is_disconnected_after_the_linger() {
    let linger = server::async_native::LINGER;
    let server = start(segment_cache);
    let mut stream = server.connect();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream.write_all(b"version\r\nquit\r\n").unwrap();
    let mut out = Vec::new();
    stream.read_to_end(&mut out).unwrap();
    assert_eq!(out, b"VERSION crucible-server\r\n");
    let start = Instant::now();
    // What the client sends is read while the connection lingers, and once it
    // is closed the kernel answers it with a reset, which fails a later write.
    let closed_after = loop {
        if stream.write_all(b"x").is_err() {
            break start.elapsed();
        }
        assert!(
            start.elapsed() < linger + Duration::from_secs(10),
            "the connection is still open after {:?}",
            start.elapsed()
        );
        thread::sleep(Duration::from_millis(50));
    };
    assert!(
        closed_after >= linger - Duration::from_millis(500),
        "closed after {closed_after:?}, before the linger of {linger:?}"
    );
}

/// CRUCIBLE-209 probe: how often the replies are lost, and the stream ends in
/// a reset, when the client writes after reading `after` bytes. `PROBE_RUNS`
/// runs per case.
#[test]
#[serial]
#[ignore]
fn probe_close_with_long_replies_unsent() {
    let runs: usize = std::env::var("PROBE_RUNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(50);
    let server = start(segment_cache);
    let gets = 4;
    let expected = gets * big_get_reply_len();
    for after in [0usize, 64 << 10, 1 << 20, 3 << 20] {
        let (mut resets, mut lost, mut refused) = (0, 0, 0);
        for _ in 0..runs {
            let refused_before = server::metrics::SEND_FAILURES.value();
            let (got, reset) = write_late_after_quit(&server, gets, after);
            // A zero-copy send the kernel refused closes the connection
            // without the rest of its replies: see
            // `replies_queued_before_quit_are_delivered`.
            if got != expected && server::metrics::SEND_FAILURES.value() > refused_before {
                refused += 1;
                continue;
            }
            resets += reset as usize;
            if got != expected {
                lost += 1;
                eprintln!("got {got} of {expected}, reset {reset}");
            }
        }
        eprintln!(
            "PROBE server long replies after={after} runs={runs} resets={resets} lost={lost} \
             refused zero-copy={refused}"
        );
    }
}

/// Send `input` on `stream` and read until what was read ends with `end`.
fn ask(stream: &mut TcpStream, input: &[u8], end: &[u8]) -> Vec<u8> {
    stream.write_all(input).unwrap();
    let mut out = Vec::new();
    let mut chunk = [0u8; 4096];
    while !out.ends_with(end) {
        let n = stream.read(&mut chunk).expect("a reply");
        assert_ne!(n, 0, "closed before the reply to {input:?}");
        out.extend_from_slice(&chunk[..n]);
    }
    out
}

/// The status of the memcache binary reply to a SET of `key` to `value`
/// with `cas` in its CAS field.
fn binary_set_cas(server: &TestServer, key: &[u8], value: &[u8], cas: u64) -> u16 {
    let mut request = binary_set(key, value);
    request[16..24].copy_from_slice(&cas.to_be_bytes());
    let mut stream = server.connect();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(&request).unwrap();
    let mut header = [0u8; 24];
    stream.read_exact(&mut header).expect("a reply to SET");
    assert_eq!(header[0], 0x81);
    u16::from_be_bytes([header[6], header[7]])
}

/// On a running server, `gets` answers a present key with its value and a
/// token, `cas` stores with that token and refuses a stale one, and a binary
/// SET with a CAS value does the same. On the slab backend `gets` answered
/// `END` and `cas` a `CLIENT_ERROR`; on every backend a binary SET ignored
/// its CAS value.
fn run_gets_and_cas(server: &TestServer) {
    let mut stream = server.connect();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    assert_eq!(
        ask(&mut stream, b"set k 0 0 1\r\na\r\n", b"\r\n"),
        b"STORED\r\n"
    );
    let out = ask(&mut stream, b"gets k\r\n", b"END\r\n");
    let text = String::from_utf8(out).unwrap();
    let token: u64 = text
        .strip_prefix("VALUE k 0 1 ")
        .and_then(|rest| rest.strip_suffix("\r\na\r\nEND\r\n"))
        .unwrap_or_else(|| panic!("gets answered {text:?}"))
        .parse()
        .unwrap();
    let cas = |value: &str, token: u64| format!("cas k 0 0 1 {token}\r\n{value}\r\n").into_bytes();
    assert_eq!(
        ask(&mut stream, &cas("b", token ^ 1), b"\r\n"),
        b"EXISTS\r\n"
    );
    assert_eq!(ask(&mut stream, &cas("b", token), b"\r\n"), b"STORED\r\n");
    assert_eq!(ask(&mut stream, &cas("c", token), b"\r\n"), b"EXISTS\r\n");
    assert_eq!(get_reply(server, b"k"), b"VALUE k 0 1\r\nb\r\nEND\r\n");

    // `token` is stale now; the binary SET with it is refused.
    assert_eq!(binary_set_cas(server, b"k", b"x", token), 0x0002);
    assert_eq!(get_reply(server, b"k"), b"VALUE k 0 1\r\nb\r\nEND\r\n");
    let out = ask(&mut stream, b"gets k\r\n", b"END\r\n");
    let text = String::from_utf8(out).unwrap();
    let token: u64 = text
        .strip_prefix("VALUE k 0 1 ")
        .and_then(|rest| rest.strip_suffix("\r\nb\r\nEND\r\n"))
        .unwrap_or_else(|| panic!("gets answered {text:?}"))
        .parse()
        .unwrap();
    assert_eq!(binary_set_cas(server, b"k", b"d", token), 0);
    assert_eq!(get_reply(server, b"k"), b"VALUE k 0 1\r\nd\r\nEND\r\n");
}

#[test]
#[serial]
fn gets_and_cas_with_the_segment_backend() {
    run_gets_and_cas(&start(segment_cache));
}

#[test]
#[serial]
fn gets_and_cas_with_the_slab_backend() {
    run_gets_and_cas(&start(slab_cache));
}

#[test]
#[serial]
fn gets_and_cas_with_the_heap_backend() {
    run_gets_and_cas(&start(heap_cache));
}
