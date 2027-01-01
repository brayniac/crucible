//! `TTL` and `PTTL` over RESP, on every backend.

use super::*;
use cache_core::KeyExpiry;
use std::time::Instant;

/// A receive buffer that bytes are appended to, as the kernel's would be.
pub(super) struct VecBuf(pub(super) Vec<u8>);

impl RecvBuf for VecBuf {
    fn as_slice(&self) -> &[u8] {
        &self.0
    }

    fn len(&self) -> usize {
        self.0.len()
    }

    fn consume(&mut self, n: usize) {
        self.0.drain(..n);
    }

    fn capacity(&self) -> usize {
        self.0.capacity()
    }

    fn shrink_if_oversized(&mut self) {}
}

/// Feed `parts` to `conn`, one read each, and return every reply written.
pub(super) fn run_parts<C: Cache>(conn: &mut Connection, cache: &C, parts: &[&[u8]]) -> String {
    let mut buf = VecBuf(Vec::new());
    let mut replies = Vec::new();
    for part in parts {
        buf.0.extend_from_slice(part);
        conn.process_from(&mut buf, cache);
        while conn.has_pending_write() {
            let pending = conn.pending_write_data().to_vec();
            conn.advance_write(pending.len());
            replies.extend_from_slice(&pending);
        }
    }
    assert!(
        buf.0.is_empty(),
        "unconsumed: {:?}",
        String::from_utf8_lossy(&buf.0)
    );
    String::from_utf8(replies).unwrap()
}

/// Run `request`, all in one read, on a fresh connection.
fn run<C: Cache>(cache: &C, request: &[u8]) -> String {
    run_parts(&mut Connection::default(), cache, &[request])
}

/// A RESP request of `args`.
pub(super) fn req(args: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

/// The integer of a `:n\r\n` reply.
fn int(reply: &str) -> i64 {
    reply
        .strip_prefix(':')
        .and_then(|r| r.strip_suffix("\r\n"))
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("not an integer reply: {reply:?}"))
}

pub(super) fn segment() -> segcache::SegCache {
    segcache::SegCache::builder()
        .heap_size(8 * 1024 * 1024)
        .segment_size(1024 * 1024)
        .hashtable_power(12)
        .build()
        .unwrap()
}

fn segment_s3fifo() -> segcache::SegCache {
    segcache::SegCache::builder()
        .heap_size(8 * 1024 * 1024)
        .segment_size(256 * 1024)
        .hashtable_power(12)
        .eviction_policy(segcache::EvictionPolicy::S3Fifo {
            small_queue_percent: 50,
            demotion_threshold: 1,
        })
        .build()
        .unwrap()
}

pub(super) fn slab() -> slab_cache::SlabCache {
    slab_cache::SlabCache::builder()
        .heap_size(8 * 1024 * 1024)
        .slab_size(1024 * 1024)
        .hashtable_power(12)
        .build()
        .unwrap()
}

fn heap() -> heap_cache::HeapCache {
    heap_cache::HeapCache::builder()
        .memory_limit(64 * 1024 * 1024)
        .hashtable_power(12)
        .build()
        .unwrap()
}

/// Whether `pttl` is a plausible reply for a key set with a TTL of
/// `secs` seconds a moment ago, into a segment opened a moment ago. The
/// segment backend files a key under its TTL bucket's shortest TTL, for
/// these two TTLs up to 1/16 shorter than asked for (4 s of 100 s, 128 s of
/// an hour), and never longer. A key written into an older segment of its
/// bucket expires with that segment, sooner still.
fn near(pttl: i64, secs: i64) -> bool {
    (secs * 1000 - secs * 1000 / 16 - 1000..=secs * 1000).contains(&pttl)
}

/// The replies for an absent key, a key set without `EX` or `PX`, and a key
/// set with `EX 100`.
fn assert_basic_replies<C: Cache>(name: &str, cache: &C) {
    for cmd in [&b"TTL"[..], b"PTTL"] {
        assert_eq!(run(cache, &req(&[cmd, b"absent"])), ":-2\r\n", "{name}");
    }

    // A SET without EX or PX gets the server's default TTL of one hour.
    assert_eq!(run(cache, &req(&[b"SET", b"plain", b"v"])), "+OK\r\n");
    let pttl = int(&run(cache, &req(&[b"PTTL", b"plain"])));
    assert!(near(pttl, 3600), "{name}: PTTL of a SET without EX: {pttl}");
    let ttl = int(&run(cache, &req(&[b"TTL", b"plain"])));
    assert!(near(ttl * 1000, 3600), "{name}: TTL: {ttl}");

    assert_eq!(
        run(cache, &req(&[b"SET", b"ex", b"v", b"EX", b"100"])),
        "+OK\r\n"
    );
    let pttl = int(&run(cache, &req(&[b"PTTL", b"ex"])));
    assert!(near(pttl, 100), "{name}: PTTL of EX 100: {pttl}");
    let ttl = int(&run(cache, &req(&[b"TTL", b"ex"])));
    assert!(near(ttl * 1000, 100), "{name}: TTL of EX 100: {ttl}");
    // Rounded down: the reply in seconds is never more than the one in ms.
    assert!(ttl * 1000 <= pttl, "{name}");
}

#[test]
fn basic_replies_on_every_backend() {
    assert_basic_replies("segment", &segment());
    assert_basic_replies("segment s3fifo", &segment_s3fifo());
    assert_basic_replies("slab", &slab());
    assert_basic_replies("heap", &heap());
}

/// A key stored with a TTL of zero has no expiry on slab and heap, so `TTL`
/// and `PTTL` answer -1. `SET key value EX 0` stores such a key.
#[test]
fn a_key_with_no_expiry_answers_minus_one_on_slab_and_heap() {
    fn check<C: Cache>(name: &str, cache: &C) {
        assert_eq!(
            run(cache, &req(&[b"SET", b"k", b"v", b"EX", b"0"])),
            "+OK\r\n",
            "{name}"
        );
        assert_eq!(run(cache, &req(&[b"GET", b"k"])), "$1\r\nv\r\n", "{name}");
        assert_eq!(cache.expiry(b"k"), KeyExpiry::Never, "{name}");
        assert_eq!(run(cache, &req(&[b"PTTL", b"k"])), ":-1\r\n", "{name}");
        assert_eq!(run(cache, &req(&[b"TTL", b"k"])), ":-1\r\n", "{name}");
    }
    check("slab", &slab());
    check("heap", &heap());
}

/// The segment backend stores no key without an expiry. `EX 0` files a key
/// in the shortest TTL bucket, whose segments expire a second after they
/// are made: on the default policy it is served for up to a second, and
/// `PTTL` says so; on S3-FIFO, which keeps each item's own deadline in its
/// small queue, it has expired at once.
#[test]
fn the_segment_backend_has_no_key_without_expiry() {
    let cache = segment();
    assert_eq!(
        run(&cache, &req(&[b"SET", b"k", b"v", b"EX", b"0"])),
        "+OK\r\n"
    );
    if run(&cache, &req(&[b"GET", b"k"])) == "$1\r\nv\r\n" {
        let pttl = int(&run(&cache, &req(&[b"PTTL", b"k"])));
        assert!((0..=1000).contains(&pttl), "{pttl}");
        assert_eq!(run(&cache, &req(&[b"TTL", b"k"])), ":0\r\n");
    }

    let cache = segment_s3fifo();
    assert_eq!(
        run(&cache, &req(&[b"SET", b"k", b"v", b"EX", b"0"])),
        "+OK\r\n"
    );
    assert_eq!(run(&cache, &req(&[b"GET", b"k"])), "$-1\r\n");
    assert_eq!(run(&cache, &req(&[b"PTTL", b"k"])), ":-2\r\n");
    assert_eq!(run(&cache, &req(&[b"TTL", b"k"])), ":-2\r\n");
}

/// Set `k` with `EX 1`, then send `GET k` and `PTTL k` in one read, as the
/// proxy does, until the key is gone: the GET misses, or it hits and the
/// PTTL after it answers -2 because the key expired between the two. Every
/// PTTL taken while the GET hit must end no later than that, and once the
/// GET misses PTTL answers -2.
fn assert_pttl_ends_before_the_key_does<C: Cache>(name: &str, cache: &C) {
    let mut pipeline = req(&[b"GET", b"k"]);
    pipeline.extend_from_slice(&req(&[b"PTTL", b"k"]));
    // The cache's clock counts whole seconds, so a key set just before one
    // ticks over can be gone before any PTTL sees it; set it again then.
    for _ in 0..10 {
        assert_eq!(
            run(cache, &req(&[b"SET", b"k", b"v", b"EX", b"1"])),
            "+OK\r\n",
            "{name}"
        );
        let mut deadlines = Vec::new();
        let start = Instant::now();
        let gone_at = loop {
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "{name}: never expired"
            );
            let before = Instant::now();
            let replies = run(cache, &pipeline);
            if let Some(pttl) = replies.strip_prefix("$1\r\nv\r\n") {
                let pttl = int(pttl);
                if pttl == -2 {
                    // The key expired between the GET and the PTTL: each
                    // reads the clock, and the PTTL read it at or past the
                    // deadline. That is the end of the key, as a miss is.
                    break Instant::now();
                }
                assert!((0..=1000).contains(&pttl), "{name}: {pttl}");
                deadlines.push(before + Duration::from_millis(pttl as u64));
            } else {
                assert_eq!(replies, "$-1\r\n:-2\r\n", "{name}");
                break Instant::now();
            }
            std::thread::sleep(Duration::from_millis(5));
        };
        // A -2 must not come before the key's end: from then on GET misses.
        assert_eq!(run(cache, &pipeline), "$-1\r\n:-2\r\n", "{name}");
        assert_eq!(run(cache, &req(&[b"TTL", b"k"])), ":-2\r\n", "{name}");
        if deadlines.is_empty() {
            continue;
        }
        for deadline in deadlines {
            assert!(
                deadline <= gone_at,
                "{name}: PTTL ran {:?} past the key",
                deadline - gone_at
            );
        }
        return;
    }
    panic!("{name}: no PTTL saw the key before it expired");
}

#[test]
fn an_expired_key_answers_minus_two_and_no_reply_runs_past_it() {
    std::thread::scope(|s| {
        s.spawn(|| assert_pttl_ends_before_the_key_does("segment", &segment()));
        s.spawn(|| assert_pttl_ends_before_the_key_does("segment s3fifo", &segment_s3fifo()));
        s.spawn(|| assert_pttl_ends_before_the_key_does("slab", &slab()));
        s.spawn(|| assert_pttl_ends_before_the_key_does("heap", &heap()));
    });
}

/// `GET k` and `PTTL k` in one write, as the proxy sends them, with a PING
/// after, delivered whole and split at every byte.
#[test]
fn pttl_pipelined_after_get_in_every_split() {
    let cache = segment();
    Cache::set(&cache, b"k", b"value", Some(Duration::from_secs(100))).unwrap();
    let mut request = req(&[b"GET", b"k"]);
    request.extend_from_slice(&req(&[b"PTTL", b"k"]));
    request.extend_from_slice(&req(&[b"PING"]));

    let check = |replies: &str, what: &str| {
        let rest = replies
            .strip_prefix("$5\r\nvalue\r\n")
            .unwrap_or_else(|| panic!("{what}: {replies:?}"));
        let rest = rest
            .strip_suffix("+PONG\r\n")
            .unwrap_or_else(|| panic!("{what}: {replies:?}"));
        assert!(near(int(rest), 100), "{what}: {replies:?}");
    };

    check(&run(&cache, &request), "whole");
    for split in 1..request.len() {
        let replies = run_parts(
            &mut Connection::default(),
            &cache,
            &[&request[..split], &request[split..]],
        );
        check(&replies, &format!("split at {split}"));
    }
    let bytes: Vec<&[u8]> = request.chunks(1).collect();
    check(
        &run_parts(&mut Connection::default(), &cache, &bytes),
        "a byte per read",
    );
}

/// TTL and PTTL between other commands: nothing after them is discarded.
#[test]
fn ttl_between_other_commands() {
    let cache = heap();
    let mut request = req(&[b"SET", b"a", b"1", b"EX", b"50"]);
    request.extend_from_slice(&req(&[b"TTL", b"a"]));
    request.extend_from_slice(&req(&[b"GET", b"a"]));
    request.extend_from_slice(&req(&[b"PTTL", b"missing"]));
    request.extend_from_slice(&req(&[b"DEL", b"a"]));
    request.extend_from_slice(&req(&[b"TTL", b"a"]));
    request.extend_from_slice(&req(&[b"PING"]));
    let replies = run(&cache, &request);
    let ttl = replies
        .strip_prefix("+OK\r\n:")
        .and_then(|r| r.split_once("\r\n"))
        .map(|(n, rest)| (n.parse::<i64>().unwrap(), rest))
        .unwrap_or_else(|| panic!("{replies:?}"));
    assert!((48..=49).contains(&ttl.0), "{replies:?}");
    assert_eq!(ttl.1, "$1\r\n1\r\n:-2\r\n:1\r\n:-2\r\n+PONG\r\n");
}

#[test]
fn ttl_in_any_letter_case() {
    let cache = slab();
    Cache::set(&cache, b"k", b"v", Some(Duration::from_secs(100))).unwrap();
    for name in [&b"ttl"[..], b"Ttl", b"tTL"] {
        let ttl = int(&run(&cache, &req(&[name, b"k"])));
        assert!(
            (98..=99).contains(&ttl),
            "{}",
            String::from_utf8_lossy(name)
        );
    }
    for name in [&b"pttl"[..], b"PtTl", b"pTTL"] {
        let pttl = int(&run(&cache, &req(&[name, b"k"])));
        assert!(
            (98_000..=100_000).contains(&pttl),
            "{}",
            String::from_utf8_lossy(name)
        );
    }
}

/// The wrong number of arguments gets Redis's error, and the request is
/// consumed whole, so the command after it runs.
#[test]
fn ttl_with_the_wrong_number_of_arguments() {
    let cache = segment();
    for (args, cmd) in [
        (vec![&b"TTL"[..]], "ttl"),
        (vec![&b"ttl"[..], b"a", b"b"], "ttl"),
        (vec![&b"PTTL"[..]], "pttl"),
        (vec![&b"pttl"[..], b"a", b"b", b"c"], "pttl"),
    ] {
        let mut request = req(&args);
        request.extend_from_slice(&req(&[b"PING"]));
        assert_eq!(
            run(&cache, &request),
            format!("-ERR wrong number of arguments for '{cmd}' command\r\n+PONG\r\n")
        );
    }
}

/// RESP3 integers are written the same way.
#[test]
fn ttl_after_hello_3() {
    let cache = segment();
    let mut conn = Connection::default();
    let hello = run_parts(&mut conn, &cache, &[&req(&[b"HELLO", b"3"])]);
    assert!(hello.starts_with('%'), "{hello:?}");
    assert_eq!(
        run_parts(&mut conn, &cache, &[&req(&[b"PTTL", b"nope"])]),
        ":-2\r\n"
    );
}

/// A key longer than the bulk string limit is refused as any request that
/// does not parse is.
#[test]
fn ttl_with_a_key_over_the_limit_is_refused() {
    let cache = segment();
    let mut conn = Connection::new(16);
    let replies = run_parts(&mut conn, &cache, &[&req(&[b"TTL", &[b'k'; 64]])]);
    assert!(replies.starts_with("-ERR"), "{replies:?}");
}

/// The reply rounds down, and a deadline the clock has passed answers 0.
#[test]
fn ttl_reply_values() {
    let reply = |expiry, millis, now_ms| {
        let mut buf = BytesMut::new();
        write_ttl_reply(&mut buf, expiry, millis, now_ms);
        String::from_utf8(buf.to_vec()).unwrap()
    };
    assert_eq!(reply(KeyExpiry::Absent, true, 0), ":-2\r\n");
    assert_eq!(reply(KeyExpiry::Never, false, 0), ":-1\r\n");
    assert_eq!(reply(KeyExpiry::At(100), true, 98_000_001), ":1999\r\n");
    assert_eq!(reply(KeyExpiry::At(100), true, 98_000_000), ":2000\r\n");
    assert_eq!(reply(KeyExpiry::At(100), false, 98_000_001), ":1\r\n");
    assert_eq!(reply(KeyExpiry::At(100), false, 99_000_001), ":0\r\n");
    assert_eq!(reply(KeyExpiry::At(100), true, 99_999_001), ":0\r\n");
    assert_eq!(reply(KeyExpiry::At(100), true, 100_000_000), ":0\r\n");
    assert_eq!(reply(KeyExpiry::At(100), true, 100_500_000), ":0\r\n");
}

/// A cache whose first `expiry` meets a key only on disk, as `TieredCache`
/// does through its verifier, and then answers.
#[derive(Default)]
pub(super) struct DiskKeyCache {
    calls: std::sync::atomic::AtomicUsize,
}

fn unknown() -> cache_core::Location {
    cache_core::Location::new(42)
}

impl Cache for DiskKeyCache {
    fn get(&self, _key: &[u8]) -> Option<cache_core::OwnedGuard> {
        None
    }

    fn with_value<F, R>(&self, _key: &[u8], _f: F) -> Option<R>
    where
        F: FnOnce(&[u8]) -> R,
    {
        None
    }

    fn get_value_ref(&self, _key: &[u8]) -> Option<cache_core::ValueRef> {
        None
    }

    fn set(&self, _: &[u8], _: &[u8], _: Option<Duration>) -> Result<(), CacheError> {
        Ok(())
    }

    fn delete(&self, _key: &[u8]) -> bool {
        false
    }

    fn contains(&self, _key: &[u8]) -> bool {
        false
    }

    fn flush(&self) {}

    fn expiry(&self, _key: &[u8]) -> KeyExpiry {
        if self
            .calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            == 0
        {
            cache_core::key_memo::need(unknown());
            return KeyExpiry::Absent;
        }
        KeyExpiry::Never
    }
}

/// A key only on disk suspends PTTL with nothing written, the pipelined
/// command after it waits, and PTTL runs again once the key is read.
#[test]
fn pttl_of_a_key_only_on_disk_suspends_and_resumes() {
    let cache = DiskKeyCache::default();
    let mut conn = Connection::default();
    let mut request = req(&[b"PTTL", b"k"]);
    request.extend_from_slice(&req(&[b"PING"]));
    let mut buf = VecBuf(request);

    let memo = conn.key_memo.clone();
    cache_core::with_key_memo(&memo, || conn.process_from(&mut buf, &cache));
    assert!(matches!(conn.suspended, Some(Suspended::Command(_))));
    assert!(conn.pending_write_data().is_empty());
    assert_eq!(buf.0, req(&[b"PING"]), "the PING waits");

    conn.key_memo.record(unknown(), Some(b"k".to_vec()));
    cache_core::with_key_memo(&memo, || conn.resume(&cache));
    assert!(conn.suspended.is_none());
    cache_core::with_key_memo(&memo, || conn.process_from(&mut buf, &cache));
    assert_eq!(
        String::from_utf8_lossy(conn.pending_write_data()),
        ":-1\r\n+PONG\r\n"
    );
    assert!(conn.key_memo.is_empty());
}

#[test]
fn scan_ttl_request_needs_the_whole_request() {
    let request = req(&[b"PTTL", b"key"]);
    for end in 0..request.len() {
        assert_eq!(
            scan_resp_args::<1>(&request[..end], 1024),
            ArgScan::Incomplete,
            "{end}"
        );
    }
    assert_eq!(
        scan_resp_args::<1>(&request, 1024),
        ArgScan::Complete {
            args: Some([b"key"]),
            consumed: request.len()
        }
    );
}

#[test]
fn scan_expire_request_needs_the_whole_request() {
    let request = req(&[b"EXPIRE", b"key", b"100"]);
    for end in 0..request.len() {
        assert_eq!(
            scan_resp_args::<2>(&request[..end], 1024),
            ArgScan::Incomplete,
            "{end}"
        );
    }
    assert_eq!(
        scan_resp_args::<2>(&request, 1024),
        ArgScan::Complete {
            args: Some([b"key", b"100"]),
            consumed: request.len()
        }
    );
    // The wrong number of arguments still ends where the request does.
    assert_eq!(
        scan_resp_args::<2>(&req(&[b"EXPIRE", b"key"]), 1024),
        ArgScan::Complete {
            args: None,
            consumed: req(&[b"EXPIRE", b"key"]).len()
        }
    );
}
