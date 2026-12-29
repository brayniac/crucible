//! `EXPIRE` and `PEXPIRE` over RESP, on every backend, and the expiry of
//! hashes, lists and sets: a collection persists until DEL or eviction
//! (TTL answers -1) unless EXPIRE gives it a deadline, as Redis's do.

use super::ttl_tests::{req, run_parts, segment, slab};
use super::*;
use std::time::Instant;

/// Run `request`, all in one read, on a fresh connection.
fn run<C: Cache>(cache: &C, request: &[u8]) -> String {
    run_parts(&mut Connection::default(), cache, &[request])
}

/// The reply to `request`, a space-separated RESP command, on a fresh
/// connection.
fn reply<C: Cache>(cache: &C, request: &str) -> String {
    let args: Vec<&[u8]> = request.split(' ').map(str::as_bytes).collect();
    run(cache, &req(&args))
}

/// The integer of a `:n\r\n` reply.
fn int(reply: &str) -> i64 {
    reply
        .strip_prefix(':')
        .and_then(|r| r.strip_suffix("\r\n"))
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("not an integer reply: {reply:?}"))
}

fn heap() -> heap_cache::HeapCache {
    heap_cache::HeapCache::builder()
        .memory_limit(64 * 1024 * 1024)
        .hashtable_power(12)
        .data_structures(true)
        .build()
        .unwrap()
}

/// Each kind of collection: its name, the RESP command that creates `k`
/// holding it with one element, and the command that reads an element back.
const KINDS: [(&str, &str, &str, &str); 3] = [
    ("hash", "HSET k f v", "HGET k f", "$1\r\nv\r\n"),
    ("list", "RPUSH k v", "LINDEX k 0", "$1\r\nv\r\n"),
    ("set", "SADD k v", "SISMEMBER k v", ":1\r\n"),
];

/// A collection persists: TTL and PTTL answer -1, as Redis's do, and more
/// writes do not change that.
#[test]
fn a_collection_never_expires_and_ttl_answers_minus_one() {
    for (name, create, read, read_reply) in KINDS {
        let cache = heap();
        assert_eq!(reply(&cache, create), ":1\r\n", "{name}");
        assert_eq!(reply(&cache, "TTL k"), ":-1\r\n", "{name}");
        assert_eq!(reply(&cache, "PTTL k"), ":-1\r\n", "{name}");
        // A later write to the same collection leaves it so.
        reply(&cache, create);
        assert_eq!(reply(&cache, "TTL k"), ":-1\r\n", "{name}");
        assert_eq!(reply(&cache, read), read_reply, "{name}");
    }
}

/// `EXPIRE` and `PEXPIRE` on a string key, on every backend: `:1` and the
/// new time left, `:0` for an absent key. The segment backend re-files the
/// key, so the time left can be up to 1/16 shorter, as for a SET.
#[test]
fn expire_a_string_on_every_backend() {
    fn check<C: Cache>(name: &str, cache: &C) {
        assert_eq!(reply(cache, "EXPIRE absent 100"), ":0\r\n", "{name}");
        assert_eq!(reply(cache, "PEXPIRE absent 100000"), ":0\r\n", "{name}");

        assert_eq!(reply(cache, "SET k v EX 10000"), "+OK\r\n", "{name}");
        assert_eq!(reply(cache, "EXPIRE k 100"), ":1\r\n", "{name}");
        let ttl = int(&reply(cache, "TTL k"));
        assert!((90..=100).contains(&ttl), "{name}: TTL {ttl}");
        assert_eq!(reply(cache, "GET k"), "$1\r\nv\r\n", "{name}");

        assert_eq!(reply(cache, "PEXPIRE k 50000"), ":1\r\n", "{name}");
        let pttl = int(&reply(cache, "PTTL k"));
        assert!((45_000..=50_000).contains(&pttl), "{name}: PTTL {pttl}");
        assert_eq!(reply(cache, "GET k"), "$1\r\nv\r\n", "{name}");
    }
    check("segment", &segment());
    check("slab", &slab());
    check("heap", &heap());
}

/// `EXPIRE` of a hash, list or set sets its time left, which TTL answers,
/// and the collection still reads back; `EXPIRE` again moves it.
#[test]
fn expire_a_collection() {
    for (name, create, read, read_reply) in KINDS {
        let cache = heap();
        assert_eq!(reply(&cache, create), ":1\r\n", "{name}");
        assert_eq!(reply(&cache, "EXPIRE k 100"), ":1\r\n", "{name}");
        let ttl = int(&reply(&cache, "TTL k"));
        assert!((98..=100).contains(&ttl), "{name}: TTL {ttl}");
        assert_eq!(reply(&cache, read), read_reply, "{name}");
        // A second EXPIRE moves the deadline, further or nearer.
        assert_eq!(reply(&cache, "PEXPIRE k 500000"), ":1\r\n", "{name}");
        let pttl = int(&reply(&cache, "PTTL k"));
        assert!((498_000..=500_000).contains(&pttl), "{name}: PTTL {pttl}");
        assert_eq!(reply(&cache, read), read_reply, "{name}");
    }
}

/// A key `EXPIRE` gave a short deadline expires: reads miss it, TTL answers
/// -2, and a write after that starts a fresh collection with no expiry.
#[test]
fn an_expired_collection_is_gone() {
    for (name, create, read, _) in KINDS {
        let cache = heap();
        assert_eq!(reply(&cache, create), ":1\r\n", "{name}");
        assert_eq!(reply(&cache, "PEXPIRE k 1000"), ":1\r\n", "{name}");
        let start = Instant::now();
        loop {
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "{name}: never expired"
            );
            if reply(&cache, "TYPE k") == "+none\r\n" {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(reply(&cache, "TTL k"), ":-2\r\n", "{name}");
        let miss = if name == "set" { ":0\r\n" } else { "$-1\r\n" };
        assert_eq!(reply(&cache, read), miss, "{name}");
        // Recreated, it persists again.
        assert_eq!(reply(&cache, create), ":1\r\n", "{name}");
        assert_eq!(reply(&cache, "TTL k"), ":-1\r\n", "{name}");
    }
}

/// A time that has already passed deletes the key, string or collection, as
/// Redis does, and answers whether it existed.
#[test]
fn expire_with_a_past_time_deletes_the_key() {
    fn check<C: Cache>(name: &str, cache: &C) {
        // The most negative times each command takes: EXPIRE's time in
        // milliseconds must fit an i64.
        for (time, ptime) in [
            ("0", "0"),
            ("-1", "-1"),
            ("-9223372036854775", "-9223372036854775808"),
        ] {
            assert_eq!(reply(cache, "SET k v"), "+OK\r\n", "{name}");
            assert_eq!(
                reply(cache, &format!("EXPIRE k {time}")),
                ":1\r\n",
                "{name}"
            );
            assert_eq!(reply(cache, "GET k"), "$-1\r\n", "{name}: EXPIRE {time}");
            assert_eq!(reply(cache, "TTL k"), ":-2\r\n", "{name}");
            assert_eq!(
                reply(cache, &format!("PEXPIRE k {ptime}")),
                ":0\r\n",
                "{name}"
            );
            assert_eq!(reply(cache, "SET k v"), "+OK\r\n", "{name}");
            assert_eq!(
                reply(cache, &format!("PEXPIRE k {ptime}")),
                ":1\r\n",
                "{name}"
            );
            assert_eq!(reply(cache, "GET k"), "$-1\r\n", "{name}: PEXPIRE {ptime}");
        }
    }
    check("segment", &segment());
    check("slab", &slab());
    check("heap", &heap());

    let cache = heap();
    for (name, create, _, _) in KINDS {
        assert_eq!(reply(&cache, create), ":1\r\n", "{name}");
        assert_eq!(reply(&cache, "EXPIRE k 0"), ":1\r\n", "{name}");
        assert_eq!(reply(&cache, "TYPE k"), "+none\r\n", "{name}");
        assert_eq!(reply(&cache, "EXPIRE k -10"), ":0\r\n", "{name}");
    }
}

/// The wrong number of arguments gets Redis's error, the request is consumed
/// whole so the command after it runs, and a time that is not an integer
/// gets Redis's error too.
#[test]
fn expire_argument_errors() {
    let cache = segment();
    for (args, cmd) in [
        (vec![&b"EXPIRE"[..]], "expire"),
        (vec![&b"expire"[..], b"k"], "expire"),
        (vec![&b"EXPIRE"[..], b"k", b"1", b"NX"], "expire"),
        (vec![&b"PEXPIRE"[..], b"k"], "pexpire"),
        (vec![&b"pexpire"[..], b"k", b"1", b"2", b"3"], "pexpire"),
    ] {
        let mut request = req(&args);
        request.extend_from_slice(&req(&[b"PING"]));
        assert_eq!(
            run(&cache, &request),
            format!("-ERR wrong number of arguments for '{cmd}' command\r\n+PONG\r\n")
        );
    }

    reply(&cache, "SET k v");
    // Redis's integer rules: no sign but `-`, no leading zero, no spaces.
    for time in [
        "x",
        "1.5",
        "",
        "99999999999999999999999999",
        "+5",
        "05",
        "-0",
        " 5",
        "5 ",
        "-",
    ] {
        let mut request = req(&[b"EXPIRE", b"k", time.as_bytes()]);
        request.extend_from_slice(&req(&[b"PING"]));
        assert_eq!(
            run(&cache, &request),
            "-ERR value is not an integer or out of range\r\n+PONG\r\n",
            "EXPIRE k {time:?}"
        );
    }
}

/// A time whose deadline in milliseconds overflows an i64 gets Redis's
/// error, whether or not the key exists, and the key keeps its TTL.
#[test]
fn expire_with_an_overflowing_time_is_refused() {
    let cache = heap();
    assert_eq!(reply(&cache, "SET k v EX 100"), "+OK\r\n");
    for (request, cmd) in [
        ("EXPIRE k 9223372036854775807", "expire"),
        ("EXPIRE k 9223372036854776", "expire"),
        ("EXPIRE k -9223372036854776", "expire"),
        ("EXPIRE absent 9223372036854775807", "expire"),
        ("PEXPIRE k 9223372036854775807", "pexpire"),
        ("PEXPIRE absent 9223372036854775807", "pexpire"),
    ] {
        assert_eq!(
            reply(&cache, request),
            format!("-ERR invalid expire time in '{cmd}' command\r\n"),
            "{request}"
        );
    }
    let ttl = int(&reply(&cache, "TTL k"));
    assert!((98..=100).contains(&ttl), "TTL {ttl}");
}

/// A time too far off for a backend to store is accepted and its deadline
/// clamped to the backend's furthest: on heap, `u32::MAX` unix seconds.
#[test]
fn a_time_beyond_u32_seconds_is_clamped_on_heap() {
    let cache = heap();
    for create in ["SET k v", "HSET k f v"] {
        reply(&cache, "DEL k");
        reply(&cache, create);
        assert_eq!(reply(&cache, "EXPIRE k 9000000000"), ":1\r\n", "{create}");
        let now = (unix_now_us() / 1_000_000) as i64;
        let ttl = int(&reply(&cache, "TTL k"));
        let furthest = i64::from(u32::MAX) - now;
        assert!(
            (furthest - 2..=furthest).contains(&ttl),
            "{create}: TTL {ttl}, furthest {furthest}"
        );
    }
}

/// EXPIRE in any letter case, and split across reads at every byte.
#[test]
fn expire_in_any_case_and_any_split() {
    let cache = slab();
    for name in [&b"expire"[..], b"Expire", b"eXpIrE"] {
        reply(&cache, "SET k v");
        let mut request = req(&[name, b"k", b"100"]);
        request.extend_from_slice(&req(&[b"PING"]));
        assert_eq!(run(&cache, &request), ":1\r\n+PONG\r\n");
    }
    for name in [&b"pexpire"[..], b"PExpire", b"pExPiRe"] {
        reply(&cache, "SET k v");
        let mut request = req(&[name, b"k", b"100000"]);
        request.extend_from_slice(&req(&[b"PING"]));
        assert_eq!(run(&cache, &request), ":1\r\n+PONG\r\n");
    }

    let mut request = req(&[b"SET", b"s", b"v"]);
    request.extend_from_slice(&req(&[b"EXPIRE", b"s", b"100"]));
    request.extend_from_slice(&req(&[b"PING"]));
    for split in 1..request.len() {
        let replies = run_parts(
            &mut Connection::default(),
            &cache,
            &[&request[..split], &request[split..]],
        );
        assert_eq!(replies, "+OK\r\n:1\r\n+PONG\r\n", "split at {split}");
    }
    let bytes: Vec<&[u8]> = request.chunks(1).collect();
    assert_eq!(
        run_parts(&mut Connection::default(), &cache, &bytes),
        "+OK\r\n:1\r\n+PONG\r\n",
        "a byte per read"
    );
}

/// After `HELLO 3`, EXPIRE answers the same integers as over RESP2: `:0`
/// for an absent key, `:1` for a key whose TTL it set.
#[test]
fn expire_after_hello_3() {
    let cache = heap();
    let mut conn = Connection::default();
    let hello = run_parts(&mut conn, &cache, &[&req(&[b"HELLO", b"3"])]);
    assert!(hello.starts_with('%'), "{hello:?}");
    assert_eq!(
        run_parts(&mut conn, &cache, &[&req(&[b"EXPIRE", b"nope", b"1"])]),
        ":0\r\n"
    );
    assert_eq!(
        run_parts(&mut conn, &cache, &[&req(&[b"SADD", b"k", b"a"])]),
        ":1\r\n"
    );
    assert_eq!(
        run_parts(&mut conn, &cache, &[&req(&[b"EXPIRE", b"k", b"50"])]),
        ":1\r\n"
    );
}

/// EXPIRE changes only a collection's deadline: a field written before it
/// and one written after it both read back, and the write after it leaves
/// the deadline EXPIRE set.
#[test]
fn a_write_between_expire_and_its_deadline_is_kept() {
    let cache = heap();
    assert_eq!(reply(&cache, "HSET k f 1"), ":1\r\n");
    assert_eq!(reply(&cache, "EXPIRE k 100"), ":1\r\n");
    assert_eq!(reply(&cache, "HSET k g 2"), ":1\r\n");
    assert_eq!(reply(&cache, "HGET k f"), "$1\r\n1\r\n");
    assert_eq!(reply(&cache, "HGET k g"), "$1\r\n2\r\n");
    // The write did not reset the deadline.
    let ttl = int(&reply(&cache, "TTL k"));
    assert!((98..=100).contains(&ttl), "TTL {ttl}");
}

/// Two threads that meet at each round's start and end, spinning so that
/// the operations between run as close together as the scheduler allows.
#[derive(Default)]
struct SpinBarrier {
    arrived: std::sync::atomic::AtomicUsize,
    round: std::sync::atomic::AtomicUsize,
}

impl SpinBarrier {
    fn wait(&self) {
        use std::sync::atomic::Ordering::SeqCst;
        let round = self.round.load(SeqCst);
        if self.arrived.fetch_add(1, SeqCst) == 1 {
            self.arrived.store(0, SeqCst);
            self.round.fetch_add(1, SeqCst);
        } else {
            while self.round.load(SeqCst) == round {
                std::hint::spin_loop();
            }
        }
    }
}

/// Run `Cache::expire` of `k` against `other` on another thread, `rounds`
/// times, each round after `setup`, and return how many rounds ended in a
/// state `holds` refuses.
fn race_expire<C: Cache>(
    cache: &C,
    rounds: usize,
    setup: impl Fn(&C),
    other: impl Fn(&C),
    holds: impl Fn(&C) -> bool,
) -> usize {
    let barrier = SpinBarrier::default();
    let mut broken = 0;
    std::thread::scope(|s| {
        s.spawn(|| {
            for _ in 0..rounds {
                barrier.wait();
                cache.expire(b"k", Duration::from_secs(5000)).unwrap();
                barrier.wait();
            }
        });
        for _ in 0..rounds {
            setup(cache);
            barrier.wait();
            other(cache);
            barrier.wait();
            if !holds(cache) {
                broken += 1;
            }
        }
    });
    broken
}

fn value_of<C: Cache>(cache: &C) -> Option<Vec<u8>> {
    cache.get(b"k").map(|guard| guard.value().to_vec())
}

fn set_old<C: Cache>(cache: &C) {
    cache
        .set(b"k", b"old", Some(Duration::from_secs(1000)))
        .unwrap();
}

/// `expire` racing a DEL of the key never brings it back: whichever runs
/// first, the key is absent once both have. Storing the value read again
/// with `set` brought it back in most rounds (CRUCIBLE-77).
#[test]
fn expire_racing_delete_does_not_bring_the_key_back() {
    fn check<C: Cache>(name: &str, cache: &C) {
        let broken = race_expire(
            cache,
            20_000,
            set_old,
            |c| {
                c.delete(b"k");
            },
            |c| value_of(c).is_none(),
        );
        assert_eq!(broken, 0, "{name}: rounds the deleted key came back");
    }
    check("segment", &segment());
    check("slab", &slab());
    check("heap", &heap());
}

/// `expire` racing a flush never brings the key back.
#[test]
fn expire_racing_flush_does_not_bring_the_key_back() {
    fn check<C: Cache>(name: &str, cache: &C) {
        let broken = race_expire(cache, 5_000, set_old, C::flush, |c| value_of(c).is_none());
        assert_eq!(broken, 0, "{name}: rounds the flushed key came back");
    }
    check("segment", &segment());
    check("slab", &slab());
    check("heap", &heap());
}

/// `expire` racing a SET of the key never loses the SET's value.
#[test]
fn expire_racing_set_keeps_the_new_value() {
    fn check<C: Cache>(name: &str, cache: &C) {
        let broken = race_expire(
            cache,
            20_000,
            set_old,
            |c| {
                c.set(b"k", b"new", Some(Duration::from_secs(1000)))
                    .unwrap()
            },
            |c| value_of(c).as_deref() == Some(b"new".as_slice()),
        );
        assert_eq!(broken, 0, "{name}: rounds the SET was lost");
    }
    check("segment", &segment());
    check("slab", &slab());
    check("heap", &heap());
}

/// A cache whose `expire` fails answers the failure's error, never `:0`,
/// which would say the key is absent: here the trait's default, which
/// refuses as `Unsupported`.
#[test]
fn a_failed_expire_answers_an_error() {
    let cache = super::ttl_tests::DiskKeyCache::default();
    assert_eq!(
        reply(&cache, "EXPIRE k 100"),
        "-ERR operation not supported\r\n"
    );
    assert_eq!(
        reply(&cache, "PEXPIRE k 100"),
        "-ERR operation not supported\r\n"
    );
}

/// Heap `expire` of a string that SETs keep replacing always finds it: an
/// entry replaced between its lookup and its update is looked up again, not
/// taken for an absent key.
#[test]
fn heap_expire_of_a_key_being_replaced_finds_it() {
    let cache = heap();
    cache.set(b"k", b"v", None).unwrap();
    let done = std::sync::atomic::AtomicBool::new(false);
    let misses = std::thread::scope(|s| {
        s.spawn(|| {
            while !done.load(std::sync::atomic::Ordering::Relaxed) {
                cache.set(b"k", b"v", None).unwrap();
            }
        });
        let misses = (0..200_000)
            .filter(|_| cache.expire(b"k", Duration::from_secs(100)) != Ok(true))
            .count();
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        misses
    });
    assert_eq!(misses, 0, "expire answered a live key absent");
}
