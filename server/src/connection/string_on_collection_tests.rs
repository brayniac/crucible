//! String commands, over RESP and memcache, on a key that holds a hash, list
//! or set on the heap backend (CRUCIBLE-44), through
//! `Connection::process_from`.
//!
//! The RESP replies are Redis's. A few string keys are stored before each
//! collection, so its slot index differs from the string slot a SET of its
//! key takes, as it does on a server that has run for a while.

use super::ttl_tests::{VecBuf, req, run_parts};
use super::*;
use heap_cache::HeapCache;

const WRONGTYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

/// Each kind of collection: its name, the RESP request that creates `k`
/// holding it with one element, and the request that answers its length.
const KINDS: [(&str, &str, &str); 3] = [
    ("hash", "HSET k f v", "HLEN k"),
    ("list", "RPUSH k a", "LLEN k"),
    ("set", "SADD k a", "SCARD k"),
];

fn heap() -> HeapCache {
    let cache = HeapCache::builder()
        .memory_limit(64 * 1024 * 1024)
        .hashtable_power(12)
        .data_structures(true)
        .build()
        .unwrap();
    for pad in [&b"pad0"[..], b"pad1", b"pad2"] {
        cache.set(pad, b"x", None).unwrap();
    }
    cache
}

/// The reply to `request`, a space-separated RESP command, run on `conn`.
fn reply<C: Cache>(conn: &mut Connection, cache: &C, request: &str) -> String {
    let args: Vec<&[u8]> = request.split(' ').map(str::as_bytes).collect();
    let mut buf = VecBuf(req(&args));
    conn.process_from(&mut buf, cache);
    assert!(buf.0.is_empty(), "{request}: request not consumed");
    let mut out = Vec::new();
    while conn.has_pending_write() {
        let pending = conn.pending_write_data().to_vec();
        conn.advance_write(pending.len());
        out.extend_from_slice(&pending);
    }
    String::from_utf8(out).unwrap()
}

/// The integer of a `:n\r\n` reply.
fn int(reply: &str) -> i64 {
    reply
        .strip_prefix(':')
        .and_then(|r| r.strip_suffix("\r\n"))
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("not an integer reply: {reply:?}"))
}

/// The cache's tracked bytes and its entries of each type.
fn usage(cache: &HeapCache) -> (usize, usize, usize, usize, usize) {
    (
        cache.bytes_used(),
        cache.string_count(),
        cache.hash_count(),
        cache.list_count(),
        cache.set_count(),
    )
}

fn del_returns_the_memory_of(kind: usize) {
    let (name, create, len) = KINDS[kind];
    let cache = heap();
    let mut conn = Connection::default();
    let before = usage(&cache);
    assert_eq!(reply(&mut conn, &cache, create), ":1\r\n", "{name}");
    assert_ne!(usage(&cache), before, "{name}");
    // Present, to the same commands that then find it gone: before the
    // fix, GET and TTL answered as if it were absent already.
    assert_eq!(reply(&mut conn, &cache, "TYPE k"), format!("+{name}\r\n"));
    assert_eq!(reply(&mut conn, &cache, "GET k"), WRONGTYPE, "{name}");
    assert!(int(&reply(&mut conn, &cache, "TTL k")) > 0, "{name}");
    assert_eq!(reply(&mut conn, &cache, "DEL k"), ":1\r\n", "{name}");
    // Gone, to every command.
    for (request, expected) in [
        ("TYPE k", "+none\r\n"),
        ("GET k", "$-1\r\n"),
        ("TTL k", ":-2\r\n"),
        (len, ":0\r\n"),
        ("DEL k", ":0\r\n"),
    ] {
        assert_eq!(
            reply(&mut conn, &cache, request),
            expected,
            "{name}: {request}"
        );
    }
    assert_eq!(usage(&cache), before, "{name}: memory not returned");
    assert!(!cache.contains(b"k"), "{name}");
}

#[test]
fn del_of_a_hash_returns_its_memory() {
    del_returns_the_memory_of(0);
}

#[test]
fn del_of_a_list_returns_its_memory() {
    del_returns_the_memory_of(1);
}

#[test]
fn del_of_a_set_returns_its_memory() {
    del_returns_the_memory_of(2);
}

/// Every RESP string command that needs a string answers WRONGTYPE, as
/// Redis does, and leaves the collection as it was; MGET answers nil for
/// it; TTL and PTTL answer its time left; SET NX does not store.
#[test]
fn resp_string_commands_on_a_collection_reply_as_redis() {
    for (name, create, len) in KINDS {
        let cache = heap();
        let mut conn = Connection::default();
        assert_eq!(reply(&mut conn, &cache, create), ":1\r\n", "{name}");
        let before = usage(&cache);
        for (request, expected) in [
            ("GET k", WRONGTYPE),
            ("APPEND k x", WRONGTYPE),
            ("INCR k", WRONGTYPE),
            ("DECR k", WRONGTYPE),
            ("INCRBY k 2", WRONGTYPE),
            ("DECRBY k 2", WRONGTYPE),
            ("MGET k pad0", "*2\r\n$-1\r\n$1\r\nx\r\n"),
            ("SET k x NX", "$-1\r\n"),
            (len, ":1\r\n"),
        ] {
            assert_eq!(
                reply(&mut conn, &cache, request),
                expected,
                "{name}: {request}"
            );
        }
        assert_eq!(usage(&cache), before, "{name}: a command stored something");
        // A collection lives for the default TTL of one hour.
        let ttl = int(&reply(&mut conn, &cache, "TTL k"));
        assert!((3599..=3600).contains(&ttl), "{name}: TTL {ttl}");
        let pttl = int(&reply(&mut conn, &cache, "PTTL k"));
        assert!(
            (3_598_000..=3_600_000).contains(&pttl),
            "{name}: PTTL {pttl}"
        );
    }
}

/// SET, and SET XX, of a collection's key replace it with the string: one
/// entry, the collection's storage freed, and its commands answer
/// WRONGTYPE.
#[test]
fn resp_set_replaces_a_collection() {
    for (name, create, len) in KINDS {
        for set in ["SET k x", "SET k x XX", "SET k x EX 100"] {
            let cache = heap();
            let mut conn = Connection::default();
            let before = usage(&cache);
            assert_eq!(reply(&mut conn, &cache, create), ":1\r\n", "{name}");
            for (request, expected) in [
                (set, "+OK\r\n"),
                ("TYPE k", "+string\r\n"),
                ("GET k", "$1\r\nx\r\n"),
                (len, WRONGTYPE),
                ("APPEND k y", ":2\r\n"),
            ] {
                assert_eq!(
                    reply(&mut conn, &cache, request),
                    expected,
                    "{name}: {set}: {request}"
                );
            }
            let (_, strings, hashes, lists, sets) = usage(&cache);
            assert_eq!(
                (strings, hashes + lists + sets),
                (before.1 + 1, 0),
                "{name}: {set}"
            );
            assert_eq!(reply(&mut conn, &cache, "DEL k"), ":1\r\n");
            assert_eq!(usage(&cache), before, "{name}: {set}");
        }
    }
}

/// A memcache request, all in one read, on a fresh connection.
fn mc<C: Cache>(cache: &C, request: &str) -> String {
    run_parts(&mut Connection::default(), cache, &[request.as_bytes()])
}

/// Memcache sees a collection's key too: `delete` removes it, `add` does
/// not store over it, `set` replaces it; `get` misses, since memcache has
/// no other kind of value, and the commands that read a value to change it
/// answer a client error rather than create a second entry.
#[test]
fn memcache_commands_on_a_collection() {
    for (name, create, _) in KINDS {
        let cache = heap();
        let before = usage(&cache);
        let fresh = || {
            assert_eq!(reply(&mut Connection::default(), &cache, create), ":1\r\n");
        };
        fresh();
        let held = usage(&cache);
        let wrongtype =
            "CLIENT_ERROR WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
        for (request, expected) in [
            ("get k\r\n", "END\r\n"),
            ("gets k\r\n", "END\r\n"),
            ("add k 0 0 1\r\nx\r\n", "NOT_STORED\r\n"),
            ("incr k 1\r\n", wrongtype),
            ("decr k 1\r\n", wrongtype),
            ("append k 0 0 1\r\nx\r\n", wrongtype),
            ("prepend k 0 0 1\r\nx\r\n", wrongtype),
            ("cas k 0 0 1 1\r\nx\r\n", wrongtype),
        ] {
            assert_eq!(mc(&cache, request), expected, "{name}: {request:?}");
        }
        assert_eq!(usage(&cache), held, "{name}: a command stored something");
        assert_eq!(mc(&cache, "delete k\r\n"), "DELETED\r\n", "{name}");
        assert_eq!(mc(&cache, "delete k\r\n"), "NOT_FOUND\r\n", "{name}");
        assert_eq!(usage(&cache), before, "{name}: delete");
        fresh();
        assert_eq!(mc(&cache, "set k 0 0 1\r\nx\r\n"), "STORED\r\n", "{name}");
        assert_eq!(
            mc(&cache, "get k\r\n"),
            "VALUE k 0 1\r\nx\r\nEND\r\n",
            "{name}"
        );
        let (_, strings, hashes, lists, sets) = usage(&cache);
        assert_eq!(
            (strings, hashes + lists + sets),
            (before.1 + 1, 0),
            "{name}: set"
        );
        fresh_after_delete(&cache, name);
    }
}

/// `delete` of the string a `set` left, then the memory is as before any
/// collection.
fn fresh_after_delete(cache: &HeapCache, name: &str) {
    assert_eq!(mc(cache, "delete k\r\n"), "DELETED\r\n", "{name}");
    assert_eq!(usage(cache).1, 3, "{name}");
}

/// DEL and SET of a key racing writes to its collection, each client on a
/// connection of its own: every reply is one Redis could give, and once the
/// key is deleted no entry or byte is left.
#[test]
fn del_and_set_racing_collection_writes() {
    for (name, _, _) in KINDS {
        let cache = heap();
        let before = usage(&cache);
        // Odd, so the last of the SETs and DELs is a SET.
        let rounds = 1001;
        let barrier = std::sync::Barrier::new(3);
        let write = match name {
            "hash" => "HSET k f v",
            "list" => "RPUSH k a",
            _ => "SADD k a",
        };
        std::thread::scope(|s| {
            s.spawn(|| {
                let mut conn = Connection::default();
                barrier.wait();
                for _ in 0..rounds {
                    let r = reply(&mut conn, &cache, write);
                    assert!(
                        r.starts_with(':') || r == WRONGTYPE,
                        "{name}: {write}: {r:?}"
                    );
                }
            });
            s.spawn(|| {
                let mut conn = Connection::default();
                barrier.wait();
                for i in 0..rounds {
                    if i % 2 == 0 {
                        assert_eq!(reply(&mut conn, &cache, "SET k x"), "+OK\r\n");
                    } else {
                        let r = reply(&mut conn, &cache, "DEL k");
                        assert!(r == ":1\r\n" || r == ":0\r\n", "{name}: DEL {r:?}");
                    }
                }
            });
            s.spawn(|| {
                let mut conn = Connection::default();
                barrier.wait();
                for _ in 0..rounds {
                    let r = reply(&mut conn, &cache, "GET k");
                    assert!(
                        r == "$-1\r\n" || r == "$1\r\nx\r\n" || r == WRONGTYPE,
                        "{name}: GET {r:?}"
                    );
                }
            });
        });
        // The key holds one entry at most: the SET's string, or a
        // collection a write created after a DEL.
        let (_, strings, hashes, lists, sets) = usage(&cache);
        let entries = strings + hashes + lists + sets - before.1;
        assert!(entries <= 1, "{name}: {entries} entries for one key");
        let mut conn = Connection::default();
        reply(&mut conn, &cache, "DEL k");
        assert_eq!(reply(&mut conn, &cache, "TYPE k"), "+none\r\n", "{name}");
        assert_eq!(usage(&cache), before, "{name}: entries or bytes left");
    }
}
