//! Memcache binary commands with a CAS value, on every backend, against
//! the answers memcached 1.6.38 gives (probed on a running memcached): a
//! stale token answers `Key exists` and changes nothing, the current token
//! runs the command, and an absent key answers as without a CAS value,
//! except that ADD then answers `Key not found`. Before, every command
//! but SET ignored the CAS value and ran whatever the key held.

use super::*;
use cache_core::KeyExpiry;
use memcache_proto::binary::BinaryCommand;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

const KEY_NOT_FOUND: u16 = 0x0001;
const KEY_EXISTS: u16 = 0x0002;
const NOT_STORED: u16 = 0x0005;
const NON_NUMERIC: u16 = 0x0006;

const OP_DELETE: u8 = 0x04;
const OP_REPLACEQ: u8 = 0x13;
const OP_DELETEQ: u8 = 0x14;
const OP_INCREMENTQ: u8 = 0x15;
const OP_DECREMENTQ: u8 = 0x16;
const OP_PREPENDQ: u8 = 0x1a;

/// Another token than `cas`.
fn stale_of(cas: u64) -> u64 {
    if cas == u64::MAX { cas - 1 } else { cas + 1 }
}

/// The token `key` holds, as `gets` answers it.
fn token<C: Cache>(cache: &C, key: &[u8]) -> u64 {
    let (_, cas) = Cache::get_with_cas(cache, key).expect("the key is stored");
    assert_ne!(cas, 0, "0 is memcache's no-CAS value");
    cas
}

fn value<C: Cache>(cache: &C, key: &[u8]) -> Option<Vec<u8>> {
    cache.with_value(key, <[u8]>::to_vec)
}

/// The replies to `request`, sent in chunks of 1,000 bytes.
fn replies<C: Cache>(cache: &C, request: &[u8]) -> Vec<u8> {
    replies_in_chunks(cache, request, 1000)
}

/// What a storage command does to `old` when it stores `new`.
#[derive(Clone, Copy)]
enum Store {
    /// ADD and REPLACE: the value becomes `new`.
    Replace,
    Append,
    Prepend,
}

/// ADD, REPLACE, APPEND and PREPEND, and their quiet forms, with a stale,
/// the current and an absent key's CAS value, with small and streamed
/// values. An ADD with the current token stores over the key's item, as a
/// CAS: memcached runs it so.
fn check_storage_commands<C: Cache>(cache: &C, what: &str) {
    let commands = [
        ("ADD", OP_ADD, Store::Replace, KEY_NOT_FOUND),
        ("ADDQ", OP_ADDQ, Store::Replace, KEY_NOT_FOUND),
        ("REPLACE", OP_REPLACE, Store::Replace, KEY_NOT_FOUND),
        ("REPLACEQ", OP_REPLACEQ, Store::Replace, KEY_NOT_FOUND),
        ("APPEND", OP_APPEND, Store::Append, NOT_STORED),
        ("APPENDQ", OP_APPENDQ, Store::Append, NOT_STORED),
        ("PREPEND", OP_PREPEND, Store::Prepend, NOT_STORED),
        ("PREPENDQ", OP_PREPENDQ, Store::Prepend, NOT_STORED),
    ];
    for len in [2, 70_000] {
        let v = |c: u8| vec![c; len];
        for (name, opcode, store, absent) in commands {
            let what = format!("{what}, {name}, {len}-byte values");
            let quiet = name.ends_with('Q');
            let extras: &[u8] = match store {
                Store::Replace => &STORE_EXTRAS,
                _ => &[],
            };
            let key = b"k";
            cache.set(key, &v(b'a'), None).unwrap();
            let cur = token(cache, key);

            let req = binary_request_cas(opcode, extras, key, &v(b'x'), stale_of(cur));
            assert_eq!(
                binary_statuses(&replies(cache, &req)),
                [KEY_EXISTS],
                "{what}: stale CAS"
            );
            assert_eq!(value(cache, key), Some(v(b'a')), "{what}: stale CAS");

            let req = binary_request_cas(opcode, extras, key, &v(b'x'), cur);
            let stored: &[u16] = if quiet { &[] } else { &[0] };
            assert_eq!(
                binary_statuses(&replies(cache, &req)),
                stored,
                "{what}: current CAS"
            );
            let expected = match store {
                Store::Replace => v(b'x'),
                Store::Append => [v(b'a'), v(b'x')].concat(),
                Store::Prepend => [v(b'x'), v(b'a')].concat(),
            };
            assert!(value(cache, key) == Some(expected), "{what}: current CAS");
            assert_ne!(token(cache, key), cur, "{what}: a new value, a new token");

            let req = binary_request_cas(opcode, extras, b"absent", &v(b'x'), cur);
            assert_eq!(
                binary_statuses(&replies(cache, &req)),
                [absent],
                "{what}: absent key"
            );
            assert!(!cache.contains(b"absent"), "{what}: absent key");
            cache.delete(key);
        }
    }
}

/// DELETE and DELETEQ with a stale, the current and an absent key's CAS
/// value. A DELETEQ of an absent key answers `Key not found` with or
/// without a CAS value, as memcached does: a quiet command answers when it
/// fails. It answered nothing before.
fn check_delete<C: Cache>(cache: &C, what: &str) {
    for (name, opcode, quiet) in [("DELETE", OP_DELETE, false), ("DELETEQ", OP_DELETEQ, true)] {
        let what = format!("{what}, {name}");
        cache.set(b"k", b"a", None).unwrap();
        let cur = token(cache, b"k");

        let req = binary_request_cas(opcode, &[], b"k", b"", stale_of(cur));
        assert_eq!(
            binary_statuses(&replies(cache, &req)),
            [KEY_EXISTS],
            "{what}: stale CAS"
        );
        assert_eq!(value(cache, b"k"), Some(b"a".to_vec()), "{what}: stale CAS");

        let req = binary_request_cas(opcode, &[], b"k", b"", cur);
        let deleted: &[u16] = if quiet { &[] } else { &[0] };
        assert_eq!(
            binary_statuses(&replies(cache, &req)),
            deleted,
            "{what}: current CAS"
        );
        assert!(!cache.contains(b"k"), "{what}: current CAS");

        let req = binary_request_cas(opcode, &[], b"k", b"", cur);
        assert_eq!(
            binary_statuses(&replies(cache, &req)),
            [KEY_NOT_FOUND],
            "{what}: absent key"
        );
        let req = binary_request(opcode, &[], b"k", b"");
        assert_eq!(
            binary_statuses(&replies(cache, &req)),
            [KEY_NOT_FOUND],
            "{what}: absent key, CAS 0"
        );
    }
}

/// Extras of an INCREMENT or DECREMENT of 1, creating an absent key from 7.
fn counter_extras() -> Vec<u8> {
    let mut extras = Vec::new();
    extras.extend_from_slice(&1u64.to_be_bytes());
    extras.extend_from_slice(&7u64.to_be_bytes());
    extras.extend_from_slice(&0u32.to_be_bytes());
    extras
}

/// The counter a binary INCREMENT or DECREMENT reply carries.
fn counter(reply: &[u8]) -> u64 {
    assert_eq!(binary_statuses(reply), [0], "a counter reply");
    u64::from_be_bytes(reply[24..32].try_into().unwrap())
}

/// INCREMENT and DECREMENT, and their quiet forms, with a stale, the
/// current and an absent key's CAS value. The token is compared before the
/// value is read, so a stale one over a value that is not a number answers
/// `Key exists`, and the current one `Non-numeric value`, as in memcached.
///
/// An absent key is created whatever the CAS value, as memcached does. One
/// difference is older than this change and holds without a CAS value
/// too: crucible creates it from the initial value with the delta applied
/// (8 for an INCREMENT of 1 from 7, 6 for a DECREMENT), where memcached
/// stores the initial value, 7.
fn check_counters<C: Cache>(cache: &C, what: &str) {
    let extras = counter_extras();
    for (name, opcode, after, created) in [
        ("INCREMENT", OP_INCREMENT, 11, 8),
        ("INCREMENTQ", OP_INCREMENTQ, 11, 8),
        ("DECREMENT", OP_DECREMENT, 9, 6),
        ("DECREMENTQ", OP_DECREMENTQ, 9, 6),
    ] {
        let what = format!("{what}, {name}");
        let quiet = name.ends_with('Q');
        cache.set(b"k", b"10", None).unwrap();
        let cur = token(cache, b"k");

        let req = binary_request_cas(opcode, &extras, b"k", b"", stale_of(cur));
        assert_eq!(
            binary_statuses(&replies(cache, &req)),
            [KEY_EXISTS],
            "{what}: stale CAS"
        );
        assert_eq!(
            value(cache, b"k"),
            Some(b"10".to_vec()),
            "{what}: stale CAS"
        );

        let req = binary_request_cas(opcode, &extras, b"k", b"", cur);
        let out = replies(cache, &req);
        if quiet {
            assert!(out.is_empty(), "{what}: a quiet success answered");
        } else {
            assert_eq!(counter(&out), after, "{what}: current CAS");
        }
        assert_eq!(
            value(cache, b"k"),
            Some(after.to_string().into_bytes()),
            "{what}: current CAS"
        );
        assert_ne!(token(cache, b"k"), cur, "{what}: a new value, a new token");

        let req = binary_request_cas(opcode, &extras, b"absent", b"", cur);
        let out = replies(cache, &req);
        if quiet {
            assert!(out.is_empty(), "{what}: a quiet success answered");
        } else {
            assert_eq!(counter(&out), created, "{what}: absent key");
        }
        assert_eq!(
            value(cache, b"absent"),
            Some(created.to_string().into_bytes()),
            "{what}: absent key"
        );
        cache.delete(b"absent");

        cache.set(b"k", b"abc", None).unwrap();
        let cur = token(cache, b"k");
        let req = binary_request_cas(opcode, &extras, b"k", b"", stale_of(cur));
        assert_eq!(
            binary_statuses(&replies(cache, &req)),
            [KEY_EXISTS],
            "{what}: stale CAS, not a number"
        );
        let req = binary_request_cas(opcode, &extras, b"k", b"", cur);
        assert_eq!(
            binary_statuses(&replies(cache, &req)),
            [NON_NUMERIC],
            "{what}: current CAS, not a number"
        );
        assert_eq!(value(cache, b"k"), Some(b"abc".to_vec()), "{what}");
        cache.delete(b"k");
    }
}

/// An APPEND, PREPEND, INCREMENT or DECREMENT with a CAS value keeps the
/// item's expiry, as memcached does.
fn check_expiry_is_kept<C: Cache>(cache: &C, what: &str) {
    let extras = counter_extras();
    for (name, opcode, extras, data) in [
        ("APPEND", OP_APPEND, &[][..], &b"1"[..]),
        ("PREPEND", OP_PREPEND, &[][..], &b"1"[..]),
        ("INCREMENT", OP_INCREMENT, &extras[..], &b""[..]),
        ("DECREMENT", OP_DECREMENT, &extras[..], &b""[..]),
    ] {
        let what = format!("{what}, {name}");
        cache
            .set(b"k", b"10", Some(Duration::from_secs(1000)))
            .unwrap();
        let KeyExpiry::At(before) = cache.expiry(b"k") else {
            panic!("{what}: the key has no deadline");
        };
        let req = binary_request_cas(opcode, extras, b"k", data, token(cache, b"k"));
        assert_eq!(binary_statuses(&replies(cache, &req)), [0], "{what}");
        let KeyExpiry::At(after) = cache.expiry(b"k") else {
            panic!("{what}: the key lost its deadline");
        };
        // A TTL is whole seconds from now, so a second can pass between.
        assert!(
            after.abs_diff(before) <= 1,
            "{what}: the deadline moved from {before} to {after}"
        );
        cache.delete(b"k");
    }
}

fn check_all<C: Cache>(cache: &C, what: &str) {
    check_storage_commands(cache, what);
    check_delete(cache, what);
    check_counters(cache, what);
    check_expiry_is_kept(cache, what);
}

#[test]
fn binary_commands_with_a_cas_value_on_slab() {
    check_all(&slab_cache_1mb(), "slab");
}

#[test]
fn binary_commands_with_a_cas_value_on_segment() {
    check_all(&segment_cache(), "segment");
}

#[test]
fn binary_commands_with_a_cas_value_on_heap() {
    check_all(&heap_cache(), "heap");
}

/// The status of the reply to `request`, 0 for none, run as the
/// connection runs a request that is whole in its receive buffer, and the
/// reply.
fn execute<C: Cache>(cache: &C, request: &[u8]) -> (u16, Vec<u8>) {
    let (cmd, _) = BinaryCommand::parse(request).unwrap();
    let mut out = BytesMut::new();
    let _ = crate::execute::execute_memcache_binary_request(
        &cmd,
        crate::execute::binary_request_cas(request),
        cache,
        &mut out,
        false,
        false,
    );
    let status = binary_statuses(&out).first().copied().unwrap_or(0);
    (status, out.to_vec())
}

/// Run `request_for(token)` with the key's token until it is not refused
/// for a stale one: another writer can change the key in between.
fn until_current<C: Cache>(cache: &C, key: &[u8], request_for: impl Fn(u64) -> Vec<u8>) {
    loop {
        // A read can miss the item another writer is replacing.
        let Some((_, cas)) = Cache::get_with_cas(cache, key) else {
            assert!(cache.contains(key), "the key is stored throughout");
            continue;
        };
        match execute(cache, &request_for(cas)) {
            (0, _) => return,
            (KEY_EXISTS, _) => continue,
            (status, _) => panic!("status {status:#x}"),
        }
    }
}

/// Two writers that INCREMENT with a CAS value, retrying with a new token
/// when refused, and two that INCREMENT without one, lose no update: the
/// counter ends at the number of INCREMENTs. Then the same with APPEND:
/// every byte appended is there once. Then a writer that INCREMENTs
/// without a CAS value and one that DELETEs with the token of the value it
/// read: each DELETE that succeeds removes the value it read, so the
/// values deleted and the value left add up to the number of INCREMENTs.
/// A compare and a change made in two steps lets a write land between them
/// and be overwritten or deleted, and the sums come up short.
fn check_no_update_is_lost<C: Cache>(cache: &C, what: &str) {
    const ROUNDS: u64 = 400;
    let extras = counter_extras();

    cache.set(b"n", b"0", None).unwrap();
    std::thread::scope(|s| {
        for _ in 0..2 {
            s.spawn(|| {
                for _ in 0..ROUNDS {
                    until_current(cache, b"n", |cas| {
                        binary_request_cas(OP_INCREMENT, &extras, b"n", b"", cas)
                    });
                }
            });
            s.spawn(|| {
                for _ in 0..ROUNDS {
                    let (status, _) =
                        execute(cache, &binary_request(OP_INCREMENT, &extras, b"n", b""));
                    assert_eq!(status, 0);
                }
            });
        }
    });
    assert_eq!(
        value(cache, b"n"),
        Some((4 * ROUNDS).to_string().into_bytes()),
        "{what}: INCREMENT lost an update"
    );

    cache.set(b"s", b"", None).unwrap();
    std::thread::scope(|s| {
        for byte in [b'a', b'b'] {
            s.spawn(move || {
                for _ in 0..ROUNDS {
                    until_current(cache, b"s", |cas| {
                        binary_request_cas(OP_APPEND, &[], b"s", &[byte], cas)
                    });
                }
            });
        }
        for byte in [b'c', b'd'] {
            s.spawn(move || {
                for _ in 0..ROUNDS {
                    let (status, _) =
                        execute(cache, &binary_request(OP_APPEND, &[], b"s", &[byte]));
                    assert_eq!(status, 0);
                }
            });
        }
    });
    let appended = value(cache, b"s").unwrap();
    for byte in [b'a', b'b', b'c', b'd'] {
        let n = appended.iter().filter(|&&b| b == byte).count() as u64;
        assert_eq!(n, ROUNDS, "{what}: APPEND lost an update of {byte}");
    }

    cache.delete(b"d");
    let done = AtomicBool::new(false);
    let deleted = AtomicU64::new(0);
    // Creates an absent key at 0 + 1.
    let mut from_zero = Vec::new();
    from_zero.extend_from_slice(&1u64.to_be_bytes());
    from_zero.extend_from_slice(&0u64.to_be_bytes());
    from_zero.extend_from_slice(&0u32.to_be_bytes());
    std::thread::scope(|s| {
        s.spawn(|| {
            for _ in 0..4 * ROUNDS {
                let (status, _) =
                    execute(cache, &binary_request(OP_INCREMENT, &from_zero, b"d", b""));
                assert_eq!(status, 0);
            }
            done.store(true, Ordering::Relaxed);
        });
        s.spawn(|| {
            while !done.load(Ordering::Relaxed) {
                let Some((read, cas)) = Cache::get_with_cas(cache, b"d") else {
                    continue;
                };
                let (status, _) =
                    execute(cache, &binary_request_cas(OP_DELETE, &[], b"d", b"", cas));
                match status {
                    0 => {
                        let read: u64 = std::str::from_utf8(&read).unwrap().parse().unwrap();
                        deleted.fetch_add(read, Ordering::Relaxed);
                    }
                    KEY_EXISTS | KEY_NOT_FOUND => {}
                    status => panic!("{what}: DELETE answered {status:#x}"),
                }
            }
        });
    });
    let left: u64 =
        value(cache, b"d").map_or(0, |v| std::str::from_utf8(&v).unwrap().parse().unwrap());
    assert_eq!(
        deleted.into_inner() + left,
        4 * ROUNDS,
        "{what}: a DELETE with a CAS value removed an INCREMENT it did not read"
    );
}

#[test]
fn no_update_is_lost_with_a_second_writer_on_slab() {
    check_no_update_is_lost(&slab_cache_1mb(), "slab");
}

#[test]
fn no_update_is_lost_with_a_second_writer_on_segment() {
    check_no_update_is_lost(&segment_cache(), "segment");
}

#[test]
fn no_update_is_lost_with_a_second_writer_on_heap() {
    check_no_update_is_lost(&heap_cache(), "heap");
}
