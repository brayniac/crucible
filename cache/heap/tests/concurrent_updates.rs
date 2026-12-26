//! Concurrent read-modify-write commands on one key lose no update.
//!
//! Each test runs `THREADS` threads that apply one command to the same key
//! once per round, then checks the result against the exact total.

use cache_core::{Cache, HashCache};
use heap_cache::HeapCache;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

const THREADS: usize = 4;
const ROUNDS: usize = 20_000;
const TTL: Option<Duration> = Some(Duration::from_secs(3600));

fn cache() -> HeapCache {
    HeapCache::builder()
        .memory_limit(64 * 1024 * 1024)
        .hashtable_power(16)
        .data_structures(true)
        .build()
        .unwrap()
}

/// Run `ROUNDS` rounds. Each round calls `setup` with a fresh key, then
/// every thread calls `op(thread, key)` at once, then `check(key)` returns
/// whether the round's result is right. Returns the number of wrong rounds;
/// a round in which `op` panics is wrong.
///
/// Each round's key is deleted after its check, so the cache never holds
/// more than a few items and never evicts one: an eviction would lose an
/// update for a reason these tests are not about.
fn race(
    cache: &impl Cache,
    setup: impl Fn(&[u8]) + Sync,
    op: impl Fn(usize, &[u8]) + Sync,
    check: impl Fn(&[u8]) -> bool + Sync,
) -> usize {
    let panicked = AtomicBool::new(false);
    let start = Barrier::new(THREADS + 1);
    let end = Barrier::new(THREADS + 1);
    let key = |round: usize| format!("key-{round}").into_bytes();
    std::thread::scope(|s| {
        for t in 0..THREADS {
            let (start, end, op, key, panicked) = (&start, &end, &op, &key, &panicked);
            s.spawn(move || {
                for round in 0..ROUNDS {
                    start.wait();
                    let key = key(round);
                    if catch_unwind(AssertUnwindSafe(|| op(t, &key))).is_err() {
                        panicked.store(true, Ordering::SeqCst);
                    }
                    end.wait();
                }
            });
        }
        let mut wrong = 0;
        for round in 0..ROUNDS {
            setup(&key(round));
            start.wait();
            end.wait();
            if panicked.swap(false, Ordering::SeqCst) || !check(&key(round)) {
                wrong += 1;
            }
            cache.delete(&key(round));
        }
        wrong
    })
}

fn value(cache: &HeapCache, key: &[u8]) -> Option<Vec<u8>> {
    cache.get(key).map(|g| g.value().to_vec())
}

fn counter(cache: &HeapCache, key: &[u8]) -> Option<u64> {
    value(cache, key).map(|v| std::str::from_utf8(&v).unwrap().parse().unwrap())
}

#[test]
fn concurrent_increments_of_an_absent_key_all_count() {
    let cache = cache();
    let wrong = race(
        &cache,
        |_| {},
        |_, key| {
            cache.increment(key, 1, Some(0), TTL).unwrap();
        },
        |key| counter(&cache, key) == Some(THREADS as u64),
    );
    assert_eq!(wrong, 0, "{wrong} of {ROUNDS} rounds lost an increment");
}

#[test]
fn concurrent_increments_of_a_present_key_all_count() {
    let cache = cache();
    let wrong = race(
        &cache,
        |key| cache.set(key, b"10", TTL).unwrap(),
        |_, key| {
            cache.increment(key, 1, Some(0), TTL).unwrap();
        },
        |key| counter(&cache, key) == Some(10 + THREADS as u64),
    );
    assert_eq!(wrong, 0, "{wrong} of {ROUNDS} rounds lost an increment");
}

#[test]
fn concurrent_decrements_of_an_absent_key_all_count() {
    let cache = cache();
    let wrong = race(
        &cache,
        |_| {},
        |_, key| {
            cache.decrement(key, 1, Some(100), TTL).unwrap();
        },
        |key| counter(&cache, key) == Some(100 - THREADS as u64),
    );
    assert_eq!(wrong, 0, "{wrong} of {ROUNDS} rounds lost a decrement");
}

#[test]
fn concurrent_decrements_of_a_present_key_all_count() {
    let cache = cache();
    let wrong = race(
        &cache,
        |key| cache.set(key, b"100", TTL).unwrap(),
        |_, key| {
            cache.decrement(key, 1, Some(0), TTL).unwrap();
        },
        |key| counter(&cache, key) == Some(100 - THREADS as u64),
    );
    assert_eq!(wrong, 0, "{wrong} of {ROUNDS} rounds lost a decrement");
}

/// The value after one round of appends or prepends holds each thread's
/// byte exactly once after the initial `x`.
fn holds_each_byte_once(value: Option<Vec<u8>>) -> bool {
    let Some(mut value) = value else {
        return false;
    };
    let Some(x) = value.iter().position(|&b| b == b'x') else {
        return false;
    };
    value.remove(x);
    value.sort();
    value == (0..THREADS as u8).map(|t| b'a' + t).collect::<Vec<_>>()
}

#[test]
fn concurrent_appends_all_land() {
    let cache = cache();
    let wrong = race(
        &cache,
        |key| cache.set(key, b"x", TTL).unwrap(),
        |t, key| {
            cache.append(key, &[b'a' + t as u8]).unwrap();
        },
        |key| holds_each_byte_once(value(&cache, key)),
    );
    assert_eq!(wrong, 0, "{wrong} of {ROUNDS} rounds lost an append");
}

#[test]
fn concurrent_prepends_all_land() {
    let cache = cache();
    let wrong = race(
        &cache,
        |key| cache.set(key, b"x", TTL).unwrap(),
        |t, key| {
            cache.prepend(key, &[b'a' + t as u8]).unwrap();
        },
        |key| holds_each_byte_once(value(&cache, key)),
    );
    assert_eq!(wrong, 0, "{wrong} of {ROUNDS} rounds lost a prepend");
}

/// An INCR that runs alongside a SET either lands before it, and is
/// overwritten, or after it, and adds to it. It never puts back a value
/// computed from the item the SET replaced.
#[test]
fn an_increment_racing_a_set_never_undoes_it() {
    let cache = cache();
    let wrong = race(
        &cache,
        |key| cache.set(key, b"0", TTL).unwrap(),
        |t, key| {
            if t == 0 {
                cache.set(key, b"1000", TTL).unwrap();
            } else {
                cache.increment(key, 1, Some(0), TTL).unwrap();
            }
        },
        |key| counter(&cache, key).is_some_and(|v| v >= 1000),
    );
    assert_eq!(wrong, 0, "{wrong} of {ROUNDS} rounds undid the SET");
}

/// Of several CAS commands that hold the same token, one stores.
#[test]
fn concurrent_cas_with_one_token_stores_once() {
    use std::sync::atomic::{AtomicU64, AtomicUsize};
    let cache = cache();
    let stored = AtomicUsize::new(0);
    let token = AtomicU64::new(0);
    let wrong = race(
        &cache,
        |key| {
            stored.store(0, Ordering::SeqCst);
            cache.set(key, b"0", TTL).unwrap();
            token.store(cache.get_with_cas(key).unwrap().1, Ordering::SeqCst);
        },
        |t, key| {
            let token = token.load(Ordering::SeqCst);
            if cache.cas(key, &[b'a' + t as u8], TTL, token).unwrap() {
                stored.fetch_add(1, Ordering::SeqCst);
            }
        },
        |_| stored.load(Ordering::SeqCst) == 1,
    );
    assert_eq!(
        wrong, 0,
        "{wrong} of {ROUNDS} rounds did not store exactly once"
    );
}

fn field(cache: &HeapCache, key: &[u8]) -> Option<i64> {
    cache
        .hget(key, b"f")
        .unwrap()
        .map(|v| std::str::from_utf8(&v).unwrap().parse().unwrap())
}

#[test]
fn concurrent_hincrby_of_an_absent_key_all_count() {
    let cache = cache();
    let wrong = race(
        &cache,
        |_| {},
        |_, key| {
            cache.hincrby(key, b"f", 1).unwrap();
        },
        |key| field(&cache, key) == Some(THREADS as i64),
    );
    assert_eq!(wrong, 0, "{wrong} of {ROUNDS} rounds lost an increment");
}

#[test]
fn concurrent_hincrby_of_a_present_field_all_count() {
    let cache = cache();
    let wrong = race(
        &cache,
        |key| {
            cache.hset(key, b"f", b"10", TTL).unwrap();
        },
        |_, key| {
            cache.hincrby(key, b"f", 1).unwrap();
        },
        |key| field(&cache, key) == Some(10 + THREADS as i64),
    );
    assert_eq!(wrong, 0, "{wrong} of {ROUNDS} rounds lost an increment");
}

/// HSETs of different fields that create one hash all land in it.
#[test]
fn concurrent_hsets_creating_one_hash_all_land() {
    let cache = cache();
    let wrong = race(
        &cache,
        |_| {},
        |t, key| {
            cache.hset(key, &[b'a' + t as u8], b"1", TTL).unwrap();
        },
        |key| cache.hlen(key).unwrap() == THREADS,
    );
    assert_eq!(wrong, 0, "{wrong} of {ROUNDS} rounds lost a field");
}

/// Of HSETNXs of one field from every thread, exactly one sets it, and the
/// field holds that thread's value.
#[test]
fn concurrent_hsetnx_of_one_field_sets_it_once() {
    use std::sync::Mutex;
    let cache = cache();
    let winners = Mutex::new(Vec::new());
    let wrong = race(
        &cache,
        |_| winners.lock().unwrap().clear(),
        |t, key| {
            if cache.hsetnx(key, b"f", &[b'a' + t as u8], TTL).unwrap() {
                winners.lock().unwrap().push(t);
            }
        },
        |key| {
            let winners = winners.lock().unwrap();
            winners.len() == 1
                && cache.hget(key, b"f").unwrap() == Some(vec![b'a' + winners[0] as u8])
        },
    );
    assert_eq!(
        wrong, 0,
        "{wrong} of {ROUNDS} rounds did not set the field exactly once"
    );
}
