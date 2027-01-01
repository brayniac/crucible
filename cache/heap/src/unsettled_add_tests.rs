//! A command that runs while an ADD or a create of its key has published an
//! entry it may yet withdraw (CRUCIBLE-217).
//!
//! An ADD (and the create of a hash, list or set, which is one) checks that
//! its key is absent, publishes its entry, and settles: if another write
//! published the key meanwhile, it withdraws its entry. Each test runs a
//! real ADD or create on one thread and pauses it at both points with
//! [`cache_core::add_hooks`]: after the check, a SET of the key runs and
//! returns; after the publish, the command under test runs and returns.
//! The ADD then settles.
//!
//! Before the fix, a command that met the ADD's entry first worked on it and
//! answered success, and the ADD then withdrew it: an HSET's field, an
//! EXPIRE's TTL, a DEL's removal were lost, and the SET's value stayed. Now
//! the ADD's entry is unsettled until the settle, and commands pass over it
//! (see `Hashbucket::UNSETTLED`): the command must take effect or be refused.
//!
//! Which entry a lookup meets first depends on where the two land, so each
//! test runs over many keys, in a table with other keys in it, and checks
//! that some of them put the ADD's entry first: with none, it would check
//! nothing.

use super::*;
use cache_core::add_hooks::{self, AddPhase};
use std::cell::{Cell, RefCell};
use std::rc::Rc;

/// Keys per test.
const ROUNDS: u32 = 300;

/// A cache with data structures and 40 other keys in a small table.
fn cache(round: u32) -> Rc<HeapCache> {
    let cache = HeapCache::builder()
        .memory_limit(1 << 22)
        .hashtable_power(7)
        .initial_fragmentation_ratio(100)
        .data_structures(true)
        .build()
        .unwrap();
    for i in 0..40u32 {
        cache
            .set(&(i + 1000 * (round + 1)).to_le_bytes(), b"x", None)
            .unwrap();
    }
    Rc::new(cache)
}

/// What the ADD ran.
#[derive(Clone, Copy, Debug)]
enum Add {
    /// `add(k, "add")`.
    String,
    /// `hset(k, "f", "v")`, which creates a hash.
    Hash,
    /// `lpush(k, ["v"])`, which creates a list.
    List,
    /// `sadd(k, ["v"])`, which creates a set.
    Set,
}

impl Add {
    fn run(self, cache: &HeapCache, key: &[u8]) -> bool {
        match self {
            Add::String => cache.add(key, b"add", None).is_ok(),
            Add::Hash => cache.hset(key, b"f", b"v", None).is_ok(),
            Add::List => cache.lpush(key, &[b"v"], None).is_ok(),
            Add::Set => cache.sadd(key, &[b"v"], None).is_ok(),
        }
    }
}

/// One round's outcome.
struct Round {
    /// Whether the ADD's entry came before the SET's in a lookup.
    add_first: bool,
    /// Whether the ADD returned success.
    add_ok: bool,
}

/// Run `add` on `key`, with a SET of `key` after its check and `command`
/// after its publish.
fn round(
    cache: &Rc<HeapCache>,
    key: &[u8],
    add: Add,
    command: impl FnOnce(&HeapCache) + 'static,
) -> Round {
    let add_first = Rc::new(Cell::new(false));
    // The entries with the key's tag after the SET, and the SET's.
    let before = Rc::new(RefCell::new(
        None::<(Vec<cache_core::Location>, cache_core::Location)>,
    ));
    let mut command = Some(command);
    let _hook = {
        let (cache, key, add_first) = (cache.clone(), key.to_vec(), add_first.clone());
        add_hooks::install(move |phase| match phase {
            AddPhase::AfterCheck => {
                if before.borrow().is_none() {
                    cache.set(&key, b"set", None).unwrap();
                    let verifier = cache.multi_type_verifier();
                    let (set, _) = cache.hashtable.lookup(&key, &verifier).unwrap();
                    let order = cache.hashtable.entries_in_lookup_order(&key);
                    *before.borrow_mut() = Some((order, set));
                }
            }
            AddPhase::BeforeSettle => {
                let Some(command) = command.take() else {
                    return;
                };
                let before = before.borrow();
                let (before, set) = before.as_ref().expect("no SET ran");
                let order = cache.hashtable.entries_in_lookup_order(&key);
                let added = order.iter().position(|l| !before.contains(l));
                let set = order.iter().position(|l| l == set);
                add_first.set(matches!((added, set), (Some(a), Some(s)) if a < s));
                command(&cache);
            }
        })
    };
    let add_ok = add.run(cache, key);
    Round {
        add_first: add_first.get(),
        add_ok,
    }
}

/// Run `ROUNDS` rounds of `add` and `command`, and `check` each: it is given
/// the cache, the key, what the command returned and whether the ADD
/// succeeded. Asserts that some rounds put the ADD's entry first.
fn rounds<R: 'static>(
    add: Add,
    command: fn(&HeapCache, &[u8]) -> R,
    check: fn(&HeapCache, &[u8], &R, bool) -> bool,
) {
    let (mut first, mut wrong) = (0, Vec::new());
    for n in 0..ROUNDS {
        let cache = cache(n);
        let key = [b"key".as_slice(), &n.to_be_bytes()].concat();
        let result = Rc::new(RefCell::new(None));
        let (out, k) = (result.clone(), key.clone());
        let round = round(&cache, &key, add, move |c| {
            *out.borrow_mut() = Some(command(c, &k));
        });
        let result = result.borrow_mut().take().expect("the command did not run");
        first += round.add_first as u32;
        if !check(&cache, &key, &result, round.add_ok) {
            wrong.push((n, round.add_first));
        }
    }
    assert!(first > 0, "{add:?}: no round put the ADD's entry first");
    assert!(
        wrong.is_empty(),
        "{add:?}: {} of {ROUNDS} rounds answered success without effect \
         ({first} put the ADD's entry first): (round, ADD's entry first) {wrong:?}",
        wrong.len()
    );
}

/// An HSET into a create's hash, after a SET of the key returned: the key
/// holds the SET's string, so the HSET is refused, or the key holds its
/// field.
#[test]
fn an_hset_beside_a_create_takes_effect_or_is_refused() {
    rounds(
        Add::Hash,
        |c, k| c.hset(k, b"g", b"w", None),
        |c, k, r, _| r.is_err() || c.hget(k, b"g") == Ok(Some(b"w".to_vec())),
    );
}

/// As [`an_hset_beside_a_create_takes_effect_or_is_refused`], for a list.
#[test]
fn an_lpush_beside_a_create_takes_effect_or_is_refused() {
    rounds(
        Add::List,
        |c, k| c.lpush(k, &[b"w"], None),
        |c, k, r, _| r.is_err() || c.lrange(k, 0, -1).is_ok_and(|l| l.contains(&b"w".to_vec())),
    );
}

/// As [`an_hset_beside_a_create_takes_effect_or_is_refused`], for a set.
#[test]
fn an_sadd_beside_a_create_takes_effect_or_is_refused() {
    rounds(
        Add::Set,
        |c, k| c.sadd(k, &[b"w"], None),
        |c, k, r, _| r.is_err() || c.sismember(k, b"w") == Ok(true),
    );
}

/// Whether `key` expires within a minute.
fn expires_soon(cache: &HeapCache, key: &[u8]) -> bool {
    matches!(
        cache.expiry(key),
        cache_core::KeyExpiry::At(t) if t < (entry::current_time_secs() + 60).into()
    )
}

/// An EXPIRE beside an ADD that answers `true` set the TTL of what the key
/// holds.
#[test]
fn an_expire_beside_an_add_takes_effect() {
    rounds(
        Add::String,
        |c, k| c.expire(k, Duration::from_secs(5)),
        |c, k, r, _| *r != Ok(true) || expires_soon(c, k),
    );
}

/// As [`an_expire_beside_an_add_takes_effect`], beside a create.
#[test]
fn an_expire_beside_a_create_takes_effect() {
    rounds(
        Add::Hash,
        |c, k| c.expire(k, Duration::from_secs(5)),
        |c, k, r, _| *r != Ok(true) || expires_soon(c, k),
    );
}

/// A DEL beside an ADD that answers `true` removed the SET's value: the key
/// is absent, or holds the ADD's value and the ADD succeeded, as it does
/// when it runs after the DEL.
#[test]
fn a_del_beside_an_add_takes_effect() {
    rounds(
        Add::String,
        |c, k| c.delete(k),
        |c, k, r, add_ok| {
            !*r || match c.get_item(k) {
                None => true,
                Some(v) => add_ok && v == b"add",
            }
        },
    );
}

/// As [`a_del_beside_an_add_takes_effect`], beside a create: the key is
/// absent, or holds the create's hash and the create succeeded.
#[test]
fn a_del_beside_a_create_takes_effect() {
    rounds(
        Add::Hash,
        |c, k| c.delete(k),
        |c, k, r, add_ok| {
            !*r || (c.get_item(k).is_none()
                && (c.hget(k, b"f") == Ok(None)
                    || add_ok && c.hget(k, b"f") == Ok(Some(b"v".to_vec()))))
        },
    );
}
