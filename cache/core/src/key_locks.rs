//! Striped mutexes that serialise one kind of write of a key.
//!
//! [`crate::Hashtable::insert_if_absent`] lets two concurrent ADDs of one
//! absent key both report success when a third write of the key runs
//! between them, keeping only one of the two values (see
//! [`crate::Hashtable::insert_pinned`]). A backend that takes
//! [`KeyLocks::lock`] around each ADD's call of
//! [`crate::Hashtable::insert_if_absent_pinned`] runs at most one such call
//! for a key at a time, so that case cannot arise. The lock need not cover
//! the rest of the ADD: a check for the key before it is only an early
//! exit, since the insert checks again. Other writes do not take the lock.
//!
//! Every ADD of a key must take the same `KeyLocks` instance: ADDs that lock
//! different instances are not serialised. A backend holds one for its
//! whole hashtable.

use parking_lot::{Mutex, MutexGuard};

/// Number of stripes. Keys whose hashes share the low bits share a stripe;
/// they only wait for each other's ADDs.
const STRIPES: usize = 64;

/// A fixed set of mutexes, one chosen per key by its hash.
pub struct KeyLocks {
    stripes: Box<[Mutex<()>]>,
}

impl KeyLocks {
    /// Create the stripes.
    pub fn new() -> Self {
        Self {
            stripes: (0..STRIPES).map(|_| Mutex::new(())).collect(),
        }
    }

    /// Lock the stripe for `key`. The guard must not be held across a call
    /// that can take another stripe.
    pub fn lock(&self, key: &[u8]) -> MutexGuard<'_, ()> {
        self.stripes[stripe(key)].lock()
    }
}

/// The stripe for `key`.
fn stripe(key: &[u8]) -> usize {
    (key_hash(key) as usize) % STRIPES
}

/// A hash of `key` that is the same on every call and in every cache.
pub(crate) fn key_hash(key: &[u8]) -> u64 {
    // Fixed seeds, so a key maps to the same stripe on every call. ahash
    // reads the key a word or more at a time; a byte-at-a-time hash costs
    // more per byte of key.
    static HASHER: ahash::RandomState = ahash::RandomState::with_seeds(
        0x243f_6a88_85a3_08d3,
        0x1319_8a2e_0370_7344,
        0xa409_3822_299f_31d0,
        0x082e_fa98_ec4e_6c89,
    );
    HASHER.hash_one(key)
}

impl Default for KeyLocks {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Threads that lock one key never hold the lock at the same time.
    ///
    /// Fewer iterations under Miri, which runs this far slower.
    #[test]
    fn one_key_is_locked_by_one_thread_at_a_time() {
        let iterations = if cfg!(miri) { 200 } else { 10_000 };
        let locks = KeyLocks::new();
        let inside = AtomicUsize::new(0);
        let overlaps = AtomicUsize::new(0);
        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    for _ in 0..iterations {
                        let _guard = locks.lock(b"key");
                        if inside.fetch_add(1, Ordering::SeqCst) != 0 {
                            overlaps.fetch_add(1, Ordering::SeqCst);
                        }
                        std::hint::spin_loop();
                        inside.fetch_sub(1, Ordering::SeqCst);
                    }
                });
            }
        });
        assert_eq!(overlaps.into_inner(), 0);
    }

    /// Different keys can be locked at once, as long as they fall in
    /// different stripes.
    #[test]
    fn keys_in_different_stripes_lock_independently() {
        let locks = KeyLocks::new();
        let _a = locks.lock(b"a");
        let other = (0u32..)
            .map(|i| i.to_be_bytes())
            .find(|k| locks.stripes[stripe(k)].try_lock().is_some())
            .expect("some key falls in another stripe");
        assert!(locks.stripes[stripe(&other)].try_lock().is_some());
        assert!(locks.stripes[stripe(b"a")].try_lock().is_none());
    }
}
