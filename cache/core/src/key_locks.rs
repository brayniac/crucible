//! Striped mutexes that serialise one kind of write of a key.
//!
//! [`crate::Hashtable::insert_if_absent`] lets two concurrent ADDs of one
//! absent key both report success when a third write of the key runs
//! between them, keeping only one of the two values (see
//! [`crate::Hashtable::insert_pinned`]). A backend that takes
//! [`KeyLocks::lock`] around each ADD runs at most one ADD of a key at a
//! time, so that case cannot arise. Other writes do not take the lock.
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
    // FNV-1a: any fixed hash spreads keys over the stripes.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in key {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    (hash as usize) % STRIPES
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
    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri rejects parking_lot's futex call when a lock is contended"
    )]
    fn one_key_is_locked_by_one_thread_at_a_time() {
        let locks = KeyLocks::new();
        let inside = AtomicUsize::new(0);
        let overlaps = AtomicUsize::new(0);
        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    for _ in 0..10_000 {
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
