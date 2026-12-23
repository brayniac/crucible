//! Striped mutexes that serialise one kind of write of a key.
//!
//! [`crate::Hashtable::insert_if_absent`] lets two concurrent ADDs of one
//! absent key both report success when a third write of the key runs
//! between them, keeping only one of the two values (see
//! [`crate::Hashtable::insert_pinned`]). A backend that takes
//! [`KeyLocks::lock`] around each ADD runs at most one ADD of a key at a
//! time, so that case cannot arise. Other writes do not take the lock.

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
        // FNV-1a: any fixed hash spreads keys over the stripes.
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for &b in key {
            hash ^= u64::from(b);
            hash = hash.wrapping_mul(0x0100_0000_01b3);
        }
        self.stripes[(hash as usize) % STRIPES].lock()
    }
}

impl Default for KeyLocks {
    fn default() -> Self {
        Self::new()
    }
}
