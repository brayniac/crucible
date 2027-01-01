//! Memcached-style slab allocator cache with slab-level eviction.
//!
//! This crate provides a high-performance cache using a traditional slab
//! allocator design with slab-level eviction strategies (LRA, LRC, or random).
//!
//! # Architecture
//!
//! ```text
//! +-------------------------------------------+
//! |              SlabCache                    |
//! |                                           |
//! |  +-------------------------------------+  |
//! |  | MultiChoiceHashtable                     |  |
//! |  | - Key -> (Location, Frequency)      |  |
//! |  +-------------------------------------+  |
//! |        |                                  |
//! |        v                                  |
//! |  +-------------------------------------+  |
//! |  | SlabAllocator                       |  |
//! |  | +--------------------------------+  |  |
//! |  | | SlabClass 0 (64B slots)        |  |  |
//! |  | | - Free list (lock-free)        |  |  |
//! |  | | - Slab timestamps (LRA/LRC)    |  |  |
//! |  | +--------------------------------+  |  |
//! |  | | SlabClass 1 (80B slots)        |  |  |
//! |  | +--------------------------------+  |  |
//! |  | | ...                            |  |  |
//! |  | +--------------------------------+  |  |
//! |  | | SlabClass 42 (1MB slots)       |  |  |
//! |  | +--------------------------------+  |  |
//! |  +-------------------------------------+  |
//! +-------------------------------------------+
//! ```
//!
//! # Advantages
//!
//! - O(1) allocation/deallocation (pop/push from free list)
//! - Slab-level eviction (LRA, LRC, random)
//! - Compact 12-byte item headers
//! - No merge/compaction overhead
//! - Better for high-churn workloads
//!
//! # Trade-offs
//!
//! - Internal fragmentation (items smaller than slot waste space)
//! - Slab class imbalance possible
//! - More complex per-class management
//!
//! # Example
//!
//! ```ignore
//! use slab_cache::{SlabCache, SlabCacheBuilder};
//! use std::time::Duration;
//!
//! let cache = SlabCacheBuilder::new()
//!     .heap_size(64 * 1024 * 1024)   // 64MB total
//!     .slab_size(1024 * 1024)         // 1MB slabs
//!     .build()?;
//!
//! // Store an item
//! cache.set(b"key", b"value", Duration::from_secs(3600))?;
//!
//! // Retrieve an item
//! if let Some(value) = cache.get(b"key") {
//!     println!("Value: {:?}", value);
//! }
//! ```

#![warn(missing_docs)]
#![warn(clippy::all)]

mod allocator;
mod class;
mod config;
mod item;
mod location;
mod reservation;
mod sync;
mod verifier;

use std::cell::Cell;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use cache_core::{
    Cache, CacheError, CacheResult, DiskLayer, DiskLayerBuilder, Hashtable, ItemGuard, Layer,
    MultiChoiceHashtable, OwnedGuard, ValueRef,
};

pub use cache_core::HugepageSize;
pub use cache_core::SyncMode;
pub use config::{EvictionStrategy, HEADER_SIZE, SlabCacheConfig, SlabClasses};
pub use item::{MAX_KEY_LEN, MAX_VALUE_LEN};
pub use reservation::SlabReservation;

use allocator::SlabAllocator;
use location::SlabLocation;
use verifier::SlabTieredVerifier;

/// How many times a read looks a key up when `pin_item` fails because the
/// slot was freed or rewritten or its slab is draining. After that the read
/// misses, even if the key is present.
const PIN_ATTEMPTS: usize = 4;

/// The item a hashtable entry named when the entry was replaced or removed.
///
/// A RAM item is pinned before its entry changes. Once the entry is gone,
/// nothing else holds the item's location, so without the pin its slab
/// could be evicted and its id given to a new slab before the item is
/// retired, and the retire would free a slot in the new slab.
enum Superseded<'a> {
    /// A RAM item, retired with `retire_held_item` while the pin is held.
    Ram(SlabLocation, allocator::ItemPin<'a>),
    /// An item in the disk tier.
    Disk(cache_core::Location),
    /// An item that is not retired here, because it could not be pinned
    /// without waiting:
    /// - Its slab is draining or locked for eviction. Eviction counts it out
    ///   when its hashtable remove finds the entry gone; if the drain is
    ///   aborted, that happens when the slab is next evicted.
    /// - The slot no longer holds this key's live item. Whoever freed or
    ///   rewrote the slot retired the item, and the entry has changed, so
    ///   the hashtable's exchange fails and the entry is read again.
    Unpinned,
}

/// What a read-modify-write read, for [`SlabCache::replace_at`] to check
/// that the key's entry still names it.
enum ReadItem {
    /// A RAM item, and a copy of its value.
    Ram(Vec<u8>),
    /// An item in the disk tier. Its location carries the segment's 6-bit
    /// incarnation, so it can name a newer item of the key only after the
    /// segment has been reused 64 times between the read and the swap; that
    /// is not checked.
    Disk,
}

/// Memcached-style slab allocator cache.
///
/// Uses a traditional slab allocator with slab-level eviction.
///
/// Optionally supports a disk tier for extended capacity. When enabled,
/// items evicted from RAM are demoted to disk storage instead of being
/// discarded.
///
/// Only `get_item`, `get`, `increment`, `decrement`, `append` and `prepend`
/// return a value from the disk tier. `with_item`,
/// `get_value_ref`, `contains_key`, `ttl` and `frequency` look in RAM only, so
/// an item that is only on disk reads as a miss. The crucible server refuses
/// `backend = "slab"` with an enabled disk tier for that reason.
pub struct SlabCache {
    /// The hashtable for key lookups.
    hashtable: Arc<MultiChoiceHashtable>,
    /// The slab allocator.
    allocator: SlabAllocator,
    /// Default TTL for items.
    default_ttl: Duration,
    /// Enable ghost entries.
    #[allow(dead_code)]
    enable_ghosts: bool,
    /// Optional disk tier for extended capacity.
    disk_layer: Option<DiskLayer>,
    /// Pool ID for RAM storage (default 0).
    ram_pool_id: u8,
    /// Pool ID for disk storage (default 2).
    disk_pool_id: u8,
    /// Frequency threshold for promoting items from disk to RAM.
    promotion_threshold: u8,
    /// Taken by each ADD, so two ADDs of one key never both store.
    add_locks: cache_core::KeyLocks,
    /// How a read-modify-write whose own write evicted the item it read
    /// meets a DELETE or a flush before its publish; see
    /// [`Self::replace_at`].
    fallbacks: cache_core::OwnEvictionFallbacks,
    /// Keys the hash that makes an item's CAS token; see
    /// [`Self::cas_token`].
    cas_hasher: ahash::RandomState,
}

impl SlabCache {
    /// Create a new builder for SlabCache.
    pub fn builder() -> SlabCacheBuilder {
        SlabCacheBuilder::new()
    }

    /// Reset the cache to its freshly built state: an empty hashtable and
    /// every slab back in the free pool.
    ///
    /// # Preconditions
    ///
    /// Only valid when no other operation is in flight on this cache: the
    /// allocator reset frees slabs without waiting for readers. Under
    /// traffic, use `Cache::flush`.
    pub fn reset(&self) {
        self.hashtable.clear();
        self.allocator.reset_all();
    }

    /// Pin the item at `location`, which a hashtable entry for `key` names,
    /// before the entry is replaced or removed. Never waits.
    fn pin_superseded(&self, key: &[u8], location: cache_core::Location) -> Superseded<'_> {
        self.pin_superseded_inner(Some(key), location)
    }

    /// `pin_superseded` for an entry whose key is not known: the item is
    /// pinned if its slot holds a live item, whatever its key.
    fn pin_superseded_slot(&self, location: cache_core::Location) -> Superseded<'_> {
        self.pin_superseded_inner(None, location)
    }

    /// `pin_superseded_slot` for another key's entry that an insert evicts
    /// from a full hashtable. `None` when the slot holds no live item, so
    /// the insert leaves the entry and chooses again: the slot can be reused
    /// for an item whose entry is about to name the same location.
    fn pin_evicted_slot(&self, location: cache_core::Location) -> Option<Superseded<'_>> {
        match self.pin_superseded_slot(location) {
            Superseded::Unpinned => None,
            pinned => Some(pinned),
        }
    }

    fn pin_superseded_inner(
        &self,
        key: Option<&[u8]>,
        location: cache_core::Location,
    ) -> Superseded<'_> {
        let pool_id = SlabLocation::pool_id_from_location(location);
        if pool_id == self.ram_pool_id {
            let slab_loc = SlabLocation::from_location(location);
            let pin = match key {
                Some(key) => self.allocator.pin_item(slab_loc, key),
                None => self
                    .allocator
                    .pin_slot(slab_loc)
                    .filter(|pin| !pin.header().is_deleted()),
            };
            match pin {
                Some(pin) => Superseded::Ram(slab_loc, pin),
                None => Superseded::Unpinned,
            }
        } else if pool_id == self.disk_pool_id {
            Superseded::Disk(location)
        } else {
            debug_assert!(false, "location in unknown pool {pool_id}");
            Superseded::Unpinned
        }
    }

    /// Retire an item whose hashtable entry has been replaced or removed.
    fn retire_superseded(&self, superseded: Superseded<'_>) {
        match superseded {
            Superseded::Ram(slab_loc, pin) => {
                // The pin's slab reference keeps the slab in this class; its
                // slot pin defers the free-list push until `pin` drops.
                self.allocator.retire_held_item(slab_loc);
                drop(pin);
            }
            Superseded::Disk(location) => {
                if let Some(ref disk_layer) = self.disk_layer {
                    disk_layer.mark_deleted(cache_core::ItemLocation::from_location(location));
                }
            }
            Superseded::Unpinned => {}
        }
    }

    /// Create a tiered verifier that can verify keys in both RAM and disk.
    fn tiered_verifier(&self) -> SlabTieredVerifier<'_> {
        if let Some(ref disk_layer) = self.disk_layer {
            SlabTieredVerifier::with_disk(
                &self.allocator,
                self.ram_pool_id,
                disk_layer.pool(),
                self.disk_pool_id,
            )
        } else {
            SlabTieredVerifier::new(&self.allocator, self.ram_pool_id)
        }
    }

    /// The verifier for writes: [`Self::tiered_verifier`] waiting out the
    /// drain of an entry's slab; see
    /// [`SlabTieredVerifier::waiting_out_drains`].
    fn write_verifier(&self) -> SlabTieredVerifier<'_> {
        self.tiered_verifier().waiting_out_drains()
    }

    /// Read an item from the disk tier.
    ///
    /// Returns the value if found and not expired.
    fn get_from_disk(&self, key: &[u8], location: cache_core::Location) -> Option<Vec<u8>> {
        let disk_layer = self.disk_layer.as_ref()?;
        let item_loc = cache_core::ItemLocation::from_location(location);

        let guard = disk_layer.get_item(item_loc, key)?;
        Some(guard.value().to_vec())
    }

    /// Promote an item from disk to RAM.
    ///
    /// Writes the item to RAM storage and updates the hashtable to point
    /// to the new RAM location.
    fn promote_to_ram(
        &self,
        key: &[u8],
        value: &[u8],
        ttl: Duration,
        old_location: cache_core::Location,
    ) -> bool {
        // Calculate item size
        let item_size = HEADER_SIZE + key.len() + value.len();

        // Select class
        let class_id = match self.allocator.select_class(item_size) {
            Some(id) => id,
            None => return false,
        };

        // Allocate slot (may evict other items). This acquires a write ref on the slab.
        let (slab_id, slot_index) = match self.allocator.allocate_with_eviction_and_demoter(
            class_id,
            &*self.hashtable,
            self.disk_demoter(),
        ) {
            Some(ids) => ids,
            None => return false,
        };

        // Write item
        unsafe {
            self.allocator
                .write_item(class_id, slab_id, slot_index, key, value, ttl);
        }

        // Update hashtable with new RAM location
        let new_location =
            SlabLocation::with_pool(self.ram_pool_id, class_id, slab_id, slot_index).to_location();

        if self
            .hashtable
            .cas_location(key, old_location, new_location, true)
        {
            // Release write ref - write is complete and item is visible in hashtable
            self.allocator.release_write_ref(class_id, slab_id);

            // Mark old disk location as deleted
            if let Some(ref disk_layer) = self.disk_layer {
                disk_layer.mark_deleted(cache_core::ItemLocation::from_location(old_location));
            }
            true
        } else {
            // The write ref keeps the slab in this class while the slot is freed.
            self.allocator.retire_held_item(SlabLocation::with_pool(
                self.ram_pool_id,
                class_id,
                slab_id,
                slot_index,
            ));
            self.allocator.release_write_ref(class_id, slab_id);
            false
        }
    }

    /// Demote an item to the disk tier.
    ///
    /// Writes the item to disk storage and updates the hashtable.
    /// Returns true if demotion succeeded.
    #[allow(dead_code)]
    /// A demoter for the slab-eviction path, or a no-op when there is no disk
    /// tier.
    ///
    /// Returns `true` when the item has been written to disk and the hashtable
    /// entry repointed at it, which tells `evict_slab_with_demoter` not to
    /// remove that entry.
    ///
    /// An already-expired item (`remaining_ttl == None`) is deliberately NOT
    /// demoted: writing a dead entry to disk costs an I/O and a slot to store
    /// something no read can ever return.
    fn disk_demoter(&self) -> impl FnMut(&crate::class::EvictedItem<'_>) -> bool + '_ {
        move |item| {
            if self.disk_layer.is_none() {
                return false;
            }
            let Some(ttl) = item.remaining_ttl else {
                return false;
            };
            let location = SlabLocation::with_pool(
                self.ram_pool_id,
                item.class_id,
                item.slab_id,
                item.slot_index,
            )
            .to_location();
            // An item the hashtable no longer names (overwritten, or
            // unlinked by a flush) is not worth a disk write.
            if self
                .hashtable
                .get_item_frequency(item.key, location)
                .is_none()
            {
                return false;
            }
            self.demote_to_disk(item.key, item.value, ttl, location)
        }
    }

    fn demote_to_disk(
        &self,
        key: &[u8],
        value: &[u8],
        ttl: Duration,
        old_location: cache_core::Location,
    ) -> bool {
        let disk_layer = match self.disk_layer.as_ref() {
            Some(layer) => layer,
            None => return false,
        };

        // Write to disk layer
        let disk_loc = match disk_layer.write_item(key, value, &[], ttl) {
            Ok(loc) => loc,
            Err(_) => return false,
        };

        // Update hashtable with disk location
        if self
            .hashtable
            .cas_location(key, old_location, disk_loc.to_location(), true)
        {
            true
        } else {
            // CAS failed, mark disk item as deleted
            disk_layer.mark_deleted(disk_loc);
            false
        }
    }

    /// Store an item only if the key doesn't exist (ADD semantics).
    pub fn add_item(&self, key: &[u8], value: &[u8], ttl: Duration) -> CacheResult<()> {
        // Validate key length
        if key.len() > 255 {
            return Err(CacheError::KeyTooLong);
        }
        if value.len() > MAX_VALUE_LEN {
            return Err(CacheError::ValueTooLong);
        }

        // Check if key already exists
        let verifier = self.write_verifier();
        if self.hashtable.contains(key, &verifier) {
            return Err(CacheError::KeyExists);
        }

        // Calculate item size
        let item_size = HEADER_SIZE + key.len() + value.len();

        // Select class
        let class_id = self
            .allocator
            .select_class(item_size)
            .ok_or(CacheError::ValueTooLong)?;

        // Allocate slot (may evict). This acquires a write ref on the slab.
        let (slab_id, slot_index) = self
            .allocator
            .allocate_with_eviction_and_demoter(class_id, &*self.hashtable, self.disk_demoter())
            .ok_or(CacheError::OutOfMemory)?;

        // Write item
        unsafe {
            self.allocator
                .write_item(class_id, slab_id, slot_index, key, value, ttl);
        }

        self.index_if_absent(key, SlabLocation::new(class_id, slab_id, slot_index))
    }

    /// Index the written item at `slab_loc` unless `key` is present,
    /// evicting another key's entry if the candidate buckets are full, and
    /// release its write ref. Retires the item if it is not indexed.
    fn index_if_absent(&self, key: &[u8], slab_loc: SlabLocation) -> CacheResult<()> {
        let (class_id, slab_id, slot_index) = slab_loc.unpack();
        let location = slab_loc.to_location();
        let verifier = self.write_verifier();

        // Held until the ADD has settled; see `KeyLocks`. Taken only here,
        // so that an ADD of a present key, and the allocation and eviction
        // before this call, run without it: the insert checks for the key
        // again.
        let _add = self.add_locks.lock(key);

        let (result, displaced) =
            self.hashtable
                .insert_if_absent_pinned(key, location, &verifier, |evicted| {
                    self.pin_evicted_slot(evicted)
                });
        // Every entry the ADD unlinked to make room in a full hashtable.
        let own_taken = displaced.own_taken();
        for (_, superseded) in displaced {
            self.retire_superseded(superseded);
        }
        match result {
            Ok(()) => {
                // Release write ref - write is complete and item is visible in hashtable
                self.allocator.release_write_ref(class_id, slab_id);
                Ok(())
            }
            Err(e) => {
                // The write ref keeps the slab in this class while the slot
                // is freed. A write that unlinked the ADD's published entry
                // frees the slot itself.
                if !own_taken {
                    self.allocator
                        .retire_held_item(SlabLocation::new(class_id, slab_id, slot_index));
                }
                self.allocator.release_write_ref(class_id, slab_id);
                Err(e)
            }
        }
    }

    /// Update an existing item only (REPLACE semantics).
    ///
    /// On a full cache the write of the new item makes space first, and
    /// that eviction can take the slab that holds the key's item. The key is
    /// then stored as an ADD, and a DELETE or a flush meanwhile still wins;
    /// see `cache_core::OwnEvictionFallbacks`.
    pub fn replace_item(&self, key: &[u8], value: &[u8], ttl: Duration) -> CacheResult<()> {
        // Validate key length
        if key.len() > 255 {
            return Err(CacheError::KeyTooLong);
        }
        if value.len() > MAX_VALUE_LEN {
            return Err(CacheError::ValueTooLong);
        }

        // Before the lookup: a flush that has not ended by now may clear the
        // key after the write's own eviction unlinks it.
        let flushes_seen = self.fallbacks.flushes_finished();

        // Check if key exists
        let verifier = self.write_verifier();
        if !self.hashtable.contains(key, &verifier) {
            return Err(CacheError::KeyNotFound);
        }

        // The fallback's window, opened before the write's own eviction
        // drains the slab that the key's entry names then, as in
        // `replace_at`. Once open it stays open, over any later drain of
        // the write.
        //
        // A REPLACE read no value, so unlike `replace_at` it does not tell
        // the item it found from a newer item of the key: what it takes is
        // the key's *current* entry, whichever item that names. The eviction
        // unlinks an item's entry only if the entry still names that slot,
        // and a slab being drained has none of its slots reused, so an
        // unlink that succeeds took the entry the key had at that instant.
        // REPLACE overwrites whatever value the key has, so storing the new
        // item as an ADD after that unlink is the REPLACE run just before it;
        // a write that created the key again since keeps its value, as it
        // ran after the REPLACE.
        let window: Cell<Option<cache_core::OwnEvictionPending<'_>>> = Cell::new(None);
        let open = Cell::new(false);
        let before_drain = |class_id, slab_id| {
            if open.get() {
                return;
            }
            #[cfg(test)]
            own_eviction_hook::fire(own_eviction_hook::Point::BeforeLookup, self);
            // Waits out another thread's drain of the key's slab. Without
            // the wait the lookup misses the entry while that drain runs; if
            // the drain is then abandoned and this write's drain of the same
            // slab starts, the key is evicted with no window open, and the
            // REPLACE answers that it is absent.
            //
            // The wait cannot deadlock. This write's drain of `slab_id` has
            // not begun, and it holds no slab `Draining` or `Locked` (its
            // earlier drains have ended) and no slab reference (the
            // `contains` above dropped its pin, and the write ref comes with
            // the allocation after the eviction). The lookup waits only
            // while a slab is `Draining`, and a slab is `Draining` only while
            // another thread's drain waits for its references: that thread
            // then locks the slab or abandons the drain within `DRAIN_WAIT`
            // (about 20 us) by its own clock, whatever other threads hold.
            // A `Locked` slab is not waited on.
            let names_slab = self
                .hashtable
                .lookup(key, &self.write_verifier())
                .is_some_and(|(location, _)| {
                    SlabLocation::pool_id_from_location(location) == self.ram_pool_id && {
                        let (class, slab, _) = SlabLocation::from_location(location).unpack();
                        (class, slab) == (class_id, slab_id)
                    }
                });
            #[cfg(test)]
            own_eviction_hook::fire(own_eviction_hook::Point::LookedUp, self);
            if names_slab {
                window.set(Some(self.fallbacks.enter(key, flushes_seen)));
                open.set(true);
            }
        };
        // Whether that eviction unlinked the key's entry.
        let mut evicted_own = false;
        let mut disk_demoter = self.disk_demoter();
        let demote = |item: &crate::class::EvictedItem<'_>| {
            #[cfg(test)]
            own_eviction_hook::fire(own_eviction_hook::Point::Evicting, self);
            if disk_demoter(item) {
                return true;
            }
            if open.get() && item.key == key {
                let location =
                    SlabLocation::new(item.class_id, item.slab_id, item.slot_index).to_location();
                // Removed here, so that a `true` tells this eviction apart
                // from a DELETE by another client.
                evicted_own |= self.hashtable.remove(key, location);
                return true;
            }
            false
        };
        let slab_loc = self.write_new_item_observed(key, value, ttl, before_drain, demote)?;
        let (class_id, slab_id, _) = slab_loc.unpack();

        if let Some(pending) = window.take().filter(|_| evicted_own) {
            return match self.publish_after_own_eviction(key, slab_loc, pending)? {
                true => Ok(()),
                // A DELETE or a flush in the window: the REPLACE answers as
                // one that ran after it.
                false => Err(CacheError::KeyNotFound),
            };
        }

        // Update in hashtable using update_if_present
        let location = slab_loc.to_location();
        let verifier = self.write_verifier();

        match self.hashtable.update_if_present_pinned(
            key,
            location,
            &verifier,
            |old| self.pin_superseded(key, old),
            |evicted| self.pin_evicted_slot(evicted),
        ) {
            Ok(displaced) => {
                // Release write ref - write is complete and item is visible in hashtable
                self.allocator.release_write_ref(class_id, slab_id);

                for (_, superseded) in displaced {
                    self.retire_superseded(superseded);
                }
                Ok(())
            }
            Err(e) => {
                // The write ref keeps the slab in this class while the slot is freed.
                self.allocator.retire_held_item(slab_loc);
                self.allocator.release_write_ref(class_id, slab_id);
                Err(e)
            }
        }
    }

    /// Publish the new item at `slab_loc` as an ADD, after the command's
    /// own write evicted the key's entry with `pending`'s window open, and
    /// release the item's write ref. `Ok(false)` if a DELETE or a flush ran
    /// in the window: the entry is then taken out again, and the command
    /// answers as one that lost to that removal. `Ok(true)` if the item was
    /// stored, or if another write created the key since the eviction: that
    /// write ran after the command, and keeps its value.
    fn publish_after_own_eviction(
        &self,
        key: &[u8],
        slab_loc: SlabLocation,
        pending: cache_core::OwnEvictionPending<'_>,
    ) -> CacheResult<bool> {
        let (class_id, slab_id, _) = slab_loc.unpack();
        #[cfg(test)]
        own_eviction_hook::fire(own_eviction_hook::Point::Evicted, self);
        // Keeps the new item's slot from being reused, and its slab from
        // being evicted, until the entry is known to stay: the location then
        // names this item and no other, so taking its entry out below cannot
        // remove a later write of the key. The write ref makes any drain of
        // the slab end without evicting it.
        let Some(pin) = self.allocator.pin_slot_after_drain(slab_loc) else {
            debug_assert!(false, "a slab was evicted under a write ref");
            self.allocator.retire_held_item(slab_loc);
            self.allocator.release_write_ref(class_id, slab_id);
            return Ok(false);
        };
        // Without this, the update would fail as if the key had been
        // deleted.
        match self.index_if_absent(key, slab_loc) {
            Ok(()) => {}
            Err(CacheError::KeyExists) => return Ok(true),
            Err(e) => return Err(e),
        }
        #[cfg(test)]
        own_eviction_hook::fire(own_eviction_hook::Point::Published, self);
        // From the start of the eviction to the ADD, a DELETE or a flush
        // could find nothing to remove, or remove a SET made meanwhile. It
        // wins: take the entry out again, unless another write has.
        // `pending` counts the window's end when dropped, after this.
        if pending.removed_meanwhile() {
            if self.hashtable.remove(key, slab_loc.to_location()) {
                self.retire_superseded(Superseded::Ram(slab_loc, pin));
            }
            return Ok(false);
        }
        Ok(true)
    }

    /// Allocate a slot for `key` (which can evict) and write the item into
    /// it. The caller holds the slab's write ref, and indexes the item or
    /// retires it.
    fn write_new_item(&self, key: &[u8], value: &[u8], ttl: Duration) -> CacheResult<SlabLocation> {
        self.write_new_item_observed(key, value, ttl, |_, _| {}, self.disk_demoter())
    }

    /// `write_new_item`, calling `before_drain` with the class and id of
    /// each slab an eviction is about to drain, and offering each item it
    /// takes to `demote` (see [`SlabAllocator::evict_slab_with_demoter`]).
    fn write_new_item_observed(
        &self,
        key: &[u8],
        value: &[u8],
        ttl: Duration,
        before_drain: impl FnMut(u8, u32),
        demote: impl FnMut(&crate::class::EvictedItem<'_>) -> bool,
    ) -> CacheResult<SlabLocation> {
        // Validate key length
        if key.len() > 255 {
            return Err(CacheError::KeyTooLong);
        }
        if value.len() > MAX_VALUE_LEN {
            return Err(CacheError::ValueTooLong);
        }

        // Calculate item size
        let item_size = HEADER_SIZE + key.len() + value.len();

        // Select class
        let class_id = self
            .allocator
            .select_class(item_size)
            .ok_or(CacheError::ValueTooLong)?;

        // Allocate slot (may evict). This acquires a write ref on the slab.
        let (slab_id, slot_index) = self
            .allocator
            .allocate_with_eviction_observed(class_id, &*self.hashtable, before_drain, demote)
            .ok_or(CacheError::OutOfMemory)?;

        // Write item
        unsafe {
            self.allocator
                .write_item(class_id, slab_id, slot_index, key, value, ttl);
        }

        Ok(SlabLocation::new(class_id, slab_id, slot_index))
    }

    /// Store an item in the cache.
    pub fn set_item(&self, key: &[u8], value: &[u8], ttl: Duration) -> CacheResult<()> {
        let (class_id, slab_id, slot_index) = self.write_new_item(key, value, ttl)?.unpack();

        // Insert into hashtable
        let location = SlabLocation::new(class_id, slab_id, slot_index).to_location();
        let verifier = self.write_verifier();

        match self.hashtable.insert_pinned(
            key,
            location,
            &verifier,
            |old| self.pin_superseded(key, old),
            |evicted| self.pin_evicted_slot(evicted),
        ) {
            Ok(displaced) => {
                // Release write ref - write is complete and item is visible in hashtable
                self.allocator.release_write_ref(class_id, slab_id);

                for (_, superseded) in displaced {
                    self.retire_superseded(superseded);
                }
            }
            Err(e) => {
                // The write ref keeps the slab in this class while the slot is freed.
                self.allocator
                    .retire_held_item(SlabLocation::new(class_id, slab_id, slot_index));
                self.allocator.release_write_ref(class_id, slab_id);
                return Err(e);
            }
        }

        Ok(())
    }

    /// Read `key`'s item for a read-modify-write: the location its entry
    /// names, `f` applied to its value, and what [`Self::replace_at`] needs
    /// to tell whether the entry still names that item. `None` if the key is
    /// absent or its item has expired.
    ///
    /// The item is pinned only while `f` runs. Holding the pin while the
    /// new item is allocated would stop an eviction that allocation starts
    /// from draining the old item's slab.
    ///
    /// The lookup waits out a drain of the entry's slab (see
    /// [`Self::write_verifier`]), but a drain can begin, or another write
    /// free the slot, between the lookup and the pin. The lookup then runs
    /// again. An entry that still names the same unpinnable item after
    /// `PIN_ATTEMPTS` lookups is treated as absent, as `get_item` does; the
    /// ADD that follows waits out the drain too, and refuses if the key
    /// is still there.
    fn read_for_update<R>(
        &self,
        key: &[u8],
        f: impl FnOnce(&[u8]) -> R,
    ) -> Option<(cache_core::Location, R, ReadItem)> {
        let verifier = self.write_verifier();
        let mut f = Some(f);
        let mut last = None;
        let mut attempts = 0;
        loop {
            let Some((location, _freq)) = self.hashtable.lookup(key, &verifier) else {
                self.cleanup_expired(key);
                return None;
            };
            let pool_id = SlabLocation::pool_id_from_location(location);
            if pool_id == self.ram_pool_id {
                let slab_loc = SlabLocation::from_location(location);
                if let Some(pin) = self.allocator.pin_item(slab_loc, key) {
                    // Counts as a read for eviction, as `get_item` does.
                    self.allocator.touch_slab(slab_loc);
                    // SAFETY: the pin holds a live item.
                    let value = unsafe { pin.header().value() };
                    let result = (f.take().expect("read once"))(value);
                    return Some((location, result, ReadItem::Ram(value.to_vec())));
                }
            } else if pool_id == self.disk_pool_id {
                if let Some(value) = self.get_from_disk(key, location) {
                    let result = (f.take().expect("read once"))(&value);
                    return Some((location, result, ReadItem::Disk));
                }
                // Expired or unreadable on disk, and still indexed: ADD would
                // find the entry and refuse. Remove it, matched on its exact
                // location so a concurrent write is not lost, and the key is
                // absent; if the entry changed meanwhile, look again.
                if self.hashtable.remove(key, location) {
                    self.retire_superseded(Superseded::Disk(location));
                    return None;
                }
                continue;
            } else {
                return None;
            }
            if last == Some(location) {
                attempts += 1;
                if attempts >= PIN_ATTEMPTS {
                    return None;
                }
            } else {
                last = Some(location);
                attempts = 1;
            }
        }
    }

    /// Store `value` for `key` only if the key's entry still names
    /// `expected` and the item there is the one `read` describes (see
    /// [`Self::read_for_update`]). Returns `Ok(false)`, storing nothing, if
    /// another write replaced or removed that entry first.
    ///
    /// A slab location names a slot, not a version of the item in it: once
    /// the item read is retired, its slot can be reused for a newer item of
    /// the same key, and a compare-and-swap on the location alone would not
    /// tell them apart. So the new item is written first, then the item at
    /// `expected` is pinned again and its value compared with the value
    /// read, and the swap is made under that pin, which keeps the slot from
    /// being reused until the swap is done.
    ///
    /// Comparing the value is enough for a read-modify-write. If the slot
    /// now holds a newer item of the key with the same value, the result
    /// computed from it is the same, so storing it is the same as running
    /// the update after that newer write. The old item's TTL does not enter
    /// into it: the new item's TTL comes from the command, not from the old
    /// item.
    ///
    /// `flushes_seen` is [`cache_core::OwnEvictionFallbacks::flushes_finished`],
    /// loaded before the read.
    fn replace_at(
        &self,
        key: &[u8],
        expected: cache_core::Location,
        read: ReadItem,
        value: &[u8],
        ttl: Duration,
        flushes_seen: u64,
    ) -> CacheResult<bool> {
        let in_ram = matches!(read, ReadItem::Ram(_));
        let (old_class, old_slab, old_slot) = SlabLocation::from_location(expected).unpack();
        // The fallback's window (see `cache_core::OwnEvictionFallbacks`),
        // opened before the allocation's own eviction drains the slab of the
        // item read. A DELETE that finds the key's entry while the slab is
        // locked answers that the key is absent, long before the eviction
        // gets to the item if the slab has many.
        let mut window = None;
        let before_drain = |class_id, slab_id| {
            if in_ram && window.is_none() && (class_id, slab_id) == (old_class, old_slab) {
                window = Some(self.fallbacks.enter(key, flushes_seen));
            }
        };
        // Whether that eviction took the item read.
        let mut evicted_read = false;
        let mut disk_demoter = self.disk_demoter();
        let demote = |item: &crate::class::EvictedItem<'_>| {
            #[cfg(test)]
            own_eviction_hook::fire(own_eviction_hook::Point::Evicting, self);
            if disk_demoter(item) {
                return true;
            }
            if let ReadItem::Ram(old_value) = &read
                && item.key == key
                && (old_class, old_slab, old_slot) == (item.class_id, item.slab_id, item.slot_index)
                && item.value == old_value.as_slice()
            {
                // Removed here, so that a `true` tells this eviction apart
                // from a DELETE by another client.
                evicted_read |= self.hashtable.remove(key, expected);
                return true;
            }
            false
        };
        let slab_loc = self.write_new_item_observed(key, value, ttl, before_drain, demote)?;
        let (class_id, slab_id, _) = slab_loc.unpack();
        let location = slab_loc.to_location();

        if let Some(pending) = window.filter(|_| evicted_read) {
            // Making room for the new item evicted the item read, and the
            // eviction freed it. A `false` makes the caller's retry find the
            // key absent.
            return self.publish_after_own_eviction(key, slab_loc, pending);
        }

        let superseded = match read {
            ReadItem::Ram(old_value) => {
                let old = SlabLocation::from_location(expected);
                self.allocator
                    .pin_item(old, key)
                    // SAFETY: the pin holds a live item.
                    .filter(|pin| unsafe { pin.header().value() } == old_value.as_slice())
                    .map(|pin| Superseded::Ram(old, pin))
            }
            ReadItem::Disk => Some(Superseded::Disk(expected)),
        };

        let Some(superseded) =
            superseded.filter(|_| self.hashtable.cas_location(key, expected, location, true))
        else {
            // The write ref keeps the slab in this class while the slot is freed.
            self.allocator.retire_held_item(slab_loc);
            self.allocator.release_write_ref(class_id, slab_id);
            return Ok(false);
        };
        // The entry was replaced in place; settle removes any duplicate a
        // concurrent write of the key published meanwhile. The write ref is
        // held until then, because settling can publish the entry again.
        let verifier = self.write_verifier();
        let displaced = self.hashtable.settle_pinned(
            key,
            location,
            &verifier,
            |old| self.pin_superseded(key, old),
            |evicted| self.pin_evicted_slot(evicted),
        );
        self.allocator.release_write_ref(class_id, slab_id);
        self.retire_superseded(superseded);
        for (_, superseded) in displaced {
            self.retire_superseded(superseded);
        }
        Ok(true)
    }

    /// Apply `update` to `key`'s value and store the result, retrying when
    /// another write changes the key in between, so no write is lost.
    ///
    /// `update` gets the current value, or `None` if the key is absent, and
    /// returns the new value and what to return to the caller. An absent
    /// key is created with ADD; if `update` refuses an absent key, it
    /// returns the error.
    fn read_modify_write<R>(
        &self,
        key: &[u8],
        ttl: Duration,
        mut update: impl FnMut(Option<&[u8]>) -> CacheResult<(Vec<u8>, R)>,
    ) -> CacheResult<R> {
        loop {
            // Before the read: a flush that has not ended by now may clear
            // the key after the write's own eviction unlinks it.
            let flushes_seen = self.fallbacks.flushes_finished();
            match self.read_for_update(key, |value| update(Some(value))) {
                Some((location, result, read)) => {
                    let (value, out) = result?;
                    if self.replace_at(key, location, read, &value, ttl, flushes_seen)? {
                        return Ok(out);
                    }
                }
                None => {
                    let (value, out) = update(None)?;
                    match self.add_item(key, &value, ttl) {
                        Ok(()) => return Ok(out),
                        Err(CacheError::KeyExists) => {}
                        Err(e) => return Err(e),
                    }
                }
            }
        }
    }

    /// Retrieve an item's value from the cache.
    pub fn get_item(&self, key: &[u8]) -> Option<Vec<u8>> {
        let verifier = self.tiered_verifier();

        for _ in 0..PIN_ATTEMPTS {
            let Some((location, freq)) = self.hashtable.lookup(key, &verifier) else {
                break;
            };
            // Check which pool the item is in
            let pool_id = SlabLocation::pool_id_from_location(location);

            if pool_id == self.ram_pool_id {
                let slab_loc = SlabLocation::from_location(location);
                let Some(pin) = self.allocator.pin_item(slab_loc, key) else {
                    continue;
                };
                self.allocator.touch_slab(slab_loc);
                // SAFETY: the pin holds a live item.
                return Some(unsafe { pin.header().value() }.to_vec());
            } else if pool_id == self.disk_pool_id {
                // Item is on disk
                let value = self.get_from_disk(key, location)?;

                // Promote on the item's `promotion_threshold`-th read.
                // `freq` counts the reads before this one (a write is not
                // a read), so this read makes `freq + 1`.
                if freq.saturating_add(1) >= self.promotion_threshold {
                    // Get TTL from disk item
                    let ttl = self
                        .disk_layer
                        .as_ref()
                        .and_then(|l| {
                            use cache_core::Layer;
                            l.item_ttl(cache_core::ItemLocation::from_location(location))
                        })
                        .unwrap_or(self.default_ttl);

                    let _ = self.promote_to_ram(key, &value, ttl, location);
                }

                return Some(value);
            }
            break;
        }

        // Lookup failed - try to clean up expired item if present
        self.cleanup_expired(key);

        None
    }

    /// Clean up an expired item if present.
    ///
    /// This is called after a failed lookup to lazily remove expired items
    /// from the cache, freeing their slot for reuse.
    fn cleanup_expired(&self, key: &[u8]) {
        // Use a verifier that allows expired items to find the entry
        let verifier = self.allocator.verifier_allowing_expired();

        let (location, _freq) = match self.hashtable.lookup(key, &verifier) {
            Some(result) => result,
            None => return, // Key truly doesn't exist
        };

        if SlabLocation::pool_id_from_location(location) != self.ram_pool_id {
            return;
        }
        let slab_loc = SlabLocation::from_location(location);

        // The pin is held until the slot is retired, so the slot cannot be
        // freed and reused for this key between the expiry check and the
        // remove.
        let Some(pin) = self.allocator.pin_item(slab_loc, key) else {
            return;
        };
        if !pin.header().is_expired() {
            return; // Not expired, some other reason for the failed lookup
        }

        // Remove from hashtable
        if !self.hashtable.remove(key, location) {
            return; // Someone else already removed it
        }

        // The pin's slab reference keeps the slab in this class; its slot
        // pin defers the free-list push until `pin` drops.
        self.allocator.retire_held_item(slab_loc);
        drop(pin);
    }

    /// Access an item without copying.
    pub fn with_item<F, R>(&self, key: &[u8], f: F) -> Option<R>
    where
        F: FnOnce(&[u8]) -> R,
    {
        if let Some((slab_loc, pin)) = self.pin_ram_item(key) {
            self.allocator.touch_slab(slab_loc);
            // SAFETY: the pin holds a live item.
            return Some(f(unsafe { pin.header().value() }));
        }

        // Lookup failed - try to clean up expired item if present
        self.cleanup_expired(key);

        None
    }

    /// The CAS token of `key`'s item holding `value`: a hash of the key and
    /// the value, keyed per cache, and never 0 (memcache's "no CAS").
    ///
    /// A slab item has no version field, and a slab location names a slot,
    /// not a version: once an item is retired its slot can hold a newer item
    /// of the same key. So the token is made from what the item holds. It is
    /// computed only by GETS (a memcache `get` of several keys is one) and
    /// CAS, so SET and a GET of one key pay nothing for it, and
    /// an item is no larger.
    ///
    /// A CAS then stores if the key's value is the value the GETS read, even
    /// if another client wrote that same value in between. That is a CAS run
    /// after that write, whose GETS read the value it would have read then,
    /// so no update is lost. Two different values of a key match by chance
    /// about once in 2^64.
    fn cas_token(&self, key: &[u8], value: &[u8]) -> u64 {
        use std::hash::{BuildHasher, Hasher};
        let mut hasher = self.cas_hasher.build_hasher();
        hasher.write_usize(key.len());
        hasher.write(key);
        hasher.write(value);
        hasher.finish().max(1)
    }

    /// Access an item, as [`Self::with_item`] does for one in RAM and
    /// [`Self::get_item`] for one in the disk tier, with its CAS token (see
    /// `cas_token`).
    pub fn with_item_cas<F, R>(&self, key: &[u8], f: F) -> Option<(R, u64)>
    where
        F: FnOnce(&[u8]) -> R,
    {
        if let Some((slab_loc, pin)) = self.pin_ram_item(key) {
            self.allocator.touch_slab(slab_loc);
            // SAFETY: the pin holds a live item.
            let value = unsafe { pin.header().value() };
            return Some((f(value), self.cas_token(key, value)));
        }
        if self.disk_layer.is_some() {
            let value = self.get_item(key)?;
            let token = self.cas_token(key, &value);
            return Some((f(&value), token));
        }
        self.cleanup_expired(key);
        None
    }

    /// Store `value` for `key` only if the key's item has the CAS token
    /// `expected` (see `cas_token`): `Ok(true)` if stored,
    /// `Ok(false)` if the key holds another value, and
    /// `Err(CacheError::KeyNotFound)` if it is absent or expired.
    ///
    /// The token is compared with the item read as a read-modify-write
    /// reads it, and the new item is stored only over that item, so a write
    /// that lands in between makes the CAS look again.
    pub fn cas_item(
        &self,
        key: &[u8],
        value: &[u8],
        ttl: Duration,
        expected: u64,
    ) -> CacheResult<bool> {
        loop {
            // Before the read: a flush that has not ended by now may clear
            // the key after the write's own eviction unlinks it.
            let flushes_seen = self.fallbacks.flushes_finished();
            let Some((location, matches, read)) =
                self.read_for_update(key, |current| self.cas_token(key, current) == expected)
            else {
                return Err(CacheError::KeyNotFound);
            };
            if !matches {
                return Ok(false);
            }
            if self.replace_at(key, location, read, value, ttl, flushes_seen)? {
                return Ok(true);
            }
        }
    }

    /// Delete an item from the cache.
    pub fn delete_item(&self, key: &[u8]) -> bool {
        // A read-modify-write whose own write evicted the item it read can be
        // about to publish the key again; this makes it, or the second
        // removal, take that out. See `cache_core::OwnEvictionFallbacks`.
        let begun = self.fallbacks.delete_begin();
        let removed = self.remove_entry(key);
        #[cfg(test)]
        own_eviction_hook::fire(own_eviction_hook::Point::Deleted, self);
        if self.fallbacks.delete_must_look_again(begun, key) {
            return self.remove_entry(key) || removed;
        }
        removed
    }

    /// Unlink `key`'s entry and retire its item, returning whether there
    /// was one.
    fn remove_entry(&self, key: &[u8]) -> bool {
        let verifier = self.write_verifier();

        // Loops while another write moves the entry between the lookup and
        // the remove: EXPIRE or INCR can rewrite a key, and a DELETE that
        // then answered false would leave it.
        loop {
            let Some((location, _freq)) = self.hashtable.lookup(key, &verifier) else {
                return false;
            };

            let superseded = self.pin_superseded(key, location);
            if self.hashtable.remove(key, location) {
                self.retire_superseded(superseded);
                return true;
            }
        }
    }

    /// Check if a key exists.
    pub fn contains_key(&self, key: &[u8]) -> bool {
        let verifier = self.allocator.verifier();
        if self.hashtable.contains(key, &verifier) {
            return true;
        }

        // Key not found - try to clean up expired item if present
        self.cleanup_expired(key);

        false
    }

    /// Get the remaining TTL for an item.
    pub fn ttl(&self, key: &[u8]) -> Option<Duration> {
        let (_, pin) = self.pin_ram_item(key)?;
        pin.header().remaining_ttl()
    }

    /// When `key` stops being served because it expires; see
    /// [`Cache::expiry`]. Finds an item in RAM or in the disk tier.
    pub fn expiry(&self, key: &[u8]) -> cache_core::KeyExpiry {
        let verifier = self.tiered_verifier();
        for _ in 0..PIN_ATTEMPTS {
            let Some((location, _freq)) = self.hashtable.lookup(key, &verifier) else {
                break;
            };
            let pool_id = SlabLocation::pool_id_from_location(location);
            if pool_id == self.ram_pool_id {
                let Some(pin) = self
                    .allocator
                    .pin_item(SlabLocation::from_location(location), key)
                else {
                    continue;
                };
                return pin.header().expiry();
            }
            if pool_id == self.disk_pool_id {
                return self
                    .disk_layer
                    .as_ref()
                    .and_then(|l| l.item_expiry(cache_core::ItemLocation::from_location(location)))
                    .unwrap_or(cache_core::KeyExpiry::Absent);
            }
            break;
        }
        cache_core::KeyExpiry::Absent
    }

    /// Look up `key` and pin its item in RAM, looking it up again if the
    /// slot is reused before it can be pinned.
    fn pin_ram_item(&self, key: &[u8]) -> Option<(SlabLocation, allocator::ItemPin<'_>)> {
        let verifier = self.allocator.verifier();
        for _ in 0..PIN_ATTEMPTS {
            let (location, _freq) = self.hashtable.lookup(key, &verifier)?;
            let slab_loc = SlabLocation::from_location(location);
            if let Some(pin) = self.allocator.pin_item(slab_loc, key) {
                return Some((slab_loc, pin));
            }
        }
        None
    }

    /// Get the frequency counter for an item.
    pub fn frequency(&self, key: &[u8]) -> Option<u8> {
        let verifier = self.allocator.verifier();
        self.hashtable.get_frequency(key, &verifier)
    }

    /// Begin a two-phase SET for zero-copy receive.
    ///
    /// Reserves space in a slab slot and returns a `SlabReservation`
    /// with a mutable pointer to the value area. The caller writes the value
    /// directly to slab memory, then calls `commit_slab_set` to finalize.
    ///
    /// # Zero-Copy Receive Flow
    ///
    /// ```ignore
    /// // 1. Reserve slab slot
    /// let mut reservation = cache.begin_slab_set(key, value_len, ttl)?;
    ///
    /// // 2. Receive value directly into slab memory
    /// socket.recv_exact(reservation.value_mut())?;
    ///
    /// // 3. Commit to finalize and update hashtable
    /// cache.commit_slab_set(reservation)?;
    /// ```
    ///
    /// # Cancellation
    ///
    /// If the value cannot be received (e.g., the connection closed), pass the
    /// reservation to `cancel_slab_set`. Dropping it does not free its slot.
    pub fn begin_slab_set(
        &self,
        key: &[u8],
        value_len: usize,
        ttl: Duration,
    ) -> CacheResult<SlabReservation> {
        // Validate key length
        if key.len() > 255 {
            return Err(CacheError::KeyTooLong);
        }
        if value_len > MAX_VALUE_LEN {
            return Err(CacheError::ValueTooLong);
        }

        // Reserve slot in slab
        let (location, value_ptr, item_size) = self
            .allocator
            .begin_write_item(key, value_len, ttl, &*self.hashtable, self.disk_demoter())
            .ok_or(CacheError::OutOfMemory)?;

        // Create the reservation
        // SAFETY: value_ptr points to valid slab memory that will remain
        // valid until the reservation is committed or cancelled
        Ok(unsafe {
            SlabReservation::new(location, value_ptr, value_len, key.to_vec(), ttl, item_size)
        })
    }

    /// Commit a two-phase SET operation.
    ///
    /// Finalizes the slab write and inserts the item into the hashtable.
    /// The reservation is consumed.
    pub fn commit_slab_set(&self, mut reservation: SlabReservation) -> CacheResult<()> {
        let location = reservation.location();
        let item_size = reservation.item_size();

        let (class_id, slab_id, _) = location.unpack();

        // Update stats and make the slot readable. The write ref taken by
        // `begin_slab_set` is held until the insert below has finished.
        self.allocator.finalize_write_item(location, item_size);

        // Insert into hashtable
        let loc = location.to_location();
        let verifier = self.write_verifier();

        let key = reservation.key();
        match self.hashtable.insert_pinned(
            key,
            loc,
            &verifier,
            |old| self.pin_superseded(key, old),
            |evicted| self.pin_evicted_slot(evicted),
        ) {
            Ok(displaced) => {
                self.allocator.release_write_ref(class_id, slab_id);
                for (_, superseded) in displaced {
                    self.retire_superseded(superseded);
                }
            }
            Err(e) => {
                // The item is counted and published but not indexed.
                self.allocator.retire_held_item(location);
                self.allocator.release_write_ref(class_id, slab_id);
                return Err(e);
            }
        }

        reservation.mark_committed();
        Ok(())
    }

    /// Cancel a two-phase SET operation.
    ///
    /// Marks the reserved slot as deleted and returns it to the free list.
    /// Called when a receive operation fails (e.g., connection closed during
    /// value receive).
    pub fn cancel_slab_set(&self, reservation: SlabReservation) {
        if reservation.is_committed() {
            return;
        }
        self.allocator.cancel_write_item(reservation.location());
    }

    /// Bytes of heap in slabs that hold, or can hold, items of a slab
    /// class: `slab_size` times the slabs in use. At most
    /// [`Self::memory_limit`]; a slab evicted back to the free pool is not
    /// counted, and `reset` sets it to 0.
    pub fn memory_used(&self) -> usize {
        self.allocator.memory_used()
    }

    /// The number of slabs evicted to make room since the cache was built.
    /// `reset` does not clear it.
    pub fn slabs_evicted(&self) -> u64 {
        self.allocator.slabs_evicted()
    }

    /// Get the memory limit.
    pub fn memory_limit(&self) -> usize {
        self.allocator.memory_limit()
    }

    /// Get statistics for a slab class.
    pub fn class_stats(&self, class_id: u8) -> Option<allocator::ClassStats> {
        self.allocator.class_stats(class_id)
    }
}

impl Cache for SlabCache {
    fn get(&self, key: &[u8]) -> Option<OwnedGuard> {
        self.get_item(key).map(OwnedGuard::new)
    }

    fn with_value<F, R>(&self, key: &[u8], f: F) -> Option<R>
    where
        F: FnOnce(&[u8]) -> R,
    {
        self.with_item(key, f)
    }

    fn get_value_ref(&self, key: &[u8]) -> Option<ValueRef> {
        let (slab_loc, pin) = self.pin_ram_item(key)?;
        self.allocator.touch_slab(slab_loc);
        Some(pin.into_value_ref())
    }

    fn set(&self, key: &[u8], value: &[u8], ttl: Option<Duration>) -> Result<(), CacheError> {
        let ttl = ttl.unwrap_or(self.default_ttl);
        self.set_item(key, value, ttl)
    }

    fn delete(&self, key: &[u8]) -> bool {
        self.delete_item(key)
    }

    fn contains(&self, key: &[u8]) -> bool {
        self.contains_key(key)
    }

    fn expiry(&self, key: &[u8]) -> cache_core::KeyExpiry {
        SlabCache::expiry(self, key)
    }

    /// Unlinks every hashtable entry and retires each unlinked item as
    /// DELETE does: the item is pinned before its entry is removed, and only
    /// the thread that removed the entry retires it. An item whose slab is
    /// being evicted is left to that eviction. A write that runs concurrently
    /// with the flush may survive it, but a read-modify-write that read
    /// the key before the flush ended does not bring it back.
    fn flush(&self) {
        // See `cache_core::OwnEvictionFallbacks`.
        self.fallbacks.flush_begin();
        self.hashtable.drain_pinned(
            |location| self.pin_superseded_slot(location),
            |_, superseded| self.retire_superseded(superseded),
        );
        self.fallbacks.flush_end();
    }

    fn add(&self, key: &[u8], value: &[u8], ttl: Option<Duration>) -> Result<(), CacheError> {
        let ttl = ttl.unwrap_or(self.default_ttl);
        self.add_item(key, value, ttl)
    }

    fn get_with_cas(&self, key: &[u8]) -> Option<(Vec<u8>, u64)> {
        self.with_item_cas(key, <[u8]>::to_vec)
    }

    fn with_value_cas<F, R>(&self, key: &[u8], f: F) -> Option<(R, u64)>
    where
        F: FnOnce(&[u8]) -> R,
    {
        self.with_item_cas(key, f)
    }

    fn cas(
        &self,
        key: &[u8],
        value: &[u8],
        ttl: Option<Duration>,
        cas: u64,
    ) -> Result<bool, CacheError> {
        let ttl = ttl.unwrap_or(self.default_ttl);
        self.cas_item(key, value, ttl, cas)
    }

    fn replace(&self, key: &[u8], value: &[u8], ttl: Option<Duration>) -> Result<(), CacheError> {
        let ttl = ttl.unwrap_or(self.default_ttl);
        self.replace_item(key, value, ttl)
    }

    fn increment(
        &self,
        key: &[u8],
        delta: u64,
        initial: Option<u64>,
        ttl: Option<Duration>,
    ) -> Result<u64, CacheError> {
        let ttl = ttl.unwrap_or(self.default_ttl);
        self.read_modify_write(key, ttl, |current| {
            let new_value = match current {
                Some(data) => parse_counter(data)?
                    .checked_add(delta)
                    .ok_or(CacheError::Overflow)?,
                None => initial
                    .ok_or(CacheError::KeyNotFound)?
                    .checked_add(delta)
                    .ok_or(CacheError::Overflow)?,
            };
            Ok((new_value.to_string().into_bytes(), new_value))
        })
    }

    fn decrement(
        &self,
        key: &[u8],
        delta: u64,
        initial: Option<u64>,
        ttl: Option<Duration>,
    ) -> Result<u64, CacheError> {
        let ttl = ttl.unwrap_or(self.default_ttl);
        self.read_modify_write(key, ttl, |current| {
            // Clamps at 0, as memcache does.
            let new_value = match current {
                Some(data) => parse_counter(data)?.saturating_sub(delta),
                None => initial
                    .ok_or(CacheError::KeyNotFound)?
                    .saturating_sub(delta),
            };
            Ok((new_value.to_string().into_bytes(), new_value))
        })
    }

    fn append(&self, key: &[u8], data: &[u8]) -> Result<usize, CacheError> {
        self.read_modify_write(key, self.default_ttl, |current| {
            let mut new_value = current.ok_or(CacheError::KeyNotFound)?.to_vec();
            new_value.extend_from_slice(data);
            let new_len = new_value.len();
            Ok((new_value, new_len))
        })
    }

    /// Writes the value again under the new TTL, as APPEND writes its
    /// result: only over the item read, so a concurrent write is kept and a
    /// key a concurrent DEL or flush removed stays removed.
    fn expire(&self, key: &[u8], ttl: Duration) -> Result<bool, CacheError> {
        let rewritten = self.read_modify_write(key, ttl, |current| {
            Ok((current.ok_or(CacheError::KeyNotFound)?.to_vec(), ()))
        });
        match rewritten {
            Ok(()) => Ok(true),
            Err(CacheError::KeyNotFound) => Ok(false),
            Err(e) => Err(e),
        }
    }

    fn prepend(&self, key: &[u8], data: &[u8]) -> Result<usize, CacheError> {
        self.read_modify_write(key, self.default_ttl, |current| {
            let current = current.ok_or(CacheError::KeyNotFound)?;
            let mut new_value = Vec::with_capacity(data.len() + current.len());
            new_value.extend_from_slice(data);
            new_value.extend_from_slice(current);
            let new_len = new_value.len();
            Ok((new_value, new_len))
        })
    }
}

/// Parse a stored counter: ASCII decimal, surrounding whitespace allowed.
fn parse_counter(data: &[u8]) -> CacheResult<u64> {
    std::str::from_utf8(data)
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .ok_or(CacheError::NotNumeric)
}

/// Configuration for the disk tier.
#[derive(Debug, Clone)]
pub struct DiskTierConfig {
    /// Path to the disk cache file.
    pub path: PathBuf,
    /// Total size of disk storage in bytes.
    pub size: usize,
    /// Frequency threshold for promoting items from disk to RAM.
    pub promotion_threshold: u8,
    /// Synchronization mode for disk writes.
    pub sync_mode: SyncMode,
    /// Recovery is not implemented: the tier starts empty and an existing
    /// file's contents are discarded. `true` logs a warning.
    pub recover_on_startup: bool,
}

impl DiskTierConfig {
    /// Create a new disk tier configuration.
    pub fn new(path: impl Into<PathBuf>, size: usize) -> Self {
        Self {
            path: path.into(),
            size,
            promotion_threshold: 2,
            sync_mode: SyncMode::default(),
            recover_on_startup: false,
        }
    }

    /// Set the promotion threshold.
    pub fn promotion_threshold(mut self, threshold: u8) -> Self {
        self.promotion_threshold = threshold;
        self
    }

    /// Set the sync mode.
    pub fn sync_mode(mut self, mode: SyncMode) -> Self {
        self.sync_mode = mode;
        self
    }

    /// No effect except that `true` logs a warning: recovery is not implemented.
    pub fn recover_on_startup(mut self, recover: bool) -> Self {
        self.recover_on_startup = recover;
        self
    }
}

/// Builder for [`SlabCache`].
#[derive(Debug, Clone)]
pub struct SlabCacheBuilder {
    config: SlabCacheConfig,
    disk_tier: Option<DiskTierConfig>,
    ram_pool_id: u8,
    disk_pool_id: u8,
}

impl Default for SlabCacheBuilder {
    fn default() -> Self {
        Self {
            config: SlabCacheConfig::default(),
            disk_tier: None,
            ram_pool_id: 0,
            disk_pool_id: 2,
        }
    }
}

impl SlabCacheBuilder {
    /// Create a new builder with default settings.
    pub fn new() -> Self {
        Self {
            config: SlabCacheConfig::default(),
            disk_tier: None,
            ram_pool_id: 0,
            disk_pool_id: 2,
        }
    }

    /// Set the RAM pool ID (default 0).
    ///
    /// This identifies the RAM storage tier in location encodings.
    pub fn ram_pool_id(mut self, id: u8) -> Self {
        self.ram_pool_id = id;
        self
    }

    /// Set the disk pool ID (default 2).
    ///
    /// This identifies the disk storage tier in location encodings.
    pub fn disk_pool_id(mut self, id: u8) -> Self {
        self.disk_pool_id = id;
        self
    }

    /// Set the total heap size in bytes.
    pub fn heap_size(mut self, bytes: usize) -> Self {
        self.config.heap_size = bytes;
        self
    }

    /// Set the slab size in bytes.
    ///
    /// This also determines the maximum item size (items cannot be larger
    /// than the slab size). Classes will be generated up to this size.
    pub fn slab_size(mut self, bytes: usize) -> Self {
        self.config.slab_size = bytes;
        self
    }

    /// Set the minimum slot size (smallest slab class).
    ///
    /// Default is 64 bytes. Items smaller than this will use this class.
    pub fn min_slot_size(mut self, bytes: usize) -> Self {
        self.config.min_slot_size = bytes;
        self
    }

    /// Set the growth factor between slab classes.
    ///
    /// Default is 1.25 (~20% worst-case fragmentation).
    /// Higher values mean fewer classes but more fragmentation.
    /// Must be > 1.0.
    pub fn growth_factor(mut self, factor: f64) -> Self {
        self.config.growth_factor = factor;
        self
    }

    /// Set the hashtable power (2^power buckets).
    pub fn hashtable_power(mut self, power: u8) -> Self {
        self.config.hashtable_power = power;
        self
    }

    /// Set the hugepage size preference.
    pub fn hugepage_size(mut self, size: HugepageSize) -> Self {
        self.config.hugepage_size = size;
        self
    }

    /// Set the NUMA node to bind memory to (Linux only).
    ///
    /// Applies to both the slab heap and the hashtable unless
    /// [`hashtable_numa_node`](Self::hashtable_numa_node) overrides the
    /// hashtable placement.
    pub fn numa_node(mut self, node: u32) -> Self {
        self.config.numa_node = Some(node);
        self
    }

    /// Override the NUMA node for the hashtable (Linux only).
    ///
    /// Defaults to [`numa_node`](Self::numa_node) when unset.
    pub fn hashtable_numa_node(mut self, node: u32) -> Self {
        self.config.hashtable_numa_node = Some(node);
        self
    }

    /// The NUMA node that will be applied to the slab heap.
    pub fn configured_numa_node(&self) -> Option<u32> {
        self.config.numa_node
    }

    /// Effective NUMA node that will be applied to the hashtable.
    pub fn configured_hashtable_numa_node(&self) -> Option<u32> {
        self.config.effective_hashtable_numa_node()
    }

    /// Set the default TTL for items.
    pub fn default_ttl(mut self, ttl: Duration) -> Self {
        self.config.default_ttl = ttl;
        self
    }

    /// Enable ghost entries for evicted items.
    pub fn enable_ghosts(mut self, enabled: bool) -> Self {
        self.config.enable_ghosts = enabled;
        self
    }

    /// Set the eviction strategy (twemcache-style).
    ///
    /// Strategies can be combined using `|`:
    /// - `EvictionStrategy::NONE` - No eviction (return error when full)
    /// - `EvictionStrategy::RANDOM` - Random slab eviction
    /// - `EvictionStrategy::SLAB_LRA` - Least recently accessed slab (default)
    /// - `EvictionStrategy::SLAB_LRC` - Least recently created slab
    ///
    /// Example: `EvictionStrategy::SLAB_LRA | EvictionStrategy::RANDOM`
    /// tries slab LRA first, falls back to random.
    pub fn eviction_strategy(mut self, strategy: EvictionStrategy) -> Self {
        self.config.eviction_strategy = strategy;
        self
    }

    /// Enable disk tier with the given configuration.
    ///
    /// When enabled, items evicted from RAM are demoted to disk storage
    /// instead of being discarded. On disk hit, items can be promoted
    /// back to RAM based on access frequency.
    pub fn disk_tier(mut self, config: DiskTierConfig) -> Self {
        self.disk_tier = Some(config);
        self
    }

    /// Build the SlabCache.
    pub fn build(self) -> Result<SlabCache, std::io::Error> {
        // Create allocator
        let allocator = SlabAllocator::new(&self.config)?;

        // Create hashtable
        let hashtable = Arc::new(MultiChoiceHashtable::with_allocation(
            self.config.hashtable_power,
            2,
            self.config.hugepage_size,
            self.config.effective_hashtable_numa_node(),
        )?);

        // Build disk layer if configured
        let (disk_layer, promotion_threshold) = match self.disk_tier {
            Some(config) => {
                let layer = DiskLayerBuilder::new()
                    .layer_id(1)
                    .pool_id(self.disk_pool_id)
                    .segment_size(8 * 1024 * 1024) // 8MB segments
                    .path(&config.path)
                    .size(config.size)
                    .sync_mode(config.sync_mode)
                    .recover_on_startup(config.recover_on_startup)
                    .build()?;
                (Some(layer), config.promotion_threshold)
            }
            None => (None, 2),
        };

        Ok(SlabCache {
            hashtable,
            allocator,
            default_ttl: self.config.default_ttl,
            enable_ghosts: self.config.enable_ghosts,
            disk_layer,
            ram_pool_id: self.ram_pool_id,
            disk_pool_id: self.disk_pool_id,
            promotion_threshold,
            add_locks: cache_core::KeyLocks::new(),
            fallbacks: cache_core::OwnEvictionFallbacks::new(),
            cas_hasher: ahash::RandomState::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn disk_cache(path: &std::path::Path, disk: usize) -> SlabCache {
        SlabCacheBuilder::new()
            .heap_size(512 * 1024)
            .slab_size(64 * 1024)
            .hashtable_power(12)
            .disk_tier(DiskTierConfig::new(path, disk))
            .build()
            .expect("cache with disk tier")
    }

    fn write_run(cache: &SlabCache, prefix: &str, n: usize) {
        let ttl = Duration::from_secs(3600);
        let value = vec![b'v'; 4000];
        for i in 0..n {
            cache
                .set_item(format!("{prefix}:{i}").as_bytes(), &value, ttl)
                .unwrap_or_else(|e| panic!("set {i}: {e:?}"));
        }
    }

    fn readable(cache: &SlabCache, prefix: &str, n: usize) -> usize {
        (0..n)
            .filter(|i| cache.get_item(format!("{prefix}:{i}").as_bytes()).is_some())
            .count()
    }

    /// GETS answers a present key's value with a nonzero token, the same
    /// until the value changes; CAS stores only with the token of the value
    /// the key holds, and answers `KeyNotFound` for an absent key.
    #[test]
    fn gets_and_cas() {
        let cache = create_test_cache();
        assert_eq!(Cache::get_with_cas(&cache, b"k"), None);
        assert_eq!(
            Cache::cas(&cache, b"k", b"x", None, 1),
            Err(CacheError::KeyNotFound)
        );
        Cache::set(&cache, b"k", b"a", None).unwrap();
        let (value, a) = Cache::get_with_cas(&cache, b"k").unwrap();
        assert_eq!(value, b"a");
        assert_ne!(a, 0);
        assert_eq!(
            Cache::with_value_cas(&cache, b"k", |v| v.len()),
            Some((1, a))
        );
        assert_eq!(Cache::cas(&cache, b"k", b"b", None, a ^ 1), Ok(false));
        assert_eq!(cache.get_item(b"k").unwrap(), b"a");
        assert_eq!(Cache::cas(&cache, b"k", b"b", None, a), Ok(true));
        assert_eq!(cache.get_item(b"k").unwrap(), b"b");
        assert_eq!(Cache::cas(&cache, b"k", b"c", None, a), Ok(false));
        let (_, b) = Cache::get_with_cas(&cache, b"k").unwrap();
        assert_ne!(a, b);

        // The token names the key as well: another key with the value
        // does not take it.
        Cache::set(&cache, b"other", b"b", None).unwrap();
        assert_eq!(Cache::cas(&cache, b"other", b"z", None, b), Ok(false));
        assert_eq!(cache.get_item(b"other").unwrap(), b"b");
    }

    /// A CAS with a token taken while the item was live answers
    /// `KeyNotFound` once the item has expired, and does not bring it back.
    #[test]
    fn a_cas_of_an_expired_item_is_not_found() {
        let cache = create_test_cache();
        cache.set_item(b"k", b"a", Duration::from_secs(1)).unwrap();
        let (_, a) = Cache::get_with_cas(&cache, b"k").unwrap();
        std::thread::sleep(Duration::from_millis(2500));
        assert_eq!(
            Cache::cas(&cache, b"k", b"b", None, a),
            Err(CacheError::KeyNotFound)
        );
        assert_eq!(cache.get_item(b"k"), None);
    }

    /// GETS answers an item in the disk tier, as GET does, and CAS stores
    /// over it with its token.
    #[test]
    fn gets_and_cas_of_an_item_on_disk() {
        use cache_core::{Hashbucket, Hashtable};

        let dir = tempfile::tempdir().expect("tempdir");
        let cache = disk_cache(&dir.path().join("slab.disk"), 8 * 1024 * 1024);
        for i in 0..50 {
            cache
                .set_item(format!("c{i}").as_bytes(), b"7", Duration::from_secs(3600))
                .unwrap();
        }
        write_run(&cache, "fill", 400);
        let on_disk = |key: &[u8]| {
            cache
                .hashtable
                .lookup_for_tracking(key, &cache.tiered_verifier())
                .is_some_and(|(_, packed)| {
                    SlabLocation::pool_id_from_location(Hashbucket::location(packed))
                        == cache.disk_pool_id
                })
        };
        let key = (0..50)
            .map(|i| format!("c{i}").into_bytes())
            .find(|k| on_disk(k))
            .expect("some item was demoted to disk");
        let (value, token) = Cache::get_with_cas(&cache, &key).expect("gets of a disk item");
        assert_eq!(value, b"7");
        assert_eq!(Cache::cas(&cache, &key, b"8", None, token), Ok(true));
        assert_eq!(cache.get_item(&key).unwrap(), b"8");
    }

    /// Threads that each add 1 to a counter by GETS and CAS, retrying when
    /// the CAS is refused, lose no update.
    #[test]
    fn concurrent_cas_increments_lose_no_update() {
        let cache = std::sync::Arc::new(create_test_cache());
        Cache::set(&*cache, b"n", b"0", None).unwrap();
        let (threads, each) = (4, 500);
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                let cache = std::sync::Arc::clone(&cache);
                std::thread::spawn(move || {
                    for _ in 0..each {
                        loop {
                            let (value, token) = Cache::get_with_cas(&*cache, b"n").unwrap();
                            let n: u64 = std::str::from_utf8(&value).unwrap().parse().unwrap();
                            let next = (n + 1).to_string();
                            if Cache::cas(&*cache, b"n", next.as_bytes(), None, token).unwrap() {
                                break;
                            }
                        }
                    }
                })
            })
            .collect();
        for w in workers {
            w.join().unwrap();
        }
        let total = (threads * each).to_string();
        assert_eq!(cache.get_item(b"n").unwrap(), total.as_bytes());
    }

    /// An existing mmap disk file starts with every segment free: a second
    /// start stores as much as the first, and nothing from the first run is
    /// readable.
    #[test]
    fn an_existing_disk_file_starts_empty_and_takes_writes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("slab.disk");
        let n = 1500; // 6 MB of values into 512 KiB of RAM and a 32 MB disk tier
        {
            let cache = disk_cache(&path, 32 * 1024 * 1024);
            write_run(&cache, "a", n);
            assert_eq!(readable(&cache, "a", n), n, "first run");
        }
        let cache = disk_cache(&path, 32 * 1024 * 1024);
        assert_eq!(readable(&cache, "a", n), 0, "no key of the first run");
        write_run(&cache, "b", n);
        assert_eq!(readable(&cache, "b", n), n, "second run");
    }

    /// A second cache on a path in use is refused and the first keeps its
    /// keys; the path opens again once the first is dropped.
    #[test]
    fn a_disk_file_in_use_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("slab.disk");
        let n = 1500;
        let first = disk_cache(&path, 32 * 1024 * 1024);
        write_run(&first, "a", n);
        let second = SlabCacheBuilder::new()
            .heap_size(512 * 1024)
            .slab_size(64 * 1024)
            .hashtable_power(12)
            .disk_tier(DiskTierConfig::new(&path, 32 * 1024 * 1024))
            .build();
        assert!(second.is_err(), "second open of a path in use");
        assert_eq!(readable(&first, "a", n), n, "first cache keeps its keys");
        drop(first);
        disk_cache(&path, 32 * 1024 * 1024);
    }

    /// A file made with another segment size is recreated, not refused.
    #[test]
    fn a_disk_file_with_another_segment_size_is_recreated() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("slab.disk");
        // The slab disk tier uses 8 MiB segments; make the file with 1 MiB.
        cache_core::FilePoolBuilder::new(2)
            .segment_size(1024 * 1024)
            .path(&path)
            .size(32 * 1024 * 1024)
            .build()
            .expect("foreign pool");
        let n = 1500;
        let cache = disk_cache(&path, 32 * 1024 * 1024);
        write_run(&cache, "b", n);
        assert_eq!(readable(&cache, "b", n), n);
    }

    /// An item with a TTL past `u32::MAX` seconds is readable.
    #[test]
    fn a_ttl_past_u32_max_does_not_expire_the_item() {
        let cache = create_test_cache();
        Cache::set(&cache, b"k", b"v", Some(Duration::from_secs(1 << 33))).unwrap();
        assert!(Cache::get(&cache, b"k").is_some());
    }

    /// INCR with an initial value creates a counter whose earlier copy has
    /// expired on the disk tier, rather than finding the expired entry
    /// forever.
    #[test]
    fn an_increment_of_a_counter_expired_on_disk_creates_it() {
        use cache_core::{Hashbucket, Hashtable};

        let dir = tempfile::tempdir().expect("tempdir");
        let cache = std::sync::Arc::new(disk_cache(&dir.path().join("slab.disk"), 8 * 1024 * 1024));
        let short = Duration::from_secs(1);
        for i in 0..50 {
            cache
                .set_item(format!("c{i}").as_bytes(), b"7", short)
                .unwrap();
        }
        write_run(&cache, "fill", 400);
        let on_disk = |key: &[u8]| {
            cache
                .hashtable
                .lookup_for_tracking(key, &cache.tiered_verifier())
                .is_some_and(|(_, packed)| {
                    SlabLocation::pool_id_from_location(Hashbucket::location(packed))
                        == cache.disk_pool_id
                })
        };
        let key = (0..50)
            .map(|i| format!("c{i}").into_bytes())
            .find(|k| on_disk(k))
            .expect("some counter was demoted to disk");
        std::thread::sleep(Duration::from_millis(2500));

        // Run on another thread, so a loop that never ends fails the test
        // rather than hanging it.
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::sync::Arc::clone(&cache);
        std::thread::spawn(move || {
            let _ = tx.send(worker.increment(&key, 1, Some(0), None));
        });
        let result = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("increment did not return");
        assert_eq!(result, Ok(1));
    }

    /// A read-modify-write whose item was replaced, and whose slot was then
    /// reused for a newer item of the same key with another value, does not
    /// store: the swap compares the value at the location with the value
    /// read.
    #[test]
    fn a_stale_update_does_not_store_over_a_reused_slot() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);
        cache.set_item(b"counter", b"0", ttl).unwrap();

        let (location, _, read) = cache.read_for_update(b"counter", |_| ()).unwrap();
        // Update until the key's entry names the slot read above again, which
        // happens once a freed slot is reused (free slots are reused in FIFO
        // order, after the rest of the slab), or 100,000 times.
        let verifier = cache.tiered_verifier();
        let mut count = 0;
        let mut reused = false;
        while count < 100_000 {
            count += 1;
            assert_eq!(cache.increment(b"counter", 1, None, Some(ttl)), Ok(count));
            if cache
                .hashtable
                .lookup(b"counter", &verifier)
                .map(|(l, _)| l)
                == Some(location)
            {
                reused = true;
                break;
            }
        }
        assert!(reused, "the slot was never reused; the test checks nothing");

        assert_eq!(
            cache.replace_at(b"counter", location, read, b"1", ttl, 0),
            Ok(false)
        );
        let value = count.to_string();
        assert_eq!(cache.get_item(b"counter"), Some(value.into_bytes()));
    }

    /// Matches only the entry at its location, so an insert with it does
    /// not see the key's other entries and publishes a duplicate.
    struct OnlyAt(cache_core::Location);

    impl cache_core::KeyVerifier for OnlyAt {
        fn verify(&self, _key: &[u8], location: cache_core::Location, _: bool) -> bool {
            location == self.0
        }
    }

    /// An update of a key with two entries leaves one: its settle removes
    /// the other and retires its item.
    #[test]
    fn an_update_removes_a_duplicate_entry_of_its_key() {
        use cache_core::Hashtable;

        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);
        cache.set_item(b"k", b"1", ttl).unwrap();
        let slab_loc = cache.write_new_item(b"k", b"5", ttl).unwrap();
        let (class_id, slab_id, _) = slab_loc.unpack();
        let location = slab_loc.to_location();
        let displaced = cache
            .hashtable
            .insert(b"k", location, &OnlyAt(location))
            .unwrap();
        assert_eq!(displaced.locations().count(), 0);
        cache.allocator.release_write_ref(class_id, slab_id);
        let class = cache.allocator.class(class_id).unwrap();
        assert_eq!(class.item_count(), 2);

        let value = cache.increment(b"k", 1, None, None).unwrap();
        assert!(value == 2 || value == 6, "{value}");
        assert_eq!(class.item_count(), 1, "a duplicate entry is left");

        assert!(cache.delete_item(b"k"));
        assert_eq!(cache.get_item(b"k"), None, "a duplicate entry is left");
        Cache::flush(&cache);
        assert_eq!(class.item_count(), 0);
        assert_eq!(class.bytes_used(), 0);
    }

    /// A DEL after a SET of a key returned, while an ADD of the key has
    /// published an entry it will withdraw, removes the SET's value
    /// (CRUCIBLE-217): the key is absent, or holds the ADD's value and the
    /// ADD succeeded, as it does when it runs after the DEL. The ADD's entry
    /// is unsettled until it settles, and the DEL passes over it. Before, a
    /// DEL that met the ADD's entry first removed it alone and answered
    /// `true`, and the SET's value stayed.
    ///
    /// Which entry a lookup meets first depends on where the two land, so
    /// this runs over many keys, in a table with other keys in it, and
    /// checks that some of them put the ADD's entry first.
    #[cfg(not(feature = "loom"))]
    #[test]
    fn a_del_beside_an_add_that_withdraws_takes_effect() {
        use cache_core::add_hooks::{self, AddPhase};
        use std::cell::Cell;
        use std::rc::Rc;
        const ROUNDS: u32 = 150;
        let ttl = Duration::from_secs(3600);
        let (mut first, mut wrong) = (0, Vec::new());
        // One cache for every round: building one takes most of a round.
        let cache = Rc::new(
            SlabCacheBuilder::new()
                .heap_size(4 * 1024 * 1024)
                .slab_size(64 * 1024)
                .hashtable_power(8)
                .build()
                .unwrap(),
        );
        for i in 0..200u32 {
            cache.set_item(&i.to_le_bytes(), b"x", ttl).unwrap();
        }
        for n in 0..ROUNDS {
            let key = [b"key".as_slice(), &n.to_be_bytes()].concat();
            let set = Rc::new(Cell::new(None));
            let outcome = Rc::new(Cell::new(None));
            let _hook = {
                let (cache, key, set, outcome) =
                    (cache.clone(), key.clone(), set.clone(), outcome.clone());
                add_hooks::install(move |phase| match phase {
                    AddPhase::AfterCheck if set.get().is_none() => {
                        cache.set_item(&key, b"set", ttl).unwrap();
                        let verifier = cache.allocator.verifier();
                        set.set(cache.hashtable.lookup(&key, &verifier).map(|(l, _)| l));
                    }
                    AddPhase::BeforeSettle if outcome.get().is_none() => {
                        let order = cache.hashtable.entries_in_lookup_order(&key);
                        let add_first = order.first().is_some_and(|&l| Some(l) != set.get())
                            && order.iter().any(|&l| Some(l) == set.get());
                        outcome.set(Some((add_first, cache.delete_item(&key))));
                    }
                    _ => {}
                })
            };
            let add_ok = cache.add_item(&key, b"add", ttl).is_ok();
            drop(_hook);
            let (add_first, deleted) = outcome.get().expect("the DEL did not run");
            first += add_first as u32;
            let right = !deleted
                || match cache.get_item(&key) {
                    None => true,
                    Some(v) => add_ok && v == b"add",
                };
            if !right {
                wrong.push(n);
            }
        }
        assert!(first > 0, "no round put the ADD's entry first");
        assert!(
            wrong.is_empty(),
            "{} of {ROUNDS} DELs answered true and left the SET's value ({first} put the ADD's entry first): {wrong:?}",
            wrong.len()
        );
    }

    fn create_test_cache() -> SlabCache {
        SlabCacheBuilder::new()
            .heap_size(4 * 1024 * 1024) // 4MB
            .slab_size(64 * 1024) // 64KB slabs
            .hashtable_power(10) // 1K buckets
            .build()
            .expect("Failed to create test cache")
    }

    /// A disk item is promoted on its `promotion_threshold`-th read. A write
    /// is not a read, so at the default of 2 the first read leaves an item
    /// on disk and the second brings it back to RAM.
    #[test]
    fn a_disk_item_is_promoted_on_its_second_read() {
        use cache_core::{Hashbucket, Hashtable};

        let dir = tempfile::tempdir().expect("tempdir");
        let cache = SlabCacheBuilder::new()
            .heap_size(512 * 1024)
            .slab_size(64 * 1024)
            .hashtable_power(10)
            .disk_tier(DiskTierConfig::new(
                dir.path().join("slab.disk"),
                8 * 1024 * 1024,
            ))
            .build()
            .expect("cache with disk tier");
        // Where the key lives, without counting a read.
        let on_disk = |key: &[u8]| {
            let (_, packed) = cache
                .hashtable
                .lookup_for_tracking(key, &cache.tiered_verifier())
                .expect("key is indexed");
            SlabLocation::pool_id_from_location(Hashbucket::location(packed)) == cache.disk_pool_id
        };

        let ttl = Duration::from_secs(3600);
        let value = vec![b'v'; 4096];
        for i in 0..400 {
            cache
                .set_item(format!("k{i}").as_bytes(), &value, ttl)
                .unwrap_or_else(|e| panic!("set {i}: {e:?}"));
        }
        let key = (0..400)
            .map(|i| format!("k{i}").into_bytes())
            .find(|k| on_disk(k))
            .expect("some early item was demoted to disk");

        assert_eq!(cache.get_item(&key), Some(value.clone()));
        assert!(on_disk(&key), "promoted on its first read");
        assert_eq!(cache.get_item(&key), Some(value));
        assert!(!on_disk(&key), "still on disk after its second read");
    }

    /// SET and DELETE of a key whose item is in the disk tier act on that
    /// item: SET replaces it and deletes the disk copy, DELETE removes it.
    #[test]
    fn set_and_delete_reach_an_item_in_the_disk_tier() {
        use cache_core::{Hashbucket, Hashtable, KeyVerifier};

        let dir = tempfile::tempdir().expect("tempdir");
        let cache = SlabCacheBuilder::new()
            .heap_size(512 * 1024)
            .slab_size(64 * 1024)
            .hashtable_power(10)
            .disk_tier(DiskTierConfig::new(
                dir.path().join("slab.disk"),
                8 * 1024 * 1024,
            ))
            .build()
            .expect("cache with disk tier");
        let disk_location = |key: &[u8]| {
            let (_, packed) = cache
                .hashtable
                .lookup_for_tracking(key, &cache.tiered_verifier())?;
            let location = Hashbucket::location(packed);
            (SlabLocation::pool_id_from_location(location) == cache.disk_pool_id)
                .then_some(location)
        };

        let ttl = Duration::from_secs(3600);
        let value = vec![b'v'; 4096];
        for i in 0..400 {
            cache
                .set_item(format!("k{i}").as_bytes(), &value, ttl)
                .unwrap_or_else(|e| panic!("set {i}: {e:?}"));
        }
        let mut on_disk = (0..400)
            .map(|i| format!("k{i}").into_bytes())
            .filter_map(|k| disk_location(&k).map(|loc| (k, loc)));
        let (overwritten, old_location) = on_disk.next().expect("an item on disk");
        let (deleted, _) = on_disk.next().expect("a second item on disk");
        drop(on_disk);

        let new_value = vec![b'w'; 4096];
        cache.set_item(&overwritten, &new_value, ttl).unwrap();
        assert_eq!(cache.get_item(&overwritten), Some(new_value));
        assert!(
            !cache
                .tiered_verifier()
                .verify(&overwritten, old_location, false),
            "the overwritten disk copy is still live"
        );

        assert!(cache.delete_item(&deleted), "DELETE missed a disk item");
        assert_eq!(cache.get_item(&deleted), None);
    }

    /// Items evicted from RAM must reach the disk tier, and be readable there.
    ///
    /// Before this the plumbing existed but nothing connected it:
    /// `demote_to_disk` was `#[allow(dead_code)]` with no call sites, so a
    /// configured disk tier was an mmapped file nothing ever wrote to.
    #[test]
    fn test_eviction_demotes_to_disk_and_the_item_is_still_readable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cache = SlabCacheBuilder::new()
            // Small RAM so eviction runs early, generous disk so demotion lands.
            .heap_size(512 * 1024)
            .slab_size(64 * 1024)
            .hashtable_power(10)
            .disk_tier(DiskTierConfig::new(
                dir.path().join("slab.disk"),
                8 * 1024 * 1024,
            ))
            .build()
            .expect("cache with disk tier");

        let ttl = Duration::from_secs(3600);
        let value = vec![b'v'; 4096];

        // Write past RAM capacity so the earliest items must be evicted.
        let n = 400;
        for i in 0..n {
            let key = format!("k{i}");
            cache
                .set_item(key.as_bytes(), &value, ttl)
                .unwrap_or_else(|e| panic!("set {i}: {e:?}"));
        }

        // Some early key must have left RAM. Find one that is still readable:
        // if demotion works it came back from disk, and if it does not this
        // finds nothing.
        let mut found_after_eviction = 0;
        for i in 0..(n / 2) {
            let key = format!("k{i}");
            if let Some(got) = cache.get_item(key.as_bytes()) {
                assert_eq!(got, value, "key {i} came back with the wrong value");
                found_after_eviction += 1;
            }
        }

        assert!(
            found_after_eviction > 0,
            "no item from the first half survived eviction, so nothing was \
             demoted to disk -- {n} items written into 512 KiB of RAM"
        );
    }

    #[test]
    fn test_cache_creation() {
        let _cache = create_test_cache();
    }

    /// An 8MB slab of 64-byte slots has 131,072 slots. With a 16-bit slot
    /// index, slots 65,536 and up wrapped onto 0..65,535, so two keys were
    /// given the same slot and the first one read back as a miss.
    #[test]
    fn every_slot_in_a_large_slab_is_distinct() {
        let cache = SlabCacheBuilder::new()
            .heap_size(8 * 1024 * 1024)
            .slab_size(8 * 1024 * 1024)
            .min_slot_size(64)
            .hashtable_power(18)
            .build()
            .expect("cache");
        let ttl = Duration::from_secs(3600);

        // 7-byte keys and values land in the 64-byte class; 100,000 of them
        // fit in one slab and need slot indices past 65,535.
        let n = 100_000;
        for i in 0..n {
            cache
                .set_item(
                    format!("k{i:06}").as_bytes(),
                    format!("v{i:06}").as_bytes(),
                    ttl,
                )
                .unwrap_or_else(|e| panic!("set {i}: {e:?}"));
        }
        let wrong = (0..n)
            .filter(|i| {
                cache.get_item(format!("k{i:06}").as_bytes())
                    != Some(format!("v{i:06}").into_bytes())
            })
            .count();
        assert_eq!(wrong, 0, "{wrong} of {n} keys missing or wrong");
    }

    /// A `ValueRef` holds its slot: overwriting the key while the reference
    /// is held must not let another item be written into the bytes it
    /// covers. The slot is freed when the reference is dropped.
    #[test]
    fn value_ref_holds_its_slot_across_an_overwrite() {
        // One 1KB slab of two 512-byte slots.
        let cache = SlabCacheBuilder::new()
            .heap_size(1024)
            .slab_size(1024)
            .min_slot_size(64)
            .growth_factor(2.0)
            .hashtable_power(10)
            .build()
            .expect("cache");
        let ttl = Duration::from_secs(3600);

        cache.set_item(b"k1", &[b'a'; 400], ttl).unwrap();
        let value_ref = Cache::get_value_ref(&cache, b"k1").expect("k1");

        // The overwrite takes the second slot. With the first slot held, the
        // next SET has no slot to take.
        cache.set_item(b"k1", &[b'b'; 400], ttl).unwrap();
        let _ = cache.set_item(b"other", &[b'z'; 400], ttl);
        assert!(
            value_ref.iter().all(|&b| b == b'a'),
            "held value was overwritten: starts {:?}",
            &value_ref[..8]
        );
        assert_eq!(cache.get_item(b"k1"), Some(vec![b'b'; 400]));

        drop(value_ref);
        cache.set_item(b"other", &[b'z'; 400], ttl).unwrap();
        assert_eq!(cache.get_item(b"other"), Some(vec![b'z'; 400]));
    }

    /// A copying read must not see bytes of an item written into the slot
    /// after the one it looked up. Writers overwrite a few keys with uniform
    /// values in a small cache, so freed slots are reused within a few
    /// writes; a reader that copies across a reuse sees two byte values.
    #[test]
    fn concurrent_reads_never_see_a_reused_slot() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let cache = Arc::new(
            SlabCacheBuilder::new()
                .heap_size(64 * 1024)
                .slab_size(64 * 1024)
                .min_slot_size(64)
                .growth_factor(2.0)
                .hashtable_power(10)
                .build()
                .expect("cache"),
        );
        let ttl = Duration::from_secs(3600);
        let keys: Vec<Vec<u8>> = (0..4).map(|i| format!("key{i}").into_bytes()).collect();
        for key in &keys {
            cache.set_item(key, &[0u8; 3000], ttl).unwrap();
        }

        let stop = Arc::new(AtomicBool::new(false));
        let mut threads = Vec::new();
        for w in 0..4u8 {
            let (cache, stop, keys) = (cache.clone(), stop.clone(), keys.clone());
            threads.push(std::thread::spawn(move || {
                let mut n = 0u8;
                while !stop.load(Ordering::Relaxed) {
                    for key in &keys {
                        n = n.wrapping_add(1);
                        let _ = cache.set_item(key, &[n ^ (w << 6); 3000], ttl);
                    }
                }
                (0, 0)
            }));
        }
        for _ in 0..4 {
            let (cache, stop, keys) = (cache.clone(), stop.clone(), keys.clone());
            threads.push(std::thread::spawn(move || {
                let (mut torn, mut hits) = (0usize, 0usize);
                while !stop.load(Ordering::Relaxed) {
                    for key in &keys {
                        let uniform = cache.with_item(key, |v| v.iter().all(|&b| b == v[0]));
                        torn += usize::from(uniform == Some(false));
                        hits += usize::from(uniform == Some(true));
                    }
                }
                (torn, hits)
            }));
        }
        std::thread::sleep(Duration::from_millis(500));
        stop.store(true, Ordering::Relaxed);
        let (mut torn, mut hits) = (0, 0);
        for thread in threads {
            let (t, h) = thread.join().unwrap();
            torn += t;
            hits += h;
        }
        assert!(hits > 0, "no read found a key");
        assert_eq!(torn, 0, "{torn} reads saw bytes from two different writes");
    }

    /// 70,000 slab additions to one class stay within the 65,536 ids a
    /// location can address. With one slot per slab each SET adds a slab;
    /// with two, every other SET does, and an evicted slab can leave a
    /// free-slot entry queued when its id is reused.
    #[test]
    fn slab_turnover_reuses_slab_ids() {
        for (value_len, sets) in [(900, 70_000u32), (400, 140_000)] {
            let cache = SlabCacheBuilder::new()
                .heap_size(2048)
                .slab_size(1024)
                .min_slot_size(64)
                .growth_factor(2.0)
                .hashtable_power(12)
                .build()
                .expect("cache");
            let ttl = Duration::from_secs(3600);
            let value = vec![b'v'; value_len];
            for i in 0..sets {
                cache
                    .set_item(format!("k{i}").as_bytes(), &value, ttl)
                    .unwrap_or_else(|e| panic!("value {value_len}, set {i}: {e:?}"));
            }
            let last = format!("k{}", sets - 1);
            assert_eq!(cache.get_item(last.as_bytes()), Some(value));
        }
    }

    /// LRC evicts the slab added first, across classes, when every slab was
    /// created in the same second.
    #[test]
    fn lrc_evicts_the_oldest_slab_within_one_second() {
        let cache = SlabCacheBuilder::new()
            .heap_size(4096)
            .slab_size(1024)
            .min_slot_size(64)
            .growth_factor(2.0)
            .hashtable_power(12)
            .eviction_strategy(EvictionStrategy::SLAB_LRC)
            .build()
            .expect("cache");
        let ttl = Duration::from_secs(3600);
        let big = vec![b'x'; 900];
        cache.set_item(b"big0", &big, ttl).unwrap(); // the oldest slab
        cache.set_item(b"big1", &big, ttl).unwrap();
        for i in 0..16 {
            cache
                .set_item(format!("s{i}").as_bytes(), b"v", ttl)
                .unwrap(); // class 0
        }
        cache.set_item(b"big2", &big, ttl).unwrap();
        cache.set_item(b"big3", &big, ttl).unwrap(); // evicts one slab

        assert!(!cache.contains_key(b"big0"), "the oldest slab survived");
        assert!(
            cache.contains_key(b"s0"),
            "a newer class-0 slab was evicted"
        );
    }

    /// A slab with more slots than a location can address is refused at
    /// build time: 128MB of 64-byte slots is 2,097,152 slots. growth_factor
    /// is 2.0 because the default 1.25 gives 65 classes at this size, which
    /// is rejected by the class-count check first.
    #[test]
    fn build_rejects_more_slots_than_a_location_can_address() {
        let err = SlabCacheBuilder::new()
            .heap_size(128 * 1024 * 1024)
            .slab_size(128 * 1024 * 1024)
            .min_slot_size(64)
            .growth_factor(2.0)
            .build()
            .err()
            .expect("build should fail");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    }

    /// More than 64 slab classes is refused at build time rather than
    /// panicking: 128MB slabs at the default growth factor give 65 classes.
    #[test]
    fn build_rejects_more_classes_than_a_location_can_address() {
        let err = SlabCacheBuilder::new()
            .heap_size(128 * 1024 * 1024)
            .slab_size(128 * 1024 * 1024)
            .min_slot_size(64)
            .build()
            .err()
            .expect("build should fail");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(err.to_string().contains("slab classes"), "{err}");
    }

    /// A full cache keeps accepting writes while items in the slabs its
    /// eviction policy would take first are held: a slab with references
    /// held ranks after every slab without, so eviction takes another.
    #[test]
    fn eviction_skips_slabs_with_held_items() {
        for (name, strategy) in [
            ("lra", EvictionStrategy::SLAB_LRA),
            ("lrc", EvictionStrategy::SLAB_LRC),
        ] {
            let cache = SlabCacheBuilder::new()
                .heap_size(1024 * 1024)
                .slab_size(64 * 1024)
                .hashtable_power(12)
                .eviction_strategy(strategy)
                .build()
                .unwrap();
            let ttl = Duration::from_secs(3600);
            let value = vec![b'x'; 3000];
            for i in 0..400 {
                let _ = cache.set_item(format!("pre{i}").as_bytes(), &value, ttl);
            }
            let first_victims = match name {
                "lra" => cache.allocator.lra_candidates(),
                _ => cache.allocator.lrc_candidates(),
            };

            // Pin one item in each of the slabs the policy would take first.
            // `pin_item` does not touch the slab, so its access time is
            // unchanged.
            let verifier = cache.allocator.verifier();
            let mut held = Vec::new();
            for i in 0..400 {
                let key = format!("pre{i}");
                let Some((location, _)) = cache.hashtable.lookup(key.as_bytes(), &verifier) else {
                    continue;
                };
                let slab_loc = SlabLocation::from_location(location);
                let (class_id, slab_id, _) = slab_loc.unpack();
                if first_victims
                    .iter()
                    .any(|&(c, s, _)| (c, s) == (class_id, slab_id))
                    && !held.iter().any(|&(c, s, _)| (c, s) == (class_id, slab_id))
                {
                    let pin = cache
                        .allocator
                        .pin_item(slab_loc, key.as_bytes())
                        .expect("pin");
                    held.push((class_id, slab_id, pin));
                }
            }
            assert_eq!(
                held.len(),
                first_victims.len(),
                "{name}: not every first victim was pinned"
            );

            for i in 0..50 {
                cache
                    .set_item(format!("post{i}").as_bytes(), &value, ttl)
                    .unwrap_or_else(|e| panic!("{name}: set {i} failed: {e:?}"));
            }
            for (_, _, pin) in &held {
                // SAFETY: the pin holds a live item.
                assert_eq!(unsafe { pin.header().value() }, &value[..]);
            }
        }
    }

    /// A full cache accepts writes after a flush under every eviction
    /// policy. Under `none`, where nothing is evicted, the flush itself must
    /// free the slots, so the refill fits as much as the first fill did.
    #[test]
    fn every_slab_policy_refills_after_flush() {
        for (name, strategy) in [
            ("lra", EvictionStrategy::SLAB_LRA),
            ("lrc", EvictionStrategy::SLAB_LRC),
            ("random", EvictionStrategy::RANDOM),
            ("none", EvictionStrategy::NONE),
        ] {
            let cache = SlabCacheBuilder::new()
                .heap_size(1024 * 1024)
                .slab_size(64 * 1024)
                .hashtable_power(12)
                .eviction_strategy(strategy)
                .build()
                .unwrap();
            let ttl = Duration::from_secs(3600);
            let value = vec![b'x'; 3000];
            let fill = |prefix: &str| {
                (0..1000)
                    .filter(|i| {
                        cache
                            .set_item(format!("{prefix}{i}").as_bytes(), &value, ttl)
                            .is_ok()
                    })
                    .count()
            };
            let before = fill("pre");
            Cache::flush(&cache);
            let after = fill("post");
            assert!(
                after >= before && after > 0,
                "{name}: {after} writes fit after the flush, {before} before it"
            );
        }
    }

    /// After a flush no earlier item is readable, a full cache refills
    /// through slab eviction, and a value read before the flush and still
    /// held is not overwritten by the refill.
    #[test]
    fn test_cache_accepts_writes_after_flush() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);
        let value = vec![b'x'; 4096];

        // Fill past the point where eviction has to run.
        for i in 0..300 {
            let key = format!("pre{i}");
            cache
                .set_item(key.as_bytes(), &value, ttl)
                .expect("pre-flush set");
        }
        let held = Cache::get_value_ref(&cache, b"pre299").expect("pre299 is readable");

        Cache::flush(&cache);

        for i in 0..300 {
            let key = format!("pre{i}");
            assert!(
                cache.get_item(key.as_bytes()).is_none(),
                "{key} survived the flush"
            );
        }
        for i in 0..300 {
            let key = format!("post{i}");
            cache
                .set_item(key.as_bytes(), &value, ttl)
                .unwrap_or_else(|e| panic!("set {i} after flush failed: {e:?}"));
        }

        assert!(cache.contains_key(b"post299"));
        assert_eq!(
            held.as_ref(),
            &value[..],
            "a value held across the flush was overwritten"
        );
    }

    /// Diagnostic for the intermittent `get` -> None failures tracked in #115.
    ///
    /// A bare `assert!(result.is_some())` tells us nothing about which of
    /// `get_item`'s two None paths was taken, and the failure is rare enough
    /// (~1 in 400 full-suite runs) that reproducing it to add instrumentation
    /// is impractical. Capturing the state at the moment of failure is what
    /// turns the next occurrence into evidence.
    fn miss_diagnostics(cache: &SlabCache, key: &[u8]) -> String {
        let in_hashtable = cache.contains_key(key);
        let second_get = cache.get_item(key).is_some();
        format!(
            "get returned None. contains_key={in_hashtable} second_get={second_get} \
             (in_hashtable=true means the entry survived, so the miss came from \
             the slab acquire path, not the lookup)"
        )
    }

    #[test]
    fn test_set_and_get() {
        let cache = create_test_cache();

        let key = b"test_key";
        let value = b"test_value";
        let ttl = Duration::from_secs(3600);

        cache.set_item(key, value, ttl).expect("Failed to set");

        let result = cache.get_item(key);
        assert!(result.is_some(), "{}", miss_diagnostics(&cache, key));
        assert_eq!(result.unwrap(), value);
    }

    #[test]
    fn test_delete() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        cache.set_item(b"key", b"value", ttl).unwrap();
        assert!(cache.contains_key(b"key"));

        let deleted = cache.delete_item(b"key");
        assert!(deleted);
        assert!(!cache.contains_key(b"key"));
    }

    #[test]
    fn test_update() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        cache.set_item(b"key", b"value1", ttl).unwrap();
        assert_eq!(cache.get_item(b"key"), Some(b"value1".to_vec()));

        cache.set_item(b"key", b"value2", ttl).unwrap();
        assert_eq!(cache.get_item(b"key"), Some(b"value2".to_vec()));
    }

    #[test]
    fn test_multiple_items() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        // Set multiple items
        for i in 0..100 {
            let key = format!("key_{}", i);
            let value = format!("value_{}", i);
            cache
                .set_item(key.as_bytes(), value.as_bytes(), ttl)
                .unwrap();
        }

        // Verify all items exist
        for i in 0..100 {
            let key = format!("key_{}", i);
            let value = format!("value_{}", i);
            assert!(cache.contains_key(key.as_bytes()));
            assert_eq!(cache.get_item(key.as_bytes()), Some(value.into_bytes()));
        }
    }

    #[test]
    fn test_cache_trait() {
        let cache = create_test_cache();

        // Use Cache trait methods
        Cache::set(&cache, b"key", b"value", Some(Duration::from_secs(3600))).unwrap();

        let result = Cache::get(&cache, b"key");
        assert!(result.is_some(), "{}", miss_diagnostics(&cache, b"key"));
        assert_eq!(result.unwrap().value(), b"value");

        assert!(Cache::contains(&cache, b"key"));

        let deleted = Cache::delete(&cache, b"key");
        assert!(deleted);
        assert!(!Cache::contains(&cache, b"key"));
    }

    #[test]
    fn test_with_value() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        cache.set_item(b"key", b"hello", ttl).unwrap();

        let len = cache.with_item(b"key", |v| v.len());
        assert_eq!(len, Some(5));

        let missing = cache.with_item(b"missing", |v| v.len());
        assert!(missing.is_none());
    }

    #[test]
    fn test_frequency() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        cache.set_item(b"key", b"value", ttl).unwrap();

        // A write is not a read
        let freq = cache.frequency(b"key");
        assert_eq!(freq, Some(0));

        // Access increments frequency
        let _ = cache.get_item(b"key");
        let freq = cache.frequency(b"key");
        assert_eq!(freq, Some(1));
    }

    #[test]
    fn test_builder_defaults() {
        let builder = SlabCacheBuilder::new();
        assert_eq!(builder.config.heap_size, config::DEFAULT_HEAP_SIZE);
        assert_eq!(builder.config.slab_size, config::DEFAULT_SLAB_SIZE);
    }

    #[test]
    fn test_eviction() {
        // Create a small cache that will need to evict
        // 64KB heap, 32KB slabs = 2 slabs
        // Using 200 byte values + ~10 byte key + 12 byte header = ~222 bytes
        // Fits in 256 byte class, so 32KB/256 = 128 slots per slab
        // Total capacity: ~256 items
        let cache = SlabCacheBuilder::new()
            .heap_size(64 * 1024) // 64KB
            .slab_size(32 * 1024) // 32KB slabs
            .hashtable_power(8)
            .build()
            .expect("Failed to create cache");

        let ttl = Duration::from_secs(3600);
        let value = vec![b'x'; 200]; // 200 byte values

        // Fill the cache with more items than can fit
        for i in 0..500 {
            let key = format!("key_{:04}", i);
            let _ = cache.set_item(key.as_bytes(), &value, ttl);
        }

        // Some items should exist
        let mut found = 0;
        for i in 0..500 {
            let key = format!("key_{:04}", i);
            if cache.contains_key(key.as_bytes()) {
                found += 1;
            }
        }

        // Should have some items but not all (due to eviction)
        // With ~256 capacity and 500 inserts, we should have evicted some
        assert!(found > 0);
        assert!(found < 500, "Expected eviction but found {} items", found);
    }

    #[test]
    fn test_expiration_lazy_cleanup() {
        let cache = create_test_cache();

        // TTL must be > 1 second. `now_secs()` has one-second granularity and
        // `is_expired` is `now_secs() >= expire_at`, so a 1-second TTL expires
        // at the very next tick -- anywhere from 0 to 1000ms after the set. If
        // that tick lands between `set_item` and the assertion below, the item
        // is legitimately gone and the "should exist initially" check fails.
        //
        // Demonstrated: setting ~985ms into a coarse second gives
        // present_immediately=true, present_after_20ms=false. That was roughly
        // a 1-in-400 failure across the parallel suite.
        let key = b"expire_me";
        let value = b"temporary_value";
        cache.set_item(key, value, Duration::from_secs(3)).unwrap();

        // Should exist initially: at least 2 full seconds remain even if the
        // clock ticks immediately after the set.
        assert!(cache.contains_key(key));

        // Wait past the longest possible lifetime: 3s TTL plus the up-to-1s
        // of granularity slack, plus a margin.
        std::thread::sleep(Duration::from_millis(4500));

        // Should not exist after expiration
        assert!(!cache.contains_key(key));

        // The expired item should have been cleaned up by the lookup
        // Verify by checking that we can still insert and the old slot was freed
        cache
            .set_item(key, b"new_value", Duration::from_secs(3600))
            .unwrap();
        assert!(cache.contains_key(key));
        assert_eq!(cache.get_item(key), Some(b"new_value".to_vec()));
    }

    #[test]
    fn test_eviction_strategy_none() {
        // With NONE strategy, should return error when full
        let cache = SlabCacheBuilder::new()
            .heap_size(64 * 1024) // 64KB - very small
            .slab_size(32 * 1024) // 32KB slabs
            .hashtable_power(8)
            .eviction_strategy(EvictionStrategy::NONE)
            .build()
            .expect("Failed to create cache");

        let ttl = Duration::from_secs(3600);
        let value = vec![b'x'; 200];

        // Fill the cache
        let mut inserted = 0;
        for i in 0..500 {
            let key = format!("key_{:04}", i);
            if cache.set_item(key.as_bytes(), &value, ttl).is_ok() {
                inserted += 1;
            }
        }

        // Should have inserted some but not all
        assert!(inserted > 0);
        assert!(inserted < 500, "Expected some failures with NONE strategy");
    }

    #[test]
    fn test_eviction_strategy_slab_lrc() {
        // With SLAB_LRC, should evict oldest created slab
        let cache = SlabCacheBuilder::new()
            .heap_size(64 * 1024) // 64KB
            .slab_size(32 * 1024) // 32KB slabs = 2 slabs total
            .hashtable_power(8)
            .eviction_strategy(EvictionStrategy::SLAB_LRC)
            .build()
            .expect("Failed to create cache");

        let ttl = Duration::from_secs(3600);
        let value = vec![b'x'; 100];

        // Fill the cache (will use both slabs)
        for i in 0..200 {
            let key = format!("key_{:04}", i);
            let _ = cache.set_item(key.as_bytes(), &value, ttl);
        }

        // Continue inserting - should trigger slab eviction
        for i in 200..400 {
            let key = format!("key_{:04}", i);
            let _ = cache.set_item(key.as_bytes(), &value, ttl);
        }

        // Some items should still exist
        let mut found = 0;
        for i in 0..400 {
            let key = format!("key_{:04}", i);
            if cache.contains_key(key.as_bytes()) {
                found += 1;
            }
        }

        assert!(
            found > 0,
            "Expected some items to remain after slab eviction"
        );
    }

    #[test]
    fn test_eviction_strategy_combined() {
        // With SLAB_LRA | RANDOM, should try slab LRA eviction first, then random
        let cache = SlabCacheBuilder::new()
            .heap_size(64 * 1024)
            .slab_size(32 * 1024)
            .hashtable_power(8)
            .eviction_strategy(EvictionStrategy::SLAB_LRA | EvictionStrategy::RANDOM)
            .build()
            .expect("Failed to create cache");

        let ttl = Duration::from_secs(3600);
        let value = vec![b'x'; 100];

        // Fill and overfill
        for i in 0..300 {
            let key = format!("key_{:04}", i);
            let _ = cache.set_item(key.as_bytes(), &value, ttl);
        }

        // Some items should exist
        let mut found = 0;
        for i in 0..300 {
            let key = format!("key_{:04}", i);
            if cache.contains_key(key.as_bytes()) {
                found += 1;
            }
        }

        assert!(found > 0, "Expected some items after combined eviction");
    }

    #[test]
    fn test_two_phase_set_basic() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        // Begin a reservation
        let mut reservation = cache
            .begin_slab_set(b"key", 5, ttl)
            .expect("Failed to begin slab set");

        // Write value directly to slab memory
        reservation.value_mut().copy_from_slice(b"hello");

        // Commit the reservation
        cache
            .commit_slab_set(reservation)
            .expect("Failed to commit slab set");

        // Verify item is in cache
        let result = cache.get_item(b"key");
        assert_eq!(result, Some(b"hello".to_vec()));
    }

    #[test]
    fn test_two_phase_set_cancel() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        // Begin a reservation
        let reservation = cache
            .begin_slab_set(b"key", 5, ttl)
            .expect("Failed to begin slab set");

        // Cancel the reservation
        cache.cancel_slab_set(reservation);

        // Item should not be in cache
        assert!(!cache.contains_key(b"key"));
    }

    #[test]
    fn test_two_phase_set_overwrite() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        // Set initial value using regular method
        cache.set_item(b"key", b"first", ttl).unwrap();
        assert_eq!(cache.get_item(b"key"), Some(b"first".to_vec()));

        // Overwrite using two-phase set
        let mut reservation = cache
            .begin_slab_set(b"key", 6, ttl)
            .expect("Failed to begin slab set");
        reservation.value_mut().copy_from_slice(b"second");
        cache
            .commit_slab_set(reservation)
            .expect("Failed to commit slab set");

        // Verify new value
        assert_eq!(cache.get_item(b"key"), Some(b"second".to_vec()));
    }

    #[test]
    fn test_two_phase_set_reservation_properties() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);

        let reservation = cache
            .begin_slab_set(b"testkey", 100, ttl)
            .expect("Failed to begin slab set");

        // Check reservation properties
        assert_eq!(reservation.key(), b"testkey");
        assert_eq!(reservation.value_len(), 100);
        assert_eq!(reservation.ttl(), ttl);
        assert!(!reservation.is_committed());

        // Clean up
        cache.cancel_slab_set(reservation);
    }

    #[test]
    fn test_two_phase_set_large_value() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);
        let value_size = 10_000;
        let expected: Vec<u8> = (0..value_size).map(|i| (i % 256) as u8).collect();

        // Begin reservation for large value
        let mut reservation = cache
            .begin_slab_set(b"large", value_size, ttl)
            .expect("Failed to begin slab set");

        // Write pattern to slab memory
        reservation.value_mut().copy_from_slice(&expected);

        // Commit
        cache
            .commit_slab_set(reservation)
            .expect("Failed to commit slab set");

        // Verify
        let result = cache.get_item(b"large");
        assert!(result.is_some());
        assert_eq!(result.unwrap(), expected);
    }

    /// One-slot slabs, two of them, so a slab can be evicted and its id
    /// given to the next slab added to the class.
    fn two_slab_cache() -> SlabCache {
        SlabCacheBuilder::new()
            .heap_size(2048)
            .slab_size(1024)
            .min_slot_size(64)
            .growth_factor(2.0)
            .hashtable_power(12)
            .build()
            .expect("cache")
    }

    /// Between a SET or DELETE replacing an item's hashtable entry and
    /// retiring the item, the item's slab cannot be evicted, so its id cannot
    /// be given to a new slab whose slot the retire would then free.
    #[test]
    fn a_superseded_item_keeps_its_slab_until_it_is_retired() {
        let cache = two_slab_cache();
        let ttl = Duration::from_secs(3600);
        cache.set_item(b"a", &[b'a'; 900], ttl).unwrap();
        let verifier = cache.allocator.verifier();
        let (location, _) = cache.hashtable.lookup(b"a", &verifier).unwrap();
        let (class_id, slab_id, _) = SlabLocation::from_location(location).unpack();

        let superseded = cache.pin_superseded(b"a", location);
        assert!(matches!(superseded, Superseded::Ram(..)));
        assert!(cache.hashtable.remove(b"a", location));
        assert!(
            !cache.allocator.evict_slab_with_demoter(
                class_id,
                slab_id,
                None,
                &*cache.hashtable,
                |_| false
            ),
            "evicted the slab of an item not yet retired"
        );
        cache.retire_superseded(superseded);

        let class = cache.allocator.class(class_id).unwrap();
        assert_eq!(class.item_count(), 0);
        let b = vec![b'b'; 900];
        cache.set_item(b"b", &b, ttl).unwrap();
        assert_eq!(cache.get_item(b"b"), Some(b));
        assert_eq!(class.item_count(), 1);
    }

    /// An eviction victim chosen before its slab was evicted by another
    /// thread does not evict the newer slab that took its id.
    #[test]
    fn a_stale_victim_does_not_evict_the_slab_that_reused_its_id() {
        let cache = two_slab_cache();
        let ttl = Duration::from_secs(3600);
        cache.set_item(b"a", &[b'a'; 900], ttl).unwrap();
        let (class_id, slab_id, sequence) = cache.allocator.find_lrc_slab().unwrap();

        // Another thread evicts the victim, and the next SET in the class
        // adds a slab under the same id.
        assert!(cache.allocator.evict_slab_with_demoter(
            class_id,
            slab_id,
            None,
            &*cache.hashtable,
            |_| false
        ));
        let b = vec![b'b'; 900];
        cache.set_item(b"b", &b, ttl).unwrap();
        let verifier = cache.allocator.verifier();
        let (location, _) = cache.hashtable.lookup(b"b", &verifier).unwrap();
        assert_eq!(
            SlabLocation::from_location(location).unpack().1,
            slab_id,
            "the new slab did not take the evicted id"
        );

        assert!(!cache.allocator.evict_slab_with_demoter(
            class_id,
            slab_id,
            Some(sequence),
            &*cache.hashtable,
            |_| false
        ));
        assert_eq!(cache.get_item(b"b"), Some(b));
    }

    /// An item whose slab was draining when its entry was replaced is not
    /// retired by the writer; eviction counts it out, here after the first
    /// drain was aborted.
    #[test]
    fn an_item_superseded_during_a_drain_is_counted_out_by_eviction() {
        use crate::class::packed_state;

        let cache = two_slab_cache();
        let ttl = Duration::from_secs(3600);
        cache.set_item(b"a", &[b'a'; 900], ttl).unwrap();
        let verifier = cache.allocator.verifier();
        let (location, _) = cache.hashtable.lookup(b"a", &verifier).unwrap();
        let (class_id, slab_id, _) = SlabLocation::from_location(location).unpack();
        let class = cache.allocator.class(class_id).unwrap();
        let state = class.state_word(slab_id);

        assert!(packed_state::try_start_drain(state));
        let superseded = cache.pin_superseded(b"a", location);
        assert!(matches!(superseded, Superseded::Unpinned));
        assert!(packed_state::abort_drain(state));
        assert!(cache.hashtable.remove(b"a", location));
        cache.retire_superseded(superseded);
        assert_eq!(class.item_count(), 1, "the writer retired an unpinned item");

        assert!(cache.allocator.evict_slab_with_demoter(
            class_id,
            slab_id,
            None,
            &*cache.hashtable,
            |_| false
        ));
        assert_eq!(class.item_count(), 0);
    }

    /// A write of a key whose only entry is in a slab being drained.
    #[derive(Clone, Copy, Debug)]
    enum DrainWrite {
        Set,
        Add,
        Incr,
        Delete,
    }

    impl DrainWrite {
        const ALL: [DrainWrite; 4] = [Self::Set, Self::Add, Self::Incr, Self::Delete];

        /// Run the write on `counter`, describing its result.
        fn run(self, cache: &SlabCache) -> String {
            let ttl = Some(Duration::from_secs(3600));
            match self {
                Self::Set => format!("{:?}", cache.set(b"counter", b"600", ttl)),
                Self::Add => format!("{:?}", cache.add(b"counter", b"600", ttl)),
                Self::Incr => format!("{:?}", cache.increment(b"counter", 1, Some(0), ttl)),
                Self::Delete => format!("{:?}", cache.delete(b"counter")),
            }
        }
    }

    /// Set `counter` to 500, start draining its slab, run `write` on
    /// another thread, and after 50 ms end the drain: abandon it, as a
    /// drain is when a reader still holds an item in the slab, or complete
    /// it. Returns the write's result, and the value a GET then reads.
    ///
    /// Checks that `counter` then has one entry (after a DELETE, a GET finds
    /// nothing), and that the write waited for the drain to end.
    fn write_during_drain(write: DrainWrite, abandon: bool) -> (String, Option<Vec<u8>>) {
        use crate::class::packed_state;

        let cache = two_slab_cache();
        cache
            .set(b"counter", b"500", Some(Duration::from_secs(3600)))
            .unwrap();
        let verifier = cache.allocator.verifier();
        let (location, _) = cache.hashtable.lookup(b"counter", &verifier).unwrap();
        let (class_id, slab_id, _) = SlabLocation::from_location(location).unpack();
        let state = cache.allocator.class(class_id).unwrap().state_word(slab_id);

        assert!(packed_state::try_start_drain(state));
        let (result, waited) = std::thread::scope(|s| {
            let writer = s.spawn(|| write.run(&cache));
            std::thread::sleep(Duration::from_millis(50));
            let waited = !writer.is_finished();
            if abandon {
                assert!(packed_state::abort_drain(state));
            } else {
                assert!(
                    cache
                        .allocator
                        .finish_eviction(class_id, slab_id, &*cache.hashtable)
                );
            }
            (writer.join().unwrap(), waited)
        });
        let value = cache.get(b"counter").map(|v| v.value().to_vec());

        let context = format!("{write:?} (drain abandoned: {abandon}) returned {result}");
        cache.delete(b"counter");
        assert_eq!(
            cache.get(b"counter").map(|v| v.value().to_vec()),
            None,
            "{context}, and left a second entry"
        );
        assert!(waited, "{context} while the slab was draining");
        (result, value)
    }

    /// A write that finds its key only in a draining slab waits for the
    /// drain to end. If the drain is abandoned, the old item is the key's,
    /// and the write acts on it: no second entry is left for the old value
    /// to come back from.
    #[test]
    fn a_write_during_an_abandoned_drain_leaves_one_entry() {
        for write in DrainWrite::ALL {
            let (result, value) = write_during_drain(write, true);
            let (expected_result, expected_value): (&str, Option<&[u8]>) = match write {
                DrainWrite::Set => ("Ok(())", Some(b"600")),
                DrainWrite::Add => ("Err(KeyExists)", Some(b"500")),
                DrainWrite::Incr => ("Ok(501)", Some(b"501")),
                DrainWrite::Delete => ("true", None),
            };
            assert_eq!(result, expected_result, "{write:?}");
            assert_eq!(value.as_deref(), expected_value, "{write:?}");
        }
    }

    /// If the drain completes, the old item is gone, and the write finds
    /// the key absent.
    #[test]
    fn a_write_during_a_completed_drain_finds_the_key_absent() {
        for write in DrainWrite::ALL {
            let (result, value) = write_during_drain(write, false);
            let (expected_result, expected_value): (&str, Option<&[u8]>) = match write {
                DrainWrite::Set => ("Ok(())", Some(b"600")),
                DrainWrite::Add => ("Ok(())", Some(b"600")),
                DrainWrite::Incr => ("Ok(1)", Some(b"1")),
                DrainWrite::Delete => ("false", None),
            };
            assert_eq!(result, expected_result, "{write:?}");
            assert_eq!(value.as_deref(), expected_value, "{write:?}");
        }
    }

    #[test]
    fn builder_numa_wiring_defaults_hashtable_to_numa_node_and_respects_override() {
        let unset = SlabCacheBuilder::new();
        assert_eq!(unset.configured_numa_node(), None);
        assert_eq!(unset.configured_hashtable_numa_node(), None);

        let single = SlabCacheBuilder::new().numa_node(1);
        assert_eq!(single.configured_numa_node(), Some(1));
        assert_eq!(single.configured_hashtable_numa_node(), Some(1));

        let split = SlabCacheBuilder::new().numa_node(1).hashtable_numa_node(0);
        assert_eq!(split.configured_numa_node(), Some(1));
        assert_eq!(split.configured_hashtable_numa_node(), Some(0));

        let ht_only = SlabCacheBuilder::new().hashtable_numa_node(0);
        assert_eq!(ht_only.configured_numa_node(), None);
        assert_eq!(ht_only.configured_hashtable_numa_node(), Some(0));
    }

    #[test]
    fn hugepage_and_numa_settings_reach_the_slab_hashtable() {
        let default_cache = create_test_cache();
        assert_eq!(default_cache.hashtable.allocated_page_size(), None);

        let hp_cache = SlabCacheBuilder::new()
            .heap_size(4 * 1024 * 1024)
            .slab_size(64 * 1024)
            .hashtable_power(10)
            .hugepage_size(HugepageSize::TwoMegabyte)
            .build()
            .expect("hugepage slab cache builds");
        assert!(hp_cache.hashtable.allocated_page_size().is_some());
        hp_cache
            .set_item(b"k", b"v", Duration::from_secs(60))
            .unwrap();
        assert_eq!(hp_cache.get_item(b"k").as_deref(), Some(&b"v"[..]));

        // Either key alone must reach the hashtable: `numa_node` through the
        // default, `hashtable_numa_node` directly.
        for (label, builder) in [
            ("numa_node", SlabCacheBuilder::new().numa_node(0)),
            (
                "hashtable_numa_node",
                SlabCacheBuilder::new().hashtable_numa_node(0),
            ),
        ] {
            let numa_result = builder
                .heap_size(4 * 1024 * 1024)
                .slab_size(64 * 1024)
                .hashtable_power(10)
                .build();

            #[cfg(target_os = "linux")]
            let numa_cache = match numa_result {
                Ok(cache) => cache,
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::Unsupported
                    ) =>
                {
                    eprintln!("skipped {label}: NUMA binding unavailable: {e}");
                    continue;
                }
                Err(e) => panic!("{label}: unexpected error building NUMA slab cache: {e}"),
            };

            #[cfg(not(target_os = "linux"))]
            let numa_cache = numa_result.expect("non-Linux NUMA slab cache builds cleanly");

            assert_eq!(numa_cache.hashtable.numa_node(), Some(0), "{label}");
            assert_eq!(
                numa_cache.hashtable.allocated_page_size(),
                Some(cache_core::AllocatedPageSize::Regular),
                "{label}"
            );
            numa_cache
                .set_item(b"nk", b"nv", Duration::from_secs(60))
                .unwrap();
            assert_eq!(
                numa_cache.get_item(b"nk").as_deref(),
                Some(&b"nv"[..]),
                "{label}"
            );
        }
    }

    /// A write of one new key, named for messages.
    type Write = (
        &'static str,
        fn(&SlabCache, &[u8], &[u8]) -> Result<(), CacheError>,
    );

    fn set_for_an_hour(cache: &SlabCache, key: &[u8], value: &[u8]) -> Result<(), CacheError> {
        Cache::set(cache, key, value, Some(Duration::from_secs(3600)))
    }

    fn add_for_an_hour(cache: &SlabCache, key: &[u8], value: &[u8]) -> Result<(), CacheError> {
        Cache::add(cache, key, value, Some(Duration::from_secs(3600)))
    }

    fn stream_for_an_hour(cache: &SlabCache, key: &[u8], value: &[u8]) -> Result<(), CacheError> {
        let mut reservation = cache.begin_slab_set(key, value.len(), Duration::from_secs(3600))?;
        reservation.value_mut().copy_from_slice(value);
        cache.commit_slab_set(reservation)
    }

    /// The writes of a new key, for the tests that write only absent keys.
    const WRITES: [Write; 3] = [
        ("set", set_for_an_hour),
        ("add", add_for_an_hour),
        ("streamed set", stream_for_an_hour),
    ];

    /// Items the slabs hold, over every class.
    fn slab_items(cache: &SlabCache) -> u64 {
        (0..cache.allocator.num_classes())
            .filter_map(|class| cache.class_stats(class as u8))
            .map(|stats| stats.item_count)
            .sum()
    }

    /// With every slot of a key's candidate buckets taken, a write evicts
    /// the coldest entry there instead of being refused, and the evicted
    /// item's slab slot is freed.
    ///
    /// 2^8 buckets of 8 slots (2,048 entries) over a 16 MiB heap that holds
    /// about 100,000 of these items. Without pass 5 of the insert, every
    /// write that finds its candidate buckets full returns `HashTableFull`.
    #[test]
    fn a_full_hashtable_evicts_rather_than_refusing_writes() {
        const SLOTS: u32 = (1 << 8) * 8;
        for (name, write) in WRITES {
            let cache = SlabCacheBuilder::new()
                .heap_size(16 * 1024 * 1024)
                .slab_size(1024 * 1024)
                .hashtable_power(8)
                .build()
                .expect("cache");
            let value = [0x5Au8; 100];
            let writes = 10 * SLOTS;
            for i in 0..writes {
                let key = format!("k{i:07}");
                write(&cache, key.as_bytes(), &value)
                    .unwrap_or_else(|e| panic!("{name} of key {i} refused: {e}"));
            }

            let readable = |range: std::ops::Range<u32>| -> Vec<u32> {
                range
                    .filter(|i| cache.contains_key(format!("k{i:07}").as_bytes()))
                    .collect()
            };
            let recent = SLOTS / 20;
            let found = readable(writes - recent..writes).len() as u32;
            assert!(
                found * 10 >= recent * 9,
                "{name}: {found} of the last {recent} keys readable"
            );

            // Every item a slab holds is indexed, and deleting every indexed
            // key leaves none.
            let indexed = readable(0..writes);
            assert_eq!(slab_items(&cache), indexed.len() as u64, "{name}");
            for i in indexed {
                assert!(cache.delete_item(format!("k{i:07}").as_bytes()));
            }
            assert_eq!(slab_items(&cache), 0, "{name}: slab slots leaked");
        }
    }

    /// Concurrent writers into a full hashtable, with reads and deletes of
    /// their recent keys, leave every slab item indexed and none once every
    /// indexed key is deleted.
    #[test]
    fn concurrent_writes_into_a_full_hashtable_leak_nothing() {
        const SLOTS: u32 = (1 << 8) * 8;
        for (name, write) in WRITES {
            let cache = SlabCacheBuilder::new()
                .heap_size(16 * 1024 * 1024)
                .slab_size(1024 * 1024)
                .hashtable_power(8)
                .build()
                .expect("cache");
            let writers = 4u32;
            let per_writer = 5 * SLOTS / writers;
            std::thread::scope(|scope| {
                for w in 0..writers {
                    let cache = &cache;
                    scope.spawn(move || {
                        let value = [0x5Au8; 100];
                        for i in 0..per_writer {
                            let key = format!("k{:07}", w * per_writer + i);
                            write(cache, key.as_bytes(), &value)
                                .unwrap_or_else(|e| panic!("{name} refused: {e:?}"));
                            // Read and delete recent keys, so evictions race
                            // reads that pin the item and deletes that unlink
                            // it.
                            if i >= 8 {
                                let old = format!("k{:07}", w * per_writer + i - 8);
                                let _ = cache.get_item(old.as_bytes());
                                if i % 5 == 0 {
                                    cache.delete_item(old.as_bytes());
                                }
                            }
                        }
                    });
                }
            });

            let indexed: Vec<u32> = (0..writers * per_writer)
                .filter(|i| cache.contains_key(format!("k{i:07}").as_bytes()))
                .collect();
            assert_eq!(slab_items(&cache), indexed.len() as u64, "{name}");
            for i in indexed {
                assert!(cache.delete_item(format!("k{i:07}").as_bytes()));
            }
            assert_eq!(slab_items(&cache), 0, "{name}: slab slots leaked");
        }
    }
}

/// Hooks a test sets to run commands of its own at a point of a
/// read-modify-write whose own write evicts the item it read, or of a DELETE.
#[cfg(test)]
mod own_eviction_hook {
    use super::SlabCache;
    use std::cell::{Cell, RefCell};

    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Point {
        /// The slab evicted is locked, and its next item not yet unlinked.
        Evicting,
        /// The item read is evicted, and the new one not yet published.
        Evicted,
        /// The new item is published, and the removals not yet checked.
        Published,
        /// A DELETE made its first removal and has not looked for a
        /// fallback yet.
        Deleted,
        /// A REPLACE's write is about to drain a slab, and has not looked
        /// the key up to see whether its entry is in that slab.
        BeforeLookup,
        /// That lookup is done, and the fallback's window not yet opened.
        LookedUp,
    }

    type Hook = Box<dyn FnOnce(&SlabCache)>;

    thread_local! {
        static HOOK: RefCell<Option<(Point, Hook)>> = const { RefCell::new(None) };
        static EVICTED: Cell<u64> = const { Cell::new(0) };
    }

    /// How many times [`Point::Evicted`] was reached on this thread.
    pub(crate) fn evicted() -> u64 {
        EVICTED.with(Cell::get)
    }

    /// Run `hook` when this thread next reaches `point`.
    pub(crate) fn set(point: Point, hook: impl FnOnce(&SlabCache) + 'static) {
        HOOK.with(|h| *h.borrow_mut() = Some((point, Box::new(hook))));
    }

    /// Whether the hook set has not yet run; clears it.
    pub(crate) fn take_unfired() -> bool {
        HOOK.with(|h| h.borrow_mut().take().is_some())
    }

    pub(super) fn fire(point: Point, cache: &SlabCache) {
        if point == Point::Evicted {
            EVICTED.with(|e| e.set(e.get() + 1));
        }
        let hook = HOOK.with(|h| {
            let mut hook = h.borrow_mut();
            match &*hook {
                Some((at, _)) if *at == point => hook.take(),
                _ => None,
            }
        });
        if let Some((_, hook)) = hook {
            hook(cache);
        }
    }
}

/// A DELETE or a flush while a read-modify-write's own write evicts the item
/// it read, and before it publishes the new one, wins (CRUCIBLE-156): the
/// DELETE finds nothing it can remove, or removes a SET made meanwhile, and
/// the flush clears nothing of the key.
#[cfg(test)]
mod own_eviction_races {
    use super::own_eviction_hook::Point;
    use super::*;

    const TTL: Duration = Duration::from_secs(3600);
    const SLAB: usize = 64 * 1024;
    const KEY: &[u8] = b"target";

    fn cache() -> SlabCache {
        SlabCacheBuilder::new()
            .heap_size(SLAB)
            .slab_size(SLAB)
            .hashtable_power(16)
            .build()
            .unwrap()
    }

    fn filler(i: usize) -> Vec<u8> {
        format!("f{i:05}").into_bytes()
    }

    /// How many items with keys as long as `KEY` and 2-byte values one slab
    /// holds.
    fn slab_capacity() -> usize {
        let cache = cache();
        for i in 0.. {
            cache.set_item(&filler(i), b"00", TTL).unwrap();
            if !cache.contains_key(&filler(0)) {
                return i;
            }
        }
        unreachable!()
    }

    /// A one-slab cache holding `KEY` as `41`, full, so that the next store
    /// evicts the slab that holds it.
    fn full_cache() -> SlabCache {
        full_cache_of(slab_capacity())
    }

    /// [`full_cache`] for a known [`slab_capacity`], with `KEY` in the
    /// slab's first slot.
    fn full_cache_of(capacity: usize) -> SlabCache {
        fill(cache(), capacity, 0)
    }

    /// Fill `cache`'s one slab, with `KEY` in slot `slot`. An eviction takes
    /// the slots in order.
    fn fill(cache: SlabCache, capacity: usize, slot: usize) -> SlabCache {
        for i in 0..capacity {
            if i == slot {
                cache.set_item(KEY, b"41", TTL).unwrap();
            } else {
                cache.set_item(&filler(i), b"00", TTL).unwrap();
            }
        }
        assert!(cache.contains_key(KEY), "the fill evicted the key");
        cache
    }

    type Step = fn(&SlabCache);

    /// The commands, each with what it must do once a removal took `KEY`
    /// before its publish: run as on an absent key.
    fn after_a_removal() -> [(&'static str, Step, Step); 4] {
        [
            (
                "INCR",
                |cache| assert_eq!(cache.increment(KEY, 1, Some(0), Some(TTL)), Ok(1)),
                |cache| assert_eq!(cache.get_item(KEY).as_deref(), Some(&b"1"[..])),
            ),
            (
                "EXPIRE",
                |cache| assert_eq!(Cache::expire(cache, KEY, TTL), Ok(false)),
                |cache| assert_eq!(cache.get_item(KEY), None),
            ),
            (
                "APPEND",
                |cache| assert_eq!(cache.append(KEY, b"x"), Err(CacheError::KeyNotFound)),
                |cache| assert_eq!(cache.get_item(KEY), None),
            ),
            (
                "REPLACE",
                |cache| {
                    assert_eq!(
                        cache.replace_item(KEY, b"42", TTL),
                        Err(CacheError::KeyNotFound)
                    )
                },
                |cache| assert_eq!(cache.get_item(KEY), None),
            ),
        ]
    }

    fn removals() -> [(&'static str, Step); 3] {
        [
            ("DEL", |cache| {
                cache.delete_item(KEY);
            }),
            ("SET then DEL", |cache| {
                cache.set_item(KEY, b"7", TTL).unwrap();
                assert!(cache.delete_item(KEY));
            }),
            ("flush", |cache| Cache::flush(cache)),
        ]
    }

    #[test]
    fn a_removal_between_the_own_eviction_and_the_publish_wins() {
        let capacity = slab_capacity();
        for slot in [0, capacity - 1] {
            for (removal, remove) in removals() {
                for (name, command, check) in after_a_removal() {
                    let cache = fill(cache(), capacity, slot);
                    own_eviction_hook::set(Point::Evicted, remove);
                    command(&cache);
                    assert!(
                        !own_eviction_hook::take_unfired(),
                        "{name} after {removal}, slot {slot}: the write did not evict the key"
                    );
                    check(&cache);
                }
            }
        }
    }

    /// A SET of the key after the command's own eviction keeps its value:
    /// the command is ordered before it, and answers that it stored.
    #[test]
    fn a_set_between_the_own_eviction_and_the_publish_is_kept() {
        let cache = full_cache();
        own_eviction_hook::set(Point::Evicted, |cache| {
            cache.set_item(KEY, b"100", TTL).unwrap()
        });
        assert_eq!(cache.increment(KEY, 1, Some(0), Some(TTL)), Ok(42));
        assert!(!own_eviction_hook::take_unfired());
        assert_eq!(cache.get_item(KEY).as_deref(), Some(&b"100"[..]));
    }

    /// A REPLACE of a present key whose own write evicts the slab holding
    /// it stores its value (CRUCIBLE-182), with the key in the slab's first
    /// or last slot.
    #[test]
    fn a_replace_whose_write_evicts_the_key_stores_it() {
        let capacity = slab_capacity();
        for slot in [0, capacity - 1] {
            let cache = fill(cache(), capacity, slot);
            own_eviction_hook::set(Point::Evicted, |_| {});
            assert_eq!(cache.replace_item(KEY, b"42", TTL), Ok(()), "slot {slot}");
            assert!(
                !own_eviction_hook::take_unfired(),
                "slot {slot}: the write did not evict the key"
            );
            assert_eq!(
                cache.get_item(KEY).as_deref(),
                Some(&b"42"[..]),
                "slot {slot}"
            );
        }
    }

    /// A SET of the key after a REPLACE's own eviction keeps its value: the
    /// REPLACE is ordered before it, and answers that it stored.
    #[test]
    fn a_set_after_a_replaces_own_eviction_is_kept() {
        let cache = full_cache();
        own_eviction_hook::set(Point::Evicted, |cache| {
            cache.set_item(KEY, b"100", TTL).unwrap()
        });
        assert_eq!(cache.replace_item(KEY, b"42", TTL), Ok(()));
        assert!(!own_eviction_hook::take_unfired());
        assert_eq!(cache.get_item(KEY).as_deref(), Some(&b"100"[..]));
    }

    /// The class and slab of `KEY`'s entry.
    fn key_slab(cache: &SlabCache) -> (u8, u32) {
        let (location, _) = cache
            .hashtable
            .lookup(KEY, &cache.tiered_verifier())
            .unwrap();
        let (class_id, slab_id, _) = SlabLocation::from_location(location).unpack();
        (class_id, slab_id)
    }

    fn state_word(cache: &SlabCache, (class_id, slab_id): (u8, u32)) -> &crate::sync::AtomicU32 {
        cache.allocator.class(class_id).unwrap().state_word(slab_id)
    }

    /// Another thread's drain of the key's slab runs while a REPLACE's
    /// write looks the key up before draining that slab itself, and is
    /// abandoned before that write's drain starts (CRUCIBLE-197). The lookup
    /// waits the drain out and finds the entry, so the write's own eviction
    /// takes the key with the window open, and the REPLACE stores. A lookup
    /// that did not wait would miss the entry, and the key would be evicted
    /// and the REPLACE answer `KeyNotFound`.
    #[test]
    fn a_replace_that_looks_up_the_key_during_an_abandoned_drain_stores() {
        use crate::class::packed_state;
        use std::sync::mpsc::channel;

        let cache = full_cache();
        let slab = key_slab(&cache);
        let (started, drain_started) = channel();
        let (abandoned, drain_abandoned) = channel::<()>();
        let (answer, unfired) = std::thread::scope(|s| {
            let state = state_word(&cache, slab);
            s.spawn(move || {
                if drain_started.recv().is_err() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(50));
                assert!(packed_state::abort_drain(state));
                abandoned.send(()).unwrap();
            });
            own_eviction_hook::set(Point::BeforeLookup, move |cache| {
                assert!(packed_state::try_start_drain(state_word(cache, slab)));
                started.send(()).unwrap();
                // Past the lookup, the other drain has been abandoned.
                own_eviction_hook::set(Point::LookedUp, move |_| drain_abandoned.recv().unwrap());
            });
            let answer = cache.replace_item(KEY, b"42", TTL);
            // Drops an unfired hook, and the sender the other thread waits on.
            (answer, own_eviction_hook::take_unfired())
        });
        assert!(!unfired, "the REPLACE's write drained no slab");
        assert_eq!(answer, Ok(()));
        assert_eq!(cache.get_item(KEY).as_deref(), Some(&b"42"[..]));
    }

    /// The REPLACE's own eviction takes the key, then another client takes
    /// the slab it freed, for a value of another class, and the write drains
    /// a slab again: the window stays open over that drain, and the REPLACE
    /// stores. A window closed and reset at each drain would be gone, and the
    /// REPLACE would answer `KeyNotFound` with the key lost.
    #[test]
    fn a_replace_whose_freed_slab_is_taken_keeps_its_window_over_the_next_drain() {
        let cache = Arc::new(full_cache());
        let other = cache.clone();
        crate::allocator::eviction_hook::set(move || {
            other.set_item(b"other", &[b'x'; 30_000], TTL).unwrap();
        });
        own_eviction_hook::set(Point::Evicted, |_| {});
        let answer = cache.replace_item(KEY, b"42", TTL);
        assert!(
            !crate::allocator::eviction_hook::take_unfired(),
            "the REPLACE's write evicted nothing"
        );
        assert_eq!(cache.get_item(b"other"), None, "the write drained once");
        assert_eq!(answer, Ok(()));
        assert!(
            !own_eviction_hook::take_unfired(),
            "the REPLACE did not store as after its own eviction"
        );
        assert_eq!(cache.get_item(KEY).as_deref(), Some(&b"42"[..]));
    }

    /// A DEL between a REPLACE's lookup of the key, before its write drains
    /// the key's slab, and the opening of the window. The DEL unlinks the
    /// entry; its pin of the item fell in another thread's drain of the
    /// slab, since abandoned, so it left the item unretired, for an eviction
    /// to count out. (A DEL whose pin holds the item delete-marks it, and the
    /// eviction skips it.) The write's own eviction then takes an item of the
    /// key that no entry names, which is not the key's: the REPLACE runs
    /// after the DEL and finds the key absent. Taking that item for the key's
    /// would store the key again.
    #[test]
    fn a_delete_before_the_window_opens_is_not_undone() {
        use crate::class::packed_state;

        let cache = full_cache();
        own_eviction_hook::set(Point::LookedUp, |cache| {
            // `delete_item`, with the pin of `remove_entry` made during a
            // drain.
            let begun = cache.fallbacks.delete_begin();
            let (location, _) = cache
                .hashtable
                .lookup(KEY, &cache.write_verifier())
                .unwrap();
            let state = state_word(cache, key_slab(cache));
            assert!(packed_state::try_start_drain(state));
            let superseded = cache.pin_superseded(KEY, location);
            assert!(matches!(superseded, Superseded::Unpinned));
            assert!(packed_state::abort_drain(state));
            assert!(cache.hashtable.remove(KEY, location));
            cache.retire_superseded(superseded);
            assert!(!cache.fallbacks.delete_must_look_again(begun, KEY));
        });
        assert_eq!(
            cache.replace_item(KEY, b"42", TTL),
            Err(CacheError::KeyNotFound)
        );
        assert!(!own_eviction_hook::take_unfired());
        assert_eq!(cache.get_item(KEY), None);
    }

    /// Random REPLACEs of present keys on a full cache of 64 KiB slabs all
    /// store (the measurement of CRUCIBLE-182, which found up to 586 in
    /// 100,000 storing nothing). 100,000 per row in release, 10,000 in debug.
    #[test]
    fn replaces_of_present_keys_on_a_full_cache_all_store() {
        let per_row: u32 = if cfg!(debug_assertions) {
            10_000
        } else {
            100_000
        };
        let mut lost_rows = Vec::new();
        for (vlen, slabs) in [(2usize, 16usize), (1000, 16), (10_000, 16), (10_000, 128)] {
            let cache = SlabCacheBuilder::new()
                .heap_size(slabs * SLAB)
                .slab_size(SLAB)
                .hashtable_power(16)
                .build()
                .unwrap();
            let v = vec![b'1'; vlen];
            let n = slabs * SLAB / (vlen + 64);
            for i in 0..2 * n {
                cache.set_item(&filler(i), &v, TTL).unwrap();
            }
            let (mut x, mut present, mut lost) = (12345u64, 0u32, 0u32);
            while present < per_row {
                x = x
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let k = filler((x >> 33) as usize % (2 * n));
                if !cache.contains_key(&k) {
                    cache.set_item(&k, &v, TTL).unwrap();
                    continue;
                }
                present += 1;
                match cache.replace_item(&k, &v, TTL) {
                    Ok(()) => {}
                    Err(CacheError::KeyNotFound) => lost += 1,
                    Err(e) => panic!("REPLACE failed: {e:?}"),
                }
            }
            println!(
                "value {vlen}, {slabs} slabs of 64 KiB: {lost} of {present} REPLACEs \
                 of a present key stored nothing"
            );
            if lost > 0 {
                lost_rows.push((vlen, slabs, lost));
            }
        }
        assert!(
            lost_rows.is_empty(),
            "REPLACEs that stored nothing: {lost_rows:?}"
        );
    }

    /// One command against one DELETE of the same key on another thread, on
    /// a full cache, round after round for about two seconds: an EXPIRE or a
    /// REPLACE leaves the key absent, an INCR absent or created again as
    /// `1`. The DELETE is delayed by a time that varies by round, so that it
    /// lands at every point of the command, including the fallback's window.
    #[test]
    fn a_delete_racing_a_command_whose_write_evicts_wins() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Barrier, Mutex};

        let capacity = slab_capacity();
        let current: Arc<Mutex<Option<Arc<SlabCache>>>> = Arc::new(Mutex::new(None));
        let barrier = Arc::new(Barrier::new(2));
        let stop = Arc::new(AtomicBool::new(false));
        let deleter = {
            let (current, barrier, stop) = (current.clone(), barrier.clone(), stop.clone());
            std::thread::spawn(move || {
                for r in 0u64.. {
                    barrier.wait();
                    if stop.load(Ordering::Acquire) {
                        return;
                    }
                    let cache = current.lock().unwrap().clone().unwrap();
                    for _ in 0..(r.wrapping_mul(0x9e37_79b9) >> 7) % 16384 {
                        std::hint::spin_loop();
                    }
                    cache.delete_item(KEY);
                    drop(cache);
                    barrier.wait();
                }
            })
        };
        let start = std::time::Instant::now();
        let fired = own_eviction_hook::evicted();
        let mut rounds = 0u64;
        let mut wrong = Vec::new();
        // On a loaded machine two seconds may bring no fallback: go on
        // until one ran, for a minute at most.
        while start.elapsed() < Duration::from_secs(2)
            || (own_eviction_hook::evicted() == fired && start.elapsed() < Duration::from_secs(60))
        {
            let command = ["INCR", "EXPIRE", "REPLACE"][(rounds % 3) as usize];
            // In the slab's last slot, the eviction gets to the key long after
            // it locked the slab.
            let slot = if rounds % 6 < 3 { 0 } else { capacity - 1 };
            let cache = Arc::new(fill(self::cache(), capacity, slot));
            *current.lock().unwrap() = Some(cache.clone());
            barrier.wait();
            let answer = match command {
                "INCR" => format!("{:?}", cache.increment(KEY, 1, Some(0), Some(TTL))),
                "EXPIRE" => format!("{:?}", Cache::expire(&*cache, KEY, TTL)),
                _ => format!("{:?}", cache.replace_item(KEY, b"42", TTL)),
            };
            barrier.wait();
            let left = cache.get_item(KEY);
            // A REPLACE ran before the DELETE or found the key absent.
            let ok = left.is_none() || (command == "INCR" && left.as_deref() == Some(&b"1"[..]));
            if !ok && wrong.len() < 10 {
                wrong.push(format!("{command} answered {answer}, left {left:?}"));
            }
            rounds += 1;
        }
        stop.store(true, Ordering::Release);
        barrier.wait();
        deleter.join().unwrap();
        let fallbacks = own_eviction_hook::evicted() - fired;
        assert!(fallbacks > 0, "no fallback ran in {rounds} rounds");
        assert!(
            wrong.is_empty(),
            "{rounds} rounds, {fallbacks} fallbacks; a DELETE was undone: {wrong:?}"
        );
    }

    /// A removal while the slab is locked, and the eviction has not got to
    /// the key: a DELETE finds the key's entry and cannot take its item.
    #[test]
    fn a_removal_before_the_own_eviction_gets_to_the_key_wins() {
        let capacity = slab_capacity();
        let removals: [Step; 2] = [
            |cache| {
                cache.delete_item(KEY);
            },
            |cache| Cache::flush(cache),
        ];
        // The eviction locks the slab before it unlinks the item in its
        // first slot too: the hook runs before each item's unlink.
        for slot in [0, capacity - 1] {
            for remove in removals {
                for (name, command, check) in after_a_removal() {
                    let cache = fill(cache(), capacity, slot);
                    own_eviction_hook::set(Point::Evicting, remove);
                    command(&cache);
                    assert!(
                        !own_eviction_hook::take_unfired(),
                        "{name}, slot {slot}: no eviction"
                    );
                    check(&cache);
                }
            }
        }
    }

    /// A DEL and a SET after the publish: the command takes out its own
    /// entry only, though the SET's item would have reused the slot.
    #[test]
    fn a_set_after_the_publish_is_not_taken_out() {
        // Two slabs of one item each.
        let cache = SlabCacheBuilder::new()
            .heap_size(2 * SLAB)
            .slab_size(SLAB)
            .hashtable_power(16)
            .eviction_strategy(EvictionStrategy::SLAB_LRC)
            .build()
            .unwrap();
        cache.set_item(KEY, &[b'a'; 40_000], TTL).unwrap();
        cache.set_item(b"other", &[b'a'; 40_000], TTL).unwrap();
        own_eviction_hook::set(Point::Published, |cache| {
            assert!(cache.delete_item(KEY));
            cache.set_item(KEY, &[b'b'; 40_000], TTL).unwrap();
        });
        let _ = Cache::expire(&cache, KEY, TTL);
        assert!(!own_eviction_hook::take_unfired());
        assert_eq!(cache.get_item(KEY).map(|v| v[0]), Some(b'b'));
    }

    /// The command publishes and checks for removals between a DELETE's
    /// first removal and its look for a fallback: the DELETE's second
    /// removal takes the entry out.
    #[test]
    fn a_delete_that_spans_the_publish_and_the_check_wins() {
        use std::sync::mpsc::channel;
        let cache = full_cache();
        let (evicted, key_is_absent) = channel();
        let (looked, first_look) = channel();
        let (done, command_done) = channel();
        std::thread::scope(|s| {
            let cache = &cache;
            s.spawn(move || {
                key_is_absent.recv().unwrap();
                own_eviction_hook::set(Point::Deleted, move |_| {
                    looked.send(()).unwrap();
                    command_done.recv().unwrap();
                });
                cache.delete_item(KEY);
            });
            own_eviction_hook::set(Point::Evicted, move |_| {
                evicted.send(()).unwrap();
                first_look.recv().unwrap();
            });
            assert_eq!(cache.increment(KEY, 1, Some(0), Some(TTL)), Ok(42));
            done.send(()).unwrap();
        });
        assert_eq!(cache.get_item(KEY), None);
    }

    /// A CAS whose own write evicts the item it compared stores, answers
    /// `KeyNotFound` if a DELETE or a flush ran in that window, and is
    /// ordered before a SET that did.
    #[test]
    fn a_cas_whose_write_evicts_the_key_stores_unless_a_removal_won() {
        let capacity = slab_capacity();
        for slot in [0, capacity - 1] {
            let full = || {
                let cache = fill(cache(), capacity, slot);
                let (_, token) = Cache::get_with_cas(&cache, KEY).unwrap();
                (cache, token)
            };

            let (cache, token) = full();
            own_eviction_hook::set(Point::Evicted, |_| {});
            assert_eq!(cache.cas_item(KEY, b"42", TTL, token), Ok(true));
            assert!(!own_eviction_hook::take_unfired(), "slot {slot}");
            assert_eq!(cache.get_item(KEY).as_deref(), Some(&b"42"[..]));

            for (removal, remove) in removals() {
                let (cache, token) = full();
                own_eviction_hook::set(Point::Evicted, remove);
                assert_eq!(
                    cache.cas_item(KEY, b"42", TTL, token),
                    Err(CacheError::KeyNotFound),
                    "{removal}, slot {slot}"
                );
                assert!(!own_eviction_hook::take_unfired(), "{removal}, slot {slot}");
                assert_eq!(cache.get_item(KEY), None, "{removal}, slot {slot}");
            }

            let (cache, token) = full();
            own_eviction_hook::set(Point::Evicted, |cache| {
                cache.set_item(KEY, b"100", TTL).unwrap()
            });
            assert_eq!(cache.cas_item(KEY, b"42", TTL, token), Ok(true));
            assert!(!own_eviction_hook::take_unfired(), "slot {slot}");
            assert_eq!(cache.get_item(KEY).as_deref(), Some(&b"100"[..]));
        }
    }

    /// Without a race the command keeps its value, after a flush too.
    #[test]
    fn a_command_whose_write_evicts_the_key_keeps_it() {
        let cache = cache();
        Cache::flush(&cache);
        let cache = fill(cache, slab_capacity(), 0);
        own_eviction_hook::set(Point::Evicted, |_| {});
        assert_eq!(cache.increment(KEY, 1, Some(0), Some(TTL)), Ok(42));
        assert!(!own_eviction_hook::take_unfired());
        assert_eq!(cache.get_item(KEY).as_deref(), Some(&b"42"[..]));
    }
}

#[cfg(test)]
mod concurrent_slab_allocation_tests {
    use super::*;

    const WRITERS: usize = 8;

    /// Has `WRITERS` threads store `per_writer` keys each with `set`, into a
    /// cache of `slabs` slabs that has room for all of them, and asserts that
    /// every key is still there.
    fn assert_no_item_lost(
        slabs: usize,
        slab_size: usize,
        per_writer: usize,
        set: impl Fn(&SlabCache, &[u8]) -> CacheResult<()> + Sync,
    ) {
        let cache = SlabCacheBuilder::new()
            .heap_size(slabs * slab_size)
            .slab_size(slab_size)
            .hashtable_power(18)
            .build()
            .expect("cache");
        let key = |w: usize, i: usize| format!("w{w}:{i:06}").into_bytes();
        std::thread::scope(|scope| {
            for w in 0..WRITERS {
                let (cache, set) = (&cache, &set);
                scope.spawn(move || {
                    for i in 0..per_writer {
                        set(cache, &key(w, i)).unwrap_or_else(|e| panic!("set {w} {i}: {e:?}"));
                    }
                });
            }
        });
        let lost = (0..WRITERS)
            .flat_map(|w| (0..per_writer).map(move |i| key(w, i)))
            .filter(|key| !cache.contains_key(key))
            .count();
        let used: usize = (0..cache.allocator.num_classes())
            .filter_map(|class| cache.class_stats(class as u8))
            .map(|stats| stats.slab_count)
            .sum();
        let items = WRITERS * per_writer;
        assert_eq!(
            lost, 0,
            "{lost} of {items} items lost with {used} of {slabs} slabs in use"
        );
    }

    /// Fails if a writer treats `Steal::Retry` as an empty pool and evicts.
    /// The items need about 10 of the 64 slabs.
    #[test]
    fn concurrent_writers_lose_no_item_while_free_slabs_remain() {
        for _ in 0..3 {
            assert_no_item_lost(64, 1024 * 1024, 20_000, |cache, key| {
                cache.set_item(key, &[0x5A; 40], Duration::from_secs(3600))
            });
        }
    }

    /// Fails if a writer evicts because others took the only slot of the slab
    /// it added. The items need 320 of the 1,024 slabs.
    #[test]
    fn concurrent_writers_lose_no_item_with_one_slot_per_slab() {
        let value = vec![0x5A; 60_000];
        for _ in 0..5 {
            assert_no_item_lost(1024, 64 * 1024, 40, |cache, key| {
                cache.set_item(key, &value, Duration::from_secs(3600))
            });
        }
    }

    /// As above, for two-phase writes.
    #[test]
    fn concurrent_two_phase_writes_lose_no_item_with_one_slot_per_slab() {
        let value = vec![0x5A; 60_000];
        for _ in 0..5 {
            assert_no_item_lost(1024, 64 * 1024, 40, |cache, key| {
                let mut reservation =
                    cache.begin_slab_set(key, value.len(), Duration::from_secs(3600))?;
                reservation.value_mut().copy_from_slice(&value);
                cache.commit_slab_set(reservation)
            });
        }
    }

    /// `begin_slab_set` uses the slot of each slab it adds: a cache of 4 slabs
    /// with one slot each holds 4 items, and a fifth write evicts one.
    #[test]
    fn two_phase_writes_use_every_slot_and_evict_when_full() {
        let cache = SlabCacheBuilder::new()
            .heap_size(4 * 64 * 1024)
            .slab_size(64 * 1024)
            .hashtable_power(8)
            .build()
            .expect("cache");
        let value = vec![0x5A; 60_000];
        for i in 0..5usize {
            let key = [b'0' + i as u8];
            let mut reservation = cache
                .begin_slab_set(&key, value.len(), Duration::from_secs(3600))
                .unwrap_or_else(|e| panic!("write {i}: {e:?}"));
            reservation.value_mut().copy_from_slice(&value);
            cache.commit_slab_set(reservation).unwrap();
            let held = (0..=i)
                .filter(|j| cache.contains_key(&[b'0' + *j as u8]))
                .count();
            assert_eq!(held, (i + 1).min(4), "after write {i}");
        }
    }

    /// Streamed SETs of distinct keys keep succeeding past the heap size,
    /// and once every key is deleted no slab holds a reference.
    ///
    /// `begin_slab_set` used to discard the slot and keep the write
    /// reference of each slab it added, so no slab could ever be drained
    /// for eviction and, once the heap was full, streamed SETs returned
    /// `OutOfMemory`: of these 1,000 writes, 944 failed (CRUCIBLE-46).
    #[test]
    fn streamed_sets_past_the_heap_size_succeed_and_leave_no_slab_reference() {
        let cache = SlabCacheBuilder::new()
            .heap_size(8 * 1024 * 1024)
            .slab_size(1024 * 1024)
            .hashtable_power(8)
            .build()
            .expect("cache");
        let value = vec![0x5Au8; 100_000];
        let keys = 1_000u32;
        for i in 0..keys {
            let key = format!("k{i:06}");
            let mut reservation = cache
                .begin_slab_set(key.as_bytes(), value.len(), Duration::from_secs(3600))
                .unwrap_or_else(|e| panic!("streamed set of key {i} refused: {e:?}"));
            reservation.value_mut().copy_from_slice(&value);
            cache
                .commit_slab_set(reservation)
                .unwrap_or_else(|e| panic!("commit of key {i} refused: {e:?}"));
        }

        // Most keys were evicted along the way; delete those still stored.
        for i in 0..keys {
            let key = format!("k{i:06}");
            if cache.contains_key(key.as_bytes()) {
                assert!(cache.delete_item(key.as_bytes()), "delete of key {i}");
            }
        }

        for class_id in 0..cache.allocator.num_classes() {
            let class = cache.allocator.class(class_id as u8).expect("class");
            for (slab_id, _, _) in class.slab_timestamps() {
                assert_eq!(
                    crate::class::packed_state::ref_count(class.state_word(slab_id)),
                    0,
                    "class {class_id} slab {slab_id} still holds a reference \
                     after every key was deleted"
                );
            }
        }
    }
}
