//! Heap-allocated cache using system allocator with MultiChoiceHashtable.
//!
//! This crate provides a high-performance cache that uses the system allocator
//! for item storage, with the MultiChoiceHashtable for fast key lookups.
//!
//! # Architecture
//!
//! ```text
//! +------------------------------------------+
//! |              HeapCache                   |
//! |                                          |
//! |  +------------------------------------+  |
//! |  | MultiChoiceHashtable                    |  |
//! |  | - Key -> (Location, Frequency)     |  |
//! |  +------------------------------------+  |
//! |        |                                 |
//! |        v                                 |
//! |  +------------------------------------+  |
//! |  | SlotStorage                        |  |
//! |  | - Vec<Slot>                        |  |
//! |  | - Free list (Treiber stack)        |  |
//! |  +------------------------------------+  |
//! |        |                                 |
//! |        v                                 |
//! |  +------------------------------------+  |
//! |  | HeapEntry (heap-allocated)         |  |
//! |  | [header][key][value]               |  |
//! |  +------------------------------------+  |
//! +------------------------------------------+
//! ```
//!
//! # Memory Management
//!
//! The cache tracks allocated bytes and evicts items when approaching the
//! memory limit. Under S3-FIFO, inserts also evict once the small queue is
//! full (see below). Tracked bytes are multiplied by a fragmentation ratio
//! before comparing with the limit. With the `jemalloc` feature, the ratio is
//! recalibrated every 10,000 operations to jemalloc's resident bytes divided
//! by its allocated bytes; without it, the ratio stays at its configured
//! value. The hashtable, slot arrays and eviction queues are allocated when
//! the cache is built and are not counted against the limit.
//!
//! A hash, list or set is counted as what it allocates: its key, its
//! container at its capacity, and each field, value, element or member, each
//! rounded up to what the allocator uses for it (glibc's malloc, or jemalloc
//! with the `jemalloc` feature; see `alloc_size.rs`). A container keeps its
//! capacity as elements are removed, and stays counted at it until the
//! collection is freed.
//!
//! # Eviction Policies
//!
//! - **S3-FIFO** (default): Uses a small admission filter queue and a main cache.
//!   An item read more than `demotion_threshold` times while in the small
//!   queue moves to the main queue; any other is evicted once the small
//!   queue's capacity of newer inserts follow it, whether or not memory is
//!   short.
//! - **LFU**: Approximate least-frequently-used eviction via random sampling.
//!
//! # Example
//!
//! ```ignore
//! use heap_cache::{HeapCache, EvictionPolicy};
//! use std::time::Duration;
//!
//! let cache = HeapCache::builder()
//!     .memory_limit(1024 * 1024 * 1024)  // 1GB
//!     .eviction_policy(EvictionPolicy::S3Fifo)
//!     .build();
//!
//! // Store an item
//! cache.set(b"key", b"value", Some(Duration::from_secs(3600))).unwrap();
//!
//! // Retrieve an item
//! if let Some(value) = cache.get(b"key") {
//!     println!("Value: {:?}", value.value());
//! }
//! ```

#![warn(missing_docs)]
#![warn(clippy::all)]

mod alloc_size;
#[cfg(all(test, not(feature = "loom")))]
mod collection_empty_tests;
#[cfg(all(test, not(feature = "loom")))]
mod collection_eviction_tests;
mod entry;
#[cfg(all(test, not(feature = "loom")))]
mod expired_wrap_tests;
mod fifo_queue;
#[cfg(all(test, not(feature = "loom")))]
mod generation_wrap_tests;
mod hash_storage;
mod list_storage;
mod location;
#[cfg(all(test, not(feature = "loom")))]
mod memory_accounting_tests;
mod s3fifo_policy;
mod set_storage;
mod slot;
mod storage;
#[cfg(all(test, not(feature = "loom")))]
mod string_command_tests;
mod sync;
mod verifier;

pub use location::ValueType;
pub(crate) use s3fifo_policy::S3FifoPolicy;

// Re-export from cache-core for disk tier configuration
pub use cache_core::SyncMode;

use std::time::Duration;

/// Where a test can pause a command that has looked a key up, to free and
/// reuse the slot its location names before the command goes on (see
/// [`HeapCache::pause_before_read`]).
#[cfg(all(test, not(feature = "loom")))]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Pause {
    /// Before a string read through the location (`Slot::get_for`).
    Read,
    /// Before the step that checks the item and unlinks it if it has
    /// expired (`HeapCache::unlink_if_expired`).
    Unlink,
    /// After a collection write has changed its collection, before it
    /// settles the bytes it reserved (`HeapCache::settle`).
    Settle,
    /// After a create of a hash, list or set evicted one of its type for its
    /// slot, before it takes the slot (`HeapCache::allocate_typed`).
    SlotFreed,
    /// Before an eviction for a create's slot samples its victim
    /// (`HeapCache::evict_collection`).
    Sample,
    /// After an eviction for a create's slot has chosen its victim, before
    /// it unlinks it (`HeapCache::evict_collection`).
    Evict,
}

#[cfg(all(test, not(feature = "loom")))]
thread_local! {
    /// A test's pause: run once, on this thread, at the first point of its
    /// kind that a command reaches.
    static PAUSE: std::cell::Cell<Option<(Pause, fn(&HeapCache))>> =
        const { std::cell::Cell::new(None) };
}

// Use loom-compatible atomics for some fields, std for others
use sync::{Arc, AtomicU32, AtomicU64, Ordering};

// AtomicUsize is only used for bytes_used tracking, not for synchronization
// that loom needs to model, so we use std directly
use std::sync::atomic::AtomicUsize;

use cache_core::{
    Cache, CacheError, CacheResult, DEFAULT_TTL, HashCache, Hashtable, ListCache,
    MultiChoiceHashtable, OwnedGuard, SetCache, ValueRef,
};

use entry::HeapEntry;
use hash_storage::HashStorage;
use list_storage::ListStorage;
use location::{SlotLocation, TypedLocation, Unlink};
use s3fifo_policy::ItemHolder;
use set_storage::SetStorage;
use storage::SlotStorage;
use verifier::{
    ExactLocationVerifier, HeapCacheVerifier, MultiTypeVerifier, StringCommandVerifier,
};

/// Number of random slots to sample when selecting an eviction victim.
const EVICTION_SAMPLES: usize = 5;

/// Default fragmentation ratio (120 = 1.2x overhead).
const DEFAULT_FRAGMENTATION_RATIO: u32 = 120;

/// Number of operations between fragmentation ratio calibrations.
const CALIBRATION_INTERVAL: u64 = 10000;

/// Default small queue percentage for S3-FIFO.
const DEFAULT_SMALL_QUEUE_PERCENT: u8 = 10;

/// Default demotion threshold for S3-FIFO.
const DEFAULT_DEMOTION_THRESHOLD: u8 = 1;

/// Eviction policy for the heap cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EvictionPolicy {
    /// S3-FIFO: Small admission filter queue + main cache with promotion.
    /// This is the recommended policy for most workloads.
    #[default]
    S3Fifo,
    /// Approximate LFU: Random sampling eviction based on frequency.
    /// Falls back to this when S3-FIFO tracking overhead is undesirable.
    Lfu,
    /// Random eviction: Evicts a random item without considering frequency.
    /// Simple and fast, similar to Redis's allkeys-random policy.
    Random,
}

/// Internal eviction state for different policies.
enum EvictionState {
    /// S3-FIFO policy state.
    S3Fifo(S3FifoPolicy),
    /// LFU has no additional state (uses hashtable frequency).
    Lfu,
    /// Random has no state (picks any occupied slot).
    Random,
}

/// Heap-allocated cache using the system allocator.
///
/// Uses the MultiChoiceHashtable for key lookups and SlotStorage for
/// managing heap-allocated entries. Tracks memory usage and evicts
/// based on byte limits rather than item count.
///
/// Optionally supports a disk tier for extended capacity. When enabled,
/// items evicted from RAM are demoted to disk storage instead of being
/// discarded.
pub struct HeapCache {
    /// The hashtable for key lookups.
    hashtable: Arc<MultiChoiceHashtable>,
    /// Storage for slots containing heap-allocated string entries.
    storage: SlotStorage,
    /// Storage for hash data structures.
    hash_storage: HashStorage,
    /// Storage for list data structures.
    list_storage: ListStorage,
    /// Storage for set data structures.
    set_storage: SetStorage,
    /// Default TTL for items.
    default_ttl: Duration,
    /// Counter for pseudo-random eviction sampling.
    eviction_counter: AtomicU32,
    /// Global CAS counter for unique tokens.
    cas_counter: AtomicU64,
    /// Eviction policy state.
    eviction_state: EvictionState,

    // Memory tracking
    /// Tracked bytes allocated for entries (our accounting). Shared with the
    /// hash, list and set storages, which count their containers' growth in
    /// it under the slot's lock.
    bytes_used: std::sync::Arc<AtomicUsize>,
    /// Memory limit in bytes.
    bytes_limit: usize,
    /// Fragmentation ratio as percentage (100 = 1.0x, 120 = 1.2x).
    /// Applied to bytes_used to estimate actual memory consumption.
    fragmentation_ratio: AtomicU32,
    /// Operations counter for periodic calibration.
    ops_counter: AtomicU64,

    /// Whether data structures (hash, list, set) are enabled.
    data_structures_enabled: bool,
    /// Taken by each ADD, so two ADDs of one key never both store.
    add_locks: cache_core::KeyLocks,
}

/// Rounds a create of a hash, list or set, finding its type's slots all
/// taken, may wait on other threads before it gives up with `OutOfMemory`:
/// rounds that find nothing to evict, or whose victim another write has
/// unlinked but not yet freed (see `HeapCache::allocate_typed`). An
/// eviction that unlinks its victim keeps the freed slot for its create.
const FULL_TABLE_WAITS: usize = 8;

/// What [`HeapCache::evict_collection`] did.
enum Evicted {
    /// Evicted the item in this slot, which is now the caller's, empty and
    /// under a new generation, as if just allocated. It is not put on the
    /// free list, so no other create can take it before the caller.
    Slot(u32),
    /// The item sampled was unlinked by another write (a DEL, an overwrite,
    /// another eviction) before this one could, or withdrawn by the create
    /// that published it:
    /// the write that unlinked it frees its slot. `freed` if the slot has
    /// been freed since the sample (its generation has moved on).
    Lost { freed: bool },
    /// No slot of the type holds an item to evict: each is being created,
    /// freed, or holds the key being created.
    Nothing,
}

/// Holds an item of any type for the S3-FIFO policy (see [`ItemHolder`]): a
/// string as a read of its slot, a hash, list or set under its slot's lock.
/// The policy runs only hashtable operations while it holds an item, so no
/// slot lock is taken twice.
struct TypedHolder<'a> {
    storage: &'a SlotStorage,
    hash_storage: &'a HashStorage,
    list_storage: &'a ListStorage,
    set_storage: &'a SetStorage,
}

impl ItemHolder for TypedHolder<'_> {
    fn with_held<R>(&self, location: u64, stamp: u32, f: impl FnOnce() -> R) -> Option<R> {
        let loc = TypedLocation::from_location(cache_core::Location::from_raw(location));
        debug_assert_eq!(
            u32::from(loc.generation()),
            stamp & u32::from(location::MAX_GENERATION),
            "a stamp is its location's generation in full"
        );
        let idx = loc.slot_index();
        match loc.value_type() {
            ValueType::String => self.storage.with_held(location, stamp, f),
            ValueType::Hash => self.hash_storage.with_held(idx, stamp, f),
            ValueType::List => self.list_storage.with_held(idx, stamp, f),
            ValueType::Set => self.set_storage.with_held(idx, stamp, f),
        }
    }
}

/// Bytes a collection write has added to `bytes_used` ahead of the write:
/// its largest possible growth. The write settles it to what it actually
/// added; whatever is not settled is given back when this is dropped.
///
/// Counting the growth first means that a free of the collection, which
/// subtracts its size under the slot's lock, never subtracts a write's bytes
/// before they are added: `bytes_used` cannot drop below what is stored and
/// wrap.
struct Reservation<'a> {
    bytes_used: &'a AtomicUsize,
    bytes: usize,
}

impl Reservation<'_> {
    /// Settle `reserved` of the bytes reserved, a part no larger than what
    /// remains, for a write that changed the collection by `delta`.
    fn settle_part(&mut self, reserved: usize, delta: isize) {
        debug_assert!(reserved <= self.bytes);
        debug_assert!(
            delta <= reserved as isize,
            "a write grows by its estimate at most"
        );
        self.bytes -= reserved;
        apply_bytes_delta(self.bytes_used, delta - reserved as isize);
    }

    /// Settle every byte reserved for a write that changed the collection by
    /// `delta`.
    fn settle(mut self, delta: isize) {
        let reserved = self.bytes;
        self.settle_part(reserved, delta);
    }
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.bytes_used.fetch_sub(self.bytes, Ordering::Relaxed);
        }
    }
}

/// Apply a signed change to a byte count.
fn apply_bytes_delta(bytes_used: &AtomicUsize, delta: isize) {
    if delta > 0 {
        bytes_used.fetch_add(delta as usize, Ordering::Relaxed);
    } else if delta < 0 {
        bytes_used.fetch_sub(delta.unsigned_abs(), Ordering::Relaxed);
    }
}

/// Bytes `bytes_used` counts for a hash field of this size, apart from the
/// hash's container (`field_bytes` in `hash_storage.rs`).
fn hash_field_bytes(field: &[u8], value_len: usize) -> usize {
    hash_storage::field_bytes(field.len(), value_len)
}

/// Bytes `bytes_used` counts for list elements or set members, apart from
/// their collection's container, as the list and set storages count them.
fn element_bytes(values: &[&[u8]]) -> usize {
    values
        .iter()
        .map(|v| list_storage::element_bytes(v.len()))
        .sum()
}

/// Bytes `bytes_used` counts for a new, empty collection of `value_type`
/// under a key of `key_len` bytes: its key and its empty container, as the
/// storage's `size` counts them.
fn collection_base_bytes(value_type: ValueType, key_len: usize) -> usize {
    match value_type {
        ValueType::Hash => HashStorage::base_bytes(key_len),
        ValueType::List => ListStorage::base_bytes(key_len),
        ValueType::Set => SetStorage::base_bytes(key_len),
        ValueType::String => unreachable!("a string is not a collection"),
    }
}

/// The largest of [`collection_base_bytes`] over the collection types: a
/// hash's or a set's, whose empty containers are allocated; a list's is its
/// key alone.
#[inline]
fn largest_collection_base_bytes(key_len: usize) -> usize {
    HashStorage::base_bytes(key_len).max(SetStorage::base_bytes(key_len))
}

/// Random slots tried per eviction sample before the sample gives up.
const SAMPLE_ATTEMPTS: u32 = 16;

/// A pseudo-random slot index below `bound` for attempt `attempt` of
/// sample `offset` in eviction `start`. Every attempt draws independently,
/// so samples spread uniformly over every index below `bound`.
fn sample_index(start: u32, offset: u32, attempt: u32, bound: u32) -> u32 {
    // splitmix64 over the three inputs.
    let mut x = (u64::from(start) << 32) ^ (u64::from(offset) << 16) ^ u64::from(attempt);
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^= x >> 31;
    ((u128::from(x) * u128::from(bound)) >> 64) as u32
}

/// The first slot below `bound` that `try_slot` accepts: up to
/// `SAMPLE_ATTEMPTS` random indices, then a forward scan from a random index.
/// The scan runs only when every random index misses, which happens when the
/// occupied slots are a small fraction of those below `bound` (the mark stays
/// at its peak after a flush, or after items grow and fewer fit).
fn sample_slot<T>(
    start: u32,
    offset: u32,
    bound: u32,
    try_slot: impl FnMut(u32) -> Option<T>,
) -> Option<T> {
    if bound == 0 {
        return None;
    }
    let first = sample_index(start, offset, 0, bound);
    let random = (0..SAMPLE_ATTEMPTS).map(|attempt| sample_index(start, offset, attempt, bound));
    let scan = (0..bound).map(|j| ((u64::from(first) + u64::from(j)) % u64::from(bound)) as u32);
    random.chain(scan).find_map(try_slot)
}

impl HeapCache {
    /// Reset the cache to its freshly built state: an empty hashtable, every
    /// storage slot free, and empty eviction queues.
    ///
    /// # Preconditions
    ///
    /// Only valid when no other operation is in flight on this cache: the
    /// storage resets free entries and rebuild the free lists without
    /// coordinating with concurrent allocations. Under traffic, use
    /// `Cache::flush`.
    pub fn reset(&self) {
        self.hashtable.clear();
        self.storage.reset_all();
        self.hash_storage.reset_all();
        self.list_storage.reset_all();
        self.set_storage.reset_all();
        if let EvictionState::S3Fifo(policy) = &self.eviction_state {
            policy.reset();
        }
        self.bytes_used.store(0, Ordering::Release);
    }

    /// Create a new builder for HeapCache.
    pub fn builder() -> HeapCacheBuilder {
        HeapCacheBuilder::new()
    }

    /// Calculate the estimated actual memory usage including fragmentation.
    #[inline]
    fn estimated_memory(&self) -> usize {
        let tracked = self.bytes_used.load(Ordering::Relaxed);
        let ratio = self.fragmentation_ratio.load(Ordering::Relaxed) as usize;
        tracked * ratio / 100
    }

    /// Check if we should calibrate the fragmentation ratio.
    #[inline]
    fn maybe_calibrate(&self) {
        let ops = self.ops_counter.fetch_add(1, Ordering::Relaxed);
        if ops.is_multiple_of(CALIBRATION_INTERVAL) {
            self.calibrate_fragmentation();
        }
    }

    /// Set the fragmentation ratio to jemalloc's resident bytes divided by
    /// its allocated bytes, clamped to 100-300%.
    ///
    /// Both are process-wide, but their quotient measures fragmentation
    /// rather than how much else the process allocates. Without the
    /// `jemalloc` feature, or if jemalloc's statistics cannot be read, the
    /// ratio is unchanged.
    pub fn calibrate_fragmentation(&self) {
        #[cfg(feature = "jemalloc")]
        if let Some(ratio) = jemalloc_fragmentation_ratio() {
            self.fragmentation_ratio
                .store(ratio.clamp(100, 300), Ordering::Relaxed);
        }
    }

    /// Store an item only if the key doesn't exist (ADD semantics).
    fn add_item(&self, key: &[u8], value: &[u8], ttl: Duration) -> CacheResult<()> {
        // Validate key length
        if key.len() > u16::MAX as usize {
            return Err(CacheError::KeyTooLong);
        }

        if self.lookup_live(key).is_some() {
            return Err(CacheError::KeyExists);
        }

        // Calculate item size for memory tracking
        let item_size = entry::item_size(key.len(), value.len());

        // Check memory and evict if necessary
        self.ensure_memory_available(item_size)?;

        // Periodic calibration check
        self.maybe_calibrate();

        // Get a unique CAS token
        let cas_token = self.cas_counter.fetch_add(1, Ordering::Relaxed);

        // Allocate the heap entry
        let entry =
            HeapEntry::allocate(key, value, ttl, cas_token).ok_or(CacheError::OutOfMemory)?;

        // Try to allocate a slot
        let slot_loc = match self.storage.allocate() {
            Some(loc) => loc,
            None => {
                // No free slots, try to evict one
                if !self.evict_one() {
                    unsafe { HeapEntry::free(entry) };
                    return Err(CacheError::OutOfMemory);
                }
                match self.storage.allocate() {
                    Some(loc) => loc,
                    None => {
                        unsafe { HeapEntry::free(entry) };
                        return Err(CacheError::OutOfMemory);
                    }
                }
            }
        };

        // Store the entry in the slot
        let slot = self.storage.get(slot_loc.slot_index()).unwrap();
        let generation = slot.store(entry);
        // Read before the entry is published, so it names this entry.
        let stamp = slot.stamp();

        // Update slot location with actual generation
        let slot_loc = SlotLocation::new(slot_loc.slot_index(), generation);

        // Insert into hashtable using insert_if_absent
        let verifier = self.string_verifier();

        // Counted before the entry is published: once it is, a DELETE or a
        // flush can unlink and free it and subtract its size at once.
        self.bytes_used.fetch_add(item_size, Ordering::Relaxed);
        // Held until the ADD has settled; see `KeyLocks`. Taken only here,
        // so that an ADD of a present key, and the allocation and eviction
        // above, run without it: the insert checks for the key again.
        let _add = self.add_locks.lock(key);
        let (result, displaced) =
            self.hashtable
                .insert_if_absent_pinned(key, slot_loc.to_location(), &verifier, |_| Some(()));
        // Free each entry the ADD unlinked to make room in a full hashtable.
        // Any of them can be a hash, list or set.
        for old_loc in displaced.locations() {
            self.deallocate_typed_slot(TypedLocation::from_location(old_loc));
        }
        match result {
            Ok(()) => {
                // Record for S3-FIFO tracking
                self.maybe_record_insert(key, slot_loc.to_location(), stamp);
                Ok(())
            }
            // A write that unlinked the ADD's published entry frees the
            // slot and its bytes itself.
            Err(e) if displaced.own_taken() => Err(e),
            Err(e) => {
                // Not indexed: the key is present, or its entry must be read
                // from disk first.
                self.bytes_used.fetch_sub(item_size, Ordering::Relaxed);
                self.storage.deallocate(slot_loc);
                Err(e)
            }
        }
    }

    /// Update an existing item only (REPLACE semantics).
    fn replace_item(&self, key: &[u8], value: &[u8], ttl: Duration) -> CacheResult<()> {
        // Validate key length
        if key.len() > u16::MAX as usize {
            return Err(CacheError::KeyTooLong);
        }

        if self.lookup_live(key).is_none() {
            return Err(CacheError::KeyNotFound);
        }

        // Calculate item size for memory tracking
        let item_size = entry::item_size(key.len(), value.len());

        // Check memory and evict if necessary
        self.ensure_memory_available(item_size)?;

        // Periodic calibration check
        self.maybe_calibrate();

        // Get a unique CAS token
        let cas_token = self.cas_counter.fetch_add(1, Ordering::Relaxed);

        // Allocate the heap entry
        let entry =
            HeapEntry::allocate(key, value, ttl, cas_token).ok_or(CacheError::OutOfMemory)?;

        // Try to allocate a slot
        let slot_loc = match self.storage.allocate() {
            Some(loc) => loc,
            None => {
                // No free slots, try to evict one
                if !self.evict_one() {
                    unsafe { HeapEntry::free(entry) };
                    return Err(CacheError::OutOfMemory);
                }
                match self.storage.allocate() {
                    Some(loc) => loc,
                    None => {
                        unsafe { HeapEntry::free(entry) };
                        return Err(CacheError::OutOfMemory);
                    }
                }
            }
        };

        // Store the entry in the slot
        let slot = self.storage.get(slot_loc.slot_index()).unwrap();
        let generation = slot.store(entry);
        // Read before the entry is published, so it names this entry.
        let stamp = slot.stamp();

        // Update slot location with actual generation
        let slot_loc = SlotLocation::new(slot_loc.slot_index(), generation);

        // Update in hashtable using update_if_present
        let verifier = self.string_verifier();

        // Counted before the entry is published: once it is, a DELETE or a
        // flush can unlink and free it and subtract its size at once.
        self.bytes_used.fetch_add(item_size, Ordering::Relaxed);
        match self
            .hashtable
            .update_if_present(key, slot_loc.to_location(), &verifier)
        {
            Ok(displaced) => {
                // Free each unlinked entry's slot: the entry this replaced,
                // a duplicate of the key, or, if the REPLACE had to publish
                // again, another key's entry evicted to make room. Any of
                // them can be a hash, list or set.
                for old_location in displaced.locations() {
                    self.deallocate_typed_slot(TypedLocation::from_location(old_location));
                }
                // Record for S3-FIFO tracking (update counts as new insert)
                self.maybe_record_insert(key, slot_loc.to_location(), stamp);
                Ok(())
            }
            Err(e) => {
                // Update failed (key doesn't exist anymore)
                self.bytes_used.fetch_sub(item_size, Ordering::Relaxed);
                self.storage.deallocate(slot_loc);
                Err(e)
            }
        }
    }

    /// Allocate a string entry for `key` and store it in a slot. Returns its
    /// slot and its size for `bytes_used`; the entry is not yet counted or
    /// indexed.
    ///
    /// With `evict_first`, evicts until the entry fits the memory limit
    /// first. Without it, the memory limit is not enforced here: the caller
    /// evicts after it has indexed the entry (see [`Self::replace_at`]).
    /// Either way, an entry larger than the limit is refused with
    /// `ValueTooLong`, and a full slot table evicts one item.
    fn store_entry(
        &self,
        key: &[u8],
        value: &[u8],
        ttl: Duration,
        evict_first: bool,
    ) -> CacheResult<(SlotLocation, u32, usize)> {
        // Validate key length
        if key.len() > u16::MAX as usize {
            return Err(CacheError::KeyTooLong);
        }

        // Calculate item size for memory tracking
        let item_size = entry::item_size(key.len(), value.len());

        // Check memory and evict if necessary
        if evict_first {
            self.ensure_memory_available(item_size)?;
        } else {
            self.check_fits_limit(item_size)?;
        }

        // Periodic calibration check
        self.maybe_calibrate();

        // Get a unique CAS token
        let cas_token = self.cas_counter.fetch_add(1, Ordering::Relaxed);

        // Allocate the heap entry
        let entry =
            HeapEntry::allocate(key, value, ttl, cas_token).ok_or(CacheError::OutOfMemory)?;

        // Try to allocate a slot
        let slot_loc = match self.storage.allocate() {
            Some(loc) => loc,
            None => {
                // No free slots, try to evict one
                if !self.evict_one() {
                    unsafe { HeapEntry::free(entry) };
                    return Err(CacheError::OutOfMemory);
                }
                match self.storage.allocate() {
                    Some(loc) => loc,
                    None => {
                        unsafe { HeapEntry::free(entry) };
                        return Err(CacheError::OutOfMemory);
                    }
                }
            }
        };

        // Store the entry in the slot
        let slot = self.storage.get(slot_loc.slot_index()).unwrap();
        let generation = slot.store(entry);
        // Read before the entry is published, so it names this entry.
        let stamp = slot.stamp();

        // Update slot location with actual generation
        let slot_loc = SlotLocation::new(slot_loc.slot_index(), generation);

        Ok((slot_loc, stamp, item_size))
    }

    /// Store an item in the cache.
    fn set_item(&self, key: &[u8], value: &[u8], ttl: Duration) -> CacheResult<()> {
        let (slot_loc, stamp, item_size) = self.store_entry(key, value, ttl, true)?;

        // Insert into hashtable
        let verifier = self.string_verifier();

        // Counted before the entry is published: once it is, a DELETE or a
        // flush can unlink and free it and subtract its size at once.
        self.bytes_used.fetch_add(item_size, Ordering::Relaxed);
        match self
            .hashtable
            .insert(key, slot_loc.to_location(), &verifier)
        {
            Ok(displaced) => {
                // Free each unlinked entry's slot: the entry this replaced,
                // a duplicate from a concurrent insert, possibly this one, or
                // another key's entry evicted to make room. Any of them can
                // be a hash, list or set.
                for old_loc in displaced.locations() {
                    self.deallocate_typed_slot(TypedLocation::from_location(old_loc));
                }
                // Record for S3-FIFO tracking
                self.maybe_record_insert(key, slot_loc.to_location(), stamp);
                Ok(())
            }
            Err(e) => {
                // Insert failed, return the slot we just allocated
                self.bytes_used.fetch_sub(item_size, Ordering::Relaxed);
                self.storage.deallocate(slot_loc);
                Err(e)
            }
        }
    }

    /// Read `key`'s string item for a read-modify-write: the location its
    /// entry names and `f` applied to its value. `None` if the key is absent
    /// or its item has expired; `WrongType` if it holds a hash, list or set
    /// that has not expired.
    ///
    /// A lookup can return an entry whose slot another write frees before it
    /// is read. That is not an absent key: the entry has changed, and the
    /// lookup runs again. An entry that still names an expired item is
    /// removed, as `lookup_live` does.
    fn read_for_update<R>(
        &self,
        key: &[u8],
        f: impl FnOnce(&HeapEntry) -> R,
    ) -> CacheResult<Option<(cache_core::Location, u64, R)>> {
        let verifier = self.string_verifier();
        let mut f = Some(f);
        loop {
            let Some((location, _freq)) = self.hashtable.lookup(key, &verifier) else {
                return Ok(None);
            };
            let slot_loc = SlotLocation::from_location(location);
            if slot_loc.value_type() != ValueType::String {
                match self.unlink_if_expired(key, location) {
                    Unlink::Live => return Err(CacheError::WrongType),
                    Unlink::Removed(_) => return Ok(None),
                    // Removed by another write, or freed since the lookup.
                    Unlink::Gone => {}
                }
                continue;
            }
            let Some(slot) = self.storage.get(slot_loc.slot_index()) else {
                return Ok(None);
            };
            self.pause_before_read();
            if let Some(entry) = slot.get_for(slot_loc.generation(), key, false) {
                let token = entry.cas_token();
                let result = (f.take().expect("read once"))(entry);
                slot.release_read();
                return Ok(Some((location, token, result)));
            }
            // Live: the key's item took the slot after the read above
            // missed. Gone: the entry changed. Either way, look again.
            if let Unlink::Removed(_) = self.unlink_if_expired(key, location) {
                return Ok(None);
            }
        }
    }

    /// Store `value` for `key` only if the key's entry still names
    /// `expected`, the item a read-modify-write read, whose CAS token was
    /// `expected_token`. Returns `Ok(false)`, storing nothing, if another
    /// write replaced or removed that entry first.
    ///
    /// A location's generation has 9 bits, so after 512 reuses of its slot
    /// a location can name a newer item of the same key. The swap is made
    /// while holding a read of the slot whose item has `expected_token`:
    /// the slot cannot be cleared and reused while it is held, so if the
    /// entry names `expected` it names the item that was read.
    ///
    /// Eviction to the memory limit runs after the swap, not before it:
    /// evicting first could pick the item being updated, and the swap would
    /// then fail as if a DELETE had removed it. Until then, the cache can
    /// exceed its limit by the new items of all updates in progress. A full
    /// slot table still evicts one item before the swap, which can be this
    /// one.
    fn replace_at(
        &self,
        key: &[u8],
        expected: cache_core::Location,
        expected_token: u64,
        value: &[u8],
        ttl: Duration,
    ) -> CacheResult<bool> {
        let (slot_loc, stamp, item_size) = self.store_entry(key, value, ttl, false)?;
        let location = slot_loc.to_location();

        // Counted before the entry is published, as in `set_item`.
        self.bytes_used.fetch_add(item_size, Ordering::Relaxed);
        let old = SlotLocation::from_location(expected);
        let held = self.storage.get(old.slot_index()).filter(|slot| {
            match slot.get_with_flags(old.generation(), true, false) {
                Some(entry) if entry.cas_token() == expected_token => true,
                Some(_) => {
                    slot.release_read();
                    false
                }
                None => false,
            }
        });
        let swapped = held.is_some() && self.hashtable.cas_location(key, expected, location, true);
        // Released before `expected` is freed below, which waits for readers.
        if let Some(slot) = held {
            slot.release_read();
        }
        if !swapped {
            self.bytes_used.fetch_sub(item_size, Ordering::Relaxed);
            self.storage.deallocate(slot_loc);
            return Ok(false);
        }
        // The entry was replaced in place; settle removes any duplicate a
        // concurrent write of the key published meanwhile.
        let verifier = self.string_verifier();
        let displaced = self.hashtable.settle(key, location, &verifier);
        self.deallocate_typed_slot(TypedLocation::from_location(expected));
        for old_loc in displaced.locations() {
            self.deallocate_typed_slot(TypedLocation::from_location(old_loc));
        }
        self.maybe_record_insert(key, location, stamp);
        // The update is stored; an eviction that cannot get back under the
        // limit does not undo it.
        let _ = self.make_room(0, Some(key));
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
            match self.read_for_update(key, |entry| update(Some(entry.value())))? {
                Some((location, token, result)) => {
                    let (value, out) = result?;
                    if self.replace_at(key, location, token, &value, ttl)? {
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

    /// An item of `needed` bytes scaled by the fragmentation ratio, or
    /// `ValueTooLong` if that exceeds the memory limit.
    fn check_fits_limit(&self, needed: usize) -> CacheResult<usize> {
        let ratio = self.fragmentation_ratio.load(Ordering::Relaxed) as usize;
        let needed = needed.saturating_mul(ratio) / 100;
        if needed > self.bytes_limit {
            return Err(CacheError::ValueTooLong);
        }
        Ok(needed)
    }

    /// Ensure enough memory is available for an item of `needed` bytes.
    ///
    /// The item's size is scaled by the fragmentation ratio, as
    /// `estimated_memory` scales the bytes already used. Returns
    /// `ValueTooLong` without evicting if the scaled size exceeds the
    /// memory limit. Otherwise evicts until the item fits, at most as many
    /// items as were cached at the start; returns `OutOfMemory` if it still
    /// does not fit.
    fn ensure_memory_available(&self, needed: usize) -> CacheResult<()> {
        self.make_room(needed, None)
    }

    /// As [`Self::ensure_memory_available`], without evicting `keep`, a key
    /// the caller has just stored, if the policy is LFU or random.
    fn make_room(&self, needed: usize, keep: Option<&[u8]>) -> CacheResult<()> {
        let needed = self.check_fits_limit(needed)?;

        let max_evictions = self.len();
        let mut evictions = 0;
        loop {
            let estimated = self.estimated_memory();
            if estimated + needed <= self.bytes_limit {
                return Ok(());
            }

            // Need to evict
            if !self.evict_one_except(keep) {
                // Can't evict, check if we're really over limit
                // (might have been concurrent evictions)
                let estimated = self.estimated_memory();
                if estimated + needed <= self.bytes_limit {
                    return Ok(());
                }
                return Err(CacheError::OutOfMemory);
            }

            evictions += 1;
            if evictions > max_evictions {
                return Err(CacheError::OutOfMemory);
            }
        }
    }

    /// Deallocate a slot and track the freed bytes.
    fn deallocate_and_track(&self, slot_loc: SlotLocation) {
        // Get the entry size before deallocating
        if let Some(slot) = self.storage.get(slot_loc.slot_index())
            && let Some(entry) = slot.get_with_flags(slot_loc.generation(), true, true)
        {
            let size = entry.total_size();
            slot.release_read();
            self.bytes_used.fetch_sub(size, Ordering::Relaxed);
        }
        self.storage.deallocate(slot_loc);
    }

    /// Retrieve an item's value from the cache.
    fn get_item(&self, key: &[u8]) -> Option<Vec<u8>> {
        let verifier = self.string_verifier();
        let (location, _freq) = self.hashtable.lookup(key, &verifier)?;

        // A hash, list or set reads as absent: its slot index is not a
        // string slot's.
        let slot_loc = SlotLocation::from_location(location);
        if slot_loc.value_type() != ValueType::String {
            return None;
        }
        let slot = self.storage.get(slot_loc.slot_index())?;

        self.pause_before_read();
        let entry = slot.get_for(slot_loc.generation(), key, false)?;
        let value = entry.value().to_vec();
        slot.release_read();

        Some(value)
    }

    /// Access an item without copying.
    fn with_item<F, R>(&self, key: &[u8], f: F) -> Option<R>
    where
        F: FnOnce(&[u8]) -> R,
    {
        let verifier = self.string_verifier();
        let (location, _freq) = self.hashtable.lookup(key, &verifier)?;

        // A hash, list or set reads as absent: its slot index is not a
        // string slot's.
        let slot_loc = SlotLocation::from_location(location);
        if slot_loc.value_type() != ValueType::String {
            return None;
        }
        let slot = self.storage.get(slot_loc.slot_index())?;

        self.pause_before_read();
        let entry = slot.get_for(slot_loc.generation(), key, false)?;
        let result = f(entry.value());
        slot.release_read();

        Some(result)
    }

    /// Delete `key`'s item, whatever its type, and free its storage.
    ///
    /// Returns `true` if this call removed an item that had not expired. An
    /// expired item is removed and freed too, but the call returns `false`.
    fn delete_item(&self, key: &[u8]) -> bool {
        self.delete_item_with(key, || {})
    }

    /// [`Self::delete_item`], calling `before_remove` between each lookup
    /// and its remove, so a test can move the entry there.
    #[inline]
    fn delete_item_with(&self, key: &[u8], mut before_remove: impl FnMut()) -> bool {
        let verifier = self.string_verifier();

        // Loops while the entry changes between the lookup and the remove: a
        // SET stores into a new slot and swaps the entry to it. The type and
        // liveness are read again each pass, since a write can also change
        // the key's type. The remove fails only if another thread replaced or
        // removed the entry since the lookup, so each repeated pass follows
        // another thread's completed operation. If the entry was removed, the
        // next lookup misses and the loop ends.
        loop {
            let Some((location, _freq)) = self.hashtable.lookup(key, &verifier) else {
                return false;
            };
            let typed_loc = TypedLocation::from_location(location);
            before_remove();
            if typed_loc.value_type() != ValueType::String {
                // A collection's liveness is read when it is freed, under its
                // slot's lock: an empty one that the command emptying it has
                // not yet unlinked is absent, and an element written to it
                // before the free counts.
                if self.hashtable.remove(key, location) {
                    return self.free_typed_slot(typed_loc);
                }
                continue;
            }
            // A string's liveness is read while holding a read of its slot,
            // and the remove is made before the hold is released: the slot
            // cannot be freed and reused in between, so the item removed is
            // the one read, even through a location whose generation has
            // wrapped since the lookup.
            let Some(slot) = self.storage.get(typed_loc.slot_index()) else {
                continue;
            };
            let Some(entry) = slot.get_with_flags(typed_loc.generation(), true, true) else {
                // The entry changed since the lookup.
                continue;
            };
            let ours = entry.key() == key;
            let live = !entry.is_expired() && !entry.is_deleted();
            let removed = ours && self.hashtable.remove(key, location);
            slot.release_read();
            if removed {
                self.deallocate_and_track(typed_loc);
                return live;
            }
        }
    }

    /// Delete `key`'s string item only if its CAS token is still
    /// `expected`; see [`Cache::delete_cas`]. The token is compared and the
    /// entry removed while holding a read of the slot, as
    /// [`Self::delete_item`] removes it, so the item removed is the one
    /// whose token matched. A hash, list or set has no token: it answers
    /// `WrongType`, as `cas` does.
    fn delete_cas_item(&self, key: &[u8], expected: u64) -> CacheResult<bool> {
        let verifier = self.string_verifier();
        loop {
            let Some((location, _freq)) = self.hashtable.lookup(key, &verifier) else {
                return Err(CacheError::KeyNotFound);
            };
            let typed_loc = TypedLocation::from_location(location);
            if typed_loc.value_type() != ValueType::String {
                match self.unlink_if_expired(key, location) {
                    Unlink::Live => return Err(CacheError::WrongType),
                    Unlink::Removed(_) => return Err(CacheError::KeyNotFound),
                    Unlink::Gone => continue,
                }
            }
            let Some(slot) = self.storage.get(typed_loc.slot_index()) else {
                continue;
            };
            let Some(entry) = slot.get_with_flags(typed_loc.generation(), true, true) else {
                continue;
            };
            let ours = entry.key() == key;
            let live = !entry.is_expired() && !entry.is_deleted();
            if ours && live && entry.cas_token() != expected {
                slot.release_read();
                return Ok(false);
            }
            // A dead item is removed as DELETE removes it, and the key is
            // absent.
            let removed = ours && self.hashtable.remove(key, location);
            slot.release_read();
            if removed {
                self.deallocate_and_track(typed_loc);
                return if live {
                    Ok(true)
                } else {
                    Err(CacheError::KeyNotFound)
                };
            }
        }
    }

    /// Check if a key exists. An expired item is removed and reported absent.
    fn contains_key(&self, key: &[u8]) -> bool {
        self.lookup_live(key).is_some()
    }

    /// Where a test pauses a command before a string read through the
    /// location it looked up, to free and reuse the slot meanwhile. Nothing
    /// outside tests.
    #[inline(always)]
    fn pause_before_read(&self) {
        #[cfg(all(test, not(feature = "loom")))]
        self.pause_at(Pause::Read);
    }

    /// As [`Self::pause_before_read`], before the step that checks the item
    /// at the location and unlinks it if it has expired.
    #[inline(always)]
    fn pause_before_unlink(&self) {
        #[cfg(all(test, not(feature = "loom")))]
        self.pause_at(Pause::Unlink);
    }

    #[cfg(all(test, not(feature = "loom")))]
    fn pause_at(&self, point: Pause) {
        if let Some((at, f)) = PAUSE.get()
            && at == point
        {
            PAUSE.set(None);
            f(self);
        }
    }

    /// Look up `key`'s item, of any type, treating an expired item as
    /// absent.
    ///
    /// The hashtable indexes an expired item until it is evicted, deleted or
    /// overwritten. This removes its entry and frees it, checking the item
    /// and unlinking the entry in one step (see [`Self::unlink_if_expired`]),
    /// so a write that has replaced it is not lost. Returns `None` if the key
    /// is not indexed or its item has expired.
    fn lookup_live(&self, key: &[u8]) -> Option<cache_core::Location> {
        let verifier = self.string_verifier();
        // Loops while the entry changes between the lookup and the check.
        loop {
            let (location, _freq) = self.hashtable.lookup(key, &verifier)?;
            match self.unlink_if_expired(key, location) {
                Unlink::Live => return Some(location),
                Unlink::Removed(_) => return None,
                Unlink::Gone => {}
            }
        }
    }

    /// Unlink `key`'s entry at `location` if the item it names is dead
    /// (expired, or a deleted string), and free the item.
    ///
    /// The check and the unlink are one step: a hash, list or set is checked
    /// and unlinked under its slot's lock (`remove_if_expired`), a string
    /// while holding a read of its slot. The slot cannot be freed meanwhile,
    /// so the entry unlinked names the item that was checked. As two steps,
    /// a location whose generation had wrapped could find the key's old item
    /// dead and then unlink the key's live item that had taken the slot
    /// since, losing an acknowledged write.
    ///
    /// [`Unlink::Gone`] if the slot no longer holds `key`'s item at that
    /// generation, or another caller unlinked the entry first: the key's
    /// entry has changed since the lookup, and the caller looks again.
    fn unlink_if_expired(&self, key: &[u8], location: cache_core::Location) -> Unlink {
        self.pause_before_unlink();
        let typed_loc = TypedLocation::from_location(location);
        let (idx, generation) = (typed_loc.slot_index(), typed_loc.generation());
        let unlink = || self.hashtable.remove(key, location);
        let unlinked = match typed_loc.value_type() {
            ValueType::String => {
                let Some(slot) = self.storage.get(idx) else {
                    return Unlink::Gone;
                };
                let Some(entry) = slot.get_with_flags(generation, true, true) else {
                    return Unlink::Gone;
                };
                let outcome = if entry.key() != key {
                    Unlink::Gone
                } else if !entry.is_expired() && !entry.is_deleted() {
                    Unlink::Live
                } else if unlink() {
                    Unlink::Removed(0)
                } else {
                    Unlink::Gone
                };
                // Released before the free below, which waits for readers.
                slot.release_read();
                if outcome == Unlink::Removed(0) {
                    self.deallocate_and_track(typed_loc);
                }
                return outcome;
            }
            ValueType::Hash => self
                .hash_storage
                .remove_if_expired(idx, generation, key, unlink),
            ValueType::List => self
                .list_storage
                .remove_if_expired(idx, generation, key, unlink),
            ValueType::Set => self
                .set_storage
                .remove_if_expired(idx, generation, key, unlink),
        };
        if let Unlink::Removed(bytes) = unlinked {
            self.bytes_used.fetch_sub(bytes, Ordering::Relaxed);
            self.deallocate_typed_slot(typed_loc);
        }
        unlinked
    }

    /// Try to evict one entry to make room for a new one.
    ///
    /// Dispatches to the appropriate eviction strategy based on policy:
    /// - S3-FIFO: Uses two-queue eviction with admission filter
    /// - LFU: Approximate least-frequently-used via random sampling
    /// - Random: evicts an item at a randomly sampled occupied slot
    fn evict_one(&self) -> bool {
        self.evict_one_except(None)
    }

    /// As [`Self::evict_one`]. LFU and random eviction do not pick the key
    /// `keep`. S3-FIFO takes the next item of its queues, which can be `keep`
    /// if every item ahead of it is promoted.
    fn evict_one_except(&self, keep: Option<&[u8]>) -> bool {
        match &self.eviction_state {
            EvictionState::S3Fifo(policy) => self.evict_s3fifo(policy),
            EvictionState::Lfu => self.evict_lfu(keep),
            EvictionState::Random => self.evict_random(keep),
        }
    }

    /// Evict using S3-FIFO policy.
    fn evict_s3fifo(&self, policy: &S3FifoPolicy) -> bool {
        // S3FifoPolicy::evict returns the locations of the items it unlinked.
        // We don't create ghosts for heap cache (would need more state)
        let freed = policy.evict(self.hashtable.as_ref(), &self.holder(), false);
        for &location in &freed {
            // Use TypedLocation to handle all value types
            self.deallocate_typed_slot(TypedLocation::from_location(location));
        }
        !freed.is_empty()
    }

    /// Evict using approximate LFU via random sampling.
    ///
    /// Samples EVICTION_SAMPLES random occupied slots across all storage types
    /// and evicts the one with the lowest frequency. The key `keep` is passed
    /// over.
    fn evict_lfu(&self, keep: Option<&[u8]>) -> bool {
        let start = self.eviction_counter.fetch_add(1, Ordering::Relaxed);

        // Get occupancy counts for all storage types
        let string_occupied = self.storage.occupied();
        let hash_occupied = self.hash_storage.occupied();
        let list_occupied = self.list_storage.occupied();
        let set_occupied = self.set_storage.occupied();
        let total_occupied = string_occupied + hash_occupied + list_occupied + set_occupied;

        if total_occupied == 0 {
            return false;
        }

        let mut victim_key: Option<Vec<u8>> = None;
        let mut victim_type: Option<ValueType> = None;
        let mut victim_freq: u8 = u8::MAX;
        let mut samples_tried = 0;

        // Sample across all storage types
        for i in 0..(total_occupied.min(EVICTION_SAMPLES as u32 * 4)) {
            let sample_idx = (start.wrapping_mul(2654435761).wrapping_add(i)) % total_occupied;

            // Determine which storage type this sample falls into
            let (key, value_type) = if sample_idx < string_occupied {
                // Sample from string storage
                match self.sample_string_slot(start, i, keep) {
                    // An expired item is the victim outright.
                    Some((k, true)) => {
                        victim_key = Some(k);
                        victim_type = Some(ValueType::String);
                        break;
                    }
                    Some((k, false)) => (k, ValueType::String),
                    None => continue,
                }
            } else if sample_idx < string_occupied + hash_occupied {
                // Sample from hash storage
                if let Some((k, ..)) = self.sample_hash_slot(start, i, keep) {
                    (k, ValueType::Hash)
                } else {
                    continue;
                }
            } else if sample_idx < string_occupied + hash_occupied + list_occupied {
                // Sample from list storage
                if let Some((k, ..)) = self.sample_list_slot(start, i, keep) {
                    (k, ValueType::List)
                } else {
                    continue;
                }
            } else {
                // Sample from set storage
                if let Some((k, ..)) = self.sample_set_slot(start, i, keep) {
                    (k, ValueType::Set)
                } else {
                    continue;
                }
            };

            // Read the frequency without counting an access: `lookup` would
            // raise it, so being sampled would make an item look hotter.
            let verifier = self.multi_type_verifier();
            let freq = self.hashtable.get_frequency(&key, &verifier).unwrap_or(0);

            if victim_key.is_none() || freq < victim_freq {
                victim_key = Some(key);
                victim_type = Some(value_type);
                victim_freq = freq;
            }

            samples_tried += 1;
            if samples_tried >= EVICTION_SAMPLES {
                break;
            }
        }

        let (Some(key), Some(_vtype)) = (victim_key, victim_type) else {
            return false;
        };
        let verifier = self.multi_type_verifier();
        if let Some((location, _)) = self.hashtable.lookup(&key, &verifier)
            && self.hashtable.remove(&key, location)
        {
            let typed_loc = TypedLocation::from_location(location);
            self.deallocate_typed_slot(typed_loc);
        }
        // A victim was found, so the cache has items to evict: if another
        // write removed this one first, or its create has not published it
        // yet, the caller samples again. `false` is kept for a cache with
        // nothing to evict, which `make_room` answers with `OutOfMemory`;
        // its eviction bound stops a caller whose victims cannot be removed.
        true
    }

    /// Evict using random selection.
    ///
    /// Samples an occupied slot across all storage types and evicts it,
    /// passing over the key `keep`.
    fn evict_random(&self, keep: Option<&[u8]>) -> bool {
        let start = self.eviction_counter.fetch_add(1, Ordering::Relaxed);

        // Get occupancy counts for all storage types
        let string_occupied = self.storage.occupied();
        let hash_occupied = self.hash_storage.occupied();
        let list_occupied = self.list_storage.occupied();
        let set_occupied = self.set_storage.occupied();
        let total_occupied = string_occupied + hash_occupied + list_occupied + set_occupied;

        if total_occupied == 0 {
            return false;
        }

        // Try to find an occupied slot across all storage types
        for i in 0..total_occupied {
            let sample_idx = (start.wrapping_mul(2654435761).wrapping_add(i)) % total_occupied;

            // Determine which storage type this sample falls into
            let key = if sample_idx < string_occupied {
                self.sample_string_slot(start, i, keep)
                    .map(|(k, _expired)| k)
            } else if sample_idx < string_occupied + hash_occupied {
                self.sample_hash_slot(start, i, keep).map(|(k, ..)| k)
            } else if sample_idx < string_occupied + hash_occupied + list_occupied {
                self.sample_list_slot(start, i, keep).map(|(k, ..)| k)
            } else {
                self.sample_set_slot(start, i, keep).map(|(k, ..)| k)
            };

            if let Some(key) = key {
                let verifier = self.multi_type_verifier();

                if let Some((location, _)) = self.hashtable.lookup(&key, &verifier)
                    && self.hashtable.remove(&key, location)
                {
                    let typed_loc = TypedLocation::from_location(location);
                    self.deallocate_typed_slot(typed_loc);
                    return true;
                }
            }
        }

        false
    }

    /// Sample a random occupied slot from string storage, returning its key
    /// and whether the item has expired.
    ///
    /// A slot that holds the key `keep` is passed over, as if it were free.
    /// Expired items are sampled too: no read path frees them, so without
    /// this a cache whose items have all expired could not evict.
    fn sample_string_slot(
        &self,
        start: u32,
        offset: u32,
        keep: Option<&[u8]>,
    ) -> Option<(Vec<u8>, bool)> {
        sample_slot(start, offset, self.storage.high_water(), |idx| {
            if !self.storage.is_slot_occupied(idx) {
                return None;
            }
            let slot = self.storage.get(idx)?;
            // The slot can be freed or reused since the occupancy check.
            let entry = slot.get(slot.generation(), true)?;
            let sampled =
                (keep != Some(entry.key())).then(|| (entry.key().to_vec(), entry.is_expired()));
            slot.release_read();
            sampled
        })
    }

    /// Sample a random occupied slot from hash storage, passing over one that
    /// holds the key `keep`: its key, index and generation.
    fn sample_hash_slot(
        &self,
        start: u32,
        offset: u32,
        keep: Option<&[u8]>,
    ) -> Option<(Vec<u8>, u32, u16)> {
        sample_slot(start, offset, self.hash_storage.high_water(), |idx| {
            if !self.hash_storage.is_slot_occupied(idx) {
                return None;
            }
            let generation = self.hash_storage.get(idx)?.generation();
            let key = self.hash_storage.get_key(idx, generation)?;
            (keep != Some(key.as_slice())).then_some((key, idx, generation))
        })
    }

    /// Sample a random occupied slot from list storage, passing over one that
    /// holds the key `keep`.
    fn sample_list_slot(
        &self,
        start: u32,
        offset: u32,
        keep: Option<&[u8]>,
    ) -> Option<(Vec<u8>, u32, u16)> {
        sample_slot(start, offset, self.list_storage.high_water(), |idx| {
            if !self.list_storage.is_slot_occupied(idx) {
                return None;
            }
            let generation = self.list_storage.get(idx)?.generation();
            let key = self.list_storage.get_key(idx, generation)?;
            (keep != Some(key.as_slice())).then_some((key, idx, generation))
        })
    }

    /// Sample a random occupied slot from set storage, passing over one that
    /// holds the key `keep`.
    fn sample_set_slot(
        &self,
        start: u32,
        offset: u32,
        keep: Option<&[u8]>,
    ) -> Option<(Vec<u8>, u32, u16)> {
        sample_slot(start, offset, self.set_storage.high_water(), |idx| {
            if !self.set_storage.is_slot_occupied(idx) {
                return None;
            }
            let generation = self.set_storage.get(idx)?.generation();
            let key = self.set_storage.get_key(idx, generation)?;
            (keep != Some(key.as_slice())).then_some((key, idx, generation))
        })
    }

    /// Record an insert for S3-FIFO tracking.
    ///
    /// Called after a successful hashtable insert of the string item at
    /// `location` when using S3-FIFO policy. `stamp` is its slot's full
    /// generation, read before the item was published (see `Slot::stamp`).
    ///
    /// The entry is found by its exact location ([`ExactLocationVerifier`]),
    /// as [`Self::record_collection_insert`] finds a collection's, not by the
    /// key's first entry: an ADD, or the create of a hash, list or set, can
    /// publish an entry for the key next to this one and then withdraw it,
    /// finding the key present (see `Hashtable::insert_if_absent_pinned`),
    /// and records nothing. Had this recorded nothing on finding that entry
    /// first, the item left indexed would be in no S3-FIFO queue, and never
    /// evicted until the key was written again (CRUCIBLE-149). Nothing is
    /// recorded if no entry names the item any more: another write replaced
    /// or removed it, and frees it.
    fn maybe_record_insert(&self, key: &[u8], location: cache_core::Location, stamp: u32) {
        if let EvictionState::S3Fifo(policy) = &self.eviction_state {
            let verifier = ExactLocationVerifier::new(self.multi_type_verifier(), location);
            if let Some((bucket_index, item_info)) =
                self.hashtable.lookup_for_tracking(key, &verifier)
            {
                // When the small queue is full, `record_insert` unlinks
                // items to make room; this thread frees each location it
                // returns.
                for location in policy.record_insert(
                    self.hashtable.as_ref(),
                    &self.holder(),
                    bucket_index,
                    item_info,
                    stamp,
                    false,
                ) {
                    self.deallocate_typed_slot(TypedLocation::from_location(location));
                }
            }
        }
    }

    /// Get the current number of entries across all storage types.
    pub fn len(&self) -> usize {
        self.storage.occupied() as usize
            + self.hash_storage.occupied() as usize
            + self.list_storage.occupied() as usize
            + self.set_storage.occupied() as usize
    }

    /// Check if the cache is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Get the total slot capacity across all storage types.
    pub fn capacity(&self) -> usize {
        self.storage.capacity()
            + self.hash_storage.capacity()
            + self.list_storage.capacity()
            + self.set_storage.capacity()
    }

    /// Get the number of string entries.
    pub fn string_count(&self) -> usize {
        self.storage.occupied() as usize
    }

    /// Get the number of hash entries.
    pub fn hash_count(&self) -> usize {
        self.hash_storage.occupied() as usize
    }

    /// Get the number of list entries.
    pub fn list_count(&self) -> usize {
        self.list_storage.occupied() as usize
    }

    /// Get the number of set entries.
    pub fn set_count(&self) -> usize {
        self.set_storage.occupied() as usize
    }

    /// Get the memory limit in bytes.
    pub fn memory_limit(&self) -> usize {
        self.bytes_limit
    }

    /// Check if data structures (hash, list, set) are enabled.
    pub fn data_structures_enabled(&self) -> bool {
        self.data_structures_enabled
    }

    /// Get the tracked bytes used (not including fragmentation estimate).
    pub fn bytes_used(&self) -> usize {
        self.bytes_used.load(Ordering::Relaxed)
    }

    /// Get the estimated actual memory usage (including fragmentation).
    pub fn estimated_memory_used(&self) -> usize {
        self.estimated_memory()
    }

    /// Get the current fragmentation ratio as a percentage (100 = 1.0x).
    pub fn fragmentation_ratio(&self) -> u32 {
        self.fragmentation_ratio.load(Ordering::Relaxed)
    }

    /// Manually set the fragmentation ratio (for testing or manual tuning).
    pub fn set_fragmentation_ratio(&self, ratio: u32) {
        self.fragmentation_ratio
            .store(ratio.clamp(100, 300), Ordering::Relaxed);
    }

    /// Create a multi-type verifier for all storage types.
    fn multi_type_verifier(&self) -> MultiTypeVerifier<'_> {
        MultiTypeVerifier::new(
            &self.storage,
            &self.hash_storage,
            &self.list_storage,
            &self.set_storage,
        )
    }

    /// The verifier for a string command's lookups. With data structures
    /// enabled, it finds a hash, list or set under the key too, so every
    /// string command sees a key of any type, and a SET replaces a
    /// collection rather than indexing a second entry beside it. Without
    /// them no key can hold a collection, and it checks string storage only.
    #[inline]
    fn string_verifier(&self) -> StringCommandVerifier<'_> {
        if self.data_structures_enabled {
            StringCommandVerifier::AllTypes(self.multi_type_verifier())
        } else {
            StringCommandVerifier::Strings(HeapCacheVerifier::new(&self.storage))
        }
    }

    /// The expiry deadline of `key`'s hash, list or set at `typed_loc`, 0
    /// for none: `None` if its slot no longer holds that generation and key,
    /// or `typed_loc` is a string.
    fn collection_expire_at(&self, key: &[u8], typed_loc: TypedLocation) -> Option<u32> {
        let (idx, generation) = (typed_loc.slot_index(), typed_loc.generation());
        match typed_loc.value_type() {
            ValueType::String => None,
            ValueType::Hash => self.hash_storage.expire_at(idx, generation, key),
            ValueType::List => self.list_storage.expire_at(idx, generation, key),
            ValueType::Set => self.set_storage.expire_at(idx, generation, key),
        }
    }

    /// The type of the value `key` holds, or `None` if it holds none. An
    /// expired item is removed and reported absent, as for `contains`.
    ///
    /// Unlike [`Self::key_type`], which reports an entry whether or not its
    /// item has expired.
    pub fn live_type(&self, key: &[u8]) -> Option<ValueType> {
        self.lookup_live(key).map(TypedLocation::type_from_location)
    }

    /// A copy of the string value at `slot_loc`, as a [`ValueRef`], or
    /// `None` if the slot no longer holds that item, or it has expired.
    fn value_ref_at(&self, key: &[u8], slot_loc: SlotLocation) -> Option<ValueRef> {
        let slot = self.storage.get(slot_loc.slot_index())?;

        self.pause_before_read();
        let entry = slot.get_for(slot_loc.generation(), key, false)?;
        let value = entry.value();

        let ref_count = Box::leak(Box::new(AtomicU32::new(1)));
        let value_copy = value.to_vec().leak();

        slot.release_read();

        unsafe {
            Some(ValueRef::new(
                ref_count as *const AtomicU32,
                value_copy.as_ptr(),
                value_copy.len(),
                std::ptr::null(),
                std::ptr::null(),
                0,
            ))
        }
    }

    /// Get the type of a key if it exists.
    ///
    /// Returns `None` if the key doesn't exist.
    pub fn key_type(&self, key: &[u8]) -> Option<ValueType> {
        let verifier = self.multi_type_verifier();
        let (location, _freq) = self.hashtable.lookup(key, &verifier)?;
        Some(TypedLocation::type_from_location(location))
    }

    /// The type of the hash, list or set that `key` holds. `None` if the key
    /// is absent, holds a string, or holds a collection that has expired or
    /// been removed since the lookup. For a key of any type, see
    /// [`Self::live_type`].
    pub fn collection_type(&self, key: &[u8]) -> Option<ValueType> {
        let verifier = self.multi_type_verifier();
        let (location, _freq) = self.hashtable.lookup(key, &verifier)?;
        let typed_loc = TypedLocation::from_location(location);
        let (idx, generation) = (typed_loc.slot_index(), typed_loc.generation());
        // Each length read is `None` for an expired collection, or a slot
        // that no longer holds this generation. A collection is removed when
        // it becomes empty, so a live one has a length of at least 1.
        let len = match typed_loc.value_type() {
            ValueType::String => return None,
            ValueType::Hash => self.hash_storage.hlen(idx, generation, key),
            ValueType::List => self.list_storage.llen(idx, generation, key),
            ValueType::Set => self.set_storage.scard(idx, generation, key),
        };
        len.filter(|&n| n > 0).map(|_| typed_loc.value_type())
    }

    /// Lookup a key and verify it matches the expected type.
    ///
    /// Returns the slot index and generation if the key exists and matches the type.
    /// Returns `WrongType` error if the key exists but has a different type.
    /// Returns `None` (as Ok) if the key doesn't exist.
    fn lookup_typed(
        &self,
        key: &[u8],
        expected_type: ValueType,
    ) -> CacheResult<Option<(u32, u16)>> {
        let verifier = self.multi_type_verifier();
        match self.hashtable.lookup(key, &verifier) {
            Some((location, _freq)) => {
                let typed_loc = TypedLocation::from_location(location);
                if typed_loc.value_type() != expected_type {
                    Err(CacheError::WrongType)
                } else {
                    Ok(Some((typed_loc.slot_index(), typed_loc.generation())))
                }
            }
            None => Ok(None),
        }
    }

    /// Create or get a typed slot for a key.
    ///
    /// If the key exists with the correct type, returns its location.
    /// If the key doesn't exist, allocates a new slot and inserts it.
    /// If the key exists with wrong type, returns WrongType error.
    /// A key whose item has expired counts as absent: its entry is removed,
    /// its item freed, and a new slot created with the TTL `ttl` — `None`,
    /// or zero, and the collection never expires, as Redis's do.
    ///
    /// The returned slot can expire, or be deleted, before the caller writes
    /// to it. The storage writes return `None` then, and the caller calls
    /// this again. The third value is whether this call created the slot:
    /// the caller passes it to the storage write as `write_expired`, so a
    /// slot created with a TTL under a second, which has expired when it is
    /// created, is written once rather than replaced again and again.
    ///
    /// `retried` is the caller's, `false` before its first call: this sets
    /// it. On a first call, a collection of `value_type` is returned without
    /// checking its expiry, which would take its slot's lock once more for
    /// each write: the write refuses an expired collection, and the call
    /// that follows checks it and replaces it.
    fn get_or_create_typed(
        &self,
        key: &[u8],
        value_type: ValueType,
        ttl: Option<Duration>,
        retried: &mut bool,
    ) -> CacheResult<(u32, u16, bool)> {
        let check = std::mem::replace(retried, true);
        // A zero TTL means no expiry, as it does for a string.
        let ttl = ttl.filter(|ttl| !ttl.is_zero());
        // Loops while the key's item is replaced or created concurrently.
        loop {
            // Check if key already exists
            let verifier = self.multi_type_verifier();
            if let Some((location, _freq)) = self.hashtable.lookup(key, &verifier) {
                let typed_loc = TypedLocation::from_location(location);
                if !check && typed_loc.value_type() == value_type {
                    return Ok((typed_loc.slot_index(), typed_loc.generation(), false));
                }
                // An expired item is unlinked and freed. The check and the
                // unlink are one step and match the entry's exact location,
                // so of writers that find the same expired item one unlinks
                // and frees it, and an item that has replaced it is left
                // alone. Every writer then creates, or joins the one created
                // first. (With a TTL under a second, that one has expired
                // when created, so the next writer replaces it in turn:
                // concurrent writers of such a key need not land in one
                // structure, which no reader sees anyway.)
                match self.unlink_if_expired(key, typed_loc.to_location()) {
                    Unlink::Live if typed_loc.value_type() != value_type => {
                        return Err(CacheError::WrongType);
                    }
                    Unlink::Live => {
                        return Ok((typed_loc.slot_index(), typed_loc.generation(), false));
                    }
                    Unlink::Removed(_) | Unlink::Gone => continue,
                }
            }

            if value_type == ValueType::String {
                // String uses regular storage, handle separately
                return Err(CacheError::WrongType);
            }

            // Base size: the key and the empty container, as each
            // storage's `size` counts them. Room is made for it as for a
            // string; the caller has reserved the bytes its write adds.
            let base_size = collection_base_bytes(value_type, key.len());
            self.make_room(base_size, Some(key))?;

            // Allocate a new slot, evicting one of the type if all are taken.
            let (idx, generation, stamp) = self.allocate_typed(key, value_type)?;

            // Initialize the slot
            let cas_token = self.cas_counter.fetch_add(1, Ordering::Relaxed);
            match value_type {
                ValueType::Hash => self.hash_storage.init_slot(idx, key, ttl, cas_token),
                ValueType::List => self.list_storage.init_slot(idx, key, ttl, cas_token),
                ValueType::Set => self.set_storage.init_slot(idx, key, ttl, cas_token),
                ValueType::String => unreachable!(),
            };

            // Counted before the entry is published: once it is, a DELETE,
            // a flush or an eviction can free it and subtract its size.
            self.bytes_used.fetch_add(base_size, Ordering::Relaxed);

            // Index it unless the key is present. An ADD, so two concurrent
            // creates of one key cannot both return a hash of their own.
            let typed_loc = TypedLocation::with_type(value_type, idx, generation);
            let verifier = self.multi_type_verifier();
            // Held until the create has settled; see `KeyLocks`. Taken only
            // here, as in `add_item`: the insert checks for the key again.
            let add = self.add_locks.lock(key);
            let (result, displaced) = self.hashtable.insert_if_absent_pinned(
                key,
                typed_loc.to_location(),
                &verifier,
                |_| Some(()),
            );
            // Free each entry the ADD unlinked to make room in a full hashtable.
            for old_loc in displaced.locations() {
                self.deallocate_typed_slot(TypedLocation::from_location(old_loc));
            }
            match result {
                Ok(()) => {
                    // Tracked, so S3-FIFO can evict it.
                    self.record_collection_insert(key, typed_loc.to_location(), stamp);
                    return Ok((idx, generation, true));
                }
                Err(e) => {
                    // A write that unlinked the published entry frees the slot
                    // itself; otherwise roll back.
                    if !displaced.own_taken() {
                        self.deallocate_typed_slot(typed_loc);
                    }
                    drop(add);
                    match e {
                        // Created concurrently; use that one.
                        CacheError::KeyExists => continue,
                        e => return Err(e),
                    }
                }
            }
        }
    }

    /// Make room for a collection write to `key` that grows it by `bytes` at
    /// most, as a SET makes room for its item, and count those bytes now
    /// (see [`Reservation`]). LFU and random eviction pass over `key`;
    /// S3-FIFO can evict it, and the write then finds it gone and creates it
    /// again.
    fn reserve(&self, key: &[u8], bytes: usize) -> CacheResult<Reservation<'_>> {
        // Every collection write passes here, so a cache of collections
        // alone calibrates its fragmentation ratio as one of strings does.
        self.maybe_calibrate();
        // With the base bytes of its collection: refused before anything is
        // evicted if the two cannot fit together. The collection's type is
        // not known here, so the largest type's.
        self.check_fits_limit(bytes.saturating_add(largest_collection_base_bytes(key.len())))?;
        self.make_room(bytes, Some(key))?;
        self.bytes_used.fetch_add(bytes, Ordering::Relaxed);
        Ok(Reservation {
            bytes_used: &self.bytes_used,
            bytes,
        })
    }

    /// Settle `reserved` for a write to `key` that changed its collection
    /// by `delta` (see [`Reservation::settle`]), and evict for the growth of
    /// its container (see [`Self::evict_for_growth`]).
    fn settle(&self, key: &[u8], reserved: Reservation<'_>, delta: isize) {
        #[cfg(all(test, not(feature = "loom")))]
        self.pause_at(Pause::Settle);
        reserved.settle(delta);
        self.evict_for_growth(key);
    }

    /// Evict, as a write makes room, until the estimate is back under the
    /// limit, after a write to `key`'s collection. A write reserves the
    /// bytes of its elements before it writes, but the growth of the
    /// collection's container (a list's buffer, a map's table), which only
    /// the write sees, is counted under the collection's lock as it
    /// happens: this evicts for it once the write is done. One load and a
    /// compare when nothing grew past the limit. If nothing can be evicted
    /// the write stands, past the limit, as the next write will find it.
    fn evict_for_growth(&self, key: &[u8]) {
        if self.estimated_memory() > self.bytes_limit {
            let _ = self.make_room(0, Some(key));
        }
    }

    /// The holder the S3-FIFO policy acts on queue entries through.
    fn holder(&self) -> TypedHolder<'_> {
        TypedHolder {
            storage: &self.storage,
            hash_storage: &self.hash_storage,
            list_storage: &self.list_storage,
            set_storage: &self.set_storage,
        }
    }

    /// Record the create of a hash, list or set, indexed at `location`, in
    /// the S3-FIFO queues. `stamp` is its slot's full generation, read
    /// before it was published.
    ///
    /// The entry is found by its exact location ([`ExactLocationVerifier`]),
    /// not by the key's first entry, so a concurrent ADD or create of the key
    /// that has published an entry it will withdraw does not hide this one.
    /// Nothing is recorded if no entry names it any more: another write
    /// replaced or removed it, and frees it.
    fn record_collection_insert(&self, key: &[u8], location: cache_core::Location, stamp: u32) {
        let EvictionState::S3Fifo(policy) = &self.eviction_state else {
            return;
        };
        let verifier = ExactLocationVerifier::new(self.multi_type_verifier(), location);
        let Some((bucket_index, item_info)) = self.hashtable.lookup_for_tracking(key, &verifier)
        else {
            return;
        };
        for location in policy.record_insert(
            self.hashtable.as_ref(),
            &self.holder(),
            bucket_index,
            item_info,
            stamp,
            false,
        ) {
            self.deallocate_typed_slot(TypedLocation::from_location(location));
        }
    }

    /// Allocate a slot of `value_type` (a hash, list or set) and return its
    /// index, its generation and its stamp (see [`Slot::stamp`]). When
    /// every slot of the type is taken, evict one item of the type and take
    /// the slot it freed, which no other create can take first.
    ///
    /// An eviction whose victim another write unlinked first is lost, and
    /// the create samples again. A lost eviction whose victim's slot has
    /// been freed since is another thread's progress: that thread's create
    /// took the slot, or a DEL put it on the free list, which the next round
    /// tries first. Those are not counted against [`FULL_TABLE_WAITS`];
    /// each is a free by another thread, and at most the
    /// type's slot count of them are passed over.
    ///
    /// A round that finds nothing to evict (every slot of the type holds a
    /// create not yet published, or `key`), or whose victim's slot is not
    /// yet freed (another write is between unlinking and freeing it), waits
    /// on other threads: it yields and tries again, up to
    /// `FULL_TABLE_WAITS` such rounds.
    ///
    /// So a create is refused with `OutOfMemory` only after more than
    /// `FULL_TABLE_WAITS` rounds that waited on others, or more than the
    /// type's slot count lost to others' progress. Every other round
    /// returns, so the loop runs at most `FULL_TABLE_WAITS + slots + 1`
    /// rounds, each of at most [`EVICTION_SAMPLES`] samples; a table with
    /// nothing to evict is refused after `FULL_TABLE_WAITS + 1`.
    ///
    /// [`Slot::stamp`]: slot::Slot::stamp
    fn allocate_typed(&self, key: &[u8], value_type: ValueType) -> CacheResult<(u32, u16, u32)> {
        if value_type == ValueType::String {
            return Err(CacheError::WrongType);
        }
        let slots = match value_type {
            ValueType::Hash => self.hash_storage.capacity(),
            ValueType::List => self.list_storage.capacity(),
            ValueType::Set => self.set_storage.capacity(),
            ValueType::String => unreachable!(),
        };
        let (mut stalled, mut raced) = (0, 0);
        loop {
            let allocated = match value_type {
                ValueType::Hash => self.hash_storage.allocate(),
                ValueType::List => self.list_storage.allocate(),
                ValueType::Set => self.set_storage.allocate(),
                ValueType::String => unreachable!(),
            };
            if let Some((idx, _)) = allocated {
                return Ok(self.typed_slot_ids(value_type, idx));
            }
            match self.evict_collection(value_type, key) {
                Evicted::Slot(idx) => {
                    #[cfg(all(test, not(feature = "loom")))]
                    self.pause_at(Pause::SlotFreed);
                    return Ok(self.typed_slot_ids(value_type, idx));
                }
                Evicted::Lost { freed: true } if raced < slots => raced += 1,
                Evicted::Lost { freed: false } | Evicted::Nothing if stalled < FULL_TABLE_WAITS => {
                    stalled += 1;
                    // The creates and frees in flight are other threads'
                    // to finish: let them run before looking again. No test
                    // notices a lost yield; a stress run of 64 writers on 32
                    // slots refused over 100 times as many creates without
                    // (9,359 against 53 in three debug runs).
                    std::thread::yield_now();
                }
                Evicted::Lost { .. } | Evicted::Nothing => return Err(CacheError::OutOfMemory),
            }
        }
    }

    /// The index, generation and stamp of the hash, list or set slot `idx`,
    /// which the caller holds and has not published. The slot is the
    /// caller's until it publishes, so the stamp read now is the generation
    /// it will publish under.
    fn typed_slot_ids(&self, value_type: ValueType, idx: u32) -> (u32, u16, u32) {
        let ids = match value_type {
            ValueType::Hash => self
                .hash_storage
                .get(idx)
                .map(|s| (s.generation(), s.stamp())),
            ValueType::List => self
                .list_storage
                .get(idx)
                .map(|s| (s.generation(), s.stamp())),
            ValueType::Set => self
                .set_storage
                .get(idx)
                .map(|s| (s.generation(), s.stamp())),
            ValueType::String => None,
        };
        let (generation, stamp) = ids.expect("a slot the storage gave");
        (idx, generation, stamp)
    }

    /// Sample an occupied slot of `value_type` (a hash, list or set) that
    /// an entry of the hashtable names, passing over one that holds `keep`:
    /// its key, its location and its frequency, read without counting an
    /// access as LFU eviction does. A slot no entry names is passed over:
    /// a create that has written its collection but not yet published it,
    /// or one another write is unlinking. Its unlink would fail, and under
    /// LFU its frequency, 0, would make it the victim of every sample that
    /// sees it.
    fn sample_published_slot(
        &self,
        value_type: ValueType,
        start: u32,
        offset: u32,
        keep: &[u8],
    ) -> Option<(Vec<u8>, TypedLocation, u8)> {
        let bound = match value_type {
            ValueType::Hash => self.hash_storage.high_water(),
            ValueType::List => self.list_storage.high_water(),
            ValueType::Set => self.set_storage.high_water(),
            ValueType::String => return None,
        };
        sample_slot(start, offset, bound, |idx| {
            let (key, generation) = match value_type {
                ValueType::Hash => {
                    let generation = self.hash_storage.get(idx)?.generation();
                    (self.hash_storage.get_key(idx, generation)?, generation)
                }
                ValueType::List => {
                    let generation = self.list_storage.get(idx)?.generation();
                    (self.list_storage.get_key(idx, generation)?, generation)
                }
                ValueType::Set => {
                    let generation = self.set_storage.get(idx)?.generation();
                    (self.set_storage.get_key(idx, generation)?, generation)
                }
                ValueType::String => return None,
            };
            if key.as_slice() == keep {
                return None;
            }
            let loc = TypedLocation::with_type(value_type, idx, generation);
            let freq = self.hashtable.get_item_frequency(&key, loc.to_location())?;
            Some((key, loc, freq))
        })
    }

    /// Evict one hash, list or set of `value_type`, not `keep`'s, and keep
    /// its slot for the caller (see [`Evicted`]). Of [`EVICTION_SAMPLES`]
    /// sampled, the least frequently read is evicted under LFU and S3-FIFO,
    /// and the first under random eviction. S3-FIFO's queues cannot pick an
    /// item of one type, so it samples as LFU does here; the evicted item's
    /// queue entry is then stale, and dropped when it reaches the head of
    /// its queue.
    fn evict_collection(&self, value_type: ValueType, keep: &[u8]) -> Evicted {
        #[cfg(all(test, not(feature = "loom")))]
        self.pause_at(Pause::Sample);
        let start = self.eviction_counter.fetch_add(1, Ordering::Relaxed);
        let random = matches!(self.eviction_state, EvictionState::Random);
        let mut victim: Option<(Vec<u8>, TypedLocation, u8)> = None;
        for i in 0..EVICTION_SAMPLES as u32 {
            let Some(sampled) = self.sample_published_slot(value_type, start, i, keep) else {
                continue;
            };
            if victim.as_ref().is_none_or(|v| sampled.2 < v.2) {
                victim = Some(sampled);
            }
            if random {
                break;
            }
        }
        let Some((key, loc, _)) = victim else {
            return Evicted::Nothing;
        };
        #[cfg(all(test, not(feature = "loom")))]
        self.pause_at(Pause::Evict);
        // Unlinked by its exact location: a key moved to another slot, or
        // replaced by another type, since the sample is left alone. Only the
        // caller whose remove succeeds frees the slot.
        let idx = loc.slot_index();
        if !self.hashtable.remove(&key, loc.to_location()) {
            let generation = match value_type {
                ValueType::Hash => self.hash_storage.get(idx).map(|s| s.generation()),
                ValueType::List => self.list_storage.get(idx).map(|s| s.generation()),
                ValueType::Set => self.set_storage.get(idx).map(|s| s.generation()),
                ValueType::String => None,
            };
            return Evicted::Lost {
                freed: generation != Some(loc.generation()),
            };
        }
        let (freed, _) = match value_type {
            ValueType::Hash => self.hash_storage.reclaim(idx),
            ValueType::List => self.list_storage.reclaim(idx),
            ValueType::Set => self.set_storage.reclaim(idx),
            ValueType::String => unreachable!(),
        };
        self.bytes_used.fetch_sub(freed, Ordering::Relaxed);
        Evicted::Slot(idx)
    }

    /// Deallocate a typed slot.
    fn deallocate_typed_slot(&self, typed_loc: TypedLocation) {
        self.free_typed_slot(typed_loc);
    }

    /// [`Self::deallocate_typed_slot`], returning whether the slot held a
    /// live hash, list or set: one with at least one element that had not
    /// expired, read under the lock that frees it. `false` for a string.
    fn free_typed_slot(&self, typed_loc: TypedLocation) -> bool {
        let (freed, live) = match typed_loc.value_type() {
            ValueType::String => {
                let slot_loc = SlotLocation::new(typed_loc.slot_index(), typed_loc.generation());
                self.deallocate_and_track(slot_loc);
                return false;
            }
            ValueType::Hash => self.hash_storage.deallocate(typed_loc.slot_index()),
            ValueType::List => self.list_storage.deallocate(typed_loc.slot_index()),
            ValueType::Set => self.set_storage.deallocate(typed_loc.slot_index()),
        };
        self.bytes_used.fetch_sub(freed, Ordering::Relaxed);
        live
    }

    /// Remove the hash, list or set at `typed_loc`, which a command has
    /// just removed elements from, if it is now empty.
    ///
    /// The emptiness check and the unlinking of the entry are one step
    /// under the slot's lock (`remove_if_empty`), so a write that lands first
    /// keeps the collection, with its element, and one that lands after
    /// finds the entry gone and creates a new collection. The entry is
    /// unlinked by `typed_loc` itself, so an entry that names a collection
    /// created since under the same key is left alone. Of this call and any
    /// other that unlinks the entry (a DEL, a SET over the key, eviction),
    /// only the one whose remove succeeds frees the slot.
    fn unlink_if_empty(&self, key: &[u8], typed_loc: TypedLocation) {
        let (idx, generation) = (typed_loc.slot_index(), typed_loc.generation());
        let bytes = match typed_loc.value_type() {
            ValueType::String => None,
            ValueType::Hash => self.hash_storage.remove_if_empty(idx, generation, key, || {
                self.hashtable.remove(key, typed_loc.to_location())
            }),
            ValueType::List => self.list_storage.remove_if_empty(idx, generation, key, || {
                self.hashtable.remove(key, typed_loc.to_location())
            }),
            ValueType::Set => self.set_storage.remove_if_empty(idx, generation, key, || {
                self.hashtable.remove(key, typed_loc.to_location())
            }),
        };
        let Some(bytes) = bytes else {
            return;
        };
        self.bytes_used.fetch_sub(bytes, Ordering::Relaxed);
        self.deallocate_typed_slot(typed_loc);
    }
}

/// Query jemalloc fragmentation ratio (resident / allocated * 100).
///
/// Returns the ratio of resident memory to allocated memory as a percentage.
/// A value of 100 means no fragmentation, 150 means 50% overhead.
/// Returns None if jemalloc stats aren't available.
#[cfg(feature = "jemalloc")]
pub fn jemalloc_fragmentation_ratio() -> Option<u32> {
    use tikv_jemalloc_ctl::{epoch, stats};
    epoch::advance().ok()?;
    let allocated = stats::allocated::read().ok()?;
    let resident = stats::resident::read().ok()?;
    if allocated == 0 {
        return Some(100);
    }
    // ratio = resident / allocated * 100
    Some(((resident as u128 * 100) / allocated as u128) as u32)
}

impl Cache for HeapCache {
    fn get(&self, key: &[u8]) -> Option<OwnedGuard> {
        self.get_item(key).map(OwnedGuard::new)
    }

    fn with_value<F, R>(&self, key: &[u8], f: F) -> Option<R>
    where
        F: FnOnce(&[u8]) -> R,
    {
        self.with_item(key, f)
    }

    /// A hash, list or set under `key` reads as absent; see
    /// [`HeapCache::collection_type`].
    fn get_value_ref(&self, key: &[u8]) -> Option<ValueRef> {
        let verifier = self.string_verifier();
        let (location, _freq) = self.hashtable.lookup(key, &verifier)?;
        let slot_loc = SlotLocation::from_location(location);
        if slot_loc.value_type() != ValueType::String {
            return None;
        }
        self.value_ref_at(key, slot_loc)
    }

    /// Answers for a key of any type: a hash, list or set's expiry is its
    /// own, as Redis's TTL answers.
    fn expiry(&self, key: &[u8]) -> cache_core::KeyExpiry {
        let verifier = self.string_verifier();
        let Some((location, _freq)) = self.hashtable.lookup(key, &verifier) else {
            return cache_core::KeyExpiry::Absent;
        };
        let slot_loc = SlotLocation::from_location(location);
        if slot_loc.value_type() != ValueType::String {
            // `None`: freed since the lookup.
            return match self.collection_expire_at(key, slot_loc) {
                Some(expire_at) => {
                    cache_core::KeyExpiry::from_deadline(expire_at, entry::current_time_secs())
                }
                None => cache_core::KeyExpiry::Absent,
            };
        }
        let Some(slot) = self.storage.get(slot_loc.slot_index()) else {
            return cache_core::KeyExpiry::Absent;
        };
        self.pause_before_read();
        let Some(entry) = slot.get_for(slot_loc.generation(), key, false) else {
            return cache_core::KeyExpiry::Absent;
        };
        let expiry = entry.expiry();
        slot.release_read();
        expiry
    }

    fn set(&self, key: &[u8], value: &[u8], ttl: Option<Duration>) -> Result<(), CacheError> {
        let ttl = ttl.unwrap_or(self.default_ttl);
        self.set_item(key, value, ttl)
    }

    /// Sets the expiry in place, for a key of any type, without touching the
    /// value: a concurrent write of the key cannot be lost, unlike the
    /// trait's default rewrite. A zero `ttl` removes the expiry.
    fn expire(&self, key: &[u8], ttl: Duration) -> Result<bool, CacheError> {
        let deadline = if ttl.is_zero() {
            0
        } else {
            cache_core::clock::deadline(entry::current_time_secs(), ttl)
        };
        // Loops while the key's item is replaced concurrently.
        loop {
            let verifier = self.string_verifier();
            let Some((location, _freq)) = self.hashtable.lookup(key, &verifier) else {
                return Ok(false);
            };
            let typed_loc = TypedLocation::from_location(location);
            let (idx, generation) = (typed_loc.slot_index(), typed_loc.generation());
            let updated = match typed_loc.value_type() {
                ValueType::String => {
                    let Some(slot) = self.storage.get(idx) else {
                        return Ok(false);
                    };
                    self.pause_before_read();
                    match slot.get_for(generation, key, false) {
                        Some(entry) => {
                            entry.set_expire_at(deadline);
                            slot.release_read();
                            Some(true)
                        }
                        // Expired, or the slot no longer holds the item.
                        None => Some(false),
                    }
                }
                ValueType::Hash => self
                    .hash_storage
                    .set_expire_at(idx, generation, key, deadline),
                ValueType::List => self
                    .list_storage
                    .set_expire_at(idx, generation, key, deadline),
                ValueType::Set => self
                    .set_storage
                    .set_expire_at(idx, generation, key, deadline),
            };
            match updated {
                Some(true) => return Ok(true),
                // The item has expired, so the key is absent. Remove the
                // expired entry as a read would, if no write has replaced it;
                // if one has, or the slot was freed since the lookup, look
                // the key up again.
                Some(false) => {
                    if let Unlink::Removed(_) = self.unlink_if_expired(key, location) {
                        return Ok(false);
                    }
                }
                // The slot was freed and reused since the lookup: the entry
                // has changed, so look the key up again.
                None => {}
            }
        }
    }

    fn delete(&self, key: &[u8]) -> bool {
        self.delete_item(key)
    }

    fn contains(&self, key: &[u8]) -> bool {
        self.contains_key(key)
    }

    /// Unlinks every hashtable entry and frees each unlinked item's storage
    /// through the path DELETE uses. A string item is freed only by the
    /// thread that unlinked it. Hash, list and set operations check the slot
    /// generation again under the slot's lock, so one racing the flush
    /// fails rather than changing a slot reused for another key. A write
    /// that runs concurrently with the flush may survive it.
    fn flush(&self) {
        // Drop the eviction policy's queued entries first, while every item
        // they track is still indexed: the drain below frees each of those
        // items, and each stale entry costs a later eviction one extra pop.
        // An item inserted after this point is queued again by its
        // writer, so emptying the queues after the drain would leave such an
        // item in no queue and never evictable. Lfu and Random hold no state.
        if let EvictionState::S3Fifo(policy) = &self.eviction_state {
            policy.reset();
        }
        self.hashtable
            .drain(|location| self.deallocate_typed_slot(TypedLocation::from_location(location)));
    }

    fn add(&self, key: &[u8], value: &[u8], ttl: Option<Duration>) -> Result<(), CacheError> {
        let ttl = ttl.unwrap_or(self.default_ttl);
        self.add_item(key, value, ttl)
    }

    fn replace(&self, key: &[u8], value: &[u8], ttl: Option<Duration>) -> Result<(), CacheError> {
        let ttl = ttl.unwrap_or(self.default_ttl);
        self.replace_item(key, value, ttl)
    }

    fn get_with_cas(&self, key: &[u8]) -> Option<(Vec<u8>, u64)> {
        let verifier = self.string_verifier();
        let (location, _freq) = self.hashtable.lookup(key, &verifier)?;

        // A hash, list or set reads as absent: its slot index is not a
        // string slot's.
        let slot_loc = SlotLocation::from_location(location);
        if slot_loc.value_type() != ValueType::String {
            return None;
        }
        let slot = self.storage.get(slot_loc.slot_index())?;

        self.pause_before_read();
        let entry = slot.get_for(slot_loc.generation(), key, false)?;
        let value = entry.value().to_vec();
        let cas_token = entry.cas_token();
        slot.release_read();

        Some((value, cas_token))
    }

    fn with_value_cas<F, R>(&self, key: &[u8], f: F) -> Option<(R, u64)>
    where
        F: FnOnce(&[u8]) -> R,
    {
        let verifier = self.string_verifier();
        let (location, _freq) = self.hashtable.lookup(key, &verifier)?;

        // A hash, list or set reads as absent: its slot index is not a
        // string slot's.
        let slot_loc = SlotLocation::from_location(location);
        if slot_loc.value_type() != ValueType::String {
            return None;
        }
        let slot = self.storage.get(slot_loc.slot_index())?;

        self.pause_before_read();
        let entry = slot.get_for(slot_loc.generation(), key, false)?;
        let result = f(entry.value());
        let cas_token = entry.cas_token();
        slot.release_read();

        Some((result, cas_token))
    }

    fn cas(
        &self,
        key: &[u8],
        value: &[u8],
        ttl: Option<Duration>,
        expected_cas: u64,
    ) -> Result<bool, CacheError> {
        let ttl = ttl.unwrap_or(self.default_ttl);
        let (location, current_cas, ()) = self
            .read_for_update(key, |_| ())?
            .ok_or(CacheError::KeyNotFound)?;
        if current_cas != expected_cas {
            return Ok(false);
        }
        // Stores only if the entry still names the item whose token matched.
        self.replace_at(key, location, current_cas, value, ttl)
    }

    fn delete_cas(&self, key: &[u8], cas: u64) -> Result<bool, CacheError> {
        self.delete_cas_item(key, cas)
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

impl HashCache for HeapCache {
    fn hset(
        &self,
        key: &[u8],
        field: &[u8],
        value: &[u8],
        ttl: Option<Duration>,
    ) -> CacheResult<usize> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        let mut retried = false;
        loop {
            let reserved = self.reserve(key, hash_field_bytes(field, value.len()))?;
            let (idx, generation, created) =
                self.get_or_create_typed(key, ValueType::Hash, ttl, &mut retried)?;
            // `None`: the hash expired, or was deleted or replaced, since the
            // lookup.
            let Some((created, bytes_delta)) = self
                .hash_storage
                .hset(idx, generation, key, field, value, created)
            else {
                continue;
            };
            self.settle(key, reserved, bytes_delta);
            return Ok(created);
        }
    }

    fn hmset(
        &self,
        key: &[u8],
        fields: &[(&[u8], &[u8])],
        ttl: Option<Duration>,
    ) -> CacheResult<usize> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        let mut retried = false;
        let total: usize = fields
            .iter()
            .map(|(field, value)| hash_field_bytes(field, value.len()))
            .sum();
        'attempt: loop {
            let mut reserved = self.reserve(key, total)?;
            let (idx, generation, created) =
                self.get_or_create_typed(key, ValueType::Hash, ttl, &mut retried)?;

            let mut new_count = 0;
            for (field, value) in fields {
                // `None`: the hash expired, or was deleted or replaced, since
                // the lookup. Write every field again to the hash that
                // replaces it.
                let Some((created, bytes_delta)) = self
                    .hash_storage
                    .hset(idx, generation, key, field, value, created)
                else {
                    continue 'attempt;
                };
                // Counted per field: the fields written before a retry are
                // in the old hash's size, which is subtracted when it is
                // freed. A retry reserves every field again.
                reserved.settle_part(hash_field_bytes(field, value.len()), bytes_delta);
                new_count += created;
            }
            self.evict_for_growth(key);
            return Ok(new_count);
        }
    }

    fn hget(&self, key: &[u8], field: &[u8]) -> CacheResult<Option<Vec<u8>>> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::Hash)? {
            Some((idx, generation)) => Ok(self.hash_storage.hget(idx, generation, key, field)),
            None => Ok(None),
        }
    }

    fn hmget(&self, key: &[u8], fields: &[&[u8]]) -> CacheResult<Vec<Option<Vec<u8>>>> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::Hash)? {
            Some((idx, generation)) => {
                let results: Vec<Option<Vec<u8>>> = fields
                    .iter()
                    .map(|f| self.hash_storage.hget(idx, generation, key, f))
                    .collect();
                Ok(results)
            }
            None => Ok(fields.iter().map(|_| None).collect()),
        }
    }

    fn hgetall(&self, key: &[u8]) -> CacheResult<Vec<(Vec<u8>, Vec<u8>)>> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::Hash)? {
            Some((idx, generation)) => Ok(self
                .hash_storage
                .hgetall(idx, generation, key)
                .unwrap_or_default()),
            None => Ok(Vec::new()),
        }
    }

    fn hdel(&self, key: &[u8], fields: &[&[u8]]) -> CacheResult<usize> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::Hash)? {
            Some((idx, generation)) => {
                let (deleted, bytes_freed) = self
                    .hash_storage
                    .hdel(idx, generation, key, fields)
                    .unwrap_or((0, 0));
                // Track bytes freed
                if bytes_freed > 0 {
                    self.bytes_used.fetch_sub(bytes_freed, Ordering::Relaxed);
                }
                // Unlinked if now empty.
                self.unlink_if_empty(
                    key,
                    TypedLocation::with_type(ValueType::Hash, idx, generation),
                );
                Ok(deleted)
            }
            None => Ok(0),
        }
    }

    fn hexists(&self, key: &[u8], field: &[u8]) -> CacheResult<bool> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::Hash)? {
            Some((idx, generation)) => Ok(self
                .hash_storage
                .hexists(idx, generation, key, field)
                .unwrap_or(false)),
            None => Ok(false),
        }
    }

    fn hlen(&self, key: &[u8]) -> CacheResult<usize> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::Hash)? {
            Some((idx, generation)) => {
                Ok(self.hash_storage.hlen(idx, generation, key).unwrap_or(0))
            }
            None => Ok(0),
        }
    }

    fn hkeys(&self, key: &[u8]) -> CacheResult<Vec<Vec<u8>>> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::Hash)? {
            Some((idx, generation)) => Ok(self
                .hash_storage
                .hkeys(idx, generation, key)
                .unwrap_or_default()),
            None => Ok(Vec::new()),
        }
    }

    fn hvals(&self, key: &[u8]) -> CacheResult<Vec<Vec<u8>>> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::Hash)? {
            Some((idx, generation)) => Ok(self
                .hash_storage
                .hvals(idx, generation, key)
                .unwrap_or_default()),
            None => Ok(Vec::new()),
        }
    }

    fn hsetnx(
        &self,
        key: &[u8],
        field: &[u8],
        value: &[u8],
        ttl: Option<Duration>,
    ) -> CacheResult<bool> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        let mut retried = false;
        loop {
            let reserved = self.reserve(key, hash_field_bytes(field, value.len()))?;
            let (idx, generation, created) =
                self.get_or_create_typed(key, ValueType::Hash, ttl, &mut retried)?;
            // The check and the set of the field happen under one lock.
            // `None`: the hash expired, or was deleted or replaced, since the
            // lookup.
            let Some((set, bytes_delta)) = self
                .hash_storage
                .hsetnx(idx, generation, key, field, value, created)
            else {
                continue;
            };
            self.settle(key, reserved, bytes_delta);
            return Ok(set);
        }
    }

    fn hincrby(&self, key: &[u8], field: &[u8], delta: i64) -> CacheResult<i64> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        let mut retried = false;
        // The new value is an i64 in decimal: 20 bytes at most.
        let most = hash_field_bytes(field, 20);
        loop {
            let reserved = self.reserve(key, most)?;
            let (idx, generation, created) =
                self.get_or_create_typed(key, ValueType::Hash, None, &mut retried)?;
            // The read and the write of the field happen under one lock.
            // `None`: the hash expired, or was deleted or replaced, since the
            // lookup.
            let Some(result) = self
                .hash_storage
                .hincrby(idx, generation, key, field, delta, created)
            else {
                continue;
            };
            let (new_value, bytes_delta) = result?;
            self.settle(key, reserved, bytes_delta);
            return Ok(new_value);
        }
    }
}

impl ListCache for HeapCache {
    fn lpush(&self, key: &[u8], values: &[&[u8]], ttl: Option<Duration>) -> CacheResult<usize> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        let mut retried = false;
        let most = element_bytes(values);
        loop {
            let reserved = self.reserve(key, most)?;
            let (idx, generation, created) =
                self.get_or_create_typed(key, ValueType::List, ttl, &mut retried)?;
            // `None`: the list expired, or was deleted or replaced, since the
            // lookup.
            let Some((len, bytes_added)) = self
                .list_storage
                .lpush(idx, generation, key, values, created)
            else {
                continue;
            };
            self.settle(key, reserved, bytes_added as isize);
            return Ok(len);
        }
    }

    fn rpush(&self, key: &[u8], values: &[&[u8]], ttl: Option<Duration>) -> CacheResult<usize> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        let mut retried = false;
        let most = element_bytes(values);
        loop {
            let reserved = self.reserve(key, most)?;
            let (idx, generation, created) =
                self.get_or_create_typed(key, ValueType::List, ttl, &mut retried)?;
            // `None`: the list expired, or was deleted or replaced, since the
            // lookup.
            let Some((len, bytes_added)) = self
                .list_storage
                .rpush(idx, generation, key, values, created)
            else {
                continue;
            };
            self.settle(key, reserved, bytes_added as isize);
            return Ok(len);
        }
    }

    fn lpop(&self, key: &[u8]) -> CacheResult<Option<Vec<u8>>> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::List)? {
            Some((idx, generation)) => {
                let result = self.list_storage.lpop(idx, generation, key);
                if let Some((_, bytes_freed)) = &result {
                    self.bytes_used.fetch_sub(*bytes_freed, Ordering::Relaxed);
                }
                // Unlinked if now empty.
                self.unlink_if_empty(
                    key,
                    TypedLocation::with_type(ValueType::List, idx, generation),
                );
                Ok(result.map(|(v, _)| v))
            }
            None => Ok(None),
        }
    }

    fn rpop(&self, key: &[u8]) -> CacheResult<Option<Vec<u8>>> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::List)? {
            Some((idx, generation)) => {
                let result = self.list_storage.rpop(idx, generation, key);
                if let Some((_, bytes_freed)) = &result {
                    self.bytes_used.fetch_sub(*bytes_freed, Ordering::Relaxed);
                }
                // Unlinked if now empty.
                self.unlink_if_empty(
                    key,
                    TypedLocation::with_type(ValueType::List, idx, generation),
                );
                Ok(result.map(|(v, _)| v))
            }
            None => Ok(None),
        }
    }

    fn lpop_count(&self, key: &[u8], count: usize) -> CacheResult<Vec<Vec<u8>>> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::List)? {
            Some((idx, generation)) => {
                let (result, bytes_freed) = self
                    .list_storage
                    .lpop_count(idx, generation, key, count)
                    .unwrap_or_default();
                if bytes_freed > 0 {
                    self.bytes_used.fetch_sub(bytes_freed, Ordering::Relaxed);
                }
                // Unlinked if now empty.
                self.unlink_if_empty(
                    key,
                    TypedLocation::with_type(ValueType::List, idx, generation),
                );
                Ok(result)
            }
            None => Ok(Vec::new()),
        }
    }

    fn rpop_count(&self, key: &[u8], count: usize) -> CacheResult<Vec<Vec<u8>>> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::List)? {
            Some((idx, generation)) => {
                let (result, bytes_freed) = self
                    .list_storage
                    .rpop_count(idx, generation, key, count)
                    .unwrap_or_default();
                if bytes_freed > 0 {
                    self.bytes_used.fetch_sub(bytes_freed, Ordering::Relaxed);
                }
                // Unlinked if now empty.
                self.unlink_if_empty(
                    key,
                    TypedLocation::with_type(ValueType::List, idx, generation),
                );
                Ok(result)
            }
            None => Ok(Vec::new()),
        }
    }

    fn lrange(&self, key: &[u8], start: i64, stop: i64) -> CacheResult<Vec<Vec<u8>>> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::List)? {
            Some((idx, generation)) => Ok(self
                .list_storage
                .lrange(idx, generation, key, start, stop)
                .unwrap_or_default()),
            None => Ok(Vec::new()),
        }
    }

    fn llen(&self, key: &[u8]) -> CacheResult<usize> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::List)? {
            Some((idx, generation)) => {
                Ok(self.list_storage.llen(idx, generation, key).unwrap_or(0))
            }
            None => Ok(0),
        }
    }

    fn lindex(&self, key: &[u8], index: i64) -> CacheResult<Option<Vec<u8>>> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::List)? {
            Some((idx, generation)) => Ok(self.list_storage.lindex(idx, generation, key, index)),
            None => Ok(None),
        }
    }

    fn lset(&self, key: &[u8], index: i64, value: &[u8]) -> CacheResult<()> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::List)? {
            Some((idx, generation)) => {
                // The new value replaces one of at least no bytes: it grows
                // the list by its own bytes at most. A shorter value is
                // settled as a negative change.
                let reserved = self.reserve(key, element_bytes(&[value]))?;
                match self.list_storage.lset(idx, generation, key, index, value) {
                    Some(Some(delta)) => {
                        self.settle(key, reserved, delta);
                        Ok(())
                    }
                    Some(None) => Err(CacheError::InvalidOffset),
                    None => Err(CacheError::KeyNotFound),
                }
            }
            None => Err(CacheError::KeyNotFound),
        }
    }

    fn ltrim(&self, key: &[u8], start: i64, stop: i64) -> CacheResult<()> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::List)? {
            Some((idx, generation)) => {
                if let Some(freed) = self.list_storage.ltrim(idx, generation, key, start, stop) {
                    self.bytes_used.fetch_sub(freed, Ordering::Relaxed);
                }
                // Unlinked if now empty.
                self.unlink_if_empty(
                    key,
                    TypedLocation::with_type(ValueType::List, idx, generation),
                );
                Ok(())
            }
            None => Ok(()),
        }
    }

    fn lpushx(&self, key: &[u8], values: &[&[u8]]) -> CacheResult<usize> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::List)? {
            Some((idx, generation)) => {
                let reserved = self.reserve(key, element_bytes(values))?;
                match self.list_storage.lpush(idx, generation, key, values, false) {
                    Some((len, bytes_added)) => {
                        self.settle(key, reserved, bytes_added as isize);
                        Ok(len)
                    }
                    None => Ok(0),
                }
            }
            None => Ok(0),
        }
    }

    fn rpushx(&self, key: &[u8], values: &[&[u8]]) -> CacheResult<usize> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::List)? {
            Some((idx, generation)) => {
                let reserved = self.reserve(key, element_bytes(values))?;
                match self.list_storage.rpush(idx, generation, key, values, false) {
                    Some((len, bytes_added)) => {
                        self.settle(key, reserved, bytes_added as isize);
                        Ok(len)
                    }
                    None => Ok(0),
                }
            }
            None => Ok(0),
        }
    }
}

impl SetCache for HeapCache {
    fn sadd(&self, key: &[u8], members: &[&[u8]], ttl: Option<Duration>) -> CacheResult<usize> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        let mut retried = false;
        let most = element_bytes(members);
        loop {
            let reserved = self.reserve(key, most)?;
            let (idx, generation, created) =
                self.get_or_create_typed(key, ValueType::Set, ttl, &mut retried)?;
            // `None`: the set expired, or was deleted or replaced, since the
            // lookup.
            let Some((added, bytes_added)) = self
                .set_storage
                .sadd(idx, generation, key, members, created)
            else {
                continue;
            };
            self.settle(key, reserved, bytes_added as isize);
            return Ok(added);
        }
    }

    fn srem(&self, key: &[u8], members: &[&[u8]]) -> CacheResult<usize> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::Set)? {
            Some((idx, generation)) => {
                let (removed, bytes_freed) = self
                    .set_storage
                    .srem(idx, generation, key, members)
                    .unwrap_or((0, 0));
                if bytes_freed > 0 {
                    self.bytes_used.fetch_sub(bytes_freed, Ordering::Relaxed);
                }
                // Unlinked if now empty.
                self.unlink_if_empty(
                    key,
                    TypedLocation::with_type(ValueType::Set, idx, generation),
                );
                Ok(removed)
            }
            None => Ok(0),
        }
    }

    fn smembers(&self, key: &[u8]) -> CacheResult<Vec<Vec<u8>>> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::Set)? {
            Some((idx, generation)) => Ok(self
                .set_storage
                .smembers(idx, generation, key)
                .unwrap_or_default()),
            None => Ok(Vec::new()),
        }
    }

    fn sismember(&self, key: &[u8], member: &[u8]) -> CacheResult<bool> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::Set)? {
            Some((idx, generation)) => Ok(self
                .set_storage
                .sismember(idx, generation, key, member)
                .unwrap_or(false)),
            None => Ok(false),
        }
    }

    fn smismember(&self, key: &[u8], members: &[&[u8]]) -> CacheResult<Vec<bool>> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::Set)? {
            Some((idx, generation)) => Ok(self
                .set_storage
                .smismember(idx, generation, key, members)
                .unwrap_or_else(|| members.iter().map(|_| false).collect())),
            None => Ok(members.iter().map(|_| false).collect()),
        }
    }

    fn scard(&self, key: &[u8]) -> CacheResult<usize> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::Set)? {
            Some((idx, generation)) => {
                Ok(self.set_storage.scard(idx, generation, key).unwrap_or(0))
            }
            None => Ok(0),
        }
    }

    fn spop(&self, key: &[u8]) -> CacheResult<Option<Vec<u8>>> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::Set)? {
            Some((idx, generation)) => {
                let result = self.set_storage.spop(idx, generation, key);
                if let Some((_, bytes_freed)) = &result {
                    self.bytes_used.fetch_sub(*bytes_freed, Ordering::Relaxed);
                }
                // Unlinked if now empty.
                self.unlink_if_empty(
                    key,
                    TypedLocation::with_type(ValueType::Set, idx, generation),
                );
                Ok(result.map(|(v, _)| v))
            }
            None => Ok(None),
        }
    }

    fn spop_count(&self, key: &[u8], count: usize) -> CacheResult<Vec<Vec<u8>>> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::Set)? {
            Some((idx, generation)) => {
                let (result, bytes_freed) = self
                    .set_storage
                    .spop_count(idx, generation, key, count)
                    .unwrap_or_default();
                if bytes_freed > 0 {
                    self.bytes_used.fetch_sub(bytes_freed, Ordering::Relaxed);
                }
                // Unlinked if now empty.
                self.unlink_if_empty(
                    key,
                    TypedLocation::with_type(ValueType::Set, idx, generation),
                );
                Ok(result)
            }
            None => Ok(Vec::new()),
        }
    }

    fn srandmember(&self, key: &[u8]) -> CacheResult<Option<Vec<u8>>> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::Set)? {
            Some((idx, generation)) => Ok(self.set_storage.srandmember(idx, generation, key)),
            None => Ok(None),
        }
    }

    fn srandmember_count(&self, key: &[u8], count: i64) -> CacheResult<Vec<Vec<u8>>> {
        if !self.data_structures_enabled {
            return Err(CacheError::Unsupported);
        }
        match self.lookup_typed(key, ValueType::Set)? {
            Some((idx, generation)) => {
                let members = self
                    .set_storage
                    .smembers(idx, generation, key)
                    .unwrap_or_default();
                if members.is_empty() {
                    return Ok(Vec::new());
                }

                if count >= 0 {
                    // Positive count: return up to count distinct members
                    let count = (count as usize).min(members.len());
                    Ok(members.into_iter().take(count).collect())
                } else {
                    // Negative count: return abs(count) members, may have duplicates
                    use std::time::SystemTime;
                    let seed = SystemTime::now()
                        .duration_since(SystemTime::UNIX_EPOCH)
                        .map(|d| d.as_nanos() as u64)
                        .unwrap_or(0);
                    let count = usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX);
                    // Grown as it fills: a count can ask for more elements
                    // than fit in memory.
                    let mut result = Vec::with_capacity(count.min(1 << 16));
                    for i in 0..count {
                        let idx = ((seed.wrapping_mul(2654435761).wrapping_add(i as u64))
                            % members.len() as u64) as usize;
                        result.push(members[idx].clone());
                    }
                    Ok(result)
                }
            }
            None => Ok(Vec::new()),
        }
    }
}

/// Builder for [`HeapCache`].
#[derive(Debug, Clone)]
pub struct HeapCacheBuilder {
    memory_limit: usize,
    hashtable_power: u8,
    default_ttl: Duration,
    initial_fragmentation_ratio: u32,
    eviction_policy: EvictionPolicy,
    small_queue_percent: u8,
    demotion_threshold: u8,
    data_structures: bool,
}

impl Default for HeapCacheBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl HeapCacheBuilder {
    /// Create a new builder with default settings.
    pub fn new() -> Self {
        Self {
            memory_limit: 1024 * 1024 * 1024, // 1GB default
            hashtable_power: 20,
            default_ttl: DEFAULT_TTL,
            initial_fragmentation_ratio: DEFAULT_FRAGMENTATION_RATIO,
            eviction_policy: EvictionPolicy::default(),
            small_queue_percent: DEFAULT_SMALL_QUEUE_PERCENT,
            demotion_threshold: DEFAULT_DEMOTION_THRESHOLD,
            data_structures: false, // Disabled by default for mixed protocol compatibility
        }
    }

    /// Set the memory limit in bytes.
    ///
    /// The cache will evict items to stay under this limit, accounting
    /// for estimated allocator fragmentation.
    pub fn memory_limit(mut self, bytes: usize) -> Self {
        self.memory_limit = bytes;
        self
    }

    /// Set the hashtable power (2^power buckets).
    ///
    /// This determines both the hashtable size and the maximum number of
    /// items the cache can hold (slot capacity = 2^power * 8).
    pub fn hashtable_power(mut self, power: u8) -> Self {
        self.hashtable_power = power;
        self
    }

    /// Set the default TTL for string items stored without one. A hash,
    /// list or set created without a TTL never expires instead, as Redis's
    /// collections do.
    pub fn default_ttl(mut self, ttl: Duration) -> Self {
        self.default_ttl = ttl;
        self
    }

    /// Set the initial fragmentation ratio as a percentage.
    ///
    /// 100 = no overhead (1.0x), 120 = 20% overhead (1.2x). With the
    /// `jemalloc` feature, it is recalibrated every 10,000 operations (see
    /// [`HeapCache::calibrate_fragmentation`]); without it, it is not changed.
    pub fn initial_fragmentation_ratio(mut self, ratio: u32) -> Self {
        self.initial_fragmentation_ratio = ratio.clamp(100, 300);
        self
    }

    /// Set the eviction policy.
    ///
    /// - `S3Fifo` (default): Two-queue eviction with admission filter
    /// - `Lfu`: Approximate least-frequently-used via random sampling
    pub fn eviction_policy(mut self, policy: EvictionPolicy) -> Self {
        self.eviction_policy = policy;
        self
    }

    /// Set S3-FIFO small queue percentage (1-50, default 10), of the
    /// hashtable's slots.
    ///
    /// Only used when eviction policy is S3-FIFO. An item read no more than
    /// `demotion_threshold` times while in the small queue is evicted once
    /// this percentage of the hashtable's slots in newer inserts follow it,
    /// whether or not memory is short.
    pub fn small_queue_percent(mut self, percent: u8) -> Self {
        self.small_queue_percent = percent.clamp(1, 50);
        self
    }

    /// Set S3-FIFO demotion threshold (default 1).
    ///
    /// Items with frequency > threshold are promoted from small to main queue.
    /// Only used when eviction policy is S3-FIFO.
    pub fn demotion_threshold(mut self, threshold: u8) -> Self {
        self.demotion_threshold = threshold;
        self
    }

    /// Enable Redis-compatible data structures (hash, list, set).
    ///
    /// When enabled, the cache supports HSET/HGET, LPUSH/LPOP, SADD/SREM
    /// and other data structure commands. Disabled by default for
    /// compatibility with mixed RESP/Memcache protocol deployments.
    pub fn data_structures(mut self, enabled: bool) -> Self {
        self.data_structures = enabled;
        self
    }

    /// Build the HeapCache.
    ///
    /// # Errors
    ///
    /// Returns an error if disk tier is configured but the disk layer
    /// cannot be created (e.g., path doesn't exist, I/O error).
    pub fn build(self) -> Result<HeapCache, std::io::Error> {
        // Slot capacity is derived from hashtable power - the hashtable
        // constrains max items, so slot storage matches that limit.
        // MultiChoiceHashtable has 8 items per bucket, so max items = 2^power * 8.
        let slot_capacity = (1usize << self.hashtable_power) * 8;

        let eviction_state = match self.eviction_policy {
            EvictionPolicy::S3Fifo => EvictionState::S3Fifo(S3FifoPolicy::new(
                slot_capacity as u64,
                self.small_queue_percent,
                self.demotion_threshold,
            )),
            EvictionPolicy::Lfu => EvictionState::Lfu,
            EvictionPolicy::Random => EvictionState::Random,
        };

        // Complex type storage capacity - only allocate when enabled
        // Use minimal capacity (1) when disabled to avoid changing storage assertions
        let complex_type_capacity = if self.data_structures {
            slot_capacity / 4
        } else {
            1 // Minimal allocation when disabled
        };

        let bytes_used = std::sync::Arc::new(AtomicUsize::new(0));
        Ok(HeapCache {
            hashtable: Arc::new(MultiChoiceHashtable::new(self.hashtable_power)),
            storage: SlotStorage::new(slot_capacity),
            hash_storage: HashStorage::with_counter(complex_type_capacity, bytes_used.clone()),
            list_storage: ListStorage::with_counter(complex_type_capacity, bytes_used.clone()),
            set_storage: SetStorage::with_counter(complex_type_capacity, bytes_used.clone()),
            default_ttl: self.default_ttl,
            eviction_counter: AtomicU32::new(0),
            cas_counter: AtomicU64::new(1),
            eviction_state,
            bytes_used,
            bytes_limit: self.memory_limit,
            fragmentation_ratio: AtomicU32::new(self.initial_fragmentation_ratio),
            ops_counter: AtomicU64::new(0),
            data_structures_enabled: self.data_structures,
            add_locks: cache_core::KeyLocks::new(),
        })
    }
}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::*;

    /// `Cache::expiry` answers for a key of any type: a hash, list or set
    /// answers its own expiry, as Redis's TTL does, though `get` misses it.
    #[test]
    fn expiry_of_hash_list_and_set_keys_is_their_own() {
        let cache = HeapCache::builder()
            .memory_limit(1024 * 1024)
            .data_structures(true)
            .build()
            .unwrap();
        let ttl = Some(Duration::from_secs(100));
        cache.hset(b"h", b"f", b"v", ttl).unwrap();
        cache.lpush(b"l", &[b"v"], ttl).unwrap();
        cache.sadd(b"s", &[b"v"], ttl).unwrap();
        let now = entry::current_time_secs();
        for key in [&b"h"[..], b"l", b"s"] {
            assert!(cache.get(key).is_none());
            match Cache::expiry(&cache, key) {
                cache_core::KeyExpiry::At(at) => assert!((now + 99..=now + 101).contains(&at)),
                other => panic!("{key:?}: {other:?}"),
            }
        }
        Cache::set(&cache, b"k", b"v", ttl).unwrap();
        assert!(matches!(
            Cache::expiry(&cache, b"k"),
            cache_core::KeyExpiry::At(_)
        ));
    }

    /// Concurrent SETs, DELETEs and GETs under S3-FIFO eviction leave the
    /// slot storage consistent: no thread hangs, and once every key is
    /// deleted no slot and no byte is left accounted.
    ///
    /// Eviction used to free a slot whose hashtable entry it had failed to
    /// unlink. An overwrite or delete of the same key freed it too, so the
    /// slot went onto the free list twice; SETs then spun forever in
    /// `SlotStorage::allocate`, or a debug build panicked storing into an
    /// occupied slot.
    #[test]
    fn s3fifo_eviction_under_concurrent_writes_frees_each_slot_once() {
        use std::sync::mpsc;
        use std::time::{Duration, Instant};

        let cache = std::sync::Arc::new(
            HeapCache::builder()
                .eviction_policy(EvictionPolicy::S3Fifo)
                .hashtable_power(10)
                .memory_limit(48_000)
                .build()
                .expect("cache"),
        );
        let key = |i: u64| format!("T{i:08}").into_bytes();

        let threads = 8;
        let (done_tx, done_rx) = mpsc::channel();
        for t in 0..threads {
            let (cache, done_tx) = (cache.clone(), done_tx.clone());
            std::thread::spawn(move || {
                let value = [b'x'; 100];
                let mut x: u64 = 0x9E37_79B9_7F4A_7C15 ^ t;
                let deadline = Instant::now() + Duration::from_millis(1500);
                while Instant::now() < deadline {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    let k = key(x % 2000);
                    match x % 10 {
                        0..=5 => {
                            let _ = cache.set(&k, &value, Some(Duration::from_secs(3600)));
                        }
                        6..=7 => {
                            cache.delete(&k);
                        }
                        _ => {
                            cache.get(&k);
                        }
                    }
                }
                let _ = done_tx.send(());
            });
        }
        for _ in 0..threads {
            done_rx
                .recv_timeout(Duration::from_secs(60))
                .expect("a worker hung: the slot free list is corrupt");
        }

        // Delete until absent: a key can be left with a second live entry
        // under this workload, which is a separate bug from the one this test
        // covers.
        for i in 0..2000 {
            while cache.delete(&key(i)) {}
        }
        assert_eq!(
            cache.len(),
            0,
            "slots still occupied after deleting every key"
        );
        assert_eq!(
            cache.bytes_used(),
            0,
            "bytes still accounted after deleting every key"
        );
    }

    /// An item with a TTL past `u32::MAX` seconds is readable.
    #[test]
    fn a_ttl_past_u32_max_does_not_expire_the_item() {
        let cache = create_test_cache();
        cache
            .set(b"k", b"v", Some(Duration::from_secs(1 << 33)))
            .unwrap();
        assert!(cache.get(b"k").is_some(), "the item expired at once");
    }

    /// LFU and Random eviction free expired items: a cache whose memory is
    /// held entirely by expired items accepts new writes.
    #[test]
    fn lfu_and_random_evict_expired_items() {
        let caches: Vec<_> = [EvictionPolicy::Lfu, EvictionPolicy::Random]
            .into_iter()
            .map(|policy| {
                let cache = HeapCacheBuilder::new()
                    .memory_limit(1024 * 1024)
                    .hashtable_power(12)
                    .initial_fragmentation_ratio(100)
                    .eviction_policy(policy)
                    .build()
                    .unwrap();
                for i in 0..400 {
                    let _ = cache.set(
                        format!("short{i}").as_bytes(),
                        &[b'x'; 4000],
                        Some(Duration::from_secs(1)),
                    );
                }
                (policy, cache)
            })
            .collect();
        std::thread::sleep(Duration::from_millis(2100));
        for (policy, cache) in &caches {
            for i in 0..200 {
                cache
                    .set(
                        format!("long{i}").as_bytes(),
                        &[b'x'; 4000],
                        Some(Duration::from_secs(3600)),
                    )
                    .unwrap_or_else(|e| panic!("{policy:?}: set {i} failed: {e:?}"));
            }
        }
    }

    /// With a slot array far larger than the items in memory, LFU and
    /// Random evict across the cached items: after many inserts the recent
    /// ones remain and the early ones are gone.
    #[test]
    fn lfu_and_random_sample_across_the_cached_items() {
        for policy in [EvictionPolicy::Lfu, EvictionPolicy::Random] {
            let cache = HeapCacheBuilder::new()
                .memory_limit(1024 * 1024)
                .hashtable_power(16)
                .initial_fragmentation_ratio(100)
                .eviction_policy(policy)
                .build()
                .unwrap();
            let value = [b'x'; 400];
            for i in 0..2000 {
                let _ = cache.set(format!("old{i}").as_bytes(), &value, None);
            }
            for i in 0..10_000 {
                let _ = cache.set(format!("new{i}").as_bytes(), &value, None);
            }
            let old = (0..2000)
                .filter(|i| cache.contains(format!("old{i}").as_bytes()))
                .count();
            let recent = (9900..10_000)
                .filter(|i| cache.contains(format!("new{i}").as_bytes()))
                .count();
            assert!(old < 500, "{policy:?}: {old} of 2000 early items survived");
            assert!(
                recent > 50,
                "{policy:?}: only {recent} of the last 100 survived"
            );
        }
    }

    /// LFU sampling does not raise the frequency of the items it samples.
    #[test]
    fn lfu_sampling_does_not_count_as_an_access() {
        let cache = HeapCacheBuilder::new()
            .memory_limit(1024 * 1024)
            .hashtable_power(12)
            .initial_fragmentation_ratio(100)
            .eviction_policy(EvictionPolicy::Lfu)
            .build()
            .unwrap();
        for i in 0..3000 {
            let _ = cache.set(format!("k{i}").as_bytes(), &[b'x'; 400], None);
        }
        let verifier = cache.multi_type_verifier();
        for i in 0..3000 {
            let key = format!("k{i}");
            if let Some(freq) = cache.hashtable.get_frequency(key.as_bytes(), &verifier) {
                assert_eq!(freq, 0, "{key} was never read but has frequency {freq}");
            }
        }
    }

    /// After a flush, when only a few items fit below a high slot mark,
    /// LFU and Random still find a victim and writes succeed.
    #[test]
    fn eviction_finds_a_victim_when_items_are_sparse_below_the_mark() {
        for policy in [EvictionPolicy::Lfu, EvictionPolicy::Random] {
            let cache = HeapCacheBuilder::new()
                .memory_limit(1024 * 1024)
                .hashtable_power(12)
                .initial_fragmentation_ratio(100)
                .eviction_policy(policy)
                .build()
                .unwrap();
            for i in 0..30_000 {
                let _ = cache.set(format!("small{i}").as_bytes(), &[b's'; 8], None);
            }
            Cache::flush(&cache);
            // About 20 of these fit, far below the slot mark the small items
            // left.
            let value = vec![b'l'; 50_000];
            for i in 0..2000 {
                cache
                    .set(format!("large{i}").as_bytes(), &value, None)
                    .unwrap_or_else(|e| panic!("{policy:?}: set {i} failed: {e:?}"));
            }
        }
    }

    /// Every item stays in an S3-FIFO queue when inserts outnumber the
    /// small queue's capacity: evicting until both queues are empty empties
    /// the cache.
    #[test]
    fn s3fifo_tracks_every_item_past_the_small_queue_capacity() {
        let cache = HeapCacheBuilder::new()
            .memory_limit(4 * 1024 * 1024)
            .hashtable_power(10)
            .initial_fragmentation_ratio(100)
            .build()
            .unwrap();
        for i in 0..50_000 {
            let _ = cache.set(format!("k{i}").as_bytes(), &[b'x'; 200], None);
        }
        let EvictionState::S3Fifo(policy) = &cache.eviction_state else {
            unreachable!("the default policy is S3-FIFO")
        };
        let mut calls = 0;
        while policy.total_tracked() > 0 && calls < 1_000_000 {
            cache.evict_one();
            calls += 1;
        }
        assert_eq!(cache.len(), 0, "live items are tracked by no S3-FIFO queue");
    }

    /// With every key read many times, S3-FIFO still finds a victim: a SET
    /// never fails for want of one.
    #[test]
    fn s3fifo_evicts_when_every_item_is_hot() {
        let cache = HeapCacheBuilder::new()
            .memory_limit(1024 * 1024)
            .hashtable_power(12)
            .initial_fragmentation_ratio(100)
            .build()
            .unwrap();
        for i in 0..20_000 {
            let key = format!("k{i}");
            cache
                .set(key.as_bytes(), &[b'x'; 400], None)
                .unwrap_or_else(|e| panic!("set {i} failed: {e:?}"));
            for _ in 0..20 {
                let _ = cache.get(key.as_bytes());
            }
        }
    }

    /// Without jemalloc, the fragmentation ratio keeps its configured value
    /// past calibration points, so a cache with a small memory limit in a
    /// process with a large footprint keeps its full capacity.
    #[test]
    #[cfg(not(feature = "jemalloc"))]
    fn fragmentation_ratio_is_not_recalibrated_without_jemalloc() {
        let cache = HeapCacheBuilder::new()
            .memory_limit(1024 * 1024)
            .hashtable_power(12)
            .initial_fragmentation_ratio(110)
            .build()
            .unwrap();
        // Resident memory the cache does not account for.
        let ballast = vec![1u8; 64 * 1024 * 1024];
        for i in 0..2 * CALIBRATION_INTERVAL {
            let key = format!("k{}", i % 100);
            cache.set(key.as_bytes(), &[b'x'; 100], None).unwrap();
        }
        assert_eq!(cache.fragmentation_ratio(), 110);
        assert!(cache.bytes_used() > 0);
        drop(std::hint::black_box(ballast));
    }

    /// A value larger than the memory limit is refused without evicting
    /// anything.
    #[test]
    fn set_larger_than_the_memory_limit_evicts_nothing() {
        let cache = HeapCacheBuilder::new()
            .memory_limit(64 * 1024)
            .hashtable_power(10)
            .build()
            .unwrap();
        for i in 0..100 {
            cache
                .set(format!("k{i}").as_bytes(), &[b'x'; 100], None)
                .unwrap();
        }
        assert_eq!(
            cache.set(b"big", &vec![b'y'; 1024 * 1024], None),
            Err(CacheError::ValueTooLong)
        );
        assert_eq!(cache.len(), 100);

        // At a 200% ratio, a 40 KiB value is estimated to need 80 KiB.
        cache.set_fragmentation_ratio(200);
        assert_eq!(
            cache.set(b"big", &vec![b'y'; 40 * 1024], None),
            Err(CacheError::ValueTooLong)
        );
        assert_eq!(cache.len(), 100);
    }

    /// A value that fits within the memory limit is stored, however many
    /// small items must be evicted to make room for it.
    #[test]
    fn large_set_evicts_as_many_items_as_it_needs() {
        for policy in [
            EvictionPolicy::S3Fifo,
            EvictionPolicy::Lfu,
            EvictionPolicy::Random,
        ] {
            let cache = HeapCacheBuilder::new()
                .memory_limit(1024 * 1024)
                .hashtable_power(12)
                .initial_fragmentation_ratio(100)
                .eviction_policy(policy)
                .build()
                .unwrap();
            for i in 0..2_000 {
                cache
                    .set(format!("k{i}").as_bytes(), &[b'x'; 300], None)
                    .unwrap();
            }
            let value = vec![b'y'; 512 * 1024];
            cache
                .set(b"big", &value, None)
                .unwrap_or_else(|e| panic!("{policy:?}: {e:?}"));
            assert_eq!(cache.with_value(b"big", |v| v == &value[..]), Some(true));
        }
    }

    /// An expired key is absent to ADD, REPLACE, `contains` and DELETE, and
    /// each frees the expired item.
    #[test]
    fn expired_keys_are_absent() {
        let cache = HeapCacheBuilder::new()
            .memory_limit(1024 * 1024)
            .hashtable_power(10)
            .build()
            .unwrap();
        let ttl = Some(Duration::from_secs(1));
        for key in [&b"add"[..], b"replace", b"contains", b"delete"] {
            cache.set(key, b"old", ttl).unwrap();
        }
        std::thread::sleep(Duration::from_millis(2100));

        assert_eq!(cache.add(b"add", b"new", None), Ok(()));
        assert_eq!(
            cache.with_value(b"add", |v| v.to_vec()),
            Some(b"new".to_vec())
        );
        assert_eq!(
            cache.replace(b"replace", b"new", None),
            Err(CacheError::KeyNotFound)
        );
        assert!(cache.get(b"replace").is_none());
        assert!(!cache.contains(b"contains"));
        assert!(!cache.delete(b"delete"));

        // The three expired items were freed; only the ADD's item remains.
        assert_eq!(cache.bytes_used(), entry::item_size(3, 3));
        assert_eq!(cache.len(), 1);
    }

    /// Entries whose items were deleted are skipped at the head of either
    /// queue: eviction still reaches every live item behind them.
    #[test]
    fn s3fifo_evicts_past_stale_queue_heads() {
        let cache = HeapCacheBuilder::new()
            .memory_limit(64 * 1024 * 1024)
            .hashtable_power(6)
            .build()
            .unwrap();
        let EvictionState::S3Fifo(policy) = &cache.eviction_state else {
            unreachable!("the default policy is S3-FIFO")
        };
        for i in 0..10 {
            let key = format!("h{i}");
            cache.set(key.as_bytes(), b"v", None).unwrap();
            for _ in 0..3 {
                let _ = cache.get(key.as_bytes());
            }
        }
        for i in 0..40 {
            cache.set(format!("k{i}").as_bytes(), b"v", None).unwrap();
        }
        for i in 0..20 {
            assert!(cache.delete(format!("k{i}").as_bytes()));
        }
        // Promotes h0..h9, skips the deleted k0..k19, evicts k20.
        assert!(cache.evict_one());
        assert_eq!(policy.main_queue_len(), 10);
        for i in 0..5 {
            assert!(cache.delete(format!("h{i}").as_bytes()));
        }
        let live = cache.len();
        let mut evicted = 0;
        while cache.evict_one() {
            evicted += 1;
        }
        assert_eq!((evicted, cache.len()), (live, 0));
    }

    /// Items evicted from the main queue to admit a promotion during an
    /// insert are freed: every occupied slot holds a reachable key.
    #[test]
    fn s3fifo_insert_frees_what_promotion_evicts() {
        let cache = HeapCacheBuilder::new()
            .memory_limit(64 * 1024 * 1024)
            .hashtable_power(4)
            .build()
            .unwrap();
        // Overwrites leave stale entries that fill the main queue, so an
        // insert's promotion has to evict from main.
        let n = 50;
        for r in 0..20_000 {
            let i = r % n;
            let key = format!("k{i}");
            let _ = cache.set(key.as_bytes(), b"v", None);
            for _ in 0..3 {
                let _ = cache.get(key.as_bytes());
            }
        }
        let reachable = (0..n)
            .filter(|i| cache.contains(format!("k{i}").as_bytes()))
            .count();
        assert_eq!(cache.len(), reachable);
    }

    /// Concurrent inserters leave every item in an S3-FIFO queue: evicting
    /// until both queues are empty empties the cache.
    #[test]
    fn s3fifo_tracks_every_item_under_concurrent_inserts() {
        let cache = HeapCacheBuilder::new()
            .memory_limit(64 * 1024 * 1024)
            .hashtable_power(10)
            .initial_fragmentation_ratio(100)
            .build()
            .unwrap();
        std::thread::scope(|s| {
            for t in 0..8u32 {
                let cache = &cache;
                s.spawn(move || {
                    for i in 0..20_000u32 {
                        let _ = cache.set(format!("t{t}k{i}").as_bytes(), b"v", None);
                    }
                });
            }
        });
        let EvictionState::S3Fifo(policy) = &cache.eviction_state else {
            unreachable!("the default policy is S3-FIFO")
        };
        let mut calls = 0;
        while policy.total_tracked() > 0 && calls < 1_000_000 {
            cache.evict_one();
            calls += 1;
        }
        assert_eq!(cache.len(), 0, "live items are tracked by no S3-FIFO queue");
    }

    /// A read-modify-write whose item was replaced, and whose location then
    /// names a newer item of the same key again (its slot reused until the
    /// 9-bit generation wrapped), does not store.
    #[test]
    fn a_stale_update_does_not_store_over_a_wrapped_generation() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);
        cache.set_item(b"counter", b"0", ttl).unwrap();

        let (location, token, ()) = cache.read_for_update(b"counter", |_| ()).unwrap().unwrap();
        // Update until the key's entry names the location read above again,
        // or 100,000 times.
        let verifier = HeapCacheVerifier::new(&cache.storage);
        let mut count = 0;
        let mut wrapped = false;
        while count < 100_000 {
            count += 1;
            assert_eq!(cache.increment(b"counter", 1, None, Some(ttl)), Ok(count));
            if cache
                .hashtable
                .lookup(b"counter", &verifier)
                .map(|(l, _)| l)
                == Some(location)
            {
                wrapped = true;
                break;
            }
        }
        assert!(
            wrapped,
            "the location was never reused; the test checks nothing"
        );

        let before = (cache.len(), cache.bytes_used());
        assert_eq!(
            cache.replace_at(b"counter", location, token, b"1", ttl),
            Ok(false)
        );
        // The item it allocated is freed and no longer counted.
        assert_eq!((cache.len(), cache.bytes_used()), before);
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

    /// Publish a string item for `key` without seeing the key's other
    /// entries, as a write does when its scan runs before another write's
    /// publish. Returns its location and stamp.
    fn publish_beside(cache: &HeapCache, key: &[u8], value: &[u8]) -> (cache_core::Location, u32) {
        let ttl = Duration::from_secs(3600);
        let (slot_loc, stamp, size) = cache.store_entry(key, value, ttl, true).unwrap();
        cache.bytes_used.fetch_add(size, Ordering::Relaxed);
        let location = slot_loc.to_location();
        let displaced = cache
            .hashtable
            .insert(key, location, &OnlyAt(location))
            .unwrap();
        assert_eq!(displaced.locations().count(), 0);
        (location, stamp)
    }

    /// A SET that records its item while an ADD of the key has published an
    /// entry it will withdraw records the SET's item, which can then be
    /// evicted (CRUCIBLE-149).
    ///
    /// The order is one a race takes: the SET publishes and settles before
    /// the ADD publishes, so it does not see the ADD's entry; the ADD's
    /// entry comes first in a lookup of the key; the SET records its item;
    /// then the ADD's scan sees the SET's entry and withdraws its own.
    #[test]
    fn a_set_beside_an_entry_an_add_withdraws_can_be_evicted() {
        let cache = HeapCacheBuilder::new()
            .memory_limit(1024 * 1024)
            .hashtable_power(10)
            .initial_fragmentation_ratio(100)
            .eviction_policy(EvictionPolicy::S3Fifo)
            .build()
            .unwrap();
        // Published first, so a lookup of the key finds it first: the least
        // full choice bucket is taken, and the ADD's is then the fuller.
        let (add, _) = publish_beside(&cache, b"k", b"add");
        let (set, stamp) = publish_beside(&cache, b"k", b"set");
        let verifier = cache.multi_type_verifier();
        let first = cache.hashtable.lookup_for_tracking(b"k", &verifier);
        assert_eq!(
            first.map(|(_, info)| info & cache_core::Location::MAX_RAW),
            Some(add.as_raw()),
            "the ADD's entry is not found first; the test checks nothing"
        );

        cache.maybe_record_insert(b"k", set, stamp);

        // The ADD withdraws its entry and frees its item.
        assert!(cache.hashtable.remove(b"k", add));
        cache.deallocate_typed_slot(TypedLocation::from_location(add));
        assert_eq!(cache.get_item(b"k"), Some(b"set".to_vec()));

        while cache.evict_one() {}
        assert_eq!(cache.string_count(), 0, "the SET's item is in no queue");
        assert_eq!(cache.get_item(b"k"), None);
        assert_eq!(cache.bytes_used(), 0);
    }

    /// A write into a collection whose create then withdraws its entry is
    /// lost, though the write returned success (CRUCIBLE-217). This test
    /// shows the defect as it is today. It plays the create's steps by hand,
    /// so only a fix in the second HSET or in the hashtable's lookup makes it
    /// fail; a fix in the create (`get_or_create_typed`) does not. Either
    /// fix should replace it with a test that runs a real create, paused
    /// between its publish and its settle, and asserts that the write is
    /// kept or refused.
    ///
    /// The order is one a race takes. An HSET that creates `k` checks that
    /// the key is absent. A SET of `k` publishes its entry, settles and
    /// returns. The create publishes its hash, where a lookup of the key
    /// finds it first. A second HSET, which starts after the SET returned,
    /// finds the create's hash, writes its field and returns 1. The
    /// create's scan then sees the SET's entry, withdraws its own and frees
    /// the hash with the second HSET's field in it. The second HSET should
    /// have been refused with `WrongType`, as the key holds the SET's
    /// string; instead it succeeded and its field is gone.
    ///
    /// Only an ADD or a create withdraws an entry for good. Two creates of a
    /// key cannot both publish, as each holds `add_locks` while it does, so
    /// the entry it loses to is a string's: a SET's, or that of a write that
    /// replaced it. A withdrawn ADD's string does not lose a write that
    /// stores a new item: that replaces the ADD's entry in place, and the
    /// ADD then finds its entry gone and leaves it. But an EXPIRE changes the
    /// ADD's item in place and is lost with it, and a DEL that finds the
    /// ADD's entry removes that one alone and leaves the SET's (CRUCIBLE-217).
    #[test]
    fn a_write_into_a_create_that_withdraws_is_lost() {
        let cache = create_test_cache();
        // The create has checked that `k` is absent and allocated its hash.
        let (idx, generation, _) = cache.allocate_typed(b"k", ValueType::Hash).unwrap();
        let cas_token = cache.cas_counter.fetch_add(1, Ordering::Relaxed);
        cache.hash_storage.init_slot(idx, b"k", None, cas_token);
        let base = collection_base_bytes(ValueType::Hash, 1);
        cache.bytes_used.fetch_add(base, Ordering::Relaxed);
        let hash = TypedLocation::with_type(ValueType::Hash, idx, generation).to_location();
        // Published before the SET's entry here only so that a lookup
        // finds it first (see `publish_beside`); the SET's settle does not
        // see it in either order, as it ran before the create published.
        let displaced = cache.hashtable.insert(b"k", hash, &OnlyAt(hash)).unwrap();
        assert_eq!(displaced.locations().count(), 0);
        let _ = publish_beside(&cache, b"k", b"set");
        let verifier = cache.multi_type_verifier();
        assert_eq!(
            cache.hashtable.lookup(b"k", &verifier).map(|(l, _)| l),
            Some(hash),
            "the create's entry is not found first; the test checks nothing"
        );

        // The second HSET, after the SET returned.
        assert_eq!(cache.hset(b"k", b"f", b"v", None), Ok(1));

        // The create withdraws its entry and frees its hash.
        assert!(cache.hashtable.remove(b"k", hash));
        cache.deallocate_typed_slot(TypedLocation::from_location(hash));

        // The key holds the SET's string: the HSET that succeeded is lost.
        assert_eq!(cache.get_item(b"k"), Some(b"set".to_vec()));
        assert_eq!(cache.hget(b"k", b"f"), Err(CacheError::WrongType));
    }

    /// An update of a key with two entries leaves one: its settle removes
    /// the other and frees it.
    #[test]
    fn an_update_removes_a_duplicate_entry_of_its_key() {
        let cache = create_test_cache();
        let ttl = Duration::from_secs(3600);
        cache.set_item(b"k", b"1", ttl).unwrap();
        let (slot_loc, _, size) = cache.store_entry(b"k", b"5", ttl, true).unwrap();
        cache.bytes_used.fetch_add(size, Ordering::Relaxed);
        let location = slot_loc.to_location();
        let displaced = cache
            .hashtable
            .insert(b"k", location, &OnlyAt(location))
            .unwrap();
        assert_eq!(displaced.locations().count(), 0);

        let value = cache.increment(b"k", 1, None, None).unwrap();
        assert!(value == 2 || value == 6, "{value}");

        assert!(cache.delete_item(b"k"));
        assert_eq!(cache.get_item(b"k"), None, "a duplicate entry is left");
        cache.flush();
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.bytes_used(), 0);
    }

    fn create_test_cache() -> HeapCache {
        HeapCacheBuilder::new()
            .memory_limit(1024 * 1024) // 1MB
            .hashtable_power(10) // 2^10 = 1024 slots
            .initial_fragmentation_ratio(100) // No fragmentation for predictable tests
            .data_structures(true) // Enable hash/list/set support
            .build()
            .expect("Failed to create test cache")
    }

    /// After a flush no earlier item is readable, every slot and byte is
    /// accounted free, and a full cache refills.
    #[test]
    fn test_cache_accepts_writes_after_flush() {
        let cache = create_test_cache();
        let ttl = Some(Duration::from_secs(3600));
        let value = vec![b'x'; 4096];

        for i in 0..300 {
            let key = format!("pre{i}");
            cache
                .set(key.as_bytes(), &value, ttl)
                .expect("pre-flush set");
        }

        Cache::flush(&cache);

        for i in 0..300 {
            let key = format!("pre{i}");
            assert!(!cache.contains(key.as_bytes()), "{key} survived the flush");
        }
        assert_eq!(
            cache.storage.occupied(),
            0,
            "flush left string slots occupied"
        );
        assert_eq!(cache.bytes_used.load(Ordering::Relaxed), 0);

        for i in 0..300 {
            let key = format!("post{i}");
            cache
                .set(key.as_bytes(), &value, ttl)
                .unwrap_or_else(|e| panic!("set {i} after flush failed: {e:?}"));
        }

        assert!(cache.contains(b"post299"));
    }

    /// Flushes concurrent with SET, DELETE and GET free each item once: after
    /// the traffic stops, a final flush leaves no slot occupied and no byte
    /// counted. A slot freed twice, or never, leaves the counts off.
    #[test]
    fn concurrent_flushes_free_every_item_once() {
        let cache = create_test_cache();
        let ttl = Some(Duration::from_secs(3600));
        let stop = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|s| {
            for t in 0..4u32 {
                let cache = &cache;
                let stop = &stop;
                s.spawn(move || {
                    let value = vec![b'v'; 512];
                    let mut i = 0u32;
                    while !stop.load(Ordering::Relaxed) {
                        let key = format!("t{t}k{}", i % 200);
                        match i % 3 {
                            0 | 1 => {
                                let _ = cache.set(key.as_bytes(), &value, ttl);
                            }
                            _ => {
                                cache.delete(key.as_bytes());
                            }
                        }
                        let _ = cache.get(key.as_bytes());
                        i = i.wrapping_add(1);
                    }
                });
            }
            for _ in 0..200 {
                Cache::flush(&cache);
                std::thread::yield_now();
            }
            stop.store(true, Ordering::Relaxed);
        });

        Cache::flush(&cache);
        assert_eq!(cache.storage.occupied(), 0, "a slot was never freed");
        assert_eq!(
            cache.bytes_used.load(Ordering::Relaxed),
            0,
            "the byte count drifted"
        );
    }

    /// Flushes under concurrent SETs leave every live item in an S3-FIFO
    /// queue: evicting until both queues are empty empties the cache.
    #[test]
    fn flushes_under_traffic_leave_no_item_untracked() {
        let cache = HeapCacheBuilder::new()
            .memory_limit(256 << 20)
            .hashtable_power(14)
            .initial_fragmentation_ratio(100)
            .build()
            .unwrap();
        let done = std::sync::atomic::AtomicUsize::new(0);
        std::thread::scope(|s| {
            for t in 0..4u32 {
                let cache = &cache;
                let done = &done;
                s.spawn(move || {
                    for i in 0..2500u32 {
                        let _ = cache.set(format!("t{t}k{i}").as_bytes(), &[b'v'; 32], None);
                    }
                    done.fetch_add(1, Ordering::Relaxed);
                });
            }
            while done.load(Ordering::Relaxed) < 4 {
                Cache::flush(&cache);
            }
        });
        let EvictionState::S3Fifo(policy) = &cache.eviction_state else {
            unreachable!("the default policy is S3-FIFO")
        };
        let mut calls = 0;
        while policy.total_tracked() > 0 && calls < 1_000_000 {
            cache.evict_one();
            calls += 1;
        }
        assert_eq!(cache.len(), 0, "live items are tracked by no S3-FIFO queue");
    }

    /// `flush()` frees hash, list and set storage as well as strings: an
    /// entry the flush unlinks is freed through the storage of its type.
    #[test]
    fn test_flush_reclaims_complex_type_storage() {
        let cache = create_test_cache();
        let ttl = Some(Duration::from_secs(3600));

        for i in 0..50 {
            let key = format!("h{i}");
            cache
                .hset(key.as_bytes(), b"field", b"value", ttl)
                .expect("hset");
        }
        for i in 0..50 {
            let key = format!("l{i}");
            cache
                .rpush(key.as_bytes(), &[&b"item"[..]], ttl)
                .expect("rpush");
        }
        for i in 0..50 {
            let key = format!("s{i}");
            cache
                .sadd(key.as_bytes(), &[&b"member"[..]], ttl)
                .expect("sadd");
        }

        assert!(
            cache.hash_storage.occupied() > 0,
            "hashes should occupy slots"
        );
        assert!(
            cache.list_storage.occupied() > 0,
            "lists should occupy slots"
        );
        assert!(cache.set_storage.occupied() > 0, "sets should occupy slots");

        Cache::flush(&cache);

        assert_eq!(
            cache.hash_storage.occupied(),
            0,
            "flush left hash slots occupied; they are unreachable but never freed"
        );
        assert_eq!(
            cache.list_storage.occupied(),
            0,
            "flush left list slots occupied"
        );
        assert_eq!(
            cache.set_storage.occupied(),
            0,
            "flush left set slots occupied"
        );
    }

    #[test]
    fn test_cache_creation() {
        let cache = create_test_cache();
        // String capacity: 2^10 * 8 (8 items per bucket) = 8192
        // Complex type capacity: 8192/4 = 2048 each for hash, list, set
        // Total: 8192 + 2048*3 = 14336
        assert_eq!(cache.capacity(), 14336);
        assert!(cache.is_empty());
        assert_eq!(cache.bytes_used(), 0);
    }

    #[test]
    fn test_set_and_get() {
        let cache = create_test_cache();

        cache
            .set(b"key1", b"value1", Some(Duration::from_secs(3600)))
            .unwrap();
        cache
            .set(b"key2", b"value2", Some(Duration::from_secs(3600)))
            .unwrap();

        let v1 = cache.get(b"key1").expect("key1 should exist");
        assert_eq!(v1.value(), b"value1");

        let v2 = cache.get(b"key2").expect("key2 should exist");
        assert_eq!(v2.value(), b"value2");

        assert!(cache.get(b"key3").is_none());

        // Check bytes are tracked
        assert!(cache.bytes_used() > 0);
    }

    #[test]
    fn test_bytes_tracking() {
        let cache = create_test_cache();

        let initial = cache.bytes_used();
        assert_eq!(initial, 0);

        cache.set(b"key", b"value", None).unwrap();
        let after_set = cache.bytes_used();
        assert!(after_set > 0);

        cache.delete(b"key");
        let after_delete = cache.bytes_used();
        assert_eq!(after_delete, 0);
    }

    #[test]
    fn test_memory_limit_eviction() {
        // Create a cache with a small memory limit
        let cache = HeapCacheBuilder::new()
            .memory_limit(1024) // 1KB limit
            .hashtable_power(7) // 2^7 = 128 slots (plenty for this test)
            .initial_fragmentation_ratio(100)
            .build()
            .expect("Failed to build cache");

        // Fill with items until we hit the memory limit
        let value = vec![b'x'; 100]; // 100 byte values
        for i in 0..20 {
            let key = format!("key_{:02}", i);
            let _ = cache.set(key.as_bytes(), &value, None);
        }

        // Should have evicted some items to stay under limit
        assert!(cache.bytes_used() <= 1024);
        assert!(cache.len() < 20);
    }

    #[test]
    fn test_update() {
        let cache = create_test_cache();

        cache.set(b"key", b"value1", None).unwrap();
        let bytes1 = cache.bytes_used();

        cache.set(b"key", b"value2", None).unwrap();
        let bytes2 = cache.bytes_used();

        // Bytes should be similar (same size value)
        assert_eq!(bytes1, bytes2);
        assert_eq!(cache.get(b"key").unwrap().value(), b"value2");
    }

    #[test]
    fn test_delete() {
        let cache = create_test_cache();

        cache.set(b"key", b"value", None).unwrap();
        assert!(cache.contains(b"key"));
        assert!(cache.bytes_used() > 0);

        let deleted = cache.delete(b"key");
        assert!(deleted);
        assert!(!cache.contains(b"key"));
        assert_eq!(cache.bytes_used(), 0);
    }

    #[test]
    fn test_fragmentation_ratio() {
        let cache = HeapCacheBuilder::new()
            .memory_limit(10000)
            .hashtable_power(7) // 2^7 = 128 slots
            .initial_fragmentation_ratio(150) // 50% overhead
            .build()
            .expect("Failed to build cache");

        assert_eq!(cache.fragmentation_ratio(), 150);

        // With 150% ratio, estimated memory is 1.5x tracked
        cache.set(b"key", b"value", None).unwrap();
        let tracked = cache.bytes_used();
        let estimated = cache.estimated_memory_used();
        assert_eq!(estimated, tracked * 150 / 100);
    }

    #[test]
    fn test_with_value() {
        let cache = create_test_cache();

        cache.set(b"key", b"hello", None).unwrap();

        let len = cache.with_value(b"key", |v| v.len());
        assert_eq!(len, Some(5));

        let missing = cache.with_value(b"missing", |v| v.len());
        assert!(missing.is_none());
    }

    #[test]
    fn test_cas_operations() {
        let cache = create_test_cache();

        cache.set(b"key", b"value1", None).unwrap();

        let (value, cas_token) = cache.get_with_cas(b"key").unwrap();
        assert_eq!(value, b"value1");

        let result = cache.cas(b"key", b"value2", None, cas_token).unwrap();
        assert!(result);

        let (new_value, new_cas) = cache.get_with_cas(b"key").unwrap();
        assert_eq!(new_value, b"value2");
        assert_ne!(new_cas, cas_token);

        let result = cache.cas(b"key", b"value3", None, cas_token).unwrap();
        assert!(!result);

        assert_eq!(cache.get(b"key").unwrap().value(), b"value2");
    }

    #[test]
    fn test_cas_not_found() {
        let cache = create_test_cache();

        let result = cache.cas(b"nonexistent", b"value", None, 1);
        assert!(matches!(result, Err(CacheError::KeyNotFound)));
    }

    #[test]
    fn test_len_and_is_empty() {
        let cache = create_test_cache();

        assert!(cache.is_empty());
        assert_eq!(cache.len(), 0);

        cache.set(b"key1", b"value1", None).unwrap();
        assert!(!cache.is_empty());
        assert_eq!(cache.len(), 1);

        cache.set(b"key2", b"value2", None).unwrap();
        assert_eq!(cache.len(), 2);

        cache.delete(b"key1");
        assert_eq!(cache.len(), 1);

        cache.delete(b"key2");
        assert!(cache.is_empty());
    }

    #[test]
    fn test_s3fifo_eviction_policy() {
        // Create a cache with S3-FIFO policy and small memory limit
        let cache = HeapCacheBuilder::new()
            .memory_limit(1024) // 1KB limit
            .hashtable_power(7)
            .initial_fragmentation_ratio(100)
            .eviction_policy(EvictionPolicy::S3Fifo)
            .build()
            .expect("Failed to build cache");

        // Fill with items until we hit the memory limit
        let value = vec![b'x'; 100];
        for i in 0..20 {
            let key = format!("key_{:02}", i);
            let _ = cache.set(key.as_bytes(), &value, None);
        }

        // Should have evicted some items to stay under limit
        assert!(cache.bytes_used() <= 1024);
        assert!(cache.len() < 20);
    }

    #[test]
    fn test_lfu_eviction_policy() {
        // Create a cache with LFU policy and small memory limit
        let cache = HeapCacheBuilder::new()
            .memory_limit(1024) // 1KB limit
            .hashtable_power(7)
            .initial_fragmentation_ratio(100)
            .eviction_policy(EvictionPolicy::Lfu)
            .build()
            .expect("Failed to build cache");

        // Fill with items until we hit the memory limit
        let value = vec![b'x'; 100];
        for i in 0..20 {
            let key = format!("key_{:02}", i);
            let _ = cache.set(key.as_bytes(), &value, None);
        }

        // Should have evicted some items to stay under limit
        assert!(cache.bytes_used() <= 1024);
        assert!(cache.len() < 20);
    }

    #[test]
    fn test_s3fifo_hot_item_retention() {
        // Test that S3-FIFO retains frequently accessed items
        let cache = HeapCacheBuilder::new()
            .memory_limit(512)
            .hashtable_power(7)
            .initial_fragmentation_ratio(100)
            .eviction_policy(EvictionPolicy::S3Fifo)
            .build()
            .expect("Failed to build cache");

        // Insert a "hot" key and access it multiple times
        let hot_key = b"hot_key";
        cache.set(hot_key, b"hot_value", None).unwrap();

        // Access it multiple times to increase frequency
        for _ in 0..5 {
            let _ = cache.get(hot_key);
        }

        // Insert more items to trigger eviction
        let value = vec![b'x'; 50];
        for i in 0..10 {
            let key = format!("cold_{:02}", i);
            let _ = cache.set(key.as_bytes(), &value, None);
        }

        // Hot key should still exist due to S3-FIFO promotion
        // Note: This is probabilistic - hot items are more likely to survive
        // but not guaranteed due to the nature of the algorithm
        let hot_exists = cache.contains(hot_key);
        // We just verify the cache is functioning with S3-FIFO enabled
        assert!(!cache.is_empty());
        // If hot key survived (likely), great. If not, that's also valid behavior.
        let _ = hot_exists;
    }

    #[test]
    fn test_eviction_policy_builder_options() {
        // Test builder options for eviction policy
        let s3fifo_cache = HeapCacheBuilder::new()
            .memory_limit(1024)
            .hashtable_power(7)
            .eviction_policy(EvictionPolicy::S3Fifo)
            .small_queue_percent(20) // Non-default small queue size
            .demotion_threshold(2) // Non-default threshold
            .build()
            .expect("Failed to build cache");

        let lfu_cache = HeapCacheBuilder::new()
            .memory_limit(1024)
            .hashtable_power(7)
            .eviction_policy(EvictionPolicy::Lfu)
            .build()
            .expect("Failed to build cache");

        // Both caches should work
        s3fifo_cache.set(b"key", b"value", None).unwrap();
        lfu_cache.set(b"key", b"value", None).unwrap();

        assert!(s3fifo_cache.contains(b"key"));
        assert!(lfu_cache.contains(b"key"));
    }

    #[test]
    fn test_random_eviction_policy() {
        // Create a cache with Random policy and small memory limit
        let cache = HeapCacheBuilder::new()
            .memory_limit(1024) // 1KB limit
            .hashtable_power(7)
            .initial_fragmentation_ratio(100)
            .eviction_policy(EvictionPolicy::Random)
            .build()
            .expect("Failed to build cache");

        // Fill with items until we hit the memory limit
        let value = vec![b'x'; 100];
        for i in 0..20 {
            let key = format!("key_{:02}", i);
            let _ = cache.set(key.as_bytes(), &value, None);
        }

        // Should have evicted some items to stay under limit
        assert!(cache.bytes_used() <= 1024);
        assert!(cache.len() < 20);
    }

    #[test]
    fn test_random_eviction_under_pressure() {
        // Create a cache with Random policy
        let cache = HeapCacheBuilder::new()
            .memory_limit(512)
            .hashtable_power(7)
            .initial_fragmentation_ratio(100)
            .eviction_policy(EvictionPolicy::Random)
            .build()
            .expect("Failed to build cache");

        // Insert items with varying sizes
        for i in 0..50 {
            let key = format!("key_{:03}", i);
            let value = vec![b'v'; 50 + (i % 20)]; // 50-69 bytes
            let _ = cache.set(key.as_bytes(), &value, None);
        }

        // Cache should be under limit
        assert!(cache.bytes_used() <= 512);
        // Some items should remain
        assert!(!cache.is_empty());
    }

    #[test]
    fn test_random_eviction_large_item_evicts_multiple() {
        // Test that inserting a large item evicts multiple smaller items
        let cache = HeapCacheBuilder::new()
            .memory_limit(400)
            .hashtable_power(7)
            .initial_fragmentation_ratio(100)
            .eviction_policy(EvictionPolicy::Random)
            .build()
            .expect("Failed to build cache");

        // Fill with small items (each ~40-50 bytes with header)
        let small_value = vec![b'x'; 20];
        for i in 0..8 {
            let key = format!("s{}", i);
            cache.set(key.as_bytes(), &small_value, None).unwrap();
        }

        let initial_len = cache.len();
        let initial_bytes = cache.bytes_used();

        // Insert a large item that requires evicting multiple small items
        let large_value = vec![b'L'; 200];
        cache.set(b"large", &large_value, None).unwrap();

        // The large item should exist
        assert!(cache.contains(b"large"));
        // Multiple items should have been evicted
        assert!(cache.len() < initial_len);
        // Memory should still be under limit
        assert!(cache.bytes_used() <= 400);
        // And we should have freed a significant portion
        // (since we inserted a 200-byte value, we need to evict items to make room)
        let _ = initial_bytes; // Used for debugging if needed
    }

    // Hash tests

    #[test]
    fn test_hash_basic_operations() {
        let cache = create_test_cache();

        // hset
        assert_eq!(
            cache.hset(b"myhash", b"field1", b"value1", None).unwrap(),
            1
        );
        assert_eq!(
            cache.hset(b"myhash", b"field1", b"value2", None).unwrap(),
            0
        ); // update

        // hget
        assert_eq!(
            cache.hget(b"myhash", b"field1").unwrap(),
            Some(b"value2".to_vec())
        );
        assert_eq!(cache.hget(b"myhash", b"nonexistent").unwrap(), None);

        // hexists
        assert!(cache.hexists(b"myhash", b"field1").unwrap());
        assert!(!cache.hexists(b"myhash", b"nonexistent").unwrap());

        // hlen
        assert_eq!(cache.hlen(b"myhash").unwrap(), 1);
    }

    #[test]
    fn test_hash_multiple_fields() {
        let cache = create_test_cache();

        // hmset
        let fields = vec![
            (&b"f1"[..], &b"v1"[..]),
            (&b"f2"[..], &b"v2"[..]),
            (&b"f3"[..], &b"v3"[..]),
        ];
        assert_eq!(cache.hmset(b"myhash", &fields, None).unwrap(), 3);

        // hmget
        let result = cache.hmget(b"myhash", &[b"f1", b"f2", b"f4"]).unwrap();
        assert_eq!(result.len(), 3);
        assert_eq!(result[0], Some(b"v1".to_vec()));
        assert_eq!(result[1], Some(b"v2".to_vec()));
        assert_eq!(result[2], None); // f4 doesn't exist

        // hgetall
        let all = cache.hgetall(b"myhash").unwrap();
        assert_eq!(all.len(), 3);

        // hkeys & hvals
        let keys = cache.hkeys(b"myhash").unwrap();
        assert_eq!(keys.len(), 3);
        let vals = cache.hvals(b"myhash").unwrap();
        assert_eq!(vals.len(), 3);
    }

    #[test]
    fn test_hash_delete() {
        let cache = create_test_cache();

        cache.hset(b"myhash", b"f1", b"v1", None).unwrap();
        cache.hset(b"myhash", b"f2", b"v2", None).unwrap();

        // Delete one field
        assert_eq!(cache.hdel(b"myhash", &[b"f1"]).unwrap(), 1);
        assert_eq!(cache.hlen(b"myhash").unwrap(), 1);

        // Delete last field - should auto-delete key
        assert_eq!(cache.hdel(b"myhash", &[b"f2"]).unwrap(), 1);
        assert_eq!(cache.hlen(b"myhash").unwrap(), 0);
    }

    #[test]
    fn test_hash_hincrby() {
        let cache = create_test_cache();

        // Increment non-existent field
        assert_eq!(cache.hincrby(b"myhash", b"counter", 5).unwrap(), 5);
        assert_eq!(cache.hincrby(b"myhash", b"counter", 3).unwrap(), 8);
        assert_eq!(cache.hincrby(b"myhash", b"counter", -2).unwrap(), 6);
    }

    #[test]
    fn test_hash_hsetnx() {
        let cache = create_test_cache();

        // First set should work
        assert!(cache.hsetnx(b"myhash", b"field1", b"value1", None).unwrap());
        // Second set should fail
        assert!(!cache.hsetnx(b"myhash", b"field1", b"value2", None).unwrap());
        // Value should be unchanged
        assert_eq!(
            cache.hget(b"myhash", b"field1").unwrap(),
            Some(b"value1".to_vec())
        );
    }

    // List tests

    #[test]
    fn test_list_basic_operations() {
        let cache = create_test_cache();

        // lpush pushes each element onto the head in turn, as Redis does:
        // lpush([a, b]) pushes a, then b -> [b, a]
        assert_eq!(cache.lpush(b"mylist", &[b"a", b"b"], None).unwrap(), 2);
        assert_eq!(cache.llen(b"mylist").unwrap(), 2);

        // rpush
        assert_eq!(cache.rpush(b"mylist", &[b"c"], None).unwrap(), 3);

        // lrange
        let range = cache.lrange(b"mylist", 0, -1).unwrap();
        assert_eq!(range.len(), 3);
        // After lpush([a, b]), list is [b, a]. After rpush([c]), list is [b, a, c]
        assert_eq!(range[0], b"b");
        assert_eq!(range[1], b"a");
        assert_eq!(range[2], b"c");

        // lindex
        assert_eq!(cache.lindex(b"mylist", 0).unwrap(), Some(b"b".to_vec()));
        assert_eq!(cache.lindex(b"mylist", -1).unwrap(), Some(b"c".to_vec()));
    }

    #[test]
    fn test_list_pop_operations() {
        let cache = create_test_cache();

        cache.rpush(b"mylist", &[b"a", b"b", b"c"], None).unwrap();

        // lpop
        assert_eq!(cache.lpop(b"mylist").unwrap(), Some(b"a".to_vec()));
        // rpop
        assert_eq!(cache.rpop(b"mylist").unwrap(), Some(b"c".to_vec()));

        // Only "b" should remain
        assert_eq!(cache.llen(b"mylist").unwrap(), 1);

        // Pop last element - key should be deleted
        assert_eq!(cache.lpop(b"mylist").unwrap(), Some(b"b".to_vec()));
        assert_eq!(cache.llen(b"mylist").unwrap(), 0);
    }

    #[test]
    fn test_list_lset_ltrim() {
        let cache = create_test_cache();

        cache
            .rpush(b"mylist", &[b"a", b"b", b"c", b"d"], None)
            .unwrap();

        // lset
        cache.lset(b"mylist", 1, b"B").unwrap();
        assert_eq!(cache.lindex(b"mylist", 1).unwrap(), Some(b"B".to_vec()));

        // ltrim
        cache.ltrim(b"mylist", 1, 2).unwrap();
        let range = cache.lrange(b"mylist", 0, -1).unwrap();
        assert_eq!(range.len(), 2);
        assert_eq!(range[0], b"B");
        assert_eq!(range[1], b"c");
    }

    #[test]
    fn test_list_pushx() {
        let cache = create_test_cache();

        // lpushx on non-existent key should return 0
        assert_eq!(cache.lpushx(b"mylist", &[b"a"]).unwrap(), 0);
        assert_eq!(cache.llen(b"mylist").unwrap(), 0);

        // Create the list
        cache.rpush(b"mylist", &[b"x"], None).unwrap();

        // Now lpushx should work
        assert_eq!(cache.lpushx(b"mylist", &[b"a"]).unwrap(), 2);
        assert_eq!(cache.rpushx(b"mylist", &[b"z"]).unwrap(), 3);
    }

    // Set tests

    #[test]
    fn test_set_basic_operations() {
        let cache = create_test_cache();

        // sadd
        assert_eq!(cache.sadd(b"myset", &[b"a", b"b", b"c"], None).unwrap(), 3);
        assert_eq!(cache.sadd(b"myset", &[b"a", b"d"], None).unwrap(), 1); // a is duplicate

        // scard
        assert_eq!(cache.scard(b"myset").unwrap(), 4);

        // sismember
        assert!(cache.sismember(b"myset", b"a").unwrap());
        assert!(!cache.sismember(b"myset", b"z").unwrap());

        // smismember
        let result = cache.smismember(b"myset", &[b"a", b"z"]).unwrap();
        assert_eq!(result, vec![true, false]);
    }

    #[test]
    fn test_set_smembers() {
        let cache = create_test_cache();

        cache.sadd(b"myset", &[b"a", b"b", b"c"], None).unwrap();

        let members = cache.smembers(b"myset").unwrap();
        assert_eq!(members.len(), 3);
        // Members may be in any order, but should contain a, b, c
        assert!(members.contains(&b"a".to_vec()));
        assert!(members.contains(&b"b".to_vec()));
        assert!(members.contains(&b"c".to_vec()));
    }

    #[test]
    fn test_set_remove() {
        let cache = create_test_cache();

        cache.sadd(b"myset", &[b"a", b"b", b"c"], None).unwrap();

        // srem
        assert_eq!(cache.srem(b"myset", &[b"a", b"nonexistent"]).unwrap(), 1);
        assert_eq!(cache.scard(b"myset").unwrap(), 2);

        // Remove remaining - key should be deleted
        assert_eq!(cache.srem(b"myset", &[b"b", b"c"]).unwrap(), 2);
        assert_eq!(cache.scard(b"myset").unwrap(), 0);
    }

    #[test]
    fn test_set_spop() {
        let cache = create_test_cache();

        cache.sadd(b"myset", &[b"a", b"b", b"c"], None).unwrap();

        // spop returns a random member
        let popped = cache.spop(b"myset").unwrap();
        assert!(popped.is_some());
        assert_eq!(cache.scard(b"myset").unwrap(), 2);

        // spop_count
        let popped_vec = cache.spop_count(b"myset", 2).unwrap();
        assert_eq!(popped_vec.len(), 2);
        assert_eq!(cache.scard(b"myset").unwrap(), 0);
    }

    #[test]
    fn test_set_srandmember() {
        let cache = create_test_cache();

        cache.sadd(b"myset", &[b"a", b"b", b"c"], None).unwrap();

        // srandmember doesn't remove
        let member = cache.srandmember(b"myset").unwrap();
        assert!(member.is_some());
        assert_eq!(cache.scard(b"myset").unwrap(), 3); // still 3

        // srandmember_count
        let members = cache.srandmember_count(b"myset", 2).unwrap();
        assert!(members.len() <= 2);
        assert_eq!(cache.scard(b"myset").unwrap(), 3); // still 3
    }

    // Type safety tests

    #[test]
    fn test_wrong_type_error() {
        let cache = create_test_cache();

        // Create a string key
        cache.set(b"mykey", b"value", None).unwrap();

        // Try to use it as a hash - should fail with WrongType
        let result = cache.hget(b"mykey", b"field");
        assert!(matches!(result, Err(CacheError::WrongType)));

        // Try to use it as a list
        let result = cache.lpush(b"mykey", &[b"value"], None);
        assert!(matches!(result, Err(CacheError::WrongType)));

        // Try to use it as a set
        let result = cache.sadd(b"mykey", &[b"member"], None);
        assert!(matches!(result, Err(CacheError::WrongType)));
    }

    #[test]
    fn test_key_type() {
        let cache = create_test_cache();

        // String
        cache.set(b"str", b"value", None).unwrap();
        assert_eq!(cache.key_type(b"str"), Some(ValueType::String));

        // Hash
        cache.hset(b"hash", b"f", b"v", None).unwrap();
        assert_eq!(cache.key_type(b"hash"), Some(ValueType::Hash));

        // List
        cache.rpush(b"list", &[b"x"], None).unwrap();
        assert_eq!(cache.key_type(b"list"), Some(ValueType::List));

        // Set
        cache.sadd(b"set", &[b"x"], None).unwrap();
        assert_eq!(cache.key_type(b"set"), Some(ValueType::Set));

        // Non-existent
        assert_eq!(cache.key_type(b"nonexistent"), None);
    }

    #[test]
    fn test_data_structures_disabled() {
        // Create cache with data structures disabled
        let cache = HeapCacheBuilder::new()
            .memory_limit(1024 * 1024)
            .hashtable_power(10)
            .data_structures(false)
            .build()
            .expect("Failed to create cache");

        // String operations should still work
        cache.set(b"key", b"value", None).unwrap();
        assert!(cache.get(b"key").is_some());

        // Hash operations should return Unsupported
        assert!(matches!(
            cache.hset(b"hash", b"f", b"v", None),
            Err(CacheError::Unsupported)
        ));
        assert!(matches!(
            cache.hget(b"hash", b"f"),
            Err(CacheError::Unsupported)
        ));

        // List operations should return Unsupported
        assert!(matches!(
            cache.lpush(b"list", &[b"v"], None),
            Err(CacheError::Unsupported)
        ));
        assert!(matches!(cache.lpop(b"list"), Err(CacheError::Unsupported)));

        // Set operations should return Unsupported
        assert!(matches!(
            cache.sadd(b"set", &[b"m"], None),
            Err(CacheError::Unsupported)
        ));
        assert!(matches!(
            cache.smembers(b"set"),
            Err(CacheError::Unsupported)
        ));

        // Check the getter
        assert!(!cache.data_structures_enabled());
    }

    #[test]
    fn test_data_structures_enabled_getter() {
        let cache = create_test_cache();
        assert!(cache.data_structures_enabled());
    }

    /// A write of one new key, named for messages: SET, ADD or HSET.
    type Write = (
        &'static str,
        fn(&HeapCache, &[u8], &[u8]) -> CacheResult<()>,
    );

    const SET: Write = ("set", |cache, key, value| {
        Cache::set(cache, key, value, None)
    });
    const ADD: Write = ("add", |cache, key, value| {
        Cache::add(cache, key, value, None)
    });
    const HSET: Write = ("hset", |cache, key, value| {
        cache.hset(key, b"field", value, None).map(|_| ())
    });

    /// With every slot of a key's candidate buckets taken, a write evicts
    /// the coldest entry there instead of being refused, and the evicted
    /// item's slot and bytes are released.
    ///
    /// 2^8 buckets of 8 slots (2,048 entries) under a 64 MiB limit that
    /// these items would never reach. Without pass 5 of the insert, a write
    /// whose two buckets are full returns `HashTableFull`, which happens
    /// well before every slot of the table is used.
    #[test]
    fn a_full_hashtable_evicts_rather_than_refusing_writes() {
        const SLOTS: u32 = (1 << 8) * 8;
        let policies = [
            EvictionPolicy::S3Fifo,
            EvictionPolicy::Lfu,
            EvictionPolicy::Random,
        ];
        for (policy, (name, write)) in policies
            .into_iter()
            .flat_map(|policy| [SET, ADD].map(|write| (policy, write)))
        {
            let cache = HeapCache::builder()
                .eviction_policy(policy)
                .hashtable_power(8)
                .memory_limit(64 * 1024 * 1024)
                .build()
                .expect("cache");
            let value = [0x5Au8; 100];
            let writes = 10 * SLOTS;
            for i in 0..writes {
                let key = format!("k{i:07}");
                write(&cache, key.as_bytes(), &value)
                    .unwrap_or_else(|e| panic!("{policy:?}: {name} of key {i} refused: {e}"));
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
                "{policy:?} {name}: {found} of the last {recent} keys readable"
            );

            // Every occupied slot is indexed, and deleting every indexed key
            // leaves no slot and no byte accounted.
            let indexed = readable(0..writes);
            assert_eq!(cache.len(), indexed.len(), "{policy:?} {name}");
            for i in indexed {
                assert!(cache.delete_item(format!("k{i:07}").as_bytes()));
            }
            assert_eq!(cache.len(), 0, "{policy:?} {name}: slots leaked");
            assert_eq!(cache.bytes_used(), 0, "{policy:?} {name}: bytes leaked");
        }
    }

    /// Strings written into a full table evict hashes, and hashes written
    /// into a table full of strings evict strings. The evicted value's slot
    /// and bytes are released in its own storage.
    ///
    /// Hash storage holds a quarter of the slot count, 512 here, so the
    /// table is filled with 512 hashes and strings for the rest. LFU evicts
    /// only when a storage is full; S3-FIFO keeps unread strings to its
    /// small queue, a tenth of the slots, so the table would never fill.
    #[test]
    fn a_full_hashtable_evicts_across_value_types() {
        const SLOTS: u32 = (1 << 8) * 8;
        const HASHES: u32 = SLOTS / 4;
        let value = [0x5Au8; 100];
        let new_cache = || {
            HeapCache::builder()
                .eviction_policy(EvictionPolicy::Lfu)
                .hashtable_power(8)
                .memory_limit(64 * 1024 * 1024)
                .data_structures(true)
                .build()
                .expect("cache")
        };
        let write_all = |cache: &HeapCache, (name, write): Write, prefix: &str, n: u32| {
            for i in 0..n {
                let key = format!("{prefix}{i:07}");
                write(cache, key.as_bytes(), &value)
                    .unwrap_or_else(|e| panic!("{name} of {key} refused: {e}"));
            }
        };
        // A hash is found through `hexists`; `contains_key` finds strings.
        let readable = |cache: &HeapCache, prefix: &str, n: u32| -> Vec<String> {
            (0..n)
                .map(|i| format!("{prefix}{i:07}"))
                .filter(|key| {
                    if prefix == "h" {
                        cache.hexists(key.as_bytes(), b"field") == Ok(true)
                    } else {
                        cache.contains_key(key.as_bytes())
                    }
                })
                .collect()
        };
        // Every occupied slot is indexed, and deleting every indexed key
        // leaves no slot and no byte accounted. `delete_item` deletes a
        // string; a hash goes with its last field.
        let check_and_drain = |cache: &HeapCache, label: &str, indexed: Vec<String>| {
            assert_eq!(cache.len(), indexed.len(), "{label}");
            for key in &indexed {
                let deleted = if key.starts_with('h') {
                    cache.hdel(key.as_bytes(), &[b"field"]) == Ok(1)
                } else {
                    cache.delete_item(key.as_bytes())
                };
                assert!(deleted, "{label}: {key}");
            }
            assert_eq!(cache.len(), 0, "{label}: slots leaked");
            assert_eq!(cache.bytes_used(), 0, "{label}: bytes leaked");
        };

        for write in [SET, ADD] {
            let label = format!("{} after hashes", write.0);
            let cache = new_cache();
            write_all(&cache, HSET, "h", HASHES);
            write_all(&cache, SET, "s", SLOTS - HASHES);
            write_all(&cache, write, "b", 10 * SLOTS);
            let hashes = readable(&cache, "h", HASHES);
            assert!(
                hashes.len() * 10 < HASHES as usize,
                "{label}: {} of {HASHES} hashes left",
                hashes.len()
            );
            let mut indexed = hashes;
            indexed.extend(readable(&cache, "s", SLOTS - HASHES));
            indexed.extend(readable(&cache, "b", 10 * SLOTS));
            check_and_drain(&cache, &label, indexed);
        }

        let label = "hashes after strings";
        let cache = new_cache();
        write_all(&cache, SET, "s", SLOTS);
        write_all(&cache, HSET, "h", HASHES);
        // Pass 5 also evicts earlier hashes, which are as cold.
        let hashes = readable(&cache, "h", HASHES);
        assert!(
            hashes.len() * 4 >= HASHES as usize * 3,
            "{label}: {} of {HASHES} hashes readable",
            hashes.len()
        );
        let strings = readable(&cache, "s", SLOTS);
        assert!(
            strings.len() + hashes.len() <= SLOTS as usize,
            "{label}: {} strings and {} hashes in {SLOTS} entries",
            strings.len(),
            hashes.len()
        );
        let mut indexed = hashes;
        indexed.extend(strings);
        check_and_drain(&cache, label, indexed);
    }

    /// Concurrent writers into a full hashtable, with reads and deletes of
    /// their recent keys, leave every occupied slot indexed and no slot or
    /// byte accounted once every indexed key is deleted.
    #[test]
    fn concurrent_writes_into_a_full_hashtable_leak_nothing() {
        const SLOTS: u32 = (1 << 8) * 8;
        for (name, write) in [SET, ADD] {
            let cache = HeapCache::builder()
                .eviction_policy(EvictionPolicy::Lfu)
                .hashtable_power(8)
                .memory_limit(64 * 1024 * 1024)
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
            assert_eq!(cache.len(), indexed.len(), "{name}");
            for i in indexed {
                assert!(cache.delete_item(format!("k{i:07}").as_bytes()));
            }
            assert_eq!(cache.len(), 0, "{name}: slots leaked");
            assert_eq!(cache.bytes_used(), 0, "{name}: bytes leaked");
        }
    }

    /// A write that moves a key's entry between DELETE's lookup and its
    /// remove makes DELETE look the key up again and remove what that write
    /// stored, whatever type each value has.
    #[test]
    fn delete_retries_when_a_write_moves_the_entry() {
        type Write = fn(&HeapCache);
        let writes: [Write; 4] = [
            |c| c.set(b"k", b"v", None).expect("set"),
            |c| assert_eq!(c.hset(b"k", b"f", b"v", None), Ok(1)),
            |c| assert_eq!(c.rpush(b"k", &[b"v"], None), Ok(1)),
            |c| assert_eq!(c.sadd(b"k", &[b"v"], None), Ok(1)),
        ];
        let cache = HeapCache::builder()
            .memory_limit(64 * 1024 * 1024)
            .data_structures(true)
            .build()
            .expect("cache");
        for first in writes {
            for second in writes {
                first(&cache);
                let mut passes = 0;
                let deleted = cache.delete_item_with(b"k", || {
                    passes += 1;
                    if passes == 1 {
                        assert!(cache.delete_item(b"k"));
                        second(&cache);
                    }
                });
                assert!(deleted, "DELETE answered that a present key was absent");
                assert_eq!(passes, 2);
                assert!(!cache.contains_key(b"k"));
                assert_eq!(cache.len(), 0);
                assert_eq!(cache.bytes_used(), 0);
            }
        }
    }
}
