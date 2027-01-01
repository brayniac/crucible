//! Hash storage for Redis-like hash data structures.
//!
//! Provides per-slot RwLock protected hash storage with efficient small/large
//! encoding for fields.
//!
//! # Naming a slot
//!
//! An operation on a hash names its slot by index, generation and key.
//! The generation has 9 bits, so it matches again once the slot has been
//! freed 512 times; the key, compared under the slot's lock, keeps a stale
//! location from reaching another key's hash. Where an operation's doc
//! says the slot no longer holds `expected_gen`, it means this pair. See
//! `MAX_GENERATION` in `location.rs`.
//!
//! # Design
//!
//! - Each slot holds a hash (field -> value mapping)
//! - Uses RwLock for concurrent read access with exclusive write
//! - Small hashes (≤8 fields) use SmallVec for cache efficiency
//! - Large hashes switch to HashMap for O(1) lookup
//! - Free list uses Treiber stack (lock-free allocation/deallocation)

use parking_lot::RwLock;
use smallvec::SmallVec;
use std::collections::HashMap;
use std::time::Duration;

use crate::alloc_size::{Table, alloc_bytes, boxed_bytes, hash_table_bytes};
use crate::location::Unlink;
use crate::sync::{AtomicU32, AtomicU64, Ordering, spin_loop};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

/// Threshold for switching from SmallVec to HashMap.
const SMALL_HASH_THRESHOLD: usize = 8;

/// Sentinel value indicating an empty free list.
const EMPTY_FREE_LIST: u32 = u32::MAX;

/// Bytes `bytes_used` counts for a field and its value apart from the
/// container that holds the pair: the two boxes, as the allocator sizes them
/// (see `alloc_size.rs`). Every write, removal and free of a field uses this
/// one figure, so freeing a hash subtracts exactly what its writes added.
#[inline]
pub(crate) fn field_bytes(field_len: usize, value_len: usize) -> usize {
    boxed_bytes(field_len) + boxed_bytes(value_len)
}

/// Storage for hash field-value pairs.
///
/// Uses RwLock per slot for read-heavy workloads while allowing atomic field updates.
pub struct HashStorage {
    /// Slots containing hash data.
    slots: Vec<HashSlot>,
    /// Head of the free list (Treiber stack with version tag).
    free_head: AtomicU64,
    /// Number of currently occupied slots.
    occupied_count: AtomicU32,
    /// One past the highest slot index allocated since construction or the
    /// last `reset_all`. Every occupied slot is below it, so eviction samples
    /// only this prefix of the array.
    high_water: AtomicU32,
    /// The cache's `bytes_used`. A write that grows or shrinks a hash's
    /// container changes it by as much, under the slot's lock: a free of the
    /// hash, which subtracts the container with the rest of its size, then
    /// cannot subtract the growth before it is added.
    bytes_used: Arc<AtomicUsize>,
}

/// A single hash slot with RwLock protection.
pub struct HashSlot {
    /// Generation counter for ABA protection. Counts every free of the slot in full; a location carries its low
    /// 9 bits, and an S3-FIFO queue entry all 32 (see [`Self::stamp`]).
    generation: AtomicU32,
    /// Next free slot index (when in free list).
    next_free: AtomicU32,
    /// Hash data protected by RwLock.
    data: RwLock<Option<HashSlotData>>,
}

/// Internal hash data for an occupied slot.
struct HashSlotData {
    /// The key this hash is stored under (for verification).
    key: Box<[u8]>,
    /// Hash fields (small or large representation).
    fields: HashFields,
    /// Expiration time in seconds since Unix epoch (0 = no expiry).
    expire_at: u32,
    /// CAS token for optimistic locking (reserved for future use).
    #[allow(dead_code)]
    cas_token: u64,
}

impl HashSlotData {
    /// The bytes `bytes_used` counts for this hash.
    ///
    /// The key's box, the container of the fields at its present capacity,
    /// and each field and value; the slot itself is allocated with the
    /// storage. [`HashStorage::base_bytes`] is this for a new hash.
    fn size(&self) -> usize {
        let fields: usize = self
            .fields
            .iter()
            .map(|(f, v)| field_bytes(f.len(), v.len()))
            .sum();
        boxed_bytes(self.key.len()) + self.fields.container_bytes() + fields
    }
}

/// Type alias for a large hash's fields (field -> value).
type HashFieldMap = HashMap<Box<[u8]>, Box<[u8]>>;

/// Type alias for hash field storage (field -> value).
type HashFieldVec = SmallVec<[(Box<[u8]>, Box<[u8]>); SMALL_HASH_THRESHOLD]>;

/// Hash fields storage - either small (SmallVec) or large (HashMap).
enum HashFields {
    /// Small hash with up to 8 fields inline.
    Small(Box<HashFieldVec>),
    /// Large hash using HashMap for O(1) lookup.
    Large(Table<HashFieldMap>),
}

impl HashFields {
    /// Create a new empty hash fields storage.
    fn new() -> Self {
        HashFields::Small(Box::new(SmallVec::new()))
    }

    /// What the container of the fields has room for: the small form, or a
    /// map's table of so many entries. Cheaper to compare than
    /// [`Self::container_bytes`] is to work out, and the same when equal.
    #[inline]
    fn capacity(&self) -> FieldsCapacity {
        match self {
            HashFields::Small(_) => FieldsCapacity::Small,
            HashFields::Large(map) => FieldsCapacity::Table(map.allocated_capacity()),
        }
    }

    /// Bytes the container of the fields uses, apart from the fields and
    /// values it points to: the boxed `SmallVec`, whose pairs are inline and
    /// which never spills (a hash moves to a map first), or the map's table
    /// at its capacity.
    #[inline]
    fn container_bytes(&self) -> usize {
        self.capacity().bytes()
    }

    /// Get a field value.
    fn get(&self, field: &[u8]) -> Option<&[u8]> {
        match self {
            HashFields::Small(vec) => vec
                .iter()
                .find(|(f, _)| f.as_ref() == field)
                .map(|(_, v)| v.as_ref()),
            HashFields::Large(map) => map.get(field).map(|v| v.as_ref()),
        }
    }

    /// Set a field value. Returns true if the field was newly created.
    fn set(&mut self, field: &[u8], value: &[u8]) -> bool {
        match self {
            HashFields::Small(vec) => {
                // Check if field exists
                if let Some(entry) = vec.iter_mut().find(|(f, _)| f.as_ref() == field) {
                    entry.1 = value.into();
                    return false;
                }

                // Add new field
                if vec.len() < SMALL_HASH_THRESHOLD {
                    vec.push((field.into(), value.into()));
                    true
                } else {
                    // Upgrade to large
                    let mut map: HashFieldMap = vec.drain(..).collect();
                    map.insert(field.into(), value.into());
                    *self = HashFields::Large(Table::new(map));
                    true
                }
            }
            HashFields::Large(map) => map.with_mut(|map| {
                use std::collections::hash_map::Entry;
                match map.entry(field.into()) {
                    Entry::Occupied(mut e) => {
                        e.insert(value.into());
                        false
                    }
                    Entry::Vacant(e) => {
                        e.insert(value.into());
                        true
                    }
                }
            }),
        }
    }

    /// Delete a field. Returns true if the field was removed.
    /// Delete a field and return its size if it existed.
    fn delete(&mut self, field: &[u8]) -> Option<usize> {
        match self {
            HashFields::Small(vec) => {
                if let Some(pos) = vec.iter().position(|(f, _)| f.as_ref() == field) {
                    let (f, v) = vec.swap_remove(pos);
                    Some(field_bytes(f.len(), v.len()))
                } else {
                    None
                }
            }
            HashFields::Large(map) => map
                .with_mut(|map| map.remove(field))
                .map(|v| field_bytes(field.len(), v.len())),
        }
    }

    /// Check if a field exists.
    fn contains(&self, field: &[u8]) -> bool {
        match self {
            HashFields::Small(vec) => vec.iter().any(|(f, _)| f.as_ref() == field),
            HashFields::Large(map) => map.contains_key(field),
        }
    }

    /// Get the number of fields.
    fn len(&self) -> usize {
        match self {
            HashFields::Small(vec) => vec.len(),
            HashFields::Large(map) => map.len(),
        }
    }

    /// Check if empty.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Get all field names.
    fn keys(&self) -> Vec<Vec<u8>> {
        match self {
            HashFields::Small(vec) => vec.iter().map(|(f, _)| f.to_vec()).collect(),
            HashFields::Large(map) => map.keys().map(|f| f.to_vec()).collect(),
        }
    }

    /// Get all field values.
    fn values(&self) -> Vec<Vec<u8>> {
        match self {
            HashFields::Small(vec) => vec.iter().map(|(_, v)| v.to_vec()).collect(),
            HashFields::Large(map) => map.values().map(|v| v.to_vec()).collect(),
        }
    }

    /// Get all field-value pairs.
    fn iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        match self {
            HashFields::Small(vec) => Box::new(vec.iter().map(|(f, v)| (f.as_ref(), v.as_ref())))
                as Box<dyn Iterator<Item = (&[u8], &[u8])>>,
            HashFields::Large(map) => Box::new(map.iter().map(|(f, v)| (f.as_ref(), v.as_ref()))),
        }
    }
}

/// What a hash's container has room for (see [`HashFields::capacity`]).
#[derive(Clone, Copy, PartialEq, Eq)]
enum FieldsCapacity {
    /// The boxed `SmallVec`.
    Small,
    /// A map's table, of this capacity.
    Table(usize),
}

impl FieldsCapacity {
    /// Bytes a container of this capacity uses: as
    /// [`HashFields::container_bytes`].
    #[inline]
    fn bytes(self) -> usize {
        match self {
            FieldsCapacity::Small => alloc_bytes(std::mem::size_of::<HashFieldVec>()),
            FieldsCapacity::Table(capacity) => {
                hash_table_bytes(capacity, std::mem::size_of::<(Box<[u8]>, Box<[u8]>)>())
            }
        }
    }
}

impl HashSlot {
    /// Create a new empty slot.
    fn new() -> Self {
        Self {
            generation: AtomicU32::new(0),
            next_free: AtomicU32::new(EMPTY_FREE_LIST),
            data: RwLock::new(None),
        }
    }

    /// Get the current generation (masked to 9 bits for TypedLocation compatibility).
    #[inline]
    pub fn generation(&self) -> u16 {
        (self.generation.load(Ordering::Acquire) & 0x1FF) as u16
    }

    /// The generation in full, of which a location carries the low 9 bits.
    /// Read by the create that allocated the slot, before it publishes the
    /// hash, it names that hash alone: the counter takes 2^32 frees of the
    /// slot to come back to it. The S3-FIFO queues keep it with each entry;
    /// see [`HashStorage::with_held`].
    #[inline]
    pub fn stamp(&self) -> u32 {
        self.generation.load(Ordering::Acquire)
    }

    /// Increment generation (wraps at 9 bits via mask in `generation()`).
    #[inline]
    fn increment_generation(&self) {
        self.generation.fetch_add(1, Ordering::Release);
    }

    /// Check if the slot is occupied.
    #[inline]
    pub fn is_occupied(&self) -> bool {
        self.data.read().is_some()
    }
}

impl HashStorage {
    /// Create a new hash storage with the given capacity, counting its
    /// hashes' bytes in a counter of its own.
    #[cfg(all(test, not(feature = "loom")))]
    pub fn new(capacity: usize) -> Self {
        Self::with_counter(capacity, Arc::default())
    }

    /// Bytes `bytes_used` counts for a new, empty hash under a key of
    /// `key_len` bytes: its key and its empty container.
    #[inline]
    pub fn base_bytes(key_len: usize) -> usize {
        // What `HashFields::new()` allocates: see `container_bytes`.
        boxed_bytes(key_len) + alloc_bytes(std::mem::size_of::<HashFieldVec>())
    }

    /// Apply the change of a hash's container from `before` bytes to
    /// `after` to `bytes_used`. Called under the slot's write lock.
    #[inline]
    fn count_container(&self, before: usize, after: usize) {
        if after > before {
            self.bytes_used.fetch_add(after - before, Ordering::Relaxed);
        } else if before > after {
            self.bytes_used.fetch_sub(before - after, Ordering::Relaxed);
        }
    }

    /// Set `field` of `fields` to `value`, counting any change of their
    /// container in `bytes_used`. Called under the slot's write lock.
    #[inline]
    fn set_field(&self, fields: &mut HashFields, field: &[u8], value: &[u8]) {
        let before = fields.capacity();
        fields.set(field, value);
        if fields.capacity() != before {
            self.count_container(before.bytes(), fields.capacity().bytes());
        }
    }

    /// Create a new hash storage with the given capacity, whose writes
    /// count their containers' growth in `bytes_used`.
    pub fn with_counter(capacity: usize, bytes_used: Arc<AtomicUsize>) -> Self {
        assert!(capacity > 0, "capacity must be positive");
        assert!(
            capacity <= u32::MAX as usize,
            "capacity exceeds maximum slot index"
        );

        let mut slots = Vec::with_capacity(capacity);

        // Initialize all slots and build free list
        for i in 0..capacity {
            slots.push(HashSlot::new());
            let next = if i + 1 < capacity {
                (i + 1) as u32
            } else {
                EMPTY_FREE_LIST
            };
            slots[i].next_free.store(next, Ordering::Relaxed);
        }

        Self {
            slots,
            free_head: AtomicU64::new(pack_head(0, 0)),
            occupied_count: AtomicU32::new(0),
            high_water: AtomicU32::new(0),
            bytes_used,
        }
    }

    /// Allocate a slot.
    ///
    /// Returns the slot index and generation, or None if exhausted.
    pub fn allocate(&self) -> Option<(u32, u16)> {
        loop {
            let packed = self.free_head.load(Ordering::Acquire);
            let (head, version) = unpack_head(packed);
            if head == EMPTY_FREE_LIST {
                return None;
            }

            let slot = &self.slots[head as usize];
            let next = slot.next_free.load(Ordering::Acquire);

            let new_packed = pack_head(next, version.wrapping_add(1));
            match self.free_head.compare_exchange_weak(
                packed,
                new_packed,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.occupied_count.fetch_add(1, Ordering::Relaxed);
                    self.high_water.fetch_max(head + 1, Ordering::Relaxed);
                    let generation = slot.generation();
                    return Some((head, generation));
                }
                Err(_) => {
                    spin_loop();
                }
            }
        }
    }

    /// Deallocate a slot.
    /// Free every slot and rebuild the free list, as if newly constructed.
    ///
    /// For `HeapCache::reset` only, after the hashtable has been cleared.
    /// Clearing the hashtable makes these entries unreachable but leaves
    /// their slots occupied, and this frees them.
    ///
    /// Generations are bumped rather than left alone: a `TypedLocation` names
    /// (slot, generation), so a stale one from before the flush must stop
    /// resolving. Skipping the bump would let it match a slot that has since
    /// been handed to a different key.
    pub fn reset_all(&self) {
        for slot in &self.slots {
            let occupied = {
                let mut guard = slot.data.write();
                guard.take().is_some()
            };
            if occupied {
                slot.increment_generation();
            }
        }

        // Rebuild the free list: 0 -> 1 -> ... -> n-1 -> EMPTY.
        let capacity = self.slots.len();
        for (i, slot) in self.slots.iter().enumerate() {
            let next = if i + 1 < capacity {
                (i + 1) as u32
            } else {
                EMPTY_FREE_LIST
            };
            slot.next_free.store(next, Ordering::Release);
        }

        // Bump the version alongside the head so a racing `allocate` that
        // still holds the old packed value loses its compare-exchange rather
        // than splicing the old list back in.
        let (_, version) = unpack_head(self.free_head.load(Ordering::Acquire));
        self.free_head
            .store(pack_head(0, version.wrapping_add(1)), Ordering::Release);

        self.occupied_count.store(0, Ordering::Release);
        self.high_water.store(0, Ordering::Release);
    }

    ///
    /// Returns the bytes the hash was counted as holding, as `bytes_used`
    /// counts them: the sum of what the writes to it added less what the
    /// removals took. It is read under the lock that clears the data, so a
    /// write that lands before the clear is counted, and one after it fails.
    ///
    /// The second value is whether the slot held a live hash: one with
    /// at least one element that has not expired. A DEL answers by it, so
    /// one that frees an empty hash another command has not yet
    /// unlinked answers that the key was absent.
    pub fn deallocate(&self, idx: u32) -> (usize, bool) {
        if idx as usize >= self.slots.len() {
            return (0, false);
        }

        let cleared = self.clear(idx);
        let slot = &self.slots[idx as usize];

        // Decrement occupied count
        self.occupied_count.fetch_sub(1, Ordering::Relaxed);

        // Push onto free list
        loop {
            let packed = self.free_head.load(Ordering::Acquire);
            let (head, version) = unpack_head(packed);
            slot.next_free.store(head, Ordering::Release);

            let new_packed = pack_head(idx, version.wrapping_add(1));
            match self.free_head.compare_exchange_weak(
                packed,
                new_packed,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(_) => spin_loop(),
            }
        }
        cleared
    }

    /// Free the hash in slot `idx`, as [`Self::deallocate`] does, but keep
    /// the slot allocated to the caller rather than put it on the free list:
    /// a create that evicted for a slot takes the one it freed, and no other
    /// create can take it first. Its generation is bumped, so the caller
    /// reads the new one from the slot. Returns what `deallocate` returns.
    pub fn reclaim(&self, idx: u32) -> (usize, bool) {
        if idx as usize >= self.slots.len() {
            return (0, false);
        }
        self.clear(idx)
    }

    /// Take the data out of slot `idx`, in bounds, and bump its generation.
    fn clear(&self, idx: u32) -> (usize, bool) {
        let slot = &self.slots[idx as usize];

        // Clear the data
        let (freed, live) = {
            let mut guard = slot.data.write();
            guard.take().map_or((0, false), |data| {
                let live =
                    !data.fields.is_empty() && !(data.expire_at != 0 && is_expired(data.expire_at));
                (data.size(), live)
            })
        };

        // Increment generation for ABA protection
        slot.increment_generation();
        (freed, live)
    }

    /// Get a slot by index.
    #[inline]
    pub fn get(&self, idx: u32) -> Option<&HashSlot> {
        self.slots.get(idx as usize)
    }

    /// Get the number of occupied slots.
    #[inline]
    pub fn occupied(&self) -> u32 {
        self.occupied_count.load(Ordering::Relaxed)
    }

    /// One past the highest slot index allocated since construction or the
    /// last `reset_all`; every occupied slot is below it.
    #[inline]
    pub fn high_water(&self) -> u32 {
        self.high_water.load(Ordering::Relaxed)
    }

    /// Get the total capacity.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.slots.len()
    }

    /// Check if a slot is currently occupied.
    #[inline]
    pub fn is_slot_occupied(&self, idx: u32) -> bool {
        self.slots
            .get(idx as usize)
            .is_some_and(|slot| slot.is_occupied())
    }

    /// Run `f` while holding the hash in slot `idx` if the slot still holds
    /// the hash whose full generation is `stamp` (see [`HashSlot::stamp`]).
    /// The slot's lock is held while `f` runs, so the hash cannot be freed
    /// and the slot reused meanwhile. `None`, without running `f`, if the
    /// slot holds another hash or none.
    ///
    /// `f` must not take this slot's lock.
    pub fn with_held<R>(&self, idx: u32, stamp: u32, f: impl FnOnce() -> R) -> Option<R> {
        let slot = self.get(idx)?;
        // A stale entry, the common case once its hash has been freed,
        // costs one load rather than a lock.
        if slot.stamp() != stamp {
            return None;
        }
        let guard = slot.data.read();
        // A free clears the data under the lock and only then counts the
        // free, and a create stores its data after the count: so data
        // present with the generation unchanged is the hash stamped.
        if slot.stamp() != stamp || guard.is_none() {
            return None;
        }
        let result = f();
        drop(guard);
        Some(result)
    }

    /// Get the key stored in a slot (for eviction).
    pub fn get_key(&self, idx: u32, expected_gen: u16) -> Option<Vec<u8>> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }
        let guard = slot.data.read();
        // Checked again under the lock: the slot may have been freed and
        // reused for another key since the check above.
        if slot.generation() != expected_gen {
            return None;
        }
        guard.as_ref().map(|data| data.key.to_vec())
    }

    /// Initialize a slot with a new hash.
    pub fn init_slot(
        &self,
        idx: u32,
        key: &[u8],
        ttl: Option<Duration>,
        cas_token: u64,
    ) -> Option<u16> {
        let slot = self.get(idx)?;
        let expire_at = ttl.map(expire_timestamp).unwrap_or(0);

        let data = HashSlotData {
            key: key.into(),
            fields: HashFields::new(),
            expire_at,
            cas_token,
        };

        {
            let mut guard = slot.data.write();
            *guard = Some(data);
        }

        Some(slot.generation())
    }

    /// Set a field in a hash.
    ///
    /// Returns (fields_created, bytes_delta), or None if the slot is invalid
    /// or the hash has expired.
    /// bytes_delta is positive when bytes are added, negative when replaced with smaller.
    ///
    /// With `write_expired`, an expired hash is written to as a live one:
    /// the caller has just created it with a TTL under a second.
    pub fn hset(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
        field: &[u8],
        value: &[u8],
        write_expired: bool,
    ) -> Option<(usize, isize)> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let mut guard = slot.data.write();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_mut()?;
        // An expired hash is absent: return `None` so the caller replaces it.
        if !write_expired && data.expire_at != 0 && is_expired(data.expire_at) {
            return None;
        }

        // Calculate size of new field+value
        let new_size = field_bytes(field.len(), value.len());

        // Check if field exists and get old size
        let (created, bytes_delta) = if let Some(old_value) = data.fields.get(field) {
            let old_size = field_bytes(field.len(), old_value.len());
            self.set_field(&mut data.fields, field, value);
            (0, new_size as isize - old_size as isize)
        } else {
            self.set_field(&mut data.fields, field, value);
            (1, new_size as isize)
        };

        Some((created, bytes_delta))
    }

    /// Set a field only if the hash has no such field, as one update under
    /// the slot's write lock, so of concurrent calls for one field exactly
    /// one sets it.
    ///
    /// Returns whether the field was set and the change in bytes, or `None`
    /// if the slot is invalid or the hash has expired.
    ///
    /// With `write_expired`, an expired hash is written to as a live one:
    /// the caller has just created it with a TTL under a second.
    pub fn hsetnx(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
        field: &[u8],
        value: &[u8],
        write_expired: bool,
    ) -> Option<(bool, isize)> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let mut guard = slot.data.write();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_mut()?;
        // An expired hash is absent: return `None` so the caller replaces it.
        if !write_expired && data.expire_at != 0 && is_expired(data.expire_at) {
            return None;
        }

        if data.fields.contains(field) {
            return Some((false, 0));
        }
        // Sizes as `hset` counts them.
        let new_size = field_bytes(field.len(), value.len());
        let bytes_delta = match data.fields.get(field) {
            Some(old_value) => {
                new_size as isize - field_bytes(field.len(), old_value.len()) as isize
            }
            None => new_size as isize,
        };
        self.set_field(&mut data.fields, field, value);
        Some((true, bytes_delta))
    }

    /// Add `delta` to a field holding a decimal integer, as one update
    /// under the slot's write lock, so concurrent increments of the field
    /// all count. A missing field counts as 0.
    ///
    /// Returns the new value and the change in bytes, or `None` if the slot
    /// is invalid or the hash has expired.
    ///
    /// With `write_expired`, an expired hash is written to as a live one:
    /// the caller has just created it with a TTL under a second.
    pub fn hincrby(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
        field: &[u8],
        delta: i64,
        write_expired: bool,
    ) -> Option<Result<(i64, isize), cache_core::CacheError>> {
        use cache_core::CacheError;

        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let mut guard = slot.data.write();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_mut()?;
        // An expired hash is absent: return `None` so the caller replaces it.
        if !write_expired && data.expire_at != 0 && is_expired(data.expire_at) {
            return None;
        }

        let current = match data.fields.get(field) {
            Some(value) => match std::str::from_utf8(value)
                .ok()
                .and_then(|s| s.trim().parse::<i64>().ok())
            {
                Some(current) => current,
                None => return Some(Err(CacheError::NotNumeric)),
            },
            None => 0,
        };
        let Some(new_value) = current.checked_add(delta) else {
            return Some(Err(CacheError::Overflow));
        };
        let value = new_value.to_string();

        // Sizes as `hset` counts them.
        let new_size = field_bytes(field.len(), value.len());
        let bytes_delta = match data.fields.get(field) {
            Some(old_value) => {
                new_size as isize - field_bytes(field.len(), old_value.len()) as isize
            }
            None => new_size as isize,
        };
        self.set_field(&mut data.fields, field, value.as_bytes());

        Some(Ok((new_value, bytes_delta)))
    }

    /// Get a field from a hash.
    pub fn hget(&self, idx: u32, expected_gen: u16, key: &[u8], field: &[u8]) -> Option<Vec<u8>> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let guard = slot.data.read();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_ref()?;

        // Check expiration
        if data.expire_at != 0 && is_expired(data.expire_at) {
            return None;
        }

        data.fields.get(field).map(|v| v.to_vec())
    }

    /// Get all fields and values from a hash.
    pub fn hgetall(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
    ) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let guard = slot.data.read();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_ref()?;

        // Check expiration
        if data.expire_at != 0 && is_expired(data.expire_at) {
            return None;
        }

        Some(
            data.fields
                .iter()
                .map(|(f, v)| (f.to_vec(), v.to_vec()))
                .collect(),
        )
    }

    /// Delete fields from a hash.
    ///
    /// Returns the number of fields removed.
    /// Delete fields from a hash.
    ///
    /// Returns (fields_removed, bytes_freed), or None if slot invalid.
    pub fn hdel(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
        fields: &[&[u8]],
    ) -> Option<(usize, usize)> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let mut guard = slot.data.write();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_mut()?;

        let mut removed = 0;
        let mut bytes_freed = 0;
        for field in fields {
            if let Some(size) = data.fields.delete(field) {
                removed += 1;
                bytes_freed += size;
            }
        }
        Some((removed, bytes_freed))
    }

    /// Check if a field exists in a hash.
    pub fn hexists(&self, idx: u32, expected_gen: u16, key: &[u8], field: &[u8]) -> Option<bool> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let guard = slot.data.read();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_ref()?;

        // Check expiration
        if data.expire_at != 0 && is_expired(data.expire_at) {
            return None;
        }

        Some(data.fields.contains(field))
    }

    /// Get the number of fields in a hash.
    pub fn hlen(&self, idx: u32, expected_gen: u16, key: &[u8]) -> Option<usize> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let guard = slot.data.read();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_ref()?;

        // Check expiration
        if data.expire_at != 0 && is_expired(data.expire_at) {
            return None;
        }

        Some(data.fields.len())
    }

    /// Get all field names in a hash.
    pub fn hkeys(&self, idx: u32, expected_gen: u16, key: &[u8]) -> Option<Vec<Vec<u8>>> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let guard = slot.data.read();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_ref()?;

        // Check expiration
        if data.expire_at != 0 && is_expired(data.expire_at) {
            return None;
        }

        Some(data.fields.keys())
    }

    /// Get all values in a hash.
    pub fn hvals(&self, idx: u32, expected_gen: u16, key: &[u8]) -> Option<Vec<Vec<u8>>> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let guard = slot.data.read();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_ref()?;

        // Check expiration
        if data.expire_at != 0 && is_expired(data.expire_at) {
            return None;
        }

        Some(data.fields.values())
    }

    /// Set when the hash at a slot expires: a deadline in unix seconds, or 0
    /// for no expiry. Returns `Some(false)` without writing if the hash has
    /// already expired, and `None` if the slot no longer holds generation
    /// `expected_gen`.
    pub fn set_expire_at(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
        expire_at: u32,
    ) -> Option<bool> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }
        let mut guard = slot.data.write();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_mut()?;
        // An expired hash is absent: it cannot be revived.
        if data.expire_at != 0 && is_expired(data.expire_at) {
            return Some(false);
        }
        data.expire_at = expire_at;
        Some(true)
    }

    /// The expiry deadline of the hash at a slot (0 for none), or `None` if the slot no
    /// longer holds generation `expected_gen`.
    pub fn expire_at(&self, idx: u32, expected_gen: u16, key: &[u8]) -> Option<u32> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }
        let guard = slot.data.read();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_ref()?;
        Some(data.expire_at)
    }

    /// Verify that the key at a slot matches the expected key.
    pub fn verify_key(&self, idx: u32, expected_gen: u16, key: &[u8]) -> bool {
        let Some(slot) = self.get(idx) else {
            return false;
        };
        if slot.generation() != expected_gen {
            return false;
        }

        let guard = slot.data.read();
        // Checked again under the lock: the slot may have been freed and
        // reused for another key since the check above.
        if slot.generation() != expected_gen {
            return false;
        }
        match guard.as_ref() {
            Some(data) => data.key.as_ref() == key,
            None => false,
        }
    }

    /// Remove the hash at a slot if it is empty, with the check and the
    /// unlinking of its entry both under the slot's lock, so that no write
    /// can land between them. `unlink` removes the slot's hashtable entry by
    /// its exact location. It runs under the lock, so it must not take it;
    /// the hashtable's remove is a compare-and-swap and takes no lock. If it
    /// succeeds the data is taken: the slot keeps its generation, with no
    /// data and no entry, until the caller frees it with [`Self::deallocate`],
    /// which then finds no bytes to free. A write whose lookup found the
    /// entry before fails on the missing data, as for a freed slot, and looks
    /// the key up again.
    ///
    /// Returns the bytes the hash was counted as holding, which the caller
    /// subtracts from `bytes_used` before freeing the slot. `None`, with
    /// nothing changed, if the hash is not empty, the slot no longer holds
    /// `expected_gen` or any data, or `unlink` fails: another caller has
    /// unlinked the entry and frees the slot itself.
    pub fn remove_if_empty(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
        unlink: impl FnOnce() -> bool,
    ) -> Option<usize> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let mut guard = slot.data.write();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        if !guard.as_ref()?.fields.is_empty() {
            return None;
        }
        if !unlink() {
            return None;
        }
        guard.take().map(|data| data.size())
    }

    /// Remove the hash at a slot if it has expired, with the check and
    /// `unlink` one step under the slot's lock, as [`Self::remove_if_empty`]
    /// removes an empty one. A command that finds the key's hash expired
    /// and then unlinks its entry as a second step can, through a location
    /// whose generation has wrapped, unlink a newer hash of the key that
    /// has taken the slot since; under the lock, the hash unlinked is the
    /// one that has expired.
    ///
    /// [`Unlink::Live`], with nothing changed, if the hash has not expired;
    /// [`Unlink::Gone`] if the slot no longer holds `expected_gen` or any
    /// data, or `unlink` fails.
    pub fn remove_if_expired(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
        unlink: impl FnOnce() -> bool,
    ) -> Unlink {
        let Some(slot) = self.get(idx) else {
            return Unlink::Gone;
        };
        if slot.generation() != expected_gen {
            return Unlink::Gone;
        }

        let mut guard = slot.data.write();
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return Unlink::Gone;
        }
        let Some(data) = guard.as_ref() else {
            return Unlink::Gone;
        };
        if !(data.expire_at != 0 && is_expired(data.expire_at)) {
            return Unlink::Live;
        }
        if !unlink() {
            return Unlink::Gone;
        }
        Unlink::Removed(guard.take().map_or(0, |data| data.size()))
    }
}

/// Pack index and version into a u64 tagged pointer.
#[inline]
fn pack_head(index: u32, version: u32) -> u64 {
    ((version as u64) << 32) | (index as u64)
}

/// Unpack index and version from a u64 tagged pointer.
#[inline]
fn unpack_head(packed: u64) -> (u32, u32) {
    let index = packed as u32;
    let version = (packed >> 32) as u32;
    (index, version)
}

/// Whether a slot's data is the hash stored under `key`.
///
/// Every operation that names a slot by (index, generation) checks this
/// under the slot's lock as well as the generation, which has 9 bits and so
/// matches again once the slot has been freed 512 times. With the key
/// checked too, a stale location can reach only a hash of the same key;
/// see `MAX_GENERATION` in `location.rs`.
#[inline]
fn holds_key(data: &Option<HashSlotData>, key: &[u8]) -> bool {
    data.as_ref().is_some_and(|data| *data.key == *key)
}

/// Calculate expiration timestamp from TTL.
fn expire_timestamp(ttl: Duration) -> u32 {
    use clocksource::coarse::UnixInstant;
    let now = UnixInstant::now();
    let now_secs = now.duration_since(UnixInstant::EPOCH).as_secs();
    cache_core::clock::deadline(now_secs, ttl)
}

/// Check if an expiration timestamp has passed.
fn is_expired(expire_at: u32) -> bool {
    use clocksource::coarse::UnixInstant;
    let now = UnixInstant::now();
    let now_secs = now.duration_since(UnixInstant::EPOCH).as_secs();
    now_secs >= expire_at
}

// Ensure HashStorage is Send + Sync
unsafe impl Send for HashStorage {}
unsafe impl Sync for HashStorage {}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::*;

    /// `set_expire_at` checks the generation again once it holds the lock:
    /// a slot freed and reused while it waited keeps the new key's expiry.
    #[test]
    fn set_expire_at_rechecks_the_generation_under_the_lock() {
        let storage = HashStorage::new(4);
        let (idx, _) = storage.allocate().unwrap();
        let generation = storage.init_slot(idx, b"k", None, 1).unwrap();
        let slot = storage.get(idx).unwrap();
        let guard = slot.data.write();
        std::thread::scope(|s| {
            let setter = s.spawn(|| storage.set_expire_at(idx, generation, b"k", 12345));
            // Let the setter pass its first check and wait on the lock.
            std::thread::sleep(std::time::Duration::from_millis(100));
            slot.increment_generation();
            drop(guard);
            assert_eq!(setter.join().unwrap(), None);
        });
        assert_eq!(storage.expire_at(idx, slot.generation(), b"k"), Some(0));
    }

    /// `reclaim` frees a slot's hash as `deallocate` does but keeps the slot
    /// off the free list: a table with one slot stays full, and the slot
    /// is empty under a new generation.
    #[test]
    fn reclaim_keeps_the_slot_for_the_caller() {
        let storage = HashStorage::new(1);
        let (idx, _) = storage.allocate().unwrap();
        let generation = storage.init_slot(idx, b"k", None, 1).unwrap();
        let (freed, live) = storage.reclaim(idx);
        assert_eq!((freed, live), (HashStorage::base_bytes(1), false));
        assert!(
            storage.allocate().is_none(),
            "the slot was freed for anyone"
        );
        assert!(!storage.is_slot_occupied(idx));
        assert_ne!(storage.get(idx).unwrap().generation(), generation);
        assert_eq!(storage.get_key(idx, generation), None);
        assert_eq!(storage.occupied(), 1);
    }

    #[test]
    fn test_hash_fields_small() {
        let mut fields = HashFields::new();

        // Add fields (returns true when new, false when updating)
        assert!(fields.set(b"field1", b"value1"));
        assert!(fields.set(b"field2", b"value2"));
        assert!(!fields.set(b"field1", b"updated")); // Update existing - returns false

        assert_eq!(fields.len(), 2);
        assert_eq!(fields.get(b"field1"), Some(b"updated".as_slice()));
        assert_eq!(fields.get(b"field2"), Some(b"value2".as_slice()));
        assert!(fields.get(b"field3").is_none());
    }

    #[test]
    fn test_hash_fields_upgrade_to_large() {
        let mut fields = HashFields::new();

        // Fill up to threshold
        for i in 0..SMALL_HASH_THRESHOLD {
            let field = format!("field{}", i);
            let value = format!("value{}", i);
            assert!(fields.set(field.as_bytes(), value.as_bytes()));
        }

        // Should still be small
        assert!(matches!(fields, HashFields::Small(_)));

        // One more should upgrade
        assert!(fields.set(b"overflow", b"test"));
        assert!(matches!(fields, HashFields::Large(_)));
        assert_eq!(fields.len(), SMALL_HASH_THRESHOLD + 1);
    }

    #[test]
    fn test_hash_storage_basic() {
        let storage = HashStorage::new(10);

        // Allocate a slot
        let (idx, _generation) = storage.allocate().unwrap();
        assert_eq!(storage.occupied(), 1);

        // Initialize with a hash
        let generation = storage.init_slot(idx, b"mykey", None, 1).unwrap();

        // Set fields - returns (fields_created, bytes_delta)
        assert_eq!(
            storage
                .hset(idx, generation, b"mykey", b"name", b"Alice", false)
                .unwrap()
                .0,
            1
        );
        assert_eq!(
            storage
                .hset(idx, generation, b"mykey", b"age", b"30", false)
                .unwrap()
                .0,
            1
        );
        assert_eq!(
            storage
                .hset(idx, generation, b"mykey", b"name", b"Bob", false)
                .unwrap()
                .0,
            0
        ); // Update

        // Get fields
        assert_eq!(
            storage.hget(idx, generation, b"mykey", b"name").unwrap(),
            b"Bob"
        );
        assert_eq!(
            storage.hget(idx, generation, b"mykey", b"age").unwrap(),
            b"30"
        );
        assert!(
            storage
                .hget(idx, generation, b"mykey", b"missing")
                .is_none()
        );

        // Check length
        assert_eq!(storage.hlen(idx, generation, b"mykey").unwrap(), 2);

        // Delete field - returns (fields_removed, bytes_freed)
        assert_eq!(
            storage
                .hdel(idx, generation, b"mykey", &[b"name".as_slice()])
                .unwrap()
                .0,
            1
        );
        assert_eq!(storage.hlen(idx, generation, b"mykey").unwrap(), 1);

        // Deallocate
        storage.deallocate(idx);
        assert_eq!(storage.occupied(), 0);
    }

    #[test]
    fn test_hash_storage_verify_key() {
        let storage = HashStorage::new(10);
        let (idx, _) = storage.allocate().unwrap();
        let generation = storage.init_slot(idx, b"mykey", None, 1).unwrap();

        assert!(storage.verify_key(idx, generation, b"mykey"));
        assert!(!storage.verify_key(idx, generation, b"wrongkey"));
    }

    #[test]
    fn test_hash_storage_hgetall() {
        let storage = HashStorage::new(10);
        let (idx, _) = storage.allocate().unwrap();
        let generation = storage.init_slot(idx, b"mykey", None, 1).unwrap();

        storage
            .hset(idx, generation, b"mykey", b"a", b"1", false)
            .unwrap();
        storage
            .hset(idx, generation, b"mykey", b"b", b"2", false)
            .unwrap();

        let all = storage.hgetall(idx, generation, b"mykey").unwrap();
        assert_eq!(all.len(), 2);
    }

    /// A command that read a hash's generation before the hash was deleted
    /// and its slot given to the next hash sets no field in that next hash.
    ///
    /// One slot, so every hash reuses it. Writers set a field with the
    /// generation of the hash before the current one; the owner checks the
    /// current hash for the field before it publishes the hash's generation.
    ///
    /// The generation has 9 bits, so the 513th hash in a slot has the 1st
    /// one's generation again (see
    /// `a_generation_512_hashes_old_names_the_slot_again`), and these hashes
    /// all have the key the writers name, so a writer preempted for 512
    /// rounds would then set its field legitimately. Each
    /// storage is therefore used for fewer than 512 hashes, so no two hashes
    /// a writer can see share a generation.
    ///
    /// Fewer storages and rounds under Miri, where the spinning writers make
    /// each round slow: 2 storages of 50 rounds took 30 minutes on a loaded
    /// Linux box.
    #[test]
    fn a_stale_generation_does_not_change_the_next_hash() {
        use std::sync::atomic::{AtomicBool, AtomicU32};

        /// Stops the writers when the owner is done or panics. A scope joins
        /// its threads before it passes a panic on, so writers left running
        /// would hang the test.
        struct StopWriters<'a>(&'a AtomicBool);
        impl Drop for StopWriters<'_> {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }

        let storages: u32 = if cfg!(miri) { 1 } else { 40 };
        // Below the 512 generations a slot has, so none repeats.
        let rounds_per_storage: u32 = if cfg!(miri) { 20 } else { 500 };
        const NO_HASH: u32 = u32::MAX;

        let stale_writes = AtomicU32::new(0);

        for _ in 0..storages {
            let storage = HashStorage::new(1);
            // The generation writers use: of the current hash once
            // published, until then of the one before it.
            let published = AtomicU32::new(NO_HASH);
            let done = AtomicBool::new(false);

            std::thread::scope(|s| {
                for _ in 0..3 {
                    s.spawn(|| {
                        while !done.load(Ordering::Acquire) {
                            let generation = published.load(Ordering::Acquire);
                            if generation == NO_HASH {
                                std::hint::spin_loop();
                                continue;
                            }
                            let _ = storage.hset(0, generation as u16, b"k", b"stale", b"v", false);
                        }
                    });
                }

                let _stop = StopWriters(&done);
                let mut seen = std::collections::HashSet::new();
                for _ in 0..rounds_per_storage {
                    let (idx, _) = storage.allocate().expect("the one slot is free");
                    let generation = storage.init_slot(idx, b"k", None, 1).unwrap();
                    assert!(seen.insert(generation), "generation {generation} repeated");
                    // Until it is published, no writer holds this hash's
                    // generation, so a field in it came from a stale one.
                    for _ in 0..16 {
                        if storage.hget(idx, generation, b"k", b"stale").is_some() {
                            stale_writes.fetch_add(1, Ordering::Relaxed);
                            break;
                        }
                        std::hint::spin_loop();
                    }
                    published.store(u32::from(generation), Ordering::Release);
                    storage.deallocate(idx);
                }
            });
        }

        assert_eq!(stale_writes.into_inner(), 0);
    }

    /// The limit `a_stale_generation_does_not_change_the_next_hash` stays
    /// under: a slot's generation has 9 bits, so after 512 hashes in a slot a
    /// generation read from the first one names the slot again. Its write
    /// lands only if the hash there is of the same key: a stale location of
    /// one key cannot reach another key's hash.
    #[test]
    fn a_generation_512_hashes_old_names_the_slot_again() {
        let storage = HashStorage::new(1);
        let (idx, _) = storage.allocate().unwrap();
        let old = storage.init_slot(idx, b"k", None, 1).unwrap();
        storage.deallocate(idx);

        for _ in 1..512 {
            let (idx, _) = storage.allocate().unwrap();
            let generation = storage.init_slot(idx, b"k", None, 1).unwrap();
            assert_ne!(generation, old);
            assert!(
                storage
                    .hset(idx, old, b"k", b"stale", b"v", false)
                    .is_none()
            );
            storage.deallocate(idx);
        }

        let (idx, _) = storage.allocate().unwrap();
        let generation = storage.init_slot(idx, b"other", None, 1).unwrap();
        assert_eq!(generation, old);
        assert!(
            storage
                .hset(idx, old, b"k", b"stale", b"v", false)
                .is_none()
        );
        storage.deallocate(idx);

        // 512 more, and the slot holds the same key again.
        for _ in 0..511 {
            let (idx, _) = storage.allocate().unwrap();
            storage.init_slot(idx, b"k", None, 1).unwrap();
            storage.deallocate(idx);
        }
        let (idx, _) = storage.allocate().unwrap();
        let generation = storage.init_slot(idx, b"k", None, 1).unwrap();
        assert_eq!(generation, old);
        assert!(
            storage
                .hset(idx, old, b"k", b"stale", b"v", false)
                .is_some()
        );
    }
}
