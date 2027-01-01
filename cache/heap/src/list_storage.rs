//! List storage for Redis-like list data structures.
//!
//! Provides per-slot Mutex protected list storage using VecDeque for O(1)
//! push/pop from both ends.
//!
//! # Naming a slot
//!
//! An operation on a list names its slot by index, generation and key.
//! The generation has 9 bits, so it matches again once the slot has been
//! freed 512 times; the key, compared under the slot's lock, keeps a stale
//! location from reaching another key's list. Where an operation's doc
//! says the slot no longer holds `expected_gen`, it means this pair. See
//! `MAX_GENERATION` in `location.rs`.
//!
//! # Design
//!
//! - Each slot holds a list (ordered collection of elements)
//! - Uses Mutex since push/pop always mutate (RwLock offers no benefit)
//! - Implemented with VecDeque for efficient operations at both ends
//! - Free list uses Treiber stack (lock-free allocation/deallocation)

use parking_lot::Mutex;
use std::collections::VecDeque;
use std::time::Duration;

use crate::alloc_size::{boxed_bytes, vec_bytes};
use crate::location::Unlink;
use crate::sync::{AtomicU32, AtomicU64, Ordering, spin_loop};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

/// Sentinel value indicating an empty free list.
const EMPTY_FREE_LIST: u32 = u32::MAX;

/// Storage for list data structures.
///
/// Uses Mutex per slot since list operations almost always mutate.
pub struct ListStorage {
    /// Slots containing list data.
    slots: Vec<ListSlot>,
    /// Head of the free list (Treiber stack with version tag).
    free_head: AtomicU64,
    /// Number of currently occupied slots.
    occupied_count: AtomicU32,
    /// One past the highest slot index allocated since construction or the
    /// last `reset_all`. Every occupied slot is below it, so eviction samples
    /// only this prefix of the array.
    high_water: AtomicU32,
    /// The cache's `bytes_used`. A push that grows a list's buffer adds the
    /// growth to it, under the slot's lock: a free of the list, which
    /// subtracts the buffer with the rest of its size, then cannot subtract
    /// the growth before it is added.
    bytes_used: Arc<AtomicUsize>,
}

/// A single list slot with Mutex protection.
pub struct ListSlot {
    /// Generation counter for ABA protection. Counts every free of the slot in full; a location carries its low
    /// 9 bits, and an S3-FIFO queue entry all 32 (see [`Self::stamp`]).
    generation: AtomicU32,
    /// Next free slot index (when in free list).
    next_free: AtomicU32,
    /// List data protected by Mutex.
    data: Mutex<Option<ListSlotData>>,
}

/// Internal list data for an occupied slot.
struct ListSlotData {
    /// The key this list is stored under (for verification).
    key: Box<[u8]>,
    /// List elements.
    items: VecDeque<Box<[u8]>>,
    /// Expiration time in seconds since Unix epoch (0 = no expiry).
    expire_at: u32,
    /// CAS token for optimistic locking (reserved for future use).
    #[allow(dead_code)]
    cas_token: u64,
}

impl ListSlotData {
    /// The bytes `bytes_used` counts for this list.
    ///
    /// The key's box, the buffer of the elements at its present capacity,
    /// and each element's box; the slot itself is allocated with the
    /// storage. [`ListStorage::base_bytes`] is this for a new list.
    fn size(&self) -> usize {
        let items: usize = self
            .items
            .iter()
            .map(|item| element_bytes(item.len()))
            .sum();
        boxed_bytes(self.key.len()) + self.buffer_bytes() + items
    }

    /// Bytes the buffer of the elements uses at its capacity, apart from
    /// the elements it points to. A `VecDeque` keeps its capacity as its
    /// elements are removed, so this falls only when the list is freed.
    #[inline]
    fn buffer_bytes(&self) -> usize {
        vec_bytes::<Box<[u8]>>(self.items.capacity())
    }
}

/// Bytes `bytes_used` counts for an element of `len` bytes apart from the
/// list's buffer: its box, as the allocator sizes it (see `alloc_size.rs`).
/// Every push, removal and free of an element uses this one figure, so
/// freeing a list subtracts exactly what its pushes added.
#[inline]
pub(crate) fn element_bytes(len: usize) -> usize {
    boxed_bytes(len)
}

impl ListSlot {
    /// Create a new empty slot.
    fn new() -> Self {
        Self {
            generation: AtomicU32::new(0),
            next_free: AtomicU32::new(EMPTY_FREE_LIST),
            data: Mutex::new(None),
        }
    }

    /// Get the current generation (masked to 9 bits for TypedLocation compatibility).
    #[inline]
    pub fn generation(&self) -> u16 {
        (self.generation.load(Ordering::Acquire) & 0x1FF) as u16
    }

    /// The generation in full, of which a location carries the low 9 bits.
    /// Read by the create that allocated the slot, before it publishes the
    /// list, it names that list alone: the counter takes 2^32 frees of the
    /// slot to come back to it. The S3-FIFO queues keep it with each entry;
    /// see [`ListStorage::with_held`].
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
        self.data.lock().is_some()
    }
}

impl ListStorage {
    /// Create a new list storage with the given capacity, counting its
    /// lists' bytes in a counter of its own.
    #[cfg(test)]
    pub fn new(capacity: usize) -> Self {
        Self::with_counter(capacity, Arc::default())
    }

    /// Bytes `bytes_used` counts for a new, empty list under a key of
    /// `key_len` bytes: its key. An empty `VecDeque` has no buffer.
    #[inline]
    pub fn base_bytes(key_len: usize) -> usize {
        boxed_bytes(key_len)
    }

    /// The bytes this storage's lists are counted as holding, with
    /// whatever else shares the counter.
    #[cfg(test)]
    pub fn bytes_used(&self) -> usize {
        self.bytes_used.load(Ordering::Relaxed)
    }

    /// Add the growth of a list's buffer from `before` bytes to `after` to
    /// `bytes_used`. Called under the slot's lock.
    #[inline]
    fn count_buffer(&self, before: usize, after: usize) {
        debug_assert!(after >= before, "a push never shrinks the buffer");
        if after > before {
            self.bytes_used.fetch_add(after - before, Ordering::Relaxed);
        }
    }

    /// Create a new list storage with the given capacity, whose pushes
    /// count their buffers' growth in `bytes_used`.
    pub fn with_counter(capacity: usize, bytes_used: Arc<AtomicUsize>) -> Self {
        assert!(capacity > 0, "capacity must be positive");
        assert!(
            capacity <= u32::MAX as usize,
            "capacity exceeds maximum slot index"
        );

        let mut slots = Vec::with_capacity(capacity);

        // Initialize all slots and build free list
        for i in 0..capacity {
            slots.push(ListSlot::new());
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
                let mut guard = slot.data.lock();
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
    /// Returns the bytes the list was counted as holding, as `bytes_used`
    /// counts them: the sum of what the writes to it added less what the
    /// removals took. It is read under the lock that clears the data, so a
    /// write that lands before the clear is counted, and one after it fails.
    ///
    /// The second value is whether the slot held a live list: one with
    /// at least one element that has not expired. A DEL answers by it, so
    /// one that frees an empty list another command has not yet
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

    /// Free the list in slot `idx`, as [`Self::deallocate`] does, but keep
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
            let mut guard = slot.data.lock();
            guard.take().map_or((0, false), |data| {
                let live =
                    !data.items.is_empty() && !(data.expire_at != 0 && is_expired(data.expire_at));
                (data.size(), live)
            })
        };

        // Increment generation for ABA protection
        slot.increment_generation();
        (freed, live)
    }

    /// Get a slot by index.
    #[inline]
    pub fn get(&self, idx: u32) -> Option<&ListSlot> {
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

    /// Run `f` while holding the list in slot `idx` if the slot still holds
    /// the list whose full generation is `stamp` (see [`ListSlot::stamp`]).
    /// The slot's lock is held while `f` runs, so the list cannot be freed
    /// and the slot reused meanwhile. `None`, without running `f`, if the
    /// slot holds another list or none.
    ///
    /// `f` must not take this slot's lock.
    pub fn with_held<R>(&self, idx: u32, stamp: u32, f: impl FnOnce() -> R) -> Option<R> {
        let slot = self.get(idx)?;
        // A stale entry, the common case once its list has been freed,
        // costs one load rather than a lock.
        if slot.stamp() != stamp {
            return None;
        }
        let guard = slot.data.lock();
        // A free clears the data under the lock and only then counts the
        // free, and a create stores its data after the count: so data
        // present with the generation unchanged is the list stamped.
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
        let guard = slot.data.lock();
        // Checked again under the lock: the slot may have been freed and
        // reused for another key since the check above.
        if slot.generation() != expected_gen {
            return None;
        }
        guard.as_ref().map(|data| data.key.to_vec())
    }

    /// Initialize a slot with a new empty list.
    pub fn init_slot(
        &self,
        idx: u32,
        key: &[u8],
        ttl: Option<Duration>,
        cas_token: u64,
    ) -> Option<u16> {
        let slot = self.get(idx)?;
        let expire_at = ttl.map(expire_timestamp).unwrap_or(0);

        let data = ListSlotData {
            key: key.into(),
            items: VecDeque::new(),
            expire_at,
            cas_token,
        };

        {
            let mut guard = slot.data.lock();
            *guard = Some(data);
        }

        Some(slot.generation())
    }

    /// Push elements to the left (head) of a list.
    ///
    /// Returns (new_length, bytes_added), or None if the slot is invalid or
    /// the list has expired.
    ///
    /// With `write_expired`, an expired list is written to as a live one:
    /// the caller has just created it with a TTL under a second.
    pub fn lpush(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
        values: &[&[u8]],
        write_expired: bool,
    ) -> Option<(usize, usize)> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let mut guard = slot.data.lock();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_mut()?;
        // An expired list is absent: return `None` so the caller replaces it.
        if !write_expired && data.expire_at != 0 && is_expired(data.expire_at) {
            return None;
        }

        let mut bytes_added = 0;
        let before = data.buffer_bytes();
        // Each value is pushed onto the head in turn, as Redis does: the
        // last one ends up first.
        for value in values {
            bytes_added += element_bytes(value.len());
            data.items.push_front((*value).into());
        }
        self.count_buffer(before, data.buffer_bytes());

        Some((data.items.len(), bytes_added))
    }

    /// Push elements to the right (tail) of a list.
    ///
    /// Returns (new_length, bytes_added), or None if the slot is invalid or
    /// the list has expired.
    ///
    /// With `write_expired`, an expired list is written to as a live one:
    /// the caller has just created it with a TTL under a second.
    pub fn rpush(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
        values: &[&[u8]],
        write_expired: bool,
    ) -> Option<(usize, usize)> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let mut guard = slot.data.lock();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_mut()?;
        // An expired list is absent: return `None` so the caller replaces it.
        if !write_expired && data.expire_at != 0 && is_expired(data.expire_at) {
            return None;
        }

        let mut bytes_added = 0;
        let before = data.buffer_bytes();
        for value in values {
            bytes_added += element_bytes(value.len());
            data.items.push_back((*value).into());
        }
        self.count_buffer(before, data.buffer_bytes());

        Some((data.items.len(), bytes_added))
    }

    /// Pop an element from the left (head) of a list.
    ///
    /// Returns (value, bytes_freed), or None if empty/invalid.
    pub fn lpop(&self, idx: u32, expected_gen: u16, key: &[u8]) -> Option<(Vec<u8>, usize)> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let mut guard = slot.data.lock();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_mut()?;

        // Check expiration
        if data.expire_at != 0 && is_expired(data.expire_at) {
            return None;
        }

        data.items.pop_front().map(|v| {
            let bytes_freed = element_bytes(v.len());
            (v.to_vec(), bytes_freed)
        })
    }

    /// Pop an element from the right (tail) of a list.
    ///
    /// Returns (value, bytes_freed), or None if empty/invalid.
    pub fn rpop(&self, idx: u32, expected_gen: u16, key: &[u8]) -> Option<(Vec<u8>, usize)> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let mut guard = slot.data.lock();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_mut()?;

        // Check expiration
        if data.expire_at != 0 && is_expired(data.expire_at) {
            return None;
        }

        data.items.pop_back().map(|v| {
            let bytes_freed = element_bytes(v.len());
            (v.to_vec(), bytes_freed)
        })
    }

    /// Pop multiple elements from the left (head) of a list.
    ///
    /// Returns (values, bytes_freed), or None if invalid.
    pub fn lpop_count(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
        count: usize,
    ) -> Option<(Vec<Vec<u8>>, usize)> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let mut guard = slot.data.lock();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_mut()?;

        // Check expiration
        if data.expire_at != 0 && is_expired(data.expire_at) {
            return None;
        }

        let mut result = Vec::with_capacity(count.min(data.items.len()));
        let mut bytes_freed = 0;
        for _ in 0..count {
            match data.items.pop_front() {
                Some(v) => {
                    bytes_freed += element_bytes(v.len());
                    result.push(v.to_vec());
                }
                None => break,
            }
        }
        Some((result, bytes_freed))
    }

    /// Pop multiple elements from the right (tail) of a list.
    ///
    /// Returns (values, bytes_freed), or None if invalid.
    pub fn rpop_count(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
        count: usize,
    ) -> Option<(Vec<Vec<u8>>, usize)> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let mut guard = slot.data.lock();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_mut()?;

        // Check expiration
        if data.expire_at != 0 && is_expired(data.expire_at) {
            return None;
        }

        let mut result = Vec::with_capacity(count.min(data.items.len()));
        let mut bytes_freed = 0;
        for _ in 0..count {
            match data.items.pop_back() {
                Some(v) => {
                    bytes_freed += element_bytes(v.len());
                    result.push(v.to_vec());
                }
                None => break,
            }
        }
        Some((result, bytes_freed))
    }

    /// Get a range of elements from a list.
    ///
    /// Indices are 0-based. Negative indices count from the end.
    pub fn lrange(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
        start: i64,
        stop: i64,
    ) -> Option<Vec<Vec<u8>>> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let guard = slot.data.lock();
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

        let len = data.items.len() as i64;
        if len == 0 {
            return Some(Vec::new());
        }

        // Normalize indices
        let start_idx = normalize_index(start, len);
        let stop_idx = normalize_index(stop, len);

        if start_idx > stop_idx || start_idx >= len as usize {
            return Some(Vec::new());
        }

        let stop_idx = stop_idx.min(len as usize - 1);

        Some(
            data.items
                .iter()
                .skip(start_idx)
                .take(stop_idx - start_idx + 1)
                .map(|v| v.to_vec())
                .collect(),
        )
    }

    /// Get the length of a list.
    pub fn llen(&self, idx: u32, expected_gen: u16, key: &[u8]) -> Option<usize> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let guard = slot.data.lock();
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

        Some(data.items.len())
    }

    /// Get an element at a specific index.
    ///
    /// Negative indices count from the end.
    pub fn lindex(&self, idx: u32, expected_gen: u16, key: &[u8], index: i64) -> Option<Vec<u8>> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let guard = slot.data.lock();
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

        let len = data.items.len() as i64;
        if len == 0 {
            return None;
        }

        let normalized = normalize_index(index, len);
        if normalized >= len as usize {
            return None;
        }

        data.items.get(normalized).map(|v| v.to_vec())
    }

    /// Set the value at a specific index.
    ///
    /// Returns `Some(Some(delta))` on success, `delta` the change in the
    /// bytes `bytes_used` counts for the list (negative for a shorter value);
    /// `Some(None)` if the index is out of range; `None` if the slot is
    /// invalid.
    pub fn lset(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
        index: i64,
        value: &[u8],
    ) -> Option<Option<isize>> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let mut guard = slot.data.lock();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_mut()?;

        let len = data.items.len() as i64;
        if len == 0 {
            return Some(None);
        }

        let normalized = normalize_index(index, len);
        if normalized >= len as usize {
            return Some(None);
        }

        let old = std::mem::replace(&mut data.items[normalized], value.into());
        Some(Some(
            element_bytes(value.len()) as isize - element_bytes(old.len()) as isize,
        ))
    }

    /// Trim a list to the specified range.
    ///
    /// Returns the bytes the removed elements were counted as, as `lpop`
    /// does, or `None` if the slot is invalid.
    pub fn ltrim(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
        start: i64,
        stop: i64,
    ) -> Option<usize> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }

        let mut guard = slot.data.lock();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_mut()?;

        let len = data.items.len() as i64;
        if len == 0 {
            return Some(0);
        }

        let start_idx = normalize_index(start, len);
        let stop_idx = normalize_index(stop, len);

        if start_idx > stop_idx || start_idx >= len as usize {
            let freed = data.items.iter().map(|v| element_bytes(v.len())).sum();
            data.items.clear();
            return Some(freed);
        }

        let stop_idx = stop_idx.min(len as usize - 1);

        // Remove from the end first, then from the front.
        let size = |v: Box<[u8]>| element_bytes(v.len());
        let mut freed: usize = data.items.drain(stop_idx + 1..).map(size).sum();
        freed += data.items.drain(..start_idx).map(size).sum::<usize>();

        Some(freed)
    }

    /// Set when the list at a slot expires: a deadline in unix seconds, or 0
    /// for no expiry. Returns `Some(false)` without writing if the list has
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
        let mut guard = slot.data.lock();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        let data = guard.as_mut()?;
        // An expired list is absent: it cannot be revived.
        if data.expire_at != 0 && is_expired(data.expire_at) {
            return Some(false);
        }
        data.expire_at = expire_at;
        Some(true)
    }

    /// The expiry deadline of the list at a slot (0 for none), or `None` if the slot no
    /// longer holds generation `expected_gen`.
    pub fn expire_at(&self, idx: u32, expected_gen: u16, key: &[u8]) -> Option<u32> {
        let slot = self.get(idx)?;
        if slot.generation() != expected_gen {
            return None;
        }
        let guard = slot.data.lock();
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

        let guard = slot.data.lock();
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

    /// Remove the list at a slot if it is empty, with the check and the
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
    /// Returns the bytes the list was counted as holding, which the caller
    /// subtracts from `bytes_used` before freeing the slot. `None`, with
    /// nothing changed, if the list is not empty, the slot no longer holds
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

        let mut guard = slot.data.lock();
        // Checked again under the lock: the slot may have been freed and
        // reused since the check above. The key is checked too: the
        // generation alone can match a slot reused 512 times since.
        if slot.generation() != expected_gen || !holds_key(&guard, key) {
            return None;
        }
        if !guard.as_ref()?.items.is_empty() {
            return None;
        }
        if !unlink() {
            return None;
        }
        guard.take().map(|data| data.size())
    }

    /// Remove the list at a slot if it has expired, with the check and
    /// `unlink` one step under the slot's lock, as [`Self::remove_if_empty`]
    /// removes an empty one. A command that finds the key's list expired
    /// and then unlinks its entry as a second step can, through a location
    /// whose generation has wrapped, unlink a newer list of the key that
    /// has taken the slot since; under the lock, the list unlinked is the
    /// one that has expired.
    ///
    /// [`Unlink::Live`], with nothing changed, if the list has not expired;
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

        let mut guard = slot.data.lock();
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

/// Whether a slot's data is the list stored under `key`.
///
/// Every operation that names a slot by (index, generation) checks this
/// under the slot's lock as well as the generation, which has 9 bits and so
/// matches again once the slot has been freed 512 times. With the key
/// checked too, a stale location can reach only a list of the same key;
/// see `MAX_GENERATION` in `location.rs`.
#[inline]
fn holds_key(data: &Option<ListSlotData>, key: &[u8]) -> bool {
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

/// Normalize a Redis-style index to a positive index.
///
/// Negative indices count from the end (-1 = last element).
fn normalize_index(index: i64, len: i64) -> usize {
    if index < 0 {
        let normalized = len + index;
        if normalized < 0 {
            0
        } else {
            normalized as usize
        }
    } else {
        index as usize
    }
}

// Ensure ListStorage is Send + Sync
unsafe impl Send for ListStorage {}
unsafe impl Sync for ListStorage {}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::*;

    /// `set_expire_at` checks the generation again once it holds the lock:
    /// a slot freed and reused while it waited keeps the new key's expiry.
    #[test]
    fn set_expire_at_rechecks_the_generation_under_the_lock() {
        let storage = ListStorage::new(4);
        let (idx, _) = storage.allocate().unwrap();
        let generation = storage.init_slot(idx, b"k", None, 1).unwrap();
        let slot = storage.get(idx).unwrap();
        let guard = slot.data.lock();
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

    #[test]
    fn test_list_storage_basic() {
        let storage = ListStorage::new(10);

        // Allocate a slot
        let (idx, _) = storage.allocate().unwrap();
        assert_eq!(storage.occupied(), 1);

        // Initialize with a list
        let generation = storage.init_slot(idx, b"mylist", None, 1).unwrap();

        // Push elements - returns (new_length, bytes_added)
        assert_eq!(
            storage
                .rpush(idx, generation, b"mylist", &[b"a", b"b", b"c"], false)
                .unwrap()
                .0,
            3
        );
        assert_eq!(
            storage
                .lpush(idx, generation, b"mylist", &[b"z"], false)
                .unwrap()
                .0,
            4
        );

        // Check length
        assert_eq!(storage.llen(idx, generation, b"mylist").unwrap(), 4);

        // Check order: z, a, b, c
        assert_eq!(storage.lindex(idx, generation, b"mylist", 0).unwrap(), b"z");
        assert_eq!(storage.lindex(idx, generation, b"mylist", 1).unwrap(), b"a");
        assert_eq!(
            storage.lindex(idx, generation, b"mylist", -1).unwrap(),
            b"c"
        );

        // Pop elements - returns (value, bytes_freed)
        assert_eq!(storage.lpop(idx, generation, b"mylist").unwrap().0, b"z");
        assert_eq!(storage.rpop(idx, generation, b"mylist").unwrap().0, b"c");
        assert_eq!(storage.llen(idx, generation, b"mylist").unwrap(), 2);

        // Deallocate
        storage.deallocate(idx);
        assert_eq!(storage.occupied(), 0);
    }

    #[test]
    fn test_list_lrange() {
        let storage = ListStorage::new(10);
        let (idx, _) = storage.allocate().unwrap();
        let generation = storage.init_slot(idx, b"mylist", None, 1).unwrap();

        storage
            .rpush(
                idx,
                generation,
                b"mylist",
                &[b"a", b"b", b"c", b"d", b"e"],
                false,
            )
            .unwrap();

        // Full range
        let all = storage.lrange(idx, generation, b"mylist", 0, -1).unwrap();
        assert_eq!(all.len(), 5);

        // Partial range
        let partial = storage.lrange(idx, generation, b"mylist", 1, 3).unwrap();
        assert_eq!(partial, vec![b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]);

        // Negative indices
        let last_two = storage.lrange(idx, generation, b"mylist", -2, -1).unwrap();
        assert_eq!(last_two, vec![b"d".to_vec(), b"e".to_vec()]);
    }

    #[test]
    fn test_list_lset_ltrim() {
        let storage = ListStorage::new(10);
        let (idx, _) = storage.allocate().unwrap();
        let generation = storage.init_slot(idx, b"mylist", None, 1).unwrap();

        storage
            .rpush(
                idx,
                generation,
                b"mylist",
                &[b"a", b"b", b"c", b"d", b"e"],
                false,
            )
            .unwrap();

        // Set element
        assert_eq!(
            storage.lset(idx, generation, b"mylist", 2, b"X").unwrap(),
            Some(0)
        );
        assert_eq!(storage.lindex(idx, generation, b"mylist", 2).unwrap(), b"X");

        // Trim
        storage.ltrim(idx, generation, b"mylist", 1, 3).unwrap();
        assert_eq!(storage.llen(idx, generation, b"mylist").unwrap(), 3);
        assert_eq!(storage.lindex(idx, generation, b"mylist", 0).unwrap(), b"b");
    }

    #[test]
    fn test_normalize_index() {
        assert_eq!(normalize_index(0, 5), 0);
        assert_eq!(normalize_index(2, 5), 2);
        assert_eq!(normalize_index(-1, 5), 4);
        assert_eq!(normalize_index(-5, 5), 0);
        assert_eq!(normalize_index(-10, 5), 0); // Clamps to 0
    }
}
