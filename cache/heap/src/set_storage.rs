//! Set storage for Redis-like set data structures.
//!
//! Provides per-slot RwLock protected set storage with efficient small/large
//! encoding for members.
//!
//! # Naming a slot
//!
//! An operation on a set names its slot by index, generation and key.
//! The generation has 9 bits, so it matches again once the slot has been
//! freed 512 times; the key, compared under the slot's lock, keeps a stale
//! location from reaching another key's set. Where an operation's doc
//! says the slot no longer holds `expected_gen`, it means this pair. See
//! `MAX_GENERATION` in `location.rs`.
//!
//! # Design
//!
//! - Each slot holds a set (collection of unique members)
//! - Uses RwLock for concurrent read access with exclusive write
//! - Small sets (≤16 members) use SmallVec sorted for binary search
//! - Large sets switch to HashSet for O(1) lookup
//! - Free list uses Treiber stack (lock-free allocation/deallocation)

use parking_lot::RwLock;
use smallvec::SmallVec;
use std::collections::HashSet;
use std::time::Duration;

use crate::alloc_size::{Table, alloc_bytes, boxed_bytes, hash_table_bytes};
use crate::location::Unlink;
use crate::sync::{AtomicU32, AtomicU64, Ordering, spin_loop};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

/// Threshold for switching from SmallVec to HashSet.
const SMALL_SET_THRESHOLD: usize = 16;

/// Sentinel value indicating an empty free list.
const EMPTY_FREE_LIST: u32 = u32::MAX;

/// Bytes `bytes_used` counts for a member of `len` bytes apart from the
/// container that holds it: its box, as the allocator sizes it (see
/// `alloc_size.rs`). Every add, removal and free of a member uses this one
/// figure, so freeing a set subtracts exactly what its adds counted.
#[inline]
pub(crate) fn member_bytes(len: usize) -> usize {
    boxed_bytes(len)
}

/// Storage for set data structures.
///
/// Uses RwLock per slot for read-heavy workloads while allowing atomic member updates.
pub struct SetStorage {
    /// Slots containing set data.
    slots: Vec<SetSlot>,
    /// Head of the free list (Treiber stack with version tag).
    free_head: AtomicU64,
    /// Number of currently occupied slots.
    occupied_count: AtomicU32,
    /// One past the highest slot index allocated since construction or the
    /// last `reset_all`. Every occupied slot is below it, so eviction samples
    /// only this prefix of the array.
    high_water: AtomicU32,
    /// The cache's `bytes_used`. An add that grows or shrinks a set's
    /// container changes it by as much, under the slot's lock: a free of the
    /// set, which subtracts the container with the rest of its size, then
    /// cannot subtract the growth before it is added.
    bytes_used: Arc<AtomicUsize>,
}

/// A single set slot with RwLock protection.
pub struct SetSlot {
    /// Generation counter for ABA protection. Counts every free of the slot in full; a location carries its low
    /// 9 bits, and an S3-FIFO queue entry all 32 (see [`Self::stamp`]).
    generation: AtomicU32,
    /// Next free slot index (when in free list).
    next_free: AtomicU32,
    /// Set data protected by RwLock.
    data: RwLock<Option<SetSlotData>>,
}

/// Internal set data for an occupied slot.
struct SetSlotData {
    /// The key this set is stored under (for verification).
    key: Box<[u8]>,
    /// Set members (small or large representation).
    members: SetMembers,
    /// Expiration time in seconds since Unix epoch (0 = no expiry).
    expire_at: u32,
    /// CAS token for optimistic locking (reserved for future use).
    #[allow(dead_code)]
    cas_token: u64,
}

impl SetSlotData {
    /// The bytes `bytes_used` counts for this set.
    ///
    /// The key's box, the container of the members at its present capacity,
    /// and each member's box; the slot itself is allocated with the storage.
    /// [`SetStorage::base_bytes`] is this for a new set.
    fn size(&self) -> usize {
        let members: usize = self
            .members
            .members_iter()
            .map(|m| member_bytes(m.len()))
            .sum();
        boxed_bytes(self.key.len()) + self.members.container_bytes() + members
    }
}

/// Bytes a set's container of `capacity` (see [`SetMembers::capacity`])
/// uses.
#[inline]
fn container_bytes(capacity: Option<usize>) -> usize {
    match capacity {
        None => alloc_bytes(std::mem::size_of::<SetMemberVec>()),
        Some(capacity) => hash_table_bytes(capacity, std::mem::size_of::<Box<[u8]>>()),
    }
}

/// Type alias for set member storage.
type SetMemberVec = SmallVec<[Box<[u8]>; SMALL_SET_THRESHOLD]>;

/// Set members storage - either small (sorted SmallVec) or large (HashSet).
enum SetMembers {
    /// Small set with up to 16 members inline, sorted for binary search.
    Small(Box<SetMemberVec>),
    /// Large set using HashSet for O(1) lookup.
    Large(Table<HashSet<Box<[u8]>>>),
}

impl SetMembers {
    /// Create a new empty set members storage.
    fn new() -> Self {
        SetMembers::Small(Box::new(SmallVec::new()))
    }

    /// What the container of the members has room for: the small form
    /// (`None`), or a `HashSet`'s table of so many entries. Cheaper to
    /// compare than [`Self::container_bytes`] is to work out, and the same
    /// when equal.
    #[inline]
    fn capacity(&self) -> Option<usize> {
        match self {
            SetMembers::Small(_) => None,
            SetMembers::Large(set) => Some(set.allocated_capacity()),
        }
    }

    /// Bytes the container of the members uses, apart from the members it
    /// points to: the boxed `SmallVec`, which never spills (a set moves to a
    /// `HashSet` first), or the `HashSet`'s table at its capacity.
    #[inline]
    fn container_bytes(&self) -> usize {
        container_bytes(self.capacity())
    }

    /// Add a member, returning the bytes it is counted as if it is new, or
    /// `None` if it is already a member. The member's bytes only: a change
    /// of the container is [`Self::container_bytes`]'s.
    fn add(&mut self, member: &[u8]) -> Option<usize> {
        let size = member_bytes(member.len());
        match self {
            SetMembers::Small(vec) => {
                // Binary search to check if exists
                match vec.binary_search_by(|m| m.as_ref().cmp(member)) {
                    Ok(_) => None, // Already exists
                    Err(pos) => {
                        if vec.len() < SMALL_SET_THRESHOLD {
                            vec.insert(pos, member.into());
                        } else {
                            // Upgrade to large
                            let mut set: HashSet<Box<[u8]>> = vec.drain(..).collect();
                            set.insert(member.into());
                            *self = SetMembers::Large(Table::new(set));
                        }
                        Some(size)
                    }
                }
            }
            SetMembers::Large(set) => set
                .with_mut(|set| set.insert(member.into()))
                .then_some(size),
        }
    }

    /// Remove a member, returning the bytes it was counted as if it was a
    /// member, or `None`.
    fn remove(&mut self, member: &[u8]) -> Option<usize> {
        match self {
            SetMembers::Small(vec) => match vec.binary_search_by(|m| m.as_ref().cmp(member)) {
                Ok(pos) => {
                    let m = vec.remove(pos);
                    Some(member_bytes(m.len()))
                }
                Err(_) => None,
            },
            SetMembers::Large(set) => set
                .with_mut(|set| set.remove(member))
                .then(|| member_bytes(member.len())),
        }
    }

    /// Check if a member exists.
    fn contains(&self, member: &[u8]) -> bool {
        match self {
            SetMembers::Small(vec) => vec.binary_search_by(|m| m.as_ref().cmp(member)).is_ok(),
            SetMembers::Large(set) => set.contains(member),
        }
    }

    /// Get the number of members.
    fn len(&self) -> usize {
        match self {
            SetMembers::Small(vec) => vec.len(),
            SetMembers::Large(set) => set.len(),
        }
    }

    /// Check if empty.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Iterate over the members.
    fn members_iter(&self) -> Box<dyn Iterator<Item = &[u8]> + '_> {
        match self {
            SetMembers::Small(vec) => Box::new(vec.iter().map(|m| m.as_ref())),
            SetMembers::Large(set) => Box::new(set.iter().map(|m| m.as_ref())),
        }
    }

    /// Get all members.
    fn members(&self) -> Vec<Vec<u8>> {
        match self {
            SetMembers::Small(vec) => vec.iter().map(|m| m.to_vec()).collect(),
            SetMembers::Large(set) => set.iter().map(|m| m.to_vec()).collect(),
        }
    }

    /// Pop a random member.
    /// Pop a member, returning (member, bytes_freed).
    fn pop(&mut self) -> Option<(Vec<u8>, usize)> {
        match self {
            SetMembers::Small(vec) => {
                if vec.is_empty() {
                    None
                } else {
                    // Use a simple "random" selection - just take the last one
                    // (for true randomness, would need to integrate with rand)
                    let m = vec.pop().unwrap();
                    let bytes_freed = member_bytes(m.len());
                    Some((m.to_vec(), bytes_freed))
                }
            }
            SetMembers::Large(set) => {
                // HashSet doesn't have pop, so take first element
                let member = set.iter().next()?.to_vec();
                let bytes_freed = member_bytes(member.len());
                set.with_mut(|set| set.remove(&member as &[u8]));
                Some((member, bytes_freed))
            }
        }
    }

    /// Get a random member without removing.
    fn random_member(&self) -> Option<Vec<u8>> {
        match self {
            SetMembers::Small(vec) => vec.last().map(|m| m.to_vec()),
            SetMembers::Large(set) => set.iter().next().map(|m| m.to_vec()),
        }
    }
}

impl SetSlot {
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
    /// set, it names that set alone: the counter takes 2^32 frees of the
    /// slot to come back to it. The S3-FIFO queues keep it with each entry;
    /// see [`SetStorage::with_held`].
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

impl SetStorage {
    /// Create a new set storage with the given capacity, counting its sets'
    /// bytes in a counter of its own.
    #[cfg(all(test, not(feature = "loom")))]
    pub fn new(capacity: usize) -> Self {
        Self::with_counter(capacity, Arc::default())
    }

    /// Bytes `bytes_used` counts for a new, empty set under a key of
    /// `key_len` bytes: its key and its empty container.
    #[inline]
    pub fn base_bytes(key_len: usize) -> usize {
        // What `SetMembers::new()` allocates: see `container_bytes`.
        boxed_bytes(key_len) + alloc_bytes(std::mem::size_of::<SetMemberVec>())
    }

    /// Create a new set storage with the given capacity, whose adds count
    /// their containers' growth in `bytes_used`.
    pub fn with_counter(capacity: usize, bytes_used: Arc<AtomicUsize>) -> Self {
        assert!(capacity > 0, "capacity must be positive");
        assert!(
            capacity <= u32::MAX as usize,
            "capacity exceeds maximum slot index"
        );

        let mut slots = Vec::with_capacity(capacity);

        // Initialize all slots and build free list
        for i in 0..capacity {
            slots.push(SetSlot::new());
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
    /// Returns the bytes the set was counted as holding, as `bytes_used`
    /// counts them: the sum of what the writes to it added less what the
    /// removals took. It is read under the lock that clears the data, so a
    /// write that lands before the clear is counted, and one after it fails.
    ///
    /// The second value is whether the slot held a live set: one with
    /// at least one element that has not expired. A DEL answers by it, so
    /// one that frees an empty set another command has not yet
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

    /// Free the set in slot `idx`, as [`Self::deallocate`] does, but keep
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
                let live = !data.members.is_empty()
                    && !(data.expire_at != 0 && is_expired(data.expire_at));
                (data.size(), live)
            })
        };

        // Increment generation for ABA protection
        slot.increment_generation();
        (freed, live)
    }

    /// Get a slot by index.
    #[inline]
    pub fn get(&self, idx: u32) -> Option<&SetSlot> {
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

    /// Run `f` while holding the set in slot `idx` if the slot still holds
    /// the set whose full generation is `stamp` (see [`SetSlot::stamp`]).
    /// The slot's lock is held while `f` runs, so the set cannot be freed
    /// and the slot reused meanwhile. `None`, without running `f`, if the
    /// slot holds another set or none.
    ///
    /// `f` must not take this slot's lock.
    pub fn with_held<R>(&self, idx: u32, stamp: u32, f: impl FnOnce() -> R) -> Option<R> {
        let slot = self.get(idx)?;
        // A stale entry, the common case once its set has been freed,
        // costs one load rather than a lock.
        if slot.stamp() != stamp {
            return None;
        }
        let guard = slot.data.read();
        // A free clears the data under the lock and only then counts the
        // free, and a create stores its data after the count: so data
        // present with the generation unchanged is the set stamped.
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

    /// Initialize a slot with a new empty set.
    pub fn init_slot(
        &self,
        idx: u32,
        key: &[u8],
        ttl: Option<Duration>,
        cas_token: u64,
    ) -> Option<u16> {
        let slot = self.get(idx)?;
        let expire_at = ttl.map(expire_timestamp).unwrap_or(0);

        let data = SetSlotData {
            key: key.into(),
            members: SetMembers::new(),
            expire_at,
            cas_token,
        };

        {
            let mut guard = slot.data.write();
            *guard = Some(data);
        }

        Some(slot.generation())
    }

    /// Add members to a set.
    ///
    /// Returns (members_added, bytes_added), or None if the slot is invalid
    /// or the set has expired.
    ///
    /// With `write_expired`, an expired set is written to as a live one:
    /// the caller has just created it with a TTL under a second.
    pub fn sadd(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
        members: &[&[u8]],
        write_expired: bool,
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
        // An expired set is absent: return `None` so the caller replaces it.
        if !write_expired && data.expire_at != 0 && is_expired(data.expire_at) {
            return None;
        }

        let mut added = 0;
        let mut bytes_added = 0;
        let before = data.members.capacity();
        for member in members {
            if let Some(bytes) = data.members.add(member) {
                added += 1;
                bytes_added += bytes;
            }
        }
        // Under the lock; see `bytes_used`.
        let after = data.members.capacity();
        if after != before {
            let (before, after) = (container_bytes(before), container_bytes(after));
            if after > before {
                self.bytes_used.fetch_add(after - before, Ordering::Relaxed);
            } else {
                self.bytes_used.fetch_sub(before - after, Ordering::Relaxed);
            }
        }
        Some((added, bytes_added))
    }

    /// Remove members from a set.
    ///
    /// Returns (members_removed, bytes_freed), or None if slot invalid.
    pub fn srem(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
        members: &[&[u8]],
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
        for member in members {
            if let Some(bytes) = data.members.remove(member) {
                removed += 1;
                bytes_freed += bytes;
            }
        }
        Some((removed, bytes_freed))
    }

    /// Get all members of a set.
    pub fn smembers(&self, idx: u32, expected_gen: u16, key: &[u8]) -> Option<Vec<Vec<u8>>> {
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

        Some(data.members.members())
    }

    /// Check if a member exists in a set.
    pub fn sismember(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
        member: &[u8],
    ) -> Option<bool> {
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

        Some(data.members.contains(member))
    }

    /// Check if multiple members exist in a set.
    pub fn smismember(
        &self,
        idx: u32,
        expected_gen: u16,
        key: &[u8],
        members: &[&[u8]],
    ) -> Option<Vec<bool>> {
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

        Some(members.iter().map(|m| data.members.contains(m)).collect())
    }

    /// Get the number of members in a set.
    pub fn scard(&self, idx: u32, expected_gen: u16, key: &[u8]) -> Option<usize> {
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

        Some(data.members.len())
    }

    /// Pop a random member from a set.
    ///
    /// Returns (member, bytes_freed), or None if empty/invalid.
    pub fn spop(&self, idx: u32, expected_gen: u16, key: &[u8]) -> Option<(Vec<u8>, usize)> {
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

        // Check expiration
        if data.expire_at != 0 && is_expired(data.expire_at) {
            return None;
        }

        data.members.pop()
    }

    /// Pop multiple random members from a set.
    ///
    /// Returns (members, bytes_freed), or None if invalid.
    pub fn spop_count(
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

        let mut guard = slot.data.write();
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

        let mut result = Vec::with_capacity(count.min(data.members.len()));
        let mut bytes_freed = 0;
        for _ in 0..count {
            match data.members.pop() {
                Some((m, bytes)) => {
                    bytes_freed += bytes;
                    result.push(m);
                }
                None => break,
            }
        }
        Some((result, bytes_freed))
    }

    /// Get a random member without removing.
    pub fn srandmember(&self, idx: u32, expected_gen: u16, key: &[u8]) -> Option<Vec<u8>> {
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

        data.members.random_member()
    }

    /// Set when the set at a slot expires: a deadline in unix seconds, or 0
    /// for no expiry. Returns `Some(false)` without writing if the set has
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
        // An expired set is absent: it cannot be revived.
        if data.expire_at != 0 && is_expired(data.expire_at) {
            return Some(false);
        }
        data.expire_at = expire_at;
        Some(true)
    }

    /// The expiry deadline of the set at a slot (0 for none), or `None` if the slot no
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

    /// Remove the set at a slot if it is empty, with the check and the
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
    /// Returns the bytes the set was counted as holding, which the caller
    /// subtracts from `bytes_used` before freeing the slot. `None`, with
    /// nothing changed, if the set is not empty, the slot no longer holds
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
        if !guard.as_ref()?.members.is_empty() {
            return None;
        }
        if !unlink() {
            return None;
        }
        guard.take().map(|data| data.size())
    }

    /// Remove the set at a slot if it has expired, with the check and
    /// `unlink` one step under the slot's lock, as [`Self::remove_if_empty`]
    /// removes an empty one. A command that finds the key's set expired
    /// and then unlinks its entry as a second step can, through a location
    /// whose generation has wrapped, unlink a newer set of the key that
    /// has taken the slot since; under the lock, the set unlinked is the
    /// one that has expired.
    ///
    /// [`Unlink::Live`], with nothing changed, if the set has not expired;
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

/// Whether a slot's data is the set stored under `key`.
///
/// Every operation that names a slot by (index, generation) checks this
/// under the slot's lock as well as the generation, which has 9 bits and so
/// matches again once the slot has been freed 512 times. With the key
/// checked too, a stale location can reach only a set of the same key;
/// see `MAX_GENERATION` in `location.rs`.
#[inline]
fn holds_key(data: &Option<SetSlotData>, key: &[u8]) -> bool {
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

// Ensure SetStorage is Send + Sync
unsafe impl Send for SetStorage {}
unsafe impl Sync for SetStorage {}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::*;

    /// A set created in slot `idx` of a one-slot storage, and its stamp.
    fn create(storage: &SetStorage, key: &[u8]) -> (u32, u32) {
        let (idx, _) = storage.allocate().unwrap();
        let stamp = storage.get(idx).unwrap().stamp();
        storage.init_slot(idx, key, None, 1).unwrap();
        (idx, stamp)
    }

    /// An S3-FIFO entry's stamp is the slot's generation in full: after 512
    /// frees the slot's location names it again, but an entry queued before
    /// them does not hold the set now there.
    #[test]
    fn with_held_names_a_set_by_its_full_generation() {
        let storage = SetStorage::new(1);
        let (idx, old) = create(&storage, b"a");
        for _ in 0..512 {
            storage.deallocate(idx);
            create(&storage, b"b");
        }
        let slot = storage.get(idx).unwrap();
        assert_eq!(u32::from(slot.generation()), old & 0x1FF);
        assert_ne!(slot.stamp(), old);
        assert_eq!(storage.with_held(idx, old, || ()), None);
        assert_eq!(storage.with_held(idx, slot.stamp(), || ()), Some(()));
    }

    /// A slot allocated by a create that has not stored its set yet is not
    /// held: its stamp is that create's, but there is no set to hold.
    #[test]
    fn with_held_passes_over_a_set_not_yet_stored() {
        let storage = SetStorage::new(1);
        let (idx, _) = storage.allocate().unwrap();
        let stamp = storage.get(idx).unwrap().stamp();
        assert_eq!(storage.with_held(idx, stamp, || ()), None);
    }

    /// The set is held under its lock while the policy decides: a free,
    /// which takes the lock to clear it, waits.
    #[test]
    fn with_held_holds_the_lock_while_the_policy_decides() {
        let storage = SetStorage::new(1);
        let (idx, stamp) = create(&storage, b"a");
        let slot = storage.get(idx).unwrap();
        let locked = storage.with_held(idx, stamp, || slot.data.try_write().is_none());
        assert_eq!(locked, Some(true));
    }

    /// The stamp is checked again once the lock is held: a set freed while
    /// the policy waited for the lock is not held.
    #[test]
    fn with_held_rechecks_the_stamp_under_the_lock() {
        let storage = SetStorage::new(1);
        let (idx, stamp) = create(&storage, b"a");
        let slot = storage.get(idx).unwrap();
        let mut guard = slot.data.write();
        std::thread::scope(|s| {
            let holder = s.spawn(|| storage.with_held(idx, stamp, || ()));
            // Let the holder pass its first check and wait on the lock.
            std::thread::sleep(std::time::Duration::from_millis(100));
            // Freed as `deallocate` frees it, and the slot reused.
            *guard = None;
            slot.increment_generation();
            *guard = Some(SetSlotData {
                key: b"b".as_slice().into(),
                members: SetMembers::new(),
                expire_at: 0,
                cas_token: 2,
            });
            drop(guard);
            assert_eq!(holder.join().unwrap(), None);
        });
    }

    /// `set_expire_at` checks the generation again once it holds the lock:
    /// a slot freed and reused while it waited keeps the new key's expiry.
    #[test]
    fn set_expire_at_rechecks_the_generation_under_the_lock() {
        let storage = SetStorage::new(4);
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

    #[test]
    fn test_set_members_small() {
        let mut members = SetMembers::new();

        // Add members - returns bytes_added (> 0 for new, 0 for existing)
        assert!(members.add(b"b").is_some());
        assert!(members.add(b"a").is_some());
        assert!(members.add(b"c").is_some());
        assert_eq!(members.add(b"a"), None); // Already exists

        assert_eq!(members.len(), 3);
        assert!(members.contains(b"a"));
        assert!(members.contains(b"b"));
        assert!(members.contains(b"c"));
        assert!(!members.contains(b"d"));

        // Remove - returns bytes_freed (> 0 for removed, 0 for not found)
        assert!(members.remove(b"b").is_some());
        assert_eq!(members.remove(b"b"), None); // Already removed
        assert_eq!(members.len(), 2);
    }

    #[test]
    fn test_set_members_upgrade_to_large() {
        let mut members = SetMembers::new();

        // Fill up to threshold
        for i in 0..SMALL_SET_THRESHOLD {
            assert!(members.add(format!("member{:02}", i).as_bytes()).is_some());
        }

        // Should still be small
        assert!(matches!(members, SetMembers::Small(_)));

        // One more should upgrade
        assert!(members.add(b"overflow").is_some());
        assert!(matches!(members, SetMembers::Large(_)));
        assert_eq!(members.len(), SMALL_SET_THRESHOLD + 1);
    }

    #[test]
    fn test_set_storage_basic() {
        let storage = SetStorage::new(10);

        // Allocate a slot
        let (idx, _) = storage.allocate().unwrap();
        assert_eq!(storage.occupied(), 1);

        // Initialize with a set
        let generation = storage.init_slot(idx, b"myset", None, 1).unwrap();

        // Add members - returns (added_count, bytes_added)
        assert_eq!(
            storage
                .sadd(idx, generation, b"myset", &[b"a", b"b", b"c"], false)
                .unwrap()
                .0,
            3
        );
        assert_eq!(
            storage
                .sadd(idx, generation, b"myset", &[b"a", b"d"], false)
                .unwrap()
                .0,
            1
        ); // a already exists

        // Check cardinality
        assert_eq!(storage.scard(idx, generation, b"myset").unwrap(), 4);

        // Check membership
        assert!(storage.sismember(idx, generation, b"myset", b"a").unwrap());
        assert!(storage.sismember(idx, generation, b"myset", b"d").unwrap());
        assert!(!storage.sismember(idx, generation, b"myset", b"z").unwrap());

        // Remove member - returns (removed_count, bytes_freed)
        assert_eq!(
            storage.srem(idx, generation, b"myset", &[b"a"]).unwrap().0,
            1
        );
        assert_eq!(storage.scard(idx, generation, b"myset").unwrap(), 3);

        // Deallocate
        storage.deallocate(idx);
        assert_eq!(storage.occupied(), 0);
    }

    #[test]
    fn test_set_storage_smembers() {
        let storage = SetStorage::new(10);
        let (idx, _) = storage.allocate().unwrap();
        let generation = storage.init_slot(idx, b"myset", None, 1).unwrap();

        storage
            .sadd(idx, generation, b"myset", &[b"x", b"y", b"z"], false)
            .unwrap();

        let members = storage.smembers(idx, generation, b"myset").unwrap();
        assert_eq!(members.len(), 3);
        // Note: order is sorted in small set
    }

    #[test]
    fn test_set_storage_smismember() {
        let storage = SetStorage::new(10);
        let (idx, _) = storage.allocate().unwrap();
        let generation = storage.init_slot(idx, b"myset", None, 1).unwrap();

        storage
            .sadd(idx, generation, b"myset", &[b"a", b"b"], false)
            .unwrap();

        let results = storage
            .smismember(idx, generation, b"myset", &[b"a", b"b", b"c"])
            .unwrap();
        assert_eq!(results, vec![true, true, false]);
    }

    #[test]
    fn test_set_storage_spop() {
        let storage = SetStorage::new(10);
        let (idx, _) = storage.allocate().unwrap();
        let generation = storage.init_slot(idx, b"myset", None, 1).unwrap();

        storage
            .sadd(idx, generation, b"myset", &[b"a", b"b", b"c"], false)
            .unwrap();

        // Pop one - returns (member, bytes_freed)
        let (popped, _bytes) = storage.spop(idx, generation, b"myset").unwrap();
        assert!([b"a".to_vec(), b"b".to_vec(), b"c".to_vec()].contains(&popped));
        assert_eq!(storage.scard(idx, generation, b"myset").unwrap(), 2);

        // Pop multiple - returns (members, bytes_freed)
        let (popped, _bytes) = storage.spop_count(idx, generation, b"myset", 5).unwrap();
        assert_eq!(popped.len(), 2); // Only 2 left
        assert_eq!(storage.scard(idx, generation, b"myset").unwrap(), 0);
    }
}
