//! Location encoding for heap cache slots with value type support.
//!
//! Encodes a value type, generation counter, and slot index into a 44-bit Location.
//!
//! # Layout
//!
//! ```text
//! | type (3 bits) | generation (9 bits) | slot_index (32 bits) |
//! |  bits 43-41   |     bits 40-32      |      bits 31-0       |
//! ```
//!
//! - type: Value type (0=String, 1=Hash, 2=List, 3=Set, 4-7=Reserved)
//! - generation: Provides ABA protection when slots are reused, for 512
//!   reuses only; see [`MAX_GENERATION`] for what else confirms an item
//! - slot_index: Index into the type-specific storage array
//!
//! # No pool id
//!
//! Bits 43-41 carry the value type, which is where every other backend keeps a
//! 2-bit pool id (`ItemLocation`, `SlabLocation`). That collision is why the
//! heap backend has no disk tier: a complex-type location and a disk location
//! would be indistinguishable. Reclaiming the bits would mean shrinking
//! slot_index, so this is a deliberate trade, not an oversight.

use cache_core::Location;

/// Value types stored in the cache.
///
/// Type IDs are encoded in the top 3 bits of the location.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ValueType {
    /// String value (default, lock-free storage)
    String = 0,
    /// Hash (field -> value mapping, RwLock per slot)
    Hash = 1,
    /// List (ordered collection, Mutex per slot)
    List = 2,
    /// Set (unique members, RwLock per slot)
    Set = 3,
    // 4-7 reserved for future types
}

impl ValueType {
    /// Convert from raw type ID.
    ///
    /// Returns None if the type ID is reserved or invalid.
    #[inline]
    pub fn from_raw(id: u8) -> Option<Self> {
        match id {
            0 => Some(ValueType::String),
            1 => Some(ValueType::Hash),
            2 => Some(ValueType::List),
            3 => Some(ValueType::Set),
            _ => None,
        }
    }

    /// Get the raw type ID.
    #[inline]
    pub fn as_raw(self) -> u8 {
        self as u8
    }

    /// Get Redis TYPE command response string.
    #[inline]
    pub fn as_redis_type_str(self) -> &'static str {
        match self {
            ValueType::String => "string",
            ValueType::Hash => "hash",
            ValueType::List => "list",
            ValueType::Set => "set",
        }
    }
}

/// Maximum generation value (9 bits = 0-511).
///
/// # What a generation guarantees
///
/// A slot's generation counter goes up by one each time the slot is freed,
/// and a location carries its low 9 bits. So a location names the item it
/// was read for only until the slot has been freed 512 times: after that it
/// can name whatever item the slot then holds, of any key. The free lists are
/// last in, first out, so one key deleted and created again, or overwritten,
/// in a loop reuses one or two slots, and 512 frees take as few as 512
/// commands. The location's 44 bits are 3 of type, 9 of generation and 32
/// of slot index; the largest `hashtable_power` that builds a cache is 28,
/// so a slot table holds at most 2^31 slots, and the generation could take
/// one bit from the index at most. It would still wrap after 1024 frees.
///
/// Every use of a location that may be stale therefore confirms the item
/// some other way, under the lock or read hold that keeps the slot from
/// being freed meanwhile:
///
/// - a hash, list or set operation compares the key stored in the slot with
///   the key it looked up (`holds_key` in each storage);
/// - a string read compares the entry's key (`Slot::get_for`);
/// - an S3-FIFO queue entry keeps the slot's full 32-bit generation, its
///   stamp, read before the item was published, and the policy acts on the
///   entry only while holding the slot whose full generation is still that
///   stamp (`ItemHolder`): a read of a string's slot, the lock of a hash's,
///   list's or set's;
/// - a read-modify-write compares the CAS token of the item it read
///   (`HeapCache::replace_at`);
/// - a command that finds an item expired checks it and unlinks its entry
///   in one step, under that lock or hold (`HeapCache::unlink_if_expired`),
///   so it cannot unlink a newer item of the key that has taken the slot.
///
/// A location confirmed by its key alone can still name a newer item of the
/// same key. A command on it then acts on that item: a read returns it, a
/// write changes it. Every such item was the key's current item at some
/// moment after the command started (the command was paused across all 512
/// frees), so the command acts as if it had run then: a write that lands in
/// an item a later command replaced or removed counts as made before that
/// command.
///
/// One case is not covered. A create that loses its insert to another write
/// of the key (an ADD of a string, or the create of a hash, list or set
/// that another create of the key beat) has stored the key's item in a slot
/// and frees it without its ever being indexed. A command whose location
/// has wrapped onto that slot at that moment finds the key there: a write
/// lands in an item no read will see, is acknowledged, and is lost when the
/// slot is freed; a read can return the value of an ADD that was refused.
/// It needs the slot freed a multiple of 512 times while the command was
/// paused, and the losing create to hold it between its store and its free.
pub const MAX_GENERATION: u16 = 0x1FF;

/// Maximum type ID (3 bits = 0-7).
#[allow(dead_code)]
pub const MAX_TYPE_ID: u8 = 7;

/// Location interpretation for heap cache slots with value type encoding.
///
/// Layout: 3-bit type + 9-bit generation + 32-bit slot index = 44 bits
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TypedLocation {
    value_type: ValueType,
    slot_index: u32,
    generation: u16,
}

impl TypedLocation {
    const SLOT_BITS: u64 = 32;
    const SLOT_MASK: u64 = (1 << Self::SLOT_BITS) - 1;
    const GEN_SHIFT: u64 = Self::SLOT_BITS;
    const GEN_MASK: u64 = 0x1FF; // 9 bits
    const TYPE_SHIFT: u64 = 41;
    const TYPE_MASK: u64 = 0b111; // 3 bits

    /// Create a new typed location for a String value (type = 0).
    #[inline]
    pub fn new(slot_index: u32, generation: u16) -> Self {
        Self::with_type(ValueType::String, slot_index, generation)
    }

    /// Create a new typed location with explicit value type.
    ///
    /// # Panics
    ///
    /// Panics in debug mode if generation exceeds 9 bits.
    #[inline]
    pub fn with_type(value_type: ValueType, slot_index: u32, generation: u16) -> Self {
        debug_assert!(generation <= MAX_GENERATION, "generation exceeds 9 bits");
        Self {
            value_type,
            slot_index,
            generation: generation & MAX_GENERATION,
        }
    }

    /// Convert from opaque Location.
    #[inline]
    pub fn from_location(loc: Location) -> Self {
        let raw = loc.as_raw();
        let type_id = ((raw >> Self::TYPE_SHIFT) & Self::TYPE_MASK) as u8;
        Self {
            value_type: ValueType::from_raw(type_id).unwrap_or(ValueType::String),
            slot_index: (raw & Self::SLOT_MASK) as u32,
            generation: ((raw >> Self::GEN_SHIFT) & Self::GEN_MASK) as u16,
        }
    }

    /// Convert to opaque Location for hashtable storage.
    #[inline]
    pub fn to_location(self) -> Location {
        let raw = (self.slot_index as u64)
            | ((self.generation as u64) << Self::GEN_SHIFT)
            | ((self.value_type.as_raw() as u64) << Self::TYPE_SHIFT);
        Location::new(raw)
    }

    /// Extract value type from an opaque Location without full parsing.
    ///
    /// This is useful for quickly determining which storage type a location
    /// belongs to without the overhead of extracting all fields.
    #[inline]
    pub fn type_from_location(loc: Location) -> ValueType {
        let type_id = ((loc.as_raw() >> Self::TYPE_SHIFT) & Self::TYPE_MASK) as u8;
        ValueType::from_raw(type_id).unwrap_or(ValueType::String)
    }

    /// Extract type ID as raw u8 from an opaque Location without full parsing.
    #[inline]
    #[allow(dead_code)]
    pub fn type_id_from_location(loc: Location) -> u8 {
        ((loc.as_raw() >> Self::TYPE_SHIFT) & Self::TYPE_MASK) as u8
    }

    /// Get the value type.
    #[inline]
    pub fn value_type(&self) -> ValueType {
        self.value_type
    }

    /// Get the slot index.
    #[inline]
    pub fn slot_index(&self) -> u32 {
        self.slot_index
    }

    /// Get the generation counter.
    #[inline]
    pub fn generation(&self) -> u16 {
        self.generation
    }
}

// Legacy compatibility: SlotLocation is an alias for TypedLocation
/// Legacy alias for TypedLocation.
///
/// Provides backwards compatibility with code using the old SlotLocation name.
pub type SlotLocation = TypedLocation;

/// What a remove that checks an item and unlinks it in one step found: the
/// check is made while the slot cannot be freed (under a collection slot's
/// lock, or holding a read of a string slot), so the entry it unlinks names
/// the item it checked, even through a location whose generation has wrapped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unlink {
    /// The slot holds the key's item at that generation, and it is live: the
    /// entry was left alone.
    Live,
    /// The item was dead and this call unlinked its entry. For a hash, list
    /// or set, the bytes it was counted as holding; the caller subtracts
    /// them and frees the slot.
    Removed(usize),
    /// The slot no longer holds the key's item at that generation, or
    /// another caller unlinked the entry first. The key's entry has changed
    /// since the lookup that found it.
    Gone,
}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::*;

    #[test]
    fn test_value_type_from_raw() {
        assert_eq!(ValueType::from_raw(0), Some(ValueType::String));
        assert_eq!(ValueType::from_raw(1), Some(ValueType::Hash));
        assert_eq!(ValueType::from_raw(2), Some(ValueType::List));
        assert_eq!(ValueType::from_raw(3), Some(ValueType::Set));
        assert_eq!(ValueType::from_raw(4), None);
        assert_eq!(ValueType::from_raw(7), None);
    }

    #[test]
    fn test_value_type_redis_str() {
        assert_eq!(ValueType::String.as_redis_type_str(), "string");
        assert_eq!(ValueType::Hash.as_redis_type_str(), "hash");
        assert_eq!(ValueType::List.as_redis_type_str(), "list");
        assert_eq!(ValueType::Set.as_redis_type_str(), "set");
    }

    #[test]
    fn test_roundtrip_string() {
        let loc = TypedLocation::new(12345, 0x1BC);
        let opaque = loc.to_location();
        let recovered = TypedLocation::from_location(opaque);

        assert_eq!(recovered.value_type(), ValueType::String);
        assert_eq!(recovered.slot_index(), 12345);
        assert_eq!(recovered.generation(), 0x1BC);
    }

    #[test]
    fn test_roundtrip_with_type() {
        for vtype in [
            ValueType::String,
            ValueType::Hash,
            ValueType::List,
            ValueType::Set,
        ] {
            let loc = TypedLocation::with_type(vtype, 12345, 0x1BC);
            let opaque = loc.to_location();
            let recovered = TypedLocation::from_location(opaque);

            assert_eq!(recovered.value_type(), vtype);
            assert_eq!(recovered.slot_index(), 12345);
            assert_eq!(recovered.generation(), 0x1BC);
        }
    }

    #[test]
    fn test_max_values() {
        let loc = TypedLocation::with_type(ValueType::Set, u32::MAX, MAX_GENERATION);
        let opaque = loc.to_location();
        let recovered = TypedLocation::from_location(opaque);

        assert_eq!(recovered.value_type(), ValueType::Set);
        assert_eq!(recovered.slot_index(), u32::MAX);
        assert_eq!(recovered.generation(), MAX_GENERATION);
    }

    #[test]
    fn test_zero_values() {
        let loc = TypedLocation::new(0, 0);
        let opaque = loc.to_location();
        let recovered = TypedLocation::from_location(opaque);

        assert_eq!(recovered.value_type(), ValueType::String);
        assert_eq!(recovered.slot_index(), 0);
        assert_eq!(recovered.generation(), 0);
    }

    #[test]
    fn test_type_from_location() {
        for vtype in [
            ValueType::String,
            ValueType::Hash,
            ValueType::List,
            ValueType::Set,
        ] {
            let loc = TypedLocation::with_type(vtype, 123, 456 & MAX_GENERATION);
            let opaque = loc.to_location();
            assert_eq!(TypedLocation::type_from_location(opaque), vtype);
        }
    }

    #[test]
    fn test_fits_in_44_bits() {
        let loc = TypedLocation::with_type(ValueType::Set, u32::MAX, MAX_GENERATION);
        let opaque = loc.to_location();
        assert!(opaque.as_raw() <= Location::MAX_RAW);
    }

    #[test]
    fn test_bit_layout() {
        // Verify bit layout: type at 41-43, generation at 32-40, slot_index at 0-31
        let loc = TypedLocation::with_type(ValueType::Set, u32::MAX, MAX_GENERATION);
        let raw = loc.to_location().as_raw();

        // Type bits at position 41-43 (Set = 3 = 0b011)
        assert_eq!((raw >> 41) & 0b111, 3);
        // Generation bits at position 32-40 (9 bits, MAX_GENERATION = 0x1FF)
        assert_eq!((raw >> 32) & 0x1FF, MAX_GENERATION as u64);
        // Slot bits at position 0-31
        assert_eq!(raw & 0xFFFF_FFFF, u32::MAX as u64);
    }

    #[test]
    fn test_legacy_slot_location_alias() {
        // Ensure SlotLocation works as an alias
        let loc = SlotLocation::new(100, 50);
        assert_eq!(loc.slot_index(), 100);
        assert_eq!(loc.generation(), 50);
        assert_eq!(loc.value_type(), ValueType::String);
    }

    #[test]
    fn test_generation_max_is_9_bits() {
        // MAX_GENERATION should be 511 (9 bits)
        assert_eq!(MAX_GENERATION, 0x1FF);
        assert_eq!(MAX_GENERATION, 511);
    }
}
