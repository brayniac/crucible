//! S3-FIFO eviction policy for HeapCache.
//!
//! The policy follows S3-FIFO (Yang et al., "FIFO queues are all you need for
//! cache eviction", SOSP 2023) and uses two FIFO queues:
//! - Small queue: admission filter, `small_percent` of the total capacity.
//!   New items enter here.
//! - Main queue: the rest of the capacity. Items read in the small queue
//!   move here.
//!
//! The small queue's oldest entry is processed when an eviction needs a
//! victim, and also when an insert finds the small queue at its target size:
//! - If frequency > threshold: move to the main queue, decay frequency
//! - Otherwise: unlink the item (or convert it to a ghost) and return its
//!   location for the caller to free
//!
//! So an item read no more than `demotion_threshold` times is evicted once
//! the small queue's target size of newer inserts follow it, whether or not
//! memory is short. The small queue is allocated at twice its target size, so
//! concurrent inserts can push past the target without failing.
//!
//! On eviction from the main queue:
//! - If frequency > 0: decay and reinsert at tail (CLOCK-like behavior)
//! - If frequency == 0: unlink the item (or convert it to a ghost) and return
//!   its location for the caller to free
//!
//! Decayed frequencies are capped at 3, the maximum of the paper's 2-bit
//! counter. The hashtable keeps counting reads past 3, and an overwrite
//! carries the count over to the new item.

use crate::fifo_queue::{FifoQueue, QueueEntry};
use cache_core::{Hashtable, Location};

/// Mask to compare entries while ignoring the frequency field.
/// item_info layout: [TAG:12][FREQ:8][LOCATION:44]
/// We want to match TAG and LOCATION, masking out FREQ (bits 44-51).
const COMPARE_MASK: u64 = !((0xFF_u64) << 44);

/// The location bits of an item_info.
const LOCATION_MASK: u64 = 0xFFF_FFFF_FFFF;

/// Decayed frequencies are capped at this value, as in the reference
/// S3-FIFO; the hashtable counts up to 127. An item at the cap that is not
/// read again is evicted on its `MAX_FREQUENCY + 1`th visit to the head of
/// the main queue.
const MAX_FREQUENCY: u8 = 3;

/// Attempts `record_insert` makes to queue a new entry.
const MAX_PUSH_ATTEMPTS: usize = 8;

/// Largest main-queue capacity; `FifoQueue` holds at most 2^30 entries.
const MAX_MAIN_CAPACITY: u64 = 1 << 30;

/// Largest small-queue target, half of `MAX_MAIN_CAPACITY` because the small
/// queue is allocated at twice its target.
const MAX_SMALL_TARGET: u64 = 1 << 29;

/// Holds the item a queue entry names while the policy decides on it.
///
/// An entry names its item by hashtable bucket and location, and a location
/// carries 9 bits of its slot's generation: once the slot has been freed and
/// reused 512 times, the location of an entry queued before then names the
/// slot's item again, which can be a newer item of the same key. So each entry
/// also keeps the slot's full generation, its stamp, and the policy acts on
/// an entry only while its holder confirms that the slot still holds the
/// item with that stamp and keeps the slot from being freed.
pub trait ItemHolder {
    /// Run `f` while holding the item at `location` if its slot still holds
    /// the item queued with `stamp`. `None`, without running `f`, if it does
    /// not: the entry is stale.
    fn with_held<R>(&self, location: u64, stamp: u32, f: impl FnOnce() -> R) -> Option<R>;
}

/// S3-FIFO eviction policy.
pub struct S3FifoPolicy {
    /// Small FIFO queue (admission filter), allocated at twice `small_target`.
    small: FifoQueue,
    /// Inserts trim the small queue to below this length before pushing.
    small_target: u32,
    /// Main FIFO queue (long-term storage).
    main: FifoQueue,
    /// Frequency threshold for promotion from small to main.
    demotion_threshold: u8,
}

impl S3FifoPolicy {
    /// Create a new S3-FIFO policy.
    ///
    /// # Arguments
    /// - `total_capacity`: Total number of items the cache can hold
    /// - `small_percent`: Percentage of capacity for small queue (1-50, typically 10)
    /// - `demotion_threshold`: Frequency threshold for promotion (typically 1)
    ///
    /// The main queue is capped at 2^30 entries and the small-queue target
    /// at 2^29. Items past the cap in the main queue are evicted.
    pub fn new(total_capacity: u64, small_percent: u8, demotion_threshold: u8) -> Self {
        let small_percent = small_percent.clamp(1, 50) as u64;
        let small_target = (total_capacity * small_percent / 100).clamp(1, MAX_SMALL_TARGET);
        let main_capacity = total_capacity
            .saturating_sub(small_target)
            .clamp(1, MAX_MAIN_CAPACITY);

        Self {
            small: FifoQueue::new(2 * small_target as u32),
            small_target: small_target as u32,
            main: FifoQueue::new(main_capacity as u32),
            demotion_threshold,
        }
    }

    /// Record an item insertion in the small queue.
    ///
    /// This should be called after a successful hashtable insert. If the
    /// small queue holds `small_target` or more entries, its oldest entries
    /// are processed as for an eviction, up to `MAX_PUSH_ATTEMPTS` of them,
    /// until it holds fewer. If the queue is then full, the same processing
    /// continues for up to `MAX_PUSH_ATTEMPTS` more entries; if the new entry
    /// still does not fit, the new item is unlinked, because an item in no
    /// queue would never be evicted. Returns the locations of every item
    /// unlinked, for the caller to free.
    ///
    /// # Arguments
    /// - `hashtable`: The hashtable for looking up/modifying items
    /// - `bucket_index`: The hashtable bucket where the item was inserted
    /// - `item_info`: The packed item info (tag, freq, location)
    /// - `stamp`: The item's slot's full generation, read before the item
    ///   was published (see [`ItemHolder`])
    /// - `create_ghosts`: Whether to create ghost entries for evicted items
    pub fn record_insert<H: Hashtable, S: ItemHolder>(
        &self,
        hashtable: &H,
        holder: &S,
        bucket_index: u64,
        item_info: u64,
        stamp: u32,
        create_ghosts: bool,
    ) -> Vec<Location> {
        let entry = QueueEntry::new(bucket_index, item_info, stamp);
        let mut freed = Vec::new();
        for _ in 0..MAX_PUSH_ATTEMPTS {
            if self.small.len() < self.small_target
                || !self.take_small_head(hashtable, holder, create_ghosts, &mut freed)
            {
                break;
            }
        }
        for _ in 0..MAX_PUSH_ATTEMPTS {
            if self.small.push(entry) {
                return freed;
            }
            self.take_small_head(hashtable, holder, create_ghosts, &mut freed);
        }
        // Other inserters filled each slot these steps freed.
        let location = item_info & LOCATION_MASK;
        if holder
            .with_held(location, stamp, || {
                Self::unlink(hashtable, bucket_index, location, create_ghosts)
            })
            .unwrap_or(false)
        {
            freed.push(Location::new(location));
        }
        freed
    }

    /// Evict items from the cache using S3-FIFO policy.
    ///
    /// Returns the locations of the items unlinked, for the caller to free;
    /// empty if no eviction was possible. Usually one; a promotion that
    /// cannot enter the main queue unlinks the promoted item too.
    ///
    /// # Arguments
    /// - `hashtable`: The hashtable for looking up/modifying items
    /// - `create_ghosts`: Whether to create ghost entries for evicted items
    pub fn evict<H: Hashtable, S: ItemHolder>(
        &self,
        hashtable: &H,
        holder: &S,
        create_ghosts: bool,
    ) -> Vec<Location> {
        let mut freed = Vec::new();
        // Small queue first: process entries in order until one item is
        // unlinked, bounded by the queue's length at the start, plus one.
        for _ in 0..=self.small.len() {
            if !self.take_small_head(hashtable, holder, create_ghosts, &mut freed)
                || !freed.is_empty()
            {
                break;
            }
        }
        if freed.is_empty() {
            self.evict_from_main(hashtable, holder, create_ghosts, &mut freed);
        }
        freed
    }

    /// Pop the small queue's oldest entry and apply S3-FIFO's small-queue
    /// decision to it, adding the locations of items unlinked to `freed`.
    /// Returns `false` if the queue was empty.
    fn take_small_head<H: Hashtable, S: ItemHolder>(
        &self,
        hashtable: &H,
        holder: &S,
        create_ghosts: bool,
        freed: &mut Vec<Location>,
    ) -> bool {
        let Some(entry) = self.small.pop() else {
            return false;
        };
        // A stale entry, whose slot has been freed since, is dropped.
        let location = entry.item_info & LOCATION_MASK;
        let Some(Some(promoted)) = holder.with_held(location, entry.stamp, || {
            self.decide_small(hashtable, entry, create_ghosts, freed)
        }) else {
            return true;
        };
        // The main queue was full. Room is made with the promoted item not
        // held: a scan of the main queue can take long, and a write that
        // frees the item's slot waits for every hold on it.
        self.evict_from_main(hashtable, holder, create_ghosts, freed);
        // Held again to push it or unlink it. If its slot has been freed
        // since, a write or eviction took it, and it is dropped. If its entry
        // was replaced or removed since and its slot is not yet freed, the
        // push queues a stale entry, dropped when popped, and the unlink
        // finds no entry.
        let location = promoted.item_info & LOCATION_MASK;
        let unlinked = holder.with_held(location, promoted.stamp, || {
            // Other threads' pushes to the main queue can take the free slot.
            // An item in no queue would never be evicted, so this one is
            // evicted then.
            !self.main.push(promoted)
                && Self::unlink(hashtable, promoted.bucket_index(), location, create_ghosts)
        });
        if unlinked == Some(true) {
            freed.push(Location::new(location));
        }
        true
    }

    /// S3-FIFO's small-queue decision for `entry`, popped from the small
    /// queue, whose item is held. Returns the entry to push to the main
    /// queue if the item is promoted and the main queue is full: the caller
    /// makes room, without holding the item, and pushes it.
    fn decide_small<H: Hashtable>(
        &self,
        hashtable: &H,
        entry: QueueEntry,
        create_ghosts: bool,
        freed: &mut Vec<Location>,
    ) -> Option<QueueEntry> {
        // The entry is stale if its item was overwritten, deleted or evicted
        // since it was queued; it is dropped.
        let Some(current_info) = hashtable.get_info_at_bucket(entry.bucket_index(), |info| {
            // Match tag and location (ignore frequency which may have changed)
            (info & COMPARE_MASK) == (entry.item_info & COMPARE_MASK)
        }) else {
            return None;
        };

        let current_freq = ((current_info >> 44) & 0xFF) as u8;
        let location = current_info & LOCATION_MASK;

        if current_freq > self.demotion_threshold {
            let decayed_freq = current_freq.min(MAX_FREQUENCY).saturating_sub(1);
            let new_info = (current_info & !((0xFF_u64) << 44)) | ((decayed_freq as u64) << 44);
            hashtable.set_frequency_at_bucket(entry.bucket_index(), location, decayed_freq);

            let promoted_entry = QueueEntry::new(entry.bucket_index(), new_info, entry.stamp);
            if self.main.push(promoted_entry) {
                return None;
            }
            // Main queue full: the caller makes room by evicting from it.
            return Some(promoted_entry);
        }

        // Evict this item, if it is still ours to evict
        if Self::unlink(hashtable, entry.bucket_index(), location, create_ghosts) {
            freed.push(Location::new(location));
        }
        None
    }

    /// Unlink an evicted item's entry. Returns `true` iff this call unlinked
    /// it; only then may the caller free the item. `false` means a concurrent
    /// overwrite, delete or eviction took the entry, and that thread frees
    /// the item.
    fn unlink<H: Hashtable>(
        hashtable: &H,
        bucket_index: u64,
        location: u64,
        create_ghosts: bool,
    ) -> bool {
        if create_ghosts {
            hashtable.convert_to_ghost_at_bucket(bucket_index, location)
        } else {
            hashtable.remove_at_bucket(bucket_index, location)
        }
    }

    /// Evict from the main queue: items with freq > 0 are decayed and
    /// reinserted (CLOCK-like); the first with freq == 0 is unlinked and its
    /// location added to `freed`.
    fn evict_from_main<H: Hashtable, S: ItemHolder>(
        &self,
        hashtable: &H,
        holder: &S,
        create_ghosts: bool,
        freed: &mut Vec<Location>,
    ) {
        // An entry not read again is evicted on its `MAX_FREQUENCY + 1`th
        // visit; this bound gives each entry present at the start that many
        // visits. Reads by other threads between visits raise frequencies
        // again, so the loop can end without unlinking anything.
        let passes = (MAX_FREQUENCY as usize + 1) * (self.main.len() as usize + 1);

        for _ in 0..passes {
            let Some(entry) = self.main.pop() else {
                return;
            };

            // A stale entry, whose slot has been freed since it was queued,
            // or whose item was overwritten, deleted or evicted, is dropped.
            let unlinked = holder
                .with_held(entry.item_info & LOCATION_MASK, entry.stamp, || {
                    self.decide_main(hashtable, entry, create_ghosts)
                })
                .flatten();
            if let Some(location) = unlinked {
                freed.push(location);
                return;
            }
        }
    }

    /// The main queue's decision for `entry`, popped from the main queue,
    /// whose item is held: decay and requeue it, or unlink it and return its
    /// location.
    fn decide_main<H: Hashtable>(
        &self,
        hashtable: &H,
        entry: QueueEntry,
        create_ghosts: bool,
    ) -> Option<Location> {
        let current_info = hashtable.get_info_at_bucket(entry.bucket_index(), |info| {
            (info & COMPARE_MASK) == (entry.item_info & COMPARE_MASK)
        })?;

        let current_freq = ((current_info >> 44) & 0xFF) as u8;
        let location = current_info & LOCATION_MASK;

        if current_freq > 0 {
            // Decay and reinsert at tail (second chance)
            let decayed_freq = current_freq.min(MAX_FREQUENCY).saturating_sub(1);
            hashtable.set_frequency_at_bucket(entry.bucket_index(), location, decayed_freq);

            let new_info = (current_info & !((0xFF_u64) << 44)) | ((decayed_freq as u64) << 44);
            if self
                .main
                .push(QueueEntry::new(entry.bucket_index(), new_info, entry.stamp))
            {
                return None;
            }
            // Queue full: evict this item instead.
        }

        // Evict this item, if it is still ours to evict
        Self::unlink(hashtable, entry.bucket_index(), location, create_ghosts)
            .then(|| Location::new(location))
    }

    /// Drop all queued entries, returning the policy to its initial state.
    ///
    /// Every popped entry stops being tracked, so call it only when the items
    /// the entries name are about to be freed: `HeapCache::flush` calls it
    /// before draining the hashtable, and `HeapCache::reset` with no operation
    /// in flight. Left in place after the items are freed, every entry would
    /// be stale, and eviction would drop them one at a time.
    pub fn reset(&self) {
        self.small.clear();
        self.main.clear();
    }

    /// Inserts trim the small queue to below this length.
    #[cfg(all(test, not(feature = "loom")))]
    pub fn small_target(&self) -> u32 {
        self.small_target
    }

    /// Get the number of items in the small queue.
    #[cfg(test)]
    pub fn small_queue_len(&self) -> u32 {
        self.small.len()
    }

    /// Get the number of items in the main queue.
    #[cfg(test)]
    pub fn main_queue_len(&self) -> u32 {
        self.main.len()
    }

    /// Get the total number of items tracked.
    #[cfg(all(test, not(feature = "loom")))]
    pub fn total_tracked(&self) -> u32 {
        self.small.len() + self.main.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Holds every item: these tests have no slots.
    #[cfg(not(feature = "loom"))]
    struct AnyItem;

    #[cfg(not(feature = "loom"))]
    impl ItemHolder for AnyItem {
        fn with_held<R>(&self, _: u64, _: u32, f: impl FnOnce() -> R) -> Option<R> {
            Some(f())
        }
    }

    #[test]
    fn test_policy_creation() {
        let policy = S3FifoPolicy::new(1000, 10, 1);

        assert_eq!(policy.small_queue_len(), 0);
        assert_eq!(policy.main_queue_len(), 0);
        assert_eq!(policy.demotion_threshold, 1);
    }

    #[test]
    #[cfg(not(feature = "loom"))]
    fn test_record_insert() {
        let policy = S3FifoPolicy::new(100, 10, 1);
        let hashtable = cache_core::MultiChoiceHashtable::new(4);

        // Record some insertions; the small queue has room, so none evicts.
        assert!(
            policy
                .record_insert(&hashtable, &AnyItem, 0, 0x1234_5678_9ABC_DEF0, 0, false)
                .is_empty()
        );
        assert!(
            policy
                .record_insert(&hashtable, &AnyItem, 1, 0xFEDC_BA98_7654_3210, 0, false)
                .is_empty()
        );

        assert_eq!(policy.small_queue_len(), 2);
        assert_eq!(policy.main_queue_len(), 0);
    }

    #[test]
    #[cfg(not(feature = "loom"))]
    fn record_insert_trims_small_queue_to_target() {
        let policy = S3FifoPolicy::new(100, 10, 1);
        let hashtable = cache_core::MultiChoiceHashtable::new(4);

        for i in 0..50 {
            policy.record_insert(&hashtable, &AnyItem, i, i, 0, false);
        }
        assert_eq!(policy.small_queue_len(), 10);
    }

    /// Holds every item, counting the holds in progress, and the most at
    /// once.
    #[cfg(not(feature = "loom"))]
    #[derive(Default)]
    struct CountingHolder {
        held: std::cell::Cell<u32>,
        most: std::cell::Cell<u32>,
    }

    #[cfg(not(feature = "loom"))]
    impl ItemHolder for CountingHolder {
        fn with_held<R>(&self, _: u64, _: u32, f: impl FnOnce() -> R) -> Option<R> {
            self.held.set(self.held.get() + 1);
            self.most.set(self.most.get().max(self.held.get()));
            let r = f();
            self.held.set(self.held.get() - 1);
            Some(r)
        }
    }

    /// Key `[i]` is at location `i`.
    #[cfg(not(feature = "loom"))]
    struct ByteKeys;

    #[cfg(not(feature = "loom"))]
    impl cache_core::KeyVerifier for ByteKeys {
        fn verify(&self, key: &[u8], location: Location, _: bool) -> bool {
            location.as_raw() == u64::from(key[0])
        }
    }

    /// A promotion that finds the main queue full makes room without holding
    /// the promoted item: a write that frees that item's slot waits for its
    /// holds, and the main queue's scan can be long.
    #[test]
    #[cfg(not(feature = "loom"))]
    fn a_promotion_into_a_full_main_queue_scans_it_without_holding_the_promoted_item() {
        // Small target 2, main queue of 2.
        let policy = S3FifoPolicy::new(4, 50, 0);
        let hashtable = cache_core::MultiChoiceHashtable::new(4);
        let entry = |key: u8| {
            hashtable
                .insert(&[key], Location::new(u64::from(key)), &ByteKeys)
                .expect("insert");
            let (bucket, info) = hashtable.lookup_for_tracking(&[key], &ByteKeys).unwrap();
            QueueEntry::new(bucket, info, 0)
        };
        let mut key = 1;
        while policy.main.push(entry(key)) {
            key += 1;
        }
        let promoted = key + 1;
        let small = entry(promoted);
        // Read, so that its frequency is over the threshold of 0.
        hashtable.lookup(&[promoted], &ByteKeys).unwrap();
        let (_, small_info) = hashtable
            .lookup_for_tracking(&[promoted], &ByteKeys)
            .unwrap();
        assert!(
            policy
                .small
                .push(QueueEntry::new(small.bucket_index(), small_info, 0))
        );

        let holder = CountingHolder::default();
        let freed = policy.evict(&hashtable, &holder, false);
        assert!(!freed.is_empty(), "the main queue's scan evicted nothing");
        assert!(
            !freed.contains(&Location::new(u64::from(promoted))),
            "the promoted item was evicted"
        );
        assert_eq!(
            holder.most.get(),
            1,
            "the scan ran holding the promoted item"
        );
        assert_eq!(policy.main_queue_len(), policy.main.capacity());
    }

    #[test]
    fn test_compare_mask() {
        // item_info layout: [TAG:12][FREQ:8][LOCATION:44]
        let info1 = (0xABC_u64 << 52) | (0x10_u64 << 44) | 0x123_4567_89AB_u64;
        let info2 = (0xABC_u64 << 52) | (0x20_u64 << 44) | 0x123_4567_89AB_u64;

        // Same tag and location, different frequency
        assert_ne!(info1, info2);
        assert_eq!(info1 & COMPARE_MASK, info2 & COMPARE_MASK);

        // Different location
        let info3 = (0xABC_u64 << 52) | (0x10_u64 << 44) | 0x123_4567_0000_u64;
        assert_ne!(info1 & COMPARE_MASK, info3 & COMPARE_MASK);
    }
}
