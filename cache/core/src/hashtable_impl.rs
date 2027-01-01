//! Lock-free multi-choice hashtable implementation.
//!
//! This hashtable supports:
//! - Configurable N-choice hashing (1-8 choices) for tunable load factors
//! - ASFC (Adaptive Software Frequency Counter) for frequency tracking
//! - Ghost entries for preserving frequency after eviction
//! - Storage-agnostic location handling
//! - SIMD-accelerated bucket scanning on supported platforms

use crate::error::{CacheError, CacheResult};
use crate::hashtable::{Displaced, Hashtable, KeyVerifier, Verdict};
#[cfg(all(not(feature = "loom"), any(not(miri), test)))]
use crate::hugepage::HugepageAllocation;
#[cfg(not(any(feature = "loom", miri)))]
use crate::hugepage::allocate_on_node;
use crate::hugepage::{AllocatedPageSize, HugepageSize};
use crate::location::Location;
use crate::sync::{AtomicU64, Ordering, fence, spin_loop};
use ahash::RandomState;
use std::ptr::NonNull;

/// Maximum number of bucket choices supported.
pub const MAX_CHOICES: u8 = 8;

/// Step for the frequency generator: the golden-ratio odd constant, as
/// `TtlBuckets` uses for eviction.
const FREQ_RNG_STEP: u64 = 0x9E37_79B9_7F4A_7C15;

/// Default seed for the frequency generator.
///
/// Fixed rather than drawn from entropy, so a measurement is reproducible
/// without asking for it. ASFC increments probabilistically above frequency
/// 16, and an entropy-seeded generator makes the whole cache's miss ratio
/// move between runs of one build on one workload -- measured on cache-rs,
/// which has the same construction, at 0.0021 even after its eviction draw
/// was seeded.
pub const DEFAULT_FREQ_SEED: u64 = 0x2545_F491_4F6C_DD1D;

/// Backing memory for a [`MultiChoiceHashtable`]'s bucket array.
///
/// Uses a boxed slice when neither hugepages nor a NUMA node is requested, and
/// under `loom` (where `AtomicU64` is non-POD) or `miri` (where
/// `MAP_HUGETLB`/`mbind` are unavailable). Otherwise allocates through
/// [`crate::hugepage::allocate_on_node`].
///
/// `ptr` and `len` describe the bucket array in either case, so an access does
/// not branch on the kind of allocation. `ptr` is a raw pointer to the
/// allocation, not into this struct, so moving the table does not invalidate
/// it.
struct BucketStorage {
    ptr: NonNull<Hashbucket>,
    len: usize,
    owner: BucketOwner,
}

/// What frees a [`BucketStorage`]'s memory.
enum BucketOwner {
    /// `ptr` and `len` came from a leaked `Box<[Hashbucket]>`, which
    /// `BucketStorage::drop` takes back.
    Boxed,
    /// Unmapped when this is dropped.
    #[cfg(all(not(feature = "loom"), any(not(miri), test)))]
    Hugepage(HugepageAllocation),
}

// SAFETY: `BucketStorage` owns the memory `ptr` refers to and gives out only
// shared references to it, and `Hashbucket` is `Send` and `Sync` (asserted
// below).
unsafe impl Send for BucketStorage {}
unsafe impl Sync for BucketStorage {}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Hashbucket>();
};

#[cfg(not(feature = "loom"))]
const _: () = {
    assert!(!std::mem::needs_drop::<Hashbucket>());
    assert!(4096_usize.is_multiple_of(std::mem::align_of::<Hashbucket>()));
};

impl BucketStorage {
    fn boxed(num_buckets: usize) -> Self {
        let buckets = (0..num_buckets)
            .map(|_| Hashbucket::new())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Self {
            ptr: NonNull::from(Box::leak(buckets)).cast(),
            len: num_buckets,
            owner: BucketOwner::Boxed,
        }
    }

    #[cfg(all(not(feature = "loom"), any(not(miri), test)))]
    fn from_hugepage(alloc: HugepageAllocation, num_buckets: usize) -> Self {
        let byte_len = num_buckets
            .checked_mul(std::mem::size_of::<Hashbucket>())
            .expect("hashtable byte size overflow");
        assert!(
            byte_len <= isize::MAX as usize,
            "hashtable byte size ({byte_len}) exceeds isize::MAX"
        );
        assert!(
            alloc.allocated_size() >= byte_len,
            "backing allocation ({}) smaller than required ({byte_len})",
            alloc.allocated_size()
        );
        assert!(
            alloc.as_ptr().cast::<Hashbucket>().is_aligned(),
            "backing allocation is not {}-byte aligned",
            std::mem::align_of::<Hashbucket>()
        );
        Self {
            ptr: NonNull::new(alloc.as_ptr().cast()).expect("mmap returned null"),
            len: num_buckets,
            owner: BucketOwner::Hugepage(alloc),
        }
    }

    fn allocate(
        num_buckets: usize,
        byte_len: usize,
        hugepage_size: HugepageSize,
        numa_node: Option<u32>,
    ) -> Result<Self, std::io::Error> {
        if hugepage_size == HugepageSize::None && numa_node.is_none() {
            return Ok(Self::boxed(num_buckets));
        }

        #[cfg(any(feature = "loom", miri))]
        {
            let _ = (byte_len, hugepage_size, numa_node);
            Ok(Self::boxed(num_buckets))
        }

        #[cfg(not(any(feature = "loom", miri)))]
        {
            let alloc = allocate_on_node(byte_len, hugepage_size, numa_node)?;
            Ok(Self::from_hugepage(alloc, num_buckets))
        }
    }

    /// The bucket at `index`. Panics if `index` is out of range.
    ///
    /// This refers to one bucket only. Going through [`Self::as_slice`] would
    /// make Miri check a reference to the whole table on every access.
    #[inline]
    fn bucket(&self, index: usize) -> &Hashbucket {
        assert!(index < self.len, "bucket index out of range");
        // SAFETY: `index` is in range, and `as_slice` states why every bucket
        // in range is valid, initialized and never borrowed mutably.
        unsafe { self.ptr.add(index).as_ref() }
    }

    #[inline]
    fn as_slice(&self) -> &[Hashbucket] {
        // SAFETY:
        // - `ptr` is non-null, aligned for `Hashbucket`, and valid for `len`
        //   buckets (at most `isize::MAX` bytes) until `self` is dropped: it
        //   comes from a boxed slice of that length, or from an allocation
        //   that `from_hugepage` checked for size and alignment.
        // - Every bucket is initialized. `boxed` writes each one. Anonymous
        //   `mmap` memory is zeroed, and under `not(feature = "loom")`
        //   `Hashbucket` is `#[repr(C, align(64))]` over
        //   `[std::sync::atomic::AtomicU64; 8]`, for which all-zero bits are 8
        //   empty slots.
        // - No `&mut` to the buckets exists before `drop`; slots change only
        //   through `AtomicU64`.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }

    fn allocated_page_size(&self) -> Option<AllocatedPageSize> {
        match &self.owner {
            BucketOwner::Boxed => None,
            #[cfg(all(not(feature = "loom"), any(not(miri), test)))]
            BucketOwner::Hugepage(alloc) => Some(alloc.page_size()),
        }
    }
}

impl Drop for BucketStorage {
    fn drop(&mut self) {
        if matches!(self.owner, BucketOwner::Boxed) {
            let buckets = std::ptr::slice_from_raw_parts_mut(self.ptr.as_ptr(), self.len);
            // SAFETY: `boxed` leaked a `Box<[Hashbucket]>` with this pointer
            // and length, and this is the only place that takes it back.
            drop(unsafe { Box::from_raw(buckets) });
        }
    }
}

impl std::ops::Deref for BucketStorage {
    type Target = [Hashbucket];

    #[inline]
    fn deref(&self) -> &[Hashbucket] {
        self.as_slice()
    }
}

/// Lock-free hashtable for caches.
///
/// Each entry stores:
/// - 12-bit tag (hash suffix for fast filtering)
/// - 8-bit frequency counter (ASFC algorithm)
/// - 44-bit location (opaque, meaning defined by storage backend)
pub struct MultiChoiceHashtable {
    hash_builder: Box<RandomState>,
    buckets: BucketStorage,
    num_buckets: usize,
    mask: u64,
    numa_node: Option<u32>,
    /// Number of bucket choices (1-8). More choices let the table run at a
    /// higher load before inserts land on full buckets, but each lookup
    /// probes one more cache line. See [`Self::with_choices`] for measured
    /// rates; 2 (the default) suits a table sized for at most 60% load.
    num_choices: u8,
    /// Generator for ASFC's probabilistic increment.
    ///
    /// SplitMix64 off an atomic counter, matching `TtlBuckets::next_random`:
    /// lock-free, deterministic given the seed and the call order, and
    /// cheaper than `rand::rng()` -- which is a thread-local ChaCha12 with
    /// reseed accounting, and which this replaced.
    freq_rng: AtomicU64,
}

impl MultiChoiceHashtable {
    fn default_hash_builder() -> RandomState {
        // Use fixed seeds in tests for deterministic behavior
        #[cfg(test)]
        {
            RandomState::with_seeds(
                0xbb8c484891ec6c86,
                0x0522a25ae9c769f9,
                0xeed2797b9571bc75,
                0x4feb29c1fbbd59d0,
            )
        }
        #[cfg(not(test))]
        {
            RandomState::new()
        }
    }

    fn build_table(
        power: u8,
        num_choices: u8,
        hash_builder: RandomState,
        hugepage_size: HugepageSize,
        numa_node: Option<u32>,
    ) -> Result<Self, std::io::Error> {
        assert!(power >= 4, "power must be at least 4");
        assert!(
            (1..=MAX_CHOICES).contains(&num_choices),
            "num_choices must be 1-{}",
            MAX_CHOICES
        );

        let num_buckets = 1_usize.checked_shl(u32::from(power)).ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("hashtable power ({power}) overflows usize"),
            )
        })?;
        let byte_len = num_buckets
            .checked_mul(std::mem::size_of::<Hashbucket>())
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "hashtable byte size overflow",
                )
            })?;
        if byte_len > isize::MAX as usize {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "hashtable byte size exceeds isize::MAX",
            ));
        }
        let mask = (num_buckets as u64) - 1;
        let buckets = BucketStorage::allocate(num_buckets, byte_len, hugepage_size, numa_node)?;

        Ok(Self {
            hash_builder: Box::new(hash_builder),
            buckets,
            num_buckets,
            mask,
            numa_node,
            num_choices,
            freq_rng: AtomicU64::new(DEFAULT_FREQ_SEED),
        })
    }

    /// Create a new hashtable with two-choice hashing (default).
    ///
    /// # Parameters
    /// - `power`: Number of buckets = 2^power (minimum 4)
    pub fn new(power: u8) -> Self {
        Self::with_choices(power, 2)
    }

    /// Create a new hashtable with configurable N-choice hashing.
    ///
    /// # Parameters
    /// - `power`: Number of buckets = 2^power (minimum 4)
    /// - `num_choices`: Number of bucket choices (1-8)
    ///
    /// An insert whose candidate buckets are all full evicts the least-read
    /// entry in them, so a live item is lost. How often that happens was
    /// measured in `docs/journal/2026-12-21-incremental-open-addressing.md`,
    /// both while filling an empty table and under steady replacement
    /// (removals and inserts at a constant live count, as in a running
    /// cache); replacement is the figure to size by:
    ///   - 1: 8.1% of inserts at 0.60 load replacing; filling, the first
    ///     insert to find its bucket full comes at 0.12-0.13 load
    ///     (2^20 buckets)
    ///   - 2 (the default): 0.0003-0.0008% at 0.60 load replacing, ~1% at
    ///     0.75, ~3.8% at 0.80; filling, none below ~0.70
    ///   - 3: none at 0.60 load replacing, 0.002-0.003% at 0.75,
    ///     0.12-0.13% at 0.80; each lookup probes one more cache line
    ///   - 4: none at 0.75 load replacing, 0.0006-0.0009% at 0.80
    ///   - 5-8: not measured; one more probed cache line per choice
    pub fn with_choices(power: u8, num_choices: u8) -> Self {
        Self::build_table(
            power,
            num_choices,
            Self::default_hash_builder(),
            HugepageSize::None,
            None,
        )
        .expect("hashtable power out of range for boxed allocation")
    }

    /// Create a new hashtable with configurable N-choice hashing and hugepage
    /// or NUMA-bound bucket storage.
    ///
    /// When `hugepage_size` is not [`HugepageSize::None`] or `numa_node` is
    /// `Some`, allocates the bucket array via [`crate::hugepage::allocate_on_node`].
    /// When neither is requested (and under `loom` or `miri`), uses a standard
    /// heap-allocated boxed slice.
    ///
    /// Requested hugepages that are unavailable fall back to regular pages
    /// (with a logged warning) rather than failing; call
    /// [`Self::allocated_page_size`] to see what was allocated.
    ///
    /// # Panics
    ///
    /// Panics if `power < 4` or `num_choices` is not in `1..=MAX_CHOICES`.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if `mmap` or NUMA binding fails, if `numa_node` is
    /// 64 or more, or if `power` or the bucket array byte length overflows
    /// `usize` / `isize::MAX`.
    pub fn with_allocation(
        power: u8,
        num_choices: u8,
        hugepage_size: HugepageSize,
        numa_node: Option<u32>,
    ) -> Result<Self, std::io::Error> {
        Self::build_table(
            power,
            num_choices,
            Self::default_hash_builder(),
            hugepage_size,
            numa_node,
        )
    }

    /// Create a hashtable with fixed hash seeds and hugepage or NUMA-bound
    /// bucket storage.
    ///
    /// Combines [`Self::with_seeds`] and [`Self::with_allocation`].
    ///
    /// Requested hugepages that are unavailable fall back to regular pages
    /// (with a logged warning) rather than failing; call
    /// [`Self::allocated_page_size`] to see what was allocated.
    ///
    /// # Panics
    ///
    /// Panics if `power < 4` or `num_choices` is not in `1..=MAX_CHOICES`.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if `mmap` or NUMA binding fails, if `numa_node` is
    /// 64 or more, or if `power` or the bucket array byte length overflows
    /// `usize` / `isize::MAX`.
    pub fn with_seeds_and_allocation(
        power: u8,
        num_choices: u8,
        seeds: [u64; 4],
        hugepage_size: HugepageSize,
        numa_node: Option<u32>,
    ) -> Result<Self, std::io::Error> {
        Self::build_table(
            power,
            num_choices,
            RandomState::with_seeds(seeds[0], seeds[1], seeds[2], seeds[3]),
            hugepage_size,
            numa_node,
        )
    }

    /// Page size of the `mmap` backing, or `None` if backed by a boxed slice.
    pub fn allocated_page_size(&self) -> Option<AllocatedPageSize> {
        self.buckets.allocated_page_size()
    }

    /// NUMA node requested when allocating this hashtable, if any.
    pub fn numa_node(&self) -> Option<u32> {
        self.numa_node
    }

    /// Next draw for ASFC's probabilistic increment.
    ///
    /// SplitMix64 over an atomically stepped counter, as
    /// `TtlBuckets::next_random` does for eviction: lock-free, and
    /// deterministic given the seed and the order of calls.
    #[inline]
    fn next_freq_random(&self) -> u64 {
        let mut z = self.freq_rng.fetch_add(FREQ_RNG_STEP, Ordering::Relaxed);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Seed the frequency generator.
    ///
    /// Defaults to `DEFAULT_FREQ_SEED`. Set it to draw a different but
    /// still reproducible stream -- several seeds sample the distribution
    /// where one seed only pins a single arbitrary point of it.
    pub fn set_freq_seed(&self, seed: u64) {
        self.freq_rng.store(seed, Ordering::Relaxed);
    }

    /// Create a hashtable whose key placement is reproducible across processes.
    ///
    /// [`Self::new`] and [`Self::with_choices`] seed from the OS, so bucket
    /// occupancy — and therefore which keys collide, which ghosts survive a
    /// bucket's slot pressure, and what gets evicted — differs run to run. That
    /// variance is the noise floor any measured eviction-policy difference has
    /// to clear, so it must be controllable rather than merely present. A
    /// benchmark pins the seed to make one run repeatable, then varies it
    /// deliberately to measure the floor.
    ///
    /// Not the default: a fixed seed in production would make key placement
    /// predictable from outside, which is a collision-attack surface.
    pub fn with_seeds(power: u8, num_choices: u8, seeds: [u64; 4]) -> Self {
        Self::with_seeds_and_allocation(power, num_choices, seeds, HugepageSize::None, None)
            .expect("hashtable power out of range for boxed allocation")
    }

    /// Get the number of bucket choices.
    #[inline]
    pub fn num_choices(&self) -> u8 {
        self.num_choices
    }

    /// Get the number of buckets.
    #[inline]
    pub fn num_buckets(&self) -> usize {
        self.num_buckets
    }

    /// Get a reference to a bucket by index.
    #[inline]
    fn bucket(&self, index: usize) -> &Hashbucket {
        debug_assert!(index < self.num_buckets);
        self.buckets.bucket(index)
    }

    /// Prefetch a bucket into cache.
    ///
    /// Call this before accessing a bucket to hide memory latency.
    #[inline]
    fn prefetch_bucket(&self, index: usize) {
        debug_assert!(index < self.num_buckets);
        let bucket_ptr = std::ptr::from_ref(self.buckets.bucket(index)).cast::<i8>();

        #[cfg(all(target_arch = "x86_64", target_feature = "sse"))]
        unsafe {
            std::arch::x86_64::_mm_prefetch::<{ std::arch::x86_64::_MM_HINT_T0 }>(bucket_ptr);
        }

        // `not(miri)`: Miri cannot execute inline asm, and a prefetch is a
        // pure hint, so skipping it changes nothing observable.
        #[cfg(all(target_arch = "aarch64", not(miri)))]
        unsafe {
            // PRFM PLDL1KEEP - prefetch for load, L1 cache, keep in cache
            std::arch::asm!(
                "prfm pldl1keep, [{ptr}]",
                ptr = in(reg) bucket_ptr,
                options(nostack, preserves_flags)
            );
        }

        // `miri` lands here too: both prefetch arms are compiled out under it.
        #[cfg(any(
            miri,
            not(any(
                all(target_arch = "x86_64", target_feature = "sse"),
                target_arch = "aarch64"
            ))
        ))]
        let _ = bucket_ptr;
    }

    /// Compute hash for a key.
    #[inline]
    fn hash_key(&self, key: &[u8]) -> u64 {
        self.hash_builder.hash_one(key)
    }

    /// Compute bucket indices for N-choice hashing.
    ///
    /// Returns an array of up to 8 bucket indices. Use `num_choices()` to know
    /// how many are valid. Each index is derived from a different mixing of
    /// the hash bits to ensure good distribution.
    #[inline]
    fn bucket_indices(&self, hash: u64) -> [usize; MAX_CHOICES as usize] {
        let mask = self.mask;
        [
            // Primary: low bits
            (hash & mask) as usize,
            // Secondary: high bits XOR'd with low
            ((hash ^ (hash >> 32)) & mask) as usize,
            // Tertiary: middle bits mixed
            (((hash >> 16) ^ (hash << 16)) & mask) as usize,
            // Quaternary: different mixing
            (((hash >> 48) ^ (hash >> 8) ^ hash) & mask) as usize,
            // 5th: rotate and mix
            ((hash.rotate_left(17) ^ hash) & mask) as usize,
            // 6th: another rotation
            ((hash.rotate_left(31) ^ (hash >> 16)) & mask) as usize,
            // 7th: multiply-shift style
            ((hash.wrapping_mul(0x9E3779B97F4A7C15) >> 32) & mask) as usize,
            // 8th: different multiplier
            ((hash.wrapping_mul(0x517CC1B727220A95) >> 32) & mask) as usize,
        ]
    }

    /// Extract tag from hash.
    ///
    /// # Tag 0 is reserved
    ///
    /// A slot holds `pack(tag, freq, location)` and **every scan in this file
    /// treats `packed == 0` as an empty slot**. An entry with tag 0, freq 0 and
    /// location 0 packs to exactly zero, so it is stored and then read back as
    /// empty -- the key becomes permanently unfindable while `insert` reports
    /// success.
    ///
    /// Location 0 is not exotic: it is the first item in a fresh pool for every
    /// backend -- `ItemLocation::new(layout, 0, 0, 0, 0)` and slab's
    /// (class 0, slab 0, slot 0) are both raw 0 -- and freq starts at 0. So the
    /// whole condition reduces to `tag == 0`, which is 1 in 4096 keys.
    ///
    /// Folding tag 0 onto 1 makes `packed` non-zero for any real entry, since
    /// the tag occupies the top bits. The cost is that tag 1 is twice as likely
    /// as any other, and a tag collision only costs one `verify` call.
    #[inline]
    fn tag_from_hash(hash: u64) -> u16 {
        let tag = ((hash >> 32) & 0xFFF) as u16;
        if tag == 0 { 1 } else { tag }
    }

    /// Count occupied (non-empty, non-ghost) slots in a bucket.
    #[inline]
    fn count_occupied(&self, bucket_index: usize) -> usize {
        let bucket = self.bucket(bucket_index);
        let mut count = 0;
        for slot in &bucket.items {
            let packed = slot.load(Ordering::Relaxed);
            if packed != 0 && !Hashbucket::is_ghost(packed) {
                count += 1;
            }
        }
        count
    }

    /// Find slots with matching tags using SIMD (AVX2).
    ///
    /// Returns a bitmask where bit N is set if items[N] has a matching tag
    /// and is not empty/ghost. Scans all 8 slots using 2 × 256-bit loads.
    #[cfg(all(
        target_arch = "x86_64",
        target_feature = "avx2",
        not(feature = "loom"),
        not(miri)
    ))]
    #[inline]
    fn find_tag_matches_simd(bucket: &Hashbucket, tag_shifted: u64) -> u8 {
        use std::arch::x86_64::*;

        // SAFETY: bucket is 64-byte aligned with 8 × 8-byte items
        // We load all 8 slots with 2 × 256-bit loads
        unsafe {
            let items_ptr = bucket.items.as_ptr() as *const u8;

            // Load items[0..4] (32 bytes)
            let slots_0_3 = _mm256_load_si256(items_ptr as *const __m256i);
            // Load items[4..8] (32 bytes)
            let slots_4_7 = _mm256_load_si256(items_ptr.add(32) as *const __m256i);

            // Tag mask and broadcast tag
            let tag_mask_val = 0xFFF0_0000_0000_0000_u64 as i64;
            let tag_shifted_i64 = tag_shifted as i64;

            let tag_mask = _mm256_set1_epi64x(tag_mask_val);
            let tag_vec = _mm256_set1_epi64x(tag_shifted_i64);

            // Ghost mask (44 bits all set = ghost location)
            let ghost_mask_val = 0x0000_0FFF_FFFF_FFFF_u64 as i64;
            let ghost_vec = _mm256_set1_epi64x(ghost_mask_val);
            let zero = _mm256_setzero_si256();
            let all_ones = _mm256_set1_epi64x(-1);

            // Process slots 0-3
            let tags_0_3 = _mm256_and_si256(slots_0_3, tag_mask);
            let tag_match_0_3 = _mm256_cmpeq_epi64(tags_0_3, tag_vec);
            let nonzero_0_3 = _mm256_xor_si256(_mm256_cmpeq_epi64(slots_0_3, zero), all_ones);
            let locs_0_3 = _mm256_and_si256(slots_0_3, _mm256_set1_epi64x(ghost_mask_val));
            let nonghost_0_3 = _mm256_xor_si256(_mm256_cmpeq_epi64(locs_0_3, ghost_vec), all_ones);
            let valid_0_3 =
                _mm256_and_si256(tag_match_0_3, _mm256_and_si256(nonzero_0_3, nonghost_0_3));

            // Process slots 4-7
            let tags_4_7 = _mm256_and_si256(slots_4_7, tag_mask);
            let tag_match_4_7 = _mm256_cmpeq_epi64(tags_4_7, tag_vec);
            let nonzero_4_7 = _mm256_xor_si256(_mm256_cmpeq_epi64(slots_4_7, zero), all_ones);
            let locs_4_7 = _mm256_and_si256(slots_4_7, _mm256_set1_epi64x(ghost_mask_val));
            let nonghost_4_7 = _mm256_xor_si256(_mm256_cmpeq_epi64(locs_4_7, ghost_vec), all_ones);
            let valid_4_7 =
                _mm256_and_si256(tag_match_4_7, _mm256_and_si256(nonzero_4_7, nonghost_4_7));

            // Convert to bitmasks
            let mask_0_3 = _mm256_movemask_pd(_mm256_castsi256_pd(valid_0_3)) as u8;
            let mask_4_7 = _mm256_movemask_pd(_mm256_castsi256_pd(valid_4_7)) as u8;

            // Combine: bits 0-3 from first load, bits 4-7 from second load
            mask_0_3 | (mask_4_7 << 4)
        }
    }

    /// Find slots with matching tags using NEON (ARM64).
    ///
    /// Returns a bitmask where bit N is set if items[N] has a matching tag
    /// and is not empty/ghost. Scans all 8 slots using 4 × 128-bit loads.
    ///
    /// Compatible with Apple Silicon and AWS Graviton (ARMv8+).
    #[cfg(all(target_arch = "aarch64", not(feature = "loom"), not(miri)))]
    #[inline]
    fn find_tag_matches_simd(bucket: &Hashbucket, tag_shifted: u64) -> u8 {
        use std::arch::aarch64::*;

        const TAG_MASK: u64 = 0xFFF0_0000_0000_0000;
        const GHOST_LOCATION: u64 = 0x0000_0FFF_FFFF_FFFF;

        // SAFETY: Bucket is 64-byte aligned, items start at offset 0.
        unsafe {
            let items_ptr = bucket.items.as_ptr() as *const u64;

            // Load all 8 slots using aligned LD1 instructions
            let slots_0_1: uint64x2_t;
            let slots_2_3: uint64x2_t;
            let slots_4_5: uint64x2_t;
            let slots_6_7: uint64x2_t;

            std::arch::asm!(
                "ld1 {{{v0:v}.2d}}, [{p0}]",
                "ld1 {{{v1:v}.2d}}, [{p1}]",
                "ld1 {{{v2:v}.2d}}, [{p2}]",
                "ld1 {{{v3:v}.2d}}, [{p3}]",
                p0 = in(reg) items_ptr,
                p1 = in(reg) items_ptr.add(2),
                p2 = in(reg) items_ptr.add(4),
                p3 = in(reg) items_ptr.add(6),
                v0 = out(vreg) slots_0_1,
                v1 = out(vreg) slots_2_3,
                v2 = out(vreg) slots_4_5,
                v3 = out(vreg) slots_6_7,
                options(nostack, preserves_flags),
            );

            let tag_mask_vec = vdupq_n_u64(TAG_MASK);
            let tag_vec = vdupq_n_u64(tag_shifted);
            let ghost_vec = vdupq_n_u64(GHOST_LOCATION);
            let zero_vec = vdupq_n_u64(0);

            // Process slots 0-1
            let tags_0_1 = vandq_u64(slots_0_1, tag_mask_vec);
            let tag_match_0_1 = vceqq_u64(tags_0_1, tag_vec);
            let nonzero_0_1 = vmvnq_u32(vreinterpretq_u32_u64(vceqq_u64(slots_0_1, zero_vec)));
            let locs_0_1 = vandq_u64(slots_0_1, vdupq_n_u64(GHOST_LOCATION));
            let nonghost_0_1 = vmvnq_u32(vreinterpretq_u32_u64(vceqq_u64(locs_0_1, ghost_vec)));
            let valid_0_1 = vandq_u32(
                vreinterpretq_u32_u64(tag_match_0_1),
                vandq_u32(nonzero_0_1, nonghost_0_1),
            );

            // Process slots 2-3
            let tags_2_3 = vandq_u64(slots_2_3, tag_mask_vec);
            let tag_match_2_3 = vceqq_u64(tags_2_3, tag_vec);
            let nonzero_2_3 = vmvnq_u32(vreinterpretq_u32_u64(vceqq_u64(slots_2_3, zero_vec)));
            let locs_2_3 = vandq_u64(slots_2_3, vdupq_n_u64(GHOST_LOCATION));
            let nonghost_2_3 = vmvnq_u32(vreinterpretq_u32_u64(vceqq_u64(locs_2_3, ghost_vec)));
            let valid_2_3 = vandq_u32(
                vreinterpretq_u32_u64(tag_match_2_3),
                vandq_u32(nonzero_2_3, nonghost_2_3),
            );

            // Process slots 4-5
            let tags_4_5 = vandq_u64(slots_4_5, tag_mask_vec);
            let tag_match_4_5 = vceqq_u64(tags_4_5, tag_vec);
            let nonzero_4_5 = vmvnq_u32(vreinterpretq_u32_u64(vceqq_u64(slots_4_5, zero_vec)));
            let locs_4_5 = vandq_u64(slots_4_5, vdupq_n_u64(GHOST_LOCATION));
            let nonghost_4_5 = vmvnq_u32(vreinterpretq_u32_u64(vceqq_u64(locs_4_5, ghost_vec)));
            let valid_4_5 = vandq_u32(
                vreinterpretq_u32_u64(tag_match_4_5),
                vandq_u32(nonzero_4_5, nonghost_4_5),
            );

            // Process slots 6-7
            let tags_6_7 = vandq_u64(slots_6_7, tag_mask_vec);
            let tag_match_6_7 = vceqq_u64(tags_6_7, tag_vec);
            let nonzero_6_7 = vmvnq_u32(vreinterpretq_u32_u64(vceqq_u64(slots_6_7, zero_vec)));
            let locs_6_7 = vandq_u64(slots_6_7, vdupq_n_u64(GHOST_LOCATION));
            let nonghost_6_7 = vmvnq_u32(vreinterpretq_u32_u64(vceqq_u64(locs_6_7, ghost_vec)));
            let valid_6_7 = vandq_u32(
                vreinterpretq_u32_u64(tag_match_6_7),
                vandq_u32(nonzero_6_7, nonghost_6_7),
            );

            // Branchless bitmask extraction using arithmetic.
            // Each valid result has all bits set (0xFFFFFFFF) or zero in each 32-bit lane.
            // We extract the sign bit (bit 31) from each 32-bit lane and pack them.
            let v0_1 = vreinterpretq_u64_u32(valid_0_1);
            let v2_3 = vreinterpretq_u64_u32(valid_2_3);
            let v4_5 = vreinterpretq_u64_u32(valid_4_5);
            let v6_7 = vreinterpretq_u64_u32(valid_6_7);

            // Shift right by 63 to get 0 or 1, then extract and combine
            // Using arithmetic: (x >> 63) gives 0 or 1
            let r0 = (vgetq_lane_u64(v0_1, 0) >> 63) as u8;
            let r1 = ((vgetq_lane_u64(v0_1, 1) >> 63) << 1) as u8;
            let r2 = ((vgetq_lane_u64(v2_3, 0) >> 63) << 2) as u8;
            let r3 = ((vgetq_lane_u64(v2_3, 1) >> 63) << 3) as u8;
            let r4 = ((vgetq_lane_u64(v4_5, 0) >> 63) << 4) as u8;
            let r5 = ((vgetq_lane_u64(v4_5, 1) >> 63) << 5) as u8;
            let r6 = ((vgetq_lane_u64(v6_7, 0) >> 63) << 6) as u8;
            let r7 = ((vgetq_lane_u64(v6_7, 1) >> 63) << 7) as u8;

            r0 | r1 | r2 | r3 | r4 | r5 | r6 | r7
        }
    }

    /// Scalar fallback for finding tag matches.
    ///
    /// Returns a bitmask where bit N is set if items[N] has a matching tag
    /// and is not empty/ghost. Scans all 8 slots.
    // `miri` selects this arm: Miri cannot execute the inline asm the SIMD
    // arms use. The mask computed here is the same, so what Miri checks is the
    // surrounding protocol rather than the vectorised load itself.
    #[cfg(any(
        feature = "loom",
        miri,
        not(any(
            all(target_arch = "x86_64", target_feature = "avx2"),
            target_arch = "aarch64"
        ))
    ))]
    #[inline]
    fn find_tag_matches_simd(bucket: &Hashbucket, tag_shifted: u64) -> u8 {
        const TAG_MASK: u64 = 0xFFF0_0000_0000_0000;
        const GHOST_LOCATION: u64 = 0x0000_0FFF_FFFF_FFFF;

        let mut result = 0u8;

        for (slot_index, slot) in bucket.items.iter().enumerate() {
            let packed = slot.load(Ordering::Relaxed);

            if packed != 0
                && (packed & GHOST_LOCATION) != GHOST_LOCATION
                && (packed & TAG_MASK) == tag_shifted
            {
                result |= 1 << slot_index;
            }
        }

        result
    }

    /// Verify the entry a slot currently publishes, distinguishing a real
    /// key mismatch from a comparison that raced a publish.
    ///
    /// # Why a bare `verify` is not enough
    ///
    /// [`KeyVerifier::verify`] answers a `bool` by reading item bytes at the
    /// location it is handed. That answer conflates two very different
    /// outcomes: "this slot holds some other key", which is authoritative,
    /// and "the location I was handed stopped being this entry's while I was
    /// looking", which says nothing about the key.
    ///
    /// The second outcome is reachable on every publish.
    /// `TieredCache::cas` swaps the slot to the new location *first* and
    /// delete-marks the superseded item *second*, so a reader that loaded the
    /// slot word before the swap and verifies after the delete-mark compares
    /// against a delete-marked item and gets `false` — for a key that is live
    /// in that very slot the whole time. Treating that as a mismatch ends the
    /// scan in a false absent: `contains` reports a live key missing, and
    /// `increment` turns that into `KeyNotFound`.
    ///
    /// # The invariant this rests on
    ///
    /// Re-read the slot word after a `false`. If the published location is
    /// unchanged, nothing moved under us and the mismatch is authoritative.
    /// If it moved, the comparison was against a stale location: retry
    /// against what the slot publishes now, converging on the entry's current
    /// location.
    ///
    /// Comparing only location and tag bits leaves an A→B→A hole: a slot can
    /// move away and come back to the same location when a segment is
    /// recycled and the same key lands at the same offset. So an unchanged
    /// slot is not trusted on its own. Every writer moves or clears the slot
    /// *before* it delete-marks what it superseded, so "the slot still
    /// publishes this location, and the item there is our key with a
    /// tombstone" is never a settled state — it means a publish is in
    /// flight. That is the one case an unchanged slot is not authoritative,
    /// and re-probing with `allow_deleted` is what distinguishes it from the
    /// genuine "some other key lives here".
    ///
    /// # Progress
    ///
    /// The retry is unbounded on purpose. It only advances when another
    /// thread has *completed* a publish to this slot, so the loop is
    /// lock-free by the usual argument rather than a spin: bounding it and
    /// answering `None` on exhaustion would reintroduce exactly the false
    /// absent this exists to prevent, and would be indistinguishable from
    /// the authoritative answer at every call site. The tombstone case is
    /// bounded instead, because there a stable slot means the key really is
    /// deleted and `None` is the right answer.
    ///
    /// Convergence is within one slot. An entry that relocates into a
    /// different slot, or into a bucket this scan already passed, is still
    /// missed; publishes are in-place slot compare_exchanges, so that does
    /// not arise from the publish path this guards.
    ///
    /// Returns the (possibly refreshed) slot word and location on a match.
    /// Returns `Err(location)` if the verifier answered
    /// [`Verdict::Unknown`], after calling [`KeyVerifier::unresolved`]; the
    /// caller stops before changing any entry.
    #[inline]
    fn verify_slot(
        &self,
        bucket: &Hashbucket,
        slot_index: usize,
        key: &[u8],
        verifier: &impl KeyVerifier,
        allow_deleted: bool,
        mut packed: u64,
    ) -> Result<Option<(u64, Location)>, Location> {
        const TAG_MASK: u64 = 0xFFF0_0000_0000_0000;
        const GHOST_LOCATION: u64 = 0x0000_0FFF_FFFF_FFFF;
        // Bound only the in-flight-publish case: a slot that keeps publishing
        // a tombstone of our key resolves within a publish, and if it never
        // moves the key is genuinely deleted.
        const MAX_TOMBSTONE_POLLS: u32 = 8;

        // Every caller has already matched the slot's tag against the key's
        // before calling, so the tag we must stay within is the one the
        // starting word carries.
        let tag_shifted = packed & TAG_MASK;
        let mut tombstone_polls = 0u32;

        loop {
            let location = Hashbucket::location(packed);
            verifier.prefetch(location);

            match verifier.check(key, location, allow_deleted) {
                Verdict::Match => return Ok(Some((packed, location))),
                Verdict::Mismatch => {}
                Verdict::Unknown => {
                    verifier.unresolved(location);
                    return Err(location);
                }
            }

            // Is this our key wearing a tombstone, rather than a different
            // key? Only asked on the mismatch path, which is rare.
            let tombstoned_self = !allow_deleted
                && match verifier.check(key, location, true) {
                    Verdict::Match => true,
                    Verdict::Mismatch => false,
                    Verdict::Unknown => {
                        verifier.unresolved(location);
                        return Err(location);
                    }
                };

            // Order the item reads above *before* the slot re-read below. A
            // load-acquire orders what follows it, not what precedes it, so
            // on a weakly-ordered target (aarch64 is supported) the header
            // and key loads could otherwise be satisfied after this load and
            // observe a delete-mark the re-read did not account for.
            fence(Ordering::Acquire);
            let current = bucket.items[slot_index].load(Ordering::Acquire);

            if Hashbucket::location(current) == location && (current & TAG_MASK) == tag_shifted {
                if !tombstoned_self {
                    // The slot still publishes what we compared against, so
                    // the mismatch is this slot's real answer.
                    return Ok(None);
                }
                // A publish is in flight, or the key is deleted. Give the
                // publisher a bounded window to land its slot swap.
                tombstone_polls += 1;
                if tombstone_polls >= MAX_TOMBSTONE_POLLS {
                    return Ok(None);
                }
                spin_loop();
                continue;
            }

            // The slot moved under us. Anything that is no longer a live
            // entry for our tag cannot be our key.
            if current == 0
                || (current & GHOST_LOCATION) == GHOST_LOCATION
                || (current & TAG_MASK) != tag_shifted
            {
                return Ok(None);
            }

            // The slot moved, so the budget above was not spent on a stable
            // slot after all. Reset it: it bounds one publish landing, not a
            // key's whole relocation history, and letting it accumulate
            // across generations answers `None` for a live, visibly-moving
            // key -- the false absent this function exists to prevent.
            tombstone_polls = 0;
            packed = current;
        }
    }

    /// Search a bucket for an item, updating frequency on hit.
    #[inline]
    fn search_bucket_for_get(
        &self,
        bucket_index: usize,
        tag: u16,
        key: &[u8],
        verifier: &impl KeyVerifier,
    ) -> Result<Option<(Location, u8)>, Location> {
        let bucket = self.bucket(bucket_index);

        const TAG_MASK: u64 = 0xFFF0_0000_0000_0000;
        const GHOST_LOCATION: u64 = 0x0000_0FFF_FFFF_FFFF;
        let tag_shifted = (tag as u64) << 52;

        // Use SIMD to find slots with matching tags (filters out empty/ghost)
        let mut mask = Self::find_tag_matches_simd(bucket, tag_shifted);

        // Iterate only over slots with matching tags
        while mask != 0 {
            let slot_index = mask.trailing_zeros() as usize;
            mask &= mask - 1; // Clear lowest set bit

            // Single Acquire load for synchronization
            // (SIMD already did Relaxed loads to find matches)
            let packed = bucket.items[slot_index].load(Ordering::Acquire);

            // Re-verify after Acquire (state may have changed)
            if packed == 0 || (packed & GHOST_LOCATION) == GHOST_LOCATION {
                continue;
            }
            if (packed & TAG_MASK) != tag_shifted {
                continue;
            }

            // Verify against what the slot publishes, retrying if a publish
            // moves it under us (see `verify_slot`).
            if let Some((packed, location)) =
                self.verify_slot(bucket, slot_index, key, verifier, false, packed)?
            {
                // An ADD's entry that may yet be withdrawn; see
                // `Hashbucket::UNSETTLED`.
                if Hashbucket::is_unsettled(packed) {
                    continue;
                }
                // Update frequency (best effort)
                let freq = Hashbucket::freq(packed);
                if freq < 127
                    && let Some(new_packed) =
                        Hashbucket::try_update_freq(packed, freq, self.next_freq_random())
                {
                    let _ = bucket.items[slot_index].compare_exchange(
                        packed,
                        new_packed,
                        Ordering::Release,
                        Ordering::Relaxed,
                    );
                }

                return Ok(Some((location, freq)));
            }
        }

        Ok(None)
    }

    /// Search a bucket for existence (no frequency update).
    fn search_bucket_exists(
        &self,
        bucket_index: usize,
        tag: u16,
        key: &[u8],
        verifier: &impl KeyVerifier,
    ) -> Result<Option<Location>, Location> {
        let bucket = self.bucket(bucket_index);

        const TAG_MASK: u64 = 0xFFF0_0000_0000_0000;
        const GHOST_LOCATION: u64 = 0x0000_0FFF_FFFF_FFFF;
        let tag_shifted = (tag as u64) << 52;

        // Use SIMD to find slots with matching tags (filters out empty/ghost)
        let mut mask = Self::find_tag_matches_simd(bucket, tag_shifted);

        // Iterate only over slots with matching tags
        while mask != 0 {
            let slot_index = mask.trailing_zeros() as usize;
            mask &= mask - 1;

            // Single Acquire load for synchronization
            let packed = bucket.items[slot_index].load(Ordering::Acquire);

            // Re-verify after Acquire (state may have changed)
            if packed == 0 || (packed & GHOST_LOCATION) == GHOST_LOCATION {
                continue;
            }
            if (packed & TAG_MASK) != tag_shifted {
                continue;
            }

            if let Some((packed, location)) =
                self.verify_slot(bucket, slot_index, key, verifier, false, packed)?
                && !Hashbucket::is_unsettled(packed)
            {
                return Ok(Some(location));
            }
        }

        Ok(None)
    }

    /// Search a bucket for S3-FIFO tracking (returns packed item_info, no frequency update).
    fn search_bucket_for_tracking(
        &self,
        bucket_index: usize,
        tag: u16,
        key: &[u8],
        verifier: &impl KeyVerifier,
    ) -> Result<Option<u64>, Location> {
        let bucket = self.bucket(bucket_index);

        const TAG_MASK: u64 = 0xFFF0_0000_0000_0000;
        const GHOST_LOCATION: u64 = 0x0000_0FFF_FFFF_FFFF;
        let tag_shifted = (tag as u64) << 52;

        // Use SIMD to find slots with matching tags (filters out empty/ghost)
        let mut mask = Self::find_tag_matches_simd(bucket, tag_shifted);

        // Iterate only over slots with matching tags
        while mask != 0 {
            let slot_index = mask.trailing_zeros() as usize;
            mask &= mask - 1;

            // Single Acquire load for synchronization
            let packed = bucket.items[slot_index].load(Ordering::Acquire);

            // Re-verify after Acquire (state may have changed)
            if packed == 0 || (packed & GHOST_LOCATION) == GHOST_LOCATION {
                continue;
            }
            if (packed & TAG_MASK) != tag_shifted {
                continue;
            }

            if let Some((packed, _location)) =
                self.verify_slot(bucket, slot_index, key, verifier, false, packed)?
                && !Hashbucket::is_unsettled(packed)
            {
                return Ok(Some(packed));
            }
        }

        Ok(None)
    }

    /// Search for a ghost entry's frequency.
    fn search_bucket_for_ghost(&self, bucket_index: usize, tag: u16) -> Option<u8> {
        let bucket = self.bucket(bucket_index);

        for slot in &bucket.items {
            // Speculative Relaxed load to check tag
            let speculative = slot.load(Ordering::Relaxed);

            if Hashbucket::is_ghost(speculative) && Hashbucket::tag(speculative) == tag {
                // Tag matches - do Acquire load to synchronize
                let packed = slot.load(Ordering::Acquire);

                // Re-check after Acquire load (slot may have changed)
                if Hashbucket::is_ghost(packed) && Hashbucket::tag(packed) == tag {
                    return Some(Hashbucket::freq(packed));
                }
            }
        }

        None
    }

    /// Increment frequency of ghost entries with matching tag in a bucket.
    ///
    /// Called on lookup miss so ghosts accumulate frequency from read traffic.
    /// Uses tag-only matching since ghost data is gone (12-bit tag gives
    /// ~1/4096 false positive rate, acceptable for best-effort frequency).
    fn increment_ghost_freq_in_bucket(&self, bucket_index: usize, tag: u16) {
        let bucket = self.bucket(bucket_index);

        for slot in &bucket.items {
            let packed = slot.load(Ordering::Acquire);

            if packed != 0 && Hashbucket::is_ghost(packed) && Hashbucket::tag(packed) == tag {
                let freq = Hashbucket::freq(packed);
                if freq < 127
                    && let Some(new_packed) =
                        Hashbucket::try_update_freq(packed, freq, self.next_freq_random())
                {
                    let _ = slot.compare_exchange(
                        packed,
                        new_packed,
                        Ordering::Release,
                        Ordering::Relaxed,
                    );
                }
            }
        }
    }

    /// Search for frequency of a specific item.
    fn search_bucket_for_freq(
        &self,
        bucket_index: usize,
        tag: u16,
        key: &[u8],
        verifier: &impl KeyVerifier,
    ) -> Result<Option<u8>, Location> {
        let bucket = self.bucket(bucket_index);

        for slot_index in 0..Hashbucket::NUM_ITEM_SLOTS {
            let slot = &bucket.items[slot_index];

            // Speculative Relaxed load to check tag
            let speculative = slot.load(Ordering::Relaxed);

            if speculative == 0 || Hashbucket::is_ghost(speculative) {
                continue;
            }

            if Hashbucket::tag(speculative) == tag {
                // Tag matches - do Acquire load to synchronize
                let packed = slot.load(Ordering::Acquire);

                // Re-check after Acquire load (slot may have changed)
                if packed == 0 || Hashbucket::is_ghost(packed) {
                    continue;
                }

                if Hashbucket::tag(packed) != tag {
                    continue;
                }

                // Same stale-location guard as the other read paths (see
                // `verify_slot`). This backs `get_frequency`, whose callers
                // are the eviction and demotion fate decisions in the TTL and
                // FIFO layers; a false absent there scores a hot item as
                // freq 0 and discards it. (`cas` asks a different function,
                // `get_item_frequency`, which is location-scoped and does not
                // come through here.)
                if let Some((packed, _location)) =
                    self.verify_slot(bucket, slot_index, key, verifier, false, packed)?
                    && !Hashbucket::is_unsettled(packed)
                {
                    return Ok(Some(Hashbucket::freq(packed)));
                }
            }
        }

        Ok(None)
    }

    /// Search for frequency by exact location.
    fn search_bucket_for_item_freq(
        &self,
        bucket_index: usize,
        tag: u16,
        location: Location,
    ) -> Option<u8> {
        let bucket = self.bucket(bucket_index);

        for slot in &bucket.items {
            // Speculative Relaxed load to check tag
            let speculative = slot.load(Ordering::Relaxed);

            if speculative == 0 || Hashbucket::is_ghost(speculative) {
                continue;
            }

            if Hashbucket::tag(speculative) == tag {
                // Tag matches - do Acquire load to synchronize
                let packed = slot.load(Ordering::Acquire);

                // Re-check after Acquire load (slot may have changed)
                if packed == 0 || Hashbucket::is_ghost(packed) {
                    continue;
                }

                if Hashbucket::tag(packed) == tag && Hashbucket::location(packed) == location {
                    return Some(Hashbucket::freq(packed));
                }
            }
        }

        None
    }

    /// `insert`'s pass 1 in one bucket: replace a live entry of the key
    /// here with `new_packed`, keeping its frequency. Returns the replaced
    /// entry's location with the guard `pin` returned.
    ///
    /// A key has at most one live entry across all of its choice buckets, so
    /// `insert` must run this pass over EVERY choice bucket before any bucket
    /// is allowed to claim a slot. Claiming first is what produced duplicate
    /// entries: a freed slot in the first-choice bucket was taken while the
    /// key's entry sat in the second-choice bucket, and the caller was told it
    /// had made a fresh entry so the superseded item was never delete-marked.
    ///
    /// `placed` says that the write has already placed its entry and
    /// withdrawn it. An entry whose check answers `Unknown` is then recorded
    /// in `unresolved` and skipped; otherwise it stops the pass with
    /// [`PassOne::Unresolved`].
    /// `allow_deleted` is passed to
    /// the key check: a SET replaces an entry whose item is marked deleted,
    /// a REPLACE does not.
    #[allow(clippy::too_many_arguments)]
    fn try_replace_existing_in_bucket<G>(
        &self,
        bucket_index: usize,
        tag: u16,
        key: &[u8],
        new_packed: u64,
        verifier: &impl KeyVerifier,
        pin: &mut impl FnMut(Location) -> G,
        allow_deleted: bool,
        placed: bool,
        unresolved: &mut Option<Location>,
    ) -> PassOne<G> {
        let bucket = self.bucket(bucket_index);

        for (slot_index, slot) in bucket.items.iter().enumerate() {
            // Speculative Relaxed load to check tag.
            if Hashbucket::tag(slot.load(Ordering::Relaxed)) != tag {
                continue;
            }

            // Re-read and re-evaluate THIS slot until it either stops being
            // our key's or we win it. A lost CAS means somebody else changed
            // this slot, not that our key is elsewhere: advancing to the next
            // slot on a lost CAS is what let two writers both conclude "not
            // here" and publish two live entries.
            //
            // Deliberately unbounded, unlike `verify_slot`'s tombstone poll.
            // There is no safe action on giving up: the only thing left to do
            // is claim another slot, which is precisely the duplicate this
            // pass exists to prevent. Every iteration is preceded by another
            // thread's successful write to this slot, so the system makes
            // progress even when this thread does not.
            loop {
                let packed = slot.load(Ordering::Acquire);

                if packed == 0 || Hashbucket::tag(packed) != tag || Hashbucket::is_ghost(packed) {
                    break;
                }

                // `verify_slot` separates "this slot holds another key" from
                // "the location I read has already been recycled underneath
                // me" — a bare `verify` cannot tell those apart, and reading a
                // relocation as a mismatch is what makes this pass miss a live
                // entry and fall through to claiming a second slot.
                let (packed, location) = match self.verify_slot(
                    bucket,
                    slot_index,
                    key,
                    verifier,
                    allow_deleted,
                    packed,
                ) {
                    Ok(Some(found)) => found,
                    Ok(None) => break,
                    Err(location) if !placed => return PassOne::Unresolved(location),
                    Err(location) => {
                        *unresolved = Some(location);
                        break;
                    }
                };
                let guard = pin(location);

                let new_with_freq = Hashbucket::with_freq(new_packed, Hashbucket::freq(packed));
                if slot
                    .compare_exchange(packed, new_with_freq, Ordering::Release, Ordering::Relaxed)
                    .is_ok()
                {
                    return PassOne::Replaced { location, guard };
                }
                spin_loop();
            }
        }

        PassOne::None
    }

    /// `insert`'s pass 2: take over a ghost left by this key's own eviction,
    /// inheriting its frequency.
    ///
    /// Split from the claim passes for the same reason as
    /// [`Self::try_replace_existing_in_bucket`]: a ghost for this key in the
    /// first-choice bucket must not be taken while a LIVE entry for it still
    /// exists in another bucket.
    fn try_replace_matching_ghost_in_bucket(
        &self,
        bucket_index: usize,
        tag: u16,
        new_packed: u64,
    ) -> bool {
        let bucket = self.bucket(bucket_index);

        for slot in &bucket.items {
            let speculative = slot.load(Ordering::Relaxed);
            if Hashbucket::tag(speculative) != tag || !Hashbucket::is_ghost(speculative) {
                continue;
            }

            let packed = slot.load(Ordering::Acquire);

            if Hashbucket::tag(packed) != tag || !Hashbucket::is_ghost(packed) {
                continue;
            }

            let new_with_freq = Hashbucket::with_freq(new_packed, Hashbucket::freq(packed));
            if slot
                .compare_exchange(packed, new_with_freq, Ordering::Release, Ordering::Relaxed)
                .is_ok()
            {
                return true;
            }
            // Losing this race is harmless: pass 1 already established that the
            // key has no live entry, so no duplicate can result from moving on.
        }

        false
    }

    /// `insert`'s pass 3: claim an empty slot.
    fn try_claim_empty_in_bucket(&self, bucket_index: usize, new_packed: u64) -> bool {
        let bucket = self.bucket(bucket_index);

        for slot in &bucket.items {
            // Relaxed is sufficient here - the CAS verifies the expected value.
            if slot.load(Ordering::Relaxed) != 0 {
                continue;
            }

            if slot
                .compare_exchange(0, new_packed, Ordering::Release, Ordering::Relaxed)
                .is_ok()
            {
                return true;
            }
            // Somebody else took this slot; a slot never returns to empty
            // while we look at it, so move on rather than retrying here.
        }

        false
    }

    /// `insert`'s pass 4: evict any ghost to make room.
    fn try_evict_any_ghost_in_bucket(&self, bucket_index: usize, new_packed: u64) -> bool {
        let bucket = self.bucket(bucket_index);

        for slot in &bucket.items {
            if !Hashbucket::is_ghost(slot.load(Ordering::Relaxed)) {
                continue;
            }

            let packed = slot.load(Ordering::Acquire);
            if !Hashbucket::is_ghost(packed) {
                continue;
            }
            if slot
                .compare_exchange(packed, new_packed, Ordering::Release, Ordering::Relaxed)
                .is_ok()
            {
                return true;
            }
        }

        false
    }

    /// `insert`'s pass 5: evict an entry to make room.
    ///
    /// Picks the live entry with the lowest frequency among `buckets`, ties
    /// broken by a rotating start position drawn from the frequency
    /// generator, and replaces it with `new_packed` in one compare-exchange,
    /// so no other insert can take the slot in between.
    ///
    /// With `own_key` set (ADD), a chosen entry with the key's tag is
    /// checked first, and if it holds the key nothing is evicted: a
    /// concurrent write published it after the ADD found the key absent.
    /// Without it (SET), such an entry is replaced like any other, which is
    /// the outcome of two SETs of one key in either order.
    fn try_evict_lowest<G>(
        &self,
        buckets: &[usize],
        new_packed: u64,
        pin: &mut impl FnMut(Location) -> Option<G>,
        own_key: Option<&[u8]>,
        verifier: &impl KeyVerifier,
    ) -> Eviction<G> {
        let slots_per_bucket = Hashbucket::NUM_ITEM_SLOTS;
        let total = buckets.len() * slots_per_bucket;
        let start = (self.next_freq_random() % total as u64) as usize;

        // Positions whose entry `pin` could not hold.
        const { assert!(MAX_CHOICES as usize * Hashbucket::NUM_ITEM_SLOTS <= u64::BITS as usize) };
        let mut skipped = 0u64;
        let (bucket_index, slot_index, packed, location, guard) = loop {
            let mut best: Option<(usize, u64)> = None;
            for step in 0..total {
                let position = (start + step) % total;
                if skipped & (1 << position) != 0 {
                    continue;
                }
                let bucket_index = buckets[position / slots_per_bucket];
                let packed = self.bucket(bucket_index).items[position % slots_per_bucket]
                    .load(Ordering::Acquire);
                if packed == 0 || Hashbucket::is_ghost(packed) {
                    return Eviction::Retry;
                }
                if best.is_none_or(|(_, b)| Hashbucket::freq(packed) < Hashbucket::freq(b)) {
                    best = Some((position, packed));
                }
            }
            let Some((position, packed)) = best else {
                return Eviction::Retry;
            };
            let bucket_index = buckets[position / slots_per_bucket];
            let slot_index = position % slots_per_bucket;

            if let Some(key) = own_key
                && Hashbucket::tag(packed) == Hashbucket::tag(new_packed)
            {
                let bucket = self.bucket(bucket_index);
                match self.verify_slot(bucket, slot_index, key, verifier, false, packed) {
                    Ok(Some(_)) => return Eviction::Own(CacheError::KeyExists),
                    Ok(None) => {}
                    Err(location) => return Eviction::Own(CacheError::KeyUnresolved(location)),
                }
            }

            let location = Hashbucket::location(packed);
            // A slot whose storage cannot be held may be reused for an item
            // whose entry is about to name the same location; evicting it now
            // would leave that item without one. Take the next lowest.
            match pin(location) {
                Some(guard) => break (bucket_index, slot_index, packed, location, guard),
                None => skipped |= 1 << position,
            }
        };
        match self.bucket(bucket_index).items[slot_index].compare_exchange(
            packed,
            new_packed,
            Ordering::AcqRel,
            Ordering::Relaxed,
        ) {
            Ok(_) => {
                // Not under loom: the aging exchanges change only frequency
                // bits, as a reader's bump does, and every exchange that can
                // lose to one retries (the `*_survives_a_concurrent_frequency_bump`
                // models). With them, the pass-5 models did not finish in ten
                // minutes.
                #[cfg(not(feature = "loom"))]
                self.age_entries(buckets, (bucket_index, slot_index));
                Eviction::Evicted {
                    location,
                    guard,
                    slot: (bucket_index, slot_index),
                }
            }
            Err(_) => Eviction::Retry,
        }
    }

    /// After pass 5 evicted the entry at `evicted`, lowers by one the
    /// frequency of every other live entry in `buckets`.
    ///
    /// Without it an entry keeps the frequency it reached however long ago,
    /// and a set of keys that was read often and is read no longer holds its
    /// slots against every new key. Each eviction ages the entries that
    /// outranked the one evicted, so an entry that is not read loses one
    /// unit per eviction in its buckets until it is the lowest.
    ///
    /// Best effort: an entry that changed since it was loaded is skipped,
    /// as a reader's frequency bump is.
    #[cfg(not(feature = "loom"))]
    fn age_entries(&self, buckets: &[usize], evicted: (usize, usize)) {
        for &bucket_index in buckets {
            let bucket = self.bucket(bucket_index);
            for (slot_index, slot) in bucket.items.iter().enumerate() {
                if (bucket_index, slot_index) == evicted {
                    continue;
                }
                let packed = slot.load(Ordering::Acquire);
                if packed == 0 || Hashbucket::is_ghost(packed) {
                    continue;
                }
                let freq = Hashbucket::freq(packed);
                if freq == 0 {
                    continue;
                }
                let _ = slot.compare_exchange(
                    packed,
                    Hashbucket::with_freq(packed, freq - 1),
                    Ordering::Release,
                    Ordering::Relaxed,
                );
            }
        }
    }

    /// After an ADD published its entry for `key` at `location`: if a
    /// racing write of the key has published an entry since the ADD found
    /// the key absent, withdraw the ADD's.
    ///
    /// The `SeqCst` fence between the publish and the scan pairs with the
    /// one every SET, REPLACE and CAS runs after publishing (a relocation
    /// runs none; see [`Self::settle_insert`]): of two writers that each
    /// publish, at least one sees the other's entry. The ADD withdraws on
    /// seeing any other entry, wherever it is: of two ADDs, one can see
    /// nothing and return `Ok`, so the other must yield.
    ///
    /// Two ADDs can each see the other and both withdraw, and an ADD can
    /// withdraw on seeing a SET's entry that the SET withdraws because the
    /// ADD's is higher (see [`Self::settle_insert`]). So after withdrawing,
    /// the ADD fences again and checks that an entry for the key is left;
    /// of two writers that each removed their own entry, at least one sees
    /// that none is. Here that is [`Settle::Again`]: the ADD runs again. A
    /// SET never removes another entry in favour of the ADD's, so no SET's
    /// result rests on the ADD's entry staying.
    ///
    /// `published` is the bucket and slot the ADD published in. If no slot
    /// holds `location`, another write replaced the ADD's entry in place (a
    /// REPLACE, a CAS, a SET's pass 1) or unlinked it (a SET whose entry is
    /// higher, a DELETE, an eviction), and that write retires the item. The
    /// ADD then created the key, and returns `Ok`, unless the scan saw an
    /// entry for the key outside its slot: then another write had published
    /// the key too, and the ADD reports `KeyExists` ([`Settle::Taken`]).
    /// One exception remains: a write that replaced the ADD's entry in
    /// place and then unlinked another ADD's lower entry, which had already
    /// returned `Ok`, before this scan leaves both ADDs `Ok`.
    ///
    /// The ADD published its entry unsettled ([`Hashbucket::UNSETTLED`]),
    /// and clears the mark when it keeps it ([`Self::settle_at`]). Until
    /// then reads pass over the entry, so no command acts on an entry that
    /// is then withdrawn (CRUCIBLE-217): a DEL, an EXPIRE or a write into a
    /// heap collection meets the key as it was before the ADD, the entry of
    /// a SET that came first or none, and a GET does not return a value
    /// that is then withdrawn. Writes see it: a SET, REPLACE or CAS that
    /// meets it replaces it in place with a settled entry, and the ADD then
    /// finds its entry gone. If the ADD's thread stops between its publish
    /// and its settle, the key reads as absent, or as the SET's, until it
    /// runs again; a write to the key, or an eviction, still replaces or
    /// removes the entry.
    fn settle_add(
        &self,
        key: &[u8],
        tag: u16,
        choices: &[usize],
        published: (usize, usize),
        location: Location,
        verifier: &impl KeyVerifier,
    ) -> Settle {
        loop {
            fence(Ordering::SeqCst);
            let mut own = None;
            let mut other = false;
            for &bucket_index in choices {
                let bucket = self.bucket(bucket_index);
                for slot_index in 0..Hashbucket::NUM_ITEM_SLOTS {
                    let packed = bucket.items[slot_index].load(Ordering::Acquire);
                    if packed == 0 || Hashbucket::is_ghost(packed) || Hashbucket::tag(packed) != tag
                    {
                        continue;
                    }
                    if Hashbucket::location(packed) == location {
                        own = Some((bucket_index, slot_index));
                        continue;
                    }
                    // An `Unknown` entry is left alone: `verify_slot` has
                    // reported it through `KeyVerifier::unresolved`.
                    // An entry in the ADD's own slot replaced it in place.
                    if (bucket_index, slot_index) != published
                        && let Ok(Some(_)) =
                            self.verify_slot(bucket, slot_index, key, verifier, false, packed)
                    {
                        other = true;
                    }
                }
            }
            let Some((bucket_index, slot_index)) = own else {
                // Another thread replaced or unlinked the entry and retires
                // the item.
                return if other { Settle::Taken } else { Settle::Kept };
            };
            if !other {
                // Reads see the entry from here on. If another write
                // replaced or unlinked it since the scan, that write came
                // after the ADD, which is kept all the same.
                self.settle_at(bucket_index, slot_index, location);
                return Settle::Kept;
            }
            if verifier.holds_other_key(key, location) {
                // Another key's entry; see `settle_insert`.
                return Settle::Taken;
            }
            if self.withdraw_at(bucket_index, slot_index, location) {
                break;
            }
            // Replaced or unlinked between the scan and the withdrawal: scan
            // again to tell which.
        }
        fence(Ordering::SeqCst);
        if self.key_is_live(key, tag, choices, verifier) {
            Settle::Withdrawn
        } else {
            Settle::Again
        }
    }

    /// After a write put its entry for `key` at `location` into a slot (a
    /// SET's or REPLACE's publish, or a replacement of an entry in place),
    /// remove the duplicates a racing write of the key can have published,
    /// and add the entries this unlinked to `displaced`.
    ///
    /// Positions are ordered by bucket index, then slot, over the choice
    /// buckets. The scan, after a `SeqCst` fence, finds the slot holding
    /// `location` and the other entries for the key:
    ///
    /// - No slot holds `location`, or the item there is another key's:
    ///   another write unlinked the entry (a write whose own entry is
    ///   higher, a DELETE, an eviction) or replaced it in place and settles
    ///   in turn. That write retires the item. Done. A relocation also
    ///   replaces the entry in place but does not settle, so a duplicate
    ///   only this scan saw is left.
    /// - An entry for the key is higher: withdraw this one, and return
    ///   `false`. The caller still owns the item and runs the write again,
    ///   replacing an entry in place or publishing a new one if none is
    ///   left.
    /// - This entry is the highest: unlink every lower one. Done.
    ///
    /// So a write never removes another entry in favour of one that is not
    /// its own, and removes its own only to place it again; an entry it
    /// leaves can only be removed by a DELETE, an eviction, a higher write
    /// that keeps its own, or a replacement in place. The ADD, which can
    /// withdraw an entry without placing another (see [`Self::settle_add`]),
    /// withdraws only its own, which no write here relies on.
    ///
    /// Of two writes that each put an entry in a slot, the fences make at
    /// least one scan see the other's, and each case above then removes
    /// one of the two. An entry whose check answers `Unknown` is left in
    /// place and reported through [`Displaced::set_unresolved`].
    #[allow(clippy::too_many_arguments)]
    fn settle_insert<G>(
        &self,
        key: &[u8],
        tag: u16,
        choices: &[usize],
        location: Location,
        verifier: &impl KeyVerifier,
        pin: &mut impl FnMut(Location) -> G,
        displaced: &mut Displaced<G>,
    ) -> bool {
        loop {
            fence(Ordering::SeqCst);
            // Usually no slot but this write's own has the key's tag. The
            // loop has no branch on a slot's contents, and `Relaxed` is
            // enough after the fence because no item is read.
            let mut others = 0u32;
            for &bucket_index in choices {
                for slot in &self.bucket(bucket_index).items {
                    let packed = slot.load(Ordering::Relaxed);
                    others += (Hashbucket::tag(packed) == tag
                        && Hashbucket::location(packed) != location)
                        as u32;
                }
            }
            if others == 0 {
                return true;
            }

            let (buckets, count) = Self::ascending(choices);
            let mut own = None;
            let mut higher = false;
            let mut lower: smallvec::SmallVec<[(usize, usize, u64); 2]> = smallvec::SmallVec::new();
            for &bucket_index in &buckets[..count] {
                let bucket = self.bucket(bucket_index);
                for slot_index in 0..Hashbucket::NUM_ITEM_SLOTS {
                    let packed = bucket.items[slot_index].load(Ordering::Acquire);
                    if packed == 0 || Hashbucket::is_ghost(packed) || Hashbucket::tag(packed) != tag
                    {
                        continue;
                    }
                    if Hashbucket::location(packed) == location {
                        own = Some((bucket_index, slot_index));
                        continue;
                    }
                    match self.verify_slot(bucket, slot_index, key, verifier, false, packed) {
                        Ok(Some(_)) if own.is_some() => higher = true,
                        Ok(Some((packed, _))) => lower.push((bucket_index, slot_index, packed)),
                        Ok(None) => {}
                        // Left in place; the caller reads its key and
                        // resolves again.
                        Err(unresolved) => displaced.set_unresolved(unresolved),
                    }
                }
            }
            let Some((bucket_index, slot_index)) = own else {
                return true;
            };
            // Another write can have unlinked this entry and freed its
            // storage, and a location with no generation (the slab's) can
            // then name another key's item with the same tag. That entry is
            // not this write's to withdraw or to keep. Checked only beside
            // another entry for the key, so an overwrite with no concurrent
            // writer reads no item here.
            if (higher || !lower.is_empty()) && verifier.holds_other_key(key, location) {
                return true;
            }
            if higher {
                if self.withdraw_at(bucket_index, slot_index, location) {
                    return false;
                }
                // Replaced or unlinked meanwhile: scan again to tell which.
                continue;
            }
            let mut changed = false;
            for (bucket_index, slot_index, packed) in lower {
                let unlinked = Hashbucket::location(packed);
                let guard = pin(unlinked);
                if self.bucket(bucket_index).items[slot_index]
                    .compare_exchange(packed, 0, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
                {
                    displaced.push(unlinked, guard);
                } else {
                    changed = true;
                }
            }
            if !changed {
                return true;
            }
        }
    }

    /// `choices` in ascending order, each once: two choices can name the
    /// same bucket. Returns the array and the number of buckets in it.
    fn ascending(choices: &[usize]) -> ([usize; MAX_CHOICES as usize], usize) {
        let mut buckets = [0usize; MAX_CHOICES as usize];
        let mut count = 0;
        for &bucket_index in choices {
            if !buckets[..count].contains(&bucket_index) {
                buckets[count] = bucket_index;
                count += 1;
            }
        }
        buckets[..count].sort_unstable();
        (buckets, count)
    }

    /// Whether a live entry in `choices` is known to hold `key`. An entry
    /// whose key must be read from disk does not count, since it can be
    /// another key's with the same tag, and hides entries after it in its
    /// bucket. An ADD that finds none runs again, and its presence
    /// check then reports that entry as `KeyUnresolved`.
    fn key_is_live(
        &self,
        key: &[u8],
        tag: u16,
        choices: &[usize],
        verifier: &impl KeyVerifier,
    ) -> bool {
        choices.iter().any(|&bucket_index| {
            self.check_key_exists(bucket_index, tag, key, verifier) == Ok(true)
        })
    }

    /// `key`'s first choice of bucket.
    #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
    pub(crate) fn first_bucket(&self, key: &[u8]) -> usize {
        self.bucket_indices(self.hash_key(key))[0]
    }

    /// The locations of the live entries with `key`'s tag, settled or not,
    /// in the order a lookup meets them. Some can be other keys'.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn entries_in_lookup_order(&self, key: &[u8]) -> Vec<Location> {
        let hash = self.hash_key(key);
        let tag = Self::tag_from_hash(hash);
        let buckets = self.bucket_indices(hash);
        let mut found = Vec::new();
        for &bucket_index in &buckets[..self.num_choices as usize] {
            for slot in &self.bucket(bucket_index).items {
                let packed = slot.load(Ordering::Acquire);
                if packed != 0 && !Hashbucket::is_ghost(packed) && Hashbucket::tag(packed) == tag {
                    let location = Hashbucket::location(packed);
                    if !found.contains(&location) {
                        found.push(location);
                    }
                }
            }
        }
        found
    }

    /// Publish an entry for `key` in a free slot without looking for others,
    /// as a write that found the key absent does before it scans.
    #[cfg(all(test, not(feature = "loom")))]
    pub(crate) fn publish_unscanned(&self, key: &[u8], location: Location) {
        let hash = self.hash_key(key);
        let packed = Hashbucket::pack(Self::tag_from_hash(hash), 0, location);
        assert!(
            self.bucket_indices(hash)[..self.num_choices as usize]
                .iter()
                .any(|&b| self.try_claim_empty_in_bucket(b, packed)),
            "no free slot"
        );
    }

    /// Clear the unsettled bit (see [`Hashbucket::UNSETTLED`]) of the entry
    /// at (`bucket_index`, `slot_index`) while it still holds the live entry
    /// at `location`. Retries when only the frequency bits changed.
    fn settle_at(&self, bucket_index: usize, slot_index: usize, location: Location) {
        let slot = &self.bucket(bucket_index).items[slot_index];
        let mut packed = slot.load(Ordering::Acquire);
        loop {
            if packed == 0
                || Hashbucket::is_ghost(packed)
                || Hashbucket::location(packed) != location
                || !Hashbucket::is_unsettled(packed)
            {
                return;
            }
            match slot.compare_exchange_weak(
                packed,
                packed & !Hashbucket::UNSETTLED,
                Ordering::Release,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(current) => packed = current,
            }
        }
    }

    /// Clear the slot at (`bucket_index`, `slot_index`) while it still holds
    /// the live entry at `location`. Retries when only the frequency bits
    /// changed. Returns `true` iff this call cleared it.
    fn withdraw_at(&self, bucket_index: usize, slot_index: usize, location: Location) -> bool {
        let slot = &self.bucket(bucket_index).items[slot_index];
        loop {
            let packed = slot.load(Ordering::Acquire);
            if packed == 0
                || Hashbucket::is_ghost(packed)
                || Hashbucket::location(packed) != location
            {
                return false;
            }
            if slot
                .compare_exchange(packed, 0, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return true;
            }
            spin_loop();
        }
    }

    /// Try to unlink an item from a bucket.
    /// Replace the live entry at `location` in bucket `bucket_index` with
    /// `replace(entry)`. Returns `true` iff this call made the replacement.
    ///
    /// Re-reads and retries while the slot still holds `location`: a reader
    /// bumping the frequency bits fails the exchange without changing the
    /// entry, and giving up there would leave the entry in place while the
    /// caller believed it gone.
    fn replace_at_bucket(
        &self,
        bucket_index: u64,
        location: u64,
        replace: impl Fn(u64) -> u64,
    ) -> bool {
        let bucket_index = bucket_index as usize;
        if bucket_index >= self.num_buckets {
            return false;
        }

        let bucket = self.bucket(bucket_index);
        let target_location = Location::from_raw(location);
        crate::own_eviction::before_remove(location);

        for slot in bucket.items.iter().take(Hashbucket::NUM_ITEM_SLOTS) {
            loop {
                let packed = slot.load(Ordering::Acquire);
                if packed == 0
                    || Hashbucket::is_ghost(packed)
                    || Hashbucket::location(packed) != target_location
                {
                    break;
                }
                if slot
                    .compare_exchange(
                        packed,
                        replace(packed),
                        Ordering::Release,
                        Ordering::Relaxed,
                    )
                    .is_ok()
                {
                    crate::own_eviction::note_removed(target_location.as_raw());
                    return true;
                }
                spin_loop();
            }
        }
        false
    }

    /// Unlink every entry, calling `unlinked` with the location of each live
    /// one this call removed. Ghost entries are removed without a call.
    ///
    /// Each live entry is removed with a compare-exchange, so `unlinked` is
    /// called once per entry and its caller owns the item as it would after
    /// a successful [`Hashtable::remove`]. An entry published concurrently,
    /// in a slot this call has already passed, survives it.
    pub fn drain(&self, mut unlinked: impl FnMut(Location)) {
        self.drain_pinned(|_| (), |location, ()| unlinked(location));
    }

    /// As [`Self::drain`], calling `pin` with each live entry's location
    /// before removing it, as [`Hashtable::insert_pinned`] does. If the entry
    /// changes before it is removed, the guard is dropped and the slot read
    /// again. `unlinked` receives the guard for the entry it removed.
    pub fn drain_pinned<G>(
        &self,
        mut pin: impl FnMut(Location) -> G,
        mut unlinked: impl FnMut(Location, G),
    ) {
        for bucket in self.buckets.iter() {
            for slot in bucket.items.iter() {
                loop {
                    let packed = slot.load(Ordering::Acquire);
                    if packed == 0 {
                        break;
                    }
                    if Hashbucket::is_ghost(packed) {
                        if slot
                            .compare_exchange(packed, 0, Ordering::AcqRel, Ordering::Relaxed)
                            .is_ok()
                        {
                            break;
                        }
                        spin_loop();
                        continue;
                    }
                    let location = Hashbucket::location(packed);
                    let guard = pin(location);
                    if slot
                        .compare_exchange(packed, 0, Ordering::AcqRel, Ordering::Relaxed)
                        .is_ok()
                    {
                        unlinked(location, guard);
                        break;
                    }
                    drop(guard);
                    spin_loop();
                }
            }
        }
    }

    fn try_unlink_in_bucket(&self, bucket_index: usize, tag: u16, expected: Location) -> bool {
        let bucket = self.bucket(bucket_index);

        for slot in &bucket.items {
            // Speculative Relaxed load to check tag
            let speculative = slot.load(Ordering::Relaxed);

            if speculative == 0 || Hashbucket::is_ghost(speculative) {
                continue;
            }

            if Hashbucket::tag(speculative) != tag {
                continue;
            }

            // Re-read and re-evaluate THIS slot until it stops publishing
            // `expected` or the exchange lands. The exchange covers the whole
            // packed word, so a concurrent reader bumping the frequency bits
            // fails it even though the location is unchanged — and treating
            // that as "the key is not here" makes a DELETE report the key
            // absent and leave it in the table.
            loop {
                // Acquire load to synchronize before the exchange.
                let packed = slot.load(Ordering::Acquire);

                if packed == 0
                    || Hashbucket::is_ghost(packed)
                    || Hashbucket::tag(packed) != tag
                    || Hashbucket::location(packed) != expected
                {
                    break;
                }

                if slot
                    .compare_exchange(packed, 0, Ordering::Release, Ordering::Relaxed)
                    .is_ok()
                {
                    return true;
                }
                spin_loop();
            }
        }

        false
    }

    /// Try to convert an item to ghost in a bucket.
    fn try_to_ghost_in_bucket(&self, bucket_index: usize, tag: u16, expected: Location) -> bool {
        let bucket = self.bucket(bucket_index);

        for slot in &bucket.items {
            // Speculative Relaxed load to check tag
            let speculative = slot.load(Ordering::Relaxed);

            if speculative == 0 || Hashbucket::is_ghost(speculative) {
                continue;
            }

            if Hashbucket::tag(speculative) != tag {
                continue;
            }

            // Retries for the same reason as `try_unlink_in_bucket`: a lost
            // exchange means the word changed, not that this is somebody
            // else's entry, and an eviction that gives up here leaves a live
            // entry pointing at storage the caller is about to reclaim.
            loop {
                // Acquire load to synchronize before the exchange.
                let packed = slot.load(Ordering::Acquire);

                if packed == 0
                    || Hashbucket::is_ghost(packed)
                    || Hashbucket::tag(packed) != tag
                    || Hashbucket::location(packed) != expected
                {
                    break;
                }

                let ghost = Hashbucket::to_ghost(packed);
                if slot
                    .compare_exchange(packed, ghost, Ordering::Release, Ordering::Relaxed)
                    .is_ok()
                {
                    return true;
                }
                spin_loop();
            }
        }

        false
    }

    /// Try to CAS update location in a bucket.
    fn try_cas_in_bucket(
        &self,
        bucket_index: usize,
        tag: u16,
        old_location: Location,
        new_location: Location,
        preserve_freq: bool,
    ) -> bool {
        let bucket = self.bucket(bucket_index);

        for slot in &bucket.items {
            // Speculative Relaxed load to check tag
            let speculative = slot.load(Ordering::Relaxed);

            if speculative == 0 || Hashbucket::is_ghost(speculative) {
                continue;
            }

            if Hashbucket::tag(speculative) != tag {
                continue;
            }

            // Re-read and re-evaluate THIS slot until it stops publishing
            // `old_location` or the exchange lands.
            //
            // The exchange covers the whole packed word, so a concurrent
            // reader bumping the frequency bits fails it even though the
            // location is unchanged. Advancing to the next slot on that
            // failure reported the entry absent while it was right here, and
            // callers act on that: `ttl_layer`'s merge and compaction paths
            // read the resulting `false` as "concurrent overwrite" and discard
            // the copy they just wrote, leaving the hashtable pointing into a
            // segment about to be recycled.
            loop {
                // Acquire load to synchronize before the exchange.
                let packed = slot.load(Ordering::Acquire);

                if packed == 0
                    || Hashbucket::is_ghost(packed)
                    || Hashbucket::tag(packed) != tag
                    || Hashbucket::location(packed) != old_location
                {
                    break;
                }

                let freq = if preserve_freq {
                    Hashbucket::freq(packed)
                } else {
                    1
                };
                let new_packed = Hashbucket::pack(tag, freq, new_location);

                if slot
                    .compare_exchange(packed, new_packed, Ordering::Release, Ordering::Relaxed)
                    .is_ok()
                {
                    return true;
                }
                spin_loop();
            }
        }

        false
    }

    /// Check if key exists (for ADD semantics).
    fn check_key_exists(
        &self,
        bucket_index: usize,
        tag: u16,
        key: &[u8],
        verifier: &impl KeyVerifier,
    ) -> Result<bool, Location> {
        let bucket = self.bucket(bucket_index);

        for slot_index in 0..Hashbucket::NUM_ITEM_SLOTS {
            let slot = &bucket.items[slot_index];

            // Speculative Relaxed load to check tag
            let speculative = slot.load(Ordering::Relaxed);

            if speculative == 0 || Hashbucket::is_ghost(speculative) {
                continue;
            }

            if Hashbucket::tag(speculative) == tag {
                // Tag matches - do Acquire load to synchronize
                let packed = slot.load(Ordering::Acquire);

                // Re-check after Acquire load
                if packed == 0 || Hashbucket::is_ghost(packed) {
                    continue;
                }

                if Hashbucket::tag(packed) != tag {
                    continue;
                }

                // `verify_slot`, not a bare `verify`: a relocation that
                // recycles the location mid-comparison answers `false`,
                // and reading that as "another key" makes this report a
                // live key absent — which lets the ADD path publish a
                // second entry for it.
                if self
                    .verify_slot(bucket, slot_index, key, verifier, false, packed)?
                    .is_some()
                {
                    return Ok(true);
                }
            }
        }

        Ok(false)
    }

    /// Try to replace a matching ghost for ADD (inherit frequency).
    fn try_replace_ghost_for_add(
        &self,
        bucket_index: usize,
        tag: u16,
        location: Location,
    ) -> Option<usize> {
        let bucket = self.bucket(bucket_index);

        for (slot_index, slot) in bucket.items.iter().enumerate() {
            // Speculative Relaxed load to check tag
            let speculative = slot.load(Ordering::Relaxed);

            if Hashbucket::is_ghost(speculative) && Hashbucket::tag(speculative) == tag {
                // Tag matches - do Acquire load to synchronize before CAS
                let packed = slot.load(Ordering::Acquire);

                // Re-check after Acquire load
                if Hashbucket::is_ghost(packed) && Hashbucket::tag(packed) == tag {
                    let freq = Hashbucket::freq(packed);
                    let new_packed = Hashbucket::pack(tag, freq, location) | Hashbucket::UNSETTLED;

                    match slot.compare_exchange(
                        packed,
                        new_packed,
                        Ordering::Release,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => return Some(slot_index),
                        Err(_) => continue,
                    }
                }
            }
        }

        None
    }

    /// Try to insert into empty slot for ADD.
    fn try_insert_empty_for_add(
        &self,
        bucket_index: usize,
        tag: u16,
        new_packed: u64,
        key: &[u8],
        verifier: &impl KeyVerifier,
    ) -> Option<CacheResult<usize>> {
        let bucket = self.bucket(bucket_index);

        for slot_index in 0..Hashbucket::NUM_ITEM_SLOTS {
            let slot = &bucket.items[slot_index];

            // Relaxed is sufficient here - CAS will verify the expected value
            let packed = slot.load(Ordering::Relaxed);

            if packed == 0 {
                match slot.compare_exchange(0, new_packed, Ordering::Release, Ordering::Acquire) {
                    Ok(_) => return Some(Ok(slot_index)),
                    Err(new_current) => {
                        // Check if someone else inserted our key
                        if new_current != 0
                            && !Hashbucket::is_ghost(new_current)
                            && Hashbucket::tag(new_current) == tag
                        {
                            match self.verify_slot(
                                bucket,
                                slot_index,
                                key,
                                verifier,
                                false,
                                new_current,
                            ) {
                                Ok(Some(_)) => return Some(Err(CacheError::KeyExists)),
                                Ok(None) => {}
                                Err(location) => {
                                    return Some(Err(CacheError::KeyUnresolved(location)));
                                }
                            }
                        }
                        continue;
                    }
                }
            }
        }

        None
    }

    /// Unlink every live entry for `key` in its `choices` buckets except the
    /// one at the highest (bucket, slot) position, returning each unlinked
    /// entry's location with the guard `pin` returned for it.
    ///
    /// [`Hashtable::resolve`] calls this once the caller has read the key of
    /// an entry an insert reported unresolved. Writes settle with
    /// [`Self::settle_insert`] instead, which removes another entry only in
    /// favour of its own: an entry this keeps can be an ADD's that the ADD
    /// then withdraws.
    ///
    /// An entry is unlinked by compare-exchange on the word that was
    /// verified, so one that changed after the scan is left alone and the
    /// scan repeats.
    fn resolve_duplicates<G>(
        &self,
        key: &[u8],
        tag: u16,
        choices: &[usize],
        verifier: &impl KeyVerifier,
        pin: &mut impl FnMut(Location) -> G,
    ) -> Displaced<G> {
        let (buckets, count) = Self::ascending(choices);
        let buckets = &buckets[..count];

        let mut displaced = Displaced::new();
        loop {
            fence(Ordering::SeqCst);

            // The key's live entries, in ascending position order.
            let mut found: smallvec::SmallVec<[(usize, usize, u64); 2]> = smallvec::SmallVec::new();
            for &bucket_index in buckets.iter() {
                let bucket = self.bucket(bucket_index);
                for slot_index in 0..Hashbucket::NUM_ITEM_SLOTS {
                    let packed = bucket.items[slot_index].load(Ordering::Acquire);
                    if packed == 0 || Hashbucket::is_ghost(packed) || Hashbucket::tag(packed) != tag
                    {
                        continue;
                    }
                    match self.verify_slot(bucket, slot_index, key, verifier, false, packed) {
                        Ok(Some((packed, _))) => found.push((bucket_index, slot_index, packed)),
                        Ok(None) => {}
                        // Left in place; the caller reads its key and
                        // resolves again.
                        Err(location) => displaced.set_unresolved(location),
                    }
                }
            }

            // Keep the highest; unlink the rest.
            found.pop();
            if found.is_empty() {
                return displaced;
            }
            let mut changed = false;
            for (bucket_index, slot_index, packed) in found {
                let location = Hashbucket::location(packed);
                let guard = pin(location);
                if self.bucket(bucket_index).items[slot_index]
                    .compare_exchange(packed, 0, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
                {
                    displaced.push(location, guard);
                } else {
                    changed = true;
                }
            }
            if !changed {
                return displaced;
            }
        }
    }

    /// Try to evict any ghost to make space.
    fn try_evict_any_ghost(&self, bucket_index: usize, new_packed: u64) -> Option<usize> {
        let bucket = self.bucket(bucket_index);

        for (slot_index, slot) in bucket.items.iter().enumerate() {
            // Speculative Relaxed load to check ghost status
            let speculative = slot.load(Ordering::Relaxed);

            if Hashbucket::is_ghost(speculative) {
                // Do Acquire load before CAS
                let packed = slot.load(Ordering::Acquire);

                if Hashbucket::is_ghost(packed) {
                    match slot.compare_exchange(
                        packed,
                        new_packed,
                        Ordering::Release,
                        Ordering::Relaxed,
                    ) {
                        Ok(_) => return Some(slot_index),
                        Err(_) => continue,
                    }
                }
            }
        }

        None
    }

    /// SET, REPLACE, or the rest of a write that already put its entry in a
    /// slot; see [`Hashtable::insert_pinned`],
    /// [`Hashtable::update_if_present_pinned`] and [`Hashtable::settle`].
    ///
    /// Pass 1 replaces the key's live entry in place; passes 2-5 publish a
    /// new slot when it has none. Either way the write then settles
    /// ([`Self::settle_insert`]), and runs again from pass 1 when that
    /// withdrew its entry. A REPLACE fails only when its first pass 1
    /// finds no entry; once it has replaced one it has taken effect, and
    /// runs again as a SET would. [`Write::Placed`] starts by settling.
    fn write<G>(
        &self,
        key: &[u8],
        location: Location,
        verifier: &impl KeyVerifier,
        mut pin: impl FnMut(Location) -> G,
        mut pin_evicted: impl FnMut(Location) -> Option<G>,
        kind: Write,
    ) -> CacheResult<Displaced<G>> {
        let hash = self.hash_key(key);
        let tag = Self::tag_from_hash(hash);
        let buckets = self.bucket_indices(hash);
        let choices = &buckets[..self.num_choices as usize];

        // Frequency 0: a write is not an access. Every threshold compares
        // against reads, and starting at 1 made an item nobody read pass a
        // threshold of 1 -- S3-FIFO promoted every write. `packed` stays
        // nonzero regardless: the tag is never 0 (see `tag_from_hash`).
        let new_packed = Hashbucket::pack(tag, 0, location);

        // A key has at most ONE live entry across its choice buckets, so every
        // pass runs over all of them before the next pass begins. Doing all of
        // a bucket's passes before looking at the next bucket let a freed slot
        // in one bucket be claimed while the key's live entry sat in another,
        // publishing a duplicate that a later `remove` could not clear.

        // Entries unlinked by passes that placed the entry and then ran again.
        let mut carried = Displaced::new();
        // Whether this write has placed its entry. After that it no longer
        // fails: the caller must receive the entries in `carried`.
        let mut placed = false;
        if kind == Write::Placed {
            placed = true;
            if self.settle_insert(
                key,
                tag,
                choices,
                location,
                verifier,
                &mut pin,
                &mut carried,
            ) {
                return Ok(carried);
            }
        }
        loop {
            // Pass 1: replace the key's live entry, wherever it lives. If
            // there are several, any will do: settling removes the others,
            // or withdraws this one and runs again with one entry fewer. A
            // REPLACE's first pass does not take an entry whose item is
            // marked deleted.
            let mut replaced = false;
            for &bucket_index in choices {
                let mut unresolved = None;
                let found = self.try_replace_existing_in_bucket(
                    bucket_index,
                    tag,
                    key,
                    new_packed,
                    verifier,
                    &mut pin,
                    placed || kind != Write::Replace,
                    placed,
                    &mut unresolved,
                );
                if let Some(unresolved) = unresolved {
                    carried.set_unresolved(unresolved);
                }
                match found {
                    PassOne::Replaced {
                        location: old,
                        guard,
                    } => {
                        carried.push(old, guard);
                        replaced = true;
                        break;
                    }
                    PassOne::Unresolved(unresolved) => {
                        return Err(CacheError::KeyUnresolved(unresolved));
                    }
                    PassOne::None => {}
                }
            }

            if !replaced {
                if kind == Write::Replace && !placed {
                    return Err(CacheError::KeyNotFound);
                }
                // Passes 2-5 publish a new slot. Another insert of this key can
                // have found it absent too and published its own; each resolves
                // that after publishing. The entry pass 5 evicted, if any.
                let evicted = 'publish: {
                    // Pass 2: take over a ghost this key left behind.
                    for &bucket_index in choices {
                        if self.try_replace_matching_ghost_in_bucket(bucket_index, tag, new_packed)
                        {
                            break 'publish None;
                        }
                    }

                    // The key is genuinely absent. Claim a slot, least-full
                    // bucket first. `buckets` is a fixed-size array, so ordering
                    // it costs no allocation.
                    let mut sorted = buckets;
                    let ordered = &mut sorted[..self.num_choices as usize];
                    ordered.sort_by_key(|&b| self.count_occupied(b));

                    // The choice buckets, each once, for pass 5: two choices can
                    // name the same bucket, and scanning it twice would double
                    // its weight.
                    let mut distinct = [0usize; MAX_CHOICES as usize];
                    let mut distinct_count = 0;
                    for &bucket_index in ordered.iter() {
                        if !distinct[..distinct_count].contains(&bucket_index) {
                            distinct[distinct_count] = bucket_index;
                            distinct_count += 1;
                        }
                    }
                    let distinct = &distinct[..distinct_count];

                    // Passes 3-5 repeat until one lands. Pass 5 retries only
                    // when a slot it looked at was free or changed (another
                    // thread's write, or a reader's frequency bump), or when
                    // no entry's storage could be held. The latter lasts until
                    // the threads freeing that storage unlink its entries.
                    loop {
                        // Pass 3: claim an empty slot.
                        for &bucket_index in ordered.iter() {
                            if self.try_claim_empty_in_bucket(bucket_index, new_packed) {
                                break 'publish None;
                            }
                        }

                        // Pass 4: evict any ghost to make room.
                        for &bucket_index in ordered.iter() {
                            if self.try_evict_any_ghost_in_bucket(bucket_index, new_packed) {
                                break 'publish None;
                            }
                        }

                        // Pass 5: every candidate slot holds a live entry. Evict
                        // the coldest.
                        match self.try_evict_lowest(
                            distinct,
                            new_packed,
                            &mut pin_evicted,
                            None,
                            verifier,
                        ) {
                            Eviction::Evicted {
                                location, guard, ..
                            } => {
                                break 'publish Some((location, guard));
                            }
                            Eviction::Retry => spin_loop(),
                            Eviction::Own(_) => unreachable!("returned only with `own_key` set"),
                        }
                    }
                };
                if let Some((evicted, guard)) = evicted {
                    carried.push_evicted(evicted, guard);
                }
            }

            placed = true;
            if self.settle_insert(
                key,
                tag,
                choices,
                location,
                verifier,
                &mut pin,
                &mut carried,
            ) {
                return Ok(carried);
            }
        }
    }

    /// ADD, evicting another key's entry when `evict` is set and the
    /// candidate buckets have no free slot. See
    /// [`Hashtable::insert_if_absent_pinned`].
    fn add_inner<G>(
        &self,
        key: &[u8],
        location: Location,
        verifier: &impl KeyVerifier,
        evict: bool,
        mut pin_evicted: impl FnMut(Location) -> Option<G>,
    ) -> (CacheResult<()>, Displaced<G>) {
        let hash = self.hash_key(key);
        let tag = Self::tag_from_hash(hash);
        let buckets = self.bucket_indices(hash);
        let choices = &buckets[..self.num_choices as usize];
        let mut displaced = Displaced::new();

        'add: loop {
            // Phase 1: Check if key already exists in any bucket
            for &bucket_index in choices {
                match self.check_key_exists(bucket_index, tag, key, verifier) {
                    Ok(true) => return (Err(CacheError::KeyExists), displaced),
                    Ok(false) => {}
                    Err(location) => {
                        return (Err(CacheError::KeyUnresolved(location)), displaced);
                    }
                }
            }

            #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
            crate::segment::interpose::fire(crate::segment::interpose::ADD_AFTER_CHECK);
            #[cfg(all(
                feature = "test-hooks",
                not(feature = "loom"),
                not(feature = "shuttle")
            ))]
            crate::add_hooks::fire(crate::add_hooks::AddPhase::AfterCheck);

            // Phases 2-5 publish the ADD's entry, or return.
            let published = 'publish: {
                // Phase 2: Try to replace matching ghost in any bucket
                for &bucket_index in choices {
                    if let Some(slot) = self.try_replace_ghost_for_add(bucket_index, tag, location)
                    {
                        break 'publish (bucket_index, slot);
                    }
                }

                // Phase 3: Insert into empty slot, preferring least-full
                // bucket. Frequency 0: a write is not an access. Every
                // threshold compares against reads, and starting at 1 made
                // an item nobody read pass a threshold of 1 -- S3-FIFO
                // promoted every write. `packed` stays nonzero regardless:
                // the tag is never 0 (see `tag_from_hash`).
                let new_packed = Hashbucket::pack(tag, 0, location) | Hashbucket::UNSETTLED;

                // Sort buckets by occupancy (least-full first)
                let mut sorted: Vec<_> = choices.to_vec();
                sorted.sort_by_key(|&b| self.count_occupied(b));

                for bucket_index in &sorted {
                    match self.try_insert_empty_for_add(
                        *bucket_index,
                        tag,
                        new_packed,
                        key,
                        verifier,
                    ) {
                        Some(Ok(slot)) => break 'publish (*bucket_index, slot),
                        Some(Err(e)) => return (Err(e), displaced),
                        None => {}
                    }
                }

                // Phase 4: Try evicting any ghost
                for bucket_index in &sorted {
                    if let Some(slot) = self.try_evict_any_ghost(*bucket_index, new_packed) {
                        break 'publish (*bucket_index, slot);
                    }
                }

                // The table has no room for a NEW entry — but a racing ADD of
                // this same key may have published one since Phase 1 looked,
                // in which case there is no new entry to make and capacity is
                // not the problem.
                //
                // Without this, the loser of a race for the last free slot
                // reports `HashTableFull` for a key that is present: it finds
                // the slot already taken, so it never attempts the exchange
                // that would tell it whose key is there, and it never claims a
                // slot, so it never settles either. `KeyExists` is both the
                // accurate answer and the one a single-threaded caller would
                // get; a spurious `HashTableFull` drives capacity alarms and
                // eviction pressure on a table that is merely contended.
                //
                // Off the hot path: this only runs when the insert has
                // already failed.
                for &bucket_index in choices {
                    match self.check_key_exists(bucket_index, tag, key, verifier) {
                        Ok(true) => return (Err(CacheError::KeyExists), displaced),
                        Ok(false) => {}
                        Err(location) => {
                            return (Err(CacheError::KeyUnresolved(location)), displaced);
                        }
                    }
                }

                if !evict {
                    return (Err(CacheError::HashTableFull), displaced);
                }

                // Pass 5, as in `insert_pinned`: evict the coldest entry. A
                // slot that frees up meanwhile sends the ADD back through
                // phases 1-4.
                let mut distinct: Vec<usize> = Vec::with_capacity(sorted.len());
                for &bucket_index in &sorted {
                    if !distinct.contains(&bucket_index) {
                        distinct.push(bucket_index);
                    }
                }
                match self.try_evict_lowest(
                    &distinct,
                    new_packed,
                    &mut pin_evicted,
                    Some(key),
                    verifier,
                ) {
                    Eviction::Evicted {
                        location: evicted,
                        guard,
                        slot,
                    } => {
                        // The evicted entry is gone whatever the ADD's result.
                        displaced.push_evicted(evicted, guard);
                        slot
                    }
                    // A candidate slot changed; run the ADD again.
                    Eviction::Retry => {
                        spin_loop();
                        continue 'add;
                    }
                    // A concurrent write published the key since phase 1.
                    Eviction::Own(e) => return (Err(e), displaced),
                }
            };
            #[cfg(all(test, not(feature = "loom"), not(feature = "shuttle")))]
            crate::segment::interpose::fire(crate::segment::interpose::ADD_BEFORE_SETTLE);
            #[cfg(all(
                feature = "test-hooks",
                not(feature = "loom"),
                not(feature = "shuttle")
            ))]
            crate::add_hooks::fire(crate::add_hooks::AddPhase::BeforeSettle);
            match self.settle_add(key, tag, choices, published, location, verifier) {
                Settle::Kept => return (Ok(()), displaced),
                Settle::Withdrawn => return (Err(CacheError::KeyExists), displaced),
                Settle::Taken => {
                    displaced.set_own_taken();
                    return (Err(CacheError::KeyExists), displaced);
                }
                Settle::Again => continue,
            }
        }
    }
}

/// What [`MultiChoiceHashtable::write`] does before it settles.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Write {
    /// Replaces the key's entry, or publishes one.
    Set,
    /// Replaces the key's entry, or fails with `KeyNotFound`.
    Replace,
    /// Nothing: the entry is already in a slot.
    Placed,
}

/// The outcome of [`MultiChoiceHashtable::settle_add`].
enum Settle {
    /// The ADD created the key: its entry is the only one, or was replaced
    /// in place or removed by a later operation, which retires the item.
    Kept,
    /// The ADD withdrew its entry; another entry holds the key. The caller
    /// frees its item.
    Withdrawn,
    /// Another write of the key replaced or unlinked the ADD's entry and
    /// retires its item, and the key had another entry, in another slot.
    Taken,
    /// The ADD withdrew its entry and no entry for the key is left. The ADD
    /// runs again from the start.
    Again,
}

/// The outcome of [`MultiChoiceHashtable::try_replace_existing_in_bucket`].
enum PassOne<G> {
    /// An entry was replaced; `location` is the one it held.
    Replaced { location: Location, guard: G },
    /// An entry's key must be read first; nothing changed.
    Unresolved(Location),
    /// The bucket holds no live entry for the key.
    None,
}

/// The outcome of [`MultiChoiceHashtable::try_evict_lowest`].
enum Eviction<G> {
    /// The chosen entry was replaced by the new one.
    Evicted {
        location: Location,
        guard: G,
        /// Bucket and slot of the new entry.
        slot: (usize, usize),
    },
    /// Nothing changed: a candidate slot was empty or a ghost, which the
    /// claim passes can take, or the chosen entry changed before the
    /// exchange (a reader bumped its frequency, another eviction aged it,
    /// or a writer replaced or removed it), or `pin_evicted` returned
    /// `None` for every entry. The caller runs the claim passes again.
    Retry,
    /// Nothing changed: the chosen entry holds the ADD's own key, or one
    /// whose key must be read first.
    Own(CacheError),
}

impl Hashtable for MultiChoiceHashtable {
    fn lookup(&self, key: &[u8], verifier: &impl KeyVerifier) -> Option<(Location, u8)> {
        let hash = self.hash_key(key);
        let tag = Self::tag_from_hash(hash);
        let buckets = self.bucket_indices(hash);
        let num_choices = self.num_choices as usize;

        // Prefetch all candidate buckets upfront to hide memory latency
        for &bucket_index in &buckets[..num_choices] {
            self.prefetch_bucket(bucket_index);
        }

        for &bucket_index in &buckets[..num_choices] {
            match self.search_bucket_for_get(bucket_index, tag, key, verifier) {
                Ok(Some(result)) => return Some(result),
                Ok(None) => {}
                // Reported through `KeyVerifier::unresolved`.
                Err(_) => return None,
            }
        }

        // Miss: increment frequency of any matching ghosts so they are
        // promoted when re-inserted by a subsequent write.
        for &bucket_index in &buckets[..num_choices] {
            self.increment_ghost_freq_in_bucket(bucket_index, tag);
        }

        None
    }

    fn locate(&self, key: &[u8], verifier: &impl KeyVerifier) -> Option<Location> {
        let hash = self.hash_key(key);
        let tag = Self::tag_from_hash(hash);
        let buckets = self.bucket_indices(hash);
        let num_choices = self.num_choices as usize;

        // Prefetch all candidate buckets upfront to hide memory latency
        for &bucket_index in &buckets[..num_choices] {
            self.prefetch_bucket(bucket_index);
        }

        for &bucket_index in &buckets[..num_choices] {
            match self.search_bucket_exists(bucket_index, tag, key, verifier) {
                Ok(Some(location)) => return Some(location),
                Ok(None) => {}
                // Reported through `KeyVerifier::unresolved`.
                Err(_) => return None,
            }
        }

        None
    }

    fn insert_pinned<G>(
        &self,
        key: &[u8],
        location: Location,
        verifier: &impl KeyVerifier,
        pin: impl FnMut(Location) -> G,
        pin_evicted: impl FnMut(Location) -> Option<G>,
    ) -> CacheResult<Displaced<G>> {
        self.write(key, location, verifier, pin, pin_evicted, Write::Set)
    }

    fn insert_if_absent(
        &self,
        key: &[u8],
        location: Location,
        verifier: &impl KeyVerifier,
    ) -> CacheResult<()> {
        self.add_inner(key, location, verifier, false, |_| Some(()))
            .0
    }

    fn insert_if_absent_pinned<G>(
        &self,
        key: &[u8],
        location: Location,
        verifier: &impl KeyVerifier,
        pin_evicted: impl FnMut(Location) -> Option<G>,
    ) -> (CacheResult<()>, Displaced<G>) {
        self.add_inner(key, location, verifier, true, pin_evicted)
    }

    fn resolve<G>(
        &self,
        key: &[u8],
        verifier: &impl KeyVerifier,
        mut pin: impl FnMut(Location) -> G,
    ) -> Displaced<G> {
        let hash = self.hash_key(key);
        let tag = Self::tag_from_hash(hash);
        let buckets = self.bucket_indices(hash);
        self.resolve_duplicates(
            key,
            tag,
            &buckets[..self.num_choices as usize],
            verifier,
            &mut pin,
        )
    }

    fn update_if_present_pinned<G>(
        &self,
        key: &[u8],
        location: Location,
        verifier: &impl KeyVerifier,
        pin: impl FnMut(Location) -> G,
        pin_evicted: impl FnMut(Location) -> Option<G>,
    ) -> CacheResult<Displaced<G>> {
        self.write(key, location, verifier, pin, pin_evicted, Write::Replace)
    }

    fn settle_pinned<G>(
        &self,
        key: &[u8],
        location: Location,
        verifier: &impl KeyVerifier,
        pin: impl FnMut(Location) -> G,
        pin_evicted: impl FnMut(Location) -> Option<G>,
    ) -> Displaced<G> {
        self.write(key, location, verifier, pin, pin_evicted, Write::Placed)
            .unwrap_or_else(|e| unreachable!("a write that placed its entry failed: {e}"))
    }

    fn remove(&self, key: &[u8], expected: Location) -> bool {
        crate::own_eviction::before_remove(expected.as_raw());
        let hash = self.hash_key(key);
        let tag = Self::tag_from_hash(hash);
        let buckets = self.bucket_indices(hash);

        for &bucket_index in &buckets[..self.num_choices as usize] {
            if self.try_unlink_in_bucket(bucket_index, tag, expected) {
                crate::own_eviction::note_removed(expected.as_raw());
                return true;
            }
        }

        false
    }

    fn convert_to_ghost(&self, key: &[u8], expected: Location) -> bool {
        crate::own_eviction::before_remove(expected.as_raw());
        let hash = self.hash_key(key);
        let tag = Self::tag_from_hash(hash);
        let buckets = self.bucket_indices(hash);

        for &bucket_index in &buckets[..self.num_choices as usize] {
            if self.try_to_ghost_in_bucket(bucket_index, tag, expected) {
                crate::own_eviction::note_removed(expected.as_raw());
                return true;
            }
        }

        false
    }

    fn cas_location(
        &self,
        key: &[u8],
        old_location: Location,
        new_location: Location,
        preserve_freq: bool,
    ) -> bool {
        let hash = self.hash_key(key);
        let tag = Self::tag_from_hash(hash);
        let buckets = self.bucket_indices(hash);

        for &bucket_index in &buckets[..self.num_choices as usize] {
            if self.try_cas_in_bucket(bucket_index, tag, old_location, new_location, preserve_freq)
            {
                crate::own_eviction::note_moved(old_location.as_raw(), new_location.as_raw());
                return true;
            }
        }

        false
    }

    fn get_frequency(&self, key: &[u8], verifier: &impl KeyVerifier) -> Option<u8> {
        let hash = self.hash_key(key);
        let tag = Self::tag_from_hash(hash);
        let buckets = self.bucket_indices(hash);

        for &bucket_index in &buckets[..self.num_choices as usize] {
            match self.search_bucket_for_freq(bucket_index, tag, key, verifier) {
                Ok(Some(freq)) => return Some(freq),
                Ok(None) => {}
                // Reported through `KeyVerifier::unresolved`.
                Err(_) => return None,
            }
        }

        None
    }

    fn get_item_frequency(&self, key: &[u8], location: Location) -> Option<u8> {
        let hash = self.hash_key(key);
        let tag = Self::tag_from_hash(hash);
        let buckets = self.bucket_indices(hash);

        for &bucket_index in &buckets[..self.num_choices as usize] {
            if let Some(freq) = self.search_bucket_for_item_freq(bucket_index, tag, location) {
                return Some(freq);
            }
        }

        None
    }

    fn clear_item_frequency(&self, key: &[u8], location: Location) {
        let hash = self.hash_key(key);
        let tag = Self::tag_from_hash(hash);
        let buckets = self.bucket_indices(hash);

        for &bucket_index in &buckets[..self.num_choices as usize] {
            let bucket = self.bucket(bucket_index);
            for slot in &bucket.items {
                let packed = slot.load(Ordering::Acquire);
                if packed == 0
                    || Hashbucket::is_ghost(packed)
                    || Hashbucket::tag(packed) != tag
                    || Hashbucket::location(packed) != location
                {
                    continue;
                }
                if Hashbucket::freq(packed) != 0 {
                    // One attempt: losing to a read leaves the item counted
                    // as read, which is what it is.
                    let _ = slot.compare_exchange(
                        packed,
                        Hashbucket::with_freq(packed, 0),
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    );
                }
                return;
            }
        }
    }

    fn get_ghost_frequency(&self, key: &[u8]) -> Option<u8> {
        let hash = self.hash_key(key);
        let tag = Self::tag_from_hash(hash);
        let buckets = self.bucket_indices(hash);

        for &bucket_index in &buckets[..self.num_choices as usize] {
            if let Some(freq) = self.search_bucket_for_ghost(bucket_index, tag) {
                return Some(freq);
            }
        }

        None
    }

    // =========================================================================
    // S3-FIFO bucket-level methods
    // =========================================================================

    fn lookup_for_tracking(&self, key: &[u8], verifier: &impl KeyVerifier) -> Option<(u64, u64)> {
        let hash = self.hash_key(key);
        let tag = Self::tag_from_hash(hash);
        let buckets = self.bucket_indices(hash);
        let num_choices = self.num_choices as usize;

        for &bucket_index in &buckets[..num_choices] {
            match self.search_bucket_for_tracking(bucket_index, tag, key, verifier) {
                Ok(Some(item_info)) => return Some((bucket_index as u64, item_info)),
                Ok(None) => {}
                // Reported through `KeyVerifier::unresolved`.
                Err(_) => return None,
            }
        }

        None
    }

    fn get_info_at_bucket<F>(&self, bucket_index: u64, predicate: F) -> Option<u64>
    where
        F: Fn(u64) -> bool,
    {
        let bucket_index = bucket_index as usize;
        if bucket_index >= self.num_buckets {
            return None;
        }

        let bucket = self.bucket(bucket_index);

        for slot in &bucket.items {
            let packed = slot.load(Ordering::Acquire);

            // Skip empty and ghost entries
            if packed == 0 || Hashbucket::is_ghost(packed) {
                continue;
            }

            // Check if predicate matches
            if predicate(packed) {
                return Some(packed);
            }
        }

        None
    }

    fn set_frequency_at_bucket(&self, bucket_index: u64, location: u64, freq: u8) {
        let bucket_index = bucket_index as usize;
        if bucket_index >= self.num_buckets {
            return;
        }

        let bucket = self.bucket(bucket_index);
        let target_location = Location::from_raw(location);

        for slot in &bucket.items {
            let packed = slot.load(Ordering::Acquire);

            // Skip empty and ghost entries
            if packed == 0 || Hashbucket::is_ghost(packed) {
                continue;
            }

            // Check if location matches
            if Hashbucket::location(packed) == target_location {
                let new_packed = Hashbucket::with_freq(packed, freq);
                // Best-effort CAS (ignore failures from concurrent modifications)
                let _ =
                    slot.compare_exchange(packed, new_packed, Ordering::Release, Ordering::Relaxed);
                return;
            }
        }
    }

    fn convert_to_ghost_at_bucket(&self, bucket_index: u64, location: u64) -> bool {
        self.replace_at_bucket(bucket_index, location, Hashbucket::to_ghost)
    }

    fn remove_at_bucket(&self, bucket_index: u64, location: u64) -> bool {
        self.replace_at_bucket(bucket_index, location, |_| 0)
    }

    fn clear(&self) {
        // Reset all entries in all buckets to zero
        for bucket in self.buckets.iter() {
            for slot in bucket.items.iter() {
                slot.store(0, Ordering::Release);
            }
        }
    }
}

// ============================================================================
// Hashbucket - 64-byte cache-line aligned bucket
// ============================================================================

/// A single hashtable bucket (64 bytes, cache-line aligned).
///
/// Contains 8 item slots, each packed as:
/// `[12 bits tag][1 bit unsettled][7 bits freq][44 bits location]`
///
/// Empty slots have value 0. No separate metadata - SIMD scans all 8 slots.
#[repr(C, align(64))]
pub struct Hashbucket {
    /// Item slots (8 items per bucket, no metadata).
    pub(crate) items: [AtomicU64; 8],
}

const _: () = assert!(std::mem::size_of::<Hashbucket>() == 64);
const _: () = assert!(std::mem::align_of::<Hashbucket>() == 64);

impl Hashbucket {
    /// Create a new empty bucket.
    pub fn new() -> Self {
        Self {
            items: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }

    /// The bit that marks an entry as unsettled: an ADD's, or a create's,
    /// that the ADD has published and may yet withdraw (see
    /// `MultiChoiceHashtable::settle_add`). It is the top bit of the
    /// frequency field, which no frequency reaches: they stop at 127.
    ///
    /// Reads skip an unsettled entry, as if the ADD had not yet run; writes
    /// and the checks of other ADDs see it. A write that replaces it in
    /// place stores an entry without the bit.
    pub const UNSETTLED: u64 = 1 << 51;

    /// Pack an entry into a u64.
    ///
    /// Layout: `[12 bits tag][1 bit unsettled][7 bits freq][44 bits location]`.
    /// The unsettled bit is clear; see [`Self::UNSETTLED`].
    #[inline]
    pub fn pack(tag: u16, freq: u8, location: Location) -> u64 {
        let tag_64 = (tag as u64 & 0xFFF) << 52;
        let freq_64 = (freq as u64 & 0x7F) << 44;
        let loc_64 = location.as_raw() & Location::MAX_RAW;
        tag_64 | freq_64 | loc_64
    }

    /// Extract tag (12 bits).
    #[inline(always)]
    pub fn tag(packed: u64) -> u16 {
        (packed >> 52) as u16
    }

    /// Extract frequency (7 bits).
    #[inline(always)]
    pub fn freq(packed: u64) -> u8 {
        ((packed >> 44) & 0x7F) as u8
    }

    /// Whether the entry is unsettled; see [`Self::UNSETTLED`].
    #[inline(always)]
    pub fn is_unsettled(packed: u64) -> bool {
        packed & Self::UNSETTLED != 0
    }

    /// Extract location (44 bits).
    #[inline(always)]
    pub fn location(packed: u64) -> Location {
        Location::from_raw(packed)
    }

    /// Check if entry is a ghost.
    #[inline(always)]
    pub fn is_ghost(packed: u64) -> bool {
        packed != 0 && Self::location(packed).is_ghost()
    }

    /// Pack a ghost entry (tag + frequency only).
    #[inline]
    pub fn pack_ghost(tag: u16, freq: u8) -> u64 {
        Self::pack(tag, freq, Location::GHOST)
    }

    /// Convert a live entry to ghost.
    #[inline]
    pub fn to_ghost(packed: u64) -> u64 {
        Self::pack_ghost(Self::tag(packed), Self::freq(packed))
    }

    /// Update frequency in a packed value. The unsettled bit is kept.
    #[inline]
    pub fn with_freq(packed: u64, freq: u8) -> u64 {
        let freq_mask = 0x7F_u64 << 44;
        (packed & !freq_mask) | (((freq & 0x7F) as u64) << 44)
    }

    /// Try to update frequency using ASFC algorithm.
    ///
    /// Returns `Some(new_packed)` if frequency should increment.
    #[inline]
    /// `draw` supplies the randomness for the probabilistic branch.
    ///
    /// Passed in rather than drawn here, so it can come from a seeded
    /// generator. It used to call `rand::rng()` -- a thread-local ChaCha12
    /// reseeded from the OS -- which made the cache's miss ratio move
    /// between runs of one build on one workload, with no way to pin it.
    /// The caller now supplies `next_freq_random()`, which is both
    /// reproducible and cheaper.
    pub fn try_update_freq(packed: u64, freq: u8, draw: u64) -> Option<u64> {
        if freq >= 127 {
            return None;
        }

        // ASFC: probabilistic increment. Below 17 every access counts, so
        // the draw is not consulted and its value cannot matter.
        let should_increment = if freq <= 16 {
            true
        } else {
            draw.is_multiple_of(freq as u64)
        };

        if should_increment {
            Some(Self::with_freq(packed, freq + 1))
        } else {
            None
        }
    }

    /// Number of item slots per bucket.
    pub const NUM_ITEM_SLOTS: usize = 8;
}

impl Default for Hashbucket {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(kani)]
mod verification {
    use super::*;

    /// No live entry may pack to the all-zero word.
    ///
    /// Every slot scan in this file treats `packed == 0` as an empty slot, so
    /// an entry that packs to zero is stored and then read back as absent.
    #[kani::proof]
    fn no_live_entry_packs_to_the_empty_sentinel() {
        let hash: u64 = kani::any();
        let tag = MultiChoiceHashtable::tag_from_hash(hash);

        let freq: u8 = kani::any();

        let raw: u64 = kani::any();
        kani::assume(raw <= Location::MAX_RAW);

        let packed = Hashbucket::pack(tag, freq, Location::new(raw));
        assert!(
            packed != 0,
            "a live entry packed to the empty-slot sentinel"
        );
    }

    /// `pack` round-trips all three fields.
    #[kani::proof]
    fn pack_roundtrip() {
        let tag: u16 = kani::any();
        kani::assume(tag <= 0xFFF);
        let freq: u8 = kani::any();
        kani::assume(freq <= 0x7F);
        let raw: u64 = kani::any();
        kani::assume(raw <= Location::MAX_RAW);

        let packed = Hashbucket::pack(tag, freq, Location::new(raw));
        assert!(!Hashbucket::is_unsettled(packed));
        assert_eq!(Hashbucket::tag(packed), tag);
        assert_eq!(Hashbucket::freq(packed), freq);
        assert_eq!(Hashbucket::location(packed).as_raw(), raw);
    }

    /// A ghost slot is distinguishable from every live entry.
    ///
    /// `is_ghost` tests the location field alone, so a live entry may never
    /// carry the all-ones location that marks a ghost.
    #[kani::proof]
    fn a_live_entry_is_never_mistaken_for_a_ghost() {
        let tag: u16 = kani::any();
        kani::assume(tag <= 0xFFF);
        let freq: u8 = kani::any();
        let raw: u64 = kani::any();
        kani::assume(raw < Location::MAX_RAW); // a live location, not GHOST

        let packed = Hashbucket::pack(tag, freq, Location::new(raw));
        assert!(!Hashbucket::is_ghost(packed));
        assert!(Hashbucket::is_ghost(Hashbucket::pack_ghost(tag, freq)));
    }

    /// `tag_from_hash` never returns the reserved 0, for any hash.
    #[kani::proof]
    fn tag_from_hash_never_zero() {
        let hash: u64 = kani::any();
        assert!(MultiChoiceHashtable::tag_from_hash(hash) != 0);
    }
}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::*;

    /// Placement across several keys, as the thing a seed has to reproduce.
    fn placements(table: &MultiChoiceHashtable, keys: &[&[u8]]) -> Vec<[usize; 8]> {
        keys.iter()
            .map(|k| table.bucket_indices(table.hash_key(k)))
            .collect()
    }

    const KEYS: [&[u8]; 6] = [b"alpha", b"beta", b"gamma", b"delta", b"epsilon", b"zeta"];

    #[test]
    fn two_tables_built_with_one_seed_place_every_key_identically() {
        let seeds = [1u64, 2, 3, 4];
        let a = MultiChoiceHashtable::with_seeds(12, 2, seeds);
        let b = MultiChoiceHashtable::with_seeds(12, 2, seeds);

        assert_eq!(
            placements(&a, &KEYS),
            placements(&b, &KEYS),
            "a pinned seed must make bucket placement reproducible across tables"
        );
    }

    #[test]
    fn two_tables_built_with_different_seeds_place_some_key_differently() {
        let a = MultiChoiceHashtable::with_seeds(12, 2, [1, 2, 3, 4]);
        let b = MultiChoiceHashtable::with_seeds(12, 2, [5, 6, 7, 8]);

        assert_ne!(
            placements(&a, &KEYS),
            placements(&b, &KEYS),
            "if the seed did not reach the hasher, varying it cannot measure a noise floor"
        );
    }

    // Mock verifier for testing
    struct MockVerifier {
        entries: Vec<(Vec<u8>, Location, bool)>, // (key, location, is_deleted)
    }

    impl MockVerifier {
        fn new() -> Self {
            Self {
                entries: Vec::new(),
            }
        }

        fn add(&mut self, key: &[u8], location: Location, deleted: bool) {
            self.entries.push((key.to_vec(), location, deleted));
        }
    }

    /// Verifier that reproduces the stale-location false-absent race
    /// deterministically, with no scheduler involvement.
    ///
    /// `TieredCache::cas` publishes a new value by swapping the slot to the
    /// new location *first* and marking the superseded item deleted
    /// *second*. A reader that loaded the slot word before the swap and
    /// verifies after the delete-mark compares against a location that is
    /// no longer published, sees a deleted item, and — because `verify`
    /// answers a bare `bool` — cannot distinguish "this slot holds a
    /// different key" from "I looked at the wrong place". It concludes the
    /// key is absent while the key is live in that very slot.
    ///
    /// This verifier performs that publish from inside its own `verify`
    /// call, which is exactly where the racing writer would land.
    struct RacingPublishVerifier {
        key: Vec<u8>,
        old_location: Location,
        new_location: Location,
        table: std::sync::Mutex<Option<std::sync::Arc<MultiChoiceHashtable>>>,
        raced: std::sync::atomic::AtomicBool,
    }

    impl KeyVerifier for RacingPublishVerifier {
        fn verify(&self, key: &[u8], location: Location, allow_deleted: bool) -> bool {
            if key == self.key.as_slice() && location == self.old_location {
                // First look at the stale location: run the concurrent
                // publish now, then answer as the segment would once the
                // superseded item is delete-marked.
                if !self.raced.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    let table = self.table.lock().unwrap().clone().unwrap();
                    assert!(
                        table.cas_location(&self.key, self.old_location, self.new_location, true,),
                        "precondition: the racing publish must land, or the \
                         test is not exercising the stale-location window"
                    );
                }
                // The superseded item is now delete-marked.
                return allow_deleted;
            }
            // The live item at the new location.
            key == self.key.as_slice() && location == self.new_location
        }
    }

    /// Verifier that recognizes exactly one (key, location) pair as live.
    struct StaticVerifier {
        key: Vec<u8>,
        location: Location,
    }

    impl KeyVerifier for StaticVerifier {
        fn verify(&self, key: &[u8], location: Location, _allow_deleted: bool) -> bool {
            key == self.key.as_slice() && location == self.location
        }
    }

    /// Verifier whose location is our key wearing a tombstone, with the
    /// publish that supersedes it landing only after a few probes.
    ///
    /// This is the A→B→A shape: the slot word still reads the old location,
    /// so a location+tag comparison alone would call the mismatch
    /// authoritative. Only the `allow_deleted` re-probe distinguishes "our
    /// key, tombstoned, publish in flight" from "some other key lives here".
    struct DelayedPublishVerifier {
        key: Vec<u8>,
        old_location: Location,
        new_location: Location,
        table: std::sync::Mutex<Option<std::sync::Arc<MultiChoiceHashtable>>>,
        probes: std::sync::atomic::AtomicU32,
        publish_after: u32,
    }

    impl KeyVerifier for DelayedPublishVerifier {
        fn verify(&self, key: &[u8], location: Location, allow_deleted: bool) -> bool {
            if key == self.key.as_slice() && location == self.old_location {
                let n = self
                    .probes
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                    + 1;
                if n == self.publish_after {
                    let table = self.table.lock().unwrap().clone().unwrap();
                    assert!(
                        table.cas_location(&self.key, self.old_location, self.new_location, true),
                        "the delayed publish must land"
                    );
                }
                // Our key, tombstoned: absent to a live-only lookup, present
                // to one that accepts tombstones.
                return allow_deleted;
            }
            key == self.key.as_slice() && location == self.new_location
        }
    }

    /// An unchanged slot is not on its own proof of a real key mismatch. If
    /// the item it points at is our key with a tombstone, a publish is in
    /// flight -- writers move the slot before delete-marking -- so the scan
    /// must wait for it rather than answer absent.
    #[test]
    fn tombstoned_self_is_not_an_authoritative_mismatch() {
        use std::sync::Arc as StdArc;

        let table = StdArc::new(MultiChoiceHashtable::new(8));
        let key = b"counter".to_vec();
        let old_location = Location::new(0x1000);
        let new_location = Location::new(0x2000);

        let seed = StaticVerifier {
            key: key.clone(),
            location: old_location,
        };
        assert!(table.insert(&key, old_location, &seed).unwrap().is_empty());

        let verifier = DelayedPublishVerifier {
            key: key.clone(),
            old_location,
            new_location,
            table: std::sync::Mutex::new(Some(StdArc::clone(&table))),
            probes: std::sync::atomic::AtomicU32::new(0),
            // Land the publish after the first poll's pair of probes, so the
            // scan must actually poll rather than see it immediately.
            publish_after: 3,
        };

        assert!(
            table.contains(&key, &verifier),
            "a tombstone at a not-yet-moved slot was treated as a different \
             key, reporting a live key absent"
        );
        assert!(
            verifier.probes.load(std::sync::atomic::Ordering::SeqCst) >= 3,
            "the delayed-publish window was never exercised"
        );
    }

    /// Verifier that walks a key through many successive locations, each
    /// one costing a tombstone poll before its publish is observed.
    ///
    /// This is the shape that catches a tombstone budget scoped to the whole
    /// lookup rather than to one publish: every generation spends a poll, so
    /// a cumulative counter runs out and answers absent for a key that is
    /// live and visibly moving.
    struct WalkingPublishVerifier {
        key: Vec<u8>,
        table: std::sync::Mutex<Option<std::sync::Arc<MultiChoiceHashtable>>>,
        /// Locations the key occupies, in order.
        stops: Vec<Location>,
        /// How far along `stops` the published entry currently is.
        published: std::sync::atomic::AtomicUsize,
        /// Probes seen against the current stop.
        probes_here: std::sync::atomic::AtomicU32,
    }

    impl KeyVerifier for WalkingPublishVerifier {
        fn verify(&self, key: &[u8], location: Location, allow_deleted: bool) -> bool {
            use std::sync::atomic::Ordering as O;
            if key != self.key.as_slice() {
                return false;
            }
            let idx = self.published.load(O::SeqCst);
            let current = self.stops[idx];

            if location == current {
                // The live entry, once it has stopped moving.
                if idx == self.stops.len() - 1 {
                    return true;
                }
                // Still walking: this stop reads as our key, tombstoned.
                //
                // Advance on the *fourth* probe, not the second. A scan
                // iteration spends two probes (the live check, then the
                // tombstone re-probe) before it re-reads the slot, so
                // publishing on probe 2 would move the slot before that
                // re-read and the poll branch would never run. Letting one
                // whole iteration find the slot unchanged is what spends a
                // tombstone poll per hop -- which is the accounting this
                // test exists to pin.
                if self.probes_here.fetch_add(1, O::SeqCst) + 1 >= 4 {
                    self.probes_here.store(0, O::SeqCst);
                    let table = self.table.lock().unwrap().clone().unwrap();
                    assert!(
                        table.cas_location(&self.key, current, self.stops[idx + 1], true),
                        "each hop of the walk must land"
                    );
                    self.published.store(idx + 1, O::SeqCst);
                }
                return allow_deleted;
            }
            false
        }
    }

    /// A key relocating through more generations than the tombstone budget
    /// must still be found. The budget bounds one publish landing, not the
    /// key's whole relocation history.
    #[test]
    fn relocation_walk_longer_than_the_tombstone_budget_is_still_found() {
        use std::sync::Arc as StdArc;
        use std::sync::atomic::{AtomicU32, AtomicUsize};

        let table = StdArc::new(MultiChoiceHashtable::new(8));
        let key = b"walker".to_vec();

        // Comfortably more hops than MAX_TOMBSTONE_POLLS.
        let stops: Vec<Location> = (1..=20).map(|i| Location::new(0x1000 * i)).collect();

        let seed = StaticVerifier {
            key: key.clone(),
            location: stops[0],
        };
        let _ = table.insert(&key, stops[0], &seed).unwrap();

        let verifier = WalkingPublishVerifier {
            key: key.clone(),
            table: std::sync::Mutex::new(Some(StdArc::clone(&table))),
            stops: stops.clone(),
            published: AtomicUsize::new(0),
            probes_here: AtomicU32::new(0),
        };

        assert!(
            table.contains(&key, &verifier),
            "a key that relocated through more hops than the tombstone budget \
             was reported absent -- the budget is accumulating across \
             relocations instead of bounding one publish"
        );
        assert!(
            verifier.published.load(std::sync::atomic::Ordering::SeqCst) > 8,
            "the walk did not exceed the tombstone budget, so this test would \
             not have caught a cumulative counter"
        );
    }

    /// The bounded side of the same rule: a slot that keeps publishing a
    /// tombstone of our key really is a deleted key, and must be reported
    /// absent rather than polled forever.
    #[test]
    fn stable_tombstone_reports_absent() {
        use std::sync::Arc as StdArc;

        let table = StdArc::new(MultiChoiceHashtable::new(8));
        let key = b"gone".to_vec();
        let location = Location::new(0x3000);

        let seed = StaticVerifier {
            key: key.clone(),
            location,
        };
        let _ = table.insert(&key, location, &seed).unwrap();

        // Never publishes: `allow_deleted` matches, live lookups do not.
        struct TombstoneVerifier {
            key: Vec<u8>,
            location: Location,
        }
        impl KeyVerifier for TombstoneVerifier {
            fn verify(&self, key: &[u8], location: Location, allow_deleted: bool) -> bool {
                key == self.key.as_slice() && location == self.location && allow_deleted
            }
        }

        let verifier = TombstoneVerifier {
            key: key.clone(),
            location,
        };
        assert!(
            !table.contains(&key, &verifier),
            "a settled tombstone must read as absent"
        );
    }

    /// A lookup that races a publish must not report the key absent: the
    /// key is live in the slot the whole time, only its location moves.
    #[test]
    fn stale_location_verify_does_not_report_false_absent() {
        use std::sync::Arc as StdArc;

        let table = StdArc::new(MultiChoiceHashtable::new(8));
        let key = b"counter".to_vec();
        let old_location = Location::new(0x1000);
        let new_location = Location::new(0x2000);

        let seed = StaticVerifier {
            key: key.clone(),
            location: old_location,
        };
        let _ = table.insert(&key, old_location, &seed).unwrap();

        let racer = RacingPublishVerifier {
            key: key.clone(),
            old_location,
            new_location,
            table: std::sync::Mutex::new(Some(StdArc::clone(&table))),
            raced: std::sync::atomic::AtomicBool::new(false),
        };

        assert!(
            table.contains(&key, &racer),
            "contains() reported a live key absent after a publish moved its \
             location mid-verify"
        );

        // Precondition: the race actually happened. Without this the test
        // could pass vacuously if the scan never visited the stale location.
        assert!(
            racer.raced.load(std::sync::atomic::Ordering::SeqCst),
            "the stale-location window was never exercised"
        );
    }

    /// An entry must never pack to the all-zero word, which every slot scan
    /// reads as "empty".
    ///
    /// `pack(tag, freq, location)` is `(tag << 52) | (freq << 44) | location`.
    /// With tag 0, freq 0 and location 0 that is exactly zero, so the entry is
    /// stored and then read back as an empty slot: `insert` reports success and
    /// `lookup` can never find the key again.
    ///
    /// Location 0 is the first item in a fresh pool for every backend --
    /// `ItemLocation::new(layout, 0, 0, 0, 0)` and slab's (class 0, slab 0,
    /// slot 0) are both raw 0 -- and freq starts at 0, so the condition reduces
    /// to `tag == 0`: 1 key in 4096. This surfaced as slab's `get` returning
    /// None right after a successful `set`, measured at 8 misses per 32000
    /// operations (0.025%, against 1/4096 = 0.0244%).
    #[test]
    fn tag_zero_is_reserved_so_no_live_entry_packs_to_zero() {
        // The tag occupies the top bits, so a non-zero tag alone guarantees a
        // non-zero word whatever freq and location hold.
        for h in 0..200_000u64 {
            // Sweep the bits tag_from_hash actually reads.
            let hash = h << 32;
            let tag = MultiChoiceHashtable::tag_from_hash(hash);
            assert_ne!(tag, 0, "tag_from_hash({hash:#x}) returned the reserved 0");
            assert_ne!(
                Hashbucket::pack(tag, 0, Location::new(0)),
                0,
                "an entry packed to the empty-slot sentinel"
            );
        }
    }

    /// End-to-end companion: a key whose raw tag is 0, stored at location 0,
    /// must still be findable.
    ///
    /// "probe2491" is such a key under the fixed test seed -- it was the first
    /// one found when this bug was isolated. Proven red by reverting
    /// `tag_from_hash` to `((hash >> 32) & 0xFFF)`.
    #[test]
    fn a_raw_tag_zero_key_at_location_zero_is_findable() {
        struct Yes;
        impl KeyVerifier for Yes {
            fn verify(&self, _k: &[u8], _l: Location, _d: bool) -> bool {
                true
            }
        }

        let ht = MultiChoiceHashtable::new(10);
        // Precondition: this key really does have raw tag 0, so the test cannot
        // decay into asserting something trivial if the seed ever changes.
        let raw_tag = ((ht.hash_key(b"probe2491") >> 32) & 0xFFF) as u16;
        assert_eq!(
            raw_tag, 0,
            "probe2491 no longer has raw tag 0; pick a new key"
        );

        let _ = ht.insert(b"probe2491", Location::new(0), &Yes).unwrap();
        assert!(
            ht.lookup(b"probe2491", &Yes).is_some(),
            "a raw-tag-0 key at location 0 is invisible"
        );
    }

    impl KeyVerifier for MockVerifier {
        fn verify(&self, key: &[u8], location: Location, allow_deleted: bool) -> bool {
            self.entries.iter().any(|(k, loc, deleted)| {
                k == key && *loc == location && (allow_deleted || !deleted)
            })
        }
    }

    /// `insert` must never leave two live entries for one key — not even
    /// single-threaded.
    ///
    /// `insert` walks its choice buckets one at a time and runs ALL THREE of
    /// `try_link_in_bucket`'s passes (replace-existing, claim-empty,
    /// evict-ghost) in each bucket before it looks at the next one. So a free
    /// slot in the first-choice bucket is claimed before the key's live entry
    /// in the second-choice bucket is ever examined, and the table ends up
    /// holding the key twice.
    ///
    /// No concurrency is involved: the key lands in its second-choice bucket
    /// because the first was full at the time, the first-choice bucket later
    /// frees a slot, and the next SET for that key duplicates it. A subsequent
    /// DELETE unlinks one entry and leaves the other, so the key comes back
    /// from the dead with a stale value.
    #[test]
    fn insert_does_not_duplicate_a_key_living_in_its_second_choice_bucket() {
        let ht = MultiChoiceHashtable::new(4);
        let key = b"subject";
        let hash = ht.hash_key(key);
        let tag = MultiChoiceHashtable::tag_from_hash(hash);
        let choices = ht.bucket_indices(hash);
        let (first, second) = (choices[0], choices[1]);
        assert_ne!(first, second, "the key must have two distinct choices");

        // Fill the first-choice bucket with entries belonging to some other
        // key, so the subject cannot land there. A different tag keeps them
        // from ever matching the subject's scans.
        let other_tag = tag ^ 0xFFF;
        for slot in 0..Hashbucket::NUM_ITEM_SLOTS {
            ht.bucket(first).items[slot].store(
                Hashbucket::pack(other_tag, 1, Location::new(0x100 + slot as u64)),
                Ordering::Release,
            );
        }

        let old_location = Location::new(1);
        let new_location = Location::new(2);

        let mut verifier = MockVerifier::new();
        verifier.add(key, old_location, false);
        verifier.add(key, new_location, false);

        // The subject is forced into its second-choice bucket.
        <MultiChoiceHashtable as Hashtable>::insert_if_absent(&ht, key, old_location, &verifier)
            .expect("the second-choice bucket has room");
        assert!(
            ht.bucket(second).items.iter().any(|s| {
                let p = s.load(Ordering::Acquire);
                p != 0 && Hashbucket::tag(p) == tag
            }),
            "precondition: the subject must live in its second-choice bucket"
        );

        // The first-choice bucket frees a slot, as it would when an unrelated
        // key is evicted or deleted.
        ht.bucket(first).items[0].store(0, Ordering::Release);

        // A new SET for the subject. This must REPLACE the live entry, and
        // return it for the caller to retire.
        let displaced =
            <MultiChoiceHashtable as Hashtable>::insert(&ht, key, new_location, &verifier)
                .expect("insert must succeed");
        assert_eq!(
            displaced.locations().collect::<Vec<_>>(),
            [old_location],
            "the insert must return the entry it replaced"
        );

        let live = choices[..2]
            .iter()
            .flat_map(|&b| ht.bucket(b).items.iter())
            .filter(|s| {
                let p = s.load(Ordering::Acquire);
                p != 0 && !Hashbucket::is_ghost(p) && Hashbucket::tag(p) == tag
            })
            .count();
        assert_eq!(
            live, 1,
            "insert published a duplicate entry for the subject"
        );

        // The symptom that matters: a delete must actually delete.
        <MultiChoiceHashtable as Hashtable>::remove(&ht, key, new_location);
        assert!(
            <MultiChoiceHashtable as Hashtable>::lookup(&ht, key, &verifier).is_none(),
            "the deleted key came back from the dead"
        );
    }

    #[test]
    fn test_pack_basic() {
        let tag = 0xABC;
        let freq = 42;
        let location = Location::new(0x123_4567_89AB);

        let packed = Hashbucket::pack(tag, freq, location);

        assert_eq!(Hashbucket::tag(packed), tag);
        assert_eq!(Hashbucket::freq(packed), freq);
        assert_eq!(Hashbucket::location(packed), location);
    }

    #[test]
    fn test_pack_max_values() {
        let tag = 0xFFF;
        let freq = 0x7F;
        let location = Location::new(Location::MAX_RAW - 1); // Not ghost

        let packed = Hashbucket::pack(tag, freq, location);

        assert_eq!(Hashbucket::tag(packed), tag);
        assert_eq!(Hashbucket::freq(packed), freq);
        assert_eq!(Hashbucket::location(packed), location);
        assert!(!Hashbucket::is_ghost(packed));
    }

    #[test]
    fn test_ghost_entries() {
        let tag = 0x123;
        let freq = 50;

        let ghost = Hashbucket::pack_ghost(tag, freq);

        assert!(Hashbucket::is_ghost(ghost));
        assert_eq!(Hashbucket::tag(ghost), tag);
        assert_eq!(Hashbucket::freq(ghost), freq);
        assert!(Hashbucket::location(ghost).is_ghost());
    }

    #[test]
    fn test_to_ghost() {
        let packed = Hashbucket::pack(0x456, 75, Location::new(1000));
        let ghost = Hashbucket::to_ghost(packed);

        assert!(Hashbucket::is_ghost(ghost));
        assert_eq!(Hashbucket::tag(ghost), 0x456);
        assert_eq!(Hashbucket::freq(ghost), 75);
    }

    #[test]
    fn test_hashtable_creation() {
        // Default is 2-choice
        let ht = MultiChoiceHashtable::new(10);
        assert_eq!(ht.num_buckets(), 1024);
        assert_eq!(ht.num_choices(), 2);

        // Test various choice counts
        let ht1 = MultiChoiceHashtable::with_choices(10, 1);
        assert_eq!(ht1.num_choices(), 1);

        let ht3 = MultiChoiceHashtable::with_choices(10, 3);
        assert_eq!(ht3.num_choices(), 3);

        let ht8 = MultiChoiceHashtable::with_choices(10, 8);
        assert_eq!(ht8.num_choices(), 8);
    }

    #[test]
    fn test_insert_and_lookup() {
        let ht = MultiChoiceHashtable::new(10);
        let mut verifier = MockVerifier::new();

        let location = Location::new(12345);
        verifier.add(b"test", location, false);

        let result = ht.insert(b"test", location, &verifier);
        assert!(result.is_ok());
        assert!(result.unwrap().is_empty());

        let lookup = ht.lookup(b"test", &verifier);
        assert!(lookup.is_some());
        let (loc, freq) = lookup.unwrap();
        assert_eq!(loc, location);
        // An insert is not a read; this lookup reports the count before it.
        assert_eq!(freq, 0);
    }

    /// `insert_pinned` and `update_if_present_pinned` call `pin` while the
    /// entry still names the location being replaced.
    #[test]
    fn pin_runs_while_the_replaced_entry_is_still_published() {
        let ht = MultiChoiceHashtable::new(10);
        let mut verifier = MockVerifier::new();
        let (a, b, c) = (Location::new(1), Location::new(2), Location::new(3));
        for location in [a, b, c] {
            verifier.add(b"k", location, false);
        }
        let _ = ht.insert(b"k", a, &verifier).unwrap();

        let (old, published) = ht
            .insert_pinned(
                b"k",
                b,
                &verifier,
                |old| ht.get_item_frequency(b"k", old).is_some(),
                |_| Some(false),
            )
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        assert_eq!(old, a);
        assert!(published, "insert_pinned pinned after replacing the entry");

        let (old, published) = ht
            .update_if_present_pinned(
                b"k",
                c,
                &verifier,
                |old| ht.get_item_frequency(b"k", old).is_some(),
                |_| Some(false),
            )
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        assert_eq!(old, b);
        assert!(
            published,
            "update_if_present_pinned pinned after replacing the entry"
        );
    }

    #[test]
    fn test_insert_if_absent() {
        let ht = MultiChoiceHashtable::new(10);
        let mut verifier = MockVerifier::new();

        let location1 = Location::new(100);
        let location2 = Location::new(200);
        verifier.add(b"test", location1, false);
        verifier.add(b"test", location2, false);

        let result = ht.insert_if_absent(b"test", location1, &verifier);
        assert!(result.is_ok());

        let result = ht.insert_if_absent(b"test", location2, &verifier);
        assert!(matches!(result, Err(CacheError::KeyExists)));
    }

    #[test]
    fn test_update_if_present() {
        let ht = MultiChoiceHashtable::new(10);
        let mut verifier = MockVerifier::new();

        let location1 = Location::new(100);
        let location2 = Location::new(200);
        verifier.add(b"test", location1, false);
        verifier.add(b"test", location2, false);

        // Try to update non-existent key
        let result = ht.update_if_present(b"test", location2, &verifier);
        assert!(matches!(result, Err(CacheError::KeyNotFound)));

        // Insert first
        let _ = ht.insert(b"test", location1, &verifier).unwrap();

        // Now update should work
        let result = ht.update_if_present(b"test", location2, &verifier);
        assert_eq!(result.unwrap().locations().collect::<Vec<_>>(), [location1]);
    }

    #[test]
    fn test_remove() {
        let ht = MultiChoiceHashtable::new(10);
        let mut verifier = MockVerifier::new();

        let location = Location::new(12345);
        verifier.add(b"test", location, false);

        let _ = ht.insert(b"test", location, &verifier).unwrap();

        assert!(ht.contains(b"test", &verifier));
        assert!(ht.remove(b"test", location));
        assert!(!ht.contains(b"test", &verifier));
    }

    #[test]
    fn test_convert_to_ghost() {
        let ht = MultiChoiceHashtable::new(10);
        let mut verifier = MockVerifier::new();

        let location = Location::new(12345);
        verifier.add(b"test", location, false);

        let _ = ht.insert(b"test", location, &verifier).unwrap();

        // Lookup to increase frequency
        for _ in 0..5 {
            ht.lookup(b"test", &verifier);
        }

        // Convert to ghost
        assert!(ht.convert_to_ghost(b"test", location));

        // Should not be found via normal lookup
        assert!(!ht.contains(b"test", &verifier));

        // But ghost frequency should be preserved
        let ghost_freq = ht.get_ghost_frequency(b"test");
        assert!(ghost_freq.is_some());
        assert!(ghost_freq.unwrap() > 1);
    }

    #[test]
    fn test_cas_location() {
        let ht = MultiChoiceHashtable::new(10);
        let mut verifier = MockVerifier::new();

        let location1 = Location::new(100);
        let location2 = Location::new(200);
        verifier.add(b"test", location1, false);
        verifier.add(b"test", location2, false);

        let _ = ht.insert(b"test", location1, &verifier).unwrap();

        // CAS with correct old location should succeed
        assert!(ht.cas_location(b"test", location1, location2, true));

        // Verify new location
        let lookup = ht.lookup(b"test", &verifier);
        assert!(lookup.is_some());
        assert_eq!(lookup.unwrap().0, location2);
    }

    #[test]
    fn test_get_frequency() {
        let ht = MultiChoiceHashtable::new(10);
        let mut verifier = MockVerifier::new();

        let location = Location::new(12345);
        verifier.add(b"test", location, false);

        // Key doesn't exist
        assert!(ht.get_frequency(b"test", &verifier).is_none());

        // Insert and check frequency
        let _ = ht.insert(b"test", location, &verifier).unwrap();

        let freq = ht.get_frequency(b"test", &verifier);
        assert_eq!(freq, Some(0), "an insert is not a read");
    }

    #[test]
    fn test_lookup_nonexistent() {
        let ht = MultiChoiceHashtable::new(10);
        let verifier = MockVerifier::new();

        assert!(ht.lookup(b"nonexistent", &verifier).is_none());
    }

    #[test]
    fn test_lookup_miss_increments_ghost_frequency() {
        let ht = MultiChoiceHashtable::new(10);
        let mut verifier = MockVerifier::new();

        let location = Location::new(100);
        verifier.add(b"key", location, false);

        // Insert and convert to ghost with freq=0
        let _ = ht.insert(b"key", location, &verifier).unwrap();

        // Fresh insert has freq >= 1, so read the baseline
        let freq_before_ghost = ht.get_frequency(b"key", &verifier).unwrap();

        assert!(ht.convert_to_ghost(b"key", location));

        let ghost_freq_before = ht.get_ghost_frequency(b"key").unwrap();
        assert_eq!(ghost_freq_before, freq_before_ghost);

        // Lookup misses on ghost but should increment ghost frequency
        assert!(ht.lookup(b"key", &verifier).is_none());

        let ghost_freq_after = ht.get_ghost_frequency(b"key").unwrap();
        assert!(
            ghost_freq_after > ghost_freq_before,
            "ghost freq should increase: before={}, after={}",
            ghost_freq_before,
            ghost_freq_after
        );
    }

    #[test]
    fn test_contains_nonexistent() {
        let ht = MultiChoiceHashtable::new(10);
        let verifier = MockVerifier::new();

        assert!(!ht.contains(b"nonexistent", &verifier));
    }

    #[test]
    fn test_remove_nonexistent() {
        let ht = MultiChoiceHashtable::new(10);

        let location = Location::new(12345);
        assert!(!ht.remove(b"nonexistent", location));
    }

    #[test]
    fn test_cas_location_wrong_old() {
        let ht = MultiChoiceHashtable::new(10);
        let mut verifier = MockVerifier::new();

        let location1 = Location::new(100);
        let wrong_old = Location::new(999);
        let new_loc = Location::new(200);
        verifier.add(b"test", location1, false);

        let _ = ht.insert(b"test", location1, &verifier).unwrap();

        // Try CAS with wrong old location
        assert!(!ht.cas_location(b"test", wrong_old, new_loc, true));
    }

    #[test]
    fn test_insert_multiple_keys() {
        let ht = MultiChoiceHashtable::new(10);
        let mut verifier = MockVerifier::new();

        // Create multiple keys
        for i in 0..100 {
            let key = format!("key_{}", i);
            let location = Location::new(i as u64 * 1000);
            verifier.add(key.as_bytes(), location, false);
        }

        // Insert all keys
        for i in 0..100 {
            let key = format!("key_{}", i);
            let location = Location::new(i as u64 * 1000);
            let result = ht.insert(key.as_bytes(), location, &verifier);
            assert!(result.is_ok(), "Failed to insert key_{}", i);
        }

        // Verify all keys exist
        for i in 0..100 {
            let key = format!("key_{}", i);
            assert!(
                ht.contains(key.as_bytes(), &verifier),
                "key_{} not found",
                i
            );
        }
    }

    #[test]
    fn test_insert_overwrite() {
        let ht = MultiChoiceHashtable::new(10);
        let mut verifier = MockVerifier::new();

        let location1 = Location::new(100);
        let location2 = Location::new(200);
        verifier.add(b"test", location1, false);
        verifier.add(b"test", location2, false);

        // First insert
        let result = ht.insert(b"test", location1, &verifier);
        assert!(result.is_ok());
        assert!(result.unwrap().is_empty());

        // Second insert overwrites
        let result = ht.insert(b"test", location2, &verifier);
        assert!(result.is_ok());
        let old = result.unwrap();
        assert_eq!(old.locations().collect::<Vec<_>>(), vec![location1]);
    }

    /// `n` distinct keys whose single candidate bucket in a one-choice
    /// table is the same.
    fn keys_in_one_bucket(ht: &MultiChoiceHashtable, n: usize) -> Vec<Vec<u8>> {
        let bucket_of = |key: &[u8]| ht.bucket_indices(ht.hash_key(key))[0];
        let target = bucket_of(b"k0");
        (0..)
            .map(|i: u32| format!("k{i}").into_bytes())
            .filter(|key| bucket_of(key) == target)
            .take(n)
            .collect()
    }

    /// A one-choice table whose only candidate bucket for `keys[..8]` is
    /// full, each key `keys[i]` at location `i + 1`.
    fn full_bucket(keys: &[Vec<u8>]) -> (MultiChoiceHashtable, MockVerifier) {
        let ht = MultiChoiceHashtable::with_choices(4, 1);
        let mut verifier = MockVerifier::new();
        for (i, key) in keys.iter().enumerate() {
            verifier.add(key, Location::new(i as u64 + 1), false);
        }
        for (i, key) in keys[..8].iter().enumerate() {
            let displaced = ht
                .insert(key, Location::new(i as u64 + 1), &verifier)
                .expect("the bucket has room");
            assert!(displaced.is_empty());
        }
        (ht, verifier)
    }

    /// A key whose candidate buckets are full of live entries evicts the
    /// one with the lowest frequency, reports it as evicted, and pins it
    /// with `pin_evicted`, not `pin`.
    #[test]
    fn an_insert_into_a_full_bucket_evicts_its_coldest_entry() {
        let ht = MultiChoiceHashtable::with_choices(4, 1);
        let keys = keys_in_one_bucket(&ht, 9);
        let (ht, verifier) = full_bucket(&keys);
        // Read every key but the fourth, so it alone has frequency 0.
        for (i, key) in keys[..8].iter().enumerate() {
            if i != 3 {
                assert!(ht.lookup(key, &verifier).is_some());
            }
        }

        let mut pinned = Vec::new();
        let mut pinned_evicted = Vec::new();
        let displaced = ht
            .insert_pinned(
                &keys[8],
                Location::new(9),
                &verifier,
                |location| pinned.push(location),
                |location| {
                    pinned_evicted.push(location);
                    Some(())
                },
            )
            .expect("a full bucket evicts rather than refusing");

        assert_eq!(displaced.evicted(), Some(Location::new(4)));
        assert_eq!(
            displaced.locations().collect::<Vec<_>>(),
            [Location::new(4)]
        );
        assert!(pinned.is_empty(), "the evicted entry is not the key's own");
        assert_eq!(pinned_evicted, [Location::new(4)]);
        assert!(ht.lookup(&keys[3], &verifier).is_none());
        assert_eq!(
            ht.lookup(&keys[8], &verifier).map(|(location, _)| location),
            Some(Location::new(9))
        );
        for (i, key) in keys[..8].iter().enumerate() {
            assert_eq!(ht.contains(key, &verifier), i != 3, "key {i}");
        }
    }

    /// Replacing a key's own entry in a full bucket evicts nothing.
    #[test]
    fn an_overwrite_in_a_full_bucket_evicts_nothing() {
        let ht = MultiChoiceHashtable::with_choices(4, 1);
        let keys = keys_in_one_bucket(&ht, 8);
        let (ht, mut verifier) = full_bucket(&keys);
        verifier.add(&keys[0], Location::new(100), false);

        let displaced = ht
            .insert(&keys[0], Location::new(100), &verifier)
            .expect("overwrite");
        assert_eq!(displaced.evicted(), None);
        assert_eq!(
            displaced.locations().collect::<Vec<_>>(),
            [Location::new(1)]
        );
    }

    /// ADD into a full bucket: the plain form still refuses, the pinned
    /// form evicts the coldest entry and returns it, and an ADD of a key
    /// that is present evicts nothing.
    #[test]
    fn an_add_into_a_full_bucket_evicts_only_through_the_pinned_form() {
        let ht = MultiChoiceHashtable::with_choices(4, 1);
        let keys = keys_in_one_bucket(&ht, 9);
        let (ht, verifier) = full_bucket(&keys);
        for key in &keys[1..8] {
            assert!(ht.lookup(key, &verifier).is_some());
        }

        assert_eq!(
            ht.insert_if_absent(&keys[8], Location::new(9), &verifier),
            Err(CacheError::HashTableFull)
        );
        let (result, displaced) =
            ht.insert_if_absent_pinned(&keys[1], Location::new(2), &verifier, |_| Some(()));
        assert_eq!(result, Err(CacheError::KeyExists));
        assert!(displaced.is_empty());

        let (result, displaced) =
            ht.insert_if_absent_pinned(&keys[8], Location::new(9), &verifier, Some);
        assert_eq!(result, Ok(()));
        assert_eq!(displaced.evicted(), Some(Location::new(1)));
        assert_eq!(
            displaced.into_iter().collect::<Vec<_>>(),
            [(Location::new(1), Location::new(1))]
        );
        assert!(ht.lookup(&keys[0], &verifier).is_none());
        assert!(ht.lookup(&keys[8], &verifier).is_some());
    }

    /// An ADD's eviction does not take an entry holding the ADD's own key,
    /// which a concurrent write can publish after the ADD found the key
    /// absent: it reports `KeyExists` and changes nothing.
    #[test]
    fn an_add_eviction_does_not_evict_its_own_key() {
        let ht = MultiChoiceHashtable::with_choices(4, 1);
        let keys = keys_in_one_bucket(&ht, 8);
        let (ht, verifier) = full_bucket(&keys);
        // Every entry but the first is read, so the first is the coldest.
        for key in &keys[1..8] {
            assert!(ht.lookup(key, &verifier).is_some());
        }
        let bucket = ht.bucket_indices(ht.hash_key(&keys[0]))[0];
        let tag = MultiChoiceHashtable::tag_from_hash(ht.hash_key(&keys[0]));
        let before: Vec<u64> = ht
            .bucket(bucket)
            .items
            .iter()
            .map(|s| s.load(Ordering::Relaxed))
            .collect();

        let mut pinned = 0;
        let outcome = ht.try_evict_lowest(
            &[bucket],
            Hashbucket::pack(tag, 0, Location::new(100)),
            &mut |_| {
                pinned += 1;
                Some(())
            },
            Some(&keys[0]),
            &verifier,
        );
        assert!(matches!(outcome, Eviction::Own(CacheError::KeyExists)));
        assert_eq!(pinned, 0);
        let after: Vec<u64> = ht
            .bucket(bucket)
            .items
            .iter()
            .map(|s| s.load(Ordering::Relaxed))
            .collect();
        assert_eq!(before, after);

        // Without `own_key` (SET) the same entry is replaced.
        let outcome = ht.try_evict_lowest(
            &[bucket],
            Hashbucket::pack(tag, 0, Location::new(100)),
            &mut |_| Some(()),
            None,
            &verifier,
        );
        assert!(matches!(
            outcome,
            Eviction::Evicted { location, .. } if location == Location::new(1)
        ));
    }

    /// An ADD that finds a second entry for its key after publishing
    /// withdraws its own, even when a reader bumped its frequency; one that
    /// finds its entry unlinked in favour of another slot's reports that
    /// another write took it, and one whose entry was replaced in place
    /// created the key.
    #[test]
    fn an_add_that_meets_a_duplicate_withdraws_unless_its_entry_was_taken() {
        let ht = MultiChoiceHashtable::with_choices(4, 1);
        let keys = keys_in_one_bucket(&ht, 1);
        let key = &keys[0];
        let choices = [ht.bucket_indices(ht.hash_key(key))[0]];
        let tag = MultiChoiceHashtable::tag_from_hash(ht.hash_key(key));
        let mut verifier = MockVerifier::new();
        let (other, add, replacer) = (Location::new(1), Location::new(2), Location::new(3));
        for location in [other, add, replacer] {
            verifier.add(key, location, false);
        }
        let slots = &ht.bucket(choices[0]).items;
        let settle = || ht.settle_add(key, tag, &choices, (choices[0], 1), add, &verifier);

        // Alone, the ADD keeps its entry.
        slots[1].store(Hashbucket::pack(tag, 3, add), Ordering::Relaxed);
        assert!(matches!(settle(), Settle::Kept));

        // The racing write's entry in slot 0, the ADD's in slot 1 with a
        // frequency bump applied after its publish.
        slots[0].store(Hashbucket::pack(tag, 0, other), Ordering::Relaxed);
        assert!(matches!(settle(), Settle::Withdrawn));
        assert_eq!(
            slots[1].load(Ordering::Relaxed),
            0,
            "the ADD's entry stayed"
        );
        assert_ne!(slots[0].load(Ordering::Relaxed), 0);

        // The ADD's entry already unlinked by a SET that kept another slot.
        assert!(matches!(settle(), Settle::Taken));

        // The ADD's entry overwritten in its slot, by a REPLACE say.
        slots[0].store(0, Ordering::Relaxed);
        slots[1].store(Hashbucket::pack(tag, 0, add), Ordering::Relaxed);
        assert_eq!(
            ht.update_if_present(key, replacer, &verifier)
                .unwrap()
                .locations()
                .collect::<Vec<_>>(),
            [add]
        );
        assert!(matches!(settle(), Settle::Kept));
        assert_ne!(slots[1].load(Ordering::Relaxed), 0);
    }

    /// Between its publish and its settle an ADD's entry is passed over by
    /// every search by key, whether it took a free slot or the key's ghost,
    /// and is found by the searches by location, which evictions use. Once
    /// the ADD returns, every search finds it.
    #[cfg(not(feature = "shuttle"))]
    #[test]
    fn searches_by_key_pass_over_an_add_until_it_settles() {
        use crate::segment::interpose;
        use std::cell::Cell;
        use std::rc::Rc;

        const KEY: &[u8] = b"key";
        let item = Location::new(1);
        for ghost in [false, true] {
            let ht = Rc::new(MultiChoiceHashtable::with_choices(4, 1));
            let mut verifier = MockVerifier::new();
            verifier.add(KEY, item, false);
            verifier.add(KEY, Location::new(2), false);
            let verifier = Rc::new(verifier);
            if ghost {
                ht.insert_if_absent(KEY, Location::new(2), &*verifier)
                    .unwrap();
                assert!(ht.convert_to_ghost(KEY, Location::new(2)));
            }
            let by_key = |ht: &MultiChoiceHashtable, verifier: &MockVerifier| {
                [
                    ht.lookup(KEY, verifier).is_some(),
                    ht.locate(KEY, verifier).is_some(),
                    ht.lookup_for_tracking(KEY, verifier).is_some(),
                    ht.get_frequency(KEY, verifier).is_some(),
                ]
            };
            let fired = Rc::new(Cell::new(false));
            let hook = interpose::install(Box::new({
                let (ht, verifier, fired) = (ht.clone(), verifier.clone(), fired.clone());
                move |phase| {
                    if phase == interpose::ADD_BEFORE_SETTLE {
                        fired.set(true);
                        assert_eq!(by_key(&ht, &verifier), [false; 4], "ghost: {ghost}");
                        assert!(ht.get_item_frequency(KEY, item).is_some());
                    }
                }
            }));
            ht.insert_if_absent(KEY, item, &*verifier).unwrap();
            drop(hook);
            assert!(fired.get());
            assert_eq!(by_key(&ht, &verifier), [true; 4], "ghost: {ghost}");
        }

        // Pass 5 of another insert can lower the frequency meanwhile.
        let unsettled = Hashbucket::pack(1, 5, item) | Hashbucket::UNSETTLED;
        assert!(Hashbucket::is_unsettled(Hashbucket::with_freq(
            unsettled, 4
        )));
    }

    /// Pass 5 skips an entry whose storage cannot be held and evicts the
    /// next coldest; with none it can hold, it changes nothing.
    #[test]
    fn an_eviction_skips_an_entry_it_cannot_hold() {
        let ht = MultiChoiceHashtable::with_choices(4, 1);
        let keys = keys_in_one_bucket(&ht, 9);
        let (ht, verifier) = full_bucket(&keys);
        // The first is the coldest, the second the next.
        for (i, key) in keys[..8].iter().enumerate() {
            for _ in 0..i.min(2) {
                assert!(ht.lookup(key, &verifier).is_some());
            }
        }
        let displaced = ht
            .insert_pinned(
                &keys[8],
                Location::new(9),
                &verifier,
                |_| (),
                |l| (l != Location::new(1)).then_some(()),
            )
            .expect("insert");
        assert_eq!(displaced.evicted(), Some(Location::new(2)));

        let bucket = ht.bucket_indices(ht.hash_key(&keys[8]))[0];
        let outcome = ht.try_evict_lowest(
            &[bucket],
            Hashbucket::pack(1, 0, Location::new(10)),
            &mut |_| None::<()>,
            None,
            &verifier,
        );
        assert!(matches!(outcome, Eviction::Retry));
    }

    /// A SET that evicted an entry, was told to publish again, and then
    /// meets an entry whose key is on disk still returns the evicted entry.
    #[test]
    fn a_set_that_publishes_again_returns_the_entry_it_evicted() {
        use crate::hashtable::Verdict;

        const UNREAD: u64 = 60;
        struct UnreadVerifier(MockVerifier);
        impl KeyVerifier for UnreadVerifier {
            fn verify(&self, key: &[u8], location: Location, allow_deleted: bool) -> bool {
                self.0.verify(key, location, allow_deleted)
            }
            fn check(&self, key: &[u8], location: Location, allow_deleted: bool) -> Verdict {
                if location == Location::new(UNREAD) {
                    Verdict::Unknown
                } else if self.0.verify(key, location, allow_deleted) {
                    Verdict::Match
                } else {
                    Verdict::Mismatch
                }
            }
        }
        let ht = MultiChoiceHashtable::with_choices(4, 1);
        let keys = keys_in_one_bucket(&ht, 9);
        let (ht, mut mock) = full_bucket(&keys);
        for key in &keys[1..8] {
            assert!(ht.lookup(key, &mock).is_some());
        }
        let key = &keys[8];
        let (own, add) = (Location::new(9), Location::new(50));
        mock.add(key, add, false);
        let verifier = UnreadVerifier(mock);
        let tag = MultiChoiceHashtable::tag_from_hash(ht.hash_key(key));
        let last = &ht.bucket(ht.bucket_indices(ht.hash_key(key))[0]).items[7];

        let displaced = ht
            .insert_pinned(
                key,
                own,
                &verifier,
                // The SET withdrew its entry, below the ADD's, and runs
                // again to replace the ADD's in place. Before it does, the
                // ADD withdraws and another write's entry, already on disk,
                // takes the slot.
                |location| {
                    if location == add {
                        last.store(
                            Hashbucket::pack(tag, 0, Location::new(UNREAD)),
                            Ordering::Release,
                        );
                    }
                },
                // While the SET evicts, an ADD publishes in the last slot.
                |_| {
                    last.store(Hashbucket::pack(tag, 0, add), Ordering::Release);
                    Some(())
                },
            )
            .expect("the SET published");
        assert_eq!(displaced.unresolved(), Some(Location::new(UNREAD)));
        assert_eq!(displaced.evicted(), Some(Location::new(1)));
        assert_eq!(
            displaced.locations().collect::<Vec<_>>(),
            [Location::new(1)]
        );
        assert!(ht.remove(key, own), "the SET's entry is published");
    }

    #[test]
    fn test_hashbucket_default() {
        let bucket = Hashbucket::default();
        for slot in &bucket.items {
            assert_eq!(slot.load(Ordering::Relaxed), 0);
        }
    }

    #[test]
    fn test_with_freq() {
        let packed = Hashbucket::pack(0x123, 10, Location::new(100));
        let updated = Hashbucket::with_freq(packed, 50);

        assert_eq!(Hashbucket::freq(updated), 50);
        assert_eq!(Hashbucket::tag(updated), 0x123);
        assert_eq!(Hashbucket::location(updated), Location::new(100));
    }

    /// The frequency generator must be seeded, and reach the ASFC branch.
    ///
    /// Above frequency 16 ASFC increments with probability 1/freq. That
    /// draw used to come from `rand::rng()`, so the cache's miss ratio
    /// moved between runs of one build on one workload with no way to pin
    /// it. Measured on cache-rs, which has the same construction: 0.0021 of
    /// miss-ratio spread remained even after its eviction draw was seeded.
    ///
    /// Driven past 16 deliberately -- below that every access counts and
    /// the draw is never consulted, so a fixture that stops short passes
    /// whether or not the generator is wired to anything.
    #[test]
    fn a_seeded_frequency_generator_makes_asfc_reproducible() {
        let climb = |seed: u64| -> u8 {
            let ht = MultiChoiceHashtable::new(10);
            ht.set_freq_seed(seed);
            let mut verifier = MockVerifier::new();
            let location = Location::new(4242);
            verifier.add(b"climber", location, false);
            let _ = ht.insert(b"climber", location, &verifier).expect("insert");
            for _ in 0..4000 {
                let _ = ht.lookup(b"climber", &verifier);
            }
            ht.get_frequency(b"climber", &verifier).expect("present")
        };

        let a = climb(1);
        assert!(
            a > 16,
            "the fixture must drive frequency past 16 or the probabilistic \
             branch is never reached: got {a}"
        );
        assert!(
            a < 127,
            "and must not saturate, or every seed agrees: got {a}"
        );
        assert_eq!(a, climb(1), "seed 1 gave two different frequencies");
        assert_ne!(
            a,
            climb(0xDEAD_BEEF),
            "two seeds gave the same frequency, so ASFC is not consulting \
             the seeded generator"
        );
    }

    #[test]
    fn test_try_update_freq_max() {
        let packed = Hashbucket::pack(0x123, 127, Location::new(100));
        // At max frequency, should return None
        assert!(Hashbucket::try_update_freq(packed, 127, 0).is_none());
    }

    #[test]
    fn test_try_update_freq_low() {
        let packed = Hashbucket::pack(0x123, 5, Location::new(100));
        // Low frequency always increments
        // Below 17 the draw is not consulted, so its value is arbitrary.
        let result = Hashbucket::try_update_freq(packed, 5, 0);
        assert!(result.is_some());
        let new_packed = result.unwrap();
        assert_eq!(Hashbucket::freq(new_packed), 6);
    }

    #[test]
    fn test_is_ghost_empty() {
        // Empty slot is not a ghost
        assert!(!Hashbucket::is_ghost(0));
    }

    #[test]
    fn test_is_ghost_live_entry() {
        let packed = Hashbucket::pack(0x123, 10, Location::new(100));
        assert!(!Hashbucket::is_ghost(packed));
    }

    #[test]
    fn test_ghost_resurrection() {
        let ht = MultiChoiceHashtable::new(10);
        let mut verifier = MockVerifier::new();

        let location1 = Location::new(100);
        let location2 = Location::new(200);
        verifier.add(b"test", location1, false);
        verifier.add(b"test", location2, false);

        // Insert key
        let _ = ht.insert(b"test", location1, &verifier).unwrap();

        // Access to build up frequency
        for _ in 0..10 {
            ht.lookup(b"test", &verifier);
        }

        // Get the frequency before converting to ghost
        let freq_before = ht.get_frequency(b"test", &verifier).unwrap();
        assert!(freq_before > 1);

        // Convert to ghost
        assert!(ht.convert_to_ghost(b"test", location1));

        // Verify ghost frequency is preserved
        let ghost_freq = ht.get_ghost_frequency(b"test");
        assert!(ghost_freq.is_some());
        assert_eq!(ghost_freq.unwrap(), freq_before);

        // Insert over the ghost - frequency should be preserved
        let result = ht.insert(b"test", location2, &verifier);
        assert!(result.is_ok());
        assert!(result.unwrap().is_empty()); // Ghost resurrection returns None

        // Verify the frequency was preserved
        let freq_after = ht.get_frequency(b"test", &verifier).unwrap();
        assert_eq!(freq_after, freq_before);
    }

    #[test]
    fn test_get_item_frequency() {
        let ht = MultiChoiceHashtable::new(10);
        let mut verifier = MockVerifier::new();

        let location = Location::new(12345);
        verifier.add(b"test", location, false);

        // Key doesn't exist
        assert!(ht.get_item_frequency(b"test", location).is_none());

        // Insert and check frequency by exact location
        let _ = ht.insert(b"test", location, &verifier).unwrap();

        let freq = ht.get_item_frequency(b"test", location);
        assert_eq!(freq, Some(0), "an insert is not a read");

        // Wrong location returns None
        let wrong_location = Location::new(99999);
        assert!(ht.get_item_frequency(b"test", wrong_location).is_none());
    }

    #[test]
    fn test_deleted_entry() {
        let ht = MultiChoiceHashtable::new(10);
        let mut verifier = MockVerifier::new();

        let location = Location::new(12345);
        verifier.add(b"test", location, true); // marked as deleted

        // Insert should still work (uses allow_deleted=true)
        let _ = ht.insert(b"test", location, &verifier).unwrap();

        // But lookup should not find it (uses allow_deleted=false)
        assert!(ht.lookup(b"test", &verifier).is_none());
        assert!(!ht.contains(b"test", &verifier));
    }
    /// A verifier that answers from a table of (location, verdict) and
    /// records every location passed to `unresolved`.
    struct VerdictTable {
        verdicts: std::sync::Mutex<std::collections::HashMap<u64, Verdict>>,
        unresolved: std::sync::Mutex<Vec<Location>>,
    }

    impl VerdictTable {
        fn new(entries: &[(Location, Verdict)]) -> Self {
            Self {
                verdicts: std::sync::Mutex::new(
                    entries.iter().map(|(l, v)| (l.as_raw(), *v)).collect(),
                ),
                unresolved: std::sync::Mutex::new(Vec::new()),
            }
        }

        fn set(&self, location: Location, verdict: Verdict) {
            self.verdicts
                .lock()
                .unwrap()
                .insert(location.as_raw(), verdict);
        }

        fn take_unresolved(&self) -> Vec<Location> {
            std::mem::take(&mut *self.unresolved.lock().unwrap())
        }
    }

    impl KeyVerifier for VerdictTable {
        fn verify(&self, key: &[u8], location: Location, allow_deleted: bool) -> bool {
            self.check(key, location, allow_deleted) == Verdict::Match
        }

        fn check(&self, _key: &[u8], location: Location, _allow_deleted: bool) -> Verdict {
            *self
                .verdicts
                .lock()
                .unwrap()
                .get(&location.as_raw())
                .unwrap_or(&Verdict::Mismatch)
        }

        fn unresolved(&self, location: Location) {
            self.unresolved.lock().unwrap().push(location);
        }
    }

    /// The live locations for `key`, found by trying to remove each of
    /// `candidates` and putting nothing back. Consumes the table's entries.
    fn live(ht: &MultiChoiceHashtable, key: &[u8], candidates: &[Location]) -> Vec<Location> {
        candidates
            .iter()
            .copied()
            .filter(|&location| ht.remove(key, location))
            .collect()
    }

    /// An entry whose key is `Unknown` stops every keyed operation before
    /// it changes anything: reads answer absent, writes return
    /// `KeyUnresolved`, and each reports the location.
    #[test]
    fn an_unknown_entry_stops_operations_without_changing_the_table() {
        let ht = MultiChoiceHashtable::new(4);
        let (old, new) = (Location::new(1), Location::new(2));
        let verifier = VerdictTable::new(&[(old, Verdict::Match), (new, Verdict::Match)]);
        let _ = ht.insert(b"k", old, &verifier).unwrap();
        verifier.set(old, Verdict::Unknown);

        assert_eq!(ht.lookup(b"k", &verifier), None);
        assert!(!ht.contains(b"k", &verifier));
        assert_eq!(ht.get_frequency(b"k", &verifier), None);
        assert_eq!(ht.lookup_for_tracking(b"k", &verifier), None);
        assert_eq!(
            ht.insert(b"k", new, &verifier),
            Err(CacheError::KeyUnresolved(old))
        );
        assert_eq!(
            ht.insert_if_absent(b"k", new, &verifier),
            Err(CacheError::KeyUnresolved(old))
        );
        assert_eq!(
            ht.update_if_present(b"k", new, &verifier),
            Err(CacheError::KeyUnresolved(old))
        );
        assert_eq!(verifier.take_unresolved(), vec![old; 7]);

        // Nothing changed: once the key is known, the old entry is there.
        verifier.set(old, Verdict::Match);
        assert_eq!(ht.lookup(b"k", &verifier).map(|(l, _)| l), Some(old));
        assert_eq!(live(&ht, b"k", &[old, new]), vec![old]);
    }

    /// Once the caller answers the unknown entry, the retried write
    /// replaces it.
    #[test]
    fn a_write_retried_after_resolution_replaces_the_entry() {
        let ht = MultiChoiceHashtable::new(4);
        let (old, new) = (Location::new(1), Location::new(2));
        let verifier = VerdictTable::new(&[(old, Verdict::Match), (new, Verdict::Match)]);
        let _ = ht.insert(b"k", old, &verifier).unwrap();
        verifier.set(old, Verdict::Unknown);
        assert_eq!(
            ht.insert(b"k", new, &verifier),
            Err(CacheError::KeyUnresolved(old))
        );

        verifier.set(old, Verdict::Match);
        let displaced = ht.insert(b"k", new, &verifier).unwrap();
        assert_eq!(displaced.locations().collect::<Vec<_>>(), vec![old]);
        assert_eq!(live(&ht, b"k", &[old, new]), vec![new]);
    }

    /// `resolve` leaves an unknown entry in place and reports it, then
    /// unlinks it once it is known to be a duplicate.
    #[test]
    fn resolve_reports_an_unknown_entry_and_resolves_it_when_known() {
        let ht = MultiChoiceHashtable::new(4);
        let (a, b) = (Location::new(1), Location::new(2));
        // Two entries for the key: each insert saw the other as a mismatch.
        let blind = VerdictTable::new(&[]);
        let _ = ht.insert(b"k", a, &blind).unwrap();
        let _ = ht.insert(b"k", b, &blind).unwrap();

        // Both unknown: nothing is unlinked, and one is reported.
        let verifier = VerdictTable::new(&[(a, Verdict::Unknown), (b, Verdict::Unknown)]);
        let displaced = ht.resolve(b"k", &verifier, |_| ());
        assert!(displaced.is_empty());
        assert!(displaced.unresolved().is_some());

        // Both known: exactly one is unlinked, the other kept.
        verifier.set(a, Verdict::Match);
        verifier.set(b, Verdict::Match);
        let displaced = ht.resolve(b"k", &verifier, |_| ());
        assert_eq!(displaced.len(), 1);
        assert_eq!(displaced.unresolved(), None);
        let unlinked = displaced.locations().next().unwrap();
        let kept: Vec<_> = live(&ht, b"k", &[a, b]);
        assert_eq!(kept.len(), 1);
        assert_ne!(kept[0], unlinked);
    }

    #[test]
    fn hashtable_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<MultiChoiceHashtable>();
    }

    #[test]
    fn default_and_unpinned_constructors_use_boxed_backing() {
        let default_ht = MultiChoiceHashtable::new(6);
        assert_eq!(default_ht.allocated_page_size(), None);
        assert_eq!(default_ht.num_buckets(), 64);

        let explicit_none =
            MultiChoiceHashtable::with_allocation(6, 2, HugepageSize::None, None).unwrap();
        assert_eq!(explicit_none.allocated_page_size(), None);
        assert_eq!(explicit_none.num_buckets(), 64);
    }

    #[test]
    fn hugepage_backed_hashtable_is_aligned_zeroed_operational_and_drops_cleanly() {
        let ht = MultiChoiceHashtable::with_allocation(6, 2, HugepageSize::TwoMegabyte, None)
            .expect("2MB hugepage allocation should succeed or fall back to regular pages");

        #[cfg(not(miri))]
        assert!(
            ht.allocated_page_size().is_some(),
            "hugepage request must use HugepageAllocation backing"
        );
        #[cfg(miri)]
        assert_eq!(ht.allocated_page_size(), None);

        // Every bucket is 64-byte aligned and zero-initialized.
        for i in 0..ht.num_buckets() {
            let bucket = ht.bucket(i);
            assert!(
                (bucket as *const Hashbucket).is_aligned(),
                "bucket {i} is not 64-byte aligned"
            );
            for slot in &bucket.items {
                assert_eq!(slot.load(Ordering::Relaxed), 0);
            }
        }

        // Move the table into an Arc and exercise full CRUD + clear + drop.
        let ht = std::sync::Arc::new(ht);
        let mut verifier = MockVerifier::new();
        for i in 0u64..128 {
            let key = format!("hp-key-{i}");
            let loc = Location::new(i + 1);
            verifier.add(key.as_bytes(), loc, false);
            let _ = ht
                .insert(key.as_bytes(), loc, &verifier)
                .expect("insert into hugepage-backed table");
        }
        for i in 0u64..128 {
            let key = format!("hp-key-{i}");
            let (loc, _) = ht
                .lookup(key.as_bytes(), &verifier)
                .expect("key must be found");
            assert_eq!(loc, Location::new(i + 1));
        }

        assert!(ht.remove(b"hp-key-0", Location::new(1)));
        assert!(ht.lookup(b"hp-key-0", &verifier).is_none());

        ht.clear();
        assert!(ht.lookup(b"hp-key-1", &verifier).is_none());
        drop(ht);
    }

    #[test]
    fn numa_node_allocation_wires_through_allocate_on_node() {
        let result = MultiChoiceHashtable::with_allocation(6, 2, HugepageSize::None, Some(0));

        #[cfg(target_os = "linux")]
        let ht = match result {
            Ok(ht) => ht,
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::Unsupported
                ) =>
            {
                return;
            }
            Err(e) => panic!("unexpected error binding hashtable to node 0: {e}"),
        };

        #[cfg(not(target_os = "linux"))]
        let ht = result.expect("non-Linux NUMA binding is a no-op over mmap");

        #[cfg(not(miri))]
        assert_eq!(ht.allocated_page_size(), Some(AllocatedPageSize::Regular));
        #[cfg(miri)]
        assert_eq!(ht.allocated_page_size(), None);
        assert_eq!(ht.numa_node(), Some(0));

        let mut verifier = MockVerifier::new();
        let loc = Location::new(42);
        verifier.add(b"numa-key", loc, false);
        let _ = ht.insert(b"numa-key", loc, &verifier).unwrap();
        assert_eq!(ht.lookup(b"numa-key", &verifier).map(|(l, _)| l), Some(loc));
    }

    #[test]
    fn with_seeds_and_allocation_reproduces_key_placement() {
        let seeds = [11u64, 22, 33, 44];
        let boxed = MultiChoiceHashtable::with_seeds(10, 2, seeds);
        let mapped = MultiChoiceHashtable::with_seeds_and_allocation(
            10,
            2,
            seeds,
            HugepageSize::TwoMegabyte,
            None,
        )
        .expect("seeded hugepage allocation");
        let other = MultiChoiceHashtable::with_seeds_and_allocation(
            10,
            2,
            [55, 66, 77, 88],
            HugepageSize::TwoMegabyte,
            None,
        )
        .expect("seeded hugepage allocation with different seed");

        assert_eq!(placements(&boxed, &KEYS), placements(&mapped, &KEYS));
        assert_ne!(placements(&mapped, &KEYS), placements(&other, &KEYS));
    }

    #[test]
    fn overflowing_power_returns_invalid_input_for_both_boxed_and_hugepage_paths() {
        for hugepage in [HugepageSize::None, HugepageSize::TwoMegabyte] {
            // 57: byte length exceeds isize::MAX. 58, 63: byte length
            // overflows usize. 64, 255: bucket count overflows usize.
            for power in [57u8, 58, 63, 64, 255] {
                let err = match MultiChoiceHashtable::with_allocation(power, 2, hugepage, None) {
                    Ok(_) => panic!("power={power} ({hugepage:?}) must fail with InvalidInput"),
                    Err(e) => e,
                };
                assert_eq!(
                    err.kind(),
                    std::io::ErrorKind::InvalidInput,
                    "power={power} ({hugepage:?}): {err}"
                );
            }
        }
    }

    /// `numa_node` must reach `mbind`: the bucket array reports `MPOL_BIND` to
    /// node 0 through `get_mempolicy(MPOL_F_ADDR)`.
    ///
    /// A kernel or sandbox that refuses either call skips the test, except on
    /// GitHub Actions, whose runners allow both.
    #[cfg(all(target_os = "linux", not(miri)))]
    #[test]
    fn numa_node_binds_bucket_memory_with_mpol_bind() {
        const MPOL_BIND: libc::c_int = 2;
        const MPOL_F_ADDR: libc::c_ulong = 1 << 1;
        const MASK_WORDS: usize = 16;

        let skippable = |e: &std::io::Error| {
            matches!(e.raw_os_error(), Some(libc::EPERM | libc::ENOSYS))
                && std::env::var_os("GITHUB_ACTIONS").is_none()
        };

        let ht = match MultiChoiceHashtable::with_allocation(10, 2, HugepageSize::None, Some(0)) {
            Ok(ht) => ht,
            Err(e) if skippable(&e) => {
                eprintln!("skipped numa_node_binds_bucket_memory_with_mpol_bind: mbind: {e}");
                return;
            }
            Err(e) => panic!("allocation bound to node 0 failed: {e}"),
        };
        assert!(ht.allocated_page_size().is_some());

        let addr = ht.buckets.as_ptr() as *mut libc::c_void;
        let mut mode: libc::c_int = -1;
        let mut mask = [0 as libc::c_ulong; MASK_WORDS];
        // SAFETY: `mode` and `mask` are valid for writes of the sizes passed,
        // and `addr` points into the table's live bucket allocation.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_get_mempolicy,
                &mut mode as *mut libc::c_int,
                mask.as_mut_ptr(),
                (MASK_WORDS * libc::c_ulong::BITS as usize) as libc::c_ulong,
                addr,
                MPOL_F_ADDR,
            )
        };
        if rc != 0 {
            let e = std::io::Error::last_os_error();
            if skippable(&e) {
                eprintln!(
                    "skipped numa_node_binds_bucket_memory_with_mpol_bind: get_mempolicy: {e}"
                );
                return;
            }
            panic!("get_mempolicy failed: {e}");
        }
        assert_eq!(mode, MPOL_BIND, "bucket memory policy");
        assert_eq!(mask[0], 1, "bucket memory nodemask");
        assert!(mask[1..].iter().all(|&w| w == 0), "bucket memory nodemask");
    }

    /// Exercises `BucketOwner::Hugepage` storage directly over an anonymous `mmap`
    /// allocation so Miri checks alignment, zero-initialization of `AtomicU64`,
    /// moving the table by value, concurrent atomic access, and `Drop` under
    /// both Stacked Borrows and Tree Borrows.
    #[test]
    fn hugepage_storage_is_sound_under_miri_and_drop() {
        let power = 5u8;
        let num_buckets = 1_usize << power;
        let byte_len = num_buckets * std::mem::size_of::<Hashbucket>();
        let alloc = crate::hugepage::allocate_on_node(byte_len, HugepageSize::None, None)
            .expect("anonymous mmap allocation");
        let storage = BucketStorage::from_hugepage(alloc, num_buckets);
        let ht = MultiChoiceHashtable {
            hash_builder: Box::new(MultiChoiceHashtable::default_hash_builder()),
            buckets: storage,
            num_buckets,
            mask: (num_buckets as u64) - 1,
            numa_node: None,
            num_choices: 2,
            freq_rng: AtomicU64::new(DEFAULT_FREQ_SEED),
        };

        assert_eq!(ht.allocated_page_size(), Some(AllocatedPageSize::Regular));

        // Verify alignment and zero-initialized slots before moving.
        for i in 0..ht.num_buckets() {
            let bucket = ht.bucket(i);
            assert!((bucket as *const Hashbucket).is_aligned());
            for slot in &bucket.items {
                assert_eq!(slot.load(Ordering::Relaxed), 0);
            }
        }

        // Move by value into Box and then Arc to verify no self-referential
        // provenance invalidation on move.
        let boxed_ht = Box::new(ht);
        let ht = std::sync::Arc::new(*boxed_ht);

        let mut verifier = MockVerifier::new();
        for i in 0u64..32 {
            let key = format!("miri-key-{i}");
            let loc = Location::new(i + 1);
            verifier.add(key.as_bytes(), loc, false);
            let _ = ht
                .insert(key.as_bytes(), loc, &verifier)
                .expect("insert into mmap-backed table");
        }

        let ht_reader = std::sync::Arc::clone(&ht);
        let reader = std::thread::spawn(move || {
            let mut v = MockVerifier::new();
            for i in 0u64..16 {
                let key = format!("miri-key-{i}");
                v.add(key.as_bytes(), Location::new(i + 1), false);
                assert_eq!(
                    ht_reader.lookup(key.as_bytes(), &v).map(|(l, _)| l),
                    Some(Location::new(i + 1))
                );
            }
        });

        let mut v_main = MockVerifier::new();
        for i in 16u64..32 {
            let key = format!("miri-key-{i}");
            let new_loc = Location::new(100 + i);
            v_main.add(key.as_bytes(), Location::new(i + 1), false);
            v_main.add(key.as_bytes(), new_loc, false);
            let _ = ht.insert(key.as_bytes(), new_loc, &v_main).unwrap();
            assert_eq!(
                ht.lookup(key.as_bytes(), &v_main).map(|(l, _)| l),
                Some(new_loc)
            );
        }

        reader.join().unwrap();
        ht.clear();
        drop(ht);
    }

    /// Steps of concurrent writers of one key in a one-choice table, with
    /// each writer's publish done by hand and its settle called directly.
    mod writer_steps {
        use super::*;
        use crate::hashtable::Verdict;

        /// A one-choice table, a key, its bucket and tag, and a verifier
        /// that matches the key at locations 1 to 4.
        fn setup() -> (MultiChoiceHashtable, Vec<u8>, usize, u16, MockVerifier) {
            let ht = MultiChoiceHashtable::with_choices(4, 1);
            let key = keys_in_one_bucket(&ht, 1).remove(0);
            let hash = ht.hash_key(&key);
            let bucket = ht.bucket_indices(hash)[0];
            let tag = MultiChoiceHashtable::tag_from_hash(hash);
            let mut verifier = MockVerifier::new();
            for raw in 1..=4 {
                verifier.add(&key, Location::new(raw), false);
            }
            (ht, key, bucket, tag, verifier)
        }

        fn live(ht: &MultiChoiceHashtable, bucket: usize, tag: u16) -> Vec<Location> {
            ht.bucket(bucket)
                .items
                .iter()
                .map(|s| s.load(Ordering::Acquire))
                .filter(|&p| p != 0 && !Hashbucket::is_ghost(p) && Hashbucket::tag(p) == tag)
                .map(Hashbucket::location)
                .collect()
        }

        fn add_result(settle: Settle) -> &'static str {
            match settle {
                Settle::Kept => "Kept",
                Settle::Withdrawn => "Withdrawn",
                Settle::Taken => "Taken",
                Settle::Again => "Again",
            }
        }

        /// SET1 publishes A in slot 0 and SET2 B in slot 1; SET2 settles,
        /// keeping B and unlinking A; the ADD publishes C in slot 2; SET1
        /// settles, and the ADD settles at the point SET1 is about to unlink
        /// an entry (its `pin`), or after SET1 if SET1 unlinks nothing.
        ///
        /// If SET1 kept C, the highest entry, and unlinked B, the ADD would
        /// withdraw C on seeing B, and both SETs would return Ok with no
        /// entry left.
        #[test]
        fn two_sets_and_an_add_leave_the_key_an_entry() {
            let (ht, key, bucket, tag, verifier) = setup();
            let (a, b, c) = (Location::new(1), Location::new(2), Location::new(3));
            let slots = &ht.bucket(bucket).items;
            slots[0].store(Hashbucket::pack(tag, 0, a), Ordering::Release);
            slots[1].store(Hashbucket::pack(tag, 0, b), Ordering::Release);

            let mut set2 = Displaced::new();
            assert!(ht.settle_insert(&key, tag, &[bucket], b, &verifier, &mut |_| (), &mut set2));
            assert_eq!(set2.locations().collect::<Vec<_>>(), [a]);

            slots[2].store(Hashbucket::pack(tag, 0, c), Ordering::Release);
            let add_settle = || ht.settle_add(&key, tag, &[bucket], (bucket, 2), c, &verifier);
            let mut add = None;
            let mut set1 = Displaced::new();
            let set1_done = ht.settle_insert(
                &key,
                tag,
                &[bucket],
                a,
                &verifier,
                &mut |_| {
                    if add.is_none() {
                        add = Some(add_settle());
                    }
                },
                &mut set1,
            );
            let add = add.unwrap_or_else(add_settle);

            // SET1 returns Ok or runs again; either way the key keeps an entry.
            assert!(set1_done, "SET1 has nothing of its own left to place");
            assert_eq!(
                live(&ht, bucket, tag).len(),
                1,
                "SET1 unlinked {:?}, ADD {}",
                set1.locations().collect::<Vec<_>>(),
                add_result(add)
            );
        }

        /// SET1 publishes S1 in slot 1 (slot 0 is another key's) and
        /// settles alone. Slot 0 frees; an ADD that found the key absent
        /// before S1 was published publishes C there. SET2 replaces one of
        /// the two entries in place; then the ADD settles.
        ///
        /// If SET2 replaced C in place and did not scan, the ADD, finding
        /// its slot replaced, would remove nothing: two entries.
        #[test]
        fn a_set_that_replaces_one_of_two_entries_leaves_one() {
            let (ht, key, bucket, tag, verifier) = setup();
            let (s1, c, s2) = (Location::new(1), Location::new(2), Location::new(3));
            let slots = &ht.bucket(bucket).items;
            slots[0].store(
                Hashbucket::pack(tag ^ 0xFFF, 0, Location::new(9)),
                Ordering::Release,
            );
            slots[1].store(Hashbucket::pack(tag, 0, s1), Ordering::Release);
            let mut set1 = Displaced::new();
            assert!(ht.settle_insert(&key, tag, &[bucket], s1, &verifier, &mut |_| (), &mut set1));

            slots[0].store(Hashbucket::pack(tag, 0, c), Ordering::Release);
            let set2 = ht.insert(&key, s2, &verifier).expect("SET2");
            let add = ht.settle_add(&key, tag, &[bucket], (bucket, 0), c, &verifier);

            assert_eq!(
                live(&ht, bucket, tag),
                [s2],
                "SET2 displaced {:?}, ADD {}",
                set2.locations().collect::<Vec<_>>(),
                add_result(add)
            );
        }

        /// As above with a REPLACE in place of SET2: a SET publishes S in
        /// slot 1 and finishes its scan, an ADD publishes C in slot 0, a
        /// REPLACE replaces one of the two, then the ADD settles.
        ///
        /// If the REPLACE replaced C and did not scan, the ADD would see both
        /// entries and remove neither. A later DELETE would remove one and
        /// the other value come back.
        #[test]
        fn a_replace_beside_an_adds_duplicate_leaves_one_entry() {
            let (ht, key, bucket, tag, verifier) = setup();
            let (s, c, r) = (Location::new(1), Location::new(2), Location::new(3));
            let slots = &ht.bucket(bucket).items;
            slots[0].store(
                Hashbucket::pack(tag ^ 0xFFF, 0, Location::new(9)),
                Ordering::Release,
            );
            slots[1].store(Hashbucket::pack(tag, 0, s), Ordering::Release);
            let mut set = Displaced::new();
            assert!(ht.settle_insert(&key, tag, &[bucket], s, &verifier, &mut |_| (), &mut set));

            slots[0].store(Hashbucket::pack(tag, 0, c), Ordering::Release);
            assert!(ht.update_if_present(&key, r, &verifier).is_ok());
            let add = ht.settle_add(&key, tag, &[bucket], (bucket, 0), c, &verifier);

            assert_eq!(live(&ht, bucket, tag), [r], "ADD {}", add_result(add));
            assert!(ht.remove(&key, r));
            assert!(
                ht.lookup(&key, &verifier).is_none(),
                "a deleted key came back"
            );
        }

        /// Matches the key at its locations, and answers `Unknown` for an
        /// entry of another key with the same tag whose key is on disk.
        struct UnreadForeign(MockVerifier);

        const FOREIGN_RAW: u64 = 60;

        impl KeyVerifier for UnreadForeign {
            fn verify(&self, key: &[u8], location: Location, allow_deleted: bool) -> bool {
                self.0.verify(key, location, allow_deleted)
            }

            fn check(&self, key: &[u8], location: Location, allow_deleted: bool) -> Verdict {
                if location == Location::new(FOREIGN_RAW) {
                    Verdict::Unknown
                } else if self.0.verify(key, location, allow_deleted) {
                    Verdict::Match
                } else {
                    Verdict::Mismatch
                }
            }
        }

        /// An entry of another key with the key's tag, unread on disk, in
        /// slot 0; a SET's entry S in slot 1 and an ADD's C in slot 2. The
        /// SET settles, and the ADD settles at the point the SET is about to
        /// unlink an entry, or after the SET if it unlinks nothing.
        ///
        /// If the SET kept C and unlinked S, the ADD would withdraw C on
        /// seeing S, and the SET would return Ok with no entry.
        #[test]
        fn an_unread_entry_of_another_key_does_not_count_as_the_keys() {
            let (ht, key, bucket, tag, verifier) = setup();
            let verifier = UnreadForeign(verifier);
            let (s, c) = (Location::new(1), Location::new(2));
            let slots = &ht.bucket(bucket).items;
            slots[0].store(
                Hashbucket::pack(tag, 0, Location::new(FOREIGN_RAW)),
                Ordering::Release,
            );
            slots[1].store(Hashbucket::pack(tag, 0, s), Ordering::Release);
            slots[2].store(Hashbucket::pack(tag, 0, c), Ordering::Release);

            let add_settle = || ht.settle_add(&key, tag, &[bucket], (bucket, 2), c, &verifier);
            let mut add = None;
            let mut set = Displaced::new();
            let set_done = ht.settle_insert(
                &key,
                tag,
                &[bucket],
                s,
                &verifier,
                &mut |_| {
                    if add.is_none() {
                        add = Some(add_settle());
                    }
                },
                &mut set,
            );
            let add = add.unwrap_or_else(add_settle);

            let left = live(&ht, bucket, tag)
                .into_iter()
                .filter(|&l| l != Location::new(FOREIGN_RAW))
                .count();
            if set_done {
                assert_eq!(left, 1, "the SET returned Ok, ADD {}", add_result(add));
            } else {
                // The SET still holds its item and runs again.
                assert!(left <= 1);
            }
        }

        /// A SET or REPLACE that finds two entries replaces one in place and
        /// unlinks the other.
        #[test]
        fn a_write_that_replaces_in_place_unlinks_the_lower_entry() {
            for replace in [false, true] {
                let (ht, key, bucket, tag, verifier) = setup();
                let (a, b, w) = (Location::new(1), Location::new(2), Location::new(3));
                let slots = &ht.bucket(bucket).items;
                slots[0].store(Hashbucket::pack(tag, 0, a), Ordering::Release);
                slots[1].store(Hashbucket::pack(tag, 0, b), Ordering::Release);
                let displaced = if replace {
                    ht.update_if_present(&key, w, &verifier)
                } else {
                    ht.insert(&key, w, &verifier)
                }
                .unwrap();
                assert_eq!(live(&ht, bucket, tag), [w], "replace={replace}");
                let mut displaced: Vec<_> = displaced.locations().map(|l| l.as_raw()).collect();
                displaced.sort_unstable();
                assert_eq!(displaced, [a.as_raw(), b.as_raw()]);
            }
        }

        /// Runs `hook` at the first check of the entry at `at`.
        struct Hook<'a, V> {
            inner: &'a V,
            at: Location,
            hook: std::sync::Mutex<Option<Box<dyn FnOnce() + Send + 'a>>>,
        }

        impl<V: KeyVerifier> KeyVerifier for Hook<'_, V> {
            fn verify(&self, key: &[u8], location: Location, allow_deleted: bool) -> bool {
                self.check(key, location, allow_deleted) == Verdict::Match
            }

            fn check(&self, key: &[u8], location: Location, allow_deleted: bool) -> Verdict {
                let hook = (location == self.at)
                    .then(|| self.hook.lock().unwrap().take())
                    .flatten();
                if let Some(hook) = hook {
                    hook();
                }
                self.inner.check(key, location, allow_deleted)
            }
        }

        /// Two ADDs see each other and both withdraw, beside an unread entry
        /// of another key with the same tag. The second to withdraw runs
        /// again: the unread entry does not count as the key's.
        #[test]
        fn an_add_beside_an_unread_entry_runs_again_when_no_entry_is_left() {
            let (ht, key, bucket, tag, verifier) = setup();
            let verifier = UnreadForeign(verifier);
            let (a, c) = (Location::new(1), Location::new(2));
            let slots = &ht.bucket(bucket).items;
            slots[1].store(Hashbucket::pack(tag, 0, a), Ordering::Release);
            slots[2].store(Hashbucket::pack(tag, 0, c), Ordering::Release);
            slots[7].store(
                Hashbucket::pack(tag, 0, Location::new(FOREIGN_RAW)),
                Ordering::Release,
            );
            let hook = Hook {
                inner: &verifier,
                at: c,
                hook: std::sync::Mutex::new(Some(Box::new(|| {
                    let other = ht.settle_add(&key, tag, &[bucket], (bucket, 2), c, &verifier);
                    assert_eq!(add_result(other), "Withdrawn");
                }))),
            };
            let settled = ht.settle_add(&key, tag, &[bucket], (bucket, 1), a, &hook);
            assert_eq!(add_result(settled), "Again");
        }

        /// X has settled in slot 1. A SET or an ADD publishes W in slot 0,
        /// and a CAS replaces W before that write scans. The CAS settles, so
        /// one entry is left whether it does so before or after the scan.
        #[test]
        fn a_cas_of_an_unsettled_entry_leaves_one_entry() {
            for (add, cas_first) in [(false, false), (false, true), (true, false), (true, true)] {
                let (ht, key, bucket, tag, verifier) = setup();
                let (x, w, c) = (Location::new(1), Location::new(2), Location::new(3));
                let slots = &ht.bucket(bucket).items;
                slots[1].store(Hashbucket::pack(tag, 0, x), Ordering::Release);
                slots[0].store(Hashbucket::pack(tag, 0, w), Ordering::Release);
                assert!(ht.cas_location(&key, w, c, true));

                let scan = || {
                    if add {
                        let _ = ht.settle_add(&key, tag, &[bucket], (bucket, 0), w, &verifier);
                    } else {
                        let mut set = Displaced::new();
                        let done = ht.settle_insert(
                            &key,
                            tag,
                            &[bucket],
                            w,
                            &verifier,
                            &mut |_| (),
                            &mut set,
                        );
                        assert!(done && set.is_empty());
                    }
                };
                if !cas_first {
                    scan();
                }
                let displaced = ht.settle(&key, c, &verifier);
                if cas_first {
                    scan();
                }
                assert_eq!(
                    live(&ht, bucket, tag),
                    [c],
                    "add={add} cas_first={cas_first}"
                );
                assert_eq!(displaced.locations().collect::<Vec<_>>(), [x]);
            }
        }

        /// A write whose own item cannot be read, as while its slab drains,
        /// still settles: a drain can be abandoned, and the entry then stays.
        #[test]
        fn a_write_whose_item_is_unreadable_leaves_one_entry() {
            struct Unreadable(MockVerifier, Location);
            impl KeyVerifier for Unreadable {
                fn verify(&self, key: &[u8], location: Location, allow_deleted: bool) -> bool {
                    location != self.1 && self.0.verify(key, location, allow_deleted)
                }
            }

            let (e, a) = (Location::new(1), Location::new(2));
            for add in [false, true] {
                let (ht, key, bucket, tag, verifier) = setup();
                let verifier = Unreadable(verifier, a);
                let slots = &ht.bucket(bucket).items;
                slots[0].store(Hashbucket::pack(tag, 0, e), Ordering::Release);
                slots[1].store(Hashbucket::pack(tag, 0, a), Ordering::Release);
                if add {
                    let settled = ht.settle_add(&key, tag, &[bucket], (bucket, 1), a, &verifier);
                    assert_eq!(add_result(settled), "Withdrawn");
                    assert_eq!(live(&ht, bucket, tag), [e]);
                } else {
                    let mut set = Displaced::new();
                    assert!(ht.settle_insert(
                        &key,
                        tag,
                        &[bucket],
                        a,
                        &verifier,
                        &mut |_| (),
                        &mut set,
                    ));
                    assert_eq!(live(&ht, bucket, tag), [a]);
                }
            }
        }

        /// A write's entry at `a` was unlinked by the SET at `e`, and `a`'s
        /// storage was reused for another key with the same tag. The write
        /// leaves both entries alone, whichever is higher.
        #[test]
        fn a_reused_location_is_not_taken_for_the_writes_own() {
            struct Reused(MockVerifier, Location);
            impl KeyVerifier for Reused {
                fn verify(&self, key: &[u8], location: Location, allow_deleted: bool) -> bool {
                    self.0.verify(key, location, allow_deleted)
                }

                fn holds_other_key(&self, _key: &[u8], location: Location) -> bool {
                    location == self.1
                }
            }

            // The mock matches the key at 1 to 4 only.
            let (e, a) = (Location::new(1), Location::new(40));
            for (e_slot, a_slot) in [(1, 2), (2, 1)] {
                let (ht, key, bucket, tag, verifier) = setup();
                let verifier = Reused(verifier, a);
                let slots = &ht.bucket(bucket).items;
                slots[e_slot].store(Hashbucket::pack(tag, 0, e), Ordering::Release);
                slots[a_slot].store(Hashbucket::pack(tag, 0, a), Ordering::Release);

                let mut set = Displaced::new();
                assert!(ht.settle_insert(
                    &key,
                    tag,
                    &[bucket],
                    a,
                    &verifier,
                    &mut |_| (),
                    &mut set,
                ));
                assert!(set.is_empty());
                let add = ht.settle_add(&key, tag, &[bucket], (bucket, 0), a, &verifier);
                assert_eq!(add_result(add), "Taken");
                assert_eq!(live(&ht, bucket, tag).len(), 2);
            }
        }
    }
}

// -----------------------------------------------------------------------------
// Loom concurrency tests
// -----------------------------------------------------------------------------

#[cfg(all(test, feature = "loom"))]
mod loom_tests {
    use super::*;
    use crate::hashtable::Hashtable;
    use loom::sync::Arc;
    use loom::thread;

    /// Simple verifier that always returns true for testing hashtable mechanics.
    struct AlwaysVerifier;

    impl KeyVerifier for AlwaysVerifier {
        fn verify(&self, _key: &[u8], _location: Location, _allow_deleted: bool) -> bool {
            true
        }
    }

    /// Helper to call insert_if_absent on MultiChoiceHashtable
    fn ht_insert(
        ht: &MultiChoiceHashtable,
        key: &[u8],
        location: Location,
        verifier: &impl KeyVerifier,
    ) -> CacheResult<()> {
        <MultiChoiceHashtable as Hashtable>::insert_if_absent(ht, key, location, verifier)
    }

    /// Helper to call lookup on MultiChoiceHashtable
    fn ht_lookup(
        ht: &MultiChoiceHashtable,
        key: &[u8],
        verifier: &impl KeyVerifier,
    ) -> Option<(Location, u8)> {
        <MultiChoiceHashtable as Hashtable>::lookup(ht, key, verifier)
    }

    /// Helper to call remove on MultiChoiceHashtable
    fn ht_remove(ht: &MultiChoiceHashtable, key: &[u8], location: Location) -> bool {
        <MultiChoiceHashtable as Hashtable>::remove(ht, key, location)
    }

    /// Helper to call cas_location on MultiChoiceHashtable
    fn ht_cas(
        ht: &MultiChoiceHashtable,
        key: &[u8],
        old_loc: Location,
        new_loc: Location,
        preserve_freq: bool,
    ) -> bool {
        <MultiChoiceHashtable as Hashtable>::cas_location(ht, key, old_loc, new_loc, preserve_freq)
    }

    /// Helper to call get_ghost_frequency on MultiChoiceHashtable
    fn ht_ghost_freq(ht: &MultiChoiceHashtable, key: &[u8]) -> Option<u8> {
        <MultiChoiceHashtable as Hashtable>::get_ghost_frequency(ht, key)
    }

    #[test]
    fn test_concurrent_insert_different_keys() {
        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let verifier = Arc::new(AlwaysVerifier);

            let ht1 = ht.clone();
            let v1 = verifier.clone();
            let t1 = thread::spawn(move || {
                let loc = Location::new(1);
                let _ = ht_insert(&ht1, b"key1", loc, &*v1);
            });

            let ht2 = ht.clone();
            let v2 = verifier.clone();
            let t2 = thread::spawn(move || {
                let loc = Location::new(2);
                let _ = ht_insert(&ht2, b"key2", loc, &*v2);
            });

            t1.join().unwrap();
            t2.join().unwrap();

            // Both keys should be present (or one may fail due to full bucket)
            let found1 = ht_lookup(&ht, b"key1", &*verifier).is_some();
            let found2 = ht_lookup(&ht, b"key2", &*verifier).is_some();

            // At least one should succeed
            assert!(found1 || found2);
        });
    }

    /// Two inserts of new keys into one full bucket both succeed and evict
    /// different entries; one of them is the coldest, and every entry
    /// neither evicted stays. The second insert to run can evict the first's
    /// new entry, which has frequency 0 against 5 for the others, so the
    /// test does not require both new keys to be indexed.
    #[test]
    fn concurrent_inserts_into_a_full_bucket_evict_distinct_entries() {
        struct ByLocation(Vec<(Vec<u8>, Location)>);
        impl KeyVerifier for ByLocation {
            fn verify(&self, key: &[u8], location: Location, _allow_deleted: bool) -> bool {
                self.0.iter().any(|(k, l)| k == key && *l == location)
            }
        }

        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::with_choices(4, 1));
            // Keys sharing the table's one candidate bucket. Hashing touches
            // no atomics, and the test hash builder is seeded.
            let bucket_of = |key: &[u8]| ht.bucket_indices(ht.hash_key(key))[0];
            let target = bucket_of(b"k0");
            let keys: Arc<Vec<Vec<u8>>> = Arc::new(
                (0..)
                    .map(|i: u32| format!("k{i}").into_bytes())
                    .filter(|key| bucket_of(key) == target)
                    .take(10)
                    .collect(),
            );
            let verifier = Arc::new(ByLocation(
                keys.iter()
                    .enumerate()
                    .map(|(i, key)| (key.clone(), Location::new(i as u64 + 1)))
                    .collect(),
            ));
            // Fill the bucket with direct stores, which cost the model one
            // step each: every entry has frequency 5 but the fourth, which
            // has 0, so both inserts choose it and the one whose exchange
            // fails chooses again.
            for (i, key) in keys[..8].iter().enumerate() {
                let tag = MultiChoiceHashtable::tag_from_hash(ht.hash_key(key));
                let freq = if i == 3 { 0 } else { 5 };
                ht.bucket(target).items[i].store(
                    Hashbucket::pack(tag, freq, Location::new(i as u64 + 1)),
                    Ordering::Relaxed,
                );
            }

            let spawn = |i: usize| {
                let ht = ht.clone();
                let verifier = verifier.clone();
                let key = keys[i].clone();
                thread::spawn(move || {
                    Hashtable::insert(&*ht, &key, Location::new(i as u64 + 1), &*verifier)
                        .expect("a full bucket evicts")
                        .evicted()
                        .expect("an entry was evicted")
                })
            };
            let a = spawn(8);
            let b = spawn(9);
            let a = a.join().unwrap();
            let b = b.join().unwrap();

            assert_ne!(a, b, "both inserts evicted the same entry");
            assert!(
                a == Location::new(4) || b == Location::new(4),
                "the coldest entry was evicted"
            );
            for (i, key) in keys.iter().enumerate() {
                let location = Location::new(i as u64 + 1);
                let expected = location != a && location != b;
                assert_eq!(
                    ht_lookup(&ht, key, &*verifier).is_some(),
                    expected,
                    "key {i}"
                );
            }
        });
    }

    #[test]
    fn test_concurrent_insert_same_key() {
        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let verifier = Arc::new(AlwaysVerifier);

            let ht1 = ht.clone();
            let v1 = verifier.clone();
            let t1 = thread::spawn(move || {
                let loc = Location::new(1);
                ht_insert(&ht1, b"key", loc, &*v1)
            });

            let ht2 = ht.clone();
            let v2 = verifier.clone();
            let t2 = thread::spawn(move || {
                let loc = Location::new(2);
                ht_insert(&ht2, b"key", loc, &*v2)
            });

            let r1 = t1.join().unwrap();
            let r2 = t2.join().unwrap();

            // Exactly one should succeed, one should fail with KeyExists
            let successes = [r1.is_ok(), r2.is_ok()].iter().filter(|&&x| x).count();
            assert_eq!(successes, 1, "Exactly one insert should succeed");
        });
    }

    #[test]
    fn test_concurrent_lookup_frequency_update() {
        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let verifier = Arc::new(AlwaysVerifier);

            // Insert a key first
            let loc = Location::new(42);
            ht_insert(&ht, b"key", loc, &*verifier).unwrap();

            let ht1 = ht.clone();
            let v1 = verifier.clone();
            let t1 = thread::spawn(move || ht_lookup(&ht1, b"key", &*v1));

            let ht2 = ht.clone();
            let v2 = verifier.clone();
            let t2 = thread::spawn(move || ht_lookup(&ht2, b"key", &*v2));

            let r1 = t1.join().unwrap();
            let r2 = t2.join().unwrap();

            // Both lookups should find the key
            assert!(r1.is_some());
            assert!(r2.is_some());

            // Both should return the same location
            assert_eq!(r1.unwrap().0, loc);
            assert_eq!(r2.unwrap().0, loc);
        });
    }

    #[test]
    fn test_concurrent_insert_and_remove() {
        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let verifier = Arc::new(AlwaysVerifier);

            // Insert a key first
            let loc = Location::new(42);
            ht_insert(&ht, b"key", loc, &*verifier).unwrap();

            let ht1 = ht.clone();
            let t1 = thread::spawn(move || ht_remove(&ht1, b"key", loc));

            let ht2 = ht.clone();
            let v2 = verifier.clone();
            let t2 = thread::spawn(move || {
                let new_loc = Location::new(99);
                ht_insert(&ht2, b"key2", new_loc, &*v2)
            });

            let removed = t1.join().unwrap();
            let _ = t2.join().unwrap();

            // Remove should have succeeded
            assert!(removed);

            // Original key should be gone (or converted to ghost)
            let lookup = ht_lookup(&ht, b"key", &*verifier);
            assert!(lookup.is_none() || ht_ghost_freq(&ht, b"key").is_some());
        });
    }

    #[test]
    fn test_concurrent_cas_operations() {
        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let verifier = Arc::new(AlwaysVerifier);

            // Insert a key first
            let loc1 = Location::new(1);
            ht_insert(&ht, b"key", loc1, &*verifier).unwrap();

            let ht1 = ht.clone();
            let t1 = thread::spawn(move || {
                let loc2 = Location::new(2);
                ht_cas(&ht1, b"key", loc1, loc2, true)
            });

            let ht2 = ht.clone();
            let t2 = thread::spawn(move || {
                let loc3 = Location::new(3);
                ht_cas(&ht2, b"key", loc1, loc3, true)
            });

            let r1 = t1.join().unwrap();
            let r2 = t2.join().unwrap();

            // Exactly one CAS should succeed
            let successes = [r1, r2].iter().filter(|&&x| x).count();
            assert_eq!(successes, 1, "Exactly one CAS should succeed");

            // The key should now point to either loc2 or loc3
            let lookup = ht_lookup(&ht, b"key", &*verifier);
            assert!(lookup.is_some());
            let final_loc = lookup.unwrap().0;
            assert!(final_loc == Location::new(2) || final_loc == Location::new(3));
        });
    }

    #[test]
    fn test_bucket_slot_cas_contention() {
        loom::model(|| {
            // Test direct slot CAS operations
            let bucket = Hashbucket::new();
            let slot = &bucket.items[0];

            let slot_ptr = slot as *const AtomicU64 as usize;

            let t1 = thread::spawn(move || {
                let slot = unsafe { &*(slot_ptr as *const AtomicU64) };
                let packed = Hashbucket::pack(0x123, 1, Location::new(1));
                slot.compare_exchange(0, packed, Ordering::Release, Ordering::Acquire)
            });

            let t2 = thread::spawn(move || {
                let slot = unsafe { &*(slot_ptr as *const AtomicU64) };
                let packed = Hashbucket::pack(0x456, 1, Location::new(2));
                slot.compare_exchange(0, packed, Ordering::Release, Ordering::Acquire)
            });

            let r1 = t1.join().unwrap();
            let r2 = t2.join().unwrap();

            // Exactly one should succeed (starting from 0)
            let successes = [r1.is_ok(), r2.is_ok()].iter().filter(|&&x| x).count();
            assert_eq!(successes, 1, "Exactly one CAS from 0 should succeed");
        });
    }

    /// Test three threads inserting the same key.
    ///
    /// NOTE: With 3+ concurrent inserters, `insert_if_absent` has a TOCTOU race
    /// where multiple threads can all pass the "key exists?" check before any
    /// complete their insert. This test documents that behavior - at least 1
    /// succeeds, but multiple may succeed. The higher-level cache layer handles
    /// this by using the hashtable's CAS operations for updates.
    ///
    /// Uses bounded preemption, and a table of one choice, to keep state
    /// space tractable.
    #[test]
    fn test_three_way_insert_same_key() {
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(2);
        builder.check(|| {
            let ht = Arc::new(MultiChoiceHashtable::with_choices(4, 1));
            let verifier = Arc::new(AlwaysVerifier);

            let ht1 = ht.clone();
            let v1 = verifier.clone();
            let ht2 = ht.clone();
            let v2 = verifier.clone();
            let ht3 = ht.clone();
            let v3 = verifier.clone();

            let t1 = thread::spawn(move || {
                let loc = Location::new(1);
                ht_insert(&ht1, b"key", loc, &*v1)
            });

            let t2 = thread::spawn(move || {
                let loc = Location::new(2);
                ht_insert(&ht2, b"key", loc, &*v2)
            });

            let t3 = thread::spawn(move || {
                let loc = Location::new(3);
                ht_insert(&ht3, b"key", loc, &*v3)
            });

            let r1 = t1.join().unwrap();
            let r2 = t2.join().unwrap();
            let r3 = t3.join().unwrap();

            // At least one should succeed (may be more due to TOCTOU race)
            let successes = [r1.is_ok(), r2.is_ok(), r3.is_ok()]
                .iter()
                .filter(|&&x| x)
                .count();
            assert!(successes >= 1, "At least one insert should succeed");

            // At least one location should be in the table
            let lookup = ht_lookup(&ht, b"key", &*verifier);
            assert!(lookup.is_some());
            let final_loc = lookup.unwrap().0;
            assert!(
                final_loc == Location::new(1)
                    || final_loc == Location::new(2)
                    || final_loc == Location::new(3)
            );
        });
    }

    /// Test three threads doing CAS on the same key.
    ///
    /// All start with the same expected location; exactly one should succeed.
    ///
    /// Uses bounded preemption to keep state space tractable.
    #[test]
    fn test_three_way_cas_same_key() {
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(2);
        builder.check(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let verifier = Arc::new(AlwaysVerifier);

            // Insert initial key
            let loc_initial = Location::new(1);
            ht_insert(&ht, b"key", loc_initial, &*verifier).unwrap();

            let ht1 = ht.clone();
            let ht2 = ht.clone();
            let ht3 = ht.clone();

            let t1 = thread::spawn(move || {
                let loc_new = Location::new(10);
                ht_cas(&ht1, b"key", loc_initial, loc_new, true)
            });

            let t2 = thread::spawn(move || {
                let loc_new = Location::new(20);
                ht_cas(&ht2, b"key", loc_initial, loc_new, true)
            });

            let t3 = thread::spawn(move || {
                let loc_new = Location::new(30);
                ht_cas(&ht3, b"key", loc_initial, loc_new, true)
            });

            let r1 = t1.join().unwrap();
            let r2 = t2.join().unwrap();
            let r3 = t3.join().unwrap();

            // Exactly one CAS should succeed
            let successes = [r1, r2, r3].iter().filter(|&&x| x).count();
            assert_eq!(successes, 1, "Exactly one CAS should succeed");

            // Final location should be one of the new values
            let lookup = ht_lookup(&ht, b"key", &*verifier);
            assert!(lookup.is_some());
            let final_loc = lookup.unwrap().0;
            assert!(
                final_loc == Location::new(10)
                    || final_loc == Location::new(20)
                    || final_loc == Location::new(30)
            );
        });
    }

    /// Test three threads inserting different keys.
    ///
    /// All should succeed without interference.
    ///
    /// Uses bounded preemption to keep state space tractable.
    #[test]
    fn test_three_way_insert_different_keys() {
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(2);
        builder.check(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(8));
            let verifier = Arc::new(AlwaysVerifier);

            let ht1 = ht.clone();
            let v1 = verifier.clone();
            let ht2 = ht.clone();
            let v2 = verifier.clone();
            let ht3 = ht.clone();
            let v3 = verifier.clone();

            let t1 = thread::spawn(move || {
                let loc = Location::new(1);
                ht_insert(&ht1, b"key1", loc, &*v1)
            });

            let t2 = thread::spawn(move || {
                let loc = Location::new(2);
                ht_insert(&ht2, b"key2", loc, &*v2)
            });

            let t3 = thread::spawn(move || {
                let loc = Location::new(3);
                ht_insert(&ht3, b"key3", loc, &*v3)
            });

            let r1 = t1.join().unwrap();
            let r2 = t2.join().unwrap();
            let r3 = t3.join().unwrap();

            // Count successes (may fail if bucket is full, but unlikely with 8 buckets)
            let successes = [r1.is_ok(), r2.is_ok(), r3.is_ok()]
                .iter()
                .filter(|&&x| x)
                .count();

            // At least 2 should succeed with 8 buckets
            assert!(successes >= 2, "Most inserts should succeed");

            // Verify each successful insert is findable
            if r1.is_ok() {
                assert!(ht_lookup(&ht, b"key1", &*verifier).is_some());
            }
            if r2.is_ok() {
                assert!(ht_lookup(&ht, b"key2", &*verifier).is_some());
            }
            if r3.is_ok() {
                assert!(ht_lookup(&ht, b"key3", &*verifier).is_some());
            }
        });
    }

    /// Test concurrent insert, lookup, and remove on the same key.
    ///
    /// This tests the interaction of all three operations.
    ///
    /// Uses bounded preemption to keep state space tractable.
    #[test]
    fn test_insert_lookup_remove_concurrent() {
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(2);
        builder.check(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let verifier = Arc::new(AlwaysVerifier);

            // Pre-insert a key
            let loc = Location::new(42);
            ht_insert(&ht, b"key", loc, &*verifier).unwrap();

            let ht1 = ht.clone();
            let v1 = verifier.clone();
            let ht2 = ht.clone();
            let ht3 = ht.clone();
            let v3 = verifier.clone();

            // Thread 1: lookup
            let t1 = thread::spawn(move || ht_lookup(&ht1, b"key", &*v1));

            // Thread 2: remove
            let t2 = thread::spawn(move || ht_remove(&ht2, b"key", loc));

            // Thread 3: try to insert same key with different location
            let t3 = thread::spawn(move || {
                let new_loc = Location::new(99);
                ht_insert(&ht3, b"key", new_loc, &*v3)
            });

            let lookup_result = t1.join().unwrap();
            let remove_result = t2.join().unwrap();
            let insert_result = t3.join().unwrap();

            // The outcomes depend on ordering:
            // - If remove happens first, insert might succeed
            // - If lookup happens before remove, it finds the key
            // - Insert fails if key still exists

            // Key invariant: if insert succeeded, the key should be at the new location
            if insert_result.is_ok() {
                let final_lookup = ht_lookup(&ht, b"key", &*verifier);
                if let Some((final_loc, _)) = final_lookup {
                    assert_eq!(final_loc, Location::new(99));
                }
            }

            // Suppress unused variable warnings
            let _ = (lookup_result, remove_result);
        });
    }

    // -------------------------------------------------------------------------
    // Oracle-backed models
    //
    // Everything above stubs the verifier with `AlwaysVerifier`, which answers
    // `true` for every key at every location. Under it the verify-FAILURE half
    // of the slot protocol is unreachable: `verify_slot`, its relocation walk,
    // its tombstone poll and every `allow_deleted` decision are dead code.
    // The models below drive a real `KeyOracle` instead, so a location can
    // stop being the entry's underneath a reader.
    // -------------------------------------------------------------------------

    use crate::loom_oracle::{DST, KEY, KeyOracle, MID, NEW, OTHER, SRC};

    /// Driver for the read-path models: one thread drains [`KEY`] from `SRC`
    /// to `DST` while the main thread performs `read`.
    ///
    /// [`KEY`] is never absent from the table — the relink is an in-place CAS,
    /// so the entry names `SRC` before it and `DST` after it, and no window
    /// exists where it names neither. A `false` from `read` is therefore a
    /// false-absent lookup: the reader compared against a location that had
    /// already been recycled and refilled with another key, and reported a
    /// live key missing instead of re-reading the slot.
    ///
    /// Each read entry point carries its own hand-written copy of the bucket
    /// scan, so each gets its own model rather than hiding behind a sibling.
    fn read_survives_relocation(read: fn(&MultiChoiceHashtable, &KeyOracle) -> bool) {
        let witness = KeyOracle::arm_hazard_witness();
        loom::model(move || {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let oracle = Arc::new(KeyOracle::new());
            oracle.place(SRC, KEY);
            ht_insert(&ht, KEY, KeyOracle::location(SRC), &*oracle)
                .expect("seed insert must find a slot");

            let ht_w = ht.clone();
            let oracle_w = oracle.clone();
            let writer = thread::spawn(move || oracle_w.drain_relocate(&ht_w, SRC, DST));

            let found = read(&ht, &oracle);

            writer.join().unwrap();

            assert!(found, "live key reported absent during relocation");
        });
        witness.assert_reached();
    }

    /// A reader holding a location races the recycle of the segment it names,
    /// which is then REFILLED WITH THE SAME KEY.
    ///
    /// This is the hazard the fixture's module header used to record as
    /// unmodellable, and the same-key refill is the whole point: the occupant
    /// check has nothing to say, because the bytes really do spell the key
    /// again. Only the incarnation tag can tell the reader that the item it
    /// would resolve to belongs to a later incarnation than its location does.
    ///
    /// The property is asserted where the decision is made, not on the value
    /// the reader got back. A location the reader resolved BEFORE the bump was
    /// legitimately live at that instant, so re-checking it after the join
    /// would fail for interleavings that are perfectly correct. What must never
    /// happen is that `verify` accepts a location whose tag has already
    /// advanced, and the oracle counts exactly that.
    #[test]
    fn loom_stale_location_never_resolves_to_the_new_occupant() {
        let witness = KeyOracle::arm_hazard_witness();
        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let oracle = Arc::new(KeyOracle::new());

            oracle.place(SRC, KEY);
            let stale = KeyOracle::location(SRC);
            ht_insert(&ht, KEY, stale, &*oracle).expect("seed insert must find a slot");

            let oracle_w = oracle.clone();
            let recycler = thread::spawn(move || {
                // The order production uses: the tag advances as the segment
                // leaves `Locked`, and the new item is appended afterwards.
                oracle_w.bump_incarnation(SRC);
                oracle_w.place(SRC, KEY);
            });

            let ht_r = ht.clone();
            let oracle_r = oracle.clone();
            let reader = thread::spawn(move || ht_lookup(&ht_r, KEY, &*oracle_r));

            let observed = reader.join().unwrap();
            recycler.join().unwrap();

            assert_eq!(
                KeyOracle::stale_accepts(),
                0,
                "a location from a superseded incarnation resolved to the new \
                 occupant"
            );
            if let Some((loc, _freq)) = observed {
                assert_eq!(
                    loc, stale,
                    "a resolved location must be the one we published"
                );
            }
        });
        witness.assert_stale_incarnation_reached();
    }

    #[test]
    fn loom_lookup_survives_relocation() {
        read_survives_relocation(|ht, oracle| ht_lookup(ht, KEY, oracle).is_some());
    }

    #[test]
    fn loom_contains_survives_relocation() {
        read_survives_relocation(|ht, oracle| {
            <MultiChoiceHashtable as Hashtable>::contains(ht, KEY, oracle)
        });
    }

    #[test]
    fn loom_get_frequency_survives_relocation() {
        read_survives_relocation(|ht, oracle| {
            <MultiChoiceHashtable as Hashtable>::get_frequency(ht, KEY, oracle).is_some()
        });
    }

    #[test]
    fn loom_lookup_for_tracking_survives_relocation() {
        read_survives_relocation(|ht, oracle| {
            <MultiChoiceHashtable as Hashtable>::lookup_for_tracking(ht, KEY, oracle).is_some()
        });
    }

    /// Two successive drains (`SRC -> MID -> DST`) racing a reader.
    ///
    /// Two relocations is the smallest trace that can strand a reader on a
    /// location that is stale *twice over*: it re-reads the slot, finds a new
    /// location, and that one is already gone as well. A walk that gives up
    /// after a single retry reports the live key absent here.
    #[test]
    fn loom_lookup_survives_repeated_relocation() {
        let witness = KeyOracle::arm_hazard_witness();
        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let oracle = Arc::new(KeyOracle::new());
            oracle.place(SRC, KEY);
            ht_insert(&ht, KEY, KeyOracle::location(SRC), &*oracle)
                .expect("seed insert must find a slot");

            let ht_w = ht.clone();
            let oracle_w = oracle.clone();
            let writer = thread::spawn(move || {
                oracle_w.drain_relocate(&ht_w, SRC, MID);
                oracle_w.drain_relocate(&ht_w, MID, DST);
            });

            let found = ht_lookup(&ht, KEY, &*oracle).is_some();

            writer.join().unwrap();

            assert!(found, "live key reported absent across two relocations");
        });
        witness.assert_reached();
    }
    /// A relocation's relink must not be defeated by a concurrent reader.
    ///
    /// `lookup` bumps the frequency counter with a compare-exchange over the
    /// WHOLE slot word, so a GET changes the word without changing the
    /// location it publishes. `try_cas_in_bucket` compares the whole word too,
    /// and on a failed CAS it advanced to the next slot index — reporting "the
    /// key is not at this location" when the key was right there.
    ///
    /// A relink whose expected location is still the published one must
    /// succeed. The merge and compaction paths in `ttl_layer` read a `false`
    /// here as "concurrent overwrite" and discard the copy they just wrote,
    /// which leaves the hashtable pointing into a segment about to be
    /// recycled — the key is lost.
    #[test]
    fn loom_relink_survives_a_concurrent_frequency_bump() {
        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let oracle = Arc::new(KeyOracle::new());
            oracle.place(SRC, KEY);
            ht_insert(&ht, KEY, KeyOracle::location(SRC), &*oracle)
                .expect("seed insert must find a slot");

            let ht_r = ht.clone();
            let oracle_r = oracle.clone();
            let reader = thread::spawn(move || {
                ht_lookup(&ht_r, KEY, &*oracle_r);
            });

            // The drain has already written its copy at DST and now publishes
            // it. Nothing else mutates the entry, so this must land.
            oracle.place(DST, KEY);
            let relinked = <MultiChoiceHashtable as Hashtable>::cas_location(
                &ht,
                KEY,
                KeyOracle::location(SRC),
                KeyOracle::location(DST),
                true,
            );

            reader.join().unwrap();

            assert!(relinked, "a relink lost to a reader's frequency bump");
        });
    }

    /// The same hazard for `remove` and `convert_to_ghost`, which share the
    /// expected-location guard but not `cas_location`'s retry.
    ///
    /// A DELETE for a key that a reader is concurrently GETting must still
    /// unlink it: the reader's frequency bump changes the packed word but not
    /// the location, and an unlink that reads that lost CAS as "not here"
    /// tells the caller the key was absent while it is still in the table.
    fn mutation_survives_a_concurrent_frequency_bump(
        mutate: fn(&MultiChoiceHashtable, &KeyOracle, Location) -> bool,
    ) {
        loom::model(move || {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let oracle = Arc::new(KeyOracle::new());
            oracle.place(SRC, KEY);
            ht_insert(&ht, KEY, KeyOracle::location(SRC), &*oracle)
                .expect("seed insert must find a slot");

            let ht_r = ht.clone();
            let oracle_r = oracle.clone();
            let reader = thread::spawn(move || {
                ht_lookup(&ht_r, KEY, &*oracle_r);
            });

            let claimed = mutate(&ht, &oracle, KeyOracle::location(SRC));

            reader.join().unwrap();

            assert!(claimed, "a mutation lost to a reader's frequency bump");
        });
    }

    #[test]
    fn loom_remove_survives_a_concurrent_frequency_bump() {
        mutation_survives_a_concurrent_frequency_bump(|ht, _oracle, loc| ht_remove(ht, KEY, loc));
    }

    #[test]
    fn loom_ghost_conversion_survives_a_concurrent_frequency_bump() {
        mutation_survives_a_concurrent_frequency_bump(|ht, _oracle, loc| {
            <MultiChoiceHashtable as Hashtable>::convert_to_ghost(ht, KEY, loc)
        });
    }

    /// `update_if_present` shares both of the defects `insert` had: it
    /// verified with a bare `verify` (so a relocation reads as a different
    /// key) and advanced on a lost CAS (so a reader's frequency bump reads as
    /// "not here"). Either one makes a REPLACE report the key absent while it
    /// is live in the table.
    #[test]
    fn loom_update_if_present_survives_a_concurrent_frequency_bump() {
        mutation_survives_a_concurrent_frequency_bump(|ht, oracle, _loc| {
            oracle.place(DST, KEY);
            <MultiChoiceHashtable as Hashtable>::update_if_present(
                ht,
                KEY,
                KeyOracle::location(DST),
                oracle,
            )
            .is_ok()
        });
    }

    /// `update_if_present` must also survive a relocation, not just a
    /// frequency bump.
    ///
    /// The entry is continuously present — the relink is an in-place CAS, so
    /// it names `SRC` before and `DST` after — but the location the scan read
    /// stops being the entry's mid-comparison. A bare `verify` answers `false`
    /// there and the replace reports the key absent; `verify_slot` re-reads
    /// the slot and follows the entry to its new location.
    #[test]
    fn loom_update_if_present_survives_a_relocation() {
        let witness = KeyOracle::arm_hazard_witness();
        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let oracle = Arc::new(KeyOracle::new());
            oracle.place(SRC, KEY);
            ht_insert(&ht, KEY, KeyOracle::location(SRC), &*oracle)
                .expect("seed insert must find a slot");

            let ht_w = ht.clone();
            let oracle_w = oracle.clone();
            let writer = thread::spawn(move || oracle_w.drain_relocate(&ht_w, SRC, DST));

            oracle.place(NEW, KEY);
            let replaced = <MultiChoiceHashtable as Hashtable>::update_if_present(
                &ht,
                KEY,
                KeyOracle::location(NEW),
                &*oracle,
            );

            writer.join().unwrap();

            assert!(
                replaced.is_ok(),
                "a live key was reported absent by update_if_present during relocation"
            );
        });
        witness.assert_reached();
    }

    /// `insert_if_absent` must leave exactly ONE live entry too.
    ///
    /// The ADD path has three bare `verify` sites — `check_key_exists` gates
    /// entry, `try_insert_empty_for_add` re-checks a lost CAS, and
    /// `check_for_duplicate_after_insert` is the guard meant to catch whatever
    /// slips past the first. All three read a raced verify as "this is another
    /// key", so a relocation that recycles the location mid-comparison makes
    /// the whole path conclude the key is absent, claim a slot, and pass its
    /// own duplicate check. The key ends up in the table twice.
    #[test]
    fn loom_insert_if_absent_leaves_a_single_live_entry() {
        let witness = KeyOracle::arm_hazard_witness();
        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let oracle = Arc::new(KeyOracle::new());
            oracle.place(SRC, KEY);
            ht_insert(&ht, KEY, KeyOracle::location(SRC), &*oracle)
                .expect("seed insert must find a slot");

            let ht_w = ht.clone();
            let oracle_w = oracle.clone();
            // TWO successive drains. One is not enough: the ADD path's own
            // `check_for_duplicate_after_insert` re-scans after claiming a
            // slot, and by then a single relocation has landed, so the guard
            // sees the entry and rolls the duplicate back. Two drains keep a
            // location stale across BOTH the entry check and the guard.
            let writer = thread::spawn(move || {
                oracle_w.drain_relocate(&ht_w, SRC, MID);
                oracle_w.drain_relocate(&ht_w, MID, DST);
            });

            // A racing ADD for the key that is already in the table.
            oracle.place(NEW, KEY);
            let _ = ht_insert(&ht, KEY, KeyOracle::location(NEW), &*oracle);

            writer.join().unwrap();

            assert_eq!(
                KeyOracle::drain_live_entries(&ht),
                1,
                "insert_if_absent published a duplicate entry for a key already in the table"
            );
        });
        witness.assert_reached();
    }

    #[test]
    fn loom_remove_does_not_unlink_a_relocated_entry() {
        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let oracle = Arc::new(KeyOracle::new());
            oracle.place(SRC, KEY);
            ht_insert(&ht, KEY, KeyOracle::location(SRC), &*oracle)
                .expect("seed insert must find a slot");

            let ht_w = ht.clone();
            let oracle_w = oracle.clone();
            let writer = thread::spawn(move || oracle_w.drain_relocate(&ht_w, SRC, DST));

            let unlinked = ht_remove(&ht, KEY, KeyOracle::location(SRC));
            let relinked = writer.join().unwrap();

            assert!(
                !(unlinked && relinked),
                "the unlink and the relink both claimed the same entry"
            );

            let live = KeyOracle::drain_live_entries(&ht);
            if relinked {
                assert_eq!(live, 1, "the relink won, so exactly one entry must remain");
            } else if unlinked {
                assert_eq!(live, 0, "the unlink won, so no entry may remain");
            }
        });
    }

    #[test]
    fn loom_ghost_conversion_does_not_capture_a_relocated_entry() {
        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let oracle = Arc::new(KeyOracle::new());
            oracle.place(SRC, KEY);
            ht_insert(&ht, KEY, KeyOracle::location(SRC), &*oracle)
                .expect("seed insert must find a slot");

            let ht_w = ht.clone();
            let oracle_w = oracle.clone();
            let writer = thread::spawn(move || oracle_w.drain_relocate(&ht_w, SRC, DST));

            let ghosted = <MultiChoiceHashtable as Hashtable>::convert_to_ghost(
                &ht,
                KEY,
                KeyOracle::location(SRC),
            );
            let relinked = writer.join().unwrap();

            assert!(
                !(ghosted && relinked),
                "the ghost conversion and the relink both claimed the same entry"
            );

            let live = KeyOracle::drain_live_entries(&ht);
            if relinked {
                assert_eq!(live, 1, "the relink won, so exactly one entry must remain");
            } else if ghosted {
                assert_eq!(
                    live, 0,
                    "the ghost conversion won, so no live entry remains"
                );
            }
        });
    }

    #[test]
    fn loom_lookup_survives_tombstoned_relocation() {
        let witness = KeyOracle::arm_hazard_witness();
        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let oracle = Arc::new(KeyOracle::new());
            oracle.place(SRC, KEY);
            ht_insert(&ht, KEY, KeyOracle::location(SRC), &*oracle)
                .expect("seed insert must find a slot");

            let ht_w = ht.clone();
            let oracle_w = oracle.clone();
            let writer = thread::spawn(move || {
                oracle_w.place(DST, KEY);
                oracle_w.tombstone(SRC);
                let relinked = ht_w.cas_location(
                    KEY,
                    KeyOracle::location(SRC),
                    KeyOracle::location(DST),
                    true,
                );
                oracle_w.place(SRC, OTHER);
                relinked
            });

            let found = ht_lookup(&ht, KEY, &*oracle).is_some();
            let _relinked = writer.join().unwrap();

            assert!(
                found,
                "live key reported absent across a tombstoned relocation"
            );
        });
        witness.assert_tombstone_reached();
    }

    /// Two concurrent ADDs racing for the LAST free slot in the table.
    ///
    /// Without `try_insert_empty_for_add`'s lost-CAS check, the losing ADD
    /// walks on looking for another empty slot. When there is not one — the
    /// table is otherwise full — it runs out of slots, out of buckets and out
    /// of ghosts, and reports `HashTableFull` for a key that is present. The
    /// duplicate guard never runs, because the loser never manages to publish
    /// anything for it to catch.
    ///
    /// This is the one thing that check buys that
    /// `check_for_duplicate_after_insert` cannot: the right ERROR, on a table
    /// with no room to spare.
    #[test]
    fn loom_concurrent_adds_on_a_full_table_report_key_exists() {
        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let oracle = Arc::new(KeyOracle::new());
            oracle.place(SRC, KEY);
            oracle.place(DST, KEY);

            // Leave exactly ONE free slot across both of the key's choices.
            let hash = ht.hash_key(KEY);
            let tag = MultiChoiceHashtable::tag_from_hash(hash);
            let choices = ht.bucket_indices(hash);
            let filler_tag = tag ^ 0xFFF;
            let mut filled = 0u64;
            for (n, &b) in choices[..2].iter().enumerate() {
                for slot in 0..Hashbucket::NUM_ITEM_SLOTS {
                    if n == 0 && slot == 0 {
                        continue; // the one free slot
                    }
                    filled += 1;
                    ht.bucket(b).items[slot].store(
                        Hashbucket::pack(filler_tag, 1, Location::new(0x100 + filled)),
                        Ordering::Release,
                    );
                }
            }

            let ht1 = ht.clone();
            let o1 = oracle.clone();
            let first = thread::spawn(move || ht_insert(&ht1, KEY, KeyOracle::location(SRC), &*o1));

            let second = ht_insert(&ht, KEY, KeyOracle::location(DST), &*oracle);
            let first = first.join().unwrap();

            // One ADD wins the slot; the other must be told the key exists,
            // never that the table is full.
            for r in [&first, &second] {
                assert!(
                    !matches!(r, Err(CacheError::HashTableFull)),
                    "an ADD reported HashTableFull for a key that is present"
                );
            }
            assert!(
                !(first.is_ok() && second.is_ok()),
                "both ADDs reported success for the same key"
            );
        });
    }

    /// Two concurrent ADDs of the SAME key.
    ///
    /// This is the race `try_insert_empty_for_add`'s lost-CAS branch exists
    /// for: both writers find the same empty slot, one CAS wins, and the loser
    /// must recognise that the word now in the slot is its OWN key rather than
    /// moving on to claim a second slot. Every other model races an ADD
    /// against a relocation, which never enters that branch.
    #[test]
    fn loom_concurrent_adds_leave_a_single_live_entry() {
        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let oracle = Arc::new(KeyOracle::new());
            // Both writers have already written their copy of the item.
            oracle.place(SRC, KEY);
            oracle.place(DST, KEY);

            let ht1 = ht.clone();
            let o1 = oracle.clone();
            let first = thread::spawn(move || ht_insert(&ht1, KEY, KeyOracle::location(SRC), &*o1));

            let second = ht_insert(&ht, KEY, KeyOracle::location(DST), &*oracle);
            let first = first.join().unwrap();

            assert!(
                !(first.is_ok() && second.is_ok()),
                "both ADDs reported success for the same key"
            );
            assert_eq!(
                KeyOracle::drain_live_entries(&ht),
                1,
                "concurrent ADDs must leave exactly one live entry"
            );
        });
    }

    /// Answers a fixed verdict per location, `Mismatch` for any other.
    struct Fixed(Vec<(Location, Verdict)>);

    impl KeyVerifier for Fixed {
        fn verify(&self, key: &[u8], location: Location, allow_deleted: bool) -> bool {
            self.check(key, location, allow_deleted) == Verdict::Match
        }

        fn check(&self, _key: &[u8], location: Location, _allow_deleted: bool) -> Verdict {
            self.0
                .iter()
                .find(|(l, _)| *l == location)
                .map_or(Verdict::Mismatch, |(_, v)| *v)
        }
    }

    /// An insert that meets an `Unknown` entry returns `KeyUnresolved` and
    /// publishes nothing, while another insert of the key, which can read
    /// that entry, races it.
    #[test]
    fn loom_an_unresolved_insert_publishes_nothing() {
        loom::model(|| {
            let (seed, blocked, racing) = (
                KeyOracle::location(SRC),
                KeyOracle::location(NEW),
                KeyOracle::location(DST),
            );
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let known = Fixed(vec![
                (seed, Verdict::Match),
                (blocked, Verdict::Match),
                (racing, Verdict::Match),
            ]);
            let _ = <MultiChoiceHashtable as Hashtable>::insert(&ht, KEY, seed, &known).unwrap();

            let ht1 = ht.clone();
            let racer = thread::spawn(move || {
                let known = Fixed(vec![
                    (seed, Verdict::Match),
                    (blocked, Verdict::Match),
                    (racing, Verdict::Match),
                ]);
                <MultiChoiceHashtable as Hashtable>::insert(&ht1, KEY, racing, &known).unwrap()
            });

            // This insert cannot read the seed's key or the racer's.
            let unknown = Fixed(vec![
                (seed, Verdict::Unknown),
                (racing, Verdict::Unknown),
                (blocked, Verdict::Match),
            ]);
            let result = <MultiChoiceHashtable as Hashtable>::insert(&ht, KEY, blocked, &unknown);
            let displaced = racer.join().unwrap();

            assert!(
                matches!(result, Err(CacheError::KeyUnresolved(_))),
                "an insert that met an unknown entry returned {result:?}"
            );
            assert_eq!(displaced.locations().collect::<Vec<_>>(), vec![seed]);
            assert!(
                !ht.remove(KEY, blocked),
                "an unresolved insert published its entry"
            );
            assert!(ht.remove(KEY, racing), "the racing insert's entry is live");
            assert!(!ht.remove(KEY, seed));
        });
    }

    /// Two `insert`s of an absent key leave exactly one live entry, and every
    /// other location either insert published is returned as displaced by
    /// exactly one of them, so its item is retired once.
    #[test]
    fn loom_concurrent_inserts_of_an_absent_key_leave_one_entry() {
        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let oracle = Arc::new(KeyOracle::new());
            oracle.place(SRC, KEY);
            oracle.place(DST, KEY);

            let ht1 = ht.clone();
            let o1 = oracle.clone();
            let first = thread::spawn(move || {
                <MultiChoiceHashtable as Hashtable>::insert(
                    &ht1,
                    KEY,
                    KeyOracle::location(SRC),
                    &*o1,
                )
            });
            let second = <MultiChoiceHashtable as Hashtable>::insert(
                &ht,
                KEY,
                KeyOracle::location(DST),
                &*oracle,
            )
            .expect("insert must find a slot");
            let first = first.join().unwrap().expect("insert must find a slot");

            let mut displaced: Vec<Location> =
                first.locations().chain(second.locations()).collect();
            displaced.sort_by_key(|location| location.as_raw());
            assert_eq!(
                KeyOracle::drain_live_entries(&ht),
                1,
                "concurrent inserts of an absent key left a duplicate entry"
            );
            assert_eq!(
                displaced.len(),
                1,
                "exactly one of the two published locations is displaced, once: {displaced:?}"
            );
        });
    }

    /// A SET and an ADD of an absent key leave exactly one live entry, and
    /// a SET that returned Ok is never left without one.
    ///
    /// Each publishes and then scans. When the ADD's slot is above the
    /// SET's, the SET withdraws its own and replaces the ADD's in place,
    /// while the ADD can withdraw on seeing the SET's; a writer that then
    /// finds no entry runs again.
    #[test]
    fn loom_a_set_racing_an_add_leaves_an_entry() {
        loom::model(|| {
            // One choice, so an ADD that publishes after the SET takes the
            // next slot of the same bucket, above the SET's.
            let ht = Arc::new(MultiChoiceHashtable::with_choices(4, 1));
            let oracle = Arc::new(KeyOracle::new());
            oracle.place(SRC, KEY);
            oracle.place(DST, KEY);

            let ht1 = ht.clone();
            let o1 = oracle.clone();
            let set = thread::spawn(move || {
                <MultiChoiceHashtable as Hashtable>::insert(
                    &ht1,
                    KEY,
                    KeyOracle::location(SRC),
                    &*o1,
                )
            });
            let ht2 = ht.clone();
            let o2 = oracle.clone();
            let add = thread::spawn(move || ht_insert(&ht2, KEY, KeyOracle::location(DST), &*o2));
            let set = set.join().unwrap();
            let add = add.join().unwrap();

            assert!(set.is_ok(), "the SET was refused: {set:?}");
            assert_eq!(
                KeyOracle::drain_live_entries(&ht),
                1,
                "a SET racing an ADD left no entry or two (ADD: {add:?})"
            );
        });
    }

    /// The publish-then-settle steps of a SET and an ADD of an absent key,
    /// with the SET's entry in slot 0 and the ADD's in slot 1 of one bucket:
    /// the order the full paths reach when the ADD's presence check runs
    /// before the SET publishes and its claim after. Each scan can see the
    /// other's entry; the SET withdraws its own, below the ADD's, and the
    /// ADD withdraws its own. A writer told to run again does, here by
    /// running its whole operation. Without that, the SET returns Ok with
    /// no entry.
    #[test]
    fn loom_a_set_and_an_add_that_see_each_other_keep_one_entry() {
        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::with_choices(4, 1));
            let oracle = Arc::new(KeyOracle::new());
            oracle.place(SRC, KEY);
            oracle.place(DST, KEY);
            let hash = ht.hash_key(KEY);
            let tag = MultiChoiceHashtable::tag_from_hash(hash);
            let bucket = ht.bucket_indices(hash)[0];
            let (set_loc, add_loc) = (KeyOracle::location(SRC), KeyOracle::location(DST));

            let ht1 = ht.clone();
            let o1 = oracle.clone();
            let set = thread::spawn(move || {
                ht1.bucket(bucket).items[0]
                    .store(Hashbucket::pack(tag, 0, set_loc), Ordering::Release);
                let mut displaced = Displaced::new();
                let done = ht1.settle_insert(
                    KEY,
                    tag,
                    &[bucket],
                    set_loc,
                    &*o1,
                    &mut |_| (),
                    &mut displaced,
                );
                let mut unlinked = displaced.locations().collect::<Vec<_>>();
                if !done {
                    unlinked.extend(
                        <MultiChoiceHashtable as Hashtable>::insert(&ht1, KEY, set_loc, &*o1)
                            .expect("insert")
                            .locations(),
                    );
                }
                unlinked
            });
            ht.bucket(bucket).items[1].store(Hashbucket::pack(tag, 0, add_loc), Ordering::Release);
            let add = match ht.settle_add(KEY, tag, &[bucket], (bucket, 1), add_loc, &*oracle) {
                Settle::Again => ht_insert(&ht, KEY, add_loc, &*oracle),
                Settle::Kept => Ok(()),
                Settle::Withdrawn | Settle::Taken => Err(CacheError::KeyExists),
            };
            let set_unlinked = set.join().unwrap();

            assert_eq!(
                KeyOracle::drain_live_entries(&ht),
                1,
                "SET unlinked {set_unlinked:?}, ADD returned {add:?}"
            );
        });
    }

    /// A one-choice table whose bucket for [`KEY`] is full, with `KEY`'s
    /// entry at `SRC` the coldest (frequency 0) and seven fillers of
    /// frequency 5 beside it, and a key that shares the bucket and whose
    /// SET therefore evicts `KEY`'s entry in pass 5. Returns the table and
    /// that key.
    ///
    /// One choice keeps the scans to eight slots. The writer's key is not one the oracle can name;
    /// no other entry carries its tag, so its insert never consults the
    /// verifier, and [`writer_entries`] counts its entry by tag and location.
    fn bucket_where_a_set_evicts_key(oracle: &KeyOracle) -> (Arc<MultiChoiceHashtable>, Vec<u8>) {
        let ht = MultiChoiceHashtable::with_choices(4, 1);
        let key_hash = ht.hash_key(KEY);
        let key_tag = MultiChoiceHashtable::tag_from_hash(key_hash);
        let bucket = ht.bucket_indices(key_hash)[0];
        let writer = (0..)
            .map(|i| format!("w{i}").into_bytes())
            .find(|k| {
                let hash = ht.hash_key(k);
                ht.bucket_indices(hash)[0] == bucket
                    && MultiChoiceHashtable::tag_from_hash(hash) != key_tag
            })
            .unwrap();
        let writer_tag = MultiChoiceHashtable::tag_from_hash(ht.hash_key(&writer));
        let filler_tag = (1..=0xFFF)
            .find(|t| *t != key_tag && *t != writer_tag)
            .unwrap();
        oracle.place(SRC, KEY);
        for slot in 0..Hashbucket::NUM_ITEM_SLOTS {
            let packed = if slot == 0 {
                Hashbucket::pack(key_tag, 0, KeyOracle::location(SRC))
            } else {
                Hashbucket::pack(filler_tag, 5, Location::new(0x100 + slot as u64))
            };
            ht.bucket(bucket).items[slot].store(packed, Ordering::Release);
        }
        (Arc::new(ht), writer)
    }

    /// A SET of `writer` at `NEW` into the full bucket. Returns the
    /// location of the entry it evicted.
    fn set_evicting(
        ht: &MultiChoiceHashtable,
        writer: &[u8],
        oracle: &KeyOracle,
    ) -> Option<Location> {
        <MultiChoiceHashtable as Hashtable>::insert_pinned(
            ht,
            writer,
            KeyOracle::location(NEW),
            oracle,
            |_| (),
            |_| Some(()),
        )
        .expect("a SET into a full bucket evicts")
        .evicted()
    }

    /// Entries for `writer` at `NEW`.
    fn writer_entries(ht: &MultiChoiceHashtable, writer: &[u8]) -> usize {
        let hash = ht.hash_key(writer);
        let tag = MultiChoiceHashtable::tag_from_hash(hash);
        let bucket = ht.bucket(ht.bucket_indices(hash)[0]);
        bucket
            .items
            .iter()
            .map(|slot| slot.load(Ordering::Acquire))
            .filter(|&p| {
                p != 0
                    && Hashbucket::tag(p) == tag
                    && Hashbucket::location(p) == KeyOracle::location(NEW)
            })
            .count()
    }

    /// A pass-5 eviction of `KEY`'s entry racing a DELETE of `KEY`: exactly
    /// one of them unlinks the entry, so its item is retired once, and the
    /// SET's entry is published.
    #[test]
    fn loom_a_hashtable_eviction_racing_a_delete_unlinks_the_entry_once() {
        loom::model(|| {
            let oracle = Arc::new(KeyOracle::new());
            let (ht, writer) = bucket_where_a_set_evicts_key(&oracle);

            let ht1 = ht.clone();
            let delete = thread::spawn(move || ht_remove(&ht1, KEY, KeyOracle::location(SRC)));
            let evicted = set_evicting(&ht, &writer, &oracle);
            let deleted = delete.join().unwrap();

            assert_ne!(
                deleted,
                evicted == Some(KeyOracle::location(SRC)),
                "DELETE unlinked: {deleted}; SET evicted {evicted:?}"
            );
            assert_eq!(KeyOracle::drain_live_entries(&ht), 0);
            assert_eq!(writer_entries(&ht, &writer), 1);
        });
    }

    /// A pass-5 eviction of `KEY`'s entry racing a relocation of `KEY` from
    /// `SRC` to `DST`: the eviction unlinks the entry wherever it is, and
    /// reports the location it unlinked. Reporting `SRC` after the entry
    /// moved to `DST` would retire the old copy and leave the new one live
    /// with no entry.
    #[test]
    fn loom_a_hashtable_eviction_racing_a_relocation_reports_where_it_unlinked() {
        loom::model(|| {
            let oracle = Arc::new(KeyOracle::new());
            let (ht, writer) = bucket_where_a_set_evicts_key(&oracle);

            let ht1 = ht.clone();
            let o1 = oracle.clone();
            let relocate = thread::spawn(move || o1.drain_relocate(&ht1, SRC, DST));
            let evicted = set_evicting(&ht, &writer, &oracle);
            let relinked = relocate.join().unwrap();

            let expected = KeyOracle::location(if relinked { DST } else { SRC });
            assert_eq!(evicted, Some(expected), "relinked: {relinked}");
            assert_eq!(KeyOracle::drain_live_entries(&ht), 0);
            assert_eq!(writer_entries(&ht, &writer), 1);
        });
    }

    /// `insert` must leave exactly ONE live entry for a key, in every
    /// interleaving and in every bucket.
    ///
    /// A key whose entry sits in its second-choice bucket, racing an `insert`
    /// that finds a free slot in the first-choice bucket: the insert must
    /// REPLACE the live entry, never publish a second one beside it. Two live
    /// entries mean a later `remove` unlinks one and leaves the other, so a
    /// deleted key reappears with a stale value.
    #[test]
    fn loom_insert_leaves_a_single_live_entry() {
        let witness = KeyOracle::arm_hazard_witness();
        loom::model(|| {
            let ht = Arc::new(MultiChoiceHashtable::new(4));
            let oracle = Arc::new(KeyOracle::new());
            oracle.place(SRC, KEY);
            ht_insert(&ht, KEY, KeyOracle::location(SRC), &*oracle)
                .expect("seed insert must find a slot");

            let ht_w = ht.clone();
            let oracle_w = oracle.clone();
            let writer = thread::spawn(move || oracle_w.drain_relocate(&ht_w, SRC, DST));

            // A racing SET for the same key, publishing a third location.
            oracle.place(NEW, KEY);
            let _ = <MultiChoiceHashtable as Hashtable>::insert(
                &ht,
                KEY,
                KeyOracle::location(NEW),
                &*oracle,
            );

            writer.join().unwrap();

            assert_eq!(
                KeyOracle::drain_live_entries(&ht),
                1,
                "insert published a duplicate entry for a key already in the table"
            );
        });
        witness.assert_reached();
    }

    // ---------------------------------------------------------------------
    // Writers of one key: SET, ADD and REPLACE in combination. CAS, DELETE
    // and relocation are not modelled here.
    //
    // Each model asserts, after every interleaving: at most one live entry
    // for the key; an entry is left if a SET returned Ok (nothing deletes);
    // at most one ADD returns Ok. They go through the public operations, so
    // they compile against any version of the protocol.
    // ---------------------------------------------------------------------

    fn bound() -> usize {
        bound_or(3)
    }

    /// `CRUCIBLE_LOOM_BOUND`, or `default` when it is not set.
    fn bound_or(default: usize) -> usize {
        std::env::var("CRUCIBLE_LOOM_BOUND")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    }

    /// What one write returned: whether it succeeded, and the locations
    /// its caller retires, the ones it unlinked and its own if it was not
    /// indexed.
    struct Outcome {
        ok: bool,
        freed: Vec<Location>,
    }

    fn set(ht: &MultiChoiceHashtable, cell: usize, verifier: &impl KeyVerifier) -> Outcome {
        let own = KeyOracle::location(cell);
        match <MultiChoiceHashtable as Hashtable>::insert(ht, KEY, own, verifier) {
            Ok(displaced) => Outcome {
                ok: true,
                freed: displaced.locations().collect(),
            },
            Err(_) => Outcome {
                ok: false,
                freed: vec![own],
            },
        }
    }

    fn add(ht: &MultiChoiceHashtable, cell: usize, verifier: &impl KeyVerifier) -> Outcome {
        let own = KeyOracle::location(cell);
        let (result, displaced) = <MultiChoiceHashtable as Hashtable>::insert_if_absent_pinned(
            ht,
            KEY,
            own,
            verifier,
            |_| Some(()),
        );
        let mut freed: Vec<Location> = displaced.locations().collect();
        if result.is_err() && !displaced.own_taken() {
            freed.push(own);
        }
        Outcome {
            ok: result.is_ok(),
            freed,
        }
    }

    fn replace(ht: &MultiChoiceHashtable, cell: usize, verifier: &impl KeyVerifier) -> Outcome {
        let own = KeyOracle::location(cell);
        match <MultiChoiceHashtable as Hashtable>::update_if_present(ht, KEY, own, verifier) {
            Ok(displaced) => Outcome {
                ok: true,
                freed: displaced.locations().collect(),
            },
            Err(_) => Outcome {
                ok: false,
                freed: vec![own],
            },
        }
    }

    /// Unlink and return every live entry for [`KEY`] at the cells' locations.
    fn drain_live(ht: &MultiChoiceHashtable) -> Vec<Location> {
        let mut live = Vec::new();
        for cell in [SRC, MID, DST, NEW] {
            let location = KeyOracle::location(cell);
            while ht.remove(KEY, location) {
                live.push(location);
            }
        }
        live
    }

    /// Each of `cells`' items is either still indexed or retired by exactly
    /// one caller.
    fn assert_freed_once(cells: &[usize], outcomes: &[&Outcome], live: &[Location]) {
        for &cell in cells {
            let location = KeyOracle::location(cell);
            let freed = outcomes
                .iter()
                .flat_map(|o| o.freed.iter())
                .filter(|&&l| l == location)
                .count();
            let indexed = live.iter().filter(|&&l| l == location).count();
            assert_eq!(
                freed + indexed,
                1,
                "item at cell {cell}: retired {freed} times, indexed {indexed} times"
            );
        }
    }

    /// A one-choice table, so every writer's slot is in one bucket and the
    /// scans are eight slots. With `ghost`, the bucket's last slot holds a
    /// ghost [`KEY`] left behind, which the first writer to reach its ghost
    /// pass takes over.
    fn one_bucket(ghost: bool) -> Arc<MultiChoiceHashtable> {
        let ht = MultiChoiceHashtable::with_choices(4, 1);
        if ghost {
            let hash = ht.hash_key(KEY);
            let tag = MultiChoiceHashtable::tag_from_hash(hash);
            let bucket = ht.bucket_indices(hash)[0];
            ht.bucket(bucket).items[Hashbucket::NUM_ITEM_SLOTS - 1]
                .store(Hashbucket::pack_ghost(tag, 2), Ordering::Release);
        }
        Arc::new(ht)
    }

    /// Two SETs and an ADD of an absent key.
    ///
    /// The interleaving that would leave no entry if a SET kept the highest
    /// entry whoever wrote it (SET1 publishes A, SET2 publishes B
    /// and unlinks A, the ADD publishes C above both, SET1 keeps C and
    /// unlinks B, the ADD withdraws C on seeing B) needs more preemptions
    /// than the default bound. `tests::writer_steps::two_sets_and_an_add_leave_the_key_an_entry`
    /// drives it directly.
    ///
    /// Two preemptions by default. An ADD writes its slot twice, to publish
    /// and to settle, and with three the ghost case takes over an hour in a
    /// debug build. A change to the protocol should be run with three: start
    /// the `Loom Concurrency Testing` workflow by hand, or set
    /// `CRUCIBLE_LOOM_BOUND=3`.
    fn two_sets_and_an_add(ghost: bool) {
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(bound_or(2));
        builder.check(move || {
            let ht = one_bucket(ghost);
            let oracle = Arc::new(KeyOracle::new());
            for cell in [SRC, MID, DST] {
                oracle.place(cell, KEY);
            }

            let (ht1, o1) = (ht.clone(), oracle.clone());
            let set1 = thread::spawn(move || set(&ht1, SRC, &*o1));
            let (ht2, o2) = (ht.clone(), oracle.clone());
            let set2 = thread::spawn(move || set(&ht2, MID, &*o2));
            let added = add(&ht, DST, &*oracle);
            let (set1, set2) = (set1.join().unwrap(), set2.join().unwrap());

            assert!(set1.ok && set2.ok, "a SET of a key with room was refused");
            let live = drain_live(&ht);
            assert_eq!(
                live.len(),
                1,
                "two SETs and an ADD (ADD Ok: {}) left no entry or two",
                added.ok
            );
            assert_freed_once(&[SRC, MID, DST], &[&set1, &set2, &added], &live);
        });
    }

    #[test]
    fn loom_two_sets_and_an_add_of_an_absent_key_leave_one_entry() {
        two_sets_and_an_add(false);
    }

    #[test]
    fn loom_two_sets_and_an_add_of_a_ghost_key_leave_one_entry() {
        two_sets_and_an_add(true);
    }

    /// A SET, an ADD and a REPLACE of an absent key. The default bound does
    /// not reach the interleaving that would leave two entries if a REPLACE
    /// did not scan (the SET publishes and finishes its scan before the ADD
    /// publishes, the REPLACE overwrites the ADD's entry in its slot, and
    /// the ADD's settle sees both and removes neither), so
    /// `tests::writer_steps::a_write_that_replaces_in_place_unlinks_the_lower_entry`
    /// tests the scan and
    /// `tests::writer_steps::a_replace_beside_an_adds_duplicate_leaves_one_entry` drives those
    /// steps.
    #[test]
    fn loom_a_set_an_add_and_a_replace_leave_one_entry() {
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(bound());
        builder.check(|| {
            let ht = one_bucket(false);
            let oracle = Arc::new(KeyOracle::new());
            for cell in [SRC, MID, DST] {
                oracle.place(cell, KEY);
            }

            let (ht1, o1) = (ht.clone(), oracle.clone());
            let setter = thread::spawn(move || set(&ht1, SRC, &*o1));
            let (ht2, o2) = (ht.clone(), oracle.clone());
            let adder = thread::spawn(move || add(&ht2, MID, &*o2));
            let replaced = replace(&ht, DST, &*oracle);
            let (setter, added) = (setter.join().unwrap(), adder.join().unwrap());

            assert!(setter.ok, "a SET of a key with room was refused");
            let live = drain_live(&ht);
            assert_eq!(
                live.len(),
                1,
                "ADD Ok: {}, REPLACE Ok: {}",
                added.ok,
                replaced.ok
            );
            assert_freed_once(&[SRC, MID, DST], &[&setter, &added, &replaced], &live);
        });
    }

    /// A SET and an ADD of an absent key that both return Ok leave the
    /// SET's value: the ADD's can only come first. A SET that sees the ADD's
    /// entry above its own must not give way to it.
    #[test]
    fn loom_a_set_and_an_add_that_both_succeed_leave_the_sets_value() {
        loom::model(|| {
            // The ghost puts the ADD's entry above the SET's when the ADD
            // takes it.
            let ht = one_bucket(true);
            let oracle = Arc::new(KeyOracle::new());
            oracle.place(SRC, KEY);
            oracle.place(DST, KEY);

            let (ht1, o1) = (ht.clone(), oracle.clone());
            let setter = thread::spawn(move || set(&ht1, SRC, &*o1));
            let added = add(&ht, DST, &*oracle);
            let setter = setter.join().unwrap();

            assert!(setter.ok, "a SET of a key with room was refused");
            let live = drain_live(&ht);
            assert_eq!(live.len(), 1, "ADD Ok: {}", added.ok);
            if added.ok {
                assert_eq!(
                    live,
                    [KeyOracle::location(SRC)],
                    "both returned Ok and the ADD's value was kept"
                );
            }
            assert_freed_once(&[SRC, DST], &[&setter, &added], &live);
        });
    }

    /// Answers `Unknown` for [`FOREIGN`], an entry of another key with
    /// [`KEY`]'s tag whose key is on disk, and asks the oracle otherwise.
    struct UnreadForeign(Arc<KeyOracle>);

    const FOREIGN: u64 = 0x3F00;

    impl KeyVerifier for UnreadForeign {
        fn verify(&self, key: &[u8], location: Location, allow_deleted: bool) -> bool {
            self.check(key, location, allow_deleted) == Verdict::Match
        }

        fn check(&self, key: &[u8], location: Location, allow_deleted: bool) -> Verdict {
            if location == Location::new(FOREIGN) {
                Verdict::Unknown
            } else if self.0.verify(key, location, allow_deleted) {
                Verdict::Match
            } else {
                Verdict::Mismatch
            }
        }
    }

    /// A SET and an ADD of an absent key while another key with the same
    /// tag, on disk, is written into the bucket. This model does not
    /// fail when the unread entry counts as the key's;
    /// `tests::writer_steps::an_add_beside_an_unread_entry_runs_again_when_no_entry_is_left`
    /// tests that rule.
    #[test]
    fn loom_an_unread_entry_of_another_key_does_not_stand_in_for_the_key() {
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(bound());
        builder.check(|| {
            let ht = one_bucket(false);
            let oracle = Arc::new(KeyOracle::new());
            oracle.place(SRC, KEY);
            oracle.place(DST, KEY);
            let hash = ht.hash_key(KEY);
            let tag = MultiChoiceHashtable::tag_from_hash(hash);
            let bucket = ht.bucket_indices(hash)[0];

            let (ht1, o1) = (ht.clone(), oracle.clone());
            let setter = thread::spawn(move || {
                <MultiChoiceHashtable as Hashtable>::insert(
                    &ht1,
                    KEY,
                    KeyOracle::location(SRC),
                    &UnreadForeign(o1),
                )
            });
            let ht2 = ht.clone();
            let foreign = thread::spawn(move || {
                let _ = ht2.bucket(bucket).items[Hashbucket::NUM_ITEM_SLOTS - 1].compare_exchange(
                    0,
                    Hashbucket::pack(tag, 0, Location::new(FOREIGN)),
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                );
            });
            let added = ht_insert(
                &ht,
                KEY,
                KeyOracle::location(DST),
                &UnreadForeign(oracle.clone()),
            );
            let setter = setter.join().unwrap();
            foreign.join().unwrap();

            let left = KeyOracle::drain_live_entries(&ht);
            assert!(left <= 1, "two entries (SET {setter:?}, ADD {added:?})");
            if setter.is_ok() {
                assert_eq!(left, 1, "the SET returned Ok with no entry (ADD {added:?})");
            }
        });
    }

    /// Two SETs of a key that left two ghosts, as two entries a race left
    /// do when both are evicted: each SET can take a ghost's slot, so each
    /// must scan after taking it. With one ghost this cannot fail: the
    /// writer that does not get the ghost runs its own ghost pass before it
    /// claims a slot, so its scan always sees the other's entry.
    #[test]
    fn loom_two_sets_of_a_key_with_two_ghosts_leave_one_entry() {
        writers_of_a_key_with_two_ghosts(false);
    }

    /// As above with an ADD in place of one SET.
    #[test]
    fn loom_a_set_and_an_add_of_a_key_with_two_ghosts_leave_one_entry() {
        writers_of_a_key_with_two_ghosts(true);
    }

    fn writers_of_a_key_with_two_ghosts(second_is_add: bool) {
        loom::model(move || {
            let ht = one_bucket(true);
            let hash = ht.hash_key(KEY);
            let tag = MultiChoiceHashtable::tag_from_hash(hash);
            let bucket = ht.bucket_indices(hash)[0];
            ht.bucket(bucket).items[Hashbucket::NUM_ITEM_SLOTS - 2]
                .store(Hashbucket::pack_ghost(tag, 1), Ordering::Release);
            let oracle = Arc::new(KeyOracle::new());
            oracle.place(SRC, KEY);
            oracle.place(DST, KEY);

            let (ht1, o1) = (ht.clone(), oracle.clone());
            let first = thread::spawn(move || set(&ht1, SRC, &*o1));
            let second = if second_is_add {
                add(&ht, DST, &*oracle)
            } else {
                set(&ht, DST, &*oracle)
            };
            let first = first.join().unwrap();

            assert!(first.ok, "a SET of a key with room was refused");
            assert!(second.ok || second_is_add);
            let live = drain_live(&ht);
            assert_eq!(live.len(), 1);
            assert_freed_once(&[SRC, DST], &[&first, &second], &live);
        });
    }

    /// Two ADDs of an absent key while another key's entry in slot 0 is
    /// deleted: one ADD can claim slot 1 while slot 0 is taken and the
    /// other slot 0 once it frees, so they publish in different slots, and
    /// each can see the other's entry and withdraw its own. The one that
    /// then finds no entry left runs again ([`Settle::Again`]); without
    /// that, both returned `KeyExists` and the key had no entry.
    #[test]
    fn loom_two_adds_with_a_slot_freeing_between_them_leave_one_entry() {
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(bound());
        builder.check(|| {
            let ht = one_bucket(false);
            let oracle = Arc::new(KeyOracle::new());
            oracle.place(SRC, KEY);
            oracle.place(DST, KEY);
            oracle.place(MID, OTHER);
            let other = KeyOracle::location(MID);
            let bucket = ht.bucket_indices(ht.hash_key(KEY))[0];
            let other_tag = MultiChoiceHashtable::tag_from_hash(ht.hash_key(KEY)) ^ 0xFFF;
            ht.bucket(bucket).items[0]
                .store(Hashbucket::pack(other_tag, 0, other), Ordering::Release);

            let (ht1, o1) = (ht.clone(), oracle.clone());
            let first = thread::spawn(move || add(&ht1, SRC, &*o1));
            let ht2 = ht.clone();
            let delete = thread::spawn(move || {
                let _ = ht2.bucket(bucket).items[0].compare_exchange(
                    Hashbucket::pack(other_tag, 0, other),
                    0,
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                );
            });
            let second = add(&ht, DST, &*oracle);
            let first = first.join().unwrap();
            delete.join().unwrap();

            assert!(!(first.ok && second.ok), "both ADDs returned Ok");
            let live = drain_live(&ht);
            assert_eq!(live.len(), 1, "ADDs: {}, {}", first.ok, second.ok);
            assert_freed_once(&[SRC, DST], &[&first, &second], &live);
        });
    }
}
