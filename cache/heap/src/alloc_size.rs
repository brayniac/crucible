//! What the allocator uses for an allocation, as `bytes_used` counts it.
//!
//! A hash, list or set is many small allocations: its key, its container,
//! and each field, value, element or member. The allocator rounds each up
//! to one of its size classes and, for glibc's malloc, adds a header, so a
//! Box of 8 bytes uses 32 under glibc and 8 under jemalloc. Counting the
//! bytes asked for would count a collection of small elements as a fraction
//! of what it uses.
//!
//! Which allocator is modelled follows the `jemalloc` feature: the server
//! built with its own `jemalloc` feature makes jemalloc the global allocator
//! and enables this crate's. Without it, glibc's malloc is modelled, the
//! system allocator on the Linux hosts the server runs on.
//!
//! The containers' own layouts are in the functions below, each checked by
//! a test against the allocations the container asks for.

use std::mem::size_of;

/// Bytes the allocator uses for an allocation of `size` bytes. Zero for
/// zero: a `Box<[u8]>` of no bytes and an empty `Vec` do not allocate.
#[inline]
pub(crate) fn alloc_bytes(size: usize) -> usize {
    if size == 0 {
        return 0;
    }
    #[cfg(feature = "jemalloc")]
    {
        jemalloc_usable(size)
    }
    #[cfg(not(feature = "jemalloc"))]
    {
        glibc_chunk(size)
    }
}

/// jemalloc's size class for `size` (> 0): 8, then multiples of 16 to 128,
/// then four classes per doubling (160, 192, 224, 256, 320, ...).
#[cfg_attr(not(feature = "jemalloc"), allow(dead_code))]
#[inline]
fn jemalloc_usable(size: usize) -> usize {
    if size <= 8 {
        return 8;
    }
    if size <= 128 {
        return (size + 15) & !15;
    }
    // In (2^k, 2^(k+1)] the classes are 2^(k-2) apart.
    let k = usize::BITS - 1 - (size - 1).leading_zeros();
    let spacing = 1usize << (k - 2);
    (size + spacing - 1) & !(spacing - 1)
}

/// Requests from this size up are mapped by glibc, rather than taken from
/// its heap: its default `M_MMAP_THRESHOLD`.
#[cfg_attr(feature = "jemalloc", allow(dead_code))]
const GLIBC_MMAP_THRESHOLD: usize = 128 * 1024;

/// glibc's chunk for `size` (> 0): the request and an 8-byte header rounded
/// up to 16, at least 32; a mapped request is rounded up to pages.
#[cfg_attr(feature = "jemalloc", allow(dead_code))]
#[inline]
fn glibc_chunk(size: usize) -> usize {
    if size >= GLIBC_MMAP_THRESHOLD {
        return (size + 16 + 4095) & !4095;
    }
    ((size + 8 + 15) & !15).max(32)
}

/// Bytes a `Box<[u8]>` of `len` bytes uses.
#[inline]
pub(crate) fn boxed_bytes(len: usize) -> usize {
    alloc_bytes(len)
}

/// Control bytes the table of a `std` `HashMap` scans at once, which it
/// keeps past its last bucket: 16 with SSE2, otherwise (as on ARM64) 8.
const GROUP_WIDTH: usize = if cfg!(all(
    any(target_arch = "x86", target_arch = "x86_64"),
    target_feature = "sse2"
)) {
    16
} else {
    8
};

/// Bytes the table of a `std` `HashMap` or `HashSet` of entries of
/// `entry_size` bytes, aligned to 8, uses at the capacity it was allocated
/// with (see [`Table`]): a bucket of `entry_size` bytes and a control byte
/// per bucket, and [`GROUP_WIDTH`] control bytes more, the buckets padded to
/// the group's width. The buckets are a power of two, of which 7 in 8 are
/// usable from 8 buckets up and all but one below.
#[inline]
pub(crate) fn hash_table_bytes(capacity: usize, entry_size: usize) -> usize {
    if capacity == 0 {
        return 0;
    }
    let buckets = if capacity < 8 {
        capacity + 1
    } else {
        capacity / 7 * 8
    };
    let align = GROUP_WIDTH.max(8);
    let data = (buckets * entry_size + align - 1) & !(align - 1);
    alloc_bytes(data + buckets + GROUP_WIDTH)
}

/// A `std` `HashMap` or `HashSet` with the capacity of its table, which
/// `capacity()` does not report once an entry has been removed: it reports
/// the entries plus the inserts left before the table must grow, and a
/// removal that leaves a tombstone does not give an insert back. Right after
/// the table is allocated, or grows, the two are equal; a table never
/// shrinks here. So the largest `capacity()` seen after each write is the
/// table's.
pub(crate) struct Table<M> {
    map: M,
    capacity: usize,
}

/// A table whose `capacity()` [`Table`] can read.
pub(crate) trait TableCapacity {
    /// `capacity()`.
    fn table_capacity(&self) -> usize;
}

impl<K, V, S> TableCapacity for std::collections::HashMap<K, V, S> {
    #[inline]
    fn table_capacity(&self) -> usize {
        self.capacity()
    }
}

impl<T, S> TableCapacity for std::collections::HashSet<T, S> {
    #[inline]
    fn table_capacity(&self) -> usize {
        self.capacity()
    }
}

impl<M: TableCapacity> Table<M> {
    /// `map`, just built, with no entry removed since.
    pub(crate) fn new(map: M) -> Self {
        let capacity = map.table_capacity();
        Self { map, capacity }
    }

    /// Change the map with `f`.
    #[inline]
    pub(crate) fn with_mut<R>(&mut self, f: impl FnOnce(&mut M) -> R) -> R {
        let result = f(&mut self.map);
        self.capacity = self.capacity.max(self.map.table_capacity());
        result
    }

    /// Bytes the table uses, for entries of `entry_size` bytes.
    #[inline]
    pub(crate) fn bytes(&self, entry_size: usize) -> usize {
        hash_table_bytes(self.capacity, entry_size)
    }
}

impl<M> std::ops::Deref for Table<M> {
    type Target = M;

    #[inline]
    fn deref(&self) -> &M {
        &self.map
    }
}

/// Bytes a `Vec` or `VecDeque` of `T` uses at `capacity`.
#[inline]
pub(crate) fn vec_bytes<T>(capacity: usize) -> usize {
    alloc_bytes(capacity * size_of::<T>())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jemalloc_classes() {
        let classes = [
            (1, 8),
            (8, 8),
            (9, 16),
            (17, 32),
            (128, 128),
            (129, 160),
            (256, 256),
            (257, 320),
            (513, 640),
            (4097, 5120),
        ];
        for (size, class) in classes {
            assert_eq!(jemalloc_usable(size), class, "size {size}");
        }
    }

    #[test]
    fn glibc_chunks() {
        let chunks = [(1, 32), (24, 32), (25, 48), (40, 48), (41, 64), (272, 288)];
        for (size, chunk) in chunks {
            assert_eq!(glibc_chunk(size), chunk, "size {size}");
        }
    }

    #[test]
    fn nothing_for_nothing() {
        assert_eq!(alloc_bytes(0), 0);
        assert_eq!(hash_table_bytes(0, 32), 0);
        assert_eq!(vec_bytes::<Box<[u8]>>(0), 0);
    }
}
