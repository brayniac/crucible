---
status: no-go
opened: 2026-12-21
updated: 2026-12-21
---

# Constant-time inserts at load factor 1 need a table that never deletes

Status: NO-GO on adopting the paper's table or adding displacement to
`MultiChoiceHashtable`. Checking the hashtable against the paper found wrong
sizing documentation and a cache that stops accepting new keys when its
hashtable fills.

Paper: Farach-Colton, Krapivin, Kuszmaul, *Incremental Open Addressing Has No
Time-Space Tradeoff*, [arXiv:2611.04186v1](https://arxiv.org/abs/2611.04186)
(preprint, 3 Nov 2026).

## Goal

Decide whether the paper's results apply to crucible's shared hashtable, and
whether the table should run at a higher load than it does.

## Scope

In: the construction and bounds in the paper; how `MultiChoiceHashtable`
behaves as it fills; the documented sizing advice.

Out: lookup latency by number of choices; the cost of a cache miss on a second
or third bucket; resizing the table at run time.

## What the paper shows

ε is the empty fraction, so the load factor is 1 - ε.

- **Insert-only, fixed capacity:** O(1) expected inserts, hits and misses at
  every load up to a full table (Theorem 1.1). It moves entries on insert.
- **Insert-only, never moving an entry:** O(1) expected inserts and O(1)
  average hits (Theorem 1.2). The bound does not cover misses.
- **With deletions:** Ω(log log ε⁻¹) per operation, from earlier work the
  paper cites (Bender, Kuszmaul, Zhou).
- **Growing tables:** the same Ω(log log ε⁻¹) bound, even without deletions
  (Theorem B.1).

The construction is a forest of binary trees that fill bottom up. A subtree is
full exactly when its root is full, so one node read answers "is there room
below here". The paper has no implementation and no measurements.

## Evidence

### crucible's table is outside the insert-only case

- Eviction, expiry, DELETE and overwrite all remove or replace entries, so the
  deletion bound applies.
- The table hashes a key to 2 buckets of 8 slots, one cache line each. An
  insert takes an empty slot in the emptier bucket, else a ghost's slot, else
  fails with `HashTableFull`. It never moves an entry.

### Deletions cost load factor here too

Measured with `cargo run --release -p cache-core --example hashtable_load`:
2^16 buckets, single-threaded, live entries only (no ghosts), range over four
hash seeds, on an arm64 Mac that was running other work. The figures are
counts, not timings. "Replace" holds the live count constant while removing
random entries and inserting new keys.

Inserts refused, two choices (what every backend uses):

| Load | Filling an empty table | Replacing entries |
| --- | --- | --- |
| 0.50 | 0 | 0 |
| 0.60 | 0 | 0.0003-0.0008% |
| 0.70 | 0-0.0003% | 0.19-0.20% |
| 0.75 | 0.0008-0.0013% | 1.04-1.07% |
| 0.80 | 0.016-0.021% | 3.80-3.83% |
| 0.85 | 0.15% | 10.2% |

At 0.80 the same table refuses about 200 times as many inserts once entries
are being replaced. A load limit measured by filling an empty table does not
hold for a running cache.

Inserts refused while replacing, by number of choices:

| Load | 1 | 2 | 3 | 4 |
| --- | --- | --- | --- | --- |
| 0.60 | 8.1% | 0.0003-0.0008% | 0 | 0 |
| 0.75 | 21.6-21.7% | 1.04-1.07% | 0.002-0.003% | 0 |
| 0.80 | 28.9-29.0% | 3.80-3.83% | 0.12-0.13% | 0.0006-0.0009% |

The load at the first refused insert falls as the table grows. Filling with
two choices, it is 0.74-0.78 at 2^12 buckets, 0.69-0.75 at 2^16 and 0.68-0.71
at 2^20. With one choice it is 0.12-0.13 at 2^20.

### The documented sizes are about 8 times too large

`docs/operations.md`, `docs/configuration.md` and `server/config/example.toml`
count buckets as if each held one item. A bucket holds 8. For 100M items
`docs/operations.md` gives `hashtable_power = 28`, a 16 GiB table at 5% load.
2^25 buckets hold them at 37% load in 2 GiB (derived: 64 bytes a bucket).

The comments on `MultiChoiceHashtable::with_choices` give maximum loads of
about 70%, 80% and 85% for one, two and three choices, without a source. The
measurements above do not support the first at all, and support the other two
only while filling an empty table.

### A full table stops new writes

`SegCache` with a 1 GiB heap, 8 MiB segments and `hashtable_power = 16` (the
values in `server/config/example.toml`), 8-byte keys, 100-byte values and no
TTL, under merge and under random eviction:

- It stored 524,288 items, which is every slot, and refused the other
  5,475,712 of 6,000,000 sets with `HashTableFull`.
- It evicted nothing. Eviction runs when the heap is short of segments, and
  the heap was not.

At `hashtable_power = 20` it refused 4 of 6,000,000. The program for this
measurement is not in the tree; CRUCIBLE-19 requires a test that covers it.
From reading the code, the server's RESP SET path retries for a bounded time,
then drops the item and answers OK.

## Decision

Do not implement the paper's construction:

- Its O(1) bound does not hold for a table with deletions.
- Its probe path visits several tree nodes. A lookup here reads at most two
  cache lines of the table.

Do not add displacement (moving an entry to its other bucket to make room):

- **The most it can save is small.** An entry takes 8 bytes, so a table at
  0.60 load costs 13.3 bytes an item and a full one costs 8 (derived). The
  bucket count is a power of two, so the chosen size can leave the load
  anywhere in a 2x range below the limit, which outweighs that saving.
- **Moving an entry needs its key.** The slot holds 12 bits of the hash, and
  the other bucket's index needs more once the table has over 2^12 buckets.
  The key is in the segment, or on disk.
- **Readers take no lock.** A reader that has passed the destination bucket
  before the move and reaches the source after it misses a live key.
  Publishing the copy first gives the key two entries, and
  `resolve_duplicates` unlinks one of them.
- **A third choice is simpler.** It takes the refusal rate at 0.75 load from
  1% to 0.003% or less, for one more bucket read on a miss.

Keep two choices, and size for a live load of 0.60 or less.

## Tasks

- **CRUCIBLE-19:** make writes succeed when a key's buckets are full, and count
  `HashTableFull` separately from a full heap.
- **CRUCIBLE-20:** correct the sizing documentation and the load-factor
  comments, and recommend a default for `hashtable_power`.

## Reopen conditions

- **Third choice:** a deployment whose item count puts a two-choice table above
  0.60 load and where the next power of two does not fit. Measure hit and miss
  latency at two and three choices first; this entry did not.
- **Displacement:** index memory still limits capacity with three choices at
  0.75 load.
- **The paper's table:** crucible gains an index that is built once at a known
  size and then only read, such as one for a sealed disk region.
