---
status: no-go
opened: 2026-12-21
updated: 2026-12-21
---

# The O(1) table of arXiv:2611.04186 does not support deletions

Status: NO-GO on adopting the paper's table or adding displacement to
`MultiChoiceHashtable`. Checking the hashtable against the paper found wrong
sizing documentation, and a cache that refuses new keys and evicts live items
when its hashtable is too small.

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
- **With deletions:** Ω(log log ε⁻¹) amortized per update for classical open
  addressing (each key's probe sequence is fixed) with fast queries, from
  earlier work the paper cites (Bender, Kuszmaul, Zhou). The paper also cites
  partner hashing, which is not classical and has O(1) inserts, deletes and
  queries at load factor 1. This entry did not evaluate it.
- **Growing classical tables:** the same Ω(log log ε⁻¹) bound, even without
  deletions (Theorem B.1).

The construction is a forest of binary trees that fill bottom up. A subtree is
full exactly when its root is full, so reading one node shows whether the
subtree has an empty slot. The paper has no implementation and no measurements.

## Evidence

### crucible's table is outside the insert-only case

- Eviction, expiry and DELETE remove entries, so the insert-only theorems do
  not apply.
- The table hashes a key to 2 buckets of 8 slots, one cache line each. When
  this was measured, an insert took an empty slot in the emptier bucket, else a
  ghost's slot, else failed with `HashTableFull`. It now evicts the least-read
  entry in the two buckets instead of failing. It never moves an entry.

### Replacing entries raises the refusal rate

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

The two-choice "replace" result does not depend on random removal or on the
absence of ghosts. A separate program (one seed, 2^16 buckets, not in the tree)
varied removal order (random, oldest first, batches of 1/128 of the entries),
left ghosts behind or not, and lengthened the warm-up from 3 to 12 turnovers.
Over all variants it refused 0.0002-0.0012% at 0.60, 0.17-0.19% at 0.70,
0.96-1.06% at 0.75 and 3.5-3.8% at 0.80.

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

`docs/operations.md`, `docs/configuration.md`, `server/config/example.toml` and
`server/config/redis.toml` count buckets as if each held one item. A bucket
holds 8. For 100M items `docs/operations.md` gives `hashtable_power = 28`, a
16 GiB table at 5% load. 2^25 buckets hold them at 37% load in 2 GiB (derived:
64 bytes a bucket).

The comments on `MultiChoiceHashtable::with_choices` give maximum loads of
about 70%, 80% and 85% for one, two and three choices, without a source. The
measurements above do not support the first at all, and support the other two
only while filling an empty table.

### An undersized table refuses new writes and evicts live items

`SegCache` with a 1 GiB heap, 8 MiB segments, 8-byte keys, 100-byte values, no
TTL and 40,000,000 distinct keys, one run per row with a fixed
hash seed. `server/config/example.toml` sets `hashtable_power = 16`, which is
524,288 slots.

| `hashtable_power` | Eviction | Accepted of first 6M | Accepted of 40M | Refused of 40M | Segments evicted |
| --- | --- | --- | --- | --- | --- |
| 16 | merge | 524,288 | 1,302,288 | 97% | 447 |
| 16 | random | 524,288 | 2,055,148 | 95% | 451 |
| 16 | fifo | 524,288 | 2,621,440 | 93% | 451 |
| 20 | merge | 5,999,996 | 27,875,251 | 30% | 447 |
| 20 | random | 5,999,996 | 34,271,576 | 14% | 451 |
| 20 | fifo | 5,999,996 | 35,044,102 | 12% | 451 |

- Every refusal was `HashTableFull`.
- Nothing was evicted in the first 8,000,000 sets. Eviction runs when the heap
  is short of segments; a full hashtable does not start it.
- `TieredCache::set` writes the item to a segment before it inserts into the
  hashtable, and marks the item deleted when the insert fails. Refused sets
  therefore fill the heap, and eviction then removes live items.

The program is not in the tree; CRUCIBLE-19 requires tests that cover this.
From reading the code, the server's RESP SET path retries for a bounded time,
writing the item to a segment again each time, then drops it and answers OK.

A run of 6,000,000 sets ends before eviction starts. On its own it suggests that
a full table accepts nothing new and that 2^20 buckets are enough for this heap.
Both are wrong.

## Decision

Do not implement the paper's construction:

- It supports inserts and queries only, and a cache deletes.
- Its probe path visits several tree nodes. A lookup here reads at most two
  cache lines of the table.

Do not add displacement (moving an entry to its other bucket to make room):

- **It saves memory only for some item counts.** Sizes are powers of two, so a
  higher load limit either halves the table or changes nothing. For 100M items
  it would halve a 2 GiB table (derived).
- **Moving an entry needs its key.** The slot holds 12 bits of the hash, and
  the other bucket's index needs more once the table has over 2^12 buckets.
  The key is in the backend's storage, which can be on disk. Deriving the
  second index from the first index and the tag would avoid this, but would
  limit each bucket to 4,096 partner buckets. That was not measured.
- **Readers take no lock.** A reader that has checked the destination bucket
  before the move and reaches the source after it misses a live key. Writing
  the copy before clearing the source does not prevent that. It also gives the
  key two entries with one location, and existing code assumes one. An
  overwrite replaces the first entry it finds and marks the old item deleted,
  which can leave the other entry naming that deleted item.
  `TieredCache::resolve_key` unlinks one of the two and marks their shared item
  deleted, which loses a live key.
- **A third choice is simpler.** It takes the refusal rate at 0.75 load from
  1% to 0.003% or less, for one more bucket fetched on every lookup, because
  `lookup` prefetches all of them. That is enough to halve the table in the
  100M example, which would run at 0.75.

Keep two choices, and size for a live load of 0.60 or less.

## Tasks

- **CRUCIBLE-19:** make writes succeed when a key's buckets are full, stop
  refused writes from consuming segments, and count `HashTableFull` separately
  from a full heap.
- **CRUCIBLE-20:** correct the sizing documentation and the load-factor
  comments, and recommend a default for `hashtable_power`.

## Reopen conditions

- **Third choice:** a deployment whose item count puts a two-choice table above
  0.60 load and where the next power of two does not fit. Measure hit and miss
  latency at two and three choices first; this entry did not.
- **Displacement:** index memory still limits capacity with three choices at
  0.75 load.
- **Partner hashing:** the same condition as displacement; evaluate the two
  together. It also moves entries, so the reader race above applies.
- **The paper's table:** crucible gains an index that is built once at a known
  size and then only read, such as one for a sealed disk region.
