---
status: done
opened: 2027-01-01
updated: 2027-01-01
---

# More choices match an overload-sized cascade on refusals up to 0.80 load

`MultiChoiceHashtable` hashes a key to N buckets of 8 slots and never moves an
entry. With 2 choices, which every backend uses, it must stay below about 0.60
load ([2026-12-21](2026-12-21-incremental-open-addressing.md)). This compares
two ways to allow a higher load:

- **More choices:** N = 3 to 8.
- **A cascade** ([arXiv:2609.39233](https://arxiv.org/abs/2609.39233)): a key
  has one bucket in a large first level. If that is full the key goes to a
  smaller second level, then a third, and so on. Nothing moves. A miss reads
  every level.

**Method.** Tables of 8.4M slots (2^20 buckets for N choices) are filled to a
fixed load. Then a random live key is deleted and a new one inserted, over and
over. An insert that finds no free slot is counted as refused and retried with
another key. There are 4 hash seeds with 20 measured turnovers each (one
turnover is as many steps as there are live entries), about 5e8 inserts per
result. Only counts were taken, no times. They come from a model of the table.
In 50 runs at 2^16 buckets it accepted and refused the same inserts as the real
table, and in a further check it put every entry in the same bucket.

Refused inserts per attempt:

| Load | 2 choices | 3 | 4 | 5 | 6 | 7 | 8 | Cascade, 8-slot buckets | Cascade, 16-slot |
|---|---|---|---|---|---|---|---|---|---|
| 0.70 | 1.9e-3 | 3.2e-8 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 0.75 | 1.1e-2 | 2.1e-5 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 0.80 | 3.8e-2 | 1.2e-3 | 8.4e-6 | 2.4e-8 | 0 | 0 | 0 | 0 | 0 |
| 0.85 | 1.0e-1 | 1.6e-2 | 1.4e-3 | 8.5e-5 | 3.7e-6 | 1.2e-7 | 5e-9 | 0 | 0 |
| 0.90 | 2.3e-1 | 8.8e-2 | 2.9e-2 | 8.4e-3 | 2.3e-3 | 5.8e-4 | 1.4e-4 | 7.9e-2 | 1.4e-2 |

0 means none seen: below about 8e-9 (95%). 3 choices at 0.70 rests on 15
refusals, 5 choices at 0.80 on 13, 8 choices at 0.85 on 3.

- A mean-field model that treats a key's buckets as independent predicts these
  rates within 2%, except where fewer than 100 refusals were seen.
- **A cascade is not shown to refuse fewer.** The test, set before the runs: at
  some load a cascade reads at most 8 cache lines per miss and refuses
  measurably fewer inserts than every table that reads no more lines. At 0.70
  and 0.75, tables with 4 or more choices also refused none; at 0.80, tables
  with 6 or more.
- **The costs differ.** At 0.80 the 8-slot cascade scans 1.45 buckets per hit
  and reads 7 lines per miss; 6 choices scan 2.59 and read 6.

Not measured: the time a lookup takes, concurrent inserts, deletes that leave
ghosts at 2^20 buckets, and tables of 2^24 buckets.

`hashtable_load.rs` now uses `insert_if_absent`. Since #76 `insert` evicts when
the buckets are full, so the example saw no refusals and then failed an
assertion.

Harness: `cargo run --release -p cache-core --example cascade_vs_choices`.
Scripts and results: `docs/experiments/crucible-122/`. Task: CRUCIBLE-122.
