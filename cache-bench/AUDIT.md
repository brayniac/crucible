# `cache-bench` Replay Harness Audit (Potemkin Policies)

Reference summary of `cache-bench/src/{replay,main,cachers,config,trace}.rs` and the four cache backends (`segcache`, `slab-cache`, `heap-cache`, `cache-rs`) against the six evaluation integrity checks from *Potemkin Policies: An Audit of LLM-Evolved Networking Heuristics* (arXiv:2612.15939).

## 1. Defined Correctness Checks Are Enforced (Not Defined-but-Uncalled)

The two oracle checks below run only when `[workload.trace] oracle = true`. That setting is off by default, needs a timestamped format (`twitter`) and needs a build with `--features virtual-clock`; `Config::validate_trace` rejects it otherwise. A replay without it classifies nothing and `hit_past_ttl` and `hit_unknown` stay 0 because they were never counted.

When the cache refuses a write (`set` returned an error), the oracle keeps the deadline of the last write it accepted, because that is the only copy the cache can still hold. It keys on `(key_id, key_len)`, as the cache keys on the padded key, and reads trace time through a clock that never steps backwards, as the engines' clocks do in `run_replay`.

| Check | Status | Details |
| --- | --- | --- |
| `OracleCounts::hit_past_ttl == 0` | **Enforced** | `replay::check_oracle_invariants` runs at the top of `replay::envelope_verdict` for `measured.oracle` and from `main::replay_gate_verdict` (called by `run_trace_replay`) for `warmup.oracle`. Nonzero values fail the run, exit status 1, with the count and cause. |
| `OracleCounts::hit_unknown == 0` | **Enforced** | Same hard gate as `hit_past_ttl`; flags an oracle/replay write-tracking disagreement as an error. |
| `oracle = true` on timestamp-free formats | **Enforced** | `apply_record` skips oracle classification when `record.timestamp_secs` is `None`. `Config::validate_trace` rejects `oracle = true` on `oracleGeneral` / `oracleGeneralCsv` so an enabled oracle cannot silently classify zero records. |
| Trace order | **Enforced** | `replay::check_trace_order` rejects a warmup or measured window with a record stamped more than 60 s behind the latest one read, in builds with `virtual-clock`. Every such record is counted, and the report prints the count and the largest step. |
| `measured.miss_ratio().is_some()` | **Enforced** | `replay::envelope_verdict` rejects windows with zero GETs. |
| `measured.set_errors == 0` | **Enforced** | `replay::envelope_verdict` rejects any refused write and breaks down dominant cause (`hashtable_full`, `out_of_memory`, `value_too_long`, or mixed). |
| `stats.oversized` | **Reported, non-fatal** | Values exceeding `max_value_bytes` are skipped without truncating and tallied in `measured.oversized` (printed in the replay report). |

## 2. Virtual-Clock Propagation Across Backends

A build without `virtual-clock` still accepts `twitter` traces on `segment` and `cachers`: expiry follows wall time there, so a TTL longer than the replay's wall time does not fire, however much trace time passes. `run_trace_replay` prints which clock is in use.

Under `--features virtual-clock`, `replay::run_replay` advances the thread-local virtual clock before every record carrying `timestamp_secs` (`cache_core::clock::set_virtual_now` and, with `cache-rs`, `cache_rs::clock::set_virtual_now`).

| Backend | Expiry clock source | Replay status on TTL-bearing traces (`twitter`) |
| --- | --- | --- |
| `segment` (`segcache` / `cache-core`) | `cache_core::clock::now_unix_secs()` across `TtlLayer`, `FifoLayer`, `SliceSegment`, `DiskLayer`, `IoUringLayer`, `DiskSegmentMeta` | **Wired & verified** |
| `cachers` (`pelikan-io/cache-rs`) | `cache_rs::clock::set_virtual_now(secs)` via `cache_rs?/virtual-clock` feature | **Wired & verified** |
| `slab` (`slab-cache`) | Reads `clocksource::coarse::UnixInstant::now()` directly in `cache/slab/src/item.rs:23` and subtracts `EXPIRE_BASE_EPOCH` (2024-01-01), saturating 2020-era and trace-relative timestamps to 0; LRA `last_accessed` (`cache/slab/src/class.rs:269,349`) uses the same clock | **Rejected in `Config::validate_trace`** (follow-up required to redesign slab epoch/clock) |
| `heap` (`heap-cache`) | Reads `clocksource::coarse::UnixInstant::now()` directly in `cache/heap/src/entry.rs:56` (and `list_storage.rs`, `hash_storage.rs`, `set_storage.rs`) | **Rejected in `Config::validate_trace`** (follow-up required to wire `cache_core::clock::now_unix_secs()`) |

Non-TTL formats (`oracleGeneral`, `oracleGeneralCsv`, where `ttl_secs = 0` and `timestamp_secs = None`) remain permitted on `slab` and `heap`.

## 3. Policy and Workload Inputs Reach the Engine Without Silent Zeroing or Drops

- **TTLs (`record.ttl_secs`):** `record.ttl_secs == 0` means no expiry in Twitter traces and in `Oracle::write` (`u32::MAX`). `replay::record_ttl` hands the cache `Some(Duration::from_secs(u32::MAX as u64))` for it, which lands in the top TTL bucket (~97 days) on `SegCache` (`cache/segcache/src/lib.rs:943`) and `CacheRs`. `None` would mean `DEFAULT_TTL` (3600 s) on the crucible backends. Positive TTLs are passed as `Some(Duration::from_secs(ttl))`. `oracleGeneral` records all have `ttl_secs == 0`, so they also take the top bucket. A unit test pins the zero-TTL mapping.
- **Key and value lengths:** `write_key` zero-pads to `record.key_len` without truncating wider IDs. `apply_record` slices `&value_pool[..value_len]` and skips values exceeding `max_value_bytes` rather than truncating.
- **Op codes:**
  - `Get` / `Gets` call `cache.with_value`, updating hits/misses, `get_bytes`/`hit_bytes`, and (when `insert_on_miss` is true) synthesizing `store` on miss.
  - `Delete` calls `cache.delete` and `oracle.delete`.
  - `Incr` / `Decr` call `cache.with_value` (bumping frequency without inventing keys on miss, matching counter semantics; deliberately read-only because traces omit the delta).
  - `Set`, `Add`, `Cas`, `Replace`, `Append`, `Prepend` all replay as unconditional `cache.set` and `oracle.write` (consistent between cache and oracle, though conditional/concatenation semantics are collapsed).
  - Unknown op codes abort the reader (`InvalidData`) rather than defaulting.
- **Frequency updates:**
  - `SegCache::with_value` -> `TieredCache::with_item` -> `hashtable.lookup` increments ASFC frequency (deterministic PRNG up to 127). `SegCache::contains` uses `hashtable.contains` (no frequency bump).
  - `CacheRs::with_value` -> `inner.get` increments frequency; `CacheRs::contains` uses `get_no_freq_incr` (no frequency bump).
  - `HeapCache::contains_key` (`cache/heap/src/lib.rs:640`) calls `hashtable.lookup` (bumps frequency), though `retained_sizes` probes only after the measured window closes.
  - **Known backend gap (`slab` disk tier):** `SlabCache::with_value` (`cache/slab/src/lib.rs:852`, delegating to `SlabCache::with_item` at `cache/slab/src/lib.rs:655`) calls `pin_ram_item` only and does not read from its disk tier (unlike `SlabCache::get_item`), and `create_slab` does not pass `demotion_threshold`.
- **`retained_sizes` tracking:** Gated on `stats.sets > before.sets` in `replay::run_replay`, recording `insert_on_miss` fills and successful writes while excluding `Incr`/`Decr`, `Delete`, oversized skips, and failed sets.
- **Config knob reachability:**
  - `Config::validate_main_cache` and `Config::validate_backend_knobs` reject `main_policy` on non-`segment` backends or non-`s3fifo` policies, reject `main_merge_segments`, `main_target_ratio`, `main_cost_exponent`, and `overwrite_reclaim` on non-`segment` backends (and merge knobs on non-merge policies or `main_policy = "clock"`), reject `[cache.disk] enabled = true` on `cachers`, and reject a nonzero `[cache.disk] demotion_threshold` on `slab` when the disk tier is enabled.
  - `hashtable_seed` remains accepted on `cachers` by design (`cache-rs` uses fixed deterministic hash seeds unconditionally, so shared config templates work across both engines).
  - **Known backend gap (`segcache` disk tier):** `DiskTierConfig::promotion_threshold` is accepted in config and passed to `segcache`, where it is unused (noted in `docs/journal/2026-09-28-shadowed-ram-tier.md:287`).

## 4. Capacity and Memory-Bound Enforcement

- **Hard allocation bounds:** `SegCache`, `CacheRs`, and `SlabCache` pre-allocate fixed segment/slab pools sized to `heap_size / segment_size`. `HeapCache` enforces `memory_limit` (`bytes_limit`) via `ensure_memory_available` (`cache/heap/src/lib.rs:537`).
- **Fill-envelope check:** `replay::envelope_verdict` rejects runs with `total_segments > 0`, `free_segments > 8`, and `free_segments * 100 > total_segments * 25`. Both `SegCache` and `CacheRs` populate `CacheInternalStats::{free_segments, total_segments, live_bytes, written_bytes, capacity_bytes}`.
- **Known gaps (follow-ups):**
  - `SlabCache` and `HeapCache` inherit the default `Cache::internal_stats() -> None`, so `envelope_verdict`'s fill check is skipped on `oracleGeneral` replays for those backends.
  - `CacheRs::internal_stats()` reads metriken's process-global registry. `cache-rs`'s `metrics` feature is disabled (see `cache-bench/Cargo.toml`), so `find_counter("segment_evict")` returns `None` and the fill check is skipped; the replay prints a note that it was.
  - `cache.internal_stats()` is read once at the end of replay rather than differenced across the warmup boundary, so cumulative counters (`evictions`, `demotions`, `expirations`, `disk_hits`) include warmup activity even though `no_eviction_note` labels them "in the measured window".

## 5. OMR (`miss_ratio`) and BMR (`byte_miss_ratio`) Co-Reporting

- `ReplayStats::miss_ratio()` (OMR, from GET hit/miss counts) and `ReplayStats::byte_miss_ratio()` (BMR, from `hit_bytes` / `get_bytes` taken from `record.value_len`, independent of engine internals) are printed side-by-side in `main::print_replay_report` (`MISS RATIO:` and `BYTE MISS:`).
- **Population nuances:**
  - Zero-length values contribute to OMR but not BMR (documented on `ReplayStats::byte_miss_ratio`).
  - `Op::Incr` / `Op::Decr` contribute to OMR (`hits`/`misses`) and `oracle`, but not to BMR (`get_bytes`/`hit_bytes`).
  - Per-interval steady-state tracking (`ReplayOutcome::intervals` and `tail_spread`) tracks interval OMR only, not interval BMR.

## 6. Reproducibility, Fairness, and Trace Integrity

- **Hashtable parity:** `cachers::cachers_hash_power(p) = p + 3` equalizes slot counts between crucible (`2^p` buckets x 8 slots) and cache-rs (`2^(p+3)` slots), with regression tests ensuring it is not the identity.
- **Seeds:** `hashtable_seed` and `eviction_seed` are plumbed and tested on `segment`, `eviction_seed` is plumbed and tested on `cachers`, and both are explicitly rejected on `slab` and `heap` (note: `slab` random eviction reads `SystemTime::now()` in `cache/slab/src/allocator.rs:473`; `heap` random and LFU eviction step a deterministic `eviction_counter` initialized to `0` at `cache/heap/src/lib.rs:2269`, though `eviction_seed` is not configurable).
- **Trace framing:** Partial trailing records return `UnexpectedEof`, unknown op codes return `InvalidData`, and `.zst` decompression is determined strictly by file extension.
- **Determinism:** Replay is single-threaded, so thread interleaving does not affect results. Repeatable runs also need `hashtable_seed` and `eviction_seed` on `segment`, and `eviction_seed` on `cachers`. `slab` and `heap` accept no seeds; slab `lra` eviction reads the wall clock (`last_accessed`) and `random` eviction reads `SystemTime::now()`. Warmup stats and latencies are kept apart from the measured window.
