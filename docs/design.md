# Design Philosophy

This document explains the design decisions behind Crucible and why we built things the way we did.

## Goals

Crucible is built for **production cache deployments where performance matters**. Our target is sub-millisecond p99 latency at hundreds of thousands of requests per second. This goal drives every architectural decision.

Non-goals:
- Feature parity with Redis (we support a subset of commands)
- Clustering or replication (use an external proxy)
- Persistence (this is a cache, not a database)

## Why We Don't Use Tokio

Tokio is an excellent async runtime for general-purpose Rust applications. We evaluated it extensively and chose to build our own I/O layer instead. Here's why:

### 1. Completion-Based vs Async/Await

Tokio uses Rust's async/await with a work-stealing task scheduler. Tasks can be moved between threads, and the scheduler adds overhead to every `.await` point.

Crucible uses a **completion-based event loop**:

```rust
loop {
    driver.poll(timeout)?;
    for completion in driver.drain_completions() {
        handle(completion);
    }
}
```

This model:
- **No task scheduler**: Workers run a simple loop with no scheduling decisions
- **No context switching**: Each completion is handled immediately, in order
- **Predictable latency**: No variance from work-stealing or task migration
- **Cache-friendly**: Data stays on one core, in L1/L2 cache

For a cache server handling millions of simple GET/SET operations, the overhead of task scheduling is measurable.

### 2. Direct Access to io_uring Features

Linux's io_uring provides features that dramatically reduce system call overhead and enable zero-copy I/O.

**Why not Tokio?** Tokio uses epoll/kqueue, not io_uring. It doesn't support any of these features.

**Why not tokio-uring or glommio?** These provide io_uring with async/await, but the fundamental issue is the async model itself:
- Buffer lifetimes across `.await` points are complex (futures are state machines)
- Zero-copy send requires holding buffers until kernel signals completion—awkward with async ownership
- We wanted explicit control over the event loop, not a runtime making scheduling decisions

The completion-based model (poll → drain → handle) gives us direct control that async runtimes abstract away, regardless of whether they use io_uring underneath.

Features we use:

| Feature | What It Does | Performance Impact |
|---------|--------------|-------------------|
| **Multishot recv** | One submission handles multiple receives | Eliminates per-recv syscall overhead |
| **Ring-provided buffers** | Kernel manages buffer pool | Zero-copy receive path |
| **SendZc** | DMA directly from user buffers | Zero-copy send path |
| **Registered file descriptors** | Pre-registered FDs with kernel | Faster FD lookup |

With all features enabled on Linux 6.0+, Crucible can handle a request with **zero memory copies** in the steady state. SQPOLL, a kernel thread polling the submission queue so that submitting takes no system call, is not supported: `sqpoll = true` is refused at load (see "SQPOLL" in [configuration.md](configuration.md)).

### 3. Buffer Lifecycle Management

Zero-copy I/O requires careful control over buffer lifetimes. The kernel needs to know when it's safe to reuse a buffer.

With async/await, buffers must live across `.await` points, which means:
- They're typically heap-allocated
- Lifetimes are complex (futures are state machines)
- Hard to know when the kernel is done with a buffer

Our completion model makes this explicit:
- `send_owned()` takes ownership of the buffer
- We hold it until the kernel signals completion (NOTIF event)
- Then we release it back to the pool

This is simpler to reason about and enables true zero-copy.

### 4. Thread-Per-Core Architecture

Crucible pins each worker to a specific CPU core:

```
┌─────────────────────────────────────────────────────────────────────┐
│                          Server Process                              │
├─────────────────────────────────────────────────┬───────────────────┤
│                   DATA PLANE                    │   CONTROL PLANE   │
├───────────┬───────────┬───────────┬─────────────┼───────────────────┤
│  Worker 0 │  Worker 1 │  Worker 2 │  Worker 3   │      Admin        │
│  (CPU 0)  │  (CPU 1)  │  (CPU 2)  │  (CPU 3)    │                   │
│           │           │           │             │   Tokio runtime   │
│ ringline  │ ringline  │ ringline  │  ringline   │   /health         │
│ instance  │ instance  │ instance  │  instance   │   /ready          │
│           │           │           │             │   /metrics        │
├───────────┴───────────┴───────────┴─────────────┤                   │
│                                                 │                   │
│               Shared Cache                      │                   │
│           (lock-free, thread-safe)              │                   │
│                                                 │                   │
└─────────────────────────────────────────────────┴───────────────────┘
```

**Data plane**: Workers handle RESP/Memcache requests. Each runs as an async task on a ringline io_uring worker (Linux 6.0+), pinned to a CPU core. All workers share a single lock-free cache.

**Control plane**: Admin thread runs a single-threaded Tokio runtime for health checks and Prometheus metrics. Isolated from workers so it doesn't affect request latency.

Benefits:
- **No I/O contention**: Each worker has independent I/O
- **Shared cache**: Full memory available to all workers, no partitioning
- **Lock-free access**: Workers don't block on cache operations
- **CPU cache friendly**: Each worker's hot data stays in its L1/L2
- **NUMA-aware**: Can bind workers and cache memory to same NUMA node

Tokio's work-stealing scheduler moves tasks between threads, which can hurt CPU cache locality. For our workload (many small, similar-cost operations), predictable per-core execution is more important than load balancing.

### When We Do Use Tokio

The admin/metrics server uses Tokio because:
- It's not performance-critical (metrics scraped every few seconds)
- It benefits from async ecosystem (hyper, tower)
- It runs on a separate thread, isolated from workers

### Copy Semantics

Understanding where copies happen is critical for performance.

**Network I/O copies:**

| Mode | Recv | Send | Total |
|------|------|------|-------|
| io_uring single-shot + SendZc | 0 | 0 | **0 copies** |
| io_uring multishot + SendZc | 1 (ring → coalesce) | 0 | **1 copy** |

We default to multishot recv because it reduces syscall overhead, but single-shot is available for latency-sensitive deployments.

**Cache storage copies (segment backend):**

For reads, SendZc can DMA directly from segment memory to network—zero-copy from cache to client.

For writes, it depends on item size:
- **Small items** (fit in single recv): The value is already in the receive buffer before we know where it goes, so we copy to segment (1 copy)
- **Large items** (span multiple recvs): After parsing the header, we can reserve segment space and recv remaining data directly into it (0 copies for the remaining data)

### Allocation Strategy

With the segment backend (default), the hot path (recv → parse → cache operation → send) has **zero heap allocations**:

- **I/O buffers**: Pre-allocated in pools at startup. Workers check out buffers, use them, and return them. LIFO reuse keeps recently-used buffers in CPU cache.
- **Cache storage**: Segments are pre-allocated from a contiguous memory pool (optionally backed by hugepages). Items are written sequentially into segments, no per-item allocation.
- **Hashtable**: Fixed-size array allocated at startup. Entries are updated in-place via atomic operations.
- **Connection state**: Pre-allocated per connection slot. Connection IDs are reused with generation counters.

This matters because `malloc`/`free` on every request adds latency and variance. By pre-allocating everything, the hot path is just pointer arithmetic and memory access.

**Note:** The heap backend (`backend = "heap"`) intentionally uses per-item allocation for workloads where that trade-off makes sense (e.g., highly variable item sizes). The I/O path remains allocation-free.

## Storage Backends

Crucible separates **storage** (how items are physically stored) from **eviction policy** (how we decide what to remove). This section covers the three storage backends.

### Segment Backend (default)

Based on the [Segcache paper](https://www.usenix.org/conference/nsdi21/presentation/yang-juncheng), items are stored sequentially in fixed-size segments:

```
┌────────────────────────────────────────────────────┐
│                    Segment (1MB)                    │
├────────┬────────┬────────┬────────┬───────────────┤
│ Item 1 │ Item 2 │ Item 3 │ Item 4 │    (free)     │
│ 128B   │ 256B   │ 64B    │ 512B   │               │
└────────┴────────┴────────┴────────┴───────────────┘
```

**Strengths:**
- No per-item allocation (pre-allocated segment pool)
- Hugepage-friendly (segments align to 2MB/1GB pages)
- Efficient bulk eviction (evict entire segments)
- TTL-aware organization: segments are grouped by expiration time, so we know where expired items are and can reclaim them efficiently without scanning the entire cache

**Trade-offs:**
- Overwrites leave "holes" (old item invalidated, new item appended)
- Holes waste space until segment is evicted
- Merge eviction policy can reclaim holes (see below)

### Slab Backend

Memcached-style slab allocator with size classes:

```
┌─────────────────────────────────────────────────────┐
│  Slab Class 64B    │  Slab Class 256B   │  ...     │
├────┬────┬────┬────┼──────┬──────┬──────┼──────────┤
│ 64 │ 64 │ 64 │ 64 │ 256  │ 256  │ 256  │          │
└────┴────┴────┴────┴──────┴──────┴──────┴──────────┘
```

**Strengths:**
- In-place overwrites (same size class reuses slot)
- No holes from updates
- Familiar model for Memcached migrations

**Trade-offs:**
- Internal fragmentation (items rounded up to size class)
- No TTL-aware organization (expiration is lazy on read, or would require scanning)

### Heap Backend

Per-item allocation using the system allocator:

**Strengths:**
- No internal fragmentation
- Flexible for variable-size items
- Easier to support data structures (lists, sets, etc.) since items can grow/shrink

**Trade-offs:**
- `malloc`/`free` on hot path (latency variance)
- External fragmentation over time
- No hugepage benefits

Choose heap when item sizes vary dramatically or you need data structure flexibility.

**Note:** This backend is under active development. We're integrating learnings from Redis/Valkey to improve memory management and fragmentation handling.

### RAM → Disk Tiering

The segment backend supports optional disk tiering for extended capacity beyond RAM:

```
┌─────────────────┐
│   RAM Layer     │  ← Hot data, fast access
│    (segment)    │
└────────┬────────┘
         │ demote (on eviction)
         ▼
┌─────────────────┐
│   Disk Layer    │  ← Warm data, slower but larger
│  (mmap'd file)  │
└─────────────────┘
```

When enabled:
- Items evicted from RAM are **demoted** to disk instead of discarded, if they have not expired,
  have at least `[cache.disk] demotion_threshold` reads (default 0), and the disk tier has a free
  segment and write buffer. Otherwise they are dropped; those dropped because the disk tier had no
  room are counted in `cache_demotion_failures`
- With `policy = "s3fifo"`, only the main cache demotes to disk. The small (admission) queue passes
  on to it only items whose key has been read at least once, and turns the rest into ghosts (the
  key's tag and read count are kept, the value dropped). That is S3-FIFO's admission filter working
  as designed: a key written and never asked for is taken for a one-hit wonder and kept off the disk
  tier too. The count belongs to the key: an overwrite keeps it, and a GET that misses adds to the
  ghost's, so a key written back after such a miss is passed on. SETs that bypass the small queue
  (`cache_admission_bypasses`) are demoted unread. With every other segment policy RAM is a single
  layer, and unread items are demoted (tests `*_with_a_disk_tier_*` in `cache/segcache/src/lib.rs`)
- A disk hit is served from disk. The item is not promoted back to RAM; only a later write of
  the key stores it in RAM again. `[cache.disk] promotion_threshold` is accepted and has no effect
- Effectively gives you a much larger cache; items served from disk are slower than RAM hits

The slab and heap backends do not support disk tiering; a configuration that enables it is refused at startup.

## Eviction Policies

Eviction policies determine which items to remove under memory pressure. Available policies depend on the backend.

### Standard Policies

| Policy | Description | Backends |
|--------|-------------|----------|
| **FIFO** | First-in, first-out | segment, slab, heap |
| **Random** | Random eviction | segment, slab, heap |
| **LRU/LRA** | Least recently accessed | slab |
| **LRC** | Least recently created | slab |
| **CTE** | Closest to expiration | segment |
| **LFU** | Least frequently used | heap |

### S3-FIFO Policy

S3-FIFO (Simple, Scalable, Scan-resistant FIFO) is our default policy. Traditional LRU has problems:
- Scan resistance: One large scan evicts the entire working set
- Metadata overhead: Maintaining access order requires locks
- Poor real-world hit rates compared to more sophisticated policies

S3-FIFO uses an admission filter with frequency tracking:

```
┌─────────────────────────────────────────────────────┐
│                    Hashtable                         │
│  key → (location, frequency counter, ghost bit)     │
└───────────────────────┬─────────────────────────────┘
                        │
        ┌───────────────┼───────────────┐
        ▼               │               ▼
┌───────────────┐       │       ┌───────────────┐
│   Small FIFO  │       │       │   Main FIFO   │
│  (admission)  │───────┘       │   (hot data)  │
└───────────────┘               └───────────────┘
        │                               │
        └───── evict if freq == 0 ──────┘
                     │
                     ▼
              ┌─────────────┐
              │   Ghost     │
              │  (tracking) │
              └─────────────┘
```

How it works:
1. New items enter the **small FIFO** (admission queue). With the segment backend, a small-FIFO
   segment that a GET is still sending from, or that a large SET is still being received into, is
   *held*: eviction condemns it but cannot free it until the hold ends. The small FIFO keeps
   turning over while two of its segments are not held. With fewer, it has no segment to free or
   to write into, and new items go straight to the **main FIFO**, counted in
   `cache_admission_bypasses`
2. On eviction from small FIFO:
   - If frequency > 0: promote to **main FIFO**
   - If frequency == 0: evict (add to ghost set)
3. Ghost entries track recently-evicted keys
4. A GET that misses adds to the ghost's count. When the key is written again, it enters the small
   FIFO with that count, and is promoted on eviction

**Benefits:**
- **Scan resistant**: One-hit wonders never pollute main cache, except those written while all but
  one of the small FIFO's segments are held, or while other workers' writes and evictions have
  taken them (step 1)
- **Simple**: Two FIFOs + frequency counter, no complex reordering
- **Scalable**: FIFO operations are naturally concurrent
- **Effective**: Matches or beats LRU on most workloads

### Merge Eviction (Segment Backend)

Merge eviction is a frequency-aware policy that retains high-value items and evicts low-value ones:

1. Select oldest candidate segments from TTL buckets
2. For each segment, prune items by frequency:
   - Items with frequency ≥ threshold are **retained**
   - Items with frequency < threshold are **evicted** (converted to ghosts or discarded)
3. Segments that become empty after pruning are reclaimed

This differs from simple FIFO/random eviction which evicts entire segments regardless of item value. Merge eviction keeps your hottest items even as segments age.

**Side benefit:** Since overwrites in the segment backend leave holes (old item invalidated, new item appended elsewhere), merge eviction also reclaims this wasted space as a natural consequence of pruning and segment reclamation.

## Lock-Free Hashtable

The hashtable uses **multi-choice hashing** with lock-free CAS operations:

```rust
// Simplified lookup
fn get(&self, key: &[u8]) -> Option<Value> {
    let hash = hash(key);
    for bucket in [primary_bucket(hash), secondary_bucket(hash)] {
        for slot in bucket.slots() {
            if slot.matches(key) {
                return Some(slot.value());
            }
        }
    }
    None
}
```

Features:
- **No locks**: All operations use atomic compare-and-swap
- **Multi-choice**: Two candidate buckets reduces collision rate
- **Ghost entries**: Track recently-evicted keys for admission decisions
- **Inline frequency**: 8-bit counter stored in slot metadata

## Benchmark Design

The benchmark tool has been moved to a separate repository:
[cachecannon](https://github.com/cachecannon/cachecannon).

Cachecannon follows the same design principles as the server:
- **No Tokio**: Direct io_uring for accurate measurements
- **CPU pinning**: Reproducible results across runs
- **Precise timing**: Captures timestamps at exact points in the I/O path
- **Kernel timestamps**: Optional SO_TIMESTAMPING for sub-microsecond accuracy

This ensures benchmark results reflect actual server performance, not measurement
overhead.

## Development Philosophy

### AI-Assisted Development

Crucible was developed using AI-assisted coding, guided by years of experience building high-performance cache systems. The architectural decisions in this document come from domain expertise; AI accelerated the implementation.

We believe in transparency about this because it affects how you should think about the codebase:

- **Domain-driven design**: Architecture based on experience with production cache systems
- **Rapid iteration**: AI assistance enabled exploring implementation alternatives quickly
- **Consistent patterns**: Code follows consistent idioms across the codebase
- **Documentation**: Much of the documentation was AI-generated and human-reviewed

We don't view AI assistance as a shortcut—it's a tool that requires careful oversight. The key is pairing rapid development with rigorous verification for both correctness and performance.

### Why Rust

Rust wasn't chosen for performance alone (though that matters for a cache server). It was chosen because the compiler catches entire classes of bugs at compile time:

- **Memory safety**: No use-after-free, double-free, or buffer overflows
- **Data race prevention**: The type system prevents concurrent mutable access
- **Null safety**: `Option<T>` forces explicit handling of missing values
- **Error handling**: `Result<T, E>` makes error paths visible and explicit

For a systems project developed with AI assistance, these guarantees are invaluable. The compiler acts as a second reviewer, catching mistakes that might slip through in C or C++.

### Testing Strategy

We compensate for rapid development with multiple layers of testing:

**Unit and Integration Tests**
- Standard `cargo test` coverage across all crates
- Integration tests that spin up real server instances

**Fuzz Testing**
- Protocol parsers (RESP, Memcache, HTTP/2, gRPC) are fuzz tested
- Cache header encoding/decoding is fuzz tested
- Helps find edge cases in parsing untrusted input

**Loom Concurrency Testing**
- The lock-free hashtable and cache layers use [loom](https://github.com/tokio-rs/loom)
- Loom exhaustively explores thread interleavings
- Catches subtle race conditions that random testing might miss

**Validation Mode**
- Debug builds can enable `validation` feature
- Adds runtime assertions, magic bytes, and checksums
- Catches corruption issues during development

**Benchmarking and Profiling**
- [Cachecannon](https://github.com/cachecannon/cachecannon) provides accurate load generation for benchmarking
- Flamegraph generation identifies hot paths and optimization opportunities
- Performance regressions are caught by comparing benchmark runs
- Profiling guided decisions like buffer sizes, batch depths, and data structure choices

See [development.md](development.md) for instructions on running these tests.
