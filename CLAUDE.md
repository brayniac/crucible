# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Crucible is a high-performance cache server written in Rust. It provides:

- **Cache Server** (`crucible-server`) - Multi-protocol cache server supporting Redis (RESP) and Memcache protocols
- **Cache Libraries** - Multiple cache implementations (Segcache, Slab, Heap)
- **Proxy** (`crucible-proxy`) - Redis proxy with optional local caching

The benchmark tool has been moved to a separate repository: [cachecannon](https://github.com/cachecannon/cachecannon).

## Design Philosophy

Crucible is built for **performance-critical deployments where microseconds matter**. The architecture reflects deliberate trade-offs that prioritize latency predictability and throughput over developer convenience.

### Why We Use ringline (Not Tokio)

Tokio is an excellent general-purpose async runtime, but it abstracts away platform-specific capabilities that are essential for cache server performance:

1. **Async task-per-connection model**: The [ringline](https://github.com/ringline-rs/ringline) framework provides an `AsyncEventHandler` trait where each accepted connection becomes an independent async task. The runtime uses io_uring directly with a thread-per-core model, eliminating the latency variance of work-stealing schedulers.

2. **Direct access to io_uring features**: Tokio's abstractions hide advanced io_uring capabilities that we need:
   - **Multishot recv**: Single submission, multiple completions without re-submission overhead
   - **Ring-provided buffers**: Kernel-managed buffer pool for recv — the kernel selects buffers at completion time, eliminating pre-submission buffer assignment
   - **SendMsgZc**: Zero-copy send with scatter-gather — the kernel DMAs directly from application buffers. Cache values are sent without any copies via `SendGuard` references that pin memory until the kernel signals completion
   - **Fixed file table**: Connections use direct descriptors, eliminating per-syscall fd table lookups
   - **Dedicated acceptor thread**: A separate thread runs blocking `accept4()` and distributes connections round-robin to workers via channels

3. **End-to-end zero-copy data paths**: The server minimizes copies across the full request/response lifecycle:
   - **Writes (SET)**: Large values are streamed directly into cache segment memory via `SegmentReservation` — data goes from the kernel recv buffer straight into the cache with a single copy, no intermediate application buffers. The exception is `policy = "s3fifo"` when holding another segment would leave the small queue fewer than 3 segments that no write holds, which is always so for a small queue of 3 segments: the cache then gives no segment, and the server receives the value into a buffer and stores it with `set`. So it does, under any segment policy, when the cache cannot make space for the reservation; with `s3fifo` that happens when the small queue's segments are held by GETs still sending and by streamed SETs, and the `set` is then stored in the main cache. A RESP SET with options (`EX`, `PX`, `NX`, `XX`) is also received into a buffer: the options follow the value, so its TTL and condition are not known when the reservation would be made, and it is then run as a small SET is. So is a memcache binary SET with a CAS value, which must be compared with the stored item first
   - **Reads (GET)**: Values are read from cache segments via `ValueRef` (reference-counted, no copy), converted to `Bytes`, and sent via `SendMsgZc` with `SendGuard` — zero copies from cache to kernel while the process is within its `RLIMIT_MEMLOCK` budget (`server/src/memlock.rs`); past it a reply is sent by copy
   - **Buffer lifecycle**: `SendGuard` references pin cache memory until the kernel signals send completion via the ZC notification CQE

4. **Thread-per-core with CPU pinning**: Workers are pinned to specific cores, keeping hot data in CPU cache. Tokio's work-stealing scheduler moves tasks between threads, invalidating caches and adding unpredictable latency.

### Runtime Architecture

The server uses ringline's io_uring runtime for all cache I/O. Tokio is only used for the admin/metrics HTTP server, which runs on a separate thread where convenience matters more than latency.

| Aspect | Cache I/O (ringline) | Admin server (Tokio) |
|--------|----------------------|---------------------|
| Threading | Thread-per-core with CPU pinning | Single-threaded Tokio runtime |
| I/O | io_uring (Linux 6.0+) | Tokio reactor (epoll) |
| Purpose | Performance-critical cache operations | Metrics, health checks |
| Isolation | N pinned worker threads | Separate thread, no interference |

## Build Commands

```bash
# Build the workspace
cargo build

# Build for release (with LTO)
cargo build --release

# Run all tests
cargo test

# Run tests for a specific crate
cargo test -p cache-core
cargo test -p server

# Run a specific test
cargo test test_name

# Run tests with loom for concurrency testing
cargo test -p cache-core --features loom

# Run tests in release mode - NOT redundant with `cargo test`
# `debug_assert!` is compiled out in release, so any `#[should_panic]` test
# covering one silently stops testing anything. Gate those with
# `#[cfg(debug_assertions)]` (see `cache/core/src/location.rs`).
cargo test --release

# Format code
cargo fmt

# Lint with clippy
cargo clippy

# Run all fuzz tests (requires nightly, parallel execution)
cargo xtask fuzz-all --duration 60 --jobs 4

# Generate flamegraph (Linux only, requires perf and inferno)
cargo xtask flamegraph --duration 10 --output profile.svg
```

## Running the Server

```bash
# Run cache server (requires Linux 6.0+ for io_uring)
./target/release/crucible-server server/config/example.toml
```

## Architecture

### Workspace Structure

```
crucible/
  cache/
    core/       # Cache traits, segments, hashtable, pools, layers (TieredCache)
    segcache/   # Segment-based cache with TTL buckets
    slab/       # Memcached-style slab allocator with slab-level eviction
    heap/       # Heap-allocated cache using system allocator
  protocol/
    momento/    # Momento cache protocol (gRPC + protosocket)
    ping/       # Simple ping protocol for testing
  server/       # Cache server binary (ringline/io_uring runtime)
  proxy/        # Redis proxy with optional local caching
  cache-bench/  # In-process cache benchmark
  metrics/      # Metrics infrastructure
  xtask/        # Development tasks (fuzz-all, flamegraph)
```

### External Dependencies (published crates)

| Crate | Description |
|-------|-------------|
| [ringline](https://github.com/ringline-rs/ringline) | io_uring event loop with AsyncEventHandler trait |
| [resp-proto](https://crates.io/crates/resp-proto) | Redis RESP2/RESP3 protocol parser and encoder |
| [memcache-proto](https://crates.io/crates/memcache-proto) | Memcache ASCII and binary protocol parser and encoder |
| [http2-proto](https://crates.io/crates/http2-proto) | HTTP/2 framing and transport |
| [grpc-proto](https://crates.io/crates/grpc-proto) | gRPC protocol framing layer |
| [ketama](https://crates.io/crates/ketama) | Consistent hash ring (libmemcached/twemproxy compatible) |

### Ringline I/O Framework

The [ringline](https://github.com/ringline-rs/ringline) crate provides an io_uring event loop with an async task-per-connection model. Applications implement the `AsyncEventHandler` trait:

```rust
impl AsyncEventHandler for MyHandler {
    fn create_for_worker(worker_id: usize) -> Self { /* per-worker init */ }
    fn on_accept(&self, conn: ConnCtx) -> impl Future<Output = ()> + 'static {
        async move {
            loop {
                let n = conn.with_data(|data| {
                    // process data, send responses via conn.send() / conn.send_nowait()
                    ringline::ParseResult::Consumed(data.len())
                }).await;
                if n == 0 { break; } // connection closed
            }
        }
    }
}

// Launch with builder pattern
RinglineBuilder::new(config).bind(addr).launch::<MyHandler>()?;
```

**Key features:**
- **io_uring**: Multishot recv, SendMsgZc, ring-provided buffers, fixed file table
- **Thread-per-core**: Dedicated acceptor thread + N pinned worker threads
- **ConnCtx**: Connection context with `with_data()`, `send()`, `send_nowait()`, `send_parts()`
- **Cross-connection I/O**: `spawn()` for outbound connections, `connect()` / `connect_tls()`

**Platform**: Linux 6.0+ only (io_uring required).

### Cache Architecture (cache-core)

The cache uses a tiered S3-FIFO architecture with a shared lock-free hashtable:

```
+---------------------------+
|        Hashtable          |  <- Lock-free multi-choice hashtable
| (location + freq + ghost) |     Key -> (ItemLocation, Frequency)
+---------------------------+
             |
             v
      +-------------+
      |   Layer 0   |  <- Admission queue (FIFO organization)
      | (FifoLayer) |     New items enter here
      +------+------+
             | evict (demote items with freq > threshold)
             v
      +-------------+
      |   Layer 1   |  <- Main cache (TTL bucket organization)
      | (TtlLayer)  |     Hot items promoted here
      +-------------+
```

**Key components:**
- `TieredCache` - Orchestrates layers with shared hashtable
- `Segment` - Fixed-size memory regions storing items sequentially
- `MemoryPool` - Segment allocation with optional hugepage support
- `MultiChoiceHashtable` - Lock-free hashtable with ghost entries for "second chance" admission

### Concurrency Model

- All public types are `Send + Sync`
- Hashtable uses lock-free CAS operations
- Segments use atomic state machine transitions
- Reference counting prevents segment clearing during active reads
- The `loom` feature enables deterministic concurrency testing

## Configuration

Server config files (`server/config/`):
- `example.toml` - General-purpose configuration
- `redis.toml` - Redis migration (RESP protocol on port 6379)
- `memcached.toml` - Memcached migration (port 11211)
- `heap.toml` - Heap backend (no segment fragmentation)
- `slab.toml` - Slab allocator with slab-level eviction

Cache configuration separates **backend** (storage) from **policy** (eviction):

```toml
[cache]
backend = "segment"  # Storage: segment, slab, heap
policy = "s3fifo"    # Eviction policy (depends on backend)
```

**Eviction policies by backend:**
- `segment`: merge (default), s3fifo, fifo, random, randomfifo, cte
- `slab`: lra (default), lrc, random, none
- `heap`: s3fifo (default), lfu

## Platform Support

- **Linux 6.0+**: Required (io_uring, CPU pinning, NUMA binding, hugepages)
- **Architectures**: x86_64 and ARM64

## Testing

- `/smoketest` - Quick end-to-end validation (starts server, runs [cachecannon](https://github.com/cachecannon/cachecannon), checks results)
- Loom tests (`--features loom`) verify lock-free concurrency but run slowly
