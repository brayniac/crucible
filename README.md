# Crucible

A high-performance cache server written in Rust.

## Overview

Crucible provides:

- **Cache Server** (`crucible-server`) - A multi-protocol cache server with support for Redis (RESP) and Memcache protocols

The benchmark tool has been moved to a separate repository: [cachecannon](https://github.com/cachecannon/cachecannon).

## Features

### Cache Server
- **Multiple storage backends**: Segment (default), Slab, Heap
- **RAM → Disk tiering**: Extend cache capacity beyond RAM (segment backend)
- **Pluggable eviction policies**: S3-FIFO, FIFO, LRU variants, Random, CTE, Merge
- **TTL-aware storage**: Segment backend groups items by expiration for efficient proactive expiration
- **Protocol support**: RESP2/RESP3 (Redis-compatible), Memcache ASCII and binary
- **ringline I/O framework**: io_uring event loop with async task-per-connection model (not Tokio) for predictable latency
- **Zero-copy I/O**: io_uring multishot recv, SendZc, ring-provided buffers
- **Zero allocations on hot path**: Pre-allocated buffer pools and segment storage (segment backend)
- **Thread-per-core architecture**: CPU pinning, NUMA-aware allocation, no work-stealing
- **Hugepage support**: 2MB/1GB pages for reduced TLB pressure
- **Prometheus metrics**: Separate control plane for metrics exposition

## Design

Crucible is built for **latency-sensitive deployments where microseconds matter**. Key design decisions:

- **io_uring with async task-per-connection** via [ringline](https://github.com/ringline-rs/ringline)—direct access to io_uring features (multishot, SendMsgZc, ring buffers) without Tokio
- **Thread-per-core** with CPU pinning—no work-stealing, predictable cache locality
- **Pre-allocated everything**—buffer pools and segment storage avoid malloc on hot path

See [docs/design.md](docs/design.md) for detailed rationale.

## Development Approach

Crucible was developed using AI-assisted coding, guided by years of experience building high-performance cache systems. The architectural decisions come from domain expertise; AI accelerated the implementation.

We pair rapid development with rigorous verification for both correctness and performance:

- **Rust's compiler** catches memory safety and data race bugs at compile time
- **Fuzz testing** on all protocol parsers and data encoding
- **Loom testing** for exhaustive concurrency verification of lock-free structures
- **Benchmarking and profiling** to validate performance and identify bottlenecks
- **Validation mode** with runtime assertions for development builds

See [docs/design.md](docs/design.md#development-philosophy) for our full philosophy on AI-assisted development.

## Requirements

- **Linux**: Kernel 6.0+ (io_uring required)
- **Locked memory**: zero-copy sends are charged to `RLIMIT_MEMLOCK`, often 8 MiB. Raise it (`LimitMEMLOCK=infinity` in a systemd unit, `--ulimit memlock=-1:-1` in Docker) when values are large; see [docs/operations.md](docs/operations.md#locked-memory-rlimit_memlock)
- **Architectures**: x86_64 and ARM64
- **Rust**: 1.95+ - only required for building from source

## Installation

Each [release](https://github.com/brayniac/crucible/releases) has `.deb` and `.rpm` packages for x86_64 and ARM64. They are not signed; `SHA256SUMS` has their checksums. With the package for your system downloaded:

```bash
# Debian/Ubuntu
sudo apt install ./crucible-server_*.deb

# RHEL/Rocky/Fedora/Amazon Linux 2023
sudo dnf install ./crucible-server-*.rpm
```

See [docs/INSTALL.md](docs/INSTALL.md) for detailed installation instructions.

## Quick Start

```bash
# Build release binaries
cargo build --release

# Start the cache server
./target/release/crucible-server server/config/example.toml

# In another terminal, run cachecannon (https://github.com/cachecannon/cachecannon)
cachecannon config/redis.toml
```

## Building

```bash
# Build all binaries
cargo build --release

# Build with validation checks (for debugging)
cargo build --release -p server --features validation
```

## Architecture

### Cache Design

All storage backends share a **lock-free hashtable** with optional tiering:

```
┌───────────────────────────────────────┐
│              Hashtable                │
│  key → (location, frequency, ghost)   │
└──────┬─────────────┬─────────────┬────┘
       │             │             │
       ▼             ▼             ▼
┌ ─ ─ ─ ─ ─ ─ ┐ ┌─────────────┐ ┌ ─ ─ ─ ─ ─ ─ ┐
  Layer 0:      │  Layer 1:   │    Layer 2:
│ Admission   │ │  Main Cache │ │   Disk      │
  (optional)    │  (RAM)      │   (optional)
│ S3-FIFO     │ │  seg/slab/  │ │ segment     │
  only          │  heap       │   only
└ ─ ─ ─ ─ ─ ─ ┘ └─────────────┘ └ ─ ─ ─ ─ ─ ─ ┘
       │            ▲    │          ▲    │
       └── admit ───┘    │          │    │
                    ▲    └─ demote ─┘    │
                    └────── promote ─────┘
```

**Key features:**
- Lock-free multi-choice hashing with atomic CAS operations
- Ghost entries track recently-evicted keys for smarter re-admission
- Per-key frequency counter enables scan-resistant policies

### Storage Backends

| Backend | Description | Disk Tiering | Best For |
|---------|-------------|--------------|----------|
| `segment` | Fixed-size segments, TTL-aware organization | Yes | General purpose, TTL-heavy workloads |
| `slab` | Memcached-style slab allocator with size classes | No | Memcached migration, in-place updates |
| `heap` | System allocator, per-item allocation | No | Variable-size items, data structures (hashes, lists, sets) |

### Eviction Policies

| Backend | Available Policies |
|---------|-------------------|
| `segment` | `merge` (default), `s3fifo`, `fifo`, `random`, `cte` |
| `slab` | `lra` (default), `lrc`, `random`, `none` |
| `heap` | `s3fifo` (default), `lfu` |

- **s3fifo**: Admission-filtered FIFO with frequency tracking—scan resistant, high hit rates
- **fifo**: Simple first-in-first-out
- **lra/lrc**: Least recently accessed/created (slab only)
- **lfu**: Least frequently used
- **cte**: Closest to expiration
- **random**: Random eviction
- **merge**: Frequency-aware pruning—retains high-value items, evicts low-value ones (segment only)

### I/O Layer

The server uses [ringline](https://github.com/ringline-rs/ringline), an io_uring event loop with an async task-per-connection model. This gives us:
- **Direct io_uring access**: Multishot recv, SendMsgZc, ring-provided buffers, fixed file descriptors
- **Predictable latency**: Thread-per-core with CPU pinning, no work-stealing
- **Zero-copy potential**: 0 copies with single-shot recv + SendMsgZc on Linux 6.0+

See [docs/design.md](docs/design.md) for design rationale.

## Protocol Support

### Redis (RESP)

Supported commands:
- **Basic**: `GET`, `SET`, `MGET`, `DEL`, `APPEND`, `TYPE` (`string`, `hash`, `list`, `set` or `none`)
- **SET options**: `EX` (seconds), `PX` (milliseconds), `NX`, `XX`
- **Expiry**: `TTL`, `PTTL`: -2 when the key is absent, -1 when it has no expiry, else the time left, rounded down. A SET without `EX` or `PX` gets a TTL of one hour, and a hash, list or set has no expiry until `EXPIRE` gives it one. `INCR`, `DECR`, `INCRBY` and `DECRBY`, and `APPEND` on the slab and heap backends, give the key the TTL of one hour again (CRUCIBLE-110). With the segment backend the time left is that of the key's segment, which can be much less than the TTL asked for (a segment is filed under the shortest TTL of its TTL bucket and takes writes until it expires), and never more than the key is served for
- **EXPIRE**: `EXPIRE key seconds`, `PEXPIRE key milliseconds` set the time left of a key of any kind, as Redis does: `:1` with it set, `:0` for an absent key, and a time that has passed deletes the key and answers whether it existed. The time is parsed as Redis parses it (`+5`, `05` and `-0` are not integers), and a time whose deadline in milliseconds does not fit a signed 64-bit integer answers `-ERR invalid expire time in 'expire' command`. A write, `DEL` or flush of the key at the same time is never undone: on the heap backend the deadline is changed in place, and the segment and slab backends write the value again only over the item they read. Not as Redis:
  - The `NX`, `XX`, `GT` and `LT` options are not supported.
  - Deadlines are whole seconds, rounded down, so on the slab and heap backends a `PEXPIRE` under 1000 ms expires the key at once. On the segment backend the key takes the time left of the segment it is written again into, as for a SET: a time under 8 s expires the key within the second.
  - A time beyond what a backend stores is cut to its furthest deadline: about 96 days from now on the segment backend, mid-2032 on slab, and 2106 on heap.
  - On the segment backend's disk tier with `io_backend = "directio"` or `"nvme"`, a key whose item is already written to disk answers `-ERR cache error`, as `INCR` does for it, and keeps its TTL. A key on the mmap tier, or not yet written to disk, takes the new TTL, and its value is written again into RAM.
- **Counters**: `INCR`, `DECR`, `INCRBY`, `DECRBY`
- **Hashes** (heap backend): `HSET`, `HGET`, `HMGET`, `HGETALL`, `HDEL`, `HEXISTS`, `HLEN`, `HKEYS`, `HVALS`, `HSETNX`, `HINCRBY`
- **Lists** (heap backend): `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LLEN`, `LINDEX`, `LSET`, `LTRIM`, `LPUSHX`, `RPUSHX`
- **Sets** (heap backend): `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SMISMEMBER`, `SCARD`, `SPOP`, `SRANDMEMBER`

The hash, list and set commands need `backend = "heap"` and `data_structures = true` in `[cache]`, and answer an error otherwise. Their storage is allocated at startup: about 68 bytes per hashtable slot (`2^hashtable_power * 8` slots), so about 570 MB at `hashtable_power = 20` and 9 GB at 24. Their replies are Redis's, in RESP2 and RESP3, including WRONGTYPE for a command on another kind of key, and `DEL` and `TYPE` work on each kind. The string commands see a hash, list or set under their key, as Redis's do: `GET`, `APPEND`, `INCR`, `DECR`, `INCRBY` and `DECRBY` answer WRONGTYPE, and `SET` replaces it. Over memcache, `get` misses such a key, `set` replaces it, `delete` removes it, `add` does not store, and `incr`, `decr`, `append`, `prepend` and `cas` answer a `CLIENT_ERROR`. A hash, list or set never expires, as Redis's do, until `EXPIRE` or `PEXPIRE` gives it a deadline: `TTL` and `PTTL` answer -1 for it before then, and its time left after. Not yet as Redis: an `SRANDMEMBER` count below -1048576 is refused, because the server builds each reply in memory before sending it. Collections are evicted as strings are, under every heap policy: each write makes room under `memory_limit` for what it adds, so a collection that grows evicts other items, and `s3fifo` queues a collection from its create. Each kind has a quarter of the hashtable's slots; once a kind's are all taken, a new hash, list or set evicts one of its kind, the least read of 5 sampled (under `random`, the first sampled). Under `s3fifo` a collection that is not read or written again is evicted, as a string is, once newer inserts have filled the small queue's `small_queue_percent` of the hashtable's slots, even with memory free. `memory_limit` (`heap_size` in the server's config) counts what a collection allocates: its key, its container at the capacity it has grown to, and each field, value, element or member, each as the allocator rounds it up (glibc's malloc, or jemalloc in a server built with `--features jemalloc`); the slots are apart, allocated at startup. A small collection uses much more than its elements: with 12-byte keys and 8-byte elements, under glibc a hash of one field is counted as 384 bytes, a set of one member 352 and a list of one element 144, most of it the room an empty hash or set keeps for its first 8 fields or 16 members. So a `memory_limit` holds fewer small collections than the size of their elements suggests, and the process's resident memory stays near it: `cargo run --release -p heap-cache --example collection_memory` compares the two
- **Admin**: `PING`, `HELLO`, `CONFIG GET/SET`
- **Flush**: `FLUSHDB`, `FLUSHALL`, with or without `ASYNC` or `SYNC`, remove every item before they answer when `allow_flush` is enabled, and return an error otherwise

Not supported: persistence, pub/sub, Lua scripting, streams, sorted sets.

### Memcache

ASCII protocol:
- **Retrieval**: `get`, `gets` (multi-get)
- **Storage**: `set`, `add`, `replace`, `cas`, `append`, `prepend`
- **CAS**: `gets` and `cas` work on every backend. On slab the token is a hash of the key and value (an item has no version field), so a `cas` also stores when another client wrote the same value after the `gets`
- **Deletion**: `delete`
- **Counters**: `incr`, `decr`
- **Admin**: `version`, `quit`, `flush_all` (removes every item when `allow_flush` is enabled, and returns an error otherwise)

Binary protocol:
- **Retrieval**: `Get`, `GetK`, `GetQ`, `GetKQ`
- **Storage**: `Set`, `Add`, `Replace`, `Append`, `Prepend`, and their quiet forms
- **CAS**: every storage, deletion and counter command honours a nonzero CAS value, as memcached does: it runs only if the key's token, as ASCII `gets` answers it, is that value, and otherwise answers `Key exists`. For an absent key `Set`, `Add`, `Replace` and `Delete` answer `Key not found`, `Append` and `Prepend` `Item not stored`, and `Increment` and `Decrement` create the key from their initial value. An `Add` with the key's token stores over it, as a CAS. The retrieval commands answer CAS 0, as memcached run with `-C` does, so a binary client's CAS needs a token from ASCII `gets`. Versions up to v0.5.1 ignored the CAS value of every binary command
- **Deletion**: `Delete`, `DeleteQ`
- **Counters**: `Increment`, `Decrement`. Not as memcached: an absent key is created from the initial value with the delta applied (an `Increment` of 1 from 7 stores 8, where memcached stores 7), and an `Increment` past 2^64 - 1 answers an error where memcached wraps around
- **Admin**: `Noop`, `Version`, `Quit`, `Stat`, `Flush`

## Usage

### Cache Server

```bash
# Run the cache server (requires Linux 6.0+ for io_uring)
./target/release/crucible-server server/config/example.toml
```

#### Configuration

The server separates **storage backend** from **eviction policy**:

```toml
[workers]
threads = 4
# cpu_affinity = "0-3"  # Pin to specific CPUs

[cache]
# Storage backend: "segment", "slab", or "heap"
backend = "segment"

# Eviction policy (available policies depend on backend)
policy = "s3fifo"

# Memory allocation
heap_size = "1GB"
segment_size = "8MB"      # segment/slab only
max_value_size = "1MB"    # all backends

# Hashtable sizing: 2^power buckets of 8 slots, 64 bytes per bucket.
# Size so expected items fill at most 60% of the 2^power * 8 slots.
# This 1GB heap of ~128-byte items (~8M) → 16.8M slots, ~50% load,
# 128 MiB table. See docs/operations.md, "Hashtable Sizing".
hashtable_power = 21

# Hugepage support (Linux only): "none", "2mb", "1gb"
# hugepage = "2mb"

# NUMA binding (Linux only)
# numa_node = 0

# Protocol listeners
[[listener]]
protocol = "resp"
address = "127.0.0.1:6379"

[[listener]]
protocol = "memcache"
address = "127.0.0.1:11211"

[metrics]
address = "127.0.0.1:9090"

# io_uring settings (Linux only)
[uring]
# sqpoll = true is refused at load: see "SQPOLL" in docs/configuration.md
sqpoll = false
buffer_count = 2048
buffer_size = "16KB"
sq_depth = 1024
```

#### Pre-built Configurations

| Config | Use Case |
|--------|----------|
| `example.toml` | General purpose with segment backend |
| `redis.toml` | Redis migration (RESP on port 6379) |
| `memcached.toml` | Memcached migration (slab backend, port 11211) |
| `heap.toml` | Heap backend for variable-size items |
| `slab.toml` | Slab allocator with LRA eviction |

### Benchmark Tool

For load testing, use [cachecannon](https://github.com/cachecannon/cachecannon):

```bash
curl -fsSL https://cachecannon.cc/install.sh | bash
cachecannon config/redis.toml
```

## Workspace Structure

```
crucible/
├── cache/
│   ├── core/       # Cache traits, hashtable, layers, memory pools
│   ├── segcache/   # Segment-based cache with TTL buckets
│   ├── slab/       # Memcached-style slab allocator
│   └── heap/       # Heap-allocated cache using system allocator
├── protocol/
│   ├── momento/    # Momento cache protocol
│   └── ping/       # Simple ping protocol for testing
├── server/         # Cache server binary
├── proxy/          # Redis proxy with optional local caching
├── metrics/        # Metrics infrastructure
└── xtask/          # Development tasks (fuzz testing, flamegraphs)
```

## Development

```bash
# Run tests
cargo test

# Run tests with concurrency checking (loom)
cargo test -p cache-core --features loom

# Run all fuzz tests (requires nightly)
cargo xtask fuzz-all --duration 60

# Generate flamegraph under load
cargo xtask flamegraph --duration 10 --output profile.svg

# Format and lint
cargo fmt
cargo clippy
```

## Performance Tuning

For best performance on Linux:

1. **Enable hugepages**: Configure 2MB or 1GB hugepages and set `hugepage = "2mb"` in config.
   Reserve (heap_size + 64 bytes x 2^hashtable_power) / 2MB pages; for the
   example above (1GB heap, `hashtable_power = 21`, a 128 MiB table) that is
   (1024 + 128) / 2 = 576:
   ```bash
   echo 576 > /proc/sys/vm/nr_hugepages
   ```
2. **CPU pinning**: Use `cpu_affinity` to pin workers to specific cores
3. **NUMA awareness**: Set `numa_node` to bind cache memory to the local NUMA node; `hashtable_numa_node`, `layer0_numa_node` and `layer1_numa_node` place components on separate nodes (see [docs/configuration.md](docs/configuration.md))
4. **io_uring tuning**: Adjust `buffer_count`, `buffer_size`, and `sq_depth` in `[uring]` section
5. **Disable SMT**: For latency-sensitive workloads, consider pinning to physical cores only

## Documentation

- [Design Philosophy](docs/design.md) - Why we built things the way we did
- [Architecture](docs/architecture.md) - Component details and data flow
- [Configuration Reference](docs/configuration.md) - Complete config options
- [Operations Guide](docs/operations.md) - Production deployment and tuning
- [Development Guide](docs/development.md) - Testing, profiling, and contributing
- [Benchmark Tool (cachecannon)](https://github.com/cachecannon/cachecannon) - Load testing and performance measurement

## License

Licensed under either of Apache License, Version 2.0 or MIT license at your option.
