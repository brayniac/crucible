# Configuration Reference

Crucible server is configured via TOML files. For benchmark configuration, see
the [cachecannon](https://github.com/cachecannon/cachecannon) repository.

## Server Configuration

Example configurations are in `server/config/`. Start with `example.toml` for most use cases.

### Workers

```toml
[workers]
# Number of worker threads
# Default: number of CPU cores
threads = 4

# CPU affinity (Linux only)
# Pin workers to specific cores for consistent performance
# Formats: "0-3", "0,2,4,6", "0-3,8-11"
cpu_affinity = "0-3"
```

**CPU affinity tips:**
- Use physical cores, not hyperthreads, for best latency
- On NUMA systems, use cores from one NUMA node
- Leave some cores for OS and other processes

### Cache

```toml
[cache]
# Storage backend: "segment" (recommended), "slab", or "heap"
backend = "segment"

# Eviction policy (depends on backend)
# segment: "s3fifo" (recommended), "fifo", "random", "cte", "merge"
# slab: "lra", "lrc", "random", "none"
# heap: "s3fifo", "lfu"
policy = "s3fifo"

# Total cache memory
# Accepts: bytes, "1GB", "512MB", etc.
heap_size = "4GB"

# Segment size (segment and slab backends)
# Larger = less metadata overhead, slower eviction
# Smaller = faster eviction, more metadata
# Recommended: 1MB - 16MB
segment_size = "8MB"

# Maximum value size (all backends)
# The server refuses a larger value with an error, before storing any of it.
# APPEND and PREPEND can grow a stored value past the limit.
# Must be less than segment_size. For the segment backend,
# max_value_size plus 265 bytes (the largest item header and a 255-byte key;
# 268 with the `validation` feature) must fit in segment_size rounded down to
# a multiple of 8; the server refuses to start otherwise. For the slab
# backend, max_value_size plus 263 bytes must fit the largest slab class,
# which is smaller than segment_size (896,480 bytes for a 1MB slab), and
# must not exceed 16 MiB - 1; the server refuses to start otherwise.
max_value_size = "1MB"

# Hashtable size: 2^power buckets of 8 slots, 64 bytes per bucket.
# Size so expected items fill at most 60% of the 2^power * 8 slots
# (see docs/operations.md, "Hashtable Sizing").
# Example: 1M items → power=18 (2M slots, ~48% load, 16 MiB table)
# Here: 4GB heap of ~1KB items (~4M) → power=20 (8.4M slots, ~50% load,
# 64 MiB table)
hashtable_power = 20

# Hugepage support (Linux only): "none", "2mb", "1gb"
# Reduces TLB misses for large caches. Applies to the segment pools and the
# hashtable (64 bytes x 2^hashtable_power).
hugepage = "none"

# NUMA node binding (Linux only)
# Allocate cache memory on specific NUMA node
# Should match cpu_affinity for best performance
# Segment and slab backends: binds the hashtable and every RAM pool.
numa_node = 0

# Per-component NUMA overrides (Linux only). Each defaults to numa_node.
# Setting one the backend or policy does not use is a config error.
# hashtable_numa_node = 0  # segment and slab backends
# layer0_numa_node = 0     # segment backend: the RAM pool, or the S3-FIFO
#                          # admission queue
# layer1_numa_node = 1     # segment backend with policy = "s3fifo": main cache

# Maximum time (microseconds) to retry a SET that failed for lack of space
# (out of memory, or hashtable full), waiting ~50us between attempts. At the
# timeout the server answers as if it had stored the item (OK, or STORED in
# memcache) but drops it; a value the key already had can still be served.
# 0 does the same without retrying.
# A SET whose value is 64 KiB (65,536 bytes) or more is not retried, whatever
# this is set to, except a RESP SET with EX, PX, NX or XX. It is tried once;
# if the cache has no space for it, the client gets an error
# ("-ERR Failed to store value" in RESP, NOT_STORED in memcache ASCII, status
# "Item not stored" in memcache binary).
# Memcache add, replace, cas, append and prepend are never retried, and
# answer an error when there is no space.
# Default: 1000 (1ms)
set_retry_timeout_us = 1000
```

**Backend comparison:**

| Backend | Best For | Eviction Granularity |
|---------|----------|---------------------|
| `segment` | Most workloads | Segment (many items) |
| `slab` | Memcached migration | Slab (many items) |
| `heap` | Variable-size items | Individual item |

**Policy comparison:**

| Policy | Description | Best For |
|--------|-------------|----------|
| `s3fifo` | Admission-filtered FIFO | Most workloads |
| `fifo` | Simple FIFO | Predictable eviction |
| `random` | Random eviction | Testing |
| `cte` | Closest to expiration | TTL-heavy workloads |
| `lru`/`lra` | Least recently used/accessed | Classic LRU behavior |

#### Background maintenance

```toml
[cache.maintenance]
# Off by default
enabled = true
# Microseconds between passes (default 1000)
interval_us = 1000
# Free segments to keep ahead of writes (default 4, minimum 2)
free_segments = 4
```

Segment backend only; the others accept the section and do nothing.

When a `set` finds no free segment it evicts inline, and merge eviction runs
in that `set`. With small segments the pause reaches write p99. The
maintenance thread wakes every `interval_us`, reclaims segments whose items
have all expired, then evicts until more than `free_segments` are free, so
writes find space already made. If writes outpace it, they still evict
inline, so it can only take work off the write path, never add a failure.

Expiry also only runs under write pressure without it: a cache that stops
receiving writes keeps its expired segments until something needs space.

#### Disk tier

```toml
[cache.disk]
enabled = true
io_backend = "directio"   # "directio" (default), "nvme" or "mmap"
path = "/var/cache/crucible/disk.dat"
size = "100GB"
```

Segment backend only; see `server/config/disk-tier.toml` for every option.
An item evicted from RAM is demoted to disk if it has not expired, its key has
at least `demotion_threshold` reads (default 0: every item), and the disk tier
has a free segment and write buffer for it; otherwise it is dropped. Items
dropped because the disk tier had no room are counted in
`cache_demotion_failures`.

With `policy = "s3fifo"` an item must first get past the small (admission)
queue: only the main cache demotes to disk, and the small queue passes on only
items whose key has been read. An item written and never asked for is dropped,
disk tier or not. The read count belongs to the key: an overwrite keeps it, and
for a while after the small queue drops an item, a GET that misses still counts,
so a key written back after such a miss is passed on. (SETs counted in
`cache_admission_bypasses` skip the small queue.) The other segment policies
have no small queue and demote unread items too. For a workload that writes
items the disk tier should keep before anyone asks for them, use `merge` or
`fifo`. See "RAM → Disk Tiering" in `docs/design.md`.

### Listeners

```toml
# Multiple listeners supported
[[listener]]
protocol = "resp"           # "resp", "memcache"
address = "0.0.0.0:6379"
allow_flush = false         # Allow FLUSHDB/FLUSHALL (dangerous)

[[listener]]
protocol = "memcache"
address = "0.0.0.0:11211"

# Optional: TLS encryption
[[listener]]
protocol = "resp"
address = "0.0.0.0:6380"

[listener.tls]
cert = "/path/to/cert.pem"
key = "/path/to/key.pem"
```

### Metrics

```toml
[metrics]
# Prometheus metrics endpoint
address = "0.0.0.0:9090"
```

Access metrics at `http://localhost:9090/metrics`.

### io_uring Settings (Linux only)

```toml
[uring]
# SQPOLL mode: must be false (see "SQPOLL" below)
sqpoll = false
sqpoll_idle_ms = 1000       # Unused while sqpoll is refused

# Buffer pool settings
buffer_count = 2048         # Number of buffers
buffer_size = "16KB"        # Size of each buffer

# Submission queue depth
sq_depth = 1024
```

The driver uses a hybrid recv mode that automatically switches between multishot recv (efficient for small requests) and direct recv (zero-copy for large values).

#### SQPOLL

`sqpoll = true` is refused when the config is loaded, by `crucible-server` and
`ping-server` alike, which exit with status 1:

```
Failed to load config: [uring] sqpoll = true is not supported: the io_uring runtime (ringline 0.6) sets up each worker's ring with IORING_SETUP_COOP_TASKRUN, which the kernel refuses together with IORING_SETUP_SQPOLL (io_uring_setup fails with EINVAL), so no worker could start. Set sqpoll = false or remove it
```

The io_uring runtime, ringline 0.6, sets up every worker's ring with
`IORING_SETUP_COOP_TASKRUN` and, for SQPOLL, adds `IORING_SETUP_SQPOLL`. The
kernel refuses that pair: `io_uring_setup(2)` fails with `EINVAL`, so no
worker could start with it (releases 0.2.18 to 0.5.1 accept the option and
then run into this; see "SQPOLL Refused" in [operations.md](operations.md)).
The option stays in the config so configs that set it
to `false` keep loading, and it is allowed again once ringline sets up an
SQPOLL ring without `COOP_TASKRUN`. `sqpoll_idle_ms` is accepted and unused.

## Complete Server Example

```toml
[workers]
threads = 8
cpu_affinity = "0-7"

[cache]
backend = "segment"
policy = "s3fifo"
heap_size = "16GB"
segment_size = "8MB"
max_value_size = "1MB"
# 16GB heap of ~256-byte items (~67M): 134M slots, ~50% load, 1GB table
hashtable_power = 24
hugepage = "2mb"
numa_node = 0

[[listener]]
protocol = "resp"
address = "0.0.0.0:6379"

[[listener]]
protocol = "memcache"
address = "0.0.0.0:11211"

[metrics]
address = "0.0.0.0:9090"

[uring]
sqpoll = false
buffer_count = 4096
buffer_size = "16KB"
sq_depth = 2048
```

## Benchmark Configuration

The benchmark tool (`cachecannon`) has been moved to a separate repository:
[cachecannon](https://github.com/cachecannon/cachecannon).

See the cachecannon repository for benchmark configuration reference and examples.

## CLI Options

```bash
# See server options
./target/release/crucible-server --help
```
