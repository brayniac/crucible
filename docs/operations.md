# Operations Guide

This guide covers running Crucible in production.

## Quick Start

```bash
# Build release binaries
cargo build --release

# Run server
./target/release/crucible-server server/config/example.toml

# Verify it's working
redis-cli -p 6379 PING
```

## Production Checklist

Before deploying to production:

- [ ] Use release build (`cargo build --release`)
- [ ] Configure CPU affinity for your hardware
- [ ] Size hashtable for expected item count
- [ ] Configure memory limits appropriately
- [ ] Set up monitoring (Prometheus endpoint)
- [ ] Test with realistic workload using benchmark tool
- [ ] Configure hugepages if cache > 1GB
- [ ] Raise `RLIMIT_MEMLOCK` (see [Locked Memory](#locked-memory-rlimit_memlock)) if values are large

## Performance Tuning

### Linux Kernel

For best performance, use Linux 6.0+ for full io_uring support.

```bash
# Check kernel version
uname -r

# Check io_uring availability
cat /proc/kallsyms | grep io_uring
```

### CPU Affinity

Pin workers to specific CPU cores to reduce context switching and improve cache locality.

```toml
[workers]
threads = 8
cpu_affinity = "0-7"
```

**Best practices:**
- Use physical cores, not hyperthreads
- Keep workers on one NUMA node if possible
- Leave cores 0 for OS/interrupts on busy systems
- Match thread count to physical core count

```bash
# Find physical cores (Linux)
lscpu -p | grep -v "^#"

# Find NUMA topology
numactl --hardware
```

### Hugepages

Hugepages reduce TLB misses for large caches. Recommended for caches > 1GB.

`hugepage` applies to the segment pools and to the hashtable. The hashtable is
64 bytes x 2^`hashtable_power` (4 GiB at the default power of 26). Each
allocation either gets hugepages for its whole size or falls back to regular
pages and logs a warning, so reserve pages for both.

Pools are allocated in the order layer 0, layer 1 (`policy = "s3fifo"` only),
hashtable. A reservation that covers the heap but not the hashtable leaves the
hashtable on regular pages. A reservation smaller than the heap leaves a segment
pool on regular pages, and the hashtable may still take hugepages.

Each allocation is rounded up to whole pages separately. `policy = "s3fifo"` has
two segment pools, so it can need one page more than the formulas below give.
With `hugepage = "1gb"`, an allocation under 1 GB always uses regular pages; that
includes the hashtable at `hashtable_power` 23 or less.

**2MB hugepages (recommended for most deployments):**

```bash
# Calculate pages needed: (heap_size + 64 x 2^hashtable_power) / 2MB
# For a 16GB heap of ~256-byte items (~67M): hashtable_power = 24
# (134M slots, ~50% load, 1GB table), so (16384 + 1024) / 2 = 8704 pages

# Allocate pages (requires root)
echo 8704 > /proc/sys/vm/nr_hugepages

# Verify
cat /proc/meminfo | grep Huge
```

```toml
[cache]
heap_size = "16GB"
hashtable_power = 24
hugepage = "2mb"
```

**1GB hugepages (for very large caches 100GB+):**

```bash
# Add to kernel boot parameters
# For a 128GB heap of ~1KB items (~134M): hashtable_power = 25
# (268M slots, ~50% load, 2GB table), so 128GB heap + 2GB table = 130 pages
# hugepagesz=1G hugepages=130

# After reboot, verify
cat /proc/meminfo | grep Huge
```

```toml
[cache]
heap_size = "128GB"
hashtable_power = 25
hugepage = "1gb"
```

### NUMA Awareness

On multi-socket systems, bind cache memory to the same NUMA node as the worker CPUs.

```bash
# Check NUMA topology
numactl --hardware

# Example output:
# node 0 cpus: 0 1 2 3 4 5 6 7
# node 1 cpus: 8 9 10 11 12 13 14 15
```

```toml
[cache]
numa_node = 0

[workers]
cpu_affinity = "0-7"  # CPUs on NUMA node 0
```

`numa_node` binds the hashtable and every RAM pool. To place them on different
nodes, for example the hashtable in local DRAM and values on a CXL memory node,
override per component:

```toml
[cache]
policy = "s3fifo"
numa_node = 2              # default for anything not overridden
hashtable_numa_node = 0    # hashtable in local DRAM
layer0_numa_node = 0       # S3-FIFO admission queue in local DRAM
# layer1 (main cache) uses numa_node = 2
```

See [configuration.md](configuration.md) for which backends and policies accept
each key.

### io_uring Tuning

For Linux 6.0+, tune io_uring settings based on workload:

```toml
[uring]
# Buffer sizing
# Rule of thumb: 2 buffers per expected connection
buffer_count = 4096
buffer_size = "16KB"

# Submission queue depth
# Higher values allow more batching
sq_depth = 2048

# SQPOLL: must be false, true is refused at load
# (see "SQPOLL" in configuration.md)
sqpoll = false
```

### Locked Memory (`RLIMIT_MEMLOCK`)

The server sends large values with io_uring zero-copy sends: the kernel
sends straight from cache memory. It charges the pages of each such send to
the locked-memory limit, `RLIMIT_MEMLOCK`, from when the send is submitted
until the client has acknowledged the bytes. The io_uring rings are charged
to the same limit. The usual soft limit for a process that is not root is
8 MiB, and **all processes of the same user share one charge**. A process
with `CAP_IPC_LOCK` in the initial user namespace (root, for one) is not
charged. Root inside a user namespace or a rootless container is charged.

At the limit a zero-copy send fails with `ENOMEM`. 50 connections each
waiting for a 256 KiB value are 12.5 MiB in flight, so the limit is easy to
reach. The server keeps below it in this way:

- At startup it raises the soft limit to the hard limit and logs both
  (`RLIMIT_MEMLOCK limits zero-copy sends ...`). It keeps a budget of
  zero-copy bytes in flight. A reply that would take it past the budget is
  sent by copy. The metric `zero_copy_fallbacks` counts these. With an
  infinite limit or `CAP_IPC_LOCK` there is no budget.
- Other processes of the same user can still use up the allowance: two
  servers of one user on one machine, in a rolling restart or one per NUMA
  node, share it. If a send fails anyway, the server closes that
  connection: a lost reply would make the later replies answer the wrong
  requests. The metric `send_failures` counts the sends the kernel refused
  for want of memory (`ENOMEM`, `ENOBUFS`). It does not count clients that
  disconnect in mid-reply. Clients reconnect and retry.
- Such a failure pauses zero copy for the whole process, so that only the
  sends already in flight are lost: the replies after it go by copy, and
  `zero_copy_fallbacks` counts them too. The server logs a warning and
  `zero_copy_pauses` counts the pause. After a second, one send tries zero
  copy again. If it succeeds, zero copy resumes (`zero_copy_resumes`, and
  an info log); if it fails, its connection is closed and the pause
  doubles, up to 64 seconds. When a send is refused again sooner after zero
  copy resumed than the last pause lasted, there is room for one send but
  not for all of them, and the pause doubles too; once zero copy has lasted
  longer than that, the next pause is a second again. A
  `zero_copy_pauses` that keeps growing means other processes of the user
  hold the allowance: raise the limit.

The budget is half of what the soft limit leaves after a reserve for the
io_uring rings, and the reserve grows with the number of workers:

```
per_ring = round(sq_depth × 128) + round(sq_depth × 4 × 32 + sq_depth × 4 + page)
         + round(recv_buffers × 16)          # round(b): up to whole pages, plus a page
reserve  = (workers + 2) × per_ring + 1 MiB  # the acceptor and a disk ring count too
budget   = (soft limit − reserve) / 2, and 0 when the reserve is larger
```

With the 8 MiB limit and the default `[uring]` settings the budget is
3.05 MiB for 1 worker, 2.00 MiB for 8, 0.79 MiB for 16 and **0 for 32**:
then every reply is sent by copy, and the startup warning says so. The
startup log gives the budget as `zero_copy_budget`.

Replies sent by copy go through each worker's send pool (8192 slots of
16 KiB, 128 MiB). A reply sent by copy holds its slots until the kernel has
taken all its bytes into the socket. So that clients which do not read
cannot fill the pool, the sends of large replies (more than one slot) may
hold at most half of it (64 MiB) per worker. A large reply is sent whole
while that half has room for it, else one slot at a time; when the half is
spent, the reply waits in a queue, first come first served, for room to come
free. Clients that do not read keep their share until they disconnect: when
they hold all of it, other clients' large replies on that worker wait until
one of them reads or leaves. Pipelined small replies that add up to more than
one slot count as a large reply. The other half of the pool stays for small
replies, errors and PING. Each connection has one send in
flight at most, so it would take 4096 clients that do not read on one worker
to fill that half. A connection whose reply finds the pool full waits the
same way.

Copying costs CPU, so give the server room when values are large:

```ini
# systemd unit, [Service] section
LimitMEMLOCK=infinity
```

```bash
# shell, before starting the server (needs a hard limit that allows it)
ulimit -l unlimited

# /etc/security/limits.d/crucible.conf, for logins of the service user
crucible  soft  memlock  unlimited
crucible  hard  memlock  unlimited

# Docker
docker run --ulimit memlock=-1:-1 ...
```

To override the budget, set `CRUCIBLE_ZERO_COPY_BUDGET` to a number of bytes,
or to `unlimited` for no budget. The default fits nearly every case.

### Hashtable Sizing

The table has 2^`hashtable_power` buckets of 8 slots each, and each bucket is
64 bytes. Size it so live items fill at most 60% of the slots:

```
slots        = 2^hashtable_power * 8
table memory = 2^hashtable_power * 64 bytes
target: expected items ≤ slots * 0.6
```

Examples:
- 1M items → `hashtable_power = 18` (2M slots, ~48% load, 16 MiB table)
- 10M items → `hashtable_power = 21` (16.8M slots, ~60% load, 128 MiB table)
- 100M items → `hashtable_power = 25` (268M slots, ~37% load, 2 GiB table)

The 60% limit is for a cache in steady state, where inserts replace evicted,
expired and deleted entries; it was measured in
[docs/journal/2026-12-21-incremental-open-addressing.md](journal/2026-12-21-incremental-open-addressing.md).
A table of 2^20 buckets fills to about 70% before inserts start landing on full
candidate buckets (a larger table, to less), but once entries are being
replaced, about 0.2% of inserts hit full buckets at 70% load and about 4% at
80%.

A key can be stored only in its candidate buckets, 2 buckets of 8 slots. When
they are full, a write evicts the least-read entry in them, whatever the free
memory, so an undersized hashtable evicts live items earlier than the heap
would and lowers the hit rate. With the segment backend,
`cache_hashtable_evictions` counts these evictions. An oversized hashtable
wastes memory.

With `backend = "heap"` and `policy = "s3fifo"`, the table size also sets the
small queue's size: `small_queue_percent` (default 10) of the slots. An item
read at most once is evicted when that many newer inserts follow it, even with
memory free. To let memory be the limit, make that share of the slots at least
the number of items the heap holds, as `server/config/heap.toml` does.

## Monitoring

### Prometheus Metrics

Metrics are exposed at the configured endpoint:

```bash
curl http://localhost:9090/metrics
```

Key metrics. Counters have no `_total` suffix; the byte counters come from
the ringline I/O runtime, whose other counters are named `ringline_*`:

| Metric | Description |
|--------|-------------|
| `cache_hits` | Total cache hits |
| `cache_misses` | Total cache misses |
| `cache_sets` | Total SET operations |
| `cache_deletes` | Total DELETE operations |
| `connections_active` | Current active connections |
| `ringline_bytes_received` | Total bytes received |
| `ringline_bytes_sent` | Total bytes sent |
| `send_failures` | Connections closed because the kernel refused a reply send for want of memory, `ENOMEM` or `ENOBUFS` (see [Locked Memory](#locked-memory-rlimit_memlock)) |
| `zero_copy_fallbacks` | Replies sent by copy because the zero-copy memlock budget was spent, or while zero copy was paused after a failure |
| `zero_copy_pauses` | Times zero copy was paused, or the pause doubled, because the kernel refused a zero-copy send for want of locked memory |
| `zero_copy_resumes` | Times zero copy resumed after a pause |
| `cache_admission_bypasses` | Segment backend, `policy = "s3fifo"`: SETs stored in the main cache because the small queue could make no space. Its segments are held while GETs still send from them and large SETs are still received into them, or other workers' writes and evictions have taken them. A count that keeps growing means the small queue is too small for that load: such items skip admission and can evict hot items from the main cache |

### Grafana Dashboard

Example Prometheus queries:

```promql
# Hit rate
rate(cache_hits[1m]) / (rate(cache_hits[1m]) + rate(cache_misses[1m]))

# Request rate
rate(cache_hits[1m]) + rate(cache_misses[1m]) + rate(cache_sets[1m])

# Throughput (bytes/sec)
rate(ringline_bytes_received[1m]) + rate(ringline_bytes_sent[1m])
```

## Troubleshooting

### io_uring Not Available

The server falls back to mio (epoll) if io_uring isn't available.

```bash
# Check kernel version (need 6.0+)
uname -r

# Verify io_uring syscalls available
cat /proc/kallsyms | grep -c io_uring
```

Common causes:
- Kernel too old (< 5.1 for basic, < 6.0 for full features)
- Running in container without io_uring access
- Seccomp blocking io_uring syscalls

### SQPOLL Refused

`sqpoll = true` under `[uring]` is refused when the config is loaded
("`[uring] sqpoll = true is not supported`"), and the server exits with
status 1. Set `sqpoll = false` or remove it. Releases 0.5.0 and 0.5.1 instead
fail to start with `io_uring_setup(2): Invalid argument (os error 22)
(EINVAL)`. Releases 0.2.18 to 0.4.1 keep running with no worker and close
every connection without a reply; the log says at most `Invalid argument`. The
cause is the same. See "SQPOLL" in [configuration.md](configuration.md).

### High Latency

If experiencing high tail latency:

1. **Check CPU affinity**: Ensure workers are pinned
   ```bash
   taskset -p $(pgrep crucible-server)
   ```

2. **Disable hyperthreading**: Use only physical cores
   ```bash
   # Find physical core IDs
   cat /sys/devices/system/cpu/cpu*/topology/thread_siblings_list | sort -u
   ```

3. **Check for noisy neighbors**: Other processes on same cores
   ```bash
   top -1  # Per-CPU view
   ```

4. **Verify hugepages**: TLB misses hurt latency
   ```bash
   perf stat -e dTLB-load-misses ./target/release/crucible-server config.toml
   ```

5. **Check network**: Is the NIC saturated?
   ```bash
   sar -n DEV 1
   ```

### Memory Issues

**Out of memory:**
- Reduce `heap_size`
- Reduce `hashtable_power`
- Check for memory leaks with `top` or `htop`

**Hugepage allocation failure:**
- Ensure enough free memory before allocating hugepages
- Check `cat /proc/meminfo | grep Huge`
- May need to reboot if memory is fragmented

### Connection Issues

**Connection refused:**
- Check server is running: `pgrep crucible-server`
- Check listener address in config
- Check firewall rules

**Connection reset:**
- Check for protocol mismatch (RESP vs Memcache)
- Check for max connection limits
- Review server logs

## Graceful Shutdown

The server handles SIGTERM and SIGINT gracefully:

```bash
# Graceful shutdown
kill -TERM $(pgrep crucible-server)

# Or
kill -INT $(pgrep crucible-server)
```

The server will:
1. Stop accepting new connections
2. Drain existing connections (30s timeout)
3. Exit cleanly

## Running in Containers

### Docker

```dockerfile
FROM rust:1.95 as builder
WORKDIR /app
COPY . .
RUN cargo build --release

FROM debian:bookworm-slim
COPY --from=builder /app/target/release/crucible-server /usr/local/bin/
COPY server/config/example.toml /etc/crucible/config.toml
EXPOSE 6379 9090
CMD ["crucible-server", "/etc/crucible/config.toml"]
```

**Important container settings:**
- Disable seccomp for io_uring: `--security-opt seccomp=unconfined`
- Or allow io_uring syscalls in seccomp profile
- Mount hugepages if using: `-v /dev/hugepages:/dev/hugepages`
- Set CPU affinity via cgroups or `--cpuset-cpus`
- Raise the locked-memory limit: `--ulimit memlock=-1:-1` (see [Locked Memory](#locked-memory-rlimit_memlock))

### Kubernetes

```yaml
apiVersion: v1
kind: Pod
spec:
  containers:
  - name: crucible
    image: crucible:latest
    resources:
      limits:
        memory: "16Gi"
        cpu: "8"
        hugepages-2Mi: "17Gi"  # 16Gi heap + 1Gi hashtable (hashtable_power = 24)
    volumeMounts:
    - name: hugepage
      mountPath: /dev/hugepages
  volumes:
  - name: hugepage
    emptyDir:
      medium: HugePages
```

## Benchmarking

Before production deployment, validate performance using
[cachecannon](https://github.com/cachecannon/cachecannon):

```bash
# Start server
./target/release/crucible-server server/config/example.toml &

# Run benchmark with cachecannon (install from the cachecannon repo)
cachecannon config.toml

# Check results:
# - Throughput meets requirements
# - p99 latency acceptable
# - No errors
# - Hit rate as expected
```

See the [cachecannon repository](https://github.com/cachecannon/cachecannon) for
detailed benchmarking guide and configuration reference.
