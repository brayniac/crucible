# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Admin metric `cache_hashtable_evictions` (segment backend only), from the new
  `CacheInternalStats::hashtable_evictions`: items a write evicted because every slot in its key's
  candidate hashtable buckets held a live entry. A high count means the hashtable, not the heap,
  limits how many items the cache holds; raise `hashtable_power`
- Admin metric `cache_admission_bypasses` (segment backend only), from the new
  `CacheInternalStats::admission_bypasses`: with `policy = "s3fifo"`, SETs stored in the main cache
  because the small queue could make no space: its segments were held by GETs still sending or by
  large SETs still being received, or taken by other workers' writes and evictions. Such items skip
  admission and can evict hot items; a count that keeps growing means the small queue is too small
  for that load
- `--version` on `crucible-server`, `crucible-proxy` and `ping-server`
- `slab-cache` library: `SlabCacheConfig::max_value_len`, the longest value a cache of that
  configuration stores with a key of a given length, and the constants `MAX_KEY_LEN` and
  `MAX_VALUE_LEN`
- `cache-core` library: `OwnEvictionFallbacks` and `OwnEvictionPending`, the exchange by which a
  read-modify-write whose own write evicted the item it read loses to a DELETE or flush; the slab
  backend uses it as the segment backend does
- `cache-core` library: feature `test-hooks`, with `add_hooks`, which pauses the hashtable's ADD
  after its check for the key and after its publish, for the tests of a crate built on it. Enable
  it only for tests
- `cache-core` library: `Hashbucket::UNSETTLED` and `Hashbucket::is_unsettled`, the mark of an entry
  that an ADD may yet withdraw. It takes the top bit of the frequency field: `Hashbucket::pack`,
  `freq` and `with_freq` now keep 7 bits, which hold every frequency the table uses
- `cache-core` library: `KeyLocks`, striped mutexes keyed by a key's hash. The segment, slab and
  heap backends take one around each ADD's hashtable insert
- RESP `PTTL key` and `TTL key` on `crucible-server`, answered as Redis does: -2 when the key is
  absent, -1 when it has no expiry, else the time left in milliseconds or whole seconds, rounded
  down. A SET without `EX` or `PX` stores the key with the default TTL of one hour, so it answers
  the time left of that hour, not -1; on the slab and heap backends a key stored with `EX 0` has no
  expiry and answers -1. The segment backend expires whole segments: the reply is when the key's
  segment expires, which is when the key stops being served, and never later. That can be much
  sooner than the TTL asked for, because a segment is filed under the shortest TTL of its bucket
  (1 s for TTLs under 8 s, a multiple of 8 s under 2048 s, of 128 s under 32768 s) and takes
  writes until it expires; with `policy = "s3fifo"` a key in the small queue keeps its own TTL. A key on the disk tier answers as one in RAM. A key that holds a hash, list or set answers its time left: -1, a collection having no expiry, unless `EXPIRE` gave it a deadline.
  With this, `crucible-proxy`'s local cache keeps
  values from `crucible-server`
- **RESP `EXPIRE key seconds` and `PEXPIRE key milliseconds` on `crucible-server`**, answered as
  Redis does: `:1` with the key's time left set, `:0` for an absent key, and a time that has
  already passed deletes the key and answers whether it existed. They run on a key of any kind —
  a string on every backend, and a hash, list or set on the heap backend. The time is parsed as
  Redis parses an integer, so `+5`, `05` and `-0` answer `-ERR value is not an integer or out of
  range`, and a time whose deadline in milliseconds overflows a signed 64-bit integer answers
  `-ERR invalid expire time in 'expire' command` (`'pexpire'` for PEXPIRE). A write, `DEL` or
  flush of the key at the same time is never undone: the heap backend changes the deadline in
  place, and the segment and slab backends write the value again only over the item they read.
  Not as Redis:
  - The `NX`, `XX`, `GT` and `LT` options are refused as a wrong number of arguments.
  - Deadlines are whole seconds, rounded down: on slab and heap a `PEXPIRE` under 1000 ms expires
    the key at once, and on segment the key takes the time left of the segment it is written
    into, as for a SET, so a time under 8 s expires it within the second.
  - A time beyond a backend's furthest deadline is cut to it: about 96 days from now on segment,
    mid-2032 on slab, 2106 on heap.
  - On the segment backend's direct-I/O or NVMe disk tier, a key whose item is already written
    to disk answers `-ERR cache error`, as `INCR` does, and keeps its TTL. A key on the mmap tier,
    or not yet written to disk, gets its new TTL and moves to RAM.
- `cache-core` library: `Cache::expire`, a new TTL for a stored key, as Redis `EXPIRE` gives one,
  and `TieredCache::expire_key`, which the segment backend's uses: the value is written again
  with a compare-and-swap on the item read, retried as `increment` retries. The slab backend's
  writes it again with the read-modify-write APPEND uses, and the heap backend's changes the
  deadline in place (now atomic in the entry), for a key of any type. The trait's default
  returns `CacheError::Unsupported`. A key the call cannot read, one whose item on the segment
  backend's direct-I/O or NVMe disk tier is already written to disk, returns
  `CacheError::SegmentNotAccessible`. `SegCache` has an inherent
  `expire(&self)`, which expires segments, so on a `SegCache` call `Cache::expire(&cache, key,
  ttl)`
- **RESP hash, list and set commands on the heap backend.** In v0.5.1 `crucible-server` answered
  every one of the 30 commands the README listed (`HSET`, `HGET`, `HMGET`, `HGETALL`, `HDEL`,
  `HEXISTS`, `HLEN`, `HKEYS`, `HVALS`, `HSETNX`, `HINCRBY`, `LPUSH`, `RPUSH`, `LPOP`, `RPOP`,
  `LRANGE`, `LLEN`, `LINDEX`, `LSET`, `LTRIM`, `LPUSHX`, `RPUSHX`, `SADD`, `SREM`, `SMEMBERS`,
  `SISMEMBER`, `SMISMEMBER`, `SCARD`, `SPOP`, `SRANDMEMBER`) with `-ERR hash commands require heap
  backend`, or the same for lists and sets, on every backend, heap included. With
  `backend = "heap"` and the new `[cache]` option `data_structures = true` they run, and answer as
  Redis does in RESP2 and RESP3 (`HGETALL` a map, `SMEMBERS` and `SPOP` with a count a set, `LPOP`
  and `RPOP` with a count null for an absent key), with WRONGTYPE for a command on another kind of
  key. `TYPE` answers `hash`, `list` or `set` for such a key, and `DEL` removes it. The option is
  off by default, and refused at startup with another backend, because the storage is allocated
  when the server starts: about 68 bytes per hashtable slot (`2^hashtable_power * 8` slots), so
  about 570 MB at `hashtable_power = 20` and 9 GB at 24. A hash, list or set never expires, as
  Redis's do, and `TTL` answers -1 for it, until `EXPIRE` or `PEXPIRE` gives it a deadline. Collections
  are evicted as strings are, under every heap policy: each write makes room under `memory_limit`
  for what it adds, so a collection that grows evicts other items, and `s3fifo` queues a collection
  from its create. Each kind has a quarter of the hashtable's slots; once a kind's are all taken, a
  new hash, list or set evicts one of its kind, the least read of 5 sampled (under `random`, the
  first sampled). Under `s3fifo` a collection that is not read or written again is evicted, as a
  string is, once newer inserts have filled the small queue's `small_queue_percent` of the
  hashtable's slots, even with memory free. `memory_limit` counts what a collection allocates, as
  the allocator rounds it: under glibc a hash of one small field is counted as about 384 bytes, a
  set of one member 352 and a list of one element 144 (see Changed).
  The string commands see a hash, list or set under their key, as Redis's do: `GET`, `APPEND`,
  `INCR`, `DECR`, `INCRBY` and `DECRBY` answer WRONGTYPE, `SET` (with or without `XX`) replaces it
  and frees its memory, `SET NX` does not store, `MGET` answers nil for it, and `TTL` and `PTTL`
  answer its time left. Over memcache, `get` and `gets` miss such a key, `set` replaces it, `delete`
  removes it, `add` answers `NOT_STORED`, and `incr`, `decr`, `append`, `prepend` and `cas` answer
  `CLIENT_ERROR WRONGTYPE Operation against a key holding the wrong kind of value`. Not yet as
  Redis: an `SRANDMEMBER` count below -1048576 is refused
  with `-ERR value is out of range`, since the server builds a reply in memory before it sends
  it; Redis builds one of any size. Without the option the heap backend answers `-ERR hash commands
  require data_structures = true in [cache]`, and so on; the segment and slab backends answer as
  before
- `heap-cache` library: `HeapCache::collection_type`, the type of a key's hash, list or set, and
  `HeapCache::live_type`, the type of a key's value of any kind, an expired one counting as absent
- `cache-core` library: `Cache::expiry` and `KeyExpiry`, when a key stops being served because it
  expires, implemented by the segment, slab and heap backends
- `slab-cache` library: `SlabCache::slabs_evicted`, the number of slabs evicted to make room since
  the cache was built

### Changed
- **`heap-cache` library: the same `memory_limit` holds fewer small hashes, lists and sets**, and
  resident memory now stays near the limit. With 12-byte keys and 8-byte elements under glibc, it
  holds about 6 times fewer hashes and 8 times fewer sets of one element, and about 3.3 times
  fewer lists, or hashes and sets of 10 to 100 elements; under jemalloc 6, 8 and 2 times fewer.
  `bytes_used` counted an element's length and 8 or 16 bytes, so a cache of one-field hashes used
  6.4 times what was counted. It now counts each allocation as the allocator rounds it (glibc's, or
  jemalloc's with the `jemalloc` feature): the key, the container at its capacity, and each
  element. The `collection_memory` example measures counted bytes within 3% of the growth of
  resident memory under glibc and 12% under jemalloc. A container keeps its capacity, and its
  count, as elements are removed, until the collection is freed. Its growth is evicted for after
  the write: a push that doubles a very large list's buffer can evict many items. If the list alone
  no longer fits, `s3fifo` evicts it too; `lfu` and `random` leave it over the limit, and writes to
  it fail with `OutOfMemory` until another key's write evicts it
- `crucible-proxy`: the local cache's default `hashtable_power` is 17 (was 16), 1M slots in an
  8 MiB table (was 4 MiB), one per process, which indexes the default 64MB heap down to ~128-byte
  items at ~50% load. At 16 the table had 524K slots, 100% load at that item size, so it could
  evict items before the heap filled. Set `cache.hashtable_power = 16` to keep the old size
- Server: a GET that needs a disk read while all 64 of its worker's disk read buffers are in use
  waits its turn for one, rather than being answered as a miss at once (counted in
  `disk_read_errors`) although its value is on disk. Waiting reads are served first in, first out,
  as buffers come back, without polling or a timer each. A GET waits at most 250 ms, then is a
  miss; one that finds 256 GETs already waiting is a miss at once. With one worker and 200 clients
  reading from disk, at most 8 GETs in 6 s missed for want of a buffer (3.8k to 30k before), and
  CPU time per hit fell from 71-84 µs to 35-49 µs. With 1000 clients, hits about doubled and p99
  rose by about 40%. A key read, which a command such as SET, DEL or INCR makes when it meets an
  entry whose key is only on disk, polled for a buffer every 50 µs; it now waits in a list of its
  own, served before GETs (but for one GET after every three key reads while GETs wait), which no
  count bounds, for at most one second as before. A new counter, `disk_read_waits`, counts the
  reads that waited for a buffer: if it keeps rising, the pool is too small for the load
- Server: the buffer of a disk read whose client left mid-read goes back once that read completes;
  it could wait for another, slower one abandoned earlier
- The I/O runtime is ringline 0.6.12 (was 0.6.8), and metrics use metriken 0.11 (was 0.9). Metric
  names and the admin output are unchanged but for a new counter, `ringline_ring_shutdown_stale`,
  which is expected to stay 0
- `crucible-cache-bench` built with `--features cache-rs`: the cache-rs backend reports no
  evictions, resident items or segment fill, so a replay on it is no longer rejected when the cache
  never filled. cache-rs uses metriken 0.9, which cannot be linked beside 0.11, so its metrics are
  off until it moves. A replay on a backend with no such stats now prints a note that this was not
  checked
- Building from source needs Rust 1.95 or later: the workspace now uses `parking_lot` 0.13 (was
  0.12), whose minimum that is. The README said 1.85, but dependencies had already raised it to 1.88
- `cache-core` library: `TtlBuckets::select_merge_candidates` returns consecutive `Sealed` segments
  only, stepping over those another merge pass holds, and walks at most 64 segments. `EvictResult`
  has a new variant, `Waited`: the eviction waited for another thread's merge pass to end and freed
  nothing itself. Check for space again; it is not counted as an eviction
- `cache-core` library: `TieredCache::begin_segment_set`, and so `SegCache`'s, answer
  `Unsupported` instead of `OutOfMemory` when layer 0 cannot make space for the reservation, under
  any segment policy. `Unsupported` is the answer for a reservation layer 0 must refuse: receive
  the value into a buffer and call `set`. Unlike `OutOfMemory`, `CacheError::is_client_error`
  reports it as a client error, so a caller that maps errors to replies must handle it before that.
  With `s3fifo` the `set` can be stored in the main cache; with other policies it can still fail
  with `OutOfMemory`. `crucible-server` receives such a value into a buffer and stores it with
  `set`
- **The proxy's `backend.read_timeout_ms` (default 500) now takes effect.** In v0.2.10 to v0.5.1
  it was read and never used, so a backend that stopped answering blocked its client for ever. A
  command whose reply does not arrive in that time is now answered `-ERR backend timed out` and not
  sent again, since the backend may have applied it. So a command can now get that error although
  the backend runs it: a slow one, such as `FLUSHALL` on a large database, one with a large reply,
  such as an `LRANGE` or `HGETALL` of a big key, or any command while the backend stalls (on a fork
  for a snapshot, or a slow command from another client). When a write or a flush times out, the
  proxy waits up to 30 s for its late reply before it removes the key from the local cache (or
  empties it) and closes the connection. Only 256 late replies are waited for at the same time per
  worker; beyond them, the key is removed and the connection closed at once. A close waits for a
  command that is still being sent, so a node that does not read keeps such a connection open until
  it reads or closes. A write the backend applies after the proxy stopped waiting can leave the
  old value in the local cache for up to `cache.ttl_ms`. Set `read_timeout_ms = 0` for no limit, as before
- The proxy answers a GET its local cache holds without connecting to the backend, so such a GET
  is answered while the backend is down; one the cache does not hold is answered
  `-ERR backend unavailable`, as before
- **`heap-cache` library: with `data_structures(true)`, the `Cache` methods see a hash, list or set
  under their key.** In v0.4.1, v0.5.0 and v0.5.1 they looked in string storage only. `set` and
  `add` indexed a string as a second entry for the key, beside the collection, which kept its memory
  and its replies until both were deleted (unless the string's slot index happened to equal the
  collection's, when `set` replaced the collection); `replace` and `cas` answered `KeyNotFound`;
  `increment`, `decrement`, `append` and `prepend` answered `KeyNotFound` or, given an initial
  value, created a second entry; `delete` and `contains` answered `false`. Now `set` and `replace`
  replace the collection and free it, `add` answers `KeyExists`, `increment`, `decrement`,
  `append`, `prepend` and `cas` answer `CacheError::WrongType`, `delete` removes the collection,
  `contains` answers `true`, and the new `expiry` answers the collection's expiry. An expired collection is
  absent to all of them. `get`, `with_value`, `get_value_ref`, `get_with_cas` and `with_value_cas`
  still miss a collection. `crucible-server` v0.4.1 to v0.5.1 were not affected: they created no
  hash, list or set. Without `data_structures(true)` nothing changes
- **`heap-cache` library: a hash, list or set created without a TTL never expires**, as Redis's
  collections do: `hset`, `hmset`, `hsetnx`, `lpush`, `rpush` and `sadd` with `ttl: None`, and
  `hincrby`, create a collection with no expiry, and `Cache::expiry` answers `KeyExpiry::Never`
  for it. In v0.4.1 to v0.5.1 they created it with the cache's default TTL (one hour unless
  `default_ttl` was set), so a collection expired when that passed. A zero TTL also
  means no expiry, as it does for a string. A TTL asked for is honoured as before, and
  `default_ttl` still applies to strings. `crucible-server` v0.4.1 to v0.5.1 were not affected:
  they created no hash, list or set
- RESP requests with the wrong number of arguments answer Redis's error, such as
  `-ERR wrong number of arguments for 'get' command`; before, `-ERR wrong number of arguments: GET
  requires exactly 1 argument`. An argument that must be an integer and is not (the increment of
  `INCRBY`, `DECRBY` and `HINCRBY`, the start and stop of `LRANGE` and `LTRIM`, the index of
  `LINDEX` and `LSET`, the TTL of SET's `EX` and `PX`) answers `-ERR value is not an integer or
  out of range`, and a count of `LPOP`, `RPOP` or `SPOP` that is not a positive integer answers
  `-ERR value is out of range, must be positive`; before, `-ERR protocol error: invalid increment
  value` and the like. Where this server still differs from Redis: a negative TTL for `EX` or `PX`
  answers the integer error (Redis: `-ERR invalid expire time in 'set' command`), an `SRANDMEMBER`
  count that is not an integer answers the must-be-positive error, and `DEL` of more than one key
  and `PING` with a message, which Redis runs, are refused as a wrong number of arguments
- `heap-cache` library: `lpush` and `lpushx` push each value onto the head in turn, as Redis's
  `LPUSH` does, so pushing `[a, b, c]` onto an empty list gives `[c, b, a]`. Before, it gave
  `[a, b, c]`
- **The server refuses to start with `backend = "slab"` when `max_value_size` is more than the
  largest slab class holds.** That is the largest class of `slab_size`, less 263 bytes of item header
  and a 255-byte key, and at most 16,777,215 bytes. For a 1 MB slab the largest class is 896,480
  bytes, so the default `max_value_size` of 1 MB no longer starts. Before, the server started and
  refused every SET above the largest class
- **The server refuses to start when a segment cannot hold an item of `max_value_size`.** With the
  segment backend, `max_value_size` plus 265 bytes of item header and key (268 with the `validation`
  feature) must fit in `segment_size` rounded down to a multiple of 8. Before, it only had to be less
  than `segment_size`. The default and shipped configs pass
- **The proxy's local cache no longer keeps values from a backend that does not answer `PTTL`,
  such as `crucible-server` up to 0.5.1.** Every GET through the proxy to such a backend now reaches it,
  and the proxy logs `Backend does not answer PTTL`; before, its values were kept for
  `cache.ttl_ms`. With Redis or Valkey, a GET that misses the local cache also sends `PTTL`, which
  the backend user must be allowed to run, and the value is kept no longer than the key has left or
  `cache.ttl_ms`. A key with less than 8 seconds left is kept for about a second or not at all,
  except with `eviction = "s3fifo"`
- A write that the cache refuses because of the request, such as a value too long for the backend,
  is answered with the reason: RESP `-ERR <text>`, memcache ASCII `CLIENT_ERROR <text>`, memcache
  binary "invalid arguments". The replies this replaces:
  - RESP INCR, DECR, INCRBY, DECRBY and APPEND: `-ERR cache error`
  - Memcache ASCII: `SERVER_ERROR out of memory` for ADD, REPLACE and CAS, and `SERVER_ERROR` for
    APPEND, PREPEND, INCR and DECR
  - Memcache binary Add, Replace, Increment and Decrement: "out of memory"
  - A SET of 64 KiB or more that is refused once its value has arrived, which the slab and heap
    backends do: RESP `-ERR Failed to store value`, memcache ASCII `NOT_STORED`, memcache binary
    "not stored"
- Memcache replies that changed on the wire:
  - ASCII commands with `noreply` send no reply, errors included: `set`, `add`, `replace`, `cas`,
    `append`, `prepend`, `incr`, `decr`, `delete` and `flush_all`. Before, errors were sent, and
    `set` under 64 KiB, `add`, `replace`, `cas`, `delete` and `flush_all` sent their normal reply.
    Each such reply put every later one a place out of step. A request that the server cannot parse
    still gets an error
  - Binary SETQ and the other quiet storage commands send nothing when they succeed and an error
    when they fail. Before, a SETQ of 64 KiB or more that the cache refused after its value arrived
    got no reply. One that the cache drops for lack of memory sends nothing; it sent a success reply
  - Binary INCRQ, DECRQ and FLUSHQ send nothing when they succeed. Before, they sent a reply
  - Binary GET, GETK, GETQ and GETKQ whose disk read fails or finds no item: "not found" for GET
    and GETK, nothing for the quiet ones. Before, nothing was sent
  - Binary APPEND and PREPEND run. Before, they answered "unknown command" unless the value was 64 KiB
    or more, when they ran as SET
  - Binary requests over `max_value_size` answer "value too large" whatever their size
- A memcache binary request that is not a storage command and claims a body longer than 65,790
  bytes, the most that extras and key can take, closes the connection
- Releases have `.deb` and `.rpm` packages for x86_64 and ARM64 attached, with `SHA256SUMS`. They
  are not signed. The apt and yum repositories that the install instructions named do not exist; see
  `docs/INSTALL.md`
- Library: `cache_core::Layer` has a new required method, `check_item_fits`, and `CacheError` has a
  new variant, `ItemTooLarge { size, max }`, which `is_client_error` reports as a client error.
  `ValueTooLong` displays as "value too long", without the "(max 16MB)" that no backend enforced.
  `FifoLayer` refuses 64 bytes of optional data with `OptionalTooLong`; it panicked
- Library: with the s3fifo policy, `begin_segment_set` on `SegCache` and `TieredCache` returns
  `CacheError::Unsupported` when the small queue has too few segments left. The caller then
  receives the value into its own buffer and calls `set`. `FifoLayerBuilder` keeps no spare
  segments unless `spare_capacity` is called
- `cache-core` library: `Segment` has a new required method, `settled_write_offset`, the offset a
  scan may read items up to; `write_offset` moves at an append's reservation, before the bytes are
  written. A pool of 2^24 or more segments is refused when it is built; before, segment ids past
  24 bits were truncated in the segment chain. `SegmentIter::for_each_item` passes a deleted item
  with an empty value, so `count_items` leaves the values out of its `deleted_bytes`; both, and the
  `SegmentPrune` methods, now wait for appends that are still writing a header or key
- `cache-core` library: `Segment` has a new method, `create_seq`, the order a segment entered
  service, by which the eviction of a segment that is its TTL bucket's only one takes the oldest.
  It has a default, 0, which makes every segment equally old; the crate's segments draw it from
  one counter shared by every pool. `TtlBuckets` has `evict_oldest_sole_segment` and
  `evict_oldest_sole_segment_if_refused`, with `note_refused` and `refused` for the record of a
  write refused for want of a segment, which `reset` clears; `TtlLayer`, `DiskLayer`,
  `IoUringDiskLayer` and `CacheLayer` have `write_refused`, and `CacheLayer` has
  `segment_state_and_incarnation`, which also reads a disk tier's segments
- Once the hashtable is full, each eviction from it lowers by one the frequency of the other
  entries in the key's candidate buckets, so keys that are no longer read give up their slots to
  new ones. Demotion and merge retention read the same frequency, so while
  `cache_hashtable_evictions` grows, items reach segment eviction with lower frequencies than their
  reads alone would give them
- Library: an implementor of `Hashtable` outside this repository must change. `insert_pinned`
  takes a second closure, `pin_evicted: FnMut(Location) -> Option<G>`, called for another key's
  entry the insert evicts; returning `None` leaves that entry in place and the insert chooses
  again. The evicted entry is in the returned `Displaced`, named by `Displaced::evicted`. The new
  required method `insert_if_absent_pinned` is ADD that evicts the same way; it returns the result
  with the `Displaced` entries, whose storage the caller must free whatever the result, and
  `Displaced::own_taken` tells the caller that a concurrent write took the ADD's entry and frees
  its item. `insert_if_absent` still refuses with `HashTableFull`. `update_if_present` returns
  `Displaced<()>` and `update_if_present_pinned` returns `Displaced<G>` and takes `pin_evicted`: a
  REPLACE also unlinks a duplicate entry of its key, and after a race can publish its entry again,
  evicting another key's to make room. The caller retires every entry returned. The new required
  method `settle_pinned` finishes a write made with `cas_location`, as CAS does: it removes
  duplicate entries of the key and returns them, each with the guard its `pin` or `pin_evicted`
  closure returned before it was unlinked, for the caller to retire. `settle` is the same without
  guards, and is provided. The new required method `locate` is `contains`, returning where the key's
  item is; `contains` is now provided. An implementor of `KeyVerifier`
  whose locations do not change when their storage is reused should override the new method
  `holds_other_key`
- With the heap backend, INCR, DECR, APPEND, PREPEND and CAS store the new value before they evict
  to make room for it, so memory use can exceed `memory_limit` by the new values of all such
  commands in progress until the eviction has run. With `policy = "s3fifo"`, that eviction can
  remove the value just stored if the other items are read more often. Before, the eviction ran
  first
- The example configs size the hashtable by its 8 slots per bucket, so a server started from one gets
  a different table. `hashtable_power` in `example.toml`, which the packages install as
  `/etc/crucible/server.toml.example`, is 21, was 16: a 128 MiB table, was 4 MiB. `redis.toml` and
  `memcached.toml` are 22, were 21; `directio.toml` 17, was 16; `disk-tier.toml` 25, was 26;
  `smoketest.toml` 17, was 14. `heap.toml` is 20, was 24, and sets `small_queue_percent = 50`, so
  that memory and not the small queue's size limits what it holds. The default of 26 is unchanged

### Security
- Server: the RESP error reply to an unknown command repeated the command's name as the client sent
  it, and the reply to a refused SET or HELLO option repeated the option. A name or option holding
  line breaks made that one error read as several replies, so a client that passes untrusted text
  as a command name or option could be led to read the wrong reply for the commands after it.
  Text from the request in an error reply now has its control characters replaced by spaces and is
  cut to 128 bytes, and an unknown command is answered `-ERR unknown command 'NAME'`, as the proxy
  answers it. The proxy, which already replaced line breaks, now replaces every control character
  too. Affects v0.2.0 to v0.5.1
- Server: memcache ASCII took a line to end only at CRLF, where memcached ends one at LF, and
  allowed any control character in a key. A key holding a line break could be stored, and the
  `VALUE` line of a later `get` repeated it, so one reply could read as several; and a line that
  memcached reads as several commands ran as one, with what followed it read as commands. A
  command line that holds a control character, a key with one included, is now answered
  `CLIENT_ERROR bad command line format` (or `ERROR`, for a line that does not parse) and the
  connection is closed, with nothing in the line or after it run; so is a line that holds one
  before its CRLF has arrived, as a TLS client at the memcache port sends. This includes keys with
  a tab or another control character that memcached itself accepts, although its protocol forbids
  them: a key stored with one, by any client, can no longer be read or deleted over memcache
  ASCII, and no reply there repeats it. Affects v0.2.0 to v0.5.1
- Server: an upper-case HTTP `GET` or `DELETE` request line sent to a memcache port parsed as a
  memcache `get` or `delete` and ran, so a `DELETE` deleted a key named like its path, and the
  connection stayed open for what followed. A line whose verb starts with an upper-case letter and
  whose last token starts with `HTTP/` is now refused before it runs and closes the connection, as
  memcached closes it. Affects v0.2.0 to v0.5.1

### Fixed
- All backends: a DEL that raced an ADD of the same absent key (memcache `add`, RESP `SET NX`)
  and a SET of it could answer that it deleted the key and leave the SET's value, though the SET
  had returned before the DEL began. The ADD publishes its entry, and withdraws it if it then finds
  one a SET published meanwhile; a DEL that found the ADD's entry first removed that one alone. An
  ADD's entry is now unsettled until the ADD has kept or withdrawn it, and reads, DEL and other
  commands pass over it: they meet the key as it was before the ADD. So a GET no longer returns a
  value that the ADD then withdraws. A SET still replaces such an entry; a REPLACE or CAS that
  finds no other entry for the key answers that the key is absent. On a heap cache, with the ADD
  paused between its publish and its check and 40 other keys in the table, 87 of 400 DELs
  answered so before the fix; how often it happens without the pause is not known. Affects v0.2.0 to v0.5.1. The same race lost two other changes: an `EXPIRE` of the key,
  which no release has, and, on the heap backend, a write (HSET, LPUSH, SADD and the like) into a
  hash, list or set that another command was creating. The latter affects the `heap-cache` library
  in v0.5.0 and v0.5.1, with `data_structures(true)`; `crucible-server` created no hash, list or
  set in those releases. Those commands now take effect, or are refused with `WRONGTYPE` when the
  key holds the SET's string
- On the slab backend a memcache ASCII `get` of two or more keys answered `END`, a miss for every
  key, though a `get` of one of them returned it; so did `gets`. `cas` answered
  `SERVER_ERROR out of memory` and stored nothing. The server read a `get` of several keys as a
  `gets`, and `slab-cache` had no CAS token. A slab item's token is now a hash of its key and
  value, keyed at random per cache, so an item is no larger, and a SET, a `get` of one key and a
  binary GET do no more work; `gets` and `cas` hash each value they read.
  A `cas` stores if the key holds the value the `gets` read, even if another client wrote that same
  value in between, which loses no update; two different values match by chance about once in 2^64.
  Affects v0.2.0 to v0.5.1 (`gets` itself from v0.3.5, the first release to accept it)
- A memcache ASCII `get` of two or more keys answered each `VALUE` line with a CAS token, as
  `VALUE a 0 1 17592219598848`, which memcached sends only for `gets`; a client that checks the
  number of fields rejected the reply. A `get` of one key was right. memcache-proto parses a `get` of
  several keys as `Command::Gets`; the server now tells the two apart from the command's first bytes,
  also when the command runs again after a disk read, and a `get` of several keys answers four fields
  per line, as memcached 1.6.38 does, and makes no token, so on the slab backend it hashes no value.
  Affects v0.2.0 to v0.5.1 on the segment and heap backends; on slab no release answered a `get` of
  several keys with any value (see above). `crucible-proxy` speaks only RESP and is not affected
- A memcache binary `Set` or `SetQ` with a nonzero CAS value stored whatever the key held, on every
  backend: the CAS value was ignored, losing the update it was to guard. It now stores only if the
  key's CAS token is that value, as ASCII `cas` does, and otherwise answers `Key exists`
  (`0x0002`), or `Key not found` (`0x0001`) for an absent key. A binary `Get`, `GetK`, `GetQ` or
  `GetKQ` still answers CAS 0, as memcached run with `-C` does, so the token comes from ASCII
  `gets`; a client that reads CAS 0 and sends it back stores unconditionally, as before. `Add`,
  `Replace`, `Append`, `Prepend`, `Delete`, `Increment` and `Decrement` still ignore theirs.
  Affects v0.2.0 to v0.5.1
- Heap backend: with `policy = "s3fifo"`, the default, a SET that raced an ADD of the same absent
  key (memcache `add`, RESP `SET NX`) could leave its item in no eviction queue, so it was never
  evicted until the key was written again, and a cache filled with such items refused writes. The
  ADD publishes its entry and then withdraws it on finding the SET's; a SET that looked its key up
  in between found the ADD's entry and queued that one, which the ADD then removed, instead of its
  own. A SET now queues the entry that names its own item, as a create of a hash, list or set
  already did. Racing SET, ADD and SET on an absent key and then evicting everything
  left 34 items that could not be evicted in 411,984 rounds. Affects v0.2.0 to v0.5.1
- `[uring] sqpoll = true` left the server with no worker: the io_uring runtime combines it with a
  ring flag that the kernel refuses (`IORING_SETUP_COOP_TASKRUN`). In v0.5.0 and v0.5.1 the server
  exited with an error that blamed an old kernel. In v0.2.18 to v0.4.1 `crucible-server` kept
  running and closed every connection without a reply, and its log said at most `Invalid argument`.
  `crucible-server` and `ping-server` now refuse the option when they load the config, and say why.
  `sqpoll = false` still loads. Affects v0.2.18 to v0.5.1
- Proxy and server: a client could lose the end of its replies, and the error that said why it was
  disconnected, when it sent more after a request that closes the connection (memcache `quit`,
  RESP `QUIT` on `crucible-proxy`, a protocol error, a request too large) and that input arrived
  after the close: Linux answers data that reaches a closed socket with a reset, which discards
  what the socket has not yet sent. A reply that did not fit in the socket buffers was cut short
  in every run (a 4 MB GET then `QUIT` on the proxy, four 900 KB GETs then `quit` on the server,
  with the client writing again once it had read 3 MB). Once they have queued the replies and the
  FIN, both now read and drop what the client sends until it closes its side, for 5 seconds at
  most, and then close. A client that takes longer than that to read what is left in the socket,
  and then sends more, can still lose the end. A client that never closes holds the connection for
  those 5 seconds; on `crucible-server` at most 128 connections per worker wait so, and past that
  one is closed at once, as before. Affects `crucible-server` v0.2.0 to v0.5.1 and
  `crucible-proxy` v0.2.10 to v0.5.1
- Proxy and server: a connection they closed could stay open for the client. It got the last reply,
  but no end of stream until it sent something more, so a client waiting for the close hung. In
  v0.5.0 and v0.5.1 this happened when the worker's receive buffers (`[uring] buffer_count` ×
  `buffer_size`: 4 MB by default on the proxy, 32 MB on the server) ran out while the client's last
  requests arrived; in v0.4.0 and v0.4.1, after requests of any length. Affects v0.4.0 to v0.5.1
- Packages: the arm64 `.deb` declared no dependencies, so apt installed it on a system with a glibc
  older than 2.34, where `crucible-server` does not start. It now depends on `libc6 (>= 2.34)`, as
  the amd64 `.deb` does. The arm64 packages are now built on an arm64 runner instead of cross-built,
  and the release workflow fails if a `.deb` or `.rpm` does not depend on the newest glibc its
  binary needs, or if that glibc is newer than the one docs/INSTALL.md gives. The `.rpm` packages
  already required glibc 2.34 on both architectures. Affects the arm64 `.deb` of v0.5.0 and v0.5.1
- Proxy: on a host with no idle CPU, the proxy's process could take many seconds to exit after its
  shutdown was complete (68 s was seen). ringline started a pool of 4 threads for blocking work,
  which the proxy never uses, at `SCHED_IDLE`, a priority that gets almost no CPU time while other
  threads want it, and a process ends only when each of its threads has run its exit. The proxy now
  starts no such pool. Affects v0.5.0 and v0.5.1
- Server: `crucible-server` (and `ping-server`) started the same pool of 4 `SCHED_IDLE` threads
  from ringline, which neither uses, so on a host with no idle CPU their process could exit many
  seconds after its shutdown was complete: with 2 CPUs and 6 busy loops, `crucible-server` took
  39 s at the median and up to 111 s from SIGTERM to its end, and now at most 1.1 s. They now
  start no such pool; ringline's disk I/O threads are a different pool, not at `SCHED_IDLE`.
  Affects v0.5.0 and v0.5.1 (ringline 0.6.8); v0.4.x used a ringline without this pool
- Proxy: `[metrics] address` was read and ignored: no admin server was started, so the proxy
  served no metrics, and gave no warning. With it set, the proxy now serves `/health`, `/ready` and
  `/metrics` there, in the format of `crucible-server`'s admin server (shared with it), with the
  proxy's metrics and ringline's; an address that cannot be bound stops the proxy at start. Without
  it, nothing listens: the option now has no default (it was `0.0.0.0:9090`, where nothing
  listened either). The metrics `proxy_client_connections`, `proxy_client_commands`,
  `proxy_parse_errors`, `proxy_backend_requests`, `proxy_backend_responses`, `proxy_cache_hits` and
  `proxy_cache_misses` had also stopped counting in v0.4.0 (and, with the async worker, stayed at 0
  in v0.3.5 to v0.3.8); they count again. A configuration that already sets the option, such as
  one made from `--print-config` (`0.0.0.0:9090`), opens that port after the upgrade, and the
  proxy does not start if another process, such as a `crucible-server` on the same host, has it.
  The ignored address affects v0.2.10 to v0.5.1, the counters v0.4.0 to v0.5.1
- Proxy: a request with a value longer than 1 MiB, such as a SET, was refused as a protocol error
  and the client's connection closed. A client's values may now be up to 512 MiB, Redis's default
  `proto-max-bulk-len`. A command longer than 64 KB is now sent to the backend in pieces, so that
  one longer than the worker's send pool (16 MB) can be sent at all, and a long one no longer takes
  the pool from the worker's other connections. This covers SET, APPEND, HSET, HSETNX, LSET, LPUSH,
  RPUSH, LPUSHX, RPUSHX, SADD and SREM; these now pass on the backend's reply as it is.
  `read_timeout_ms` (500 by default) includes the time to send the command, so values of tens of
  megabytes may need a higher one. Affects v0.2.10 to v0.5.1
- With the segment backend and `policy = "fifo"`, `"random"`, `"randomfifo"` or `"cte"`, up to 4
  segments of the heap never held an item: the main cache kept 4 spare segments (fewer when the heap
  has under 7 segments, so that 3 stay free), and only a merge pass takes a spare. That was 4 of 64
  segments, and 4 of 8 on a small heap, which then held items in 2. A layer now keeps spares only
  when its eviction strategy merges (`merge`, and the `s3fifo` main cache). `TtlLayerBuilder` keeps
  none for another strategy unless `spare_capacity` is called. Affects v0.2.13 to v0.5.1, and
  `randomfifo` from v0.5.0, when it became a policy. From v0.2.13 to v0.4.0 no strategy took a
  spare, so `merge` and the `s3fifo` main cache lost them too
- With the segment backend and `policy = "merge"` (the default), SETs were refused when several
  workers needed space at once, although segments could be evicted: all chose the same two segments
  to merge, and all but one gave up. The server answered `+OK` or `STORED` and counted them in
  `SET_ERRORS`, so a client saw a later miss: up to 0.16% of SETs with 16 workers, and up to 17% on
  the cache library with few segments per TTL range. A worker now merges other segments, or waits
  briefly for a merge in progress, before it evicts a segment whole. The wait blocks that worker:
  when its CPU is free, 1 ms, and 10 ms more when the SET would be refused otherwise, for each of up
  to four attempts to make space, so at most 45 ms for each try at storing it, with the 1 ms of
  `s3fifo`'s main cache. The server tries a refused SET again for 1 ms, and a large value can wait
  once before it is received and once when it is stored. On an overloaded host a wait can be
  longer. With 8 threads the miss ratio fell by 1.5 to 3 points. A heap of 16 segments written by
  16 threads can still refuse a few SETs per million. The main cache of `s3fifo` evicts the same
  way. Affects v0.4.1 (with `merge` set, or `s3fifo`, then the default), v0.5.0 and v0.5.1
- With the segment backend, the cache could keep almost nothing once its items used more TTL
  ranges than it had segments, or after a few SETs whose TTLs no other item shared. Each TTL range
  in use holds a segment of its own, and eviction took a range's only segment only when no range
  had two, so such segments stayed until they expired, hours later, however little they held, and
  the ranges that take most writes turned over in the few segments left. With 64 MiB and the
  default `policy = "merge"`, 200 such SETs before a workload of one TTL raised its miss ratio from
  0.006 to 0.65; `fifo`, `random` and `cte` did the same, and with `s3fifo` the main cache could
  stop holding its hot items. In RAM, a range's only segment is now evicted once segments written
  after it are, if few of its items were read and nothing was written to it lately. When a write
  needs a segment and every range has only one, the one taken is the least read of the oldest that
  their ranges no longer write to, rather than the oldest. So items of a rare TTL that are read
  less often than the cache turns over can now be evicted before they expire. Items keep their
  TTL. Affects v0.2.0 to v0.5.1
- Proxy: a request that arrived in many reads was parsed again from its start after each read, so
  its CPU cost grew with the square of its length; an MGET of many keys was the worst case. Each
  read now goes on from where the last one stopped. What a client had sent of an unfinished request
  was also kept without a limit, so one client could use up the proxy's memory. A request still
  unfinished after 1 GiB, the limit `crucible-server` has, is now answered
  `-ERR request too large` and the connection closed. Once a long request has run, the proxy frees
  its own buffer of it. Affects v0.2.10 to v0.5.1
- Server: clients that disconnected while their GET waited for a disk read turned the disk tier
  off for that worker until the server restarted. Each disconnect during a read lost one of the
  worker's 64 disk read buffers. Once all were gone, every disk read on the worker was a miss, with
  nothing logged (counted in `disk_read_errors` from v0.4.0). In v0.5.0 and v0.5.1 a write that had
  to read a key from disk then failed with an error. A read whose client left now keeps its buffer
  only until the read completes, and the buffer then goes back to the pool. The larger buffer of an
  item that does not fit in a pooled one, which v0.5.0 and v0.5.1 leaked in the same way, is freed
  then. A disk read that finds no free buffer is now logged, at most once every 10 s per worker.
  Affects v0.3.6 to v0.5.1
- Server: RESP `FLUSHALL` and `FLUSHDB` with an argument, such as `FLUSHALL ASYNC`, got two replies:
  the flush's, then `-ERR Protocol error: expected Redis RESP protocol` for the argument, which a
  client could take for the reply to its next command. The commands pipelined after it in the same
  read were discarded, and a flush ran before its argument had arrived. A flush is now answered
  once, when all of it has arrived, and the commands after it run. `ASYNC` and `SYNC`, in any case,
  flush at once, as no argument does; any other argument, or more than one, is answered
  `-ERR syntax error` and flushes nothing. Affects v0.2.0 to v0.5.1
- Server: a worker could run out of timer slots (256 per worker), and the next wait for one then
  panicked, which in a release build ends the whole server and every client's connection. A SET
  that found the cache full and waited to retry, a wait for a disk read buffer, and the worker's
  disk flush task each hold a slot while they wait. More than 256 such waits at once on one worker
  used them up, and so did 256 clients over the life of the process that disconnected while their
  command waited, as the slot of such a wait was never given back. Now a wait takes a slot when one
  is free and otherwise waits without one, for up to about a millisecond longer, and the slot of a
  client that left is given back. A wait for a disk read buffer no longer holds a timer slot, and
  is bounded by time (250 ms for a GET, one second for a key read), not by a count of tries.
  Affects v0.4.0 to v0.5.1 (the read buffer wait from v0.5.0)
- `heap-cache` library: with `data_structures(true)`, hashes, lists and sets passed `memory_limit`
  and could not all be evicted. Their writes never made room, so HSET, HMSET, HSETNX, HINCRBY,
  LPUSH, RPUSH, LPUSHX, RPUSHX, LSET and SADD stored past the limit; under `EvictionPolicy::S3Fifo`,
  the default, a collection was never queued, so it was never evicted, and a cache full of them
  evicted nothing to make room for a string; and once a type's quarter of the hashtable's slots was
  taken, a new hash, list or set of that type returned `CacheError::OutOfMemory`. LSET also never
  counted the change in its element's size, so a list grown by LSET and then deleted left
  `bytes_used` below zero, wrapped, and every later string write failed with `OutOfMemory`. Now
  every collection write evicts to make room for what it adds, as a string's does, and returns
  `CacheError::ValueTooLong` when that is more than the limit, without evicting; `S3Fifo` queues a
  collection from its create and evicts it as a string; a create that finds its type's slots all
  taken evicts one of that type, the least read of 5 sampled (the first sampled under `Random`),
  and takes its slot; if after several tries it finds none it can evict, as when creates in
  progress hold them all, it returns `OutOfMemory`; and LSET counts its change, smaller or larger.
  `Lfu` and `Random` never evict the collection being written, so a write that would need to
  returns `OutOfMemory`; `S3Fifo` can: a write that creates its collection then creates it again
  with only what it writes, and LPUSHX, RPUSHX and LSET find no key. Affects v0.3.0 to v0.5.1
- Server: a memcache ASCII command that does not parse, such as an unknown command or `get` with no
  key, was answered `ERROR ...` and every command after it in the same read was dropped unanswered.
  Now only its line is consumed and the commands after it run, as memcached runs them. A storage
  command whose line does not parse is still answered and closes the connection, since where the
  request ends is unknown. A line over the parser's length limit, one that holds a control
  character, and an HTTP request line or `Host` header now close it too, and nothing after them is
  run. Affects v0.2.0 to v0.5.1
- Server: `TTL`, `PTTL`, `EXPIRE` and `PEXPIRE` whose array count had 9 or more digits, with leading
  zeros, got no reply and the connection read nothing more from them. They are now answered as GET
  is: the parser accepts a count of up to 19 digits. Not in a release
- Server: a SET retried after the cache was full, and refused by its condition, answered a RESP
  null on any connection. Only a RESP SET with `NX` or `XX` makes such a retry, so no memcache
  client saw it; a memcache one would now be answered `NOT_STORED`, or the binary protocol's
  "key exists" or "key not found" status (to a quiet request too). Not in a release
- With the segment backend and the cache full, RESP `SET` with `XX` and memcache replace could lose
  the key when the write of the new value evicted the segment holding it, under every policy but
  `merge` in our runs, and most often under `s3fifo`. The SET answered null (memcache replace
  answered `NOT_STORED`, and the binary protocol "key not found"), and the key was gone, though no
  other client had touched it. The write now reports when its own eviction took the key's item, and
  the new value is stored; a DEL or flush of the key by another client in between still wins.
  Affects v0.2.0 to v0.5.1
- With the slab backend and the cache full, RESP `SET` with `XX` and memcache replace (ASCII and
  binary) could lose the key when the write of the new value evicted the slab holding it: up to 6
  in 1,000 REPLACEs of a present key in our runs, with 10 kB values and 16 slabs. The SET answered
  null (memcache replace answered `NOT_STORED`, and the binary protocol "key not found"), and the
  key was gone, though no other client had touched it. The new value is now stored, as on the
  segment backend; a DEL or flush of the key by another client in between still wins. It is also
  stored when another write's eviction of the slab holding the key was under way, and then
  abandoned, just before this write's own eviction of it. Affects v0.2.0 to v0.5.1
- With the segment backend and a disk tier, a DEL by another client could be undone by an INCR,
  DECR, EXPIRE, APPEND, PREPEND or memcache cas whose own write was evicting the disk segment that
  held the key: the DEL answered that there was no key, and the command then stored it again. The
  DEL now wins. Not in a release
- With the segment backend and the cache full, INCR, DECR, INCRBY and DECRBY (RESP) and incr,
  decr and cas (memcache) could lose the key when the write of the new value evicted the segment
  holding it, most often under `policy = "fifo"`, where the segment evicted is the oldest. INCR
  then started the counter again from 0 and answered 1 (memcache incr answered `NOT_FOUND`), and a
  memcache cas answered `EXISTS` without storing. The write now reports when its own eviction took
  the item read, and the new value is stored; a DEL, flush or expiry of the key by another client
  in between still wins. The same fault in APPEND and PREPEND (which answered `NOT_STORED` over
  memcache, while RESP APPEND created the key with only the appended bytes) and in EXPIRE (which
  answered `:0`) was in no release. Affects v0.5.0 and v0.5.1 for INCR, DECR, INCRBY, DECRBY, incr
  and decr; memcache cas answered `NOT_FOUND` in this case from v0.2.0 to v0.4.1, and `EXISTS` in
  v0.5.0 and v0.5.1
- With the slab backend, a DEL or flush by another client could be undone by an INCR, DECR, INCRBY,
  DECRBY or APPEND of the key (memcache incr, decr, append and prepend) that was running: the
  command stored the value it had computed from the deleted one. The command now runs again as on
  an absent key: a RESP INCR creates the counter, a memcache incr answers `NOT_FOUND`. The same
  fault in EXPIRE was in no release. Affects v0.2.0 to v0.5.1
- Proxy: an unknown command, or a known one with a number of arguments the proxy does not accept
  (such as `PING message` or `DEL k1 k2`), was answered `-ERR protocol error` and the client was
  disconnected, with the commands pipelined after it lost. It is now answered with an error,
  `-ERR unknown command 'NAME'`, `-ERR wrong number of arguments for 'name' command`, or one that
  names the bad argument, and the commands after it run in order, as in Redis. Only a request whose
  RESP framing is broken still disconnects.
  `FLUSHALL` and `FLUSHDB` with `ASYNC` or `SYNC` flushed, answered `+OK`, then answered the
  argument `-ERR protocol error` and disconnected, because `resp-proto` returns a flush without
  reading its arguments; they are now answered once, and the nodes are sent a plain flush. A flush
  with any other argument, or more than one, is answered `-ERR syntax error` and flushes nothing.
  Affects v0.2.10 to v0.5.1; the flushes, v0.4.0 to v0.5.1
- Proxy: `QUIT` was refused and the client disconnected. It is now answered `+OK` after the
  replies before it, and the connection is then closed, as in Redis. Affects v0.2.10 to v0.5.1
- Proxy: replies could be lost in a long pipeline, and the replies after a lost one then answered
  the requests before them, so a client could read one key's value as another's. A pipeline the
  proxy answers without a backend, such as GETs the local cache answers, or PINGs, could use up the
  worker's 1024 send slots in one read, and a reply refused for want of a slot was dropped; 3000
  cached GETs in one write got about 1025 replies. Replies are now kept in order and sent in
  pieces of up to 64 KB, each once the one before it has been taken by the socket, so a client
  that reads slowly sets its own pace, and one that does not read holds 64 KB of the pool and not
  all of it: the other clients of its worker are still answered. The replies of a pipeline go out
  together: they are sent when 64 KB are waiting, before a request waits for a backend, when no
  complete request is left in what the client sent, and before a close; a request runs only while
  less than 64 KB of replies wait. A piece that finds no room in the pool for 5 seconds closes the
  connection: the 5 seconds are a wait for a send slot, not a limit on how long the client takes to
  read. A reply longer than the whole send pool (16 MB), such as a value that long, was never sent;
  it is now sent in pieces. Affects v0.4.0 to v0.5.1, and v0.3.5 to v0.3.8 run with `--async`
- Proxy: PING was answered only after a connection to node 0 was made, so with node 0 down a
  health check got `-ERR backend unavailable` and was disconnected. PING is now answered without a
  backend. Affects v0.4.0 to v0.5.1, and v0.3.5 to v0.3.8 run with `--async`
- With the segment backend and `policy = "s3fifo"`, the main cache could stop evicting for good once
  each of its segments held items of a different TTL range. Every item the small queue promoted was
  then discarded (counted in `demotion_failures`), nothing reached the disk tier, whose `evictions`
  counter froze, and the hit rate fell to what the small queue holds. A disk tier, mmap or io_uring,
  whose segments were spread the same way refused every demotion into it. Many TTLs lead there, and
  so do APPENDs, which file each item they rewrite one TTL range lower. Now, when a write into the
  main cache or a disk tier is refused for want of a segment and no TTL range has two segments, the
  oldest segment that is its range's only one is evicted. Only then: a main cache that is full but
  whose segments still have room keeps its items. With 16 MiB of RAM over a 64 MiB mmap tier, 10 KB
  values, and random GETs with an APPEND on each hit and a SET on each miss, 15 of 20 runs of
  300,000 operations stopped evicting, with 45,104 to 139,735 hits (median 80,778); now none of 20
  do, with 133,075 to 146,116 (median 140,126). Affects v0.2.0 to v0.5.1 (the io_uring tier since
  v0.3.6)
- **Heap backend: a slot freed and reused 512 times let a stale location reach another key's item.**
  A location carries 9 bits of its slot's generation, so a command that looked a key up, then
  was delayed while the slot was freed and reused a multiple of 512 times, matched the slot again.
  The free list is last in, first out, so the overwrites of one key reuse one or two slots, and a
  key deleted and created again in a loop reuses one. The effects, all fixed:
  - With `policy = "s3fifo"`, the heap backend's default, a key overwritten often could be evicted
    while the cache was far below its memory limit: a small-queue entry queued for an old value
    named the key's current one and evicted it. Each queue entry now keeps the slot's full 32-bit
    generation, and eviction acts on it only while holding the slot. Affects v0.5.0 and v0.5.1,
    with the heap backend. Earlier releases evicted from these queues only when memory or slots
    were short.
  - A GET whose lookup was delayed that long could answer the value of the key that had since taken
    the slot. A string read now checks the key of the entry it reads. Affects v0.3.1 to v0.5.1 (v0.2.0
    to v0.3.0 after 4096 reuses), with the heap backend.
  - An EXISTS, or a memcache `add` or `replace`, of a key whose item had expired could remove the
    key's live item, losing an acknowledged SET: it found the old item expired, and its remove,
    delayed that long, matched the live item that had taken the slot. Through a location that had
    come to name another key's item, an EXISTS answered 1 and an `add` was refused for an absent
    key. A DEL could answer 0 while it removed a live item. A command now checks an item and
    unlinks it in one step, while the slot cannot be freed, and checks the key. Affects v0.5.0 and
    v0.5.1, with the heap backend.
  - `heap-cache` library, with `data_structures(true)`: a hash, list or set command could read or
    write another key's collection, so an HSET could land its field in another key's hash. Every
    hash, list and set operation now checks the key under the slot's lock as well as the
    generation. Affects the `heap-cache` library in v0.3.1 to v0.5.1 (v0.2.7 to v0.3.0 after 65,536
    reuses). `crucible-server` v0.5.1 and earlier created no hash, list or set, so its users are
    affected only by the effects above.

  A stale location can still name a newer item of the same key: a command on it then acts on an
  item that was the key's current one at some moment after the command started. Not covered: a
  create that loses its insert to another write of the key stores the key's item in a slot and frees
  it without its ever being indexed, and a write whose location has wrapped onto that slot at that
  moment is acknowledged and lost.
- Proxy: a GET that missed the local cache could cache the value it read before a write of the
  key, or a flush, and keep it for up to `cache.ttl_ms` (5 minutes by default) or until the next
  write of the key. This happened when the GET's reply was handled after the write's reply: for
  example when another connection's SET was answered while the GET's reply waited on the same
  worker, or on another worker. Every write and flush now raises a write generation, one per
  group of keys chosen by the key's hash, or one for every key for a flush; a GET reads it before
  it is sent and caches its value only if it has not changed. A GET the local cache answers does
  no more work. Affects v0.2.10 to v0.5.1; for a flush, v0.4.0 to v0.5.1, since earlier versions
  did not send flushes to the backend
- With the segment backend, a read could answer another key's value. It checked the key at the
  item's place in its segment, and only then held the segment against eviction; a read delayed
  between the two, while the segment was evicted and filled again, was served whatever item was now
  at that place. It happened under eviction load with any policy, more often with
  `policy = "s3fifo"`. A read now holds the segment first, checks under the hold that the segment
  has not been reused since the key was found, and then checks the key; otherwise it is a miss.
  Affected: `SegCache::get` and `with_item`, and in `crucible-server` every read that copies the
  value -- MGET, GET with a CAS token (`gets`), and the reads of APPEND, PREPEND, INCR and DECR.
  `SegCache::ttl` could answer the time left of another key or another segment. The server's
  zero-copy single-key GET already checked the key under the hold and could not answer another key,
  but did not check for a reuse: a key written again at the same place while the read was delayed
  could be answered half written. Every release from v0.2.0 to v0.5.1
  has the fault. **`crucible-proxy`'s local cache is affected, from v0.2.10**: it reads the segment
  backend with `with_item`, so a local hit could answer another key's value. `cache-core` library:
  `SegmentGuard::get_item_verified` is replaced by `SegmentGuard::get_item_at`, which takes the
  incarnation of the item's location, and `SliceSegment::get_value_ref_raw` and
  `FileSegment::get_value_ref_raw` take it as a third argument
- **While another process of the same user holds the locked-memory allowance, large GETs are
  answered by copy.** All processes of a user share `RLIMIT_MEMLOCK`, so two servers of one user
  on one machine (a rolling restart, one instance per NUMA node) can use it up between them, and
  the server's zero-copy sends then fail with `ENOMEM`. In v0.3.0 to v0.3.3 each such GET closed
  its connection; in v0.3.4 to v0.5.1 its reply was lost and the connection stayed open (see the
  next entry). Now a failed send closes its connection and pauses zero copy for the whole
  process, and replies go by copy. After 1 second one send tries zero copy again; if it fails,
  its connection is closed and the pause doubles, up to 64 seconds. When a send is refused again
  sooner after zero copy resumed than the last pause lasted, the pause doubles too; after zero
  copy has lasted longer, it is 1 second again. New metrics `zero_copy_pauses` and
  `zero_copy_resumes`; `zero_copy_fallbacks` also counts the replies sent by copy during a pause.
  To avoid the pauses, raise the limit: see `docs/operations.md`, "Locked Memory"
- **A reply lost at the locked-memory limit no longer makes later replies answer the wrong
  requests.** The kernel charges a zero-copy send to `RLIMIT_MEMLOCK` until the client has
  acknowledged the bytes, and at the limit the send fails with `ENOMEM`. The limit is often 8 MiB,
  shared by all processes of the user. The server lost such a reply without a sign and left the
  connection open: the client waited for ever, or read the replies after the hole as the answers
  to its earlier requests; a send cut short left the hole inside a value. It needs no pipelining
  and no slow reader: 50 clients each with one GET of a 256 KiB value outstanding, 0.5 ms from the
  server, hung 19 connections in 5 s. Every backend had it. Affected: v0.3.4 through v0.5.1
  (built and run: v0.3.4, v0.3.5, v0.4.1, v0.5.1; the others between them send the same way).
  v0.3.0 to v0.3.3 waited for each send and closed the connection when one failed; v0.2.18 does not
  stall. Now the server keeps one send in flight per connection and closes the connection when a
  send fails for want of memory (metric `send_failures`, `ENOMEM` or `ENOBUFS`). It also keeps
  the bytes of its zero-copy sends under a budget derived from the limit, which it raises from the
  soft to the hard limit at startup and logs, and sends a reply by copy past the budget (metric
  `zero_copy_fallbacks`). The budget is half of what the limit leaves after a reserve for the
  io_uring rings, which grows with the workers: at 8 MiB, 3.05 MiB for 1 worker, 2.00 MiB for 8,
  and **0 for 32 or more**, when every reply goes by copy and the startup warning says so. What
  operators can do: raise the limit (`LimitMEMLOCK=infinity` in a systemd unit,
  `--ulimit memlock=-1:-1` in Docker, `ulimit -l unlimited`) so large values keep being sent
  without a copy, and on a release before this one, raise it to avoid the hang. See
  `docs/operations.md`, "Locked Memory"
- A reply that found the worker's send copy pool full was not sent until the client sent another
  request, which a client waiting for that reply never does. Since replies past the zero-copy
  budget now go by copy, a few hundred slow clients of large values could fill the pool and stall
  other clients' small GETs. Such a reply now waits for a send of its worker to complete and is
  then sent. The sends of replies larger than one slot of the pool (16 KiB) may hold at most half
  of it (64 MiB per worker), so clients that do not read cannot keep small replies, errors and
  PING from being sent; past that, a large reply is sent a slot at a time or waits its turn, first
  come first served. While clients that do not read hold all of that half, the large replies of
  other clients on that worker wait until one of them reads or leaves
- Proxy: with several backend nodes, FLUSHALL and FLUSHDB were sent to the first node only and
  answered `+OK`, so the other nodes kept their data; CONFIG SET, CONFIG RESETSTAT and CONFIG
  REWRITE changed the first node only. They now go to every node, one after the other. When every
  node answers, the client gets the first node's reply; otherwise one error that says how many
  nodes confirmed it and what went wrong on each of the others, such as `-ERR FLUSHALL confirmed by
  1 of 2 nodes; 10.0.0.2:6379: backend timed out`, and a node that fails does not stop the others
  being sent it, nor disconnect the client. A node that timed out may still apply it. If the client
  disconnects before the end, the nodes not yet sent it do not get it. The other commands without a
  key are unchanged: CONFIG GET and the other CONFIG subcommands, and CLUSTER, are answered by the
  first node alone. Affects v0.4.0 to v0.5.1
- Proxy: the AUTH sent on a new backend connection when `backend.password` is set had no time
  limit, so a node that accepted the connection and never answered it blocked the client for good.
  It is now bounded by `backend.read_timeout_ms`; when the limit passes, the connection is closed
  and the client answered `-ERR backend unavailable` and disconnected, as when the AUTH is refused.
  Affects v0.4.0 to v0.5.1
- Proxy: when a client disconnected while the proxy was connecting to a backend node for it, or
  waiting on that connection's AUTH, the connection stayed open until the node closed it, counting
  against the worker's connection limit (16,000 by default); clients that leave within a few
  milliseconds of their first command left about half of them open. They are now closed. Affects
  v0.4.0 to v0.5.1
- With `policy = "s3fifo"`, SETs failed with out-of-memory while small-queue segments were held:
  by a GET whose value was still being sent, from v0.3.0, and by a large SET whose value was still
  being received, from v0.5.0. Eviction condemns a held segment but cannot free it until the hold
  ends. At 64 segments of 1 MB (a small queue of 6), one held segment was enough for every SET to
  fail until the hold ended. From v0.3.8 `crucible-server` still answered `+OK` or `STORED` to such
  a SET and counted it in `cache_set_errors`; earlier versions answered an error. Each failed SET
  also evicted main-cache segments without gaining space, and from v0.5.0 so did each `maintain`
  pass whose free-segment target the small queue could not reach, which could empty the main cache
  (100 passes took it from about 15,900 resident items to 700). Maintenance is off by default. In
  v0.2.0 to v0.2.18 the SET that evicted a segment a GET held waited for the send to finish
  instead, stalling its worker. Now the small queue keeps taking SETs while two of its segments
  are not held, and with fewer a SET is stored in the main cache: such an item skips admission and
  can evict items the main cache holds, and `cache_admission_bypasses` counts it. Eviction no
  longer takes main-cache segments when that cannot help the small queue. While the small queue is
  held and SETs use more TTL ranges than the main cache has segments, nearly every SET evicts a
  whole main-cache segment, the only one of another range. Affects v0.3.0 to v0.5.1
- With `policy = "s3fifo"` and several workers, SETs failed with out-of-memory while the small
  queue's segments were taken by other workers' writes and evictions: with 8 writers at 64
  segments of 1 MB, 4,000 to 12,000 of 240,000 SETs failed in v0.2.18 to v0.5.1, and 23 in v0.2.0.
  Such a SET is now stored in the main cache, waiting for the other workers' evictions there. On a
  loaded machine a few in 100,000 can still fail.
  Affects v0.2.0 to v0.5.1
- A RESP request the server refuses — the wrong number of arguments, an unknown command, or an
  argument that does not parse — discarded the commands pipelined after it in the same read: only
  the error was answered, the client got fewer replies than requests, and the bytes of the dropped
  commands could be misread as new requests on the next read. The error is now answered and the
  commands after it run, as Redis runs them, and the error is answered once even when the request
  is split across reads. A request whose framing is broken is answered with an error and the
  connection closes, as Redis does for a protocol error. So is one with more than 2^20 elements, or
  with a key or argument longer than `max_value_size`. A SET whose value is longer than
  `max_value_size` is still refused with the connection open, unless the framing of its options is
  broken. Before, the connection stayed open with the rest of the read discarded, so later bytes of
  the same request could run as commands. An empty array (`*0`) gets no reply, as in Redis; it was
  answered with an error. Affects v0.2.0 to v0.5.1
- With the segment backend, `policy = "s3fifo"` and several workers, a SET into the admission
  queue that stalled between choosing its segment and copying the item in could write into that
  segment after eviction had freed it and another worker had reused it: the stalled copy landed
  over items of the segment's new use, so a GET of one of those keys could answer the stalled
  key's bytes or a torn mix, and the eviction that later scanned them could misread where each
  item starts. The write now holds the segment, as a two-phase SET does, so eviction leaves a
  segment a SET is copying into unreused until the copy ends, and a SET whose segment was freed
  while it was choosing takes another. Affects v0.2.0 to v0.5.1
- With the segment backend and `policy = "s3fifo"`, a SET was refused with an out-of-memory error
  when eviction could free no segment of the admission queue, even though the item fit in the
  queue's current segment and needed none. Such a SET is now stored. Affects v0.2.0 to v0.5.1
- With the segment backend and several workers, evicting a segment could read an item that a SET
  on another worker was still copying into it. The eviction could then misread that item's length,
  and with it where every later item in the segment starts: an item it skipped or misread kept its
  hashtable entry, naming freed memory.
  Compaction, the `merge` policy and the disk tier's eviction and flush read segments the same way;
  a flush could write a half-copied item to disk. Each now waits for the copies in progress in the
  segment, which take no longer than copying the item; a large SET still being received is not
  waited for. Affects v0.2.0 to v0.5.1
- With the segment backend and several workers, removing a segment could corrupt the segment lists
  of two TTL ranges until restart. This happened when the segment was freed and reused for another
  TTL range while the removal was waiting. The range it had moved to kept a count one too high, and
  could keep a first segment it no longer held. Once no other range had two segments, SETs that
  needed space stored nothing. From v0.3.8 `crucible-server` still answered `+OK` or `STORED` to
  them and counted a SET error; earlier versions answered an error. All policies of the segment
  backend are affected; with `s3fifo` the damage is in the main cache, so items promoted to it are
  dropped instead. The local cache of `crucible-proxy` is affected too. Affects v0.2.13 to v0.5.1
- A RESP `SET` with `NX` or `XX` that the server first refused for lack of memory and then retried
  after an eviction lost its condition: `NX` replaced a key that existed and `XX` created one that
  did not, and either answered `+OK`. The retry now keeps the condition and answers null when it is
  not met. Affects v0.4.0 to v0.5.1, which retry a refused SET; the memcache `add` and `replace`
  commands are not retried and were not affected
- RESP `DEL` and memcache `delete` on the segment and slab backends no longer answer that a key
  was absent, and leave it, when another write moved the key's entry between the delete's lookup
  and its removal (an INCR, a CAS, a merge relink, or an EXPIRE); the delete looks the key up
  again. In v0.4.1 to v0.5.1 such a delete answered `:0` (`NOT_FOUND`) for a key that stayed
  readable
- RESP `DEL` and memcache `delete` on the heap backend no longer answer that a key was absent, and
  leave it, when another write moved the key's entry between the delete's lookup and its removal,
  the defect the entry above fixes for segment and slab. On the heap every SET of a stored key
  moves its entry, storing into a new slot, so concurrent SETs alone could make a delete of a key
  that was never absent answer `:0` (`NOT_FOUND`) while it stayed readable. The delete looks the
  key up again; a key holding a hash, list or set takes the same path. In every release from
  v0.2.0 to v0.5.1
- With the segment backend's disk tier (io_uring), when several threads wrote to it at once,
  segments were left in RAM, never written to disk, each holding a write buffer: when two writers
  found a bucket's write segment full, or the bucket empty, each appended a new segment, and the
  later append sealed the earlier one, nearly empty, without queueing its flush. Ordinary SETs get
  here, as RAM eviction demotes items to the disk tier from every worker. Such a segment kept its
  buffer until it was evicted or expired, and the disk tier evicts only when no segment is free, so
  the write buffers ran out and demotions to disk failed for want of one while most disk segments
  were free. A writer now uses the segment another appended in the meantime, and an append that
  seals an unexpired write segment queues its flush. Affects v0.4.0 to v0.5.1
- With the segment backend's disk tier (io_uring), a full segment could be left in RAM and never
  written to disk: its seal failed when another thread changed the segment's chain link at the
  same moment (the bucket's head being evicted, for one), and the write then sealed the segment, on
  appending a new one, without queueing its flush. Its items stayed served from the write buffer,
  never reached the disk, and kept a write buffer from the pool until the segment was evicted. The
  seal now retries while the segment is still live. Affects v0.4.0 to v0.5.1
- With the segment backend's disk tier, an `INCR`, `DECR`, `INCRBY` or `DECRBY`, or a memcache
  `incr` or `decr`, of a key whose item was on the disk tier could stop the worker that ran it: on
  the mmap tier for any such item, on the direct-I/O tier for one not yet written to disk. Such an
  item is now read where it is and the new value written to RAM, with the same compare-and-swap as
  for an item in RAM. An item already written to a direct-I/O or NVMe disk segment answers an
  error, as before. Affects v0.5.0 and v0.5.1
- A RESP `SET` with both `NX` and `XX` ran as a plain SET. It now answers `-ERR syntax error` and
  stores nothing, as Redis does. In every release from v0.2.0 to v0.5.1
- A RESP `SET` with a value under 64 KiB and an option the server does not accept, such as an
  unknown one, discarded the commands pipelined after it in the same read; only its error was
  answered. The error is now answered and the commands after it run, as for a larger value. Affects
  v0.2.0 to v0.5.1
- With the segment backend and several workers, a SET, ADD, REPLACE or CAS answered OK could be
  missing from the next read, as if never stored, when the cache evicted at the same moment.
  Such a key was not counted as evicted, and its entry stayed in the hashtable naming freed memory.
  A value large enough to be received straight into the cache was not affected.
  Affects v0.2.0 to v0.5.1
- The RESP `HELLO` reply gave the length of the server name `crucible-server` as 16 bytes, one
  more than it is, so a client that reads the reply as RESP misread every field after it. In
  every release up to v0.5.1
- With the segment backend and any policy but `s3fifo`, SETs could fail with out-of-memory on
  nearly every request once each segment in use held items of a different TTL range. From v0.5.0
  they recovered only when one of those segments expired, which a segment of items with no TTL
  never does; before v0.5.0 they did not recover. From v0.2.13, with 1 MiB segments, 3 TTL ranges
  were enough on an 8 MiB heap and 27 on 32 MiB. A SET that needs a new segment now evicts the
  oldest of them. A heap with more TTL ranges in use than segments for them still keeps few items.
  Affects v0.2.0 to v0.5.1
- With the slab and heap backends, INCR, DECR, INCRBY, DECRBY, APPEND and PREPEND of one key from
  several connections at once could lose updates: of two INCRs, one could be lost, and an INCR could
  put back a value computed before a SET that ran at the same moment, undoing the SET. With the heap
  backend, several memcache CAS commands holding the same token could all store. Affects v0.2.0 to
  v0.5.1
- With the segment backend, APPEND and PREPEND of one key from several connections at once could
  lose updates: each read the value and stored the result as two steps, so of two APPENDs that
  read the same value only one's bytes survived, and an APPEND could put back a value computed
  before a SET or INCR that ran in between, undoing it. They now publish with a compare-and-swap
  of the item read, retried when the entry changed, as INCR does since v0.5.0. As before, the new
  value takes the time left of the item read. An item on the disk tier can still be appended to
  on the mmap tier, and on the direct-I/O or NVMe tier until it is written to disk; one already
  written there answers an error, as before. Affects v0.2.0 to v0.5.1
- With the segment backend's disk tier, a memcache `gets` of a key whose item was on the mmap
  tier, or on the direct-I/O or NVMe tier but not yet written to disk, answered as for an absent
  key, and a `cas` of such a key answered `NOT_FOUND`. They now find the item, with a token that
  changes when its disk segment is reused. Affects v0.2.0 to v0.5.1
- `heap-cache` library: `hincrby` of one field from several threads at once could lose increments.
  `hset`, `hmset`, `hsetnx`, `hincrby`, `lpush`, `rpush` and `sadd` on a key that did not exist
  could each create the key, and all but one lose what they wrote. Of several `hsetnx` of one
  field, one that returned `false` could still replace the value. Affects v0.2.7 to v0.5.1
- `heap-cache` library: `hset`, `hmset`, `hsetnx`, `hincrby`, `lpush`, `rpush` and `sadd` on a key
  whose hash, list or set had expired wrote into the expired one, so what they stored could not be
  read back, and the old fields, elements or members kept their memory until the key was evicted.
  They now replace it with a new one, holding only what they wrote, with the TTL of the call.
  `lpushx` and `rpushx` on an expired list now store nothing and return 0. Affects v0.2.7 to v0.5.1
- `heap-cache` library: `bytes_used` could wrap below zero, and `estimated_memory_used` then
  overflow (a panic in a debug build). A hash of more than 8 fields, or a set of more than 16
  members, had its fields or members taken back at a larger size than they were counted at when
  they were removed, or when it was deleted or evicted. A write to a hash, list or set while it
  was being deleted or evicted could also stay counted after it was freed. Affects v0.2.7 to
  v0.5.1
- `heap-cache` library: a hash, list or set operation that ran while its key was deleted or evicted
  could read or change another key that had just been created. Affects v0.2.7 to v0.5.1
- `heap-cache` library: `hdel`, `lpop`, `rpop`, `lpop_count`, `rpop_count`, `ltrim`, `srem`, `spop`
  and `spop_count` that emptied a hash, list or set could delete a field, element or member another
  thread had just written to it: the write was acknowledged and then freed with the collection. A
  collection created again under the key in between could be removed instead. Affects v0.2.7 to
  v0.5.1. The server's RESP hash, list and set commands on the heap backend, which run this code,
  are unreleased
- `heap-cache` library: `ltrim` did not subtract the bytes of the elements it removed, so
  `bytes_used` kept counting them after the list was trimmed or deleted. Affects v0.2.7 to v0.5.1
- With the slab and heap backends, RESP APPEND to a key that did not exist, from several
  connections at once, could keep only some of the appended values. Affects v0.2.0 to v0.5.1
- With `backend = "slab"` and more than one worker, concurrent SETs could evict a whole slab of live
  items while free slabs remained, or be refused if `policy = "none"`. With 1 MiB slabs and 64-byte
  slots, one eviction lost up to 16,384 items. Affects v0.2.0 to v0.5.1
- With `backend = "slab"` and more than one worker, the cache could evict live items while it still
  had room for every item written. When the last free slab was being added to a slab class, every
  SET of that class that ran out of slots at the same moment evicted a slab of its own, although
  the new slab had room for all of them. With 1 MiB slabs, 64-byte slots and 8 writers storing
  160,000 items in 163,840 slots, 1 to 6 slabs (16,384 to 98,304 items) were evicted in 27 to 30 of
  30 runs; now none are. A SET now waits for a slab another SET is adding to its class. Once the
  cache is full, SETs that run out of slots together still each evict a slab, so up to one slab
  per worker is evicted before it is needed. Affects v0.2.0 to v0.5.1
- `slab-cache` library: `SlabCache::memory_used` grew by a slab each time an evicted slab was
  reused and never came down, so it could report many times `memory_limit`: a 1 MiB cache
  reported 41,943,040 bytes after 5,000 SETs of 7,000 bytes. It now counts the slabs that belong
  to a slab class, and is at most `memory_limit`. Affects v0.2.0 to v0.5.1
- With `backend = "slab"`, a write to a key whose slab was being evicted could leave the key with
  two items, and an old value then came back. While a slab is evicted its items cannot be read, so
  a SET, ADD or INCR took the key as absent and stored a second item, and a DELETE found nothing
  to delete. An eviction gives up on a slab when a reader or writer holds an item in it for longer
  than the eviction waits (20 µs since v0.5.0), and the old item was then readable again: after an
  INCR returned 1, a GET could answer the value before it, and an INCR could return a value that
  was neither the last one plus one nor 1. A write now waits until the eviction locks the slab or
  gives up on it, and then acts on the old item or finds the key absent. A GET does not wait: it
  answers that the key is absent while its slab is evicted. Affects v0.2.5 to v0.5.1
- `slab-cache` library: each `SlabCache::begin_slab_set` that added a slab to a class left one slot
  unused and kept a reference on the slab, so the slab could never be evicted, and once every slab
  had been added this way each call returned `OutOfMemory`: streaming 1,000 distinct 100,000-byte
  values into an 8 MiB heap of 1 MiB slabs failed 944 of them, the first at key 56. With one slot
  per slab, almost every call failed. `crucible-server` does not use this path — with
  `backend = "slab"` it receives each value into a buffer and stores it as an ordinary SET, which
  was not affected. Affects v0.2.0 to v0.5.1
- A RESP SET with a value of 64 KiB or more ignored its `EX`, `PX`, `NX` and `XX` options: it stored
  the value with the default TTL, replaced a key that `NX` should have kept, answered the options
  as a separate command with `-ERR Protocol error: expected Redis RESP protocol`, and discarded any
  commands that followed in the same read. A large SET now gets the options, TTL and reply that a
  smaller SET gets. A SET refused as too large also discards its options; from v0.2.13 it answered
  them as a separate command. With the segment backend, a large SET with options is received into a
  buffer of the value's size and costs one copy of the value more than one without options. Affects
  v0.2.0 to v0.5.1
- Proxy: `LPOP`, `RPOP` and `SPOP` with a count were sent without it, so they removed one element
  and answered it as a bulk string instead of an array of up to that many. Affects v0.4.0 to
  v0.5.1
- Proxy: `SRANDMEMBER key` without a count was sent with count 1, so it answered an array instead
  of a bulk string. Affects v0.4.0 to v0.5.1
- Proxy: `LPUSHX` and `RPUSHX` with several elements pushed only the first, and answered the list's
  length after that one. Affects v0.4.0 to v0.5.1
- Proxy: with several backend nodes, `MGET` sent every key to the node of the first key, so keys
  that other nodes hold were answered as missing. Each node is now sent an `MGET` of its own keys,
  and the replies are merged in the order the client gave the keys. An `MGET` one of whose nodes
  cannot be reached is answered `-ERR backend unavailable`, and the client's connection closed, as
  for any command whose node cannot be reached. Affects v0.4.0 to v0.5.1
- Proxy: `FLUSHALL` and `FLUSHDB` left the local cache as it was, so flushed keys were answered for
  up to `cache.ttl_ms` (5 minutes by default). They now empty it. Affects v0.4.0 to v0.5.1
- Proxy: `DEL`, `INCR`, `DECR`, `INCRBY`, `DECRBY` and `APPEND` removed the key from the local
  cache only before they were sent, so a GET on another connection whose reply arrived while the
  write was in flight cached the old value again, and it was answered for up to `cache.ttl_ms`. They
  now remove the key again after the reply, as SET does. Affects v0.4.0 to v0.5.1; v0.2.10 to v0.3.8 had
  this for `DEL`
- Proxy: the example configuration `crucible-proxy --print-config` prints set `cache.max_items`,
  which is not a configuration key and was ignored, and said `ttl_ms = 0` means no expiry, which
  the proxy refuses at startup since v0.5.0. Both are gone. Affects v0.2.10 to v0.5.1
- Proxy: a SET with `NX` was sent to the backend as `SET key value NX`, without its `EX`, `PX` or
  `XX`, so a key set with `NX EX n` or `NX PX n`, such as a lock, did not expire. A SET with both
  `EX` and `PX` was sent with `EX` only and answered `OK`. The proxy now sends every option the
  client gave, and answers with an error for a combination the backend rejects. Affects v0.4.0 to
  v0.5.1. v0.2.10 to v0.3.8 sent every SET without its options
- Proxy: a value read into the local cache was answered for `cache.ttl_ms` (5 minutes by default)
  after the GET that read it, even when the key had expired at the backend sooner, so a key set
  with `EX` or `PX` could be read after it expired. Affects v0.2.10 to v0.5.1
- Proxy: after a backend closed a client's connection to it while no command was in flight, as
  Redis's `timeout` or a restart does, every later command from that client to that node failed
  with `-ERR io error: invalid connection` until the client reconnected; in v0.4.0 and v0.4.1 the
  next command got no reply. The proxy now sends such a command over a new connection. A command
  whose connection closes after it was sent is still answered with an error and not sent again,
  since the backend may have applied it. Affects v0.4.0 to v0.5.1
- Proxy: when a client disconnected while its command was waiting on the backend, the proxy's
  connection to the backend stayed open until the backend closed it, counting against the worker's
  connection limit (16,000 by default). It is now closed. Affects v0.4.0 to v0.5.1
- With `policy = "s3fifo"`, SETs could fail with out-of-memory while a large SET was still being
  received, until that SET ended. A large SET that would leave the small queue too few segments to
  evict is now received into a buffer and stored when it completes, as on the slab and heap
  backends. Affects v0.5.0 and v0.5.1
- With `policy = "s3fifo"`, the small queue used up to 4 fewer segments than `small_queue_percent`
  gave it: with the default of 10% and 64 segments, 3 of 6. It now uses all of them. Affects v0.4.1,
  v0.5.0 and v0.5.1
- With more items than hashtable slots, most SETs and ADDs of new keys failed once the table had
  filled, on the segment, slab and heap backends. The server answered such a RESP SET with OK
  after retrying, and counted it in `cache_set_errors`. With the segment backend each refused
  write, and each retry, still used segment space, so the heap filled with them and segment
  eviction then discarded live items. With `hashtable_power = 16` (524,288 slots), the value
  `server/config/example.toml` had, and a 1 GiB heap, 524,288 of the first 6 million distinct keys
  with 100-byte values were stored. A write now evicts the least-read entry in its key's candidate
  buckets and frees that item. In the proxy, a response that its cache refused this way was not
  cached. Affects v0.4.1, v0.5.0 and v0.5.1
- With the segment backend, concurrent SETs that found their TTL bucket's current segment full each
  started a new segment, leaving the others partly empty, so the heap filled and eviction began
  sooner than the data written required. Four writers storing 1.3 MB into 512 KiB segments used 3
  to 14 segments (median 7) and now use 3 to 10 (median 5). The proxy's cache had this too. Affects
  v0.4.1, v0.5.0 and v0.5.1
- With the segment backend, a compaction or merge eviction that moved an item whose key was
  overwritten or deleted at the same moment left the moved copy counted as live, so
  its segment was not freed when it emptied, and in v0.5.0 and v0.5.1 `resident_items` stayed one
  too high for each such race. With `policy = "s3fifo"`, a demotion
  from the first layer in the same race left its copy live and unreadable. The proxy's cache had
  this too. Affects v0.4.1, v0.5.0 and v0.5.1
- An ADD that raced another write of the same key could leave its entry indexed while freeing the
  item the entry named, so a later read of the key could find a freed item. It happened when a
  read of the key raised its frequency at the same moment. If a concurrent SET had already
  displaced the ADD's entry, the item was freed twice. An ADD that reused an evicted
  key's slot now also answers that the key exists when a concurrent SET stored it. Affects v0.4.1,
  v0.5.0 and v0.5.1
- A SET that returned success while one ADD of the same absent key ran could leave no entry for the
  key, so the value it stored was not readable. Affects v0.5.0 and v0.5.1
- Writes of one key at the same moment could leave two entries for it, so a DELETE removed one and
  a read then found the other, older value. In v0.5.0 and v0.5.1 it took an ADD racing a SET,
  REPLACE, CAS or INCR; in v0.4.1 two SETs of an absent key were enough. Affects v0.4.1, v0.5.0 and
  v0.5.1
- A SET and an ADD of the same absent key that both succeeded could leave the ADD's value, so a
  read after both had returned did not find the SET's. Affects v0.5.0 and v0.5.1
- With the segment backend, an overwrite or DELETE that was delayed after removing an item's entry
  could, if the item's segment was evicted and refilled meanwhile, delete another key's item.
  Affects v0.4.1, v0.5.0 and v0.5.1
- Memcache binary: a SET of 64 KiB or more got no reply until the client sent more bytes, with every
  backend, when its last bytes arrived without the server parsing them (the io_uring receive path) or
  when it arrived alone in one read. Affects v0.4.1, v0.5.0 and v0.5.1
- Memcache binary: an ADD, REPLACE, APPEND or PREPEND of 64 KiB or more ran as a SET. An ADD of
  70,000 bytes overwrote an existing key. Affects v0.4.1, v0.5.0 and v0.5.1
- Memcache: an expiration time given as a Unix timestamp was read as a number of seconds from now,
  so the item did not expire when asked to. ASCII `add`, `replace` and `cas` had this, as did ASCII
  `set` and binary commands with a value under 64 KiB, and binary INCR and DECR that create a
  counter. Affects v0.4.1, v0.5.0 and v0.5.1
- On macOS, replies still queued when the server closed a connection, after `quit` for example,
  were lost. Affects v0.5.0 and v0.5.1
- Memcache binary: `max_value_size` was not applied to a value under 64 KiB, so with a limit of
  1,000 a SET of 5,000 bytes was stored. In v0.4.1 it was not applied to a value of 64 KiB or more
  either. Affects v0.4.1, v0.5.0 and v0.5.1
- With the slab backend and a `slab_size` over 16 MiB, a value of 16 MiB or more was stored with its
  length truncated to 24 bits and read back short: a SET of 16,777,221 bytes answered success and a
  GET returned 5 bytes. It is now refused as too long. Affects v0.4.1, v0.5.0 and v0.5.1
- With the segment backend, one write of an item larger than a segment (its header, key and value
  together) took every free segment and left each empty, and could evict items first. It then failed
  as if memory were full. It is now refused before anything is evicted or allocated. APPEND and
  PREPEND reach this with any config, by growing a value past a segment, and answered
  `-ERR cache error` or `SERVER_ERROR`. SET reaches it when `max_value_size` plus the item header and
  key exceeds `segment_size`, and answered `OK` or `STORED`; in v0.4.1 a SET of 64 KiB or more
  answered with an out-of-memory error. The proxy's cache reaches it with a response larger than
  `cache.segment_size`. Affects v0.4.1, v0.5.0 and v0.5.1
- `crucible-server --print-config` printed a one-line hint to stderr and no configuration. It now
  prints the example configuration to stdout. Affects v0.4.1, v0.5.0 and v0.5.1
- Started without a configuration path, `crucible-server` and `crucible-proxy` said to use
  `--config <path>`, a flag that neither has. The message now shows the path as an argument:
  `crucible-server <path>`. Affects v0.4.1, v0.5.0 and v0.5.1
- With the segment backend's direct-I/O or NVMe disk tier, an item could be lost soon after it was
  demoted to that tier. A demotion that chose a segment just as another one, of a larger item that
  did not fit, filled it, could still append after the segment's flush to disk was sized, so the
  item was not written to disk and was a miss once the flush completed: about 2 in 100,000 items,
  measured with 4 threads writing values of mixed sizes, and none with values of one size. And when
  a filled segment was evicted and reused by another TTL range before its flush began, the flush was
  made of the reused segment instead, and that segment's items written after it were lost too. A
  demotion now appends only to a segment that is not yet sealed, and a flush is made only of the
  segment that was sealed for it. Affects v0.4.0 to v0.5.1

### Known issues
- All backends: a DEL that races two SETs of an absent key can answer that it deleted the key and
  leave the value of the SET that had already returned. The second SET publishes an entry beside
  the first's, and the DEL removes only the one it finds first. Affects v0.2.0 to v0.5.1
- A client that half-closes its connection (`shutdown(SHUT_WR)`, as `nc -N` does at the end of its
  input) after its requests, and then reads until the end of the stream, gets few or none of its
  replies from `crucible-proxy`, `crucible-server` and `ping-server`: the I/O runtime closes the
  connection when the client's FIN arrives, before the server has sent the replies to the requests
  that came with it. This holds for one request as for a pipeline. A write sent this way is usually
  stored, though not answered; one late in a long pipeline can be lost too, for example after
  requests whose replies come to more than 256 KiB. A client that keeps its connection open until it
  has read its replies is not affected. Redis and memcached answer such a client, though Redis too
  can cut off a pipeline of large replies. ringline, the I/O runtime since v0.4.0, has a fix that is
  not in a release yet (as of 0.6.12). `crucible-server`: affects v0.2.0 to v0.5.1. In v0.3.0 to
  v0.3.8 a short exchange is answered in full, and a longer pipeline can lose the end of its replies
  (measured at v0.3.0, v0.3.5 and v0.3.8 with 10 GETs of 10,000 bytes). `crucible-proxy`: affects
  v0.2.0 to v0.5.1; before v0.4.0 only the replies it forwards from the backend are lost (measured
  at v0.2.18 and v0.3.8). `ping-server`: affected at v0.2.0, v0.4.0 and v0.5.1

## [0.5.1] - 2026-12-22

### Upgrading

- **`backend = "slab"` with `[cache.disk] enabled = true` no longer starts.** In v0.5.0 the slab
  backend wrote evicted items to disk, but GET, MGET, TYPE and memcache gets did not look there, so
  those items read as misses, and RESP APPEND replaced such a value with the appended bytes. Remove
  the `[cache.disk]` section, or use `backend = "segment"` with a `policy` it supports to keep the
  disk tier
- With `[cache.disk] io_backend = "mmap"`, a server does not start if another server that uses mmap
  has the file at `path` open, including one that is still shutting down. Give each server its own
  `path`. The check does not detect v0.5.0 and earlier, or a server that uses `directio`. On a
  filesystem without file locks the server logs a warning and starts
- From v0.4.1, read the 0.5.0 upgrade notes as well. Three of the problems they list no longer
  apply: the server refuses a slab disk tier, an mmap file does not have to be deleted before each
  start, and the `ringline_*` counters are back
- Not fixed: with `policy = "s3fifo"`, clients that start a SET of 64 KiB or more and do not finish
  it can make other SETs fail. Use `merge` if clients are not trusted

### Added
- `/metrics` has 11 ringline counters that v0.4.1 did not have, including
  `ringline_bytes_fallback_received`, `ringline_pool_send_eagain`, `ringline_pool_recv_parked` and
  `ringline_udp_send_errors`. The 11 that v0.4.1 had are also back; see Fixed

### Changed
- `[cache.disk] recover_on_startup` defaults to `false`. Recovery is not implemented; `true` logs a
  warning with `io_backend = "mmap"`
- Library: `FilePoolBuilder::create_new` is removed. An existing file is always overwritten

### Security
- With the segment backend, a DELETE that ran while another client's SET was in progress could abort
  the server. The proxy could also abort when its cache is enabled, which is the default: SET, DEL
  and the other commands that write a key delete it from the cache, and this could happen while the
  response to another client's GET was being stored. Affects v0.4.1 and v0.5.0

### Fixed
The first four entries also apply to the proxy's cache, which uses the segment backend. An item lost
there is read from the backend again.

- With the segment backend, a SET could return success for a key that no read then found. A DELETE
  that compacted the segment, or a `merge` eviction pass, ran between the SET writing its item and
  indexing it, and freed the item. Neither pass now moves a segment that a SET is still writing to
  or indexing. Eviction of a whole segment can still remove an item that was just stored. Affects
  v0.4.1 and v0.5.0
- With the segment backend, a DELETE or an overwrite could free a segment of live items, which no
  read then found. It emptied the oldest segment in a TTL bucket while an eviction or a compaction
  was removing that segment, and then freed the segment that took its place. This could happen
  without any DELETE. Affects v0.4.1 and v0.5.0
- With the segment backend, a DELETE that compacted two segments could make some or all of their
  keys unreadable, if another client's write, or a change to a neighbouring segment, happened at the
  same moment. Affects v0.4.1 and v0.5.0
- With the segment backend, items could still be read after their TTL. A DELETE that compacted two
  segments, or a `merge` eviction pass, could give the new segment a later expiry than its items
  had, if one of the old segments was freed and reused at that moment. Affects v0.4.1 and v0.5.0
- With `[cache.disk] io_backend = "mmap"`, the disk tier stored nothing after a restart, because a
  file that already existed at `path` was opened with no free space. The tier now starts empty and
  uses the whole file, so the file no longer has to be deleted before each start. Any existing file
  at `path` is overwritten; before, one with another segment size or count, or not made by crucible,
  was refused. Affects v0.4.1 and v0.5.0
- `/metrics` did not have the `ringline_*` counters that v0.4.1 had, such as
  `ringline_connections_accepted`, `ringline_bytes_received` and `ringline_pool_send_exhausted`.
  They are back under the same names and read 0 until the first event. On the mio backend,
  `ringline_bytes_received`, `ringline_bytes_sent` and `ringline_cqe_processed` stay at 0.
  `ringline_pool_send_exhausted`, which was always 0 in v0.4.1, now counts. Affects v0.5.0

## [0.5.0] - 2026-12-22

### Upgrading

These changes can stop a v0.4.1 configuration from starting:

- **More than one `[[listener]]` is a configuration error.** v0.4.1 opened only the first listener
  and ignored the rest, although its startup banner printed them all. Delete every `[[listener]]`
  after the first; the ports in use do not change. The `example.toml`, `heap.toml`, `slab.toml` and
  `disk-tier.toml` shipped with v0.4.1 each have two. To serve both Redis and memcache clients on
  separate ports, run two servers
- `[cache.disk] enabled = true` with `backend = "heap"` is a configuration error. v0.4.1 created
  the disk file and never wrote an item to it. Remove the section, or use `backend = "segment"`
- `[cache.disk] io_backend = "nvme"` without `nvme_device` and `nvme_nsid` is a configuration error
- The segment backend needs a heap of at least 3 segments, or 4 with `policy = "s3fifo"`
  (`heap_size` / `segment_size`). The S3-FIFO small queue is raised to 3 segments when
  `small_queue_percent` gives it fewer
- The segment backend refuses a RAM pool of 512 GiB or more. With `policy = "s3fifo"` the small
  queue and the main cache are separate pools. The limit is lower when `segment_size` is not a power
  of two
- With `io_backend = "directio"` or `"nvme"`, `segment_size` must be a multiple of 4096 bytes
- The server exits if it cannot bind the `[metrics]` address. v0.4.1 logged the error and ran
  without the endpoint
- The proxy checks its configuration at startup, which v0.4.1 did not. `backend.nodes` must not be
  empty, and `backend.pool_size` and `backend.connect_timeout_ms` must be above 0. With the cache
  enabled, `cache.heap_size`, `cache.segment_size`, `cache.hashtable_power` and `cache.ttl_ms` must
  be above 0 and the heap must hold at least 3 segments

These change what an unchanged configuration does:

- **The segment backend's default `policy` is `merge`, not `s3fifo`.** Set `policy = "s3fifo"` to
  keep the old policy. `small_queue_percent` has no effect with `merge`
- **`policy = "s3fifo"` promotes only items that were read.** In v0.4.1 every item leaving the
  small queue was sent to the main cache, read or not. This applies to the segment backend; the
  heap backend's S3-FIFO now also drops unread items first
- **`fifo`, `random` and `cte` on the segment backend each evict as named.** v0.4.1 ran the same
  rule for all three: pick a TTL bucket at random, weighted by its segment count, and evict its
  oldest segment. `policy = "randomfifo"` selects that rule. `fifo` now evicts the oldest segment,
  `random` any segment, and `cte` the segment closest to expiry. The proxy's `cache.eviction`
  values change the same way, including its default `random`, and the proxy has no `randomfifo`
  value
- **`policy = "merge"` with a disk tier runs merge.** v0.4.1 used the random-FIFO rule whenever a
  disk tier was enabled, including for the main cache of `policy = "s3fifo"`. Items merge prunes go
  to the disk tier
- `merge` considers 2 segments per pass instead of 4, and ranks items by frequency divided by size
  instead of frequency alone
- **`hugepage` and `numa_node` also apply to the hashtable** on the segment and slab backends. The
  table takes 64 bytes x 2^`hashtable_power`, 4 GiB at the default of 26. Reserve hugepages for
  `heap_size` plus the table; the server logs a warning and uses regular pages for what does not
  fit. `numa_node` includes the node detected from `cpu_affinity`
- Items in the segment backend's disk tier are aligned to 512 bytes instead of 8, so a tier of
  small items holds fewer of them
- Heap S3-FIFO evicts items from its small queue when the queue reaches `small_queue_percent` of
  the hashtable's slots (8 x 2^`hashtable_power`), even when memory is free. Raise
  `hashtable_power` if the cache should hold more unread items
- `max_value_size` (default 1 MB) applies to memcache-binary SETs of 64 KiB or more. Raise it if
  binary clients store larger values. A memcache ASCII SET over the limit closes the connection,
  where v0.4.1 answered `ERROR` and kept it open
- A SET under 64 KiB that the cache refuses because of the request, such as a key over 255 bytes,
  returns an error. v0.4.1 answered `OK` or `STORED`. A SET of 64 KiB or more that finds no space
  now answers `OK` or `STORED`, where v0.4.1 returned an error; `cache_set_errors` counts it
- With `policy = "s3fifo"`, a client that starts a SET of 64 KiB or more and does not finish it holds
  a segment of the small queue. One such client can make almost every SET fail when the small queue
  has fewer than 8 segments, and a few can do so in larger caches, until they finish or disconnect.
  `cache_set_errors` counts the failures. Use `merge` if clients are not trusted
- Do not enable a disk tier with `backend = "slab"`. The backend now writes evicted items to it,
  which v0.4.1 did not, but most commands do not find an item that is only on disk: GET answers a
  miss, and RESP APPEND replaces the value with the appended bytes
- With `io_backend = "mmap"`, the segment backend stores nothing on disk if the file at `path`
  existed at startup, as in v0.4.1, and ignores `recover_on_startup`. Delete the file before each
  start
- FLUSHALL, FLUSHDB and `flush_all` on the segment backend remove every key but leave the memory in
  use until eviction or expiry reclaims it
- The server exits with status 1 if its workers do not stop within `drain_timeout_secs`. v0.4.1
  exited with 0. A second SIGINT or SIGTERM no longer ends the drain early
- `/metrics` no longer has the `ringline_*` counters, such as `ringline_connections_accepted`,
  `ringline_bytes_received` and `ringline_pool_send_exhausted`. `ringline_connections_active`
  remains, and `connections_accepted` is unchanged

### Added
- `unix_socket` in `[[listener]]` listens on a Unix domain socket instead of `address`. It does not
  support TLS. See `server/config/unix-socket.toml`
- `[cache.maintenance]` starts a thread that expires and evicts segments ahead of writes, so fewer
  SETs evict inline. Off by default. `interval_us` (default 1000) sets the time between passes and
  `free_segments` (default 4) the number of segments to keep free. Segment backend only
- `[cache.disk] demotion_threshold` sets how many reads an item needs before eviction from RAM
  writes it to disk. The default, 0, writes every evicted item, as before. Segment backend only
- `hashtable_numa_node`, `layer0_numa_node` and `layer1_numa_node` in `[cache]` override
  `numa_node` for the hashtable, the RAM pool (the small queue with `s3fifo`), and the `s3fifo`
  main cache. Setting one that the backend or policy does not use is a configuration error
- `policy = "randomfifo"` for the segment backend
- Metrics: `disk_key_reads` counts disk reads made to check an entry's key, and the proxy's
  `proxy_cache_set_errors` counts responses it could not store in its cache
- Library: `KeyMemo` and `with_key_memo` in `cache-core`, for a caller that runs commands against
  an io_uring disk tier. An operation that meets an entry whose key is only on disk stops: reads
  answer absent and writes return `CacheError::KeyUnresolved`. The caller reads the key with
  `Cache::key_read`, records it with `KeyMemo::record`, and runs the command again. A write that
  was already stored is finished with `Cache::resolve_key`
- Library: `KeyVerifier::check`, returning `Verdict::{Match, Mismatch, Unknown}`, and
  `KeyVerifier::unresolved`. The default `check` calls `verify`, so existing verifiers need no
  change
- Library: `Cache::maintain`, `cache_core::clock::deadline`, `CacheError::is_client_error` and
  `is_corruption`, `EvictionStrategy::Clock`, `OverwriteReclaim`, and
  `SegCacheBuilder::{hashtable_seed, eviction_seed, main_eviction, overwrite_reclaim}`.
  `CacheInternalStats` reports disk hits, demoted bytes, expirations, eviction latency, and segment
  and item counts

### Changed
- Commands that meet a disk-only key on a `directio` or `nvme` tier read the key from disk before
  answering. v0.4.1 compared a 12-bit tag
- Startup and runtime diagnostics that went to stderr directly, such as the hugepage fallback and
  worker statistics, now go through the configured logging
- Library changes that need edits in code using the crates:
  - `EvictionStrategy::ExpireFirst` is removed. `EvictionStrategy::Random` and
    `EvictionPolicy::Random` in `segcache` now pick any segment; use `RandomFifo` for the old rule.
    `SegCacheBuilder::new` still defaults to `Random`
  - `Hashtable::insert` returns `Displaced<G>`, the entries it unlinked, instead of an `Option` of
    one. The caller retires each of them. Implementors write `insert_pinned` and
    `update_if_present_pinned`; `insert` and `update_if_present` are provided
  - `Cache::commit_segment_set` takes `&mut SegmentReservation`. After `KeyUnresolved`, commit the
    same reservation again or cancel it with `cancel_segment_set`
  - `ItemLocation::new`, `segment_id`, `offset` and `unpack` take a `LocationLayout`, and
    `ItemLocation::new` an incarnation
  - `BasicHeader` and `TtlHeader` decode from a pointer with `from_ptr`, `try_from_ptr` and
    `from_ptr_unchecked`, replacing the `from_bytes` functions
  - `Cache::flush` on `TieredCache`, `SlabCache` and `HeapCache` is safe with other operations
    running. `reset` returns the memory as well, and must not run alongside other operations
  - `TieredCacheBuilder::build` links each layer to the next, so items evicted from one layer are
    demoted without setting `next_layer`
  - `MergeConfig`, `LayerConfig`, `CacheInternalStats`, `DiskReadParams`, and the `DiskTierConfig`
    and `IoUringDiskTierConfig` of `segcache` have new fields
  - In the `server` crate, `ListenerConfig::address` is an `Option`

### Security
- With the segment backend, the default, a memcache-binary SET whose stated value length was within
  a few bytes of 4 GiB reserved at most 8 bytes of a segment and then wrote the received value past
  them. Appends now refuse an item larger than a segment. A listener accepts memcache binary
  whatever its configured `protocol`, so RESP listeners were affected. Affects v0.4.1
- An empty key aborted the server with the segment backend, from RESP SET, APPEND and INCR and from
  memcache-binary commands. It is refused with the new `CacheError::EmptyKey`. Affects v0.4.1
- A refused memcache-binary SET of 64 KiB or more aborted the server, because the error reply did
  not fit its buffer. Affects v0.4.1
- After refusing a memcache SET of 64 KiB or more, the server ran the rest of the value as
  commands. It now discards the value. A memcache ASCII storage command that does not parse, or a
  memcache ASCII or RESP value of 64 KiB or more that does not end where stated, now closes the
  connection. Affects v0.4.1
- `max_value_size` was not applied to a memcache-binary SET of 64 KiB or more, and the slab and
  heap backends allocated the stated length, up to 4 GiB. A larger value is now refused with the
  status "Value too large". Affects v0.4.1
- With the segment backend, a segment receiving a SET of 64 KiB or more could be evicted and reused
  before the value arrived. The value was then written over other keys' items, so a client that
  delayed sending it could destroy or change them. Affects v0.4.1
- With the slab backend, slabs with more than 65,536 slots gave one slot to two keys. The default
  8 MB slab has that many slots in its smallest size classes. Affects v0.4.1
- With the slab backend, a deleted or overwritten item's slot could be reused while its value was
  still being sent. Affects v0.4.1
- With the slab backend, the server aborted once a size class had allocated 65,536 slabs, counting
  evicted ones. That is about 512 GiB written to one size class at the default slab size. Affects
  v0.4.1
- With the heap backend, `policy = "s3fifo"` and more than one worker, concurrent SETs could corrupt
  the eviction queues and abort or hang the server. Affects v0.4.1
- With the heap backend, two threads deleting or evicting the same item could free another item
  stored in its place. Affects v0.4.1
- The proxy leaked memory on every SET with `EX` or `PX`, so a client could exhaust it. Affects
  v0.4.1
- With `[cache.disk] io_backend = "directio"` or `"nvme"`, a GET could return another key's value
  when their hashtable tags matched, and a write buffer could be reused while a reply was still being
  sent from it. Affects v0.4.1
- With `[cache.disk] io_backend = "directio"` or `"nvme"`, a GET for an item on disk that did not
  start on a 4096-byte boundary read 8192 bytes into a 4096-byte buffer. Affects v0.4.1
- Update `rustls` to 0.23.47 (RUSTSEC-2026-0285, RUSTSEC-2026-0346, RUSTSEC-2026-0348,
  RUSTSEC-2026-0349), `rustls-webpki` to 0.103.17 (RUSTSEC-2026-0049, RUSTSEC-2026-0098,
  RUSTSEC-2026-0099, RUSTSEC-2026-0104, RUSTSEC-2026-0382), `serde_json` to 1.0.157
  (RUSTSEC-2026-0649, RUSTSEC-2026-0650, RUSTSEC-2026-0659), `webpki-roots` to 1.0.12
  (RUSTSEC-2026-0381), `crossbeam-epoch` to 0.9.20 (RUSTSEC-2026-0204) and `memmap2` to 0.9.11
  (RUSTSEC-2026-0186). v0.4.1 was built with affected versions

### Fixed

All of these bugs are in v0.4.1.

Segment backend:
- With `policy = "s3fifo"`, the v0.4.1 default, and no disk tier, the main cache was not evicted
  once full. Items promoted after that were dropped instead of kept
- CAS, INCR and DECR could lose an update when two clients changed the same key at once
- Overwriting a key could leave its old entry in the hashtable, and a later DELETE then brought the
  old value back. Two concurrent SETs of an absent key could do the same
- A concurrent GET could make a DELETE, REPLACE or eviction of the same key miss it, and a GET
  could miss a key that was being moved or overwritten. This and the previous entry also affected
  the slab and heap backends, which use the same hashtable
- ADD was refused, and REPLACE and CAS succeeded, on a key that had expired
- With `allow_flush = true`, FLUSHALL could make later writes fail, and could corrupt replies being
  sent at the time
- Items whose TTL fell exactly on a TTL bucket boundary could be served up to a second late. TTLs
  of 2^31 seconds or more were shortened to the smallest bucket
- An item written to a bucket whose newest segment had expired could not be read, and a bucket's
  only segment was never reclaimed after it expired
- Merge eviction made the items it kept unreadable while it moved them, and could bring back a key
  that was overwritten and then deleted during the move
- Eviction waited for clients still being sent an item from the segment it had chosen

Disk tier:
- With `io_backend = "directio"` or `"nvme"`, values longer than the first read were answered as
  misses
- With the same backends, a failed or short flush write lost the segment's items, and writes to a
  TTL bucket failed after the tier first evicted
- With the same backends, RESP APPEND on a key stored only on disk replaced the value with the
  appended bytes, and INCR and DECR treated the key as absent. They now return an error

Slab backend:
- SETs could fail when the slab that `lra` or `lrc` chose was still being read
- A `segment_size` too large for the slab layout panicked at startup. It is now a configuration
  error

Heap backend:
- S3-FIFO dropped the oldest entry from tracking when its small queue was full, and that item could
  then never be evicted
- S3-FIFO queue sizes wrapped at `hashtable_power` 28 and above
- The cache could hold a third of `heap_size`, because the whole process's memory was counted as
  fragmentation. With the `jemalloc` feature the ratio is now jemalloc's resident bytes divided by
  its allocated bytes; without it, a fixed ratio is used
- A SET that needed more than 100 evictions failed after evicting 100 items. It now evicts what it
  needs, and a value larger than the cache is refused before anything is evicted
- ADD was refused, REPLACE succeeded, and DELETE reported success on a key that had expired
- FLUSHALL did not free hashes, lists and sets

Server and proxy:
- Commands that followed a memcache-binary SET of 64 KiB or more in the same read were not answered
  until the client sent more bytes
- `cache_sets` and `cache_set_errors` did not count SETs of 64 KiB or more
- A connection could stall while sending a response of several megabytes
- Disk read errors, memcache-binary parse errors and failed cache writes were not logged

### Removed
- Heap backend: `DiskTierConfig` and `HeapCacheBuilder::{disk_tier, ram_pool_id, disk_pool_id}`
  from `heap-cache`. The disk tier they configured never stored an item
- `S3FifoPolicy` is no longer exported from `heap-cache`
- The `signal` module of the `server` crate

## [0.4.1] - 2026-02-25

### Fixed
- **Merge eviction rewritten to SSD GC style** (cache-core): The previous implementation used
  in-place pruning (`segment.prune()`) which marked items as deleted but never freed segments,
  causing `ensure_space` to loop until OutOfMemory. The new implementation reserves a spare
  segment, copies high-frequency items into it via `cas_location` (preserving frequency),
  atomically replaces the source segments in the chain, and frees them — correctly reclaiming
  memory. Adds `TtlBucket::replace_head_segments()` for atomically swapping N contiguous head
  segments with a spare

## [0.4.0] - 2026-02-24

### Added
- **SET retry on eviction failure**: Async server handler retries SET commands that fail due to
  eviction pressure, with configurable timeout (`set_retry_timeout_us`). Prevents spurious
  failures under sustained write load
- **Async server as default**: `crucible-server` now uses the async ringline handler (io_uring
  with async task-per-connection) as the sole runtime

### Changed
- **Migrated to [ringline](https://github.com/ringline-rs/ringline)**: Replaced the local `krio`
  I/O framework with the published `ringline` crate. All handlers (server, proxy, benchmark) now
  implement `AsyncEventHandler` with the async task-per-connection model
- **Migrated to published protocol crates**: `resp-proto`, `memcache-proto`, `http2-proto`,
  `grpc-proto`, and `ketama` are now published crates on crates.io instead of in-tree
- **Proxy migrated to ringline-redis**: Proxy backend uses `ringline-redis::Client` instead of
  custom client module
- **Benchmark extracted to [cachecannon](https://github.com/cachecannon/cachecannon)**: The
  in-tree benchmark tool has been moved to a separate repository. CI smoketests and docs updated
  to reference cachecannon

### Fixed
- **Memcache binary unknown command hang**: Unsupported binary commands (Append, Prepend, Touch,
  Gat) now return an error response instead of silently returning nothing, which caused clients
  to hang indefinitely
- **Disk tier flush and read lifecycle**: Wired up io_uring disk flush worker and fixed read
  error paths to properly release segment ref_counts and staging buffers
- **Disk demotion under reader pressure**: Items can now be demoted to disk even when the source
  segment has active readers
- Clippy and rustdoc warnings across workspace

### Removed
- Local `krio` I/O framework (replaced by `ringline`)
- In-tree `client-*` Tokio-based client crates (not krio-native)
- In-tree `benchmark` crate (moved to cachecannon)
- Unused `ArcCache` wrapper, dead `workers` module, unused `slab` dependency
- Dead `stats` and `worker_id` fields from `AsyncServerHandler`

## [0.3.8] - 2026-02-19

### Fixed
- **Silent drop on cache full**: SET commands now return success instead of `-ERR cache full`
  when the cache is full and eviction fails. A cache is best-effort storage — silently dropping
  the item matches Redis behavior with eviction enabled and fixes compatibility with clients
  like valkey-benchmark. The `SET_ERRORS` metric is still incremented for observability. Applies
  to all three protocol handlers: RESP, Memcache ASCII, and Memcache binary.

## [0.3.7] - 2026-02-19

### Fixed
- **S3-FIFO promotion path**: `evict_from_layer()` now uses each layer's configured `next_layer`
  for demotion instead of always targeting the disk layer. Layer 0 correctly demotes to Layer 1
  (main queue), Layer 1 demotes to disk, fixing empty main queue segments.
- **Cascading eviction**: `ensure_space()` ensures downstream layers have free segments before
  demoting (bottom-up: disk → Layer 1 → Layer 0), preventing demotion failures from full targets.
- **Disk segment eviction**: Disk layer segments can now be evicted and recycled when full,
  preventing `OutOfMemory` after all disk segments are allocated.
- **Write buffer leaks**: `process_evicted_segment()` and `release_read()` now properly return
  write buffers to the pool when evicting unflushed segments or releasing condemned segments.
- **Write buffer pool ownership**: `AlignedBufferPool` moved into `IoUringDiskLayer` struct so
  all code paths (eviction, condemned cleanup, flush completion) can return buffers. Previously
  broke `--all-features` builds.

### Changed
- `IoUringDiskLayer::write_item()` now works via the `Layer` trait (was returning `Unsupported`)
- `IoUringDiskLayer::complete_flush()` no longer takes a `buffer_pool` parameter
- `IoUringDiskLayer::write_item_with_buffers()` no longer takes a `buffer_pool` parameter

### Added
- `write_buffer_count` config for `IoUringDiskLayerBuilder` and `IoUringDiskTierConfig`
  (default: 16). Controls RAM usage for disk write staging buffers. Under pressure, demotion
  degrades gracefully to discard.

## [0.3.6] - 2026-02-18

### Added
- **io_uring disk tier** for segcache: Direct I/O and NVMe io_uring passthrough backends for
  segment demotion/promotion, with block-aligned reads, lock-free disk segment pool, and
  configurable promotion threshold
- **krio async disk I/O API**: `open_direct_io_file()`, `direct_io_read()`, `open_nvme_device()`,
  `nvme_read()` free functions with `DiskIoFuture` for awaitable io_uring disk operations
- Async server integration tests (7 tests mirroring callback server test suite)
- Disk tier integration tests for both callback and async servers with DirectIo backend
- CI smoketest configs for async server and DirectIo disk tier

### Fixed
- Async server binary (`crucible-server-async`) now correctly uses `IoUringDiskTierConfig` for
  DirectIo/NVMe backends instead of mmap-based `DiskTierConfig`
- Async server disk I/O initialization moved from `on_accept()` (outside executor context) to
  `handle_connection()` (inside executor context) to prevent "called outside executor" panic
- `BasicHeader::from_bytes_unchecked()` calls replaced with `from_bytes()` for `--all-features`
  compatibility (the unchecked variant is `#[cfg(not(feature = "validation"))]`)
- `IoUringPool` unit tests gated with `#[cfg(not(feature = "loom"))]` to prevent loom scheduler
  panics from crossbeam-deque atomics outside `loom::model`
- Broken rustdoc link to `IoUringDiskLayer` in `server::disk_io`
- Clippy warnings: manual `abs_diff` pattern, unused `spare_queue` field

## [0.3.5] - 2026-02-17

### Added
- **krio 0.1**: Renamed I/O framework from `kompio` to `krio`, establishing standalone identity
  - Clean public API surface: internal modules now `pub(crate)` — only user-facing types re-exported
  - Async runtime with `AsyncEventHandler`: `spawn`, `sleep`, `timeout`, `select` combinators,
    awaitable sends, resilient timers, UDP foundation, and join combinators
  - Integration test suite (echo server: callback + async, multiple connections, large messages,
    connection lifecycle, graceful shutdown)
  - Free `connect()` and `on_start()` in async API
- **krio-redis**: Native RESP client crate with TLS, AUTH, ketama-sharded client, and Redis
  Cluster support (renamed from `krio-client`)
- **krio-memcache**: Native memcache client with full ASCII protocol support
- **krio-quic**: QUIC transport layer
- **http3**: HTTP/3 framing crate with Huffman encoding/decoding and QPACK support
- **crucible-http-client**: Async HTTP/2 client with TLS support
- **crucible-grpc-client**: Async gRPC client with e2e integration tests
- **crucible-momento-client**: Async Momento cache client with e2e integration tests
- **crucible-memcache-client**: Async Memcache client with e2e integration tests
- Async server handler for A/B benchmarking against callback handler
- Async proxy with ketama consistent hashing
- Benchmark Redis Cluster support with ketama key routing
- TLS support in `crucible-server`
- Zero-copy RESP parsing with `Bytes`-backed `Value` type
- Huffman encoding in QPACK encoder for smaller header blocks
- Redis Cluster protocol support in `protocol-resp`

### Changed
- `KompioBuilder` renamed to `KrioBuilder`
- `kompio` crate renamed to `krio`
- `krio-client` renamed to `krio-redis`
- `crucible-resp-client` (client-resp) rewritten as pure Tokio async Redis client
- krio-redis uses `Bytes` returns and `AsRef<[u8]>` params
- Scatter-gather SET sends in krio-redis to eliminate extra value copy

### Fixed
- Rate limiter token waste when no session has pipeline capacity
- `WithDataFuture` retries incomplete parses instead of signaling EOF
- Hybrid zero-copy sends for async server slab exhaustion
- Clippy warnings across workspace

## [0.3.4] - 2026-02-14

### Added
- Benchmark `backfill_on_miss` mode: on GET miss, automatically issue a SET for the same key
  to simulate cache-aside (read-through) workloads. Backfill SETs count against rate limit and
  pipeline depth, use zero-copy sends, and are tracked with dedicated metrics
  (`backfill_set_count`, `backfill_set_latency`)
- Configurable S3-FIFO small queue percent (`small_queue_percent` in `[cache]` config, default
  10, valid 1-50) for tuning the admission filter size in both segment and heap backends
- Per-connection send queue in krio: handlers call `send()`/`send_parts()` freely and krio
  queues excess sends internally, submitting the next one immediately in the CQE completion
  handler to eliminate throughput gaps at deep pipeline depths

### Fixed
- TCP stream interleaving with large pipelined responses: serialized sends to at most one
  in-flight SQE per connection, preventing kernel interleaving of concurrent SendMsgZc
  operations that corrupted RESP framing
- IO_LINK send chains removed: partial sends caused io_uring to execute linked SQEs
  immediately, interleaving unsent data with the next batch and corrupting the protocol stream
- Benchmark pipeline starvation: requests now driven from `on_send_complete` in addition to
  `on_tick`, keeping the pipeline filled without waiting for the next tick cycle
- Duplicate benchmark connections from `try_reconnect` during initial connect phase: sessions
  now marked with `reconnect_attempted` after creation to prevent double-connect
- Prefill metrics, connection gauge, and per-session prefill timeout accuracy
- Unnecessary i32 casts in krio chain tests

## [0.3.3] - 2026-02-13

### Fixed
- Pipelined large-value response stall (krio): when `process_from` hit write backpressure
  (pending > 256KB), remaining commands sat in the recv accumulator with no mechanism to resume.
  Added `replay_accumulated()` to re-invoke `on_data` after send completions drain write capacity
- Streaming recv CRLF livelock (server): when a large SET value's trailing `\r\n` was split across
  recv buffers, `continue_streaming_recv()` returned true without consuming data, causing an
  infinite processing loop. Fixed for RESP, memcache ASCII, and memcache binary protocols

## [0.3.2] - 2026-02-12

### Added
- Benchmark prefill timeout detection and diagnostics: configurable timeout (default 300s),
  periodic progress reporting, stall detection, and root-cause diagnostics
- Zero-copy benchmark SET sends via `send_parts()` + `ValuePoolGuard`: shared 1GB random value
  pool with scatter-gather sends eliminates the 16KB send slot size limit that caused deadlocks
  when `value_size >= 16384`

### Changed
- Updated I/O documentation in CLAUDE.md for factual accuracy (zero-copy data paths, EventHandler
  trait signatures, platform requirements)

### Fixed
- HTTP/2 DATA frames now clamped to negotiated `max_frame_size` per RFC 9113 Section 4.2
- Benchmark SET deadlock when `value_size >= 16384` (send pool slot overflow)
- Rustfmt formatting in benchmark crate

## [0.3.1] - 2026-02-12

### Changed
- Benchmark diagnostic and startup logging lowered from info to debug/trace

### Fixed
- Segment leak race in non-blocking eviction (cache-core): last reader could drop between
  ref_count check and CAS to AwaitingRelease, leaving segment stuck forever. Re-check
  ref_count after CAS and call `release_condemned()` if zero
- Event loop stall in client-only mode (krio): tick timeout now armed to prevent indefinite
  wait when no I/O completions arrive
- Default max_connections lowered to fit typical RLIMIT_NOFILE on Linux
- Server force-exits after drain timeout instead of hanging on shutdown
- Heap cache generation overflow panic: slot generation counters used 12-bit mask but
  TypedLocation only encodes 9 bits, causing panic after 512+ slot reuses
- ConnectionTable double-release during shutdown: duplicate Close CQEs could push the same
  index onto the free list twice, causing active_count() underflow

## [0.3.0] - 2026-02-11

### Added
- New `krio` I/O framework replacing `io-driver`: push-based io_uring event loop with
  `EventHandler` trait callbacks, scatter-gather `send_parts()` API, `InFlightSendSlab` for
  zero-copy SendMsgZc sends, and bundled acceptor/worker thread management
- Scatter-gather send for large value responses: header + value + trailer sent as a single
  atomic `SendMsgZc` operation instead of one 16KB chunk per event loop iteration, eliminating
  ~1.3ms of added latency for 4MB responses
- `RegionId::UNREGISTERED` sentinel for heap-backed zero-copy guards that skip io_uring
  fixed buffer validation
- `cache-bench`: standalone cache benchmarking tool for direct cache library performance testing

### Changed
- Server, benchmark, and proxy migrated from `io-driver` to `krio` EventHandler trait
- Transport types (`TlsTransport`, `PlainTransport`) moved from `io-driver` to `http2` crate
- CI test matrix reduced to Linux-only (macOS removed; krio requires io_uring / Linux 6.0+)

### Fixed
- Non-blocking segment eviction under reader pressure in cache-core
- All clippy -D warnings across workspace (collapsible_if, redundant_closure, implicit borrow
  patterns, io_other_error, etc.)
- Rustdoc invalid HTML tag warnings

### Removed
- `io-driver` crate (replaced by `krio`)

## [0.2.18] - 2026-02-09

### Changed
- io_uring ring setup now uses COOP_TASKRUN and SINGLE_ISSUER flags for reduced context
  switches and kernel-side lock-free optimizations
- io_uring send path uses hybrid direct write: tries write() on the raw fd first, falls back
  to SQE-based send only when the socket buffer is full or sends are in flight
- io_uring smart poll loop re-waits when only SendReady completions arrive, reducing
  unnecessary event loop wakeups for the benchmark client

### Fixed
- io_uring high latency variance under sustained load caused by DEFER_TASKRUN batching CQEs
- Clippy 1.93 collapsible-if warning in io_uring poll loop

## [0.2.17] - 2026-02-08

### Added
- GET TTFB (time-to-first-byte) metric in benchmark: stamps when first response bytes arrive,
  enabling apples-to-apples comparison with tools like valkey-benchmark. Displayed in all
  output formats (clean, verbose, JSON)

### Changed
- Benchmark io_uring recv buffers increased from 16KB to 256KB, reducing CQE overhead 16x
  for large value responses (e.g., 4MB GET: ~256 CQEs → ~16 CQEs)

### Fixed
- Benchmark tail latency inflation from sequential completion processing: all connections
  in a poll batch now share a single receive timestamp instead of per-connection timestamps
  that were delayed by earlier connections' read processing

## [0.2.16] - 2026-02-08

### Changed
- Re-enabled io_uring as default I/O engine (was temporarily disabled in 0.2.15)
- io_uring poll() now drains partial send continuations in a tight loop, matching mio's
  write loop behavior and eliminating per-partial-send event loop round-trips

### Fixed
- Benchmark client latency measurement inflated by pipelining: now measures from when bytes
  are sent to kernel (`sent_at`) instead of when request is encoded into buffer (`queued_at`)
- Clippy warnings in large value I/O tests

## [0.2.15] - 2026-02-08

### Added
- Vectored I/O for server send path
- Zero-copy GET support for memcache ASCII and binary protocols

### Changed
- Default I/O engine changed from io_uring to mio
- io_uring sends switched from zero-copy (SendZc) to regular sends for better throughput
- io_uring continuation SQEs submitted inline during poll for lower latency
- io_uring send slot lifecycle decoupled from SendZc NOTIF events
- io_uring send SQEs flushed immediately after completion processing
- Removed inline SQE submit at end of io_uring poll()
- Refactored zero-copy GET integration into `process_from` with simplified server loop
- Updated dependencies

### Fixed
- io_uring vectored send (SendMsgZc) partial send handling
- io_uring VectoredSend dangling pointer and missing SendReady on NOTIF
- io_uring multishot recv accumulation leak
- io_uring spurious SendReady on partial send CQEs
- io_uring generation validation for send CQEs and handle_send_regular

## [0.2.14] - 2026-02-06

### Added
- Zero-copy send queue for large GET responses: values >= 1KB are sent directly from cache
  segment memory without copying into the write buffer, reducing memory bandwidth for large values
- Export `cache_core::sync` module for downstream crate compatibility with loom feature

### Fixed
- Collapse nested if statements in io-driver for clippy 1.93 compatibility

## [0.2.13] - 2026-02-05

### Fixed
- Remove blocking retry loops (thread::sleep up to 51.2ms) from SET command handlers in all
  protocols (RESP, Memcache ASCII, Memcache Binary) — fail fast on capacity errors instead of
  stalling the worker thread

### Changed
- Extract repeated error response byte literals into module-level constants in command execution

## [0.2.12] - 2026-02-05

### Added
- Prefill mode for cache warmup in benchmark tool
- Segment compaction on item deletion with spare segment pool
- Two-queue spare segment pool for compaction operations

### Changed
- Increased max value size to 4 GiB and segment size to 128 MiB
- Adaptive threshold for merge eviction policy
- Removed manual recv_mode and zero_copy config options from io-driver

### Security
- Update `bytes` to 1.11.1 to fix integer overflow in `BytesMut::reserve` (CVE-2026-25541)

### Fixed
- Memory pool now reserves segments for writes (prevents OutOfMemory with small heaps)
- Memory pool `free_count()` now correctly excludes spare queue from eviction decisions
- Server banner now shows configured I/O engine
- Benchmark excludes prefill/warmup from bandwidth metrics
- Benchmark division by zero in output formatters
- Large value responses in server
- Drain oversized SET values to prevent protocol desync

## [0.2.11] - 2026-02-02

### Fixed
- Heap cache index out of bounds panic under high concurrency (free list link validation)
- Protocol desync with io_uring singleshot mode (connection generation validation)
- Benchmark buffer too small panic with large values (dynamic buffer growth)

## [0.2.10] - 2026-02-02

### Added
- `get_or_insert` and `get_or_insert_with` methods on ArcCache for atomic insertion semantics
- New `crucible-proxy` crate: Redis-compatible caching proxy with local SegCache layer
  - Thread-per-core architecture with io_uring support
  - Connection pooling with least-loaded backend selection
  - Configurable eviction policies (random, fifo, cte, merge, s3fifo)
  - Automatic cache invalidation on write commands (SET, DEL)

### Changed
- io_uring driver removes redundant `submit()` call before `submit_and_wait()` (reduces syscalls)
- Proxy uses sharded counters to eliminate metric contention at high throughput

### Fixed
- Benchmark parquet recorder now skips snapshots during warmup phase to avoid empty leading data

## [0.2.9] - 2026-01-31

### Changed
- Viewer overview dashboard now shows key metrics in a single flat section (throughput, hit rate, latency, error rate, bandwidth)
- Bandwidth metrics now display in Mbps instead of MB/s
- Latency dashboard shows all operation types in one group
- PromQL queries use 10s windows for better responsiveness with short benchmark runs

### Fixed
- Viewer now correctly shows parquet source metadata (was showing "unknown")
- Time axes now synchronized across all charts using global min/max time range
- Histogram heatmaps now respect global time range

## [0.2.8] - 2026-01-31

### Fixed
- Momento protosocket now correctly handles cache misses (NotFound error treated as miss, not error)
- Rustdoc warnings for unescaped brackets in RESP command doc comments

## [0.2.7] - 2026-01-31

### Added
- Momento private endpoints support for VPC connectivity
- Heap cache backend now supports Redis-compatible data structures (hashes, lists, sets)
- Configurable toggle for heap cache data structures

### Changed
- Viewer now uses metriken-query crate for TSDB and PromQL support

### Fixed
- Momento protosocket port and endpoint prefix configuration
- Various clippy warnings for Rust 1.92

## [0.2.6] - 2026-01-30

### Fixed
- Benchmark saturation search now detects system saturation when achieved throughput falls below target rate (adds `min_throughput_ratio` parameter, default 90%)

## [0.2.5] - 2026-01-29

### Fixed
- Slab verifier segfault when accessing evicted slabs during concurrent operations
- Slab `slab_count` now accurately reflects live slabs (decremented on eviction)

## [0.2.4] - 2026-01-29

### Added
- Benchmark saturation search mode for automatic SLO-compliant throughput discovery
- Heap cache backend now supports jemalloc allocator
- Random eviction policy for heap cache backend
- Comprehensive smoketests for all backend/policy combinations

### Changed
- Slab cache uses atomic counter instead of RwLock for slab_count (performance improvement)

## [0.2.3] - 2026-01-29

### Fixed
- Slab eviction (LRC, LRA, Random) segfault when evicting slabs with uninitialized slots
- Slab random eviction failing due to including evicted/zombie slabs in selection

## [0.2.2] - 2026-01-28

### Fixed
- Release workflow now correctly uses repository variables for AWS_REGION
- Tag-release workflow uses PAT to trigger release workflow

## [0.2.1] - 2026-01-28

### Fixed
- Release workflow now correctly reads secrets for S3 and CloudFront configuration

## [0.2.0] - 2026-01-28

First public release.

### Added
- Cache server with RESP (Redis) and Memcache protocol support
- Multiple storage backends: segment (default), slab, heap
- Multiple eviction policies: S3-FIFO, FIFO, LRU variants, random, CTE, merge
- RAM to disk tiering for segment and slab backends
- Custom io-driver with io_uring support (Linux 6.0+) and mio fallback
- Thread-per-core architecture with CPU pinning
- Lock-free multi-choice hashtable with ghost entries
- Zero-copy I/O paths where possible
- Hugepage support (2MB/1GB)
- NUMA-aware memory allocation
- Prometheus metrics endpoint
- Benchmark tool with web dashboard viewer
- Parquet output for benchmark results
- Rezolus telemetry correlation in viewer
