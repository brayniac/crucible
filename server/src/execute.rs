//! Command execution - bridges protocol commands to cache operations.

use bytes::BytesMut;
use cache_core::{Cache, HashCache, ListCache, SetCache};
use heap_cache::{HeapCache, ValueType};
use memcache_proto::Command as MemcacheCommand;
use memcache_proto::binary::{BinaryCommand, BinaryResponse, Opcode};
use resp_proto::Command as RespCommand;
use std::any::Any;
use std::time::Duration;

use crate::metrics::{DELETES, FLUSHES, GETS, HITS, MISSES, SET_ERRORS, SETS};

/// Saved SET parameters for eviction retry in the async handler.
///
/// When the cache is full and `cache.set()` fails with `OutOfMemory`, the async
/// handler can sleep and retry instead of silently dropping the item. This struct
/// holds the SET parameters so the retry can be attempted after a short delay.
pub struct PendingSetRetry {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub ttl: Option<Duration>,
    /// Opaque value for memcache binary response (0 for other protocols).
    pub opaque: u32,
    /// Whether the memcache binary command was quiet (no response needed).
    pub quiet: bool,
    /// The condition a RESP SET with `NX` or `XX` put on the store.
    pub condition: SetCondition,
}

/// What a SET requires of the key's current state.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SetCondition {
    /// Store whether or not the key exists.
    #[default]
    None,
    /// `NX`: store only if the key is absent.
    IfAbsent,
    /// `XX`: store only if the key is present.
    IfPresent,
}

// RESP error responses
const RESP_ERR_CACHE: &[u8] = b"-ERR cache error\r\n";
pub(crate) const RESP_ERR_WRONGTYPE: &[u8] =
    b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
pub(crate) const RESP_ERR_NOT_INTEGER: &[u8] = b"-ERR value is not an integer or out of range\r\n";
const RESP_ERR_OVERFLOW: &[u8] = b"-ERR increment or decrement would overflow\r\n";

// Memcache error responses
const MC_SERVER_ERROR: &[u8] = b"SERVER_ERROR\r\n";
const MC_SERVER_ERROR_OOM: &[u8] = b"SERVER_ERROR out of memory\r\n";

/// Write the RESP reply for a failed cache operation: the error's text for a
/// client error, such as an item larger than a segment, and
/// `-ERR cache error` for any other error.
pub(crate) fn write_resp_cache_error(write_buf: &mut BytesMut, e: &cache_core::CacheError) {
    if matches!(e, cache_core::CacheError::WrongType) {
        write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
    } else if e.is_client_error() {
        write_buf.extend_from_slice(b"-ERR ");
        write_buf.extend_from_slice(e.to_string().as_bytes());
        write_buf.extend_from_slice(b"\r\n");
    } else {
        write_buf.extend_from_slice(RESP_ERR_CACHE);
    }
}

/// Write the memcache ASCII reply for a failed cache operation:
/// `CLIENT_ERROR` with the error's text for a client error, and
/// `server_error` for any other error.
fn write_mc_cache_error(write_buf: &mut BytesMut, e: &cache_core::CacheError, server_error: &[u8]) {
    if e.is_client_error() {
        write_buf.extend_from_slice(b"CLIENT_ERROR ");
        write_buf.extend_from_slice(e.to_string().as_bytes());
        write_buf.extend_from_slice(b"\r\n");
    } else {
        write_buf.extend_from_slice(server_error);
    }
}

/// Encode the memcache binary reply for a failed cache operation: "invalid
/// arguments" for a client error and "out of memory" for any other error.
/// Returns the number of bytes written to `buf`.
fn encode_binary_cache_error(
    buf: &mut [u8],
    e: &cache_core::CacheError,
    opcode: Opcode,
    opaque: u32,
) -> usize {
    if e.is_client_error() {
        BinaryResponse::encode_invalid_arguments(buf, opcode, opaque)
    } else {
        BinaryResponse::encode_out_of_memory(buf, opcode, opaque)
    }
}

/// RESP protocol version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RespVersion {
    #[default]
    Resp2,
    Resp3,
}

/// Write a RESP bulk string response directly to spare capacity.
/// Returns the number of bytes written.
///
/// # Safety
/// Caller must ensure `buf` has enough capacity for the response:
/// at least 1 + 20 + 2 + value.len() + 2 bytes.
#[inline]
unsafe fn write_bulk_string(buf: &mut [u8], value: &[u8]) -> usize {
    let mut pos = 0;
    buf[pos] = b'$';
    pos += 1;

    // Write length using itoa
    let mut len_buf = itoa::Buffer::new();
    let len_str = len_buf.format(value.len()).as_bytes();
    unsafe {
        std::ptr::copy_nonoverlapping(len_str.as_ptr(), buf.as_mut_ptr().add(pos), len_str.len());
    }
    pos += len_str.len();

    buf[pos] = b'\r';
    buf[pos + 1] = b'\n';
    pos += 2;

    unsafe {
        std::ptr::copy_nonoverlapping(value.as_ptr(), buf.as_mut_ptr().add(pos), value.len());
    }
    pos += value.len();

    buf[pos] = b'\r';
    buf[pos + 1] = b'\n';
    pos += 2;

    pos
}

/// How many times RESP APPEND tries APPEND then ADD before it gives up, when
/// each ADD finds a key that the APPEND before it did not. Each retry means
/// another client created the key in between.
const APPEND_ATTEMPTS: usize = 64;

/// Execute a Redis RESP command against the cache.
///
/// When `retry_on_eviction` is true and a SET fails with `OutOfMemory`/`HashTableFull`,
/// returns `Some(PendingSetRetry)` instead of writing a response, allowing the async
/// handler to sleep and retry.
#[inline]
/// Count a failed write, unless the command is waiting on a disk key read:
/// that attempt's result is discarded and the command runs again.
fn count_set_error() {
    if !cache_core::key_memo::waiting() {
        SET_ERRORS.increment();
    }
}

/// `cache` as a [`HeapCache`], the only backend with hashes, lists and sets.
///
/// `None` for every other backend. `execute_resp` is compiled once per cache
/// type, and the type comparison is a constant in each, so the check costs
/// nothing at run time and the other backends' code for these commands is
/// only the error reply.
#[inline(always)]
fn as_heap<C: Cache>(cache: &C) -> Option<&HeapCache> {
    (cache as &dyn Any).downcast_ref::<HeapCache>()
}

/// Run a hash, list or set command (`kind`): on the heap backend with
/// `data_structures` enabled, else answer the error that says what it needs.
#[inline]
fn run_data_structure_command<C: Cache>(
    cmd: &RespCommand<'_>,
    cache: &C,
    write_buf: &mut BytesMut,
    version: &RespVersion,
    kind: &[u8],
) {
    match as_heap(cache) {
        Some(heap) if heap.data_structures_enabled() => {
            execute_resp_data_structures(cmd, heap, write_buf, version)
        }
        Some(_) => {
            write_buf.extend_from_slice(b"-ERR ");
            write_buf.extend_from_slice(kind);
            write_buf.extend_from_slice(b" commands require data_structures = true in [cache]\r\n");
        }
        None => {
            write_buf.extend_from_slice(b"-ERR ");
            write_buf.extend_from_slice(kind);
            write_buf.extend_from_slice(b" commands require heap backend\r\n");
        }
    }
}

/// Whether `key` holds a hash, list or set that has not expired, on the heap
/// backend with data structures enabled: a GET that misses checks this, to
/// answer WRONGTYPE as Redis does. Always false on the other backends.
#[inline]
pub(crate) fn heap_holds_collection<C: Cache>(cache: &C, key: &[u8]) -> bool {
    as_heap(cache)
        .is_some_and(|heap| heap.data_structures_enabled() && heap.collection_type(key).is_some())
}

/// The `TYPE` reply's name for the value `key` holds, or `none`.
fn heap_type_name(cache: &HeapCache, key: &[u8]) -> &'static [u8] {
    match cache.live_type(key) {
        Some(ValueType::String) => b"string",
        Some(ValueType::Hash) => b"hash",
        Some(ValueType::List) => b"list",
        Some(ValueType::Set) => b"set",
        None => b"none",
    }
}

pub fn execute_resp<C: Cache>(
    cmd: &RespCommand<'_>,
    cache: &C,
    write_buf: &mut BytesMut,
    version: &mut RespVersion,
    allow_flush: bool,
    retry_on_eviction: bool,
) -> Option<PendingSetRetry> {
    match cmd {
        RespCommand::Ping => {
            write_buf.extend_from_slice(b"+PONG\r\n");
        }
        RespCommand::Get { key } => {
            GETS.increment();
            let hit = cache.with_value(key, |value| {
                // Reserve: $ + max_len_digits(20) + \r\n + value + \r\n
                let needed = 1 + 20 + 2 + value.len() + 2;
                write_buf.reserve(needed);

                let spare = write_buf.spare_capacity_mut();
                let buf = unsafe {
                    std::slice::from_raw_parts_mut(spare.as_mut_ptr() as *mut u8, spare.len())
                };
                let written = unsafe { write_bulk_string(buf, value) };
                unsafe { write_buf.set_len(write_buf.len() + written) };
            });

            if hit.is_some() {
                HITS.increment();
            } else if heap_holds_collection(cache, key) {
                write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
            } else {
                MISSES.increment();
                if *version == RespVersion::Resp3 {
                    write_buf.extend_from_slice(b"_\r\n");
                } else {
                    write_buf.extend_from_slice(b"$-1\r\n");
                }
            }
        }
        RespCommand::Set {
            key,
            value,
            ex,
            px,
            nx,
            xx,
        } => {
            SETS.increment();

            // Redis refuses NX with XX.
            if *nx && *xx {
                write_buf.extend_from_slice(b"-ERR syntax error\r\n");
                return None;
            }

            // Handle TTL: EX (seconds) or PX (milliseconds)
            let ttl = if let Some(secs) = ex {
                Some(Duration::from_secs(*secs))
            } else {
                px.as_ref().map(|ms| Duration::from_millis(*ms))
            };

            // Determine operation type based on NX/XX flags
            let result = match (*nx, *xx) {
                (true, false) => cache.add(key, value, ttl),
                (false, true) => cache.replace(key, value, ttl),
                _ => cache.set(key, value, ttl),
            };

            match result {
                Ok(()) => {
                    write_buf.extend_from_slice(b"+OK\r\n");
                }
                Err(cache_core::CacheError::KeyExists)
                | Err(cache_core::CacheError::KeyNotFound) => {
                    // NX/XX condition not met - return nil
                    if *version == RespVersion::Resp3 {
                        write_buf.extend_from_slice(b"_\r\n");
                    } else {
                        write_buf.extend_from_slice(b"$-1\r\n");
                    }
                }
                Err(e) => {
                    if retry_on_eviction
                        && matches!(
                            e,
                            cache_core::CacheError::OutOfMemory
                                | cache_core::CacheError::HashTableFull
                        )
                    {
                        return Some(PendingSetRetry {
                            key: key.to_vec(),
                            value: value.to_vec(),
                            ttl,
                            opaque: 0,
                            quiet: false,
                            condition: match (*nx, *xx) {
                                (true, _) => SetCondition::IfAbsent,
                                (_, true) => SetCondition::IfPresent,
                                _ => SetCondition::None,
                            },
                        });
                    }
                    count_set_error();
                    if e.is_client_error() {
                        // Client validation errors should be reported so the
                        // caller can fix the request.
                        write_buf.extend_from_slice(b"-ERR ");
                        write_buf.extend_from_slice(e.to_string().as_bytes());
                        write_buf.extend_from_slice(b"\r\n");
                    } else {
                        // Cache-pressure / transient errors: silent drop.
                        // Cache is best-effort storage — the item would be
                        // evicted soon anyway. This matches Redis behavior with
                        // eviction enabled.
                        if e.is_corruption() {
                            tracing::warn!(error = %e, "SET failed with corruption error");
                        }
                        write_buf.extend_from_slice(b"+OK\r\n");
                    }
                }
            }
        }
        RespCommand::Del { key } => {
            DELETES.increment();
            // On the heap backend, `delete` removes a hash, list or set too.
            let deleted = cache.delete(key);
            write_buf.extend_from_slice(if deleted { b":1\r\n" } else { b":0\r\n" });
        }
        RespCommand::MGet { keys } => {
            // Reserve for array header: * + max_len_digits + \r\n
            write_buf.reserve(1 + 20 + 2);
            let spare = write_buf.spare_capacity_mut();
            let buf = unsafe {
                std::slice::from_raw_parts_mut(spare.as_mut_ptr() as *mut u8, spare.len())
            };

            let mut pos = 0;
            buf[pos] = b'*';
            pos += 1;
            let mut len_buf = itoa::Buffer::new();
            let len_str = len_buf.format(keys.len()).as_bytes();
            unsafe {
                std::ptr::copy_nonoverlapping(
                    len_str.as_ptr(),
                    buf.as_mut_ptr().add(pos),
                    len_str.len(),
                );
            }
            pos += len_str.len();
            buf[pos] = b'\r';
            buf[pos + 1] = b'\n';
            pos += 2;
            unsafe { write_buf.set_len(write_buf.len() + pos) };

            for key in keys {
                GETS.increment();
                let hit = cache.with_value(key, |value| {
                    let needed = 1 + 20 + 2 + value.len() + 2;
                    write_buf.reserve(needed);

                    let spare = write_buf.spare_capacity_mut();
                    let buf = unsafe {
                        std::slice::from_raw_parts_mut(spare.as_mut_ptr() as *mut u8, spare.len())
                    };
                    let written = unsafe { write_bulk_string(buf, value) };
                    unsafe { write_buf.set_len(write_buf.len() + written) };
                });

                if hit.is_some() {
                    HITS.increment();
                } else {
                    MISSES.increment();
                    if *version == RespVersion::Resp3 {
                        write_buf.extend_from_slice(b"_\r\n");
                    } else {
                        write_buf.extend_from_slice(b"$-1\r\n");
                    }
                }
            }
        }
        RespCommand::Config { subcommand, .. } => {
            if subcommand.eq_ignore_ascii_case(b"get") {
                write_buf.extend_from_slice(b"*0\r\n");
            } else if subcommand.eq_ignore_ascii_case(b"set")
                || subcommand.eq_ignore_ascii_case(b"resetstat")
            {
                write_buf.extend_from_slice(b"+OK\r\n");
            } else {
                write_buf.extend_from_slice(b"-ERR Unknown CONFIG subcommand\r\n");
            }
        }
        RespCommand::FlushDb | RespCommand::FlushAll => {
            if allow_flush {
                FLUSHES.increment();
                cache.flush();
                write_buf.extend_from_slice(b"+OK\r\n");
            } else {
                write_buf.extend_from_slice(b"-ERR FLUSH command disabled on this port\r\n");
            }
        }
        RespCommand::Incr { key } => {
            // Redis INCR: if key doesn't exist, create with 0, then increment
            match cache.increment(key, 1, Some(0), None) {
                Ok(new_val) => {
                    write_buf.extend_from_slice(b":");
                    let mut buf = itoa::Buffer::new();
                    write_buf.extend_from_slice(buf.format(new_val).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                }
                Err(cache_core::CacheError::NotNumeric) => {
                    write_buf.extend_from_slice(RESP_ERR_NOT_INTEGER);
                }
                Err(cache_core::CacheError::Overflow) => {
                    write_buf.extend_from_slice(RESP_ERR_OVERFLOW);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::Decr { key } => {
            // Redis DECR: if key doesn't exist, create with 0, then decrement
            match cache.decrement(key, 1, Some(0), None) {
                Ok(new_val) => {
                    write_buf.extend_from_slice(b":");
                    let mut buf = itoa::Buffer::new();
                    write_buf.extend_from_slice(buf.format(new_val).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                }
                Err(cache_core::CacheError::NotNumeric) => {
                    write_buf.extend_from_slice(RESP_ERR_NOT_INTEGER);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::IncrBy { key, delta } => {
            // Redis INCRBY: supports negative delta (acts like DECRBY)
            let result = if *delta >= 0 {
                cache.increment(key, *delta as u64, Some(0), None)
            } else {
                cache.decrement(key, delta.unsigned_abs(), Some(0), None)
            };
            match result {
                Ok(new_val) => {
                    write_buf.extend_from_slice(b":");
                    let mut buf = itoa::Buffer::new();
                    write_buf.extend_from_slice(buf.format(new_val).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                }
                Err(cache_core::CacheError::NotNumeric) => {
                    write_buf.extend_from_slice(RESP_ERR_NOT_INTEGER);
                }
                Err(cache_core::CacheError::Overflow) => {
                    write_buf.extend_from_slice(RESP_ERR_OVERFLOW);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::DecrBy { key, delta } => {
            // Redis DECRBY: supports negative delta (acts like INCRBY)
            let result = if *delta >= 0 {
                cache.decrement(key, *delta as u64, Some(0), None)
            } else {
                cache.increment(key, delta.unsigned_abs(), Some(0), None)
            };
            match result {
                Ok(new_val) => {
                    write_buf.extend_from_slice(b":");
                    let mut buf = itoa::Buffer::new();
                    write_buf.extend_from_slice(buf.format(new_val).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                }
                Err(cache_core::CacheError::NotNumeric) => {
                    write_buf.extend_from_slice(RESP_ERR_NOT_INTEGER);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::Append { key, value } => {
            // Redis APPEND creates an absent key, and returns the new length.
            // An absent key is created with ADD, so that a concurrent APPEND
            // or SET of the key is not overwritten: if ADD finds the key, it
            // was created meanwhile, and the APPEND runs again.
            let mut result = Err(cache_core::CacheError::KeyExists);
            for _ in 0..APPEND_ATTEMPTS {
                result = match cache.append(key, value) {
                    Err(cache_core::CacheError::KeyNotFound) => {
                        cache.add(key, value, None).map(|()| value.len())
                    }
                    other => other,
                };
                if !matches!(result, Err(cache_core::CacheError::KeyExists)) {
                    break;
                }
            }
            match result {
                Ok(new_len) => {
                    write_buf.extend_from_slice(b":");
                    let mut buf = itoa::Buffer::new();
                    write_buf.extend_from_slice(buf.format(new_len).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        // Hash, list and set commands run only on the heap backend, the only
        // one that implements `HashCache`, `ListCache` and `SetCache`.
        RespCommand::HSet { .. }
        | RespCommand::HGet { .. }
        | RespCommand::HMGet { .. }
        | RespCommand::HGetAll { .. }
        | RespCommand::HDel { .. }
        | RespCommand::HExists { .. }
        | RespCommand::HLen { .. }
        | RespCommand::HKeys { .. }
        | RespCommand::HVals { .. }
        | RespCommand::HSetNx { .. }
        | RespCommand::HIncrBy { .. } => {
            run_data_structure_command(cmd, cache, write_buf, version, b"hash")
        }

        RespCommand::LPush { .. }
        | RespCommand::RPush { .. }
        | RespCommand::LPop { .. }
        | RespCommand::RPop { .. }
        | RespCommand::LRange { .. }
        | RespCommand::LLen { .. }
        | RespCommand::LIndex { .. }
        | RespCommand::LSet { .. }
        | RespCommand::LTrim { .. }
        | RespCommand::LPushX { .. }
        | RespCommand::RPushX { .. } => {
            run_data_structure_command(cmd, cache, write_buf, version, b"list")
        }

        RespCommand::SAdd { .. }
        | RespCommand::SRem { .. }
        | RespCommand::SMembers { .. }
        | RespCommand::SIsMember { .. }
        | RespCommand::SMisMember { .. }
        | RespCommand::SCard { .. }
        | RespCommand::SPop { .. }
        | RespCommand::SRandMember { .. } => {
            run_data_structure_command(cmd, cache, write_buf, version, b"set")
        }

        RespCommand::Type { key } => {
            let type_name: &[u8] = match as_heap(cache) {
                Some(heap) => heap_type_name(heap, key),
                None if cache.contains(key) => b"string",
                None => b"none",
            };
            write_buf.extend_from_slice(b"+");
            write_buf.extend_from_slice(type_name);
            write_buf.extend_from_slice(b"\r\n");
        }

        RespCommand::Cluster { .. }
        | RespCommand::Asking
        | RespCommand::ReadOnly
        | RespCommand::ReadWrite => {
            write_buf.extend_from_slice(b"-ERR unknown command\r\n");
        }

        RespCommand::Hello { proto_version, .. } => {
            let requested_version = proto_version.unwrap_or(2);
            let actual_version = if requested_version >= 3 { 3 } else { 2 };

            *version = if actual_version == 3 {
                RespVersion::Resp3
            } else {
                RespVersion::Resp2
            };

            if *version == RespVersion::Resp3 {
                write_buf.extend_from_slice(b"%7\r\n");
            } else {
                write_buf.extend_from_slice(b"*14\r\n");
            }

            write_buf.extend_from_slice(b"$6\r\nserver\r\n");
            write_buf.extend_from_slice(b"$15\r\ncrucible-server\r\n");
            write_buf.extend_from_slice(b"$7\r\nversion\r\n");
            write_buf.extend_from_slice(b"$5\r\n0.1.0\r\n");
            write_buf.extend_from_slice(b"$5\r\nproto\r\n");
            write_buf.extend_from_slice(b":");
            write_buf.extend_from_slice(if actual_version == 3 { b"3" } else { b"2" });
            write_buf.extend_from_slice(b"\r\n");
            write_buf.extend_from_slice(b"$2\r\nid\r\n");
            write_buf.extend_from_slice(b":0\r\n");
            write_buf.extend_from_slice(b"$4\r\nmode\r\n");
            write_buf.extend_from_slice(b"$10\r\nstandalone\r\n");
            write_buf.extend_from_slice(b"$4\r\nrole\r\n");
            write_buf.extend_from_slice(b"$6\r\nmaster\r\n");
            write_buf.extend_from_slice(b"$7\r\nmodules\r\n");
            write_buf.extend_from_slice(b"*0\r\n");
        }
    }
    None
}

/// Write the header of a reply that is a set of `len` members: a RESP3 set,
/// or a RESP2 array.
fn write_set_header(write_buf: &mut BytesMut, version: &RespVersion, len: usize) {
    write_buf.extend_from_slice(if *version == RespVersion::Resp3 {
        b"~"
    } else {
        b"*"
    });
    write_buf.extend_from_slice(itoa::Buffer::new().format(len).as_bytes());
    write_buf.extend_from_slice(b"\r\n");
}

/// Write a null array: `*-1` in RESP2, null in RESP3.
fn write_null_array(write_buf: &mut BytesMut, version: &RespVersion) {
    write_buf.extend_from_slice(if *version == RespVersion::Resp3 {
        b"_\r\n"
    } else {
        b"*-1\r\n"
    });
}

/// Whether an `LPOP` or `RPOP` of `count` elements that popped none found a
/// list. A list is removed once empty, so a pop of 1 or more from one that
/// exists pops something; only a pop of 0 needs to look.
fn list_exists<C: ListCache>(cache: &C, key: &[u8], count: usize) -> bool {
    count == 0 && cache.llen(key).is_ok_and(|len| len > 0)
}

/// The most members a negative `SRANDMEMBER` count may ask for. Redis
/// builds a reply of any size, and with a count near -2^62 never finishes;
/// this server builds each reply in memory before it sends it, so a larger
/// count is refused rather than exhausting the worker's memory.
const SRANDMEMBER_MAX_REPEATS: u64 = 1 << 20;

/// Execute data structure commands (hash, list, set) for the heap backend.
///
/// [`execute_resp`] calls this for those commands when the backend is the heap
/// backend.
#[inline]
pub fn execute_resp_data_structures<C: Cache + HashCache + ListCache + SetCache>(
    cmd: &RespCommand<'_>,
    cache: &C,
    write_buf: &mut BytesMut,
    version: &RespVersion,
) {
    match cmd {
        // ====================================================================
        // Hash Commands
        // ====================================================================
        RespCommand::HSet { key, fields } => {
            SETS.increment();
            let field_refs: Vec<(&[u8], &[u8])> = fields.iter().map(|(f, v)| (*f, *v)).collect();
            match cache.hmset(key, &field_refs, None) {
                Ok(count) => {
                    write_buf.extend_from_slice(b":");
                    let mut buf = itoa::Buffer::new();
                    write_buf.extend_from_slice(buf.format(count).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                }
                Err(cache_core::CacheError::WrongType) => {
                    write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::HGet { key, field } => {
            GETS.increment();
            match cache.hget(key, field) {
                Ok(Some(value)) => {
                    HITS.increment();
                    write_buf.extend_from_slice(b"$");
                    let mut buf = itoa::Buffer::new();
                    write_buf.extend_from_slice(buf.format(value.len()).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                    write_buf.extend_from_slice(&value);
                    write_buf.extend_from_slice(b"\r\n");
                }
                Ok(None) => {
                    MISSES.increment();
                    if *version == RespVersion::Resp3 {
                        write_buf.extend_from_slice(b"_\r\n");
                    } else {
                        write_buf.extend_from_slice(b"$-1\r\n");
                    }
                }
                Err(cache_core::CacheError::WrongType) => {
                    write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::HMGet { key, fields } => {
            GETS.increment();
            let field_refs: Vec<&[u8]> = fields.to_vec();
            match cache.hmget(key, &field_refs) {
                Ok(values) => {
                    write_buf.extend_from_slice(b"*");
                    let mut buf = itoa::Buffer::new();
                    write_buf.extend_from_slice(buf.format(values.len()).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                    for value in values {
                        if let Some(v) = value {
                            write_buf.extend_from_slice(b"$");
                            write_buf.extend_from_slice(buf.format(v.len()).as_bytes());
                            write_buf.extend_from_slice(b"\r\n");
                            write_buf.extend_from_slice(&v);
                            write_buf.extend_from_slice(b"\r\n");
                        } else if *version == RespVersion::Resp3 {
                            write_buf.extend_from_slice(b"_\r\n");
                        } else {
                            write_buf.extend_from_slice(b"$-1\r\n");
                        }
                    }
                }
                Err(cache_core::CacheError::WrongType) => {
                    write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::HGetAll { key } => {
            GETS.increment();
            match cache.hgetall(key) {
                Ok(pairs) => {
                    // A map in RESP3; in RESP2 a flat array: field1, value1,
                    // field2, value2, ...
                    let mut buf = itoa::Buffer::new();
                    if *version == RespVersion::Resp3 {
                        write_buf.extend_from_slice(b"%");
                        write_buf.extend_from_slice(buf.format(pairs.len()).as_bytes());
                    } else {
                        write_buf.extend_from_slice(b"*");
                        write_buf.extend_from_slice(buf.format(pairs.len() * 2).as_bytes());
                    }
                    write_buf.extend_from_slice(b"\r\n");
                    for (field, value) in pairs {
                        write_buf.extend_from_slice(b"$");
                        write_buf.extend_from_slice(buf.format(field.len()).as_bytes());
                        write_buf.extend_from_slice(b"\r\n");
                        write_buf.extend_from_slice(&field);
                        write_buf.extend_from_slice(b"\r\n");
                        write_buf.extend_from_slice(b"$");
                        write_buf.extend_from_slice(buf.format(value.len()).as_bytes());
                        write_buf.extend_from_slice(b"\r\n");
                        write_buf.extend_from_slice(&value);
                        write_buf.extend_from_slice(b"\r\n");
                    }
                }
                Err(cache_core::CacheError::WrongType) => {
                    write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::HDel { key, fields } => {
            DELETES.increment();
            let field_refs: Vec<&[u8]> = fields.to_vec();
            match cache.hdel(key, &field_refs) {
                Ok(count) => {
                    write_buf.extend_from_slice(b":");
                    let mut buf = itoa::Buffer::new();
                    write_buf.extend_from_slice(buf.format(count).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                }
                Err(cache_core::CacheError::WrongType) => {
                    write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::HExists { key, field } => match cache.hexists(key, field) {
            Ok(exists) => {
                write_buf.extend_from_slice(if exists { b":1\r\n" } else { b":0\r\n" });
            }
            Err(cache_core::CacheError::WrongType) => {
                write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
            }
            Err(e) => {
                write_resp_cache_error(write_buf, &e);
            }
        },
        RespCommand::HLen { key } => match cache.hlen(key) {
            Ok(len) => {
                write_buf.extend_from_slice(b":");
                let mut buf = itoa::Buffer::new();
                write_buf.extend_from_slice(buf.format(len).as_bytes());
                write_buf.extend_from_slice(b"\r\n");
            }
            Err(cache_core::CacheError::WrongType) => {
                write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
            }
            Err(e) => {
                write_resp_cache_error(write_buf, &e);
            }
        },
        RespCommand::HKeys { key } => match cache.hkeys(key) {
            Ok(keys) => {
                write_buf.extend_from_slice(b"*");
                let mut buf = itoa::Buffer::new();
                write_buf.extend_from_slice(buf.format(keys.len()).as_bytes());
                write_buf.extend_from_slice(b"\r\n");
                for k in keys {
                    write_buf.extend_from_slice(b"$");
                    write_buf.extend_from_slice(buf.format(k.len()).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                    write_buf.extend_from_slice(&k);
                    write_buf.extend_from_slice(b"\r\n");
                }
            }
            Err(cache_core::CacheError::WrongType) => {
                write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
            }
            Err(e) => {
                write_resp_cache_error(write_buf, &e);
            }
        },
        RespCommand::HVals { key } => match cache.hvals(key) {
            Ok(vals) => {
                write_buf.extend_from_slice(b"*");
                let mut buf = itoa::Buffer::new();
                write_buf.extend_from_slice(buf.format(vals.len()).as_bytes());
                write_buf.extend_from_slice(b"\r\n");
                for v in vals {
                    write_buf.extend_from_slice(b"$");
                    write_buf.extend_from_slice(buf.format(v.len()).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                    write_buf.extend_from_slice(&v);
                    write_buf.extend_from_slice(b"\r\n");
                }
            }
            Err(cache_core::CacheError::WrongType) => {
                write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
            }
            Err(e) => {
                write_resp_cache_error(write_buf, &e);
            }
        },
        RespCommand::HSetNx { key, field, value } => {
            SETS.increment();
            match cache.hsetnx(key, field, value, None) {
                Ok(set) => {
                    write_buf.extend_from_slice(if set { b":1\r\n" } else { b":0\r\n" });
                }
                Err(cache_core::CacheError::WrongType) => {
                    write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::HIncrBy { key, field, delta } => match cache.hincrby(key, field, *delta) {
            Ok(new_val) => {
                write_buf.extend_from_slice(b":");
                let mut buf = itoa::Buffer::new();
                write_buf.extend_from_slice(buf.format(new_val).as_bytes());
                write_buf.extend_from_slice(b"\r\n");
            }
            Err(cache_core::CacheError::WrongType) => {
                write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
            }
            Err(cache_core::CacheError::NotNumeric) => {
                write_buf.extend_from_slice(b"-ERR hash value is not an integer\r\n");
            }
            Err(cache_core::CacheError::Overflow) => {
                write_buf.extend_from_slice(RESP_ERR_OVERFLOW);
            }
            Err(e) => {
                write_resp_cache_error(write_buf, &e);
            }
        },

        // ====================================================================
        // List Commands
        // ====================================================================
        RespCommand::LPush { key, values } => {
            SETS.increment();
            let val_refs: Vec<&[u8]> = values.to_vec();
            match cache.lpush(key, &val_refs, None) {
                Ok(len) => {
                    write_buf.extend_from_slice(b":");
                    let mut buf = itoa::Buffer::new();
                    write_buf.extend_from_slice(buf.format(len).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                }
                Err(cache_core::CacheError::WrongType) => {
                    write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::RPush { key, values } => {
            SETS.increment();
            let val_refs: Vec<&[u8]> = values.to_vec();
            match cache.rpush(key, &val_refs, None) {
                Ok(len) => {
                    write_buf.extend_from_slice(b":");
                    let mut buf = itoa::Buffer::new();
                    write_buf.extend_from_slice(buf.format(len).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                }
                Err(cache_core::CacheError::WrongType) => {
                    write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::LPop { key, count } => {
            GETS.increment();
            match count {
                Some(n) => match cache.lpop_count(key, *n) {
                    Ok(values) if values.is_empty() && !list_exists(cache, key, *n) => {
                        write_null_array(write_buf, version);
                    }
                    Ok(values) => {
                        write_buf.extend_from_slice(b"*");
                        let mut buf = itoa::Buffer::new();
                        write_buf.extend_from_slice(buf.format(values.len()).as_bytes());
                        write_buf.extend_from_slice(b"\r\n");
                        for v in values {
                            write_buf.extend_from_slice(b"$");
                            write_buf.extend_from_slice(buf.format(v.len()).as_bytes());
                            write_buf.extend_from_slice(b"\r\n");
                            write_buf.extend_from_slice(&v);
                            write_buf.extend_from_slice(b"\r\n");
                        }
                    }
                    Err(cache_core::CacheError::WrongType) => {
                        write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                    }
                    Err(e) => {
                        write_resp_cache_error(write_buf, &e);
                    }
                },
                None => match cache.lpop(key) {
                    Ok(Some(value)) => {
                        HITS.increment();
                        write_buf.extend_from_slice(b"$");
                        let mut buf = itoa::Buffer::new();
                        write_buf.extend_from_slice(buf.format(value.len()).as_bytes());
                        write_buf.extend_from_slice(b"\r\n");
                        write_buf.extend_from_slice(&value);
                        write_buf.extend_from_slice(b"\r\n");
                    }
                    Ok(None) => {
                        MISSES.increment();
                        if *version == RespVersion::Resp3 {
                            write_buf.extend_from_slice(b"_\r\n");
                        } else {
                            write_buf.extend_from_slice(b"$-1\r\n");
                        }
                    }
                    Err(cache_core::CacheError::WrongType) => {
                        write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                    }
                    Err(e) => {
                        write_resp_cache_error(write_buf, &e);
                    }
                },
            }
        }
        RespCommand::RPop { key, count } => {
            GETS.increment();
            match count {
                Some(n) => match cache.rpop_count(key, *n) {
                    Ok(values) if values.is_empty() && !list_exists(cache, key, *n) => {
                        write_null_array(write_buf, version);
                    }
                    Ok(values) => {
                        write_buf.extend_from_slice(b"*");
                        let mut buf = itoa::Buffer::new();
                        write_buf.extend_from_slice(buf.format(values.len()).as_bytes());
                        write_buf.extend_from_slice(b"\r\n");
                        for v in values {
                            write_buf.extend_from_slice(b"$");
                            write_buf.extend_from_slice(buf.format(v.len()).as_bytes());
                            write_buf.extend_from_slice(b"\r\n");
                            write_buf.extend_from_slice(&v);
                            write_buf.extend_from_slice(b"\r\n");
                        }
                    }
                    Err(cache_core::CacheError::WrongType) => {
                        write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                    }
                    Err(e) => {
                        write_resp_cache_error(write_buf, &e);
                    }
                },
                None => match cache.rpop(key) {
                    Ok(Some(value)) => {
                        HITS.increment();
                        write_buf.extend_from_slice(b"$");
                        let mut buf = itoa::Buffer::new();
                        write_buf.extend_from_slice(buf.format(value.len()).as_bytes());
                        write_buf.extend_from_slice(b"\r\n");
                        write_buf.extend_from_slice(&value);
                        write_buf.extend_from_slice(b"\r\n");
                    }
                    Ok(None) => {
                        MISSES.increment();
                        if *version == RespVersion::Resp3 {
                            write_buf.extend_from_slice(b"_\r\n");
                        } else {
                            write_buf.extend_from_slice(b"$-1\r\n");
                        }
                    }
                    Err(cache_core::CacheError::WrongType) => {
                        write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                    }
                    Err(e) => {
                        write_resp_cache_error(write_buf, &e);
                    }
                },
            }
        }
        RespCommand::LRange { key, start, stop } => {
            GETS.increment();
            match cache.lrange(key, *start, *stop) {
                Ok(values) => {
                    write_buf.extend_from_slice(b"*");
                    let mut buf = itoa::Buffer::new();
                    write_buf.extend_from_slice(buf.format(values.len()).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                    for v in values {
                        write_buf.extend_from_slice(b"$");
                        write_buf.extend_from_slice(buf.format(v.len()).as_bytes());
                        write_buf.extend_from_slice(b"\r\n");
                        write_buf.extend_from_slice(&v);
                        write_buf.extend_from_slice(b"\r\n");
                    }
                }
                Err(cache_core::CacheError::WrongType) => {
                    write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::LLen { key } => match cache.llen(key) {
            Ok(len) => {
                write_buf.extend_from_slice(b":");
                let mut buf = itoa::Buffer::new();
                write_buf.extend_from_slice(buf.format(len).as_bytes());
                write_buf.extend_from_slice(b"\r\n");
            }
            Err(cache_core::CacheError::WrongType) => {
                write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
            }
            Err(e) => {
                write_resp_cache_error(write_buf, &e);
            }
        },
        RespCommand::LIndex { key, index } => {
            GETS.increment();
            match cache.lindex(key, *index) {
                Ok(Some(value)) => {
                    HITS.increment();
                    write_buf.extend_from_slice(b"$");
                    let mut buf = itoa::Buffer::new();
                    write_buf.extend_from_slice(buf.format(value.len()).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                    write_buf.extend_from_slice(&value);
                    write_buf.extend_from_slice(b"\r\n");
                }
                Ok(None) => {
                    MISSES.increment();
                    if *version == RespVersion::Resp3 {
                        write_buf.extend_from_slice(b"_\r\n");
                    } else {
                        write_buf.extend_from_slice(b"$-1\r\n");
                    }
                }
                Err(cache_core::CacheError::WrongType) => {
                    write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::LSet { key, index, value } => {
            SETS.increment();
            match cache.lset(key, *index, value) {
                Ok(()) => {
                    write_buf.extend_from_slice(b"+OK\r\n");
                }
                Err(cache_core::CacheError::KeyNotFound) => {
                    write_buf.extend_from_slice(b"-ERR no such key\r\n");
                }
                Err(cache_core::CacheError::InvalidOffset) => {
                    write_buf.extend_from_slice(b"-ERR index out of range\r\n");
                }
                Err(cache_core::CacheError::WrongType) => {
                    write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::LTrim { key, start, stop } => match cache.ltrim(key, *start, *stop) {
            Ok(()) => {
                write_buf.extend_from_slice(b"+OK\r\n");
            }
            Err(cache_core::CacheError::WrongType) => {
                write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
            }
            Err(e) => {
                write_resp_cache_error(write_buf, &e);
            }
        },
        RespCommand::LPushX { key, values } => {
            SETS.increment();
            let val_refs: Vec<&[u8]> = values.to_vec();
            match cache.lpushx(key, &val_refs) {
                Ok(len) => {
                    write_buf.extend_from_slice(b":");
                    let mut buf = itoa::Buffer::new();
                    write_buf.extend_from_slice(buf.format(len).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                }
                Err(cache_core::CacheError::WrongType) => {
                    write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::RPushX { key, values } => {
            SETS.increment();
            let val_refs: Vec<&[u8]> = values.to_vec();
            match cache.rpushx(key, &val_refs) {
                Ok(len) => {
                    write_buf.extend_from_slice(b":");
                    let mut buf = itoa::Buffer::new();
                    write_buf.extend_from_slice(buf.format(len).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                }
                Err(cache_core::CacheError::WrongType) => {
                    write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }

        // ====================================================================
        // Set Commands
        // ====================================================================
        RespCommand::SAdd { key, members } => {
            SETS.increment();
            let member_refs: Vec<&[u8]> = members.to_vec();
            match cache.sadd(key, &member_refs, None) {
                Ok(count) => {
                    write_buf.extend_from_slice(b":");
                    let mut buf = itoa::Buffer::new();
                    write_buf.extend_from_slice(buf.format(count).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                }
                Err(cache_core::CacheError::WrongType) => {
                    write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::SRem { key, members } => {
            DELETES.increment();
            let member_refs: Vec<&[u8]> = members.to_vec();
            match cache.srem(key, &member_refs) {
                Ok(count) => {
                    write_buf.extend_from_slice(b":");
                    let mut buf = itoa::Buffer::new();
                    write_buf.extend_from_slice(buf.format(count).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                }
                Err(cache_core::CacheError::WrongType) => {
                    write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::SMembers { key } => {
            GETS.increment();
            match cache.smembers(key) {
                Ok(members) => {
                    write_set_header(write_buf, version, members.len());
                    let mut buf = itoa::Buffer::new();
                    for m in members {
                        write_buf.extend_from_slice(b"$");
                        write_buf.extend_from_slice(buf.format(m.len()).as_bytes());
                        write_buf.extend_from_slice(b"\r\n");
                        write_buf.extend_from_slice(&m);
                        write_buf.extend_from_slice(b"\r\n");
                    }
                }
                Err(cache_core::CacheError::WrongType) => {
                    write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::SIsMember { key, member } => match cache.sismember(key, member) {
            Ok(exists) => {
                write_buf.extend_from_slice(if exists { b":1\r\n" } else { b":0\r\n" });
            }
            Err(cache_core::CacheError::WrongType) => {
                write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
            }
            Err(e) => {
                write_resp_cache_error(write_buf, &e);
            }
        },
        RespCommand::SMisMember { key, members } => {
            let member_refs: Vec<&[u8]> = members.to_vec();
            match cache.smismember(key, &member_refs) {
                Ok(results) => {
                    write_buf.extend_from_slice(b"*");
                    let mut buf = itoa::Buffer::new();
                    write_buf.extend_from_slice(buf.format(results.len()).as_bytes());
                    write_buf.extend_from_slice(b"\r\n");
                    for exists in results {
                        write_buf.extend_from_slice(if exists { b":1\r\n" } else { b":0\r\n" });
                    }
                }
                Err(cache_core::CacheError::WrongType) => {
                    write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                }
                Err(e) => {
                    write_resp_cache_error(write_buf, &e);
                }
            }
        }
        RespCommand::SCard { key } => match cache.scard(key) {
            Ok(count) => {
                write_buf.extend_from_slice(b":");
                let mut buf = itoa::Buffer::new();
                write_buf.extend_from_slice(buf.format(count).as_bytes());
                write_buf.extend_from_slice(b"\r\n");
            }
            Err(cache_core::CacheError::WrongType) => {
                write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
            }
            Err(e) => {
                write_resp_cache_error(write_buf, &e);
            }
        },
        RespCommand::SPop { key, count } => {
            GETS.increment();
            match count {
                Some(n) => match cache.spop_count(key, *n) {
                    Ok(members) => {
                        write_set_header(write_buf, version, members.len());
                        let mut buf = itoa::Buffer::new();
                        for m in members {
                            write_buf.extend_from_slice(b"$");
                            write_buf.extend_from_slice(buf.format(m.len()).as_bytes());
                            write_buf.extend_from_slice(b"\r\n");
                            write_buf.extend_from_slice(&m);
                            write_buf.extend_from_slice(b"\r\n");
                        }
                    }
                    Err(cache_core::CacheError::WrongType) => {
                        write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                    }
                    Err(e) => {
                        write_resp_cache_error(write_buf, &e);
                    }
                },
                None => match cache.spop(key) {
                    Ok(Some(member)) => {
                        HITS.increment();
                        write_buf.extend_from_slice(b"$");
                        let mut buf = itoa::Buffer::new();
                        write_buf.extend_from_slice(buf.format(member.len()).as_bytes());
                        write_buf.extend_from_slice(b"\r\n");
                        write_buf.extend_from_slice(&member);
                        write_buf.extend_from_slice(b"\r\n");
                    }
                    Ok(None) => {
                        MISSES.increment();
                        if *version == RespVersion::Resp3 {
                            write_buf.extend_from_slice(b"_\r\n");
                        } else {
                            write_buf.extend_from_slice(b"$-1\r\n");
                        }
                    }
                    Err(cache_core::CacheError::WrongType) => {
                        write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                    }
                    Err(e) => {
                        write_resp_cache_error(write_buf, &e);
                    }
                },
            }
        }
        RespCommand::SRandMember { count: Some(n), .. } if *n == i64::MIN => {
            // As Redis answers: the count's magnitude must fit in an i64.
            write_buf.extend_from_slice(
                b"-ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807\r\n",
            );
        }
        RespCommand::SRandMember { count: Some(n), .. }
            if *n < 0 && n.unsigned_abs() > SRANDMEMBER_MAX_REPEATS =>
        {
            write_buf.extend_from_slice(b"-ERR value is out of range, value must between -");
            write_buf.extend_from_slice(
                itoa::Buffer::new()
                    .format(SRANDMEMBER_MAX_REPEATS)
                    .as_bytes(),
            );
            write_buf.extend_from_slice(b" and 9223372036854775807\r\n");
        }
        RespCommand::SRandMember { key, count } => {
            GETS.increment();
            match count {
                Some(n) => match cache.srandmember_count(key, *n) {
                    Ok(members) => {
                        write_buf.extend_from_slice(b"*");
                        let mut buf = itoa::Buffer::new();
                        write_buf.extend_from_slice(buf.format(members.len()).as_bytes());
                        write_buf.extend_from_slice(b"\r\n");
                        for m in members {
                            write_buf.extend_from_slice(b"$");
                            write_buf.extend_from_slice(buf.format(m.len()).as_bytes());
                            write_buf.extend_from_slice(b"\r\n");
                            write_buf.extend_from_slice(&m);
                            write_buf.extend_from_slice(b"\r\n");
                        }
                    }
                    Err(cache_core::CacheError::WrongType) => {
                        write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                    }
                    Err(e) => {
                        write_resp_cache_error(write_buf, &e);
                    }
                },
                None => match cache.srandmember(key) {
                    Ok(Some(member)) => {
                        HITS.increment();
                        write_buf.extend_from_slice(b"$");
                        let mut buf = itoa::Buffer::new();
                        write_buf.extend_from_slice(buf.format(member.len()).as_bytes());
                        write_buf.extend_from_slice(b"\r\n");
                        write_buf.extend_from_slice(&member);
                        write_buf.extend_from_slice(b"\r\n");
                    }
                    Ok(None) => {
                        MISSES.increment();
                        if *version == RespVersion::Resp3 {
                            write_buf.extend_from_slice(b"_\r\n");
                        } else {
                            write_buf.extend_from_slice(b"$-1\r\n");
                        }
                    }
                    Err(cache_core::CacheError::WrongType) => {
                        write_buf.extend_from_slice(RESP_ERR_WRONGTYPE);
                    }
                    Err(e) => {
                        write_resp_cache_error(write_buf, &e);
                    }
                },
            }
        }

        // Other commands should not reach here
        _ => {
            write_buf.extend_from_slice(b"-ERR unknown command\r\n");
        }
    }
}

/// The TTL that a memcache expiration field asks for: none for 0, that many
/// seconds up to 30 days, and the time until a Unix timestamp above that. A
/// timestamp that has passed gives one second.
pub(crate) fn memcache_ttl(expiration: u32) -> Option<Duration> {
    const MAX_RELATIVE_SECS: u32 = 60 * 60 * 24 * 30;
    if expiration == 0 {
        return None;
    }
    if expiration <= MAX_RELATIVE_SECS {
        return Some(Duration::from_secs(expiration as u64));
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    Some(Duration::from_secs(
        (expiration as u64).saturating_sub(now).max(1),
    ))
}

/// Answer a memcache ASCII `get` of several keys: a `VALUE <key> <flags>
/// <bytes>` line and the value for each present key, without the CAS token
/// only `gets` answers, then `END`. memcache-proto parses such a `get` as
/// [`MemcacheCommand::Gets`], so the caller tells the two apart from the
/// command line (see `memcache_line_is_gets`). No token is made, so a
/// backend that computes one, as slab does by hashing the value, does no
/// such work.
pub fn execute_memcache_get_keys<C: Cache>(keys: &[&[u8]], cache: &C, write_buf: &mut BytesMut) {
    for key in keys {
        GETS.increment();
        let hit = cache.with_value(key, |value| {
            write_buf.extend_from_slice(b"VALUE ");
            write_buf.extend_from_slice(key);
            write_buf.extend_from_slice(b" 0 ");
            let mut len_buf = itoa::Buffer::new();
            write_buf.extend_from_slice(len_buf.format(value.len()).as_bytes());
            write_buf.extend_from_slice(b"\r\n");
            write_buf.extend_from_slice(value);
            write_buf.extend_from_slice(b"\r\n");
        });
        if hit.is_some() {
            HITS.increment();
        } else {
            MISSES.increment();
        }
    }
    write_buf.extend_from_slice(b"END\r\n");
}

/// Answer a memcache ASCII `gets`: as [`execute_memcache_get_keys`], with
/// each key's CAS token after its byte count.
fn execute_memcache_gets<C: Cache>(keys: &[&[u8]], cache: &C, write_buf: &mut BytesMut) {
    for key in keys {
        GETS.increment();
        // The token is returned after the value is read, and goes before it
        // in the reply, so the value is copied.
        let hit = cache.with_value_cas(key, |value| value.to_vec());

        if let Some((value, cas)) = hit {
            HITS.increment();
            write_buf.extend_from_slice(b"VALUE ");
            write_buf.extend_from_slice(key);
            write_buf.extend_from_slice(b" 0 ");
            let mut len_buf = itoa::Buffer::new();
            write_buf.extend_from_slice(len_buf.format(value.len()).as_bytes());
            write_buf.extend_from_slice(b" ");
            write_buf.extend_from_slice(len_buf.format(cas).as_bytes());
            write_buf.extend_from_slice(b"\r\n");
            write_buf.extend_from_slice(&value);
            write_buf.extend_from_slice(b"\r\n");
        } else {
            MISSES.increment();
        }
    }
    write_buf.extend_from_slice(b"END\r\n");
}

/// Execute a Memcache ASCII command against the cache.
/// Returns true if the connection should be closed.
#[inline]
pub fn execute_memcache<C: Cache>(
    cmd: &MemcacheCommand<'_>,
    cache: &C,
    write_buf: &mut BytesMut,
    allow_flush: bool,
    retry_on_eviction: bool,
) -> (bool, Option<PendingSetRetry>) {
    let close = match cmd {
        MemcacheCommand::Get { key } => {
            GETS.increment();
            let hit = cache.with_value(key, |value| {
                write_buf.extend_from_slice(b"VALUE ");
                write_buf.extend_from_slice(key);
                write_buf.extend_from_slice(b" 0 ");
                let mut len_buf = itoa::Buffer::new();
                write_buf.extend_from_slice(len_buf.format(value.len()).as_bytes());
                write_buf.extend_from_slice(b"\r\n");
                write_buf.extend_from_slice(value);
                write_buf.extend_from_slice(b"\r\nEND\r\n");
            });

            if hit.is_some() {
                HITS.increment();
            } else {
                MISSES.increment();
                write_buf.extend_from_slice(b"END\r\n");
            }
            false
        }
        MemcacheCommand::Gets { keys } => {
            execute_memcache_gets(keys, cache, write_buf);
            false
        }
        MemcacheCommand::Set {
            key, exptime, data, ..
        } => {
            SETS.increment();
            let ttl = memcache_ttl(*exptime);

            match cache.set(key, data, ttl) {
                Ok(()) => {
                    write_buf.extend_from_slice(b"STORED\r\n");
                }
                Err(e) => {
                    if retry_on_eviction
                        && matches!(
                            e,
                            cache_core::CacheError::OutOfMemory
                                | cache_core::CacheError::HashTableFull
                        )
                    {
                        return (
                            false,
                            Some(PendingSetRetry {
                                key: key.to_vec(),
                                value: data.to_vec(),
                                ttl,
                                opaque: 0,
                                quiet: false,
                                condition: SetCondition::None,
                            }),
                        );
                    }
                    count_set_error();
                    if e.is_client_error() {
                        write_buf.extend_from_slice(b"CLIENT_ERROR ");
                        write_buf.extend_from_slice(e.to_string().as_bytes());
                        write_buf.extend_from_slice(b"\r\n");
                    } else {
                        write_buf.extend_from_slice(b"STORED\r\n");
                    }
                }
            }
            false
        }
        MemcacheCommand::Add {
            key, exptime, data, ..
        } => {
            SETS.increment();
            let ttl = memcache_ttl(*exptime);

            match cache.add(key, data, ttl) {
                Ok(()) => {
                    write_buf.extend_from_slice(b"STORED\r\n");
                }
                Err(cache_core::CacheError::KeyExists) => {
                    write_buf.extend_from_slice(b"NOT_STORED\r\n");
                }
                Err(e) => {
                    count_set_error();
                    write_mc_cache_error(write_buf, &e, MC_SERVER_ERROR_OOM);
                }
            }
            false
        }
        MemcacheCommand::Replace {
            key, exptime, data, ..
        } => {
            SETS.increment();
            let ttl = memcache_ttl(*exptime);

            match cache.replace(key, data, ttl) {
                Ok(()) => {
                    write_buf.extend_from_slice(b"STORED\r\n");
                }
                Err(cache_core::CacheError::KeyNotFound) => {
                    write_buf.extend_from_slice(b"NOT_STORED\r\n");
                }
                Err(e) => {
                    count_set_error();
                    write_mc_cache_error(write_buf, &e, MC_SERVER_ERROR_OOM);
                }
            }
            false
        }
        MemcacheCommand::Cas {
            key,
            exptime,
            data,
            cas_unique,
            ..
        } => {
            SETS.increment();
            let ttl = memcache_ttl(*exptime);

            match cache.cas(key, data, ttl, *cas_unique) {
                Ok(true) => {
                    // CAS succeeded - item was updated
                    write_buf.extend_from_slice(b"STORED\r\n");
                }
                Ok(false) => {
                    // CAS failed - item was modified since GETS
                    write_buf.extend_from_slice(b"EXISTS\r\n");
                }
                Err(cache_core::CacheError::KeyNotFound) => {
                    // Key doesn't exist
                    write_buf.extend_from_slice(b"NOT_FOUND\r\n");
                }
                Err(e) => {
                    count_set_error();
                    write_mc_cache_error(write_buf, &e, MC_SERVER_ERROR_OOM);
                }
            }
            false
        }
        MemcacheCommand::Delete { key } => {
            DELETES.increment();
            if cache.delete(key) {
                write_buf.extend_from_slice(b"DELETED\r\n");
            } else {
                write_buf.extend_from_slice(b"NOT_FOUND\r\n");
            }
            false
        }
        MemcacheCommand::FlushAll => {
            if allow_flush {
                FLUSHES.increment();
                cache.flush();
                write_buf.extend_from_slice(b"OK\r\n");
            } else {
                write_buf.extend_from_slice(b"SERVER_ERROR flush_all disabled on this port\r\n");
            }
            false
        }
        MemcacheCommand::Version => {
            write_buf.extend_from_slice(b"VERSION crucible-server\r\n");
            false
        }
        MemcacheCommand::Quit => {
            return (true, None);
        }
        MemcacheCommand::Incr {
            key,
            delta,
            noreply,
        } => {
            // Memcache incr: returns NOT_FOUND if key doesn't exist (no initial value)
            match cache.increment(key, *delta, None, None) {
                Ok(new_val) => {
                    if !noreply {
                        let mut buf = itoa::Buffer::new();
                        write_buf.extend_from_slice(buf.format(new_val).as_bytes());
                        write_buf.extend_from_slice(b"\r\n");
                    }
                }
                Err(cache_core::CacheError::KeyNotFound) => {
                    if !noreply {
                        write_buf.extend_from_slice(b"NOT_FOUND\r\n");
                    }
                }
                Err(cache_core::CacheError::NotNumeric) => {
                    write_buf
                        .extend_from_slice(b"CLIENT_ERROR cannot increment non-numeric value\r\n");
                }
                Err(e) => {
                    write_mc_cache_error(write_buf, &e, MC_SERVER_ERROR);
                }
            }
            false
        }
        MemcacheCommand::Decr {
            key,
            delta,
            noreply,
        } => {
            // Memcache decr: returns NOT_FOUND if key doesn't exist, clamps to 0 on underflow
            match cache.decrement(key, *delta, None, None) {
                Ok(new_val) => {
                    if !noreply {
                        let mut buf = itoa::Buffer::new();
                        write_buf.extend_from_slice(buf.format(new_val).as_bytes());
                        write_buf.extend_from_slice(b"\r\n");
                    }
                }
                Err(cache_core::CacheError::KeyNotFound) => {
                    if !noreply {
                        write_buf.extend_from_slice(b"NOT_FOUND\r\n");
                    }
                }
                Err(cache_core::CacheError::NotNumeric) => {
                    write_buf
                        .extend_from_slice(b"CLIENT_ERROR cannot decrement non-numeric value\r\n");
                }
                Err(e) => {
                    write_mc_cache_error(write_buf, &e, MC_SERVER_ERROR);
                }
            }
            false
        }
        MemcacheCommand::Append { key, data, noreply } => {
            // Memcache append: returns NOT_STORED if key doesn't exist
            match cache.append(key, data) {
                Ok(_) => {
                    if !noreply {
                        write_buf.extend_from_slice(b"STORED\r\n");
                    }
                }
                Err(cache_core::CacheError::KeyNotFound) => {
                    if !noreply {
                        write_buf.extend_from_slice(b"NOT_STORED\r\n");
                    }
                }
                Err(e) => {
                    write_mc_cache_error(write_buf, &e, MC_SERVER_ERROR);
                }
            }
            false
        }
        MemcacheCommand::Prepend { key, data, noreply } => {
            // Memcache prepend: returns NOT_STORED if key doesn't exist
            match cache.prepend(key, data) {
                Ok(_) => {
                    if !noreply {
                        write_buf.extend_from_slice(b"STORED\r\n");
                    }
                }
                Err(cache_core::CacheError::KeyNotFound) => {
                    if !noreply {
                        write_buf.extend_from_slice(b"NOT_STORED\r\n");
                    }
                }
                Err(e) => {
                    write_mc_cache_error(write_buf, &e, MC_SERVER_ERROR);
                }
            }
            false
        }
    };
    (close, None)
}

/// A memcache binary SET or SETQ that carries a CAS value: store only if
/// the key's CAS token is still `cas`, as ASCII `cas` does. Returns the
/// length of the reply written to `buf`; a quiet success writes none.
#[allow(clippy::too_many_arguments)]
fn binary_cas<C: Cache>(
    cache: &C,
    key: &[u8],
    value: &[u8],
    ttl: Option<Duration>,
    cas: u64,
    opcode: Opcode,
    opaque: u32,
    quiet: bool,
    buf: &mut [u8],
) -> usize {
    match cache.cas(key, value, ttl, cas) {
        Ok(true) if quiet => 0,
        Ok(true) => BinaryResponse::encode_stored(buf, opcode, opaque, 0),
        Ok(false) => BinaryResponse::encode_exists(buf, opcode, opaque),
        Err(cache_core::CacheError::KeyNotFound) => {
            BinaryResponse::encode_not_found(buf, opcode, opaque)
        }
        Err(e) => {
            count_set_error();
            encode_binary_cache_error(buf, &e, opcode, opaque)
        }
    }
}

/// The TTL that keeps `key`'s deadline, for a write that replaces its value
/// as memcached's APPEND and INCR do: they keep the item's expiry. `None` if
/// the key is absent. A key with no expiry gets a zero TTL, which stores it
/// without one on the backends that keep such keys.
fn remaining_ttl<C: Cache>(cache: &C, key: &[u8]) -> Option<Option<Duration>> {
    match cache.expiry(key) {
        cache_core::KeyExpiry::Absent => None,
        cache_core::KeyExpiry::Never => Some(Some(Duration::ZERO)),
        cache_core::KeyExpiry::At(at) => {
            let now = cache_core::clock::now_unix_secs();
            (at > now).then(|| Some(Duration::from_secs(u64::from(at - now))))
        }
    }
}

/// How many times [`read_for_cas_update`] reads a key it finds indexed but
/// cannot read, or read but with no expiry, before it takes it as absent.
const READ_ATTEMPTS: usize = 16;

/// `key`'s value and CAS token, and the TTL that keeps its deadline (see
/// [`remaining_ttl`]); `None` if it is absent.
///
/// A write that replaces the key's item can make a read in progress find
/// it gone: on the segment backend a lookup can name the item just
/// replaced, and on the heap the expiry, read after the value, can miss the
/// slot the write freed. The key is then read again while it is still
/// indexed, [`READ_ATTEMPTS`] times at most: answering as if it were absent
/// would refuse a command that finds the new item, with the wrong status.
/// An item that has expired but is still indexed ends the reads too.
fn read_for_cas_update<C: Cache>(
    cache: &C,
    key: &[u8],
) -> Option<(Vec<u8>, u64, Option<Duration>)> {
    for _ in 0..READ_ATTEMPTS {
        match cache.get_with_cas(key) {
            Some((value, token)) => {
                if let Some(ttl) = remaining_ttl(cache, key) {
                    return Some((value, token, ttl));
                }
            }
            None if !cache.contains(key) => return None,
            None => {}
        }
    }
    None
}

/// A memcache binary APPEND or PREPEND that carries a CAS value: add `data`
/// to the value only if the key's CAS token is still `cas`, as memcached
/// does. An absent key answers `Item not stored`, as without a CAS value.
///
/// The value and its token are read, and the result stored with
/// [`Cache::cas`] against that token, so a write in between makes the
/// store refuse: it answers `Key exists`, as memcached does for a token
/// that no longer matches. The item keeps its expiry.
#[allow(clippy::too_many_arguments)]
fn binary_append_cas<C: Cache>(
    cache: &C,
    key: &[u8],
    data: &[u8],
    prepend: bool,
    cas: u64,
    opcode: Opcode,
    opaque: u32,
    buf: &mut [u8],
) -> usize {
    let not_stored = |buf: &mut [u8]| {
        BinaryResponse::encode_error(
            buf,
            opcode,
            opaque,
            memcache_proto::binary::Status::ItemNotStored,
        )
    };
    let Some((current, token, ttl)) = read_for_cas_update(cache, key) else {
        return not_stored(buf);
    };
    if token != cas {
        return BinaryResponse::encode_exists(buf, opcode, opaque);
    }
    let mut value = Vec::with_capacity(current.len() + data.len());
    if prepend {
        value.extend_from_slice(data);
        value.extend_from_slice(&current);
    } else {
        value.extend_from_slice(&current);
        value.extend_from_slice(data);
    }
    match cache.cas(key, &value, ttl, token) {
        Ok(true) => BinaryResponse::encode_stored(buf, opcode, opaque, 0),
        Ok(false) => BinaryResponse::encode_exists(buf, opcode, opaque),
        Err(cache_core::CacheError::KeyNotFound) => not_stored(buf),
        Err(e) => {
            count_set_error();
            encode_binary_cache_error(buf, &e, opcode, opaque)
        }
    }
}

/// A memcache binary INCREMENT or DECREMENT that carries a CAS value:
/// change the counter only if the key's CAS token is still `cas`, as
/// memcached does. The token is compared before the value is parsed, as in
/// memcached, so a stale token answers `Key exists` over a value that is
/// not a number.
///
/// An absent key is created from `initial` as without a CAS value:
/// memcached does not compare the token then. It is created with ADD, so
/// if another client creates the key first the command reads it again and
/// compares the token with that client's item. The counter is stored with
/// [`Cache::cas`] against the token read, and keeps its expiry; if the key
/// is deleted in between it is created again, and if it is written, the
/// token no longer matches.
#[allow(clippy::too_many_arguments)]
fn binary_counter_cas<C: Cache>(
    cache: &C,
    key: &[u8],
    delta: u64,
    initial: u64,
    ttl: Option<Duration>,
    decrement: bool,
    cas: u64,
    opcode: Opcode,
    opaque: u32,
    buf: &mut [u8],
) -> usize {
    // The same arithmetic as the backends' `increment` and `decrement`.
    let apply = |current: u64| {
        if decrement {
            Ok(current.saturating_sub(delta))
        } else {
            current
                .checked_add(delta)
                .ok_or(cache_core::CacheError::Overflow)
        }
    };
    let result = loop {
        let Some((current, token, keep)) = read_for_cas_update(cache, key) else {
            let new = match apply(initial) {
                Ok(new) => new,
                Err(e) => break Err(e),
            };
            match cache.add(key, new.to_string().as_bytes(), ttl) {
                Ok(()) => break Ok(new),
                Err(cache_core::CacheError::KeyExists) => continue,
                Err(e) => break Err(e),
            }
        };
        if token != cas {
            return BinaryResponse::encode_exists(buf, opcode, opaque);
        }
        let Some(current) = std::str::from_utf8(&current)
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
        else {
            break Err(cache_core::CacheError::NotNumeric);
        };
        let new = match apply(current) {
            Ok(new) => new,
            Err(e) => break Err(e),
        };
        match cache.cas(key, new.to_string().as_bytes(), keep, token) {
            Ok(true) => break Ok(new),
            Ok(false) => return BinaryResponse::encode_exists(buf, opcode, opaque),
            Err(cache_core::CacheError::KeyNotFound) => continue,
            Err(e) => break Err(e),
        }
    };
    match result {
        // The counter is the body; the CAS field is 0, as in every reply.
        Ok(new) => BinaryResponse::encode_counter(buf, opcode, opaque, 0, new),
        Err(cache_core::CacheError::NotNumeric) => {
            BinaryResponse::encode_non_numeric(buf, opcode, opaque)
        }
        Err(e) => encode_binary_cache_error(buf, &e, opcode, opaque),
    }
}

/// A memcache binary DELETE or DELETEQ that carries a CAS value: remove
/// the key only if its CAS token is still `cas`, as memcached does. A
/// backend with no [`Cache::delete_cas`] answers `Not supported` and
/// removes nothing.
fn binary_delete_cas<C: Cache>(
    cache: &C,
    key: &[u8],
    cas: u64,
    opcode: Opcode,
    opaque: u32,
    buf: &mut [u8],
) -> usize {
    match cache.delete_cas(key, cas) {
        Ok(true) => BinaryResponse::encode_deleted(buf, opcode, opaque),
        Ok(false) => BinaryResponse::encode_exists(buf, opcode, opaque),
        Err(cache_core::CacheError::KeyNotFound) => {
            BinaryResponse::encode_not_found(buf, opcode, opaque)
        }
        Err(cache_core::CacheError::Unsupported) => BinaryResponse::encode_error(
            buf,
            opcode,
            opaque,
            memcache_proto::binary::Status::NotSupported,
        ),
        Err(e) => encode_binary_cache_error(buf, &e, opcode, opaque),
    }
}

/// Execute a memcache binary request, `request_cas` being the CAS value of
/// its header. It is the same as the command's own `cas` field, except for
/// ADD and ADDQ, whose CAS value memcache-proto 0.0.5 drops: an ADD with a
/// nonzero one runs as memcached runs it, as a CAS (it stores over the item
/// whose token it names, answers `Key exists` for another token and `Key
/// not found` for an absent key).
#[inline]
pub fn execute_memcache_binary_request<C: Cache>(
    cmd: &BinaryCommand<'_>,
    request_cas: u64,
    cache: &C,
    write_buf: &mut BytesMut,
    allow_flush: bool,
    retry_on_eviction: bool,
) -> (bool, Option<PendingSetRetry>) {
    if let BinaryCommand::Add {
        key,
        value,
        expiration,
        opaque,
        ..
    } = cmd
        && request_cas != 0
    {
        SETS.increment();
        write_buf.reserve(256);
        let buf = write_buf.spare_capacity_mut();
        let buf = unsafe { std::slice::from_raw_parts_mut(buf.as_mut_ptr() as *mut u8, buf.len()) };
        let len = binary_cas(
            cache,
            key,
            value,
            memcache_ttl(*expiration),
            request_cas,
            Opcode::Add,
            *opaque,
            false,
            buf,
        );
        unsafe { write_buf.set_len(write_buf.len() + len) };
        return (false, None);
    }
    execute_memcache_binary(cmd, cache, write_buf, allow_flush, retry_on_eviction)
}

/// The CAS value in the header of the memcache binary request that
/// `request` starts, 0 if it is too short to hold one.
pub fn binary_request_cas(request: &[u8]) -> u64 {
    request
        .get(16..24)
        .map_or(0, |cas| u64::from_be_bytes(cas.try_into().unwrap()))
}

/// Execute a Memcache binary protocol command against the cache.
/// Returns true if the connection should be closed.
///
/// An ADD's CAS value is not in [`BinaryCommand::Add`]: a request that
/// may carry one goes through [`execute_memcache_binary_request`].
#[inline]
pub fn execute_memcache_binary<C: Cache>(
    cmd: &BinaryCommand<'_>,
    cache: &C,
    write_buf: &mut BytesMut,
    allow_flush: bool,
    retry_on_eviction: bool,
) -> (bool, Option<PendingSetRetry>) {
    write_buf.reserve(256);
    let buf = write_buf.spare_capacity_mut();
    let buf = unsafe { std::slice::from_raw_parts_mut(buf.as_mut_ptr() as *mut u8, buf.len()) };

    let len = match cmd {
        BinaryCommand::Get { key, opaque } | BinaryCommand::GetK { key, opaque } => {
            GETS.increment();
            let is_getk = matches!(cmd, BinaryCommand::GetK { .. });
            let opaque = *opaque;

            let len = cache.with_value(key, |value| {
                HITS.increment();
                let opcode = if is_getk { Opcode::GetK } else { Opcode::Get };
                if is_getk {
                    BinaryResponse::encode_getk(buf, opcode, opaque, 0, 0, key, value)
                } else {
                    BinaryResponse::encode_get(buf, opcode, opaque, 0, 0, value)
                }
            });

            match len {
                Some(n) => n,
                None => {
                    MISSES.increment();
                    BinaryResponse::encode_not_found(buf, Opcode::Get, opaque)
                }
            }
        }
        BinaryCommand::GetQ { key, opaque } | BinaryCommand::GetKQ { key, opaque } => {
            GETS.increment();
            let is_getkq = matches!(cmd, BinaryCommand::GetKQ { .. });
            let opaque = *opaque;

            let len = cache.with_value(key, |value| {
                HITS.increment();
                let opcode = if is_getkq {
                    Opcode::GetKQ
                } else {
                    Opcode::GetQ
                };
                if is_getkq {
                    BinaryResponse::encode_getk(buf, opcode, opaque, 0, 0, key, value)
                } else {
                    BinaryResponse::encode_get(buf, opcode, opaque, 0, 0, value)
                }
            });

            match len {
                Some(n) => n,
                None => {
                    MISSES.increment();
                    0
                }
            }
        }
        BinaryCommand::Set {
            key,
            value,
            expiration,
            cas,
            opaque,
            ..
        } => {
            SETS.increment();
            let ttl = memcache_ttl(*expiration);

            if *cas != 0 {
                let len = binary_cas(
                    cache,
                    key,
                    value,
                    ttl,
                    *cas,
                    Opcode::Set,
                    *opaque,
                    false,
                    buf,
                );
                unsafe { write_buf.set_len(write_buf.len() + len) };
                return (false, None);
            }

            match cache.set(key, value, ttl) {
                Ok(()) => {
                    let len = BinaryResponse::encode_stored(buf, Opcode::Set, *opaque, 0);
                    unsafe { write_buf.set_len(write_buf.len() + len) };
                }
                Err(e) => {
                    if retry_on_eviction
                        && matches!(
                            e,
                            cache_core::CacheError::OutOfMemory
                                | cache_core::CacheError::HashTableFull
                        )
                    {
                        return (
                            false,
                            Some(PendingSetRetry {
                                key: key.to_vec(),
                                value: value.to_vec(),
                                ttl,
                                opaque: *opaque,
                                quiet: false,
                                condition: SetCondition::None,
                            }),
                        );
                    }
                    count_set_error();
                    let len = if e.is_client_error() {
                        BinaryResponse::encode_invalid_arguments(buf, Opcode::Set, *opaque)
                    } else {
                        BinaryResponse::encode_stored(buf, Opcode::Set, *opaque, 0)
                    };
                    unsafe { write_buf.set_len(write_buf.len() + len) };
                }
            }
            return (false, None);
        }
        BinaryCommand::SetQ {
            key,
            value,
            expiration,
            cas,
            opaque,
            ..
        } => {
            SETS.increment();
            let ttl = memcache_ttl(*expiration);

            if *cas != 0 {
                let len = binary_cas(
                    cache,
                    key,
                    value,
                    ttl,
                    *cas,
                    Opcode::SetQ,
                    *opaque,
                    true,
                    buf,
                );
                unsafe { write_buf.set_len(write_buf.len() + len) };
                return (false, None);
            }

            match cache.set(key, value, ttl) {
                Ok(()) => {}
                Err(e) => {
                    if retry_on_eviction
                        && matches!(
                            e,
                            cache_core::CacheError::OutOfMemory
                                | cache_core::CacheError::HashTableFull
                        )
                    {
                        return (
                            false,
                            Some(PendingSetRetry {
                                key: key.to_vec(),
                                value: value.to_vec(),
                                ttl,
                                opaque: *opaque,
                                quiet: true,
                                condition: SetCondition::None,
                            }),
                        );
                    }
                    count_set_error();
                    if e.is_client_error() {
                        let len =
                            BinaryResponse::encode_invalid_arguments(buf, Opcode::Set, *opaque);
                        unsafe { write_buf.set_len(write_buf.len() + len) };
                    }
                }
            }
            return (false, None);
        }
        BinaryCommand::Add {
            key,
            value,
            expiration,
            opaque,
            ..
        } => {
            SETS.increment();
            let ttl = memcache_ttl(*expiration);

            match cache.add(key, value, ttl) {
                Ok(()) => BinaryResponse::encode_stored(buf, Opcode::Add, *opaque, 0),
                Err(cache_core::CacheError::KeyExists) => {
                    BinaryResponse::encode_exists(buf, Opcode::Add, *opaque)
                }
                Err(e) => {
                    count_set_error();
                    encode_binary_cache_error(buf, &e, Opcode::Add, *opaque)
                }
            }
        }
        BinaryCommand::Replace {
            key,
            value,
            expiration,
            cas,
            opaque,
            ..
        } => {
            SETS.increment();
            let ttl = memcache_ttl(*expiration);

            // As memcached: a REPLACE with a CAS value is a CAS.
            if *cas != 0 {
                binary_cas(
                    cache,
                    key,
                    value,
                    ttl,
                    *cas,
                    Opcode::Replace,
                    *opaque,
                    false,
                    buf,
                )
            } else {
                match cache.replace(key, value, ttl) {
                    Ok(()) => BinaryResponse::encode_stored(buf, Opcode::Replace, *opaque, 0),
                    Err(cache_core::CacheError::KeyNotFound) => {
                        BinaryResponse::encode_not_found(buf, Opcode::Replace, *opaque)
                    }
                    Err(e) => {
                        count_set_error();
                        encode_binary_cache_error(buf, &e, Opcode::Replace, *opaque)
                    }
                }
            }
        }
        BinaryCommand::Append {
            key,
            value,
            cas,
            opaque,
        } => {
            SETS.increment();
            if *cas != 0 {
                binary_append_cas(cache, key, value, false, *cas, Opcode::Append, *opaque, buf)
            } else {
                match cache.append(key, value) {
                    Ok(_) => BinaryResponse::encode_stored(buf, Opcode::Append, *opaque, 0),
                    Err(cache_core::CacheError::KeyNotFound) => BinaryResponse::encode_error(
                        buf,
                        Opcode::Append,
                        *opaque,
                        memcache_proto::binary::Status::ItemNotStored,
                    ),
                    Err(e) => {
                        count_set_error();
                        encode_binary_cache_error(buf, &e, Opcode::Append, *opaque)
                    }
                }
            }
        }
        BinaryCommand::Prepend {
            key,
            value,
            cas,
            opaque,
        } => {
            SETS.increment();
            if *cas != 0 {
                binary_append_cas(cache, key, value, true, *cas, Opcode::Prepend, *opaque, buf)
            } else {
                match cache.prepend(key, value) {
                    Ok(_) => BinaryResponse::encode_stored(buf, Opcode::Prepend, *opaque, 0),
                    Err(cache_core::CacheError::KeyNotFound) => BinaryResponse::encode_error(
                        buf,
                        Opcode::Prepend,
                        *opaque,
                        memcache_proto::binary::Status::ItemNotStored,
                    ),
                    Err(e) => {
                        count_set_error();
                        encode_binary_cache_error(buf, &e, Opcode::Prepend, *opaque)
                    }
                }
            }
        }
        BinaryCommand::Delete { key, cas, opaque } => {
            DELETES.increment();
            if *cas != 0 {
                binary_delete_cas(cache, key, *cas, Opcode::Delete, *opaque, buf)
            } else if cache.delete(key) {
                BinaryResponse::encode_deleted(buf, Opcode::Delete, *opaque)
            } else {
                BinaryResponse::encode_not_found(buf, Opcode::Delete, *opaque)
            }
        }
        // The caller drops a quiet command's success reply; a miss is
        // answered, as memcached answers it.
        BinaryCommand::DeleteQ { key, cas, opaque } => {
            DELETES.increment();
            if *cas != 0 {
                binary_delete_cas(cache, key, *cas, Opcode::DeleteQ, *opaque, buf)
            } else if cache.delete(key) {
                BinaryResponse::encode_deleted(buf, Opcode::DeleteQ, *opaque)
            } else {
                BinaryResponse::encode_not_found(buf, Opcode::DeleteQ, *opaque)
            }
        }
        BinaryCommand::Flush { opaque, .. } => {
            if allow_flush {
                FLUSHES.increment();
                cache.flush();
                BinaryResponse::encode_flushed(buf, *opaque)
            } else {
                // Return "unknown command" error for disabled flush
                BinaryResponse::encode_unknown_command(buf, Opcode::Flush, *opaque)
            }
        }
        BinaryCommand::Noop { opaque } => BinaryResponse::encode_noop(buf, *opaque),
        BinaryCommand::Version { opaque } => {
            BinaryResponse::encode_version(buf, *opaque, b"crucible-server")
        }
        BinaryCommand::Quit { .. } => {
            return (true, None);
        }
        BinaryCommand::Stat { opaque, .. } => BinaryResponse::encode_stat_end(buf, *opaque),
        BinaryCommand::Increment {
            key,
            delta,
            initial,
            expiration,
            cas,
            opaque,
        } => {
            let ttl = memcache_ttl(*expiration);

            if *cas != 0 {
                binary_counter_cas(
                    cache,
                    key,
                    *delta,
                    *initial,
                    ttl,
                    false,
                    *cas,
                    Opcode::Increment,
                    *opaque,
                    buf,
                )
            } else {
                match cache.increment(key, *delta, Some(*initial), ttl) {
                    Ok(new_val) => {
                        // The new counter value is the body, the CAS field 0.
                        BinaryResponse::encode_counter(buf, Opcode::Increment, *opaque, 0, new_val)
                    }
                    Err(cache_core::CacheError::KeyNotFound) => {
                        BinaryResponse::encode_not_found(buf, Opcode::Increment, *opaque)
                    }
                    Err(cache_core::CacheError::NotNumeric) => {
                        BinaryResponse::encode_non_numeric(buf, Opcode::Increment, *opaque)
                    }
                    Err(e) => encode_binary_cache_error(buf, &e, Opcode::Increment, *opaque),
                }
            }
        }
        BinaryCommand::Decrement {
            key,
            delta,
            initial,
            expiration,
            cas,
            opaque,
        } => {
            let ttl = memcache_ttl(*expiration);

            if *cas != 0 {
                binary_counter_cas(
                    cache,
                    key,
                    *delta,
                    *initial,
                    ttl,
                    true,
                    *cas,
                    Opcode::Decrement,
                    *opaque,
                    buf,
                )
            } else {
                match cache.decrement(key, *delta, Some(*initial), ttl) {
                    Ok(new_val) => {
                        // The new counter value is the body, the CAS field 0.
                        BinaryResponse::encode_counter(buf, Opcode::Decrement, *opaque, 0, new_val)
                    }
                    Err(cache_core::CacheError::KeyNotFound) => {
                        BinaryResponse::encode_not_found(buf, Opcode::Decrement, *opaque)
                    }
                    Err(cache_core::CacheError::NotNumeric) => {
                        BinaryResponse::encode_non_numeric(buf, Opcode::Decrement, *opaque)
                    }
                    Err(e) => encode_binary_cache_error(buf, &e, Opcode::Decrement, *opaque),
                }
            }
        }
        _ => {
            // Unsupported commands — respond with error so clients don't hang.
            BinaryResponse::encode_unknown_command(buf, Opcode::Noop, cmd.opaque())
        }
    };

    if len > 0 {
        unsafe { write_buf.set_len(write_buf.len() + len) };
    }
    (false, None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// RESP APPENDs from 4 threads to one absent key each land once: the
    /// key is created by one of them and the others append to it.
    fn concurrent_appends_to_an_absent_key_all_land(cache: &impl Cache) {
        const THREADS: usize = 4;
        const ROUNDS: usize = 20_000;
        let start = Barrier::new(THREADS + 1);
        let end = Barrier::new(THREADS + 1);
        // Counted, and asserted after the threads end: a thread that panicked
        // would leave the others waiting at the barrier.
        let refused = AtomicUsize::new(0);
        let key = |round: usize| format!("key-{round}").into_bytes();
        let mut wrong = 0;
        std::thread::scope(|s| {
            for t in 0..THREADS {
                let (start, end, refused, key) = (&start, &end, &refused, &key);
                s.spawn(move || {
                    let mut buf = BytesMut::new();
                    let mut version = RespVersion::Resp2;
                    let value = [b'a' + t as u8];
                    for round in 0..ROUNDS {
                        start.wait();
                        let key = key(round);
                        let cmd = RespCommand::Append {
                            key: &key,
                            value: &value,
                        };
                        buf.clear();
                        execute_resp(&cmd, cache, &mut buf, &mut version, false, false);
                        if !buf.starts_with(b":") {
                            refused.fetch_add(1, Ordering::Relaxed);
                        }
                        end.wait();
                    }
                });
            }
            for round in 0..ROUNDS {
                start.wait();
                end.wait();
                let mut value = cache
                    .get(&key(round))
                    .map(|v| v.value().to_vec())
                    .unwrap_or_default();
                value.sort_unstable();
                if value != b"abcd" {
                    wrong += 1;
                }
                cache.delete(&key(round));
            }
        });
        assert_eq!(refused.into_inner(), 0, "APPENDs answered with an error");
        assert_eq!(wrong, 0, "{wrong} of {ROUNDS} rounds lost an APPEND");
    }

    #[test]
    fn resp_appends_to_an_absent_key_all_land_on_heap() {
        let cache = heap_cache::HeapCache::builder()
            .memory_limit(64 * 1024 * 1024)
            .hashtable_power(16)
            .build()
            .unwrap();
        concurrent_appends_to_an_absent_key_all_land(&cache);
    }

    #[test]
    fn resp_appends_to_an_absent_key_all_land_on_slab() {
        let cache = slab_cache::SlabCache::builder()
            .heap_size(64 * 1024 * 1024)
            .hashtable_power(16)
            .build()
            .unwrap();
        concurrent_appends_to_an_absent_key_all_land(&cache);
    }

    #[test]
    fn resp_appends_to_an_absent_key_all_land_on_segment() {
        let cache = segcache::SegCache::builder()
            .heap_size(64 * 1024 * 1024)
            .hashtable_power(16)
            .build()
            .unwrap();
        concurrent_appends_to_an_absent_key_all_land(&cache);
    }
}
