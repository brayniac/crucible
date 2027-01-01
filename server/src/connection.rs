//! Per-connection state for the cache server.

use bytes::{Bytes, BytesMut};
use cache_core::{Cache, CacheError, SegmentReservation, SetReservation, ValueRef};
/// Trait for receive buffer access.
///
/// Provides a unified interface for accessing received data.
pub trait RecvBuf {
    /// Get a contiguous slice of all available data.
    fn as_slice(&self) -> &[u8];

    /// Get the number of bytes available.
    fn len(&self) -> usize;

    /// Check if the buffer is empty.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Mark `n` bytes as consumed.
    fn consume(&mut self, n: usize);

    /// Get the current buffer capacity.
    fn capacity(&self) -> usize;

    /// Shrink the buffer if it has grown too large.
    fn shrink_if_oversized(&mut self);
}

/// Adapter that wraps a `&[u8]` slice as a `RecvBuf`.
///
/// Used with ringline's `on_data` callback. Tracks consumed bytes
/// so the caller can return the consumed count.
pub struct SliceRecvBuf<'a> {
    data: &'a [u8],
    consumed: usize,
}

impl<'a> SliceRecvBuf<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        SliceRecvBuf { data, consumed: 0 }
    }

    pub fn consumed(&self) -> usize {
        self.consumed
    }
}

impl RecvBuf for SliceRecvBuf<'_> {
    fn as_slice(&self) -> &[u8] {
        &self.data[self.consumed..]
    }

    fn len(&self) -> usize {
        self.data.len() - self.consumed
    }

    fn consume(&mut self, n: usize) {
        self.consumed += n;
    }

    fn capacity(&self) -> usize {
        self.data.len()
    }

    fn shrink_if_oversized(&mut self) {
        // No-op: the underlying slice is borrowed from ringline's accumulator
    }
}
use memcache_proto::binary::{
    BINARY_STREAMING_THRESHOLD, BinaryParseProgress, REQUEST_MAGIC, parse_binary_streaming,
};
use memcache_proto::{
    ParseOptions as MemcacheParseOptions, ParseProgress as MemcacheParseProgress,
    STREAMING_THRESHOLD as MEMCACHE_STREAMING_THRESHOLD,
    parse_streaming as parse_memcache_streaming,
};
use resp_proto::{
    Command as RespCommand, ParseOptions, ParseProgress, STREAMING_THRESHOLD, parse_streaming,
};
use std::collections::VecDeque;
use std::time::Duration;

use crate::execute::{
    PendingSetRetry, RespVersion, SetCondition, binary_request_cas, execute_memcache,
    execute_memcache_binary_request, execute_memcache_get_keys, execute_resp,
};
use crate::metrics::PROTOCOL_ERRORS;

/// Minimum value size for the zero-copy send queue path.
/// Values below this threshold are copied into `write_buf` to avoid queue overhead.
const ZERO_COPY_MIN_VALUE_SIZE: usize = 1024;

/// Protocol type detected for a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DetectedProtocol {
    Unknown,
    Resp,
    MemcacheAscii,
    MemcacheBinary,
}

/// State for streaming receive of large SET values.
///
/// When a SET command with a large value (>= STREAMING_THRESHOLD) is parsed,
/// we reserve space and receive directly into it, avoiding the need for a
/// growing coalesce buffer.
enum StreamingState {
    /// Normal mode - parse complete commands
    None,
    /// Draining the value of a refused SET.
    /// We need to consume `remaining` bytes before resuming.
    Draining {
        /// Bytes remaining to drain, including the trailing CRLF for RESP and
        /// memcache ASCII
        remaining: usize,
        /// RESP SET option arguments after the value still to discard
        options: usize,
    },
    /// Receiving value data directly into segment memory (true zero-copy) - RESP protocol
    ReceivingSegment {
        /// Reservation for segment memory
        reservation: SegmentReservation,
        /// Bytes received so far
        received: usize,
    },
    /// Receiving value data into Vec buffer (one extra copy) - RESP protocol:
    /// a SET the backend has no segment reservation for, and every SET with
    /// options, which follow the value and are parsed once it has arrived
    ReceivingVec {
        /// Pre-allocated buffer for the value
        reservation: SetReservation,
        /// Bytes received so far
        received: usize,
        /// Option arguments after the value (EX, PX, NX, XX and their values)
        options: usize,
    },
    /// Receiving value data into segment for memcache ASCII protocol
    MemcacheAsciiSegment {
        /// Reservation for segment memory
        reservation: SegmentReservation,
        /// Bytes received so far
        received: usize,
        /// Whether to suppress the response
        noreply: bool,
    },
    /// Receiving value data into Vec for memcache ASCII protocol (fallback)
    MemcacheAsciiVec {
        /// Pre-allocated buffer for the value
        reservation: SetReservation,
        /// Bytes received so far
        received: usize,
        /// Whether to suppress the response
        noreply: bool,
    },
    /// Receiving value data into segment for memcache binary protocol
    MemcacheBinarySegment {
        /// Reservation for segment memory
        reservation: SegmentReservation,
        /// Bytes received so far
        received: usize,
        /// Original opcode for response
        opcode: memcache_proto::binary::Opcode,
        /// Opaque value for response
        opaque: u32,
    },
    /// Receiving value data into a Vec for memcache binary protocol: a SET
    /// the backend has no segment reservation for, and every ADD, REPLACE,
    /// APPEND and PREPEND, which run once the value has arrived
    MemcacheBinaryVec {
        /// Pre-allocated buffer for the value
        reservation: SetReservation,
        /// Bytes received so far
        received: usize,
        /// Original opcode for response
        opcode: memcache_proto::binary::Opcode,
        /// Opaque value for response
        opaque: u32,
        /// The request's expiration field, as the client sent it
        expiration: u32,
        /// The request's CAS field. A SET with one runs as a CAS, so it is
        /// received here rather than into a reservation.
        cas: u64,
    },
}

/// Whether the memcache ASCII command line at the start of `data` is a
/// `gets`, not a `get`. memcache-proto parses both, with two or more keys,
/// as `Command::Gets`, and takes the command only from the line's first
/// bytes, exactly `get`, `GET`, `gets` or `GETS` then a space: no space
/// comes before it. A command run again after a disk read is parsed again
/// from its own bytes, so it is told apart the same way.
fn memcache_line_is_gets(data: &[u8]) -> bool {
    matches!(data.get(..5), Some(b"gets " | b"GETS "))
}

/// Info saved when a GET hits a committed disk segment and needs async I/O.
///
/// The handler uses this to submit an io_uring read and build the response
/// when the read completes.
pub struct PendingDiskReadInfo {
    /// Disk read parameters from the cache layer.
    pub params: cache_core::DiskReadParams,
    /// The key the read is for. The index matched it by tag and recorded key
    /// hash, not by the key bytes, which are only on disk, so the item the
    /// read returns must be checked against it.
    pub key: Vec<u8>,
    /// Protocol context for building the response on completion.
    pub response_ctx: crate::disk_io::DiskReadResponseCtx,
    /// The GET's request bytes. If the item read holds another key, the GET
    /// runs again with that key recorded, and its lookup skips the entry.
    pub command: Vec<u8>,
}

/// A command waiting on a disk read before it can finish.
pub(crate) enum Suspended {
    /// A complete command's request bytes. It met an entry whose key is only
    /// on disk (`KeyMemo::unresolved`); its response was discarded, and it
    /// runs again once that key is read.
    Command(Vec<u8>),
    /// A streamed SET whose commit returned `KeyUnresolved`. The reservation
    /// is committed again once the key is read.
    Commit {
        reservation: SegmentReservation,
        reply: CommitReply,
    },
    /// A large SET received into a buffer, because the cache gave it no
    /// segment, whose store returned `KeyUnresolved`. The value is stored
    /// again once the key is read.
    BufferedCommit {
        reservation: SetReservation,
        reply: CommitReply,
    },
    /// A large RESP SET with options, received into a buffer, whose store
    /// returned `KeyUnresolved`. It runs again once the key is read.
    BufferedSet {
        reservation: SetReservation,
        options: SetOptions,
    },
    /// A stored write whose duplicate resolution is pending
    /// (`KeyMemo::pending_resolve`). Its response is written; no further
    /// command runs until `Cache::resolve_key` leaves nothing pending.
    Resolve,
}

/// The response a large SET's commit writes.
pub(crate) enum CommitReply {
    Resp,
    MemcacheAscii {
        noreply: bool,
    },
    MemcacheBinary {
        opcode: memcache_proto::binary::Opcode,
        opaque: u32,
    },
}

/// The options of a RESP SET, parsed after its value.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct SetOptions {
    ex: Option<u64>,
    px: Option<u64>,
    nx: bool,
    xx: bool,
}

/// How far a run of RESP bulk strings, or a request made of them, has
/// arrived.
#[derive(Debug, PartialEq, Eq)]
enum OptionsScan {
    /// More bytes are needed.
    Incomplete,
    /// It ends this many bytes into the data.
    Complete(usize),
    /// The bytes are not such a run or request, or exceed a limit.
    Malformed,
}

/// Find the end of `count` RESP bulk strings at the start of `data`, each no
/// longer than `max_len`.
fn scan_bulk_strings(data: &[u8], count: usize, max_len: usize) -> OptionsScan {
    // The bytes after `$` that can hold a valid length and its `\r`: no
    // more than 20 digits.
    const MAX_LEN_LINE: usize = 21;
    let mut pos = 0;
    for _ in 0..count {
        let Some(&first) = data.get(pos) else {
            return OptionsScan::Incomplete;
        };
        if first != b'$' {
            return OptionsScan::Malformed;
        }
        let digits = &data[pos + 1..];
        let Some(cr) = digits.iter().take(MAX_LEN_LINE).position(|&b| b == b'\r') else {
            return if digits.len() >= MAX_LEN_LINE {
                OptionsScan::Malformed
            } else {
                OptionsScan::Incomplete
            };
        };
        // The whole line is waited for before its length is judged, so a bad
        // length ended by `\r\n` within 20 bytes gets the same reply wherever
        // a read ends.
        match digits.get(cr + 1) {
            None => return OptionsScan::Incomplete,
            Some(b'\n') => {}
            Some(_) => return OptionsScan::Malformed,
        }
        let Some(len) = std::str::from_utf8(&digits[..cr])
            .ok()
            .filter(|d| !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|d| d.parse::<usize>().ok())
            .filter(|&len| len <= max_len)
        else {
            return OptionsScan::Malformed;
        };
        pos += 1 + cr + 2 + len;
        match data.get(pos..pos + 2) {
            None => return OptionsScan::Incomplete,
            Some(b"\r\n") => pos += 2,
            Some(_) => return OptionsScan::Malformed,
        }
    }
    OptionsScan::Complete(pos)
}

/// Parse the option arguments of a SET, `bytes`, `count` bulk strings, as a
/// SET with a value under the streaming threshold would be, so that a large
/// SET gets the same options and the same errors, once all of its option
/// arguments have arrived.
fn parse_set_options(
    count: usize,
    bytes: &[u8],
    parse_options: &ParseOptions,
) -> Result<SetOptions, resp_proto::ParseError> {
    let mut request = format!("*{}\r\n$3\r\nSET\r\n$0\r\n\r\n$0\r\n\r\n", count + 3).into_bytes();
    request.extend_from_slice(bytes);
    match RespCommand::parse_with_options(&request, parse_options) {
        Ok((RespCommand::Set { ex, px, nx, xx, .. }, _)) => Ok(SetOptions { ex, px, nx, xx }),
        Ok(_) | Err(resp_proto::ParseError::Incomplete) => Err(resp_proto::ParseError::Protocol(
            "invalid SET options".to_string(),
        )),
        Err(e) => Err(e),
    }
}

/// Where the RESP request at the start of `data` ends, found from its
/// framing alone — an array of bulk strings, each no longer than `max_len` —
/// whether or not the command it holds is valid. `Malformed` is any other
/// byte stream: not such an array, more than the parser's limit of 2^20
/// elements, or a bulk string longer than `max_len`. Inline commands and
/// negative array lengths, which Redis accepts, are `Malformed` too.
fn framed_request_len(data: &[u8], max_len: usize) -> OptionsScan {
    let Some(rest) = data.strip_prefix(b"*") else {
        return if data.is_empty() {
            OptionsScan::Incomplete
        } else {
            OptionsScan::Malformed
        };
    };
    let digits = rest.iter().take_while(|b| b.is_ascii_digit()).count();
    // 2^20, the parser's element limit, has 7 digits.
    if digits > 7 {
        return OptionsScan::Malformed;
    }
    match (rest.get(digits), rest.get(digits + 1)) {
        _ if digits == 0 && !rest.is_empty() => return OptionsScan::Malformed,
        (None, _) | (Some(b'\r'), None) => return OptionsScan::Incomplete,
        (Some(b'\r'), Some(b'\n')) => {}
        _ => return OptionsScan::Malformed,
    }
    let count = rest[..digits]
        .iter()
        .fold(0, |n, &b| n * 10 + usize::from(b - b'0'));
    if count > 1024 * 1024 {
        return OptionsScan::Malformed;
    }
    let header = 1 + digits + 2;
    match scan_bulk_strings(&data[header..], count, max_len) {
        OptionsScan::Complete(end) => OptionsScan::Complete(header + end),
        scan => scan,
    }
}

/// The number of elements in the RESP array that starts `data`, whose header
/// is well formed.
fn resp_array_len(data: &[u8]) -> usize {
    data[1..]
        .iter()
        .take_while(|b| b.is_ascii_digit())
        .fold(0, |n, &b| n * 10 + usize::from(b - b'0'))
}

/// What [`scan_resp_args`] found of the request at the start of a read.
#[derive(Debug, PartialEq, Eq)]
enum ArgScan<'a, const N: usize> {
    /// More bytes are needed.
    Incomplete,
    /// The request ends this many bytes into the data. `args` is `None` when
    /// the request does not have exactly `N` arguments after its name.
    Complete {
        args: Option<[&'a [u8]; N]>,
        consumed: usize,
    },
    /// The bytes are not an array of bulk strings.
    Malformed,
}

/// Whether the arguments of a FLUSHALL or FLUSHDB request of `count`
/// elements are ones Redis accepts: none, or one of `ASYNC` and `SYNC` in
/// any case. `arg` is its one argument, `None` unless `count` is 2. Either
/// way the flush is the same.
fn flush_args_valid(arg: Option<[&[u8]; 1]>, count: usize) -> bool {
    match arg {
        Some([arg]) => arg.eq_ignore_ascii_case(b"ASYNC") || arg.eq_ignore_ascii_case(b"SYNC"),
        None => count == 1,
    }
}

/// The command name a `TTL` or `PTTL` reply is for, or `None` for any other
/// name: `Some(true)` for `PTTL`, whose reply is in milliseconds.
fn ttl_command(name: &str) -> Option<bool> {
    if name.eq_ignore_ascii_case("pttl") {
        Some(true)
    } else if name.eq_ignore_ascii_case("ttl") {
        Some(false)
    } else {
        None
    }
}

/// The command name an `EXPIRE` or `PEXPIRE` reply is for, or `None` for any
/// other name: `Some(true)` for `PEXPIRE`, whose time is in milliseconds.
fn expire_command(name: &str) -> Option<bool> {
    if name.eq_ignore_ascii_case("pexpire") {
        Some(true)
    } else if name.eq_ignore_ascii_case("expire") {
        Some(false)
    } else {
        None
    }
}

/// Parse `bytes` as Redis parses an integer argument: optional `-`, then
/// decimal digits with no leading zero (`0` alone excepted), nothing else,
/// within an i64. So `+5`, `05`, `-0` and ` 5` are refused, as Redis
/// refuses them.
fn parse_resp_integer(bytes: &[u8]) -> Option<i64> {
    if bytes == b"0" {
        return Some(0);
    }
    let (negative, digits) = match bytes.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, bytes),
    };
    if !matches!(digits.first(), Some(b'1'..=b'9')) || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    // Accumulated negative, so that i64::MIN parses.
    digits
        .iter()
        .try_fold(0i64, |n, &d| {
            n.checked_mul(10)?.checked_sub(i64::from(d - b'0'))
        })
        .and_then(|n| if negative { Some(n) } else { n.checked_neg() })
}

/// Read the RESP request at the start of `data`, an array of bulk strings,
/// as a command name and its `N` arguments, each bulk string no longer than
/// `max_len`. `Command::parse` has already read its array header and command
/// name.
fn scan_resp_args<const N: usize>(data: &[u8], max_len: usize) -> ArgScan<'_, N> {
    // `*`, the count, `\r\n`. `Command::parse` accepts a count of up to 19
    // digits, leading zeros among them, and no more than 2^20: the line it
    // read is found however many zeros it holds. A shorter scan answered
    // nothing to such a request, and waited for ever.
    let Some(cr) = data.iter().take(1 + 19 + 1).position(|&b| b == b'\r') else {
        return ArgScan::Incomplete;
    };
    let Some(count) = std::str::from_utf8(&data[1..cr])
        .ok()
        .and_then(|d| d.parse::<usize>().ok())
    else {
        return ArgScan::Malformed;
    };
    let header = cr + 2;
    let Some(elements) = data.get(header..) else {
        return ArgScan::Incomplete;
    };
    let end = match scan_bulk_strings(elements, count, max_len) {
        OptionsScan::Incomplete => return ArgScan::Incomplete,
        OptionsScan::Malformed => return ArgScan::Malformed,
        OptionsScan::Complete(end) => end,
    };
    let args = (count == N + 1).then(|| {
        // Every bulk string is well formed: walk each one's length line,
        // collecting the arguments after the name.
        let mut args = [&[][..]; N];
        let mut pos = 0;
        for arg in [None].into_iter().chain(args.iter_mut().map(Some)) {
            let line = &elements[pos + 1..];
            let cr = line.iter().position(|&b| b == b'\r').unwrap();
            let len: usize = std::str::from_utf8(&line[..cr]).unwrap().parse().unwrap();
            let start = pos + 1 + cr + 2;
            if let Some(arg) = arg {
                *arg = &elements[start..start + len];
            }
            pos = start + len + 2;
        }
        args
    });
    ArgScan::Complete {
        args,
        consumed: header + end,
    }
}

/// Write the reply to `TTL` (`millis` false) or `PTTL` (`millis` true) for a
/// key whose expiry is `expiry`, at `now_us` microseconds since the Unix
/// epoch: -2 if the key is absent, -1 if it has no expiry, else the time left.
///
/// The time left is rounded down, so it never runs past the moment the
/// backend stops serving the key for its expiry. The backend's expiry checks
/// read a clock of whole seconds, the coarse realtime clock, which never
/// reads ahead of the realtime clock `now_us` is read from: the key is
/// served until that clock reaches the deadline, which is no sooner than
/// the realtime clock reaches it. A key whose deadline the realtime clock
/// has passed, while the coarse clock has not yet reached it, answers 0.
fn write_ttl_reply(
    write_buf: &mut BytesMut,
    expiry: cache_core::KeyExpiry,
    millis: bool,
    now_us: u64,
) {
    let left: i64 = match expiry {
        cache_core::KeyExpiry::Absent => -2,
        cache_core::KeyExpiry::Never => -1,
        cache_core::KeyExpiry::At(at) => {
            let us = (u64::from(at) * 1_000_000).saturating_sub(now_us);
            (if millis { us / 1000 } else { us / 1_000_000 }) as i64
        }
    };
    write_buf.extend_from_slice(b":");
    write_buf.extend_from_slice(itoa::Buffer::new().format(left).as_bytes());
    write_buf.extend_from_slice(b"\r\n");
}

/// Microseconds since the Unix epoch on the realtime clock.
fn unix_now_us() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as u64)
}

/// What [`Connection::run_ttl_command`] did.
enum TtlRun {
    /// It ran, and [`Connection::finish_command`] finished it so.
    Ran(Finished),
    /// The request has not all arrived; nothing was consumed.
    Incomplete,
    /// The request is not an array of bulk strings; nothing was consumed.
    Malformed,
}

/// What [`Connection::finish_command`] did with a command.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Finished {
    Done,
    Discarded,
    Resolve,
}

/// Response lengths at the start of a command, so its response can be
/// discarded if it suspends.
#[derive(Clone, Copy)]
struct Checkpoint {
    write_len: usize,
    queue_len: usize,
}

/// Per-connection state for the cache server.
///
/// The connection no longer owns a read buffer - instead, data is accessed
/// directly from the driver's receive buffer via `process_from()`.
/// This enables zero-copy parsing when data fits in a single kernel buffer.
pub struct Connection {
    write_buf: BytesMut,
    write_pos: usize,
    /// Ordered queue of owned send buffers for zero-copy GET responses.
    /// Drained before `write_buf` in the send path.
    send_queue: VecDeque<Bytes>,
    /// Byte progress into the front entry of `send_queue`.
    send_offset: usize,
    /// Total unsent bytes across all `send_queue` entries (for backpressure).
    send_queue_bytes: usize,
    protocol: DetectedProtocol,
    should_close: bool,
    resp_version: RespVersion,
    /// Parse options for RESP protocol (controls max value size, etc.)
    resp_parse_options: ParseOptions,
    /// Parse options for memcache ASCII protocol
    memcache_parse_options: MemcacheParseOptions,
    /// State for streaming receive of large SET values
    streaming_state: StreamingState,
    /// Whether flush commands are allowed on this connection
    allow_flush: bool,
    /// When set, a disk read is pending for this connection.
    /// The handler must submit an io_uring read and resume processing
    /// when it completes.
    pub(crate) pending_disk_read: Option<PendingDiskReadInfo>,
    /// Keys read from disk for the command in progress. The handler installs
    /// it with `cache_core::with_key_memo` around every call into
    /// `process_from` and [`Connection::resume`].
    pub(crate) key_memo: std::rc::Rc<cache_core::KeyMemo>,
    /// A command waiting on a disk read; see [`Suspended`].
    pub(crate) suspended: Option<Suspended>,
    /// Saved SET parameters awaiting eviction retry (async handler only).
    pub(crate) pending_retry: Option<PendingSetRetry>,
    /// Whether this connection should signal SET eviction failures for retry
    /// instead of silently dropping. Enabled for the async handler.
    retry_on_eviction: bool,
}

/// Whether `line` is a memcache ASCII command that a value follows. Pass one
/// line only: a blank one must not take its verb from the line after it.
fn starts_with_storage_command(line: &[u8]) -> bool {
    let verb = line
        .trim_ascii_start()
        .split(|b| b.is_ascii_whitespace())
        .next()
        .unwrap_or_default();
    [
        &b"set"[..],
        b"add",
        b"replace",
        b"append",
        b"prepend",
        b"cas",
        b"ms",
    ]
    .iter()
    .any(|v| verb.eq_ignore_ascii_case(v))
}

/// Whether `b` is an ASCII control byte. The memcache protocol document
/// forbids them in a key (memcached itself does not check), and a command
/// line holds none but the CRLF that ends it.
#[inline]
fn is_control_byte(b: u8) -> bool {
    b < 0x20 || b == 0x7f
}

/// The length of the command line at the start of `data`, without its CRLF,
/// if the line holds no control byte; `None` if it holds one. Pass data the
/// parser read a command from: it starts with a whole line. The parser ends a
/// line only at CRLF, so a line with a bare LF in it holds what memcached
/// reads as two lines; such a line must not run, and a key with any control
/// byte in it must not be stored, since the `VALUE` line of a later `get`
/// would repeat it.
#[inline]
fn clean_command_line_len(data: &[u8]) -> Option<usize> {
    let end = first_control_byte(data)?;
    (data.get(end..end + 2) == Some(&b"\r\n"[..])).then_some(end)
}

/// The position of the first control byte in `data` (see
/// [`is_control_byte`]). Eight bytes are tested at a time: this runs on every
/// memcache ASCII command line.
#[inline]
fn first_control_byte(data: &[u8]) -> Option<usize> {
    const ONES: u64 = u64::from_ne_bytes([0x01; 8]);
    const HIGH: u64 = u64::from_ne_bytes([0x80; 8]);
    let (chunks, rest) = data.as_chunks::<8>();
    let mut at = 0;
    for chunk in chunks {
        let w = u64::from_le_bytes(*chunk);
        // The high bit of each byte below 0x20, and of each byte equal to
        // 0x7f. A borrow can also set it in a byte after one that matched,
        // never before, so the lowest bit set is the first match.
        let below = w.wrapping_sub(ONES * 0x20) & !w & HIGH;
        let del = w ^ (ONES * 0x7f);
        let del = del.wrapping_sub(ONES) & !del & HIGH;
        let found = below | del;
        if found != 0 {
            return Some(at + (found.trailing_zeros() / 8) as usize);
        }
        at += 8;
    }
    rest.iter()
        .position(|&b| is_control_byte(b))
        .map(|p| at + p)
}

/// Whether the command line at the start of `data`, an incomplete command,
/// holds a control byte other than the CRLF that ends it, or a CR at the end
/// of `data`, which may be the start of one. Such a line is refused once the
/// command is complete; this refuses it without waiting for a value, or for
/// a CRLF that a client at the wrong port, such as a TLS client, may never
/// send.
fn incomplete_command_has_control_byte(data: &[u8]) -> bool {
    first_control_byte(data).is_some_and(|at| {
        let rest = &data[at..];
        rest != b"\r" && !rest.starts_with(b"\r\n")
    })
}

/// Whether `line`, a command line that parsed as a memcache command, is an
/// HTTP request line: its verb starts with an upper-case letter, as an HTTP
/// method does, and its last token starts with `HTTP/`. memcached closes the
/// connection on such a line, because its verbs are lower case and it knows
/// no upper-case one; the parser takes `GET` and `DELETE` as `get` and
/// `delete`.
#[inline]
fn is_parsed_http_request_line(line: &[u8]) -> bool {
    line.first().is_some_and(|b| b.is_ascii_uppercase())
        && line
            .rsplit(|&b| b == b' ')
            .next()
            .is_some_and(|last| last.starts_with(b"HTTP/"))
}

/// Whether `line`, a command line the parser refused, is an HTTP request line
/// or a `Host` header. An HTTP client is at the wrong port, and nothing that
/// it sends may run as a command. The header is needed for a request whose
/// line the parser refuses for another reason than its last token; a request
/// line that parses is refused by [`is_parsed_http_request_line`] before it
/// runs.
fn is_http_line(line: &[u8]) -> bool {
    line.rsplit(|&b| b == b' ')
        .next()
        .is_some_and(|last| last.starts_with(b"HTTP/"))
        || line
            .get(..5)
            .is_some_and(|name| name.eq_ignore_ascii_case(b"host:"))
}

/// Whether the command line at the start of `data` ends with `noreply`.
fn command_line_has_noreply(data: &[u8]) -> bool {
    let end = data
        .windows(2)
        .position(|w| w == b"\r\n")
        .unwrap_or(data.len());
    data[..end]
        .split(|b| b.is_ascii_whitespace())
        .rfind(|token| !token.is_empty())
        .is_some_and(|token| token == b"noreply" || token == b"NOREPLY")
}

/// The most a request header can say extras and key take: a 255-byte extras
/// field and a key of 65,535 bytes.
const MAX_BINARY_EXTRAS_AND_KEY: usize = u8::MAX as usize + u16::MAX as usize;

/// Whether `data` starts a memcache binary request that is not a storage
/// command and whose body is longer than extras and key can be. Such a
/// request cannot be valid, and the parser would wait for its whole body. A
/// storage command's value is bounded by `max_value_size`, which the parser
/// and the streaming path apply.
fn binary_body_is_too_long(data: &[u8]) -> bool {
    use memcache_proto::binary::{HEADER_SIZE, Opcode};
    if data.len() < HEADER_SIZE {
        return false;
    }
    let storage = matches!(
        Opcode::from_u8(data[1]),
        Some(
            Opcode::Set
                | Opcode::SetQ
                | Opcode::Add
                | Opcode::AddQ
                | Opcode::Replace
                | Opcode::ReplaceQ
                | Opcode::Append
                | Opcode::AppendQ
                | Opcode::Prepend
                | Opcode::PrependQ
        )
    );
    let body = u32::from_be_bytes([data[8], data[9], data[10], data[11]]) as usize;
    !storage && body > MAX_BINARY_EXTRAS_AND_KEY
}

/// The request bytes of an ADD, REPLACE, APPEND, PREPEND, or SET with a CAS
/// value, whose value was received into `request`.
fn binary_value_request(
    request: &SetReservation,
    opcode: memcache_proto::binary::Opcode,
    opaque: u32,
    expiration: u32,
    cas: u64,
) -> Vec<u8> {
    use memcache_proto::binary::Opcode;
    let extras: &[u8] = if matches!(
        opcode,
        Opcode::Append | Opcode::AppendQ | Opcode::Prepend | Opcode::PrependQ
    ) {
        &[]
    } else {
        &[0; 8]
    };
    let key = request.key();
    let value = request.value();
    let body = extras.len() + key.len() + value.len();
    let mut bytes = Vec::with_capacity(24 + body);
    bytes.push(memcache_proto::binary::REQUEST_MAGIC);
    bytes.push(opcode as u8);
    bytes.extend_from_slice(&(key.len() as u16).to_be_bytes());
    bytes.push(extras.len() as u8);
    bytes.extend_from_slice(&[0, 0, 0]);
    bytes.extend_from_slice(&(body as u32).to_be_bytes());
    bytes.extend_from_slice(&opaque.to_be_bytes());
    bytes.extend_from_slice(&cas.to_be_bytes());
    if !extras.is_empty() {
        bytes.extend_from_slice(&[0; 4]);
        bytes.extend_from_slice(&expiration.to_be_bytes());
    }
    bytes.extend_from_slice(key);
    bytes.extend_from_slice(value);
    bytes
}

/// Append one memcache-binary reply that carries no value, encoded by `encode`.
///
/// `encode` gets a buffer that holds a header and any status message, and
/// returns the length it wrote.
fn push_binary_reply(write_buf: &mut BytesMut, encode: impl FnOnce(&mut [u8]) -> usize) {
    /// The header is 24 bytes and the longest status message is under 40.
    const MAX_LEN: usize = 64;
    let start = write_buf.len();
    write_buf.resize(start + MAX_LEN, 0);
    let len = encode(&mut write_buf[start..]);
    write_buf.truncate(start + len);
}

/// Redis's reply to a request whose arguments do not parse, where
/// `resp_proto`'s error text differs from it: a wrong number of arguments
/// names the command as Redis does, and an argument that is not an integer
/// answers Redis's integer error. `None` for any other error.
fn redis_argument_error(e: &resp_proto::ParseError) -> Option<Vec<u8>> {
    match e {
        // The message starts with the command's name, such as "HSET
        // requires key and field-value pairs".
        resp_proto::ParseError::WrongArity(msg) => {
            let name = msg.split(' ').next().unwrap_or_default();
            Some(
                format!(
                    "-ERR wrong number of arguments for '{}' command\r\n",
                    name.to_ascii_lowercase()
                )
                .into_bytes(),
            )
        }
        // The count of LPOP, RPOP, SPOP and SRANDMEMBER. Redis answers this
        // for the first three; for SRANDMEMBER it answers the integer error.
        resp_proto::ParseError::Protocol(msg)
            if msg == "invalid count value" || msg == "invalid UTF-8 in count" =>
        {
            Some(b"-ERR value is out of range, must be positive\r\n".to_vec())
        }
        resp_proto::ParseError::Protocol(msg)
            if ["delta", "increment", "index", "start", "stop", "TTL"]
                .iter()
                .any(|arg| {
                    *msg == format!("invalid {arg} value")
                        || *msg == format!("invalid UTF-8 in {arg}")
                }) =>
        {
            Some(crate::execute::RESP_ERR_NOT_INTEGER.to_vec())
        }
        _ => None,
    }
}

/// `text` from a client, made safe to put in a one-line error reply: cut to
/// 128 bytes, and each control character, CR and LF among them, replaced by
/// a space. Text that is not UTF-8 is replaced as `from_utf8_lossy` does.
/// The proxy's `client_text` in `proxy/src/framing.rs` does the same.
fn client_text(text: &[u8]) -> String {
    const MAX: usize = 128;
    String::from_utf8_lossy(&text[..text.len().min(MAX)])
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

/// The RESP reply for a large SET whose commit failed: the error's text
/// for a client error, and `-ERR Failed to store value` for any other error.
fn write_resp_commit_error(write_buf: &mut BytesMut, e: &CacheError) {
    if e.is_client_error() {
        write_buf.extend_from_slice(b"-ERR ");
        write_buf.extend_from_slice(e.to_string().as_bytes());
        write_buf.extend_from_slice(b"\r\n");
    } else {
        write_buf.extend_from_slice(b"-ERR Failed to store value\r\n");
    }
}

/// The memcache ASCII reply for a large SET whose commit failed:
/// `CLIENT_ERROR` with the error's text for a client error, and `NOT_STORED`
/// for any other error.
fn write_mc_commit_error(write_buf: &mut BytesMut, e: &CacheError) {
    if e.is_client_error() {
        write_buf.extend_from_slice(b"CLIENT_ERROR ");
        write_buf.extend_from_slice(e.to_string().as_bytes());
        write_buf.extend_from_slice(b"\r\n");
    } else {
        write_buf.extend_from_slice(b"NOT_STORED\r\n");
    }
}

impl Connection {
    /// Create a new connection with the specified max value size.
    pub fn new(max_value_size: usize) -> Self {
        Self::with_options(max_value_size, false)
    }

    /// Create a new connection with the specified max value size and flush permission.
    pub fn with_options(max_value_size: usize, allow_flush: bool) -> Self {
        Self {
            write_buf: BytesMut::with_capacity(65536),
            write_pos: 0,
            send_queue: VecDeque::new(),
            send_offset: 0,
            send_queue_bytes: 0,
            protocol: DetectedProtocol::Unknown,
            should_close: false,
            resp_version: RespVersion::default(),
            resp_parse_options: ParseOptions::new().max_bulk_string_len(max_value_size),
            memcache_parse_options: MemcacheParseOptions::new().max_value_len(max_value_size),
            streaming_state: StreamingState::None,
            allow_flush,
            pending_disk_read: None,
            key_memo: std::rc::Rc::new(cache_core::KeyMemo::new()),
            suspended: None,
            pending_retry: None,
            retry_on_eviction: false,
        }
    }

    /// Create a new connection with eviction retry enabled (async handler).
    pub fn with_retry(max_value_size: usize, allow_flush: bool) -> Self {
        let mut conn = Self::with_options(max_value_size, allow_flush);
        conn.retry_on_eviction = true;
        conn
    }

    /// Maximum pending write buffer size before applying backpressure.
    /// Stop processing new requests if we have this much unsent data.
    pub const MAX_PENDING_WRITE: usize = 256 * 1024; // 256KB

    /// Check if we should accept more data from the socket.
    /// Returns false when we have too much pending write data (backpressure)
    /// or when a disk read is pending (pipeline stalling).
    #[inline]
    pub fn should_read(&self) -> bool {
        self.pending_disk_read.is_none()
            && self.suspended.is_none()
            && self.pending_write_len() <= Self::MAX_PENDING_WRITE
    }

    /// Get the amount of pending write data (send queue + write buffer).
    #[inline]
    pub fn pending_write_len(&self) -> usize {
        self.send_queue_bytes + self.write_buf.len().saturating_sub(self.write_pos)
    }

    /// Check if there is a pending SET retry awaiting eviction.
    #[inline]
    pub fn has_pending_retry(&self) -> bool {
        self.pending_retry.is_some()
    }

    /// Retry a pending SET operation against the cache.
    ///
    /// Returns `true` if done (succeeded or non-retryable error — give up).
    /// Returns `false` if still `OutOfMemory`/`HashTableFull` (worth retrying).
    pub fn retry_set<C: Cache>(&mut self, cache: &C) -> bool {
        let retry = self.pending_retry.as_ref().unwrap();
        let result = match retry.condition {
            SetCondition::None => cache.set(&retry.key, &retry.value, retry.ttl),
            SetCondition::IfAbsent => cache.add(&retry.key, &retry.value, retry.ttl),
            SetCondition::IfPresent => cache.replace(&retry.key, &retry.value, retry.ttl),
        };
        match result {
            // The condition refused the store: NX (or ADD) found the key, or
            // XX (or REPLACE) did not. Only a RESP SET with NX or XX can be
            // here today, as only it makes a retry with a condition, but the
            // reply is in the connection's protocol so that a memcache retry
            // with one would be answered as memcached answers it.
            Err(e @ (cache_core::CacheError::KeyExists | cache_core::CacheError::KeyNotFound)) => {
                self.write_set_not_stored_response(&e);
                self.pending_retry = None;
                if self.key_memo.pending_resolve().is_some() {
                    self.suspended = Some(Suspended::Resolve);
                } else {
                    self.key_memo.clear();
                }
                true
            }
            Ok(()) => {
                self.write_set_success_response();
                self.pending_retry = None;
                if self.key_memo.pending_resolve().is_some() {
                    self.suspended = Some(Suspended::Resolve);
                } else {
                    self.key_memo.clear();
                }
                true
            }
            // The handler reads the key the memo names before retrying.
            Err(
                cache_core::CacheError::OutOfMemory
                | cache_core::CacheError::HashTableFull
                | cache_core::CacheError::KeyUnresolved(_),
            ) => false,
            Err(e) => {
                // Non-retryable error, give up
                self.abandon_retry_with_error(e);
                true
            }
        }
    }

    /// Abandon a pending SET retry due to timeout (cache pressure).
    /// Writes a success response (silent drop) since the original error
    /// was OutOfMemory/HashTableFull.
    pub fn abandon_retry(&mut self) {
        use crate::metrics::SET_ERRORS;
        SET_ERRORS.increment();
        self.write_set_success_response();
        self.pending_retry = None;
        self.key_memo.clear();
    }

    /// Abandon a pending SET retry due to a non-retryable error.
    /// Reports client errors back to the caller; silently drops for
    /// cache-internal errors.
    pub(crate) fn abandon_retry_with_error(&mut self, error: cache_core::CacheError) {
        use crate::metrics::SET_ERRORS;
        self.key_memo.clear();
        SET_ERRORS.increment();
        if error.is_client_error() {
            self.write_set_error_response(&error);
        } else {
            self.write_set_success_response();
        }
        self.pending_retry = None;
    }

    /// Write the protocol-appropriate success response for a SET operation.
    fn write_set_success_response(&mut self) {
        match self.protocol {
            DetectedProtocol::Resp | DetectedProtocol::Unknown => {
                self.write_buf.extend_from_slice(b"+OK\r\n");
            }
            DetectedProtocol::MemcacheAscii => {
                if !self.pending_retry.as_ref().is_some_and(|r| r.quiet) {
                    self.write_buf.extend_from_slice(b"STORED\r\n");
                }
            }
            DetectedProtocol::MemcacheBinary => {
                if let Some(retry) = &self.pending_retry
                    && !retry.quiet
                {
                    use memcache_proto::binary::{BinaryResponse, Opcode};
                    let opaque = retry.opaque;
                    push_binary_reply(&mut self.write_buf, |out| {
                        BinaryResponse::encode_stored(out, Opcode::Set, opaque, 0)
                    });
                }
            }
        }
    }

    /// Write the reply to a SET whose condition refused it, `e` being
    /// `KeyExists` (the key was there) or `KeyNotFound` (it was not): a null
    /// in RESP, `NOT_STORED` in memcache ASCII unless the request said
    /// `noreply`, and in memcache binary the status "key exists" or "key not
    /// found", for a quiet request too: quiet hides successes only.
    fn write_set_not_stored_response(&mut self, e: &cache_core::CacheError) {
        match self.protocol {
            DetectedProtocol::Resp | DetectedProtocol::Unknown => {
                if self.resp_version == RespVersion::Resp3 {
                    self.write_buf.extend_from_slice(b"_\r\n");
                } else {
                    self.write_buf.extend_from_slice(b"$-1\r\n");
                }
            }
            DetectedProtocol::MemcacheAscii => {
                if !self.pending_retry.as_ref().is_some_and(|r| r.quiet) {
                    self.write_buf.extend_from_slice(b"NOT_STORED\r\n");
                }
            }
            DetectedProtocol::MemcacheBinary => {
                if let Some(retry) = &self.pending_retry {
                    use memcache_proto::binary::{BinaryResponse, Opcode, Status};
                    let status = if matches!(e, cache_core::CacheError::KeyExists) {
                        Status::KeyExists
                    } else {
                        Status::KeyNotFound
                    };
                    let opaque = retry.opaque;
                    push_binary_reply(&mut self.write_buf, |out| {
                        BinaryResponse::encode_error(out, Opcode::Set, opaque, status)
                    });
                }
            }
        }
    }

    /// Write the protocol-appropriate error response for a SET operation.
    fn write_set_error_response(&mut self, error: &cache_core::CacheError) {
        match self.protocol {
            DetectedProtocol::Resp | DetectedProtocol::Unknown => {
                self.write_buf.extend_from_slice(b"-ERR ");
                self.write_buf
                    .extend_from_slice(error.to_string().as_bytes());
                self.write_buf.extend_from_slice(b"\r\n");
            }
            DetectedProtocol::MemcacheAscii => {
                if !self.pending_retry.as_ref().is_some_and(|r| r.quiet) {
                    self.write_buf.extend_from_slice(b"CLIENT_ERROR ");
                    self.write_buf
                        .extend_from_slice(error.to_string().as_bytes());
                    self.write_buf.extend_from_slice(b"\r\n");
                }
            }
            DetectedProtocol::MemcacheBinary => {
                if let Some(retry) = &self.pending_retry {
                    use memcache_proto::binary::{BinaryResponse, Opcode};
                    let opaque = retry.opaque;
                    push_binary_reply(&mut self.write_buf, |out| {
                        BinaryResponse::encode_invalid_arguments(out, Opcode::Set, opaque)
                    });
                }
            }
        }
    }

    /// Detect protocol from the first byte of data.
    #[inline]
    fn detect_protocol(&mut self, first_byte: u8) {
        if self.protocol != DetectedProtocol::Unknown {
            return;
        }

        match first_byte {
            REQUEST_MAGIC => {
                self.protocol = DetectedProtocol::MemcacheBinary;
            }
            b'*' => {
                self.protocol = DetectedProtocol::Resp;
            }
            _ => {
                self.protocol = DetectedProtocol::MemcacheAscii;
            }
        }
    }

    fn checkpoint(&self) -> Checkpoint {
        Checkpoint {
            write_len: self.write_buf.len(),
            queue_len: self.send_queue.len(),
        }
    }

    /// Finish a complete command, the first `consumed` bytes of `buf`, after
    /// it ran, and consume its bytes:
    ///
    /// - [`Finished::Resolve`]: it stored a write whose duplicate resolution
    ///   is pending. Its response and effects stay; the caller applies them
    ///   and stops, and nothing else runs until the resolution ends.
    /// - [`Finished::Discarded`]: it met an entry whose key is only on disk.
    ///   Its response is discarded and its bytes kept, to run again once the
    ///   key is read. No cache operation changed anything after that entry
    ///   was met, and the operations before it change nothing either: every
    ///   command makes at most one cache change, as its last operation. The
    ///   caller discards its effects and stops.
    /// - [`Finished::Done`]: the key memo is cleared for the next command.
    fn finish_command(
        &mut self,
        buf: &mut dyn RecvBuf,
        consumed: usize,
        checkpoint: Checkpoint,
    ) -> Finished {
        if self.key_memo.pending_resolve().is_some() {
            buf.consume(consumed);
            self.suspended = Some(Suspended::Resolve);
            return Finished::Resolve;
        }
        if self.key_memo.unresolved().is_some() {
            // `execute_*` write only to `write_buf`, so the truncation below
            // discards the whole response.
            assert_eq!(
                self.send_queue.len(),
                checkpoint.queue_len,
                "a command that suspends queued a send buffer"
            );
            self.write_buf.truncate(checkpoint.write_len);
            let command = buf.as_slice()[..consumed].to_vec();
            buf.consume(consumed);
            self.suspended = Some(Suspended::Command(command));
            return Finished::Discarded;
        }
        buf.consume(consumed);
        self.key_memo.clear();
        Finished::Done
    }

    /// Commit a streamed SET and write its response, or suspend it if the
    /// commit must wait on a key read.
    fn commit_streamed<C: Cache>(
        &mut self,
        cache: &C,
        mut reservation: SegmentReservation,
        reply: CommitReply,
    ) {
        match cache.commit_segment_set(&mut reservation) {
            Err(CacheError::KeyUnresolved(_)) => {
                self.suspended = Some(Suspended::Commit { reservation, reply });
            }
            result => {
                drop(reservation);
                self.finish_commit(&reply, result);
            }
        }
    }

    /// Store a large SET's buffered value and write its response, or suspend
    /// it if the store must wait on a key read. The value is stored by
    /// reference so that it is still there to store again.
    fn commit_buffered<C: Cache>(
        &mut self,
        cache: &C,
        reservation: SetReservation,
        reply: CommitReply,
    ) {
        match cache.set(
            reservation.key(),
            reservation.value(),
            Some(reservation.ttl()),
        ) {
            Err(CacheError::KeyUnresolved(_)) => {
                self.suspended = Some(Suspended::BufferedCommit { reservation, reply });
            }
            result => {
                drop(reservation);
                self.finish_commit(&reply, result);
            }
        }
    }

    /// Write a large SET's response, then wait for a duplicate resolution its
    /// store left pending, or clear the key memo.
    fn finish_commit(&mut self, reply: &CommitReply, result: Result<(), CacheError>) {
        self.write_commit_reply(reply, result);
        if self.key_memo.pending_resolve().is_some() {
            self.suspended = Some(Suspended::Resolve);
        } else {
            self.key_memo.clear();
        }
    }

    /// Run a suspended command once the key it waited on has been read.
    /// The handler calls this with the key memo installed. It may suspend
    /// again.
    pub(crate) fn resume<C: Cache>(&mut self, cache: &C) {
        match self.suspended.take() {
            None => {}
            Some(Suspended::Command(command)) => {
                let mut buf = SliceRecvBuf::new(&command);
                self.process_from(&mut buf, cache);
            }
            Some(Suspended::Commit { reservation, reply }) => {
                self.commit_streamed(cache, reservation, reply);
            }
            Some(Suspended::BufferedCommit { reservation, reply }) => {
                self.commit_buffered(cache, reservation, reply);
            }
            Some(Suspended::BufferedSet {
                reservation,
                options,
            }) => {
                self.run_buffered_set(cache, reservation, options);
            }
            Some(Suspended::Resolve) => {
                if let Some((key, _)) = self.key_memo.pending_resolve() {
                    cache.resolve_key(&key);
                }
                if self.key_memo.pending_resolve().is_some() {
                    self.suspended = Some(Suspended::Resolve);
                } else {
                    self.key_memo.clear();
                }
            }
        }
    }

    /// Fail the suspended command because the key it waits on could not be
    /// read: answer it with an error, cancelling a pending commit's
    /// reservation, and record nothing. A pending resolve already answered;
    /// the duplicate it would have removed stays until a later write of the
    /// key resolves it.
    pub(crate) fn fail_suspended<C: Cache>(&mut self, cache: &C) {
        match self.suspended.take() {
            None | Some(Suspended::Resolve) => {}
            Some(Suspended::Command(command)) => self.write_disk_read_error(&command),
            Some(Suspended::Commit { reservation, reply }) => {
                cache.cancel_segment_set(reservation);
                self.write_commit_reply(&reply, Err(CacheError::SegmentNotAccessible));
            }
            Some(Suspended::BufferedCommit { reply, .. }) => {
                self.write_commit_reply(&reply, Err(CacheError::SegmentNotAccessible));
            }
            // As a small SET's `Suspended::Command` is answered.
            Some(Suspended::BufferedSet { .. }) => self.write_disk_read_error(&[]),
        }
        self.key_memo.clear();
    }

    /// The error response for `command`, a request whose key read failed.
    fn write_disk_read_error(&mut self, command: &[u8]) {
        match self.protocol {
            DetectedProtocol::Unknown => {}
            DetectedProtocol::Resp => {
                self.write_buf
                    .extend_from_slice(b"-ERR disk read failed\r\n");
            }
            DetectedProtocol::MemcacheAscii => {
                self.write_buf
                    .extend_from_slice(b"SERVER_ERROR disk read failed\r\n");
            }
            DetectedProtocol::MemcacheBinary => {
                use memcache_proto::binary::{BinaryResponse, Opcode, Status};
                // The request header: opcode at byte 1, opaque at 12..16.
                let Some(opcode) = command.get(1).copied().and_then(Opcode::from_u8) else {
                    return;
                };
                let Some(opaque) = command.get(12..16) else {
                    return;
                };
                let opaque = u32::from_be_bytes(opaque.try_into().unwrap());
                let mut scratch = [0u8; 128];
                let len =
                    BinaryResponse::encode_error(&mut scratch, opcode, opaque, Status::TempFailure);
                self.write_buf.extend_from_slice(&scratch[..len]);
            }
        }
    }

    /// Drop a suspended command when the connection closes, cancelling a
    /// pending commit's reservation. A buffered commit's value is dropped.
    pub(crate) fn abandon_suspended<C: Cache>(&mut self, cache: &C) {
        if let Some(Suspended::Commit { reservation, .. }) = self.suspended.take() {
            cache.cancel_segment_set(reservation);
        }
        self.key_memo.clear();
    }

    /// The response for a large SET's commit.
    fn write_commit_reply(&mut self, reply: &CommitReply, result: Result<(), CacheError>) {
        // Counts SETS or SET_ERRORS for the large SET.
        use crate::metrics::{SET_ERRORS, SETS};
        if let Err(e) = &result {
            SET_ERRORS.increment();
            tracing::warn!(error = %e, "large SET commit failed");
        } else {
            SETS.increment();
        }
        match reply {
            CommitReply::Resp => match &result {
                Ok(()) => self.write_buf.extend_from_slice(b"+OK\r\n"),
                Err(e) => write_resp_commit_error(&mut self.write_buf, e),
            },
            CommitReply::MemcacheAscii { noreply } => {
                if !noreply {
                    match &result {
                        Ok(()) => self.write_buf.extend_from_slice(b"STORED\r\n"),
                        Err(e) => write_mc_commit_error(&mut self.write_buf, e),
                    }
                }
            }
            CommitReply::MemcacheBinary { opcode, opaque } => {
                use memcache_proto::binary::{BinaryResponse, Status};
                // A quiet command suppresses its success reply only.
                if opcode.is_quiet() && result.is_ok() {
                    return;
                }
                push_binary_reply(&mut self.write_buf, |out| match &result {
                    Ok(()) => BinaryResponse::encode_stored(out, *opcode, *opaque, 0),
                    Err(e) if e.is_client_error() => {
                        BinaryResponse::encode_invalid_arguments(out, *opcode, *opaque)
                    }
                    Err(_) => {
                        BinaryResponse::encode_error(out, *opcode, *opaque, Status::ItemNotStored)
                    }
                });
            }
        }
    }

    /// Process all complete commands from the receive buffer.
    ///
    /// This is the zero-copy path - data is read directly from the driver's
    /// buffer without copying into a connection-owned buffer.
    #[inline]
    pub fn process_from<C: Cache>(&mut self, buf: &mut dyn RecvBuf, cache: &C) {
        if self.suspended.is_some() || self.pending_disk_read.is_some() {
            return;
        }

        // Clear write buffer if all data has been sent and queue is empty
        if self.send_queue.is_empty() && self.write_pos >= self.write_buf.len() {
            self.write_buf.clear();
            self.write_pos = 0;
        }

        // Detect protocol from first byte
        let data = buf.as_slice();
        if !data.is_empty() && self.protocol == DetectedProtocol::Unknown {
            self.detect_protocol(data[0]);
        }

        match self.protocol {
            DetectedProtocol::Unknown => {}
            DetectedProtocol::Resp => self.process_resp_from(buf, cache),
            DetectedProtocol::MemcacheAscii => self.process_memcache_ascii_from(buf, cache),
            DetectedProtocol::MemcacheBinary => self.process_memcache_binary_from(buf, cache),
        }
    }

    #[inline]
    fn process_resp_from<C: Cache>(&mut self, buf: &mut dyn RecvBuf, cache: &C) {
        loop {
            // Check for empty buffer (use len() to avoid holding borrow)
            if buf.is_empty() {
                break;
            }

            // Backpressure: stop processing if write buffer is too large
            if self.pending_write_len() > Self::MAX_PENDING_WRITE {
                break;
            }

            // Check if we're in the middle of receiving a large value
            // This must be checked before we borrow data for parsing
            let len_before = buf.len();
            if self.continue_streaming_recv(buf, cache) {
                // A commit waiting on a key read, or a SET waiting to retry:
                // nothing after it runs yet.
                if self.suspended.is_some() || self.pending_retry.is_some() {
                    break;
                }
                if buf.len() == len_before {
                    // Streaming needs more data (e.g. trailing CRLF split across
                    // recv buffers). Break to return to the event loop.
                    break;
                }
                continue;
            }

            // Normal command parsing with streaming support
            // Now safe to borrow data since streaming check is complete
            let data = buf.as_slice();
            match parse_streaming(data, &self.resp_parse_options, STREAMING_THRESHOLD) {
                Ok(ParseProgress::Complete(cmd, mut consumed)) => {
                    // The parser returns FLUSHALL and FLUSHDB once it has
                    // read their name, without reading their arguments, such
                    // as the `ASYNC` of `FLUSHALL ASYNC`: the request ends
                    // where its framing does, and it runs only once all of
                    // it has arrived.
                    if matches!(cmd, RespCommand::FlushAll | RespCommand::FlushDb) {
                        match scan_resp_args::<1>(data, self.resp_parse_options.max_bulk_string_len)
                        {
                            ArgScan::Incomplete => break,
                            ArgScan::Malformed => {
                                // Where the request ends is unknown, as for
                                // any request whose framing is not RESP.
                                self.write_resp_parse_error(&resp_proto::ParseError::Protocol(
                                    "invalid bulk string".to_string(),
                                ));
                                self.should_close = true;
                                let len = buf.len();
                                buf.consume(len);
                                break;
                            }
                            ArgScan::Complete {
                                args,
                                consumed: end,
                            } => {
                                if !flush_args_valid(args, resp_array_len(data)) {
                                    self.write_buf.extend_from_slice(b"-ERR syntax error\r\n");
                                    buf.consume(end);
                                    continue;
                                }
                                consumed = end;
                            }
                        }
                    }

                    // Intercept GET for zero-copy path
                    if let RespCommand::Get { key } = cmd {
                        use crate::metrics::{GETS, HITS, MISSES};
                        use cache_core::LookupResult;
                        GETS.increment();

                        match cache.lookup(key) {
                            LookupResult::Hit(value_ref) => {
                                HITS.increment();
                                self.key_memo.clear();
                                buf.consume(consumed);
                                // Write RESP header: $<len>\r\n
                                self.write_buf.extend_from_slice(b"$");
                                let mut len_buf = itoa::Buffer::new();
                                self.write_buf
                                    .extend_from_slice(len_buf.format(value_ref.len()).as_bytes());
                                self.write_buf.extend_from_slice(b"\r\n");
                                // Queue value with CRLF trailer
                                self.queue_zero_copy_value(value_ref, b"\r\n");
                                continue;
                            }
                            LookupResult::DiskRead(params) => {
                                // Copied before `consume` releases the bytes they borrow.
                                let key = key.to_vec();
                                let command = data[..consumed].to_vec();
                                buf.consume(consumed);
                                // Stall pipeline: save params for handler to submit io_uring read
                                self.pending_disk_read = Some(PendingDiskReadInfo {
                                    key,
                                    params,
                                    response_ctx: crate::disk_io::DiskReadResponseCtx::Resp,
                                    command,
                                });
                                break;
                            }
                            LookupResult::Miss => {
                                self.key_memo.clear();
                                if crate::execute::heap_holds_collection(cache, key) {
                                    // Redis answers GET of a hash, list or set so.
                                    self.write_buf
                                        .extend_from_slice(crate::execute::RESP_ERR_WRONGTYPE);
                                    buf.consume(consumed);
                                    continue;
                                }
                                MISSES.increment();
                                if self.resp_version == RespVersion::Resp3 {
                                    self.write_buf.extend_from_slice(b"_\r\n");
                                } else {
                                    self.write_buf.extend_from_slice(b"$-1\r\n");
                                }
                                buf.consume(consumed);
                                continue;
                            }
                        }
                    }

                    let checkpoint = self.checkpoint();
                    let retry = execute_resp(
                        &cmd,
                        cache,
                        &mut self.write_buf,
                        &mut self.resp_version,
                        self.allow_flush,
                        self.retry_on_eviction,
                    );
                    let finished = self.finish_command(buf, consumed, checkpoint);
                    if finished == Finished::Discarded {
                        break;
                    }
                    if let Some(retry) = retry {
                        self.pending_retry = Some(retry);
                        break;
                    }
                    if finished == Finished::Resolve {
                        break;
                    }
                }
                Ok(ParseProgress::NeedValue {
                    header,
                    value_len,
                    value_prefix,
                    header_consumed,
                }) => {
                    // Extract all values from header before we consume the buffer
                    // (header borrows from data which borrows from buf)
                    let ttl = header.ttl().unwrap_or(Duration::from_secs(3600));
                    let key = header.key.to_vec(); // Copy key before consuming
                    let prefix_len = value_prefix.len();
                    // The options (EX, PX, NX, XX) follow the value, so
                    // `header` has none of them; they are parsed once the
                    // value has arrived. A segment reservation is placed by
                    // its TTL, which is not known yet, and its commit cannot
                    // be made conditional, so such a SET is received into a
                    // buffer and run as a small SET is.
                    let options = resp_array_len(data).saturating_sub(3);
                    if options > 0 {
                        let mut reservation = SetReservation::new(&key, value_len, &[], ttl);
                        reservation.value_mut()[..prefix_len].copy_from_slice(value_prefix);
                        buf.consume(header_consumed + prefix_len);
                        self.streaming_state = StreamingState::ReceivingVec {
                            reservation,
                            received: prefix_len,
                            options,
                        };
                        continue;
                    }

                    // Try segment-based reservation first (true zero-copy)
                    match cache.begin_segment_set(&key, value_len, Some(ttl)) {
                        Ok(mut reservation) => {
                            // Copy any value bytes already in the buffer
                            if prefix_len > 0 {
                                reservation.value_mut()[..prefix_len].copy_from_slice(value_prefix);
                            }

                            // Consume the header + prefix
                            buf.consume(header_consumed + prefix_len);

                            // Transition to segment-based streaming
                            self.streaming_state = StreamingState::ReceivingSegment {
                                reservation,
                                received: prefix_len,
                            };
                        }
                        Err(CacheError::Unsupported) => {
                            // Fall back to Vec-based reservation (one extra copy)
                            let mut reservation = SetReservation::new(&key, value_len, &[], ttl);

                            // Copy any value bytes already in the buffer
                            if prefix_len > 0 {
                                reservation.value_mut()[..prefix_len].copy_from_slice(value_prefix);
                            }

                            // Consume the header + prefix
                            buf.consume(header_consumed + prefix_len);

                            // Transition to Vec-based streaming
                            self.streaming_state = StreamingState::ReceivingVec {
                                reservation,
                                received: prefix_len,
                                options: 0,
                            };
                        }
                        Err(e) => {
                            use crate::metrics::SET_ERRORS;
                            SET_ERRORS.increment();
                            if e.is_client_error() {
                                self.write_buf.extend_from_slice(b"-ERR ");
                                self.write_buf.extend_from_slice(e.to_string().as_bytes());
                                self.write_buf.extend_from_slice(b"\r\n");
                            } else {
                                // Cache-pressure: silent drop, best-effort.
                                if e.is_corruption() {
                                    tracing::warn!(error = %e, "streaming SET failed with corruption error");
                                }
                                self.write_buf.extend_from_slice(b"+OK\r\n");
                            }

                            // Consume the header + prefix we've already seen
                            buf.consume(header_consumed + prefix_len);

                            // Calculate remaining bytes to drain: rest of value + CRLF
                            let remaining_value = value_len - prefix_len;
                            let remaining_to_drain = remaining_value + 2; // +2 for trailing CRLF

                            // Transition to draining state
                            self.streaming_state = StreamingState::Draining {
                                remaining: remaining_to_drain,
                                options: 0,
                            };
                        }
                    }
                }
                Ok(ParseProgress::ValueTooLarge {
                    value_len,
                    value_prefix_len,
                    header_consumed,
                    max_value_size,
                }) => {
                    // Send error response
                    self.write_buf.extend_from_slice(b"-ERR value too large: ");
                    let mut len_buf = itoa::Buffer::new();
                    self.write_buf
                        .extend_from_slice(len_buf.format(value_len).as_bytes());
                    self.write_buf.extend_from_slice(b" bytes exceeds ");
                    self.write_buf
                        .extend_from_slice(len_buf.format(max_value_size).as_bytes());
                    self.write_buf.extend_from_slice(b" byte limit\r\n");

                    // The array length, read before the header is consumed.
                    let options = resp_array_len(buf.as_slice()).saturating_sub(3);

                    // Consume the header + prefix we've already seen
                    buf.consume(header_consumed + value_prefix_len);

                    // Calculate remaining bytes to drain: rest of value + CRLF
                    let remaining_value = value_len - value_prefix_len;
                    let remaining_to_drain = remaining_value + 2; // +2 for trailing CRLF

                    // Transition to draining state
                    self.streaming_state = StreamingState::Draining {
                        remaining: remaining_to_drain,
                        options,
                    };
                }
                Ok(ParseProgress::Incomplete) => break,
                Err(e) => {
                    // `TTL`, `PTTL`, `EXPIRE` and `PEXPIRE` are not in
                    // `resp_proto::Command`, which refuses them once it has
                    // read their name, so they are run here. GET and SET
                    // never reach this arm.
                    if let resp_proto::ParseError::UnknownCommand(name) = &e {
                        let run = if let Some(millis) = ttl_command(name) {
                            Some(self.run_ttl_command(buf, cache, millis))
                        } else {
                            expire_command(name)
                                .map(|millis| self.run_expire_command(buf, cache, millis))
                        };
                        match run {
                            Some(TtlRun::Ran(Finished::Done)) => continue,
                            Some(TtlRun::Ran(_)) | Some(TtlRun::Incomplete) => break,
                            Some(TtlRun::Malformed) | None => {}
                        }
                    }
                    // The parser reports arity and unknown-command errors as
                    // soon as it has read the command's name, which can be
                    // before the whole request has arrived, and does not say
                    // where the request ends; its framing does.
                    match framed_request_len(
                        buf.as_slice(),
                        self.resp_parse_options.max_bulk_string_len,
                    ) {
                        // A well-framed array of bulk strings ends where its
                        // last argument does: answer the error and run the
                        // commands pipelined after it, as Redis does. An
                        // empty array holds no command and gets no reply,
                        // as in Redis.
                        OptionsScan::Complete(end) => {
                            if resp_array_len(buf.as_slice()) > 0 {
                                self.write_resp_parse_error(&e);
                            }
                            buf.consume(end);
                            continue;
                        }
                        // The request has not all arrived. Answering now
                        // could reply to one request twice, so the error
                        // waits until the request can be delimited.
                        OptionsScan::Incomplete => break,
                        // Not RESP framing: where the request ends is
                        // unknown, so nothing after it can be run. Answer
                        // the error and close, as Redis does for a protocol
                        // error it detects.
                        OptionsScan::Malformed => {
                            self.write_resp_parse_error(&e);
                            self.should_close = true;
                            let len = buf.len();
                            buf.consume(len);
                            break;
                        }
                    }
                }
            }
        }
    }

    /// Run the `TTL` (`millis` false) or `PTTL` (`millis` true) request at the
    /// start of `buf`, once all of it has arrived. A key only on disk
    /// suspends it, as for any other read, and it runs again once the key is
    /// read.
    fn run_ttl_command<C: Cache>(
        &mut self,
        buf: &mut dyn RecvBuf,
        cache: &C,
        millis: bool,
    ) -> TtlRun {
        let checkpoint = self.checkpoint();
        let consumed = match scan_resp_args::<1>(
            buf.as_slice(),
            self.resp_parse_options.max_bulk_string_len,
        ) {
            ArgScan::Incomplete => return TtlRun::Incomplete,
            ArgScan::Malformed => return TtlRun::Malformed,
            ArgScan::Complete {
                args: Some([key]),
                consumed,
            } => {
                write_ttl_reply(
                    &mut self.write_buf,
                    cache.expiry(key),
                    millis,
                    unix_now_us(),
                );
                consumed
            }
            ArgScan::Complete {
                args: None,
                consumed,
            } => {
                self.write_buf.extend_from_slice(if millis {
                    b"-ERR wrong number of arguments for 'pttl' command\r\n".as_slice()
                } else {
                    b"-ERR wrong number of arguments for 'ttl' command\r\n".as_slice()
                });
                consumed
            }
        };
        TtlRun::Ran(self.finish_command(buf, consumed, checkpoint))
    }

    /// Run the `EXPIRE` (`millis` false) or `PEXPIRE` (`millis` true) request
    /// at the start of `buf`, once all of it has arrived, as Redis does: `:1`
    /// with the key's expiry set, `:0` for an absent key, and a time that has
    /// already passed deletes the key. A key only on disk suspends it, as for
    /// any other command, and it runs again once the key is read.
    fn run_expire_command<C: Cache>(
        &mut self,
        buf: &mut dyn RecvBuf,
        cache: &C,
        millis: bool,
    ) -> TtlRun {
        let checkpoint = self.checkpoint();
        let consumed = match scan_resp_args::<2>(
            buf.as_slice(),
            self.resp_parse_options.max_bulk_string_len,
        ) {
            ArgScan::Incomplete => return TtlRun::Incomplete,
            ArgScan::Malformed => return TtlRun::Malformed,
            ArgScan::Complete {
                args: Some([key, time]),
                consumed,
            } => {
                self.write_expire_reply(cache, key, time, millis);
                consumed
            }
            ArgScan::Complete {
                args: None,
                consumed,
            } => {
                self.write_buf.extend_from_slice(if millis {
                    b"-ERR wrong number of arguments for 'pexpire' command\r\n".as_slice()
                } else {
                    b"-ERR wrong number of arguments for 'expire' command\r\n".as_slice()
                });
                consumed
            }
        };
        TtlRun::Ran(self.finish_command(buf, consumed, checkpoint))
    }

    /// Run `EXPIRE key time` (`PEXPIRE` with `millis`) and write its reply.
    fn write_expire_reply<C: Cache>(&mut self, cache: &C, key: &[u8], time: &[u8], millis: bool) {
        let Some(time) = parse_resp_integer(time) else {
            self.write_buf
                .extend_from_slice(crate::execute::RESP_ERR_NOT_INTEGER);
            return;
        };
        // A time whose deadline in unix milliseconds overflows an i64 is
        // refused, as Redis refuses it, before the key is looked up.
        let now_ms = (unix_now_us() / 1000) as i64;
        let ms = if millis {
            Some(time)
        } else {
            time.checked_mul(1000)
        };
        let Some(ms) = ms.filter(|&ms| ms <= i64::MAX - now_ms) else {
            self.write_buf.extend_from_slice(if millis {
                b"-ERR invalid expire time in 'pexpire' command\r\n".as_slice()
            } else {
                b"-ERR invalid expire time in 'expire' command\r\n".as_slice()
            });
            return;
        };
        // A time that has passed deletes the key, as Redis does. The reply
        // says whether the key existed.
        if ms <= 0 {
            let deleted = cache.delete(key);
            self.write_buf
                .extend_from_slice(if deleted { b":1\r\n" } else { b":0\r\n" });
            return;
        }
        let ttl = Duration::from_millis(ms as u64);
        match cache.expire(key, ttl) {
            Ok(set) => {
                self.write_buf
                    .extend_from_slice(if set { b":1\r\n" } else { b":0\r\n" });
            }
            Err(e) => crate::execute::write_resp_cache_error(&mut self.write_buf, &e),
        }
    }

    /// Discard the bytes of a refused streaming SET's value that are in `buf`.
    ///
    /// Returns true if a value was being drained.
    fn drain_refused_value(&mut self, buf: &mut dyn RecvBuf) -> bool {
        let StreamingState::Draining { remaining, options } = &mut self.streaming_state else {
            return false;
        };
        let n = buf.len().min(*remaining);
        *remaining -= n;
        buf.consume(n);
        if *remaining > 0 {
            return true;
        }
        if *options > 0 {
            // A refused RESP SET's options follow its value: discard them
            // too, so that they are not run as the next command.
            match scan_bulk_strings(
                buf.as_slice(),
                *options,
                self.resp_parse_options.max_bulk_string_len,
            ) {
                OptionsScan::Incomplete => return true,
                OptionsScan::Complete(end) => buf.consume(end),
                OptionsScan::Malformed => {
                    // Where the request ends is unknown, so nothing after
                    // it is run and the connection closes. The refusal is
                    // the SET's only reply.
                    PROTOCOL_ERRORS.increment();
                    self.should_close = true;
                    let len = buf.len();
                    buf.consume(len);
                }
            }
        }
        self.streaming_state = StreamingState::None;
        true
    }

    /// Write the reply to a RESP request that does not parse.
    ///
    /// An error's text can hold bytes of the request, such as an unknown
    /// command's name or a SET option: they pass through [`client_text`], so
    /// that the reply is one line.
    fn write_resp_parse_error(&mut self, e: &resp_proto::ParseError) {
        PROTOCOL_ERRORS.increment();
        let msg = e.to_string();
        if msg.contains("expected array") {
            self.write_buf
                .extend_from_slice(b"-ERR Protocol error: expected Redis RESP protocol\r\n");
        } else if let Some(reply) = redis_argument_error(e) {
            self.write_buf.extend_from_slice(&reply);
        } else if let resp_proto::ParseError::UnknownCommand(name) = e {
            // As the proxy answers it.
            self.write_buf.extend_from_slice(b"-ERR unknown command '");
            self.write_buf
                .extend_from_slice(client_text(name.as_bytes()).as_bytes());
            self.write_buf.extend_from_slice(b"'\r\n");
        } else {
            self.write_buf.extend_from_slice(b"-ERR ");
            self.write_buf
                .extend_from_slice(client_text(msg.as_bytes()).as_bytes());
            self.write_buf.extend_from_slice(b"\r\n");
        }
    }

    /// Run a large RESP SET with options, received into `reservation`, as
    /// [`execute_resp`] runs a small one: the same store, replies and retry,
    /// and the same suspension on a key that is only on disk.
    fn run_buffered_set<C: Cache>(
        &mut self,
        cache: &C,
        reservation: SetReservation,
        options: SetOptions,
    ) {
        let SetOptions { ex, px, nx, xx } = options;
        let checkpoint = self.checkpoint();
        let retry = execute_resp(
            &RespCommand::Set {
                key: reservation.key(),
                value: reservation.value(),
                ex,
                px,
                nx,
                xx,
            },
            cache,
            &mut self.write_buf,
            &mut self.resp_version,
            self.allow_flush,
            self.retry_on_eviction,
        );
        // As `finish_command` does for a small SET.
        if self.key_memo.pending_resolve().is_some() {
            self.suspended = Some(Suspended::Resolve);
        } else if self.key_memo.unresolved().is_some() {
            self.write_buf.truncate(checkpoint.write_len);
            self.suspended = Some(Suspended::BufferedSet {
                reservation,
                options,
            });
            return;
        } else {
            self.key_memo.clear();
        }
        if let Some(retry) = retry {
            self.pending_retry = Some(retry);
        }
    }

    /// Continue receiving value data for a streaming SET.
    ///
    /// Returns true if we were in streaming mode (regardless of completion).
    #[inline]
    fn continue_streaming_recv<C: Cache>(&mut self, buf: &mut dyn RecvBuf, cache: &C) -> bool {
        match &mut self.streaming_state {
            StreamingState::None => false,
            StreamingState::Draining { .. } => self.drain_refused_value(buf),
            StreamingState::ReceivingSegment {
                reservation,
                received,
            } => {
                let value_len = reservation.value_len();
                let remaining = value_len - *received;
                let data = buf.as_slice();

                if data.len() < remaining {
                    // Not enough data yet - copy what we have to segment memory
                    let to_copy = data.len();
                    reservation.value_mut()[*received..*received + to_copy]
                        .copy_from_slice(&data[..to_copy]);
                    *received += to_copy;
                    buf.consume(to_copy);
                    return true;
                }

                // We have all the value bytes - copy to segment memory
                reservation.value_mut()[*received..value_len].copy_from_slice(&data[..remaining]);
                buf.consume(remaining);

                // Check for trailing CRLF
                let trailing = buf.as_slice();
                if trailing.len() < 2 {
                    *received = value_len;
                    return true;
                }

                if &trailing[..2] != b"\r\n" {
                    PROTOCOL_ERRORS.increment();
                    self.write_buf
                        .extend_from_slice(b"-ERR Protocol error: expected CRLF after value\r\n");
                    // Where the value ends is unknown, so nothing after it is run.
                    self.should_close = true;
                    let len = buf.len();
                    buf.consume(len);
                    // Cancel the segment reservation
                    let state = std::mem::replace(&mut self.streaming_state, StreamingState::None);
                    if let StreamingState::ReceivingSegment { reservation, .. } = state {
                        cache.cancel_segment_set(reservation);
                    }
                    return true;
                }
                buf.consume(2);

                // Extract reservation and commit
                let state = std::mem::replace(&mut self.streaming_state, StreamingState::None);
                if let StreamingState::ReceivingSegment { reservation, .. } = state {
                    self.commit_streamed(cache, reservation, CommitReply::Resp);
                }

                true
            }
            StreamingState::ReceivingVec {
                reservation,
                received,
                options,
            } => {
                let value_len = reservation.value_len();
                let remaining = value_len - *received;
                let data = buf.as_slice();

                if data.len() < remaining {
                    // Not enough data yet - copy what we have
                    let to_copy = data.len();
                    reservation.value_mut()[*received..*received + to_copy]
                        .copy_from_slice(&data[..to_copy]);
                    *received += to_copy;
                    buf.consume(to_copy);
                    return true;
                }

                // We have all the value bytes
                reservation.value_mut()[*received..value_len].copy_from_slice(&data[..remaining]);
                buf.consume(remaining);

                // Check for trailing CRLF
                let trailing = buf.as_slice();
                if trailing.len() < 2 {
                    *received = value_len;
                    return true;
                }

                if &trailing[..2] != b"\r\n" {
                    PROTOCOL_ERRORS.increment();
                    self.write_buf
                        .extend_from_slice(b"-ERR Protocol error: expected CRLF after value\r\n");
                    // Where the value ends is unknown, so nothing after it is run.
                    self.should_close = true;
                    let len = buf.len();
                    buf.consume(len);
                    self.streaming_state = StreamingState::None;
                    return true;
                }

                if *options == 0 {
                    buf.consume(2);
                    let state = std::mem::replace(&mut self.streaming_state, StreamingState::None);
                    if let StreamingState::ReceivingVec { reservation, .. } = state {
                        self.commit_buffered(cache, reservation, CommitReply::Resp);
                    }
                    return true;
                }

                // The options follow the value's CRLF. Nothing is consumed
                // until they have all arrived.
                let count = *options;
                *received = value_len;
                let parsed = match scan_bulk_strings(
                    &trailing[2..],
                    count,
                    self.resp_parse_options.max_bulk_string_len,
                ) {
                    OptionsScan::Incomplete => return true,
                    OptionsScan::Complete(end) => {
                        let parsed = parse_set_options(
                            count,
                            &trailing[2..2 + end],
                            &self.resp_parse_options,
                        );
                        buf.consume(2 + end);
                        parsed
                    }
                    OptionsScan::Malformed => {
                        // Where the request ends is unknown: reply as to a
                        // small SET with these bytes, and close, as for any
                        // request whose framing is not RESP.
                        let parsed =
                            parse_set_options(count, &trailing[2..], &self.resp_parse_options);
                        self.should_close = true;
                        let len = buf.len();
                        buf.consume(len);
                        parsed.and(Err(resp_proto::ParseError::Protocol(
                            "invalid SET options".to_string(),
                        )))
                    }
                };

                let state = std::mem::replace(&mut self.streaming_state, StreamingState::None);
                let StreamingState::ReceivingVec { reservation, .. } = state else {
                    unreachable!("the state matched above");
                };
                match parsed {
                    Ok(options) => self.run_buffered_set(cache, reservation, options),
                    Err(e) => {
                        drop(reservation);
                        self.write_resp_parse_error(&e);
                    }
                }
                true
            }
            // Memcache streaming states are handled by their own continue methods
            StreamingState::MemcacheAsciiSegment { .. }
            | StreamingState::MemcacheAsciiVec { .. }
            | StreamingState::MemcacheBinarySegment { .. }
            | StreamingState::MemcacheBinaryVec { .. } => false,
        }
    }

    #[inline]
    fn process_memcache_ascii_from<C: Cache>(&mut self, buf: &mut dyn RecvBuf, cache: &C) {
        loop {
            // Check for empty buffer
            if buf.is_empty() {
                break;
            }

            // Backpressure: stop processing if write buffer is too large
            if self.pending_write_len() > Self::MAX_PENDING_WRITE {
                break;
            }

            // Check if we're in the middle of receiving a large value
            let len_before = buf.len();
            if self.continue_memcache_ascii_streaming_recv(buf, cache) {
                // A commit waiting on a key read: nothing after it runs yet.
                if self.suspended.is_some() {
                    break;
                }
                if buf.len() == len_before {
                    break; // Streaming needs more data
                }
                continue;
            }

            // Normal command parsing with streaming support
            let data = buf.as_slice();
            match parse_memcache_streaming(
                data,
                &self.memcache_parse_options,
                MEMCACHE_STREAMING_THRESHOLD,
            ) {
                Ok(MemcacheParseProgress::Complete(cmd, consumed)) => {
                    if !Self::memcache_line_may_run(data) {
                        self.refuse_memcache_line(buf);
                        break;
                    }
                    // Intercept GET for zero-copy path
                    if let memcache_proto::Command::Get { key } = cmd {
                        use crate::metrics::{GETS, HITS, MISSES};
                        use cache_core::LookupResult;
                        GETS.increment();
                        match cache.lookup(key) {
                            LookupResult::Hit(value_ref) => {
                                HITS.increment();
                                // Header: VALUE <key> 0 <len>\r\n
                                self.write_buf.extend_from_slice(b"VALUE ");
                                self.write_buf.extend_from_slice(key);
                                self.write_buf.extend_from_slice(b" 0 ");
                                let mut len_buf = itoa::Buffer::new();
                                self.write_buf
                                    .extend_from_slice(len_buf.format(value_ref.len()).as_bytes());
                                self.write_buf.extend_from_slice(b"\r\n");
                                // Queue value with trailer \r\nEND\r\n
                                self.queue_zero_copy_value(value_ref, b"\r\nEND\r\n");
                            }
                            LookupResult::DiskRead(params) => {
                                self.pending_disk_read = Some(PendingDiskReadInfo {
                                    key: key.to_vec(),
                                    params,
                                    response_ctx:
                                        crate::disk_io::DiskReadResponseCtx::MemcacheAscii {
                                            key: key.to_vec(),
                                        },
                                    command: data[..consumed].to_vec(),
                                });
                                buf.consume(consumed);
                                break;
                            }
                            LookupResult::Miss => {
                                MISSES.increment();
                                self.write_buf.extend_from_slice(b"END\r\n");
                            }
                        }
                        self.key_memo.clear();
                        buf.consume(consumed);
                        continue;
                    }

                    let checkpoint = self.checkpoint();
                    // The parser does not report `noreply` for every command, so
                    // it is read from the command line.
                    let noreply = matches!(
                        cmd,
                        memcache_proto::Command::Set { .. }
                            | memcache_proto::Command::Add { .. }
                            | memcache_proto::Command::Replace { .. }
                            | memcache_proto::Command::Cas { .. }
                            | memcache_proto::Command::Incr { .. }
                            | memcache_proto::Command::Decr { .. }
                            | memcache_proto::Command::Append { .. }
                            | memcache_proto::Command::Prepend { .. }
                            | memcache_proto::Command::Delete { .. }
                            | memcache_proto::Command::FlushAll
                    ) && command_line_has_noreply(data);
                    let (close, retry) = match &cmd {
                        // memcache-proto parses a `get` of several keys as
                        // `Gets`; only `gets` answers CAS tokens.
                        memcache_proto::Command::Gets { keys } if !memcache_line_is_gets(data) => {
                            execute_memcache_get_keys(keys, cache, &mut self.write_buf);
                            (false, None)
                        }
                        _ => execute_memcache(
                            &cmd,
                            cache,
                            &mut self.write_buf,
                            self.allow_flush,
                            self.retry_on_eviction,
                        ),
                    };
                    let finished = self.finish_command(buf, consumed, checkpoint);
                    if finished == Finished::Discarded {
                        break;
                    }
                    // `noreply` suppresses every reply, errors included.
                    if noreply {
                        self.write_buf.truncate(checkpoint.write_len);
                    }
                    if close {
                        self.should_close = true;
                    }
                    if let Some(mut r) = retry {
                        r.quiet = noreply;
                        self.pending_retry = Some(r);
                        break;
                    }
                    if finished == Finished::Resolve {
                        break;
                    }
                }
                Ok(MemcacheParseProgress::NeedValue {
                    header,
                    value_len,
                    value_prefix,
                    header_consumed,
                }) => {
                    if !Self::memcache_line_may_run(data) {
                        self.refuse_memcache_line(buf);
                        break;
                    }
                    // Extract values before consuming buffer
                    let key = header.key.to_vec();
                    let prefix_len = value_prefix.len();
                    let noreply = command_line_has_noreply(data);
                    let ttl = crate::execute::memcache_ttl(header.exptime);

                    // Try segment-based reservation first (true zero-copy)
                    match cache.begin_segment_set(&key, value_len, ttl) {
                        Ok(mut reservation) => {
                            // Copy any value bytes already in the buffer
                            if prefix_len > 0 {
                                reservation.value_mut()[..prefix_len].copy_from_slice(value_prefix);
                            }

                            // Consume the header + prefix
                            buf.consume(header_consumed + prefix_len);

                            // Transition to segment-based streaming
                            self.streaming_state = StreamingState::MemcacheAsciiSegment {
                                reservation,
                                received: prefix_len,
                                noreply,
                            };
                        }
                        Err(CacheError::Unsupported) => {
                            // Fall back to Vec-based reservation
                            let mut reservation = SetReservation::new(
                                &key,
                                value_len,
                                &[],
                                ttl.unwrap_or(Duration::from_secs(3600)),
                            );

                            if prefix_len > 0 {
                                reservation.value_mut()[..prefix_len].copy_from_slice(value_prefix);
                            }

                            buf.consume(header_consumed + prefix_len);

                            self.streaming_state = StreamingState::MemcacheAsciiVec {
                                reservation,
                                received: prefix_len,
                                noreply,
                            };
                        }
                        Err(e) => {
                            use crate::metrics::SET_ERRORS;
                            SET_ERRORS.increment();
                            if e.is_client_error() {
                                if !noreply {
                                    self.write_buf.extend_from_slice(b"CLIENT_ERROR ");
                                    self.write_buf.extend_from_slice(e.to_string().as_bytes());
                                    self.write_buf.extend_from_slice(b"\r\n");
                                }
                            } else {
                                // Cache-pressure: silent drop, best-effort.
                                if e.is_corruption() {
                                    tracing::warn!(error = %e, "memcache SET failed with corruption error");
                                }
                                if !noreply {
                                    self.write_buf.extend_from_slice(b"STORED\r\n");
                                }
                            }

                            // Consume the header + prefix we've already seen
                            buf.consume(header_consumed + prefix_len);

                            // Calculate remaining bytes to drain: rest of value + CRLF
                            let remaining_value = value_len - prefix_len;
                            let remaining_to_drain = remaining_value + 2; // +2 for trailing CRLF

                            // Transition to draining state
                            self.streaming_state = StreamingState::Draining {
                                remaining: remaining_to_drain,
                                options: 0,
                            };
                        }
                    }
                }
                Ok(MemcacheParseProgress::Incomplete) => {
                    // A line that already holds a control byte is refused
                    // now, and does not wait for the rest of the command.
                    if incomplete_command_has_control_byte(data) {
                        self.refuse_memcache_line(buf);
                    }
                    break;
                }
                Err(e) => {
                    PROTOCOL_ERRORS.increment();
                    self.write_buf.extend_from_slice(b"ERROR ");
                    self.write_buf
                        .extend_from_slice(client_text(e.to_string().as_bytes()).as_bytes());
                    self.write_buf.extend_from_slice(b"\r\n");
                    self.streaming_state = StreamingState::None;
                    // The parser refuses a line only once its CRLF has
                    // arrived, except a line over its length limit. A
                    // refused command that carries no value ends at that
                    // CRLF: skip the line and run the commands after it, as
                    // memcached does. Close the connection, and run nothing
                    // more, where what follows may not be commands:
                    // - a storage command, whose value follows; the parser
                    //   does not say how long it is;
                    // - a line with a control byte: a bare LF can hide a
                    //   storage command and its value from this check, and
                    //   any other is sent by a client that is not speaking
                    //   memcache ASCII, such as a TLS client;
                    // - an HTTP request, as memcached does;
                    // - no CRLF: where the line ends is unknown.
                    let data = buf.as_slice();
                    let line = data
                        .windows(2)
                        .position(|w| w == b"\r\n")
                        .map(|cr| &data[..cr]);
                    match line {
                        Some(line)
                            if !starts_with_storage_command(line)
                                && !line.iter().any(|&b| is_control_byte(b))
                                && !is_http_line(line) =>
                        {
                            let line_len = line.len() + 2;
                            buf.consume(line_len);
                        }
                        _ => {
                            self.should_close = true;
                            let len = buf.len();
                            buf.consume(len);
                            break;
                        }
                    }
                }
            }
        }
    }

    /// Whether the memcache ASCII command line at the start of `data`, which
    /// the parser took as a command, may run: it holds no control byte (see
    /// [`clean_command_line_len`]) and is not an HTTP request line (see
    /// [`is_parsed_http_request_line`]).
    #[inline]
    fn memcache_line_may_run(data: &[u8]) -> bool {
        clean_command_line_len(data).is_some_and(|len| !is_parsed_http_request_line(&data[..len]))
    }

    /// Refuse a memcache ASCII command line that must not run, and close the
    /// connection: nothing after the line is run, since where it ends, or
    /// whether what follows it is memcache at all, is not known.
    fn refuse_memcache_line(&mut self, buf: &mut dyn RecvBuf) {
        PROTOCOL_ERRORS.increment();
        self.write_buf
            .extend_from_slice(b"CLIENT_ERROR bad command line format\r\n");
        self.streaming_state = StreamingState::None;
        self.should_close = true;
        let len = buf.len();
        buf.consume(len);
    }

    /// Continue receiving value data for a memcache ASCII streaming SET.
    #[inline]
    fn continue_memcache_ascii_streaming_recv<C: Cache>(
        &mut self,
        buf: &mut dyn RecvBuf,
        cache: &C,
    ) -> bool {
        match &mut self.streaming_state {
            StreamingState::Draining { .. } => self.drain_refused_value(buf),
            StreamingState::MemcacheAsciiSegment {
                reservation,
                received,
                noreply,
            } => {
                let value_len = reservation.value_len();
                let remaining = value_len - *received;
                let data = buf.as_slice();

                if data.len() < remaining {
                    // Not enough data yet - copy what we have
                    let to_copy = data.len();
                    reservation.value_mut()[*received..*received + to_copy]
                        .copy_from_slice(&data[..to_copy]);
                    *received += to_copy;
                    buf.consume(to_copy);
                    return true;
                }

                // We have all the value bytes
                reservation.value_mut()[*received..value_len].copy_from_slice(&data[..remaining]);
                buf.consume(remaining);

                // Check for trailing CRLF
                let trailing = buf.as_slice();
                if trailing.len() < 2 {
                    *received = value_len;
                    return true;
                }

                if &trailing[..2] != b"\r\n" {
                    PROTOCOL_ERRORS.increment();
                    self.write_buf
                        .extend_from_slice(b"CLIENT_ERROR bad data chunk\r\n");
                    // Where the value ends is unknown, so nothing after it is run.
                    self.should_close = true;
                    let len = buf.len();
                    buf.consume(len);
                    let state = std::mem::replace(&mut self.streaming_state, StreamingState::None);
                    if let StreamingState::MemcacheAsciiSegment { reservation, .. } = state {
                        cache.cancel_segment_set(reservation);
                    }
                    return true;
                }
                buf.consume(2);

                // Extract and commit
                let noreply_val = *noreply;
                let state = std::mem::replace(&mut self.streaming_state, StreamingState::None);
                if let StreamingState::MemcacheAsciiSegment { reservation, .. } = state {
                    self.commit_streamed(
                        cache,
                        reservation,
                        CommitReply::MemcacheAscii {
                            noreply: noreply_val,
                        },
                    );
                }

                true
            }
            StreamingState::MemcacheAsciiVec {
                reservation,
                received,
                noreply,
            } => {
                let value_len = reservation.value_len();
                let remaining = value_len - *received;
                let data = buf.as_slice();

                if data.len() < remaining {
                    let to_copy = data.len();
                    reservation.value_mut()[*received..*received + to_copy]
                        .copy_from_slice(&data[..to_copy]);
                    *received += to_copy;
                    buf.consume(to_copy);
                    return true;
                }

                reservation.value_mut()[*received..value_len].copy_from_slice(&data[..remaining]);
                buf.consume(remaining);

                let trailing = buf.as_slice();
                if trailing.len() < 2 {
                    *received = value_len;
                    return true;
                }

                if &trailing[..2] != b"\r\n" {
                    PROTOCOL_ERRORS.increment();
                    self.write_buf
                        .extend_from_slice(b"CLIENT_ERROR bad data chunk\r\n");
                    // Where the value ends is unknown, so nothing after it is run.
                    self.should_close = true;
                    let len = buf.len();
                    buf.consume(len);
                    self.streaming_state = StreamingState::None;
                    return true;
                }
                buf.consume(2);

                let noreply_val = *noreply;
                let state = std::mem::replace(&mut self.streaming_state, StreamingState::None);
                if let StreamingState::MemcacheAsciiVec { reservation, .. } = state {
                    self.commit_buffered(
                        cache,
                        reservation,
                        CommitReply::MemcacheAscii {
                            noreply: noreply_val,
                        },
                    );
                }

                true
            }
            _ => false,
        }
    }

    #[inline]
    fn process_memcache_binary_from<C: Cache>(&mut self, buf: &mut dyn RecvBuf, cache: &C) {
        // A command whose value is all received is committed whether or not
        // more bytes follow.
        let streaming_threshold = BINARY_STREAMING_THRESHOLD
            .min(self.memcache_parse_options.max_value_len.saturating_add(1));
        loop {
            if !self.binary_value_received() {
                // Check for empty buffer
                if buf.is_empty() {
                    break;
                }

                // Backpressure: stop processing if write buffer is too large
                if self.pending_write_len() > Self::MAX_PENDING_WRITE {
                    break;
                }
            }

            // Check if we're in the middle of receiving a large value
            let len_before = buf.len();
            if self.continue_memcache_binary_streaming_recv(buf, cache) {
                // A commit waiting on a key read: nothing after it runs yet.
                if self.suspended.is_some() {
                    break;
                }
                // The parser can deliver a whole value with its header, so a SET
                // can finish without consuming anything here.
                if buf.len() == len_before && !matches!(self.streaming_state, StreamingState::None)
                {
                    break; // Streaming needs more data
                }
                continue;
            }

            // Normal command parsing with streaming support
            let data = buf.as_slice();
            if binary_body_is_too_long(data) {
                tracing::warn!("binary memcache request body too long");
                PROTOCOL_ERRORS.increment();
                self.should_close = true;
                let len = buf.len();
                buf.consume(len);
                break;
            }
            match parse_binary_streaming(data, streaming_threshold) {
                Ok(BinaryParseProgress::Complete(cmd, consumed)) => {
                    // Intercept GET variants for zero-copy path
                    use memcache_proto::binary::{
                        BinaryCommand, BinaryResponse, HEADER_SIZE, Opcode, ResponseHeader, Status,
                    };
                    match &cmd {
                        BinaryCommand::Get { key, opaque }
                        | BinaryCommand::GetK { key, opaque }
                        | BinaryCommand::GetQ { key, opaque }
                        | BinaryCommand::GetKQ { key, opaque } => {
                            use crate::metrics::{GETS, HITS, MISSES};
                            GETS.increment();
                            let is_getk = matches!(
                                cmd,
                                BinaryCommand::GetK { .. } | BinaryCommand::GetKQ { .. }
                            );
                            let is_quiet = matches!(
                                cmd,
                                BinaryCommand::GetQ { .. } | BinaryCommand::GetKQ { .. }
                            );
                            let opaque = *opaque;

                            match cache.lookup(key) {
                                cache_core::LookupResult::Hit(value_ref) => {
                                    HITS.increment();
                                    let opcode = match &cmd {
                                        BinaryCommand::Get { .. } => Opcode::Get,
                                        BinaryCommand::GetK { .. } => Opcode::GetK,
                                        BinaryCommand::GetQ { .. } => Opcode::GetQ,
                                        BinaryCommand::GetKQ { .. } => Opcode::GetKQ,
                                        _ => unreachable!(),
                                    };
                                    let extras_len: usize = 4;
                                    let key_len = if is_getk { key.len() } else { 0 };
                                    let total_body = extras_len + key_len + value_ref.len();

                                    // Write response header + extras + key into write_buf
                                    let header_total = HEADER_SIZE + extras_len + key_len;
                                    let start = self.write_buf.len();
                                    self.write_buf.reserve(header_total);
                                    // Safety: we just reserved enough capacity
                                    unsafe {
                                        self.write_buf.set_len(start + header_total);
                                    }
                                    let mut header = ResponseHeader::new(opcode, Status::NoError);
                                    header.extras_length = extras_len as u8;
                                    if is_getk {
                                        header.key_length = key.len() as u16;
                                    }
                                    header.total_body_length = total_body as u32;
                                    header.opaque = opaque;
                                    header.encode(&mut self.write_buf[start..]);
                                    // Flags (always 0)
                                    self.write_buf[start + HEADER_SIZE..start + HEADER_SIZE + 4]
                                        .copy_from_slice(&0u32.to_be_bytes());
                                    // Key (for GetK/GetKQ only)
                                    if is_getk {
                                        let key_start = start + HEADER_SIZE + extras_len;
                                        self.write_buf[key_start..key_start + key.len()]
                                            .copy_from_slice(key);
                                    }
                                    // Queue value (no trailer for binary protocol)
                                    self.queue_zero_copy_value(value_ref, b"");
                                }
                                cache_core::LookupResult::DiskRead(params) => {
                                    let opcode_byte = match &cmd {
                                        BinaryCommand::Get { .. } => Opcode::Get as u8,
                                        BinaryCommand::GetK { .. } => Opcode::GetK as u8,
                                        BinaryCommand::GetQ { .. } => Opcode::GetQ as u8,
                                        BinaryCommand::GetKQ { .. } => Opcode::GetKQ as u8,
                                        _ => unreachable!(),
                                    };
                                    self.pending_disk_read = Some(PendingDiskReadInfo {
                                        key: key.to_vec(),
                                        params,
                                        response_ctx:
                                            crate::disk_io::DiskReadResponseCtx::MemcacheBinary {
                                                key: key.to_vec(),
                                                opcode: opcode_byte,
                                                opaque,
                                                quiet: is_quiet,
                                            },
                                        command: data[..consumed].to_vec(),
                                    });
                                    buf.consume(consumed);
                                    break;
                                }
                                cache_core::LookupResult::Miss => {
                                    MISSES.increment();
                                    if !is_quiet {
                                        let start = self.write_buf.len();
                                        self.write_buf.reserve(HEADER_SIZE + 32);
                                        unsafe {
                                            self.write_buf.set_len(start + HEADER_SIZE + 32);
                                        }
                                        let len = BinaryResponse::encode_not_found(
                                            &mut self.write_buf[start..],
                                            Opcode::Get,
                                            opaque,
                                        );
                                        self.write_buf.truncate(start + len);
                                    }
                                }
                            }
                            self.key_memo.clear();
                            buf.consume(consumed);
                            continue;
                        }
                        _ => {}
                    }

                    let checkpoint = self.checkpoint();
                    // The parser reports a quiet ADD, REPLACE, APPEND or PREPEND as
                    // the command without the quiet bit.
                    let request_opcode = Opcode::from_u8(data[1]);
                    // The parser drops an ADD's CAS value; the header has it.
                    let (close, retry) = execute_memcache_binary_request(
                        &cmd,
                        binary_request_cas(data),
                        cache,
                        &mut self.write_buf,
                        self.allow_flush,
                        self.retry_on_eviction,
                    );
                    let finished = self.finish_command(buf, consumed, checkpoint);
                    if finished == Finished::Discarded {
                        break;
                    }
                    if let Some(opcode) = request_opcode {
                        self.drop_quiet_success(checkpoint.write_len, opcode);
                    }
                    if close {
                        self.should_close = true;
                    }
                    if let Some(r) = retry {
                        self.pending_retry = Some(r);
                        break;
                    }
                    if finished == Finished::Resolve {
                        break;
                    }
                }
                Ok(BinaryParseProgress::NeedValue {
                    header,
                    value_len,
                    value_prefix,
                    total_consumed,
                }) => {
                    // Extract values before consuming buffer
                    let key = header.key.to_vec();
                    let prefix_len = value_prefix.len();
                    let opcode = header.opcode;
                    let opaque = header.opaque;
                    let expiration = header.expiration;
                    let cas = header.cas;
                    let ttl = crate::execute::memcache_ttl(header.expiration);

                    // Calculate how much of the header we've consumed
                    // total_consumed includes header + value, we only want header for now
                    let header_consumed = total_consumed - value_len;

                    if value_len > self.memcache_parse_options.max_value_len {
                        use memcache_proto::binary::{BinaryResponse, Status};
                        crate::metrics::SET_ERRORS.increment();
                        push_binary_reply(&mut self.write_buf, |out| {
                            BinaryResponse::encode_error(out, opcode, opaque, Status::ValueTooLarge)
                        });
                        buf.consume(header_consumed + prefix_len);
                        if value_len > prefix_len {
                            self.streaming_state = StreamingState::Draining {
                                remaining: value_len - prefix_len,
                                options: 0,
                            };
                        }
                        continue;
                    }

                    use memcache_proto::binary::Opcode;
                    // Only SET stores through a reservation. The others, and a
                    // SET with a CAS value, read the stored value, so they run
                    // once the value has arrived.
                    if !matches!(opcode, Opcode::Set | Opcode::SetQ) || cas != 0 {
                        let mut reservation = SetReservation::new(
                            &key,
                            value_len,
                            &[],
                            ttl.unwrap_or(Duration::from_secs(3600)),
                        );
                        reservation.value_mut()[..prefix_len].copy_from_slice(value_prefix);
                        buf.consume(header_consumed + prefix_len);
                        self.streaming_state = StreamingState::MemcacheBinaryVec {
                            reservation,
                            received: prefix_len,
                            opcode,
                            opaque,
                            expiration,
                            cas,
                        };
                        continue;
                    }

                    match cache.begin_segment_set(&key, value_len, ttl) {
                        Ok(mut reservation) => {
                            if prefix_len > 0 {
                                reservation.value_mut()[..prefix_len].copy_from_slice(value_prefix);
                            }

                            buf.consume(header_consumed + prefix_len);

                            self.streaming_state = StreamingState::MemcacheBinarySegment {
                                reservation,
                                received: prefix_len,
                                opcode,
                                opaque,
                            };
                        }
                        Err(CacheError::Unsupported) => {
                            let mut reservation = SetReservation::new(
                                &key,
                                value_len,
                                &[],
                                ttl.unwrap_or(Duration::from_secs(3600)),
                            );

                            if prefix_len > 0 {
                                reservation.value_mut()[..prefix_len].copy_from_slice(value_prefix);
                            }

                            buf.consume(header_consumed + prefix_len);

                            self.streaming_state = StreamingState::MemcacheBinaryVec {
                                reservation,
                                received: prefix_len,
                                opcode,
                                opaque,
                                expiration,
                                cas,
                            };
                        }
                        Err(e) => {
                            use crate::metrics::SET_ERRORS;
                            use memcache_proto::binary::BinaryResponse;
                            SET_ERRORS.increment();
                            if e.is_client_error() {
                                push_binary_reply(&mut self.write_buf, |out| {
                                    BinaryResponse::encode_invalid_arguments(out, opcode, opaque)
                                });
                            } else {
                                // Cache-pressure: report stored (best-effort), which a
                                // quiet command leaves unsaid.
                                if e.is_corruption() {
                                    tracing::warn!(error = %e, "binary SET failed with corruption error");
                                }
                                if !opcode.is_quiet() {
                                    push_binary_reply(&mut self.write_buf, |out| {
                                        BinaryResponse::encode_stored(out, opcode, opaque, 0)
                                    });
                                }
                            }

                            // Consume the header + prefix we've already seen
                            buf.consume(header_consumed + prefix_len);

                            // Calculate remaining bytes to drain (no CRLF for binary protocol)
                            let remaining_to_drain = value_len - prefix_len;

                            if remaining_to_drain > 0 {
                                // Transition to draining state
                                self.streaming_state = StreamingState::Draining {
                                    remaining: remaining_to_drain,
                                    options: 0,
                                };
                            }
                        }
                    }
                }
                Ok(BinaryParseProgress::Incomplete) => break,
                Err(e) => {
                    tracing::warn!(error = %e, "binary memcache parse error");
                    PROTOCOL_ERRORS.increment();
                    self.should_close = true;
                    let len = buf.len();
                    buf.consume(len);
                    break;
                }
            }
        }
    }

    /// Whether a memcache binary command's value has all arrived but the
    /// command has not run.
    fn binary_value_received(&self) -> bool {
        match &self.streaming_state {
            StreamingState::MemcacheBinarySegment {
                reservation,
                received,
                ..
            } => *received == reservation.value_len(),
            StreamingState::MemcacheBinaryVec {
                reservation,
                received,
                ..
            } => *received == reservation.value_len(),
            _ => false,
        }
    }

    /// Run the receive state for a command whose value arrived without the
    /// parser running, such as the last bytes of a value that the handler's
    /// receive sink took. Anything else the connection holds is left alone.
    pub fn commit_received_value<C: Cache>(&mut self, cache: &C) {
        if self.binary_value_received() {
            self.process_from(&mut SliceRecvBuf::new(&[]), cache);
        }
    }

    /// Remove the reply a quiet command just wrote at `start` if it reports
    /// success: a quiet command answers only when it fails.
    fn drop_quiet_success(&mut self, start: usize, opcode: memcache_proto::binary::Opcode) {
        let reply = &self.write_buf[start..];
        if opcode.is_quiet() && reply.len() >= 8 && reply[6..8] == [0, 0] {
            self.write_buf.truncate(start);
        }
    }

    /// Run a memcache binary ADD, REPLACE, APPEND, PREPEND, or SET with a
    /// CAS value, whose value has all arrived, as the parser would run it
    /// had the request been complete in the receive buffer.
    fn run_binary_value_command<C: Cache>(
        &mut self,
        cache: &C,
        request: &SetReservation,
        opcode: memcache_proto::binary::Opcode,
        opaque: u32,
        expiration: u32,
        cas: u64,
    ) {
        use memcache_proto::binary::{BinarySetHeader, complete_binary_set};
        let header = BinarySetHeader {
            key: request.key(),
            flags: 0,
            expiration,
            cas,
            opaque,
            opcode,
        };
        let cmd = complete_binary_set(&header, request.value());
        let checkpoint = self.checkpoint();
        execute_memcache_binary_request(
            &cmd,
            cas,
            cache,
            &mut self.write_buf,
            self.allow_flush,
            false,
        );
        if self.key_memo.pending_resolve().is_some() {
            self.drop_quiet_success(checkpoint.write_len, opcode);
            self.suspended = Some(Suspended::Resolve);
        } else if self.key_memo.unresolved().is_some() {
            // The request, whole, runs again once the key is read.
            self.write_buf.truncate(checkpoint.write_len);
            self.suspended = Some(Suspended::Command(binary_value_request(
                request, opcode, opaque, expiration, cas,
            )));
        } else {
            self.drop_quiet_success(checkpoint.write_len, opcode);
            self.key_memo.clear();
        }
    }

    /// Continue receiving value data for a memcache binary streaming SET.
    #[inline]
    fn continue_memcache_binary_streaming_recv<C: Cache>(
        &mut self,
        buf: &mut dyn RecvBuf,
        cache: &C,
    ) -> bool {
        match &mut self.streaming_state {
            StreamingState::Draining { .. } => self.drain_refused_value(buf),
            StreamingState::MemcacheBinarySegment {
                reservation,
                received,
                opcode,
                opaque,
            } => {
                let value_len = reservation.value_len();
                let remaining = value_len - *received;
                let data = buf.as_slice();

                if data.len() < remaining {
                    let to_copy = data.len();
                    reservation.value_mut()[*received..*received + to_copy]
                        .copy_from_slice(&data[..to_copy]);
                    *received += to_copy;
                    buf.consume(to_copy);
                    return true;
                }

                // We have all the value bytes (no trailing CRLF in binary protocol)
                reservation.value_mut()[*received..value_len].copy_from_slice(&data[..remaining]);
                buf.consume(remaining);

                // Extract and commit
                let opcode_val = *opcode;
                let opaque_val = *opaque;
                let state = std::mem::replace(&mut self.streaming_state, StreamingState::None);
                if let StreamingState::MemcacheBinarySegment { reservation, .. } = state {
                    self.commit_streamed(
                        cache,
                        reservation,
                        CommitReply::MemcacheBinary {
                            opcode: opcode_val,
                            opaque: opaque_val,
                        },
                    );
                }

                true
            }
            StreamingState::MemcacheBinaryVec {
                reservation,
                received,
                opcode,
                opaque,
                expiration,
                cas,
            } => {
                let value_len = reservation.value_len();
                let remaining = value_len - *received;
                let data = buf.as_slice();

                if data.len() < remaining {
                    let to_copy = data.len();
                    reservation.value_mut()[*received..*received + to_copy]
                        .copy_from_slice(&data[..to_copy]);
                    *received += to_copy;
                    buf.consume(to_copy);
                    return true;
                }

                reservation.value_mut()[*received..value_len].copy_from_slice(&data[..remaining]);
                buf.consume(remaining);

                let opcode_val = *opcode;
                let opaque_val = *opaque;
                let expiration_val = *expiration;
                let cas_val = *cas;
                let state = std::mem::replace(&mut self.streaming_state, StreamingState::None);
                if let StreamingState::MemcacheBinaryVec { reservation, .. } = state {
                    if cas_val == 0
                        && matches!(
                            opcode_val,
                            memcache_proto::binary::Opcode::Set
                                | memcache_proto::binary::Opcode::SetQ
                        )
                    {
                        self.commit_buffered(
                            cache,
                            reservation,
                            CommitReply::MemcacheBinary {
                                opcode: opcode_val,
                                opaque: opaque_val,
                            },
                        );
                    } else {
                        self.run_binary_value_command(
                            cache,
                            &reservation,
                            opcode_val,
                            opaque_val,
                            expiration_val,
                            cas_val,
                        );
                    }
                }

                true
            }
            _ => false,
        }
    }

    #[inline]
    pub fn has_pending_write(&self) -> bool {
        !self.send_queue.is_empty() || self.write_pos < self.write_buf.len()
    }

    #[inline]
    pub fn pending_write_data(&self) -> &[u8] {
        if let Some(front) = self.send_queue.front() {
            &front[self.send_offset..]
        } else {
            &self.write_buf[self.write_pos..]
        }
    }

    /// Collect all pending write data as owned `Bytes` for vectored send.
    ///
    /// Returns cloned `Bytes` for send queue entries (cheap Arc increment)
    /// and copies the write_buf tail. The `Connection` retains its own
    /// state so `advance_write()` can track progress on partial sends.
    pub fn collect_pending_writes(&self) -> Vec<Bytes> {
        let mut bufs = Vec::with_capacity(self.send_queue.len() + 1);

        for (i, entry) in self.send_queue.iter().enumerate() {
            if i == 0 && self.send_offset > 0 {
                bufs.push(entry.slice(self.send_offset..));
            } else {
                bufs.push(entry.clone());
            }
        }

        if self.write_pos < self.write_buf.len() {
            bufs.push(Bytes::copy_from_slice(&self.write_buf[self.write_pos..]));
        }

        bufs
    }

    #[inline]
    pub fn advance_write(&mut self, n: usize) {
        if self.send_queue.is_empty() {
            // No queue entries — advance through write_buf directly
            self.write_pos += n;
            if self.write_pos >= self.write_buf.len() {
                self.write_buf.clear();
                self.write_pos = 0;
            }
            return;
        }

        // Advance through send queue entries
        let mut remaining = n;
        while remaining > 0 {
            if let Some(front) = self.send_queue.front() {
                let avail = front.len() - self.send_offset;
                if remaining < avail {
                    self.send_offset += remaining;
                    self.send_queue_bytes -= remaining;
                    return;
                }
                // Completed this queue entry
                remaining -= avail;
                self.send_queue_bytes -= avail;
                self.send_offset = 0;
                self.send_queue.pop_front();
            } else {
                // Queue exhausted, advance through write_buf
                self.write_pos += remaining;
                if self.write_pos >= self.write_buf.len() {
                    self.write_buf.clear();
                    self.write_pos = 0;
                }
                return;
            }
        }
    }

    #[inline]
    pub fn should_close(&self) -> bool {
        self.should_close
    }

    /// Flush unsent `write_buf` contents into the send queue as a frozen `Bytes` entry.
    ///
    /// This is called before pushing a zero-copy value into the queue to preserve
    /// pipeline ordering: all preceding small responses (already in `write_buf`)
    /// must be sent before the zero-copy value.
    #[inline]
    fn flush_write_buf_to_queue(&mut self) {
        // Discard the already-sent prefix
        if self.write_pos > 0 {
            let _ = self.write_buf.split_to(self.write_pos);
            self.write_pos = 0;
        }

        // Freeze remaining unsent data into a queue entry
        if !self.write_buf.is_empty() {
            let frozen = self.write_buf.split().freeze();
            self.send_queue_bytes += frozen.len();
            self.send_queue.push_back(frozen);
            // write_buf is now empty (split() leaves it with 0 len but keeps capacity)
        }
    }

    /// Queue a value for sending, using zero-copy for large values.
    ///
    /// The caller must have already written the protocol-specific header
    /// into `write_buf` before calling this method.
    ///
    /// For large values (>= ZERO_COPY_MIN_VALUE_SIZE): flushes write_buf
    /// (including header) to the send queue, pushes the value zero-copy,
    /// then writes the trailer to write_buf.
    ///
    /// For small values: copies value + trailer directly into write_buf.
    #[inline]
    fn queue_zero_copy_value(&mut self, value_ref: ValueRef, trailer: &[u8]) {
        if value_ref.len() < ZERO_COPY_MIN_VALUE_SIZE {
            self.write_buf.extend_from_slice(value_ref.as_slice());
            self.write_buf.extend_from_slice(trailer);
            return;
        }

        self.queue_value_bytes(value_ref.into_bytes(), trailer);
    }

    /// Queue a value held in `Bytes` after the header already in
    /// `write_buf`, then `trailer`. A value of `ZERO_COPY_MIN_VALUE_SIZE` or
    /// more is sent from its own memory; a smaller one is copied.
    fn queue_value_bytes(&mut self, value: Bytes, trailer: &[u8]) {
        if value.len() < ZERO_COPY_MIN_VALUE_SIZE {
            self.write_buf.extend_from_slice(&value);
            self.write_buf.extend_from_slice(trailer);
            return;
        }

        // Flush write_buf (including the header the caller just wrote) to the queue
        self.flush_write_buf_to_queue();

        // Push the value directly into the queue (zero-copy)
        self.send_queue_bytes += value.len();
        self.send_queue.push_back(value);

        // Write the trailer into the fresh write_buf
        self.write_buf.extend_from_slice(trailer);
    }

    // ── Recv sink helpers for async streaming SET ─────────────────────

    /// Returns a pointer and remaining capacity for the active streaming
    /// reservation, if any. Used by the async handler to install a recv sink
    /// so CQE data bypasses the accumulator.
    ///
    /// Returns `None` when not streaming, draining, or the reservation is full
    /// (awaiting the trailing CRLF, and a SET's options after it).
    pub fn streaming_recv_target(&mut self) -> Option<(*mut u8, usize)> {
        match &mut self.streaming_state {
            StreamingState::ReceivingSegment {
                reservation,
                received,
            } => {
                let remaining = reservation.value_len() - *received;
                if remaining == 0 {
                    return None;
                }
                let ptr = reservation.value_mut()[*received..].as_mut_ptr();
                Some((ptr, remaining))
            }
            StreamingState::ReceivingVec {
                reservation,
                received,
                ..
            } => {
                let remaining = reservation.value_len() - *received;
                if remaining == 0 {
                    return None;
                }
                let ptr = reservation.value_mut()[*received..].as_mut_ptr();
                Some((ptr, remaining))
            }
            StreamingState::MemcacheAsciiSegment {
                reservation,
                received,
                ..
            } => {
                let remaining = reservation.value_len() - *received;
                if remaining == 0 {
                    return None;
                }
                let ptr = reservation.value_mut()[*received..].as_mut_ptr();
                Some((ptr, remaining))
            }
            StreamingState::MemcacheAsciiVec {
                reservation,
                received,
                ..
            } => {
                let remaining = reservation.value_len() - *received;
                if remaining == 0 {
                    return None;
                }
                let ptr = reservation.value_mut()[*received..].as_mut_ptr();
                Some((ptr, remaining))
            }
            StreamingState::MemcacheBinarySegment {
                reservation,
                received,
                ..
            } => {
                let remaining = reservation.value_len() - *received;
                if remaining == 0 {
                    return None;
                }
                let ptr = reservation.value_mut()[*received..].as_mut_ptr();
                Some((ptr, remaining))
            }
            StreamingState::MemcacheBinaryVec {
                reservation,
                received,
                ..
            } => {
                let remaining = reservation.value_len() - *received;
                if remaining == 0 {
                    return None;
                }
                let ptr = reservation.value_mut()[*received..].as_mut_ptr();
                Some((ptr, remaining))
            }
            StreamingState::None | StreamingState::Draining { .. } => None,
        }
    }

    /// Advance the streaming receive position by `n` bytes (written via recv sink).
    pub fn advance_streaming_recv(&mut self, n: usize) {
        match &mut self.streaming_state {
            StreamingState::ReceivingSegment {
                reservation,
                received,
                ..
            } => {
                debug_assert!(*received + n <= reservation.value_len());
                *received = (*received + n).min(reservation.value_len());
            }
            StreamingState::ReceivingVec {
                reservation,
                received,
                ..
            }
            | StreamingState::MemcacheAsciiVec {
                reservation,
                received,
                ..
            }
            | StreamingState::MemcacheBinaryVec {
                reservation,
                received,
                ..
            } => {
                debug_assert!(*received + n <= reservation.value_len());
                *received = (*received + n).min(reservation.value_len());
            }
            StreamingState::MemcacheAsciiSegment {
                reservation,
                received,
                ..
            }
            | StreamingState::MemcacheBinarySegment {
                reservation,
                received,
                ..
            } => {
                debug_assert!(*received + n <= reservation.value_len());
                *received = (*received + n).min(reservation.value_len());
            }
            StreamingState::None | StreamingState::Draining { .. } => {}
        }
    }

    /// Returns true if a streaming receive is active and has remaining value
    /// bytes to receive (not yet full, not draining).
    pub fn is_streaming_recv(&self) -> bool {
        match &self.streaming_state {
            StreamingState::ReceivingSegment {
                reservation,
                received,
            } => *received < reservation.value_len(),
            StreamingState::ReceivingVec {
                reservation,
                received,
                ..
            } => *received < reservation.value_len(),
            StreamingState::MemcacheAsciiSegment {
                reservation,
                received,
                ..
            } => *received < reservation.value_len(),
            StreamingState::MemcacheAsciiVec {
                reservation,
                received,
                ..
            } => *received < reservation.value_len(),
            StreamingState::MemcacheBinarySegment {
                reservation,
                received,
                ..
            } => *received < reservation.value_len(),
            StreamingState::MemcacheBinaryVec {
                reservation,
                received,
                ..
            } => *received < reservation.value_len(),
            StreamingState::None | StreamingState::Draining { .. } => false,
        }
    }
}

impl Connection {
    /// Write the reply to a GET that found nothing, in the detected
    /// protocol's format: for a disk read that failed or found no item.
    /// `response_ctx` is the GET's.
    pub(crate) fn write_miss_response(
        &mut self,
        response_ctx: &crate::disk_io::DiskReadResponseCtx,
    ) {
        match self.protocol {
            DetectedProtocol::Resp => {
                if self.resp_version == RespVersion::Resp3 {
                    self.write_buf.extend_from_slice(b"_\r\n");
                } else {
                    self.write_buf.extend_from_slice(b"$-1\r\n");
                }
            }
            DetectedProtocol::MemcacheAscii => {
                self.write_buf.extend_from_slice(b"END\r\n");
            }
            DetectedProtocol::MemcacheBinary => {
                use memcache_proto::binary::{BinaryResponse, Opcode};
                if let crate::disk_io::DiskReadResponseCtx::MemcacheBinary { opaque, quiet, .. } =
                    response_ctx
                    && !quiet
                {
                    push_binary_reply(&mut self.write_buf, |out| {
                        BinaryResponse::encode_not_found(out, Opcode::Get, *opaque)
                    });
                }
            }
            DetectedProtocol::Unknown => {}
        }
    }

    /// Write a disk read response in the appropriate protocol format. The
    /// value is sent from `value`'s memory when it is large enough; see
    /// `queue_value_bytes`.
    pub(crate) fn write_disk_read_response(
        &mut self,
        response_ctx: &crate::disk_io::DiskReadResponseCtx,
        value: Bytes,
    ) {
        use crate::disk_io::DiskReadResponseCtx;

        match response_ctx {
            DiskReadResponseCtx::Resp => {
                // $<len>\r\n<value>\r\n
                self.write_buf.extend_from_slice(b"$");
                let mut len_buf = itoa::Buffer::new();
                self.write_buf
                    .extend_from_slice(len_buf.format(value.len()).as_bytes());
                self.write_buf.extend_from_slice(b"\r\n");
                self.queue_value_bytes(value, b"\r\n");
            }
            DiskReadResponseCtx::MemcacheAscii { key } => {
                // VALUE <key> 0 <len>\r\n<value>\r\nEND\r\n
                self.write_buf.extend_from_slice(b"VALUE ");
                self.write_buf.extend_from_slice(key);
                self.write_buf.extend_from_slice(b" 0 ");
                let mut len_buf = itoa::Buffer::new();
                self.write_buf
                    .extend_from_slice(len_buf.format(value.len()).as_bytes());
                self.write_buf.extend_from_slice(b"\r\n");
                self.queue_value_bytes(value, b"\r\nEND\r\n");
            }
            DiskReadResponseCtx::MemcacheBinary {
                key,
                opcode,
                opaque,
                quiet: _,
            } => {
                use memcache_proto::binary::{HEADER_SIZE, Opcode, ResponseHeader, Status};
                // Map the saved opcode byte back to the Opcode enum
                let opcode = match *opcode {
                    x if x == Opcode::Get as u8 => Opcode::Get,
                    x if x == Opcode::GetK as u8 => Opcode::GetK,
                    x if x == Opcode::GetQ as u8 => Opcode::GetQ,
                    x if x == Opcode::GetKQ as u8 => Opcode::GetKQ,
                    _ => Opcode::Get,
                };
                let is_getk = matches!(opcode, Opcode::GetK | Opcode::GetKQ);
                let extras_len: usize = 4;
                let key_len = if is_getk { key.len() } else { 0 };
                let total_body = extras_len + key_len + value.len();

                let header_total = HEADER_SIZE + extras_len + key_len;
                let start = self.write_buf.len();
                self.write_buf.reserve(header_total);
                unsafe {
                    self.write_buf.set_len(start + header_total);
                }
                let mut header = ResponseHeader::new(opcode, Status::NoError);
                header.extras_length = extras_len as u8;
                if is_getk {
                    header.key_length = key.len() as u16;
                }
                header.total_body_length = total_body as u32;
                header.opaque = *opaque;
                header.encode(&mut self.write_buf[start..]);
                // Flags (always 0)
                self.write_buf[start + HEADER_SIZE..start + HEADER_SIZE + 4]
                    .copy_from_slice(&0u32.to_be_bytes());
                if is_getk {
                    let key_start = start + HEADER_SIZE + extras_len;
                    self.write_buf[key_start..key_start + key.len()].copy_from_slice(key);
                }
                self.queue_value_bytes(value, b"");
            }
        }
    }
}

impl Default for Connection {
    fn default() -> Self {
        // Use 1MB as the default max value size (same as server default)
        Self::new(1024 * 1024)
    }
}

#[cfg(test)]
mod data_structure_tests;
#[cfg(test)]
mod expire_tests;
#[cfg(test)]
mod string_on_collection_tests;
#[cfg(test)]
mod ttl_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// A simple mock cache for testing
    struct MockCache;

    impl Cache for MockCache {
        fn get(&self, _key: &[u8]) -> Option<cache_core::OwnedGuard> {
            None
        }

        fn with_value<F, R>(&self, _key: &[u8], _f: F) -> Option<R>
        where
            F: FnOnce(&[u8]) -> R,
        {
            None
        }

        fn get_value_ref(&self, _key: &[u8]) -> Option<cache_core::ValueRef> {
            None
        }

        fn set(
            &self,
            _key: &[u8],
            _value: &[u8],
            _ttl: Option<std::time::Duration>,
        ) -> Result<(), cache_core::CacheError> {
            Ok(())
        }

        fn delete(&self, _key: &[u8]) -> bool {
            false
        }

        fn contains(&self, _key: &[u8]) -> bool {
            false
        }

        fn flush(&self) {}
    }

    /// A simple test buffer that implements RecvBuf
    struct TestRecvBuf {
        data: Vec<u8>,
        offset: usize,
    }

    impl TestRecvBuf {
        fn new(data: &[u8]) -> Self {
            Self {
                data: data.to_vec(),
                offset: 0,
            }
        }

        fn append(&mut self, data: &[u8]) {
            self.data.extend_from_slice(data);
        }
    }

    impl RecvBuf for TestRecvBuf {
        fn as_slice(&self) -> &[u8] {
            &self.data[self.offset..]
        }

        fn len(&self) -> usize {
            self.data.len() - self.offset
        }

        fn consume(&mut self, n: usize) {
            self.offset += n;
            // Compact when all data consumed
            if self.offset >= self.data.len() {
                self.data.clear();
                self.offset = 0;
            }
        }

        fn capacity(&self) -> usize {
            self.data.capacity()
        }

        fn shrink_if_oversized(&mut self) {
            // No-op for tests
        }
    }

    #[test]
    fn test_partial_request() {
        let cache = MockCache;
        let mut conn = Connection::default();

        // Send partial RESP command: "*2\r\n$3\r\nGET\r\n$3\r\nke"
        let mut buf = TestRecvBuf::new(b"*2\r\n$3\r\nGET\r\n$3\r\nke");
        conn.process_from(&mut buf, &cache);

        // Should have no response yet (incomplete request)
        assert!(!conn.has_pending_write());
        // Data should remain unconsumed
        assert_eq!(buf.as_slice(), b"*2\r\n$3\r\nGET\r\n$3\r\nke");

        // Complete the request: "y\r\n"
        buf.append(b"y\r\n");
        conn.process_from(&mut buf, &cache);

        // Now should have a response
        assert!(conn.has_pending_write());
        // Data should be consumed
        assert!(buf.as_slice().is_empty());
    }

    #[test]
    fn test_pipelined_requests() {
        let cache = MockCache;
        let mut conn = Connection::default();

        // Send two complete GET requests in one batch
        let mut buf =
            TestRecvBuf::new(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n*2\r\n$3\r\nGET\r\n$3\r\nbar\r\n");
        conn.process_from(&mut buf, &cache);

        // Should have responses for both
        assert!(conn.has_pending_write());
        let response = conn.pending_write_data();
        // Two $-1\r\n responses (null bulk string for cache miss)
        assert_eq!(response, b"$-1\r\n$-1\r\n");
        // All data consumed
        assert!(buf.as_slice().is_empty());
    }

    #[test]
    fn test_complete_plus_partial() {
        let cache = MockCache;
        let mut conn = Connection::default();

        // Send one complete request and start of another
        let mut buf =
            TestRecvBuf::new(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n*2\r\n$3\r\nGET\r\n$3\r\nba");
        conn.process_from(&mut buf, &cache);

        // Should have response for first request
        assert!(conn.has_pending_write());
        let response = conn.pending_write_data();
        assert_eq!(response, b"$-1\r\n");
        // Partial request should remain
        assert_eq!(buf.as_slice(), b"*2\r\n$3\r\nGET\r\n$3\r\nba");

        // Complete the second request
        buf.append(b"r\r\n");
        conn.process_from(&mut buf, &cache);

        // Now should have both responses
        let response = conn.pending_write_data();
        assert_eq!(response, b"$-1\r\n$-1\r\n");
        assert!(buf.as_slice().is_empty());
    }

    #[test]
    fn test_partial_write_advance() {
        let cache = MockCache;
        let mut conn = Connection::default();

        // Generate a response
        let mut buf = TestRecvBuf::new(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
        conn.process_from(&mut buf, &cache);

        // Simulate partial write (only 2 bytes sent)
        assert!(conn.has_pending_write());
        let pending = conn.pending_write_data().len();
        conn.advance_write(2);

        // Should still have pending data
        assert!(conn.has_pending_write());
        assert_eq!(conn.pending_write_data().len(), pending - 2);

        // Simulate rest of write
        conn.advance_write(pending - 2);
        assert!(!conn.has_pending_write());
    }

    #[test]
    fn test_write_buffer_cleared_on_full_send() {
        let cache = MockCache;
        let mut conn = Connection::default();

        // First request
        let mut buf = TestRecvBuf::new(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
        conn.process_from(&mut buf, &cache);

        // "Send" all data
        let pending = conn.pending_write_data().len();
        conn.advance_write(pending);
        assert!(!conn.has_pending_write());

        // Second request - should work fine
        let mut buf = TestRecvBuf::new(b"*2\r\n$3\r\nGET\r\n$3\r\nbar\r\n");
        conn.process_from(&mut buf, &cache);

        // New response should be generated
        assert!(conn.has_pending_write());
        assert_eq!(conn.pending_write_data(), b"$-1\r\n");
    }

    #[test]
    fn test_write_buffer_not_cleared_on_partial_send() {
        let cache = MockCache;
        let mut conn = Connection::default();

        // First request
        let mut buf = TestRecvBuf::new(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
        conn.process_from(&mut buf, &cache);

        // Partial send (only 2 bytes)
        conn.advance_write(2);

        // Second request arrives - write_buf should NOT be cleared
        let mut buf = TestRecvBuf::new(b"*2\r\n$3\r\nGET\r\n$3\r\nbar\r\n");
        conn.process_from(&mut buf, &cache);

        // Should have remaining from first response + second response
        assert!(conn.has_pending_write());
        // First response: $-1\r\n (5 bytes), sent 2, remaining 3
        // Second response: $-1\r\n (5 bytes)
        // Total: 8 bytes
        assert_eq!(conn.pending_write_data().len(), 8);
    }

    #[test]
    fn test_backpressure_stops_processing() {
        let cache = MockCache;
        let mut conn = Connection::default();

        // Generate enough response data to exceed MAX_PENDING_WRITE
        // Each GET response is "$-1\r\n" (5 bytes)
        // MAX_PENDING_WRITE is 256KB, so we need ~52,000 requests

        // First, send many requests at once
        let single_request = b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n";
        let mut large_request = Vec::new();
        for _ in 0..60000 {
            large_request.extend_from_slice(single_request);
        }
        let mut buf = TestRecvBuf::new(&large_request);
        conn.process_from(&mut buf, &cache);

        // The write buffer should be capped at around MAX_PENDING_WRITE
        // (actually slightly more since we process one more after the check)
        let pending = conn.pending_write_data().len();
        assert!(
            pending <= Connection::MAX_PENDING_WRITE + 100,
            "pending write {} should be around MAX_PENDING_WRITE {}",
            pending,
            Connection::MAX_PENDING_WRITE
        );

        // There should still be unprocessed data in read buffer
        // (backpressure stopped processing)
        assert!(
            !buf.as_slice().is_empty(),
            "buffer should still have unprocessed requests"
        );

        // Now "send" all the data and process again
        conn.advance_write(pending);
        conn.process_from(&mut buf, &cache);

        // More data should have been processed
        assert!(conn.has_pending_write());
    }

    #[test]
    fn test_oversized_value_draining() {
        let cache = MockCache;
        // Create connection with small max value size (1KB)
        let mut conn = Connection::new(1024);

        // Send SET command with 2KB value (exceeds limit)
        // Format: *3\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$2048\r\n<2048 bytes of data>\r\n
        let header = b"*3\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$2048\r\n";
        let mut data = header.to_vec();
        data.extend_from_slice(&[b'x'; 1000]); // First chunk: 1000 bytes of value

        let mut buf = TestRecvBuf::new(&data);
        conn.process_from(&mut buf, &cache);

        // Should have error response about value being too large
        assert!(conn.has_pending_write());
        let response = String::from_utf8_lossy(conn.pending_write_data());
        assert!(
            response.contains("value too large"),
            "expected 'value too large' error, got: {}",
            response
        );

        // Buffer should be consumed (header + 1000 bytes of value prefix)
        assert!(buf.as_slice().is_empty());

        // Now send the rest of the value + trailing CRLF
        // Remaining: 1048 bytes of value + 2 bytes CRLF = 1050 bytes
        let mut remaining = vec![b'x'; 1048];
        remaining.extend_from_slice(b"\r\n");
        buf.append(&remaining);
        conn.process_from(&mut buf, &cache);

        // All oversized data should be drained
        assert!(buf.as_slice().is_empty());

        // Clear the write buffer to test next request
        let pending = conn.pending_write_data().len();
        conn.advance_write(pending);

        // Now send a valid GET command - should work fine
        let mut buf = TestRecvBuf::new(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
        conn.process_from(&mut buf, &cache);

        // Should have normal response (cache miss)
        assert!(conn.has_pending_write());
        assert_eq!(conn.pending_write_data(), b"$-1\r\n");
        assert!(buf.as_slice().is_empty());
    }

    #[test]
    fn test_oversized_value_draining_with_pipelined_request() {
        let cache = MockCache;
        // Create connection with small max value size (1KB)
        let mut conn = Connection::new(1024);

        // Send SET command with 2KB value followed by a GET command
        // This tests that after draining, the pipelined command is processed correctly
        let header = b"*3\r\n$3\r\nSET\r\n$5\r\nmykey\r\n$2048\r\n";
        let mut data = header.to_vec();
        data.extend_from_slice(&[b'x'; 2048]); // Full 2KB value
        data.extend_from_slice(b"\r\n"); // Trailing CRLF
        data.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n"); // Pipelined GET

        let mut buf = TestRecvBuf::new(&data);
        conn.process_from(&mut buf, &cache);

        // Should have error response + GET response
        assert!(conn.has_pending_write());
        let response = String::from_utf8_lossy(conn.pending_write_data());
        assert!(
            response.contains("value too large"),
            "expected 'value too large' error, got: {}",
            response
        );
        // Should also have the cache miss response for GET
        assert!(
            response.ends_with("$-1\r\n"),
            "expected cache miss response, got: {}",
            response
        );

        // All data should be consumed
        assert!(buf.as_slice().is_empty());
    }

    // --- Zero-copy send queue tests ---

    /// A mock cache that returns a configurable value for any GET.
    /// Uses a leaked Box for the ref_count so the ValueRef is always valid.
    struct MockCacheWithValue {
        value: Vec<u8>,
        ref_count: &'static cache_core::sync::AtomicU32,
    }

    impl MockCacheWithValue {
        fn new(value: Vec<u8>) -> Self {
            let ref_count = Box::leak(Box::new(cache_core::sync::AtomicU32::new(1_000_000)));
            Self { value, ref_count }
        }
    }

    impl Cache for MockCacheWithValue {
        fn get(&self, _key: &[u8]) -> Option<cache_core::OwnedGuard> {
            Some(cache_core::OwnedGuard::new(self.value.clone()))
        }

        fn with_value<F, R>(&self, _key: &[u8], f: F) -> Option<R>
        where
            F: FnOnce(&[u8]) -> R,
        {
            Some(f(&self.value))
        }

        fn get_value_ref(&self, _key: &[u8]) -> Option<cache_core::ValueRef> {
            // Increment ref_count for each ValueRef created
            self.ref_count
                .fetch_add(1, cache_core::sync::Ordering::Relaxed);
            Some(unsafe {
                cache_core::ValueRef::new(
                    self.ref_count as *const cache_core::sync::AtomicU32,
                    self.value.as_ptr(),
                    self.value.len(),
                    std::ptr::null(),
                    std::ptr::null(),
                    0,
                )
            })
        }

        fn set(
            &self,
            _key: &[u8],
            _value: &[u8],
            _ttl: Option<std::time::Duration>,
        ) -> Result<(), cache_core::CacheError> {
            Ok(())
        }

        fn delete(&self, _key: &[u8]) -> bool {
            false
        }

        fn contains(&self, _key: &[u8]) -> bool {
            true
        }

        fn flush(&self) {}
    }

    /// Helper to drain all pending data from a connection into a Vec.
    fn drain_all_pending(conn: &mut Connection) -> Vec<u8> {
        let mut result = Vec::new();
        while conn.has_pending_write() {
            let data = conn.pending_write_data();
            result.extend_from_slice(data);
            let len = data.len();
            conn.advance_write(len);
        }
        result
    }

    #[test]
    fn test_zero_copy_queue_large_value() {
        // Value >= ZERO_COPY_MIN_VALUE_SIZE should use the send queue
        let value = vec![b'x'; 2048];
        let cache = MockCacheWithValue::new(value.clone());
        let mut conn = Connection::default();

        // process_from now handles zero-copy internally
        let mut buf = TestRecvBuf::new(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
        conn.process_from(&mut buf, &cache);

        // Verify the send queue is used (not empty)
        assert!(
            !conn.send_queue.is_empty(),
            "large value should use send queue"
        );

        // Drain all data and verify correctness
        let output = drain_all_pending(&mut conn);

        // Expected: $2048\r\n<2048 bytes>\r\n
        let expected_header = b"$2048\r\n";
        assert!(
            output.starts_with(expected_header),
            "output should start with RESP header"
        );
        assert_eq!(
            &output[expected_header.len()..expected_header.len() + 2048],
            &value[..],
            "output should contain the value"
        );
        assert!(
            output.ends_with(b"\r\n"),
            "output should end with CRLF trailer"
        );
        assert_eq!(output.len(), expected_header.len() + 2048 + 2);
    }

    #[test]
    fn test_zero_copy_queue_small_value_bypasses_queue() {
        // Value < ZERO_COPY_MIN_VALUE_SIZE should go directly into write_buf
        let value = vec![b'y'; 512];
        let cache = MockCacheWithValue::new(value.clone());
        let mut conn = Connection::default();

        let mut buf = TestRecvBuf::new(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
        conn.process_from(&mut buf, &cache);

        // Send queue should be empty for small values
        assert!(
            conn.send_queue.is_empty(),
            "small value should NOT use send queue"
        );

        // But data should be in write_buf
        assert!(conn.has_pending_write());

        let output = drain_all_pending(&mut conn);
        let expected_header = b"$512\r\n";
        assert!(output.starts_with(expected_header));
        assert_eq!(
            &output[expected_header.len()..expected_header.len() + 512],
            &value[..]
        );
        assert!(output.ends_with(b"\r\n"));
    }

    #[test]
    fn test_zero_copy_interleaved_small_and_large() {
        // Pipeline: PING, large GET hit, PING — all in one buffer
        // Tests that pipeline ordering is preserved through the send queue
        let value = vec![b'z'; 4096];
        let cache = MockCacheWithValue::new(value.clone());
        let mut conn = Connection::default();

        // All three commands in a single pipeline batch
        let mut buf = TestRecvBuf::new(
            b"*1\r\n$4\r\nPING\r\n\
              *2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n\
              *1\r\n$4\r\nPING\r\n",
        );
        conn.process_from(&mut buf, &cache);

        // Drain everything and check ordering:
        // 1. +PONG\r\n (flushed to queue before large value)
        // 2. $4096\r\n (header, also flushed to queue)
        // 3. <4096 bytes> (zero-copy value in queue)
        // 4. \r\n+PONG\r\n (trailer + second PONG in write_buf)
        let output = drain_all_pending(&mut conn);

        let expected_prefix = b"+PONG\r\n$4096\r\n";
        assert!(
            output.starts_with(expected_prefix),
            "output should start with first PONG + RESP header, got: {:?}",
            String::from_utf8_lossy(&output[..std::cmp::min(30, output.len())])
        );

        let value_start = expected_prefix.len();
        let value_end = value_start + 4096;
        assert_eq!(
            &output[value_start..value_end],
            &value[..],
            "value should follow header"
        );

        let trailer_and_pong = b"\r\n+PONG\r\n";
        assert!(
            output.ends_with(trailer_and_pong),
            "output should end with trailer + second PONG, got: {:?}",
            String::from_utf8_lossy(&output[output.len().saturating_sub(20)..])
        );

        assert_eq!(
            output.len(),
            expected_prefix.len() + 4096 + trailer_and_pong.len()
        );
    }

    #[test]
    fn test_zero_copy_partial_write_through_queue() {
        // Test partial writes that span queue entries
        let value = vec![b'A'; 2048];
        let cache = MockCacheWithValue::new(value.clone());
        let mut conn = Connection::default();

        let mut buf = TestRecvBuf::new(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
        conn.process_from(&mut buf, &cache);

        // Total expected: header + value + trailer
        let total_len = conn.pending_write_len();
        assert!(total_len > 2048);

        // Simulate partial writes: send 10 bytes at a time
        let mut sent = Vec::new();
        while conn.has_pending_write() {
            let data = conn.pending_write_data();
            let chunk_size = std::cmp::min(10, data.len());
            sent.extend_from_slice(&data[..chunk_size]);
            conn.advance_write(chunk_size);
        }

        // Verify the assembled output is correct
        assert_eq!(sent.len(), total_len);
        let expected_header = b"$2048\r\n";
        assert!(sent.starts_with(expected_header));
        assert_eq!(
            &sent[expected_header.len()..expected_header.len() + 2048],
            &value[..]
        );
        assert!(sent.ends_with(b"\r\n"));
    }

    #[test]
    fn test_zero_copy_backpressure_includes_queue_bytes() {
        // Verify that pending_write_len includes send_queue_bytes for backpressure
        let value = vec![b'B'; 4096];
        let cache = MockCacheWithValue::new(value);
        let mut conn = Connection::default();

        let mut buf = TestRecvBuf::new(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
        conn.process_from(&mut buf, &cache);

        // pending_write_len should include the queue bytes
        let pending = conn.pending_write_len();
        assert!(
            pending >= 4096,
            "pending_write_len {} should include value size 4096",
            pending
        );

        // should_read should respect the total pending
        // With 4096 bytes it should still be readable (under 256KB threshold)
        assert!(conn.should_read());
    }

    #[test]
    fn test_zero_copy_queue_empty_after_drain() {
        let value = vec![b'C'; 2048];
        let cache = MockCacheWithValue::new(value);
        let mut conn = Connection::default();

        let mut buf = TestRecvBuf::new(b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n");
        conn.process_from(&mut buf, &cache);

        assert!(!conn.send_queue.is_empty());

        // Drain everything
        drain_all_pending(&mut conn);

        // Queue and write_buf should be clean
        assert!(conn.send_queue.is_empty());
        assert_eq!(conn.send_queue_bytes, 0);
        assert!(!conn.has_pending_write());
    }

    // --- SET error response tests ---

    /// A mock cache that returns a configurable error from set().
    struct FailingSetCache {
        error: cache_core::CacheError,
    }

    impl Cache for FailingSetCache {
        fn get(&self, _key: &[u8]) -> Option<cache_core::OwnedGuard> {
            None
        }

        fn with_value<F, R>(&self, _key: &[u8], _f: F) -> Option<R>
        where
            F: FnOnce(&[u8]) -> R,
        {
            None
        }

        fn get_value_ref(&self, _key: &[u8]) -> Option<cache_core::ValueRef> {
            None
        }

        fn set(
            &self,
            _key: &[u8],
            _value: &[u8],
            _ttl: Option<std::time::Duration>,
        ) -> Result<(), cache_core::CacheError> {
            Err(self.error)
        }

        fn delete(&self, _key: &[u8]) -> bool {
            false
        }

        fn contains(&self, _key: &[u8]) -> bool {
            false
        }

        fn flush(&self) {}
    }

    type StoredItem = (Vec<u8>, Vec<u8>, Option<std::time::Duration>);

    /// A cache whose `set` or `add` first reports the key at `unknown()` as only on
    /// disk, as `TieredCache` does through its verifier, then stores.
    #[derive(Default)]
    struct UnknownOnceCache {
        sets: std::sync::atomic::AtomicUsize,
        /// Every key, value and TTL stored, in order.
        stored: std::sync::Mutex<Vec<StoredItem>>,
        /// The CAS value of every `cas`, in order.
        cas_values: std::sync::Mutex<Vec<u64>>,
    }

    fn unknown() -> cache_core::Location {
        cache_core::Location::new(42)
    }

    impl Cache for UnknownOnceCache {
        fn get(&self, _key: &[u8]) -> Option<cache_core::OwnedGuard> {
            None
        }

        fn with_value<F, R>(&self, _key: &[u8], _f: F) -> Option<R>
        where
            F: FnOnce(&[u8]) -> R,
        {
            None
        }

        fn get_value_ref(&self, _key: &[u8]) -> Option<cache_core::ValueRef> {
            None
        }

        fn set(
            &self,
            key: &[u8],
            value: &[u8],
            ttl: Option<std::time::Duration>,
        ) -> Result<(), cache_core::CacheError> {
            use std::sync::atomic::Ordering;
            if self.sets.fetch_add(1, Ordering::Relaxed) == 0 {
                cache_core::key_memo::need(unknown());
                return Err(cache_core::CacheError::KeyUnresolved(unknown()));
            }
            self.stored
                .lock()
                .unwrap()
                .push((key.to_vec(), value.to_vec(), ttl));
            Ok(())
        }

        fn add(
            &self,
            key: &[u8],
            value: &[u8],
            ttl: Option<std::time::Duration>,
        ) -> Result<(), cache_core::CacheError> {
            self.set(key, value, ttl)
        }

        fn cas(
            &self,
            key: &[u8],
            value: &[u8],
            ttl: Option<std::time::Duration>,
            cas: u64,
        ) -> Result<bool, cache_core::CacheError> {
            self.cas_values.lock().unwrap().push(cas);
            self.set(key, value, ttl).map(|()| true)
        }

        fn delete(&self, _key: &[u8]) -> bool {
            false
        }

        fn contains(&self, _key: &[u8]) -> bool {
            false
        }

        fn flush(&self) {}
    }

    /// Run `process_from` with the connection's key memo installed, as the
    /// handler does.
    fn process_with_memo<C: Cache>(conn: &mut Connection, buf: &mut TestRecvBuf, cache: &C) {
        let memo = conn.key_memo.clone();
        cache_core::with_key_memo(&memo, || conn.process_from(buf, cache));
    }

    /// A command that meets a key only on disk suspends with nothing written
    /// and its bytes consumed. After the key is read it runs again, and the
    /// pipelined command after it runs only then, so responses stay in order.
    fn assert_suspends_and_resumes_in_order(request: &[u8], expected: &[u8]) {
        let cache = UnknownOnceCache::default();
        let mut conn = Connection::default();
        let mut buf = TestRecvBuf::new(request);

        process_with_memo(&mut conn, &mut buf, &cache);
        assert!(
            matches!(conn.suspended, Some(Suspended::Command(_))),
            "the command did not suspend"
        );
        assert!(
            conn.pending_write_data().is_empty(),
            "a suspended command left a response: {:?}",
            String::from_utf8_lossy(conn.pending_write_data())
        );
        assert!(
            !buf.is_empty(),
            "the next command ran before the suspended one"
        );
        assert!(!conn.should_read());

        conn.key_memo.record(unknown(), Some(b"another".to_vec()));
        let memo = conn.key_memo.clone();
        cache_core::with_key_memo(&memo, || conn.resume(&cache));
        assert!(conn.suspended.is_none());
        process_with_memo(&mut conn, &mut buf, &cache);

        assert_eq!(
            String::from_utf8_lossy(conn.pending_write_data()),
            String::from_utf8_lossy(expected)
        );
        assert!(
            conn.key_memo.is_empty(),
            "the key memo outlived its command"
        );
    }

    #[test]
    fn resp_command_waiting_on_a_disk_key_suspends_and_resumes_in_order() {
        let mut request = build_resp_set(b"a", b"1");
        request.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$1\r\nb\r\n");
        assert_suspends_and_resumes_in_order(&request, b"+OK\r\n$-1\r\n");
    }

    #[test]
    fn memcache_command_waiting_on_a_disk_key_suspends_and_resumes_in_order() {
        assert_suspends_and_resumes_in_order(
            b"set a 0 0 1\r\n1\r\nget b\r\n",
            b"STORED\r\nEND\r\n",
        );
    }

    /// A cache whose only key cannot be read by `append`, as for an item
    /// only on a committed disk segment. Records every `set`.
    struct UnreadableAppendCache {
        sets: std::sync::Mutex<Vec<Vec<u8>>>,
    }

    impl Cache for UnreadableAppendCache {
        fn get(&self, _key: &[u8]) -> Option<cache_core::OwnedGuard> {
            None
        }

        fn with_value<F, R>(&self, _key: &[u8], _f: F) -> Option<R>
        where
            F: FnOnce(&[u8]) -> R,
        {
            None
        }

        fn get_value_ref(&self, _key: &[u8]) -> Option<cache_core::ValueRef> {
            None
        }

        fn set(
            &self,
            _key: &[u8],
            value: &[u8],
            _ttl: Option<std::time::Duration>,
        ) -> Result<(), cache_core::CacheError> {
            self.sets.lock().unwrap().push(value.to_vec());
            Ok(())
        }

        fn delete(&self, _key: &[u8]) -> bool {
            false
        }

        fn contains(&self, _key: &[u8]) -> bool {
            true
        }

        fn flush(&self) {}

        fn append(&self, _key: &[u8], _data: &[u8]) -> Result<usize, cache_core::CacheError> {
            Err(cache_core::CacheError::SegmentNotAccessible)
        }
    }

    /// RESP APPEND on a key `append` cannot read answers an error and does
    /// not store the appended bytes as the whole value.
    #[test]
    fn resp_append_on_an_unreadable_key_does_not_overwrite_it() {
        let cache = UnreadableAppendCache {
            sets: std::sync::Mutex::new(Vec::new()),
        };
        let mut conn = Connection::default();

        let mut buf = TestRecvBuf::new(b"*3\r\n$6\r\nAPPEND\r\n$1\r\nk\r\n$4\r\ntail\r\n");
        conn.process_from(&mut buf, &cache);

        assert!(
            conn.pending_write_data().starts_with(b"-ERR"),
            "got {:?}",
            String::from_utf8_lossy(conn.pending_write_data())
        );
        assert!(cache.sets.lock().unwrap().is_empty(), "APPEND called set");
    }

    #[test]
    fn test_resp_set_key_too_long_returns_error() {
        let cache = FailingSetCache {
            error: cache_core::CacheError::KeyTooLong,
        };
        let mut conn = Connection::default();

        let mut buf = TestRecvBuf::new(&build_resp_set(b"foo", b"bar"));
        conn.process_from(&mut buf, &cache);

        let response = conn.pending_write_data();
        assert_eq!(
            response,
            b"-ERR key too long (max 255 bytes)\r\n",
            "Expected RESP error for KeyTooLong, got: {:?}",
            String::from_utf8_lossy(response)
        );
    }

    #[test]
    fn test_resp_set_value_too_long_returns_error() {
        let cache = FailingSetCache {
            error: cache_core::CacheError::ValueTooLong,
        };
        let mut conn = Connection::default();

        let mut buf = TestRecvBuf::new(&build_resp_set(b"foo", b"bar"));
        conn.process_from(&mut buf, &cache);

        let response = conn.pending_write_data();
        assert_eq!(
            response,
            b"-ERR value too long\r\n",
            "Expected RESP error for ValueTooLong, got: {:?}",
            String::from_utf8_lossy(response)
        );
    }

    /// An item larger than a segment is reported to the client and is not
    /// queued for retry: no eviction makes room for it. Each
    /// retry of an `OutOfMemory` set runs the cache's eviction pass again.
    #[test]
    fn test_resp_set_item_too_large_returns_error_without_retry() {
        let cache = FailingSetCache {
            error: cache_core::CacheError::ItemTooLarge {
                size: 1_048_600,
                max: 1_048_576,
            },
        };
        let mut conn = Connection::with_retry(16 * 1024 * 1024, false);

        let mut buf = TestRecvBuf::new(&build_resp_set(b"foo", b"bar"));
        conn.process_from(&mut buf, &cache);

        assert!(!conn.has_pending_retry());
        let response = conn.pending_write_data();
        assert_eq!(
            response,
            b"-ERR item too large (1048600 bytes; a segment holds at most 1048576)\r\n",
            "Expected RESP error for ItemTooLarge, got: {:?}",
            String::from_utf8_lossy(response)
        );
    }

    #[test]
    fn test_resp_set_out_of_memory_returns_ok() {
        let cache = FailingSetCache {
            error: cache_core::CacheError::OutOfMemory,
        };
        let mut conn = Connection::default();

        let mut buf = TestRecvBuf::new(&build_resp_set(b"foo", b"bar"));
        conn.process_from(&mut buf, &cache);

        let response = conn.pending_write_data();
        assert_eq!(
            response,
            b"+OK\r\n",
            "Expected silent OK for OutOfMemory, got: {:?}",
            String::from_utf8_lossy(response)
        );
    }

    #[test]
    fn test_memcache_ascii_set_key_too_long_returns_error() {
        let cache = FailingSetCache {
            error: cache_core::CacheError::KeyTooLong,
        };
        let mut conn = Connection::default();

        let mut buf = TestRecvBuf::new(b"set foo 0 0 3\r\nbar\r\n");
        conn.process_from(&mut buf, &cache);

        let response = conn.pending_write_data();
        assert_eq!(
            response,
            b"CLIENT_ERROR key too long (max 255 bytes)\r\n",
            "Expected CLIENT_ERROR for KeyTooLong, got: {:?}",
            String::from_utf8_lossy(response)
        );
    }

    #[test]
    fn test_memcache_ascii_set_out_of_memory_returns_stored() {
        let cache = FailingSetCache {
            error: cache_core::CacheError::OutOfMemory,
        };
        let mut conn = Connection::default();

        let mut buf = TestRecvBuf::new(b"set foo 0 0 3\r\nbar\r\n");
        conn.process_from(&mut buf, &cache);

        let response = conn.pending_write_data();
        assert_eq!(
            response,
            b"STORED\r\n",
            "Expected silent STORED for OutOfMemory, got: {:?}",
            String::from_utf8_lossy(response)
        );
    }

    // --- Memcache ASCII zero-copy tests ---

    #[test]
    fn test_memcache_ascii_get_hit_large_value() {
        let value = vec![b'M'; 2048];
        let cache = MockCacheWithValue::new(value.clone());
        let mut conn = Connection::default();

        let mut buf = TestRecvBuf::new(b"get foo\r\n");
        conn.process_from(&mut buf, &cache);

        // Large value should use the send queue
        assert!(
            !conn.send_queue.is_empty(),
            "memcache ASCII large value should use send queue"
        );

        let output = drain_all_pending(&mut conn);
        // Expected: VALUE foo 0 2048\r\n<2048 bytes>\r\nEND\r\n
        let expected_header = b"VALUE foo 0 2048\r\n";
        assert!(
            output.starts_with(expected_header),
            "output should start with VALUE header, got: {:?}",
            String::from_utf8_lossy(&output[..std::cmp::min(30, output.len())])
        );
        assert_eq!(
            &output[expected_header.len()..expected_header.len() + 2048],
            &value[..],
            "output should contain the value"
        );
        assert!(
            output.ends_with(b"\r\nEND\r\n"),
            "output should end with \\r\\nEND\\r\\n"
        );
        assert_eq!(
            output.len(),
            expected_header.len() + 2048 + b"\r\nEND\r\n".len()
        );
    }

    #[test]
    fn test_memcache_ascii_get_hit_small_value() {
        let value = vec![b'S'; 512];
        let cache = MockCacheWithValue::new(value.clone());
        let mut conn = Connection::default();

        let mut buf = TestRecvBuf::new(b"get foo\r\n");
        conn.process_from(&mut buf, &cache);

        // Small value should NOT use the send queue
        assert!(
            conn.send_queue.is_empty(),
            "memcache ASCII small value should NOT use send queue"
        );
        assert!(conn.has_pending_write());

        let output = drain_all_pending(&mut conn);
        let expected_header = b"VALUE foo 0 512\r\n";
        assert!(output.starts_with(expected_header));
        assert_eq!(
            &output[expected_header.len()..expected_header.len() + 512],
            &value[..]
        );
        assert!(output.ends_with(b"\r\nEND\r\n"));
    }

    #[test]
    fn test_memcache_ascii_get_miss() {
        let cache = MockCache;
        let mut conn = Connection::default();

        let mut buf = TestRecvBuf::new(b"get foo\r\n");
        conn.process_from(&mut buf, &cache);

        let output = drain_all_pending(&mut conn);
        assert_eq!(output, b"END\r\n");
    }

    // --- Memcache binary zero-copy tests ---

    #[test]
    fn test_memcache_binary_get_hit_large_value() {
        use memcache_proto::binary::{BinaryRequest, HEADER_SIZE, ParsedBinaryResponse};

        let value = vec![b'B'; 2048];
        let cache = MockCacheWithValue::new(value.clone());
        let mut conn = Connection::default();

        // Encode a binary GET request
        let mut req_buf = [0u8; 256];
        let req_len = BinaryRequest::encode_get(&mut req_buf, b"foo", 42);

        let mut buf = TestRecvBuf::new(&req_buf[..req_len]);
        conn.process_from(&mut buf, &cache);

        // Large value should use the send queue
        assert!(
            !conn.send_queue.is_empty(),
            "memcache binary large value should use send queue"
        );

        let output = drain_all_pending(&mut conn);

        // Parse the response to verify correctness
        let (resp, consumed) = ParsedBinaryResponse::parse(&output).unwrap();
        assert_eq!(consumed, output.len());
        if let ParsedBinaryResponse::Value {
            opaque,
            flags,
            value: resp_value,
            ..
        } = resp
        {
            assert_eq!(opaque, 42);
            assert_eq!(flags, 0);
            assert_eq!(resp_value, &value[..]);
        } else {
            panic!("Expected Value response, got: {:?}", resp);
        }

        // Verify total size: header(24) + extras(4) + value(2048)
        assert_eq!(output.len(), HEADER_SIZE + 4 + 2048);
    }

    #[test]
    fn test_memcache_binary_get_hit_small_value() {
        use memcache_proto::binary::{BinaryRequest, ParsedBinaryResponse};

        let value = vec![b'S'; 512];
        let cache = MockCacheWithValue::new(value.clone());
        let mut conn = Connection::default();

        let mut req_buf = [0u8; 256];
        let req_len = BinaryRequest::encode_get(&mut req_buf, b"foo", 42);

        let mut buf = TestRecvBuf::new(&req_buf[..req_len]);
        conn.process_from(&mut buf, &cache);

        // Small value should NOT use the send queue
        assert!(
            conn.send_queue.is_empty(),
            "memcache binary small value should NOT use send queue"
        );

        let output = drain_all_pending(&mut conn);
        let (resp, _) = ParsedBinaryResponse::parse(&output).unwrap();
        if let ParsedBinaryResponse::Value {
            opaque,
            value: resp_value,
            ..
        } = resp
        {
            assert_eq!(opaque, 42);
            assert_eq!(resp_value, &value[..]);
        } else {
            panic!("Expected Value response");
        }
    }

    #[test]
    fn test_memcache_binary_get_miss() {
        use memcache_proto::binary::{BinaryRequest, ParsedBinaryResponse, Status};

        let cache = MockCache;
        let mut conn = Connection::default();

        let mut req_buf = [0u8; 256];
        let req_len = BinaryRequest::encode_get(&mut req_buf, b"foo", 42);

        let mut buf = TestRecvBuf::new(&req_buf[..req_len]);
        conn.process_from(&mut buf, &cache);

        let output = drain_all_pending(&mut conn);
        let (resp, _) = ParsedBinaryResponse::parse(&output).unwrap();
        assert!(
            matches!(
                resp,
                ParsedBinaryResponse::Error {
                    status: Status::KeyNotFound,
                    opaque: 42,
                    ..
                }
            ),
            "expected KeyNotFound error, got: {:?}",
            resp
        );
    }

    #[test]
    fn test_memcache_binary_getq_miss_silent() {
        use memcache_proto::binary::BinaryRequest;

        let cache = MockCache;
        let mut conn = Connection::default();

        // Encode a quiet GET request
        let mut req_buf = [0u8; 256];
        let req_len = BinaryRequest::encode_getq(&mut req_buf, b"foo", 42);

        let mut buf = TestRecvBuf::new(&req_buf[..req_len]);
        conn.process_from(&mut buf, &cache);

        // GetQ miss should produce no response
        assert!(!conn.has_pending_write(), "GetQ miss should be silent");
    }

    #[test]
    fn test_memcache_binary_getk_hit_large_value() {
        use memcache_proto::binary::{BinaryRequest, ParsedBinaryResponse};

        let value = vec![b'K'; 2048];
        let cache = MockCacheWithValue::new(value.clone());
        let mut conn = Connection::default();

        let mut req_buf = [0u8; 256];
        let req_len = BinaryRequest::encode_getk(&mut req_buf, b"foo", 42);

        let mut buf = TestRecvBuf::new(&req_buf[..req_len]);
        conn.process_from(&mut buf, &cache);

        assert!(
            !conn.send_queue.is_empty(),
            "binary GetK large value should use send queue"
        );

        let output = drain_all_pending(&mut conn);
        let (resp, _) = ParsedBinaryResponse::parse(&output).unwrap();
        if let ParsedBinaryResponse::Value {
            opaque,
            key,
            value: resp_value,
            ..
        } = resp
        {
            assert_eq!(opaque, 42);
            assert_eq!(key, Some(b"foo".as_slice()));
            assert_eq!(resp_value, &value[..]);
        } else {
            panic!("Expected Value response with key");
        }
    }

    /// Build a RESP SET command as bytes.
    fn build_resp_set(key: &[u8], value: &[u8]) -> Vec<u8> {
        let mut cmd = Vec::new();
        cmd.extend_from_slice(b"*3\r\n$3\r\nSET\r\n");
        cmd.extend_from_slice(format!("${}\r\n", key.len()).as_bytes());
        cmd.extend_from_slice(key);
        cmd.extend_from_slice(b"\r\n");
        cmd.extend_from_slice(format!("${}\r\n", value.len()).as_bytes());
        cmd.extend_from_slice(value);
        cmd.extend_from_slice(b"\r\n");
        cmd
    }

    #[test]
    fn test_pipelined_large_sets_all_at_once() {
        let cache = MockCache;
        let mut conn = Connection::default();

        let value = vec![b'x'; 60_000];
        let mut pipeline = Vec::new();
        for i in 0..8 {
            let key = format!("key{}", i);
            pipeline.extend(build_resp_set(key.as_bytes(), &value));
        }

        // Feed the entire pipeline at once
        let mut buf = TestRecvBuf::new(&pipeline);
        conn.process_from(&mut buf, &cache);

        let response = conn.pending_write_data();
        let response_str = String::from_utf8_lossy(response);
        let ok_count = response_str.matches("+OK").count();

        assert_eq!(
            ok_count,
            8,
            "Expected 8 OKs, got {}. Response: {:?}",
            ok_count,
            &response_str[..std::cmp::min(500, response_str.len())]
        );
        assert!(
            buf.as_slice().is_empty(),
            "Buffer should be fully consumed, {} bytes remain",
            buf.len()
        );
    }

    #[test]
    fn test_pipelined_large_sets_chunked() {
        // Simulate receiving large pipelined SETs in 16KB chunks (like io_uring)
        let cache = MockCache;
        let mut conn = Connection::default();

        let value = vec![b'x'; 60_000];
        let mut pipeline = Vec::new();
        for i in 0..8 {
            let key = format!("key{}", i);
            pipeline.extend(build_resp_set(key.as_bytes(), &value));
        }

        // Feed in 16KB chunks
        let chunk_size = 16384;
        let mut buf = TestRecvBuf::new(&[]);
        let mut offset = 0;
        while offset < pipeline.len() {
            let end = std::cmp::min(offset + chunk_size, pipeline.len());
            buf.append(&pipeline[offset..end]);
            conn.process_from(&mut buf, &cache);
            offset = end;
        }

        let response = conn.pending_write_data();
        let response_str = String::from_utf8_lossy(response);
        let ok_count = response_str.matches("+OK").count();
        let err_count = response_str.matches("-ERR").count();

        assert_eq!(
            ok_count,
            8,
            "Expected 8 OKs, got {} OKs and {} ERRs. Response: {:?}",
            ok_count,
            err_count,
            &response_str[..std::cmp::min(500, response_str.len())]
        );
    }

    /// The replies to `input`, fed `chunk` bytes at a time.
    fn replies_in_chunks<C: Cache>(cache: &C, input: &[u8], chunk: usize) -> Vec<u8> {
        replies_in_chunks_with(
            Connection::with_options(8 * 1024 * 1024, false),
            cache,
            input,
            chunk,
        )
    }

    /// [`replies_in_chunks`] through `conn`.
    fn replies_in_chunks_with<C: Cache>(
        mut conn: Connection,
        cache: &C,
        input: &[u8],
        chunk: usize,
    ) -> Vec<u8> {
        let mut buf = TestRecvBuf::new(b"");
        let mut out = Vec::new();
        for part in input.chunks(chunk) {
            buf.append(part);
            conn.process_from(&mut buf, cache);
            while conn.has_pending_write() {
                let pending = conn.pending_write_data().to_vec();
                conn.advance_write(pending.len());
                out.extend_from_slice(&pending);
            }
            assert!(!conn.should_close());
        }
        assert!(buf.is_empty(), "every byte was consumed");
        out
    }

    fn binary_set(key: &[u8], value: &[u8]) -> Vec<u8> {
        let mut req = vec![0x80, 0x01];
        req.extend_from_slice(&(key.len() as u16).to_be_bytes());
        req.extend_from_slice(&[8, 0, 0, 0]);
        req.extend_from_slice(&((8 + key.len() + value.len()) as u32).to_be_bytes());
        req.extend_from_slice(&7u32.to_be_bytes());
        req.extend_from_slice(&[0; 8 + 8]);
        req.extend_from_slice(key);
        req.extend_from_slice(value);
        req
    }

    fn binary_noop() -> Vec<u8> {
        let mut req = vec![0x80, 0x0a];
        req.extend_from_slice(&[0; 22]);
        req
    }

    /// The status of each reply in `out`.
    fn binary_statuses(mut out: &[u8]) -> Vec<u16> {
        let mut statuses = Vec::new();
        while !out.is_empty() {
            assert_eq!(out[0], 0x81, "reply magic");
            statuses.push(u16::from_be_bytes([out[6], out[7]]));
            let body = u32::from_be_bytes([out[8], out[9], out[10], out[11]]) as usize;
            out = &out[24 + body..];
        }
        statuses
    }

    fn segment_cache() -> segcache::SegCache {
        segcache::SegCache::builder()
            .heap_size(8 * 1024 * 1024)
            .segment_size(1024 * 1024)
            .hashtable_power(12)
            .build()
            .unwrap()
    }

    fn slab_cache_1mb() -> slab_cache::SlabCache {
        slab_cache::SlabCache::builder()
            .heap_size(8 * 1024 * 1024)
            .slab_size(1024 * 1024)
            .hashtable_power(12)
            .build()
            .unwrap()
    }

    /// Chunk sizes that split the value, end inside it, and deliver it whole.
    const REFUSED_SET_CHUNKS: [usize; 4] = [1000, 65_537, 70_000, 4 * 1024 * 1024];

    // ── memcache binary and ASCII replies ──────────────────────────────

    /// A memcache binary request: `extras` and `key` then `value`.
    fn binary_request(opcode: u8, extras: &[u8], key: &[u8], value: &[u8]) -> Vec<u8> {
        let mut req = vec![0x80, opcode];
        req.extend_from_slice(&(key.len() as u16).to_be_bytes());
        req.extend_from_slice(&[extras.len() as u8, 0, 0, 0]);
        req.extend_from_slice(&((extras.len() + key.len() + value.len()) as u32).to_be_bytes());
        req.extend_from_slice(&7u32.to_be_bytes());
        req.extend_from_slice(&[0; 8]);
        req.extend_from_slice(extras);
        req.extend_from_slice(key);
        req.extend_from_slice(value);
        req
    }

    const OP_SET: u8 = 0x01;
    const OP_ADD: u8 = 0x02;
    const OP_INCREMENT: u8 = 0x05;
    const OP_DECREMENT: u8 = 0x06;
    const OP_REPLACE: u8 = 0x03;
    const OP_SETQ: u8 = 0x11;
    const OP_ADDQ: u8 = 0x12;
    const OP_APPEND: u8 = 0x0e;
    const OP_PREPEND: u8 = 0x0f;
    const OP_APPENDQ: u8 = 0x19;

    mod binary_cas;

    /// Storage extras: flags and expiration.
    const STORE_EXTRAS: [u8; 8] = [0; 8];

    fn heap_cache() -> heap_cache::HeapCache {
        heap_cache::HeapCache::builder()
            .memory_limit(64 * 1024 * 1024)
            .hashtable_power(12)
            .build()
            .unwrap()
    }

    /// A cache that refuses a streamed SET with a cache-pressure error.
    struct PressureCache;

    impl Cache for PressureCache {
        fn get(&self, _key: &[u8]) -> Option<cache_core::OwnedGuard> {
            None
        }

        fn with_value<F, R>(&self, _key: &[u8], _f: F) -> Option<R>
        where
            F: FnOnce(&[u8]) -> R,
        {
            None
        }

        fn get_value_ref(&self, _key: &[u8]) -> Option<cache_core::ValueRef> {
            None
        }

        fn set(
            &self,
            _key: &[u8],
            _value: &[u8],
            _ttl: Option<std::time::Duration>,
        ) -> Result<(), cache_core::CacheError> {
            Ok(())
        }

        fn begin_segment_set(
            &self,
            _key: &[u8],
            _value_len: usize,
            _ttl: Option<std::time::Duration>,
        ) -> Result<cache_core::SegmentReservation, cache_core::CacheError> {
            Err(cache_core::CacheError::OutOfMemory)
        }

        fn delete(&self, _key: &[u8]) -> bool {
            false
        }

        fn contains(&self, _key: &[u8]) -> bool {
            false
        }

        fn flush(&self) {}
    }

    /// A SET that arrives whole in one read, with nothing after it, is
    /// answered: its value is complete with its header, so no later byte
    /// runs the parser.
    #[test]
    fn binary_streaming_set_alone_in_one_read_is_answered() {
        let input = binary_set(b"foo", &[b'v'; 70_000]);
        let replies = |cache: &dyn Fn(&[u8]) -> Vec<u8>| binary_statuses(&cache(&input));
        assert_eq!(
            replies(&|i| replies_in_chunks(&segment_cache(), i, i.len())),
            [0],
            "segment"
        );
        assert_eq!(
            replies(&|i| replies_in_chunks(&slab_cache_1mb(), i, i.len())),
            [0],
            "slab"
        );
        assert_eq!(
            replies(&|i| replies_in_chunks(&heap_cache(), i, i.len())),
            [0],
            "heap"
        );
    }

    /// A large ADD, REPLACE, APPEND or PREPEND runs as itself, in every chunking.
    #[test]
    fn large_binary_add_replace_append_and_prepend_keep_their_meaning() {
        let value = vec![b'n'; 70_000];
        for chunk in [1000, 65_537, 70_100, 4 * 1024 * 1024] {
            let cache = segment_cache();
            cache.set(b"old", b"o", Duration::from_secs(60)).unwrap();
            let mut input = Vec::new();
            // ADD of an existing key: KeyExists. ADD of a new key: stored.
            input.extend(binary_request(OP_ADD, &STORE_EXTRAS, b"old", &value));
            input.extend(binary_request(OP_ADD, &STORE_EXTRAS, b"new", &value));
            // REPLACE of a missing key: KeyNotFound.
            input.extend(binary_request(OP_REPLACE, &STORE_EXTRAS, b"absent", &value));
            // APPEND and PREPEND to an existing key: stored. To a missing key: not stored.
            input.extend(binary_request(OP_APPEND, &[], b"old", &value));
            input.extend(binary_request(OP_PREPEND, &[], b"old", &value));
            input.extend(binary_request(OP_APPEND, &[], b"absent", &value));
            input.extend(binary_noop());
            let out = replies_in_chunks(&cache, &input, chunk);
            assert_eq!(
                binary_statuses(&out),
                [0x0002, 0, 0x0001, 0, 0, 0x0005, 0],
                "chunk {chunk}"
            );
            let mut expected = value.clone();
            expected.push(b'o');
            expected.extend_from_slice(&value);
            assert_eq!(
                cache.get(b"old").expect("old is kept").as_slice(),
                &expected[..],
                "chunk {chunk}: old, appended and prepended"
            );
            assert!(cache.get(b"absent").is_none(), "chunk {chunk}");
        }
    }

    /// A quiet large command answers only when it fails.
    #[test]
    fn large_quiet_binary_commands_answer_only_failures() {
        let value = vec![b'n'; 70_000];
        let cache = segment_cache();
        cache.set(b"old", b"o", Duration::from_secs(60)).unwrap();
        let mut input = Vec::new();
        input.extend(binary_request(OP_ADDQ, &STORE_EXTRAS, b"new", &value));
        input.extend(binary_request(OP_ADDQ, &STORE_EXTRAS, b"old", &value));
        input.extend(binary_request(OP_APPENDQ, &[], b"old", &value));
        input.extend(binary_request(OP_SETQ, &STORE_EXTRAS, b"q", &value));
        input.extend(binary_noop());
        let out = replies_in_chunks(&cache, &input, 70_100);
        assert_eq!(binary_statuses(&out), [0x0002, 0]);
    }

    /// A quiet small ADD answers only when it fails.
    #[test]
    fn small_quiet_binary_add_answers_only_failures() {
        let cache = segment_cache();
        let mut input = Vec::new();
        input.extend(binary_request(OP_ADDQ, &STORE_EXTRAS, b"k", b"v"));
        input.extend(binary_request(OP_ADDQ, &STORE_EXTRAS, b"k", b"v"));
        input.extend(binary_noop());
        let out = replies_in_chunks(&cache, &input, input.len());
        assert_eq!(binary_statuses(&out), [0x0002, 0]);
    }

    /// A small APPEND and PREPEND run.
    #[test]
    fn small_binary_append_and_prepend_run() {
        let cache = segment_cache();
        cache.set(b"k", b"m", Duration::from_secs(60)).unwrap();
        let mut input = binary_request(OP_APPEND, &[], b"k", b"b");
        input.extend(binary_request(OP_PREPEND, &[], b"k", b"a"));
        input.extend(binary_request(OP_APPEND, &[], b"absent", b"x"));
        let out = replies_in_chunks(&cache, &input, input.len());
        assert_eq!(binary_statuses(&out), [0, 0, 0x0005]);
        assert_eq!(cache.get(b"k").unwrap().as_slice(), b"amb");
    }

    /// A SETQ answers when the value is refused, whichever way, and a SET
    /// under cache pressure is reported stored while a SETQ is not.
    #[test]
    fn quiet_streamed_set_answers_failures_and_not_success() {
        // The slab backend refuses a value above its largest class once the
        // value has arrived.
        let mut input = binary_request(OP_SETQ, &STORE_EXTRAS, b"foo", &vec![b'v'; 1_048_000]);
        input.extend(binary_noop());
        for chunk in REFUSED_SET_CHUNKS {
            let out = replies_in_chunks(&slab_cache_1mb(), &input, chunk);
            let statuses = binary_statuses(&out);
            assert_eq!(statuses.len(), 2, "chunk {chunk}: {statuses:?}");
            assert_ne!(statuses[0], 0, "chunk {chunk}: the SETQ is refused");
        }

        // Cache pressure: a SET is reported stored, a SETQ says nothing.
        let mut input = binary_request(OP_SETQ, &STORE_EXTRAS, b"foo", &vec![b'v'; 70_000]);
        input.extend(binary_set(b"foo", &vec![b'v'; 70_000]));
        input.extend(binary_noop());
        for chunk in REFUSED_SET_CHUNKS {
            let out = replies_in_chunks(&PressureCache, &input, chunk);
            assert_eq!(binary_statuses(&out), [0, 0], "chunk {chunk}");
        }
    }

    /// `noreply` silences every reply of an ASCII storage command, the error
    /// replies as well as the success.
    #[test]
    fn ascii_noreply_storage_commands_send_no_reply() {
        const KEPT_GET: &str = "VALUE kept 0 1\r\n1\r\nEND\r\n";
        let small = "v".repeat(10);
        // 40,000 bytes does not fit the 32 KiB segments; 70,000 takes the
        // streaming path.
        let large = "v".repeat(40_000);
        let larger = "v".repeat(70_000);
        let mut cases: Vec<(String, String)> = Vec::new();
        for verb in ["set", "add", "replace", "append", "prepend"] {
            let flags = " 0 0";
            for value in [&large, &larger] {
                cases.push((
                    format!("{verb} kept{flags} {} noreply\r\n{value}\r\n", value.len()),
                    format!("{verb} refused"),
                ));
            }
        }
        // Success replies.
        cases.push((
            format!("set a 0 0 {} noreply\r\n{small}\r\n", small.len()),
            "set stored".into(),
        ));
        cases.push((
            format!("add b 0 0 {} noreply\r\n{small}\r\n", small.len()),
            "add stored".into(),
        ));
        cases.push((
            format!("add kept 0 0 {} noreply\r\n{small}\r\n", small.len()),
            "add exists".into(),
        ));
        cases.push((
            format!("replace nokey 0 0 {} noreply\r\n{small}\r\n", small.len()),
            "replace absent".into(),
        ));
        cases.push((
            format!("append nokey 0 0 {} noreply\r\n{small}\r\n", small.len()),
            "append absent".into(),
        ));
        for command in [
            "delete nokey noreply",
            "flush_all noreply",
            "incr kept 1 noreply\r\ndecr kept 1 noreply",
            "cas nokey 0 0 1 1 noreply\r\n1",
        ] {
            cases.push((format!("{command}\r\n"), command.into()));
        }
        cases.push((
            format!("set a 0 0 {} NOREPLY\r\n{larger}\r\n", larger.len()),
            "large set, upper case".into(),
        ));
        for (command, what) in cases {
            for chunk in [100, 70_000, 4 * 1024 * 1024] {
                let input = format!("{command}get kept\r\n");
                let out = replies_in_chunks(&small_segment_cache(), input.as_bytes(), chunk);
                assert_eq!(
                    String::from_utf8_lossy(&out),
                    KEPT_GET,
                    "{what}, chunk {chunk}"
                );
            }
        }
    }

    /// An expiration above 30 days is a Unix timestamp, for a value on either
    /// side of the streaming threshold.
    #[test]
    fn memcache_expirations_above_30_days_are_timestamps() {
        let expiry = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as u32
            + 100;
        let check = |cache: &segcache::SegCache, what: String| {
            let ttl = cache.ttl(b"k").unwrap_or_else(|| panic!("{what}: no TTL"));
            assert!(
                (80..=100).contains(&ttl.as_secs()),
                "{what}: TTL is {ttl:?}"
            );
        };
        let mut extras = [0u8; 8];
        extras[4..].copy_from_slice(&expiry.to_be_bytes());
        for len in [10, 70_000] {
            let value = vec![b'v'; len];
            for opcode in [OP_SET, OP_SETQ, OP_ADD, OP_REPLACE] {
                let cache = segment_cache();
                if opcode == OP_REPLACE {
                    cache.set(b"k", b"1", Duration::from_secs(9999)).unwrap();
                }
                let input = binary_request(opcode, &extras, b"k", &value);
                replies_in_chunks(&cache, &input, input.len());
                check(&cache, format!("opcode {opcode:#x}, {len} bytes"));
            }
        }
        for opcode in [OP_INCREMENT, OP_DECREMENT] {
            // Extras: delta, initial value, expiration.
            let mut extras = [0u8; 20];
            extras[16..].copy_from_slice(&expiry.to_be_bytes());
            let cache = segment_cache();
            let input = binary_request(opcode, &extras, b"k", b"");
            replies_in_chunks(&cache, &input, input.len());
            check(&cache, format!("opcode {opcode:#x}"));
        }
        for len in [10, 70_000] {
            for verb in ["set", "add", "replace", "cas"] {
                let cache = segment_cache();
                let mut unique = String::new();
                if verb == "replace" || verb == "cas" {
                    cache.set(b"k", b"1", Duration::from_secs(9999)).unwrap();
                }
                if verb == "cas" {
                    let (_, cas) = Cache::get_with_cas(&cache, b"k").unwrap();
                    unique = format!(" {cas}");
                }
                let mut input = format!("{verb} k 0 {expiry} {len}{unique}\r\n").into_bytes();
                input.extend(vec![b'v'; len]);
                input.extend_from_slice(b"\r\n");
                let out = replies_in_chunks(&cache, &input, input.len());
                assert_eq!(String::from_utf8_lossy(&out), "STORED\r\n", "{verb}");
                check(&cache, format!("ASCII {verb}, {len} bytes"));
            }
        }
    }

    /// The expiry of each memcache request in `large_buffered_sets`.
    const LARGE_SET_TTL: std::time::Duration = std::time::Duration::from_secs(60);

    /// Large SET requests for each protocol, with the reply a stored SET gets,
    /// and whether a failed store is answered at all. The mock cache gives no
    /// segment reservations, so each value is received into a buffer.
    fn large_buffered_sets(
        key: &[u8],
        value: &[u8],
    ) -> Vec<(&'static str, Vec<u8>, Vec<u8>, bool)> {
        let mut ascii = format!(
            "set {} 0 60 {}\r\n",
            String::from_utf8_lossy(key),
            value.len()
        )
        .into_bytes();
        ascii.extend_from_slice(value);
        ascii.extend_from_slice(b"\r\n");
        let mut quiet = format!(
            "set {} 0 60 {} noreply\r\n",
            String::from_utf8_lossy(key),
            value.len()
        )
        .into_bytes();
        quiet.extend_from_slice(value);
        quiet.extend_from_slice(b"\r\n");
        let binary = binary_request(OP_SET, &[0, 0, 0, 0, 0, 0, 0, 60], key, value);
        let mut binary_reply = Vec::new();
        push_binary_reply_vec(&mut binary_reply, &binary);
        vec![
            (
                "resp",
                build_resp_set(key, value),
                b"+OK\r\n".to_vec(),
                true,
            ),
            ("ascii", ascii, b"STORED\r\n".to_vec(), true),
            ("ascii noreply", quiet, Vec::new(), false),
            ("binary", binary, binary_reply, true),
        ]
    }

    /// The reply a stored binary SET gets, for the request `request`.
    fn push_binary_reply_vec(out: &mut Vec<u8>, request: &[u8]) {
        use memcache_proto::binary::{BinaryResponse, Opcode};
        let opaque = u32::from_be_bytes(request[12..16].try_into().unwrap());
        let mut buf = BytesMut::new();
        push_binary_reply(&mut buf, |o| {
            BinaryResponse::encode_stored(o, Opcode::Set, opaque, 0)
        });
        // The CAS value is not checked.
        out.extend_from_slice(&buf[..16]);
        out.extend_from_slice(&buf[24..]);
    }

    /// A large SET whose value went into a buffer, over a key that is only on
    /// disk, waits for the key to be read and is then stored whole. Its key
    /// memo is cleared, so the next large SET on the connection is stored too.
    #[test]
    fn large_buffered_set_waiting_on_a_disk_key_is_stored_after_the_read() {
        let value: Vec<u8> = (0..70_000u32).map(|i| (i % 251) as u8).collect();
        for (name, request, reply, _) in large_buffered_sets(b"k", &value) {
            let cache = UnknownOnceCache::default();
            let mut conn = Connection::new(1024 * 1024);
            process_with_memo(&mut conn, &mut TestRecvBuf::new(&request), &cache);
            assert!(
                matches!(conn.suspended, Some(Suspended::BufferedCommit { .. })),
                "{name}: the SET did not suspend"
            );
            assert!(
                conn.pending_write_data().is_empty(),
                "{name}: replied early"
            );
            assert_eq!(conn.key_memo.unresolved(), Some(unknown()), "{name}");
            assert!(cache.stored.lock().unwrap().is_empty(), "{name}");

            conn.key_memo.record(unknown(), Some(b"another".to_vec()));
            let memo = conn.key_memo.clone();
            cache_core::with_key_memo(&memo, || conn.resume(&cache));
            assert!(conn.suspended.is_none(), "{name}");
            assert!(
                conn.key_memo.is_empty(),
                "{name}: the key memo outlived the SET"
            );
            // The RESP request has no expiry and gets the default.
            let ttl = match name {
                "resp" => std::time::Duration::from_secs(3600),
                _ => LARGE_SET_TTL,
            };
            assert_eq!(
                *cache.stored.lock().unwrap(),
                [(b"k".to_vec(), value.clone(), Some(ttl))],
                "{name}: stored item"
            );
            let out = conn.pending_write_data().to_vec();
            assert_reply(name, &out, &reply);

            // The next large SET on the connection is stored at once.
            let next = large_buffered_sets(b"j", &value)
                .into_iter()
                .find(|(n, ..)| *n == name)
                .unwrap();
            let before = conn.pending_write_data().len();
            process_with_memo(&mut conn, &mut TestRecvBuf::new(&next.1), &cache);
            assert!(conn.suspended.is_none(), "{name}: the second SET suspended");
            assert_eq!(cache.stored.lock().unwrap().len(), 2, "{name}: second SET");
            assert_eq!(cache.stored.lock().unwrap()[1].0, b"j", "{name}");
            assert_reply(name, &conn.pending_write_data()[before..], &next.2);
        }
    }

    /// A binary reply is compared without its CAS field.
    fn assert_reply(name: &str, out: &[u8], expected: &[u8]) {
        if name == "binary" {
            assert_eq!(out.len(), expected.len() + 8, "{name}: reply length");
            assert_eq!(&out[..16], &expected[..16], "{name}: reply header");
            assert_eq!(&out[24..], &expected[16..], "{name}: reply body");
        } else {
            assert_eq!(
                String::from_utf8_lossy(out),
                String::from_utf8_lossy(expected),
                "{name}"
            );
        }
    }

    /// A large buffered SET whose key could not be read is answered with an
    /// error, stores nothing and leaves the key memo empty.
    #[test]
    fn large_buffered_set_whose_key_read_fails_gets_an_error() {
        let value = vec![b'v'; 70_000];
        for (name, request, _, answered) in large_buffered_sets(b"k", &value) {
            let cache = UnknownOnceCache::default();
            let mut conn = Connection::new(1024 * 1024);
            process_with_memo(&mut conn, &mut TestRecvBuf::new(&request), &cache);
            assert!(
                matches!(conn.suspended, Some(Suspended::BufferedCommit { .. })),
                "{name}: the SET did not suspend"
            );
            conn.fail_suspended(&cache);
            assert!(conn.suspended.is_none(), "{name}");
            assert!(conn.key_memo.is_empty(), "{name}");
            assert!(cache.stored.lock().unwrap().is_empty(), "{name}");
            let out = conn.pending_write_data();
            match name {
                "resp" => assert_eq!(out, b"-ERR Failed to store value\r\n"),
                "ascii" => assert_eq!(out, b"NOT_STORED\r\n"),
                "binary" => assert_ne!(binary_statuses(out), [0]),
                _ => assert!(!answered && out.is_empty(), "{name}: {out:?}"),
            }
        }
    }

    /// A large ADD that waits on a disk key runs again as the request that
    /// arrived: its opaque, key, value and expiration are kept.
    #[test]
    fn large_binary_add_waiting_on_a_disk_key_runs_again_whole() {
        let value = vec![b'v'; 70_000];
        let extras = [0, 0, 0, 0, 0, 0, 0, 60];
        let cache = UnknownOnceCache::default();
        let mut conn = Connection::new(1024 * 1024);
        let request = binary_request(OP_ADD, &extras, b"k", &value);
        let mut buf = TestRecvBuf::new(&request);
        process_with_memo(&mut conn, &mut buf, &cache);
        match &conn.suspended {
            Some(Suspended::Command(command)) => assert!(command[..] == request[..]),
            _ => panic!("the command did not suspend"),
        }
        assert!(conn.pending_write_data().is_empty());

        conn.key_memo.record(unknown(), Some(b"another".to_vec()));
        let memo = conn.key_memo.clone();
        cache_core::with_key_memo(&memo, || conn.resume(&cache));
        assert!(conn.suspended.is_none());
        let reply = conn.pending_write_data();
        assert_eq!(binary_statuses(reply), [0]);
        assert_eq!(reply[12..16], 7u32.to_be_bytes(), "opaque");
    }

    /// An ASCII `cas`, and a binary SET, ADD or REPLACE or its quiet form
    /// with a CAS value, that wait on a disk key run again as the request
    /// that arrived, with the same CAS value. The 70,000-byte binary values
    /// are streamed. The parser drops an ADD's CAS value: it is read from
    /// the request's header, which a streamed value's request keeps.
    #[test]
    fn a_cas_waiting_on_a_disk_key_runs_again_with_its_cas_value() {
        const CAS: u64 = 0x0102_0304_0506_0708;
        let extras = [0, 0, 0, 0, 0, 0, 0, 60];
        for len in [1, 70_000] {
            let value = vec![b'v'; len];
            let mut ascii = format!("cas k 0 60 {len} {CAS}\r\n").into_bytes();
            ascii.extend_from_slice(&value);
            ascii.extend_from_slice(b"\r\n");
            for (name, request) in [
                ("ascii", ascii),
                (
                    "SET",
                    binary_request_cas(OP_SET, &extras, b"k", &value, CAS),
                ),
                (
                    "SETQ",
                    binary_request_cas(OP_SETQ, &extras, b"k", &value, CAS),
                ),
                (
                    "ADD",
                    binary_request_cas(OP_ADD, &extras, b"k", &value, CAS),
                ),
                (
                    "ADDQ",
                    binary_request_cas(OP_ADDQ, &extras, b"k", &value, CAS),
                ),
                (
                    "REPLACE",
                    binary_request_cas(OP_REPLACE, &extras, b"k", &value, CAS),
                ),
                (
                    "REPLACEQ",
                    binary_request_cas(0x13, &extras, b"k", &value, CAS),
                ),
            ] {
                let what = format!("{name}, {len} bytes");
                let cache = UnknownOnceCache::default();
                let mut conn = Connection::new(1024 * 1024);
                process_with_memo(&mut conn, &mut TestRecvBuf::new(&request), &cache);
                match &conn.suspended {
                    Some(Suspended::Command(command)) => {
                        assert!(command[..] == request[..], "{what}: another request")
                    }
                    _ => panic!("{what}: the command did not suspend"),
                }
                assert!(conn.pending_write_data().is_empty(), "{what}");

                conn.key_memo.record(unknown(), Some(b"another".to_vec()));
                let memo = conn.key_memo.clone();
                cache_core::with_key_memo(&memo, || conn.resume(&cache));
                assert!(conn.suspended.is_none(), "{what}");
                assert_eq!(*cache.cas_values.lock().unwrap(), [CAS, CAS], "{what}");
                assert_eq!(
                    *cache.stored.lock().unwrap(),
                    [(b"k".to_vec(), value.clone(), Some(LARGE_SET_TTL))],
                    "{what}"
                );
                let reply = conn.pending_write_data();
                match name {
                    "ascii" => assert_eq!(reply, b"STORED\r\n", "{what}"),
                    _ if name.ends_with('Q') => {
                        assert!(reply.is_empty(), "{what}: a quiet success answered")
                    }
                    _ => assert_eq!(binary_statuses(reply), [0], "{what}"),
                }
            }
        }
    }

    /// A `noreply` SET that waits for memory stays silent however it ends.
    #[test]
    fn ascii_noreply_set_that_is_retried_sends_no_reply() {
        let cache = FailingSetCache {
            error: cache_core::CacheError::OutOfMemory,
        };
        for (line, expected) in [
            (&b"set a 0 0 1 noreply\r\n1\r\n"[..], &b""[..]),
            (b"set a 0 0 1\r\n1\r\n", b"STORED\r\n"),
        ] {
            let mut conn = Connection::with_retry(1024 * 1024, false);
            conn.process_from(&mut TestRecvBuf::new(line), &cache);
            assert!(conn.has_pending_retry());
            conn.abandon_retry();
            assert_eq!(conn.pending_write_data(), expected);
        }
    }

    /// A GET whose disk read failed is answered, as a miss.
    #[test]
    fn binary_get_that_misses_after_a_disk_read_gets_a_reply() {
        use crate::disk_io::DiskReadResponseCtx;
        let mut conn = Connection {
            protocol: DetectedProtocol::MemcacheBinary,
            ..Connection::default()
        };
        let ctx = |quiet| DiskReadResponseCtx::MemcacheBinary {
            key: b"k".to_vec(),
            opcode: 0x00,
            opaque: 9,
            quiet,
        };
        conn.write_miss_response(&ctx(false));
        assert_eq!(binary_statuses(conn.pending_write_data()), [0x0001]);
        let before = conn.pending_write_data().len();
        conn.write_miss_response(&ctx(true));
        assert_eq!(
            conn.pending_write_data().len(),
            before,
            "a quiet GET stays silent"
        );
    }

    /// An empty key is a client error for every command that reaches the cache.
    #[test]
    fn empty_keys_are_client_errors() {
        let cache = segment_cache();
        for command in [
            "*3\r\n$6\r\nAPPEND\r\n$0\r\n\r\n$1\r\nv\r\n",
            "*2\r\n$4\r\nINCR\r\n$0\r\n\r\n",
            "*2\r\n$4\r\nDECR\r\n$0\r\n\r\n",
        ] {
            let out = replies_in_chunks(&cache, command.as_bytes(), command.len());
            let out = String::from_utf8_lossy(&out);
            assert!(out.starts_with("-ERR key is empty"), "{command:?}: {out:?}");
        }
        let counter = [&[0u8; 8][..], &[0u8; 8], &[0u8; 4]].concat();
        for request in [
            binary_request(OP_ADD, &STORE_EXTRAS, b"", b"v"),
            binary_request(0x05, &counter, b"", b""),
            binary_request(0x06, &counter, b"", b""),
        ] {
            let out = replies_in_chunks(&cache, &request, request.len());
            assert_eq!(binary_statuses(&out), [0x0004], "{request:?}");
        }
    }

    /// A request that is not a storage command and claims a body no extras
    /// and key can fill is not waited for.
    #[test]
    fn binary_non_storage_request_with_a_huge_body_closes_the_connection() {
        let mut request = binary_request(0x00, &[], b"k", b"");
        request[8..12].copy_from_slice(&(1u32 << 30).to_be_bytes());
        let mut conn = Connection::default();
        let mut buf = TestRecvBuf::new(&request);
        conn.process_from(&mut buf, &segment_cache());
        assert!(conn.should_close());
        assert!(buf.is_empty());
    }

    /// `max_value_size` applies to a memcache binary value of any size.
    #[test]
    fn binary_value_above_max_value_size_is_refused_under_the_streaming_threshold() {
        fn check<C: Cache>(cache: &C) {
            let mut input = binary_set(b"k", &[b'v'; 5000]);
            input.extend(binary_request(OP_ADD, &STORE_EXTRAS, b"k2", &[b'v'; 5000]));
            input.extend(binary_set(b"k3", &[b'v'; 1000]));
            for chunk in [100, 1000, 100_000] {
                let mut conn = Connection::new(1000);
                let mut buf = TestRecvBuf::new(b"");
                let mut out = Vec::new();
                for part in input.chunks(chunk) {
                    buf.append(part);
                    conn.process_from(&mut buf, cache);
                    out.extend_from_slice(conn.pending_write_data());
                    conn.advance_write(conn.pending_write_data().len());
                }
                assert_eq!(binary_statuses(&out), [0x0003, 0x0003, 0], "chunk {chunk}");
            }
            assert!(cache.get(b"k").is_none());
            assert!(cache.get(b"k2").is_none());
            assert!(cache.get(b"k3").is_some());
        }
        check(&segment_cache());
        check(&slab_cache_1mb());
        check(&heap_cache());
    }

    #[test]
    fn incrby_and_decrby_with_the_smallest_i64_are_answered() {
        for (command, expected) in [("INCRBY", ":0\r\n"), ("DECRBY", ":9223372036854775808\r\n")] {
            let cache = segment_cache();
            let input = format!(
                "*3\r\n${}\r\n{command}\r\n$1\r\nk\r\n$20\r\n{}\r\n",
                command.len(),
                i64::MIN
            );
            let out = replies_in_chunks(&cache, input.as_bytes(), input.len());
            assert_eq!(String::from_utf8_lossy(&out), expected, "{command}");
        }
    }

    #[test]
    fn binary_streaming_set_with_a_long_key_is_refused_and_stays_in_sync() {
        let cache = segment_cache();
        let mut input = binary_set(&[b'k'; 300], &[b'v'; 70_000]);
        input.extend(binary_noop());
        for chunk in REFUSED_SET_CHUNKS {
            let out = replies_in_chunks(&cache, &input, chunk);
            assert_eq!(binary_statuses(&out), [0x0004, 0], "chunk {chunk}");
        }
    }

    #[test]
    fn binary_streaming_set_above_the_largest_slab_class_is_refused_and_stays_in_sync() {
        let cache = slab_cache_1mb();
        let mut input = binary_set(b"foo", &vec![b'v'; 1_048_000]);
        input.extend(binary_noop());
        for chunk in REFUSED_SET_CHUNKS {
            let out = replies_in_chunks(&cache, &input, chunk);
            let statuses = binary_statuses(&out);
            assert_eq!(statuses.len(), 2, "chunk {chunk}: {statuses:?}");
            assert_ne!(statuses[0], 0, "chunk {chunk}: the SET is refused");
            assert_eq!(statuses[1], 0, "chunk {chunk}: the NOOP is answered");
        }
    }

    #[test]
    fn ascii_refused_streaming_set_does_not_run_its_value_as_commands() {
        let cache = segment_cache();
        cache.set(b"kept", b"1", Duration::from_secs(60)).unwrap();
        // Larger than a segment, so no byte of it is stored.
        let value = b"\r\ndelete kept\r\n".repeat(80_000);
        let mut input = format!("set foo 0 0 {}\r\n", value.len()).into_bytes();
        input.extend_from_slice(&value);
        input.extend_from_slice(b"\r\nget kept\r\n");
        for chunk in REFUSED_SET_CHUNKS {
            let out = replies_in_chunks(&cache, &input, chunk);
            let out = String::from_utf8_lossy(&out);
            let (_set_reply, rest) = out.split_once("\r\n").unwrap();
            assert_eq!(rest, "VALUE kept 0 1\r\n1\r\nEND\r\n", "chunk {chunk}");
        }
    }

    #[test]
    fn command_after_a_binary_streaming_set_received_in_one_read_is_answered() {
        let mut input = binary_set(b"foo", &[b'v'; 70_000]);
        input.extend(binary_noop());
        let out = replies_in_chunks(&segment_cache(), &input, input.len());
        assert_eq!(binary_statuses(&out), [0, 0], "segment");
        let out = replies_in_chunks(&slab_cache_1mb(), &input, input.len());
        assert_eq!(binary_statuses(&out), [0, 0], "slab");
    }

    #[test]
    fn ascii_storage_command_that_does_not_parse_closes_the_connection() {
        let cache = segment_cache();
        cache.set(b"kept", b"1", Duration::from_secs(60)).unwrap();
        let value = b"\r\ndelete kept\r\n";
        let mut input = format!("set {} 0 0 {}\r\n", "k".repeat(251), value.len()).into_bytes();
        input.extend_from_slice(value);
        let mut conn = Connection::new(1024 * 1024);
        conn.process_from(&mut TestRecvBuf::new(&input), &cache);
        assert!(conn.pending_write_data().starts_with(b"ERROR "));
        assert!(conn.should_close());
        assert!(cache.contains(b"kept"));

        for line in [
            &b" set k x 0 1\r\n"[..],
            b"set\tk\t0\t0\t1\r\n",
            b"ms k 1\r\n",
        ] {
            let mut conn = Connection::new(1024 * 1024);
            conn.process_from(&mut TestRecvBuf::new(line), &cache);
            assert!(conn.should_close(), "{}", line.escape_ascii());
        }

        // A streamed value that is longer than its stated length.
        let mut input = b"set foo 0 0 70000\r\n".to_vec();
        input.extend_from_slice(&[b'v'; 70_000]);
        input.extend_from_slice(b"\r \r\ndelete kept\r\n");
        let mut conn = Connection::new(1024 * 1024);
        conn.process_from(&mut TestRecvBuf::new(&input), &cache);
        assert!(conn.should_close());

        // This command carries no value, so the connection stays open.
        let mut conn = Connection::new(1024 * 1024);
        conn.process_from(&mut TestRecvBuf::new(b"nonsense\r\n"), &cache);
        assert!(conn.pending_write_data().starts_with(b"ERROR "));
        assert!(!conn.should_close());
    }

    #[test]
    fn set_with_an_empty_key_is_refused_by_a_segment_cache() {
        let cache = segment_cache();
        let mut conn = Connection::new(1024 * 1024);
        let input = b"*3\r\n$3\r\nSET\r\n$0\r\n\r\n$1\r\nv\r\n*1\r\n$4\r\nPING\r\n";
        conn.process_from(&mut TestRecvBuf::new(input), &cache);
        assert_eq!(conn.pending_write_data(), b"-ERR key is empty\r\n+PONG\r\n");

        for len in [10, 70_000] {
            let mut input = binary_set(b"", &vec![b'v'; len]);
            input.extend(binary_noop());
            let out = replies_in_chunks(&cache, &input, input.len());
            assert_eq!(binary_statuses(&out), [0x0004, 0], "value of {len}");
        }
    }

    /// The item size of this SET rounds up to 2^32, which is 0 in a segment's
    /// 32-bit sizes. The test sends no byte of the value.
    #[test]
    fn binary_set_whose_item_size_exceeds_32_bits_is_not_given_a_reservation() {
        let cache = segment_cache();
        let mut input = binary_set(b"foo", b"");
        input[8..12].copy_from_slice(&u32::MAX.to_be_bytes());
        // A limit this large leaves the refusal to the cache.
        let mut conn = Connection::new(u32::MAX as usize);
        conn.process_from(&mut TestRecvBuf::new(&input), &cache);
        assert!(matches!(
            conn.streaming_state,
            StreamingState::Draining { .. }
        ));
    }

    #[test]
    fn binary_streaming_set_above_max_value_size_is_refused_and_stays_in_sync() {
        fn check<C: Cache>(cache: &C) {
            let mut input = binary_set(b"foo", &[b'v'; 70_001]);
            input.extend(binary_noop());
            input.extend(binary_set(b"foo", &[b'v'; 70_000]));
            input.extend(binary_noop());
            for chunk in REFUSED_SET_CHUNKS {
                let mut conn = Connection::new(70_000);
                let mut buf = TestRecvBuf::new(b"");
                let mut out = Vec::new();
                for part in input.chunks(chunk) {
                    buf.append(part);
                    conn.process_from(&mut buf, cache);
                    out.extend_from_slice(conn.pending_write_data());
                    conn.advance_write(conn.pending_write_data().len());
                }
                assert_eq!(binary_statuses(&out), [0x0003, 0, 0, 0], "chunk {chunk}");
            }
        }
        check(&segment_cache());
        check(&slab_cache_1mb());
    }

    #[test]
    fn commands_after_a_bad_value_terminator_do_not_run() {
        fn check<C: Cache>(cache: &C, set: &[u8], delete: &[u8]) {
            cache
                .set(b"kept", b"1", Some(Duration::from_secs(60)))
                .unwrap();
            let mut input = set.to_vec();
            input.extend_from_slice(&[b'v'; 70_000]);
            input.extend_from_slice(delete);
            let mut conn = Connection::new(1024 * 1024);
            let mut buf = TestRecvBuf::new(b"");
            for part in input.chunks(40_000) {
                buf.append(part);
                conn.process_from(&mut buf, cache);
            }
            assert!(conn.should_close());
            assert!(buf.is_empty());
            assert!(cache.contains(b"kept"));
        }
        let ascii = (&b"set foo 0 0 70000\r\n"[..], &b"delete kept\r\n"[..]);
        let resp = (
            &b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$70000\r\n"[..],
            &b"*2\r\n$3\r\nDEL\r\n$4\r\nkept\r\n"[..],
        );
        for (set, delete) in [ascii, resp] {
            check(&segment_cache(), set, delete);
            check(&slab_cache_1mb(), set, delete);
        }
    }

    #[test]
    fn binary_set_refused_on_retry_gets_an_error_reply() {
        let cache = segment_cache();
        let mut conn = Connection::new(1024 * 1024);
        conn.protocol = DetectedProtocol::MemcacheBinary;
        conn.pending_retry = Some(PendingSetRetry {
            key: vec![b'k'; 300],
            value: b"v".to_vec(),
            ttl: None,
            opaque: 7,
            quiet: false,
            condition: SetCondition::None,
        });
        assert!(conn.retry_set(&cache));
        assert_eq!(binary_statuses(conn.pending_write_data()), [0x0004]);
    }

    /// A segment cache with 32 KiB segments, holding one item. A value of
    /// 40,000 bytes takes the small path and one of 70,000 the streaming
    /// path; neither fits a segment.
    fn small_segment_cache() -> segcache::SegCache {
        let cache = segcache::SegCache::builder()
            .heap_size(16 * 32 * 1024)
            .segment_size(32 * 1024)
            .hashtable_power(10)
            .build()
            .unwrap();
        cache.set(b"kept", b"1", Duration::from_secs(60)).unwrap();
        cache
    }

    fn free_segments(cache: &segcache::SegCache) -> usize {
        Cache::internal_stats(cache).unwrap().free_segments as usize
    }

    /// The value lengths that take the small path and the streaming path.
    const LARGER_THAN_A_SEGMENT: [usize; 2] = [40_000, 70_000];

    #[test]
    fn resp_set_larger_than_a_segment_is_refused_without_taking_segments() {
        for len in LARGER_THAN_A_SEGMENT {
            let cache = small_segment_cache();
            let free = free_segments(&cache);
            let mut input = format!("*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n${len}\r\n").into_bytes();
            input.extend(vec![b'v'; len]);
            input.extend_from_slice(b"\r\n*2\r\n$3\r\nGET\r\n$4\r\nkept\r\n");
            let out = replies_in_chunks(&cache, &input, input.len());
            let out = String::from_utf8_lossy(&out);
            let (reply, rest) = out.split_once("\r\n").unwrap();
            assert!(reply.starts_with("-ERR item too large"), "{len}: {reply}");
            assert_eq!(rest, "$1\r\n1\r\n", "{len}");
            assert_eq!(free_segments(&cache), free, "{len}");
        }
    }

    #[test]
    fn resp_append_larger_than_a_segment_is_refused_without_taking_segments() {
        let cache = small_segment_cache();
        let free = free_segments(&cache);
        let len = LARGER_THAN_A_SEGMENT[0];
        let mut input = format!("*3\r\n$6\r\nAPPEND\r\n$3\r\nfoo\r\n${len}\r\n").into_bytes();
        input.extend(vec![b'v'; len]);
        input.extend_from_slice(b"\r\n*2\r\n$3\r\nGET\r\n$4\r\nkept\r\n");
        let out = replies_in_chunks(&cache, &input, input.len());
        let out = String::from_utf8_lossy(&out);
        let (reply, rest) = out.split_once("\r\n").unwrap();
        assert!(reply.starts_with("-ERR item too large"), "{reply}");
        assert_eq!(rest, "$1\r\n1\r\n");
        assert_eq!(free_segments(&cache), free);
    }

    /// APPEND makes an item larger than a segment from two values that each
    /// fit one, so `max_value_size` does not keep a client from reaching the
    /// size check.
    #[test]
    fn append_that_grows_an_item_past_a_segment_is_refused_without_taking_segments() {
        let cache = small_segment_cache();
        cache
            .set(b"grown", &[b'v'; 30_000], Duration::from_secs(60))
            .unwrap();
        let free = free_segments(&cache);
        let mut resp = b"*3\r\n$6\r\nAPPEND\r\n$5\r\ngrown\r\n$5000\r\n".to_vec();
        resp.extend([b'v'; 5000]);
        resp.extend_from_slice(b"\r\n");
        let mut ascii = b"append grown 0 0 5000\r\n".to_vec();
        ascii.extend([b'v'; 5000]);
        ascii.extend_from_slice(b"\r\n");
        for (input, expected) in [
            (resp, "-ERR item too large"),
            (ascii, "CLIENT_ERROR item too large"),
        ] {
            let out = replies_in_chunks(&cache, &input, input.len());
            let out = String::from_utf8_lossy(&out);
            assert!(out.starts_with(expected), "{out}");
        }
        assert_eq!(free_segments(&cache), free);
        assert_eq!(cache.get(b"grown").map(|v| v.len()), Some(30_000));
        assert!(cache.contains(b"kept"));
    }

    #[test]
    fn ascii_storage_commands_larger_than_a_segment_are_refused_without_taking_segments() {
        for len in LARGER_THAN_A_SEGMENT {
            for verb in ["set", "add", "replace", "cas", "append", "prepend"] {
                let cache = small_segment_cache();
                let free = free_segments(&cache);
                // Each command names `kept`, so replace, cas, append and
                // prepend find the key and reach the write.
                let cas = if verb == "cas" {
                    let out = replies_in_chunks(&cache, b"gets kept\r\n", 64);
                    let out = String::from_utf8(out).unwrap();
                    let line = out.lines().next().unwrap();
                    format!(" {}", line.rsplit(' ').next().unwrap())
                } else {
                    String::new()
                };
                let key = if verb == "add" || verb == "set" {
                    "foo"
                } else {
                    "kept"
                };
                let mut input = format!("{verb} {key} 0 0 {len}{cas}\r\n").into_bytes();
                input.extend(vec![b'v'; len]);
                input.extend_from_slice(b"\r\nget kept\r\n");
                let out = replies_in_chunks(&cache, &input, input.len());
                let out = String::from_utf8_lossy(&out);
                let (reply, rest) = out.split_once("\r\n").unwrap();
                assert!(
                    reply.starts_with("CLIENT_ERROR item too large"),
                    "{verb} {len}: {reply}"
                );
                assert_eq!(rest, "VALUE kept 0 1\r\n1\r\nEND\r\n", "{verb} {len}");
                assert_eq!(free_segments(&cache), free, "{verb} {len}");
            }
        }
    }

    #[test]
    fn binary_storage_commands_larger_than_a_segment_are_refused_without_taking_segments() {
        for len in LARGER_THAN_A_SEGMENT {
            // Set, Add and Replace.
            for (opcode, key) in [(0x01, &b"foo"[..]), (0x02, b"foo"), (0x03, b"kept")] {
                let cache = small_segment_cache();
                let free = free_segments(&cache);
                let mut input = binary_set(key, &vec![b'v'; len]);
                input[1] = opcode;
                input.extend(binary_noop());
                let out = replies_in_chunks(&cache, &input, input.len());
                assert_eq!(
                    binary_statuses(&out),
                    [0x0004, 0],
                    "opcode {opcode:#x}, {len}"
                );
                assert_eq!(free_segments(&cache), free, "opcode {opcode:#x}, {len}");
                assert!(cache.contains(b"kept"), "opcode {opcode:#x}, {len}");
            }
        }
    }

    /// The slab cache takes a streamed value into a buffer and refuses it at
    /// the commit, when no size class holds the item.
    #[test]
    fn streamed_set_refused_at_commit_gets_the_errors_text() {
        let cache = slab_cache::SlabCache::builder()
            .heap_size(16 * 64 * 1024)
            .slab_size(64 * 1024)
            .hashtable_power(10)
            .build()
            .unwrap();
        let value = vec![b'v'; 70_000];
        let text = |header: &[u8], next: &[u8]| [header, &value, b"\r\n", next].concat();

        for chunk in REFUSED_SET_CHUNKS {
            let input = text(
                b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$70000\r\n",
                b"*1\r\n$4\r\nPING\r\n",
            );
            let out = replies_in_chunks(&cache, &input, chunk);
            assert_eq!(out, b"-ERR value too long\r\n+PONG\r\n", "chunk {chunk}");

            let input = text(b"set foo 0 0 70000\r\n", b"get foo\r\n");
            let out = replies_in_chunks(&cache, &input, chunk);
            assert_eq!(
                out, b"CLIENT_ERROR value too long\r\nEND\r\n",
                "chunk {chunk}"
            );

            let input = text(b"set foo 0 0 70000 noreply\r\n", b"get foo\r\n");
            let out = replies_in_chunks(&cache, &input, chunk);
            assert_eq!(out, b"END\r\n", "chunk {chunk}");

            let mut input = binary_set(b"foo", &value);
            input.extend(binary_noop());
            let out = replies_in_chunks(&cache, &input, chunk);
            assert_eq!(binary_statuses(&out), [0x0004, 0], "chunk {chunk}");
        }
    }

    /// The replies for a value received straight into a segment, which
    /// `commit_streamed` writes.
    #[test]
    fn a_failed_segment_commit_reports_a_client_error_with_its_text() {
        use memcache_proto::binary::Opcode;
        let reply = |reply: CommitReply, error: CacheError| {
            let mut conn = Connection::new(1024 * 1024);
            conn.write_commit_reply(&reply, Err(error));
            conn.pending_write_data().to_vec()
        };
        let ascii = |noreply| CommitReply::MemcacheAscii { noreply };
        let binary = |opcode| CommitReply::MemcacheBinary { opcode, opaque: 7 };
        let (client, other) = (CacheError::ValueTooLong, CacheError::OutOfMemory);

        assert_eq!(reply(CommitReply::Resp, client), b"-ERR value too long\r\n");
        assert_eq!(
            reply(CommitReply::Resp, other),
            b"-ERR Failed to store value\r\n"
        );
        assert_eq!(
            reply(ascii(false), client),
            b"CLIENT_ERROR value too long\r\n"
        );
        assert_eq!(reply(ascii(false), other), b"NOT_STORED\r\n");
        assert_eq!(reply(ascii(true), client), b"");
        assert_eq!(
            binary_statuses(&reply(binary(Opcode::Set), client)),
            [0x0004]
        );
        assert_eq!(
            binary_statuses(&reply(binary(Opcode::Set), other)),
            [0x0005]
        );
        // A quiet command answers when it fails.
        assert_eq!(
            binary_statuses(&reply(binary(Opcode::SetQ), client)),
            [0x0004]
        );
        assert_eq!(
            binary_statuses(&reply(binary(Opcode::SetQ), other)),
            [0x0005]
        );
    }

    #[test]
    fn every_binary_status_reply_fits_push_binary_reply() {
        use memcache_proto::binary::{BinaryResponse, Opcode, Status};
        for status in (0..=u16::MAX).filter_map(Status::from_u16) {
            let mut out = BytesMut::new();
            push_binary_reply(&mut out, |b| {
                BinaryResponse::encode_error(b, Opcode::Set, 7, status)
            });
            assert!(out.len() >= 24, "{status:?}");
        }
    }

    // ── RESP SET options after a large value ───────────────────────────

    /// What a SET left behind: its replies, the stored value and the TTL
    /// left, in tens of seconds.
    #[derive(PartialEq)]
    struct SetOutcome {
        replies: Vec<u8>,
        stored: Option<Vec<u8>>,
        ttl: Option<u64>,
    }

    impl std::fmt::Debug for SetOutcome {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("SetOutcome")
                .field("replies", &String::from_utf8_lossy(&self.replies))
                .field(
                    "stored",
                    &self
                        .stored
                        .as_ref()
                        .map(|v| (v.len(), String::from_utf8_lossy(&v[..v.len().min(8)]))),
                )
                .field("ttl (tens of s)", &self.ttl)
                .finish()
        }
    }

    /// A RESP SET of `k` with `value` and `options`.
    fn resp_set_with(value: &[u8], options: &[&[u8]]) -> Vec<u8> {
        let mut req = format!(
            "*{}\r\n$3\r\nSET\r\n$1\r\nk\r\n${}\r\n",
            3 + options.len(),
            value.len()
        )
        .into_bytes();
        req.extend_from_slice(value);
        req.extend_from_slice(b"\r\n");
        for option in options {
            req.extend_from_slice(format!("${}\r\n", option.len()).as_bytes());
            req.extend_from_slice(option);
            req.extend_from_slice(b"\r\n");
        }
        req
    }

    const RESP_PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";

    fn value_of(len: usize) -> Vec<u8> {
        (0..len).map(|i| b'a' + (i % 26) as u8).collect()
    }

    /// The caches the large SET tests run over: one that gives a segment
    /// reservation, and one that does not (slab returns `Unsupported`).
    trait TtlCache: Cache {
        fn ttl_of(&self, key: &[u8]) -> Option<Duration>;
    }

    impl TtlCache for segcache::SegCache {
        fn ttl_of(&self, key: &[u8]) -> Option<Duration> {
            self.ttl(key)
        }
    }

    impl TtlCache for slab_cache::SlabCache {
        fn ttl_of(&self, key: &[u8]) -> Option<Duration> {
            self.ttl(key)
        }
    }

    /// Feed `parts` to a fresh connection one read each, with `k` holding
    /// `old` for an hour first when `old` is set, and return the outcome.
    fn set_outcome<C: TtlCache>(cache: &C, old: Option<&[u8]>, parts: &[&[u8]]) -> SetOutcome {
        cache.flush();
        if let Some(old) = old {
            cache
                .set(b"k", old, Some(Duration::from_secs(3600)))
                .unwrap();
        }
        let mut conn = Connection::with_options(8 * 1024 * 1024, false);
        let mut buf = TestRecvBuf::new(b"");
        let mut replies = Vec::new();
        for part in parts {
            buf.append(part);
            conn.process_from(&mut buf, cache);
            while conn.has_pending_write() {
                let pending = conn.pending_write_data().to_vec();
                conn.advance_write(pending.len());
                replies.extend_from_slice(&pending);
            }
        }
        assert!(buf.is_empty(), "every byte was consumed");
        assert!(!conn.should_close());
        assert!(matches!(conn.streaming_state, StreamingState::None));
        SetOutcome {
            replies,
            stored: cache.with_value(b"k", |v| v.to_vec()),
            // Rounded to tens of seconds: the two runs are not at one instant,
            // and a segment cache rounds a TTL to its bucket.
            ttl: cache.ttl_of(b"k").map(|t| (t.as_secs() + 5) / 10),
        }
    }

    /// The option sets the large SET tests send, with whether `k` holds a
    /// value first.
    fn set_option_cases() -> Vec<(Vec<&'static [u8]>, bool)> {
        vec![
            (vec![], false),
            (vec![b"EX", b"60"], true),
            (vec![b"PX", b"60000"], true),
            (vec![b"ex", b"60", b"NX"], false),
            (vec![b"NX"], true),
            (vec![b"NX"], false),
            (vec![b"XX"], true),
            (vec![b"XX"], false),
            (vec![b"XX", b"PX", b"60000"], true),
            (vec![b"FOO"], true),
            (vec![b"EX", b"abc"], true),
            (vec![b"EX"], true),
        ]
    }

    /// The outcome of a 1,000-byte SET with `options`, the reference a
    /// large SET must match, with the value replaced by `value`. The PING is
    /// sent in its own read.
    fn small_set_reference<C: TtlCache>(
        cache: &C,
        options: &[&[u8]],
        old: Option<&[u8]>,
        value: &[u8],
    ) -> SetOutcome {
        let small = value_of(1000);
        let mut outcome = set_outcome(cache, old, &[&resp_set_with(&small, options), RESP_PING]);
        if outcome.stored.as_deref() == Some(&small[..]) {
            outcome.stored = Some(value.to_vec());
        }
        outcome
    }

    fn check_large_set_options<C: TtlCache>(cache: &C) {
        let large = value_of(70_000);
        let old: &[u8] = b"old";
        for (options, present) in set_option_cases() {
            let old = present.then_some(old);
            let expected = small_set_reference(cache, &options, old, &large);
            let mut request = resp_set_with(&large, &options);
            request.extend_from_slice(RESP_PING);
            let got = set_outcome(cache, old, &[&request]);
            assert_eq!(got, expected, "options {options:?}, key present {present}");

            // Split at every byte from the end of the value to the end of the
            // options.
            let options_end = request.len() - RESP_PING.len();
            let options_len = resp_set_with(b"", &options).len() - resp_set_with(b"", &[]).len();
            let value_end = options_end - options_len - 2;
            for split in value_end - 1..=options_end {
                let got = set_outcome(cache, old, &[&request[..split], &request[split..]]);
                assert_eq!(
                    got, expected,
                    "options {options:?}, key present {present}, split at {split}"
                );
            }
        }
    }

    #[test]
    fn large_resp_set_honours_its_options_with_a_segment_reservation() {
        check_large_set_options(&segment_cache());
    }

    #[test]
    fn large_resp_set_honours_its_options_without_a_segment_reservation() {
        check_large_set_options(&slab_cache_1mb());
    }

    /// A large SET refused discards its options and leaves the next command
    /// in step: refused by the cache as larger than a segment, once its value
    /// has been received into a buffer, or as larger than the configured
    /// limit, while its value and options are drained.
    #[test]
    fn refused_large_resp_set_discards_its_options() {
        let cache = segment_cache();
        for (len, max) in [(2 * 1024 * 1024, 8 * 1024 * 1024), (100_000, 80_000)] {
            let mut request = resp_set_with(&value_of(len), &[b"EX", b"60", b"NX"]);
            request.extend_from_slice(RESP_PING);
            let mut reads: Vec<Vec<&[u8]>> = [1000, 65_537, request.len()]
                .map(|chunk| request.chunks(chunk).collect())
                .to_vec();
            // Two reads, split at every byte from the end of the value to the
            // end of the PING.
            let value_end = resp_set_with(&value_of(len), &[]).len() - 2;
            reads.extend((value_end - 1..request.len()).map(|split| {
                let (first, second) = request.split_at(split);
                vec![first, second]
            }));
            for parts in reads {
                let mut conn = Connection::with_options(max, false);
                let mut buf = TestRecvBuf::new(b"");
                let mut replies = Vec::new();
                for part in parts {
                    buf.append(part);
                    conn.process_from(&mut buf, &cache);
                    while conn.has_pending_write() {
                        let pending = conn.pending_write_data().to_vec();
                        conn.advance_write(pending.len());
                        replies.extend_from_slice(&pending);
                    }
                }
                assert!(buf.is_empty());
                let replies = String::from_utf8(replies).unwrap();
                assert!(replies.starts_with("-ERR "), "{replies:?}");
                assert!(replies.ends_with("\r\n+PONG\r\n"), "{replies:?}");
                assert_eq!(replies.matches("\r\n").count(), 2, "{replies:?}");
                assert!(!cache.contains(b"k"));
            }
        }
    }

    /// A large SET without options receives into segment memory.
    #[test]
    fn large_resp_set_without_options_takes_the_segment_path() {
        let cache = segment_cache();
        let request = resp_set_with(&value_of(70_000), &[]);
        let mut conn = Connection::default();
        let mut buf = TestRecvBuf::new(&request[..1000]);
        conn.process_from(&mut buf, &cache);
        assert!(matches!(
            conn.streaming_state,
            StreamingState::ReceivingSegment { .. }
        ));
    }

    /// A SET with options whose store meets a key only on disk waits for it
    /// with nothing written, then runs again with its options, before the
    /// next command, whatever the size of its value.
    #[test]
    fn resp_set_with_options_waiting_on_a_disk_key_runs_again_with_them() {
        let cases: [(&[&[u8]], Option<Duration>); 3] = [
            (&[b"NX"], None),
            (&[b"EX", b"60"], Some(Duration::from_secs(60))),
            (&[b"NX", b"PX", b"1500"], Some(Duration::from_millis(1500))),
        ];
        for (options, ttl) in cases {
            for len in [1000, 70_000] {
                let cache = UnknownOnceCache::default();
                let mut conn = Connection::default();
                let mut request = resp_set_with(&value_of(len), options);
                request.extend_from_slice(RESP_PING);
                let mut buf = TestRecvBuf::new(&request);
                process_with_memo(&mut conn, &mut buf, &cache);
                assert!(
                    matches!(
                        conn.suspended,
                        Some(Suspended::Command(_) | Suspended::BufferedSet { .. })
                    ),
                    "{options:?}, {len} bytes: the SET did not suspend"
                );
                assert!(conn.pending_write_data().is_empty());
                assert_eq!(buf.as_slice(), RESP_PING, "only the PING is left");

                conn.key_memo.record(unknown(), Some(b"another".to_vec()));
                let memo = conn.key_memo.clone();
                cache_core::with_key_memo(&memo, || conn.resume(&cache));
                assert!(conn.suspended.is_none());
                assert!(
                    conn.key_memo.is_empty(),
                    "{options:?}, {len} bytes: the key memo outlived the SET"
                );
                process_with_memo(&mut conn, &mut buf, &cache);

                assert_eq!(
                    String::from_utf8_lossy(conn.pending_write_data()),
                    "+OK\r\n+PONG\r\n",
                    "{options:?}, {len} bytes"
                );
                let stored = cache.stored.lock().unwrap();
                assert_eq!(stored.len(), 1);
                assert_eq!(stored[0].1, value_of(len));
                assert_eq!(stored[0].2, ttl, "{options:?}, {len} bytes");
                assert!(conn.key_memo.is_empty());
            }
        }
    }

    /// A SET with options whose key could not be read is answered with an
    /// error and stores nothing, whatever the size of its value.
    #[test]
    fn resp_set_with_options_whose_key_read_fails_gets_an_error() {
        for len in [1000, 70_000] {
            let cache = UnknownOnceCache::default();
            let mut conn = Connection::default();
            let request = resp_set_with(&value_of(len), &[b"NX"]);
            process_with_memo(&mut conn, &mut TestRecvBuf::new(&request), &cache);
            assert!(conn.suspended.is_some(), "{len} bytes");
            conn.fail_suspended(&cache);
            assert!(conn.suspended.is_none(), "{len} bytes");
            assert!(conn.key_memo.is_empty(), "{len} bytes");
            assert!(cache.stored.lock().unwrap().is_empty(), "{len} bytes");
            assert_eq!(
                String::from_utf8_lossy(conn.pending_write_data()),
                "-ERR disk read failed\r\n",
                "{len} bytes"
            );
        }
    }

    /// A SET that `NX` keeps from storing is answered with a RESP3 null on a
    /// RESP3 connection, whatever the size of its value.
    #[test]
    fn resp_set_refused_by_nx_is_answered_in_the_connections_version() {
        let cache = segment_cache();
        cache.set(b"k", b"old", Duration::from_secs(3600)).unwrap();
        for len in [1000, 70_000] {
            let mut conn = Connection {
                resp_version: RespVersion::Resp3,
                ..Default::default()
            };
            let request = resp_set_with(&value_of(len), &[b"NX"]);
            conn.process_from(&mut TestRecvBuf::new(&request), &cache);
            assert_eq!(conn.pending_write_data(), b"_\r\n", "{len} bytes");
        }
    }

    /// A SET with options that a full cache refuses, on a connection that
    /// retries, waits to retry with its TTL before the next command runs,
    /// whatever the size of its value.
    #[test]
    fn resp_set_with_options_refused_by_a_full_cache_waits_to_retry() {
        let cache = FailingSetCache {
            error: CacheError::OutOfMemory,
        };
        for len in [1000, 70_000] {
            let mut conn = Connection::with_retry(1024 * 1024, false);
            let mut request = resp_set_with(&value_of(len), &[b"EX", b"60"]);
            request.extend_from_slice(RESP_PING);
            let mut buf = TestRecvBuf::new(&request);
            conn.process_from(&mut buf, &cache);
            let retry = conn.pending_retry.as_ref().expect("a retry is pending");
            assert_eq!(retry.key, b"k");
            assert_eq!(retry.value, value_of(len));
            assert_eq!(retry.ttl, Some(Duration::from_secs(60)), "{len} bytes");
            assert!(conn.pending_write_data().is_empty());
            assert_eq!(
                buf.as_slice(),
                RESP_PING,
                "{len} bytes: only the PING is left"
            );
        }
    }

    /// A heap cache whose first `set`, `add` or `replace` is refused for lack
    /// of memory, as a full cache refuses one before eviction frees room.
    struct RefusesOnce {
        inner: heap_cache::HeapCache,
        refused: std::sync::atomic::AtomicBool,
    }

    impl RefusesOnce {
        fn new() -> Self {
            Self {
                inner: heap_cache(),
                refused: std::sync::atomic::AtomicBool::new(false),
            }
        }

        fn refuse(&self) -> Result<(), CacheError> {
            if self.refused.swap(true, std::sync::atomic::Ordering::SeqCst) {
                Ok(())
            } else {
                Err(CacheError::OutOfMemory)
            }
        }
    }

    impl Cache for RefusesOnce {
        fn get(&self, key: &[u8]) -> Option<cache_core::OwnedGuard> {
            self.inner.get(key)
        }

        fn with_value<F, R>(&self, key: &[u8], f: F) -> Option<R>
        where
            F: FnOnce(&[u8]) -> R,
        {
            self.inner.with_value(key, f)
        }

        fn get_value_ref(&self, key: &[u8]) -> Option<cache_core::ValueRef> {
            self.inner.get_value_ref(key)
        }

        fn set(&self, key: &[u8], value: &[u8], ttl: Option<Duration>) -> Result<(), CacheError> {
            self.refuse()?;
            self.inner.set(key, value, ttl)
        }

        fn add(&self, key: &[u8], value: &[u8], ttl: Option<Duration>) -> Result<(), CacheError> {
            self.refuse()?;
            self.inner.add(key, value, ttl)
        }

        fn replace(
            &self,
            key: &[u8],
            value: &[u8],
            ttl: Option<Duration>,
        ) -> Result<(), CacheError> {
            self.refuse()?;
            self.inner.replace(key, value, ttl)
        }

        fn delete(&self, key: &[u8]) -> bool {
            self.inner.delete(key)
        }

        fn contains(&self, key: &[u8]) -> bool {
            self.inner.contains(key)
        }

        fn flush(&self) {
            self.inner.flush()
        }
    }

    /// An `NX` SET on a present key and an `XX` SET on an absent one, each
    /// refused once for lack of memory, store nothing when retried and
    /// answer null; the retry keeps the condition.
    #[test]
    fn resp_set_with_nx_or_xx_keeps_its_condition_when_retried() {
        for len in [1000, 70_000] {
            for (option, present) in [(&b"NX"[..], true), (b"XX", false)] {
                for version in [RespVersion::Resp2, RespVersion::Resp3] {
                    let cache = RefusesOnce::new();
                    if present {
                        cache.inner.set(b"k", b"old", None).unwrap();
                    }
                    let mut conn = Connection::with_retry(8 * 1024 * 1024, false);
                    conn.resp_version = version;
                    let mut request = resp_set_with(&value_of(len), &[option]);
                    request.extend_from_slice(RESP_PING);
                    let mut buf = TestRecvBuf::new(&request);
                    conn.process_from(&mut buf, &cache);
                    assert!(conn.has_pending_retry(), "{len} {option:?}");
                    assert!(conn.pending_write_data().is_empty());
                    assert!(conn.retry_set(&cache), "{len} {option:?}");
                    let null: &[u8] = if version == RespVersion::Resp3 {
                        b"_\r\n"
                    } else {
                        b"$-1\r\n"
                    };
                    assert_eq!(
                        conn.pending_write_data(),
                        null,
                        "{len} {option:?} {version:?}"
                    );
                    let stored = cache.inner.with_value(b"k", |v| v.to_vec());
                    assert_eq!(
                        stored,
                        present.then(|| b"old".to_vec()),
                        "{len} {option:?} {version:?}"
                    );
                }
            }
        }
    }

    /// A refused `NX` SET on an absent key still stores when retried.
    #[test]
    fn resp_set_with_nx_stores_when_retried_and_the_key_is_absent() {
        let cache = RefusesOnce::new();
        let mut conn = Connection::with_retry(1024 * 1024, false);
        let request = resp_set_with(&value_of(1000), &[b"NX"]);
        conn.process_from(&mut TestRecvBuf::new(&request), &cache);
        assert!(conn.retry_set(&cache));
        assert_eq!(conn.pending_write_data(), b"+OK\r\n");
        assert_eq!(cache.inner.with_value(b"k", |v| v.len()), Some(1000));
    }

    /// RESP `SET XX` and memcache `replace` of a present key on a full
    /// `fifo` cache, whose own write evicts the key's segment, store the value
    /// and keep the key (CRUCIBLE-155). They answered null and `NOT_STORED`,
    /// and the key was gone. Each fill opens one segment more behind the
    /// key's, so that for one of them the command's write is the one that
    /// evicts it.
    #[test]
    fn set_xx_and_replace_keep_the_key_when_their_write_evicts_it() {
        use segcache::{EvictionPolicy, SegCache};
        const SEGMENT: usize = 64 * 1024;
        const TTL: Duration = Duration::from_secs(3600);
        const KEY: &[u8] = b"target";
        let requests: [(&[u8], &[u8]); 2] = [
            (
                b"*6\r\n$3\r\nSET\r\n$6\r\ntarget\r\n$2\r\n43\r\n$2\r\nEX\r\n$4\r\n3600\r\n$2\r\nXX\r\n",
                b"+OK\r\n",
            ),
            (b"replace target 0 3600 2\r\n43\r\n", b"STORED\r\n"),
        ];
        for (request, reply) in requests {
            let mut own_evictions = 0;
            for opened in 0..16 {
                let cache = SegCache::builder()
                    .heap_size(8 * SEGMENT)
                    .segment_size(SEGMENT)
                    .hashtable_power(12)
                    .eviction_policy(EvictionPolicy::Fifo)
                    .build()
                    .unwrap();
                let evictions = |cache: &SegCache| {
                    let stats = cache.internal_stats().unwrap();
                    stats.evictions + stats.hashtable_evictions + stats.demotions
                };
                SegCache::set(&cache, KEY, b"41", TTL).unwrap();
                // As segcache's `own_eviction_tests::fill_behind`: fill the
                // key's segment, then open `opened` more, filling each but
                // the last, with items of keys as long as the key's.
                let layer = cache.layer(0).unwrap();
                let mut i = 0;
                let mut set = |len: usize| {
                    let key = format!("f{i:05}");
                    SegCache::set(&cache, key.as_bytes(), &vec![b'x'; len], TTL).unwrap();
                    i += 1;
                };
                for round in 0..=opened {
                    if round > 0 {
                        set(2);
                        if round == opened {
                            break;
                        }
                    }
                    for len in [6000, 2] {
                        while layer.write_segment_has_room(TTL, KEY.len(), len, 0) {
                            set(len);
                        }
                    }
                }
                if evictions(&cache) > 0 || !Cache::contains(&cache, KEY) {
                    break;
                }
                let mut conn = Connection::with_options(1024 * 1024, false);
                conn.process_from(&mut TestRecvBuf::new(request), &cache);
                own_evictions += usize::from(evictions(&cache) > 0);
                assert_eq!(conn.pending_write_data(), reply, "{opened} opened");
                assert_eq!(
                    cache.get(KEY).as_deref(),
                    Some(&b"43"[..]),
                    "{opened} opened"
                );
            }
            assert!(own_evictions > 0, "no command's write evicted");
        }
    }

    /// `NX` with `XX` is a syntax error, as in Redis, and stores nothing.
    #[test]
    fn resp_set_with_nx_and_xx_is_a_syntax_error() {
        for len in [1000, 70_000] {
            for options in [[&b"NX"[..], b"XX"], [b"xx", b"nx"]] {
                for old in [None, Some(&b"old"[..])] {
                    let cache = heap_cache();
                    if let Some(old) = old {
                        cache.set(b"k", old, None).unwrap();
                    }
                    let mut conn = Connection::with_options(8 * 1024 * 1024, false);
                    let mut request = resp_set_with(&value_of(len), &options);
                    request.extend_from_slice(RESP_PING);
                    let mut buf = TestRecvBuf::new(&request);
                    conn.process_from(&mut buf, &cache);
                    assert_eq!(
                        conn.pending_write_data(),
                        b"-ERR syntax error\r\n+PONG\r\n",
                        "{len}"
                    );
                    assert_eq!(
                        cache.with_value(b"k", |v| v.to_vec()),
                        old.map(<[u8]>::to_vec)
                    );
                }
            }
        }
    }

    /// A small SET with an unknown option is answered and the commands after
    /// it in the same read are run, as for a large one.
    #[test]
    fn small_resp_set_with_an_invalid_option_does_not_discard_the_next_command() {
        for len in [1000, 70_000] {
            for options in [&[&b"FOO"[..]][..], &[b"EX", b"abc"], &[b"EX"]] {
                let cache = heap_cache();
                let mut conn = Connection::with_options(8 * 1024 * 1024, false);
                let mut request = resp_set_with(&value_of(len), options);
                request.extend_from_slice(RESP_PING);
                let mut buf = TestRecvBuf::new(&request);
                conn.process_from(&mut buf, &cache);
                let out = conn.pending_write_data();
                assert!(out.starts_with(b"-ERR "), "{len} {options:?}");
                assert!(out.ends_with(b"\r\n+PONG\r\n"), "{len} {options:?}");
                assert!(buf.is_empty());
                assert!(!cache.contains(b"k"));
            }
        }
    }

    /// A request that is well-framed RESP but not a command the server runs
    /// — the wrong number of arguments, or an unknown name — is answered and
    /// consumed whole, so the commands pipelined after it in the same read
    /// are run, as Redis runs them. The error is answered once, however the
    /// request is split across reads.
    #[test]
    fn resp_request_the_parser_refuses_does_not_discard_the_next_command() {
        let cache = segment_cache();
        for bad in [
            // GET's arity is checked by the zero-copy path's parser.
            &b"*1\r\n$3\r\nGET\r\n"[..],
            // A data-structure command's arity.
            b"*2\r\n$4\r\nHSET\r\n$1\r\nh\r\n",
            // The arity is known from the header, before the arguments
            // arrive.
            b"*3\r\n$4\r\nPING\r\n$1\r\na\r\n$1\r\nb\r\n",
            // An unknown command.
            b"*2\r\n$5\r\nWHERE\r\n$1\r\nx\r\n",
        ] {
            let mut input = bad.to_vec();
            input.extend_from_slice(RESP_PING);
            for chunk in [1, 2, 7, input.len()] {
                let out = replies_in_chunks(&cache, &input, chunk);
                let out = String::from_utf8_lossy(&out);
                assert!(
                    out.starts_with("-ERR "),
                    "{} chunk {chunk}: {out:?}",
                    bad.escape_ascii()
                );
                assert!(
                    out.ends_with("\r\n+PONG\r\n"),
                    "{} chunk {chunk}: {out:?}",
                    bad.escape_ascii()
                );
                assert_eq!(
                    out.matches("-ERR").count(),
                    1,
                    "{} chunk {chunk}: {out:?}",
                    bad.escape_ascii()
                );
            }
        }
    }

    /// FLUSHALL and FLUSHDB are returned by the parser without their
    /// arguments: the whole request is consumed, so the commands pipelined
    /// after it run. No argument, or `ASYNC` or `SYNC` in any case, flushes;
    /// any other argument, or more than one, is answered `-ERR syntax error`
    /// and flushes nothing. Each gets one reply, however the request is
    /// split across reads, and the connection stays open.
    #[test]
    fn resp_flush_with_an_argument_is_consumed_whole() {
        let cases: &[(&str, bool)] = &[
            ("FLUSHALL", true),
            ("FLUSHALL ASYNC", true),
            ("flushall sync", true),
            ("FLUSHDB SYNC", true),
            ("FlushDb Async", true),
            ("FLUSHALL LATER", false),
            ("FLUSHDB ASYNC SYNC", false),
            ("FLUSHDB ", false),
        ];
        for &(args, flushes) in cases {
            let args: Vec<&str> = args.split(' ').collect();
            let mut input = format!("*{}\r\n", args.len()).into_bytes();
            for arg in &args {
                input.extend_from_slice(format!("${}\r\n{arg}\r\n", arg.len()).as_bytes());
            }
            input.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n");
            input.extend_from_slice(RESP_PING);
            for chunk in [1, 2, 7, input.len()] {
                let cache = segment_cache();
                cache.set(b"k", b"v", Duration::from_secs(60)).unwrap();
                let conn = Connection::with_options(8 * 1024 * 1024, true);
                let out = replies_in_chunks_with(conn, &cache, &input, chunk);
                let expected: &[u8] = if flushes {
                    b"+OK\r\n$-1\r\n+PONG\r\n"
                } else {
                    b"-ERR syntax error\r\n$1\r\nv\r\n+PONG\r\n"
                };
                assert_eq!(
                    out.escape_ascii().to_string(),
                    expected.escape_ascii().to_string(),
                    "{args:?} chunk {chunk}"
                );
            }
        }
    }

    /// A flush whose argument has not all arrived does not run: it waits
    /// for the whole request.
    #[test]
    fn incomplete_resp_flush_does_not_run() {
        let input = b"*2\r\n$8\r\nFLUSHALL\r\n$5\r\nASYNC\r\n";
        for end in 1..input.len() {
            let cache = segment_cache();
            cache.set(b"k", b"v", Duration::from_secs(60)).unwrap();
            let mut conn = Connection::with_options(8 * 1024 * 1024, true);
            let mut buf = TestRecvBuf::new(&input[..end]);
            conn.process_from(&mut buf, &cache);
            assert!(!conn.has_pending_write(), "end {end}");
            assert!(cache.contains(b"k"), "end {end}");
            assert!(!conn.should_close(), "end {end}");
            buf.append(&input[end..]);
            conn.process_from(&mut buf, &cache);
            assert_eq!(conn.pending_write_data(), b"+OK\r\n", "end {end}");
            assert!(!cache.contains(b"k"), "end {end}");
            assert!(buf.is_empty(), "end {end}");
        }
    }

    /// A flush whose arguments are not bulk strings cannot be delimited: it
    /// is answered with an error, flushes nothing, and the connection
    /// closes.
    #[test]
    fn resp_flush_with_a_malformed_argument_closes_the_connection() {
        let cache = segment_cache();
        cache.set(b"k", b"v", Duration::from_secs(60)).unwrap();
        let mut conn = Connection::with_options(8 * 1024 * 1024, true);
        let mut buf = TestRecvBuf::new(b"*2\r\n$8\r\nFLUSHALL\r\n:5\r\n*1\r\n$4\r\nPING\r\n");
        conn.process_from(&mut buf, &cache);
        assert_eq!(
            conn.pending_write_data(),
            b"-ERR protocol error: invalid bulk string\r\n"
        );
        assert!(conn.should_close());
        assert!(buf.is_empty());
        assert!(cache.contains(b"k"));
    }

    /// Bytes that are not an array of bulk strings cannot be delimited, so
    /// nothing after them can be run: the error is answered and the
    /// connection closes.
    #[test]
    fn malformed_resp_closes_the_connection() {
        let cache = segment_cache();
        cache.set(b"kept", b"1", Duration::from_secs(60)).unwrap();
        for bad in [
            // An element that is not a bulk string.
            &b"*2\r\n$3\r\nGET\r\n:5\r\n"[..],
            // An array length that is not a number.
            b"*abc\r\n",
            // A negative bulk string length.
            b"*2\r\n$3\r\nDEL\r\n$-1\r\n",
        ] {
            let mut input = bad.to_vec();
            input.extend_from_slice(b"*2\r\n$3\r\nDEL\r\n$4\r\nkept\r\n");
            let mut conn = Connection::with_options(8 * 1024 * 1024, false);
            let mut buf = TestRecvBuf::new(&input);
            conn.process_from(&mut buf, &cache);
            let out = conn.pending_write_data();
            assert!(out.starts_with(b"-ERR "), "{}", bad.escape_ascii());
            assert!(conn.should_close(), "{}", bad.escape_ascii());
            assert!(buf.is_empty(), "{}", bad.escape_ascii());
            assert!(cache.contains(b"kept"), "{}", bad.escape_ascii());
        }

        // More elements than the parser accepts. Nothing follows them: a
        // scan without the limit would wait for the rest.
        let mut conn = Connection::with_options(8 * 1024 * 1024, false);
        let mut buf = TestRecvBuf::new(b"*2000000\r\n$4\r\nPING\r\n");
        conn.process_from(&mut buf, &cache);
        assert!(conn.pending_write_data().starts_with(b"-ERR "));
        assert!(conn.should_close());
        assert!(buf.is_empty());

        // A bulk string over the configured limit, which the parser refuses
        // wherever reads end, closes too, as Redis does over
        // proto-max-bulk-len.
        let mut conn = Connection::new(16);
        let mut input = b"*2\r\n$3\r\nGET\r\n$64\r\n".to_vec();
        input.extend_from_slice(&[b'k'; 64]);
        input.extend_from_slice(b"\r\n");
        let mut buf = TestRecvBuf::new(&input);
        conn.process_from(&mut buf, &cache);
        assert!(conn.pending_write_data().starts_with(b"-ERR "));
        assert!(conn.should_close());
        assert!(buf.is_empty());
    }

    /// An empty array holds no command: it gets no reply, and the command
    /// after it runs.
    #[test]
    fn an_empty_resp_array_gets_no_reply() {
        let cache = segment_cache();
        let mut conn = Connection::default();
        let mut buf = TestRecvBuf::new(b"*0\r\n*1\r\n$4\r\nPING\r\n");
        conn.process_from(&mut buf, &cache);
        assert_eq!(conn.pending_write_data(), b"+PONG\r\n");
        assert!(!conn.should_close());
        assert!(buf.is_empty());
    }

    /// A SET's options are found by their framing: bulk strings, each within
    /// the size limit.
    #[test]
    fn scan_bulk_strings_finds_the_end_of_the_options() {
        let options = b"$2\r\nEX\r\n$2\r\n60\r\n*1\r\n";
        assert_eq!(
            scan_bulk_strings(options, 2, 100),
            OptionsScan::Complete(16)
        );
        for end in 0..16 {
            assert_eq!(
                scan_bulk_strings(&options[..end], 2, 100),
                OptionsScan::Incomplete,
                "{end}"
            );
        }
        assert_eq!(
            scan_bulk_strings(b"$0\r\n\r\n", 1, 0),
            OptionsScan::Complete(6)
        );
        let long = [&b"$1000\r\n"[..], &[b'x'; 1000], b"\r\n"].concat();
        assert_eq!(
            scan_bulk_strings(&long, 1, 1000),
            OptionsScan::Complete(long.len())
        );
        // A bad length is judged once its line has ended.
        for unfinished in [&b"$\r"[..], b"$2x\r", b"$101\r"] {
            assert_eq!(
                scan_bulk_strings(unfinished, 1, 100),
                OptionsScan::Incomplete,
                "{:?}",
                String::from_utf8_lossy(unfinished)
            );
        }
        for malformed in [
            &b"*1\r\n"[..],
            b"$-1\r\n",
            b"$\r\n",
            b"$2x\r\n",
            b"$2\rx",
            b"$2\r\nEXxx",
            b"$101\r\n",
            b"$1111111111111111111111",
        ] {
            assert_eq!(
                scan_bulk_strings(malformed, 1, 100),
                OptionsScan::Malformed,
                "{:?}",
                String::from_utf8_lossy(malformed)
            );
        }
    }

    /// A large SET whose options are not bulk strings gets the error a small
    /// one gets, and the connection closes.
    #[test]
    fn large_resp_set_with_malformed_options_is_answered_with_an_error() {
        let cache = segment_cache();
        // A simple string, a length over the limit, and no length.
        for option in [&b"+EX\r\n"[..], b"$99999999\r\n", b"$\r\n"] {
            let reply = |len: usize| {
                let mut request = resp_set_with(&value_of(len), &[]);
                // Claim one option.
                request[1] = b'4';
                request.extend_from_slice(option);
                request.extend_from_slice(RESP_PING);
                let mut conn = Connection::default();
                let mut buf = TestRecvBuf::new(&request);
                conn.process_from(&mut buf, &cache);
                assert!(conn.should_close());
                assert!(buf.is_empty());
                assert!(!cache.contains(b"k"));
                assert!(matches!(conn.streaming_state, StreamingState::None));
                String::from_utf8_lossy(conn.pending_write_data()).into_owned()
            };
            let large = reply(70_000);
            assert!(large.starts_with("-ERR "), "{large:?}");
            assert_eq!(large.matches("\r\n").count(), 1, "{large:?}");
            assert_eq!(large, reply(1000));
        }
    }

    /// A SET refused as larger than the configured limit, whose options are
    /// not bulk strings, gets only its refusal, and the connection closes.
    #[test]
    fn refused_large_resp_set_with_malformed_options_gets_one_reply() {
        let cache = segment_cache();
        let mut request = resp_set_with(&value_of(100_000), &[b"EX"]);
        // Claim a second option, and send a PING in its place.
        request[1] = b'5';
        request.extend_from_slice(RESP_PING);
        let mut conn = Connection::with_options(80_000, false);
        let mut buf = TestRecvBuf::new(&request);
        conn.process_from(&mut buf, &cache);
        assert!(conn.should_close());
        assert!(buf.is_empty());
        assert_eq!(
            String::from_utf8_lossy(conn.pending_write_data()),
            "-ERR value too large: 100000 bytes exceeds 80000 byte limit\r\n"
        );
        assert!(matches!(conn.streaming_state, StreamingState::None));
    }

    /// Bytes of a refused request that an error reply repeats, such as an
    /// unknown command's name or a SET option, cannot end the reply's line
    /// or start another reply: control characters are replaced and the text
    /// is cut short. The request is answered once, and the next command runs.
    #[test]
    fn resp_error_text_from_the_request_stays_on_one_line() {
        fn request(args: &[&[u8]]) -> Vec<u8> {
            let mut req = format!("*{}\r\n", args.len()).into_bytes();
            for arg in args {
                req.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
                req.extend_from_slice(arg);
                req.extend_from_slice(b"\r\n");
            }
            req
        }
        let long = vec![b'x'; 1000];
        let cache = heap_cache();
        for bad in [
            request(&[b"foo\r\n+PONG"]),
            request(&[b"foo\n:1\x00\x1b\x7f", b"k"]),
            request(&["foo\u{85}bar".as_bytes()]),
            request(&[&long]),
            request(&[b"SET", b"k", b"v", b"EX\r\n+OK"]),
            request(&[b"HELLO", b"3", b"BAD\r\n+OK"]),
        ] {
            let mut input = bad.clone();
            input.extend_from_slice(RESP_PING);
            for chunk in [1, input.len()] {
                let out = replies_in_chunks(&cache, &input, chunk);
                let lines: Vec<&[u8]> = out.split(|&b| b == b'\n').collect();
                assert_eq!(
                    lines.len(),
                    3,
                    "{}: {}",
                    bad.escape_ascii(),
                    out.escape_ascii()
                );
                let error = lines[0];
                assert!(error.starts_with(b"-ERR "), "{}", out.escape_ascii());
                assert!(error.ends_with(b"\r"), "{}", out.escape_ascii());
                assert!(
                    !String::from_utf8_lossy(&error[..error.len() - 1]).contains(char::is_control),
                    "{}",
                    out.escape_ascii()
                );
                assert!(error.len() < 200, "{}", out.escape_ascii());
                assert_eq!(lines[1], b"+PONG\r");
                assert!(lines[2].is_empty());
            }
        }
        assert_eq!(
            replies_in_chunks(&cache, &request(&[b"WHERE", b"x"]), 64),
            b"-ERR unknown command 'WHERE'\r\n"
        );
    }

    /// A memcache ASCII command that does not parse and carries no value is
    /// answered, and the commands pipelined after it in the same read are
    /// run, as memcached runs them; however the request is split across
    /// reads.
    #[test]
    fn ascii_command_that_does_not_parse_does_not_discard_the_next_command() {
        let cache = segment_cache();
        cache.set(b"kept", b"1", Duration::from_secs(60)).unwrap();
        for bad in [
            &b"nonsense\r\n"[..],
            b"get\r\n",
            b"\r\n",
            b" \r\n",
            b"incr\r\n",
            b"delete\r\n",
        ] {
            // The next command is a storage command: its verb must not be
            // taken for the refused line's.
            let mut input = bad.to_vec();
            input.extend_from_slice(b"set new 0 0 1\r\nx\r\nget new\r\n");
            for chunk in [1, 3, input.len()] {
                let out = replies_in_chunks(&cache, &input, chunk);
                let out = String::from_utf8_lossy(&out);
                assert!(
                    out.starts_with("ERROR ")
                        && out.ends_with("\r\nSTORED\r\nVALUE new 0 1\r\nx\r\nEND\r\n"),
                    "{} chunk {chunk}: {out:?}",
                    bad.escape_ascii()
                );
            }

            let mut input = bad.to_vec();
            input.extend_from_slice(b"get kept\r\n");
            for chunk in [1, 3, input.len()] {
                let out = replies_in_chunks(&cache, &input, chunk);
                let out = String::from_utf8_lossy(&out);
                assert!(
                    out.starts_with("ERROR "),
                    "{} chunk {chunk}: {out:?}",
                    bad.escape_ascii()
                );
                assert_eq!(out.matches("ERROR").count(), 1, "{out:?}");
                assert!(
                    out.ends_with("\r\nVALUE kept 0 1\r\n1\r\nEND\r\n"),
                    "{} chunk {chunk}: {out:?}",
                    bad.escape_ascii()
                );
            }
        }

        // A line over the parser's length limit cannot be delimited: it is
        // answered and the connection closes.
        let mut conn = Connection::new(1024 * 1024);
        let input = vec![b'x'; 300 * 1024];
        let mut buf = TestRecvBuf::new(&input);
        conn.process_from(&mut buf, &cache);
        assert!(conn.pending_write_data().starts_with(b"ERROR "));
        assert!(conn.should_close());
        assert!(buf.is_empty());
    }

    /// `first_control_byte` finds the first control byte, as a byte-by-byte
    /// search does, wherever it is and whatever is around it.
    #[test]
    fn first_control_byte_matches_a_bytewise_search() {
        let naive = |d: &[u8]| d.iter().position(|&b| is_control_byte(b));
        let fillers = [b'a', b' ', 0x20, 0x21, 0x7e, 0x80, 0x9f, 0xff];
        for len in 0..40 {
            for &filler in &fillers {
                let clean = vec![filler; len];
                assert_eq!(first_control_byte(&clean), naive(&clean));
                for at in 0..len {
                    for control in [0x00, 0x01, b'\t', b'\n', b'\r', 0x1f, 0x7f] {
                        let mut d = clean.clone();
                        d[at] = control;
                        assert_eq!(first_control_byte(&d), Some(at), "{d:?}");
                        // A second one after it does not move the first.
                        if at + 1 < len {
                            d[len - 1] = 0x00;
                            assert_eq!(first_control_byte(&d), Some(at), "{d:?}");
                        }
                    }
                }
            }
        }
        // Every byte value, alone and after a control byte's borrow.
        for b in 0..=255u8 {
            let d = [b'x', b, b'x', b'x', b'x', b'x', b'x', b'x', b'x'];
            assert_eq!(first_control_byte(&d), naive(&d), "{b:#x}");
            let d = [0x1f, b, 0x20, b, b, b, b, b];
            assert_eq!(first_control_byte(&d), Some(0), "{b:#x}");
        }
    }

    /// What follows a refused line is not run when it may not be commands:
    /// after an HTTP request, and after a line in which a bare LF hides a
    /// storage command.
    #[test]
    fn ascii_input_that_is_not_memcache_runs_nothing_and_closes() {
        let cache = segment_cache();
        cache.set(b"kept", b"1", Duration::from_secs(60)).unwrap();
        for (input, commands_run) in [
            (&b"POST / HTTP/1.1\r\nHost: a\r\n\r\ndelete kept\r\n"[..], 0),
            // Parses as a `get` of two keys, and is refused before it runs.
            (b"GET / HTTP/1.1\r\nhost: a\r\n\r\ndelete kept\r\n", 0),
            (b"touch a 0\nset b 0 0 13\r\ndelete kept\r\n\r\n", 0),
        ] {
            for chunk in [1, 7, input.len()] {
                let mut conn = Connection::new(1024 * 1024);
                let mut buf = TestRecvBuf::new(b"");
                for part in input.chunks(chunk) {
                    if conn.should_close() {
                        break;
                    }
                    buf.append(part);
                    conn.process_from(&mut buf, &cache);
                }
                let out = String::from_utf8_lossy(conn.pending_write_data()).into_owned();
                assert!(conn.should_close(), "{} {out:?}", input.escape_ascii());
                assert_eq!(out.matches("ERROR ").count(), 1, "{out:?}");
                assert_eq!(out.matches("END\r\n").count(), commands_run, "{out:?}");
                assert!(cache.contains(b"kept"), "{}", input.escape_ascii());
            }
        }
    }

    /// `TTL`, `PTTL`, `EXPIRE` and `PEXPIRE` with an array count that has
    /// leading zeros, which the parser accepts up to 19 digits, are answered
    /// as GET is, not waited on for ever.
    #[test]
    fn ttl_and_expire_with_leading_zeros_in_the_count_are_answered() {
        let cache = segment_cache();
        cache.set(b"k", b"v", Duration::from_secs(60)).unwrap();
        for zeros in [0, 1, 7, 8, 9, 12, 18] {
            let z = "0".repeat(zeros);
            for (command, reply) in [
                (format!("*{z}2\r\n$3\r\nTTL\r\n$1\r\nk\r\n"), ":"),
                (format!("*{z}2\r\n$4\r\nPTTL\r\n$1\r\nk\r\n"), ":"),
                (
                    format!("*{z}3\r\n$6\r\nEXPIRE\r\n$1\r\nk\r\n$2\r\n60\r\n"),
                    ":1\r\n",
                ),
                (
                    format!("*{z}3\r\n$7\r\nPEXPIRE\r\n$1\r\nk\r\n$5\r\n60000\r\n"),
                    ":1\r\n",
                ),
            ] {
                let mut input = command.clone().into_bytes();
                input.extend_from_slice(RESP_PING);
                let out = replies_in_chunks(&cache, &input, input.len());
                let out = String::from_utf8_lossy(&out);
                assert!(out.starts_with(reply), "{command:?}: {out:?}");
                assert!(out.ends_with("\r\n+PONG\r\n"), "{command:?}: {out:?}");
            }
        }
    }

    /// A SET retry whose condition refuses the store is answered in the
    /// connection's protocol: memcache gets its own "not stored" reply, not
    /// a RESP null. Only RESP makes such a retry today.
    #[test]
    fn set_retry_refused_by_its_condition_answers_in_the_connections_protocol() {
        let cache = segment_cache();
        cache.set(b"there", b"1", Duration::from_secs(60)).unwrap();
        for (key, condition, status) in [
            (&b"there"[..], SetCondition::IfAbsent, 0x0002),
            (b"absent", SetCondition::IfPresent, 0x0001),
        ] {
            for protocol in [
                DetectedProtocol::MemcacheAscii,
                DetectedProtocol::MemcacheBinary,
            ] {
                for quiet in [false, true] {
                    let mut conn = Connection::new(1024 * 1024);
                    conn.protocol = protocol;
                    conn.pending_retry = Some(PendingSetRetry {
                        key: key.to_vec(),
                        value: b"v".to_vec(),
                        ttl: None,
                        opaque: 7,
                        quiet,
                        condition,
                    });
                    assert!(conn.retry_set(&cache));
                    assert!(!conn.has_pending_retry());
                    let out = conn.pending_write_data().to_vec();
                    match (protocol, quiet) {
                        (DetectedProtocol::MemcacheAscii, true) => {
                            assert!(out.is_empty(), "{}", out.escape_ascii())
                        }
                        (DetectedProtocol::MemcacheAscii, false) => {
                            assert_eq!(out, b"NOT_STORED\r\n")
                        }
                        _ => assert_eq!(binary_statuses(&out), [status]),
                    }
                }
            }
        }
        assert_eq!(
            cache.with_value(b"there", |v| v.to_vec()),
            Some(b"1".to_vec())
        );
        assert!(!cache.contains(b"absent"));
    }

    // ── gets and cas on each backend ───────────────────────────────────

    /// A memcache binary request as [`binary_request`] makes it, with `cas`
    /// in its CAS field.
    fn binary_request_cas(
        opcode: u8,
        extras: &[u8],
        key: &[u8],
        value: &[u8],
        cas: u64,
    ) -> Vec<u8> {
        let mut req = binary_request(opcode, extras, key, value);
        req[16..24].copy_from_slice(&cas.to_be_bytes());
        req
    }

    /// The CAS token ASCII `gets` answers for `key`, checking that it
    /// answers `value` with it.
    fn ascii_gets<C: Cache>(cache: &C, key: &str, value: &[u8], what: &str) -> u64 {
        let input = format!("gets {key}\r\n").into_bytes();
        let out = replies_in_chunks(cache, &input, input.len());
        let head = format!("VALUE {key} 0 {} ", value.len()).into_bytes();
        assert!(
            out.starts_with(&head),
            "{what}: gets {key} answered {:?}",
            String::from_utf8_lossy(&out[..out.len().min(80)])
        );
        let rest = &out[head.len()..];
        let eol = rest.windows(2).position(|w| w == b"\r\n").unwrap();
        let cas: u64 = std::str::from_utf8(&rest[..eol]).unwrap().parse().unwrap();
        let mut tail = value.to_vec();
        tail.extend_from_slice(b"\r\nEND\r\n");
        assert_eq!(&rest[eol + 2..], &tail[..], "{what}: gets {key} value");
        assert_ne!(cas, 0, "{what}: 0 is memcache's no-CAS value");
        cas
    }

    /// The reply to one ASCII `cas` of `key` to `value` with `cas`.
    fn ascii_cas<C: Cache>(cache: &C, key: &str, value: &[u8], cas: u64) -> String {
        let mut input = format!("cas {key} 0 0 {} {cas}\r\n", value.len()).into_bytes();
        input.extend_from_slice(value);
        input.extend_from_slice(b"\r\n");
        let out = replies_in_chunks(cache, &input, input.len());
        String::from_utf8(out).unwrap()
    }

    /// `gets` and `cas` over memcache ASCII, and a SET with a CAS value over
    /// memcache binary, each answer alike on every backend: `gets` answers
    /// a present key with its value and a nonzero token, `cas` stores only
    /// with the token of the value the key holds, and a binary GET answers
    /// the value with CAS 0. Before this, on slab `gets` answered a miss and
    /// `cas` CLIENT_ERROR, and on every backend a binary SET ignored its CAS
    /// value and stored. The 70,000-byte values are streamed.
    fn check_gets_and_cas<C: Cache>(cache: &C, what: &str) {
        let stale_of = |cas: u64| if cas == u64::MAX { cas - 1 } else { cas + 1 };
        for len in [2, 70_000] {
            let what = format!("{what}, {len}-byte values");
            let v = |c: u8| vec![c; len];
            let key = format!("k{len}");
            let kb = key.as_bytes();
            cache.set(kb, &v(b'a'), None).unwrap();

            // ASCII: get and gets agree; cas with another token is refused,
            // with the token stores, and the old token no longer matches.
            let input = format!("get {key}\r\n").into_bytes();
            let mut expected = format!("VALUE {key} 0 {len}\r\n").into_bytes();
            expected.extend(v(b'a'));
            expected.extend_from_slice(b"\r\nEND\r\n");
            assert_eq!(
                replies_in_chunks(cache, &input, input.len()),
                expected,
                "{what}"
            );
            // A `get` of several keys answers as a `get` of one, with no
            // token, though the parser reads it as a `gets`.
            let input = format!("get absent {key}\r\n").into_bytes();
            assert_eq!(
                replies_in_chunks(cache, &input, input.len()),
                expected,
                "{what}: a get of two keys"
            );
            let a = ascii_gets(cache, &key, &v(b'a'), &what);
            assert_eq!(
                ascii_gets(cache, &key, &v(b'a'), &what),
                a,
                "{what}: token is stable"
            );
            assert_eq!(
                ascii_cas(cache, &key, &v(b'b'), stale_of(a)),
                "EXISTS\r\n",
                "{what}"
            );
            assert_eq!(cache.get(kb).unwrap().value(), &v(b'a')[..], "{what}");
            assert_eq!(ascii_cas(cache, &key, &v(b'b'), a), "STORED\r\n", "{what}");
            let b = ascii_gets(cache, &key, &v(b'b'), &what);
            assert_ne!(a, b, "{what}: a new value has a new token");
            assert_eq!(ascii_cas(cache, &key, &v(b'c'), a), "EXISTS\r\n", "{what}");
            assert_eq!(
                ascii_cas(cache, "absent", b"x", a),
                "NOT_FOUND\r\n",
                "{what}"
            );

            // Binary GET answers the value, with CAS 0.
            let get = binary_request(0x00, &[], kb, b"");
            let out = replies_in_chunks(cache, &get, get.len());
            assert_eq!(binary_statuses(&out), [0], "{what}: binary GET");
            assert_eq!(out[16..24], [0; 8], "{what}: binary GET answers CAS 0");
            assert_eq!(&out[24 + 4..], &v(b'b')[..], "{what}: binary GET value");

            // Binary SET and SETQ with a CAS value store only with the
            // key's token; with 0 they store whatever the key holds.
            for (opcode, quiet) in [(OP_SET, false), (OP_SETQ, true)] {
                let what = format!("{what}, opcode {opcode:#x}");
                let cur = ascii_gets(cache, &key, &v(b'b'), &what);
                let req = binary_request_cas(opcode, &STORE_EXTRAS, kb, &v(b'x'), stale_of(cur));
                let out = replies_in_chunks(cache, &req, 1000);
                assert_eq!(binary_statuses(&out), [0x0002], "{what}: stale CAS");
                assert_eq!(cache.get(kb).unwrap().value(), &v(b'b')[..], "{what}");

                let req = binary_request_cas(opcode, &STORE_EXTRAS, kb, &v(b'd'), cur);
                let out = replies_in_chunks(cache, &req, 1000);
                let stored: &[u16] = if quiet { &[] } else { &[0] };
                assert_eq!(binary_statuses(&out), stored, "{what}: current CAS");
                assert_eq!(cache.get(kb).unwrap().value(), &v(b'd')[..], "{what}");

                let req = binary_request_cas(opcode, &STORE_EXTRAS, b"absent", b"x", cur);
                let out = replies_in_chunks(cache, &req, 1000);
                assert_eq!(binary_statuses(&out), [0x0001], "{what}: absent key");
                assert!(!cache.contains(b"absent"), "{what}");

                let req = binary_request(opcode, &STORE_EXTRAS, kb, &v(b'b'));
                let out = replies_in_chunks(cache, &req, 1000);
                assert_eq!(binary_statuses(&out), stored, "{what}: CAS 0");
                assert_eq!(cache.get(kb).unwrap().value(), &v(b'b')[..], "{what}");
            }
        }
    }

    #[test]
    fn gets_and_cas_on_slab() {
        check_gets_and_cas(&slab_cache_1mb(), "slab");
    }

    #[test]
    fn gets_and_cas_on_segment() {
        check_gets_and_cas(&segment_cache(), "segment");
    }

    #[test]
    fn gets_and_cas_on_heap() {
        check_gets_and_cas(&heap_cache(), "heap");
    }

    // ── get and gets of several keys ───────────────────────────────────

    /// The fields of each `VALUE` line in a memcache ASCII reply to a
    /// retrieval, in order, checking that the reply ends with `END`.
    fn value_line_fields(mut out: &[u8]) -> Vec<Vec<String>> {
        let mut lines = Vec::new();
        loop {
            let eol = out
                .windows(2)
                .position(|w| w == b"\r\n")
                .unwrap_or_else(|| panic!("unterminated reply {:?}", String::from_utf8_lossy(out)));
            let line = std::str::from_utf8(&out[..eol]).unwrap();
            out = &out[eol + 2..];
            if line == "END" {
                assert!(out.is_empty(), "bytes after END: {out:?}");
                return lines;
            }
            let fields: Vec<String> = line.split(' ').map(str::to_owned).collect();
            assert_eq!(fields[0], "VALUE", "line {line:?}");
            let len: usize = fields[3].parse().unwrap();
            assert_eq!(&out[len..len + 2], b"\r\n", "value of {line:?}");
            out = &out[len + 2..];
            lines.push(fields);
        }
    }

    /// `get` and `gets` of several keys answer as memcached 1.6.38 does:
    /// `get a b` answers `VALUE a 0 1\r\n1\r\nVALUE b 0 2\r\n22\r\nEND\r\n`,
    /// four fields per line, and `gets a b` adds the token, five. Before,
    /// `get a b` answered tokens too: memcache-proto parses a `get` of
    /// several keys as `Command::Gets`. Each is also sent a byte at a
    /// time, and in upper case, which crucible accepts and memcached does
    /// not.
    fn check_get_and_gets_of_several_keys<C: Cache>(cache: &C, what: &str) {
        cache.set(b"a", b"1", None).unwrap();
        cache.set(b"b", b"22", None).unwrap();
        for chunk in [1, 64] {
            for (get, gets) in [("get", "gets"), ("GET", "GETS")] {
                let what = format!("{what}, {get}, {chunk}-byte chunks");
                let input = format!("{get} a absent b\r\n").into_bytes();
                assert_eq!(
                    String::from_utf8(replies_in_chunks(cache, &input, chunk)).unwrap(),
                    "VALUE a 0 1\r\n1\r\nVALUE b 0 2\r\n22\r\nEND\r\n",
                    "{what}"
                );
                let input = format!("{gets} a absent b\r\n").into_bytes();
                let out = replies_in_chunks(cache, &input, chunk);
                let lines = value_line_fields(&out);
                assert_eq!(lines.len(), 2, "{what}: {gets} answered {lines:?}");
                for (line, (key, len)) in lines.iter().zip([("a", "1"), ("b", "2")]) {
                    assert_eq!(line.len(), 5, "{what}: {gets} line {line:?}");
                    assert_eq!((&line[1][..], &line[2][..], &line[3][..]), (key, "0", len));
                    let cas: u64 = line[4].parse().unwrap();
                    assert_ne!(cas, 0, "{what}: {gets} token of {key}");
                }
            }
        }
    }

    #[test]
    fn get_and_gets_of_several_keys_on_slab() {
        check_get_and_gets_of_several_keys(&slab_cache_1mb(), "slab");
    }

    #[test]
    fn get_and_gets_of_several_keys_on_segment() {
        check_get_and_gets_of_several_keys(&segment_cache(), "segment");
    }

    #[test]
    fn get_and_gets_of_several_keys_on_heap() {
        check_get_and_gets_of_several_keys(&heap_cache(), "heap");
    }

    /// A cache holding `a` = `1` and `b` = `22`. Until `resolve` is called,
    /// a read of `b` reports its key only on disk, as `TieredCache`'s
    /// verifier does. Counts the reads that make a CAS token.
    #[derive(Default)]
    struct DiskKeyBCache {
        resolved: std::sync::atomic::AtomicBool,
        cas_reads: std::sync::atomic::AtomicUsize,
    }

    impl DiskKeyBCache {
        fn read<R>(&self, key: &[u8], f: impl FnOnce(&[u8]) -> R) -> Option<R> {
            use std::sync::atomic::Ordering;
            match key {
                b"a" => Some(f(b"1")),
                b"b" if !self.resolved.load(Ordering::Relaxed) => {
                    cache_core::key_memo::need(unknown());
                    None
                }
                b"b" => Some(f(b"22")),
                _ => None,
            }
        }
    }

    impl Cache for DiskKeyBCache {
        fn get(&self, _key: &[u8]) -> Option<cache_core::OwnedGuard> {
            None
        }

        fn with_value<F, R>(&self, key: &[u8], f: F) -> Option<R>
        where
            F: FnOnce(&[u8]) -> R,
        {
            self.read(key, f)
        }

        fn with_value_cas<F, R>(&self, key: &[u8], f: F) -> Option<(R, u64)>
        where
            F: FnOnce(&[u8]) -> R,
        {
            self.cas_reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.read(key, f).map(|r| (r, 7))
        }

        fn get_value_ref(&self, _key: &[u8]) -> Option<cache_core::ValueRef> {
            None
        }

        fn set(
            &self,
            _key: &[u8],
            _value: &[u8],
            _ttl: Option<std::time::Duration>,
        ) -> Result<(), cache_core::CacheError> {
            Ok(())
        }

        fn delete(&self, _key: &[u8]) -> bool {
            false
        }

        fn contains(&self, _key: &[u8]) -> bool {
            false
        }

        fn flush(&self) {}
    }

    /// A `get` or `gets` of several keys that meets a key only on disk
    /// suspends, and once the key is read runs again from its own bytes
    /// with the same reply a `get` or `gets` answers: no token after a
    /// `get`, a token after a `gets`. A `get` makes no token at all, so on
    /// slab it hashes no value.
    #[test]
    fn get_and_gets_of_several_keys_after_a_disk_read() {
        use std::sync::atomic::Ordering;
        for (request, expected, cas_reads) in [
            (
                &b"get a b\r\n"[..],
                &b"VALUE a 0 1\r\n1\r\nVALUE b 0 2\r\n22\r\nEND\r\n"[..],
                0,
            ),
            (
                b"gets a b\r\n",
                b"VALUE a 0 1 7\r\n1\r\nVALUE b 0 2 7\r\n22\r\nEND\r\n",
                // Each key read once before the suspension, once after.
                4,
            ),
        ] {
            let what = String::from_utf8_lossy(request);
            let cache = DiskKeyBCache::default();
            let mut conn = Connection::default();
            let mut buf = TestRecvBuf::new(request);
            process_with_memo(&mut conn, &mut buf, &cache);
            assert!(
                matches!(conn.suspended, Some(Suspended::Command(_))),
                "{what}: did not suspend"
            );
            assert!(conn.pending_write_data().is_empty(), "{what}");

            cache.resolved.store(true, Ordering::Relaxed);
            conn.key_memo.record(unknown(), Some(b"b".to_vec()));
            let memo = conn.key_memo.clone();
            cache_core::with_key_memo(&memo, || conn.resume(&cache));
            assert!(conn.suspended.is_none(), "{what}: suspended again");
            assert_eq!(
                String::from_utf8_lossy(conn.pending_write_data()),
                String::from_utf8_lossy(expected),
                "{what}"
            );
            assert_eq!(
                cache.cas_reads.load(Ordering::Relaxed),
                cas_reads,
                "{what}: reads that made a token"
            );
        }
    }
}
