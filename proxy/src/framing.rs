//! Where a client's RESP request ends, found from its framing alone.
//!
//! `resp_proto::Command::parse` does not say where a request it refuses ends,
//! and reports an unknown command or a wrong number of arguments as soon as it
//! has read the command's name. It also returns FLUSHALL and FLUSHDB without
//! reading their arguments. The proxy uses the framing to answer such a
//! request with an error and go on with the requests pipelined after it, as
//! Redis does, to consume a flush's arguments, and to tell when a request that
//! arrives in pieces has all arrived, before it is parsed. The scan follows
//! `framed_request_len` in `crucible-server`'s `connection.rs`.

use resp_proto::{ParseError, ParseOptions};

/// The most elements `resp_proto` accepts in a request array.
const MAX_ARRAY_LEN: usize = 1024 * 1024;

/// The longest bulk string a client's request may hold: 512 MiB, Redis's
/// default `proto-max-bulk-len`, so that the proxy takes the values its
/// backends take. (`resp_proto`'s default, 1 MiB, refused a SET of a longer
/// value as a protocol error.) A request is also limited as a whole by
/// `max_request`, which holds the memory a client can make the proxy keep.
pub(crate) const MAX_BULK_LEN: usize = 512 << 20;

/// The options a client's request is parsed with: `resp_proto`'s defaults,
/// but bulk strings up to [`MAX_BULK_LEN`].
pub(crate) const PARSE_OPTIONS: ParseOptions =
    ParseOptions::new().max_bulk_string_len(MAX_BULK_LEN);

/// How far the RESP request at the start of a buffer has arrived.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Framing {
    /// More bytes are needed.
    Incomplete,
    /// The request is an array of `count` bulk strings that ends `end` bytes
    /// into the buffer.
    Complete { end: usize, count: usize },
    /// Not an array of bulk strings, or over a limit: where the request ends
    /// is unknown.
    Malformed,
}

/// The framing of the request at the start of `data`: an array of bulk
/// strings, each no longer than `max_len`. Inline commands and negative array
/// lengths are `Malformed`.
#[cfg(test)]
pub(crate) fn framed_request(data: &[u8], max_len: usize) -> Framing {
    Scan::default().resume(data, max_len)
}

/// How far the scan of the incomplete request at the start of a client's
/// buffer has got, kept between reads so that each read resumes the scan
/// where it stopped rather than at the start of the request. Scanning a
/// request read in many pieces then costs in proportion to its length, not
/// to its square.
///
/// A scan stops at the start of an element whose length line, contents or
/// end have not all arrived, so what it resumes on is that element's length
/// line, at most 22 bytes.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Scan {
    /// The request's element count and how many of its elements are left,
    /// once its header has been read.
    elements: Option<(usize, usize)>,
    /// The offset of the next element, once the header has been read.
    pos: usize,
}

impl Scan {
    /// Whether nothing of the request has been scanned: the scan would
    /// start at its start.
    pub(crate) fn is_fresh(&self) -> bool {
        self.elements.is_none()
    }

    /// Scan on from where the last scan stopped. `data` is the buffer the
    /// last scan was given, with more bytes after it: the request starts at
    /// its start. `Incomplete` keeps where the scan stopped; `Complete` and
    /// `Malformed` start the next scan afresh, for the next request.
    pub(crate) fn resume(&mut self, data: &[u8], max_len: usize) -> Framing {
        let framing = self.scan(data, max_len);
        if framing != Framing::Incomplete {
            *self = Scan::default();
        }
        framing
    }

    fn scan(&mut self, data: &[u8], max_len: usize) -> Framing {
        let (count, mut left) = match self.elements {
            Some(elements) => elements,
            None => {
                let Some(rest) = data.strip_prefix(b"*") else {
                    return if data.is_empty() {
                        Framing::Incomplete
                    } else {
                        Framing::Malformed
                    };
                };
                let Some(count) = read_len(rest, MAX_ARRAY_LEN) else {
                    return Framing::Malformed;
                };
                let Some((count, header)) = count else {
                    return Framing::Incomplete;
                };
                self.pos = 1 + header;
                (count, count)
            }
        };
        let mut pos = self.pos;
        let framing = loop {
            if left == 0 {
                break Framing::Complete { end: pos, count };
            }
            match data.get(pos) {
                None => break Framing::Incomplete,
                Some(b'$') => {}
                Some(_) => break Framing::Malformed,
            }
            let Some(len) = read_len(&data[pos + 1..], max_len) else {
                break Framing::Malformed;
            };
            let Some((len, header)) = len else {
                break Framing::Incomplete;
            };
            let end = pos + 1 + header + len;
            match data.get(end..end + 2) {
                None => break Framing::Incomplete,
                Some(b"\r\n") => pos = end + 2,
                Some(_) => break Framing::Malformed,
            }
            left -= 1;
        };
        self.elements = Some((count, left));
        self.pos = pos;
        framing
    }
}

/// Read a decimal length ended by `\r\n` at the start of `data`, no greater
/// than `max`. `Some(None)` if the line has not all arrived; `None` if it is
/// not such a length. On success, the length and the bytes its line took.
fn read_len(data: &[u8], max: usize) -> Option<Option<(usize, usize)>> {
    // Enough digits for any length up to `usize::MAX`; a longer run is not a
    // length the parser accepts.
    const MAX_DIGITS: usize = 20;
    let digits = data.iter().take_while(|b| b.is_ascii_digit()).count();
    if digits > MAX_DIGITS {
        return None;
    }
    match (data.get(digits), data.get(digits + 1)) {
        (None, _) if digits < MAX_DIGITS => return Some(None),
        (Some(b'\r'), None) => return Some(None),
        (Some(b'\r'), Some(b'\n')) if digits > 0 => {}
        _ => return None,
    }
    let len = std::str::from_utf8(&data[..digits])
        .ok()?
        .parse::<usize>()
        .ok()
        .filter(|&len| len <= max)?;
    Some(Some((len, digits + 2)))
}

/// The bulk strings of a well-framed request, as [`Scan`] found it
/// complete: its command name, then each argument.
pub(crate) fn elements(request: &[u8]) -> impl Iterator<Item = &[u8]> {
    // Skip the array header.
    let mut pos = request
        .iter()
        .position(|&b| b == b'\n')
        .map_or(request.len(), |p| p + 1);
    std::iter::from_fn(move || {
        let rest = request.get(pos..).filter(|r| r.first() == Some(&b'$'))?;
        let line = rest.iter().position(|&b| b == b'\n')? + 1;
        let len: usize = std::str::from_utf8(&rest[1..line - 2]).ok()?.parse().ok()?;
        let value = rest.get(line..line + len)?;
        pos += line + len + 2;
        Some(value)
    })
}

/// The reply to a well-framed request `request` that `Command::parse`
/// refused with `e`: `-ERR unknown command 'NAME'`, `-ERR wrong number of
/// arguments for 'name' command`, or an error that names the bad argument.
/// The commands after it are run in order, as in Redis, though Redis accepts
/// some requests refused here, such as `PING message` and `DEL k1 k2`, and
/// its unknown-command error goes on to list the arguments. Text from the
/// client is cut to 128 bytes and has its control characters replaced, so
/// that the reply is one line.
pub(crate) fn error_reply(request: &[u8], e: &ParseError) -> Vec<u8> {
    let name = elements(request).next().unwrap_or_default();
    let msg = match e {
        ParseError::UnknownCommand(_) => {
            format!("unknown command '{}'", client_text(name))
        }
        ParseError::WrongArity(_) => format!(
            "wrong number of arguments for '{}' command",
            client_text(name).to_ascii_lowercase()
        ),
        ParseError::Protocol(msg) => client_text(msg.as_bytes()),
        e => client_text(e.to_string().as_bytes()),
    };
    format!("-ERR {msg}\r\n").into_bytes()
}

/// The reply to a flush whose arguments are not `ASYNC` or `SYNC`, or are more
/// than one: Redis's.
pub(crate) const FLUSH_SYNTAX_ERROR: &[u8] = b"-ERR syntax error\r\n";

/// Whether the arguments of a FLUSHALL or FLUSHDB, `request` being the whole
/// well-framed request, are ones Redis accepts: none, or one of `ASYNC` and
/// `SYNC`. Either way the proxy sends the backends a plain flush.
pub(crate) fn flush_args_valid(request: &[u8]) -> bool {
    let mut args = elements(request).skip(1);
    match (args.next(), args.next()) {
        (None, _) => true,
        (Some(arg), None) => {
            arg.eq_ignore_ascii_case(b"ASYNC") || arg.eq_ignore_ascii_case(b"SYNC")
        }
        (Some(_), Some(_)) => false,
    }
}

/// `text` from a client, made safe to put in a one-line reply: cut to 128
/// bytes, and each control character, CR and LF among them, replaced by a
/// space. `client_text` in `crucible-server`'s `connection.rs` does the same.
fn client_text(text: &[u8]) -> String {
    const MAX: usize = 128;
    String::from_utf8_lossy(&text[..text.len().min(MAX)])
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(args: &[&[u8]]) -> Vec<u8> {
        let mut req = format!("*{}\r\n", args.len()).into_bytes();
        for arg in args {
            req.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            req.extend_from_slice(arg);
            req.extend_from_slice(b"\r\n");
        }
        req
    }

    #[test]
    fn a_whole_request_ends_after_its_last_argument() {
        let mut data = request(&[b"FLUSHALL", b"ASYNC"]);
        let end = data.len();
        data.extend_from_slice(&request(&[b"PING"]));
        assert_eq!(
            framed_request(&data, MAX_BULK_LEN),
            Framing::Complete { end, count: 2 }
        );
    }

    #[test]
    fn every_prefix_of_a_request_is_incomplete() {
        let data = request(&[b"SET", b"key", b"a value\r\nwith a break"]);
        for len in 0..data.len() {
            assert_eq!(
                framed_request(&data[..len], MAX_BULK_LEN),
                Framing::Incomplete,
                "{len}"
            );
        }
    }

    #[test]
    fn a_resumed_scan_finds_what_a_whole_scan_does() {
        let mut data = request(&[b"MGET", b"a", b"bb", b"a value\r\nwith a break", b""]);
        let end = data.len();
        data.extend_from_slice(&request(&[b"PING"]));
        for step in 1..8 {
            let mut scan = Scan::default();
            let mut len = 0;
            let framing = loop {
                len = (len + step).min(data.len());
                match scan.resume(&data[..len], MAX_BULK_LEN) {
                    Framing::Incomplete => assert!(len < end, "{step} {len}"),
                    framing => break framing,
                }
            };
            assert_eq!(framing, Framing::Complete { end, count: 5 }, "{step}");
            assert!(scan.is_fresh());
        }
    }

    #[test]
    fn a_scan_stops_at_the_element_that_has_not_arrived() {
        let data = request(&[b"MGET", b"a", b"bb"]);
        let third = data.len() - b"$2\r\nbb\r\n".len();
        let mut scan = Scan::default();
        // Into the third element's contents.
        assert_eq!(
            scan.resume(&data[..third + 5], MAX_BULK_LEN),
            Framing::Incomplete
        );
        assert_eq!(
            scan,
            Scan {
                elements: Some((3, 1)),
                pos: third
            }
        );
        // The bytes before the third element are not looked at again.
        let mut garbled = data.clone();
        garbled[..third].fill(b'x');
        assert_eq!(
            scan.resume(&garbled, MAX_BULK_LEN),
            Framing::Complete {
                end: data.len(),
                count: 3
            }
        );
    }

    #[test]
    fn a_resumed_scan_finds_broken_framing() {
        let data = b"*2\r\n$3\r\nGET\r\n:1\r\n";
        let mut scan = Scan::default();
        assert_eq!(scan.resume(&data[..13], MAX_BULK_LEN), Framing::Incomplete);
        assert_eq!(scan.resume(data, MAX_BULK_LEN), Framing::Malformed);
        assert!(scan.is_fresh());
    }

    #[test]
    fn an_empty_array_is_complete() {
        assert_eq!(
            framed_request(b"*0\r\n", MAX_BULK_LEN),
            Framing::Complete { end: 4, count: 0 }
        );
    }

    #[test]
    fn broken_framing_is_malformed() {
        for data in [
            b"PING\r\n".as_slice(),
            b"*-1\r\n",
            b"*1\r\n:1\r\n",
            b"*1\r\n$4\r\nPINGxx",
            b"*1x\r\n",
            b"*\r\n",
            b"*1\r\n$\r\n",
            b"*1\r\n$-1\r\n",
            b"*2000000\r\n",
            b"*1\r\n$123456789012345678901",
        ] {
            assert_eq!(
                framed_request(data, MAX_BULK_LEN),
                Framing::Malformed,
                "{}",
                String::from_utf8_lossy(data)
            );
        }
    }

    #[test]
    fn a_bulk_string_over_the_limit_is_malformed() {
        assert_eq!(
            framed_request(b"*2\r\n$3\r\nGET\r\n$11\r\n", 10),
            Framing::Malformed
        );
    }

    #[test]
    fn elements_are_the_name_and_arguments() {
        let data = request(&[b"FOO", b"a\r\nb", b""]);
        let got: Vec<&[u8]> = elements(&data).collect();
        assert_eq!(got, [b"FOO".as_slice(), b"a\r\nb", b""]);
    }

    #[test]
    fn an_unknown_command_is_named_on_one_line() {
        let data = request(&[b"FO\r\nO", b"x"]);
        let e = resp_proto::Command::parse(&data).unwrap_err();
        assert_eq!(error_reply(&data, &e), b"-ERR unknown command 'FO  O'\r\n");
        // Other control characters are replaced too.
        let data = request(&[b"F\x00O\x1bO\x7f", b"x"]);
        let e = resp_proto::Command::parse(&data).unwrap_err();
        assert_eq!(error_reply(&data, &e), b"-ERR unknown command 'F O O '\r\n");
    }

    #[test]
    fn a_wrong_arity_names_the_command_as_redis_does() {
        let data = request(&[b"GET", b"a", b"b"]);
        let e = resp_proto::Command::parse(&data).unwrap_err();
        assert_eq!(
            error_reply(&data, &e),
            b"-ERR wrong number of arguments for 'get' command\r\n"
        );
    }

    #[test]
    fn flush_takes_async_or_sync_alone() {
        for (args, valid) in [
            (&[b"FLUSHALL".as_slice()][..], true),
            (&[b"FLUSHALL", b"ASYNC"], true),
            (&[b"flushdb", b"sync"], true),
            (&[b"FLUSHALL", b"LATER"], false),
            (&[b"FLUSHALL", b"ASYNC", b"SYNC"], false),
        ] {
            assert_eq!(flush_args_valid(&request(args)), valid, "{args:?}");
        }
    }
}
