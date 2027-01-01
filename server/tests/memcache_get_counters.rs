//! The request counters a memcache ASCII `get` of several keys raises. The
//! counters are process-wide, so this is a test binary of its own: no other
//! test runs a command that counts while it reads them.

use cache_core::Cache;
use server::connection::{Connection, SliceRecvBuf};
use server::metrics::{GETS, HITS, MISSES};

/// `get a absent b` counts a GET, and a hit or a miss, for each key, as a
/// `get` of one key does: GETS rises by 3, HITS by 2 and MISSES by 1. The
/// parser reads a `get` of several keys as a `gets`, and the server answers
/// it through its own path, which counts for itself.
#[test]
fn a_get_of_three_keys_counts_three_gets_two_hits_and_a_miss() {
    let cache = segcache::SegCache::builder()
        .heap_size(8 * 1024 * 1024)
        .segment_size(1024 * 1024)
        .hashtable_power(12)
        .build()
        .unwrap();
    Cache::set(&cache, b"a", b"1", None).unwrap();
    Cache::set(&cache, b"b", b"22", None).unwrap();

    let (gets, hits, misses) = (GETS.value(), HITS.value(), MISSES.value());
    let mut conn = Connection::with_options(1024 * 1024, false);
    conn.process_from(&mut SliceRecvBuf::new(b"get a absent b\r\n"), &cache);
    let mut reply = Vec::new();
    while conn.has_pending_write() {
        let pending = conn.pending_write_data().to_vec();
        conn.advance_write(pending.len());
        reply.extend_from_slice(&pending);
    }

    assert_eq!(
        String::from_utf8(reply).unwrap(),
        "VALUE a 0 1\r\n1\r\nVALUE b 0 2\r\n22\r\nEND\r\n"
    );
    assert_eq!(GETS.value() - gets, 3, "GETS");
    assert_eq!(HITS.value() - hits, 2, "HITS");
    assert_eq!(MISSES.value() - misses, 1, "MISSES");
}
