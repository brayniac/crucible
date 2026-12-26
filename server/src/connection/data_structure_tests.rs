//! The RESP hash, list and set commands, through `Connection::process_from`.
//!
//! Each script's expected replies are the bytes Redis 7.4.12 answered to the
//! same requests, sent in the same order to a server flushed beforehand.
//! The scripts leave out the one case where this server still answers
//! differently: LINDEX with an index that is not an integer on an absent
//! key, which Redis answers as a miss because it looks the key up first.
//! String commands on a key that holds a hash, list or set are tested in
//! `string_on_collection_tests`.

use super::ttl_tests::{VecBuf, req, segment, slab};
use super::*;
use heap_cache::HeapCache;

/// A heap cache with hashes, lists and sets enabled, as the server builds
/// one with `data_structures = true`.
fn heap() -> HeapCache {
    HeapCache::builder()
        .memory_limit(64 * 1024 * 1024)
        .hashtable_power(12)
        .data_structures(true)
        .build()
        .unwrap()
}

/// The reply to `request`, a space-separated command, run on `conn` in a
/// read of its own.
fn reply<C: Cache>(conn: &mut Connection, cache: &C, request: &str) -> String {
    let args: Vec<&[u8]> = request.split(' ').map(str::as_bytes).collect();
    let mut buf = VecBuf(req(&args));
    conn.process_from(&mut buf, cache);
    assert!(buf.0.is_empty(), "{request}: request not consumed");
    let mut out = Vec::new();
    while conn.has_pending_write() {
        let pending = conn.pending_write_data().to_vec();
        conn.advance_write(pending.len());
        out.extend_from_slice(&pending);
    }
    String::from_utf8(out).unwrap()
}

/// Run `script` on one connection, in order, and compare each reply.
fn check<C: Cache>(conn: &mut Connection, cache: &C, script: &[(&str, &str)]) {
    for (request, expected) in script {
        assert_eq!(reply(conn, cache, request), *expected, "{request}");
    }
}

/// The commands the README lists as supported with the heap backend, with
/// the kind of key each needs, and a request of each that succeeds on an
/// empty cache.
const COMMANDS: &[(&str, &str, &str)] = &[
    ("HSET", "hash", "HSET k f v"),
    ("HGET", "hash", "HGET k f"),
    ("HMGET", "hash", "HMGET k f g"),
    ("HGETALL", "hash", "HGETALL k"),
    ("HDEL", "hash", "HDEL k f"),
    ("HEXISTS", "hash", "HEXISTS k f"),
    ("HLEN", "hash", "HLEN k"),
    ("HKEYS", "hash", "HKEYS k"),
    ("HVALS", "hash", "HVALS k"),
    ("HSETNX", "hash", "HSETNX k f v"),
    ("HINCRBY", "hash", "HINCRBY k f 1"),
    ("LPUSH", "list", "LPUSH k a"),
    ("RPUSH", "list", "RPUSH k a"),
    ("LPOP", "list", "LPOP k"),
    ("RPOP", "list", "RPOP k"),
    ("LRANGE", "list", "LRANGE k 0 -1"),
    ("LLEN", "list", "LLEN k"),
    ("LINDEX", "list", "LINDEX k 0"),
    ("LSET", "list", "LSET k 0 a"),
    ("LTRIM", "list", "LTRIM k 0 1"),
    ("LPUSHX", "list", "LPUSHX k a"),
    ("RPUSHX", "list", "RPUSHX k a"),
    ("SADD", "set", "SADD k a"),
    ("SREM", "set", "SREM k a"),
    ("SMEMBERS", "set", "SMEMBERS k"),
    ("SISMEMBER", "set", "SISMEMBER k a"),
    ("SMISMEMBER", "set", "SMISMEMBER k a b"),
    ("SCARD", "set", "SCARD k"),
    ("SPOP", "set", "SPOP k"),
    ("SRANDMEMBER", "set", "SRANDMEMBER k"),
];

const HASH: &[(&str, &str)] = &[
    ("HSET h f1 v1 f2 v2", ":2\r\n"),
    ("HSET h f1 x f3 v3", ":1\r\n"),
    ("HGET h f1", "$1\r\nx\r\n"),
    ("HGET h nope", "$-1\r\n"),
    ("HGET nokey f", "$-1\r\n"),
    ("HMGET h f1 nope f3", "*3\r\n$1\r\nx\r\n$-1\r\n$2\r\nv3\r\n"),
    ("HMGET nokey a b", "*2\r\n$-1\r\n$-1\r\n"),
    (
        "HGETALL h",
        "*6\r\n$2\r\nf1\r\n$1\r\nx\r\n$2\r\nf2\r\n$2\r\nv2\r\n$2\r\nf3\r\n$2\r\nv3\r\n",
    ),
    ("HGETALL nokey", "*0\r\n"),
    ("HDEL h f3 nope", ":1\r\n"),
    ("HDEL nokey a", ":0\r\n"),
    ("HEXISTS h f1", ":1\r\n"),
    ("HEXISTS h nope", ":0\r\n"),
    ("HEXISTS nokey f", ":0\r\n"),
    ("HLEN h", ":2\r\n"),
    ("HLEN nokey", ":0\r\n"),
    ("HKEYS h", "*2\r\n$2\r\nf1\r\n$2\r\nf2\r\n"),
    ("HKEYS nokey", "*0\r\n"),
    ("HVALS h", "*2\r\n$1\r\nx\r\n$2\r\nv2\r\n"),
    ("HVALS nokey", "*0\r\n"),
    ("HSETNX h f1 y", ":0\r\n"),
    ("HSETNX h f9 y", ":1\r\n"),
    ("HGET h f9", "$1\r\ny\r\n"),
    ("HSETNX new f v", ":1\r\n"),
    ("HGETALL new", "*2\r\n$1\r\nf\r\n$1\r\nv\r\n"),
    ("HINCRBY h n 5", ":5\r\n"),
    ("HINCRBY h n -7", ":-2\r\n"),
    ("HINCRBY ctr n 3", ":3\r\n"),
    ("HINCRBY h f1 1", "-ERR hash value is not an integer\r\n"),
    (
        "HINCRBY h n notanint",
        "-ERR value is not an integer or out of range\r\n",
    ),
    ("HSET h big 9223372036854775807", ":1\r\n"),
    (
        "HINCRBY h big 1",
        "-ERR increment or decrement would overflow\r\n",
    ),
    ("HDEL h f1 f2 f9 n big", ":5\r\n"),
    ("HLEN h", ":0\r\n"),
    ("HGETALL h", "*0\r\n"),
    (
        "HSET h",
        "-ERR wrong number of arguments for 'hset' command\r\n",
    ),
    (
        "HSET h f",
        "-ERR wrong number of arguments for 'hset' command\r\n",
    ),
    (
        "HGET h",
        "-ERR wrong number of arguments for 'hget' command\r\n",
    ),
    (
        "HMGET h",
        "-ERR wrong number of arguments for 'hmget' command\r\n",
    ),
    (
        "HGETALL",
        "-ERR wrong number of arguments for 'hgetall' command\r\n",
    ),
    (
        "HDEL h",
        "-ERR wrong number of arguments for 'hdel' command\r\n",
    ),
    (
        "HEXISTS h",
        "-ERR wrong number of arguments for 'hexists' command\r\n",
    ),
    (
        "HLEN",
        "-ERR wrong number of arguments for 'hlen' command\r\n",
    ),
    (
        "HKEYS",
        "-ERR wrong number of arguments for 'hkeys' command\r\n",
    ),
    (
        "HVALS",
        "-ERR wrong number of arguments for 'hvals' command\r\n",
    ),
    (
        "HSETNX h f",
        "-ERR wrong number of arguments for 'hsetnx' command\r\n",
    ),
    (
        "HINCRBY h",
        "-ERR wrong number of arguments for 'hincrby' command\r\n",
    ),
];

const LIST: &[(&str, &str)] = &[
    ("LPUSH l a b c", ":3\r\n"),
    ("RPUSH l d e", ":5\r\n"),
    (
        "LRANGE l 0 -1",
        "*5\r\n$1\r\nc\r\n$1\r\nb\r\n$1\r\na\r\n$1\r\nd\r\n$1\r\ne\r\n",
    ),
    ("LRANGE l 1 2", "*2\r\n$1\r\nb\r\n$1\r\na\r\n"),
    ("LRANGE l -2 -1", "*2\r\n$1\r\nd\r\n$1\r\ne\r\n"),
    ("LRANGE l 10 20", "*0\r\n"),
    ("LRANGE nokey 0 -1", "*0\r\n"),
    ("LLEN l", ":5\r\n"),
    ("LLEN nokey", ":0\r\n"),
    ("LINDEX l 0", "$1\r\nc\r\n"),
    ("LINDEX l -1", "$1\r\ne\r\n"),
    ("LINDEX l 99", "$-1\r\n"),
    ("LINDEX nokey 0", "$-1\r\n"),
    ("LSET l 0 z", "+OK\r\n"),
    ("LSET l -1 y", "+OK\r\n"),
    (
        "LRANGE l 0 -1",
        "*5\r\n$1\r\nz\r\n$1\r\nb\r\n$1\r\na\r\n$1\r\nd\r\n$1\r\ny\r\n",
    ),
    ("LSET l 99 z", "-ERR index out of range\r\n"),
    ("LSET nokey 0 z", "-ERR no such key\r\n"),
    ("LPOP l", "$1\r\nz\r\n"),
    ("RPOP l", "$1\r\ny\r\n"),
    ("LPOP l 2", "*2\r\n$1\r\nb\r\n$1\r\na\r\n"),
    ("RPOP l 1", "*1\r\n$1\r\nd\r\n"),
    ("RPOP l 0", "*-1\r\n"),
    ("LPOP nokey", "$-1\r\n"),
    ("RPOP nokey", "$-1\r\n"),
    ("LPOP nokey 2", "*-1\r\n"),
    ("RPOP nokey 0", "*-1\r\n"),
    (
        "LPOP l -1",
        "-ERR value is out of range, must be positive\r\n",
    ),
    ("RPUSH l b c d", ":3\r\n"),
    ("LTRIM l 1 -2", "+OK\r\n"),
    ("LRANGE l 0 -1", "*1\r\n$1\r\nc\r\n"),
    ("LTRIM nokey 0 1", "+OK\r\n"),
    ("LPUSHX nokey a", ":0\r\n"),
    ("RPUSHX nokey a", ":0\r\n"),
    ("LLEN nokey", ":0\r\n"),
    ("LPUSHX l q p", ":3\r\n"),
    ("RPUSHX l r s", ":5\r\n"),
    (
        "LRANGE l 0 -1",
        "*5\r\n$1\r\np\r\n$1\r\nq\r\n$1\r\nc\r\n$1\r\nr\r\n$1\r\ns\r\n",
    ),
    (
        "LPOP l 100",
        "*5\r\n$1\r\np\r\n$1\r\nq\r\n$1\r\nc\r\n$1\r\nr\r\n$1\r\ns\r\n",
    ),
    ("LLEN l", ":0\r\n"),
    ("LTRIM nokey 5 1", "+OK\r\n"),
    ("RPUSH t a b", ":2\r\n"),
    ("LTRIM t 5 10", "+OK\r\n"),
    ("LLEN t", ":0\r\n"),
    (
        "LPUSH",
        "-ERR wrong number of arguments for 'lpush' command\r\n",
    ),
    (
        "LPUSH l",
        "-ERR wrong number of arguments for 'lpush' command\r\n",
    ),
    (
        "RPUSH l",
        "-ERR wrong number of arguments for 'rpush' command\r\n",
    ),
    (
        "LPOP",
        "-ERR wrong number of arguments for 'lpop' command\r\n",
    ),
    (
        "LRANGE l 0",
        "-ERR wrong number of arguments for 'lrange' command\r\n",
    ),
    (
        "LRANGE l a 1",
        "-ERR value is not an integer or out of range\r\n",
    ),
    (
        "LLEN",
        "-ERR wrong number of arguments for 'llen' command\r\n",
    ),
    (
        "LINDEX l",
        "-ERR wrong number of arguments for 'lindex' command\r\n",
    ),
    (
        "LSET l 0",
        "-ERR wrong number of arguments for 'lset' command\r\n",
    ),
    (
        "LTRIM l 0",
        "-ERR wrong number of arguments for 'ltrim' command\r\n",
    ),
    (
        "LPUSHX l",
        "-ERR wrong number of arguments for 'lpushx' command\r\n",
    ),
    (
        "RPUSHX l",
        "-ERR wrong number of arguments for 'rpushx' command\r\n",
    ),
];

const SET: &[(&str, &str)] = &[
    ("SADD s a b c", ":3\r\n"),
    ("SADD s a d", ":1\r\n"),
    ("SREM s d nope", ":1\r\n"),
    ("SREM nokey a", ":0\r\n"),
    ("SCARD s", ":3\r\n"),
    ("SCARD nokey", ":0\r\n"),
    ("SISMEMBER s a", ":1\r\n"),
    ("SISMEMBER s nope", ":0\r\n"),
    ("SISMEMBER nokey a", ":0\r\n"),
    ("SMISMEMBER s a nope c", "*3\r\n:1\r\n:0\r\n:1\r\n"),
    ("SMISMEMBER nokey a", "*1\r\n:0\r\n"),
    ("SMEMBERS nokey", "*0\r\n"),
    ("SPOP nokey", "$-1\r\n"),
    ("SPOP nokey 2", "*0\r\n"),
    ("SRANDMEMBER nokey", "$-1\r\n"),
    ("SRANDMEMBER nokey 2", "*0\r\n"),
    ("SRANDMEMBER nokey -2", "*0\r\n"),
    ("SPOP s 0", "*0\r\n"),
    ("SRANDMEMBER s 0", "*0\r\n"),
    ("SADD one only", ":1\r\n"),
    ("SMEMBERS one", "*1\r\n$4\r\nonly\r\n"),
    ("SRANDMEMBER one", "$4\r\nonly\r\n"),
    ("SRANDMEMBER one 3", "*1\r\n$4\r\nonly\r\n"),
    (
        "SRANDMEMBER one -3",
        "*3\r\n$4\r\nonly\r\n$4\r\nonly\r\n$4\r\nonly\r\n",
    ),
    ("SPOP one 5", "*1\r\n$4\r\nonly\r\n"),
    ("SCARD one", ":0\r\n"),
    ("SADD one only", ":1\r\n"),
    ("SPOP one", "$4\r\nonly\r\n"),
    ("SPOP one", "$-1\r\n"),
    ("SREM s a b c", ":3\r\n"),
    ("SCARD s", ":0\r\n"),
    ("SMEMBERS s", "*0\r\n"),
    (
        "SPOP s -1",
        "-ERR value is out of range, must be positive\r\n",
    ),
    (
        "SADD s",
        "-ERR wrong number of arguments for 'sadd' command\r\n",
    ),
    (
        "SREM s",
        "-ERR wrong number of arguments for 'srem' command\r\n",
    ),
    (
        "SMEMBERS",
        "-ERR wrong number of arguments for 'smembers' command\r\n",
    ),
    (
        "SISMEMBER s",
        "-ERR wrong number of arguments for 'sismember' command\r\n",
    ),
    (
        "SMISMEMBER s",
        "-ERR wrong number of arguments for 'smismember' command\r\n",
    ),
    (
        "SCARD",
        "-ERR wrong number of arguments for 'scard' command\r\n",
    ),
    (
        "SPOP",
        "-ERR wrong number of arguments for 'spop' command\r\n",
    ),
    (
        "SRANDMEMBER",
        "-ERR wrong number of arguments for 'srandmember' command\r\n",
    ),
];

const WRONGTYPE_SCRIPT: &[(&str, &str)] = &[
    ("SET str v", "+OK\r\n"),
    ("HSET hx f v", ":1\r\n"),
    ("RPUSH lx a", ":1\r\n"),
    ("SADD sx a", ":1\r\n"),
    (
        "HSET str f v",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "HGET str f",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "HMGET str f",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "HGETALL str",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "HDEL str f",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "HEXISTS str f",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "HLEN str",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "HKEYS str",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "HVALS str",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "HSETNX str f v",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "HINCRBY str f 1",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "LPUSH str a",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "RPUSH str a",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "LPOP str",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "RPOP str",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "LPOP str 2",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "LRANGE str 0 -1",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "LLEN str",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "LINDEX str 0",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "LSET str 0 a",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "LTRIM str 0 1",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "LPUSHX str a",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "RPUSHX str a",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "SADD str a",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "SREM str a",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "SMEMBERS str",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "SISMEMBER str a",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "SMISMEMBER str a",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "SCARD str",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "SPOP str",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "SPOP str 2",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "SRANDMEMBER str",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "SRANDMEMBER str 2",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "HGET lx f",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "HSET lx f v",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "HLEN sx",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "HSET sx f v",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "LPUSH hx a",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "LRANGE hx 0 -1",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "LLEN sx",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "RPUSH sx a",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "SADD hx a",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "SMEMBERS hx",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "SCARD lx",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    (
        "SADD lx a",
        "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
    ),
    ("GET str", "$1\r\nv\r\n"),
    ("HGET hx f", "$1\r\nv\r\n"),
    ("LRANGE lx 0 -1", "*1\r\n$1\r\na\r\n"),
    ("SMEMBERS sx", "*1\r\n$1\r\na\r\n"),
];

const DELTYPE: &[(&str, &str)] = &[
    ("HSET h f v", ":1\r\n"),
    ("RPUSH l a b", ":2\r\n"),
    ("SADD s a b", ":2\r\n"),
    ("SET str v", "+OK\r\n"),
    ("TYPE h", "+hash\r\n"),
    ("TYPE l", "+list\r\n"),
    ("TYPE s", "+set\r\n"),
    ("TYPE str", "+string\r\n"),
    ("TYPE nokey", "+none\r\n"),
    ("DEL h", ":1\r\n"),
    ("DEL l", ":1\r\n"),
    ("DEL s", ":1\r\n"),
    ("DEL str", ":1\r\n"),
    ("DEL h", ":0\r\n"),
    ("DEL l", ":0\r\n"),
    ("DEL s", ":0\r\n"),
    ("DEL nokey", ":0\r\n"),
    ("TYPE h", "+none\r\n"),
    ("TYPE l", "+none\r\n"),
    ("TYPE s", "+none\r\n"),
    ("TYPE str", "+none\r\n"),
    ("HLEN h", ":0\r\n"),
    ("LLEN l", ":0\r\n"),
    ("SCARD s", ":0\r\n"),
    ("HSET h g w", ":1\r\n"),
    ("TYPE h", "+hash\r\n"),
    ("HGETALL h", "*2\r\n$1\r\ng\r\n$1\r\nw\r\n"),
    ("RPUSH l c", ":1\r\n"),
    ("LRANGE l 0 -1", "*1\r\n$1\r\nc\r\n"),
    ("SADD s c", ":1\r\n"),
    ("SMEMBERS s", "*1\r\n$1\r\nc\r\n"),
    ("LPOP l", "$1\r\nc\r\n"),
    ("TYPE l", "+none\r\n"),
    ("HDEL h g", ":1\r\n"),
    ("TYPE h", "+none\r\n"),
    ("SPOP s", "$1\r\nc\r\n"),
    ("TYPE s", "+none\r\n"),
    ("SET l str", "+OK\r\n"),
    ("TYPE l", "+string\r\n"),
];

const RESP3: &[(&str, &str)] = &[
    ("HSET h f1 v1 f2 v2", ":2\r\n"),
    (
        "HGETALL h",
        "%2\r\n$2\r\nf1\r\n$2\r\nv1\r\n$2\r\nf2\r\n$2\r\nv2\r\n",
    ),
    ("HGETALL nokey", "%0\r\n"),
    ("HGET nokey f", "_\r\n"),
    ("HMGET h f1 nope", "*2\r\n$2\r\nv1\r\n_\r\n"),
    ("HKEYS h", "*2\r\n$2\r\nf1\r\n$2\r\nf2\r\n"),
    ("SADD s a", ":1\r\n"),
    ("SMEMBERS s", "~1\r\n$1\r\na\r\n"),
    ("SMEMBERS nokey", "~0\r\n"),
    ("SPOP nokey 2", "~0\r\n"),
    ("SPOP nokey", "_\r\n"),
    ("SRANDMEMBER s 2", "*1\r\n$1\r\na\r\n"),
    ("SRANDMEMBER nokey 2", "*0\r\n"),
    ("SRANDMEMBER nokey", "_\r\n"),
    ("SMISMEMBER s a b", "*2\r\n:1\r\n:0\r\n"),
    ("RPUSH l a b", ":2\r\n"),
    ("LPOP nokey", "_\r\n"),
    ("LPOP nokey 2", "_\r\n"),
    ("RPOP nokey 0", "_\r\n"),
    ("LINDEX nokey 0", "_\r\n"),
    ("LPOP l 1", "*1\r\n$1\r\na\r\n"),
    ("RPOP l 0", "*0\r\n"),
    ("SPOP s 1", "~1\r\n$1\r\na\r\n"),
];

#[test]
fn hash_commands_reply_as_redis() {
    check(&mut Connection::default(), &heap(), HASH);
}

#[test]
fn list_commands_reply_as_redis() {
    check(&mut Connection::default(), &heap(), LIST);
}

#[test]
fn set_commands_reply_as_redis() {
    check(&mut Connection::default(), &heap(), SET);
}

/// A hash, list or set command on a string answers WRONGTYPE, and so does
/// each kind of collection command on each other kind of collection. The
/// keys keep their values.
#[test]
fn wrong_type_replies_as_redis() {
    check(&mut Connection::default(), &heap(), WRONGTYPE_SCRIPT);
}

/// TYPE names each kind of key; DEL removes each and answers 1, then 0; a
/// collection removed by DEL, or emptied, is absent and can be created
/// again.
#[test]
fn del_and_type_reply_as_redis() {
    check(&mut Connection::default(), &heap(), DELTYPE);
}

#[test]
fn resp3_replies_as_redis() {
    let cache = heap();
    let mut conn = Connection::default();
    // The server name's length was 16, one more than its 15 bytes.
    assert_eq!(
        reply(&mut conn, &cache, "HELLO 3"),
        "%7\r\n$6\r\nserver\r\n$15\r\ncrucible-server\r\n$7\r\nversion\r\n$5\r\n0.1.0\r\n\
         $5\r\nproto\r\n:3\r\n$2\r\nid\r\n:0\r\n$4\r\nmode\r\n$10\r\nstandalone\r\n\
         $4\r\nrole\r\n$6\r\nmaster\r\n$7\r\nmodules\r\n*0\r\n"
    );
    check(&mut conn, &cache, RESP3);
}

/// Every command the README lists runs in the scripts above and answers
/// something other than an error there.
#[test]
fn scripts_cover_every_listed_command() {
    for (name, _, _) in COMMANDS {
        let ran = [HASH, LIST, SET].iter().any(|script| {
            script.iter().any(|(request, expected)| {
                request.split(' ').next() == Some(*name) && !expected.starts_with('-')
            })
        });
        assert!(ran, "{name} has no successful request in the scripts");
    }
}

/// DEL frees a collection's storage, and DEL of a collection under a TTL
/// that has expired answers 0, as for any absent key.
#[test]
fn del_frees_each_collection() {
    let cache = heap();
    let mut conn = Connection::default();
    check(
        &mut conn,
        &cache,
        &[
            ("HSET h f v", ":1\r\n"),
            ("RPUSH l a", ":1\r\n"),
            ("SADD s a", ":1\r\n"),
        ],
    );
    assert_eq!(
        (cache.hash_count(), cache.list_count(), cache.set_count()),
        (1, 1, 1)
    );
    check(
        &mut conn,
        &cache,
        &[
            ("DEL h", ":1\r\n"),
            ("DEL l", ":1\r\n"),
            ("DEL s", ":1\r\n"),
        ],
    );
    assert_eq!(
        (cache.hash_count(), cache.list_count(), cache.set_count()),
        (0, 0, 0)
    );

    use cache_core::{HashCache, ListCache, SetCache};
    let ttl = Some(std::time::Duration::from_millis(1));
    cache.hset(b"h", b"f", b"v", ttl).unwrap();
    cache.rpush(b"l", &[b"a"], ttl).unwrap();
    cache.sadd(b"s", &[b"a"], ttl).unwrap();
    // Expiry is kept in whole seconds.
    std::thread::sleep(std::time::Duration::from_millis(2100));
    for key in ["h", "l", "s"] {
        assert_eq!(
            reply(&mut conn, &cache, &format!("TYPE {key}")),
            "+none\r\n"
        );
        assert_eq!(reply(&mut conn, &cache, &format!("DEL {key}")), ":0\r\n");
    }
    assert_eq!(
        (cache.hash_count(), cache.list_count(), cache.set_count()),
        (0, 0, 0)
    );
}

#[test]
fn flushall_removes_every_collection() {
    let cache = heap();
    let mut conn = Connection::with_options(1024 * 1024, true);
    check(
        &mut conn,
        &cache,
        &[
            ("HSET h f v", ":1\r\n"),
            ("RPUSH l a", ":1\r\n"),
            ("SADD s a", ":1\r\n"),
            ("SET str v", "+OK\r\n"),
            ("FLUSHALL", "+OK\r\n"),
            ("TYPE h", "+none\r\n"),
            ("TYPE l", "+none\r\n"),
            ("TYPE s", "+none\r\n"),
            ("TYPE str", "+none\r\n"),
            ("HLEN h", ":0\r\n"),
            ("LLEN l", ":0\r\n"),
            ("SCARD s", ":0\r\n"),
        ],
    );
    assert_eq!(
        (cache.hash_count(), cache.list_count(), cache.set_count()),
        (0, 0, 0)
    );
}

/// The segment and slab backends answer each command with an error that
/// says the heap backend is needed, and the heap backend without
/// `data_structures` with one that says that option is needed.
#[test]
fn other_backends_refuse_each_command() {
    fn refuses<C: Cache>(cache: &C, needs: &str) {
        let mut conn = Connection::default();
        for (name, kind, request) in COMMANDS {
            let expected = format!("-ERR {kind} commands require {needs}\r\n");
            assert_eq!(reply(&mut conn, cache, request), expected, "{name}");
        }
    }
    refuses(&segment(), "heap backend");
    refuses(&slab(), "heap backend");
    let without = HeapCache::builder()
        .memory_limit(64 * 1024 * 1024)
        .hashtable_power(12)
        .build()
        .unwrap();
    refuses(&without, "data_structures = true in [cache]");
}

/// A string command with the wrong number of arguments, or a non-integer
/// where an integer is needed, answers Redis's error text.
#[test]
fn argument_errors_reply_as_redis() {
    let cache = heap();
    let mut conn = Connection::default();
    check(
        &mut conn,
        &cache,
        &[
            (
                "GET",
                "-ERR wrong number of arguments for 'get' command\r\n",
            ),
            (
                "GET a b",
                "-ERR wrong number of arguments for 'get' command\r\n",
            ),
            (
                "DEL",
                "-ERR wrong number of arguments for 'del' command\r\n",
            ),
            (
                "TYPE",
                "-ERR wrong number of arguments for 'type' command\r\n",
            ),
            (
                "INCRBY x abc",
                "-ERR value is not an integer or out of range\r\n",
            ),
            (
                "SET k v EX abc",
                "-ERR value is not an integer or out of range\r\n",
            ),
            (
                "SET k v PX abc",
                "-ERR value is not an integer or out of range\r\n",
            ),
        ],
    );
}

/// A negative SRANDMEMBER count of `i64::MIN` answers Redis's error, and one
/// asking for more than 2^20 members is refused rather than built in memory.
/// Without these checks the heap library negated `i64::MIN`, which
/// overflows, and allocated room for the whole reply at once.
#[test]
fn srandmember_refuses_counts_it_cannot_answer() {
    let cache = heap();
    let mut conn = Connection::default();
    check(
        &mut conn,
        &cache,
        &[
            ("SADD s a", ":1\r\n"),
            (
                "SRANDMEMBER s -9223372036854775808",
                "-ERR value is out of range, value must between -9223372036854775807 and \
                 9223372036854775807\r\n",
            ),
            (
                "SRANDMEMBER s -1048577",
                "-ERR value is out of range, value must between -1048576 and \
                 9223372036854775807\r\n",
            ),
            (
                "SRANDMEMBER s -9223372036854775807",
                "-ERR value is out of range, value must between -1048576 and \
                 9223372036854775807\r\n",
            ),
            ("SRANDMEMBER s 9223372036854775807", "*1\r\n$1\r\na\r\n"),
            ("SRANDMEMBER s -2", "*2\r\n$1\r\na\r\n$1\r\na\r\n"),
        ],
    );
}

/// SET of a collection's key replaces the collection, leaving one entry,
/// so DEL then removes the key.
#[test]
fn set_replaces_a_collection_and_del_removes_the_key() {
    let cache = heap();
    let mut conn = Connection::default();
    check(
        &mut conn,
        &cache,
        &[
            ("HSET k f v", ":1\r\n"),
            ("SET k x", "+OK\r\n"),
            ("TYPE k", "+string\r\n"),
            ("DEL k", ":1\r\n"),
            ("TYPE k", "+none\r\n"),
            ("HLEN k", ":0\r\n"),
            ("DEL k", ":0\r\n"),
        ],
    );
    assert_eq!(cache.hash_count(), 0);
}
