//! What the proxy sends to the backend, and answers the client, for
//! commands with a count, several values or several keys: LPOP, RPOP and
//! SPOP with a count, SRANDMEMBER with and without one, LPUSHX and RPUSHX
//! with several values, and MGET over several nodes. Also that FLUSHALL, FLUSHDB and
//! every string write leave no old value in the local cache, and that the
//! read timeout answers a backend that stops replying.
//!
//! Each backend node is a small in-process RESP server with a store and a
//! command log of its own. The proxy's config channel is process-global, so
//! the tests in this binary hold `TEST_MUTEX`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use proxy::async_worker::{Tuning, run_async_tuned};

mod common;

use common::PortReservation;

static TEST_MUTEX: Mutex<()> = Mutex::new(());

// ── Fake backend node ───────────────────────────────────────────────

#[derive(Default)]
struct Store {
    strings: BTreeMap<Vec<u8>, Vec<u8>>,
    lists: BTreeMap<Vec<u8>, VecDeque<Vec<u8>>>,
    sets: BTreeMap<Vec<u8>, BTreeSet<Vec<u8>>>,
}

#[derive(Default)]
struct NodeState {
    store: Mutex<Store>,
    /// Every command received, as its arguments.
    log: Mutex<Vec<Vec<Vec<u8>>>>,
    /// The reply to the next command of this name is held until its gate is
    /// released: (name, gate).
    hold_next: Mutex<Vec<(Vec<u8>, u32)>>,
    /// The next command of this name is neither run nor answered until its
    /// gate is released, as a backend that is slow to apply it: (name, gate).
    defer_next: Mutex<Vec<(Vec<u8>, u32)>>,
    /// Gates whose command has been received.
    arrived: Mutex<BTreeSet<u32>>,
    /// Gates released.
    released: Mutex<BTreeSet<u32>>,
    /// Commands of this name are never answered.
    never_answer: Mutex<Option<Vec<u8>>>,
    /// The next command of this name closes its connection, unanswered.
    close_on_next: Mutex<Option<Vec<u8>>>,
    /// What to do once with a connection on which a command longer than 64 KB
    /// has begun to arrive, before it is all there.
    on_long: Mutex<Option<Long>>,
    /// Set to stop listening: connecting to the node is then refused.
    down: AtomicBool,
    /// Set when a test ends, to release every held reply.
    release_all: AtomicBool,
    /// Connections open now.
    open: AtomicUsize,
    /// Set to answer each MGET with one value fewer than it has keys.
    short_mget: AtomicBool,
}

/// See [`NodeState::on_long`].
enum Long {
    /// Close the connection.
    Close,
    /// Answer with an error, then close the connection without reading on.
    Refuse,
    /// Read no more until the gate is released.
    Stall(u32),
}

impl NodeState {
    fn on_long(&self, what: Long) {
        *self.on_long.lock().unwrap() = Some(what);
    }

    fn commands_named(&self, name: &[u8]) -> Vec<Vec<Vec<u8>>> {
        self.log
            .lock()
            .unwrap()
            .iter()
            .filter(|args| args[0].eq_ignore_ascii_case(name))
            .cloned()
            .collect()
    }

    fn released(&self, gate: u32) -> bool {
        self.release_all.load(Ordering::SeqCst) || self.released.lock().unwrap().contains(&gate)
    }
}

/// Parse one RESP array of bulk strings: its arguments and its length.
fn parse_command(data: &[u8]) -> Option<(Vec<Vec<u8>>, usize)> {
    fn line(data: &[u8], pos: usize) -> Option<(&[u8], usize)> {
        let end = data[pos..].windows(2).position(|w| w == b"\r\n")? + pos;
        Some((&data[pos..end], end + 2))
    }
    let (header, mut pos) = line(data, 0)?;
    let count: usize = std::str::from_utf8(header.strip_prefix(b"*")?)
        .ok()?
        .parse()
        .ok()?;
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        let (len, next) = line(data, pos)?;
        let len: usize = std::str::from_utf8(len.strip_prefix(b"$")?)
            .ok()?
            .parse()
            .ok()?;
        if data.len() < next + len + 2 {
            return None;
        }
        args.push(data[next..next + len].to_vec());
        pos = next + len + 2;
    }
    Some((args, pos))
}

fn bulk(value: &[u8]) -> Vec<u8> {
    let mut out = format!("${}\r\n", value.len()).into_bytes();
    out.extend_from_slice(value);
    out.extend_from_slice(b"\r\n");
    out
}

fn array(values: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", values.len()).into_bytes();
    for value in values {
        out.extend_from_slice(&bulk(value));
    }
    out
}

fn int_arg(args: &[Vec<u8>], i: usize) -> i64 {
    std::str::from_utf8(&args[i]).unwrap().parse().unwrap()
}

/// Execute one command against a node's store, as Redis would, and give the
/// reply bytes.
fn respond(store: &mut Store, name: &[u8], args: &[Vec<u8>]) -> Vec<u8> {
    match name {
        b"GET" => match store.strings.get(&args[1]) {
            Some(value) => bulk(value),
            None => b"$-1\r\n".to_vec(),
        },
        b"SET" => {
            store.strings.insert(args[1].clone(), args[2].clone());
            b"+OK\r\n".to_vec()
        }
        b"DEL" => {
            let mut removed = 0;
            for map_removed in [
                store.strings.remove(&args[1]).is_some(),
                store.lists.remove(&args[1]).is_some(),
                store.sets.remove(&args[1]).is_some(),
            ] {
                removed += map_removed as i64;
            }
            format!(":{}\r\n", removed.min(1)).into_bytes()
        }
        b"INCR" | b"DECR" | b"INCRBY" | b"DECRBY" => {
            let delta = match name {
                b"INCR" => 1,
                b"DECR" => -1,
                b"INCRBY" => int_arg(args, 2),
                _ => -int_arg(args, 2),
            };
            let n: i64 = store
                .strings
                .get(&args[1])
                .map(|v| std::str::from_utf8(v).unwrap().parse().unwrap())
                .unwrap_or(0)
                + delta;
            store
                .strings
                .insert(args[1].clone(), n.to_string().into_bytes());
            format!(":{n}\r\n").into_bytes()
        }
        b"APPEND" => {
            let value = store.strings.entry(args[1].clone()).or_default();
            value.extend_from_slice(&args[2]);
            format!(":{}\r\n", value.len()).into_bytes()
        }
        b"PTTL" => match store.strings.contains_key(&args[1]) {
            true => b":-1\r\n".to_vec(),
            false => b":-2\r\n".to_vec(),
        },
        b"MGET" => {
            let mut out = format!("*{}\r\n", args.len() - 1).into_bytes();
            for key in &args[1..] {
                match store.strings.get(key) {
                    Some(value) => out.extend_from_slice(&bulk(value)),
                    None => out.extend_from_slice(b"$-1\r\n"),
                }
            }
            out
        }
        b"RPUSH" | b"LPUSH" => {
            let list = store.lists.entry(args[1].clone()).or_default();
            for value in &args[2..] {
                match name {
                    b"RPUSH" => list.push_back(value.clone()),
                    _ => list.push_front(value.clone()),
                }
            }
            format!(":{}\r\n", list.len()).into_bytes()
        }
        b"RPUSHX" | b"LPUSHX" => match store.lists.get_mut(&args[1]) {
            Some(list) => {
                for value in &args[2..] {
                    match name {
                        b"RPUSHX" => list.push_back(value.clone()),
                        _ => list.push_front(value.clone()),
                    }
                }
                format!(":{}\r\n", list.len()).into_bytes()
            }
            None => b":0\r\n".to_vec(),
        },
        b"LPOP" | b"RPOP" => {
            let pop = |list: &mut VecDeque<Vec<u8>>| match name {
                b"LPOP" => list.pop_front(),
                _ => list.pop_back(),
            };
            match (store.lists.get_mut(&args[1]), args.len()) {
                // Without a count: a bulk string, as Redis answers.
                (Some(list), 2) => pop(list).map(|v| bulk(&v)).unwrap_or(b"$-1\r\n".to_vec()),
                (None, 2) => b"$-1\r\n".to_vec(),
                // With one: an array, or a null array for a missing key.
                (Some(list), _) => {
                    let count = int_arg(args, 2).max(0) as usize;
                    let mut popped = Vec::new();
                    for _ in 0..count {
                        match pop(list) {
                            Some(v) => popped.push(v),
                            None => break,
                        }
                    }
                    array(&popped.iter().map(|v| v.as_slice()).collect::<Vec<_>>())
                }
                (None, _) => b"*-1\r\n".to_vec(),
            }
        }
        b"SADD" => {
            let set = store.sets.entry(args[1].clone()).or_default();
            let mut added = 0;
            for member in &args[2..] {
                added += set.insert(member.clone()) as i64;
            }
            format!(":{added}\r\n").into_bytes()
        }
        b"SPOP" => match (store.sets.get_mut(&args[1]), args.len()) {
            (Some(set), 2) => match set.pop_first() {
                Some(member) => bulk(&member),
                None => b"$-1\r\n".to_vec(),
            },
            (None, 2) => b"$-1\r\n".to_vec(),
            (Some(set), _) => {
                let count = int_arg(args, 2).max(0) as usize;
                let mut popped = Vec::new();
                for _ in 0..count {
                    match set.pop_first() {
                        Some(member) => popped.push(member),
                        None => break,
                    }
                }
                array(&popped.iter().map(|v| v.as_slice()).collect::<Vec<_>>())
            }
            (None, _) => b"*0\r\n".to_vec(),
        },
        b"SRANDMEMBER" => match (store.sets.get(&args[1]), args.len()) {
            // Without a count: a bulk string, as Redis answers.
            (Some(set), 2) => match set.first() {
                Some(member) => bulk(member),
                None => b"$-1\r\n".to_vec(),
            },
            (None, 2) => b"$-1\r\n".to_vec(),
            // With one: an array; a negative count repeats members.
            (Some(set), _) => {
                let count = int_arg(args, 2);
                let members: Vec<&[u8]> = if count >= 0 {
                    set.iter()
                        .take(count as usize)
                        .map(|m| m.as_slice())
                        .collect()
                } else {
                    let first = set.first().map(|m| m.as_slice());
                    first
                        .into_iter()
                        .cycle()
                        .take(count.unsigned_abs() as usize)
                        .collect()
                };
                array(&members)
            }
            (None, _) => b"*0\r\n".to_vec(),
        },
        b"FLUSHALL" | b"FLUSHDB" => {
            store.strings.clear();
            store.lists.clear();
            store.sets.clear();
            b"+OK\r\n".to_vec()
        }
        b"CONFIG"
            if [&b"SET"[..], b"RESETSTAT", b"REWRITE"]
                .iter()
                .any(|sub| args[1].eq_ignore_ascii_case(sub)) =>
        {
            b"+OK\r\n".to_vec()
        }
        b"CONFIG" if args[1].eq_ignore_ascii_case(b"GET") => array(&[&args[2], b"0"]),
        // Answered, not stored.
        b"HSET" | b"HSETNX" | b"SREM" => b":1\r\n".to_vec(),
        b"LSET" => b"+OK\r\n".to_vec(),
        _ => b"-ERR unknown command\r\n".to_vec(),
    }
}

/// One reply and how to deliver it.
enum Reply {
    Now(Vec<u8>),
    /// Sent once the gate is released.
    Held(u32, Vec<u8>),
    /// Run, and its reply sent, once the gate is released.
    Deferred(u32, Vec<Vec<u8>>),
    /// Never sent.
    Never,
    /// The connection is closed instead.
    Close,
}

/// Take the gate of the first entry in `gates` for `name`, if any.
fn take_gate(gates: &Mutex<Vec<(Vec<u8>, u32)>>, name: &[u8]) -> Option<u32> {
    let mut gates = gates.lock().unwrap();
    gates
        .iter()
        .position(|(n, _)| *n == name)
        .map(|i| gates.remove(i).1)
}

/// Execute one received command: replies are computed at arrival, so a held
/// reply delays only the send, as in the other test binaries.
fn execute(node: &NodeState, args: Vec<Vec<u8>>) -> Reply {
    let name = args[0].to_ascii_uppercase();
    node.log.lock().unwrap().push(args.clone());
    {
        let mut close = node.close_on_next.lock().unwrap();
        if close.as_deref() == Some(&name[..]) {
            *close = None;
            return Reply::Close;
        }
    }
    if node.never_answer.lock().unwrap().as_deref() == Some(&name[..]) {
        return Reply::Never;
    }
    if let Some(gate) = take_gate(&node.defer_next, &name) {
        node.arrived.lock().unwrap().insert(gate);
        return Reply::Deferred(gate, args);
    }
    let short = name == b"MGET" && node.short_mget.load(Ordering::SeqCst);
    let used = if short {
        &args[..args.len() - 1]
    } else {
        &args[..]
    };
    let reply = respond(&mut node.store.lock().unwrap(), &name, used);
    match take_gate(&node.hold_next, &name) {
        Some(gate) => {
            node.arrived.lock().unwrap().insert(gate);
            Reply::Held(gate, reply)
        }
        None => Reply::Now(reply),
    }
}

/// Counts a connection in [`NodeState::open`] while it is served.
struct OpenConn(Arc<NodeState>);

impl OpenConn {
    fn new(node: Arc<NodeState>) -> Self {
        node.open.fetch_add(1, Ordering::SeqCst);
        OpenConn(node)
    }
}

impl Drop for OpenConn {
    fn drop(&mut self) {
        self.0.open.fetch_sub(1, Ordering::SeqCst);
    }
}

fn serve(mut stream: TcpStream, node: Arc<NodeState>) {
    let _open = OpenConn::new(Arc::clone(&node));
    let mut buf = Vec::new();
    let mut chunk = [0u8; 16384];
    loop {
        let Ok(n) = stream.read(&mut chunk) else {
            return;
        };
        if n == 0 {
            return;
        }
        buf.extend_from_slice(&chunk[..n]);
        // Execute every complete command first: a pipelined command, such as
        // the PTTL after a GET, must run before a held reply delays sends.
        let mut replies = Vec::new();
        while let Some((args, len)) = parse_command(&buf) {
            buf.drain(..len);
            replies.push(execute(&node, args));
        }
        if buf.len() > 64 * 1024 {
            let long = node.on_long.lock().unwrap().take();
            match long {
                Some(Long::Close) => return,
                Some(Long::Refuse) => {
                    let _ = stream.write_all(b"-ERR value too long\r\n");
                    return;
                }
                Some(Long::Stall(gate)) => {
                    while !node.released(gate) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                }
                None => {}
            }
        }
        for reply in replies {
            match reply {
                Reply::Now(bytes) => {
                    if stream.write_all(&bytes).is_err() {
                        return;
                    }
                }
                Reply::Held(gate, bytes) => {
                    while !node.released(gate) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    if stream.write_all(&bytes).is_err() {
                        return;
                    }
                }
                Reply::Deferred(gate, args) => {
                    while !node.released(gate) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    let name = args[0].to_ascii_uppercase();
                    let bytes = respond(&mut node.store.lock().unwrap(), &name, &args);
                    if stream.write_all(&bytes).is_err() {
                        return;
                    }
                }
                Reply::Never => {}
                Reply::Close => return,
            }
        }
    }
}

/// Start one backend node; its accept loop ends when the test binary does.
fn start_node() -> (SocketAddr, Arc<NodeState>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let node = Arc::new(NodeState::default());
    let state = Arc::clone(&node);
    std::thread::spawn(move || {
        // Dropping the listener when the node goes down makes a connect fail.
        while !state.down.load(Ordering::SeqCst) {
            match listener.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(false).unwrap();
                    let state = Arc::clone(&state);
                    std::thread::spawn(move || serve(stream, state));
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(_) => break,
            }
        }
    });
    (addr, node)
}

// ── Harness ─────────────────────────────────────────────────────────

/// Fake backend nodes and a proxy in front of them, stopped on drop.
struct Setup {
    stream: TcpStream,
    proxy_addr: String,
    node_addrs: Vec<SocketAddr>,
    nodes: Vec<Arc<NodeState>>,
    proxy_shutdown: Arc<AtomicBool>,
    proxy: Option<std::thread::JoinHandle<()>>,
    // Dropped after the proxy has stopped.
    _port: PortReservation,
    _lock: MutexGuard<'static, ()>,
}

impl Setup {
    fn new(cache_enabled: bool, num_nodes: usize) -> Self {
        Self::with_read_timeout(cache_enabled, num_nodes, 30_000)
    }

    fn with_read_timeout(cache_enabled: bool, num_nodes: usize, read_timeout_ms: u64) -> Self {
        Self::tuned(cache_enabled, num_nodes, read_timeout_ms, Tuning::default())
    }

    /// A proxy whose workers have the limits in `tuning`.
    fn tuned(cache_enabled: bool, num_nodes: usize, read_timeout_ms: u64, tuning: Tuning) -> Self {
        let lock = TEST_MUTEX.lock().unwrap_or_else(|e| e.into_inner());

        let (node_addrs, nodes): (Vec<_>, Vec<_>) = (0..num_nodes).map(|_| start_node()).unzip();
        let node_list = node_addrs
            .iter()
            .map(|a| format!("\"{a}\""))
            .collect::<Vec<_>>()
            .join(", ");

        let reservation = PortReservation::new();
        let proxy_port = reservation.port();
        let proxy_config: proxy::Config = toml::from_str(&format!(
            r#"
[proxy]
listen = "127.0.0.1:{proxy_port}"

[backend]
nodes = [{node_list}]
read_timeout_ms = {read_timeout_ms}

[workers]
threads = 1

[cache]
enabled = {cache_enabled}
heap_size = 4194304
segment_size = 65536
ttl_ms = 60000
hashtable_power = 10

[uring]
buffer_size = 4096
buffer_count = 64
sq_depth = 64

[logging]
level = "warn"
"#
        ))
        .unwrap();
        let proxy_shutdown = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&proxy_shutdown);
        let proxy = std::thread::spawn(move || {
            run_async_tuned(&proxy_config, flag, tuning).unwrap();
        });
        let proxy_addr = format!("127.0.0.1:{proxy_port}");
        common::wait_for_proxy(&proxy_addr, || proxy.is_finished());

        let stream = connect(&proxy_addr);
        Setup {
            stream,
            proxy_addr,
            node_addrs,
            nodes,
            proxy_shutdown,
            proxy: Some(proxy),
            _port: reservation,
            _lock: lock,
        }
    }

    /// Send a command to the proxy and read one complete reply.
    fn send(&mut self, args: &[&[u8]]) -> String {
        send(&mut self.stream, args)
    }

    /// Another client connection to the proxy.
    fn connect(&self) -> TcpStream {
        connect(&self.proxy_addr)
    }

    fn get(&mut self, key: &str) -> String {
        self.send(&[b"GET", key.as_bytes()])
    }

    /// The commands named `name` that node 0 received.
    fn commands_named(&self, name: &[u8]) -> Vec<Vec<Vec<u8>>> {
        self.nodes[0].commands_named(name)
    }

    fn hold_next(&self, name: &[u8], gate: u32) {
        self.nodes[0]
            .hold_next
            .lock()
            .unwrap()
            .push((name.to_vec(), gate));
    }

    fn defer_next(&self, name: &[u8], gate: u32) {
        self.nodes[0]
            .defer_next
            .lock()
            .unwrap()
            .push((name.to_vec(), gate));
    }

    fn release(&self, gate: u32) {
        self.nodes[0].released.lock().unwrap().insert(gate);
    }

    fn wait_for_arrival(&self, gate: u32) {
        wait_until("a held command", || {
            self.nodes[0].arrived.lock().unwrap().contains(&gate)
        });
    }
}

impl Drop for Setup {
    fn drop(&mut self) {
        for node in &self.nodes {
            node.release_all.store(true, Ordering::SeqCst);
        }
        let _ = self.stream.shutdown(std::net::Shutdown::Both);
        self.proxy_shutdown.store(true, Ordering::SeqCst);
        if let Some(proxy) = self.proxy.take() {
            let _ = proxy.join();
        }
    }
}

fn connect(addr: &str) -> TcpStream {
    let stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
}

fn write_command(stream: &mut TcpStream, args: &[&[u8]]) {
    let mut req = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        req.extend_from_slice(&bulk(arg));
    }
    stream.write_all(&req).unwrap();
}

/// The length of one complete RESP reply at the start of `data`, if whole.
fn reply_len(data: &[u8]) -> Option<usize> {
    fn line_end(data: &[u8]) -> Option<usize> {
        Some(data.windows(2).position(|w| w == b"\r\n")? + 2)
    }
    match data.first()? {
        b'+' | b'-' | b':' => line_end(data),
        b'$' => {
            let header = line_end(data)?;
            let len: i64 = std::str::from_utf8(&data[1..header - 2])
                .ok()?
                .parse()
                .ok()?;
            if len < 0 {
                return Some(header);
            }
            let whole = header + len as usize + 2;
            (data.len() >= whole).then_some(whole)
        }
        b'*' => {
            let header = line_end(data)?;
            let n: i64 = std::str::from_utf8(&data[1..header - 2])
                .ok()?
                .parse()
                .ok()?;
            let mut pos = header;
            for _ in 0..n.max(0) {
                pos += reply_len(&data[pos..])?;
            }
            Some(pos)
        }
        _ => None,
    }
}

fn read_reply(stream: &mut TcpStream) -> String {
    let mut reply = Vec::new();
    let mut buf = [0u8; 4096];
    while reply_len(&reply).is_none_or(|len| len > reply.len()) {
        let n = stream.read(&mut buf).unwrap();
        assert!(n > 0, "proxy closed the connection");
        reply.extend_from_slice(&buf[..n]);
    }
    String::from_utf8(reply).unwrap()
}

/// Send a command to the proxy and read one complete reply.
fn send(stream: &mut TcpStream, args: &[&[u8]]) -> String {
    write_command(stream, args);
    read_reply(stream)
}

/// Wait until `done` returns true.
fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "waited for {what}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// GET `key` until the local cache answers it, learning on the way that the
/// node answers PTTL.
fn get_until_kept(setup: &mut Setup, key: &str, reply: &str) {
    wait_until("the local cache to keep the key", || {
        let gets = setup.commands_named(b"GET").len();
        assert_eq!(setup.get(key), reply);
        setup.commands_named(b"GET").len() == gets
    });
}

/// [`get_until_kept`] for a key on node `idx`.
fn get_until_kept_on(setup: &mut Setup, idx: usize, key: &str, reply: &str) {
    wait_until("the local cache to keep the key", || {
        let gets = setup.nodes[idx].commands_named(b"GET").len();
        assert_eq!(setup.get(key), reply);
        setup.nodes[idx].commands_named(b"GET").len() == gets
    });
}

/// The keys of `keys` that were SET on node `idx`.
fn keys_on_node(setup: &Setup, keys: &[String], idx: usize) -> Vec<String> {
    let sets = got(setup, idx, b"SET");
    keys.iter()
        .filter(|k| sets.iter().any(|args| args[1] == k.as_str()))
        .cloned()
        .collect()
}

/// The arguments node `idx` got for each command named `name`, as strings.
fn got(setup: &Setup, idx: usize, name: &[u8]) -> Vec<Vec<String>> {
    setup.nodes[idx]
        .commands_named(name)
        .iter()
        .map(|args| {
            args.iter()
                .map(|a| String::from_utf8_lossy(a).into_owned())
                .collect()
        })
        .collect()
}

// ── Arguments reach the backend, and replies keep their shape ───────

/// `LPOP key n` and `RPOP key n` reach the backend with the count and answer
/// the array the backend sent; without one they answer a bulk string.
#[test]
fn lpop_and_rpop_keep_their_count() {
    let mut setup = Setup::new(false, 1);
    assert_eq!(
        setup.send(&[b"RPUSH", b"list", b"a", b"b", b"c", b"d"]),
        ":4\r\n"
    );

    assert_eq!(
        setup.send(&[b"LPOP", b"list", b"2"]),
        "*2\r\n$1\r\na\r\n$1\r\nb\r\n"
    );
    assert_eq!(got(&setup, 0, b"LPOP"), [["LPOP", "list", "2"]]);

    assert_eq!(
        setup.send(&[b"RPOP", b"list", b"2"]),
        "*2\r\n$1\r\nd\r\n$1\r\nc\r\n"
    );
    assert_eq!(got(&setup, 0, b"RPOP"), [["RPOP", "list", "2"]]);

    // Without a count: a bulk string, and no count argument.
    assert_eq!(setup.send(&[b"RPUSH", b"list", b"x", b"y"]), ":2\r\n");
    assert_eq!(setup.send(&[b"LPOP", b"list"]), "$1\r\nx\r\n");
    assert_eq!(setup.send(&[b"RPOP", b"list"]), "$1\r\ny\r\n");
    assert_eq!(
        got(&setup, 0, b"LPOP"),
        [vec!["LPOP", "list", "2"], vec!["LPOP", "list"]]
    );

    // A missing key with a count: the backend's null array reaches the
    // client as a RESP2 null ($-1), which clients read as nil too.
    assert_eq!(setup.send(&[b"LPOP", b"none", b"2"]), "$-1\r\n");
    assert_eq!(setup.send(&[b"LPOP", b"none"]), "$-1\r\n");
}

/// `SPOP key n` reaches the backend with the count and answers an array;
/// without one it answers a bulk string.
#[test]
fn spop_keeps_its_count() {
    let mut setup = Setup::new(false, 1);
    assert_eq!(setup.send(&[b"SADD", b"s", b"a", b"b", b"c"]), ":3\r\n");

    assert_eq!(
        setup.send(&[b"SPOP", b"s", b"2"]),
        "*2\r\n$1\r\na\r\n$1\r\nb\r\n"
    );
    assert_eq!(got(&setup, 0, b"SPOP"), [["SPOP", "s", "2"]]);

    assert_eq!(setup.send(&[b"SPOP", b"s"]), "$1\r\nc\r\n");
    assert_eq!(
        got(&setup, 0, b"SPOP"),
        [vec!["SPOP", "s", "2"], vec!["SPOP", "s"]]
    );

    assert_eq!(setup.send(&[b"SPOP", b"none", b"2"]), "*0\r\n");
    assert_eq!(setup.send(&[b"SPOP", b"none"]), "$-1\r\n");
}

/// `SRANDMEMBER key` without a count is sent without one and answers a bulk
/// string; with one it is sent as given and answers an array.
#[test]
fn srandmember_keeps_the_shape_of_its_reply() {
    let mut setup = Setup::new(false, 1);
    assert_eq!(setup.send(&[b"SADD", b"s", b"a", b"b"]), ":2\r\n");

    assert_eq!(setup.send(&[b"SRANDMEMBER", b"s"]), "$1\r\na\r\n");
    assert_eq!(got(&setup, 0, b"SRANDMEMBER"), [["SRANDMEMBER", "s"]]);

    assert_eq!(
        setup.send(&[b"SRANDMEMBER", b"s", b"2"]),
        "*2\r\n$1\r\na\r\n$1\r\nb\r\n"
    );
    // A negative count asks for members with repetition.
    assert_eq!(
        setup.send(&[b"SRANDMEMBER", b"s", b"-3"]),
        "*3\r\n$1\r\na\r\n$1\r\na\r\n$1\r\na\r\n"
    );
    assert_eq!(
        got(&setup, 0, b"SRANDMEMBER"),
        [
            vec!["SRANDMEMBER", "s"],
            vec!["SRANDMEMBER", "s", "2"],
            vec!["SRANDMEMBER", "s", "-3"],
        ]
    );

    assert_eq!(setup.send(&[b"SRANDMEMBER", b"none"]), "$-1\r\n");
    assert_eq!(setup.send(&[b"SRANDMEMBER", b"none", b"2"]), "*0\r\n");
}

/// LPUSHX and RPUSHX reach the backend with every value.
#[test]
fn lpushx_and_rpushx_push_every_value() {
    let mut setup = Setup::new(false, 1);
    assert_eq!(setup.send(&[b"RPUSH", b"list", b"x"]), ":1\r\n");

    assert_eq!(setup.send(&[b"LPUSHX", b"list", b"a", b"b"]), ":3\r\n");
    assert_eq!(got(&setup, 0, b"LPUSHX"), [["LPUSHX", "list", "a", "b"]]);

    assert_eq!(setup.send(&[b"RPUSHX", b"list", b"c", b"d"]), ":5\r\n");
    assert_eq!(got(&setup, 0, b"RPUSHX"), [["RPUSHX", "list", "c", "d"]]);

    // The whole list, popped: LPUSHX pushed b then a to the front.
    assert_eq!(
        setup.send(&[b"LPOP", b"list", b"5"]),
        "*5\r\n$1\r\nb\r\n$1\r\na\r\n$1\r\nx\r\n$1\r\nc\r\n$1\r\nd\r\n"
    );

    // One value still goes through, and a missing key answers 0.
    assert_eq!(setup.send(&[b"LPUSHX", b"list2", b"a"]), ":0\r\n");
    assert_eq!(got(&setup, 0, b"LPUSHX").len(), 2);
}

/// Each key of an MGET is read from its own node, and the replies come back
/// in the order the client gave the keys.
#[test]
fn mget_reads_each_key_from_its_node() {
    let mut setup = Setup::new(false, 2);

    // The ring the proxy routes with, so each key's node is known.
    let ids: Vec<String> = setup.node_addrs.iter().map(|a| a.to_string()).collect();
    let ring = ketama::Ring::build(&ids.iter().map(|s| s.as_str()).collect::<Vec<_>>());

    // Keys for both nodes, seeded at the node the ring routes each to.
    let mut keys: Vec<String> = Vec::new();
    let mut per_node = [0usize; 2];
    for i in 0.. {
        let key = format!("key:{i}");
        per_node[ring.route(key.as_bytes())] += 1;
        keys.push(key);
        if keys.len() >= 6 && per_node.iter().all(|&n| n >= 2) {
            break;
        }
        assert!(i < 1_000, "the ring never used both nodes");
    }
    for key in &keys {
        let node = ring.route(key.as_bytes());
        setup.nodes[node].store.lock().unwrap().strings.insert(
            key.clone().into_bytes(),
            format!("{key}:value").into_bytes(),
        );
    }

    // MGET of every key, with a missing one in the middle.
    let mut args: Vec<&[u8]> = vec![b"MGET"];
    args.push(keys[0].as_bytes());
    args.push(b"missing");
    for key in &keys[1..] {
        args.push(key.as_bytes());
    }
    let mut expected = format!("*{}\r\n", keys.len() + 1);
    let value = |key: &str| format!("${}\r\n{key}:value\r\n", key.len() + 6);
    expected.push_str(&value(&keys[0]));
    expected.push_str("$-1\r\n");
    for key in &keys[1..] {
        expected.push_str(&value(key));
    }
    assert_eq!(setup.send(&args), expected);

    // Each node got one MGET, holding exactly its keys in client order.
    for (idx, node) in setup.nodes.iter().enumerate() {
        let mgets = node.commands_named(b"MGET");
        assert_eq!(mgets.len(), 1, "node {idx}");
        let mut wanted: Vec<&[u8]> = vec![b"MGET"];
        for arg in &args[1..] {
            if ring.route(arg) == idx {
                wanted.push(arg);
            }
        }
        assert_eq!(mgets[0], wanted, "node {idx}");
    }
}

/// A node whose MGET reply holds fewer values than it was sent keys is
/// answered with an error, not with an array that leaves keys out.
#[test]
fn an_mget_reply_of_the_wrong_length_is_an_error() {
    let mut setup = Setup::new(false, 1);
    assert_eq!(setup.send(&[b"SET", b"a", b"1"]), "+OK\r\n");
    setup.nodes[0].short_mget.store(true, Ordering::SeqCst);
    let reply = setup.send(&[b"MGET", b"a", b"b"]);
    assert!(reply.starts_with("-ERR"), "{reply:?}");
    setup.nodes[0].short_mget.store(false, Ordering::SeqCst);
    assert_eq!(
        setup.send(&[b"MGET", b"a", b"b"]),
        "*2\r\n$1\r\n1\r\n$-1\r\n"
    );
}

/// With one node, an MGET is sent as one MGET with every key.
#[test]
fn mget_with_one_node_sends_one_command() {
    let mut setup = Setup::new(false, 1);
    assert_eq!(setup.send(&[b"SET", b"a", b"1"]), "+OK\r\n");
    assert_eq!(setup.send(&[b"SET", b"b", b"2"]), "+OK\r\n");
    assert_eq!(
        setup.send(&[b"MGET", b"a", b"missing", b"b"]),
        "*3\r\n$1\r\n1\r\n$-1\r\n$1\r\n2\r\n"
    );
    assert_eq!(got(&setup, 0, b"MGET"), [["MGET", "a", "missing", "b"]]);
}

// ── The local cache holds no flushed or overwritten value ───────────

/// FLUSHALL and FLUSHDB empty the local cache with the backend.
#[test]
fn flushall_and_flushdb_empty_the_local_cache() {
    for flush in [b"FLUSHALL".as_slice(), b"FLUSHDB".as_slice()] {
        let mut setup = Setup::new(true, 1);
        assert_eq!(setup.send(&[b"SET", b"key", b"value"]), "+OK\r\n");
        get_until_kept(&mut setup, "key", "$5\r\nvalue\r\n");

        assert_eq!(setup.send(&[flush]), "+OK\r\n");
        assert_eq!(
            setup.get("key"),
            "$-1\r\n",
            "{} left the value in the local cache",
            String::from_utf8_lossy(flush)
        );
    }
}

/// A GET that read the old value before a write, and whose reply arrives
/// while the write is in flight, does not leave the old value in the local
/// cache. The write's reply removes the key again.
fn write_leaves_no_old_value(write: &[&[u8]], seed: &[u8], after: &str) {
    let mut setup = Setup::new(true, 1);
    // The node becomes known to answer PTTL, so GETs are pipelined with one
    // and their values kept.
    assert_eq!(setup.send(&[b"SET", b"warm", b"x"]), "+OK\r\n");
    get_until_kept(&mut setup, "warm", "$1\r\nx\r\n");
    // The SET leaves `key` out of the local cache, so the reader's GET below
    // reaches the backend.
    assert_eq!(setup.send(&[b"SET", b"key", seed]), "+OK\r\n");
    // The reader's GET reads the old value at the backend; its reply is held.
    let mut reader = setup.connect();
    setup.hold_next(b"GET", 1);
    write_command(&mut reader, &[b"GET", b"key"]);
    setup.wait_for_arrival(1);

    // The write reaches the backend; its reply is held too.
    setup.hold_next(write[0], 2);
    write_command(&mut setup.stream, write);
    setup.wait_for_arrival(2);

    // The GET's reply, and the PTTL after it, reach the proxy while the
    // write is in flight: the old value is cached again.
    setup.release(1);
    read_reply(&mut reader);
    setup.release(2);
    read_reply(&mut setup.stream);

    assert_eq!(
        setup.get("key"),
        after,
        "{} left the old value in the local cache",
        String::from_utf8_lossy(write[0])
    );
}

#[test]
fn del_leaves_no_old_value_in_the_local_cache() {
    write_leaves_no_old_value(&[b"DEL", b"key"], b"old", "$-1\r\n");
}

#[test]
fn incr_leaves_no_old_value_in_the_local_cache() {
    write_leaves_no_old_value(&[b"INCR", b"key"], b"5", "$1\r\n6\r\n");
}

#[test]
fn decr_leaves_no_old_value_in_the_local_cache() {
    write_leaves_no_old_value(&[b"DECR", b"key"], b"5", "$1\r\n4\r\n");
}

#[test]
fn incrby_leaves_no_old_value_in_the_local_cache() {
    write_leaves_no_old_value(&[b"INCRBY", b"key", b"10"], b"5", "$2\r\n15\r\n");
}

#[test]
fn decrby_leaves_no_old_value_in_the_local_cache() {
    write_leaves_no_old_value(&[b"DECRBY", b"key", b"2"], b"5", "$1\r\n3\r\n");
}

#[test]
fn append_leaves_no_old_value_in_the_local_cache() {
    write_leaves_no_old_value(&[b"APPEND", b"key", b"x"], b"old", "$4\r\noldx\r\n");
}

#[test]
fn flushall_leaves_no_value_cached_while_it_was_in_flight() {
    write_leaves_no_old_value(&[b"FLUSHALL"], b"old", "$-1\r\n");
}

#[test]
fn flushdb_leaves_no_value_cached_while_it_was_in_flight() {
    write_leaves_no_old_value(&[b"FLUSHDB"], b"old", "$-1\r\n");
}

/// A GET that read the old value before a write, and whose reply the proxy
/// handles only after the write's reply, does not leave the old value in the
/// local cache. Nothing removes the key after the write's reply, so the GET
/// must not store a value read before the write.
fn a_late_get_reply_leaves_no_old_value(write: &[&[u8]], seed: &[u8], after: &str) {
    let mut setup = Setup::new(true, 1);
    assert_eq!(setup.send(&[b"SET", b"warm", b"x"]), "+OK\r\n");
    get_until_kept(&mut setup, "warm", "$1\r\nx\r\n");
    assert_eq!(setup.send(&[b"SET", b"key", seed]), "+OK\r\n");

    // The reader's GET reads the old value at the backend; its reply, and the
    // PTTL's, are held.
    let mut reader = setup.connect();
    setup.hold_next(b"GET", 1);
    write_command(&mut reader, &[b"GET", b"key"]);
    setup.wait_for_arrival(1);

    // The write is applied and answered, and the proxy has handled its reply.
    setup.send(write);

    // Only then does the GET's reply reach the proxy. The reader is answered
    // after the proxy stores (or not) the value.
    setup.release(1);
    assert_eq!(
        read_reply(&mut reader),
        String::from_utf8(bulk(seed)).unwrap()
    );

    assert_eq!(
        setup.get("key"),
        after,
        "{} left the old value in the local cache",
        String::from_utf8_lossy(write[0])
    );
}

#[test]
fn a_get_reply_after_a_set_leaves_no_old_value() {
    a_late_get_reply_leaves_no_old_value(&[b"SET", b"key", b"new"], b"old", "$3\r\nnew\r\n");
}

#[test]
fn a_get_reply_after_a_del_leaves_no_old_value() {
    a_late_get_reply_leaves_no_old_value(&[b"DEL", b"key"], b"old", "$-1\r\n");
}

#[test]
fn a_get_reply_after_an_incr_leaves_no_old_value() {
    a_late_get_reply_leaves_no_old_value(&[b"INCR", b"key"], b"5", "$1\r\n6\r\n");
}

#[test]
fn a_get_reply_after_an_append_leaves_no_old_value() {
    a_late_get_reply_leaves_no_old_value(&[b"APPEND", b"key", b"x"], b"old", "$4\r\noldx\r\n");
}

#[test]
fn a_get_reply_after_a_flushall_leaves_no_old_value() {
    a_late_get_reply_leaves_no_old_value(&[b"FLUSHALL"], b"old", "$-1\r\n");
}

#[test]
fn a_get_reply_after_a_flushdb_leaves_no_old_value() {
    a_late_get_reply_leaves_no_old_value(&[b"FLUSHDB"], b"old", "$-1\r\n");
}

/// The same with two nodes, where a flush goes to each in turn: a GET of a
/// node 1 key whose reply is handled after the flush's leaves no old value.
#[test]
fn a_get_reply_after_a_flush_of_two_nodes_leaves_no_old_value() {
    let mut setup = Setup::new(true, 2);
    let keys = keys_on_every_node(&mut setup, 2);
    let on_1 = keys_on_node(&setup, &keys, 1);
    let (key, other) = (on_1[0].clone(), on_1[1].clone());
    get_until_kept_on(&mut setup, 1, &key, "$1\r\nv\r\n");
    // `other` is not in the local cache yet: its GET reaches node 1, which
    // answers PTTL.
    let mut reader = setup.connect();
    setup.nodes[1]
        .hold_next
        .lock()
        .unwrap()
        .push((b"GET".to_vec(), 1));
    write_command(&mut reader, &[b"GET", other.as_bytes()]);
    wait_until("the held GET", || {
        setup.nodes[1].arrived.lock().unwrap().contains(&1)
    });

    assert_eq!(setup.send(&[b"FLUSHALL"]), "+OK\r\n");
    setup.nodes[1].released.lock().unwrap().insert(1);
    assert_eq!(read_reply(&mut reader), "$1\r\nv\r\n");
    assert_eq!(
        setup.get(&other),
        "$-1\r\n",
        "the flush left the old value in the local cache"
    );
}

// ── Read timeout ────────────────────────────────────────────────────

/// A backend that stops answering does not block its client for ever: the
/// command is answered with an error within the read timeout, and later
/// commands go over a new connection.
#[test]
fn a_backend_that_stops_answering_times_out() {
    let mut setup = Setup::with_read_timeout(false, 1, 1_000);
    assert_eq!(setup.send(&[b"SET", b"k", b"v"]), "+OK\r\n");

    *setup.nodes[0].never_answer.lock().unwrap() = Some(b"GET".to_vec());
    assert_eq!(setup.get("k"), "-ERR backend timed out\r\n");

    *setup.nodes[0].never_answer.lock().unwrap() = None;
    assert_eq!(setup.get("k"), "$1\r\nv\r\n");
    // The GET that was not answered did not reach the client's next command:
    // the timed out connection was discarded.
    assert_eq!(got(&setup, 0, b"GET").len(), 2);
}

/// An MGET to a backend that stops answering times out too.
#[test]
fn an_mget_to_a_backend_that_stops_answering_times_out() {
    let mut setup = Setup::with_read_timeout(false, 1, 1_000);
    assert_eq!(setup.send(&[b"SET", b"k", b"v"]), "+OK\r\n");

    *setup.nodes[0].never_answer.lock().unwrap() = Some(b"MGET".to_vec());
    assert_eq!(
        setup.send(&[b"MGET", b"k", b"other"]),
        "-ERR backend timed out\r\n"
    );

    *setup.nodes[0].never_answer.lock().unwrap() = None;
    assert_eq!(
        setup.send(&[b"MGET", b"k", b"other"]),
        "*2\r\n$1\r\nv\r\n$-1\r\n"
    );
}

/// A GET whose reply arrives after the timeout does not answer the client's
/// next command: the connection it was sent on carries no other command.
#[test]
fn a_late_get_reply_does_not_answer_the_next_command() {
    let mut setup = Setup::with_read_timeout(false, 1, 1_000);
    assert_eq!(setup.send(&[b"SET", b"first", b"one"]), "+OK\r\n");
    assert_eq!(setup.send(&[b"SET", b"second", b"two"]), "+OK\r\n");

    setup.hold_next(b"GET", 1);
    assert_eq!(setup.get("first"), "-ERR backend timed out\r\n");
    write_command(&mut setup.stream, &[b"GET", b"second"]);
    setup.release(1);
    assert_eq!(read_reply(&mut setup.stream), "$3\r\ntwo\r\n");
}

/// The same for an MGET whose reply arrives after the timeout.
#[test]
fn a_late_mget_reply_does_not_answer_the_next_command() {
    let mut setup = Setup::with_read_timeout(false, 1, 1_000);
    assert_eq!(setup.send(&[b"SET", b"first", b"one"]), "+OK\r\n");
    assert_eq!(setup.send(&[b"SET", b"second", b"two"]), "+OK\r\n");

    setup.hold_next(b"MGET", 1);
    assert_eq!(
        setup.send(&[b"MGET", b"first"]),
        "-ERR backend timed out\r\n"
    );
    write_command(&mut setup.stream, &[b"MGET", b"second"]);
    setup.release(1);
    assert_eq!(read_reply(&mut setup.stream), "*1\r\n$3\r\ntwo\r\n");
}

/// A write that times out, and that the backend applies after that, leaves
/// no old value in the local cache: a GET between the timeout and the write
/// caches the old value, and the write's late reply removes it. The write's
/// connection is closed then.
fn late_write_leaves_no_old_value(write: &[&[u8]], seed: &[u8], after: &str) {
    let mut setup = Setup::with_read_timeout(true, 1, 1_000);
    assert_eq!(setup.send(&[b"SET", b"warm", b"x"]), "+OK\r\n");
    get_until_kept(&mut setup, "warm", "$1\r\nx\r\n");
    assert_eq!(setup.send(&[b"SET", b"key", seed]), "+OK\r\n");

    // The backend applies the write only when gate 1 is released.
    setup.defer_next(write[0], 1);
    assert_eq!(setup.send(write), "-ERR backend timed out\r\n");

    // A GET reads the old value, and the local cache keeps it.
    let mut reader = setup.connect();
    let old = String::from_utf8(bulk(seed)).unwrap();
    assert_eq!(send(&mut reader, &[b"GET", b"key"]), old);
    let gets = setup.commands_named(b"GET").len();
    assert_eq!(send(&mut reader, &[b"GET", b"key"]), old);
    assert_eq!(
        setup.commands_named(b"GET").len(),
        gets,
        "the local cache did not keep the old value, so the test proves nothing"
    );

    setup.release(1);
    wait_until("the late write to clear the local cache", || {
        send(&mut reader, &[b"GET", b"key"]) == after
    });
    // The reader's connection is the only one left: the write's was closed
    // at its late reply.
    wait_until("the timed out write's connection to close", || {
        setup.nodes[0].open.load(Ordering::SeqCst) == 1
    });
}

#[test]
fn a_set_applied_after_its_timeout_leaves_no_old_value() {
    late_write_leaves_no_old_value(&[b"SET", b"key", b"new"], b"old", "$3\r\nnew\r\n");
}

#[test]
fn a_del_applied_after_its_timeout_leaves_no_old_value() {
    late_write_leaves_no_old_value(&[b"DEL", b"key"], b"old", "$-1\r\n");
}

#[test]
fn an_incr_applied_after_its_timeout_leaves_no_old_value() {
    late_write_leaves_no_old_value(&[b"INCR", b"key"], b"5", "$1\r\n6\r\n");
}

#[test]
fn a_decr_applied_after_its_timeout_leaves_no_old_value() {
    late_write_leaves_no_old_value(&[b"DECR", b"key"], b"5", "$1\r\n4\r\n");
}

#[test]
fn an_incrby_applied_after_its_timeout_leaves_no_old_value() {
    late_write_leaves_no_old_value(&[b"INCRBY", b"key", b"10"], b"5", "$2\r\n15\r\n");
}

#[test]
fn a_decrby_applied_after_its_timeout_leaves_no_old_value() {
    late_write_leaves_no_old_value(&[b"DECRBY", b"key", b"2"], b"5", "$1\r\n3\r\n");
}

#[test]
fn an_append_applied_after_its_timeout_leaves_no_old_value() {
    late_write_leaves_no_old_value(&[b"APPEND", b"key", b"x"], b"old", "$4\r\noldx\r\n");
}

#[test]
fn a_flushall_applied_after_its_timeout_leaves_no_old_value() {
    late_write_leaves_no_old_value(&[b"FLUSHALL"], b"old", "$-1\r\n");
}

#[test]
fn a_flushdb_applied_after_its_timeout_leaves_no_old_value() {
    late_write_leaves_no_old_value(&[b"FLUSHDB"], b"old", "$-1\r\n");
}

/// The late replies waited for are bounded per worker: more writes than the
/// bound time out on a node that accepts and never answers, and the
/// connections beyond the bound are closed at once, not kept for the late
/// reply. A command to the healthy node is still answered.
#[test]
fn late_replies_waited_for_are_bounded() {
    // The proxy's bound, `LATE_REPLY_LIMIT`.
    const LIMIT: usize = 256;
    const CLIENTS: usize = LIMIT + 64;
    // Long enough that every SET is sent before the first one times out, on
    // a loaded machine too.
    const TIMEOUT: Duration = Duration::from_secs(10);
    let mut setup = Setup::with_read_timeout(true, 2, TIMEOUT.as_millis() as u64);

    let ids: Vec<String> = setup.node_addrs.iter().map(|a| a.to_string()).collect();
    let ring = ketama::Ring::build(&ids.iter().map(|s| s.as_str()).collect::<Vec<_>>());
    let key_on = |node: usize| {
        (0..)
            .map(|i| format!("key:{i}"))
            .find(|key| ring.route(key.as_bytes()) == node)
            .unwrap()
    };
    let (healthy, hung) = (key_on(0), key_on(1));

    // Each client's connection to the hung node is made first, as in
    // `every_waiting_client_of_a_worker_times_out`.
    let mut clients: Vec<TcpStream> = (0..CLIENTS).map(|_| setup.connect()).collect();
    for client in &mut clients {
        assert_eq!(send(client, &[b"SET", hung.as_bytes(), b"v"]), "+OK\r\n");
    }
    assert_eq!(setup.nodes[1].open.load(Ordering::SeqCst), CLIENTS);
    *setup.nodes[1].never_answer.lock().unwrap() = Some(b"SET".to_vec());
    let sets = setup.nodes[1].commands_named(b"SET").len();
    let sent = Instant::now();
    for client in &mut clients {
        client
            .set_read_timeout(Some(TIMEOUT + Duration::from_secs(20)))
            .unwrap();
        write_command(client, &[b"SET", hung.as_bytes(), b"w"]);
    }
    while setup.nodes[1].commands_named(b"SET").len() < sets + CLIENTS {
        assert!(
            sent.elapsed() < TIMEOUT,
            "the SETs took longer than the timeout to arrive, so the test proves nothing"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    for (i, client) in clients.iter_mut().enumerate() {
        assert_eq!(
            read_reply(client),
            "-ERR backend timed out\r\n",
            "client {i}"
        );
    }

    // The late replies are waited for up to 30 s; the connections beyond the
    // bound are closed well before that.
    wait_until("the connections beyond the bound to close", || {
        setup.nodes[1].open.load(Ordering::SeqCst) <= LIMIT
    });
    assert_eq!(setup.send(&[b"PING"]), "+PONG\r\n");
    assert_eq!(setup.send(&[b"SET", healthy.as_bytes(), b"ok"]), "+OK\r\n");
    assert_eq!(setup.get(&healthy), "$2\r\nok\r\n");
}

/// More clients than ringline's default of 256 timers per worker, each
/// waiting on a backend that never answers, all get the timeout.
#[test]
fn every_waiting_client_of_a_worker_times_out() {
    const CLIENTS: usize = 300;
    // Long enough that every GET is sent before the first one times out, on
    // a loaded machine too.
    const TIMEOUT: Duration = Duration::from_secs(10);
    let setup = Setup::with_read_timeout(false, 1, TIMEOUT.as_millis() as u64);

    // Each client's connection to the backend is made first, one at a time,
    // so that the GETs below arrive together: 300 connects at once can
    // overflow the node's listen backlog and arrive seconds apart.
    let mut clients: Vec<TcpStream> = (0..CLIENTS).map(|_| setup.connect()).collect();
    for client in &mut clients {
        assert_eq!(send(client, &[b"SET", b"k", b"v"]), "+OK\r\n");
    }
    *setup.nodes[0].never_answer.lock().unwrap() = Some(b"GET".to_vec());
    let sent = Instant::now();
    for client in &mut clients {
        client
            .set_read_timeout(Some(TIMEOUT + Duration::from_secs(20)))
            .unwrap();
        write_command(client, &[b"GET", b"k"]);
    }
    while setup.commands_named(b"GET").len() < CLIENTS {
        assert!(
            sent.elapsed() < TIMEOUT,
            "the GETs took longer than the timeout to arrive, so the test proves nothing"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    for (i, client) in clients.iter_mut().enumerate() {
        assert_eq!(
            read_reply(client),
            "-ERR backend timed out\r\n",
            "client {i}"
        );
    }
}

/// Each string write and each flush removes the key from the local cache (or
/// empties it) before it is sent: while its reply is held, a GET on another
/// connection reaches the backend instead of the local cache.
#[test]
fn writes_clear_the_local_cache_before_the_send() {
    let writes: [&[&[u8]]; 9] = [
        &[b"SET", b"key", b"new"],
        &[b"DEL", b"key"],
        &[b"INCR", b"key"],
        &[b"DECR", b"key"],
        &[b"INCRBY", b"key", b"2"],
        &[b"DECRBY", b"key", b"2"],
        &[b"APPEND", b"key", b"x"],
        &[b"FLUSHALL"],
        &[b"FLUSHDB"],
    ];
    let mut setup = Setup::new(true, 1);
    for (gate, write) in (1..).zip(writes) {
        let name = String::from_utf8_lossy(write[0]).into_owned();
        assert_eq!(setup.send(&[b"SET", b"key", b"5"]), "+OK\r\n");
        get_until_kept(&mut setup, "key", "$1\r\n5\r\n");

        setup.hold_next(write[0], gate);
        write_command(&mut setup.stream, write);
        setup.wait_for_arrival(gate);
        let gets = setup.commands_named(b"GET").len();
        let mut reader = setup.connect();
        send(&mut reader, &[b"GET", b"key"]);
        assert_eq!(
            setup.commands_named(b"GET").len(),
            gets + 1,
            "{name} left the key in the local cache while it was in flight"
        );
        setup.release(gate);
        read_reply(&mut setup.stream);
    }
}

/// A GET the local cache holds is answered while its backend node cannot be
/// reached; one it does not hold is refused.
#[test]
fn a_cached_get_is_answered_while_the_backend_is_down() {
    let mut setup = Setup::new(true, 1);
    assert_eq!(setup.send(&[b"SET", b"key", b"value"]), "+OK\r\n");
    get_until_kept(&mut setup, "key", "$5\r\nvalue\r\n");

    setup.nodes[0].down.store(true, Ordering::SeqCst);
    wait_until("the node to refuse connections", || {
        TcpStream::connect(setup.node_addrs[0]).is_err()
    });
    // A new client has no connection to the node yet.
    let mut client = setup.connect();
    assert_eq!(send(&mut client, &[b"GET", b"key"]), "$5\r\nvalue\r\n");
    assert_eq!(
        send(&mut client, &[b"GET", b"other"]),
        "-ERR backend unavailable\r\n"
    );
}

/// An MGET whose connection the backend closes before replying is sent once
/// more over a new connection, since it is a read.
#[test]
fn an_mget_lost_to_a_close_is_sent_again() {
    let mut setup = Setup::new(false, 1);
    assert_eq!(setup.send(&[b"SET", b"a", b"1"]), "+OK\r\n");
    *setup.nodes[0].close_on_next.lock().unwrap() = Some(b"MGET".to_vec());
    assert_eq!(
        setup.send(&[b"MGET", b"a", b"b"]),
        "*2\r\n$1\r\n1\r\n$-1\r\n"
    );
    assert_eq!(got(&setup, 0, b"MGET").len(), 2);
}

/// A GET sent again alone, after the connection of its GET and PTTL closed,
/// is bounded by the read timeout too.
#[test]
fn a_get_sent_again_times_out() {
    let mut setup = Setup::with_read_timeout(true, 1, 1_000);
    assert_eq!(setup.send(&[b"SET", b"warm", b"x"]), "+OK\r\n");
    get_until_kept(&mut setup, "warm", "$1\r\nx\r\n");
    assert_eq!(setup.send(&[b"SET", b"key", b"v"]), "+OK\r\n");

    // The GET with its PTTL closes the connection; the GET sent again alone
    // is never answered.
    *setup.nodes[0].close_on_next.lock().unwrap() = Some(b"GET".to_vec());
    *setup.nodes[0].never_answer.lock().unwrap() = Some(b"GET".to_vec());
    let gets = setup.commands_named(b"GET").len();
    assert_eq!(setup.get("key"), "-ERR backend timed out\r\n");
    assert_eq!(setup.commands_named(b"GET").len(), gets + 2);
}

// ── Commands without a key, with several nodes ──────────────────────

/// Keys that between them are routed to every one of `n` nodes.
fn keys_on_every_node(setup: &mut Setup, n: usize) -> Vec<String> {
    let keys: Vec<String> = (0..32).map(|i| format!("key:{i}")).collect();
    for key in &keys {
        assert_eq!(setup.send(&[b"SET", key.as_bytes(), b"v"]), "+OK\r\n");
    }
    for idx in 0..n {
        assert!(
            !got(setup, idx, b"SET").is_empty(),
            "no key went to node {idx}"
        );
    }
    keys
}

/// FLUSHALL and FLUSHDB reach every node, and each node is emptied.
#[test]
fn flushall_and_flushdb_reach_every_node() {
    for flush in [b"FLUSHALL".as_slice(), b"FLUSHDB".as_slice()] {
        let mut setup = Setup::new(false, 2);
        let keys = keys_on_every_node(&mut setup, 2);
        assert_eq!(setup.send(&[flush]), "+OK\r\n");
        for idx in 0..2 {
            assert_eq!(got(&setup, idx, flush).len(), 1, "node {idx}");
        }
        for key in &keys {
            assert_eq!(setup.get(key), "$-1\r\n", "{key} survived the flush");
        }
    }
}

/// A flush that one node does not answer in time is answered with an error
/// that says it was confirmed by the other node alone, not with `+OK`; the
/// other node is flushed, and the client's connection stays usable.
#[test]
fn a_flush_a_node_does_not_answer_is_a_partial_error() {
    for flush in [b"FLUSHALL".as_slice(), b"FLUSHDB".as_slice()] {
        let name = String::from_utf8_lossy(flush).into_owned();
        let mut setup = Setup::with_read_timeout(false, 2, 500);
        keys_on_every_node(&mut setup, 2);
        *setup.nodes[1].never_answer.lock().unwrap() = Some(flush.to_vec());
        assert_eq!(
            setup.send(&[flush]),
            format!(
                "-ERR {name} confirmed by 1 of 2 nodes; {}: backend timed out\r\n",
                setup.node_addrs[1]
            )
        );
        assert_eq!(got(&setup, 0, flush).len(), 1);
        assert_eq!(got(&setup, 1, flush).len(), 1);
        assert!(setup.nodes[0].store.lock().unwrap().strings.is_empty());
        assert_eq!(setup.send(&[b"PING"]), "+PONG\r\n");
    }
}

/// A flush with a node that cannot be reached is answered with an error that
/// says so, after the node that can be reached was flushed.
#[test]
fn a_flush_with_a_node_down_is_a_partial_error() {
    let mut setup = Setup::new(false, 2);
    setup.nodes[0].down.store(true, Ordering::SeqCst);
    wait_until("the node to refuse connections", || {
        TcpStream::connect(setup.node_addrs[0]).is_err()
    });
    assert_eq!(
        setup.send(&[b"FLUSHALL"]),
        format!(
            "-ERR FLUSHALL confirmed by 1 of 2 nodes; {}: backend unavailable\r\n",
            setup.node_addrs[0]
        )
    );
    assert_eq!(got(&setup, 1, b"FLUSHALL").len(), 1);
}

/// CONFIG SET, RESETSTAT and REWRITE reach every node; CONFIG GET is
/// answered by node 0 alone.
#[test]
fn config_set_reaches_every_node_and_config_get_node_0() {
    let mut setup = Setup::new(false, 2);
    let every_node: [&[&[u8]]; 3] = [
        &[b"CONFIG", b"SET", b"maxmemory", b"1mb"],
        &[b"CONFIG", b"RESETSTAT"],
        &[b"CONFIG", b"rewrite"],
    ];
    for cmd in every_node {
        assert_eq!(setup.send(cmd), "+OK\r\n");
    }
    for idx in 0..2 {
        assert_eq!(
            got(&setup, idx, b"CONFIG"),
            vec![
                vec!["CONFIG", "SET", "maxmemory", "1mb"],
                vec!["CONFIG", "RESETSTAT"],
                vec!["CONFIG", "rewrite"],
            ],
            "node {idx}"
        );
    }
    assert_eq!(
        setup.send(&[b"CONFIG", b"GET", b"maxmemory"]),
        "*2\r\n$9\r\nmaxmemory\r\n$1\r\n0\r\n"
    );
    assert_eq!(got(&setup, 0, b"CONFIG").len(), 4);
    assert_eq!(got(&setup, 1, b"CONFIG").len(), 3);
}

/// A CONFIG SET, RESETSTAT or REWRITE changes no value, so the local cache
/// keeps what it holds.
#[test]
fn a_config_command_to_every_node_leaves_the_local_cache() {
    let mut setup = Setup::new(true, 2);
    let keys = keys_on_every_node(&mut setup, 2);
    let key = keys
        .iter()
        .find(|k| {
            got(&setup, 0, b"SET")
                .iter()
                .any(|args| args[1] == k.as_str())
        })
        .unwrap()
        .clone();
    get_until_kept(&mut setup, &key, "$1\r\nv\r\n");
    let gets = got(&setup, 0, b"GET").len();
    let reply = setup.send(&[b"CONFIG", b"SET", b"maxmemory", b"1mb"]);
    assert_eq!(reply, "+OK\r\n");
    assert_eq!(setup.get(&key), "$1\r\nv\r\n");
    assert_eq!(got(&setup, 0, b"GET").len(), gets);
}

/// A flush of two nodes empties the local cache before node 0 is sent it,
/// and again after node 1's reply. While node 1 has not applied it, a GET of
/// a node 1 key reaches node 1, not the local cache, and the value it caches
/// is gone once the flush is answered.
#[test]
fn a_flush_of_two_nodes_empties_the_local_cache_before_and_after() {
    let mut setup = Setup::new(true, 2);
    let keys = keys_on_every_node(&mut setup, 2);
    let key = keys_on_node(&setup, &keys, 1)[0].clone();
    get_until_kept_on(&mut setup, 1, &key, "$1\r\nv\r\n");

    // Node 1 applies and answers the flush only when gate 1 is released.
    setup.nodes[1]
        .defer_next
        .lock()
        .unwrap()
        .push((b"FLUSHALL".to_vec(), 1));
    write_command(&mut setup.stream, &[b"FLUSHALL"]);
    wait_until("node 1's flush", || {
        setup.nodes[1].arrived.lock().unwrap().contains(&1)
    });
    assert_eq!(got(&setup, 0, b"FLUSHALL").len(), 1);

    let mut reader = setup.connect();
    let gets = got(&setup, 1, b"GET").len();
    assert_eq!(send(&mut reader, &[b"GET", key.as_bytes()]), "$1\r\nv\r\n");
    assert_eq!(
        got(&setup, 1, b"GET").len(),
        gets + 1,
        "the flush did not empty the local cache before its first send"
    );
    assert_eq!(send(&mut reader, &[b"GET", key.as_bytes()]), "$1\r\nv\r\n");
    assert_eq!(
        got(&setup, 1, b"GET").len(),
        gets + 1,
        "the local cache did not keep the value, so the test proves nothing"
    );

    setup.nodes[1].released.lock().unwrap().insert(1);
    assert_eq!(read_reply(&mut setup.stream), "+OK\r\n");
    assert_eq!(
        send(&mut reader, &[b"GET", key.as_bytes()]),
        "$-1\r\n",
        "the flush did not empty the local cache after its last reply"
    );
}

/// With two nodes, a flush node 0 applies after its timeout leaves no
/// flushed value in the local cache, and its connection carries no other
/// command.
#[test]
fn a_flush_of_two_nodes_applied_after_its_timeout_leaves_no_old_value() {
    let mut setup = Setup::with_read_timeout(true, 2, 1_000);
    let keys = keys_on_every_node(&mut setup, 2);
    let key = keys
        .iter()
        .find(|k| {
            got(&setup, 0, b"SET")
                .iter()
                .any(|args| args[1] == k.as_str())
        })
        .unwrap()
        .clone();
    get_until_kept(&mut setup, &key, "$1\r\nv\r\n");

    setup.defer_next(b"FLUSHALL", 1);
    let reply = setup.send(&[b"FLUSHALL"]);
    assert!(
        reply.starts_with("-ERR FLUSHALL confirmed by 1 of 2 nodes; "),
        "{reply}"
    );
    // The local cache was emptied, so this GET reaches node 0, over a new
    // connection, and its value is kept.
    let gets = got(&setup, 0, b"GET").len();
    assert_eq!(setup.get(&key), "$1\r\nv\r\n");
    assert_eq!(got(&setup, 0, b"GET").len(), gets + 1);
    assert_eq!(setup.get(&key), "$1\r\nv\r\n");
    assert_eq!(got(&setup, 0, b"GET").len(), gets + 1);

    setup.release(1);
    wait_until("the late flush to empty the local cache", || {
        setup.get(&key) == "$-1\r\n"
    });
}

// ── Requests the proxy refuses, and PING ────────────────────────────

/// The RESP request for `args`.
fn request(args: &[&[u8]]) -> Vec<u8> {
    let mut req = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        req.extend_from_slice(&bulk(arg));
    }
    req
}

/// Write `requests` to the proxy in one write, and read one reply for each.
fn pipeline(stream: &mut TcpStream, requests: &[&[&[u8]]]) -> Vec<String> {
    let bytes: Vec<u8> = requests.iter().flat_map(|args| request(args)).collect();
    stream.write_all(&bytes).unwrap();
    read_replies(stream, requests.len())
}

/// Read `n` complete replies, which may arrive in one read.
fn read_replies(stream: &mut TcpStream, n: usize) -> Vec<String> {
    let mut data = Vec::new();
    let mut buf = [0u8; 4096];
    let mut replies = Vec::new();
    while replies.len() < n {
        match reply_len(&data) {
            Some(len) if len <= data.len() => {
                let rest = data.split_off(len);
                replies.push(String::from_utf8(std::mem::replace(&mut data, rest)).unwrap());
            }
            _ => {
                let got = stream.read(&mut buf).unwrap();
                assert!(got > 0, "proxy closed the connection after {replies:?}");
                data.extend_from_slice(&buf[..got]);
            }
        }
    }
    assert!(data.is_empty(), "more replies than requests: {data:?}");
    replies
}

/// Read until the proxy closes the connection, and return what it sent.
fn read_until_closed(stream: &mut TcpStream) -> String {
    let mut got = Vec::new();
    stream.read_to_end(&mut got).unwrap();
    String::from_utf8(got).unwrap()
}

/// FLUSHALL and FLUSHDB with `ASYNC` or `SYNC` flush, are answered once, and
/// the commands pipelined after them run, on one node and on two. The nodes
/// are sent a plain flush.
#[test]
fn a_flush_with_async_or_sync_flushes_and_keeps_the_connection() {
    for nodes in [1, 2] {
        for flush in [b"FLUSHALL".as_slice(), b"FLUSHDB".as_slice()] {
            for modifier in [b"ASYNC".as_slice(), b"SYNC", b"async"] {
                let what = format!(
                    "{} {} on {nodes} node(s)",
                    String::from_utf8_lossy(flush),
                    String::from_utf8_lossy(modifier)
                );
                let mut setup = Setup::new(true, nodes);
                let replies = pipeline(
                    &mut setup.stream,
                    &[
                        &[b"SET", b"key", b"value"],
                        &[flush, modifier],
                        &[b"GET", b"key"],
                        &[b"PING"],
                    ],
                );
                assert_eq!(
                    replies,
                    ["+OK\r\n", "+OK\r\n", "$-1\r\n", "+PONG\r\n"],
                    "{what}"
                );
                for idx in 0..nodes {
                    assert_eq!(
                        got(&setup, idx, flush),
                        [[String::from_utf8_lossy(flush)]],
                        "{what}: node {idx}"
                    );
                }
                assert_eq!(setup.send(&[b"PING"]), "+PONG\r\n", "{what}");
            }
        }
    }
}

/// A flush whose argument is not `ASYNC` or `SYNC`, or with more than one, is
/// answered with Redis's syntax error and flushes nothing; the connection
/// stays open.
#[test]
fn a_flush_with_other_arguments_is_a_syntax_error() {
    let mut setup = Setup::new(false, 1);
    let replies = pipeline(
        &mut setup.stream,
        &[
            &[b"SET", b"key", b"value"],
            &[b"FLUSHALL", b"LATER"],
            &[b"FLUSHDB", b"ASYNC", b"SYNC"],
            &[b"GET", b"key"],
        ],
    );
    assert_eq!(
        replies,
        [
            "+OK\r\n",
            "-ERR syntax error\r\n",
            "-ERR syntax error\r\n",
            "$5\r\nvalue\r\n"
        ]
    );
    assert!(got(&setup, 0, b"FLUSHALL").is_empty());
    assert!(got(&setup, 0, b"FLUSHDB").is_empty());
    assert_eq!(setup.send(&[b"PING"]), "+PONG\r\n");
}

/// An unknown command, and a known one with the wrong number of arguments,
/// are answered with an error in their place in a pipeline, and the
/// commands after them run in order, as in Redis; the connection stays open.
/// Neither reaches the backend.
#[test]
fn an_unknown_command_is_an_error_and_keeps_the_connection() {
    let mut setup = Setup::new(false, 1);
    let replies = pipeline(
        &mut setup.stream,
        &[
            &[b"SET", b"key", b"1"],
            &[b"NOSUCHCMD", b"a", b"b"],
            &[b"GET", b"key"],
            &[b"GET", b"key", b"extra"],
            &[b"PING", b"hello"],
            &[b"INCR", b"key"],
        ],
    );
    assert_eq!(
        replies,
        [
            "+OK\r\n",
            "-ERR unknown command 'NOSUCHCMD'\r\n",
            "$1\r\n1\r\n",
            "-ERR wrong number of arguments for 'get' command\r\n",
            "-ERR wrong number of arguments for 'ping' command\r\n",
            ":2\r\n",
        ]
    );
    assert!(got(&setup, 0, b"NOSUCHCMD").is_empty());
    assert_eq!(got(&setup, 0, b"GET").len(), 1);
    assert_eq!(setup.send(&[b"PING"]), "+PONG\r\n");
}

/// An unknown command that arrives in pieces is answered once, when the
/// whole of it has arrived, and an empty array gets no reply, as in Redis.
#[test]
fn an_unknown_command_in_pieces_is_answered_once() {
    let mut setup = Setup::new(false, 1);
    let req = request(&[b"NOSUCHCMD", b"an argument that arrives later"]);
    let (first, rest) = req.split_at(20);
    setup.stream.write_all(first).unwrap();
    std::thread::sleep(Duration::from_millis(100));
    setup.stream.write_all(rest).unwrap();
    setup.stream.write_all(b"*0\r\n").unwrap();
    setup.stream.write_all(&request(&[b"PING"])).unwrap();
    assert_eq!(
        read_replies(&mut setup.stream, 2),
        ["-ERR unknown command 'NOSUCHCMD'\r\n", "+PONG\r\n"]
    );
}

/// A request whose framing is not RESP is answered with a protocol error and
/// the connection is closed: where it ends is unknown.
#[test]
fn broken_framing_closes_the_connection() {
    let mut setup = Setup::new(false, 1);
    for bytes in [b"*1\r\n:1\r\n".as_slice(), b"*1\r\n$4\r\nPINGxx\r\n"] {
        let mut stream = setup.connect();
        stream.write_all(bytes).unwrap();
        stream.write_all(&request(&[b"PING"])).unwrap();
        assert_eq!(
            read_until_closed(&mut stream),
            "-ERR protocol error\r\n",
            "{}",
            String::from_utf8_lossy(bytes)
        );
    }
    assert_eq!(setup.send(&[b"PING"]), "+PONG\r\n");
}

/// PING is answered without a backend connection: with node 0, or every
/// node, down, it is answered and the connection stays open.
#[test]
fn ping_is_answered_with_the_backends_down() {
    for down in [&[0][..], &[0, 1]] {
        let setup = Setup::new(false, 2);
        for &idx in down {
            setup.nodes[idx].down.store(true, Ordering::SeqCst);
            let addr = setup.node_addrs[idx];
            wait_until("the node to refuse connections", || {
                TcpStream::connect(addr).is_err()
            });
        }
        let mut client = setup.connect();
        let replies = pipeline(&mut client, &[&[b"PING"], &[b"PING"]]);
        assert_eq!(replies, ["+PONG\r\n", "+PONG\r\n"], "nodes {down:?} down");
        assert_eq!(send(&mut client, &[b"PING"]), "+PONG\r\n");
    }
}

/// Write `bytes` from a thread of its own, so that a long pipeline cannot
/// fill both directions of the socket, and read `n` replies.
fn pipeline_bytes(stream: &mut TcpStream, bytes: Vec<u8>, n: usize) -> Vec<String> {
    let mut writer = stream.try_clone().unwrap();
    let write = std::thread::spawn(move || writer.write_all(&bytes).unwrap());
    let replies = read_replies(stream, n);
    write.join().unwrap();
    replies
}

/// A pipeline of requests the proxy answers itself, longer than the worker's
/// send slots, gets every reply, in order, and the connection stays open.
#[test]
fn a_long_pipeline_of_refused_commands_is_answered_in_full() {
    for (args, reply) in [
        (
            &[b"EXPIRE".as_slice(), b"key", b"100"][..],
            "-ERR unknown command 'EXPIRE'\r\n",
        ),
        (&[b"FLUSHALL", b"LATER"], "-ERR syntax error\r\n"),
        (&[b"PING"], "+PONG\r\n"),
    ] {
        let mut setup = Setup::new(false, 1);
        let mut bytes = request(args).repeat(5000);
        bytes.extend(request(&[b"GET", b"key"]));
        let replies = pipeline_bytes(&mut setup.stream, bytes, 5001);
        assert!(replies[..5000].iter().all(|r| r == reply), "{reply}");
        assert_eq!(replies[5000], "$-1\r\n");
        assert_eq!(setup.send(&[b"PING"]), "+PONG\r\n");
    }
}

/// A pipeline of GETs the local cache answers, longer than the worker's send
/// slots, gets every value, in order: none is lost, and none answers another
/// request.
#[test]
fn a_long_pipeline_of_cached_gets_is_answered_in_full() {
    let mut setup = Setup::new(true, 1);
    assert_eq!(setup.send(&[b"SET", b"key", b"value"]), "+OK\r\n");
    get_until_kept(&mut setup, "key", "$5\r\nvalue\r\n");
    let gets = setup.commands_named(b"GET").len();
    let mut bytes = request(&[b"GET", b"key"]).repeat(6000);
    bytes.extend(request(&[b"GET", b"other"]));
    let replies = pipeline_bytes(&mut setup.stream, bytes, 6001);
    assert!(replies[..6000].iter().all(|r| r == "$5\r\nvalue\r\n"));
    assert_eq!(replies[6000], "$-1\r\n");
    assert_eq!(setup.commands_named(b"GET").len(), gets + 1);
    assert_eq!(setup.send(&[b"PING"]), "+PONG\r\n");
}

/// A value longer than the worker's whole send pool (16 MB) is answered in
/// full, and the connection stays open.
#[test]
fn a_value_longer_than_the_send_pool_is_answered() {
    let mut setup = Setup::new(false, 1);
    let value = vec![b'v'; 20 << 20];
    // Put in the node's store: a SET this long would only take time.
    setup.nodes[0]
        .store
        .lock()
        .unwrap()
        .strings
        .insert(b"key".to_vec(), value.clone());
    let replies = pipeline(&mut setup.stream, &[&[b"GET", b"key"], &[b"PING"]]);
    assert_eq!(replies[0].len(), value.len() + 13);
    assert!(replies[0].starts_with("$20971520\r\nvvv"));
    assert_eq!(replies[1], "+PONG\r\n");
}

/// A pool of 128 KB: two pieces of a long command fill it.
fn small_send_pool() -> Tuning {
    Tuning {
        send_pool: Some((8, 16 * 1024)),
        ..Tuning::default()
    }
}

/// 2 MB, longer than [`small_send_pool`] and than a value could be when the
/// proxy parsed requests with `resp_proto`'s default limits.
fn long_value() -> Vec<u8> {
    (0..2u32 << 20).map(|i| (i % 251) as u8).collect()
}

/// Every command whose value may be long reaches the backend as the client
/// sent it when it is longer than the worker's whole send pool, with the
/// local cache off and on, and the connection stays open.
#[test]
fn commands_longer_than_the_send_pool_are_forwarded() {
    let value = long_value();
    let long = &value[..];
    let commands: [(&[&[u8]], &str); 13] = [
        (&[b"SET", b"key", long], "+OK\r\n"),
        // The options go after the value.
        (&[b"SET", b"key2", long, b"EX", b"100"], "+OK\r\n"),
        (&[b"APPEND", b"key3", long], ":2097152\r\n"),
        (&[b"HSET", b"hash", b"field", long], ":1\r\n"),
        (&[b"HSETNX", b"hash", b"field", long], ":1\r\n"),
        (&[b"LPUSH", b"list", long], ":1\r\n"),
        (&[b"RPUSH", b"list", long], ":2\r\n"),
        (&[b"LPUSHX", b"list", long], ":3\r\n"),
        (&[b"RPUSHX", b"list", long], ":4\r\n"),
        (&[b"RPUSHX", b"list", b"a", long], ":6\r\n"),
        (&[b"LSET", b"list", b"0", long], "+OK\r\n"),
        (&[b"SADD", b"set", long], ":1\r\n"),
        (&[b"SREM", b"set", long], ":1\r\n"),
    ];
    for cache in [false, true] {
        let mut setup = Setup::tuned(cache, 1, 30_000, small_send_pool());
        for (args, reply) in commands {
            let what = format!("{}, cache {cache}", String::from_utf8_lossy(args[0]));
            let replies = pipeline(&mut setup.stream, &[args, &[b"PING"]]);
            assert_eq!(replies, [reply, "+PONG\r\n"], "{what}");
            let got = setup.commands_named(args[0]);
            // Not `assert_eq!`, which would print the values.
            assert!(got.last().unwrap() == args, "{what}");
        }
        write_command(&mut setup.stream, &[b"GET", b"key"]);
        let want = bulk(&value);
        let mut got = vec![0u8; want.len()];
        setup.stream.read_exact(&mut got).unwrap();
        assert!(got == want, "cache {cache}");
        assert_eq!(setup.send(&[b"PING"]), "+PONG\r\n");
    }
}

/// A backend that closes in the middle of a long command: the client is told,
/// the command is not sent again, and the next one uses a new connection.
#[test]
fn a_backend_that_closes_during_a_long_command_is_reported() {
    let mut setup = Setup::tuned(false, 1, 30_000, small_send_pool());
    setup.nodes[0].on_long(Long::Close);
    assert_eq!(
        setup.send(&[b"SET", b"key", &long_value()]),
        "-ERR backend disconnected\r\n"
    );
    let mut stream = setup.connect();
    assert_eq!(send(&mut stream, &[b"SET", b"key", b"b"]), "+OK\r\n");
    // Neither the long SET nor a second copy of it arrived.
    assert_eq!(got(&setup, 0, b"SET"), [["SET", "key", "b"]]);
}

/// A backend that refuses a long command before it has read it all, and
/// closes: the client gets the backend's error, and its next command works.
#[test]
fn a_backends_early_error_for_a_long_command_reaches_the_client() {
    let mut setup = Setup::tuned(false, 1, 30_000, small_send_pool());
    for _ in 0..10 {
        setup.nodes[0].on_long(Long::Refuse);
        assert_eq!(
            setup.send(&[b"SET", b"key", &long_value()]),
            "-ERR redis error: ERR value too long\r\n"
        );
        assert_eq!(setup.send(&[b"SET", b"key", b"b"]), "+OK\r\n");
    }
    assert_eq!(got(&setup, 0, b"SET").len(), 10);
}

/// A long command that times out before all of it was sent: its connection is
/// closed as soon as the backend has read what was sent, not kept for a late
/// reply that cannot come, and the command is not applied.
#[test]
fn a_long_command_that_times_out_half_sent_frees_its_connection() {
    let mut setup = Setup::tuned(false, 1, 1000, Tuning::default());
    setup.nodes[0].on_long(Long::Stall(1));
    // More than the sockets' buffers take from a node that does not read.
    let value = vec![b'v'; 24 << 20];
    assert_eq!(
        setup.send(&[b"SET", b"key", &value]),
        "-ERR backend timed out\r\n"
    );
    let open = || setup.nodes[0].open.load(Ordering::SeqCst);
    assert_eq!(open(), 1);
    setup.release(1);
    // `wait_until` gives up long before the 30 s a late reply is waited for.
    wait_until("the connection to close", || open() == 0);
    assert!(got(&setup, 0, b"SET").is_empty());
    assert_eq!(setup.send(&[b"SET", b"key", b"b"]), "+OK\r\n");
}

/// A `FLUSHALL ASYNC` whose argument arrives in a second write is answered
/// once, when it has all arrived, and flushes once.
#[test]
fn a_flush_whose_argument_arrives_later_is_answered_once() {
    let mut setup = Setup::new(false, 1);
    let req = request(&[b"FLUSHALL", b"ASYNC"]);
    let split = req.len() - b"$5\r\nASYNC\r\n".len();
    setup.stream.write_all(&req[..split]).unwrap();
    std::thread::sleep(Duration::from_millis(100));
    setup.stream.write_all(&req[split..]).unwrap();
    setup.stream.write_all(&request(&[b"PING"])).unwrap();
    assert_eq!(read_replies(&mut setup.stream, 2), ["+OK\r\n", "+PONG\r\n"]);
    assert_eq!(got(&setup, 0, b"FLUSHALL"), [["FLUSHALL"]]);
}

/// A flush whose argument is not a bulk string is a protocol error: the
/// connection is closed and nothing is flushed.
#[test]
fn a_flush_with_broken_framing_closes_the_connection() {
    let mut setup = Setup::new(false, 1);
    let mut stream = setup.connect();
    stream.write_all(b"*2\r\n$8\r\nFLUSHALL\r\n:1\r\n").unwrap();
    stream.write_all(&request(&[b"PING"])).unwrap();
    assert_eq!(read_until_closed(&mut stream), "-ERR protocol error\r\n");
    assert!(got(&setup, 0, b"FLUSHALL").is_empty());
    assert_eq!(setup.send(&[b"PING"]), "+PONG\r\n");
}

/// An unknown command with a long name is answered with one short error.
#[test]
fn a_long_unknown_name_gets_a_short_error() {
    let mut setup = Setup::new(false, 1);
    let name = vec![b'N'; 100 * 1024];
    let replies = pipeline(&mut setup.stream, &[&[&name], &[b"PING"]]);
    assert_eq!(
        replies,
        [
            format!("-ERR unknown command '{}'\r\n", "N".repeat(128)),
            "+PONG\r\n".to_string()
        ]
    );
}

/// An argument the parser refuses is named in the error, and the connection
/// stays open.
#[test]
fn a_bad_argument_is_named_in_the_error() {
    let mut setup = Setup::new(false, 1);
    let replies = pipeline(&mut setup.stream, &[&[b"INCRBY", b"k", b"z"], &[b"PING"]]);
    assert_eq!(replies, ["-ERR invalid delta value\r\n", "+PONG\r\n"]);
    assert!(got(&setup, 0, b"INCRBY").is_empty());
}

/// QUIT is answered with `+OK` after the replies before it, and the
/// connection is closed: the requests after it are not run.
#[test]
fn quit_answers_and_closes_the_connection() {
    let mut setup = Setup::new(false, 1);
    for quit in [&[b"QUIT".as_slice()][..], &[b"quit"]] {
        let mut stream = setup.connect();
        let bytes: Vec<u8> = [
            &[b"SET".as_slice(), b"key", b"value"][..],
            &[b"GET", b"key"],
            quit,
            &[b"SET", b"key", b"later"],
        ]
        .iter()
        .flat_map(|args| request(args))
        .collect();
        stream.write_all(&bytes).unwrap();
        assert_eq!(
            read_until_closed(&mut stream),
            "+OK\r\n$5\r\nvalue\r\n+OK\r\n"
        );
    }
    assert_eq!(setup.get("key"), "$5\r\nvalue\r\n");
}

// ── Replies to a client that reads slowly, or not at all ────────────

/// A client that sends 5000 GETs of a 16 KB value the local cache answers,
/// 80 MB of replies, and does not read them, does not keep the other clients
/// of its worker from being answered, past the 5 s the proxy waits for room
/// in the send pool; once it reads, it gets every reply, in order.
#[test]
fn a_client_that_does_not_read_leaves_the_others_answered() {
    let mut setup = Setup::new(true, 1);
    let value = vec![b'v'; 16_000];
    assert_eq!(setup.send(&[b"SET", b"key", &value]), "+OK\r\n");
    let reply = format!("$16000\r\n{}\r\n", "v".repeat(16_000));
    get_until_kept(&mut setup, "key", &reply);

    let mut stalled = setup.connect();
    let mut writer = stalled.try_clone().unwrap();
    let bytes = request(&[b"GET", b"key"]).repeat(5000);
    let write = std::thread::spawn(move || writer.write_all(&bytes).unwrap());

    let mut other = setup.connect();
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(7) {
        assert_eq!(
            send(&mut other, &[b"PING"]),
            "+PONG\r\n",
            "after {:?}",
            start.elapsed()
        );
        std::thread::sleep(Duration::from_millis(250));
    }
    // A new client too.
    assert_eq!(send(&mut setup.connect(), &[b"PING"]), "+PONG\r\n");

    let want = 5000 * reply.len();
    let mut got = 0;
    let mut buf = vec![0u8; 1 << 16];
    let mut head = Vec::new();
    while got < want {
        let n = stalled.read(&mut buf).unwrap();
        assert!(n > 0, "closed after {got} of {want} bytes");
        if head.len() < reply.len() * 2 {
            head.extend_from_slice(&buf[..n]);
        }
        // Each reply is the value: check that the stream holds whole
        // replies back to back where it can be checked cheaply.
        assert!(buf[..n].iter().all(|&b| b"$16000\r\nv".contains(&b)));
        got += n;
    }
    assert_eq!(got, want);
    assert!(head.starts_with(format!("{reply}{reply}").as_bytes()));
    write.join().unwrap();
    assert_eq!(send(&mut stalled, &[b"PING"]), "+PONG\r\n");
}

/// A client that reads a 20 MB value, longer than the worker's send pool,
/// over more than 5 s gets all of it: the 5 s are a wait for room in the
/// pool, not a limit on how long the client takes to read.
#[test]
fn a_slow_reader_of_a_long_value_gets_all_of_it() {
    let mut setup = Setup::new(false, 1);
    let value = vec![b'v'; 20 << 20];
    setup.nodes[0]
        .store
        .lock()
        .unwrap()
        .strings
        .insert(b"key".to_vec(), value.clone());
    write_command(&mut setup.stream, &[b"GET", b"key"]);
    let want = value.len() + b"$20971520\r\n\r\n".len();
    let start = Instant::now();
    let mut got = 0;
    let mut buf = vec![0u8; 64 * 1024];
    while got < want {
        let n = setup
            .stream
            .read(&mut buf[..(want - got).min(64 * 1024)])
            .unwrap();
        assert!(
            n > 0,
            "closed after {got} of {want} bytes, {:?}",
            start.elapsed()
        );
        got += n;
        // About 3 MB/s: some 7 s for the value.
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(start.elapsed() > Duration::from_secs(5), "read too fast");
    assert_eq!(setup.send(&[b"PING"]), "+PONG\r\n");
}

/// The replies before a request that closes the connection are sent before
/// the close: 1000 PINGs and a request with broken framing get 1000 PONGs
/// and the protocol error, and 1000 PINGs and QUIT get 1000 PONGs and `+OK`.
#[test]
fn the_replies_before_a_close_are_sent() {
    let setup = Setup::new(false, 1);
    for (end, last) in [
        (b"*1\r\n:1\r\n".to_vec(), "-ERR protocol error\r\n"),
        (request(&[b"QUIT"]), "+OK\r\n"),
    ] {
        let mut stream = setup.connect();
        let mut bytes = request(&[b"PING"]).repeat(1000);
        bytes.extend(end);
        bytes.extend(request(&[b"PING"]));
        stream.write_all(&bytes).unwrap();
        assert_eq!(
            read_until_closed(&mut stream),
            format!("{}{last}", "+PONG\r\n".repeat(1000))
        );
    }
}

/// A request with an argument longer than the proxy takes (512 MiB) is a
/// protocol error and closes the connection, after the replies before it,
/// as soon as its length is read: where it ends is not known without reading
/// it all. (Only the start of the argument is sent: the rest would be unread
/// at the close, which would then reset the connection.)
#[test]
fn an_argument_over_the_limit_closes_the_connection() {
    let setup = Setup::new(false, 1);
    let mut stream = setup.connect();
    let mut bytes = request(&[b"PING"]);
    bytes.extend(format!("*2\r\n$3\r\nFOO\r\n${}\r\naaaa", (512 << 20) + 1).as_bytes());
    stream.write_all(&bytes).unwrap();
    assert_eq!(
        read_until_closed(&mut stream),
        "+PONG\r\n-ERR protocol error\r\n"
    );
    assert!(got(&setup, 0, b"FOO").is_empty());
}

/// A pipeline that mixes GETs the local cache answers, commands forwarded
/// to the backend and commands the proxy refuses gets every reply in the
/// order of its requests, over replies longer than a piece of the send.
#[test]
fn a_mixed_pipeline_is_answered_in_order() {
    let mut setup = Setup::new(true, 1);
    let value = vec![b'v'; 16_000];
    assert_eq!(setup.send(&[b"SET", b"cached", &value]), "+OK\r\n");
    let cached = format!("$16000\r\n{}\r\n", "v".repeat(16_000));
    get_until_kept(&mut setup, "cached", &cached);

    let rounds = 300;
    let mut bytes = Vec::new();
    let mut want = Vec::new();
    for i in 0..rounds {
        let n = i.to_string();
        let counter = format!("counter{}", i % 7);
        for (args, reply) in [
            (vec![&b"GET"[..], b"cached"], cached.clone()),
            (vec![b"SET", b"k", n.as_bytes()], "+OK\r\n".into()),
            (
                vec![b"NOSUCHCMD"],
                "-ERR unknown command 'NOSUCHCMD'\r\n".into(),
            ),
            (vec![b"GET", b"k"], format!("${}\r\n{n}\r\n", n.len())),
            (vec![b"PING"], "+PONG\r\n".into()),
            (vec![b"FLUSHALL", b"LATER"], "-ERR syntax error\r\n".into()),
            (
                vec![b"INCR", counter.as_bytes()],
                format!(":{}\r\n", i / 7 + 1),
            ),
            (vec![b"GET", b"cached"], cached.clone()),
        ] {
            bytes.extend(request(&args));
            want.push(reply);
        }
    }
    let replies = pipeline_bytes(&mut setup.stream, bytes, want.len());
    for (i, (got, want)) in replies.iter().zip(&want).enumerate() {
        assert_eq!(got, want, "reply {i}");
    }
    assert_eq!(setup.send(&[b"PING"]), "+PONG\r\n");
}

// ── A request that arrives in pieces, and the limit on its length ──

/// An MGET that arrives in many pieces, each read on its own, is answered
/// once, when it has all arrived, with each key's value.
#[test]
fn an_mget_in_pieces_is_answered_once() {
    let mut setup = Setup::new(false, 1);
    assert_eq!(setup.send(&[b"SET", b"k7", b"seven"]), "+OK\r\n");
    let keys: Vec<String> = (0..2000).map(|i| format!("k{i}")).collect();
    let mut args: Vec<&[u8]> = vec![b"MGET"];
    args.extend(keys.iter().map(|k| k.as_bytes()));
    let mut bytes = request(&args);
    bytes.extend(request(&[b"PING"]));
    for piece in bytes.chunks(bytes.len() / 50 + 1) {
        setup.stream.write_all(piece).unwrap();
        std::thread::sleep(Duration::from_millis(2));
    }
    let replies = read_replies(&mut setup.stream, 2);
    let mut want = "*2000\r\n".to_string();
    for i in 0..2000 {
        want.push_str(if i == 7 { "$5\r\nseven\r\n" } else { "$-1\r\n" });
    }
    assert_eq!(replies, [want, "+PONG\r\n".to_string()]);
    assert_eq!(got(&setup, 0, b"MGET").len(), 1);
}

/// Write `bytes` in pieces of `piece` bytes until the proxy stops taking
/// them, and return what it sent before it closed the connection.
fn write_until_closed(stream: &mut TcpStream, bytes: &[u8], piece: usize) -> String {
    let mut writer = stream.try_clone().unwrap();
    let bytes = bytes.to_vec();
    let write = std::thread::spawn(move || {
        for chunk in bytes.chunks(piece) {
            if writer.write_all(chunk).is_err() {
                return;
            }
        }
    });
    let got = read_until_closed(stream);
    write.join().unwrap();
    got
}

/// A request that has not all arrived in the proxy's limit (64 KB here, 1 GiB
/// by default) is answered with an error, after the replies before it, and
/// the connection closed: a valid MGET and an unknown command alike. A
/// request of the limit's length is answered, and so are requests pipelined
/// one after another that are longer than the limit together.
#[test]
fn a_request_longer_than_the_limit_closes_the_connection() {
    const LIMIT: usize = 64 * 1024;
    let tuning = Tuning {
        max_request: LIMIT,
        ..Tuning::default()
    };
    let mut setup = Setup::tuned(false, 1, 30_000, tuning);
    for name in [b"MGET".as_slice(), b"NOSUCH"] {
        let mut stream = setup.connect();
        let mut bytes = request(&[b"PING"]);
        bytes.extend(format!("*100000\r\n${}\r\n", name.len()).as_bytes());
        bytes.extend(name);
        bytes.extend(b"\r\n");
        // A little more than the limit, so that the proxy has read all of it
        // when it closes: unread bytes would reset the connection.
        while bytes.len() < LIMIT + 1000 {
            bytes.extend(b"$1\r\nk\r\n");
        }
        assert_eq!(
            write_until_closed(&mut stream, &bytes, 1400),
            "+PONG\r\n-ERR request too large\r\n",
            "{}",
            String::from_utf8_lossy(name)
        );
    }
    assert!(got(&setup, 0, b"MGET").is_empty());

    // A SET one byte longer than the limit, whole when it is refused.
    let head = request(&[b"SET", b"key", b""]).len();
    let mut value = vec![b'v'; LIMIT - head - (LIMIT - head).to_string().len() + 2];
    let set = request(&[b"SET", b"key", &value]);
    assert_eq!(set.len(), LIMIT + 1);
    let mut stream = setup.connect();
    assert_eq!(
        write_until_closed(&mut stream, &set, set.len()),
        "-ERR request too large\r\n"
    );
    assert!(got(&setup, 0, b"SET").is_empty());

    // A SET of exactly the limit, then many SETs pipelined.
    value.pop();
    let set = request(&[b"SET", b"key", &value]);
    assert_eq!(set.len(), LIMIT);
    let mut bytes = set.clone();
    let small = request(&[b"SET", b"other", &[b'w'; 30_000]]);
    for _ in 0..10 {
        bytes.extend(&small);
    }
    let replies = pipeline_bytes(&mut setup.stream, bytes, 11);
    assert!(replies.iter().all(|r| r == "+OK\r\n"), "{replies:?}");
    assert_eq!(setup.send(&[b"PING"]), "+PONG\r\n");
}

/// Write `bytes`, then read until the proxy closes the connection: what was
/// read, or `None` if the connection was still open `wait` after the last
/// byte arrived. A reset counts as a close.
fn closed_within(stream: &mut TcpStream, bytes: &[u8], wait: Duration) -> Option<Vec<u8>> {
    stream.set_read_timeout(Some(wait)).unwrap();
    let mut writer = stream.try_clone().unwrap();
    let bytes = bytes.to_vec();
    let write = std::thread::spawn(move || {
        let _ = writer.write_all(&bytes);
    });
    let mut got = Vec::new();
    let mut chunk = [0u8; 65536];
    let closed = loop {
        match stream.read(&mut chunk) {
            Ok(0) => break true,
            Ok(n) => got.extend_from_slice(&chunk[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => break true,
            Err(_) => break false,
        }
    };
    write.join().unwrap();
    closed.then_some(got)
}

/// When the proxy closes a client connection after requests longer than its
/// ring of receive buffers (256 KB here), the client sees the close: after a
/// malformed request and after `QUIT`.
///
/// ringline 0.6.12 reads such a request with one-shot "fallback" receives once
/// the ring is empty, and at the close it cancels its multishot receive but not
/// a fallback receive in flight: that receive holds the socket open, so no FIN
/// was sent until the client sent something more (CRUCIBLE-184). The proxy now
/// shuts the connection's write side down before it closes.
#[test]
fn the_close_after_a_request_longer_than_the_receive_ring_is_seen() {
    let setup = Setup::tuned(false, 1, 30_000, Tuning::default());
    let arg = b"$1\r\nk\r\n";

    // Longer than the ring, broken at the end.
    let mut malformed = b"*40005\r\n$4\r\nMGET\r\n".to_vec();
    for _ in 0..40_000 {
        malformed.extend(arg);
    }
    malformed.extend(b":1\r\n");
    // Requests of 200 KB, 2 MB of them, then QUIT.
    let mut quit = Vec::new();
    while quit.len() < 2 << 20 {
        quit.extend(request(&[b"NOSUCH", &[b'x'; 200_000]]));
    }
    quit.extend(request(&[b"QUIT"]));

    for (what, bytes, tail) in [
        ("malformed", &malformed, "-ERR protocol error\r\n"),
        ("QUIT", &quit, "+OK\r\n"),
    ] {
        for i in 0..8 {
            let mut stream = setup.connect();
            let got = closed_within(&mut stream, bytes, Duration::from_secs(3))
                .unwrap_or_else(|| panic!("{what} #{i}: the connection was left open"));
            let got = String::from_utf8_lossy(&got);
            assert!(got.ends_with(tail), "{what} #{i}: {got:?}");
        }
    }
}

/// A request whose framing is broken is refused when the broken line is read,
/// although the line has not ended: the parser would wait for its end.
#[test]
fn a_broken_length_line_closes_the_connection_before_it_ends() {
    let setup = Setup::new(false, 1);
    let mut stream = setup.connect();
    stream.write_all(b"*3\r\n$4\r\nMGET\r\n$1").unwrap();
    std::thread::sleep(Duration::from_millis(20));
    stream.write_all(b"x").unwrap();
    assert_eq!(read_until_closed(&mut stream), "-ERR protocol error\r\n");
}

/// Idle clients that each read long replies do not keep the memory of them
/// in the proxy.
#[test]
fn idle_clients_do_not_keep_the_memory_of_long_replies() {
    const CLIENTS: usize = 300;
    let mut setup = Setup::new(true, 1);
    let value = "v".repeat(50_000);
    assert_eq!(setup.send(&[b"SET", b"key", value.as_bytes()]), "+OK\r\n");
    let reply = format!("$50000\r\n{value}\r\n");
    get_until_kept(&mut setup, "key", &reply);
    let mut clients: Vec<TcpStream> = (0..CLIENTS).map(|_| setup.connect()).collect();
    for client in &mut clients {
        assert_eq!(send(client, &[b"PING"]), "+PONG\r\n");
    }
    // One client at a time, so that the memory one gives back serves the
    // next. Two replies are sent as one piece: 30 MB if all were kept.
    let gets = request(&[b"GET", b"key"]).repeat(2);
    let before = resident_bytes();
    for client in &mut clients {
        client.write_all(&gets).unwrap();
        assert!(read_replies(client, 2).iter().all(|r| *r == reply));
    }
    let grown = resident_bytes().saturating_sub(before);
    eprintln!("grew by {grown} bytes");
    assert!(grown < 10 << 20, "grew by {grown} bytes");
}

// ── When the replies to a client are sent ─────────────────────────────

/// The bytes of this process in memory, the proxy's among them.
fn resident_bytes() -> usize {
    let statm = std::fs::read_to_string("/proc/self/statm").unwrap();
    let pages: usize = statm.split_whitespace().nth(1).unwrap().parse().unwrap();
    pages * 4096
}

/// A client that sends 20000 GETs of a 16 KB value the local cache answers,
/// 320 MB of replies, and does not read them, does not make the proxy keep
/// those replies: once a piece of replies waits to be sent, the proxy sends
/// it before it runs the next request, and so stops while the client does not
/// read.
#[test]
fn the_replies_to_a_client_that_does_not_read_are_not_kept() {
    let mut setup = Setup::new(true, 1);
    let value = vec![b'v'; 16_000];
    assert_eq!(setup.send(&[b"SET", b"key", &value]), "+OK\r\n");
    let reply = format!("$16000\r\n{}\r\n", "v".repeat(16_000));
    get_until_kept(&mut setup, "key", &reply);

    let before = resident_bytes();
    let mut stalled = setup.connect();
    stalled
        .write_all(&request(&[b"GET", b"key"]).repeat(20_000))
        .unwrap();
    std::thread::sleep(Duration::from_secs(2));
    let grown = resident_bytes().saturating_sub(before);
    assert!(grown < 100 << 20, "grew by {grown} bytes");
    // The proxy still answers.
    assert_eq!(setup.send(&[b"PING"]), "+PONG\r\n");
}

/// The replies before a request that waits for a backend are sent before it
/// waits: a GET the local cache answers, then a SET whose reply the node
/// holds, get the GET's value first.
#[test]
fn the_replies_before_a_wait_for_a_backend_are_sent_first() {
    let mut setup = Setup::new(true, 1);
    assert_eq!(setup.send(&[b"SET", b"key", b"value"]), "+OK\r\n");
    get_until_kept(&mut setup, "key", "$5\r\nvalue\r\n");
    setup.hold_next(b"SET", 1);
    let mut bytes = request(&[b"GET", b"key"]);
    bytes.extend(request(&[b"SET", b"other", b"x"]));
    setup.stream.write_all(&bytes).unwrap();
    setup.wait_for_arrival(1);
    assert_eq!(read_reply(&mut setup.stream), "$5\r\nvalue\r\n");
    setup.release(1);
    assert_eq!(read_reply(&mut setup.stream), "+OK\r\n");
}

/// Keep `stream`'s receive buffer small (64 KB, which the kernel doubles),
/// rather than let the kernel grow it.
fn small_receive_buffer(stream: &TcpStream) {
    use std::os::fd::AsRawFd;
    let size: libc::c_int = 64 * 1024;
    // SAFETY: `size` outlives the call, and its length is the one passed.
    let rc = unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_RCVBUF,
            (&size as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    assert_eq!(rc, 0, "{}", std::io::Error::last_os_error());
}

/// A proxy whose send pool has room for one piece of replies (64 KB), and
/// a client that has filled it with replies it does not read. The value of
/// `key`, 16 KB, is in the local cache.
fn fill_the_send_pool() -> (Setup, TcpStream) {
    let tuning = Tuning {
        // One slot: ringline sends each slot of a piece on its own, so with
        // four 16 KB slots a stalled piece can hold fewer than all four.
        send_pool: Some((1, 64 * 1024)),
        ..Tuning::default()
    };
    let mut setup = Setup::tuned(true, 1, 30_000, tuning);
    let value = vec![b'v'; 16_000];
    assert_eq!(setup.send(&[b"SET", b"key", &value]), "+OK\r\n");
    let reply = format!("$16000\r\n{}\r\n", "v".repeat(16_000));
    get_until_kept(&mut setup, "key", &reply);
    // 32 MB of replies, more than the sockets hold: loopback can buffer
    // tens of MB for a connection whose receive buffer the kernel sizes, so
    // this client's is set small.
    let mut stalled = setup.connect();
    small_receive_buffer(&stalled);
    stalled
        .write_all(&request(&[b"GET", b"key"]).repeat(2000))
        .unwrap();
    // The pool is full once a PING is not answered at once. On a loaded
    // machine the proxy can take a while to get there.
    let start = Instant::now();
    loop {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "the send pool did not fill"
        );
        let mut probe = setup.connect();
        probe
            .set_read_timeout(Some(Duration::from_millis(300)))
            .unwrap();
        write_command(&mut probe, &[b"PING"]);
        let mut buf = [0u8; 16];
        match probe.read(&mut buf) {
            Ok(n) if n > 0 => continue,
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                break;
            }
            other => panic!("probe: {other:?}"),
        }
    }
    (setup, stalled)
}

/// A reply that waits for room in the send pool is sent when the pool has
/// room within 5 s.
#[test]
fn a_reply_waits_for_room_in_the_send_pool() {
    let (setup, mut stalled) = fill_the_send_pool();
    let mut other = setup.connect();
    let start = Instant::now();
    write_command(&mut other, &[b"PING"]);
    let reader = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(1));
        let mut buf = vec![0u8; 1 << 16];
        let mut got = 0;
        while got < 2000 * 16_010 {
            let n = stalled.read(&mut buf).unwrap();
            assert!(n > 0, "closed after {got} bytes");
            got += n;
        }
    });
    assert_eq!(read_reply(&mut other), "+PONG\r\n");
    assert!(
        start.elapsed() > Duration::from_millis(500),
        "answered before the pool had room: {:?}",
        start.elapsed()
    );
    reader.join().unwrap();
    assert_eq!(send(&mut other, &[b"PING"]), "+PONG\r\n");
}

/// A reply that waits for room in the send pool for 5 s is not sent: its
/// client is disconnected.
#[test]
fn a_reply_that_waits_too_long_for_the_send_pool_disconnects() {
    let (setup, _stalled) = fill_the_send_pool();
    let mut other = setup.connect();
    let start = Instant::now();
    write_command(&mut other, &[b"PING"]);
    assert_eq!(read_until_closed(&mut other), "");
    let waited = start.elapsed();
    assert!(
        waited > Duration::from_millis(4500) && waited < Duration::from_secs(9),
        "disconnected after {waited:?}"
    );
}

/// How a read to the end of the stream ended: what arrived, and whether the
/// end was a reset.
fn read_to_end_or_reset(stream: &mut TcpStream) -> (Vec<u8>, bool) {
    let mut got = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        match stream.read(&mut buf) {
            Ok(0) => return (got, false),
            Ok(n) => got.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => return (got, true),
            Err(e) => panic!("read failed after {got:?}: {e}"),
        }
    }
}

/// CRUCIBLE-209 probe: rates of resets and lost replies when the client's
/// second write races the proxy's close. `PROBE_RUNS` runs per delay.
#[test]
#[ignore]
fn probe_close_with_unread_input() {
    let runs: usize = std::env::var("PROBE_RUNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200);
    let setup = Setup::new(false, 1);
    for delay_us in [None, Some(0u64), Some(200), Some(2_000), Some(20_000)] {
        let (mut resets, mut lost) = (0, 0);
        for _ in 0..runs {
            let mut stream = setup.connect();
            let mut bytes = b"*1\r\n:1\r\n".to_vec();
            if delay_us.is_none() {
                bytes.extend(request(&[b"PING"]));
            }
            stream.write_all(&bytes).unwrap();
            if let Some(us) = delay_us {
                std::thread::sleep(Duration::from_micros(us));
                // The proxy may have closed already: a failed write is fine.
                let _ = stream.write_all(&request(&[b"PING"]));
            }
            let (got, reset) = read_to_end_or_reset(&mut stream);
            resets += reset as usize;
            if got != b"-ERR protocol error\r\n" {
                lost += 1;
                eprintln!("got {:?} reset {reset}", String::from_utf8_lossy(&got));
            }
        }
        eprintln!("PROBE proxy delay_us={delay_us:?} runs={runs} resets={resets} lost={lost}");
    }
}

/// A value whose GET reply is longer than the proxy's socket holds.
const BIG_VALUE_LEN: usize = 4 << 20;

/// Send a GET of `big` and QUIT, then read slowly, and send more once `after`
/// bytes have been read, when the proxy may have closed with much of the reply
/// still in its socket. Returns the bytes read and whether the end was a
/// reset.
fn write_late_after_quit(setup: &Setup, after: usize) -> (usize, bool) {
    let mut stream = setup.connect();
    let mut bytes = request(&[b"GET", b"big"]);
    bytes.extend(request(&[b"QUIT"]));
    stream.write_all(&bytes).unwrap();
    std::thread::sleep(Duration::from_millis(20));
    let mut got = 0;
    let mut written = false;
    let mut buf = vec![0u8; 16 << 10];
    loop {
        if !written && got >= after {
            // The proxy may have closed already: a failed write is fine.
            let _ = stream.write_all(&request(&[b"PING"]));
            written = true;
        }
        match stream.read(&mut buf) {
            Ok(0) => return (got, false),
            Ok(n) => got += n,
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => return (got, true),
            Err(e) => panic!("read failed after {got} bytes: {e}"),
        }
        if got < 2 << 20 {
            std::thread::sleep(Duration::from_micros(200));
        }
    }
}

/// The GET and QUIT replies of [`write_late_after_quit`].
fn late_write_expected(setup: &mut Setup) -> usize {
    let value = vec![b'v'; BIG_VALUE_LEN];
    assert_eq!(setup.send(&[b"SET", b"big", &value]), "+OK\r\n");
    bulk(&value).len() + b"+OK\r\n".len()
}

/// A reply still in the proxy's socket when it closes after QUIT reaches a
/// client that sends more once the proxy has closed: the proxy reads what the
/// client sends until it closes its side (CRUCIBLE-209). Before, the kernel
/// answered the late input with a reset, which discarded the rest of the
/// reply, in every run.
#[test]
fn a_reply_reaches_a_client_that_writes_after_the_close() {
    let mut setup = Setup::new(false, 1);
    let expected = late_write_expected(&mut setup);
    for run in 0..3 {
        let (got, reset) = write_late_after_quit(&setup, 3 << 20);
        assert_eq!((got, reset), (expected, false), "run {run}");
    }
}

/// A client that reads its replies to the end of the stream and never closes
/// holds the connection for [`proxy::async_worker::LINGER`], and no longer.
#[test]
fn a_client_that_never_closes_is_disconnected_after_the_linger() {
    let linger = proxy::async_worker::LINGER;
    let setup = Setup::new(false, 1);
    let mut stream = setup.connect();
    stream.write_all(b"*1\r\n:1\r\n").unwrap();
    assert_eq!(read_until_closed(&mut stream), "-ERR protocol error\r\n");
    let start = Instant::now();
    // What the client sends is read while the connection lingers, and once it
    // is closed the kernel answers it with a reset, which fails a later write.
    let closed_after = loop {
        if stream.write_all(&request(&[b"PING"])).is_err() {
            break start.elapsed();
        }
        assert!(
            start.elapsed() < linger + Duration::from_secs(10),
            "the connection is still open after {:?}",
            start.elapsed()
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    assert!(
        closed_after >= linger - Duration::from_millis(500),
        "closed after {closed_after:?}, before the linger of {linger:?}"
    );
}

/// CRUCIBLE-209 probe: how often the reply is lost, and the stream ends in a
/// reset, when the client writes after reading `after` bytes. `PROBE_RUNS`
/// runs per case.
#[test]
#[ignore]
fn probe_close_with_a_long_reply_unsent() {
    let runs: usize = std::env::var("PROBE_RUNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(50);
    let mut setup = Setup::new(false, 1);
    let expected = late_write_expected(&mut setup);
    for after in [0usize, 64 << 10, 1 << 20, 3 << 20] {
        let (mut resets, mut lost) = (0, 0);
        for _ in 0..runs {
            let (got, reset) = write_late_after_quit(&setup, after);
            resets += reset as usize;
            if got != expected {
                lost += 1;
                eprintln!("got {got} of {expected}, reset {reset}");
            }
        }
        eprintln!("PROBE proxy long reply after={after} runs={runs} resets={resets} lost={lost}");
    }
}
