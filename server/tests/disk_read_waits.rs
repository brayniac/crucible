//! Disk reads that find every read buffer of their worker in use.
//!
//! A worker has a fixed pool of disk read buffers (64). A GET that needs a
//! disk read while all are in use waits in turn for one, up to a bound on
//! the time and on the number that wait; one that finds the list full is a
//! miss at once, counted in `disk_read_errors`. A read of a key, for a
//! command such as SET or DEL, waits in a list of its own that no count
//! bounds.

mod common;

use common::TestServer;
use serial_test::serial;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use server::metrics::{DISK_READ_ERRORS, DISK_READ_HITS, DISK_READ_WAITS};

/// Clients that GET keys on disk at once: well over a worker's 64 buffers.
const CLIENTS: usize = 200;
/// GETs each client sends at once, pipelined.
const GETS_PER_CLIENT: usize = 4;

const VALUE_SIZE: usize = 2 * 1024;
const NUM_KEYS: usize = 3000;

struct TempDiskFile(std::path::PathBuf);

impl TempDiskFile {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "crucible-test-disk-read-waits-{}.dat",
            std::process::id()
        ));
        let file = std::fs::File::create(&path).expect("create the disk file");
        file.set_len(8 * 1024 * 1024).unwrap();
        TempDiskFile(path)
    }
}

impl Drop for TempDiskFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// An in-process server, one worker, a 4MB RAM tier over an 8MB Direct I/O
/// disk tier, waited for until it answers.
fn start_server(disk_path: &std::path::Path) -> TestServer {
    let disk_path = disk_path.to_path_buf();
    TestServer::start(common::resp_ping, move |port, shutdown| {
        let config_str = format!(
            r#"
        [workers]
        threads = 1

        [cache]
        backend = "segment"
        heap_size = "4MB"
        segment_size = "1MB"
        max_value_size = "64KB"
        hashtable_power = 14

        [cache.disk]
        enabled = true
        io_backend = "directio"
        path = "{}"
        size = "8MB"
        promotion_threshold = 200

        [[listener]]
        protocol = "resp"
        address = "127.0.0.1:{port}"

        [metrics]
        address = "127.0.0.1:0"
        "#,
            disk_path.display(),
        );
        let config = common::config(&config_str)?;
        let segment_count =
            config.cache.disk.as_ref().ok_or("no [cache.disk]")?.size / config.cache.segment_size;
        let cache = segcache::SegCache::builder()
            .heap_size(config.cache.heap_size)
            .segment_size(config.cache.segment_size)
            .hashtable_power(config.cache.hashtable_power)
            .io_uring_disk_tier(segcache::IoUringDiskTierConfig {
                segment_count,
                block_size: 4096,
                promotion_threshold: 200,
                ..Default::default()
            })
            .build()
            .map_err(|e| format!("cache: {e:?}"))?;
        common::run(&config, cache, shutdown, Duration::from_secs(5))
    })
}

fn connect(addr: SocketAddr) -> TcpStream {
    let start = Instant::now();
    loop {
        match TcpStream::connect(addr) {
            Ok(s) => {
                s.set_nodelay(true).unwrap();
                s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
                return s;
            }
            Err(e) => {
                assert!(
                    start.elapsed() < Duration::from_secs(30),
                    "cannot connect: {e}"
                );
                thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

fn key(i: usize) -> String {
    format!("dr:{i}")
}

fn value(i: usize) -> Vec<u8> {
    let seed = format!("val_{i}_").into_bytes();
    seed.iter().copied().cycle().take(VALUE_SIZE).collect()
}

fn get_cmd(key: &str) -> Vec<u8> {
    format!("*2\r\n$3\r\nGET\r\n${}\r\n{key}\r\n", key.len()).into_bytes()
}

/// Read one RESP bulk reply: `Some(value)`, or `None` for a miss.
fn read_bulk(s: &mut TcpStream) -> Option<Vec<u8>> {
    let mut header = Vec::new();
    let mut b = [0u8; 1];
    while !header.ends_with(b"\r\n") {
        s.read_exact(&mut b).expect("read a reply");
        header.push(b[0]);
    }
    let header = std::str::from_utf8(&header).unwrap();
    let len: i64 = header
        .strip_prefix('$')
        .unwrap_or_else(|| panic!("not a bulk reply: {header:?}"))
        .trim_end()
        .parse()
        .unwrap();
    if len < 0 {
        return None;
    }
    let mut body = vec![0u8; len as usize + 2];
    s.read_exact(&mut body).expect("read a value");
    body.truncate(len as usize);
    Some(body)
}

fn set(s: &mut TcpStream, i: usize) {
    let k = key(i);
    let v = value(i);
    let mut cmd =
        format!("*3\r\n$3\r\nSET\r\n${}\r\n{k}\r\n${}\r\n", k.len(), v.len()).into_bytes();
    cmd.extend_from_slice(&v);
    cmd.extend_from_slice(b"\r\n");
    s.write_all(&cmd).unwrap();
    let mut reply = [0u8; 5];
    s.read_exact(&mut reply).unwrap();
    assert_eq!(&reply, b"+OK\r\n", "SET {k}");
}

/// Fill the server and return keys that are served from disk.
fn keys_on_disk(s: &mut TcpStream) -> Vec<usize> {
    // 6MB of values through a 4MB RAM tier: the first ones are demoted.
    for i in 0..NUM_KEYS {
        set(s, i);
    }
    // A key demoted but not yet flushed is read from its write buffer, so
    // wait until some are on disk.
    let start = Instant::now();
    loop {
        let on_disk: Vec<usize> = (0..NUM_KEYS)
            .filter(|&i| {
                let before = DISK_READ_HITS.value();
                s.write_all(&get_cmd(&key(i))).unwrap();
                read_bulk(s).is_some() && DISK_READ_HITS.value() > before
            })
            .collect();
        if on_disk.len() >= 100 {
            return on_disk;
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "only {} keys were served from disk",
            on_disk.len()
        );
        thread::sleep(Duration::from_millis(100));
    }
}

/// `CLIENTS` clients each send `GETS_PER_CLIENT` GETs of keys on disk at
/// once. Returns how many hit, and the longest a client waited for its
/// replies.
fn get_at_once(addr: SocketAddr, on_disk: &[usize]) -> (usize, Duration) {
    let barrier = Arc::new(Barrier::new(CLIENTS));
    let handles: Vec<_> = (0..CLIENTS)
        .map(|c| {
            let barrier = Arc::clone(&barrier);
            let keys: Vec<usize> = (0..GETS_PER_CLIENT)
                .map(|n| on_disk[(c * GETS_PER_CLIENT + n) % on_disk.len()])
                .collect();
            thread::spawn(move || {
                let mut s = connect(addr);
                let cmds: Vec<u8> = keys.iter().flat_map(|&i| get_cmd(&key(i))).collect();
                barrier.wait();
                let start = Instant::now();
                s.write_all(&cmds).unwrap();
                let mut hits = 0;
                for &i in &keys {
                    if let Some(v) = read_bulk(&mut s) {
                        assert_eq!(v, value(i), "key {i} came back wrong");
                        hits += 1;
                    }
                }
                (hits, start.elapsed())
            })
        })
        .collect();
    handles
        .into_iter()
        .map(|h| h.join().unwrap())
        .fold((0, Duration::ZERO), |(h, t), (hits, took)| {
            (h + hits, t.max(took))
        })
}

/// More clients than a worker has read buffers GET keys on disk at once:
/// each waits its turn for a buffer, and all hit.
#[test]
#[serial]
fn more_disk_reads_at_once_than_read_buffers_all_hit() {
    // A long wait, so that a slow test machine does not end one: the test
    // is of waiting in turn, not of the wait's bound.
    // SAFETY: the tests of this binary are serial, and the server reads it
    // at its start.
    unsafe { std::env::set_var("CRUCIBLE_DISK_READ_WAIT_MS", "30000") };
    let disk_file = TempDiskFile::new();
    let server = start_server(&disk_file.0);
    unsafe { std::env::remove_var("CRUCIBLE_DISK_READ_WAIT_MS") };
    let addr = server.addr();
    let mut s = connect(addr);
    let on_disk = keys_on_disk(&mut s);

    let errors = DISK_READ_ERRORS.value();
    let disk_hits = DISK_READ_HITS.value();
    let waits = DISK_READ_WAITS.value();
    let (hits, longest) = get_at_once(addr, &on_disk);
    eprintln!(
        "{hits} of {} hit, {} from disk, longest {longest:?}",
        CLIENTS * GETS_PER_CLIENT,
        DISK_READ_HITS.value() - disk_hits
    );
    assert_eq!(DISK_READ_ERRORS.value() - errors, 0, "a disk read failed");
    assert!(DISK_READ_WAITS.value() > waits, "no wait was counted");
    assert_eq!(hits, CLIENTS * GETS_PER_CLIENT);
}

/// With one read buffer and one read allowed to wait for it, most of many
/// disk reads at once find the wait list full, and miss at once.
#[test]
#[serial]
fn past_the_bound_a_disk_read_misses_at_once() {
    // A wait longer than the test, so that every miss is one at once, past
    // the bound on the number that wait, not a wait that expired.
    // SAFETY: the tests of this binary are serial, and the server reads
    // these at its start.
    unsafe {
        std::env::set_var("CRUCIBLE_DISK_READ_BUFFERS", "1");
        std::env::set_var("CRUCIBLE_DISK_READ_WAITERS", "1");
        std::env::set_var("CRUCIBLE_DISK_READ_WAIT_MS", "600000");
    }
    let disk_file = TempDiskFile::new();
    let server = start_server(&disk_file.0);
    unsafe {
        std::env::remove_var("CRUCIBLE_DISK_READ_BUFFERS");
        std::env::remove_var("CRUCIBLE_DISK_READ_WAITERS");
        std::env::remove_var("CRUCIBLE_DISK_READ_WAIT_MS");
    }
    let addr = server.addr();
    let mut s = connect(addr);
    let on_disk = keys_on_disk(&mut s);

    let errors = DISK_READ_ERRORS.value();
    let (hits, longest) = get_at_once(addr, &on_disk);
    let errors = DISK_READ_ERRORS.value() - errors;
    eprintln!(
        "{hits} of {} hit, {errors} disk read errors, longest {longest:?}",
        CLIENTS * GETS_PER_CLIENT
    );
    assert!(errors > 0, "no disk read found the wait list full");
    assert_eq!(hits + errors as usize, CLIENTS * GETS_PER_CLIENT);
    // Reads still hit once the load has passed.
    let (hits, _) = {
        let mut n = 0;
        for &i in &on_disk[..10] {
            s.write_all(&get_cmd(&key(i))).unwrap();
            n += usize::from(read_bulk(&mut s).is_some());
        }
        (n, ())
    };
    assert_eq!(hits, 10);
}

/// Read one reply line, `\r\n` included.
fn read_line(s: &mut TcpStream) -> String {
    let mut line = Vec::new();
    let mut b = [0u8; 1];
    while !line.ends_with(b"\r\n") {
        s.read_exact(&mut b).expect("read a reply");
        line.push(b[0]);
    }
    String::from_utf8(line).unwrap()
}

/// While many GETs of keys on disk fill the wait list of GETs, SETs and DELs
/// of other keys on disk, which must read an entry's key before they run,
/// still wait their turn for the one buffer, and all succeed.
#[test]
#[serial]
fn key_reads_wait_past_the_bound_of_gets() {
    // A long wait for key reads, so that a slow test machine does not end
    // one: the test is of the bound on the number of GETs that wait, which
    // must not apply to key reads.
    // SAFETY: the tests of this binary are serial, and the server reads
    // these at its start.
    unsafe {
        std::env::set_var("CRUCIBLE_DISK_READ_BUFFERS", "1");
        std::env::set_var("CRUCIBLE_DISK_READ_WAITERS", "1");
        std::env::set_var("CRUCIBLE_DISK_KEY_READ_WAIT_MS", "600000");
    }
    let disk_file = TempDiskFile::new();
    let server = start_server(&disk_file.0);
    unsafe {
        std::env::remove_var("CRUCIBLE_DISK_READ_BUFFERS");
        std::env::remove_var("CRUCIBLE_DISK_READ_WAITERS");
        std::env::remove_var("CRUCIBLE_DISK_KEY_READ_WAIT_MS");
    }
    let addr = server.addr();
    let mut s = connect(addr);
    let on_disk = keys_on_disk(&mut s);
    let (get_keys, write_keys) = on_disk.split_at(on_disk.len() / 2);
    let write_keys = &write_keys[..write_keys.len().min(WRITES)];
    let get_keys: Arc<Vec<usize>> = Arc::new(get_keys.to_vec());

    const WRITERS: usize = 4;
    const WRITES: usize = 80;
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let errors = DISK_READ_ERRORS.value();
    let key_reads = server::metrics::DISK_KEY_READS.value();
    let getters: Vec<_> = (0..CLIENTS)
        .map(|c| {
            let (stop, get_keys) = (Arc::clone(&stop), Arc::clone(&get_keys));
            thread::spawn(move || {
                let mut s = connect(addr);
                let mut n = c;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let keys: Vec<usize> = (0..GETS_PER_CLIENT)
                        .map(|j| get_keys[(n + j) % get_keys.len()])
                        .collect();
                    n += GETS_PER_CLIENT;
                    let cmds: Vec<u8> = keys.iter().flat_map(|&i| get_cmd(&key(i))).collect();
                    s.write_all(&cmds).unwrap();
                    for &i in &keys {
                        if let Some(v) = read_bulk(&mut s) {
                            assert_eq!(v, value(i), "key {i} came back wrong");
                        }
                    }
                }
            })
        })
        .collect();
    // Let the GETs fill the wait list.
    thread::sleep(Duration::from_millis(200));
    let writers: Vec<_> = write_keys
        .chunks(write_keys.len().div_ceil(WRITERS))
        .map(|keys| {
            let keys = keys.to_vec();
            thread::spawn(move || {
                let mut s = connect(addr);
                let mut failed = Vec::new();
                for (n, &i) in keys.iter().enumerate() {
                    let k = key(i);
                    if n % 2 == 0 {
                        let v = value(i);
                        let mut cmd =
                            format!("*3\r\n$3\r\nSET\r\n${}\r\n{k}\r\n${}\r\n", k.len(), v.len())
                                .into_bytes();
                        cmd.extend_from_slice(&v);
                        cmd.extend_from_slice(b"\r\n");
                        s.write_all(&cmd).unwrap();
                        let reply = read_line(&mut s);
                        if reply != "+OK\r\n" {
                            failed.push(format!("SET {k}: {reply:?}"));
                        }
                    } else {
                        s.write_all(
                            format!("*2\r\n$3\r\nDEL\r\n${}\r\n{k}\r\n", k.len()).as_bytes(),
                        )
                        .unwrap();
                        let reply = read_line(&mut s);
                        if reply != ":1\r\n" {
                            failed.push(format!("DEL {k}: {reply:?}"));
                        }
                    }
                }
                failed
            })
        })
        .collect();
    let failed: Vec<String> = writers
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect();
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    for h in getters {
        h.join().unwrap();
    }
    let key_reads = server::metrics::DISK_KEY_READS.value() - key_reads;
    eprintln!(
        "{} writes, {key_reads} key reads, {} disk read errors, {} failed",
        write_keys.len(),
        DISK_READ_ERRORS.value() - errors,
        failed.len()
    );
    assert!(
        DISK_READ_ERRORS.value() > errors,
        "no GET found the wait list full: the test did not load the buffer"
    );
    assert!(key_reads > 0, "no command read a key from disk");
    assert!(
        failed.is_empty(),
        "{} of {} writes failed, first {:?}",
        failed.len(),
        write_keys.len(),
        &failed[..failed.len().min(3)]
    );
}
