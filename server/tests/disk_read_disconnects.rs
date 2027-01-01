//! Clients that disconnect while their GET waits for a disk read.
//!
//! A worker has a fixed pool of disk read buffers (64). ringline drops the
//! task of a connection whose client leaves while the task waits for a disk
//! read, in the middle of the read, and the read's buffer must not be reused
//! until the kernel has completed the read. It must still come back to the
//! pool then: if it did not, a worker would lose a buffer at each such
//! disconnect, and once all were gone answer every disk read as a miss.
//!
//! The test counts the reads abandoned this way from the server's counters:
//! a read counted in `disk_reads` whose GET was never answered, as a hit or a
//! miss, was abandoned by its dropped task. Values fit in one block, so each
//! GET reads once. A GET that finds all buffers in use waits in turn for
//! one, and a client that leaves then drops its place in the wait. Past the
//! wait's bounds the GET is a miss counted in `disk_read_errors` and submits
//! no read, so it is not in `disk_reads`. That may happen here for a moment,
//! but must pass.

mod common;

use common::TestServer;
use serial_test::serial;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use server::metrics::{DISK_READ_ERRORS, DISK_READ_HITS, DISK_READ_MISSES, DISK_READS};

/// A worker's disk read buffers (`read_buffer_count` in
/// `server/src/async_native/mod.rs`).
const READ_BUFFERS: u64 = 64;
/// Abandoned reads to stage before checking that disk reads still hit.
const ABANDONED_TARGET: u64 = 3 * READ_BUFFERS;
/// Clients that disconnect, per round.
const CLIENTS_PER_ROUND: usize = 50;
/// GETs each disconnecting client sends before it resets the connection.
const GETS_PER_CLIENT: usize = 16;
/// Rounds before the test gives up staging the abandoned reads.
const MAX_ROUNDS: usize = 400;
/// How long disk reads may go on missing before the buffers count as lost.
/// Only a failing test waits this long.
const RECOVERY: Duration = Duration::from_secs(60);

const VALUE_SIZE: usize = 2 * 1024;
const NUM_KEYS: usize = 3000;

struct TempDiskFile(std::path::PathBuf);

impl TempDiskFile {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "crucible-test-disk-read-disconnects-{}.dat",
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
        promotion_threshold = 2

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
                promotion_threshold: 2,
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

/// Disk reads submitted and not answered: the reads of tasks dropped
/// mid-read.
fn abandoned() -> u64 {
    let answered = DISK_READ_HITS.value() + DISK_READ_MISSES.value();
    DISK_READS.value().saturating_sub(answered)
}

/// Send `GETS_PER_CLIENT` GETs of keys on disk, then reset the connection
/// (`SO_LINGER` 0), so the server sees it go while a GET waits for its read.
fn get_and_reset(addr: SocketAddr, on_disk: &[usize], first: usize) {
    let mut s = connect(addr);
    let mut cmds = Vec::new();
    for n in 0..GETS_PER_CLIENT {
        cmds.extend(get_cmd(&key(on_disk[(first + n) % on_disk.len()])));
    }
    s.write_all(&cmds).unwrap();
    let linger = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };
    // SAFETY: a valid socket and a `linger` of the size given.
    let rc = unsafe {
        libc::setsockopt(
            s.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            (&linger as *const libc::linger).cast(),
            std::mem::size_of::<libc::linger>() as libc::socklen_t,
        )
    };
    assert_eq!(rc, 0, "SO_LINGER");
    drop(s);
}

/// GET each of `keys`, returning how many came back with their value and
/// how many of those were read from disk.
fn probe(s: &mut TcpStream, keys: &[usize]) -> (usize, u64) {
    let disk_hits = DISK_READ_HITS.value();
    let mut hits = 0;
    for &i in keys {
        s.write_all(&get_cmd(&key(i))).unwrap();
        if let Some(v) = read_bulk(s) {
            assert_eq!(v, value(i), "key {i} came back wrong");
            hits += 1;
        }
    }
    (hits, DISK_READ_HITS.value() - disk_hits)
}

/// Whether a GET of key `i` hits before `deadline`, trying again at a miss.
fn hits_by(s: &mut TcpStream, i: usize, deadline: Instant) -> bool {
    loop {
        s.write_all(&get_cmd(&key(i))).unwrap();
        if let Some(v) = read_bulk(s) {
            assert_eq!(v, value(i), "key {i} came back wrong");
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        thread::sleep(Duration::from_millis(5));
    }
}

/// More clients than a worker has disk read buffers disconnect while their
/// GET waits for a disk read. Disk reads go on hitting afterwards.
#[test]
#[serial]
fn disk_reads_hit_after_more_disconnects_mid_read_than_read_buffers() {
    let disk_file = TempDiskFile::new();
    let server = start_server(&disk_file.0);
    let addr = server.addr();

    // 6MB of values through a 4MB RAM tier: the first ones are demoted.
    let mut s = connect(addr);
    for i in 0..NUM_KEYS {
        set(&mut s, i);
    }
    // The keys served from disk. A key demoted but not yet flushed is read
    // from its write buffer, so wait until some are on disk.
    let start = Instant::now();
    let on_disk: Vec<usize> = loop {
        let on_disk: Vec<usize> = (0..NUM_KEYS)
            .filter(|&i| {
                let before = DISK_READ_HITS.value();
                s.write_all(&get_cmd(&key(i))).unwrap();
                read_bulk(&mut s).is_some() && DISK_READ_HITS.value() > before
            })
            .collect();
        if on_disk.len() >= 100 {
            break on_disk;
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "only {} keys were served from disk",
            on_disk.len()
        );
        thread::sleep(Duration::from_millis(100));
    };
    let (hits, disk_hits) = probe(&mut s, &on_disk);
    eprintln!(
        "{} keys on disk; before the disconnects {hits} hit, {disk_hits} from disk",
        on_disk.len()
    );
    assert_eq!(hits, on_disk.len());
    assert_eq!(disk_hits, on_disk.len() as u64);

    // Disconnect mid-read until well over a pool's worth of reads have been
    // abandoned.
    let abandoned_before = abandoned();
    // Meanwhile a client reads keys on disk and checks the values it gets.
    let stop = Arc::new(AtomicBool::new(false));
    let checker = {
        let stop = Arc::clone(&stop);
        let on_disk = on_disk.clone();
        thread::spawn(move || {
            let mut s = connect(addr);
            let (mut checked, mut n) = (0usize, 0usize);
            while !stop.load(Ordering::Relaxed) {
                let i = on_disk[n % on_disk.len()];
                n += 1;
                s.write_all(&get_cmd(&key(i))).unwrap();
                if let Some(v) = read_bulk(&mut s) {
                    assert_eq!(v, value(i), "key {i} came back wrong");
                    checked += 1;
                }
            }
            checked
        })
    };
    let mut rounds = 0;
    while abandoned() - abandoned_before < ABANDONED_TARGET {
        let errors_before = DISK_READ_ERRORS.value();
        assert!(
            rounds < MAX_ROUNDS,
            "only {} reads abandoned in {MAX_ROUNDS} rounds",
            abandoned() - abandoned_before
        );
        let handles: Vec<_> = (0..CLIENTS_PER_ROUND)
            .map(|c| {
                let on_disk = on_disk.clone();
                let first = (rounds * CLIENTS_PER_ROUND + c) * GETS_PER_CLIENT;
                thread::spawn(move || get_and_reset(addr, &on_disk, first))
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        rounds += 1;
        // Reads that found no buffer: the buffers must come back.
        if DISK_READ_ERRORS.value() > errors_before {
            assert!(
                hits_by(&mut s, on_disk[0], Instant::now() + RECOVERY),
                "disk reads still miss {RECOVERY:?} after {} reads were abandoned",
                abandoned() - abandoned_before
            );
        }
    }
    let abandoned_reads = abandoned() - abandoned_before;
    stop.store(true, Ordering::Relaxed);
    let checked = checker.join().expect("a value came back wrong");
    eprintln!("{checked} values checked during the disconnects");

    let disk_hits_before = DISK_READ_HITS.value();
    for &i in &on_disk {
        assert!(
            hits_by(&mut s, i, Instant::now() + RECOVERY),
            "key {i} on disk missed after {abandoned_reads} reads were abandoned"
        );
    }
    let disk_hits = DISK_READ_HITS.value() - disk_hits_before;
    eprintln!("{rounds} rounds, {abandoned_reads} reads abandoned, then {disk_hits} disk hits");
    assert!(disk_hits >= on_disk.len() as u64);
}
