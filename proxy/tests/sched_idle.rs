//! The proxy runs no thread at `SCHED_IDLE`.
//!
//! ringline's blocking pool runs its threads at `SCHED_IDLE`. On a machine
//! with no idle CPU such a thread can wait many seconds for a CPU to run its
//! exit, and the proxy's process does not end before it has. In a process
//! that runs another proxy afterwards, as these tests do, a pool thread that
//! is exiting can also hold the memory map lock while it waits, and every
//! page fault, mmap and munmap of the process waits with it: replies took
//! 28 s this way. The proxy does not use the pool, so it starts none.
//!
//! One test in its own file: the test process must hold no other runtime.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use common::PortReservation;

/// The scheduling policy of each thread of this process, with its name.
fn thread_policies() -> Vec<(String, u32)> {
    let mut out = Vec::new();
    for entry in std::fs::read_dir("/proc/self/task").unwrap().flatten() {
        let path = entry.path();
        let (Ok(stat), Ok(comm)) = (
            std::fs::read_to_string(path.join("stat")),
            std::fs::read_to_string(path.join("comm")),
        ) else {
            continue; // the thread has exited
        };
        // Fields after the command name, which is in parentheses: the
        // policy is field 41 of the line, field 39 after it.
        let after = stat.rsplit_once(')').unwrap().1;
        let policy: u32 = after.split_whitespace().nth(38).unwrap().parse().unwrap();
        out.push((comm.trim().to_string(), policy));
    }
    out
}

#[test]
fn the_proxy_runs_no_thread_at_sched_idle() {
    let port = PortReservation::new();
    let listen = port.addr();
    // A node that is never reached: no command here goes to a backend.
    let node = PortReservation::new();
    let config: proxy::Config = toml::from_str(&format!(
        r#"
[proxy]
listen = "{listen}"

[backend]
nodes = ["{}"]

[workers]
threads = 2

[cache]
enabled = true
heap_size = 1048576
segment_size = 65536
hashtable_power = 10

[logging]
level = "warn"
"#,
        node.addr()
    ))
    .unwrap();
    // Threads inherit the policy. If the tests themselves run at
    // `SCHED_IDLE`, only the names tell the pool's threads.
    // SAFETY: asks for the calling thread's own policy.
    let inherited = unsafe { libc::sched_getscheduler(0) } == libc::SCHED_IDLE;
    let shutdown = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&shutdown);
    let proxy = std::thread::spawn(move || proxy::run_async(&config, flag).unwrap());
    common::wait_for_proxy(&listen.to_string(), || proxy.is_finished());

    // A thread names itself, and a pool thread sets its policy, when it
    // first runs, which on a loaded machine can be a while after the proxy
    // answers: look for a while.
    let start = Instant::now();
    let mut threads = thread_policies();
    let mut idle = Vec::new();
    while start.elapsed() < Duration::from_secs(2) && idle.is_empty() {
        threads = thread_policies();
        idle = threads
            .iter()
            .filter(|(name, policy)| {
                (!inherited && *policy == libc::SCHED_IDLE as u32)
                    || name.starts_with("ringline-blocki")
            })
            .cloned()
            .collect();
        std::thread::sleep(Duration::from_millis(10));
    }
    shutdown.store(true, Ordering::SeqCst);
    proxy.join().unwrap();

    assert!(
        threads
            .iter()
            .any(|(name, _)| name.starts_with("ringline-worker")),
        "no ringline worker among {threads:?}"
    );
    assert!(
        idle.is_empty(),
        "threads of the blocking pool or at SCHED_IDLE (policy {}): {idle:?}",
        libc::SCHED_IDLE
    );
}
