//! The slab backend's disk tier under the running server.

use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

/// The slab backend maps a 64-byte header plus its segments, so a file any
/// shorter raises SIGBUS on a write to the end of the last segment.
#[test]
fn the_server_leaves_the_slab_disk_file_at_its_mapped_length() {
    let path = std::env::temp_dir().join(format!("crucible-slab-len-{}.dat", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let config: server::Config = toml::from_str(&format!(
        r#"
        [workers]
        threads = 1
        [cache]
        backend = "slab"
        policy = "lra"
        heap_size = "4MB"
        segment_size = "1MB"
        hashtable_power = 14
        [cache.disk]
        enabled = true
        path = "{}"
        size = "8MB"
        [[listener]]
        protocol = "resp"
        address = "127.0.0.1:{port}"
        [metrics]
        address = "127.0.0.1:0"
        "#,
        path.display()
    ))
    .unwrap();
    let disk = config.cache.disk.as_ref().unwrap();
    let cache = slab_cache::SlabCache::builder()
        .heap_size(config.cache.heap_size)
        .slab_size(config.cache.segment_size)
        .hashtable_power(config.cache.hashtable_power)
        .disk_tier(slab_cache::DiskTierConfig::new(&disk.path, disk.size))
        .build()
        .unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let flag = shutdown.clone();
    let handle = thread::spawn(move || {
        server::async_native::run(&config, cache, flag, Duration::from_secs(30)).unwrap();
    });
    let started = (0..200).any(|_| {
        thread::sleep(Duration::from_millis(50));
        TcpStream::connect(("127.0.0.1", port)).is_ok()
    });
    let len = std::fs::metadata(&path).unwrap().len();
    shutdown.store(true, Ordering::SeqCst);
    handle.join().unwrap();
    let _ = std::fs::remove_file(&path);
    assert!(started, "server did not start");
    assert_eq!(len, 64 + 8 * 1024 * 1024);
}
