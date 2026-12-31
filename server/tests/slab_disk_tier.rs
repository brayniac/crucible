//! The slab backend's disk tier under the running server.

mod common;

use common::TestServer;
use std::time::Duration;

/// The slab backend maps a 64-byte header plus its segments, so a file any
/// shorter raises SIGBUS on a write to the end of the last segment.
#[test]
fn the_server_leaves_the_slab_disk_file_at_its_mapped_length() {
    let path = std::env::temp_dir().join(format!("crucible-slab-len-{}.dat", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let disk_path = path.clone();
    let server = TestServer::start(common::resp_ping, move |port, shutdown| {
        let config = common::config(&format!(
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
            disk_path.display()
        ))?;
        let disk = config.cache.disk.as_ref().ok_or("no [cache.disk]")?;
        let cache = slab_cache::SlabCache::builder()
            .heap_size(config.cache.heap_size)
            .slab_size(config.cache.segment_size)
            .hashtable_power(config.cache.hashtable_power)
            .disk_tier(slab_cache::DiskTierConfig::new(&disk.path, disk.size))
            .build()
            .map_err(|e| format!("cache: {e:?}"))?;
        common::run(&config, cache, shutdown, Duration::from_secs(30))
    });
    let len = std::fs::metadata(&path).unwrap().len();
    server.signal_shutdown();
    let result = server.join().expect("server thread panicked");
    let _ = std::fs::remove_file(&path);
    result.expect("server");
    assert_eq!(len, 64 + 8 * 1024 * 1024);
}
