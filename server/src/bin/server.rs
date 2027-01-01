//! Crucible cache server binary.
//!
//! Uses ringline's AsyncEventHandler (one async task per connection)
//! with io_uring for high-performance cache I/O.

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use clap::Parser;
use server::admin::{self, AdminConfig};
use server::banner::{BannerConfig, print_banner};
use server::config::{CacheBackend, Config, DiskIoBackendConfig, EvictionPolicy};
use server::logging;
use std::path::PathBuf;
use std::time::Duration;

/// The example configuration that the packages install.
const EXAMPLE_CONFIG: &str = include_str!("../../config/example.toml");

#[derive(Parser)]
#[command(name = "crucible-server", version)]
#[command(about = "High-performance cache server")]
struct Args {
    /// Path to configuration file
    config: Option<PathBuf>,

    /// Print an example configuration and exit
    #[arg(long)]
    print_config: bool,
}

fn main() {
    let args = Args::parse();

    if args.print_config {
        print!("{EXAMPLE_CONFIG}");
        return;
    }

    let config = match &args.config {
        Some(path) => match Config::load(path) {
            Ok(c) => c,
            Err(e) => {
                eprintln!("Failed to load config: {}", e);
                std::process::exit(1);
            }
        },
        None => {
            eprintln!(
                "No config file specified. Usage: crucible-server <path> (see --print-config for an example)"
            );
            std::process::exit(1);
        }
    };

    logging::init(&config.logging);

    let shutdown = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));

    if let Err(e) = run(config, shutdown) {
        tracing::error!(error = %e, "Server error");
        std::process::exit(1);
    }
}

fn run(
    config: Config,
    shutdown: std::sync::Arc<std::sync::atomic::AtomicBool>,
) -> Result<(), Box<dyn std::error::Error>> {
    let listeners: Vec<_> = config
        .listener
        .iter()
        .filter_map(|l| Some((l.protocol, l.bind_target()?, l.tls.is_some())))
        .collect();
    let cpu_affinity = config.cpu_affinity();
    let cpu_affinity_slice = cpu_affinity.as_deref();

    let backend_detail = server::async_native::backend_detail();

    let numa_node = config.numa_node();
    let policy = config.cache.effective_policy();

    print_banner(&BannerConfig {
        version: env!("CARGO_PKG_VERSION"),
        backend_detail,
        cache_backend: config.cache.backend,
        eviction_policy: policy,
        small_queue_percent: config.cache.small_queue_percent,
        workers: config.threads(),
        listeners: &listeners,
        metrics_address: config.metrics.address,
        heap_size: config.cache.heap_size,
        segment_size: config.cache.segment_size,
        cpu_affinity: cpu_affinity_slice,
        numa_node,
    });

    let drain_timeout = Duration::from_secs(config.shutdown.drain_timeout_secs);

    match config.cache.backend {
        CacheBackend::Segment => {
            let cache = create_segment(&config, policy)?;
            run_with_admin(config, cache, shutdown, drain_timeout)
        }
        CacheBackend::Slab => {
            let cache = create_slab(&config, policy)?;
            run_with_admin(config, cache, shutdown, drain_timeout)
        }
        CacheBackend::Heap => {
            let cache = create_heap(&config, policy)?;
            run_with_admin(config, cache, shutdown, drain_timeout)
        }
    }
}

fn run_with_admin<C: cache_core::Cache + 'static>(
    config: Config,
    cache: C,
    shutdown: std::sync::Arc<std::sync::atomic::AtomicBool>,
    drain_timeout: Duration,
) -> Result<(), Box<dyn std::error::Error>> {
    use std::sync::Arc;

    let cache = Arc::new(cache);
    let cache_for_stats = Arc::clone(&cache);

    let admin_handle = admin::start(AdminConfig {
        address: config.metrics.address,
        shutdown: shutdown.clone(),
        cache_stats_fn: Some(Arc::new(move || cache_for_stats.internal_stats())),
    })?;

    let result = server::async_native::run_shared(&config, cache, shutdown, drain_timeout);

    admin_handle.shutdown();

    result
}

fn build_segcache_builder(
    config: &Config,
    policy: EvictionPolicy,
) -> Result<segcache::SegCacheBuilder, Box<dyn std::error::Error>> {
    use segcache::{
        DiskTierConfig, EvictionPolicy as SegEvictionPolicy, HugepageSize, IoUringDiskTierConfig,
        MergeConfig, SegCache,
    };
    use server::config::format_size;

    let hugepage_size: HugepageSize = config.cache.hugepage.into();

    let mut builder = SegCache::builder()
        .heap_size(config.cache.heap_size)
        .segment_size(config.cache.segment_size)
        .hashtable_power(config.cache.hashtable_power)
        .hugepage_size(hugepage_size);

    builder = match policy {
        EvictionPolicy::S3Fifo => builder.eviction_policy(SegEvictionPolicy::S3Fifo {
            small_queue_percent: config.cache.small_queue_percent,
            demotion_threshold: 1,
        }),
        EvictionPolicy::Fifo => builder.eviction_policy(SegEvictionPolicy::Fifo),
        EvictionPolicy::Random => builder.eviction_policy(SegEvictionPolicy::Random),
        EvictionPolicy::RandomFifo => builder.eviction_policy(SegEvictionPolicy::RandomFifo),
        EvictionPolicy::Cte => builder.eviction_policy(SegEvictionPolicy::Cte),
        EvictionPolicy::Merge => {
            builder.eviction_policy(SegEvictionPolicy::Merge(MergeConfig::default()))
        }
        other => return Err(format!("unsupported policy '{other:?}' for segment backend").into()),
    };

    if let Some(node) = config.numa_node() {
        builder = builder.numa_node(node);
    }
    if let Some(node) = config.cache.hashtable_numa_node {
        builder = builder.hashtable_numa_node(node);
    }
    if let Some(node) = config.cache.layer0_numa_node {
        builder = builder.layer0_numa_node(node);
    }
    if let Some(node) = config.cache.layer1_numa_node {
        builder = builder.layer1_numa_node(node);
    }

    if let Some(ref disk_config) = config.cache.disk
        && disk_config.enabled
    {
        match disk_config.io_backend {
            DiskIoBackendConfig::DirectIo | DiskIoBackendConfig::Nvme => {
                let segment_count = disk_config.size / config.cache.segment_size;
                let io_uring_tier = IoUringDiskTierConfig {
                    segment_count,
                    block_size: server::disk_io::DISK_BLOCK_SIZE,
                    promotion_threshold: disk_config.promotion_threshold,
                    demotion_threshold: disk_config.demotion_threshold,
                    ..Default::default()
                };
                let backend_name = match disk_config.io_backend {
                    DiskIoBackendConfig::DirectIo => "directio",
                    DiskIoBackendConfig::Nvme => "nvme",
                    _ => unreachable!(),
                };
                eprintln!(
                    "Disk tier: {} ({} segments x {}, write_buffers={})",
                    format_size(disk_config.size),
                    segment_count,
                    format_size(config.cache.segment_size),
                    io_uring_tier.write_buffer_count,
                );
                eprintln!(
                    "Disk I/O:  {} (promotion_threshold={})",
                    backend_name, disk_config.promotion_threshold,
                );
                builder = builder.io_uring_disk_tier(io_uring_tier);
            }
            DiskIoBackendConfig::Mmap => {
                let disk_tier = DiskTierConfig::new(&disk_config.path, disk_config.size)
                    .promotion_threshold(disk_config.promotion_threshold)
                    .demotion_threshold(disk_config.demotion_threshold)
                    .sync_mode(disk_config.sync_mode.into())
                    .recover_on_startup(disk_config.recover_on_startup);

                eprintln!(
                    "Disk tier: {} (mmap, sync={:?}, promotion_threshold={})",
                    format_size(disk_config.size),
                    disk_config.sync_mode,
                    disk_config.promotion_threshold,
                );
                eprintln!("Disk path: {}", disk_config.path.display());
                builder = builder.disk_tier(disk_tier);
            }
        }
    }

    Ok(builder)
}

fn create_segment(
    config: &Config,
    policy: EvictionPolicy,
) -> Result<impl cache_core::Cache, Box<dyn std::error::Error>> {
    let cache = build_segcache_builder(config, policy)?.build()?;
    Ok(cache)
}

fn build_slabcache_builder(
    config: &Config,
    policy: EvictionPolicy,
) -> Result<slab_cache::SlabCacheBuilder, Box<dyn std::error::Error>> {
    use slab_cache::{EvictionStrategy, HugepageSize, SlabCache};

    let hugepage_size: HugepageSize = config.cache.hugepage.into();

    let eviction_strategy = match policy {
        EvictionPolicy::Lra => EvictionStrategy::SLAB_LRA,
        EvictionPolicy::Lrc => EvictionStrategy::SLAB_LRC,
        EvictionPolicy::Random => EvictionStrategy::RANDOM,
        EvictionPolicy::None => EvictionStrategy::NONE,
        other => return Err(format!("unsupported policy '{other:?}' for slab backend").into()),
    };

    let mut builder = SlabCache::builder()
        .heap_size(config.cache.heap_size)
        .slab_size(config.cache.segment_size)
        .hashtable_power(config.cache.hashtable_power)
        .hugepage_size(hugepage_size)
        .eviction_strategy(eviction_strategy);

    if let Some(node) = config.numa_node() {
        builder = builder.numa_node(node);
    }
    if let Some(node) = config.cache.hashtable_numa_node {
        builder = builder.hashtable_numa_node(node);
    }

    Ok(builder)
}

fn create_slab(
    config: &Config,
    policy: EvictionPolicy,
) -> Result<impl cache_core::Cache, Box<dyn std::error::Error>> {
    let cache = build_slabcache_builder(config, policy)?.build()?;
    Ok(cache)
}

fn create_heap(
    config: &Config,
    policy: EvictionPolicy,
) -> Result<heap_cache::HeapCache, Box<dyn std::error::Error>> {
    use heap_cache::{EvictionPolicy as HeapEvictionPolicy, HeapCache};

    let heap_policy = match policy {
        EvictionPolicy::S3Fifo => HeapEvictionPolicy::S3Fifo,
        EvictionPolicy::Lfu => HeapEvictionPolicy::Lfu,
        EvictionPolicy::Random => HeapEvictionPolicy::Random,
        other => return Err(format!("unsupported policy '{other:?}' for heap backend").into()),
    };

    let builder = HeapCache::builder()
        .memory_limit(config.cache.heap_size)
        .hashtable_power(config.cache.hashtable_power)
        .eviction_policy(heap_policy)
        .small_queue_percent(config.cache.small_queue_percent)
        .data_structures(config.cache.data_structures);

    let cache = builder.build()?;

    Ok(cache)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_config(cache_toml: &str) -> Config {
        let toml = format!(
            "[cache]\n{cache_toml}\n[[listener]]\nprotocol = \"resp\"\naddress = \"127.0.0.1:6379\"\n"
        );
        let config: Config = toml::from_str(&toml).expect("valid config");
        config.validate().expect("config validates");
        config
    }

    /// The shipped example, with `sqpoll = true`, is refused when it is
    /// loaded, naming the flag the kernel refuses, not left to fail at
    /// `io_uring_setup` with a bare EINVAL.
    #[test]
    fn example_config_with_sqpoll_is_refused_at_load() {
        let toml = EXAMPLE_CONFIG.replace("sqpoll = false", "sqpoll = true");
        assert_ne!(toml, EXAMPLE_CONFIG);
        let dir = std::env::temp_dir().join(format!("crucible-sqpoll-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("sqpoll.toml");
        std::fs::write(&path, &toml).unwrap();
        let err = Config::load(&path).unwrap_err().to_string();
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(err.contains("sqpoll = true is not supported"), "{err}");
        assert!(err.contains("COOP_TASKRUN"), "{err}");

        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(&path, EXAMPLE_CONFIG).unwrap();
        let loaded = Config::load(&path);
        std::fs::remove_dir_all(&dir).unwrap();
        loaded.expect("the shipped example loads");
    }

    #[test]
    fn heap_builder_enables_data_structures_when_configured() {
        for (cache_toml, enabled) in [
            ("backend = \"heap\"\nhashtable_power = 10\n", false),
            (
                "backend = \"heap\"\nhashtable_power = 10\ndata_structures = true\n",
                true,
            ),
        ] {
            let config = parse_config(cache_toml);
            let cache = create_heap(&config, config.cache.effective_policy()).unwrap();
            assert_eq!(cache.data_structures_enabled(), enabled, "{cache_toml}");
        }
    }

    #[test]
    fn segment_builder_wires_single_and_split_numa_nodes() {
        let single = parse_config("numa_node = 1\n");
        let builder = build_segcache_builder(&single, EvictionPolicy::S3Fifo).unwrap();
        assert_eq!(builder.configured_hashtable_numa_node(), Some(1));
        assert_eq!(builder.configured_layer0_numa_node(), Some(1));
        assert_eq!(builder.configured_layer1_numa_node(), Some(1));

        let split = parse_config(
            "policy = \"s3fifo\"\nnuma_node = 1\nhashtable_numa_node = 0\nlayer0_numa_node = 0\nlayer1_numa_node = 2\n",
        );
        let builder = build_segcache_builder(&split, EvictionPolicy::S3Fifo).unwrap();
        assert_eq!(builder.configured_hashtable_numa_node(), Some(0));
        assert_eq!(builder.configured_layer0_numa_node(), Some(0));
        assert_eq!(builder.configured_layer1_numa_node(), Some(2));
    }

    #[test]
    fn slab_builder_wires_numa_node_and_hashtable_override() {
        let single = parse_config("backend = \"slab\"\nnuma_node = 1\n");
        let builder = build_slabcache_builder(&single, EvictionPolicy::Lra).unwrap();
        assert_eq!(builder.configured_numa_node(), Some(1));
        assert_eq!(builder.configured_hashtable_numa_node(), Some(1));

        let split = parse_config("backend = \"slab\"\nnuma_node = 1\nhashtable_numa_node = 0\n");
        let builder = build_slabcache_builder(&split, EvictionPolicy::Lra).unwrap();
        assert_eq!(builder.configured_numa_node(), Some(1));
        assert_eq!(builder.configured_hashtable_numa_node(), Some(0));
    }
}
