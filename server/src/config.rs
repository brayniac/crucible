//! Server configuration.
//!
//! Supports cache backend selection and multiple protocol listeners.

use serde::Deserialize;
use std::net::SocketAddr;
use std::path::Path;

/// Server configuration loaded from TOML file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Worker thread configuration
    #[serde(default)]
    pub workers: WorkersConfig,

    /// Cache configuration
    #[serde(default)]
    pub cache: CacheConfig,

    /// Protocol listeners
    #[serde(default)]
    pub listener: Vec<ListenerConfig>,

    /// Metrics endpoint configuration
    #[serde(default)]
    pub metrics: MetricsConfig,

    /// Shutdown configuration
    #[serde(default)]
    pub shutdown: ShutdownConfig,

    /// Logging configuration
    #[serde(default)]
    pub logging: LoggingConfig,

    /// io_uring specific configuration
    #[serde(default)]
    pub uring: UringConfig,
}

/// Worker thread configuration.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
#[derive(Default)]
pub struct WorkersConfig {
    /// Number of worker threads (default: derived from cpu_affinity or number of CPUs)
    pub threads: Option<usize>,

    /// CPU cores to pin worker threads to, Linux-style (e.g., "0-3,6-8")
    pub cpu_affinity: Option<String>,
}

/// Cache backend configuration.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheConfig {
    /// Cache backend (storage type): "segment", "slab", or "heap"
    #[serde(default = "default_cache_backend")]
    pub backend: CacheBackend,

    /// Eviction policy. Valid options depend on backend:
    /// - segment: "merge" (default), "s3fifo", "fifo", "random", "cte"
    /// - heap: "s3fifo" (default), "lfu"
    /// - slab: "lra" (default), "lrc", "random", "none"
    #[serde(default)]
    pub policy: Option<EvictionPolicy>,

    /// Total heap size for cache (e.g., "4GB", "512MB")
    #[serde(default = "default_heap_size", deserialize_with = "deserialize_size")]
    pub heap_size: usize,

    /// Segment size / slab size (e.g., "1MB", "512KB").
    /// For slab backend, this determines the maximum item size.
    #[serde(
        default = "default_segment_size",
        deserialize_with = "deserialize_size",
        alias = "slab_size"
    )]
    pub segment_size: usize,

    /// Maximum value size (e.g., "1MB", "512KB").
    /// Values larger than this will be rejected by the server.
    /// Must be less than segment_size; for the segment backend, the value
    /// plus [`SEGMENT_ITEM_OVERHEAD`] must fit in segment_size rounded down
    /// to a multiple of 8.
    #[serde(
        default = "default_max_value_size",
        deserialize_with = "deserialize_size"
    )]
    pub max_value_size: usize,

    /// Hashtable power (2^power buckets)
    #[serde(default = "default_hashtable_power")]
    pub hashtable_power: u8,

    /// S3-FIFO small queue percentage (1-50, default: 10).
    /// Controls what fraction of cache capacity is used as the admission filter.
    /// For the heap backend, capacity is the hashtable's slot count
    /// (2^hashtable_power * 8), and an item not read while in the small queue
    /// is evicted once that many newer inserts follow it.
    /// Only applies when policy is "s3fifo".
    #[serde(default = "default_small_queue_percent")]
    pub small_queue_percent: u8,

    /// Run the RESP hash, list and set commands (heap backend only; default
    /// false). When false they answer an error. Enabling them allocates their
    /// storage up front: about 68 bytes per hashtable slot
    /// (2^hashtable_power * 8 slots), on top of the 16 bytes per slot that
    /// string items take. For `hashtable_power = 20` that is about 570 MB.
    #[serde(default)]
    pub data_structures: bool,

    /// Maximum time (in microseconds) to retry a SET that failed due to eviction
    /// pressure (OutOfMemory / HashTableFull). Only applies to the async server.
    ///
    /// When the cache is full and eviction fails because readers hold segment
    /// references, the async handler can sleep and retry instead of silently
    /// dropping the item. Set to 0 to disable retry (silent drop immediately).
    ///
    /// Default: 1000 (1ms). The handler waits ~50us between attempts, or ~1ms
    /// while the worker has no free timer slot.
    #[serde(default = "default_set_retry_timeout_us")]
    pub set_retry_timeout_us: u64,

    /// Hugepage size preference: "none", "2mb", or "1gb"
    #[serde(default)]
    pub hugepage: HugepageConfig,

    /// NUMA node to bind cache memory to (Linux only).
    /// If not specified, memory is allocated according to the default policy.
    #[serde(default)]
    pub numa_node: Option<u32>,

    /// Optional NUMA node override for the hashtable (Linux only).
    /// Defaults to the effective `numa_node` when unset. Segment and slab
    /// backends only; a config error with the heap backend.
    #[serde(default)]
    pub hashtable_numa_node: Option<u32>,

    /// Optional NUMA node override for Layer 0 (single-layer segment pool or
    /// S3-FIFO admission queue; Linux only). Defaults to the effective
    /// `numa_node` when unset. Segment backend only; a config error with any
    /// other.
    #[serde(default)]
    pub layer0_numa_node: Option<u32>,

    /// Optional NUMA node override for Layer 1 (S3-FIFO main cache; Linux
    /// only). Defaults to the effective `numa_node` when unset. Segment
    /// backend with `policy = "s3fifo"` only; a config error otherwise.
    #[serde(default)]
    pub layer1_numa_node: Option<u32>,

    /// Disk tier configuration.
    /// When enabled, items evicted from RAM are demoted to disk storage.
    /// With `s3fifo`, only items whose key has been read; see
    /// `docs/design.md`.
    #[serde(default)]
    pub disk: Option<DiskConfig>,

    /// Background maintenance: expiry and eviction on a thread of their own.
    #[serde(default)]
    pub maintenance: MaintenanceConfig,
}

/// Background maintenance (`[cache.maintenance]`). Off by default.
///
/// A `set` evicts inline when free space runs out, and merge eviction runs
/// in that `set`: at small segment sizes the stall reaches write p99. Enabled,
/// a thread wakes every `interval_us`, reclaims expired segments, and evicts
/// until more than `free_segments` segments are free, so writes find space
/// already made. Writes still evict inline if they outpace it.
///
/// Segment backend only; the other backends accept it and do nothing.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceConfig {
    /// Run the maintenance thread.
    #[serde(default)]
    pub enabled: bool,

    /// Microseconds between maintenance passes. Default: 1000.
    #[serde(default = "default_maintenance_interval_us")]
    pub interval_us: u64,

    /// Free segments to keep ahead of writes. Must exceed the inline
    /// threshold (1), or the thread never runs before a `set` does.
    /// Default: 4.
    #[serde(default = "default_maintenance_free_segments")]
    pub free_segments: usize,
}

impl Default for MaintenanceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            interval_us: default_maintenance_interval_us(),
            free_segments: default_maintenance_free_segments(),
        }
    }
}

fn default_maintenance_interval_us() -> u64 {
    1000
}

fn default_maintenance_free_segments() -> usize {
    4
}

/// Disk I/O backend selection.
///
/// Controls how the disk tier performs I/O operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiskIoBackendConfig {
    /// io_uring O_DIRECT — bypasses the page cache for predictable latency.
    /// Uses `IORING_OP_READ/WRITE` with `O_DIRECT` on a regular file.
    /// Works with any filesystem or block device. Default for new deployments.
    #[default]
    DirectIo,
    /// NVMe passthrough — lowest latency, uses `IORING_OP_URING_CMD` for
    /// direct NVMe commands via `/dev/ng*` character devices.
    /// Requires NVMe hardware and the `nvme-generic` kernel module.
    Nvme,
    /// Memory-mapped file — uses the OS page cache (legacy).
    Mmap,
}

/// Disk tier configuration.
///
/// When enabled, the cache extends its capacity using disk storage.
/// Items evicted from RAM are demoted to disk instead of being discarded.
/// With `s3fifo`, only items whose key has been read; see
/// `docs/design.md`.
/// Segment backend only; `Config::validate` refuses an enabled disk tier with
/// any other.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiskConfig {
    /// Whether the disk tier is enabled.
    #[serde(default)]
    pub enabled: bool,

    /// Path to the disk cache file.
    #[serde(default = "default_disk_path")]
    pub path: std::path::PathBuf,

    /// Total size of disk storage (e.g., "100GB", "1TB").
    #[serde(default = "default_disk_size", deserialize_with = "deserialize_size")]
    pub size: usize,

    /// Read on which a disk item would be promoted back to RAM. Has no
    /// effect: the segment backend, the only one with a disk tier, accepts
    /// it but does not use it.
    #[serde(default = "default_promotion_threshold")]
    pub promotion_threshold: u8,

    /// Reads an item evicted from RAM needs to be demoted to disk rather
    /// than discarded. 0 (the default) demotes every evicted item, as the
    /// tier always has; 1 demotes only items read at least once. Segment
    /// backend only.
    #[serde(default)]
    pub demotion_threshold: u8,

    /// Synchronization mode for disk writes: "sync", "async", or "none".
    /// - sync: fsync after each write (safest, slowest)
    /// - async: periodic background fsync (balanced)
    /// - none: let OS handle flushing (fastest, may lose data on crash)
    #[serde(default)]
    pub sync_mode: DiskSyncMode,

    /// Recovery is not implemented: the disk tier starts empty and the
    /// contents of an existing file are discarded. `true` logs a warning with
    /// the mmap backend.
    /// Default: false
    #[serde(default)]
    pub recover_on_startup: bool,

    /// I/O backend: "directio" (default), "nvme", or "mmap" (legacy).
    #[serde(default)]
    pub io_backend: DiskIoBackendConfig,

    /// NVMe generic character device path (e.g., "/dev/ng0n1").
    /// Required when io_backend = "nvme".
    #[serde(default)]
    pub nvme_device: Option<String>,

    /// NVMe namespace ID. Required when io_backend = "nvme".
    /// Usually 1 for single-namespace devices.
    #[serde(default)]
    pub nvme_nsid: Option<u32>,
}

fn default_disk_path() -> std::path::PathBuf {
    std::path::PathBuf::from("/var/cache/crucible/disk.dat")
}

fn default_disk_size() -> usize {
    10 * 1024 * 1024 * 1024 // 10GB
}

fn default_promotion_threshold() -> u8 {
    2
}

fn default_true() -> bool {
    true
}

/// Disk synchronization mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiskSyncMode {
    /// Synchronous writes - fsync after each write.
    Sync,
    /// Asynchronous writes - periodic background fsync.
    #[default]
    Async,
    /// No explicit sync - let OS handle flushing.
    None,
}

impl From<DiskSyncMode> for cache_core::disk::SyncMode {
    fn from(mode: DiskSyncMode) -> Self {
        match mode {
            DiskSyncMode::Sync => cache_core::disk::SyncMode::Sync,
            DiskSyncMode::Async => cache_core::disk::SyncMode::Async,
            DiskSyncMode::None => cache_core::disk::SyncMode::None,
        }
    }
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            backend: default_cache_backend(),
            policy: None,
            heap_size: default_heap_size(),
            segment_size: default_segment_size(),
            max_value_size: default_max_value_size(),
            hashtable_power: default_hashtable_power(),
            small_queue_percent: default_small_queue_percent(),
            data_structures: false,
            set_retry_timeout_us: default_set_retry_timeout_us(),
            hugepage: HugepageConfig::default(),
            numa_node: None,
            hashtable_numa_node: None,
            layer0_numa_node: None,
            layer1_numa_node: None,
            disk: None,
            maintenance: MaintenanceConfig::default(),
        }
    }
}

impl CacheConfig {
    /// Get the effective eviction policy for this backend.
    ///
    /// If no policy is specified, returns the default for the backend.
    pub fn effective_policy(&self) -> EvictionPolicy {
        self.policy.unwrap_or_else(|| self.backend.default_policy())
    }
}

/// Cache backend (storage type) selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum CacheBackend {
    /// Segment-based cache with fixed-size segments
    #[default]
    Segment,
    /// Slab allocator with size classes (memcached-style)
    Slab,
    /// Heap-allocated cache using system allocator
    Heap,
}

impl CacheBackend {
    /// Get the default eviction policy for this backend.
    pub fn default_policy(self) -> EvictionPolicy {
        match self {
            // Merge, not S3-FIFO: on the scoped trace points merge had the
            // lowest miss ratio of every segment policy, and S3-FIFO the
            // highest -- 1.01-1.84x merge, 3.2x on one expiry-driven point
            // (crucible-experiments results/policy-ranking.md). S3-FIFO's
            // per-item admission and promotion sit awkwardly on segment-level
            // storage: promotion is a copy, and it re-files items into write
            // segments whose deadlines precede their own. The heap backend's
            // S3-FIFO is item-level and was not part of that comparison.
            CacheBackend::Segment => EvictionPolicy::Merge,
            CacheBackend::Heap => EvictionPolicy::S3Fifo,
            CacheBackend::Slab => EvictionPolicy::Lra,
        }
    }

    /// Check if a policy is valid for this backend.
    pub fn is_valid_policy(self, policy: EvictionPolicy) -> bool {
        match self {
            CacheBackend::Segment => matches!(
                policy,
                EvictionPolicy::S3Fifo
                    | EvictionPolicy::Fifo
                    | EvictionPolicy::Random
                    | EvictionPolicy::RandomFifo
                    | EvictionPolicy::Cte
                    | EvictionPolicy::Merge
            ),
            CacheBackend::Heap => {
                matches!(
                    policy,
                    EvictionPolicy::S3Fifo | EvictionPolicy::Lfu | EvictionPolicy::Random
                )
            }
            CacheBackend::Slab => matches!(
                policy,
                EvictionPolicy::Lra
                    | EvictionPolicy::Lrc
                    | EvictionPolicy::Random
                    | EvictionPolicy::None
            ),
        }
    }
}

/// Eviction policy selection.
///
/// Not all policies are valid for all backends:
/// - Segment: s3fifo, fifo, random, randomfifo, cte, merge
/// - Heap: s3fifo, lfu, random
/// - Slab: lra, lrc, random, none
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EvictionPolicy {
    /// S3-FIFO: admission filter (small queue) + main cache
    /// Valid for: segment, heap
    S3Fifo,
    /// Simple FIFO eviction
    /// Valid for: segment
    Fifo,
    /// Random eviction: a segment chosen uniformly at random
    /// Valid for: segment, slab
    Random,
    /// Random-FIFO: a bucket chosen at random weighted by segment count,
    /// then that bucket's oldest segment. The segment backend's default
    /// behaviour before #156, under its own name.
    /// Valid for: segment
    RandomFifo,
    /// Closest to expiration (TTL-aware)
    /// Valid for: segment
    Cte,
    /// Merge eviction (compaction). Each pass resumes tailward of the
    /// segment the previous pass wrote, so the frequency test reaches the
    /// whole chain rather than only the oldest region.
    Merge,
    /// Approximate LFU (least frequently used)
    /// Valid for: heap
    Lfu,
    /// Least recently accessed slab
    /// Valid for: slab
    Lra,
    /// Least recently created slab
    /// Valid for: slab
    Lrc,
    /// No eviction (return error when full)
    /// Valid for: slab
    None,
}

/// Hugepage size configuration.
///
/// Controls whether to use explicit hugepages for cache memory allocation.
/// Falls back to regular pages (with THP hint) if hugepages are unavailable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HugepageConfig {
    /// No explicit hugepages, use regular 4KB pages.
    /// The OS may still use THP if configured system-wide.
    #[default]
    None,
    /// 2MB hugepages (Linux only).
    TwoMegabyte,
    /// 1GB hugepages (Linux only).
    OneGigabyte,
}

impl<'de> Deserialize<'de> for HugepageConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        match s.to_lowercase().as_str() {
            "none" => Ok(HugepageConfig::None),
            "2mb" => Ok(HugepageConfig::TwoMegabyte),
            "1gb" => Ok(HugepageConfig::OneGigabyte),
            _ => Err(serde::de::Error::custom(format!(
                "invalid hugepage size: '{}' (expected 'none', '2mb', or '1gb')",
                s
            ))),
        }
    }
}

impl From<HugepageConfig> for cache_core::HugepageSize {
    fn from(config: HugepageConfig) -> Self {
        match config {
            HugepageConfig::None => Self::None,
            HugepageConfig::TwoMegabyte => Self::TwoMegabyte,
            HugepageConfig::OneGigabyte => Self::OneGigabyte,
        }
    }
}

/// Protocol listener configuration.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListenerConfig {
    /// Protocol to serve
    pub protocol: Protocol,

    /// TCP address to listen on (e.g. "127.0.0.1:6379").
    /// Mutually exclusive with `unix_socket`.
    pub address: Option<SocketAddr>,

    /// Unix domain socket path (e.g. "/var/run/crucible.sock").
    /// Mutually exclusive with `address`.
    pub unix_socket: Option<String>,

    /// TLS configuration (optional, TCP only)
    pub tls: Option<TlsConfig>,

    /// Allow FLUSH commands (flush_all for memcache, FLUSHDB/FLUSHALL for RESP).
    /// Default: false (flush commands return error)
    #[serde(default)]
    pub allow_flush: bool,
}

/// The resolved bind target for a listener.
#[derive(Debug, Clone)]
pub enum BindTarget {
    /// TCP socket address.
    Tcp(SocketAddr),
    /// Unix domain socket path.
    Unix(String),
}

impl std::fmt::Display for BindTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BindTarget::Tcp(addr) => write!(f, "{addr}"),
            BindTarget::Unix(path) => write!(f, "unix:{path}"),
        }
    }
}

impl ListenerConfig {
    /// Returns the resolved bind target.
    pub fn bind_target(&self) -> Option<BindTarget> {
        match (&self.address, &self.unix_socket) {
            (Some(addr), None) => Some(BindTarget::Tcp(*addr)),
            (None, Some(path)) => Some(BindTarget::Unix(path.clone())),
            _ => None,
        }
    }
}

/// Supported protocols.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Protocol {
    /// Redis RESP protocol
    Resp,
    /// Memcache ASCII/binary protocol
    Memcache,
    /// Momento gRPC protocol
    Momento,
}

/// TLS configuration for a listener.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    /// Path to certificate file (PEM format)
    pub cert: String,
    /// Path to private key file (PEM format)
    pub key: String,
}

/// Metrics endpoint configuration.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricsConfig {
    /// Address for metrics endpoint
    #[serde(default = "default_metrics_address")]
    pub address: SocketAddr,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            address: default_metrics_address(),
        }
    }
}

/// Shutdown configuration.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShutdownConfig {
    /// Timeout in seconds for draining active connections during shutdown.
    /// After this timeout, remaining connections will be forcefully closed.
    #[serde(default = "default_drain_timeout_secs")]
    pub drain_timeout_secs: u64,
}

impl Default for ShutdownConfig {
    fn default() -> Self {
        Self {
            drain_timeout_secs: default_drain_timeout_secs(),
        }
    }
}

fn default_drain_timeout_secs() -> u64 {
    30
}

/// Logging configuration.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoggingConfig {
    /// Log level: "error", "warn", "info", "debug", or "trace"
    #[serde(default = "default_log_level")]
    pub level: LogLevel,

    /// Log format: "pretty", "json", or "compact"
    #[serde(default = "default_log_format")]
    pub format: LogFormat,

    /// Include timestamps in log output
    #[serde(default = "default_true")]
    pub timestamps: bool,

    /// Include thread names in log output
    #[serde(default)]
    pub thread_names: bool,

    /// Include module target in log output
    #[serde(default = "default_true")]
    pub target: bool,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: default_log_level(),
            format: default_log_format(),
            timestamps: true,
            thread_names: false,
            target: true,
        }
    }
}

/// Log level selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogLevel {
    Error,
    Warn,
    #[default]
    Info,
    Debug,
    Trace,
}

impl LogLevel {
    /// Convert to tracing level filter string.
    pub fn as_str(&self) -> &'static str {
        match self {
            LogLevel::Error => "error",
            LogLevel::Warn => "warn",
            LogLevel::Info => "info",
            LogLevel::Debug => "debug",
            LogLevel::Trace => "trace",
        }
    }
}

/// Log format selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    /// Human-readable, colorized output
    #[default]
    Pretty,
    /// JSON-formatted output for log aggregation
    Json,
    /// Compact single-line output
    Compact,
}

fn default_log_level() -> LogLevel {
    LogLevel::Info
}

fn default_log_format() -> LogFormat {
    LogFormat::Pretty
}

/// io_uring specific configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UringConfig {
    /// SQPOLL mode. Refused at load while `true`: see [`check_sqpoll`].
    #[serde(default)]
    pub sqpoll: bool,

    /// SQPOLL idle timeout in milliseconds. Unused while `sqpoll` is refused.
    #[serde(default = "default_sqpoll_idle_ms")]
    pub sqpoll_idle_ms: u32,

    /// Number of buffers in the provided buffer pool per worker
    #[serde(default = "default_buffer_count")]
    pub buffer_count: u16,

    /// Size of each buffer in the pool
    #[serde(default = "default_buffer_size", deserialize_with = "deserialize_size")]
    pub buffer_size: usize,

    /// Submission queue depth
    #[serde(default = "default_sq_depth")]
    pub sq_depth: u32,
}

impl Default for UringConfig {
    fn default() -> Self {
        Self {
            sqpoll: false,
            sqpoll_idle_ms: default_sqpoll_idle_ms(),
            buffer_count: default_buffer_count(),
            buffer_size: default_buffer_size(),
            sq_depth: default_sq_depth(),
        }
    }
}

/// Refuse `[uring] sqpoll = true`, with the reason.
///
/// ringline 0.6 (0.6.12 in `Cargo.lock`) sets every ring up with
/// `IORING_SETUP_COOP_TASKRUN`, and with `sqpoll` adds
/// `IORING_SETUP_SQPOLL`. The kernel refuses that pair: `io_uring_setup(2)`
/// fails with `EINVAL`, and no worker starts. ringline's main branch sets
/// COOP_TASKRUN only without SQPOLL (ringline #630), in no release yet.
/// `crucible-server` and `ping-server` both call this when they load a config.
pub fn check_sqpoll(sqpoll: bool) -> Result<(), String> {
    if sqpoll {
        return Err(
            "[uring] sqpoll = true is not supported: the io_uring runtime \
                    (ringline 0.6) sets up each worker's ring with \
                    IORING_SETUP_COOP_TASKRUN, which the kernel refuses together \
                    with IORING_SETUP_SQPOLL (io_uring_setup fails with EINVAL), so \
                    no worker could start. Set sqpoll = false or remove it"
                .to_string(),
        );
    }
    Ok(())
}

// Default value functions

fn default_cache_backend() -> CacheBackend {
    CacheBackend::Segment
}

/// The most bytes a segment-backend item needs besides its value: the larger
/// of the two item headers (the per-item TTL header the admission layer
/// writes) and the longest key. The server stores no optional data.
pub const SEGMENT_ITEM_OVERHEAD: usize =
    cache_core::TtlHeader::SIZE + cache_core::TtlHeader::MAX_KEY_LEN;

/// The item alignment of the segment backend's RAM pools. A segment holds an
/// item of at most its size rounded down to this. Disk pools align to 512, so
/// when `segment_size` is not a multiple of 512, an item near the limit can
/// fit in RAM and not on disk; it is then dropped instead of demoted.
const SEGMENT_ITEM_ALIGN: usize = 8;

/// The largest item, header and key included, that an empty segment of
/// `segment_size` bytes holds.
fn segment_item_capacity(segment_size: usize) -> usize {
    segment_size & !(SEGMENT_ITEM_ALIGN - 1)
}

fn default_heap_size() -> usize {
    1024 * 1024 * 1024 // 1GB
}

fn default_segment_size() -> usize {
    8 * 1024 * 1024 // 8MB
}

fn default_max_value_size() -> usize {
    1024 * 1024 // 1MB
}

fn default_hashtable_power() -> u8 {
    26
}

fn default_small_queue_percent() -> u8 {
    10
}

fn default_set_retry_timeout_us() -> u64 {
    1000 // 1ms
}

fn default_metrics_address() -> SocketAddr {
    "0.0.0.0:9090".parse().unwrap()
}

fn default_sqpoll_idle_ms() -> u32 {
    1000
}

fn default_buffer_count() -> u16 {
    2048 // Enough for 1024 connections (2 buffers each)
}

fn default_buffer_size() -> usize {
    16 * 1024 // 16KB (TLS max record size)
}

fn default_sq_depth() -> u32 {
    1024
}

/// Deserialize a size string like "64MB" or "4GB" into bytes.
fn deserialize_size<'de, D>(deserializer: D) -> Result<usize, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error;

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum SizeValue {
        Number(usize),
        String(String),
    }

    match SizeValue::deserialize(deserializer)? {
        SizeValue::Number(n) => Ok(n),
        SizeValue::String(s) => parse_size(&s).map_err(D::Error::custom),
    }
}

/// Parse a size string like "64MB", "4GB", "1TB" into bytes.
pub fn parse_size(s: &str) -> Result<usize, String> {
    let s = s.trim();
    if s.is_empty() {
        return Err("empty size string".to_string());
    }

    let (num_str, suffix) = match s.find(|c: char| c.is_alphabetic()) {
        Some(idx) => (&s[..idx], s[idx..].to_uppercase()),
        None => (s, String::new()),
    };

    let num: usize = num_str
        .trim()
        .parse()
        .map_err(|_| format!("invalid number: {}", num_str))?;

    let multiplier: usize = match suffix.as_str() {
        "" => 1,
        "B" => 1,
        "K" | "KB" | "KIB" => 1024,
        "M" | "MB" | "MIB" => 1024 * 1024,
        "G" | "GB" | "GIB" => 1024 * 1024 * 1024,
        "T" | "TB" | "TIB" => 1024 * 1024 * 1024 * 1024,
        _ => return Err(format!("unknown size suffix: {}", suffix)),
    };

    num.checked_mul(multiplier)
        .ok_or_else(|| "size overflow".to_string())
}

/// Parse a Linux-style CPU list string into a vector of CPU IDs.
pub fn parse_cpu_list(cpu_list: &str) -> Result<Vec<usize>, String> {
    let mut cpus = Vec::new();

    for part in cpu_list.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }

        if let Some((range_part, stride_str)) = part.split_once(':') {
            let stride: usize = stride_str
                .trim()
                .parse()
                .map_err(|_| format!("invalid stride: {}", stride_str))?;

            if stride == 0 {
                return Err("stride cannot be zero".to_string());
            }

            if let Some((start_str, end_str)) = range_part.split_once('-') {
                let start: usize = start_str
                    .trim()
                    .parse()
                    .map_err(|_| format!("invalid start of range: {}", start_str))?;
                let end: usize = end_str
                    .trim()
                    .parse()
                    .map_err(|_| format!("invalid end of range: {}", end_str))?;

                if start > end {
                    return Err(format!("invalid range: start ({}) > end ({})", start, end));
                }

                let mut cpu = start;
                while cpu <= end {
                    cpus.push(cpu);
                    cpu += stride;
                }
            } else {
                return Err(format!(
                    "stride requires a range (e.g., 0-15:2), got: {}",
                    part
                ));
            }
        } else if let Some((start_str, end_str)) = part.split_once('-') {
            let start: usize = start_str
                .trim()
                .parse()
                .map_err(|_| format!("invalid start of range: {}", start_str))?;
            let end: usize = end_str
                .trim()
                .parse()
                .map_err(|_| format!("invalid end of range: {}", end_str))?;

            if start > end {
                return Err(format!("invalid range: start ({}) > end ({})", start, end));
            }

            for cpu in start..=end {
                cpus.push(cpu);
            }
        } else {
            let cpu: usize = part
                .parse()
                .map_err(|_| format!("invalid CPU number: {}", part))?;
            cpus.push(cpu);
        }
    }

    if cpus.is_empty() {
        return Err("CPU list cannot be empty".to_string());
    }

    cpus.sort_unstable();
    cpus.dedup();

    Ok(cpus)
}

impl Config {
    /// Load configuration from a TOML file.
    pub fn load(path: &Path) -> Result<Self, Box<dyn std::error::Error>> {
        let contents = std::fs::read_to_string(path)?;
        let config: Config = toml::from_str(&contents)?;
        config.validate()?;
        Ok(config)
    }

    /// Validate the configuration.
    pub fn validate(&self) -> Result<(), Box<dyn std::error::Error>> {
        let m = &self.cache.maintenance;
        if m.enabled && m.interval_us == 0 {
            return Err("cache.maintenance.interval_us must be > 0".into());
        }
        if m.enabled && m.free_segments < 2 {
            return Err(format!(
                "cache.maintenance.free_segments ({}) must be at least 2: a set \
                 evicts inline at 1 free segment, so a target of 1 or less \
                 leaves the thread nothing to do ahead of it",
                m.free_segments
            )
            .into());
        }
        let segments = self.cache.heap_size / self.cache.segment_size.max(1);
        if m.enabled && m.free_segments >= segments {
            return Err(format!(
                "cache.maintenance.free_segments ({}) must be below the heap's {} segments",
                m.free_segments, segments
            )
            .into());
        }

        // Validate backend + policy combination
        if let Some(policy) = self.cache.policy
            && !self.cache.backend.is_valid_policy(policy)
        {
            return Err(format!(
                "eviction policy {:?} is not valid for backend {:?}",
                policy, self.cache.backend
            )
            .into());
        }

        self.validate_numa_overrides()?;

        check_sqpoll(self.uring.sqpoll)?;

        if self.cache.heap_size < self.cache.segment_size {
            return Err(format!(
                "heap_size ({}) must be at least segment_size ({})",
                self.cache.heap_size, self.cache.segment_size
            )
            .into());
        }

        if self.cache.max_value_size >= self.cache.segment_size {
            return Err(format!(
                "max_value_size ({}) must be less than segment_size ({})",
                self.cache.max_value_size, self.cache.segment_size
            )
            .into());
        }

        // A segment holds the item's header and key as well as its value. A
        // SET whose item exceeds what a segment holds is refused with
        // `ItemTooLarge`, so a `max_value_size` that admits such a value lets
        // the parser accept a value the cache can never store.
        let item_capacity = segment_item_capacity(self.cache.segment_size);
        if self.cache.backend == CacheBackend::Segment
            && self
                .cache
                .max_value_size
                .saturating_add(SEGMENT_ITEM_OVERHEAD)
                > item_capacity
        {
            return Err(format!(
                "max_value_size ({}) plus {} bytes of item header and key must fit in \
                 the {} bytes a segment of segment_size ({}) holds",
                self.cache.max_value_size,
                SEGMENT_ITEM_OVERHEAD,
                item_capacity,
                self.cache.segment_size
            )
            .into());
        }

        // A slab holds each item in the smallest class that fits it, so the
        // largest class bounds the item. A SET above it is refused whatever
        // `max_value_size` says.
        if self.cache.backend == CacheBackend::Slab {
            let slab = slab_cache::SlabCacheConfig {
                slab_size: self.cache.segment_size,
                ..Default::default()
            };
            let longest = slab.max_value_len(slab_cache::MAX_KEY_LEN);
            if self.cache.max_value_size > longest {
                return Err(format!(
                    "max_value_size ({}) is more than the {} bytes the largest slab class of \
                     slab_size ({}) holds with a {}-byte key",
                    self.cache.max_value_size,
                    longest,
                    self.cache.segment_size,
                    slab_cache::MAX_KEY_LEN
                )
                .into());
            }
        }

        if !(1..=50).contains(&self.cache.small_queue_percent) {
            return Err(format!(
                "small_queue_percent ({}) must be between 1 and 50",
                self.cache.small_queue_percent
            )
            .into());
        }

        if self.cache.hashtable_power > 30 {
            return Err("hashtable_power must be <= 30".into());
        }

        if let Some(ref affinity) = self.workers.cpu_affinity {
            parse_cpu_list(affinity).map_err(|e| format!("invalid cpu_affinity: {}", e))?;
        }

        if self.listener.is_empty() {
            return Err("at least one listener must be configured".into());
        }

        if self.listener.len() > 1 {
            return Err(
                "multiple listeners are not yet supported; configure exactly one listener".into(),
            );
        }

        // Validate listener bind target
        let listener = &self.listener[0];
        match (&listener.address, &listener.unix_socket) {
            (None, None) => {
                return Err(
                    "listener must have either 'address' or 'unix_socket' configured".into(),
                );
            }
            (Some(_), Some(_)) => {
                return Err(
                    "listener cannot have both 'address' and 'unix_socket' configured".into(),
                );
            }
            (None, Some(_)) if listener.tls.is_some() => {
                return Err("TLS is not supported with Unix domain sockets".into());
            }
            _ => {}
        }

        // Only the segment backend reads through its disk tier. The slab
        // backend's lookups (GET, MGET, TYPE, and the existence check in
        // APPEND) check RAM only, so an item that is only on disk reads as a
        // miss. The heap backend has no disk layer. This runs before the NVMe
        // field check, so that an unsupported backend is reported first.
        if let Some(ref disk) = self.cache.disk
            && disk.enabled
        {
            match self.cache.backend {
                CacheBackend::Slab => {
                    return Err("backend = \"slab\" does not support [cache.disk] \
                                enabled = true: reads do not look on disk, so items \
                                demoted there read as misses; remove the [cache.disk] \
                                section or use backend = \"segment\""
                        .into());
                }
                CacheBackend::Heap => {
                    return Err("backend = \"heap\" does not support [cache.disk] \
                                enabled = true; remove the [cache.disk] section or \
                                use backend = \"segment\" for disk tiering"
                        .into());
                }
                CacheBackend::Segment => {}
            }
        }

        // Validate NVMe disk config fields
        if let Some(ref disk) = self.cache.disk
            && disk.enabled
            && disk.io_backend == DiskIoBackendConfig::Nvme
        {
            if disk.nvme_device.is_none() {
                return Err("nvme_device is required when disk io_backend is \"nvme\"".into());
            }
            if disk.nvme_nsid.is_none() {
                return Err("nvme_nsid is required when disk io_backend is \"nvme\"".into());
            }
        }

        Ok(())
    }

    /// The segment backend's disk `io_backend`, or `None` for any other
    /// backend or without an enabled disk tier.
    ///
    /// The slab backend maps its disk file and sizes it when the cache is
    /// built, whatever `io_backend` says, so the server must not resize it.
    pub fn worker_disk_io_backend(&self) -> Option<DiskIoBackendConfig> {
        if self.cache.backend != CacheBackend::Segment {
            return None;
        }
        self.cache
            .disk
            .as_ref()
            .filter(|disk| disk.enabled)
            .map(|disk| disk.io_backend)
    }

    /// Get the number of worker threads.
    pub fn threads(&self) -> usize {
        if let Some(threads) = self.workers.threads {
            return threads;
        }
        if let Some(ref affinity) = self.workers.cpu_affinity
            && let Ok(cpus) = parse_cpu_list(affinity)
        {
            return cpus.len();
        }
        num_cpus::get()
    }

    /// Get the parsed CPU affinity list.
    pub fn cpu_affinity(&self) -> Option<Vec<usize>> {
        self.workers
            .cpu_affinity
            .as_ref()
            .and_then(|s| parse_cpu_list(s).ok())
    }

    /// Get the NUMA node for cache allocation.
    ///
    /// Returns the explicitly configured numa_node, or auto-detects from
    /// cpu_affinity if all CPUs are on the same NUMA node.
    pub fn numa_node(&self) -> Option<u32> {
        // Explicit configuration takes precedence
        if self.cache.numa_node.is_some() {
            return self.cache.numa_node;
        }

        // Try to auto-detect from CPU affinity
        #[cfg(target_os = "linux")]
        if let Some(cpus) = self.cpu_affinity() {
            return detect_numa_node_from_cpus(&cpus);
        }

        None
    }

    /// Reject a per-component NUMA override the configured backend and
    /// policy would ignore, and `data_structures` with a backend other than
    /// heap.
    ///
    /// - `hashtable_numa_node`: segment and slab backends.
    /// - `layer0_numa_node`: segment backend.
    /// - `layer1_numa_node`: segment backend with `policy = "s3fifo"`, the
    ///   only segment policy with a second RAM layer.
    fn validate_numa_overrides(&self) -> Result<(), Box<dyn std::error::Error>> {
        let c = &self.cache;
        let set = |name: &'static str, value: Option<u32>| value.map(|_| name);
        let unsupported: Vec<&str> = match c.backend {
            CacheBackend::Heap => [
                set("hashtable_numa_node", c.hashtable_numa_node),
                set("layer0_numa_node", c.layer0_numa_node),
                set("layer1_numa_node", c.layer1_numa_node),
            ]
            .into_iter()
            .flatten()
            .collect(),
            CacheBackend::Slab => [
                set("layer0_numa_node", c.layer0_numa_node),
                set("layer1_numa_node", c.layer1_numa_node),
            ]
            .into_iter()
            .flatten()
            .collect(),
            CacheBackend::Segment => {
                if c.layer1_numa_node.is_some() && c.effective_policy() != EvictionPolicy::S3Fifo {
                    return Err(format!(
                        "cache.layer1_numa_node applies only to policy = \"s3fifo\"; \
                         policy {:?} has one RAM layer, placed by layer0_numa_node",
                        c.effective_policy()
                    )
                    .into());
                }
                Vec::new()
            }
        };
        let mut unsupported = unsupported;
        if c.data_structures && c.backend != CacheBackend::Heap {
            unsupported.push("data_structures");
        }
        if !unsupported.is_empty() {
            return Err(format!(
                "backend {:?} does not use cache.{}",
                c.backend,
                unsupported.join(", cache.")
            )
            .into());
        }
        Ok(())
    }
}

/// Detect which NUMA node a set of CPUs belongs to.
///
/// Returns `Some(node)` if all CPUs are on the same NUMA node,
/// or `None` if CPUs span multiple nodes or detection fails.
#[cfg(target_os = "linux")]
fn detect_numa_node_from_cpus(cpus: &[usize]) -> Option<u32> {
    use std::collections::HashSet;
    use std::fs;

    if cpus.is_empty() {
        return None;
    }

    let cpu_set: HashSet<usize> = cpus.iter().copied().collect();

    // Read /sys/devices/system/node/ to find NUMA nodes
    let node_dir = std::path::Path::new("/sys/devices/system/node");
    if !node_dir.exists() {
        return None;
    }

    let entries = match fs::read_dir(node_dir) {
        Ok(e) => e,
        Err(_) => return None,
    };

    for entry in entries.flatten() {
        let name = entry.file_name();
        let name_str = name.to_string_lossy();

        // Look for directories like "node0", "node1", etc.
        if !name_str.starts_with("node") {
            continue;
        }

        let node_id: u32 = match name_str[4..].parse() {
            Ok(id) => id,
            Err(_) => continue,
        };

        // Read the cpulist for this node
        let cpulist_path = entry.path().join("cpulist");
        let cpulist = match fs::read_to_string(&cpulist_path) {
            Ok(s) => s,
            Err(_) => continue,
        };

        // Parse the CPU list for this node
        let node_cpus = match parse_cpu_list(cpulist.trim()) {
            Ok(c) => c,
            Err(_) => continue,
        };

        let node_cpu_set: HashSet<usize> = node_cpus.into_iter().collect();

        // Check if all requested CPUs are on this node
        if cpu_set.is_subset(&node_cpu_set) {
            return Some(node_id);
        }
    }

    None
}

/// Format a size in bytes as a human-readable string.
pub fn format_size(bytes: usize) -> String {
    const KB: usize = 1024;
    const MB: usize = 1024 * KB;
    const GB: usize = 1024 * MB;

    if bytes >= GB && bytes.is_multiple_of(GB) {
        format!("{} GB", bytes / GB)
    } else if bytes >= MB && bytes.is_multiple_of(MB) {
        format!("{} MB", bytes / MB)
    } else if bytes >= KB && bytes.is_multiple_of(KB) {
        format!("{} KB", bytes / KB)
    } else {
        format!("{} bytes", bytes)
    }
}

#[cfg(test)]
mod tests {

    /// Every file under `server/config/` is a `crucible-server`
    /// configuration that loads, or says in its first line which program it
    /// is for instead. A file for another program (or for none, once that
    /// program is gone) fails here until its header says so.
    #[test]
    fn every_sample_config_loads_or_names_its_program() {
        fn walk(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(&path, out);
                } else {
                    out.push(path);
                }
            }
        }
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("config");
        let mut files = Vec::new();
        walk(&root, &mut files);
        assert!(files.len() > 10, "found only {files:?}");
        // The programs a file here may be for instead, as its header names
        // them.
        const OTHERS: [&str; 2] = ["# ping-server configuration", "# cachecannon workload"];
        let mut others = 0;
        for path in &files {
            let first = std::fs::read_to_string(path)
                .unwrap()
                .lines()
                .next()
                .unwrap_or_default()
                .to_string();
            match Config::load(path) {
                Ok(_) => assert!(
                    !first.contains("not a crucible-server configuration"),
                    "{} loads, but says it is not a crucible-server configuration",
                    path.display()
                ),
                Err(e) => {
                    assert!(
                        OTHERS.iter().any(|o| first.starts_with(o))
                            && first.contains("(not a crucible-server configuration)"),
                        "{} is refused by crucible-server ({e}) and its first line, \
                         {first:?}, does not name the program it is for",
                        path.display()
                    );
                    others += 1;
                }
            }
        }
        assert_eq!(others, OTHERS.len(), "one file per other program");
    }

    /// Pins the backend defaults. Segment moved to merge on measured miss
    /// ratio; heap and slab were not part of that comparison and are not
    /// meant to move with it.
    #[test]
    fn each_backend_defaults_to_its_measured_best_policy() {
        assert_eq!(
            CacheBackend::Segment.default_policy(),
            EvictionPolicy::Merge
        );
        assert_eq!(CacheBackend::Heap.default_policy(), EvictionPolicy::S3Fifo);
        assert_eq!(CacheBackend::Slab.default_policy(), EvictionPolicy::Lra);
    }

    use super::*;

    #[test]
    fn test_parse_size() {
        assert_eq!(parse_size("1024").unwrap(), 1024);
        assert_eq!(parse_size("1K").unwrap(), 1024);
        assert_eq!(parse_size("64MB").unwrap(), 64 * 1024 * 1024);
        assert_eq!(parse_size("4GB").unwrap(), 4 * 1024 * 1024 * 1024);
    }

    #[test]
    fn test_parse_cpu_list() {
        assert_eq!(parse_cpu_list("0-7").unwrap(), vec![0, 1, 2, 3, 4, 5, 6, 7]);
        assert_eq!(parse_cpu_list("1,3,8").unwrap(), vec![1, 3, 8]);
        assert_eq!(parse_cpu_list("0-7:2").unwrap(), vec![0, 2, 4, 6]);
    }

    /// Helper to build a minimal valid Config for validation tests.
    fn minimal_config() -> Config {
        Config {
            workers: WorkersConfig::default(),
            cache: CacheConfig::default(),
            listener: vec![ListenerConfig {
                protocol: Protocol::Resp,
                address: Some("127.0.0.1:6379".parse().unwrap()),
                unix_socket: None,
                tls: None,
                allow_flush: false,
            }],
            metrics: MetricsConfig::default(),
            shutdown: ShutdownConfig::default(),
            logging: LoggingConfig::default(),
            uring: UringConfig::default(),
        }
    }

    #[test]
    fn test_validate_single_listener_ok() {
        let config = minimal_config();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn maintenance_is_off_by_default() {
        let config = minimal_config();
        assert!(!config.cache.maintenance.enabled);
        let parsed: MaintenanceConfig = toml::from_str("").unwrap();
        assert!(!parsed.enabled);
        assert_eq!(parsed.interval_us, 1000);
        assert_eq!(parsed.free_segments, 4);
    }

    #[test]
    fn maintenance_parses_from_its_section() {
        let parsed: CacheConfig =
            toml::from_str("[maintenance]\nenabled = true\ninterval_us = 250\nfree_segments = 8\n")
                .unwrap();
        assert!(parsed.maintenance.enabled);
        assert_eq!(parsed.maintenance.interval_us, 250);
        assert_eq!(parsed.maintenance.free_segments, 8);
    }

    #[test]
    fn maintenance_settings_that_cannot_work_are_rejected() {
        let enabled = |interval_us, free_segments| {
            let mut config = minimal_config();
            config.cache.maintenance = MaintenanceConfig {
                enabled: true,
                interval_us,
                free_segments,
            };
            config.validate()
        };
        assert!(enabled(1000, 4).is_ok());
        assert!(
            enabled(0, 4)
                .unwrap_err()
                .to_string()
                .contains("interval_us")
        );
        assert!(
            enabled(1000, 1)
                .unwrap_err()
                .to_string()
                .contains("at least 2")
        );
        let segments = minimal_config().cache.heap_size / minimal_config().cache.segment_size;
        assert!(
            enabled(1000, segments)
                .unwrap_err()
                .to_string()
                .contains("below the heap")
        );

        // Disabled, the same values are not an error: nothing reads them.
        let mut config = minimal_config();
        config.cache.maintenance.interval_us = 0;
        config.cache.maintenance.free_segments = 0;
        assert!(config.validate().is_ok());
    }

    /// A segment-backend `max_value_size` must leave room in a segment for
    /// the header and the longest key, measured against the segment size
    /// rounded down to the 8-byte item alignment.
    #[test]
    fn test_validate_max_value_size_leaves_room_for_header_and_key() {
        let mut config = minimal_config();
        config.cache.backend = CacheBackend::Segment;
        for segment_size in [1024 * 1024, 1024 * 1024 + 7] {
            config.cache.segment_size = segment_size;

            config.cache.max_value_size = 1024 * 1024 - SEGMENT_ITEM_OVERHEAD;
            assert!(config.validate().is_ok(), "segment_size {segment_size}");

            config.cache.max_value_size += 1;
            let err = config.validate().unwrap_err();
            assert!(
                err.to_string().contains("of item header and key must fit"),
                "segment_size {segment_size}: unexpected error: {err}"
            );
        }
    }

    /// A slab-backend `max_value_size` must fit the largest slab class,
    /// which is smaller than the slab: 896,480 bytes for a 1 MiB slab.
    #[test]
    fn test_validate_slab_max_value_size_fits_the_largest_class() {
        let mut config = minimal_config();
        config.cache.backend = CacheBackend::Slab;
        config.cache.segment_size = 1024 * 1024;
        let longest = 896_480 - slab_cache::HEADER_SIZE - 255;

        config.cache.max_value_size = longest;
        assert!(config.validate().is_ok());

        config.cache.max_value_size = longest + 1;
        let err = config.validate().unwrap_err();
        assert!(
            err.to_string().contains("largest slab class"),
            "unexpected error: {err}"
        );

        // The default max_value_size does not fit a 1 MiB slab either.
        config.cache.max_value_size = default_max_value_size();
        assert!(config.validate().is_err());
    }

    /// A slab larger than the item header can record holds values no longer
    /// than that.
    #[test]
    fn test_validate_slab_max_value_size_fits_the_item_header() {
        let mut config = minimal_config();
        config.cache.backend = CacheBackend::Slab;
        config.cache.segment_size = 64 * 1024 * 1024;
        config.cache.heap_size = 128 * 1024 * 1024;
        config.cache.max_value_size = slab_cache::MAX_VALUE_LEN + 1;
        assert!(config.validate().is_err());
        config.cache.max_value_size = slab_cache::MAX_VALUE_LEN - 300;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_sqpoll_refused() {
        let mut config = minimal_config();
        config.uring.sqpoll = true;
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("sqpoll = true is not supported"), "{err}");
        assert!(err.contains("COOP_TASKRUN"), "{err}");
        assert!(err.contains("EINVAL"), "{err}");
        config.uring.sqpoll = false;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_no_listeners() {
        let mut config = minimal_config();
        config.listener.clear();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("at least one listener"));
    }

    #[test]
    fn test_validate_multiple_listeners_rejected() {
        let mut config = minimal_config();
        config.listener.push(ListenerConfig {
            protocol: Protocol::Memcache,
            address: Some("127.0.0.1:11211".parse().unwrap()),
            unix_socket: None,
            tls: None,
            allow_flush: false,
        });
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("multiple listeners"));
    }

    #[test]
    fn test_validate_unix_socket_listener() {
        let mut config = minimal_config();
        config.listener[0].address = None;
        config.listener[0].unix_socket = Some("/tmp/crucible.sock".to_string());
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_listener_missing_both() {
        let mut config = minimal_config();
        config.listener[0].address = None;
        config.listener[0].unix_socket = None;
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("address"));
    }

    #[test]
    fn test_validate_listener_both_set() {
        let mut config = minimal_config();
        config.listener[0].unix_socket = Some("/tmp/crucible.sock".to_string());
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("both"));
    }

    #[test]
    fn test_validate_unix_socket_no_tls() {
        let mut config = minimal_config();
        config.listener[0].address = None;
        config.listener[0].unix_socket = Some("/tmp/crucible.sock".to_string());
        config.listener[0].tls = Some(TlsConfig {
            cert: "cert.pem".to_string(),
            key: "key.pem".to_string(),
        });
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("TLS"));
    }

    fn disk_config(enabled: bool) -> DiskConfig {
        DiskConfig {
            enabled,
            io_backend: DiskIoBackendConfig::default(),
            nvme_device: None,
            nvme_nsid: None,
            path: default_disk_path(),
            size: default_disk_size(),
            promotion_threshold: default_promotion_threshold(),
            demotion_threshold: 0,
            sync_mode: DiskSyncMode::default(),
            recover_on_startup: false,
        }
    }

    #[test]
    fn test_validate_disk_tier_with_slab_rejected() {
        let mut config = minimal_config();
        config.cache.backend = CacheBackend::Slab;
        config.cache.policy = None;
        config.cache.disk = Some(disk_config(true));
        let msg = config.validate().unwrap_err().to_string();
        assert!(msg.contains("backend = \"slab\""), "{msg}");
        assert!(msg.contains("[cache.disk]"), "{msg}");
        assert!(msg.contains("segment"), "{msg}");
    }

    #[test]
    fn test_validate_disk_tier_with_heap_rejected() {
        let mut config = minimal_config();
        config.cache.backend = CacheBackend::Heap;
        config.cache.policy = None;
        config.cache.disk = Some(disk_config(true));
        let msg = config.validate().unwrap_err().to_string();
        assert!(msg.contains("backend = \"heap\""), "{msg}");
        assert!(msg.contains("[cache.disk]"), "{msg}");
    }

    #[test]
    fn test_validate_unsupported_backend_reported_before_nvme_fields() {
        for backend in [CacheBackend::Slab, CacheBackend::Heap] {
            let mut config = minimal_config();
            config.cache.backend = backend;
            config.cache.policy = None;
            config.cache.disk = Some(DiskConfig {
                io_backend: DiskIoBackendConfig::Nvme,
                ..disk_config(true)
            });
            let msg = config.validate().unwrap_err().to_string();
            assert!(msg.contains("does not support [cache.disk]"), "{msg}");
        }
    }

    #[test]
    fn test_validate_disabled_disk_tier_accepted() {
        for backend in [CacheBackend::Slab, CacheBackend::Heap] {
            let mut config = minimal_config();
            config.cache.backend = backend;
            config.cache.policy = None;
            config.cache.disk = Some(disk_config(false));
            assert!(config.validate().is_ok(), "{backend:?}");
        }
    }

    #[test]
    fn test_validate_nvme_missing_device() {
        let mut config = minimal_config();
        config.cache.disk = Some(DiskConfig {
            enabled: true,
            io_backend: DiskIoBackendConfig::Nvme,
            nvme_device: None,
            nvme_nsid: Some(1),
            path: default_disk_path(),
            size: default_disk_size(),
            promotion_threshold: default_promotion_threshold(),
            demotion_threshold: 0,
            sync_mode: DiskSyncMode::default(),
            recover_on_startup: false,
        });
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("nvme_device is required"));
    }

    #[test]
    fn test_validate_nvme_missing_nsid() {
        let mut config = minimal_config();
        config.cache.disk = Some(DiskConfig {
            enabled: true,
            io_backend: DiskIoBackendConfig::Nvme,
            nvme_device: Some("/dev/ng0n1".to_string()),
            nvme_nsid: None,
            path: default_disk_path(),
            size: default_disk_size(),
            promotion_threshold: default_promotion_threshold(),
            demotion_threshold: 0,
            sync_mode: DiskSyncMode::default(),
            recover_on_startup: false,
        });
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("nvme_nsid is required"));
    }

    #[test]
    fn test_validate_nvme_complete_config_ok() {
        let mut config = minimal_config();
        config.cache.disk = Some(DiskConfig {
            enabled: true,
            io_backend: DiskIoBackendConfig::Nvme,
            nvme_device: Some("/dev/ng0n1".to_string()),
            nvme_nsid: Some(1),
            path: default_disk_path(),
            size: default_disk_size(),
            promotion_threshold: default_promotion_threshold(),
            demotion_threshold: 0,
            sync_mode: DiskSyncMode::default(),
            recover_on_startup: false,
        });
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_validate_nvme_disabled_skips_check() {
        let mut config = minimal_config();
        config.cache.disk = Some(DiskConfig {
            enabled: false,
            io_backend: DiskIoBackendConfig::Nvme,
            nvme_device: None,
            nvme_nsid: None,
            path: default_disk_path(),
            size: default_disk_size(),
            promotion_threshold: default_promotion_threshold(),
            demotion_threshold: 0,
            sync_mode: DiskSyncMode::default(),
            recover_on_startup: false,
        });
        assert!(config.validate().is_ok());
    }

    #[test]
    fn numa_overrides_parse_and_default_to_unset() {
        let config = minimal_config();
        assert_eq!(config.cache.hashtable_numa_node, None);
        assert_eq!(config.cache.layer0_numa_node, None);
        assert_eq!(config.cache.layer1_numa_node, None);

        let cache: CacheConfig = toml::from_str(
            "numa_node = 1\nhashtable_numa_node = 0\nlayer0_numa_node = 2\nlayer1_numa_node = 3\n",
        )
        .unwrap();
        assert_eq!(cache.numa_node, Some(1));
        assert_eq!(cache.hashtable_numa_node, Some(0));
        assert_eq!(cache.layer0_numa_node, Some(2));
        assert_eq!(cache.layer1_numa_node, Some(3));
    }

    #[test]
    fn validate_accepts_numa_overrides_the_backend_uses() {
        for cache_toml in [
            "numa_node = 0\n",
            "hashtable_numa_node = 0\nlayer0_numa_node = 1\n",
            "policy = \"s3fifo\"\nhashtable_numa_node = 0\nlayer0_numa_node = 1\nlayer1_numa_node = 2\n",
            "backend = \"slab\"\nnuma_node = 1\nhashtable_numa_node = 0\n",
            "backend = \"heap\"\nnuma_node = 0\n",
            "backend = \"heap\"\ndata_structures = true\n",
        ] {
            let mut config = minimal_config();
            config.cache = toml::from_str(cache_toml).unwrap();
            if let Err(e) = config.validate() {
                panic!("{cache_toml:?} must validate: {e}");
            }
        }
    }

    #[test]
    fn validate_rejects_numa_overrides_the_backend_ignores() {
        for (cache_toml, expected) in [
            ("layer1_numa_node = 1\n", "layer1_numa_node"),
            (
                "policy = \"fifo\"\nlayer1_numa_node = 1\n",
                "layer1_numa_node",
            ),
            (
                "backend = \"slab\"\nlayer0_numa_node = 1\n",
                "cache.layer0_numa_node",
            ),
            (
                "backend = \"slab\"\nlayer1_numa_node = 1\n",
                "cache.layer1_numa_node",
            ),
            (
                "backend = \"heap\"\nhashtable_numa_node = 0\n",
                "cache.hashtable_numa_node",
            ),
            (
                "backend = \"heap\"\nlayer0_numa_node = 0\n",
                "cache.layer0_numa_node",
            ),
            (
                "data_structures = true\n",
                "backend Segment does not use cache.data_structures",
            ),
            (
                "backend = \"slab\"\ndata_structures = true\n",
                "backend Slab does not use cache.data_structures",
            ),
            (
                "backend = \"heap\"\nlayer1_numa_node = 0\n",
                "cache.layer1_numa_node",
            ),
        ] {
            let mut config = minimal_config();
            config.cache = toml::from_str(cache_toml).unwrap();
            let err = match config.validate() {
                Ok(()) => panic!("{cache_toml:?} must be rejected"),
                Err(e) => e.to_string(),
            };
            assert!(
                err.contains(expected),
                "{cache_toml:?}: error {err:?} must name {expected}"
            );
        }
    }

    #[test]
    fn only_the_segment_backend_uses_worker_disk_io() {
        for (backend, disk, expected) in [
            ("segment", "", Some(DiskIoBackendConfig::DirectIo)),
            (
                "segment",
                "io_backend = \"mmap\"",
                Some(DiskIoBackendConfig::Mmap),
            ),
            ("segment", "enabled = false", None),
            ("slab", "", None),
            ("slab", "io_backend = \"directio\"", None),
        ] {
            let enabled = if disk.contains("enabled") {
                ""
            } else {
                "enabled = true"
            };
            let mut config = minimal_config();
            config.cache = toml::from_str(&format!(
                "backend = \"{backend}\"\n[disk]\n{enabled}\n{disk}\n"
            ))
            .unwrap();
            assert_eq!(
                config.worker_disk_io_backend(),
                expected,
                "backend {backend}, disk {disk:?}"
            );
        }
        assert_eq!(minimal_config().worker_disk_io_backend(), None);
    }
}
