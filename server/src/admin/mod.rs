//! HTTP admin server for health checks and metrics exposition.
//!
//! Provides the following endpoints:
//! - `GET /health` - Liveness probe (always returns 200 OK)
//! - `GET /ready` - Readiness probe (returns 200 OK when server is ready)
//! - `GET /metrics` - Prometheus-formatted metrics
//!
//! The server itself is [`metrics::admin`], shared with `crucible-proxy`;
//! this adds the cache's internal stats to `/metrics`.

use cache_core::CacheInternalStats;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

pub use metrics::admin::AdminHandle;

/// Configuration for the admin server.
pub struct AdminConfig {
    /// Address to bind the admin server to.
    pub address: SocketAddr,
    /// Shared shutdown flag to check if server is shutting down.
    pub shutdown: Arc<AtomicBool>,
    /// Optional closure to fetch cache-internal stats (demotions, evictions).
    pub cache_stats_fn: Option<Arc<dyn Fn() -> Option<CacheInternalStats> + Send + Sync>>,
}

/// Start the admin server in a dedicated thread.
///
/// The admin server runs in its own thread with a single-threaded Tokio runtime
/// to avoid interfering with the main cache server I/O loops. Returns once it
/// is bound, or with the error binding gave.
pub fn start(config: AdminConfig) -> std::io::Result<AdminHandle> {
    let extra = config.cache_stats_fn.map(|stats_fn| {
        let f: metrics::admin::ExtraMetricsFn = Arc::new(move |output: &mut String| {
            if let Some(stats) = stats_fn() {
                write_cache_stats(output, &stats);
            }
        });
        f
    });
    metrics::admin::start(metrics::admin::AdminConfig {
        address: config.address,
        shutdown: config.shutdown,
        extra,
    })
}

/// Write the cache-internal stats in the Prometheus text format.
fn write_cache_stats(output: &mut String, stats: &CacheInternalStats) {
    for (name, value) in [
        ("cache_demotions", stats.demotions),
        ("cache_demotion_failures", stats.demotion_failures),
        ("cache_evictions", stats.evictions),
        ("cache_hashtable_evictions", stats.hashtable_evictions),
        ("cache_admission_bypasses", stats.admission_bypasses),
    ] {
        output.push_str(&format!("# TYPE {name} counter\n{name} {value}\n\n"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_stats_are_written_as_counters() {
        let stats = CacheInternalStats {
            demotions: 1,
            evictions: 3,
            ..Default::default()
        };
        let mut out = String::new();
        write_cache_stats(&mut out, &stats);
        assert!(out.contains("# TYPE cache_demotions counter\ncache_demotions 1\n\n"));
        assert!(out.contains("# TYPE cache_evictions counter\ncache_evictions 3\n\n"));
        assert!(out.contains("cache_admission_bypasses 0\n"));
    }
}
