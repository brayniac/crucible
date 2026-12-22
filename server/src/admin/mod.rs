//! HTTP admin server for health checks and metrics exposition.
//!
//! Provides the following endpoints:
//! - `GET /health` - Liveness probe (always returns 200 OK)
//! - `GET /ready` - Readiness probe (returns 200 OK when server is ready)
//! - `GET /metrics` - Prometheus-formatted metrics

use axum::{Router, http::StatusCode, response::IntoResponse, routing::get};
use cache_core::CacheInternalStats;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// Handle returned by `AdminServer::start()` for shutdown coordination.
pub struct AdminHandle {
    shutdown_tx: tokio::sync::oneshot::Sender<()>,
    join_handle: std::thread::JoinHandle<()>,
}

impl AdminHandle {
    /// Signal the admin server to shut down and wait for it to finish.
    pub fn shutdown(self) {
        let _ = self.shutdown_tx.send(());
        let _ = self.join_handle.join();
    }
}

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
/// to avoid interfering with the main cache server I/O loops.
///
/// # Arguments
///
/// * `config` - Admin server configuration
///
/// # Returns
///
/// An `AdminHandle` that can be used to shut down the server.
pub fn start(config: AdminConfig) -> std::io::Result<AdminHandle> {
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let (bind_tx, bind_rx) = std::sync::mpsc::sync_channel::<std::io::Result<()>>(1);
    let address = config.address;
    let shutdown = config.shutdown;
    let cache_stats_fn = config.cache_stats_fn;

    let join_handle = std::thread::Builder::new()
        .name("admin".to_string())
        .spawn(move || {
            // Create a single-threaded Tokio runtime for the admin server
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("Failed to create admin runtime");

            rt.block_on(async move {
                run_admin_server(address, shutdown, cache_stats_fn, shutdown_rx, bind_tx).await;
            });
        })?;

    // Wait for the admin server to bind (or fail).
    match bind_rx.recv() {
        Ok(Ok(())) => Ok(AdminHandle {
            shutdown_tx,
            join_handle,
        }),
        Ok(Err(e)) => Err(e),
        Err(_) => Err(std::io::Error::other(
            "admin server thread exited before binding",
        )),
    }
}

/// Type alias for the cache stats function.
type CacheStatsFn = Option<Arc<dyn Fn() -> Option<CacheInternalStats> + Send + Sync>>;

async fn run_admin_server(
    address: SocketAddr,
    shutdown: Arc<AtomicBool>,
    cache_stats_fn: CacheStatsFn,
    shutdown_rx: tokio::sync::oneshot::Receiver<()>,
    bind_tx: std::sync::mpsc::SyncSender<std::io::Result<()>>,
) {
    let cache_stats_fn: Arc<CacheStatsFn> = Arc::new(cache_stats_fn);

    // Build the router
    let app = Router::new()
        .route("/health", get(health_handler))
        .route(
            "/ready",
            get({
                let shutdown = shutdown.clone();
                move || ready_handler(shutdown.clone())
            }),
        )
        .route(
            "/metrics",
            get({
                let cache_stats_fn = Arc::clone(&cache_stats_fn);
                move || metrics_handler(Arc::clone(&cache_stats_fn))
            }),
        );

    // Bind and serve
    let listener = match tokio::net::TcpListener::bind(address).await {
        Ok(l) => l,
        Err(e) => {
            let _ = bind_tx.send(Err(std::io::Error::new(e.kind(), e.to_string())));
            return;
        }
    };

    let _ = bind_tx.send(Ok(()));
    tracing::info!(address = %address, "Admin server listening");

    // Serve with graceful shutdown
    let server = axum::serve(listener, app);

    tokio::select! {
        result = server => {
            if let Err(e) = result {
                tracing::error!(error = %e, "Admin server error");
            }
        }
        _ = shutdown_rx => {
            tracing::debug!("Admin server received shutdown signal");
        }
    }

    tracing::debug!("Admin server stopped");
}

/// Health check handler (liveness probe).
///
/// Always returns 200 OK to indicate the process is alive.
async fn health_handler() -> impl IntoResponse {
    (StatusCode::OK, "OK")
}

/// Readiness check handler.
///
/// Returns 200 OK if the server is ready to accept requests,
/// 503 Service Unavailable if shutting down.
async fn ready_handler(shutdown: Arc<AtomicBool>) -> impl IntoResponse {
    if shutdown.load(Ordering::Relaxed) {
        (StatusCode::SERVICE_UNAVAILABLE, "Shutting down")
    } else {
        (StatusCode::OK, "OK")
    }
}

/// Metrics handler (Prometheus format).
///
/// Exposes all registered metrics in Prometheus text format.
async fn metrics_handler(cache_stats_fn: Arc<CacheStatsFn>) -> impl IntoResponse {
    let output = generate_prometheus_output(cache_stats_fn.as_ref());
    (
        StatusCode::OK,
        [("Content-Type", "text/plain; version=0.0.4; charset=utf-8")],
        output,
    )
}

/// Metric names already reported as unsupported, so each is logged once.
static UNSUPPORTED_LOGGED: std::sync::Mutex<Option<std::collections::HashSet<String>>> =
    std::sync::Mutex::new(None);

/// Log a metric whose value type `/metrics` cannot render, once per name.
fn warn_unsupported(name: &str) {
    let mut guard = UNSUPPORTED_LOGGED.lock().unwrap_or_else(|e| e.into_inner());
    if guard
        .get_or_insert_with(Default::default)
        .insert(name.to_string())
    {
        tracing::warn!(
            metric = name,
            "metric value type not supported by /metrics; skipped"
        );
    }
}

/// Replace characters that are invalid in a Prometheus metric name with `_`.
fn sanitize(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// Names that v0.4.1 exposed for ringline counters that ringline 0.6 moved
/// to a different group. Maps the group-derived name to the v0.4.1 name.
const LEGACY_NAMES: &[(&str, &str)] = &[
    ("ringline_ring_cqe_processed", "ringline_cqe_processed"),
    (
        "ringline_ring_sqe_submit_failures",
        "ringline_sqe_submit_failures",
    ),
];

/// Name and label string for one entry of a metric group.
///
/// An entry with an `op` label becomes `<group>_<op>` (the v0.4.1 naming);
/// other labels are written as Prometheus labels. An entry with no `op`
/// keeps the group name and gets an `idx` label.
fn entry_name(
    group: &str,
    idx: usize,
    meta: &std::collections::HashMap<String, String>,
) -> (String, String) {
    let mut name = match meta.get("op") {
        Some(op) => format!("{}_{}", group, sanitize(op)),
        None => group.to_string(),
    };
    if let Some((_, legacy)) = LEGACY_NAMES.iter().find(|(n, _)| *n == name) {
        name = (*legacy).to_string();
    }
    let mut pairs: Vec<(String, String)> = meta
        .iter()
        .filter(|(k, _)| k.as_str() != "op")
        .map(|(k, v)| (sanitize(k), v.clone()))
        .collect();
    if !meta.contains_key("op") {
        pairs.push(("idx".to_string(), idx.to_string()));
    }
    pairs.sort();
    if pairs.is_empty() {
        return (name, String::new());
    }
    let body: Vec<String> = pairs
        .iter()
        .map(|(k, v)| format!("{}=\"{}\"", k, v.replace('\\', "\\\\").replace('"', "\\\"")))
        .collect();
    (name, format!("{{{}}}", body.join(",")))
}

/// Write a histogram as quantiles plus `_count` and `_sum`.
///
/// `labels` is empty or a `{k="v"}` string from `entry_name`.
fn write_histogram(
    output: &mut String,
    name: &str,
    labels: &str,
    snapshot: &metriken::histogram::Histogram,
) {
    output.push_str(&format!("# TYPE {} histogram\n", name));
    let inner = labels.trim_start_matches('{').trim_end_matches('}');
    let sep = if inner.is_empty() { "" } else { "," };
    let quantiles = [0.5, 0.9, 0.95, 0.99, 0.999, 0.9999];
    if let Ok(Some(results)) = snapshot.quantiles(&quantiles) {
        for (quantile, bucket) in results.entries() {
            output.push_str(&format!(
                "{}{{{}{}quantile=\"{}\"}} {}\n",
                name,
                inner,
                sep,
                quantile.as_f64(),
                bucket.end()
            ));
        }
    }
    let mut count = 0u64;
    let mut sum = 0u64;
    for bucket in snapshot.into_iter() {
        let c = bucket.count();
        count += c;
        // Midpoint of the bucket approximates the sum.
        sum += c * ((bucket.start() + bucket.end()) / 2);
    }
    output.push_str(&format!("{}_count{} {}\n", name, labels, count));
    output.push_str(&format!("{}_sum{} {}\n", name, labels, sum));
}

/// Generate Prometheus-formatted metrics output.
fn generate_prometheus_output(cache_stats_fn: &CacheStatsFn) -> String {
    let mut output = String::with_capacity(4096);

    // Iterate over all registered metrics
    for metric in metriken::metrics().iter() {
        let name = metric.name();

        // Skip metrics with no name
        if name.is_empty() {
            continue;
        }

        let value = match metric.value() {
            Some(v) => v,
            None => continue,
        };

        let prom_name = sanitize(name);

        match value {
            metriken::Value::Counter(v) => {
                output.push_str(&format!("# TYPE {} counter\n", prom_name));
                output.push_str(&format!("{} {}\n", prom_name, v));
            }
            metriken::Value::Gauge(v) => {
                output.push_str(&format!("# TYPE {} gauge\n", prom_name));
                output.push_str(&format!("{} {}\n", prom_name, v));
            }
            metriken::Value::Histogram(h) => {
                if let Some(snapshot) = h.load() {
                    write_histogram(&mut output, &prom_name, "", &snapshot);
                }
            }
            metriken::Value::CounterGroup(g) => {
                for idx in 0..g.entries() {
                    let Some(v) = g.counter_value(idx) else {
                        continue;
                    };
                    let meta = g.load_metadata(idx).unwrap_or_default();
                    let (n, labels) = entry_name(&prom_name, idx, &meta);
                    output.push_str(&format!("# TYPE {} counter\n", n));
                    output.push_str(&format!("{}{} {}\n", n, labels, v));
                }
            }
            metriken::Value::GaugeGroup(g) => {
                for idx in 0..g.entries() {
                    let Some(v) = g.gauge_value(idx) else {
                        continue;
                    };
                    let meta = g.load_metadata(idx).unwrap_or_default();
                    let (n, labels) = entry_name(&prom_name, idx, &meta);
                    output.push_str(&format!("# TYPE {} gauge\n", n));
                    output.push_str(&format!("{}{} {}\n", n, labels, v));
                }
            }
            metriken::Value::HistogramGroup(g) => {
                for idx in 0..g.entries() {
                    let Some(snapshot) = g.load_histogram(idx) else {
                        continue;
                    };
                    let meta = g.load_metadata(idx).unwrap_or_default();
                    let (n, labels) = entry_name(&prom_name, idx, &meta);
                    write_histogram(&mut output, &n, &labels, &snapshot);
                }
            }
            _ => {
                warn_unsupported(name);
                continue;
            }
        }

        // Add empty line between metrics for readability
        output.push('\n');
    }

    // Append cache-internal stats if available
    if let Some(stats_fn) = cache_stats_fn
        && let Some(stats) = stats_fn()
    {
        output.push_str("# TYPE cache_demotions counter\n");
        output.push_str(&format!("cache_demotions {}\n\n", stats.demotions));
        output.push_str("# TYPE cache_demotion_failures counter\n");
        output.push_str(&format!(
            "cache_demotion_failures {}\n\n",
            stats.demotion_failures
        ));
        output.push_str("# TYPE cache_evictions counter\n");
        output.push_str(&format!("cache_evictions {}\n\n", stats.evictions));
    }

    output
}

#[cfg(test)]
mod tests {
    use super::*;
    use metriken::{AtomicHistogram, ShardedCounterGroup, metric};

    #[test]
    fn test_prometheus_name_sanitization() {
        assert_eq!(sanitize("foo.bar-baz"), "foo_bar_baz");
    }

    #[metric(name = "crucibletest/grp")]
    static TEST_GROUP: ShardedCounterGroup = ShardedCounterGroup::new(2);

    #[metric(name = "crucibletest/ring")]
    static TEST_RING: ShardedCounterGroup = ShardedCounterGroup::new(1);

    #[metric(name = "crucibletest/hist")]
    static TEST_HIST: AtomicHistogram = AtomicHistogram::new(4, 16);

    #[test]
    fn counter_group_entries_are_exposed() {
        TEST_GROUP.insert_metadata(0, "op".into(), "accepted".into());
        TEST_GROUP.insert_metadata(1, "op".into(), "closed".into());
        TEST_GROUP.add(0, 7);
        TEST_GROUP.add(1, 3);
        let out = generate_prometheus_output(&None);
        assert!(
            out.contains("# TYPE crucibletest_grp_accepted counter\n"),
            "{out}"
        );
        assert!(out.contains("crucibletest_grp_accepted 7\n"), "{out}");
        assert!(out.contains("crucibletest_grp_closed 3\n"), "{out}");
    }

    #[test]
    fn legacy_names_and_labels() {
        let meta = [("op".to_string(), "cqe_processed".to_string())].into();
        assert_eq!(
            entry_name("ringline_ring", 0, &meta),
            ("ringline_cqe_processed".to_string(), String::new())
        );
        TEST_RING.insert_metadata(0, "kind".into(), "x".into());
        TEST_RING.add(0, 2);
        let out = generate_prometheus_output(&None);
        assert!(
            out.contains("crucibletest_ring{idx=\"0\",kind=\"x\"} 2\n"),
            "{out}"
        );
    }

    #[test]
    fn histogram_is_exposed() {
        for v in [10, 20, 30, 1000] {
            TEST_HIST.increment(v).unwrap();
        }
        let out = generate_prometheus_output(&None);
        assert!(
            out.contains("# TYPE crucibletest_hist histogram\n"),
            "{out}"
        );
        assert!(out.contains("crucibletest_hist{quantile=\"0.5\"}"), "{out}");
        assert!(out.contains("crucibletest_hist_count 4\n"), "{out}");
        assert!(out.contains("crucibletest_hist_sum "), "{out}");
    }

    #[test]
    fn unsupported_is_recorded_once() {
        warn_unsupported("crucibletest/unsupported");
        warn_unsupported("crucibletest/unsupported");
        let g = UNSUPPORTED_LOGGED.lock().unwrap();
        assert!(g.as_ref().unwrap().contains("crucibletest/unsupported"));
    }
}
