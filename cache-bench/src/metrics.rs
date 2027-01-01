//! Cache benchmark metrics using sharded counters.

pub use metrics::set_thread_shard;
use metrics::{Counter, CounterGroup};
use metriken::{AtomicCounterHistogram, metric};
use std::sync::atomic::{AtomicU64, Ordering};

// Counter groups
static OPS: CounterGroup = CounterGroup::new();
static CACHE: CounterGroup = CounterGroup::new();

/// Counter slot indices for operation metrics.
pub mod ops {
    pub const GET: usize = 0;
    pub const SET: usize = 1;
    pub const DELETE: usize = 2;
    pub const COMPLETED: usize = 3;
    pub const SET_ERRORS: usize = 4;
}

/// Counter slot indices for cache metrics.
pub mod cache {
    pub const HITS: usize = 0;
    pub const MISSES: usize = 1;
}

// Operation counters
#[metric(name = "get_count", description = "Total GET operations")]
pub static GET_COUNT: Counter = Counter::new(&OPS, ops::GET);

#[metric(name = "set_count", description = "Total SET operations")]
pub static SET_COUNT: Counter = Counter::new(&OPS, ops::SET);

#[metric(name = "delete_count", description = "Total DELETE operations")]
pub static DELETE_COUNT: Counter = Counter::new(&OPS, ops::DELETE);

#[metric(name = "completed_count", description = "Total completed operations")]
pub static COMPLETED_COUNT: Counter = Counter::new(&OPS, ops::COMPLETED);

#[metric(name = "set_errors", description = "Total SET errors")]
pub static SET_ERRORS: Counter = Counter::new(&OPS, ops::SET_ERRORS);

// Cache counters
#[metric(name = "cache_hits", description = "Total cache hits")]
pub static CACHE_HITS: Counter = Counter::new(&CACHE, cache::HITS);

#[metric(name = "cache_misses", description = "Total cache misses")]
pub static CACHE_MISSES: Counter = Counter::new(&CACHE, cache::MISSES);

// Latency histograms.
//
// Service time: from the moment the operation starts to its end. This is what
// a closed-loop run measures, and the only latency a run without a rate has.
//
// Response time: from the request's scheduled start to its end. Recorded only
// when a rate is set. A request issued late because the worker was busy with
// an earlier one carries that wait here, so a stall shows as many slow
// samples rather than one (coordinated omission).

#[metric(
    name = "all_service_latency",
    description = "Service time, all operations: operation start to end (nanoseconds)"
)]
pub static ALL_SERVICE_LATENCY: AtomicCounterHistogram = AtomicCounterHistogram::new(7, 64);

#[metric(
    name = "get_service_latency",
    description = "GET service time: operation start to end (nanoseconds)"
)]
pub static GET_SERVICE_LATENCY: AtomicCounterHistogram = AtomicCounterHistogram::new(7, 64);

#[metric(
    name = "set_service_latency",
    description = "SET service time: operation start to end (nanoseconds)"
)]
pub static SET_SERVICE_LATENCY: AtomicCounterHistogram = AtomicCounterHistogram::new(7, 64);

#[metric(
    name = "delete_service_latency",
    description = "DELETE service time: operation start to end (nanoseconds)"
)]
pub static DELETE_SERVICE_LATENCY: AtomicCounterHistogram = AtomicCounterHistogram::new(7, 64);

#[metric(
    name = "all_response_latency",
    description = "Response time, all operations: scheduled start to end (nanoseconds)"
)]
pub static ALL_RESPONSE_LATENCY: AtomicCounterHistogram = AtomicCounterHistogram::new(7, 64);

#[metric(
    name = "get_response_latency",
    description = "GET response time: scheduled start to end (nanoseconds)"
)]
pub static GET_RESPONSE_LATENCY: AtomicCounterHistogram = AtomicCounterHistogram::new(7, 64);

#[metric(
    name = "set_response_latency",
    description = "SET response time: scheduled start to end (nanoseconds)"
)]
pub static SET_RESPONSE_LATENCY: AtomicCounterHistogram = AtomicCounterHistogram::new(7, 64);

#[metric(
    name = "delete_response_latency",
    description = "DELETE response time: scheduled start to end (nanoseconds)"
)]
pub static DELETE_RESPONSE_LATENCY: AtomicCounterHistogram = AtomicCounterHistogram::new(7, 64);

/// Largest lag of any request in the measured phase, in nanoseconds: how long
/// after its scheduled start a request was issued. Non-zero only with a rate.
pub static MAX_LAG_NS: AtomicU64 = AtomicU64::new(0);

/// Requests that were due when the run ended and were never issued. They are in
/// no histogram.
pub static NOT_ISSUED: AtomicU64 = AtomicU64::new(0);

/// Service and response histograms for one operation type.
pub struct OpLatency<'a> {
    pub service: &'a AtomicCounterHistogram,
    pub response: &'a AtomicCounterHistogram,
}

/// Where a worker records latency. The binary uses [`Recorder::global`]; tests
/// pass their own histograms so parallel tests do not share state.
pub struct Recorder<'a> {
    pub get: OpLatency<'a>,
    pub set: OpLatency<'a>,
    pub delete: OpLatency<'a>,
    pub all: OpLatency<'a>,
    pub max_lag_ns: &'a AtomicU64,
    pub not_issued: &'a AtomicU64,
}

impl Recorder<'static> {
    pub fn global() -> Self {
        Self {
            get: OpLatency {
                service: &GET_SERVICE_LATENCY,
                response: &GET_RESPONSE_LATENCY,
            },
            set: OpLatency {
                service: &SET_SERVICE_LATENCY,
                response: &SET_RESPONSE_LATENCY,
            },
            delete: OpLatency {
                service: &DELETE_SERVICE_LATENCY,
                response: &DELETE_RESPONSE_LATENCY,
            },
            all: OpLatency {
                service: &ALL_SERVICE_LATENCY,
                response: &ALL_RESPONSE_LATENCY,
            },
            max_lag_ns: &MAX_LAG_NS,
            not_issued: &NOT_ISSUED,
        }
    }
}

impl Recorder<'_> {
    /// Record one operation. `due_ns` is the scheduled start, `None` without a
    /// rate; `start_ns` and `end_ns` bracket the operation. All three are on
    /// the same clock.
    #[inline]
    pub fn record(&self, op: &OpLatency<'_>, due_ns: Option<u64>, start_ns: u64, end_ns: u64) {
        let service = end_ns.saturating_sub(start_ns);
        let _ = op.service.increment(service);
        let _ = self.all.service.increment(service);
        if let Some(due) = due_ns {
            let response = end_ns.saturating_sub(due);
            let _ = op.response.increment(response);
            let _ = self.all.response.increment(response);
            self.max_lag_ns
                .fetch_max(start_ns.saturating_sub(due), Ordering::Relaxed);
        }
    }
}
