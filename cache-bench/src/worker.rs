//! Worker thread for in-process cache benchmarking.

use crate::config::{Config, OnHit};
use crate::keygen::KeySource;
use crate::metrics;
use crate::ratelimit::{DynamicRateLimiter, Schedule};

use cache_core::Cache;
use rand::prelude::*;
use rand_xoshiro::Xoshiro256PlusPlus;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::time::Instant;

/// Test phase, controlled by main thread and read by workers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Phase {
    /// Prefill phase — write each key exactly once.
    Prefill = 0,
    /// Warmup phase — run workload but don't record metrics.
    Warmup = 1,
    /// Main measurement phase — record metrics.
    Running = 2,
    /// Stop phase — workers should exit.
    Stop = 3,
}

impl Phase {
    #[inline]
    pub fn from_u8(v: u8) -> Self {
        match v {
            0 => Phase::Prefill,
            1 => Phase::Warmup,
            2 => Phase::Running,
            _ => Phase::Stop,
        }
    }
}

/// Shared state between main thread and workers.
pub struct SharedState {
    phase: AtomicU8,
    prefill_complete: AtomicUsize,
}

impl SharedState {
    pub fn new() -> Self {
        Self {
            phase: AtomicU8::new(Phase::Prefill as u8),
            prefill_complete: AtomicUsize::new(0),
        }
    }

    #[inline]
    pub fn phase(&self) -> Phase {
        Phase::from_u8(self.phase.load(Ordering::Acquire))
    }

    pub fn set_phase(&self, phase: Phase) {
        self.phase.store(phase as u8, Ordering::Release);
    }

    pub fn mark_prefill_complete(&self) {
        self.prefill_complete.fetch_add(1, Ordering::Release);
    }

    pub fn prefill_complete_count(&self) -> usize {
        self.prefill_complete.load(Ordering::Acquire)
    }
}

/// Time source for the worker's schedule and latency measurements.
///
/// The binary uses [`MonotonicClock`]. Tests use a clock they advance by hand,
/// so a stall of a known length can be injected without depending on how fast
/// the machine running the test is.
pub trait Clock {
    /// Nanoseconds since an arbitrary fixed origin. Must not go backwards.
    fn now_ns(&self) -> u64;

    /// Called when the next request is not yet due at `due_ns`. The worker
    /// re-checks the phase and the clock after this returns.
    fn idle_until(&self, due_ns: u64);
}

/// Wall-clock [`Clock`] backed by [`Instant`].
pub struct MonotonicClock {
    origin: Instant,
}

impl MonotonicClock {
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl Clock for MonotonicClock {
    #[inline]
    fn now_ns(&self) -> u64 {
        self.origin.elapsed().as_nanos() as u64
    }

    #[inline]
    fn idle_until(&self, _due_ns: u64) {
        std::hint::spin_loop();
    }
}

/// Run a single worker thread.
///
/// With a rate, requests follow an absolute [`Schedule`] at this worker's share
/// of the rate, and each operation records both service time (operation start
/// to end) and response time (scheduled start to end). Without one, requests
/// are issued back to back and only service time is recorded.
pub fn run_worker<C: Cache>(
    id: usize,
    config: &Config,
    cache: &Arc<C>,
    shared: &SharedState,
    ratelimiter: Option<&DynamicRateLimiter>,
    prefill_range: Option<std::ops::Range<usize>>,
) {
    run_worker_with(
        id,
        config,
        cache,
        shared,
        ratelimiter,
        prefill_range,
        &MonotonicClock::new(),
        &metrics::Recorder::global(),
    );
}

#[allow(clippy::too_many_arguments)]
fn run_worker_with<C: Cache, K: Clock>(
    id: usize,
    config: &Config,
    cache: &Arc<C>,
    shared: &SharedState,
    ratelimiter: Option<&DynamicRateLimiter>,
    prefill_range: Option<std::ops::Range<usize>>,
    clock: &K,
    recorder: &metrics::Recorder<'_>,
) {
    // Set this thread's shard ID for metrics
    metrics::set_thread_shard(id);

    let key_len = config.workload.keyspace.length;
    let key_source = KeySource::new(&config.workload.keyspace);
    let on_hit = config.workload.values.on_hit;
    let value_len = config.workload.values.length;
    let get_threshold = config.workload.commands.get;
    let set_threshold = get_threshold + config.workload.commands.set;
    let threads = config.general.threads;

    // Pre-allocate buffers
    let mut key_buf = vec![0u8; key_len];
    let mut value_buf = vec![0u8; value_len];

    // Initialize RNG
    let mut rng = Xoshiro256PlusPlus::seed_from_u64(42 + id as u64);

    // Fill value buffer with random data
    rng.fill_bytes(&mut value_buf);

    // Prefill phase
    if let Some(range) = prefill_range {
        for key_id in range {
            write_key(&mut key_buf, key_id);
            let _ = cache.set(&key_buf, &value_buf, None);
        }
    }
    shared.mark_prefill_complete();

    // Built on the first request after prefill, so the time spent waiting for
    // other workers to finish prefill is not counted as lag.
    let mut schedule: Option<Schedule> = None;

    // Command roll of the request that is generated and not yet issued. Its
    // key is in `key_buf` and, for a SET, its value in `value_buf`. Generating
    // a request before waiting for its due time keeps that work out of its
    // response time when the worker is on schedule.
    let mut pending: Option<u8> = None;

    // Main loop
    loop {
        let phase = shared.phase();
        match phase {
            Phase::Prefill => {
                // Wait for all workers to finish prefill
                std::hint::spin_loop();
                continue;
            }
            Phase::Stop => break,
            Phase::Warmup | Phase::Running => {}
        }

        let roll = pending.unwrap_or_else(|| {
            let key_id = key_source.next(&mut rng);
            write_key(&mut key_buf, key_id);
            let roll: u8 = rng.random_range(0..100);
            if (get_threshold..set_threshold).contains(&roll) {
                // Regenerate the value for variety.
                rng.fill_bytes(&mut value_buf);
            }
            roll
        });
        pending = Some(roll);

        // Scheduling. The rate is re-read every request so a change made
        // through the limiter applies from the next request; see
        // `Schedule::set_rate`. A change to 0 drops the schedule, and a change
        // from 0 starts a new one due now.
        let rate = ratelimiter.map_or(0, DynamicRateLimiter::rate);
        schedule = match (schedule, rate) {
            (_, 0) => None,
            (None, rate) => Some(Schedule::new(clock.now_ns(), rate, threads, id)),
            (Some(mut s), rate) => {
                s.set_rate(rate);
                Some(s)
            }
        };
        let due_ns = match &schedule {
            Some(s) => {
                let due = s.next_due_ns();
                if clock.now_ns() < due {
                    clock.idle_until(due);
                    continue;
                }
                Some(due)
            }
            None => None,
        };
        // A late request is issued now and keeps its due time.
        if let Some(s) = schedule.as_mut() {
            s.advance();
        }
        pending = None;

        let recording = phase == Phase::Running;

        if roll < get_threshold {
            // GET
            let (hit, start, end) = get_value(clock, cache.as_ref(), &key_buf, on_hit);

            if recording {
                metrics::GET_COUNT.increment();
                metrics::COMPLETED_COUNT.increment();
                if hit {
                    metrics::CACHE_HITS.increment();
                } else {
                    metrics::CACHE_MISSES.increment();
                }
                recorder.record(&recorder.get, due_ns, start, end);
            }
        } else if roll < set_threshold {
            // SET
            let start = clock.now_ns();
            let result = cache.set(&key_buf, &value_buf, None);
            let end = clock.now_ns();

            if recording {
                metrics::SET_COUNT.increment();
                metrics::COMPLETED_COUNT.increment();
                if result.is_err() {
                    metrics::SET_ERRORS.increment();
                }
                recorder.record(&recorder.set, due_ns, start, end);
            }
        } else {
            // DELETE
            let start = clock.now_ns();
            cache.delete(&key_buf);
            let end = clock.now_ns();

            if recording {
                metrics::DELETE_COUNT.increment();
                metrics::COMPLETED_COUNT.increment();
                recorder.record(&recorder.delete, due_ns, start, end);
            }
        }
    }

    if let Some(s) = &schedule {
        recorder
            .not_issued
            .fetch_add(s.overdue(clock.now_ns()), Ordering::Relaxed);
    }
}

/// Sum every byte of `value`, eight at a time. The result goes to
/// `black_box` so the loads are not removed.
#[inline]
fn checksum(value: &[u8]) -> u64 {
    let (chunks, rest) = value.as_chunks::<8>();
    let mut sum = 0u64;
    for c in chunks {
        sum = sum.wrapping_add(u64::from_le_bytes(*c));
    }
    for &b in rest {
        sum = sum.wrapping_add(b as u64);
    }
    sum
}

/// One GET. Returns whether it hit, and the start and end of the lookup on
/// `clock`.
///
/// With `OnHit::None` the lookup ends when `with_value` returns. With
/// `OnHit::Read` a hit ends it on entry to the closure, before the value is
/// read, so the interval also leaves out the release of the item reference.
/// A miss ends at the return of `with_value` in both.
#[inline]
fn get_value<C: Cache, K: Clock>(
    clock: &K,
    cache: &C,
    key: &[u8],
    on_hit: OnHit,
) -> (bool, u64, u64) {
    get_value_with(clock, cache, key, on_hit, |sum| {
        std::hint::black_box(sum);
    })
}

/// `get_value` with the checksum handed to `sink` instead of `black_box`.
#[inline]
fn get_value_with<C: Cache, K: Clock>(
    clock: &K,
    cache: &C,
    key: &[u8],
    on_hit: OnHit,
    sink: impl FnOnce(u64),
) -> (bool, u64, u64) {
    let start = clock.now_ns();
    let found = match on_hit {
        OnHit::None => {
            let hit = cache.with_value(key, |_| ()).is_some();
            return (hit, start, clock.now_ns());
        }
        OnHit::Read => cache.with_value(key, |v| {
            let found = clock.now_ns();
            sink(checksum(v));
            found
        }),
    };
    match found {
        Some(found) => (true, start, found),
        None => (false, start, clock.now_ns()),
    }
}

/// Write a numeric key ID into the buffer as hex.
fn write_key(buf: &mut [u8], id: usize) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut n = id;
    for byte in buf.iter_mut().rev() {
        *byte = HEX[n & 0xf];
        n >>= 4;
    }
}

#[cfg(test)]
mod tests {
    //! These tests drive `run_worker_with` with a clock the test controls, so
    //! the stall is an exact number of nanoseconds and the result does not
    //! depend on how busy the machine running the test is.

    use super::*;
    use cache_core::{CacheError, OwnedGuard, ValueRef};
    use metriken::AtomicCounterHistogram;
    use std::sync::atomic::AtomicU64;
    use std::time::Duration;

    const MS: u64 = 1_000_000;

    /// A clock that moves only when the stub cache stalls or the worker idles
    /// until its next request is due.
    struct TestClock(Arc<AtomicU64>);

    impl Clock for TestClock {
        fn now_ns(&self) -> u64 {
            self.0.load(Ordering::Relaxed)
        }

        fn idle_until(&self, due_ns: u64) {
            self.0.fetch_max(due_ns, Ordering::Relaxed);
        }
    }

    /// A cache whose operations take no time, except operation number
    /// `stall_at` (1-based), which advances the clock by `stall_ns`. At that
    /// operation it can also change the shared rate. It stops the worker
    /// after `stop_after` operations.
    struct StallingCache {
        clock: Arc<AtomicU64>,
        shared: Arc<SharedState>,
        limiter: Option<Arc<DynamicRateLimiter>>,
        ops: AtomicU64,
        stall_at: u64,
        stall_ns: u64,
        rate_at_stall: Option<u64>,
        run_at_stall: bool,
        /// A GET hits, and releasing the item takes this long. `None` misses.
        hit_release_ns: Option<u64>,
        stop_after: u64,
    }

    impl StallingCache {
        fn op(&self) {
            let n = self.ops.fetch_add(1, Ordering::Relaxed) + 1;
            if n == self.stall_at {
                self.clock.fetch_add(self.stall_ns, Ordering::Relaxed);
                if let (Some(rl), Some(rate)) = (&self.limiter, self.rate_at_stall) {
                    rl.set_rate(rate);
                }
                if self.run_at_stall {
                    self.shared.set_phase(Phase::Running);
                }
            }
            if n == self.stop_after {
                self.shared.set_phase(Phase::Stop);
            }
        }
    }

    impl Cache for StallingCache {
        fn get(&self, _key: &[u8]) -> Option<OwnedGuard> {
            self.op();
            None
        }

        fn with_value<F, R>(&self, _key: &[u8], f: F) -> Option<R>
        where
            F: FnOnce(&[u8]) -> R,
        {
            self.op();
            let release_ns = self.hit_release_ns?;
            let r = f(b"value");
            self.clock.fetch_add(release_ns, Ordering::Relaxed);
            Some(r)
        }

        fn get_value_ref(&self, _key: &[u8]) -> Option<ValueRef> {
            self.op();
            None
        }

        fn set(
            &self,
            _key: &[u8],
            _value: &[u8],
            _ttl: Option<Duration>,
        ) -> Result<(), CacheError> {
            self.op();
            Ok(())
        }

        fn delete(&self, _key: &[u8]) -> bool {
            self.op();
            false
        }

        fn contains(&self, _key: &[u8]) -> bool {
            false
        }

        fn flush(&self) {}
    }

    struct Pair {
        service: AtomicCounterHistogram,
        response: AtomicCounterHistogram,
    }

    impl Default for Pair {
        fn default() -> Self {
            Self {
                service: AtomicCounterHistogram::new(7, 64),
                response: AtomicCounterHistogram::new(7, 64),
            }
        }
    }

    /// Histograms owned by one test, so parallel tests do not share them.
    #[derive(Default)]
    struct Hists {
        get: Pair,
        set: Pair,
        delete: Pair,
        all: Pair,
        max_lag_ns: AtomicU64,
        not_issued: AtomicU64,
    }

    impl Hists {
        fn recorder(&self) -> metrics::Recorder<'_> {
            fn op(h: &Pair) -> metrics::OpLatency<'_> {
                metrics::OpLatency {
                    service: &h.service,
                    response: &h.response,
                }
            }
            metrics::Recorder {
                get: op(&self.get),
                set: op(&self.set),
                delete: op(&self.delete),
                all: op(&self.all),
                max_lag_ns: &self.max_lag_ns,
                not_issued: &self.not_issued,
            }
        }
    }

    /// Samples at or above `ns`.
    fn at_least(hist: &AtomicCounterHistogram, ns: u64) -> u64 {
        hist.load()
            .map(|h| {
                h.iter()
                    .filter(|b| b.start() >= ns)
                    .map(|b| b.count())
                    .sum()
            })
            .unwrap_or(0)
    }

    fn total(hist: &AtomicCounterHistogram) -> u64 {
        at_least(hist, 0)
    }

    fn config() -> Config {
        Config::from_toml(
            r#"
[general]
duration = "1s"
warmup = "0s"
threads = 1

[cache]
backend = "segment"
policy = "fifo"
heap_size = "16MB"
segment_size = "256KB"
hashtable_power = 16

[workload]
rate_limit = 1000

[workload.keyspace]
length = 16
count = 1000

[workload.values]
length = 64

[workload.commands]
get = 50
set = 40
delete = 10
"#,
        )
        .expect("parse")
    }

    /// Run one worker to completion against a `StallingCache` and return its
    /// histograms. `rate` of 0 runs without a limiter.
    fn run(rate: u64, stall_at: u64, stall_ns: u64, rate_at_stall: Option<u64>) -> Hists {
        let h = run_from(Phase::Running, rate, stall_at, stall_ns, rate_at_stall);
        assert_eq!(total(&h.all.service), 200);
        h
    }

    /// As `run`, starting in `phase`. A run that starts in `Warmup` moves to
    /// `Running` during the stalled operation.
    fn run_from(
        phase: Phase,
        rate: u64,
        stall_at: u64,
        stall_ns: u64,
        rate_at_stall: Option<u64>,
    ) -> Hists {
        let config = config();
        let clock = Arc::new(AtomicU64::new(0));
        let shared = Arc::new(SharedState::new());
        shared.set_phase(phase);
        let limiter = (rate > 0).then(|| Arc::new(DynamicRateLimiter::new(rate)));
        let cache = Arc::new(StallingCache {
            clock: clock.clone(),
            shared: shared.clone(),
            limiter: limiter.clone(),
            ops: AtomicU64::new(0),
            stall_at,
            stall_ns,
            rate_at_stall,
            run_at_stall: phase == Phase::Warmup,
            hit_release_ns: None,
            stop_after: 200,
        });
        let hists = Hists::default();
        run_worker_with(
            0,
            &config,
            &cache,
            &shared,
            limiter.as_deref(),
            None,
            &TestClock(clock),
            &hists.recorder(),
        );
        hists
    }

    #[test]
    fn a_stall_at_a_fixed_rate_shows_in_response_time_for_every_request_due_during_it() {
        // 1000/s on one worker: request k is due at k ms. Request 9 starts at
        // 9 ms and stalls for 50 ms, ending at 59 ms. Requests 10..=58 were
        // due during the stall and are issued at 59 ms, so their response
        // times are 49 ms down to 1 ms. Request 59 is due at 59 ms and is on
        // time.
        let h = run(1000, 10, 50 * MS, None);

        assert_eq!(
            at_least(&h.all.service, MS / 2),
            1,
            "service time should show the stall once"
        );
        assert_eq!(
            at_least(&h.all.response, MS / 2),
            50,
            "response time should cover the stalled request and the 49 due during it"
        );
        // The 50 ms and 49 ms samples. Buckets are under 1% wide, so a
        // threshold halfway to 48 ms separates them.
        assert_eq!(at_least(&h.all.response, 48 * MS + MS / 2), 2);
        assert_eq!(total(&h.all.response), 200);
        assert_eq!(h.max_lag_ns.load(Ordering::Relaxed), 49 * MS);

        // The per-operation histograms split the same samples.
        let per_op = |pick: fn(&Pair) -> &AtomicCounterHistogram| {
            at_least(pick(&h.get), MS / 2)
                + at_least(pick(&h.set), MS / 2)
                + at_least(pick(&h.delete), MS / 2)
        };
        assert_eq!(per_op(|p| &p.service), 1);
        assert_eq!(per_op(|p| &p.response), 50);
    }

    #[test]
    fn without_a_rate_only_service_time_is_recorded() {
        let h = run(0, 10, 50 * MS, None);

        assert_eq!(at_least(&h.all.service, MS / 2), 1);
        assert_eq!(total(&h.all.response), 0);
        assert_eq!(total(&h.get.response), 0);
        assert_eq!(h.max_lag_ns.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn a_rate_change_while_behind_keeps_the_next_due_time_and_respaces_the_backlog() {
        // As above, but the stalled operation also lowers the rate to 100/s.
        // Request 10 keeps its due time of 10 ms; after it requests are 10 ms
        // apart, due at 20, 30, 40, 50, 60 ms. The worker resumes at 59 ms, so
        // requests 10..=14 (due 10..=50 ms) are late and request 15 is not.
        let h = run(1000, 10, 50 * MS, Some(100));

        assert_eq!(at_least(&h.all.service, MS / 2), 1);
        assert_eq!(at_least(&h.all.response, MS / 2), 6);
        assert_eq!(h.max_lag_ns.load(Ordering::Relaxed), 49 * MS);
    }

    #[test]
    fn warmup_operations_are_not_recorded_and_their_backlog_is() {
        // Operations 1..=10 run in warmup and the 10th stalls for 50 ms. The
        // 49 requests due during the stall are issued in the running phase.
        let h = run_from(Phase::Warmup, 1000, 10, 50 * MS, None);

        assert_eq!(total(&h.all.service), 190);
        assert_eq!(at_least(&h.all.service, MS / 2), 0);
        assert_eq!(total(&h.all.response), 190);
        assert_eq!(at_least(&h.all.response, MS / 2), 49);
    }

    #[test]
    fn requests_due_and_not_issued_when_the_run_ends_are_counted() {
        // Operation 200 is due at 199 ms and stalls for 50 ms; the run stops
        // at 249 ms with requests 200..=249 due.
        let h = run(1000, 200, 50 * MS, None);

        assert_eq!(total(&h.all.response), 200);
        assert_eq!(h.not_issued.load(Ordering::Relaxed), 50);
    }

    #[test]
    fn a_rate_change_from_zero_starts_a_schedule_due_now() {
        // 9 operations at time 0 with no schedule; the 10th takes 50 ms and
        // sets 1000/s. The next request is due when it ends, so none is late.
        let config = config();
        let clock = Arc::new(AtomicU64::new(0));
        let shared = Arc::new(SharedState::new());
        shared.set_phase(Phase::Running);
        let limiter = Arc::new(DynamicRateLimiter::new(0));
        let cache = Arc::new(StallingCache {
            clock: clock.clone(),
            shared: shared.clone(),
            limiter: Some(limiter.clone()),
            ops: AtomicU64::new(0),
            stall_at: 10,
            stall_ns: 50 * MS,
            rate_at_stall: Some(1000),
            run_at_stall: false,
            hit_release_ns: None,
            stop_after: 200,
        });
        let h = Hists::default();
        run_worker_with(
            0,
            &config,
            &cache,
            &shared,
            Some(&limiter),
            None,
            &TestClock(clock.clone()),
            &h.recorder(),
        );

        assert_eq!(total(&h.all.response), 190);
        assert_eq!(h.max_lag_ns.load(Ordering::Relaxed), 0);
        // 190 requests 1 ms apart, the first at 50 ms.
        assert_eq!(clock.load(Ordering::Relaxed), 239 * MS);
    }

    #[test]
    fn a_rate_change_to_zero_stops_recording_response_time() {
        // The stalled operation (request 9) is recorded against its schedule;
        // from request 10 there is no schedule, so the 190 requests after it
        // record service time only.
        let h = run(1000, 10, 50 * MS, Some(0));

        assert_eq!(total(&h.all.response), 10);
        assert_eq!(at_least(&h.all.response, MS / 2), 1);
        assert_eq!(h.max_lag_ns.load(Ordering::Relaxed), 0);
    }

    /// Three GET hits at 1000/s, each followed by 50 ms in which the cache
    /// releases the item.
    fn run_hits(on_hit: OnHit) -> Hists {
        let mut config = config();
        config.workload.commands.get = 100;
        config.workload.commands.set = 0;
        config.workload.commands.delete = 0;
        config.workload.values.on_hit = on_hit;
        let clock = Arc::new(AtomicU64::new(0));
        let shared = Arc::new(SharedState::new());
        shared.set_phase(Phase::Running);
        let limiter = DynamicRateLimiter::new(1000);
        let cache = Arc::new(StallingCache {
            clock: clock.clone(),
            shared: shared.clone(),
            limiter: None,
            ops: AtomicU64::new(0),
            stall_at: 0,
            stall_ns: 0,
            rate_at_stall: None,
            run_at_stall: false,
            hit_release_ns: Some(50 * MS),
            stop_after: 3,
        });
        let h = Hists::default();
        run_worker_with(
            0,
            &config,
            &cache,
            &shared,
            Some(&limiter),
            None,
            &TestClock(clock),
            &h.recorder(),
        );
        assert_eq!(total(&h.get.service), 3);
        h
    }

    #[test]
    fn read_mode_ends_a_hit_at_the_value_and_delays_the_next_request() {
        // Requests are due at 0, 1 and 2 ms and start at 0, 50 and 100 ms.
        // A hit ends at the value, so service time is 0 and response time is
        // 0, 49 and 98 ms.
        let h = run_hits(OnHit::Read);
        assert_eq!(at_least(&h.get.service, 1), 0);
        assert_eq!(at_least(&h.get.response, MS), 2);
        assert_eq!(at_least(&h.get.response, 60 * MS), 1);

        // The call returns 50 ms later, so service time is 50 ms and response
        // time is 50, 99 and 148 ms.
        let h = run_hits(OnHit::None);
        assert_eq!(at_least(&h.get.service, 49 * MS), 3);
        assert_eq!(at_least(&h.get.response, 49 * MS), 3);
        assert_eq!(at_least(&h.get.response, 120 * MS), 1);
    }

    fn heap() -> heap_cache::HeapCache {
        heap_cache::HeapCache::builder()
            .memory_limit(16 << 20)
            .hashtable_power(12)
            .build()
            .expect("heap cache")
    }

    #[test]
    fn checksum_covers_every_byte() {
        for len in 0..40usize {
            let v: Vec<u8> = (0..len).map(|i| (i * 7 + 1) as u8).collect();
            let base = checksum(&v);
            for i in 0..len {
                let mut w = v.clone();
                w[i] ^= 0x80;
                assert_ne!(checksum(&w), base, "len {len}: byte {i} not read");
            }
        }
    }

    #[test]
    fn read_mode_consumes_whole_value() {
        let cache = heap();
        let clock = MonotonicClock::new();
        // 61 bytes: not a multiple of 8, so the tail path is exercised.
        let value: Vec<u8> = (0..61u8)
            .map(|i| i.wrapping_mul(3).wrapping_add(5))
            .collect();
        cache.set(b"key", &value, None).unwrap();

        let mut got = None;
        let (hit, ..) = get_value_with(&clock, &cache, b"key", OnHit::Read, |s| got = Some(s));
        assert!(hit);
        assert_eq!(got, Some(checksum(&value)));
    }

    #[test]
    fn read_mode_latency_excludes_the_read() {
        let cache = heap();
        cache.set(b"key", b"value", None).unwrap();
        let time = Arc::new(AtomicU64::new(7));
        let clock = TestClock(time.clone());
        // Reading the value takes 50 ms on the test clock.
        let got = get_value_with(&clock, &cache, b"key", OnHit::Read, |_| {
            time.fetch_add(50 * MS, Ordering::Relaxed);
        });
        assert_eq!(got, (true, 7, 7));
        assert_eq!(clock.now_ns(), 7 + 50 * MS);
    }

    #[test]
    fn none_mode_does_not_read_and_miss_is_a_miss() {
        let cache = heap();
        let clock = MonotonicClock::new();
        cache.set(b"key", b"value", None).unwrap();
        let mut called = false;
        let (hit, ..) = get_value_with(&clock, &cache, b"key", OnHit::None, |_| called = true);
        assert!(hit && !called);
        let (hit, ..) = get_value_with(&clock, &cache, b"absent", OnHit::Read, |_| called = true);
        assert!(!hit && !called);
    }
}
