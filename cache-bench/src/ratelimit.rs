//! Target request rate shared by all workers, and the per-worker schedule
//! that turns it into due times.
//!
//! The rate is an aggregate across workers. Each worker issues requests on its
//! own absolute schedule at `rate / threads`, so request `n` of a worker is due
//! at `anchor + n * threads / rate` seconds. A worker that falls behind issues
//! the late requests immediately and they keep their original due times, so
//! the time a request spent waiting to be issued shows up in its response
//! time (see `worker.rs`).
//!
//! This replaced a token bucket that started full and held one second of
//! tokens: after a stall the worker drew the missed requests from the bucket
//! in a burst, and nothing recorded that they had been late.

use std::sync::atomic::{AtomicU64, Ordering};

/// Target aggregate rate in requests per second, shared by all workers.
///
/// The rate can be changed while workers run; each worker reads it before
/// every request and re-bases its [`Schedule`] when it changes. A rate of 0
/// means unlimited: workers issue back to back and only service time is
/// measured.
pub struct DynamicRateLimiter {
    target_rate: AtomicU64,
}

impl DynamicRateLimiter {
    /// Create a limiter with the given aggregate rate. 0 means unlimited.
    pub fn new(rate: u64) -> Self {
        Self {
            target_rate: AtomicU64::new(rate),
        }
    }

    /// The current aggregate rate in requests per second. 0 means unlimited.
    #[inline]
    pub fn rate(&self) -> u64 {
        self.target_rate.load(Ordering::Relaxed)
    }

    /// Change the aggregate rate. Workers pick it up before their next
    /// request; see [`Schedule::set_rate`] for what happens to the schedule.
    ///
    /// Nothing in the binary changes the rate after start today; this is the
    /// entry point for anything that does (a saturation search, a test).
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn set_rate(&self, rate: u64) {
        self.target_rate.store(rate, Ordering::Relaxed);
    }
}

/// One worker's absolute request schedule.
///
/// Due times are computed from an anchor and a request index rather than by
/// adding an interval to the previous due time, so rounding does not
/// accumulate over a long run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Schedule {
    /// Due time of request 0 since the last re-base, in clock nanoseconds.
    anchor_ns: u64,
    /// Index of the next request to issue, counted from `anchor_ns`.
    n: u64,
    /// Aggregate rate across all workers, requests per second. Never 0.
    rate: u64,
    /// Number of workers sharing `rate`. Never 0.
    threads: u64,
}

impl Schedule {
    /// Start a schedule whose first request is due at `now_ns`.
    ///
    /// `rate` is the aggregate rate; this worker's share is `rate / threads`.
    pub fn new(now_ns: u64, rate: u64, threads: usize) -> Self {
        assert!(rate > 0, "a schedule needs a non-zero rate");
        Self {
            anchor_ns: now_ns,
            n: 0,
            rate,
            threads: threads.max(1) as u64,
        }
    }

    /// Due time of the next request to issue.
    #[inline]
    pub fn next_due_ns(&self) -> u64 {
        let offset = self.n as u128 * self.threads as u128 * 1_000_000_000 / self.rate as u128;
        self.anchor_ns
            .saturating_add(offset.min(u64::MAX as u128) as u64)
    }

    /// Mark the next request as issued.
    #[inline]
    pub fn advance(&mut self) {
        self.n += 1;
    }

    /// Change the rate without moving the next request's due time.
    ///
    /// The next unissued request keeps the due time it had under the old
    /// rate, and the requests after it are spaced at the new rate from there.
    /// Requests already due stay due: a worker that is behind when the rate
    /// changes keeps its backlog, and its lag is not reset. Lowering the rate
    /// does not forgive late requests, and raising it does not pull the next
    /// request earlier.
    pub fn set_rate(&mut self, rate: u64) {
        assert!(rate > 0, "a schedule needs a non-zero rate");
        if rate == self.rate {
            return;
        }
        self.anchor_ns = self.next_due_ns();
        self.n = 0;
        self.rate = rate;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rate_change_is_visible_to_readers() {
        let rl = DynamicRateLimiter::new(1000);
        assert_eq!(rl.rate(), 1000);
        rl.set_rate(0);
        assert_eq!(rl.rate(), 0);
    }

    #[test]
    fn due_times_are_absolute_and_split_across_threads() {
        // 1000/s across 4 threads: each worker is due every 4 ms.
        let mut s = Schedule::new(5_000, 1000, 4);
        let mut dues = Vec::new();
        for _ in 0..4 {
            dues.push(s.next_due_ns());
            s.advance();
        }
        assert_eq!(dues, [5_000, 4_005_000, 8_005_000, 12_005_000]);
    }

    #[test]
    fn due_times_do_not_drift_with_uneven_intervals() {
        // 3/s on one thread: the interval is 333_333_333.3 ns. Summing a
        // truncated interval would lose 1 ns per request; the absolute
        // formula lands on exactly 1 s every third request.
        let mut s = Schedule::new(0, 3, 1);
        for _ in 0..3_000 {
            s.advance();
        }
        assert_eq!(s.next_due_ns(), 1_000_000_000_000);
    }

    #[test]
    fn rate_change_keeps_the_next_due_time_and_respaces_after_it() {
        let mut s = Schedule::new(0, 1000, 1); // 1 ms apart
        for _ in 0..10 {
            s.advance();
        }
        assert_eq!(s.next_due_ns(), 10_000_000);

        s.set_rate(100); // 10 ms apart from here
        assert_eq!(s.next_due_ns(), 10_000_000);
        s.advance();
        assert_eq!(s.next_due_ns(), 20_000_000);

        s.set_rate(2000); // 0.5 ms apart from here
        assert_eq!(s.next_due_ns(), 20_000_000);
        s.advance();
        assert_eq!(s.next_due_ns(), 20_500_000);
    }

    #[test]
    fn setting_the_same_rate_changes_nothing() {
        let mut s = Schedule::new(7, 1000, 2);
        s.advance();
        let before = s;
        s.set_rate(1000);
        assert_eq!(s, before);
    }
}
