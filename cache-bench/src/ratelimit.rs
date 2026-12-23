//! Target request rate shared by all workers, and the per-worker schedule
//! that turns it into due times.
//!
//! The rate is an aggregate across workers. Each worker issues requests on its
//! own absolute schedule at `rate / threads`, so request `n` of a worker is due
//! at `anchor + n * threads / rate` seconds. A worker that falls behind issues
//! the late requests immediately and they keep their original due times, so
//! the time a request spent waiting to be issued shows up in its response
//! time (see `worker.rs`). Worker `id` starts `id / rate` seconds after the
//! first, so the workers' requests interleave at the aggregate rate.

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
    /// Start the schedule of worker `id`, whose first request is due
    /// `id / rate` seconds after `now_ns`.
    ///
    /// `rate` is the aggregate rate; this worker's share is `rate / threads`.
    pub fn new(now_ns: u64, rate: u64, threads: usize, id: usize) -> Self {
        assert!(rate > 0, "a schedule needs a non-zero rate");
        let offset = id as u128 * 1_000_000_000 / rate as u128;
        Self {
            anchor_ns: now_ns.saturating_add(offset.min(u64::MAX as u128) as u64),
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

    /// Requests due at or before `now_ns` that have not been issued.
    pub fn overdue(&self, now_ns: u64) -> u64 {
        if now_ns < self.next_due_ns() {
            return 0;
        }
        let elapsed = (now_ns - self.anchor_ns) as u128;
        let due =
            ((elapsed + 1) * self.rate as u128).div_ceil(self.threads as u128 * 1_000_000_000);
        due.min(u64::MAX as u128) as u64 - self.n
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
    /// Raising the rate does not pull the next request earlier.
    ///
    /// For a worker that is behind, "from there" is in the past. The lag of
    /// the next request is unchanged, but the late requests after it get new
    /// due times, so lowering the rate shrinks the backlog and raising it
    /// grows the backlog.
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
        let mut s = Schedule::new(5_000, 1000, 4, 0);
        let mut dues = Vec::new();
        for _ in 0..4 {
            dues.push(s.next_due_ns());
            s.advance();
        }
        assert_eq!(dues, [5_000, 4_005_000, 8_005_000, 12_005_000]);
    }

    #[test]
    fn workers_interleave_at_the_aggregate_rate() {
        // 1000/s across 4 threads: one request per ms over all workers.
        let mut dues = Vec::new();
        for id in 0..4 {
            let mut s = Schedule::new(0, 1000, 4, id);
            for _ in 0..2 {
                dues.push(s.next_due_ns());
                s.advance();
            }
        }
        dues.sort_unstable();
        let expected: Vec<u64> = (0..8).map(|i| i * 1_000_000).collect();
        assert_eq!(dues, expected);
    }

    #[test]
    fn overdue_matches_the_due_times() {
        for (rate, threads) in [(3, 1), (1000, 4), (7, 3), (2_000_000_000, 1)] {
            let s = Schedule::new(5, rate, threads, 0);
            let interval = threads as u64 * 1_000_000_000 / rate;
            for now in [0, 4, 5, 5 + interval, 4 + interval, 5 + 10 * interval] {
                let mut counted = 0;
                let mut probe = s;
                while probe.next_due_ns() <= now {
                    counted += 1;
                    probe.advance();
                }
                assert_eq!(s.overdue(now), counted, "rate {rate} now {now}");
            }
        }
    }

    #[test]
    fn due_times_do_not_drift_with_uneven_intervals() {
        // 3/s on one thread: the interval is 333_333_333.3 ns. Summing a
        // truncated interval would lose 1 ns per request; the absolute
        // formula lands on exactly 1 s every third request.
        let mut s = Schedule::new(0, 3, 1, 0);
        for _ in 0..3_000 {
            s.advance();
        }
        assert_eq!(s.next_due_ns(), 1_000_000_000_000);
    }

    #[test]
    fn rate_change_keeps_the_next_due_time_and_respaces_after_it() {
        let mut s = Schedule::new(0, 1000, 1, 0); // 1 ms apart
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
        let mut s = Schedule::new(7, 1000, 2, 0);
        s.advance();
        let before = s;
        s.set_rate(1000);
        assert_eq!(s, before);
    }
}
