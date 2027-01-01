//! Zero-copy sends and `RLIMIT_MEMLOCK`.
//!
//! The kernel charges the pages of an io_uring zero-copy send to the user's
//! locked-memory allowance (`RLIMIT_MEMLOCK`) from submission until the peer
//! has acknowledged the bytes and the notification completes. At the limit
//! the send fails with `ENOMEM`. The usual soft limit for a process that is
//! not root is 8 MiB, which a few dozen connections reading large values
//! reach quickly: 50 connections each waiting on a 256 KiB reply is 12.5 MiB.
//!
//! This module keeps that from happening. At startup [`configure`] raises
//! the soft limit to the hard limit and derives a budget from it, keeping
//! room for what the rings themselves are charged. Every zero-copy batch
//! takes a [`ZcCharge`] for the pages the kernel will charge it, and a batch
//! that would take the process past the budget is sent by copy instead. The
//! charge is given back when its send guard is dropped, which is when the
//! kernel has released the pages.
//!
//! All processes of the user share the allowance, so another process can
//! still use it up: two servers of one user on one machine, say, in a
//! rolling restart or one per NUMA node. A zero-copy send that fails then
//! closes its connection (see `drain_pending` in the async handler): ringline
//! does not say how many bytes of a failed send went out, so the reply
//! cannot be sent again. The first such failure pauses zero copy for the
//! whole process ([`zc_mode`]), so that the replies after it go by copy and
//! only the sends already in flight are lost. When the pause ends one batch
//! probes with zero copy: its success ends the pause, its failure doubles
//! it. A process with `CAP_IPC_LOCK`, or an infinite limit, is not charged
//! and has no budget.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Instant;

/// Page size the kernel accounts in, read from the system: 4 KiB on
/// x86_64, and 4, 16 or 64 KiB on ARM64, depending on the kernel.
fn page_size() -> usize {
    // SAFETY: sysconf has no preconditions.
    let n = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if n > 0 { n as usize } else { 4096 }
}

/// Pages the kernel charges for one zero-copy send op of `len` bytes:
/// `(len >> PAGE_SHIFT) + 2` (`io_notif_account_mem`), so a buffer that
/// straddles page boundaries is covered.
pub fn charge_for(len: usize) -> usize {
    let page = page_size();
    (len / page + 2) * page
}

/// What the kernel's limit is and what budget the server keeps under it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemlockReport {
    /// Soft limit before startup raised it, in bytes; `None` is infinite.
    pub soft_before: Option<u64>,
    /// Soft limit in effect, in bytes; `None` is infinite.
    pub soft: Option<u64>,
    /// Hard limit, in bytes; `None` is infinite.
    pub hard: Option<u64>,
    /// The process has `CAP_IPC_LOCK`, so nothing is charged.
    pub cap_ipc_lock: bool,
    /// Bytes zero-copy sends may hold at once; `None` is no budget.
    pub budget: Option<usize>,
}

/// Bytes held by zero-copy sends in the whole process.
static IN_FLIGHT: AtomicUsize = AtomicUsize::new(0);

/// The budget; `usize::MAX` is none. Set once by [`configure`], which both
/// backends' servers call at startup; until then there is no budget, which
/// is what unit tests get.
static BUDGET: AtomicUsize = AtomicUsize::new(usize::MAX);

static REPORT: OnceLock<MemlockReport> = OnceLock::new();

fn limit_bytes(v: libc::rlim_t) -> Option<u64> {
    if v == libc::RLIM_INFINITY {
        None
    } else {
        // rlim_t is u64 on the targets we build, not on every target.
        #[allow(clippy::unnecessary_cast)]
        Some(v as u64)
    }
}

/// `CAP_IPC_LOCK` in the effective set, read from `/proc/self/status`, and
/// held in the initial user namespace: the kernel exempts only that one
/// (`capable()`), so root in a user namespace is still charged.
fn has_cap_ipc_lock() -> bool {
    let Ok(status) = std::fs::read_to_string("/proc/self/status") else {
        return false;
    };
    let Ok(uid_map) = std::fs::read_to_string("/proc/self/uid_map") else {
        return false;
    };
    caps_exempt(&status, &uid_map)
}

fn caps_exempt(status: &str, uid_map: &str) -> bool {
    const CAP_IPC_LOCK: u32 = 14;
    // The initial user namespace maps every id to itself.
    let initial_ns = uid_map.split_whitespace().collect::<Vec<_>>() == ["0", "0", "4294967295"];
    initial_ns
        && status
            .lines()
            .find_map(|l| l.strip_prefix("CapEff:"))
            .and_then(|hex| u64::from_str_radix(hex.trim(), 16).ok())
            .is_some_and(|caps| caps & (1 << CAP_IPC_LOCK) != 0)
}

/// What the rings charge to the same allowance: their SQ, CQ and
/// provided-buffer rings are kernel regions accounted to `RLIMIT_MEMLOCK`.
/// An overestimate: SQEs are 64 bytes (128 with `SQE128`), CQEs 16 (32 with
/// `CQE32`), the CQ is taken as four times the SQ, and a ring entry of the
/// provided-buffer ring is 16 bytes; each region is rounded up and given a
/// page more.
pub fn ring_reserve(workers: usize, sq_depth: u32, recv_buffers: u32) -> usize {
    let page = page_size();
    let round = |b: usize| b.div_ceil(page) * page + page;
    let sq = sq_depth as usize;
    let per_worker =
        round(sq * 128) + round(sq * 4 * 32 + sq * 4 + page) + round(recv_buffers as usize * 16);
    // The acceptor and any disk ring get the same again.
    (workers + 2) * per_worker + (1 << 20)
}

/// The budget the server keeps under a soft limit of `soft` bytes.
///
/// A partially sent zero-copy op is resubmitted for the rest, and the
/// resubmission is charged again while the first op's pages are still held,
/// so the bytes in flight are kept to half of what is left after the rings.
pub fn budget_for(soft: u64, reserve: usize) -> usize {
    (soft as usize).saturating_sub(reserve) / 2
}

/// Raise the soft `RLIMIT_MEMLOCK` to the hard limit, set the zero-copy
/// budget, and log both once. Call before the rings are created. Later calls
/// return the first report.
pub fn configure(workers: usize, sq_depth: u32, recv_buffers: u32) -> MemlockReport {
    *REPORT.get_or_init(|| {
        let report = compute(workers, sq_depth, recv_buffers);
        BUDGET.store(report.budget.unwrap_or(usize::MAX), Ordering::Relaxed);
        log(&report);
        report
    })
}

/// `CRUCIBLE_ZERO_COPY_BUDGET`: a budget in bytes, or `unlimited` for none.
/// For tests and for an operator who knows better than the estimate; the
/// default derived from the limit is right for nearly everyone.
const BUDGET_ENV: &str = "CRUCIBLE_ZERO_COPY_BUDGET";

fn budget_override() -> Option<Option<usize>> {
    let v = std::env::var(BUDGET_ENV).ok()?;
    let v = v.trim();
    if v.eq_ignore_ascii_case("unlimited") {
        return Some(None);
    }
    match v.parse::<usize>() {
        Ok(n) => Some(Some(n)),
        Err(_) => {
            tracing::warn!(
                value = v,
                "{BUDGET_ENV} is not a number of bytes or `unlimited`; ignored"
            );
            None
        }
    }
}

fn compute(workers: usize, sq_depth: u32, recv_buffers: u32) -> MemlockReport {
    let mut rl = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `rl` is a valid out pointer.
    if unsafe { libc::getrlimit(libc::RLIMIT_MEMLOCK, &mut rl) } != 0 {
        return MemlockReport {
            soft_before: None,
            soft: None,
            hard: None,
            cap_ipc_lock: false,
            budget: None,
        };
    }
    let soft_before = limit_bytes(rl.rlim_cur);
    if rl.rlim_cur != rl.rlim_max {
        let raised = libc::rlimit {
            rlim_cur: rl.rlim_max,
            rlim_max: rl.rlim_max,
        };
        // SAFETY: `raised` is a valid pointer; raising the soft limit to the
        // hard limit needs no privilege.
        if unsafe { libc::setrlimit(libc::RLIMIT_MEMLOCK, &raised) } == 0 {
            rl.rlim_cur = rl.rlim_max;
        }
    }
    let soft = limit_bytes(rl.rlim_cur);
    let hard = limit_bytes(rl.rlim_max);
    let cap_ipc_lock = has_cap_ipc_lock();
    let budget = match budget_override() {
        Some(o) => o,
        None => match soft {
            Some(soft) if !cap_ipc_lock => Some(budget_for(
                soft,
                ring_reserve(workers, sq_depth, recv_buffers),
            )),
            _ => None,
        },
    };
    MemlockReport {
        soft_before,
        soft,
        hard,
        cap_ipc_lock,
        budget,
    }
}

fn log(r: &MemlockReport) {
    let show = |v: Option<u64>| v.map_or_else(|| "unlimited".to_string(), |b| b.to_string());
    match r.budget {
        Some(budget) => {
            tracing::info!(
                soft_before = %show(r.soft_before),
                soft = %show(r.soft),
                hard = %show(r.hard),
                zero_copy_budget = budget,
                "RLIMIT_MEMLOCK limits zero-copy sends; replies past the budget are sent by copy"
            );
            if budget == 0 {
                tracing::warn!(
                    zero_copy_budget = budget,
                    "RLIMIT_MEMLOCK leaves no zero-copy budget after the rings' reserve \
                     for this many workers: every reply is sent by copy. Raise it \
                     (e.g. LimitMEMLOCK=infinity in the systemd unit, \
                     or `ulimit -l unlimited`)"
                );
            } else if budget < (16 << 20) {
                tracing::warn!(
                    zero_copy_budget = budget,
                    "RLIMIT_MEMLOCK is low: large values will often be sent by copy. \
                     Raise it (e.g. LimitMEMLOCK=infinity in the systemd unit, \
                     or `ulimit -l unlimited`)"
                );
            }
        }
        None => tracing::info!(
            soft = %show(r.soft),
            hard = %show(r.hard),
            cap_ipc_lock = r.cap_ipc_lock,
            "RLIMIT_MEMLOCK does not limit zero-copy sends"
        ),
    }
}

/// The report of [`configure`], if it has run.
pub fn report() -> Option<MemlockReport> {
    REPORT.get().copied()
}

/// Bytes zero-copy sends hold now, as charged.
pub fn in_flight() -> usize {
    IN_FLIGHT.load(Ordering::Relaxed)
}

/// A share of the budget, held by a zero-copy send until the kernel has
/// released its pages. Dropping it gives the share back.
#[derive(Debug)]
pub struct ZcCharge(usize);

impl ZcCharge {
    /// Take the charge for a zero-copy send op of `len` bytes, or `None`
    /// when it would take the process past the budget.
    pub fn try_take(len: usize) -> Option<ZcCharge> {
        Self::try_take_within(len, BUDGET.load(Ordering::Relaxed))
    }

    fn try_take_within(len: usize, budget: usize) -> Option<ZcCharge> {
        if budget == usize::MAX {
            return Some(ZcCharge(0));
        }
        let charge = charge_for(len);
        let mut cur = IN_FLIGHT.load(Ordering::Relaxed);
        loop {
            let next = cur.checked_add(charge)?;
            if next > budget {
                return None;
            }
            match IN_FLIGHT.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => return Some(ZcCharge(charge)),
                Err(actual) => cur = actual,
            }
        }
    }
}

impl Drop for ZcCharge {
    fn drop(&mut self) {
        if self.0 > 0 {
            IN_FLIGHT.fetch_sub(self.0, Ordering::Relaxed);
        }
    }
}

/// Whether a reply may be sent by zero copy, given the pause after a failed
/// zero-copy send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ZcMode {
    /// Zero copy is not paused.
    Yes,
    /// The pause is over and this send is the one that tries zero copy
    /// again: report how it went with [`zc_completed`].
    Probe,
    /// Zero copy is paused: send by copy.
    No,
}

/// The pause of zero copy after a send the kernel refused for want of
/// memory. Times are milliseconds since [`clock_base`], plus one, so that 0
/// can mean "not paused".
struct Pause {
    /// When the pause ends; 0 when zero copy is not paused.
    until: AtomicU64,
    /// Length of the next pause.
    next_ms: AtomicU64,
    /// Length of the first pause (see [`MAX_DOUBLINGS`] for the longest).
    base_ms: u64,
}

/// The pause doubles after each failed probe, up to `2^MAX_DOUBLINGS` times
/// the first.
const MAX_DOUBLINGS: u32 = 6;

/// `CRUCIBLE_ZERO_COPY_PAUSE_MS`: the first pause in milliseconds, 1000 by
/// default. For tests.
const PAUSE_ENV: &str = "CRUCIBLE_ZERO_COPY_PAUSE_MS";
const DEFAULT_PAUSE_MS: u64 = 1000;

impl Pause {
    const fn new(base_ms: u64) -> Self {
        Self {
            until: AtomicU64::new(0),
            next_ms: AtomicU64::new(base_ms),
            base_ms,
        }
    }

    /// The mode for a send at `now`. The common case, no pause, is one
    /// relaxed load.
    #[inline]
    fn mode(&self, now: impl FnOnce() -> u64) -> ZcMode {
        let until = self.until.load(Ordering::Relaxed);
        if until == 0 {
            return ZcMode::Yes;
        }
        self.mode_paused(until, now())
    }

    #[cold]
    fn mode_paused(&self, until: u64, now: u64) -> ZcMode {
        if now < until {
            return ZcMode::No;
        }
        // Over: one send probes, and until it reports, the others keep
        // sending by copy.
        let rearm = now + self.next_ms.load(Ordering::Relaxed);
        match self
            .until
            .compare_exchange(until, rearm, Ordering::Relaxed, Ordering::Relaxed)
        {
            Ok(_) => ZcMode::Probe,
            Err(_) => ZcMode::No,
        }
    }

    /// A zero-copy send sent in `mode` completed; `refused` when the kernel
    /// refused it for want of memory. Returns what changed.
    fn completed(&self, mode: ZcMode, refused: bool, ok: bool, now: u64) -> PauseChange {
        match (mode, refused) {
            (ZcMode::No, _) => PauseChange::None,
            // A send from before the pause began fails: the first one
            // starts the pause; the others were in flight with it.
            (ZcMode::Yes, true) => {
                let next = self.next_ms.load(Ordering::Relaxed);
                match self.until.compare_exchange(
                    0,
                    now + next,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => PauseChange::Paused(next),
                    Err(_) => PauseChange::None,
                }
            }
            (ZcMode::Yes, false) => PauseChange::None,
            (ZcMode::Probe, true) => {
                let cur = self.next_ms.load(Ordering::Relaxed);
                let next = (cur * 2).min(self.base_ms << MAX_DOUBLINGS);
                self.next_ms.store(next, Ordering::Relaxed);
                self.until.store(now + next, Ordering::Relaxed);
                PauseChange::Paused(next)
            }
            (ZcMode::Probe, false) if ok => {
                self.next_ms.store(self.base_ms, Ordering::Relaxed);
                if self.until.swap(0, Ordering::Relaxed) != 0 {
                    PauseChange::Resumed
                } else {
                    PauseChange::None
                }
            }
            // The probe failed for another reason (the client went away):
            // it says nothing of the memory, so the next send probes.
            (ZcMode::Probe, false) => {
                self.until.store(now.max(1), Ordering::Relaxed);
                PauseChange::None
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum PauseChange {
    None,
    /// Zero copy is paused for this many milliseconds.
    Paused(u64),
    Resumed,
}

fn pause() -> &'static Pause {
    static PAUSE: OnceLock<Pause> = OnceLock::new();
    PAUSE.get_or_init(|| {
        let base = std::env::var(PAUSE_ENV)
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|&ms| ms > 0)
            .unwrap_or(DEFAULT_PAUSE_MS);
        Pause::new(base)
    })
}

fn now_ms() -> u64 {
    static BASE: OnceLock<Instant> = OnceLock::new();
    BASE.get_or_init(Instant::now).elapsed().as_millis() as u64 + 1
}

/// Whether the next reply may go by zero copy (see [`ZcMode`]). Replies
/// that take no [`ZcCharge`] need not ask.
#[inline]
pub fn zc_mode() -> ZcMode {
    pause().mode(now_ms)
}

/// A send that carried zero-copy parts, sent in `mode`, completed with `r`.
/// A failure for want of memory (`ENOMEM`, `ENOBUFS`) pauses zero copy; the
/// success of a probe ends the pause.
#[inline]
pub fn zc_completed(mode: ZcMode, r: &std::io::Result<u32>) {
    if mode == ZcMode::Yes && r.is_ok() {
        return;
    }
    zc_completed_slow(mode, r);
}

/// A send that would have carried zero-copy parts in `mode` was not sent.
/// A probe that was not sent decides nothing: the next send probes.
#[cold]
pub fn zc_not_sent(mode: ZcMode) {
    if mode == ZcMode::Probe {
        pause().completed(mode, false, false, now_ms());
    }
}

#[cold]
fn zc_completed_slow(mode: ZcMode, r: &std::io::Result<u32>) {
    let errno = r.as_ref().err().and_then(|e| e.raw_os_error());
    let refused = matches!(errno, Some(libc::ENOMEM | libc::ENOBUFS));
    match pause().completed(mode, refused, r.is_ok(), now_ms()) {
        PauseChange::None => {}
        PauseChange::Paused(ms) => {
            crate::metrics::ZC_PAUSES.increment();
            tracing::warn!(
                errno = errno.unwrap_or(0),
                pause_ms = ms,
                in_flight = in_flight(),
                "a zero-copy send was refused for want of locked memory \
                 (RLIMIT_MEMLOCK is shared by every process of this user); \
                 replies go by copy for a while"
            );
        }
        PauseChange::Resumed => {
            crate::metrics::ZC_RESUMES.increment();
            tracing::info!("zero-copy sends resumed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_cap_ipc_lock_in_the_initial_namespace_is_exempt() {
        let all = "Name:\tx\nCapEff:\t000001ffffffffff\n";
        let none = "Name:\tx\nCapEff:\t0000000000000000\n";
        let init = "         0          0 4294967295\n";
        let userns = "         0       1000          1\n";
        assert!(caps_exempt(all, init));
        assert!(!caps_exempt(none, init));
        assert!(!caps_exempt(all, userns));
    }

    #[test]
    fn a_charge_covers_the_pages_the_kernel_charges() {
        let page = page_size();
        assert_eq!(charge_for(0), 2 * page);
        assert_eq!(charge_for(1), 2 * page);
        assert_eq!(charge_for(page), 3 * page);
        assert_eq!(charge_for(900 * 1024), (900 * 1024 / page + 2) * page);
    }

    #[test]
    fn the_budget_keeps_room_for_the_rings_and_resubmissions() {
        let reserve = ring_reserve(1, 1024, 2048);
        assert!(reserve > 1 << 20);
        let b = budget_for(8 << 20, reserve);
        assert!(b < 4 << 20 && b > 2 << 20, "budget {b}");
        assert_eq!(budget_for(1 << 20, 4 << 20), 0);
    }

    // One test touches IN_FLIGHT, so parallel tests do not disturb it.
    #[test]
    fn charges_stay_within_the_budget_and_are_given_back() {
        let budget = 10 * charge_for(4096);
        assert_eq!(in_flight(), 0);
        let held: Vec<_> = (0..10)
            .map(|_| ZcCharge::try_take_within(4096, budget).expect("within budget"))
            .collect();
        assert_eq!(in_flight(), budget);
        assert!(ZcCharge::try_take_within(1, budget).is_none());
        drop(held);
        assert_eq!(in_flight(), 0);
        // No budget: nothing is counted.
        let c = ZcCharge::try_take_within(1 << 30, usize::MAX).unwrap();
        assert_eq!(in_flight(), 0);
        drop(c);
    }

    #[test]
    fn a_refused_send_pauses_zero_copy_and_one_probe_ends_it() {
        let p = Pause::new(100);
        assert_eq!(
            p.mode(|| unreachable!("no clock read without a pause")),
            ZcMode::Yes
        );
        // Successes change nothing.
        assert_eq!(p.completed(ZcMode::Yes, false, true, 10), PauseChange::None);
        // The first refusal pauses; those in flight with it do not extend it.
        assert_eq!(
            p.completed(ZcMode::Yes, true, false, 10),
            PauseChange::Paused(100)
        );
        assert_eq!(p.completed(ZcMode::Yes, true, false, 11), PauseChange::None);
        assert_eq!(p.mode(|| 50), ZcMode::No);
        assert_eq!(p.mode(|| 109), ZcMode::No);
        // Over: one probe, the rest by copy until it reports.
        assert_eq!(p.mode(|| 110), ZcMode::Probe);
        assert_eq!(p.mode(|| 111), ZcMode::No);
        // It is refused: the pause doubles.
        assert_eq!(
            p.completed(ZcMode::Probe, true, false, 120),
            PauseChange::Paused(200)
        );
        assert_eq!(p.mode(|| 319), ZcMode::No);
        assert_eq!(p.mode(|| 320), ZcMode::Probe);
        // A probe whose client went away decides nothing: the next send probes.
        assert_eq!(
            p.completed(ZcMode::Probe, false, false, 330),
            PauseChange::None
        );
        assert_eq!(p.mode(|| 331), ZcMode::Probe);
        // It succeeds: zero copy resumes, and the next pause is the first again.
        assert_eq!(
            p.completed(ZcMode::Probe, false, true, 340),
            PauseChange::Resumed
        );
        assert_eq!(p.mode(|| unreachable!()), ZcMode::Yes);
        assert_eq!(
            p.completed(ZcMode::Yes, true, false, 400),
            PauseChange::Paused(100)
        );
    }

    #[test]
    fn the_pause_stops_doubling() {
        let p = Pause::new(10);
        p.completed(ZcMode::Yes, true, false, 1);
        let mut now = 1;
        let mut last = 0;
        for _ in 0..20 {
            now += 10 << MAX_DOUBLINGS;
            assert_eq!(p.mode(|| now), ZcMode::Probe);
            match p.completed(ZcMode::Probe, true, false, now) {
                PauseChange::Paused(ms) => last = ms,
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(last, 10 << MAX_DOUBLINGS);
    }
}
