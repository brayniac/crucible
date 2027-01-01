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
//! it. A refusal after zero copy has lasted less than the last pause
//! doubles it too, since a probe alone fits where all connections together
//! do not; one after zero copy has lasted longer starts again at the first
//! length. A process with `CAP_IPC_LOCK`, or an infinite limit, is not
//! charged and has no budget.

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
    /// again: report how it went with [`zc_completed`], or [`zc_not_sent`].
    /// It holds the state that it set, so that its report changes nothing
    /// once a newer pause or probe has replaced that state.
    Probe(u64),
    /// Zero copy is paused: send by copy.
    No,
}

/// The pause of zero copy after a send the kernel refused for want of
/// memory. Times are milliseconds since the first call of `now_ms`, plus
/// one, so that a deadline is never 0.
///
/// `state` is 0 when zero copy is not paused; else the deadline of the
/// pause in its high bits and a sequence number in its low
/// [`SEQ_BITS`] bits, a new one at each change, so that a probe can tell
/// whether the state is still the one it set.
struct Pause {
    state: AtomicU64,
    seq: AtomicU64,
    /// Length of the current or last pause.
    next_ms: AtomicU64,
    /// When the last probe succeeded; 0 when none has.
    resumed_at: AtomicU64,
    /// Length of the first pause (see [`MAX_DOUBLINGS`] for the longest).
    base_ms: u64,
}

const SEQ_BITS: u32 = 20;

/// The pause doubles after each failed probe, and after zero copy that
/// lasted less than the pause before it, up to `2^MAX_DOUBLINGS` times the
/// first.
const MAX_DOUBLINGS: u32 = 6;

/// `CRUCIBLE_ZERO_COPY_PAUSE_MS`: the first pause in milliseconds, 1000 by
/// default, at most [`MAX_PAUSE_MS`]. For tests.
const PAUSE_ENV: &str = "CRUCIBLE_ZERO_COPY_PAUSE_MS";
const DEFAULT_PAUSE_MS: u64 = 1000;
/// One hour.
const MAX_PAUSE_MS: u64 = 3_600_000;

impl Pause {
    const fn new(base_ms: u64) -> Self {
        Self {
            state: AtomicU64::new(0),
            seq: AtomicU64::new(0),
            next_ms: AtomicU64::new(base_ms),
            resumed_at: AtomicU64::new(0),
            base_ms,
        }
    }

    /// A new paused state with `deadline`.
    fn paused(&self, deadline: u64) -> u64 {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed) & ((1 << SEQ_BITS) - 1);
        (deadline.max(1) << SEQ_BITS) | seq
    }

    fn longest(&self) -> u64 {
        self.base_ms << MAX_DOUBLINGS
    }

    /// The mode for a send at `now`. The common case, no pause, is one
    /// relaxed load.
    #[inline]
    fn mode(&self, now: impl FnOnce() -> u64) -> ZcMode {
        let state = self.state.load(Ordering::Relaxed);
        if state == 0 {
            return ZcMode::Yes;
        }
        self.mode_paused(state, now())
    }

    #[cold]
    fn mode_paused(&self, state: u64, now: u64) -> ZcMode {
        if now < state >> SEQ_BITS {
            return ZcMode::No;
        }
        // Over: one send probes, and until it reports, the others keep
        // sending by copy.
        let probe = self.paused(now + self.next_ms.load(Ordering::Relaxed));
        match self
            .state
            .compare_exchange(state, probe, Ordering::Relaxed, Ordering::Relaxed)
        {
            Ok(_) => ZcMode::Probe(probe),
            Err(_) => ZcMode::No,
        }
    }

    /// Set `state` from `from` to `to`; whether it still held `from`.
    fn replace(&self, from: u64, to: u64) -> bool {
        self.state
            .compare_exchange(from, to, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    }

    /// A zero-copy send sent in `mode` completed; `refused` when the kernel
    /// refused it for want of memory, `ok` when it succeeded. Returns what
    /// changed.
    fn completed(&self, mode: ZcMode, refused: bool, ok: bool, now: u64) -> PauseChange {
        match (mode, refused) {
            (ZcMode::No, _) | (ZcMode::Yes, false) => PauseChange::None,
            // A send from before the pause began fails: the first one
            // starts the pause; the others were in flight with it. When
            // zero copy lasted less than the last pause since a probe
            // ended it, there is too little memory for every connection
            // to use it: the pause doubles. Else it is the first again.
            (ZcMode::Yes, true) => {
                let last = self.next_ms.load(Ordering::Relaxed);
                let resumed_at = self.resumed_at.load(Ordering::Relaxed);
                let next = if resumed_at != 0 && now.saturating_sub(resumed_at) < last {
                    (last * 2).min(self.longest())
                } else {
                    self.base_ms
                };
                if self.replace(0, self.paused(now + next)) {
                    self.next_ms.store(next, Ordering::Relaxed);
                    PauseChange::Paused(next)
                } else {
                    PauseChange::None
                }
            }
            (ZcMode::Probe(probe), true) => {
                let next = (self.next_ms.load(Ordering::Relaxed) * 2).min(self.longest());
                if self.replace(probe, self.paused(now + next)) {
                    self.next_ms.store(next, Ordering::Relaxed);
                    PauseChange::Paused(next)
                } else {
                    PauseChange::None
                }
            }
            // The pause keeps its length, for the rule above.
            (ZcMode::Probe(probe), false) if ok => {
                if self.replace(probe, 0) {
                    self.resumed_at.store(now, Ordering::Relaxed);
                    PauseChange::Resumed
                } else {
                    PauseChange::None
                }
            }
            // The probe failed for another reason (the client went away)
            // or was not sent: it says nothing of the memory, so the next
            // send probes.
            (ZcMode::Probe(probe), false) => {
                self.replace(probe, self.paused(now));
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

/// The first pause `CRUCIBLE_ZERO_COPY_PAUSE_MS` asks for, with a warning
/// when it is not a number of milliseconds from 1 to [`MAX_PAUSE_MS`].
fn pause_base(v: Option<&str>) -> u64 {
    let Some(v) = v.map(str::trim) else {
        return DEFAULT_PAUSE_MS;
    };
    match v.parse::<u64>() {
        Ok(ms @ 1..=MAX_PAUSE_MS) => ms,
        Ok(ms) if ms > MAX_PAUSE_MS => {
            tracing::warn!(
                value = v,
                "{PAUSE_ENV} is more than an hour; one hour ({MAX_PAUSE_MS} ms) is used"
            );
            MAX_PAUSE_MS
        }
        _ => {
            tracing::warn!(
                value = v,
                "{PAUSE_ENV} is not a number of milliseconds from 1 to {MAX_PAUSE_MS}; \
                 the default ({DEFAULT_PAUSE_MS} ms) is used"
            );
            DEFAULT_PAUSE_MS
        }
    }
}

fn pause() -> &'static Pause {
    static PAUSE: OnceLock<Pause> = OnceLock::new();
    PAUSE.get_or_init(|| Pause::new(pause_base(std::env::var(PAUSE_ENV).ok().as_deref())))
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

/// Whether a failed send was refused for want of memory: `ENOMEM` at
/// `RLIMIT_MEMLOCK`, or `ENOBUFS`.
pub fn refused(e: &std::io::Error) -> bool {
    matches!(e.raw_os_error(), Some(libc::ENOMEM | libc::ENOBUFS))
}

/// A send that carried zero-copy parts, sent in `mode`, completed with `r`.
/// A failure for want of memory (see [`refused`]) pauses zero copy; the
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
    if let ZcMode::Probe(_) = mode {
        pause().completed(mode, false, false, now_ms());
    }
}

#[cold]
fn zc_completed_slow(mode: ZcMode, r: &std::io::Result<u32>) {
    let errno = r.as_ref().err().and_then(|e| e.raw_os_error());
    let is_refused = r.as_ref().err().is_some_and(refused);
    match pause().completed(mode, is_refused, r.is_ok(), now_ms()) {
        PauseChange::None => {}
        PauseChange::Paused(ms) => {
            crate::metrics::ZC_PAUSES.increment();
            tracing::warn!(
                errno = errno.unwrap_or(0),
                pause_ms = ms,
                in_flight = in_flight(),
                "a zero-copy send was refused for want of memory, most likely of \
                 locked memory (RLIMIT_MEMLOCK, which every process of this user \
                 shares); replies go by copy for a while"
            );
        }
        PauseChange::Resumed => {
            crate::metrics::ZC_RESUMES.increment();
            tracing::info!("zero-copy sends resumed");
        }
    }
}

/// Test hook: end any pause and return the mode of a probe, as if a pause
/// had just run out.
#[cfg(test)]
pub(crate) fn force_probe() -> ZcMode {
    let p = pause();
    p.state.store(p.paused(1), Ordering::Relaxed);
    zc_mode()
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

    /// The probe's mode, at `now`.
    fn probe(p: &Pause, now: u64) -> ZcMode {
        match p.mode(|| now) {
            m @ ZcMode::Probe(_) => m,
            other => panic!("{other:?} at {now}"),
        }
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
        let m = probe(&p, 110);
        assert_eq!(p.mode(|| 111), ZcMode::No);
        // It is refused: the pause doubles.
        assert_eq!(p.completed(m, true, false, 120), PauseChange::Paused(200));
        assert_eq!(p.mode(|| 319), ZcMode::No);
        let m = probe(&p, 320);
        // A probe whose client went away decides nothing: the next send probes.
        assert_eq!(p.completed(m, false, false, 330), PauseChange::None);
        let m = probe(&p, 331);
        // It succeeds: zero copy resumes.
        assert_eq!(p.completed(m, false, true, 340), PauseChange::Resumed);
        assert_eq!(p.mode(|| unreachable!()), ZcMode::Yes);
        // Zero copy lasted longer than the last pause: the next pause is the
        // first again.
        assert_eq!(
            p.completed(ZcMode::Yes, true, false, 541),
            PauseChange::Paused(100)
        );
    }

    #[test]
    fn a_refusal_soon_after_zero_copy_resumed_doubles_the_pause() {
        let p = Pause::new(100);
        assert_eq!(
            p.completed(ZcMode::Yes, true, false, 1),
            PauseChange::Paused(100)
        );
        let m = probe(&p, 101);
        assert_eq!(p.completed(m, false, true, 102), PauseChange::Resumed);
        // Refused 99 ms later, within the 100 ms pause before: doubled.
        assert_eq!(
            p.completed(ZcMode::Yes, true, false, 201),
            PauseChange::Paused(200)
        );
        assert_eq!(p.mode(|| 400), ZcMode::No);
        let m = probe(&p, 401);
        assert_eq!(p.completed(m, false, true, 402), PauseChange::Resumed);
        // Again within the 200 ms before: doubled again.
        assert_eq!(
            p.completed(ZcMode::Yes, true, false, 601),
            PauseChange::Paused(400)
        );
        let m = probe(&p, 1001);
        assert_eq!(p.completed(m, false, true, 1002), PauseChange::Resumed);
        // Zero copy lasted the 400 ms of the last pause: the first again.
        assert_eq!(
            p.completed(ZcMode::Yes, true, false, 1402),
            PauseChange::Paused(100)
        );
        // And that length counts from there.
        let m = probe(&p, 1502);
        assert_eq!(p.completed(m, false, true, 1502), PauseChange::Resumed);
        assert_eq!(
            p.completed(ZcMode::Yes, true, false, 1600),
            PauseChange::Paused(200)
        );
    }

    #[test]
    fn a_refusal_soon_after_resuming_stops_doubling() {
        let p = Pause::new(10);
        p.completed(ZcMode::Yes, true, false, 1);
        let mut now = 1;
        let mut last = 0;
        for _ in 0..20 {
            now += (10 << MAX_DOUBLINGS) + 1;
            let m = probe(&p, now);
            assert_eq!(p.completed(m, false, true, now), PauseChange::Resumed);
            match p.completed(ZcMode::Yes, true, false, now + 1) {
                PauseChange::Paused(ms) => last = ms,
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(last, 10 << MAX_DOUBLINGS);
    }

    /// The report of an old probe arrives after a newer probe has replaced
    /// the state it set.
    #[test]
    fn a_late_report_of_an_old_probe_changes_nothing() {
        type Report = fn(&Pause, ZcMode, u64) -> PauseChange;
        let reports: [(&str, Report); 3] = [
            ("success", |p, m, now| p.completed(m, false, true, now)),
            ("refusal", |p, m, now| p.completed(m, true, false, now)),
            ("client gone", |p, m, now| p.completed(m, false, false, now)),
        ];
        for (late, report) in reports {
            // A newer probe was refused: the pause stands.
            let p = Pause::new(100);
            p.completed(ZcMode::Yes, true, false, 1);
            let old = probe(&p, 101);
            // The old probe's own deadline runs out before it reports.
            let newer = probe(&p, 201);
            assert_eq!(
                p.completed(newer, true, false, 202),
                PauseChange::Paused(200)
            );
            assert_eq!(report(&p, old, 203), PauseChange::None, "late {late}");
            assert_eq!(p.mode(|| 401), ZcMode::No, "late {late} after a refusal");
            assert_eq!(p.next_ms.load(Ordering::Relaxed), 200, "late {late}");
            let _ = probe(&p, 402);

            // A newer probe succeeded: zero copy stays on.
            let p = Pause::new(100);
            p.completed(ZcMode::Yes, true, false, 1);
            let old = probe(&p, 101);
            let newer = probe(&p, 201);
            assert_eq!(p.completed(newer, false, true, 202), PauseChange::Resumed);
            assert_eq!(report(&p, old, 203), PauseChange::None, "late {late}");
            assert_eq!(p.mode(|| unreachable!()), ZcMode::Yes, "late {late}");
            assert_eq!(p.resumed_at.load(Ordering::Relaxed), 202, "late {late}");

            // A newer pause began after zero copy resumed.
            let p = Pause::new(100);
            p.completed(ZcMode::Yes, true, false, 1);
            let old = probe(&p, 101);
            let newer = probe(&p, 201);
            p.completed(newer, false, true, 202);
            assert_eq!(
                p.completed(ZcMode::Yes, true, false, 203),
                PauseChange::Paused(200)
            );
            assert_eq!(report(&p, old, 204), PauseChange::None, "late {late}");
            assert_eq!(p.mode(|| 402), ZcMode::No, "late {late} in a new pause");
        }
    }

    #[test]
    fn the_pause_stops_doubling() {
        let p = Pause::new(10);
        p.completed(ZcMode::Yes, true, false, 1);
        let mut now = 1;
        let mut last = 0;
        for _ in 0..20 {
            now += 10 << MAX_DOUBLINGS;
            let m = probe(&p, now);
            match p.completed(m, true, false, now) {
                PauseChange::Paused(ms) => last = ms,
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(last, 10 << MAX_DOUBLINGS);
    }

    #[test]
    fn the_longest_first_pause_is_an_hour() {
        assert_eq!(pause_base(None), DEFAULT_PAUSE_MS);
        assert_eq!(pause_base(Some(" 250 ")), 250);
        assert_eq!(pause_base(Some("0")), DEFAULT_PAUSE_MS);
        assert_eq!(pause_base(Some("soon")), DEFAULT_PAUSE_MS);
        assert_eq!(pause_base(Some("-5")), DEFAULT_PAUSE_MS);
        assert_eq!(pause_base(Some("3600000")), MAX_PAUSE_MS);
        assert_eq!(pause_base(Some(&u64::MAX.to_string())), MAX_PAUSE_MS);
        // The longest pause, a century into the process's life, fits the
        // state.
        let p = Pause::new(MAX_PAUSE_MS);
        let longest = MAX_PAUSE_MS << MAX_DOUBLINGS;
        let mut now = 100 * 365 * 24 * MAX_PAUSE_MS;
        p.completed(ZcMode::Yes, true, false, now);
        now += MAX_PAUSE_MS;
        for _ in 0..10 {
            let m = probe(&p, now);
            assert!(matches!(
                p.completed(m, true, false, now),
                PauseChange::Paused(_)
            ));
            now += p.next_ms.load(Ordering::Relaxed);
        }
        assert_eq!(p.next_ms.load(Ordering::Relaxed), longest);
        assert_eq!(p.mode(|| now - 1), ZcMode::No);
        let _ = probe(&p, now);
    }

    #[test]
    fn enomem_and_enobufs_are_refusals() {
        let e = |n| std::io::Error::from_raw_os_error(n);
        assert!(refused(&e(libc::ENOMEM)));
        assert!(refused(&e(libc::ENOBUFS)));
        assert!(!refused(&e(libc::EPIPE)));
        assert!(!refused(&e(libc::ECONNRESET)));
        assert!(!refused(&std::io::Error::other("closed")));
    }
}
