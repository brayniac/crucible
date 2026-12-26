//! Whether each backend node answers `PTTL`, shared by every client
//! connection of the process.
//!
//! The local cache keeps a value only for as long as the backend says the key
//! has left, which the proxy learns from `PTTL`. A node that does not answer
//! it, such as crucible-server up to 0.5.1, has its values passed through
//! uncached.
//!
//! Each node starts unknown. While it is unknown, a GET that misses the local
//! cache is sent alone and its value is not kept. If it found a value, a
//! separate task sends `PTTL` for the same key over a connection of its own,
//! so neither the client nor its backend connection waits for the probe. One
//! task of the process probes a node at a time.
//!
//! - An integer reply makes the node "answers". From then on a GET that
//!   misses the local cache is pipelined with `PTTL`.
//! - An unknown-command error or a reply that is not an integer makes the node
//!   "does not answer", logged once with the reply's text. It is probed again
//!   after [`RECHECK_NO`], so a node replaced by one that answers is found.
//! - Any other error, a timeout or a closed connection does not change what is
//!   known of the node, and it is probed again after [`RETRY_FAILED`]. The
//!   first such failure of an unknown node is logged.
//! - A node that answers and then rejects `PTTL` in the pipeline, as a node
//!   replaced by crucible-server up to 0.5.1 does, becomes "does not answer" at once. A
//!   connection closed during the pipeline makes it unknown, to be probed by
//!   the next GET.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tracing::warn;

/// Longest wait for a probe's connection, and again for authentication and the
/// reply together.
pub(crate) const PROBE_TIMEOUT: Duration = Duration::from_secs(1);
/// How long a node whose probe failed is not probed.
pub(crate) const RETRY_FAILED: Duration = Duration::from_secs(10);
/// How long a node that does not answer `PTTL` is not probed.
pub(crate) const RECHECK_NO: Duration = Duration::from_secs(60);

const UNKNOWN: u8 = 0;
const ANSWERS: u8 = 1;
const DOES_NOT_ANSWER: u8 = 2;

/// The result of a `PTTL` sent to a node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// An integer reply.
    Answers,
    /// An unknown-command error or a reply that is not an integer, with its
    /// text.
    DoesNotAnswer(String),
    /// Another error, a timeout or a closed connection, with the reason.
    Failed(String),
}

struct Node {
    addr: SocketAddr,
    state: AtomicU8,
    /// Milliseconds since `epoch` before which the node is not probed.
    next_probe_ms: AtomicU64,
    /// Whether a failed probe has been logged since the node last answered.
    failure_logged: AtomicBool,
}

pub(crate) struct PttlSupport {
    epoch: Instant,
    nodes: Box<[Node]>,
}

impl PttlSupport {
    pub(crate) fn new(addrs: &[SocketAddr]) -> Self {
        Self {
            epoch: Instant::now(),
            nodes: addrs
                .iter()
                .map(|&addr| Node {
                    addr,
                    state: AtomicU8::new(UNKNOWN),
                    next_probe_ms: AtomicU64::new(0),
                    failure_logged: AtomicBool::new(false),
                })
                .collect(),
        }
    }

    fn now_ms(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64
    }

    /// Whether node `idx` is known to answer `PTTL`.
    pub(crate) fn answers(&self, idx: usize) -> bool {
        self.nodes[idx].state.load(Ordering::Acquire) == ANSWERS
    }

    /// Whether the caller is to probe node `idx` now. One caller at a time is
    /// told so, and it must [`record`](Self::record) the outcome.
    pub(crate) fn claim_probe(&self, idx: usize) -> bool {
        let node = &self.nodes[idx];
        let now = self.now_ms();
        let next = node.next_probe_ms.load(Ordering::Acquire);
        if self.answers(idx) || now < next {
            return false;
        }
        // Longer than a probe takes, so that no other caller probes meanwhile.
        let hold = now + 3 * PROBE_TIMEOUT.as_millis() as u64;
        node.next_probe_ms
            .compare_exchange(next, hold, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// Record that the connection to node `idx` closed during a pipeline. A
    /// node that answered becomes unknown, and the next GET probes it.
    pub(crate) fn pipeline_closed(&self, idx: usize) {
        let _ = self.nodes[idx].state.compare_exchange(
            ANSWERS,
            UNKNOWN,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    /// Record the result of a `PTTL` sent to node `idx`: by a probe, or in a
    /// pipeline that completed.
    pub(crate) fn record(&self, idx: usize, outcome: Outcome) {
        let node = &self.nodes[idx];
        let now = self.now_ms();
        match outcome {
            Outcome::Answers => {
                node.failure_logged.store(false, Ordering::Release);
                node.state.store(ANSWERS, Ordering::Release);
                node.next_probe_ms.store(0, Ordering::Release);
            }
            Outcome::DoesNotAnswer(reply) => {
                node.next_probe_ms
                    .store(now + RECHECK_NO.as_millis() as u64, Ordering::Release);
                if node.state.swap(DOES_NOT_ANSWER, Ordering::AcqRel) != DOES_NOT_ANSWER {
                    warn!(
                        backend_addr = %node.addr,
                        reply = %reply,
                        "Backend does not answer PTTL; its values will not be kept in the local cache"
                    );
                }
            }
            Outcome::Failed(reason) => {
                node.next_probe_ms
                    .store(now + RETRY_FAILED.as_millis() as u64, Ordering::Release);
                if node.state.load(Ordering::Acquire) == UNKNOWN
                    && !node.failure_logged.swap(true, Ordering::AcqRel)
                {
                    warn!(
                        backend_addr = %node.addr,
                        reason = %reason,
                        "PTTL probe failed; the backend's values will not be kept in the local cache until a probe succeeds"
                    );
                }
            }
        }
    }
}

/// Whether a backend error reply to `PTTL` means the backend does not have
/// the command, rather than refusing it for this key or this moment.
pub(crate) fn is_unknown_command(msg: &str) -> bool {
    let msg = msg.to_ascii_lowercase();
    msg.contains("unknown command")
        || msg.contains("unknown or disabled command")
        || msg.contains("unsupported command")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn support() -> PttlSupport {
        PttlSupport::new(&[
            "127.0.0.1:1".parse().unwrap(),
            "127.0.0.1:2".parse().unwrap(),
        ])
    }

    fn failed() -> Outcome {
        Outcome::Failed("timed out".into())
    }

    fn unknown_command() -> Outcome {
        Outcome::DoesNotAnswer("ERR unknown command".into())
    }

    #[test]
    fn one_caller_probes_an_unknown_node() {
        let s = support();
        assert!(!s.answers(0));
        assert!(s.claim_probe(0));
        assert!(!s.claim_probe(0));
        // Nodes are independent.
        assert!(s.claim_probe(1));
    }

    #[test]
    fn a_node_that_answers_is_not_probed() {
        let s = support();
        assert!(s.claim_probe(0));
        s.record(0, Outcome::Answers);
        assert!(s.answers(0));
        assert!(!s.claim_probe(0));
    }

    #[test]
    fn a_node_that_does_not_answer_is_not_probed_until_the_recheck() {
        let s = support();
        assert!(s.claim_probe(0));
        s.record(0, unknown_command());
        assert!(!s.answers(0));
        assert!(!s.claim_probe(0));
        // Past the recheck, it is probed again.
        s.nodes[0].next_probe_ms.store(0, Ordering::Release);
        assert!(s.claim_probe(0));
        s.record(0, Outcome::Answers);
        assert!(s.answers(0));
    }

    #[test]
    fn a_failed_probe_waits_before_the_next() {
        let s = support();
        assert!(s.claim_probe(0));
        s.record(0, failed());
        assert!(!s.claim_probe(0));
        let next = s.nodes[0].next_probe_ms.load(Ordering::Acquire);
        assert!(next >= RETRY_FAILED.as_millis() as u64, "{next}");
        assert!(s.nodes[0].failure_logged.load(Ordering::Acquire));
    }

    #[test]
    fn a_node_that_closes_during_a_pipeline_is_probed_by_the_next_get() {
        let s = support();
        s.record(0, Outcome::Answers);
        // Two clients had a pipeline in flight.
        s.pipeline_closed(0);
        s.pipeline_closed(0);
        assert!(!s.answers(0));
        assert!(s.claim_probe(0));
    }

    #[test]
    fn a_node_that_stops_answering_is_not_probed_at_once() {
        let s = support();
        s.record(0, Outcome::Answers);
        s.record(0, unknown_command());
        assert!(!s.answers(0));
        assert!(!s.claim_probe(0));
    }

    #[test]
    fn unknown_command_errors() {
        assert!(is_unknown_command(
            "ERR unknown command 'PTTL', with args beginning with: 'k'"
        ));
        assert!(is_unknown_command("ERR unknown command"));
        assert!(!is_unknown_command("NOPERM No permissions to access a key"));
        assert!(!is_unknown_command(
            "LOADING Redis is loading the dataset in memory"
        ));
    }
}
