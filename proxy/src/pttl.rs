//! Whether each backend node answers `PTTL`, shared by every client
//! connection of the process.
//!
//! The local cache keeps a value only for as long as the backend says the key
//! has left, which the proxy learns from `PTTL`. A node that does not answer
//! it, such as crucible-server, has its values passed through uncached.
//!
//! Each node starts unknown. While it is unknown, a GET that misses the local
//! cache and finds a value is followed by `PTTL` for the same key, alone on
//! the connection and with a bounded wait; the GET is answered before the
//! probe is sent. One connection of the process probes a node at a time.
//!
//! - An integer reply makes the node "answers". From then on a GET that
//!   misses the local cache is pipelined with `PTTL`.
//! - An unknown-command error or a reply that is not an integer makes the node
//!   "does not answer", logged once with the reply's text. It is probed again
//!   after [`RECHECK_NO`], so a node replaced by one that answers is found.
//! - Any other error, a timeout or a closed connection leaves the node
//!   unknown, and it is probed again after [`RETRY_FAILED`].
//! - A node that answers and then rejects `PTTL` in the pipeline, as a node
//!   replaced by crucible-server does, becomes "does not answer" at once. A
//!   connection closed during the pipeline makes it unknown, to be probed by
//!   the next GET.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tracing::warn;

/// Longest wait for the reply to a probe.
pub(crate) const PROBE_TIMEOUT: Duration = Duration::from_millis(250);
/// How long a node whose probe failed is not probed.
pub(crate) const RETRY_FAILED: Duration = Duration::from_secs(10);
/// How long a node that does not answer `PTTL` is not probed.
pub(crate) const RECHECK_NO: Duration = Duration::from_secs(60);

const UNKNOWN: u8 = 0;
const ANSWERS: u8 = 1;
const DOES_NOT_ANSWER: u8 = 2;

/// How a GET that misses the local cache reaches a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Plan {
    /// GET alone; the value is not kept.
    Plain,
    /// GET, then `PTTL` for the key as a probe if it found a value.
    Probe,
    /// GET and `PTTL` pipelined.
    Pipeline,
}

/// The result of a `PTTL` sent to a node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// An integer reply.
    Answers,
    /// An unknown-command error or a reply that is not an integer, with its
    /// text.
    DoesNotAnswer(String),
    /// Another error, a timeout or a closed connection.
    Failed,
}

struct Node {
    addr: SocketAddr,
    state: AtomicU8,
    /// Milliseconds since `epoch` before which the node is not probed.
    next_probe_ms: AtomicU64,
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
                })
                .collect(),
        }
    }

    fn now_ms(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64
    }

    /// How the next GET to node `idx` that misses the local cache is sent.
    /// `Probe` is returned to one caller at a time: it holds the node's probe
    /// until it calls [`record`](Self::record).
    pub(crate) fn plan(&self, idx: usize) -> Plan {
        let node = &self.nodes[idx];
        if node.state.load(Ordering::Acquire) == ANSWERS {
            return Plan::Pipeline;
        }
        let now = self.now_ms();
        let next = node.next_probe_ms.load(Ordering::Acquire);
        if now < next {
            return Plan::Plain;
        }
        // Hold the probe for longer than it can take, so that no other
        // connection probes while this one does.
        let hold = now + 2 * PROBE_TIMEOUT.as_millis() as u64;
        match node
            .next_probe_ms
            .compare_exchange(next, hold, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => Plan::Probe,
            Err(_) => Plan::Plain,
        }
    }

    /// Give back a probe that `plan` returned and that was not sent, because
    /// the GET found no value or failed.
    pub(crate) fn record_unused(&self, idx: usize) {
        self.nodes[idx].next_probe_ms.store(0, Ordering::Release);
    }

    /// Record the result of a `PTTL` sent to node `idx`, by a probe or in a
    /// pipeline.
    pub(crate) fn record(&self, idx: usize, outcome: Outcome) {
        let node = &self.nodes[idx];
        let now = self.now_ms();
        match outcome {
            Outcome::Answers => {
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
            Outcome::Failed => {
                // A node that answered is asked again by the next GET; one
                // that was not known is left alone for a while.
                let retry = if node.state.load(Ordering::Acquire) == ANSWERS {
                    0
                } else {
                    now + RETRY_FAILED.as_millis() as u64
                };
                if node.state.load(Ordering::Acquire) != DOES_NOT_ANSWER {
                    node.state.store(UNKNOWN, Ordering::Release);
                }
                node.next_probe_ms.store(retry, Ordering::Release);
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

    #[test]
    fn one_caller_probes_an_unknown_node() {
        let s = support();
        assert_eq!(s.plan(0), Plan::Probe);
        assert_eq!(s.plan(0), Plan::Plain);
        // Nodes are independent.
        assert_eq!(s.plan(1), Plan::Probe);
    }

    #[test]
    fn a_node_that_answers_is_pipelined() {
        let s = support();
        assert_eq!(s.plan(0), Plan::Probe);
        s.record(0, Outcome::Answers);
        assert_eq!(s.plan(0), Plan::Pipeline);
        assert_eq!(s.plan(0), Plan::Pipeline);
    }

    #[test]
    fn a_node_that_does_not_answer_is_not_probed_until_the_recheck() {
        let s = support();
        assert_eq!(s.plan(0), Plan::Probe);
        s.record(0, Outcome::DoesNotAnswer("ERR unknown command".into()));
        assert_eq!(s.plan(0), Plan::Plain);
        // Past the recheck, it is probed again.
        s.nodes[0].next_probe_ms.store(0, Ordering::Release);
        assert_eq!(s.plan(0), Plan::Probe);
        s.record(0, Outcome::Answers);
        assert_eq!(s.plan(0), Plan::Pipeline);
    }

    #[test]
    fn an_unused_probe_is_given_back() {
        let s = support();
        assert_eq!(s.plan(0), Plan::Probe);
        s.record_unused(0);
        assert_eq!(s.plan(0), Plan::Probe);
    }

    #[test]
    fn a_failed_probe_waits_before_the_next() {
        let s = support();
        assert_eq!(s.plan(0), Plan::Probe);
        s.record(0, Outcome::Failed);
        assert_eq!(s.plan(0), Plan::Plain);
        let next = s.nodes[0].next_probe_ms.load(Ordering::Acquire);
        assert!(next >= RETRY_FAILED.as_millis() as u64, "{next}");
    }

    #[test]
    fn a_node_that_answered_is_probed_again_after_a_failure() {
        let s = support();
        s.record(0, Outcome::Answers);
        s.record(0, Outcome::Failed);
        assert_eq!(s.plan(0), Plan::Probe);
    }

    #[test]
    fn a_node_that_stops_answering_is_not_pipelined() {
        let s = support();
        s.record(0, Outcome::Answers);
        s.record(0, Outcome::DoesNotAnswer("ERR unknown command".into()));
        assert_eq!(s.plan(0), Plan::Plain);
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
