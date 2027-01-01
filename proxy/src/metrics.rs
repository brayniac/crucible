//! Proxy metrics using sharded counters to avoid contention.

use metrics::{Counter, CounterGroup};
use metriken::{Gauge, metric};

// Counter groups (sharded storage) - each group can hold up to 16 counters
static CLIENT: CounterGroup = CounterGroup::new();
static BACKEND: CounterGroup = CounterGroup::new();
static CACHE: CounterGroup = CounterGroup::new();

/// Counter slot indices for client metrics.
mod client {
    pub const COMMANDS: usize = 0;
    pub const PARSE_ERRORS: usize = 1;
}

/// Counter slot indices for backend metrics.
mod backend {
    pub const REQUESTS: usize = 0;
    pub const RESPONSES: usize = 1;
}

/// Counter slot indices for cache metrics.
mod cache {
    pub const HITS: usize = 0;
    pub const MISSES: usize = 1;
    pub const SET_ERRORS: usize = 2;
}

/// Client connections being served now. A connection the proxy has answered
/// for the last time and keeps open for up to 5 seconds, until the client
/// closes it, is not counted.
#[metric(name = "proxy_client_connections")]
pub static CLIENT_CONNECTIONS: Gauge = Gauge::new();

/// Commands received from clients, including ones refused as malformed
/// but well framed, and QUIT. A request whose framing is broken, or that is
/// over the size limit, which closes the connection, is counted in
/// [`PARSE_ERRORS`] alone.
#[metric(name = "proxy_client_commands")]
pub static CLIENT_COMMANDS: Counter = Counter::new(&CLIENT, client::COMMANDS);

/// Client requests the proxy refused, and answered with an error: broken
/// framing, a command the parser does not know, wrong arguments, or a
/// request over the size limit.
#[metric(name = "proxy_parse_errors")]
pub static PARSE_ERRORS: Counter = Counter::new(&CLIENT, client::PARSE_ERRORS);

/// Commands sent to a backend for a client, counted when they are sent,
/// before the reply is waited for: one whose client leaves, or whose backend
/// never answers, is counted. A send on a connection that had closed counts
/// although nothing reached the backend, and so does the send that follows
/// it. A GET sent with its PTTL counts once; if the GET is then sent again
/// alone, that counts again. An MGET counts once for each node it is sent
/// to, and a command sent to every node once for each node. AUTH and the
/// proxy's own PTTL probes are not counted. PING, and commands the proxy does
/// not support, are not sent to a backend and not counted.
#[metric(name = "proxy_backend_requests")]
pub static BACKEND_REQUESTS: Counter = Counter::new(&BACKEND, backend::REQUESTS);

/// Replies received from a backend, values and errors it sent alike. Never
/// more than [`BACKEND_REQUESTS`].
#[metric(name = "proxy_backend_responses")]
pub static BACKEND_RESPONSES: Counter = Counter::new(&BACKEND, backend::RESPONSES);

/// GETs answered from the local cache (only when it is enabled).
#[metric(name = "proxy_cache_hits")]
pub static CACHE_HITS: Counter = Counter::new(&CACHE, cache::HITS);

/// GETs the local cache did not answer (only when it is enabled).
#[metric(name = "proxy_cache_misses")]
pub static CACHE_MISSES: Counter = Counter::new(&CACHE, cache::MISSES);

/// Local cache SET errors.
#[metric(name = "proxy_cache_set_errors")]
pub static CACHE_SET_ERRORS: Counter = Counter::new(&CACHE, cache::SET_ERRORS);
