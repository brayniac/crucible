//! Async proxy worker using ringline's AsyncEventHandler.
//!
//! Each client connection gets a dedicated async task that:
//! 1. Connects to backend(s) on demand via `ringline_redis::Client`
//! 2. Reads commands from the client
//! 3. Checks the local cache for GET hits
//! 4. Forwards cache misses to the typed backend client
//! 5. Caches backend responses and sends them back to the client

use crate::cache::SharedCache;
use crate::config::Config;
use crate::pttl::{self, Outcome, Plan, PttlSupport};

use bytes::{Bytes, BytesMut};
use resp_proto::{Command, ParseError, Value};
use ringline::{AsyncEventHandler, ConnCtx, DriverCtx, RinglineBuilder};
use ringline_redis::Client;
use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

// ── Config channel ──────────────────────────────────────────────────────

/// Per-worker configuration passed through the config channel.
pub struct AsyncProxyWorkerConfig {
    pub worker_id: usize,
    pub config: Config,
    pub cache: Arc<SharedCache>,
    /// Whether each backend node answers `PTTL`, shared by all workers.
    pub(crate) pttl: Arc<PttlSupport>,
    pub shutdown: Arc<AtomicBool>,
    pub cpu_id: Option<usize>,
}

static ASYNC_CONFIG_CHANNEL: Mutex<Option<crossbeam_channel::Receiver<AsyncProxyWorkerConfig>>> =
    Mutex::new(None);

fn init_config_channel(rx: crossbeam_channel::Receiver<AsyncProxyWorkerConfig>) {
    let mut guard = ASYNC_CONFIG_CHANNEL.lock().unwrap();
    *guard = Some(rx);
}

fn recv_config() -> AsyncProxyWorkerConfig {
    let guard = ASYNC_CONFIG_CHANNEL.lock().unwrap();
    let rx = guard.as_ref().expect("config channel not initialized");
    rx.recv().expect("config channel closed")
}

// ── AsyncProxyHandler ───────────────────────────────────────────────────

/// Async proxy handler implementing ringline's AsyncEventHandler.
pub struct AsyncProxyHandler {
    #[allow(dead_code)]
    worker_id: usize,
    shutdown: Arc<AtomicBool>,
    cache: Arc<SharedCache>,
    pttl: Arc<PttlSupport>,
    backends: Vec<SocketAddr>,
    ring: ketama::Ring,
    password: Option<String>,
    username: Option<String>,
    tls_server_name: Option<String>,
    connect_timeout_ms: u64,
}

impl AsyncEventHandler for AsyncProxyHandler {
    fn on_accept(&self, client: ConnCtx) -> impl Future<Output = ()> + 'static {
        let cache = Arc::clone(&self.cache);
        let pttl = Arc::clone(&self.pttl);
        let backends = self.backends.clone();
        let ring = self.ring.clone();
        let password = self.password.clone();
        let username = self.username.clone();
        let tls_server_name = self.tls_server_name.clone();
        let connect_timeout_ms = self.connect_timeout_ms;
        Box::pin(handle_client(
            client,
            ring,
            backends,
            cache,
            pttl,
            password,
            username,
            tls_server_name,
            connect_timeout_ms,
        ))
    }

    fn on_tick(&mut self, ctx: &mut DriverCtx<'_>) {
        if self.shutdown.load(Ordering::Relaxed) {
            ctx.request_shutdown();
        }
    }

    fn create_for_worker(worker_id: usize) -> Self {
        let cfg = recv_config();

        // Pin to CPU if configured.
        if let Some(cpu) = cfg.cpu_id {
            set_cpu_affinity(cpu);
        }

        ::metrics::set_thread_shard(worker_id);

        let backends = cfg.config.backend.nodes.clone();
        assert!(!backends.is_empty(), "at least one backend node required");

        // Build ketama consistent hash ring from backend addresses.
        let server_ids: Vec<String> = backends.iter().map(|a| a.to_string()).collect();
        let ring = ketama::Ring::build(&server_ids.iter().map(|s| s.as_str()).collect::<Vec<_>>());

        info!(
            worker_id = cfg.worker_id,
            backends = ?backends,
            "Async worker starting"
        );

        AsyncProxyHandler {
            worker_id: cfg.worker_id,
            shutdown: cfg.shutdown,
            cache: cfg.cache,
            pttl: cfg.pttl,
            backends,
            ring,
            password: cfg.config.backend.password.clone(),
            username: cfg.config.backend.username.clone(),
            tls_server_name: cfg.config.backend.tls_server_name.clone(),
            connect_timeout_ms: cfg.config.backend.connect_timeout_ms,
        }
    }
}

// ── Client handler ──────────────────────────────────────────────────────

/// Handle a single client connection: route commands to backends via
/// ketama consistent hashing, establishing backend connections lazily.
#[allow(clippy::too_many_arguments)]
async fn handle_client(
    client: ConnCtx,
    ring: ketama::Ring,
    backends: Vec<SocketAddr>,
    cache: Arc<SharedCache>,
    pttl: Arc<PttlSupport>,
    password: Option<String>,
    username: Option<String>,
    tls_server_name: Option<String>,
    connect_timeout_ms: u64,
) {
    let mut conns: HashMap<usize, Client> = HashMap::new();
    let mut buf = BytesMut::with_capacity(4096);

    loop {
        // Wait for client data.
        let got = client
            .with_data(|data| {
                if data.is_empty() {
                    return ringline::ParseResult::Consumed(0);
                }
                buf.extend_from_slice(data);
                ringline::ParseResult::Consumed(data.len())
            })
            .await;

        if got == 0 {
            // Client disconnected.
            for (_, conn) in conns.drain() {
                conn.conn().close();
            }
            break;
        }

        // Parse and process all complete commands in the buffer.
        loop {
            if buf.is_empty() {
                break;
            }

            match Command::parse(&buf) {
                Ok((cmd, consumed)) => {
                    // Route the command to the appropriate backend.
                    let endpoint_idx = route_command(&cmd, &ring, backends.len());
                    let backend = match get_or_connect(
                        &client,
                        &mut conns,
                        &backends,
                        endpoint_idx,
                        password.as_deref(),
                        username.as_deref(),
                        tls_server_name.as_deref(),
                        connect_timeout_ms,
                    )
                    .await
                    {
                        Some(conn) => conn,
                        None => {
                            let _ = client.send(b"-ERR backend unavailable\r\n");
                            for (_, conn) in conns.drain() {
                                conn.conn().close();
                            }
                            return;
                        }
                    };

                    let node = Node {
                        pttl: &pttl,
                        idx: endpoint_idx,
                    };
                    match process_command(&cmd, &client, backend, node, &cache).await {
                        CommandResult::Responded => {}
                        CommandResult::ForwardedAndResponded => {}
                        CommandResult::BackendDisconnected => {
                            // Remove the failed backend; next use will reconnect.
                            if let Some(conn) = conns.remove(&endpoint_idx) {
                                conn.conn().close();
                            }
                            let _ = client.send(b"-ERR backend disconnected\r\n");
                        }
                        CommandResult::RespondedBackendUnusable => {
                            if let Some(conn) = conns.remove(&endpoint_idx) {
                                conn.conn().close();
                            }
                        }
                        CommandResult::RetryGet => {
                            // The pipelined PTTL closed the connection; send
                            // the GET alone over a new one.
                            if let Some(conn) = conns.remove(&endpoint_idx) {
                                conn.conn().close();
                            }
                            let Command::Get { key } = cmd else {
                                unreachable!("only a GET is retried")
                            };
                            let Some(backend) = get_or_connect(
                                &client,
                                &mut conns,
                                &backends,
                                endpoint_idx,
                                password.as_deref(),
                                username.as_deref(),
                                tls_server_name.as_deref(),
                                connect_timeout_ms,
                            )
                            .await
                            else {
                                let _ = client.send(b"-ERR backend disconnected\r\n");
                                let _ = buf.split_to(consumed);
                                continue;
                            };
                            let result = backend.get(key).await;
                            if let CommandResult::BackendDisconnected =
                                send_get_result(&client, result)
                            {
                                if let Some(conn) = conns.remove(&endpoint_idx) {
                                    conn.conn().close();
                                }
                                let _ = client.send(b"-ERR backend disconnected\r\n");
                            }
                        }
                    }
                    let _ = buf.split_to(consumed);
                }
                Err(ParseError::Incomplete) => break,
                Err(e) => {
                    warn!(error = ?e, "Client parse error");
                    let _ = client.send(b"-ERR protocol error\r\n");
                    for (_, conn) in conns.drain() {
                        conn.conn().close();
                    }
                    return;
                }
            }
        }
    }
}

/// Determine the backend endpoint index for a command using the ketama ring.
fn route_command(cmd: &Command<'_>, ring: &ketama::Ring, num_backends: usize) -> usize {
    if num_backends == 1 {
        return 0;
    }
    match cmd {
        // String commands with a key
        Command::Get { key }
        | Command::Set { key, .. }
        | Command::Del { key }
        | Command::Incr { key }
        | Command::Decr { key }
        | Command::IncrBy { key, .. }
        | Command::DecrBy { key, .. }
        | Command::Append { key, .. } => ring.route(key),
        // Hash commands
        Command::HSet { key, .. }
        | Command::HGet { key, .. }
        | Command::HMGet { key, .. }
        | Command::HGetAll { key }
        | Command::HDel { key, .. }
        | Command::HExists { key, .. }
        | Command::HLen { key }
        | Command::HKeys { key }
        | Command::HVals { key }
        | Command::HSetNx { key, .. }
        | Command::HIncrBy { key, .. } => ring.route(key),
        // List commands
        Command::LPush { key, .. }
        | Command::RPush { key, .. }
        | Command::LPop { key, .. }
        | Command::RPop { key, .. }
        | Command::LRange { key, .. }
        | Command::LLen { key }
        | Command::LIndex { key, .. }
        | Command::LSet { key, .. }
        | Command::LTrim { key, .. }
        | Command::LPushX { key, .. }
        | Command::RPushX { key, .. } => ring.route(key),
        // Set commands
        Command::SAdd { key, .. }
        | Command::SRem { key, .. }
        | Command::SMembers { key }
        | Command::SIsMember { key, .. }
        | Command::SMisMember { key, .. }
        | Command::SCard { key }
        | Command::SPop { key, .. }
        | Command::SRandMember { key, .. } => ring.route(key),
        // Key commands
        Command::Type { key } => ring.route(key),
        // MGet: route by first key (may span shards, but simple approach)
        Command::MGet { keys } => {
            if let Some(first) = keys.first() {
                ring.route(first)
            } else {
                0
            }
        }
        // Non-keyed commands go to endpoint 0.
        _ => 0,
    }
}

/// Get an existing backend connection or establish a new one lazily.
#[allow(clippy::too_many_arguments)]
async fn get_or_connect<'a>(
    client: &ConnCtx,
    conns: &'a mut HashMap<usize, Client>,
    backends: &[SocketAddr],
    idx: usize,
    password: Option<&str>,
    username: Option<&str>,
    tls_server_name: Option<&str>,
    connect_timeout_ms: u64,
) -> Option<&'a mut Client> {
    if let std::collections::hash_map::Entry::Vacant(e) = conns.entry(idx) {
        let addr = backends[idx];

        // Submit the connect request (with optional TLS and timeout).
        let connect_fut = match (tls_server_name, connect_timeout_ms > 0) {
            (Some(sni), true) => client.connect_tls_with_timeout(addr, sni, connect_timeout_ms),
            (Some(sni), false) => client.connect_tls(addr, sni),
            (None, true) => client.connect_with_timeout(addr, connect_timeout_ms),
            (None, false) => client.connect(addr),
        };

        let connect_fut = match connect_fut {
            Ok(fut) => fut,
            Err(e) => {
                warn!(error = %e, backend_addr = %addr, "Backend connect submission failed");
                return None;
            }
        };

        let ctx: ConnCtx = match connect_fut.await {
            Ok(ctx) => {
                debug!(
                    client_index = client.index(),
                    backend_index = ctx.index(),
                    backend_addr = %addr,
                    "Backend connected"
                );
                ctx
            }
            Err(e) => {
                warn!(error = %e, backend_addr = %addr, "Backend connect failed");
                return None;
            }
        };

        let mut redis_client = Client::new(ctx);

        // Authenticate if credentials are configured.
        if let Some(pw) = password {
            let auth_result = match username {
                Some(user) => redis_client.auth_username(user, pw).await,
                None => redis_client.auth(pw).await,
            };
            if let Err(e) = auth_result {
                warn!(error = %e, backend_addr = %addr, "Backend auth failed");
                redis_client.conn().close();
                return None;
            }
        }

        e.insert(redis_client);
    }
    conns.get_mut(&idx)
}

/// Result of processing a single command.
enum CommandResult {
    /// Response was sent directly (PING, cache hit).
    Responded,
    /// Command was forwarded to backend and response sent to client.
    ForwardedAndResponded,
    /// Backend connection was lost.
    BackendDisconnected,
    /// The client was answered, and the backend connection must not be used
    /// again: a probe timed out with its reply outstanding, or the backend
    /// closed it.
    RespondedBackendUnusable,
    /// The connection closed during a GET pipelined with `PTTL`; the client
    /// has not been answered, and the GET is to be sent alone over a new
    /// connection.
    RetryGet,
}

/// A backend node, for recording whether it answers `PTTL`.
#[derive(Clone, Copy)]
struct Node<'a> {
    pttl: &'a PttlSupport,
    idx: usize,
}

/// Process a single parsed command.
async fn process_command(
    cmd: &Command<'_>,
    client: &ConnCtx,
    backend: &mut Client,
    node: Node<'_>,
    cache: &SharedCache,
) -> CommandResult {
    match cmd {
        // ── PING: respond directly ──────────────────────────────────
        Command::Ping => {
            let _ = client.send(Value::PONG);
            CommandResult::Responded
        }

        // ── GET: check cache first, then backend ────────────────────
        Command::Get { key } => {
            // Cache hit: encode the raw value as a RESP bulk string.
            if let Some(data) = cache.with_value(key, Bytes::copy_from_slice) {
                send_bulk_string(client, &data);
                return CommandResult::Responded;
            }

            if !cache.is_enabled() {
                return send_get_result(client, backend.get(*key).await);
            }
            match node.pttl.plan(node.idx) {
                Plan::Plain => send_get_result(client, backend.get(*key).await),
                Plan::Probe => get_and_probe(client, backend, node, cache, key).await,
                Plan::Pipeline => get_with_pttl(client, backend, node, cache, key).await,
            }
        }

        // ── SET: forward to backend, invalidate cache ───────────────
        Command::Set {
            key,
            value,
            ex,
            px,
            nx,
            xx,
        } => {
            let ex = ex.map(|secs| secs.to_string());
            let px = px.map(|ms| ms.to_string());
            let req = set_request(key, value, ex.as_deref(), px.as_deref(), *nx, *xx);
            let result = backend.cmd(&req).await;
            // The local cache only ever holds values read from the backend, so
            // a SET, stored or not, removes the key and never writes it. This
            // runs after the reply: a GET on another connection may have read
            // the old value and cached it while the SET was in flight. Until
            // then, a GET may answer the old value, as it may for any write
            // that has not completed.
            cache.delete(key);
            send_result(client, result)
        }

        // ── DEL: forward to backend, invalidate cache ───────────────
        Command::Del { key } => {
            cache.delete(key);
            let result = backend.del(*key).await.map(|n| Value::Integer(n as i64));
            send_result(client, result)
        }

        // ── MGET: forward to backend ────────────────────────────────
        Command::MGet { keys } => {
            let key_slices: Vec<&[u8]> = keys.to_vec();
            let result = backend.mget(&key_slices).await.map(|values| {
                let arr: Vec<Value> = values
                    .into_iter()
                    .map(|v| match v {
                        Some(data) => Value::BulkString(data),
                        None => Value::Null,
                    })
                    .collect();
                Value::Array(arr)
            });
            send_result(client, result)
        }

        // ── INCR/DECR/INCRBY/DECRBY ────────────────────────────────
        Command::Incr { key } => {
            cache.delete(key);
            let result = backend.incr(*key).await.map(Value::Integer);
            send_result(client, result)
        }
        Command::Decr { key } => {
            cache.delete(key);
            let result = backend.decr(*key).await.map(Value::Integer);
            send_result(client, result)
        }
        Command::IncrBy { key, delta } => {
            cache.delete(key);
            let result = backend.incrby(*key, *delta).await.map(Value::Integer);
            send_result(client, result)
        }
        Command::DecrBy { key, delta } => {
            cache.delete(key);
            let result = backend.decrby(*key, *delta).await.map(Value::Integer);
            send_result(client, result)
        }
        Command::Append { key, value } => {
            cache.delete(key);
            let result = backend.append(*key, *value).await.map(Value::Integer);
            send_result(client, result)
        }

        // ── Hash commands ───────────────────────────────────────────
        Command::HGet { key, field } => {
            let result = backend.hget(*key, *field).await.map(|v| match v {
                Some(data) => Value::BulkString(data),
                None => Value::Null,
            });
            send_result(client, result)
        }
        Command::HSet { key, fields } => {
            cache.delete(key);
            // The typed client only supports single field hset, so use raw cmd
            // for multi-field HSET to send it in one round trip.
            if fields.len() == 1 {
                let (field, value) = fields[0];
                let result = backend
                    .hset(*key, field, value)
                    .await
                    .map(|is_new| Value::Integer(if is_new { 1 } else { 0 }));
                send_result(client, result)
            } else {
                let result = forward_raw_value(backend, cmd).await;
                send_result(client, result)
            }
        }
        Command::HGetAll { key } => {
            let result = backend.hgetall(*key).await.map(|pairs| {
                let mut arr = Vec::with_capacity(pairs.len() * 2);
                for (f, v) in pairs {
                    arr.push(Value::BulkString(f));
                    arr.push(Value::BulkString(v));
                }
                Value::Array(arr)
            });
            send_result(client, result)
        }
        Command::HMGet { key, fields } => {
            let field_slices: Vec<&[u8]> = fields.to_vec();
            let result = backend.hmget(*key, &field_slices).await.map(|values| {
                let arr: Vec<Value> = values
                    .into_iter()
                    .map(|v| match v {
                        Some(data) => Value::BulkString(data),
                        None => Value::Null,
                    })
                    .collect();
                Value::Array(arr)
            });
            send_result(client, result)
        }
        Command::HDel { key, fields } => {
            cache.delete(key);
            let field_slices: Vec<&[u8]> = fields.to_vec();
            let result = backend.hdel(*key, &field_slices).await.map(Value::Integer);
            send_result(client, result)
        }
        Command::HExists { key, field } => {
            let result = backend
                .hexists(*key, *field)
                .await
                .map(|exists| Value::Integer(if exists { 1 } else { 0 }));
            send_result(client, result)
        }
        Command::HLen { key } => {
            let result = backend.hlen(*key).await.map(Value::Integer);
            send_result(client, result)
        }
        Command::HKeys { key } => {
            let result = backend
                .hkeys(*key)
                .await
                .map(|keys| Value::Array(keys.into_iter().map(Value::BulkString).collect()));
            send_result(client, result)
        }
        Command::HVals { key } => {
            let result = backend
                .hvals(*key)
                .await
                .map(|vals| Value::Array(vals.into_iter().map(Value::BulkString).collect()));
            send_result(client, result)
        }
        Command::HSetNx { key, field, value } => {
            cache.delete(key);
            let result = backend
                .hsetnx(*key, *field, *value)
                .await
                .map(|is_new| Value::Integer(if is_new { 1 } else { 0 }));
            send_result(client, result)
        }
        Command::HIncrBy { key, field, delta } => {
            cache.delete(key);
            let result = backend
                .hincrby(*key, *field, *delta)
                .await
                .map(Value::Integer);
            send_result(client, result)
        }

        // ── List commands ───────────────────────────────────────────
        Command::LPush { key, values } => {
            cache.delete(key);
            let val_slices: Vec<&[u8]> = values.to_vec();
            let result = backend.lpush(*key, &val_slices).await.map(Value::Integer);
            send_result(client, result)
        }
        Command::RPush { key, values } => {
            cache.delete(key);
            let val_slices: Vec<&[u8]> = values.to_vec();
            let result = backend.rpush(*key, &val_slices).await.map(Value::Integer);
            send_result(client, result)
        }
        Command::LPop { key, .. } => {
            cache.delete(key);
            let result = backend.lpop(*key).await.map(|v| match v {
                Some(data) => Value::BulkString(data),
                None => Value::Null,
            });
            send_result(client, result)
        }
        Command::RPop { key, .. } => {
            cache.delete(key);
            let result = backend.rpop(*key).await.map(|v| match v {
                Some(data) => Value::BulkString(data),
                None => Value::Null,
            });
            send_result(client, result)
        }
        Command::LLen { key } => {
            let result = backend.llen(*key).await.map(Value::Integer);
            send_result(client, result)
        }
        Command::LIndex { key, index } => {
            let result = backend.lindex(*key, *index).await.map(|v| match v {
                Some(data) => Value::BulkString(data),
                None => Value::Null,
            });
            send_result(client, result)
        }
        Command::LRange { key, start, stop } => {
            let result = backend
                .lrange(*key, *start, *stop)
                .await
                .map(|items| Value::Array(items.into_iter().map(Value::BulkString).collect()));
            send_result(client, result)
        }
        Command::LTrim { key, start, stop } => {
            cache.delete(key);
            let result = backend
                .ltrim(*key, *start, *stop)
                .await
                .map(|()| Value::SimpleString(Bytes::from_static(b"OK")));
            send_result(client, result)
        }
        Command::LSet { key, index, value } => {
            cache.delete(key);
            let result = backend
                .lset(*key, *index, *value)
                .await
                .map(|()| Value::SimpleString(Bytes::from_static(b"OK")));
            send_result(client, result)
        }
        Command::LPushX { key, values } => {
            cache.delete(key);
            // Client only supports single value lpushx; for multi, use first.
            if let Some(first) = values.first() {
                let result = backend.lpushx(*key, *first).await.map(Value::Integer);
                send_result(client, result)
            } else {
                let _ = client.send(b":0\r\n");
                CommandResult::Responded
            }
        }
        Command::RPushX { key, values } => {
            cache.delete(key);
            if let Some(first) = values.first() {
                let result = backend.rpushx(*key, *first).await.map(Value::Integer);
                send_result(client, result)
            } else {
                let _ = client.send(b":0\r\n");
                CommandResult::Responded
            }
        }

        // ── Set commands ────────────────────────────────────────────
        Command::SAdd { key, members } => {
            cache.delete(key);
            let mem_slices: Vec<&[u8]> = members.to_vec();
            let result = backend.sadd(*key, &mem_slices).await.map(Value::Integer);
            send_result(client, result)
        }
        Command::SRem { key, members } => {
            cache.delete(key);
            let mem_slices: Vec<&[u8]> = members.to_vec();
            let result = backend.srem(*key, &mem_slices).await.map(Value::Integer);
            send_result(client, result)
        }
        Command::SMembers { key } => {
            let result = backend
                .smembers(*key)
                .await
                .map(|members| Value::Array(members.into_iter().map(Value::BulkString).collect()));
            send_result(client, result)
        }
        Command::SCard { key } => {
            let result = backend.scard(*key).await.map(Value::Integer);
            send_result(client, result)
        }
        Command::SIsMember { key, member } => {
            let result = backend
                .sismember(*key, *member)
                .await
                .map(|exists| Value::Integer(if exists { 1 } else { 0 }));
            send_result(client, result)
        }
        Command::SMisMember { key, members } => {
            let mem_slices: Vec<&[u8]> = members.to_vec();
            let result = backend.smismember(*key, &mem_slices).await.map(|bools| {
                Value::Array(
                    bools
                        .into_iter()
                        .map(|b| Value::Integer(if b { 1 } else { 0 }))
                        .collect(),
                )
            });
            send_result(client, result)
        }
        Command::SPop { key, .. } => {
            cache.delete(key);
            let result = backend.spop(*key).await.map(|v| match v {
                Some(data) => Value::BulkString(data),
                None => Value::Null,
            });
            send_result(client, result)
        }
        Command::SRandMember { key, count } => {
            let count = count.unwrap_or(1);
            let result = backend
                .srandmember(*key, count)
                .await
                .map(|members| Value::Array(members.into_iter().map(Value::BulkString).collect()));
            send_result(client, result)
        }

        // ── Key commands ────────────────────────────────────────────
        Command::Type { key } => {
            let result = backend
                .key_type(*key)
                .await
                .map(|t| Value::SimpleString(Bytes::from(t)));
            send_result(client, result)
        }

        // ── Server commands ─────────────────────────────────────────
        Command::FlushDb => {
            let result = backend
                .flushdb()
                .await
                .map(|()| Value::SimpleString(Bytes::from_static(b"OK")));
            send_result(client, result)
        }
        Command::FlushAll => {
            let result = backend
                .flushall()
                .await
                .map(|()| Value::SimpleString(Bytes::from_static(b"OK")));
            send_result(client, result)
        }

        // ── Config ──────────────────────────────────────────────────
        Command::Config { .. } | Command::Cluster { .. } => {
            // Forward raw for complex admin commands.
            let result = forward_raw_value(backend, cmd).await;
            send_result(client, result)
        }

        // ── Unsupported commands ────────────────────────────────────
        _ => {
            send_error(client, "unsupported command");
            CommandResult::Responded
        }
    }
}

// ── Response helpers ────────────────────────────────────────────────────

/// Send a RESP bulk string to the client connection.
fn send_bulk_string(client: &ConnCtx, data: &[u8]) {
    let mut buf = BytesMut::with_capacity(data.len() + 16);
    buf.extend_from_slice(b"$");
    write_usize(&mut buf, data.len());
    buf.extend_from_slice(b"\r\n");
    buf.extend_from_slice(data);
    buf.extend_from_slice(b"\r\n");
    let _ = client.send(&buf);
}

/// Encode a `resp_proto::Value` into RESP wire format and send to the client.
fn send_value(client: &ConnCtx, value: &Value) {
    let len = value.encoded_len();
    let mut buf = vec![0u8; len];
    value.encode(&mut buf);
    let _ = client.send(&buf);
}

/// Send an error response to the client.
fn send_error(client: &ConnCtx, msg: &str) {
    let mut buf = BytesMut::with_capacity(msg.len() + 8);
    buf.extend_from_slice(b"-ERR ");
    buf.extend_from_slice(msg.as_bytes());
    buf.extend_from_slice(b"\r\n");
    let _ = client.send(&buf);
}

/// Convert a typed client result to a wire response and send to the client.
fn send_result(client: &ConnCtx, result: Result<Value, ringline_redis::Error>) -> CommandResult {
    match result {
        Ok(value) => {
            send_value(client, &value);
            CommandResult::ForwardedAndResponded
        }
        Err(ringline_redis::Error::ConnectionClosed) => CommandResult::BackendDisconnected,
        Err(e) => {
            send_error(client, &e.to_string());
            CommandResult::ForwardedAndResponded
        }
    }
}

/// Answer the client with the result of a plain GET.
fn send_get_result(
    client: &ConnCtx,
    result: Result<Option<Bytes>, ringline_redis::Error>,
) -> CommandResult {
    match result {
        Ok(Some(value)) => {
            send_bulk_string(client, &value);
            CommandResult::ForwardedAndResponded
        }
        Ok(None) => {
            let _ = client.send(Value::NULL_BULK);
            CommandResult::ForwardedAndResponded
        }
        Err(e) => send_result(client, Err(e)),
    }
}

/// GET from a node not known to answer `PTTL`: the GET alone, answered at
/// once, then, if it found a value, `PTTL` for the key alone with a bounded
/// wait. Nothing is pipelined after the `PTTL`, because crucible-server
/// discards what follows an unknown command in the same read.
async fn get_and_probe(
    client: &ConnCtx,
    backend: &mut Client,
    node: Node<'_>,
    cache: &SharedCache,
    key: &[u8],
) -> CommandResult {
    let sent = Instant::now();
    let value = match backend.get(key).await {
        Ok(Some(value)) => value,
        result => {
            // Nothing to keep, so nothing learned; the next GET probes.
            node.pttl.record_unused(node.idx);
            return send_get_result(client, result);
        }
    };
    send_bulk_string(client, &value);

    let req = pttl_request(key);
    let reply = match ringline::try_timeout(pttl::PROBE_TIMEOUT, backend.cmd(&req)) {
        Ok(probe) => probe.await,
        Err(_) => {
            // No timer for the wait; the probe is not sent.
            node.pttl.record_unused(node.idx);
            return CommandResult::ForwardedAndResponded;
        }
    };
    match reply {
        Ok(Ok(Value::Integer(ms))) => {
            node.pttl.record(node.idx, Outcome::Answers);
            if let Some(ttl) = local_ttl(ms, sent.elapsed(), cache.default_ttl()) {
                cache.set_with_ttl(key, &value, ttl);
            }
            CommandResult::ForwardedAndResponded
        }
        Ok(Ok(other)) => {
            node.pttl
                .record(node.idx, Outcome::DoesNotAnswer(format!("{other:?}")));
            CommandResult::ForwardedAndResponded
        }
        Ok(Err(ringline_redis::Error::Redis(msg))) if pttl::is_unknown_command(&msg) => {
            node.pttl.record(node.idx, Outcome::DoesNotAnswer(msg));
            CommandResult::ForwardedAndResponded
        }
        Ok(Err(e @ ringline_redis::Error::Redis(_))) => {
            debug!(error = %e, "PTTL probe refused");
            node.pttl.record(node.idx, Outcome::Failed);
            CommandResult::ForwardedAndResponded
        }
        Ok(Err(e)) => {
            debug!(error = %e, "PTTL probe failed");
            node.pttl.record(node.idx, Outcome::Failed);
            CommandResult::RespondedBackendUnusable
        }
        Err(_elapsed) => {
            // The reply may still come and would be read as the reply to the
            // next command.
            debug!("PTTL probe timed out");
            node.pttl.record(node.idx, Outcome::Failed);
            CommandResult::RespondedBackendUnusable
        }
    }
}

/// GET from a node that answers `PTTL`: GET and `PTTL` pipelined. The PTTL is
/// read right after the GET on the same connection, so unless another write
/// lands between the two it is the expiry of the value the GET returned.
async fn get_with_pttl(
    client: &ConnCtx,
    backend: &mut Client,
    node: Node<'_>,
    cache: &SharedCache,
    key: &[u8],
) -> CommandResult {
    let sent = Instant::now();
    let result = backend
        .pipeline()
        .get(key)
        .cmd(&pttl_request(key))
        .execute()
        .await;
    match result.as_deref() {
        Ok([Value::BulkString(value), Value::Integer(ms)]) => {
            if let Some(ttl) = local_ttl(*ms, sent.elapsed(), cache.default_ttl()) {
                cache.set_with_ttl(key, value, ttl);
            }
            send_bulk_string(client, value);
            CommandResult::ForwardedAndResponded
        }
        Ok([Value::Null, _]) => {
            let _ = client.send(Value::NULL_BULK);
            CommandResult::ForwardedAndResponded
        }
        Ok([Value::BulkString(value), other]) => {
            node.pttl
                .record(node.idx, Outcome::DoesNotAnswer(format!("{other:?}")));
            send_bulk_string(client, value);
            CommandResult::ForwardedAndResponded
        }
        Ok(_) => send_result(client, Err(ringline_redis::Error::UnexpectedResponse)),
        Err(ringline_redis::Error::Redis(msg)) => {
            // The pipeline reports one error for either command. Send the GET
            // alone: an error of its own, such as WRONGTYPE, comes back from
            // that, and a value means PTTL was the one refused.
            let msg = msg.clone();
            let get = backend.get(key).await;
            if get.is_ok() && pttl::is_unknown_command(&msg) {
                node.pttl.record(node.idx, Outcome::DoesNotAnswer(msg));
            }
            send_get_result(client, get)
        }
        Err(ringline_redis::Error::ConnectionClosed) => {
            node.pttl.record(node.idx, Outcome::Failed);
            CommandResult::RetryGet
        }
        Err(_) => send_result(client, result.map(|_| Value::Null)),
    }
}

/// `PTTL key`: the milliseconds until `key` expires, -1 if it has no expiry,
/// -2 if it does not exist.
fn pttl_request(key: &[u8]) -> resp_proto::Request<'_> {
    resp_proto::Request::cmd(b"PTTL").arg(key)
}

/// How long the local cache may keep a value read from the backend, or `None`
/// if it must not keep it.
///
/// `pttl` is the backend's `PTTL` reply for the key, read after the value, and
/// `elapsed` the time since the request was sent. The backend measured `pttl`
/// after the request was sent, so the value expires no earlier than `pttl -
/// elapsed` from now. The local cache drops the fraction of a second from a
/// TTL, so a TTL under one second would be expired on arrival and is not
/// stored.
fn local_ttl(pttl: i64, elapsed: Duration, default: Duration) -> Option<Duration> {
    let ttl = match pttl {
        -1 => default,
        ms if ms >= 0 => Duration::from_millis(ms as u64)
            .checked_sub(elapsed)?
            .min(default),
        // -2: the key was deleted or expired after the GET.
        _ => return None,
    };
    (ttl >= Duration::from_secs(1)).then_some(ttl)
}

/// The SET sent to the backend for a client's SET: every option the client
/// gave, in the order EX, PX, NX, XX. The backend answers the combinations it
/// does not accept, such as EX with PX or NX with XX, with an error, as it
/// would for the client.
fn set_request<'a>(
    key: &'a [u8],
    value: &'a [u8],
    ex: Option<&'a str>,
    px: Option<&'a str>,
    nx: bool,
    xx: bool,
) -> resp_proto::Request<'a> {
    let mut req = resp_proto::Request::cmd(b"SET").arg(key).arg(value);
    if let Some(secs) = ex {
        req = req.arg(b"EX").arg(secs.as_bytes());
    }
    if let Some(ms) = px {
        req = req.arg(b"PX").arg(ms.as_bytes());
    }
    if nx {
        req = req.arg(b"NX");
    }
    if xx {
        req = req.arg(b"XX");
    }
    req
}

/// Forward a command to the backend using raw `cmd()` and return the raw Value.
/// Used for commands with complex flags not covered by typed methods.
async fn forward_raw_value(
    backend: &mut Client,
    cmd: &Command<'_>,
) -> Result<Value, ringline_redis::Error> {
    let req = build_request(cmd);
    backend.cmd(&req).await
}

/// Build a `resp_proto::Request` from a parsed `Command`.
fn build_request<'a>(cmd: &Command<'a>) -> resp_proto::Request<'a> {
    match cmd {
        Command::Get { key } => resp_proto::Request::get(key),
        Command::Set { .. } => unreachable!("SET is sent with set_request"),
        Command::Del { key } => resp_proto::Request::del(key),
        Command::Config { subcommand, args } => {
            let mut req = resp_proto::Request::cmd(b"CONFIG").arg(subcommand);
            for arg in args {
                req = req.arg(arg);
            }
            req
        }
        Command::Cluster { subcommand, args } => {
            let mut req = resp_proto::Request::cmd(b"CLUSTER").arg(subcommand);
            for arg in args {
                req = req.arg(arg);
            }
            req
        }
        // Multi-field HSET
        Command::HSet { key, fields } => {
            let mut req = resp_proto::Request::cmd(b"HSET").arg(key);
            for (field, value) in fields {
                req = req.arg(field).arg(value);
            }
            req
        }
        _ => resp_proto::Request::cmd(b"PING"),
    }
}

#[inline]
fn write_usize(buf: &mut BytesMut, mut n: usize) {
    if n == 0 {
        buf.extend_from_slice(b"0");
        return;
    }
    let mut digits = [0u8; 20];
    let mut i = 20;
    while n > 0 {
        i -= 1;
        digits[i] = b'0' + (n % 10) as u8;
        n /= 10;
    }
    buf.extend_from_slice(&digits[i..]);
}

// ── Public API ──────────────────────────────────────────────────────────

/// Run the proxy in async mode with the given configuration.
pub fn run_async(
    config: &Config,
    shutdown: Arc<AtomicBool>,
) -> Result<(), Box<dyn std::error::Error>> {
    let num_workers = config.threads();
    let cpu_affinity = config.cpu_affinity();
    let listen_addr = config.proxy.listen;

    info!(
        workers = num_workers,
        listen = %listen_addr,
        backend = ?config.backend.nodes,
        mode = "async",
        "Starting async proxy"
    );

    // Create shared cache.
    let cache = Arc::new(SharedCache::new(&config.cache));
    if cache.is_enabled() {
        info!(
            heap_size = config.cache.heap_size,
            segment_size = config.cache.segment_size,
            ttl_ms = config.cache.ttl_ms,
            eviction = ?config.cache.eviction,
            "Shared cache enabled"
        );
    }

    let pttl = Arc::new(PttlSupport::new(&config.backend.nodes));

    // Set up config channel.
    let (config_tx, config_rx) = crossbeam_channel::bounded::<AsyncProxyWorkerConfig>(num_workers);
    for worker_id in 0..num_workers {
        let cpu_id = cpu_affinity
            .as_ref()
            .map(|cpus| cpus[worker_id % cpus.len()]);

        config_tx
            .send(AsyncProxyWorkerConfig {
                worker_id,
                config: config.clone(),
                cache: Arc::clone(&cache),
                pttl: Arc::clone(&pttl),
                shutdown: Arc::clone(&shutdown),
                cpu_id,
            })
            .expect("failed to queue worker config");
    }
    init_config_channel(config_rx);

    // Build ringline config.
    let krio_config = ringline::ConfigBuilder::new()
        .recv_buffer(
            config.uring.buffer_count.next_power_of_two(),
            config.uring.buffer_size as u32,
        )
        .workers(num_workers)
        .pin_to_core(false) // We pin in create_for_worker.
        .core_offset(0)
        .sq_entries(config.uring.sq_depth)
        .tcp_nodelay(true)
        .build()?;

    // Launch ringline with async event handler.
    let (shutdown_handle, handles) = RinglineBuilder::new(krio_config)
        .bind(listen_addr)
        .launch::<AsyncProxyHandler>()?;

    // Wait for shutdown signal.
    while !shutdown.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(100));
    }

    info!("Shutdown signal received, stopping async workers...");

    shutdown_handle.shutdown();

    let drain_timeout = Duration::from_secs(config.shutdown.drain_timeout_secs);
    let drain_start = std::time::Instant::now();
    for handle in handles {
        let remaining = drain_timeout.saturating_sub(drain_start.elapsed());
        if remaining.is_zero() {
            warn!("Drain timeout reached");
            break;
        }
        let _ = handle.join();
    }

    info!("Async proxy shutdown complete");
    Ok(())
}

// ── CPU affinity ────────────────────────────────────────────────────────

#[cfg(target_os = "linux")]
fn set_cpu_affinity(cpu: usize) {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
    }
}

#[cfg(not(target_os = "linux"))]
fn set_cpu_affinity(_cpu: usize) {}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode(req: &resp_proto::Request<'_>) -> Vec<u8> {
        let mut buf = vec![0u8; req.encoded_len()];
        req.encode(&mut buf);
        buf
    }

    fn resp_array(args: &[&[u8]]) -> Vec<u8> {
        let mut out = format!("*{}\r\n", args.len()).into_bytes();
        for arg in args {
            out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
            out.extend_from_slice(arg);
            out.extend_from_slice(b"\r\n");
        }
        out
    }

    #[test]
    fn set_request_sends_every_option() {
        for bits in 0..16u8 {
            let ex = (bits & 1 != 0).then_some("10");
            let px = (bits & 2 != 0).then_some("1500");
            let nx = bits & 4 != 0;
            let xx = bits & 8 != 0;
            let mut expected: Vec<&[u8]> = vec![b"SET", b"k", b"v"];
            if let Some(s) = ex {
                expected.extend([b"EX" as &[u8], s.as_bytes()]);
            }
            if let Some(s) = px {
                expected.extend([b"PX" as &[u8], s.as_bytes()]);
            }
            if nx {
                expected.push(b"NX");
            }
            if xx {
                expected.push(b"XX");
            }
            assert_eq!(
                encode(&set_request(b"k", b"v", ex, px, nx, xx)),
                resp_array(&expected),
                "ex={ex:?} px={px:?} nx={nx} xx={xx}"
            );
        }
    }

    const DEFAULT: Duration = Duration::from_secs(300);

    #[test]
    fn local_ttl_without_expiry_is_the_default() {
        assert_eq!(local_ttl(-1, Duration::ZERO, DEFAULT), Some(DEFAULT));
    }

    #[test]
    fn local_ttl_of_a_missing_key_is_none() {
        assert_eq!(local_ttl(-2, Duration::ZERO, DEFAULT), None);
    }

    #[test]
    fn local_ttl_is_the_backend_ttl_less_the_elapsed_time() {
        assert_eq!(
            local_ttl(5_000, Duration::from_millis(200), DEFAULT),
            Some(Duration::from_millis(4_800))
        );
    }

    #[test]
    fn local_ttl_never_exceeds_the_default() {
        assert_eq!(local_ttl(600_000, Duration::ZERO, DEFAULT), Some(DEFAULT));
    }

    #[test]
    fn local_ttl_under_a_second_is_none() {
        assert_eq!(local_ttl(999, Duration::ZERO, DEFAULT), None);
        assert_eq!(local_ttl(1_100, Duration::from_millis(200), DEFAULT), None);
        assert_eq!(local_ttl(100, Duration::from_millis(200), DEFAULT), None);
    }
}
