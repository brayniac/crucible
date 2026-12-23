//! Worker thread for in-process cache benchmarking.

use crate::config::{Config, OnHit};
use crate::keygen::KeySource;
use crate::metrics;
use crate::ratelimit::DynamicRateLimiter;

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

/// Run a single worker thread.
pub fn run_worker<C: Cache>(
    id: usize,
    config: &Config,
    cache: &Arc<C>,
    shared: &SharedState,
    ratelimiter: Option<&DynamicRateLimiter>,
    prefill_range: Option<std::ops::Range<usize>>,
) {
    // Set this thread's shard ID for metrics
    metrics::set_thread_shard(id);

    let key_len = config.workload.keyspace.length;
    let value_len = config.workload.values.length;
    let get_threshold = config.workload.commands.get;
    let set_threshold = get_threshold + config.workload.commands.set;

    // Pre-allocate buffers
    let mut key_buf = vec![0u8; key_len];
    let mut value_buf = vec![0u8; value_len];

    let key_source = KeySource::new(&config.workload.keyspace);
    let on_hit = config.workload.values.on_hit;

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

        // Rate limiting
        if let Some(rl) = ratelimiter
            && !rl.try_acquire()
        {
            std::hint::spin_loop();
            continue;
        }

        // Generate random key
        let key_id = key_source.next(&mut rng);
        write_key(&mut key_buf, key_id);

        // Roll command
        let roll: u8 = rng.random_range(0..100);
        let recording = phase == Phase::Running;

        if roll < get_threshold {
            // GET
            let (hit, elapsed_ns) = get_value(cache.as_ref(), &key_buf, on_hit);

            if recording {
                metrics::GET_COUNT.increment();
                metrics::COMPLETED_COUNT.increment();
                if hit {
                    metrics::CACHE_HITS.increment();
                } else {
                    metrics::CACHE_MISSES.increment();
                }
                let _ = metrics::RESPONSE_LATENCY.increment(elapsed_ns);
                let _ = metrics::GET_LATENCY.increment(elapsed_ns);
            }
        } else if roll < set_threshold {
            // SET — regenerate value for variety
            rng.fill_bytes(&mut value_buf);
            let start = Instant::now();
            let result = cache.set(&key_buf, &value_buf, None);
            let elapsed_ns = start.elapsed().as_nanos() as u64;

            if recording {
                metrics::SET_COUNT.increment();
                metrics::COMPLETED_COUNT.increment();
                if result.is_err() {
                    metrics::SET_ERRORS.increment();
                }
                let _ = metrics::RESPONSE_LATENCY.increment(elapsed_ns);
                let _ = metrics::SET_LATENCY.increment(elapsed_ns);
            }
        } else {
            // DELETE
            let start = Instant::now();
            cache.delete(&key_buf);
            let elapsed_ns = start.elapsed().as_nanos() as u64;

            if recording {
                metrics::DELETE_COUNT.increment();
                metrics::COMPLETED_COUNT.increment();
                let _ = metrics::RESPONSE_LATENCY.increment(elapsed_ns);
                let _ = metrics::DELETE_LATENCY.increment(elapsed_ns);
            }
        }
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

/// One GET. Returns (hit, lookup nanoseconds).
///
/// With `OnHit::None` the timer stops when `with_value` returns. With
/// `OnHit::Read` a hit stops it on entry to the closure, before the value is
/// read, so the interval also leaves out the release of the item reference.
/// A miss is timed to the return of `with_value` in both.
#[inline]
fn get_value<C: Cache>(cache: &C, key: &[u8], on_hit: OnHit) -> (bool, u64) {
    get_value_with(cache, key, on_hit, |sum| {
        std::hint::black_box(sum);
    })
}

/// `get_value` with the checksum handed to `sink` instead of `black_box`.
#[inline]
fn get_value_with<C: Cache>(
    cache: &C,
    key: &[u8],
    on_hit: OnHit,
    sink: impl FnOnce(u64),
) -> (bool, u64) {
    let start = Instant::now();
    match on_hit {
        OnHit::None => {
            let hit = cache.with_value(key, |_| ()).is_some();
            (hit, start.elapsed().as_nanos() as u64)
        }
        OnHit::Read => {
            let r = cache.with_value(key, |v| {
                let found = Instant::now();
                sink(checksum(v));
                found
            });
            match r {
                Some(found) => (true, found.duration_since(start).as_nanos() as u64),
                None => (false, start.elapsed().as_nanos() as u64),
            }
        }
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
    use super::*;
    use heap_cache::HeapCache;

    fn heap() -> HeapCache {
        HeapCache::builder()
            .memory_limit(16 << 20)
            .hashtable_power(12)
            .build()
            .expect("heap cache")
    }

    #[test]
    fn checksum_covers_every_byte() {
        for len in 0..40usize {
            let v: Vec<u8> = (0..len).map(|i| (i * 7 + 1) as u8).collect();
            let naive: u64 = v.iter().fold(0u64, |a, &b| a.wrapping_add(b as u64));
            // Chunked sum adds 8-byte words, so compare against the same
            // grouping, and check that flipping any single byte changes it.
            let base = checksum(&v);
            for i in 0..len {
                let mut w = v.clone();
                w[i] ^= 0x80;
                assert_ne!(checksum(&w), base, "len {len}: byte {i} not read");
            }
            if len < 8 {
                assert_eq!(base, naive);
            }
        }
    }

    #[test]
    fn read_mode_consumes_whole_value() {
        let cache = heap();
        // 61 bytes: not a multiple of 8, so the tail path is exercised.
        let value: Vec<u8> = (0..61u8)
            .map(|i| i.wrapping_mul(3).wrapping_add(5))
            .collect();
        cache.set(b"key", &value, None).unwrap();

        let mut got = None;
        let (hit, _) = get_value_with(&cache, b"key", OnHit::Read, |s| got = Some(s));
        assert!(hit);
        assert_eq!(got, Some(checksum(&value)));

        // A value differing in its last byte gives a different sum.
        let mut other = value.clone();
        *other.last_mut().unwrap() ^= 1;
        cache.set(b"key2", &other, None).unwrap();
        let mut got2 = None;
        get_value_with(&cache, b"key2", OnHit::Read, |s| got2 = Some(s));
        assert_ne!(got, got2);
    }

    #[test]
    fn read_mode_latency_excludes_the_read() {
        let cache = heap();
        cache.set(b"key", b"value", None).unwrap();
        let read = std::time::Duration::from_millis(50);
        // The fastest of five, so one preempted lookup does not fail it.
        let fastest = (0..5)
            .map(|_| get_value_with(&cache, b"key", OnHit::Read, |_| std::thread::sleep(read)).1)
            .min()
            .unwrap();
        assert!(fastest < read.as_nanos() as u64, "{fastest} ns");
    }

    #[test]
    fn none_mode_does_not_read_and_miss_is_a_miss() {
        let cache = heap();
        cache.set(b"key", b"value", None).unwrap();
        let mut called = false;
        let (hit, _) = get_value_with(&cache, b"key", OnHit::None, |_| called = true);
        assert!(hit && !called);
        let (hit, _) = get_value_with(&cache, b"absent", OnHit::Read, |_| called = true);
        assert!(!hit && !called);
    }
}
