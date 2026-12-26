//! ADD of an absent and of a present key, with 8- and 40-byte keys.
//!
//! "absent" runs an ADD that succeeds followed by a DELETE of the key, so
//! each iteration finds the key absent; the DELETE is part of the time.
//! "present" runs an ADD of a key that is stored, which fails.
//!
//! Run with: cargo bench -p heap-cache --bench add

use cache_core::Cache;
use criterion::{BenchmarkId, Criterion, black_box, criterion_group, criterion_main};
use heap_cache::HeapCacheBuilder;
use std::time::Duration;

const TTL: Option<Duration> = Some(Duration::from_secs(3600));

fn bench_add(c: &mut Criterion) {
    let mut group = c.benchmark_group("heap/add");
    let value = [0xABu8; 64];
    for key_len in [8usize, 40] {
        let cache = HeapCacheBuilder::new()
            .memory_limit(64 * 1024 * 1024)
            .build()
            .unwrap();
        let absent = vec![b'a'; key_len];
        let present = vec![b'p'; key_len];
        cache.set(&present, &value, TTL).unwrap();

        group.bench_function(BenchmarkId::new("absent", format!("{key_len}B")), |b| {
            b.iter(|| {
                cache.add(black_box(&absent), &value, TTL).unwrap();
                black_box(cache.delete(&absent));
            });
        });
        group.bench_function(BenchmarkId::new("present", format!("{key_len}B")), |b| {
            b.iter(|| black_box(cache.add(black_box(&present), &value, TTL).is_err()));
        });
    }
    group.finish();
}

criterion_group!(benches, bench_add);
criterion_main!(benches);
