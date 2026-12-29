use segcache::{Cache, EvictionPolicy, SegCache, SegCacheBuilder};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;
const SEG: usize = 1024 * 1024;
const T: Duration = Duration::from_secs(3600);
fn build() -> SegCache {
    SegCacheBuilder::new().heap_size(64 * SEG).segment_size(SEG).hashtable_power(18)
        .eviction_policy(EvictionPolicy::S3Fifo { small_queue_percent: 10, demotion_threshold: 1 })
        .build().unwrap()
}
fn v(i: usize) -> Vec<u8> {
    let mut x = vec![(i % 251) as u8; 4000];
    x[..8].copy_from_slice(&(i as u64).to_le_bytes());
    x
}
#[test]
fn integrity() {
    for rep in 0..12 {
        let c = build();
        let (f, bad) = (AtomicUsize::new(0), AtomicUsize::new(0));
        std::thread::scope(|s| {
            for t in 0..8usize {
                let (c, f, bad) = (&c, &f, &bad);
                s.spawn(move || {
                    for i in 0..30000usize {
                        let id = if i % 4 == 0 { i } else { t * 1000000 + i };
                        let k = format!("k{id}");
                        if c.set(k.as_bytes(), &v(id), T).is_err() { f.fetch_add(1, Relaxed); }
                        if let Some((x, _)) = c.get_with_cas(k.as_bytes()) {
                            if x != v(id) {
                                bad.fetch_add(1, Relaxed);
                                let got = if x.len() >= 8 { u64::from_le_bytes(x[..8].try_into().unwrap()) } else { 0 };
                                println!("MISMATCH key={id} len={} got_id={got}", x.len());
                            }
                        }
                    }
                });
            }
        });
        println!("rep={rep} set_failures={f:?} wrong_values={bad:?}");
    }
}
