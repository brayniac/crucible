//! Measures how often `MultiChoiceHashtable` refuses an insert, by load.
//!
//! Load is entries divided by slots (8 per bucket). Two modes:
//! - fill: insert distinct keys into an empty table. Load counts the keys
//!   offered, including refused ones.
//! - replace: hold the live count constant at the given load, remove a random
//!   entry, and insert new keys until one is accepted. Every attempt counts.
//!
//! Prints the range over four hash seeds.
//!
//! Run with: cargo run --release -p cache-core --example hashtable_load

use cache_core::{Hashtable, KeyVerifier, Location, MultiChoiceHashtable};

const SLOTS_PER_BUCKET: u64 = 8;
const SEEDS: [u64; 4] = [1, 2, 3, 4];
const CHOICES: [u8; 4] = [1, 2, 3, 4];

/// Entry `i` has key `i` and location `i`, so verification is exact.
struct IdVerifier;

impl KeyVerifier for IdVerifier {
    fn verify(&self, key: &[u8], location: Location, _allow_deleted: bool) -> bool {
        key == location.as_raw().to_le_bytes()
    }
}

/// SplitMix64.
fn next(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

fn table(power: u8, choices: u8, rng: &mut u64) -> MultiChoiceHashtable {
    let seeds = [next(rng), next(rng), next(rng), next(rng)];
    MultiChoiceHashtable::with_seeds(power, choices, seeds)
}

/// `insert_if_absent`, because `insert` evicts the least-read entry instead
/// of refusing when every candidate bucket is full (since PR #76), so it
/// would count no refusals and lose live keys.
fn insert(table: &MultiChoiceHashtable, id: u64) -> bool {
    table
        .insert_if_absent(&id.to_le_bytes(), Location::new(id), &IdVerifier)
        .is_ok()
}

/// Load at the first refused insert.
fn first_refusal(power: u8, choices: u8, seed: u64) -> f64 {
    let mut rng = seed;
    let table = table(power, choices, &mut rng);
    let slots = SLOTS_PER_BUCKET << power;
    let stored = (0..slots).take_while(|&id| insert(&table, id)).count();
    stored as f64 / slots as f64
}

/// Percentage of inserts refused while filling to `percent` of the slots.
fn fill(power: u8, choices: u8, percent: u64, seed: u64) -> f64 {
    let mut rng = seed;
    let table = table(power, choices, &mut rng);
    let offered = (SLOTS_PER_BUCKET << power) * percent / 100;
    let refused = (0..offered).filter(|&id| !insert(&table, id)).count();
    100.0 * refused as f64 / offered as f64
}

/// Percentage of inserts refused at a constant live count, over three
/// turnovers of the table after three that are not counted.
fn replace(power: u8, choices: u8, percent: u64, seed: u64) -> f64 {
    let mut rng = seed;
    let table = table(power, choices, &mut rng);
    let target = (SLOTS_PER_BUCKET << power) * percent / 100;
    let mut live = Vec::with_capacity(target as usize);
    let mut id = 0;
    while (live.len() as u64) < target {
        if insert(&table, id) {
            live.push(id);
        }
        id += 1;
    }
    let (mut attempts, mut refused) = (0u64, 0u64);
    for turn in 0..target * 6 {
        let victim = (next(&mut rng) % target) as usize;
        let old = live[victim];
        assert!(table.remove(&old.to_le_bytes(), Location::new(old)));
        let counted = turn >= target * 3;
        loop {
            let accepted = insert(&table, id);
            attempts += u64::from(counted);
            refused += u64::from(counted && !accepted);
            id += 1;
            if accepted {
                live[victim] = id - 1;
                break;
            }
        }
    }
    100.0 * refused as f64 / attempts as f64
}

/// Run `measure` once per seed, in parallel, and return the lowest and
/// highest result.
fn range(measure: impl Fn(u64) -> f64 + Sync) -> (f64, f64) {
    let results: Vec<f64> = std::thread::scope(|scope| {
        let handles = SEEDS.map(|seed| {
            let measure = &measure;
            scope.spawn(move || measure(seed))
        });
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    results
        .iter()
        .fold((f64::MAX, f64::MIN), |(lo, hi), &r| (lo.min(r), hi.max(r)))
}

fn main() {
    println!("load at the first refused insert, filling an empty table");
    for power in [12, 16, 20] {
        for choices in CHOICES {
            let (lo, hi) = range(|seed| first_refusal(power, choices, seed));
            println!("  2^{power} buckets, {choices} choices: {lo:.3} to {hi:.3}");
        }
    }
    let power = 16;
    println!("inserts refused (%), 2^{power} buckets");
    for choices in CHOICES {
        for percent in [50, 60, 70, 75, 80, 85] {
            let (fill_lo, fill_hi) = range(|seed| fill(power, choices, percent, seed));
            let (lo, hi) = range(|seed| replace(power, choices, percent, seed));
            println!(
                "  {choices} choices, load 0.{percent}: \
                 fill {fill_lo:.4} to {fill_hi:.4}, replace {lo:.4} to {hi:.4}"
            );
        }
    }
}
