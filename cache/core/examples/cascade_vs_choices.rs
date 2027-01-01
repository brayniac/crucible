//! Refused inserts and probe counts under steady replacement: an N-choice
//! `MultiChoiceHashtable` (N = 1 to 8) against an overload-sized cascade
//! (CRUCIBLE-122).
//!
//! Every step deletes a random live key and inserts a fresh one; a refused
//! insert is counted and retried with another fresh key, so the live count
//! holds. One turnover is as many steps as there are live entries.
//!
//! - `choices` arms run the real table (`insert_if_absent`, then `remove` or
//!   `convert_to_ghost`) in lockstep with a model that copies
//!   `bucket_indices`, the insert path's passes (matching ghost, empty slot in
//!   least-full stable order, any ghost) and `lookup`'s scan order. The model
//!   counts probes; every insert's outcome is compared with the real table's
//!   and disagreements are reported. `--no-real` runs the model alone, and
//!   with no ghosts a count-only copy of it (`--slot-model` keeps the slot
//!   model).
//! - `cascade` arms are a model only: level `i` hashes a 32-bit window of the
//!   key's 64-bit hash, rotated right by `8 * i` bits, onto its buckets with
//!   `(window * buckets) >> 32`. An insert goes to the first level whose
//!   bucket has a free slot. A delete leaves no ghost.
//!
//! Prints one JSON line per cell.
//!
//! ```text
//! cargo run --release -p cache-core --example cascade_vs_choices -- \
//!     choices --n 2 --power 16 --load 0.80 --seed 1 --discard 3 --measure 3
//! cargo run --release -p cache-core --example cascade_vs_choices -- \
//!     cascade --slots 8 --levels 674407,262249,83864,22202,4841,3148,1 \
//!     --live 6710886 --seed 1
//! ```

use ahash::RandomState;
use cache_core::{Hashtable, KeyVerifier, Location, MultiChoiceHashtable};
use std::time::Instant;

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

/// Hash seeds and the victim stream both come from the cell's seed.
fn hash_seeds(rng: &mut u64) -> [u64; 4] {
    [next(rng), next(rng), next(rng), next(rng)]
}

/// Counters for one cell. Costs are summed only over measured turnovers.
#[derive(Default)]
struct Stats {
    attempts: u64,
    refused: u64,
    /// Inserts where the real table and the model disagreed.
    mismatches: u64,
    /// All attempts, including fill and discarded turnovers.
    attempts_all: u64,
    refused_all: u64,
    hits: u64,
    hit_scanned: u64,
    /// Lines fetched by a hit when every candidate bucket is prefetched
    /// (N-choice: distinct candidate buckets; cascade: every level).
    hit_lines_prefetch: u64,
    /// Lines fetched by a hit when nothing is prefetched (cascade only).
    hit_lines_none: u64,
    misses: u64,
    miss_scanned: u64,
    miss_lines: u64,
    /// Inserts that took a ghost's slot (choices arms with ghosts).
    took_ghost: u64,
    took_matching_ghost: u64,
    /// Highest level (0-based) that an insert went to (cascade).
    deepest: usize,
    level_inserts: Vec<u64>,
}

// ---------------------------------------------------------------------------
// N-choice model
// ---------------------------------------------------------------------------

const EMPTY: u16 = 0;
const LIVE: u16 = 0x1000;
// A ghost is its 12-bit tag, 1..=4095.

/// Copy of `MultiChoiceHashtable::bucket_indices`.
fn bucket_indices(hash: u64, mask: u64) -> [usize; 8] {
    [
        (hash & mask) as usize,
        ((hash ^ (hash >> 32)) & mask) as usize,
        (((hash >> 16) ^ (hash << 16)) & mask) as usize,
        (((hash >> 48) ^ (hash >> 8) ^ hash) & mask) as usize,
        ((hash.rotate_left(17) ^ hash) & mask) as usize,
        ((hash.rotate_left(31) ^ (hash >> 16)) & mask) as usize,
        ((hash.wrapping_mul(0x9E3779B97F4A7C15) >> 32) & mask) as usize,
        ((hash.wrapping_mul(0x517CC1B727220A95) >> 32) & mask) as usize,
    ]
}

/// Copy of `MultiChoiceHashtable::tag_from_hash`.
fn tag_from_hash(hash: u64) -> u16 {
    let tag = ((hash >> 32) & 0xFFF) as u16;
    if tag == 0 { 1 } else { tag }
}

struct ChoiceModel {
    slots: Vec<[u16; 8]>,
    live: Vec<u8>,
    mask: u64,
    n: usize,
}

/// Where a model insert went.
enum Placed {
    At(usize, usize),
    Refused,
}

impl ChoiceModel {
    fn new(power: u8, n: usize) -> Self {
        let buckets = 1usize << power;
        Self {
            slots: vec![[EMPTY; 8]; buckets],
            live: vec![0; buckets],
            mask: buckets as u64 - 1,
            n,
        }
    }

    /// The insert path of `add_inner`, passes 2 to 4.
    fn insert(&mut self, hash: u64, stats: &mut Stats, counted: bool) -> Placed {
        let tag = tag_from_hash(hash);
        let idx = bucket_indices(hash, self.mask);
        let choices = &idx[..self.n];
        // Pass 2: a ghost with the key's tag, in choice order.
        for &b in choices {
            if let Some(s) = self.slots[b].iter().position(|&v| v == tag) {
                if counted {
                    stats.took_ghost += 1;
                    stats.took_matching_ghost += 1;
                }
                return self.place(b, s);
            }
        }
        // Pass 3: stable sort by live count, first empty slot.
        let mut sorted = [0usize; 8];
        sorted[..self.n].copy_from_slice(choices);
        let sorted = &mut sorted[..self.n];
        sorted.sort_by_key(|&b| self.live[b]);
        for &b in sorted.iter() {
            if let Some(s) = self.slots[b].iter().position(|&v| v == EMPTY) {
                return self.place(b, s);
            }
        }
        // Pass 4: any ghost, in the same order.
        for &b in sorted.iter() {
            if let Some(s) = self.slots[b].iter().position(|&v| v != EMPTY && v != LIVE) {
                if counted {
                    stats.took_ghost += 1;
                }
                return self.place(b, s);
            }
        }
        Placed::Refused
    }

    fn place(&mut self, b: usize, s: usize) -> Placed {
        self.slots[b][s] = LIVE;
        self.live[b] += 1;
        Placed::At(b, s)
    }

    fn delete(&mut self, hash: u64, b: usize, s: usize, ghost: bool) {
        debug_assert_eq!(self.slots[b][s], LIVE);
        self.slots[b][s] = if ghost { tag_from_hash(hash) } else { EMPTY };
        self.live[b] -= 1;
    }

    /// `lookup`'s scan of a present key in bucket `b`: buckets scanned in
    /// choice order up to the first that is `b`, and distinct lines
    /// prefetched.
    fn hit_cost(&self, hash: u64, b: usize) -> (u64, u64) {
        let idx = bucket_indices(hash, self.mask);
        let choices = &idx[..self.n];
        let pos = choices.iter().position(|&c| c == b).expect("key's bucket") + 1;
        (pos as u64, distinct(choices))
    }

    fn miss_cost(&self, hash: u64) -> (u64, u64) {
        let idx = bucket_indices(hash, self.mask);
        (self.n as u64, distinct(&idx[..self.n]))
    }
}

fn distinct(buckets: &[usize]) -> u64 {
    let mut n = 0;
    for (i, b) in buckets.iter().enumerate() {
        if !buckets[..i].contains(b) {
            n += 1;
        }
    }
    n
}

fn choice_insert(
    model: &mut ChoiceModel,
    table: Option<&MultiChoiceHashtable>,
    hasher: &RandomState,
    id: u64,
    counted: bool,
    stats: &mut Stats,
) -> Option<(u32, u8)> {
    let key = id.to_le_bytes();
    let hash = hasher.hash_one(&key[..]);
    if counted {
        let (s, l) = model.miss_cost(hash);
        stats.misses += 1;
        stats.miss_scanned += s;
        stats.miss_lines += l;
    }
    let placed = model.insert(hash, stats, counted);
    let model_ok = matches!(placed, Placed::At(..));
    if let Some(t) = table {
        let real_ok = match t.insert_if_absent(&key, Location::new(id), &IdVerifier) {
            Ok(()) => true,
            Err(cache_core::CacheError::HashTableFull) => false,
            Err(e) => panic!("insert_if_absent({id}): {e:?}"),
        };
        if real_ok != model_ok {
            stats.mismatches += 1;
            // Keep the two in step: undo whichever accepted.
            if real_ok {
                assert!(t.remove(&key, Location::new(id)));
            }
            if let Placed::At(b, s) = placed {
                model.delete(hash, b, s, false);
            }
            return None;
        }
    }
    match placed {
        Placed::At(b, s) => Some((b as u32, s as u8)),
        Placed::Refused => None,
    }
}

/// Prefetch hint; a no-op off x86_64.
#[inline]
fn prefetch<T>(value: &T) {
    #[cfg(target_arch = "x86_64")]
    // SAFETY: a prefetch is a hint and never faults.
    unsafe {
        std::arch::x86_64::_mm_prefetch::<{ std::arch::x86_64::_MM_HINT_T0 }>(
            std::ptr::from_ref(value).cast::<i8>(),
        );
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = value;
}

/// The N-choice model with no ghosts and no real table: with no ghosts a
/// bucket has an empty slot exactly when it holds fewer than 8 live entries,
/// so passes 2 and 4 never fire, pass 3 takes the first of the least-full
/// candidates, and only the live count per bucket matters. Gives the same
/// results as `run_choices` for the same arguments, faster.
fn run_counts(a: &ChoiceArgs, stats: &mut Stats) {
    let mut rng = a.seed;
    let seeds = hash_seeds(&mut rng);
    let hasher = RandomState::with_seeds(seeds[0], seeds[1], seeds[2], seeds[3]);
    let mask = (1u64 << a.power) - 1;
    let n = a.n;
    let mut count = vec![0u8; 1usize << a.power];
    // Live entries: bucket, its position in the key's scan order and the
    // number of distinct candidate buckets, packed as bucket << 8 | pos << 4 | lines.
    let mut live: Vec<u64> = Vec::with_capacity(a.live as usize);
    let mut id: u64 = 0;

    let insert = |id: u64, counted: bool, stats: &mut Stats, count: &mut [u8]| -> Option<u64> {
        let hash = hasher.hash_one(&id.to_le_bytes()[..]);
        let idx = bucket_indices(hash, mask);
        let choices = &idx[..n];
        let lines = distinct(choices);
        if counted {
            stats.misses += 1;
            stats.miss_scanned += n as u64;
            stats.miss_lines += lines;
        }
        // Stable sort by count, first entry: the first minimum.
        let mut best = choices[0];
        for &b in &choices[1..] {
            if count[b] < count[best] {
                best = b;
            }
        }
        if count[best] >= 8 {
            return None;
        }
        count[best] += 1;
        let pos = choices.iter().position(|&c| c == best).unwrap() as u64;
        Some((best as u64) << 8 | pos << 4 | lines)
    };

    while (live.len() as u64) < a.live {
        stats.attempts_all += 1;
        match insert(id, false, stats, &mut count) {
            Some(e) => live.push(e),
            None => stats.refused_all += 1,
        }
        id += 1;
    }

    let steps = a.live * (a.discard + a.measure);
    let first_counted = a.live * a.discard;
    // Victims are drawn one step ahead, in the same order, so the next one's
    // entry can be prefetched.
    let mut victim_ahead = (next(&mut rng) % a.live) as usize;
    for step in 0..steps {
        let counted = step >= first_counted;
        let victim = victim_ahead;
        if step + 1 < steps {
            victim_ahead = (next(&mut rng) % a.live) as usize;
            prefetch(&live[victim_ahead]);
        }
        let e = live[victim];
        if counted {
            stats.hits += 1;
            stats.hit_scanned += ((e >> 4) & 0xF) + 1;
            stats.hit_lines_prefetch += e & 0xF;
        }
        count[(e >> 8) as usize] -= 1;
        loop {
            stats.attempts_all += 1;
            if counted {
                stats.attempts += 1;
            }
            let r = insert(id, counted, stats, &mut count);
            id += 1;
            match r {
                Some(e) => {
                    live[victim] = e;
                    break;
                }
                None => {
                    stats.refused_all += 1;
                    if counted {
                        stats.refused += 1;
                    }
                }
            }
        }
    }
}

struct ChoiceArgs {
    n: usize,
    power: u8,
    live: u64,
    seed: u64,
    discard: u64,
    measure: u64,
    ghosts: bool,
    real: bool,
}

fn run_choices(a: &ChoiceArgs, stats: &mut Stats) {
    let mut rng = a.seed;
    let seeds = hash_seeds(&mut rng);
    let hasher = RandomState::with_seeds(seeds[0], seeds[1], seeds[2], seeds[3]);
    let table = a
        .real
        .then(|| MultiChoiceHashtable::with_seeds(a.power, a.n as u8, seeds));
    let mut model = ChoiceModel::new(a.power, a.n);
    // Live entries: (id, bucket, slot).
    let mut live: Vec<(u64, u32, u8)> = Vec::with_capacity(a.live as usize);
    let mut id: u64 = 0;

    while (live.len() as u64) < a.live {
        stats.attempts_all += 1;
        match choice_insert(&mut model, table.as_ref(), &hasher, id, false, stats) {
            Some((b, s)) => live.push((id, b, s)),
            None => stats.refused_all += 1,
        }
        id += 1;
    }

    let steps = a.live * (a.discard + a.measure);
    let first_counted = a.live * a.discard;
    for step in 0..steps {
        let counted = step >= first_counted;
        let victim = (next(&mut rng) % a.live) as usize;
        let (old, b, s) = live[victim];
        let key = old.to_le_bytes();
        let hash = hasher.hash_one(&key[..]);
        if counted {
            let (sc, l) = model.hit_cost(hash, b as usize);
            stats.hits += 1;
            stats.hit_scanned += sc;
            stats.hit_lines_prefetch += l;
        }
        if let Some(t) = &table {
            let ok = if a.ghosts {
                t.convert_to_ghost(&key, Location::new(old))
            } else {
                t.remove(&key, Location::new(old))
            };
            assert!(ok, "real table lost key {old}");
        }
        model.delete(hash, b as usize, s as usize, a.ghosts);
        loop {
            stats.attempts_all += 1;
            if counted {
                stats.attempts += 1;
            }
            let r = choice_insert(&mut model, table.as_ref(), &hasher, id, counted, stats);
            id += 1;
            match r {
                Some((b, s)) => {
                    live[victim] = (id - 1, b, s);
                    break;
                }
                None => {
                    stats.refused_all += 1;
                    if counted {
                        stats.refused += 1;
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Cascade model
// ---------------------------------------------------------------------------

struct CascadeArgs {
    slots: u8,
    levels: Vec<u64>,
    live: u64,
    seed: u64,
    discard: u64,
    measure: u64,
}

fn cascade_insert(
    a: &CascadeArgs,
    offsets: &[u64],
    count: &mut [u8],
    hasher: &RandomState,
    id: u64,
    counted: bool,
    stats: &mut Stats,
) -> Option<(u32, u8)> {
    let num_levels = a.levels.len();
    let lines_per_bucket = u64::from(a.slots).div_ceil(8);
    let hash = hasher.hash_one(&id.to_le_bytes()[..]);
    if counted {
        stats.misses += 1;
        stats.miss_scanned += num_levels as u64;
        stats.miss_lines += num_levels as u64 * lines_per_bucket;
    }
    for (level, (&n, &off)) in a.levels.iter().zip(offsets).enumerate() {
        let window = hash.rotate_right(8 * level as u32) as u32;
        let b = (off + ((u64::from(window) * n) >> 32)) as usize;
        if count[b] < a.slots {
            count[b] += 1;
            if counted {
                stats.level_inserts[level] += 1;
            }
            stats.deepest = stats.deepest.max(level);
            return Some((b as u32, level as u8));
        }
    }
    None
}

fn run_cascade(a: &CascadeArgs, stats: &mut Stats) {
    let mut rng = a.seed;
    let seeds = hash_seeds(&mut rng);
    let hasher = RandomState::with_seeds(seeds[0], seeds[1], seeds[2], seeds[3]);
    let mut offsets = Vec::with_capacity(a.levels.len());
    let mut total = 0u64;
    for &n in &a.levels {
        offsets.push(total);
        total += n;
    }
    let num_levels = a.levels.len();
    let lines_per_bucket = u64::from(a.slots).div_ceil(8);
    stats.level_inserts = vec![0; num_levels];
    let mut count = vec![0u8; total as usize];
    // Live entries: (id, global bucket, level).
    let mut live: Vec<(u64, u32, u8)> = Vec::with_capacity(a.live as usize);
    let mut id: u64 = 0;

    while (live.len() as u64) < a.live {
        stats.attempts_all += 1;
        match cascade_insert(a, &offsets, &mut count, &hasher, id, false, stats) {
            Some((b, l)) => live.push((id, b, l)),
            None => stats.refused_all += 1,
        }
        id += 1;
    }

    let steps = a.live * (a.discard + a.measure);
    let first_counted = a.live * a.discard;
    for step in 0..steps {
        let counted = step >= first_counted;
        let victim = (next(&mut rng) % a.live) as usize;
        let (_, b, level) = live[victim];
        if counted {
            let scanned = u64::from(level) + 1;
            stats.hits += 1;
            stats.hit_scanned += scanned;
            stats.hit_lines_prefetch += num_levels as u64 * lines_per_bucket;
            stats.hit_lines_none += scanned * lines_per_bucket;
        }
        count[b as usize] -= 1;
        loop {
            stats.attempts_all += 1;
            if counted {
                stats.attempts += 1;
            }
            let r = cascade_insert(a, &offsets, &mut count, &hasher, id, counted, stats);
            id += 1;
            match r {
                Some((b, l)) => {
                    live[victim] = (id - 1, b, l);
                    break;
                }
                None => {
                    stats.refused_all += 1;
                    if counted {
                        stats.refused += 1;
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Command line
// ---------------------------------------------------------------------------

fn usage() -> ! {
    eprintln!(
        "usage: cascade_vs_choices choices --n N --power P (--load F | --live L) \
         [--ghosts] [--no-real] [--slot-model] [--seed S] [--discard D] [--measure M] [--label X]\n       \
         cascade_vs_choices cascade --slots 8|16 --levels a,b,c,... --live L \
         [--seed S] [--discard D] [--measure M] [--label X]"
    );
    std::process::exit(2)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(mode) = args.first().cloned() else {
        usage()
    };
    // A misspelt option must not run the cell with a default.
    let mut rest = args[1..].iter();
    while let Some(arg) = rest.next() {
        match arg.as_str() {
            "--ghosts" | "--no-real" | "--slot-model" => {}
            "--n" | "--power" | "--load" | "--live" | "--slots" | "--levels" | "--seed"
            | "--discard" | "--measure" | "--label" => {
                rest.next();
            }
            _ => usage(),
        }
    }
    let get = |name: &str| -> Option<String> {
        args.iter()
            .position(|a| a == name)
            .map(|i| args.get(i + 1).cloned().unwrap_or_else(|| usage()))
    };
    let flag = |name: &str| args.iter().any(|a| a == name);
    let num = |name: &str, default: u64| -> u64 {
        get(name).map_or(default, |v| v.parse().unwrap_or_else(|_| usage()))
    };
    let seed = num("--seed", 1);
    let discard = num("--discard", 3);
    let measure = num("--measure", 20);
    let label = get("--label").unwrap_or_default();
    let mut stats = Stats::default();
    let start = Instant::now();

    let describe = match mode.as_str() {
        "choices" => {
            let n = num("--n", 2) as usize;
            let power = num("--power", 20);
            if !(4..=32).contains(&power) {
                usage();
            }
            let power = power as u8;
            let slots = 8u64 << power;
            let live = match get("--load") {
                Some(f) => (f.parse::<f64>().unwrap_or_else(|_| usage()) * slots as f64) as u64,
                None => num("--live", 0),
            };
            if live == 0 || live > slots || !(1..=8).contains(&n) {
                usage();
            }
            let ghosts = flag("--ghosts");
            let real = !flag("--no-real");
            let slot_model = flag("--slot-model");
            let run = if ghosts || real || slot_model {
                run_choices
            } else {
                run_counts
            };
            run(
                &ChoiceArgs {
                    n,
                    power,
                    live,
                    seed,
                    discard,
                    measure,
                    ghosts,
                    real,
                },
                &mut stats,
            );
            format!(
                "\"arm\":\"choices\",\"n\":{n},\"power\":{power},\"slots\":{slots},\
                 \"live\":{live},\"ghosts\":{ghosts},\"real\":{real}"
            )
        }
        "cascade" => {
            let s = num("--slots", 8);
            let levels: Vec<u64> = get("--levels")
                .unwrap_or_else(|| usage())
                .split(',')
                .map(|v| v.parse().unwrap_or_else(|_| usage()))
                .collect();
            let live = num("--live", 0);
            let total: u64 = levels.iter().sum();
            if live == 0 || live > total * s || levels.contains(&0) || !(s == 8 || s == 16) {
                usage();
            }
            run_cascade(
                &CascadeArgs {
                    slots: s as u8,
                    levels: levels.clone(),
                    live,
                    seed,
                    discard,
                    measure,
                },
                &mut stats,
            );
            let lv: Vec<String> = levels.iter().map(u64::to_string).collect();
            let li: Vec<String> = stats.level_inserts.iter().map(u64::to_string).collect();
            format!(
                "\"arm\":\"cascade\",\"bucket_slots\":{s},\"levels\":[{}],\
                 \"slots\":{},\"live\":{live},\"deepest\":{},\"level_inserts\":[{}]",
                lv.join(","),
                total * s,
                stats.deepest,
                li.join(",")
            )
        }
        _ => usage(),
    };

    let per = |x: u64, d: u64| if d == 0 { 0.0 } else { x as f64 / d as f64 };
    println!(
        "{{\"label\":\"{label}\",{describe},\"seed\":{seed},\"discard\":{discard},\
         \"measure\":{measure},\"attempts\":{},\"refused\":{},\"rate\":{:e},\
         \"attempts_all\":{},\"refused_all\":{},\"mismatches\":{},\
         \"hits\":{},\"hit_scanned\":{:.6},\"hit_lines_prefetch\":{:.6},\
         \"hit_lines_none\":{:.6},\"misses\":{},\"miss_scanned\":{:.6},\
         \"miss_lines\":{:.6},\"took_ghost\":{},\"took_matching_ghost\":{},\
         \"seconds\":{:.1}}}",
        stats.attempts,
        stats.refused,
        per(stats.refused, stats.attempts),
        stats.attempts_all,
        stats.refused_all,
        stats.mismatches,
        stats.hits,
        per(stats.hit_scanned, stats.hits),
        per(stats.hit_lines_prefetch, stats.hits),
        per(stats.hit_lines_none, stats.hits),
        stats.misses,
        per(stats.miss_scanned, stats.misses),
        per(stats.miss_lines, stats.misses),
        stats.took_ghost,
        stats.took_matching_ghost,
        start.elapsed().as_secs_f64(),
    );
}
