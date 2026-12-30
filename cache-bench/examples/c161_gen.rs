//! CRUCIBLE-161: generate the W1 oracleGeneral traces.
//!
//! ```text
//! c161_gen <out> <mode> <fill_n> <requests> <exponent> <seed> [value_len]
//! ```
//!
//! - mode `fill`: `fill_n` distinct keys, then nothing (`requests` ignored).
//! - mode `a`: `fill_n` distinct keys in a random order, then `requests` Zipf
//!   draws over those keys, with popularity rank shuffled against fill order.
//! - mode `b`: as `a`, but the Zipf draws are over a key space of
//!   `10 * fill_n`, of which the fill keys are a random 10%.
//!
//! Every record has the same value length (default 200 bytes). Keys are the
//! replay's 20-byte decimal ids. Records are oracleGeneral binary: u32 time,
//! u64 id, u32 size, i64 next access (-1, unused by cache-bench).

use rand::{Rng, SeedableRng};
use rand_xoshiro::Xoshiro256PlusPlus;
use std::io::Write;

fn shuffle(v: &mut [u64], rng: &mut Xoshiro256PlusPlus) {
    for i in (1..v.len()).rev() {
        let j = rng.random_range(0..=i);
        v.swap(i, j);
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 7 {
        eprintln!(
            "usage: c161_gen <out> <fill|a|b> <fill_n> <requests> <exponent> <seed> [value_len]"
        );
        std::process::exit(2);
    }
    let out = &args[1];
    let mode = args[2].as_str();
    let fill_n: u64 = args[3].parse().unwrap();
    let requests: u64 = args[4].parse().unwrap();
    let s: f64 = args[5].parse().unwrap();
    let seed: u64 = args[6].parse().unwrap();
    let value_len: u32 = args.get(7).map_or(200, |v| v.parse().unwrap());
    let mut rng = Xoshiro256PlusPlus::seed_from_u64(seed);

    let space = match mode {
        "fill" | "a" => fill_n,
        "b" => fill_n * 10,
        _ => panic!("mode must be fill, a or b"),
    };
    // Key ids 1..=space, in a random order: the first fill_n are the fill keys.
    let mut keys: Vec<u64> = (1..=space).collect();
    shuffle(&mut keys, &mut rng);
    let fill: Vec<u64> = keys[..fill_n as usize].to_vec();

    let mut w = std::io::BufWriter::with_capacity(1 << 22, std::fs::File::create(out).unwrap());
    let mut t: u32 = 0;
    let mut emit = |w: &mut std::io::BufWriter<std::fs::File>, id: u64| {
        let mut rec = [0u8; 24];
        rec[0..4].copy_from_slice(&t.to_le_bytes());
        rec[4..12].copy_from_slice(&id.to_le_bytes());
        rec[12..16].copy_from_slice(&value_len.to_le_bytes());
        rec[16..24].copy_from_slice(&(-1i64).to_le_bytes());
        w.write_all(&rec).unwrap();
        t = t.wrapping_add(1);
    };
    for &id in &fill {
        emit(&mut w, id);
    }
    if mode != "fill" {
        // Popularity rank -> key: an independent shuffle of the key space, so
        // rank is unrelated to fill order (and, in mode b, to fill membership).
        let mut by_rank = keys;
        shuffle(&mut by_rank, &mut rng);
        let mut cdf = Vec::with_capacity(space as usize);
        let mut acc = 0.0f64;
        for k in 1..=space {
            acc += 1.0 / (k as f64).powf(s);
            cdf.push(acc);
        }
        let total = acc;
        for _ in 0..requests {
            let u: f64 = rng.random::<f64>() * total;
            let r = cdf.partition_point(|&c| c < u).min(space as usize - 1);
            emit(&mut w, by_rank[r]);
        }
    }
    w.flush().unwrap();
}
