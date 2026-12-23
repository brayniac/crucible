//! Key selection for the synthetic workload: uniform, or Zipf with ranks
//! scattered over the key space.

use crate::config::{KeyDistribution, KeyspaceConfig};
use rand::prelude::*;

/// Zipf sampler over ranks `1..=n`, P(k) proportional to `1 / k^s`.
///
/// Rejection-inversion sampling (Hörmann and Derflinger, 1996), as used by
/// Apache Commons Math. It uses O(1) memory.
pub struct Zipf {
    n: f64,
    s: f64,
    h_integral_x1: f64,
    h_integral_n: f64,
    s_cst: f64,
}

impl Zipf {
    pub fn new(n: usize, s: f64) -> Self {
        assert!(n >= 1, "zipf needs at least one element");
        assert!(s.is_finite() && s > 0.0, "zipf exponent must be positive");
        let mut z = Self {
            n: n as f64,
            s,
            h_integral_x1: 0.0,
            h_integral_n: 0.0,
            s_cst: 0.0,
        };
        z.h_integral_x1 = z.h_integral(1.5) - 1.0;
        z.h_integral_n = z.h_integral(z.n + 0.5);
        z.s_cst = 2.0 - z.h_integral_inv(z.h_integral(2.5) - z.h(2.0));
        z
    }

    fn h(&self, x: f64) -> f64 {
        (-self.s * x.ln()).exp()
    }

    fn h_integral(&self, x: f64) -> f64 {
        let l = x.ln();
        helper2((1.0 - self.s) * l) * l
    }

    fn h_integral_inv(&self, x: f64) -> f64 {
        let t = (x * (1.0 - self.s)).max(-1.0);
        (helper1(t) * x).exp()
    }

    /// Draw a rank in `1..=n`.
    pub fn sample<R: Rng + ?Sized>(&self, rng: &mut R) -> usize {
        loop {
            let u =
                self.h_integral_n + rng.random::<f64>() * (self.h_integral_x1 - self.h_integral_n);
            let x = self.h_integral_inv(u);
            let k = (x + 0.5).clamp(1.0, self.n);
            let k = k.floor();
            if k - x <= self.s_cst || u >= self.h_integral(k + 0.5) - self.h(k) {
                return k as usize;
            }
        }
    }
}

/// `ln(1+x)/x`, with the series near zero.
fn helper1(x: f64) -> f64 {
    if x.abs() > 1e-8 {
        x.ln_1p() / x
    } else {
        1.0 - x * (0.5 - x * (1.0 / 3.0 - 0.25 * x))
    }
}

/// `(exp(x)-1)/x`, with the series near zero.
fn helper2(x: f64) -> f64 {
    if x.abs() > 1e-8 {
        x.exp_m1() / x
    } else {
        1.0 + x * 0.5 * (1.0 + x / 3.0 * (1.0 + 0.25 * x))
    }
}

/// Picks the next key id in `0..count`.
pub enum KeySource {
    Uniform {
        count: usize,
    },
    Zipf {
        zipf: Zipf,
        count: usize,
        stride: usize,
    },
}

impl KeySource {
    pub fn new(cfg: &KeyspaceConfig) -> Self {
        match cfg.distribution {
            KeyDistribution::Uniform => KeySource::Uniform { count: cfg.count },
            KeyDistribution::Zipf => KeySource::Zipf {
                zipf: Zipf::new(cfg.count, cfg.zipf_exponent),
                count: cfg.count,
                stride: scatter_stride(cfg.count),
            },
        }
    }

    #[inline]
    pub fn next<R: Rng + ?Sized>(&self, rng: &mut R) -> usize {
        match self {
            KeySource::Uniform { count } => rng.random_range(0..*count),
            KeySource::Zipf {
                zipf,
                count,
                stride,
            } => scatter(zipf.sample(rng) - 1, *stride, *count),
        }
    }
}

/// Map rank to key id. `stride` is coprime to `count`, so this is a
/// bijection on `0..count` and popular ranks land far apart.
#[inline]
pub fn scatter(rank: usize, stride: usize, count: usize) -> usize {
    ((rank as u128 * stride as u128) % count as u128) as usize
}

/// The first integer at or above `count / phi` that is coprime to `count`,
/// or 1 when `count` is at most 2.
pub fn scatter_stride(count: usize) -> usize {
    if count <= 2 {
        return 1;
    }
    let mut c = ((count as f64) * 0.618_033_988_749_894_9) as usize;
    c = c.clamp(1, count - 1);
    while gcd(c, count) != 1 {
        c += 1;
    }
    c
}

fn gcd(mut a: usize, mut b: usize) -> usize {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand_xoshiro::Xoshiro256PlusPlus;

    /// Every block of ranks is within four standard deviations of its exact
    /// probability. Ranks 1 to 10 are checked singly, the rest in blocks
    /// that double in size.
    #[test]
    fn zipf_matches_exact_probabilities() {
        let (n, draws) = (1000usize, 1_000_000usize);
        for s in [0.7f64, 0.99, 1.0, 1.2] {
            let z = Zipf::new(n, s);
            let mut rng = Xoshiro256PlusPlus::seed_from_u64(42);
            let mut counts = vec![0usize; n + 1];
            for _ in 0..draws {
                counts[z.sample(&mut rng)] += 1;
            }
            let norm: f64 = (1..=n).map(|k| (k as f64).powf(-s)).sum();
            let mut lo = 1;
            while lo <= n {
                let hi = if lo <= 10 { lo } else { (2 * lo).min(n) };
                let p = (lo..=hi).map(|k| (k as f64).powf(-s)).sum::<f64>() / norm;
                let got = counts[lo..=hi].iter().sum::<usize>() as f64 / draws as f64;
                let sigma = (p * (1.0 - p) / draws as f64).sqrt();
                assert!(
                    (got - p).abs() < 4.0 * sigma,
                    "s {s}, ranks {lo}..={hi}: got {got}, expected {p}"
                );
                lo = hi + 1;
            }
        }
    }

    /// `KeySource` uses the configured distribution and exponent, and
    /// scatters the ranks.
    #[test]
    fn zipf_key_source_scatters_ranks_with_the_configured_exponent() {
        let (count, s, draws) = (1000usize, 1.5f64, 100_000usize);
        let src = KeySource::new(&KeyspaceConfig {
            length: 16,
            count,
            distribution: KeyDistribution::Zipf,
            zipf_exponent: s,
        });
        let mut rng = Xoshiro256PlusPlus::seed_from_u64(3);
        let mut counts = vec![0usize; count];
        for _ in 0..draws {
            counts[src.next(&mut rng)] += 1;
        }
        let norm: f64 = (1..=count).map(|k| (k as f64).powf(-s)).sum();
        let stride = scatter_stride(count);
        for rank in 0..3 {
            let expected = ((rank + 1) as f64).powf(-s) / norm;
            let got = counts[scatter(rank, stride, count)] as f64 / draws as f64;
            assert!(
                (got - expected).abs() < 0.01,
                "rank {}: got {got}, expected {expected}",
                rank + 1
            );
        }
    }

    #[test]
    fn scatter_is_a_bijection_and_separates_head() {
        for count in [1usize, 2, 3, 10, 1000, 4096, 9973] {
            let stride = scatter_stride(count);
            let mut seen = vec![false; count];
            for r in 0..count {
                let k = scatter(r, stride, count);
                assert!(!seen[k], "count {count}: key {k} hit twice");
                seen[k] = true;
            }
        }
        let count = 1_000_000;
        let stride = scatter_stride(count);
        let k0 = scatter(0, stride, count) as i64;
        let k1 = scatter(1, stride, count) as i64;
        assert!((k0 - k1).abs() > 1000);
    }

    #[test]
    fn uniform_stays_in_range() {
        let cfg = KeyspaceConfig {
            length: 16,
            count: 17,
            ..Default::default()
        };
        let src = KeySource::new(&cfg);
        let mut rng = Xoshiro256PlusPlus::seed_from_u64(1);
        for _ in 0..1000 {
            assert!(src.next(&mut rng) < 17);
        }
    }
}
