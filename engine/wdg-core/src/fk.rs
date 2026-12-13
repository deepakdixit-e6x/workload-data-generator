//! Parent row choice of a foreign key (generator-semantics.md 4.2): uniform, or tiers of a seeded
//! affine rank permutation ("hot" parents first).

use crate::prng::{bounded, draw};

/// An exact non-negative fraction, always in lowest terms.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Frac {
    n: u128,
    d: u128,
}

fn gcd(a: u128, b: u128) -> u128 {
    if b == 0 {
        a
    } else {
        gcd(b, a % b)
    }
}

impl Frac {
    fn new(n: u128, d: u128) -> Frac {
        let g = gcd(n, d).max(1);
        Frac { n: n / g, d: d / g }
    }
    fn add(self, o: Frac) -> Result<Frac, String> {
        let g = gcd(self.d, o.d);
        let l = (self.d / g)
            .checked_mul(o.d)
            .ok_or("tier fractions too fine")?;
        let a = self
            .n
            .checked_mul(l / self.d)
            .ok_or("tier fractions too fine")?;
        let b = o.n.checked_mul(l / o.d).ok_or("tier fractions too fine")?;
        Ok(Frac::new(
            a.checked_add(b).ok_or("tier fractions too fine")?,
            l,
        ))
    }
    fn div(self, o: Frac) -> Result<Frac, String> {
        // (a/b) / (c/d) = (a*d) / (b*c), reduced crosswise first
        let g1 = gcd(self.n, o.n).max(1);
        let g2 = gcd(o.d, self.d).max(1);
        let n = (self.n / g1)
            .checked_mul(o.d / g2)
            .ok_or("tier fractions too fine")?;
        let d = (self.d / g2)
            .checked_mul(o.n / g1)
            .ok_or("tier fractions too fine")?;
        Ok(Frac::new(n, d))
    }
}

/// One tier: (parents, share), each an exact (numerator, denominator).
pub type Tier = ((u128, u128), (u128, u128));

/// How one relationship picks parent rows.
#[derive(Clone, Debug)]
pub struct FkChoice {
    pub n: u64,
    pub k: u64,
    d: u128,
    thresholds: Vec<u128>,
    live: Vec<(u64, u64)>,
    a: u128,
    b: u128,
}

impl FkChoice {
    /// `tiers`: (parents, share) as exact (numerator, denominator); empty for uniform.
    pub fn new(k: u64, k_hot: u64, n: u64, tiers: &[Tier]) -> Result<FkChoice, String> {
        let mut c = FkChoice {
            n,
            k,
            d: 1,
            thresholds: Vec::new(),
            live: Vec::new(),
            a: 1,
            b: 0,
        };
        if tiers.is_empty() {
            return Ok(c);
        }
        if n > 1u64 << 63 {
            return Err(format!(
                "skewed foreign key with {n} parent rows (at most 2^63)"
            ));
        }
        let mut cum = Frac::new(0, 1);
        let mut lo: u64 = 0;
        let mut live: Vec<(u64, u64, Frac)> = Vec::new();
        for (i, (f, s)) in tiers.iter().enumerate() {
            cum = cum.add(Frac::new(f.0, f.1))?;
            let hi = if i == tiers.len() - 1 {
                n
            } else {
                let num = cum
                    .n
                    .checked_mul(n as u128)
                    .ok_or("tier fractions too fine")?;
                (num.div_ceil(cum.d)).min(n as u128) as u64
            };
            let sh = Frac::new(s.0, s.1);
            if hi > lo && sh.n > 0 {
                live.push((lo, hi, sh));
            }
            lo = hi;
        }
        if live.is_empty() {
            return Ok(c);
        }
        let mut total = Frac::new(0, 1);
        for (_, _, sh) in &live {
            total = total.add(*sh)?;
        }
        let ws: Vec<Frac> = live
            .iter()
            .map(|(_, _, sh)| sh.div(total))
            .collect::<Result<_, _>>()?;
        let mut d: u128 = 1;
        for w in &ws {
            d = (d / gcd(d, w.d))
                .checked_mul(w.d)
                .ok_or("tier shares too fine")?;
        }
        let mut acc = Frac::new(0, 1);
        for ((a, b, _), w) in live.iter().zip(&ws) {
            acc = acc.add(*w)?;
            c.live.push((*a, *b));
            c.thresholds.push(acc.n * (d / acc.d));
        }
        c.d = d;
        if n > 1 {
            let m = (n - 1) as u128;
            let mut a = 1 + (draw(k_hot, 0, 0) as u128) % m;
            while gcd(a, n as u128) != 1 {
                a = if a == m { 1 } else { a + 1 };
            }
            c.a = a;
            c.b = (draw(k_hot, 0, 1) as u128) % n as u128;
        }
        Ok(c)
    }

    #[inline]
    pub fn parent_row(&self, row: u64) -> u64 {
        if self.live.is_empty() {
            return bounded(self.n as u128, self.k, row, 0) as u64;
        }
        let u = bounded(self.d, self.k, row, 0);
        let j = self
            .thresholds
            .iter()
            .position(|t| u < *t)
            .expect("thresholds end at d");
        let (lo, hi) = self.live[j];
        let rank = lo as u128 + bounded((hi - lo) as u128, self.k, row, 2);
        ((self.a * rank + self.b) % self.n as u128) as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uniform_matches_bounded() {
        let c = FkChoice::new(7, 9, 1000, &[]).unwrap();
        for r in 0..100 {
            assert_eq!(c.parent_row(r), bounded(1000, 7, r, 0) as u64);
        }
    }

    #[test]
    fn tiers_hit_every_tier_and_stay_in_range() {
        let t = [((1, 100), (1, 5)), ((9, 100), (3, 10)), ((9, 10), (1, 2))];
        let c = FkChoice::new(11, 13, 1000, &t).unwrap();
        let mut hits = vec![0u32; 1000];
        for r in 0..200_000 {
            hits[c.parent_row(r) as usize] += 1;
        }
        // ranks 0..10 hold 20% of children: their rows are a*rank+b mod n
        let hot: u32 = (0..10u128)
            .map(|r| hits[((c.a * r + c.b) % 1000) as usize])
            .sum();
        assert!((38_000..42_000).contains(&hot), "{hot}");
    }

    #[test]
    fn zero_share_tier_gets_no_children() {
        let t = [((1, 2), (1, 1)), ((1, 2), (0, 1))];
        let c = FkChoice::new(1, 2, 10, &t).unwrap();
        let cold: Vec<u64> = (5..10u128).map(|r| ((c.a * r + c.b) % 10) as u64).collect();
        assert!((0..10_000).all(|r| !cold.contains(&c.parent_row(r))));
    }
}
