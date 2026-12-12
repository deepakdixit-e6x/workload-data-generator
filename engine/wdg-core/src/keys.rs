//! Key constructions (generator-semantics.md, 4.1): ports of workload_planner.plan.keys.

/// Integer key with literals: the j-th of m literals at row floor(j * n / m), every other row the
/// (r - d)-th positive integer not among the literals.
#[derive(Debug, Clone)]
pub struct IntKey {
    literals: Vec<i128>,
    designated: Vec<u64>,
    positive: Vec<i128>,
}

impl IntKey {
    pub fn new(n_rows: u64, literals: &[i128]) -> IntKey {
        let mut lits: Vec<i128> = literals.to_vec();
        lits.sort_unstable();
        lits.dedup();
        lits.truncate(n_rows as usize);
        let m = lits.len() as u128;
        let designated = (0..lits.len())
            .map(|j| ((j as u128 * n_rows as u128) / m) as u64)
            .collect();
        let positive = lits.iter().copied().filter(|&v| v >= 1).collect();
        IntKey {
            literals: lits,
            designated,
            positive,
        }
    }

    fn count_le(&self, k: i128) -> i128 {
        self.positive.partition_point(|&v| v <= k) as i128
    }

    fn nth_free(&self, r: u64) -> i128 {
        let r = r as i128;
        let mut k = r + 1;
        loop {
            let nk = r + 1 + self.count_le(k);
            if nk == k {
                return k;
            }
            k = nk;
        }
    }

    pub fn key(&self, i: u64) -> i128 {
        let j = self.designated.partition_point(|&d| d < i);
        if j < self.designated.len() && self.designated[j] == i {
            return self.literals[j];
        }
        self.nth_free(i - j as u64)
    }
}

pub fn max_group(n: u64, n_lead: u64) -> u64 {
    let nl = n_lead.max(1);
    n.div_ceil(nl).max(1)
}

pub fn lead_row(i: u64, n: u64, n_lead: u64) -> u64 {
    ((i as u128 * n_lead as u128) / n as u128) as u64
}

pub fn first_child(p: u64, n: u64, n_lead: u64) -> u64 {
    ((p as u128 * n as u128).div_ceil(n_lead as u128)) as u64
}

pub fn ordinal(i: u64, n: u64, n_lead: u64) -> u64 {
    i - first_child(lead_row(i, n, n_lead), n, n_lead)
}

/// A later component's domain: `None` unbounded (not a foreign key), `Some(0)` the leading
/// component's relationship, `Some(n)` a foreign key to a table of n rows.
pub type Size = Option<u64>;

/// Values of the later key components of row i (keys.composite_components).
pub fn composite_components(i: u64, n: u64, n_lead: u64, sizes: &[Size]) -> Vec<u64> {
    let p = lead_row(i, n, n_lead);
    let k = ordinal(i, n, n_lead);
    let g = max_group(n, n_lead) as u128;
    let unbounded = sizes.iter().any(|s| s.is_none());
    let last_fk = sizes.iter().rposition(|s| matches!(s, Some(x) if *x > 0));
    let mut out = Vec::with_capacity(sizes.len());
    let mut rem = k as u128;
    let mut prod: u128 = 1;
    for (j, s) in sizes.iter().enumerate() {
        match *s {
            None => out.push(k + 1),
            Some(0) => out.push(p),
            Some(s) => {
                let s = s as u128;
                let last = !unbounded && Some(j) == last_fk;
                let d = if last { rem } else { rem % s };
                if !last {
                    rem /= s;
                }
                let digits = s.min(g.div_ceil(prod));
                prod = prod.saturating_mul(s);
                let step = (s / digits.max(1)).max(1);
                out.push(((p as u128 + d * step) % s) as u64);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn int_keys_are_unique_and_place_literals() {
        for (n, lits) in [
            (10u64, vec![]),
            (10, vec![3, 7, 100]),
            (5, vec![-2, 0, 1, 2, 9, 11, 12]),
            (1000, vec![1, 2, 500]),
        ] {
            let k = IntKey::new(n, &lits);
            let keys: Vec<i128> = (0..n).map(|i| k.key(i)).collect();
            assert_eq!(keys.iter().collect::<HashSet<_>>().len(), n as usize);
            let mut sorted = lits.clone();
            sorted.sort();
            sorted.dedup();
            for l in sorted.iter().take(n as usize) {
                assert!(keys.contains(l));
            }
        }
    }

    #[test]
    fn composite_tuples_are_unique_within_capacity() {
        for (n, nl, sizes) in [
            (100u64, 10u64, vec![None]),
            (60, 3, vec![Some(5u64), Some(4)]),
            (30, 30, vec![Some(0), Some(7)]),
        ] {
            let tuples: HashSet<(u64, Vec<u64>)> = (0..n)
                .map(|i| (lead_row(i, n, nl), composite_components(i, n, nl, &sizes)))
                .collect();
            assert_eq!(tuples.len(), n as usize);
        }
    }
}
