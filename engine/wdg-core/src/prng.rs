//! Random draws (generator-semantics.md, section 2).

use sha2::{Digest, Sha256};

pub const GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;
pub const ALNUM: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

#[inline]
pub fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[inline]
pub fn sm(z: u64) -> u64 {
    mix(z.wrapping_add(GAMMA))
}

/// Key of the stream named by `parts`: the first 8 bytes (little-endian) of a SHA-256 over
/// length-prefixed texts.
pub fn stream_key(parts: &[&str]) -> u64 {
    let mut h = Sha256::new();
    let mut put = |s: &str| {
        h.update((s.len() as u64).to_le_bytes());
        h.update(s.as_bytes());
    };
    put("wdg-gen/1");
    for p in parts {
        put(p);
    }
    let d = h.finalize();
    u64::from_le_bytes(d[0..8].try_into().expect("8 bytes"))
}

#[inline]
pub fn draw(k: u64, row: u64, i: u64) -> u64 {
    sm(sm(k ^ sm(row)).wrapping_add(i))
}

/// High 128 bits of the 256-bit product a * b.
#[inline]
fn mul_hi_u128(a: u128, b: u128) -> u128 {
    let (a1, a0) = (a >> 64, a & 0xFFFF_FFFF_FFFF_FFFF);
    let (b1, b0) = (b >> 64, b & 0xFFFF_FFFF_FFFF_FFFF);
    let p00 = a0 * b0;
    let p01 = a0 * b1;
    let p10 = a1 * b0;
    let p11 = a1 * b1;
    let mid = (p00 >> 64) + (p01 & 0xFFFF_FFFF_FFFF_FFFF) + (p10 & 0xFFFF_FFFF_FFFF_FFFF);
    p11 + (p01 >> 64) + (p10 >> 64) + (mid >> 64)
}

/// An integer in [0, n) (section 2.4), 1 <= n < 2^128. One draw when n <= 2^64, else two.
#[inline]
pub fn bounded(n: u128, k: u64, row: u64, i: u64) -> u128 {
    debug_assert!(n >= 1);
    if n <= 1u128 << 64 {
        ((draw(k, row, i) as u128) * n) >> 64
    } else {
        let x = ((draw(k, row, i) as u128) << 64) | draw(k, row, i.wrapping_add(1)) as u128;
        mul_hi_u128(x, n)
    }
}

#[inline]
pub fn bounded_u64(n: u64, k: u64, row: u64, i: u64) -> u64 {
    (((draw(k, row, i) as u128) * n as u128) >> 64) as u64
}

/// True iff bounded(q) < p, for the exact fraction p/q in lowest terms.
#[inline]
pub fn chance(p: u128, q: u128, k: u64, row: u64, i: u64) -> bool {
    p > 0 && bounded(q, k, row, i) < p
}

/// `string_at` of section 4.4, appended to `out`.
pub fn string_at(kl: u64, kv: u64, row: u64, lo: u64, hi: u64, out: &mut Vec<u8>) {
    let n = lo + bounded_u64(hi - lo + 1, kl, row, 0);
    let mut left = n;
    let mut j = 0u64;
    while left > 0 {
        let mut x = draw(kv, row, j);
        let take = left.min(10);
        for _ in 0..take {
            let y = (x as u128) * 62;
            out.push(ALNUM[(y >> 64) as usize]);
            x = y as u64;
        }
        left -= take;
        j += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splitmix_reference_outputs() {
        assert_eq!(sm(0), 0xE220_A839_7B1D_CDAF);
        assert_eq!(sm(GAMMA), 0x6E78_9E6A_A1B9_65F4);
    }

    #[test]
    fn mul_hi_matches_wide_product() {
        let cases = [
            (u128::MAX, u128::MAX),
            (1u128 << 100, 3),
            (12345678901234567890123, 98765432109876543210987),
        ];
        for (a, b) in cases {
            let slow = {
                let a0 = a as u64 as u128;
                let a1 = a >> 64;
                let b0 = b as u64 as u128;
                let b1 = b >> 64;
                let t0 = a0 * b0;
                let t1 = a1 * b0 + (t0 >> 64);
                let t2 = a0 * b1 + (t1 & 0xFFFF_FFFF_FFFF_FFFF);
                a1 * b1 + (t1 >> 64) + (t2 >> 64)
            };
            assert_eq!(mul_hi_u128(a, b), slow);
        }
    }
}
