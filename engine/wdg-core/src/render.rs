//! Values and their canonical CSV text (generator-semantics.md, section 6).

use std::fmt::Write as _;

/// Column types as far as generation and rendering need them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColType {
    Int,
    Decimal(u32),
    F64,
    F32,
    Bool,
    Date,
    Time,
    Timestamp,
    Uuid,
    Binary,
    Str,
    Complex,
}

impl ColType {
    pub fn parse(label: &str) -> ColType {
        let l = label;
        let int_like = |s: &str| matches!(s, "8" | "16" | "32" | "64");
        if let Some(b) = l.strip_prefix("uint").or_else(|| l.strip_prefix("int")) {
            if int_like(b) {
                return ColType::Int;
            }
        }
        match l {
            "float64" => return ColType::F64,
            "float32" => return ColType::F32,
            "bool" => return ColType::Bool,
            "date" => return ColType::Date,
            "time" => return ColType::Time,
            "timestamp" | "timestamptz" => return ColType::Timestamp,
            "uuid" => return ColType::Uuid,
            "string" => return ColType::Str,
            _ => {}
        }
        if let Some(rest) = l.strip_prefix("decimal(") {
            if let Some((_, s)) = rest.trim_end_matches(')').split_once(',') {
                if let Ok(scale) = s.parse::<u32>() {
                    return ColType::Decimal(scale);
                }
            }
        }
        if l.starts_with("binary") {
            return ColType::Binary;
        }
        if l.starts_with("char(") || l.starts_with("varchar(") {
            return ColType::Str;
        }
        ColType::Complex
    }
}

/// A generated or pinned value.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Int(i128),
    /// unscaled units and scale: units / 10^scale
    Dec(i128, u32),
    F64(f64),
    F32(f32),
    Bool(bool),
    /// days since 1970-01-01
    Date(i64),
    /// seconds since midnight
    Time(u32),
    /// seconds since 1970-01-01 00:00:00
    Ts(i64),
    Uuid(u128),
    Str(String),
    Bytes(Vec<u8>),
}

// ---- calendar ------------------------------------------------------------------------------------

/// Days since 1970-01-01 of a proleptic Gregorian date (H. Hinnant's days_from_civil).
pub fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = (if y >= 0 { y } else { y - 399 }) / 400;
    let yoe = y - era * 400;
    let m = m as i64;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

pub fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719468;
    let era = (if z >= 0 { z } else { z - 146096 }) / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

pub fn parse_date(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let y: i64 = s[0..4].parse().ok()?;
    let m: u32 = s[5..7].parse().ok()?;
    let d: u32 = s[8..10].parse().ok()?;
    Some(days_from_civil(y, m, d))
}

/// A decimal text ("-12.50", "7") as (units, scale).
pub fn parse_decimal(s: &str) -> Option<(i128, u32)> {
    let (neg, body) = match s.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, s),
    };
    let (ip, fp) = body.split_once('.').unwrap_or((body, ""));
    if ip.is_empty() && fp.is_empty() {
        return None;
    }
    let digits = format!("{ip}{fp}");
    if !digits.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let u: i128 = digits.parse().ok()?;
    Some((if neg { -u } else { u }, fp.len() as u32))
}

pub fn parse_time(s: &str) -> Option<u32> {
    let mut it = s.split(':');
    let h: u32 = it.next()?.parse().ok()?;
    let m: u32 = it.next()?.parse().ok()?;
    let sec: u32 = it.next()?.parse().ok()?;
    Some(h * 3600 + m * 60 + sec)
}

pub fn parse_timestamp(s: &str) -> Option<i64> {
    let (d, t) = s.split_once(' ')?;
    Some(parse_date(d)? * 86400 + parse_time(t)? as i64)
}

// ---- text ----------------------------------------------------------------------------------------

fn push_2(out: &mut Vec<u8>, v: u32) {
    out.push(b'0' + (v / 10) as u8);
    out.push(b'0' + (v % 10) as u8);
}

fn push_date(out: &mut Vec<u8>, days: i64) {
    let (y, m, d) = civil_from_days(days);
    let _ = write!(Buf(out), "{y:04}");
    out.push(b'-');
    push_2(out, m);
    out.push(b'-');
    push_2(out, d);
}

fn push_hms(out: &mut Vec<u8>, secs: u32) {
    push_2(out, secs / 3600);
    out.push(b':');
    push_2(out, secs / 60 % 60);
    out.push(b':');
    push_2(out, secs % 60);
}

struct Buf<'a>(&'a mut Vec<u8>);

impl std::fmt::Write for Buf<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        self.0.extend_from_slice(s.as_bytes());
        Ok(())
    }
}

/// Python repr layout from shortest digits `ds` and decimal exponent `e` (value d.ddd x 10^e).
fn float_layout(out: &mut Vec<u8>, neg: bool, ds: &str, e: i32) {
    let ds = ds.trim_end_matches('0');
    let ds = if ds.is_empty() { "0" } else { ds };
    if neg {
        out.push(b'-');
    }
    if (-4..16).contains(&e) {
        if e >= 0 {
            let e = e as usize;
            let (ip, fp) = if ds.len() > e + 1 {
                (&ds[..e + 1], &ds[e + 1..])
            } else {
                (ds, "")
            };
            out.extend_from_slice(ip.as_bytes());
            for _ in ip.len()..e + 1 {
                out.push(b'0');
            }
            out.push(b'.');
            out.extend_from_slice(if fp.is_empty() { b"0" } else { fp.as_bytes() });
        } else {
            out.extend_from_slice(b"0.");
            for _ in 0..(-e - 1) {
                out.push(b'0');
            }
            out.extend_from_slice(ds.as_bytes());
        }
    } else {
        out.push(ds.as_bytes()[0]);
        if ds.len() > 1 {
            out.push(b'.');
            out.extend_from_slice(&ds.as_bytes()[1..]);
        }
        out.push(b'e');
        out.push(if e < 0 { b'-' } else { b'+' });
        let a = e.unsigned_abs();
        if a < 10 {
            out.push(b'0');
        }
        let _ = write!(Buf(out), "{a}");
    }
}

/// Shortest digits that read back as `v` (Rust's `{:e}`), the closest of them, and on a tie
/// between two closest the one with an even last digit (Rust rounds such ties up; Python's repr
/// and the reference generator pick the even one). Returns (negative, digits, exponent).
fn shortest<T: std::fmt::LowerExp + Copy>(v: T, exact_digits: usize) -> (bool, String, i32) {
    let sci = format!("{v:e}");
    let (neg, s) = match sci.strip_prefix('-') {
        Some(r) => (true, r.to_string()),
        None => (false, sci.clone()),
    };
    let (mant, exp) = s.split_once('e').expect("{:e} has an exponent");
    let mut e: i32 = exp.parse().expect("exponent");
    let mut ds: String = mant.chars().filter(|c| *c != '.').collect();
    let p = ds.len();
    // a tie needs the exact value to have p + 1 significant digits, the last one a 5
    let longer = format!("{v:.p$e}");
    let longer = longer.trim_start_matches('-');
    if longer.split_once('e').map(|(m, _)| m.ends_with('5')) == Some(true) {
        let full = format!("{v:.exact_digits$e}");
        let full = full.trim_start_matches('-');
        let (fm, fe) = full.split_once('e').expect("exponent");
        let fd: String = fm.chars().filter(|c| *c != '.').collect();
        let fe: i32 = fe.parse().expect("exponent");
        if fd.len() > p && fd.as_bytes()[p] == b'5' && fd[p + 1..].bytes().all(|c| c == b'0') {
            // exact tie between the truncation and the truncation + 1 ulp: keep the even one
            let down = &fd[..p];
            if (down.as_bytes()[p - 1] - b'0').is_multiple_of(2) {
                ds = down.to_string();
                e = fe;
            } else {
                let up: u128 = down.parse::<u128>().expect("digits") + 1;
                let up_s = up.to_string();
                if up_s.len() > p {
                    ds = up_s[..p].to_string();
                    e = fe + 1;
                } else {
                    ds = up_s;
                    e = fe;
                }
            }
        }
    }
    (neg, ds, e)
}

pub fn push_f64(out: &mut Vec<u8>, v: f64) {
    if v == 0.0 {
        out.extend_from_slice(if v.is_sign_negative() {
            b"-0.0"
        } else {
            b"0.0"
        });
        return;
    }
    let (neg, ds, e) = shortest(v, 780);
    float_layout(out, neg, &ds, e);
}

pub fn push_f32(out: &mut Vec<u8>, v: f32) {
    if v == 0.0 {
        out.extend_from_slice(if v.is_sign_negative() {
            b"-0.0"
        } else {
            b"0.0"
        });
        return;
    }
    let (neg, ds, e) = shortest(v, 160);
    float_layout(out, neg, &ds, e);
}

const POW10: [i128; 39] = {
    let mut t = [1i128; 39];
    let mut i = 1;
    while i < 39 {
        t[i] = t[i - 1] * 10;
        i += 1;
    }
    t
};

/// units / 10^from as units at scale `to`, rounding half to even (Python's round of a Fraction).
pub(crate) fn rescale(units: i128, from: u32, to: u32) -> i128 {
    if to >= from {
        return units * POW10[(to - from) as usize];
    }
    let d = POW10[(from - to) as usize];
    let (q, r) = (units.div_euclid(d), units.rem_euclid(d));
    match (2 * r).cmp(&d) {
        std::cmp::Ordering::Less => q,
        std::cmp::Ordering::Greater => q + 1,
        std::cmp::Ordering::Equal => q + (q & 1),
    }
}

fn push_decimal(out: &mut Vec<u8>, units: i128, scale: u32) {
    if units < 0 {
        out.push(b'-');
    }
    let a = units.unsigned_abs();
    let p = POW10[scale as usize] as u128;
    let mut b = itoa::Buffer::new();
    out.extend_from_slice(b.format(a / p).as_bytes());
    if scale > 0 {
        out.push(b'.');
        let f = b.format(a % p);
        for _ in f.len()..scale as usize {
            out.push(b'0');
        }
        out.extend_from_slice(f.as_bytes());
    }
}

const HEX: &[u8; 16] = b"0123456789abcdef";

fn push_hex(out: &mut Vec<u8>, bytes: &[u8]) {
    for b in bytes {
        out.push(HEX[(b >> 4) as usize]);
        out.push(HEX[(b & 15) as usize]);
    }
}

fn push_uuid(out: &mut Vec<u8>, u: u128) {
    let b = u.to_be_bytes();
    push_hex(out, &b[0..4]);
    out.push(b'-');
    push_hex(out, &b[4..6]);
    out.push(b'-');
    push_hex(out, &b[6..8]);
    out.push(b'-');
    push_hex(out, &b[8..10]);
    out.push(b'-');
    push_hex(out, &b[10..16]);
}

/// Canonical text of a non-null value in a column of type `t`, appended to `out`.
pub fn push_text(out: &mut Vec<u8>, v: &Value, t: ColType) {
    match v {
        Value::Null => {}
        Value::Int(i) => match t {
            ColType::Decimal(s) => push_decimal(out, i * POW10[s as usize], s),
            _ => out.extend_from_slice(itoa::Buffer::new().format(*i).as_bytes()),
        },
        Value::Dec(u, s) => {
            let to = if let ColType::Decimal(cs) = t { cs } else { *s };
            push_decimal(out, rescale(*u, *s, to), to)
        }
        Value::F64(f) => push_f64(out, *f),
        Value::F32(f) => push_f32(out, *f),
        Value::Bool(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        Value::Date(d) => push_date(out, *d),
        Value::Time(s) => push_hms(out, *s),
        Value::Ts(s) => {
            push_date(out, s.div_euclid(86400));
            out.push(b' ');
            push_hms(out, s.rem_euclid(86400) as u32);
        }
        Value::Uuid(u) => push_uuid(out, *u),
        Value::Str(s) => out.extend_from_slice(s.as_bytes()),
        Value::Bytes(b) => push_hex(out, b),
    }
}

/// A canonical text as a CSV field: quoted when empty or holding '|', '"', CR or LF.
pub fn push_field(out: &mut Vec<u8>, text: &[u8]) {
    if text.is_empty()
        || text
            .iter()
            .any(|c| matches!(c, b'|' | b'"' | b'\r' | b'\n'))
    {
        out.push(b'"');
        for &c in text {
            if c == b'"' {
                out.push(b'"');
            }
            out.push(c);
        }
        out.push(b'"');
    } else {
        out.extend_from_slice(text);
    }
}

/// The CSV field of a value (null: nothing). `scratch` is reused between calls.
pub fn push_csv(out: &mut Vec<u8>, v: &Value, t: ColType, scratch: &mut Vec<u8>) {
    match v {
        Value::Null => {}
        // texts that never need quotes and are never empty: write directly
        Value::Int(_) | Value::Dec(..) | Value::F64(_) | Value::F32(_) | Value::Bool(_) => {
            push_text(out, v, t)
        }
        Value::Date(_) | Value::Time(_) | Value::Ts(_) | Value::Uuid(_) => push_text(out, v, t),
        Value::Str(s) => push_field(out, s.as_bytes()),
        Value::Bytes(_) => {
            scratch.clear();
            push_text(scratch, v, t);
            push_field(out, scratch);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(v: Value, t: ColType) -> String {
        let mut o = Vec::new();
        push_text(&mut o, &v, t);
        String::from_utf8(o).unwrap()
    }

    #[test]
    fn dates_round_trip() {
        for d in [-719162i64, -1, 0, 1, 10957, 11016, 2932896] {
            let (y, m, dd) = civil_from_days(d);
            assert_eq!(days_from_civil(y, m, dd), d);
        }
        assert_eq!(
            text(
                Value::Date(parse_date("2001-02-03").unwrap()),
                ColType::Date
            ),
            "2001-02-03"
        );
        assert_eq!(
            text(
                Value::Date(parse_date("0001-01-01").unwrap()),
                ColType::Date
            ),
            "0001-01-01"
        );
        assert_eq!(
            text(
                Value::Ts(parse_timestamp("1999-12-31 23:59:59").unwrap()),
                ColType::Timestamp
            ),
            "1999-12-31 23:59:59"
        );
    }

    #[test]
    #[allow(clippy::excessive_precision)]
    fn floats_like_python_repr() {
        let mut o = Vec::new();
        push_f32(&mut o, 141744.375);
        assert_eq!(o, b"141744.38");
        o.clear();
        push_f32(&mut o, 402196.125);
        assert_eq!(o, b"402196.12");
        let cases = [
            (0.1, "0.1"),
            (1.0, "1.0"),
            (1e16, "1e+16"),
            (1e-5, "1e-05"),
            (0.0001, "0.0001"),
            (123456789.125, "123456789.125"),
            (-0.0, "-0.0"),
            (5e-324, "5e-324"),
            (1.5e300, "1.5e+300"),
            (-2.5, "-2.5"),
            (1234567890123456.0, "1234567890123456.0"),
        ];
        for (v, want) in cases {
            assert_eq!(text(Value::F64(v), ColType::F64), want, "{v}");
        }
    }

    #[test]
    fn decimals() {
        assert_eq!(text(Value::Dec(-50, 2), ColType::Decimal(2)), "-0.50");
        assert_eq!(text(Value::Dec(7, 0), ColType::Decimal(0)), "7");
        assert_eq!(text(Value::Int(5), ColType::Decimal(2)), "5.00");
        assert_eq!(text(Value::Dec(125, 2), ColType::Decimal(1)), "1.2");
        assert_eq!(text(Value::Dec(135, 2), ColType::Decimal(1)), "1.4");
    }

    #[test]
    fn quoting() {
        let mut o = Vec::new();
        push_field(&mut o, b"");
        push_field(&mut o, b"a\"b|");
        push_field(&mut o, b"ab");
        assert_eq!(o, b"\"\"\"a\"\"b|\"ab");
    }
}
