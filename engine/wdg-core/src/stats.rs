//! Column statistics of a written Parquet file, for table-format metadata: Delta add-action
//! `stats` and Iceberg manifest metrics (docs/design/table-formats.md). Bounds come from the
//! Parquet footer (as Iceberg's own writers do), merged over row groups; NaN counts are counted
//! while writing, since Parquet statistics leave NaN out.

use std::cmp::Ordering;

use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics as S;

use crate::plan::Column;
use crate::types::DType;

/// Most characters (strings) or bytes (binary) an Iceberg bound keeps: metrics mode truncate(16).
pub const ICEBERG_TRUNCATE: usize = 16;

/// A bound value in the column's own terms.
#[derive(Clone, Debug, PartialEq)]
enum Val {
    /// integers; dates (days), times and timestamps (microseconds)
    I(i64),
    F32(f32),
    F64(f64),
    /// unscaled decimal
    Dec(i128),
    Bool(bool),
    /// strings (UTF-8), binary and UUID bytes
    Bytes(Vec<u8>),
}

fn cmp(a: &Val, b: &Val) -> Option<Ordering> {
    match (a, b) {
        (Val::I(x), Val::I(y)) => Some(x.cmp(y)),
        (Val::F32(x), Val::F32(y)) => x.partial_cmp(y),
        (Val::F64(x), Val::F64(y)) => x.partial_cmp(y),
        (Val::Dec(x), Val::Dec(y)) => Some(x.cmp(y)),
        (Val::Bool(x), Val::Bool(y)) => Some(x.cmp(y)),
        (Val::Bytes(x), Val::Bytes(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

/// Statistics of one flat column over the whole file.
struct ColStats {
    size: u64,
    values: u64,
    nulls: Option<u64>,
    /// (min, max) when every row group with values has exact bounds
    bounds: Option<(Val, Val)>,
}

fn be_signed(b: &[u8]) -> Option<i128> {
    if b.is_empty() || b.len() > 16 {
        return None;
    }
    let mut v: i128 = if b[0] & 0x80 != 0 { -1 } else { 0 };
    for &x in b {
        v = (v << 8) | x as i128;
    }
    Some(v)
}

/// The (min, max) of a row group's statistics. `inexact_ok`: also take truncated string and binary
/// bounds (a truncated min is a prefix of the min, a truncated max is rounded up by the writer, so
/// both still bound the values; Iceberg keeps 16 characters of them anyway).
fn pair(st: &S, t: &DType, inexact_ok: bool) -> Option<(Val, Val)> {
    let mm = |a: Option<Val>, b: Option<Val>| a.zip(b);
    match (st, t) {
        (S::Int32(v), DType::Decimal { .. }) => mm(
            v.min_opt().map(|x| Val::Dec(*x as i128)),
            v.max_opt().map(|x| Val::Dec(*x as i128)),
        ),
        (S::Int64(v), DType::Decimal { .. }) => mm(
            v.min_opt().map(|x| Val::Dec(*x as i128)),
            v.max_opt().map(|x| Val::Dec(*x as i128)),
        ),
        (S::FixedLenByteArray(v), DType::Decimal { .. }) => mm(
            v.min_opt().and_then(|x| be_signed(x.data())).map(Val::Dec),
            v.max_opt().and_then(|x| be_signed(x.data())).map(Val::Dec),
        ),
        (S::Int32(v), _) => mm(
            v.min_opt().map(|x| Val::I(*x as i64)),
            v.max_opt().map(|x| Val::I(*x as i64)),
        ),
        (S::Int64(v), _) => mm(
            v.min_opt().map(|x| Val::I(*x)),
            v.max_opt().map(|x| Val::I(*x)),
        ),
        (S::Float(v), DType::Float32) => mm(
            v.min_opt().filter(|x| x.is_finite()).map(|x| Val::F32(*x)),
            v.max_opt().filter(|x| x.is_finite()).map(|x| Val::F32(*x)),
        ),
        (S::Double(v), DType::Float64) => mm(
            v.min_opt().filter(|x| x.is_finite()).map(|x| Val::F64(*x)),
            v.max_opt().filter(|x| x.is_finite()).map(|x| Val::F64(*x)),
        ),
        (S::Boolean(v), DType::Bool) => mm(
            v.min_opt().map(|x| Val::Bool(*x)),
            v.max_opt().map(|x| Val::Bool(*x)),
        ),
        (S::ByteArray(v), DType::Str | DType::Binary)
            if inexact_ok || (v.min_is_exact() && v.max_is_exact()) =>
        {
            mm(
                v.min_opt().map(|x| Val::Bytes(x.data().to_vec())),
                v.max_opt().map(|x| Val::Bytes(x.data().to_vec())),
            )
        }
        (S::FixedLenByteArray(v), DType::Uuid) if v.min_is_exact() && v.max_is_exact() => mm(
            v.min_opt().map(|x| Val::Bytes(x.data().to_vec())),
            v.max_opt().map(|x| Val::Bytes(x.data().to_vec())),
        ),
        _ => None,
    }
}

fn column(meta: &ParquetMetaData, leaf: usize, t: &DType, inexact_ok: bool) -> ColStats {
    let (mut size, mut values, mut nulls) = (0u64, 0u64, Some(0u64));
    let (mut bounds, mut have) = (None::<(Val, Val)>, true);
    for g in meta.row_groups() {
        let c = g.column(leaf);
        size += c.compressed_size().max(0) as u64;
        values += c.num_values().max(0) as u64;
        let st = c.statistics();
        let n = st.and_then(|s| s.null_count_opt());
        nulls = nulls.zip(n).map(|(a, b)| a + b);
        let non_null = n.map(|n| (c.num_values().max(0) as u64) > n);
        match (st.and_then(|s| pair(s, t, inexact_ok)), non_null) {
            (Some((lo, hi)), _) => {
                bounds = match bounds.take() {
                    None => Some((lo, hi)),
                    Some((a, b)) => {
                        let lo2 = if cmp(&lo, &a) == Some(Ordering::Less) {
                            lo
                        } else {
                            a
                        };
                        let hi2 = if cmp(&hi, &b) == Some(Ordering::Greater) {
                            hi
                        } else {
                            b
                        };
                        Some((lo2, hi2))
                    }
                }
            }
            (None, Some(false)) => {} // only nulls in this row group
            _ => have = false,        // values without usable bounds
        }
    }
    ColStats {
        size,
        values,
        nulls,
        bounds: bounds.filter(|_| have),
    }
}

/// Number of leaf (Parquet) columns a column type has.
pub fn leaves(t: &DType) -> usize {
    match t {
        DType::List { element, .. } => leaves(element),
        DType::Map { key, value } => leaves(key) + leaves(value),
        DType::Struct(fs) => fs.iter().map(|(_, ft)| leaves(ft)).sum(),
        _ => 1,
    }
}

/// A primitive leaf of a column type, in Parquet leaf order (depth first: a list's element, a map's
/// key then value, a struct's fields in order).
pub struct Leaf {
    pub dtype: DType,
    /// field names from the column down to the leaf; only meaningful when not `repeated`
    pub path: Vec<String>,
    /// under a list or map: Iceberg's writers record no counts or bounds for these
    pub repeated: bool,
}

/// The primitive leaves of column `name` of type `t`.
pub fn leaf_list(name: &str, t: &DType) -> Vec<Leaf> {
    fn walk(t: &DType, path: &mut Vec<String>, repeated: bool, out: &mut Vec<Leaf>) {
        match t {
            DType::List { element, .. } => walk(element, path, true, out),
            DType::Map { key, value } => {
                walk(key, path, true, out);
                walk(value, path, true, out);
            }
            DType::Struct(fs) => {
                for (n, ft) in fs {
                    path.push(n.clone());
                    walk(ft, path, repeated, out);
                    path.pop();
                }
            }
            _ => out.push(Leaf {
                dtype: t.clone(),
                path: path.clone(),
                repeated,
            }),
        }
    }
    let mut out = Vec::new();
    walk(t, &mut vec![name.to_string()], false, &mut out);
    out
}

fn decimal_text(unscaled: i128, scale: i8) -> String {
    let neg = unscaled < 0;
    let digits = unscaled.unsigned_abs().to_string();
    let s = scale.max(0) as usize;
    let body = if s == 0 {
        digits
    } else if digits.len() > s {
        format!(
            "{}.{}",
            &digits[..digits.len() - s],
            &digits[digits.len() - s..]
        )
    } else {
        format!("0.{}{}", "0".repeat(s - digits.len()), digits)
    };
    if neg {
        format!("-{body}")
    } else {
        body
    }
}

fn ms_text(ms: i64, tz: bool) -> String {
    let (days, rem) = (ms.div_euclid(86_400_000), ms.rem_euclid(86_400_000));
    let (y, m, d) = crate::render::civil_from_days(days);
    let (h, mi, s, f) = (
        rem / 3_600_000,
        rem / 60_000 % 60,
        rem / 1000 % 60,
        rem % 1000,
    );
    format!(
        "{y:04}-{m:02}-{d:02}T{h:02}:{mi:02}:{s:02}.{f:03}{}",
        if tz { "Z" } else { "" }
    )
}

/// Delta JSON text of a bound, or None for types whose bounds Delta stats do not hold. Timestamps
/// are milliseconds (Delta's precision): the lower bound rounds down, the upper bound up, so the
/// bounds still hold every value.
fn delta_json(v: &Val, t: &DType, upper: bool) -> Option<String> {
    Some(match (v, t) {
        (Val::I(d), DType::Date) => {
            let (y, m, dd) = crate::render::civil_from_days(*d);
            format!("\"{y:04}-{m:02}-{dd:02}\"")
        }
        (Val::I(us), DType::Timestamp { tz }) => {
            let ms = if upper {
                us.div_euclid(1000) + i64::from(us.rem_euclid(1000) != 0)
            } else {
                us.div_euclid(1000)
            };
            format!("\"{}\"", ms_text(ms, *tz))
        }
        (Val::I(x), DType::Int { .. }) => x.to_string(),
        (Val::F32(x), DType::Float32) if x.is_finite() => format!("{x}"), // shortest binary32 text
        (Val::F64(x), DType::Float64) => serde_json::Number::from_f64(*x)?.to_string(),
        (Val::Dec(u), DType::Decimal { scale, .. }) => decimal_text(*u, *scale),
        (Val::Bytes(b), DType::Str) => serde_json::to_string(std::str::from_utf8(b).ok()?).ok()?,
        _ => return None,
    })
}

/// One level of Delta stats objects: `(nullCount, minValues, maxValues)` member texts.
#[derive(Default)]
struct DeltaLevel {
    nulls: Vec<String>,
    mins: Vec<String>,
    maxs: Vec<String>,
}

/// Delta statistics of column `name` of type `t`, whose first Parquet leaf is `*leaf`: flat columns
/// and struct fields (nested as objects, as Delta readers expect); lists and maps are left out.
fn delta_column(
    meta: &ParquetMetaData,
    name: &str,
    t: &DType,
    leaf: &mut usize,
    out: &mut DeltaLevel,
) {
    let key = serde_json::to_string(name).expect("a string serializes");
    match t {
        DType::Struct(fs) => {
            let mut inner = DeltaLevel::default();
            for (n, ft) in fs {
                delta_column(meta, n, ft, leaf, &mut inner);
            }
            for (dst, src) in [
                (&mut out.nulls, inner.nulls),
                (&mut out.mins, inner.mins),
                (&mut out.maxs, inner.maxs),
            ] {
                if !src.is_empty() {
                    dst.push(format!("{key}:{{{}}}", src.join(",")));
                }
            }
        }
        _ if t.is_nested() => *leaf += leaves(t),
        _ => {
            let st = column(meta, *leaf, t, false);
            *leaf += 1;
            let Some(n) = st.nulls else { return };
            out.nulls.push(format!("{key}:{n}"));
            if let Some((lo, hi)) = &st.bounds {
                if let (Some(a), Some(b)) = (delta_json(lo, t, false), delta_json(hi, t, true)) {
                    out.mins.push(format!("{key}:{a}"));
                    out.maxs.push(format!("{key}:{b}"));
                }
            }
        }
    }
}

/// Delta add-action statistics of a written Parquet file (cs / types: the file's columns and their
/// types in the file): numRecords; nullCount of every flat column and struct field; minValues /
/// maxValues of integer, float, decimal, date, timestamp and string columns and struct fields
/// (strings only when the Parquet statistics hold them exactly). Struct fields nest as objects;
/// lists and maps have no statistics. The JSON is built as text so decimals keep every digit.
pub fn delta_stats(meta: &ParquetMetaData, cs: &[&Column], types: &[DType]) -> String {
    let rows: i64 = meta.row_groups().iter().map(|g| g.num_rows()).sum();
    let mut level = DeltaLevel::default();
    let mut leaf = 0usize;
    for (c, t) in cs.iter().zip(types) {
        delta_column(meta, &c.name, t, &mut leaf, &mut level);
    }
    format!(
        "{{\"numRecords\":{rows},\"minValues\":{{{}}},\"maxValues\":{{{}}},\"nullCount\":{{{}}}}}",
        level.mins.join(","),
        level.maxs.join(","),
        level.nulls.join(",")
    )
}

/// Iceberg single-value serialization of a bound (spec, Appendix D), or None when it has none.
/// Strings keep at most ICEBERG_TRUNCATE characters and binary that many bytes; a truncated upper
/// bound has its last kept character (byte) incremented, and is dropped when none can be.
fn iceberg_bytes(v: &Val, t: &DType, upper: bool) -> Option<Vec<u8>> {
    Some(match (v, t) {
        (Val::I(x), DType::Int { bits, signed }) if *bits <= 16 || (*bits == 32 && *signed) => {
            (*x as i32).to_le_bytes().to_vec()
        }
        (Val::I(x), DType::Date) => (*x as i32).to_le_bytes().to_vec(),
        (Val::I(x), _) => x.to_le_bytes().to_vec(), // long, time, timestamp
        (Val::F32(x), _) => x.to_le_bytes().to_vec(),
        (Val::F64(x), _) => x.to_le_bytes().to_vec(),
        (Val::Bool(b), _) => vec![u8::from(*b)],
        (Val::Dec(u), _) => {
            let b = u.to_be_bytes();
            let mut i = 0;
            while i < 15
                && ((b[i] == 0 && b[i + 1] & 0x80 == 0) || (b[i] == 0xFF && b[i + 1] & 0x80 != 0))
            {
                i += 1;
            }
            b[i..].to_vec()
        }
        (Val::Bytes(b), DType::Str) => {
            let s = std::str::from_utf8(b).ok()?;
            let chars: Vec<char> = s.chars().collect();
            if chars.len() <= ICEBERG_TRUNCATE {
                return Some(b.clone());
            }
            let mut kept: Vec<char> = chars[..ICEBERG_TRUNCATE].to_vec();
            if upper {
                loop {
                    let last = kept.pop()?;
                    let next = (last as u32 + 1..=0x10FFFF).find_map(char::from_u32);
                    if let Some(n) = next {
                        kept.push(n);
                        break;
                    }
                }
            }
            kept.into_iter().collect::<String>().into_bytes()
        }
        (Val::Bytes(b), DType::Binary) => {
            if b.len() <= ICEBERG_TRUNCATE {
                return Some(b.clone());
            }
            let mut kept = b[..ICEBERG_TRUNCATE].to_vec();
            if upper {
                loop {
                    let last = kept.pop()?;
                    if last < 0xFF {
                        kept.push(last + 1);
                        break;
                    }
                }
            }
            kept
        }
        (Val::Bytes(b), DType::Uuid) => b.clone(),
        _ => return None,
    })
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// Iceberg metrics of a written Parquet file for its manifest entry, as JSON keyed by the field id
/// of each primitive leaf (taken from the Parquet schema), as Iceberg's Java writer records them
/// (ParquetMetrics, Iceberg 1.10): "size" (compressed bytes) for every leaf; for leaves reached
/// through structs only (top-level columns and struct fields, not under a list or map) also
/// "values" (values including nulls), "nulls", "nans" (float leaves; `nans` holds one entry per
/// leaf, counted while writing) and "lower"/"upper" (hex of the single-value serialization).
pub fn iceberg_stats(
    meta: &ParquetMetaData,
    cs: &[&Column],
    types: &[DType],
    nans: &[Option<u64>],
) -> String {
    let leaves: Vec<Leaf> = cs
        .iter()
        .zip(types)
        .flat_map(|(c, t)| leaf_list(&c.name, t))
        .collect();
    let descr = meta.file_metadata().schema_descr();
    let mut out = serde_json::Map::new();
    for (i, (lf, nan)) in leaves.iter().zip(nans).enumerate() {
        let info = descr.column(i).self_type().get_basic_info().clone();
        if !info.has_id() {
            continue; // not an Iceberg file schema
        }
        let st = column(meta, i, &lf.dtype, true);
        let mut m = serde_json::Map::new();
        m.insert("size".into(), st.size.into());
        if !lf.repeated {
            m.insert("values".into(), st.values.into());
            if let Some(n) = st.nulls {
                m.insert("nulls".into(), n.into());
            }
            if let Some(n) = nan {
                m.insert("nans".into(), (*n).into());
            }
            if let Some((lo, hi)) = &st.bounds {
                if let (Some(a), Some(b)) = (
                    iceberg_bytes(lo, &lf.dtype, false),
                    iceberg_bytes(hi, &lf.dtype, true),
                ) {
                    m.insert("lower".into(), hex(&a).into());
                    m.insert("upper".into(), hex(&b).into());
                }
            }
        }
        out.insert(info.id().to_string(), m.into());
    }
    serde_json::Value::Object(out).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_and_timestamp_text() {
        assert_eq!(decimal_text(-1230, 2), "-12.30");
        assert_eq!(decimal_text(5, 3), "0.005");
        assert_eq!(decimal_text(42, 0), "42");
        let ts = DType::Timestamp { tz: true };
        assert_eq!(
            delta_json(&Val::I(1_500), &ts, false).unwrap(),
            "\"1970-01-01T00:00:00.001Z\""
        );
        assert_eq!(
            delta_json(&Val::I(1_500), &ts, true).unwrap(),
            "\"1970-01-01T00:00:00.002Z\""
        );
        let ntz = DType::Timestamp { tz: false };
        assert_eq!(
            delta_json(&Val::I(-1), &ntz, false).unwrap(),
            "\"1969-12-31T23:59:59.999\""
        );
    }

    #[test]
    fn leaves_in_parquet_order() {
        let int = DType::Int {
            bits: 32,
            signed: true,
        };
        let t = DType::Struct(vec![
            ("a".into(), int.clone()),
            (
                "l".into(),
                DType::List {
                    element: Box::new(DType::Struct(vec![("x".into(), DType::Str)])),
                    size: None,
                },
            ),
            (
                "m".into(),
                DType::Map {
                    key: Box::new(DType::Str),
                    value: Box::new(int.clone()),
                },
            ),
            ("s".into(), DType::Struct(vec![("d".into(), DType::Date)])),
        ]);
        let got: Vec<(Vec<String>, bool)> = leaf_list("c", &t)
            .into_iter()
            .map(|l| (l.path, l.repeated))
            .collect();
        let p = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        assert_eq!(
            got,
            vec![
                (p(&["c", "a"]), false),
                (p(&["c", "l", "x"]), true),
                (p(&["c", "m"]), true),
                (p(&["c", "m"]), true),
                (p(&["c", "s", "d"]), false),
            ]
        );
        assert_eq!(leaf_list("c", &t).len(), leaves(&t));
    }

    #[test]
    fn iceberg_serialization() {
        let dec = DType::Decimal {
            precision: 9,
            scale: 2,
        };
        assert_eq!(
            iceberg_bytes(&Val::Dec(-1), &dec, false).unwrap(),
            vec![0xFF]
        );
        assert_eq!(
            iceberg_bytes(&Val::Dec(128), &dec, false).unwrap(),
            vec![0x00, 0x80]
        );
        assert_eq!(
            iceberg_bytes(&Val::Dec(-129), &dec, false).unwrap(),
            vec![0xFF, 0x7F]
        );
        let int = DType::Int {
            bits: 32,
            signed: true,
        };
        assert_eq!(
            iceberg_bytes(&Val::I(1), &int, false).unwrap(),
            vec![1, 0, 0, 0]
        );
        let long = DType::Int {
            bits: 64,
            signed: true,
        };
        assert_eq!(iceberg_bytes(&Val::I(1), &long, false).unwrap().len(), 8);
        let s = DType::Str;
        let long_s = Val::Bytes("abcdefghijklmnopqrstu".as_bytes().to_vec());
        assert_eq!(
            iceberg_bytes(&long_s, &s, false).unwrap(),
            b"abcdefghijklmnop"
        );
        assert_eq!(
            iceberg_bytes(&long_s, &s, true).unwrap(),
            b"abcdefghijklmnoq"
        );
        let b = DType::Binary;
        let ff = Val::Bytes(vec![0xFF; 20]);
        assert_eq!(iceberg_bytes(&ff, &b, true), None); // no upper bound can be made
        assert_eq!(iceberg_bytes(&ff, &b, false).unwrap(), vec![0xFF; 16]);
    }
}
