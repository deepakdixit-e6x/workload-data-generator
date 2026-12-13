//! Output layout of a table: Hive-style partition folders and the row order inside each file.
//! Layout never changes values: a file holds the same rows, only grouped and ordered.

use std::cmp::Ordering;

use crate::render::{push_text, rescale, ColType, Value};

/// Columns (indices) a table's files are partitioned and sorted by, and the folder (relative to
/// the output folder) its files go to when not the default `table_dir(name)`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Layout {
    pub partition: Vec<usize>,
    pub sort: Vec<usize>,
    pub folder: Option<String>,
}

/// Folder name of a null partition value, as Hive writes it. Empty strings go there too.
pub const DEFAULT_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

/// A value's position in the sort order: nulls first, then by value (numbers by magnitude,
/// texts and bytes bytewise, floats in IEEE total order).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum SortKey {
    Null,
    Int(i128),
    Float(i64),
    Bytes(Vec<u8>),
}

fn float_key(f: f64) -> i64 {
    let b = f.to_bits() as i64;
    b ^ (((b >> 63) as u64) >> 1) as i64
}

pub fn sort_key(v: &Value, t: ColType) -> SortKey {
    match v {
        Value::Null => SortKey::Null,
        Value::Int(i) => match t {
            ColType::Decimal(s) => SortKey::Int(rescale(*i, 0, s)),
            _ => SortKey::Int(*i),
        },
        Value::Dec(u, s) => {
            let to = if let ColType::Decimal(cs) = t { cs } else { *s };
            SortKey::Int(rescale(*u, *s, to))
        }
        Value::F64(f) => SortKey::Float(float_key(*f)),
        Value::F32(f) => SortKey::Float(float_key(*f as f64)),
        Value::Bool(b) => SortKey::Int(*b as i128),
        Value::Date(d) => SortKey::Int(*d as i128),
        Value::Time(s) => SortKey::Int(*s as i128),
        Value::Ts(s) => SortKey::Int(*s as i128),
        Value::Uuid(u) => SortKey::Bytes(u.to_be_bytes().to_vec()),
        Value::Str(s) => SortKey::Bytes(s.as_bytes().to_vec()),
        Value::Bytes(b) => SortKey::Bytes(b.clone()),
    }
}

/// Canonical text of a partition value, None for null and the empty string (Hive's default
/// partition).
pub fn partition_text(v: &Value, t: ColType) -> Option<String> {
    if matches!(v, Value::Null) {
        return None;
    }
    let mut out = Vec::new();
    push_text(&mut out, v, t);
    if out.is_empty() {
        return None;
    }
    Some(String::from_utf8_lossy(&out).into_owned())
}

/// Hive's path escaping: control characters and "#%'*/:=?\\{[]^ and DEL as %XX.
pub fn hive_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        let c = ch as u32;
        if c < 0x20
            || c == 0x7F
            || matches!(
                ch,
                '"' | '#' | '%' | '\'' | '*' | '/' | ':' | '=' | '?' | '\\' | '{' | '[' | ']' | '^'
            )
        {
            out.push_str(&format!("%{c:02X}"));
        } else {
            out.push(ch);
        }
    }
    out
}

/// Folder of one partition: <column>=<value>/... (escaped), or the default partition for null.
pub fn partition_dir(names: &[&str], values: &[Option<String>]) -> String {
    names
        .iter()
        .zip(values)
        .map(|(n, v)| {
            format!(
                "{}={}",
                hive_escape(n),
                v.as_deref()
                    .map(hive_escape)
                    .unwrap_or_else(|| DEFAULT_PARTITION.to_string())
            )
        })
        .collect::<Vec<_>>()
        .join("/")
}

/// Compares rows by sort keys, then by row number (so equal keys keep generation order).
pub fn cmp_rows(a: &(Vec<SortKey>, u64), b: &(Vec<SortKey>, u64)) -> Ordering {
    a.0.cmp(&b.0).then(a.1.cmp(&b.1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn floats_sort_in_total_order() {
        let mut v = vec![
            1.5,
            -0.0,
            0.0,
            -2.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            1e-300,
        ];
        v.sort_by_key(|f| float_key(*f));
        assert_eq!(
            v,
            vec![
                f64::NEG_INFINITY,
                -2.0,
                -0.0,
                0.0,
                1e-300,
                1.5,
                f64::INFINITY
            ]
        );
    }

    #[test]
    fn nulls_first_and_decimals_by_magnitude() {
        let t = ColType::Decimal(2);
        let mut v = vec![
            Value::Dec(150, 2),
            Value::Null,
            Value::Int(1),
            Value::Dec(-5, 1),
        ];
        v.sort_by_key(|x| sort_key(x, t));
        assert_eq!(
            v,
            vec![
                Value::Null,
                Value::Dec(-5, 1),
                Value::Int(1),
                Value::Dec(150, 2)
            ]
        );
    }

    #[test]
    fn hive_paths() {
        assert_eq!(hive_escape("a/b=c%"), "a%2Fb%3Dc%25");
        assert_eq!(
            partition_dir(&["d", "s"], &[Some("2020-01-01".into()), None]),
            "d=2020-01-01/s=__HIVE_DEFAULT_PARTITION__"
        );
        assert_eq!(
            partition_text(&Value::Str(String::new()), ColType::Str),
            None
        );
    }
}
