//! The value of a cell (generator-semantics.md, sections 3 and 4).

use crate::keys::{composite_components, lead_row};
use crate::plan::{
    push_json_string, Base, Cell, Column, Entry, Gen, Node, NodeKind, Part, PatTok, Plan, Witness,
};
use crate::prng::{bounded, bounded_u64, chance, draw, sm, string_at, ALNUM};
use crate::render::{civil_from_days, push_text, ColType, Value};

const DAYS_1900: i64 = -25567; // 1900-01-01

impl Plan {
    /// Final value of a cell.
    pub fn value(&self, t: usize, row: u64, c: usize) -> Value {
        let w = self.tables[t].witness.get(&row);
        self.value_in(t, row, c, w)
    }

    /// Final value of a cell, given the row's witness entry (looked up once per row).
    pub fn value_in(&self, t: usize, row: u64, c: usize, w: Option<&Witness>) -> Value {
        let col = &self.tables[t].columns[c];
        if let Some(w) = w {
            if let Some(cell) = w.cells.get(&c) {
                return self.pinned(cell);
            }
        } else if let Some((p, q)) = col.null {
            if chance(p, q, col.k_null, row, 0) {
                return Value::Null;
            }
        }
        self.generated(t, row, col, &col.gen, w)
    }

    fn pinned(&self, cell: &Cell) -> Value {
        match cell {
            Cell::Null => Value::Null,
            Cell::Value(v) => v.clone(),
            Cell::Ref { table, row, col } => self.value(*table, *row, *col),
        }
    }

    fn generated(&self, t: usize, row: u64, col: &Column, g: &Gen, w: Option<&Witness>) -> Value {
        let tab = &self.tables[t];
        match g {
            Gen::KeyInt => Value::Int(tab.int_key.as_ref().expect("key_int has its key").key(row)),
            Gen::KeyString(width) => Value::Str(format!("{:0width$}", row + 1, width = *width)),
            Gen::KeyUuid => {
                let lo = sm(col.k_val ^ sm(row));
                Value::Uuid(((sm(lo ^ col.k_val) as u128) << 64) | lo as u128)
            }
            Gen::KeyFromParent { parent, pcol } => self.value(*parent, row, *pcol),
            Gen::Composite { pos, parent } => {
                let (n, nl) = (tab.rows, tab.comp_n_lead);
                if *pos == 0 {
                    return match parent {
                        Some((p, pc)) => self.value(*p, lead_row(row, n, nl), *pc),
                        None => Value::Int(row as i128 + 1),
                    };
                }
                let v = composite_components(row, n, nl, &tab.comp_sizes)[pos - 1];
                match parent {
                    Some((p, pc)) => self.value(*p, v, *pc),
                    None => Value::Int(v as i128),
                }
            }
            Gen::ForeignKey {
                parent,
                pcol,
                rel,
                choice,
            } => {
                let prow = match w.and_then(|w| w.fk_rows.get(rel)) {
                    Some(r) => *r,
                    None => choice.parent_row(row),
                };
                self.value(*parent, prow, *pcol)
            }
            Gen::CalSeq { start } => Value::Date(start + row as i64),
            Gen::CalPart { source, part } => {
                let src = &tab.columns[*source];
                let d = match w.and_then(|w| w.cells.get(source)) {
                    Some(cell) => self.pinned(cell),
                    None => self.generated(t, row, src, &src.gen, w),
                };
                match d {
                    Value::Date(days) => Value::Int(calendar_part(days, *part)),
                    _ => Value::Null,
                }
            }
            Gen::Mixture {
                d,
                cum,
                entries,
                bg,
                by_tier,
            } => match by_tier {
                None => mix_value(row, col, *d, cum, entries, bg),
                Some(bt) => {
                    let (td, tcum) = &bt.1[bt.0.tier(row)];
                    mix_value(row, col, *td, tcum, entries, bg)
                }
            },
            Gen::Base(b) => base(row, col, b),
            Gen::Nested(n) => {
                let mut out = Vec::with_capacity(64);
                nested_json(&mut out, n, row);
                Value::Str(String::from_utf8(out).expect("JSON text is UTF-8"))
            }
        }
    }
}

/// A mixture's value at row (or position) `row` with the streams of `col` (4.6).
fn mix_value<S: Streams>(
    row: u64,
    col: &S,
    d: u128,
    cum: &[u128],
    entries: &[Entry],
    bg: &Base,
) -> Value {
    let u = bounded(d, col.k_choice(), row, 0);
    for (j, cut) in cum.iter().enumerate() {
        if u < *cut {
            return match &entries[j] {
                Entry::Value(v) => v.clone(),
                Entry::Pattern(toks) => pattern(toks, row, col, bg),
            };
        }
    }
    base(row, col, bg)
}

fn pattern<S: Streams>(toks: &[PatTok], row: u64, col: &S, bg: &Base) -> Value {
    let mut out = Vec::new();
    for tok in toks {
        match tok {
            PatTok::Lit(b) => out.extend_from_slice(b),
            PatTok::Percent => {
                let v = base(row, col, bg);
                push_text(&mut out, &v, col.ty());
            }
            PatTok::Under(j) => out.push(ALNUM[bounded_u64(62, col.k_fill(), row, *j) as usize]),
        }
    }
    Value::Str(String::from_utf8(out).expect("pattern text is UTF-8"))
}

/// A non-nested node's value at position p (a leaf or a mixture).
fn leaf_value(n: &Node, p: u64) -> Value {
    match &n.kind {
        NodeKind::Leaf(b) => base(p, n, b),
        NodeKind::Mix {
            d,
            cum,
            entries,
            bg,
        } => mix_value(p, n, *d, cum, entries, bg),
        _ => unreachable!("leaf_value on a list, map or struct"),
    }
}

fn calendar_part(days: i64, part: Part) -> i128 {
    let (y, m, d) = civil_from_days(days);
    let (y, m, d) = (y as i128, m as i128, d as i128);
    match part {
        Part::Year => y,
        Part::Month => m,
        Part::Day => d,
        Part::Quarter => (m - 1) / 3 + 1,
        Part::DayOfWeek => ((days + 4).rem_euclid(7)) as i128, // 1970-01-01 was a Thursday; 0 = Sunday
        Part::MonthSeq => (y - 1900) * 12 + m - 1,
        Part::QuarterSeq => (y - 1900) * 4 + (m - 1) / 3,
        Part::WeekSeq => ((days - DAYS_1900).div_euclid(7) + 1) as i128,
    }
}

/// Count of values in [lo, hi] as a draw range.
#[inline]
fn width(lo: i128, hi: i128) -> u128 {
    (hi - lo) as u128 + 1
}

/// The s-th step of n distinct values over a span of S steps (4.5).
#[inline]
fn spread(i: u128, n: u128, span: u128) -> u128 {
    if n > span {
        i % (span + 1)
    } else {
        (i * span) / (n - 1).max(1)
    }
}

/// Position of the j-th element (or map entry) of a list or map at position p (4.7).
#[inline]
fn child_position(p: u64, j: u64) -> u64 {
    sm(p).wrapping_add(j)
}

/// A node's JSON text at position p, with its own null decision.
fn node_json(out: &mut Vec<u8>, n: &Node, p: u64) {
    if let Some((np, nq)) = n.null {
        if chance(np, nq, n.k_null, p, 0) {
            out.extend_from_slice(b"null");
            return;
        }
    }
    nested_json(out, n, p);
}

/// A non-null node value's JSON text (section 6.1).
fn nested_json(out: &mut Vec<u8>, n: &Node, p: u64) {
    match &n.kind {
        NodeKind::Leaf(_) | NodeKind::Mix { .. } => {
            let v = leaf_value(n, p);
            if matches!(
                n.ty,
                ColType::Int | ColType::Decimal(_) | ColType::F64 | ColType::F32 | ColType::Bool
            ) {
                push_text(out, &v, n.ty);
            } else {
                let mut text = Vec::new();
                push_text(&mut text, &v, n.ty);
                push_json_string(out, &text);
            }
        }
        NodeKind::List { lo, hi, elem } => {
            let size = lo + bounded_u64(hi - lo + 1, n.k_len, p, 0);
            out.push(b'[');
            for j in 0..size {
                if j > 0 {
                    out.push(b',');
                }
                node_json(out, elem, child_position(p, j));
            }
            out.push(b']');
        }
        NodeKind::Map { lo, hi, key, val } => {
            let size = lo + bounded_u64(hi - lo + 1, n.k_len, p, 0);
            let mut seen: Vec<Vec<u8>> = Vec::with_capacity(size as usize);
            out.push(b'{');
            for j in 0..size {
                let q = child_position(p, j);
                let mut text = Vec::new();
                push_text(&mut text, &leaf_value(key, q), key.ty);
                if seen.contains(&text) {
                    continue; // an entry whose key repeats an earlier one is left out
                }
                if !seen.is_empty() {
                    out.push(b',');
                }
                push_json_string(out, &text);
                out.push(b':');
                node_json(out, val, q);
                seen.push(text);
            }
            out.push(b'}');
        }
        NodeKind::Struct(fields) => {
            out.push(b'{');
            for (i, (name, f)) in fields.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                out.extend_from_slice(name);
                out.push(b':');
                node_json(out, f, p);
            }
            out.push(b'}');
        }
    }
}

/// What a value generator needs of its column or nested node: its type and streams.
trait Streams {
    fn ty(&self) -> ColType;
    fn k_len(&self) -> u64;
    fn k_val(&self) -> u64;
    fn k_dlen(&self) -> u64;
    fn k_dval(&self) -> u64;
    fn k_choice(&self) -> u64;
    fn k_fill(&self) -> u64;
}

macro_rules! streams {
    ($t:ty) => {
        impl Streams for $t {
            #[inline]
            fn ty(&self) -> ColType {
                self.ty
            }
            #[inline]
            fn k_len(&self) -> u64 {
                self.k_len
            }
            #[inline]
            fn k_val(&self) -> u64 {
                self.k_val
            }
            #[inline]
            fn k_dlen(&self) -> u64 {
                self.k_dlen
            }
            #[inline]
            fn k_dval(&self) -> u64 {
                self.k_dval
            }
            #[inline]
            fn k_choice(&self) -> u64 {
                self.k_choice
            }
            #[inline]
            fn k_fill(&self) -> u64 {
                self.k_fill
            }
        }
    };
}
streams!(Column);
streams!(Node);

fn base<S: Streams>(row: u64, col: &S, b: &Base) -> Value {
    let kv = col.k_val();
    match *b {
        Base::Int { lo, hi, distinct } => match distinct {
            Some(n) => {
                Value::Int(lo + spread(bounded(n, kv, row, 0), n, (hi - lo) as u128) as i128)
            }
            None => Value::Int(lo + bounded(width(lo, hi), kv, row, 0) as i128),
        },
        Base::Dec {
            lo,
            hi,
            scale,
            distinct,
        } => match distinct {
            Some(n) => Value::Dec(
                lo + spread(bounded(n, kv, row, 0), n, (hi - lo) as u128) as i128,
                scale,
            ),
            None => Value::Dec(lo + bounded(width(lo, hi), kv, row, 0) as i128, scale),
        },
        Base::Float { lo, hi } => {
            let t = (draw(kv, row, 0) >> 11) as f64 * (1.0 / 9_007_199_254_740_992.0);
            let v = (hi - lo) * t + lo;
            if col.ty() == ColType::F32 {
                Value::F32(v as f32)
            } else {
                Value::F64(v)
            }
        }
        Base::Date { lo, hi, distinct } => match distinct {
            Some(n) => {
                Value::Date(lo + spread(bounded(n, kv, row, 0), n, (hi - lo) as u128) as i64)
            }
            None => Value::Date(lo + bounded(width(lo as i128, hi as i128), kv, row, 0) as i64),
        },
        Base::Ts { lo, hi, distinct } => match distinct {
            Some(n) => Value::Ts(lo + spread(bounded(n, kv, row, 0), n, (hi - lo) as u128) as i64),
            None => Value::Ts(lo + bounded(width(lo as i128, hi as i128), kv, row, 0) as i64),
        },
        Base::Time { lo, hi } => {
            Value::Time(lo + bounded(width(lo as i128, hi as i128), kv, row, 0) as u32)
        }
        Base::Bool { p, q } => Value::Bool(chance(p, q, kv, row, 0)),
        Base::Uuid => Value::Uuid(((draw(kv, row, 0) as u128) << 64) | draw(kv, row, 1) as u128),
        Base::Str { lo, hi, distinct } => {
            let mut out = Vec::with_capacity(hi as usize);
            match distinct {
                Some(n) => {
                    let i = bounded(n, kv, row, 0) as u64;
                    string_at(col.k_dlen(), col.k_dval(), i, lo, hi, &mut out);
                }
                None => string_at(col.k_len(), kv, row, lo, hi, &mut out),
            }
            Value::Str(String::from_utf8(out).expect("alnum"))
        }
        Base::Binary { lo, hi } => {
            let n = (lo + bounded_u64(hi - lo + 1, col.k_len(), row, 0)) as usize;
            let mut out = Vec::with_capacity(n + 8);
            let mut j = 0;
            while out.len() < n {
                out.extend_from_slice(&draw(kv, row, j).to_le_bytes());
                j += 1;
            }
            out.truncate(n);
            Value::Bytes(out)
        }
        Base::Complex(text) => Value::Str(text.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::render::days_from_civil;

    #[test]
    fn epoch_1900() {
        assert_eq!(days_from_civil(1900, 1, 1), DAYS_1900);
        // 2024-01-07 is a Sunday
        assert_eq!(
            calendar_part(days_from_civil(2024, 1, 7), Part::DayOfWeek),
            0
        );
        assert_eq!(calendar_part(days_from_civil(1900, 1, 1), Part::WeekSeq), 1);
    }
}
