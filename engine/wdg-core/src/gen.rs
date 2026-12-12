//! The value of a cell (generator-semantics.md, sections 3 and 4).

use crate::keys::{composite_components, lead_row};
use crate::plan::{Base, Cell, Column, Entry, Gen, Part, PatTok, Plan, Witness};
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
                kparent,
            } => {
                let prow = match w.and_then(|w| w.fk_rows.get(rel)) {
                    Some(r) => *r,
                    None => bounded_u64(self.tables[*parent].rows, *kparent, row, 0),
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
            } => {
                let u = bounded(*d, col.k_choice, row, 0);
                for (j, cut) in cum.iter().enumerate() {
                    if u < *cut {
                        return match &entries[j] {
                            Entry::Value(v) => v.clone(),
                            Entry::Pattern(toks) => self.pattern(toks, row, col, bg),
                        };
                    }
                }
                base(row, col, bg)
            }
            Gen::Base(b) => base(row, col, b),
        }
    }

    fn pattern(&self, toks: &[PatTok], row: u64, col: &Column, bg: &Base) -> Value {
        let mut out = Vec::new();
        for tok in toks {
            match tok {
                PatTok::Lit(b) => out.extend_from_slice(b),
                PatTok::Percent => {
                    let v = base(row, col, bg);
                    push_text(&mut out, &v, col.ty);
                }
                PatTok::Under(j) => out.push(ALNUM[bounded_u64(62, col.k_fill, row, *j) as usize]),
            }
        }
        Value::Str(String::from_utf8(out).expect("pattern text is UTF-8"))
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

fn base(row: u64, col: &Column, b: &Base) -> Value {
    let kv = col.k_val;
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
            if col.ty == ColType::F32 {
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
                    string_at(col.k_dlen, col.k_dval, i, lo, hi, &mut out);
                }
                None => string_at(col.k_len, kv, row, lo, hi, &mut out),
            }
            Value::Str(String::from_utf8(out).expect("alnum"))
        }
        Base::Binary { lo, hi } => {
            let n = (lo + bounded_u64(hi - lo + 1, col.k_len, row, 0)) as usize;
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
