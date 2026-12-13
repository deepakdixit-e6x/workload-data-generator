//! plan.json, read into what generation needs (contract: workload_models.plan; semantics:
//! docs/design/generator-semantics.md). Every reference is checked here, so generation itself
//! cannot fail.

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};

use serde_json::Value as J;

use crate::fk::{FkChoice, TierOf};
use crate::keys::{IntKey, Size};
use crate::prng::stream_key;
use crate::render::{parse_date, parse_decimal, parse_time, parse_timestamp, ColType, Value};
use crate::types::DType;

pub const PLAN_FORMAT_NAME: &str = "workload-data-generator.plan";
pub const PLAN_FORMAT_MAJOR: u32 = 1;

/// Hasher for row numbers: one SplitMix64 finalizer (row numbers are not attacker-chosen).
#[derive(Default)]
pub struct RowHasher(u64);

impl Hasher for RowHasher {
    fn finish(&self) -> u64 {
        crate::prng::mix(self.0)
    }
    fn write(&mut self, bytes: &[u8]) {
        for b in bytes {
            self.0 = (self.0 << 8) ^ *b as u64;
        }
    }
    fn write_u64(&mut self, n: u64) {
        self.0 = n;
    }
}

pub type RowMap<V> = HashMap<u64, V, BuildHasherDefault<RowHasher>>;

#[derive(Debug, Clone, Copy)]
pub enum Part {
    Year,
    Month,
    Day,
    Quarter,
    DayOfWeek,
    MonthSeq,
    QuarterSeq,
    WeekSeq,
}

#[derive(Debug, Clone)]
pub enum Base {
    Int {
        lo: i128,
        hi: i128,
        distinct: Option<u128>,
    },
    Dec {
        lo: i128,
        hi: i128,
        scale: u32,
        distinct: Option<u128>,
    },
    Float {
        lo: f64,
        hi: f64,
    },
    Date {
        lo: i64,
        hi: i64,
        distinct: Option<u128>,
    },
    Ts {
        lo: i64,
        hi: i64,
        distinct: Option<u128>,
    },
    Time {
        lo: u32,
        hi: u32,
    },
    Bool {
        p: u128,
        q: u128,
    },
    Uuid,
    Str {
        lo: u64,
        hi: u64,
        distinct: Option<u128>,
    },
    Binary {
        lo: u64,
        hi: u64,
    },
    Complex(&'static str),
}

/// A node of a nested value (generator-semantics.md, 4.7): the column itself, a list element, a
/// map key or value, a struct field. Its streams are key(seed, table, column, path.., purpose).
#[derive(Debug, Clone)]
pub struct Node {
    pub ty: ColType,
    pub null: Option<(u128, u128)>,
    pub kind: NodeKind,
    pub k_null: u64,
    pub k_len: u64,
    pub k_val: u64,
    pub k_dlen: u64,
    pub k_dval: u64,
    pub k_choice: u64,
    pub k_fill: u64,
}

#[derive(Debug, Clone)]
pub enum NodeKind {
    Leaf(Base),
    /// a mixture inside a nested value (plan format 1.3): entries, else the background
    Mix {
        d: u128,
        cum: Vec<u128>,
        entries: Vec<Entry>,
        bg: Base,
    },
    List {
        lo: u64,
        hi: u64,
        elem: Box<Node>,
    },
    Map {
        lo: u64,
        hi: u64,
        key: Box<Node>,
        val: Box<Node>,
    },
    /// fields: their names as JSON strings (with quotes) and nodes
    Struct(Vec<(Vec<u8>, Node)>),
}

#[derive(Debug, Clone)]
pub enum PatTok {
    Lit(Vec<u8>),
    Percent,
    Under(u64),
}

#[derive(Debug, Clone)]
pub enum Entry {
    Value(Value),
    Pattern(Vec<PatTok>),
}

#[derive(Debug, Clone)]
pub enum Gen {
    KeyInt,
    KeyString(usize),
    KeyUuid,
    KeyFromParent {
        parent: usize,
        pcol: usize,
    },
    Composite {
        pos: usize,
        parent: Option<(usize, usize)>,
    },
    ForeignKey {
        parent: usize,
        pcol: usize,
        rel: String,
        choice: Box<FkChoice>,
    },
    CalSeq {
        start: i64,
    },
    CalPart {
        source: usize,
        part: Part,
    },
    Mixture {
        d: u128,
        cum: Vec<u128>,
        entries: Vec<Entry>,
        bg: Base,
        /// by_tier (4.6): the row's tier under a child's skewed foreign key, and per tier (d, cum)
        by_tier: Option<Box<TierMix>>,
    },
    Base(Base),
    Nested(Node),
}

#[derive(Debug, Clone)]
pub enum Cell {
    Value(Value),
    Null,
    Ref { table: usize, row: u64, col: usize },
}

#[derive(Debug, Clone, Default)]
pub struct Witness {
    pub cells: HashMap<usize, Cell>,
    pub fk_rows: HashMap<String, u64>,
}

#[derive(Debug, Clone)]
pub struct Column {
    pub name: String,
    pub ty: ColType,
    /// the full type (typed output formats need widths, precision, nested structure)
    pub dtype: DType,
    pub nullable: bool,
    pub null: Option<(u128, u128)>,
    pub gen: Gen,
    pub k_null: u64,
    pub k_choice: u64,
    pub k_len: u64,
    pub k_val: u64,
    pub k_fill: u64,
    pub k_dlen: u64,
    pub k_dval: u64,
}

#[derive(Debug, Clone)]
pub struct Table {
    pub name: String,
    pub rows: u64,
    pub rows_per_chunk: u64,
    pub chunk_count: u64,
    pub columns: Vec<Column>,
    pub witness: RowMap<Witness>,
    pub int_key: Option<IntKey>,
    pub comp_n_lead: u64,
    pub comp_sizes: Vec<Size>,
}

impl Table {
    pub fn chunk_range(&self, k: u64) -> (u64, u64) {
        let start = k * self.rows_per_chunk;
        (start, (start + self.rows_per_chunk).min(self.rows))
    }
}

#[derive(Debug, Clone)]
pub struct Plan {
    pub seed: String,
    pub tables: Vec<Table>,
    pub by_name: HashMap<String, usize>,
}

type R<T> = Result<T, String>;

fn get<'a>(o: &'a J, k: &str) -> R<&'a J> {
    o.get(k).ok_or_else(|| format!("missing field {k}"))
}

fn s<'a>(o: &'a J, k: &str) -> R<&'a str> {
    get(o, k)?
        .as_str()
        .ok_or_else(|| format!("{k} must be a string"))
}

/// An Int of the contract: a JSON integer, or a decimal string beyond 2^53.
fn int(v: &J) -> R<i128> {
    if let Some(i) = v.as_i64() {
        return Ok(i as i128);
    }
    if let Some(u) = v.as_u64() {
        return Ok(u as i128);
    }
    if let Some(t) = v.as_str() {
        return t
            .parse::<i128>()
            .map_err(|_| format!("not an integer: {t}"));
    }
    Err(format!("not an integer: {v}"))
}

fn uint(o: &J, k: &str) -> R<u64> {
    let v = int(get(o, k)?)?;
    u64::try_from(v).map_err(|_| format!("{k} out of range: {v}"))
}

/// An Exact of the contract ("p/q" or "n"): numerator and denominator.
fn exact(v: &J) -> R<(i128, u128)> {
    let t = v
        .as_str()
        .ok_or_else(|| format!("exact number must be a string: {v}"))?;
    let (n, d) = t.split_once('/').unwrap_or((t, "1"));
    let n: i128 = n.parse().map_err(|_| format!("bad exact number {t}"))?;
    let d: u128 = d.parse().map_err(|_| format!("bad exact number {t}"))?;
    if d == 0 {
        return Err(format!("bad exact number {t}"));
    }
    Ok((n, d))
}

fn prob(v: &J) -> R<(u128, u128)> {
    let (n, d) = exact(v)?;
    if n < 0 || n as u128 > d {
        return Err(format!("probability out of [0, 1]: {v}"));
    }
    Ok((n as u128, d))
}

type FkTier = crate::fk::Tier;

/// A foreign key's `distribution`: "uniform" (no tiers) or {"kind": "tiers", "tiers": [...]}.
fn fk_tiers(d: &J) -> R<Vec<FkTier>> {
    if d.as_str() == Some("uniform") {
        return Ok(Vec::new());
    }
    if s(d, "kind")? != "tiers" {
        return Err(format!("unknown foreign key distribution {d}"));
    }
    let ts = get(d, "tiers")?.as_array().ok_or("tiers")?;
    if ts.is_empty() {
        return Err("tiers must not be empty".into());
    }
    ts.iter()
        .map(|t| Ok((prob(get(t, "parents")?)?, prob(get(t, "share")?)?)))
        .collect()
}

fn gcd(a: u128, b: u128) -> u128 {
    if b == 0 {
        a
    } else {
        gcd(b, a % b)
    }
}

fn opt_distinct(g: &J) -> R<Option<u128>> {
    match g.get("distinct") {
        None | Some(J::Null) => Ok(None),
        Some(v) => {
            let n = int(v)?;
            if n < 1 {
                return Err("distinct must be at least 1".into());
            }
            Ok(Some(n as u128))
        }
    }
}

fn pow10(s: u32) -> R<i128> {
    10i128
        .checked_pow(s)
        .ok_or_else(|| format!("decimal scale {s} too large"))
}

fn units(v: &J, scale: u32) -> R<i128> {
    let (n, d) = exact(v)?;
    let num = n
        .checked_mul(pow10(scale)?)
        .ok_or("decimal bound too large")?;
    if d > i128::MAX as u128 || num % d as i128 != 0 {
        return Err(format!(
            "decimal bound {v} is not a multiple of 10^-{scale}"
        ));
    }
    Ok(num / d as i128)
}

fn span_ok(lo: i128, hi: i128) -> R<()> {
    if lo > hi {
        return Err(format!("min {lo} exceeds max {hi}"));
    }
    hi.checked_sub(lo).ok_or("range too large")?; // so the count hi - lo + 1 fits u128
    Ok(())
}

fn base(g: &J, ty: ColType) -> R<Base> {
    let kind = s(g, "kind")?;
    Ok(match kind {
        "uniform_int" => {
            let (lo, hi) = (int(get(g, "min")?)?, int(get(g, "max")?)?);
            span_ok(lo, hi)?;
            Base::Int {
                lo,
                hi,
                distinct: opt_distinct(g)?,
            }
        }
        "uniform_decimal" => {
            let scale = uint(g, "scale")? as u32;
            let (lo, hi) = (units(get(g, "min")?, scale)?, units(get(g, "max")?, scale)?);
            span_ok(lo, hi)?;
            Base::Dec {
                lo,
                hi,
                scale,
                distinct: opt_distinct(g)?,
            }
        }
        "uniform_float" => {
            let (lo, hi) = (int(get(g, "min")?)?, int(get(g, "max")?)?);
            Base::Float {
                lo: lo as f64,
                hi: hi as f64,
            }
        }
        "uniform_date" => {
            let lo = parse_date(s(g, "min")?).ok_or("bad date")?;
            let hi = parse_date(s(g, "max")?).ok_or("bad date")?;
            span_ok(lo as i128, hi as i128)?;
            Base::Date {
                lo,
                hi,
                distinct: opt_distinct(g)?,
            }
        }
        "uniform_timestamp" => {
            let lo = parse_timestamp(s(g, "min")?).ok_or("bad timestamp")?;
            let hi = parse_timestamp(s(g, "max")?).ok_or("bad timestamp")?;
            span_ok(lo as i128, hi as i128)?;
            Base::Ts {
                lo,
                hi,
                distinct: opt_distinct(g)?,
            }
        }
        "uniform_time" => {
            let lo = parse_time(s(g, "min")?).ok_or("bad time")?;
            let hi = parse_time(s(g, "max")?).ok_or("bad time")?;
            span_ok(lo as i128, hi as i128)?;
            Base::Time { lo, hi }
        }
        "bool" => {
            let (p, q) = prob(get(g, "p_true")?)?;
            Base::Bool { p, q }
        }
        "uuid" => Base::Uuid,
        "string" | "binary" => {
            let l = get(g, "length")?;
            let (lo, hi) = (uint(l, "min")?, uint(l, "max")?);
            if lo > hi {
                return Err("length min exceeds max".into());
            }
            if kind == "binary" {
                Base::Binary { lo, hi }
            } else {
                Base::Str {
                    lo,
                    hi,
                    distinct: opt_distinct(g)?,
                }
            }
        }
        "default_complex" => Base::Complex(if s(g, "type")? == "list" { "[]" } else { "{}" }),
        other => return Err(format!("generator {other} cannot be a background ({ty:?})")),
    })
}

/// A JSON string (generator-semantics.md, 6.1): '"' and '\\' escaped with a backslash, U+0000 ..
/// U+001F as \\u00xx, every other byte as it is.
pub fn push_json_string(out: &mut Vec<u8>, text: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push(b'"');
    for &c in text {
        match c {
            b'"' | b'\\' => out.extend_from_slice(&[b'\\', c]),
            0..=0x1f => out.extend_from_slice(&[
                b'\\',
                b'u',
                b'0',
                b'0',
                HEX[(c >> 4) as usize],
                HEX[(c & 15) as usize],
            ]),
            _ => out.push(c),
        }
    }
    out.push(b'"');
}

fn length(g: &J) -> R<(u64, u64)> {
    let l = get(g, "length")?;
    let (lo, hi) = (uint(l, "min")?, uint(l, "max")?);
    if lo > hi {
        return Err("length min exceeds max".into());
    }
    Ok((lo, hi))
}

/// A nested node: `j` is the node ({type, null_fraction, generator}); `path` its stream path.
fn node(j: &J, seed: &str, table: &str, column: &str, path: &mut Vec<String>) -> R<Node> {
    let ty = ColType::parse(s(j, "type")?);
    let null = match j.get("null_fraction") {
        None => None,
        Some(v) => Some(prob(v)?).filter(|(p, _)| *p > 0),
    };
    let g = get(j, "generator")?;
    let mut child = |seg: &[&str], cj: &J| -> R<Node> {
        let n = path.len();
        path.extend(seg.iter().map(|x| x.to_string()));
        let out = node(cj, seed, table, column, path);
        path.truncate(n);
        out
    };
    let kind = match s(g, "kind")? {
        "list" => {
            let (lo, hi) = length(g)?;
            NodeKind::List {
                lo,
                hi,
                elem: Box::new(child(&["element"], get(g, "element")?)?),
            }
        }
        "map" => {
            let (lo, hi) = length(g)?;
            let key = child(&["map_key"], get(g, "key")?)?;
            if key.null.is_some() || !matches!(key.kind, NodeKind::Leaf(_) | NodeKind::Mix { .. }) {
                return Err("map keys must be non-null and not nested".into());
            }
            NodeKind::Map {
                lo,
                hi,
                key: Box::new(key),
                val: Box::new(child(&["map_value"], get(g, "value")?)?),
            }
        }
        "struct" => {
            let mut fields = Vec::new();
            for f in get(g, "fields")?
                .as_array()
                .ok_or("fields must be a list")?
            {
                let name = s(f, "name")?;
                let mut quoted = Vec::new();
                push_json_string(&mut quoted, name.as_bytes());
                fields.push((quoted, child(&["field", name], f)?));
            }
            if fields.is_empty() {
                return Err("a struct needs at least one field".into());
            }
            NodeKind::Struct(fields)
        }
        "default_complex" => return Err("default_complex cannot be inside a nested value".into()),
        "mixture" => {
            let (d, cum, entries, bg) = mixture(g, ty)?;
            NodeKind::Mix {
                d,
                cum,
                entries,
                bg,
            }
        }
        _ => NodeKind::Leaf(base(g, ty)?),
    };
    let mut parts: Vec<&str> = vec![seed, table, column];
    parts.extend(path.iter().map(|p| p.as_str()));
    let k = |purpose: &str| {
        let mut ps = parts.clone();
        ps.push(purpose);
        stream_key(&ps)
    };
    Ok(Node {
        ty,
        null,
        kind,
        k_null: k("null"),
        k_len: k("length"),
        k_val: k("value"),
        k_dlen: k("distinct_length"),
        k_dval: k("distinct_value"),
        k_choice: k("choice"),
        k_fill: k("fill"),
    })
}

/// A by_tier mixture's tier lookup and per-tier cumulative weights.
pub type TierMix = (TierOf, Vec<(u128, Vec<u128>)>);

/// A mixture's parts (4.6): weights over the least common denominator `d`, their running sums,
/// the entries, and the background.
type MixParts = (u128, Vec<u128>, Vec<Entry>, Base);

fn mixture(g: &J, ty: ColType) -> R<MixParts> {
    let es = get(g, "entries")?.as_array().ok_or("entries")?;
    let mut ws = Vec::new();
    let mut entries = Vec::new();
    for e in es {
        ws.push(prob(get(e, "weight")?)?);
        entries.push(match e.get("value") {
            Some(v) => Entry::Value(parse_value(v, ty)?),
            None => Entry::Pattern(pattern(s(e, "pattern")?)),
        });
    }
    let (d, cum) = cumulative(&ws)?;
    Ok((d, cum, entries, base(get(g, "background")?, ty)?))
}

/// Weights as running sums over their least common denominator (4.6).
fn cumulative(ws: &[(u128, u128)]) -> R<(u128, Vec<u128>)> {
    let mut d: u128 = 1;
    for (_, q) in ws {
        d = (d / gcd(d, *q))
            .checked_mul(*q)
            .ok_or("mixture weights too fine")?;
    }
    let mut cum = Vec::new();
    let mut acc: u128 = 0;
    for (p, q) in ws {
        acc += p * (d / q);
        cum.push(acc);
    }
    if acc > d {
        return Err("mixture weights sum above 1".into());
    }
    Ok((d, cum))
}

/// A mixture's by_tier (4.6): the tiers of the child's skewed foreign key `relationship` that
/// references this table (`name`, `rows` rows), and the cumulative weights of each tier.
fn by_tier(bt: &J, tj: &[J], seed: &str, name: &str, rows: u64, entries: usize) -> R<TierMix> {
    let child = s(bt, "table")?;
    let rel = s(bt, "relationship")?;
    let fk = tj
        .iter()
        .filter(|t| t.get("name").and_then(|n| n.as_str()) == Some(child))
        .flat_map(|t| {
            t.get("columns")
                .and_then(|c| c.as_array())
                .into_iter()
                .flatten()
        })
        .map(|c| &c["generator"])
        .find(|g| {
            g.get("kind").and_then(|k| k.as_str()) == Some("foreign_key")
                && g.get("relationship").and_then(|r| r.as_str()) == Some(rel)
        })
        .ok_or_else(|| format!("by_tier names no foreign key {child}.{rel}"))?;
    if s(fk, "parent")? != name {
        return Err(format!("by_tier: {child}.{rel} does not reference {name}"));
    }
    let tiers = fk_tiers(get(fk, "distribution")?)?;
    if tiers.is_empty() {
        return Err("by_tier needs a foreign key with tiers".into());
    }
    let ws = get(bt, "weights")?.as_array().ok_or("by_tier weights")?;
    if ws.len() != tiers.len() {
        return Err("by_tier needs one weight row per tier".into());
    }
    let mut mixes = Vec::with_capacity(ws.len());
    for row in ws {
        let row = row.as_array().ok_or("by_tier weights")?;
        if row.len() != entries {
            return Err("by_tier needs one weight per entry".into());
        }
        let row: Vec<(u128, u128)> = row.iter().map(prob).collect::<R<_>>()?;
        mixes.push(cumulative(&row)?);
    }
    let parents: Vec<(u128, u128)> = tiers.iter().map(|(f, _)| *f).collect();
    let khot = stream_key(&[seed, child, rel, "hot"]);
    Ok((TierOf::new(khot, rows, &parents)?, mixes))
}

/// A value as plan.json writes it (witness cells, mixture entries), typed by the column.
pub fn parse_value(v: &J, ty: ColType) -> R<Value> {
    if ty == ColType::Int {
        return Ok(Value::Int(int(v)?));
    }
    let owned;
    let t: &str = match v.as_str() {
        Some(t) => t,
        None => {
            owned = v.to_string();
            &owned
        }
    };
    let bad = || format!("value {t:?} does not fit {ty:?}");
    Ok(match ty {
        ColType::Int => unreachable!(),
        ColType::Decimal(_) => {
            let (u, sc) = parse_decimal(t).ok_or_else(bad)?;
            Value::Dec(u, sc)
        }
        ColType::F64 => Value::F64(t.parse::<f64>().map_err(|_| bad())?),
        // as the reference: read as binary64, then round to binary32
        ColType::F32 => Value::F32(t.parse::<f64>().map_err(|_| bad())? as f32),
        ColType::Bool => Value::Bool(t == "true"),
        ColType::Date => Value::Date(parse_date(t).ok_or_else(bad)?),
        ColType::Timestamp => Value::Ts(parse_timestamp(t).ok_or_else(bad)?),
        ColType::Time => Value::Time(parse_time(t).ok_or_else(bad)?),
        ColType::Uuid => {
            Value::Uuid(u128::from_str_radix(&t.replace('-', ""), 16).map_err(|_| bad())?)
        }
        ColType::Binary => {
            if !t.len().is_multiple_of(2) {
                return Err(bad());
            }
            let b: R<Vec<u8>> = (0..t.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&t[i..i + 2], 16).map_err(|_| bad()))
                .collect();
            Value::Bytes(b?)
        }
        ColType::Str | ColType::Complex => Value::Str(t.to_string()),
    })
}

fn pattern(p: &str) -> Vec<PatTok> {
    let mut out = Vec::new();
    let mut lit = Vec::new();
    let mut seen_pct = false;
    let mut unders = 0u64;
    for ch in p.chars() {
        match ch {
            '%' | '_' => {
                if !lit.is_empty() {
                    out.push(PatTok::Lit(std::mem::take(&mut lit)));
                }
                if ch == '%' {
                    if !seen_pct {
                        out.push(PatTok::Percent);
                        seen_pct = true;
                    }
                } else {
                    out.push(PatTok::Under(unders));
                    unders += 1;
                }
            }
            c => {
                let mut b = [0u8; 4];
                lit.extend_from_slice(c.encode_utf8(&mut b).as_bytes());
            }
        }
    }
    if !lit.is_empty() {
        out.push(PatTok::Lit(lit));
    }
    out
}

fn calendar_part(p: &str) -> R<Part> {
    Ok(match p {
        "year" => Part::Year,
        "month" => Part::Month,
        "day" => Part::Day,
        "quarter" => Part::Quarter,
        "day_of_week" => Part::DayOfWeek,
        "month_seq" => Part::MonthSeq,
        "quarter_seq" => Part::QuarterSeq,
        "week_seq" => Part::WeekSeq,
        other => return Err(format!("unknown calendar part {other}")),
    })
}

pub fn check_format(f: &str) -> R<()> {
    let rest = f
        .strip_prefix(PLAN_FORMAT_NAME)
        .and_then(|r| r.strip_prefix('/'))
        .ok_or_else(|| format!("not a plan format: {f}"))?;
    let major: u32 = rest
        .split('.')
        .next()
        .and_then(|m| m.parse().ok())
        .ok_or_else(|| format!("bad format {f}"))?;
    if major != PLAN_FORMAT_MAJOR {
        return Err(format!(
            "plan format {f} has major version {major}; this engine reads {PLAN_FORMAT_MAJOR}.x"
        ));
    }
    Ok(())
}

impl Plan {
    pub fn from_json(text: &str) -> R<Plan> {
        let j: J =
            serde_json::from_str(text).map_err(|e| format!("plan.json does not parse: {e}"))?;
        check_format(s(&j, "plan_format")?)?;
        let seed = s(&j, "seed")?.to_string();
        let tj = get(&j, "tables")?
            .as_array()
            .ok_or("tables must be a list")?;
        let by_name: HashMap<String, usize> = tj
            .iter()
            .enumerate()
            .map(|(i, t)| Ok((s(t, "name")?.to_string(), i)))
            .collect::<R<_>>()?;
        let col_index: Vec<HashMap<String, usize>> = tj
            .iter()
            .map(|t| {
                let cols = get(t, "columns")?
                    .as_array()
                    .ok_or("columns must be a list")?;
                cols.iter()
                    .enumerate()
                    .map(|(i, c)| Ok((s(c, "name")?.to_string(), i)))
                    .collect::<R<_>>()
            })
            .collect::<R<_>>()?;
        let rows: Vec<u64> = tj.iter().map(|t| uint(t, "rows")).collect::<R<_>>()?;
        let table_of = |n: &str| {
            by_name
                .get(n)
                .copied()
                .ok_or_else(|| format!("unknown table {n}"))
        };
        let col_of = |t: usize, c: &str| {
            col_index[t]
                .get(c)
                .copied()
                .ok_or_else(|| format!("unknown column {c}"))
        };

        let mut tables = Vec::with_capacity(tj.len());
        for (ti, t) in tj.iter().enumerate() {
            let name = s(t, "name")?.to_string();
            let ch = get(t, "chunks")?;
            let rows_per_chunk = uint(ch, "rows_per_chunk")?.max(1);
            let chunk_count = uint(ch, "count")?;
            if rows[ti] == 0 || chunk_count != rows[ti].div_ceil(rows_per_chunk) {
                return Err(format!("{name}: chunks do not cover its {} rows", rows[ti]));
            }
            let mut columns = Vec::new();
            let mut int_key = None;
            let mut fk_dists: HashMap<String, Vec<FkTier>> = HashMap::new();
            for c in get(t, "columns")?.as_array().ok_or("columns")? {
                let cname = s(c, "name")?.to_string();
                let ty = ColType::parse(s(c, "type")?);
                let dtype =
                    DType::parse(s(c, "type")?).map_err(|e| format!("{name}.{cname}: {e}"))?;
                let nullable = c.get("nullable").and_then(|v| v.as_bool()).unwrap_or(true);
                let (np, nq) = prob(get(c, "null_fraction")?)?;
                let null = if np > 0 { Some((np, nq)) } else { None };
                let g = get(c, "generator")?;
                let at = |m: String| format!("{name}.{cname}: {m}");
                let parent_ref = |g: &J| -> R<(usize, usize)> {
                    let p = table_of(s(g, "parent")?)?;
                    Ok((p, col_of(p, s(g, "parent_column")?)?))
                };
                let gen = match s(g, "kind")? {
                    "key_int" => {
                        let lits: Vec<i128> = get(g, "literals")?
                            .as_array()
                            .ok_or("literals")?
                            .iter()
                            .map(int)
                            .collect::<R<_>>()
                            .map_err(at)?;
                        int_key = Some(IntKey::new(rows[ti], &lits));
                        Gen::KeyInt
                    }
                    "key_string" => {
                        let w = uint(g, "width")? as usize;
                        if w < 20 && 10u64.pow(w as u32) < rows[ti] {
                            return Err(at(format!("width {w} cannot hold {} rows", rows[ti])));
                        }
                        Gen::KeyString(w)
                    }
                    "key_uuid" => Gen::KeyUuid,
                    "key_from_parent" => {
                        let (parent, pcol) = parent_ref(g).map_err(at)?;
                        if rows[ti] > rows[parent] {
                            return Err(at("more rows than its parent".into()));
                        }
                        Gen::KeyFromParent { parent, pcol }
                    }
                    "key_unsupported" => {
                        return Err(at(
                            "no key construction for this type (key_unsupported)".into()
                        ))
                    }
                    "composite_key_component" => {
                        let parent = if g.get("parent").is_some_and(|p| !p.is_null()) {
                            Some(parent_ref(g).map_err(at)?)
                        } else {
                            None
                        };
                        Gen::Composite {
                            pos: uint(g, "position")? as usize,
                            parent,
                        }
                    }
                    "foreign_key" => {
                        let (parent, pcol) = parent_ref(g).map_err(at)?;
                        let rel = s(g, "relationship")?.to_string();
                        let kparent = stream_key(&[&seed, &name, &rel, "parent"]);
                        let khot = stream_key(&[&seed, &name, &rel, "hot"]);
                        let tiers = fk_tiers(get(g, "distribution")?).map_err(at)?;
                        let choice =
                            FkChoice::new(kparent, khot, rows[parent], &tiers).map_err(at)?;
                        if let Some(prev) = fk_dists.get(&rel) {
                            if *prev != tiers {
                                return Err(at(format!(
                                    "columns of relationship {rel} have different distributions"
                                )));
                            }
                        }
                        fk_dists.insert(rel.clone(), tiers);
                        Gen::ForeignKey {
                            parent,
                            pcol,
                            rel,
                            choice: Box::new(choice),
                        }
                    }
                    "calendar_sequence" => Gen::CalSeq {
                        start: parse_date(s(g, "start")?).ok_or("bad date")?,
                    },
                    "calendar_part" => Gen::CalPart {
                        source: col_of(ti, s(g, "source")?)?,
                        part: calendar_part(s(g, "part")?)?,
                    },
                    "mixture" => {
                        let (d, cum, entries, bg) = mixture(g, ty).map_err(at)?;
                        let by_tier = match g.get("by_tier").filter(|v| !v.is_null()) {
                            None => None,
                            Some(bt) => Some(Box::new(
                                by_tier(bt, tj, &seed, &name, rows[ti], entries.len())
                                    .map_err(at)?,
                            )),
                        };
                        Gen::Mixture {
                            d,
                            cum,
                            entries,
                            bg,
                            by_tier,
                        }
                    }
                    "list" | "map" | "struct" => {
                        // the column is the root node: no null decision of its own (section 3)
                        let root = serde_json::json!({"type": s(c, "type")?, "generator": g});
                        Gen::Nested(node(&root, &seed, &name, &cname, &mut Vec::new()).map_err(at)?)
                    }
                    _ => Gen::Base(base(g, ty).map_err(at)?),
                };
                let k = |purpose: &str| stream_key(&[&seed, &name, &cname, purpose]);
                columns.push(Column {
                    ty,
                    dtype,
                    nullable,
                    null,
                    gen,
                    k_null: k("null"),
                    k_choice: k("choice"),
                    k_len: k("length"),
                    k_val: k("value"),
                    k_fill: k("fill"),
                    k_dlen: k("distinct_length"),
                    k_dval: k("distinct_value"),
                    name: cname,
                });
            }
            // composite key layout
            let (mut comp_n_lead, mut comp_sizes) = (rows[ti], Vec::new());
            if let Some(pk) = t.get("primary_key").filter(|p| !p.is_null()) {
                let pkc: Vec<usize> = get(pk, "columns")?
                    .as_array()
                    .ok_or("primary_key.columns")?
                    .iter()
                    .map(|c| col_of(ti, c.as_str().unwrap_or("")))
                    .collect::<R<_>>()?;
                if pkc.len() > 1 {
                    let cj = get(t, "columns")?.as_array().ok_or("columns")?;
                    let lead_g = get(&cj[pkc[0]], "generator")?;
                    let lead_rel = lead_g.get("relationship").and_then(|r| r.as_str());
                    if let Gen::Composite {
                        parent: Some((p, _)),
                        ..
                    } = columns[pkc[0]].gen
                    {
                        comp_n_lead = rows[p];
                    }
                    for &c in &pkc[1..] {
                        let g = get(&cj[c], "generator")?;
                        let rel = g.get("relationship").and_then(|r| r.as_str());
                        comp_sizes.push(if lead_rel.is_some() && rel == lead_rel {
                            Some(0)
                        } else if let Gen::Composite {
                            parent: Some((p, _)),
                            ..
                        } = columns[c].gen
                        {
                            Some(rows[p])
                        } else {
                            None
                        });
                    }
                }
            }
            tables.push(Table {
                name,
                rows: rows[ti],
                rows_per_chunk,
                chunk_count,
                columns,
                witness: RowMap::default(),
                int_key,
                comp_n_lead,
                comp_sizes,
            });
        }

        // witnesses
        let wj = get(&j, "witnesses")?
            .as_object()
            .ok_or("witnesses must be an object")?;
        for (tname, ws) in wj {
            let ti = table_of(tname)?;
            for w in ws.as_array().ok_or("witness rows must be a list")? {
                let row = uint(w, "row")?;
                if row >= rows[ti] {
                    return Err(format!("witness row {row} of {tname} is beyond its rows"));
                }
                let mut wit = Witness::default();
                for (cname, cell) in get(w, "cells")?.as_object().ok_or("cells")? {
                    let ci = col_of(ti, cname)?;
                    let c = if cell.get("null").is_some() {
                        Cell::Null
                    } else if let Some(r) = cell.get("ref") {
                        let rt = table_of(s(r, "table")?)?;
                        let rr = uint(r, "row")?;
                        if rr >= rows[rt] {
                            return Err(format!(
                                "witness ref to row {rr} of {} is beyond its rows",
                                tables[rt].name
                            ));
                        }
                        Cell::Ref {
                            table: rt,
                            row: rr,
                            col: col_of(rt, s(r, "column")?)?,
                        }
                    } else {
                        Cell::Value(parse_value(get(cell, "value")?, tables[ti].columns[ci].ty)?)
                    };
                    wit.cells.insert(ci, c);
                }
                for (rel, prow) in get(w, "fk_rows")?.as_object().ok_or("fk_rows")? {
                    let prow = u64::try_from(int(prow)?).map_err(|_| "fk row out of range")?;
                    let parent = tables[ti].columns.iter().find_map(|c| match &c.gen {
                        Gen::ForeignKey { parent, rel: r, .. } if r == rel => Some(*parent),
                        _ => None,
                    });
                    if let Some(p) = parent {
                        if prow >= rows[p] {
                            return Err(format!(
                                "fk row {prow} of {rel} is beyond its parent's rows"
                            ));
                        }
                    }
                    wit.fk_rows.insert(rel.clone(), prow);
                }
                tables[ti].witness.insert(row, wit);
            }
        }
        Ok(Plan {
            seed,
            tables,
            by_name,
        })
    }

    pub fn table(&self, name: &str) -> Option<usize> {
        self.by_name.get(name).copied()
    }
}
