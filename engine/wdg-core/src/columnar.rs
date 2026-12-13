//! Typed (Arrow) columns of generated rows, for typed output formats (Parquet, ...). Values are
//! the same as in canonical CSV (generator-semantics.md, section 3); each is stored as its type's
//! native value instead of its text (docs/design/output-formats.md).

use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Decimal256Builder,
    FixedSizeBinaryBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
    Int64Builder, Int8Builder, StringBuilder, Time64MicrosecondBuilder,
    TimestampMicrosecondBuilder, UInt16Builder, UInt32Builder, UInt64Builder, UInt8Builder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::i256;
use arrow_schema::extension::Uuid as UuidExt;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};

use crate::nested_out::{nested_arrow_type, parse_json, NestedBuilder};
use crate::plan::{Column, Plan};
use crate::render::{parse_decimal, push_text, rescale, Value};
use crate::types::DType;

/// Time zone of timestamptz values: they are UTC instants.
pub const UTC: &str = "UTC";

const MICROS: i64 = 1_000_000;

/// Arrow type of a canonical type.
pub fn arrow_type(t: &DType) -> DataType {
    match t {
        DType::Int { bits, signed } => match (bits, signed) {
            (8, true) => DataType::Int8,
            (16, true) => DataType::Int16,
            (32, true) => DataType::Int32,
            (64, true) => DataType::Int64,
            (8, false) => DataType::UInt8,
            (16, false) => DataType::UInt16,
            (32, false) => DataType::UInt32,
            _ => DataType::UInt64,
        },
        DType::Float32 => DataType::Float32,
        DType::Float64 => DataType::Float64,
        DType::Bool => DataType::Boolean,
        DType::Decimal { precision, scale } if *precision <= 38 => {
            DataType::Decimal128(*precision, *scale)
        }
        DType::Decimal { precision, scale } => DataType::Decimal256(*precision, *scale),
        DType::Date => DataType::Date32,
        DType::Time => DataType::Time64(TimeUnit::Microsecond),
        DType::Timestamp { tz: false } => DataType::Timestamp(TimeUnit::Microsecond, None),
        DType::Timestamp { tz: true } => {
            DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into()))
        }
        DType::Uuid => DataType::FixedSizeBinary(16),
        DType::Binary => DataType::Binary,
        DType::Str => DataType::Utf8,
        DType::List { .. } | DType::Map { .. } | DType::Struct(_) => nested_arrow_type(t),
    }
}

/// Arrow field of a column (uuid: 16 bytes tagged as the canonical UUID extension type).
pub fn field(name: &str, t: &DType, nullable: bool) -> Field {
    let f = Field::new(name, arrow_type(t), nullable);
    if *t == DType::Uuid {
        f.with_extension_type(UuidExt)
    } else {
        f
    }
}

/// A column's type in Parquet files for a table format.
pub fn flavor_type(flavor: crate::write::Flavor, t: &DType) -> DType {
    use crate::write::Flavor;
    if flavor == Flavor::Plain {
        return t.clone();
    }
    if flavor == Flavor::Delta {
        match t {
            DType::Int { bits, signed } if !signed => {
                return if *bits == 64 {
                    DType::Decimal {
                        precision: 20,
                        scale: 0,
                    }
                } else {
                    DType::Int {
                        bits: bits * 2,
                        signed: true,
                    }
                };
            }
            DType::Int { .. } => return t.clone(),
            DType::Time | DType::Uuid => return DType::Str,
            _ => {}
        }
    }
    match t {
        DType::Int { bits, signed } => match (bits, signed) {
            (64, false) => DType::Decimal {
                precision: 20,
                scale: 0,
            },
            (64, true) | (32, false) => DType::Int {
                bits: 64,
                signed: true,
            },
            _ => DType::Int {
                bits: 32,
                signed: true,
            },
        },
        DType::List { element, size } => DType::List {
            element: Box::new(flavor_type(flavor, element)),
            size: *size,
        },
        DType::Map { key, value } => DType::Map {
            key: Box::new(flavor_type(flavor, key)),
            value: Box::new(flavor_type(flavor, value)),
        },
        DType::Struct(fs) => DType::Struct(
            fs.iter()
                .map(|(n, ft)| (n.clone(), flavor_type(flavor, ft)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// The schema with Iceberg field ids ("PARQUET:field_id"): column i of the table gets i + 1; nested
/// fields get ids from n + 1 on (n columns), column by column, depth first: a list's element; a
/// map's key, then value; all fields of a struct before their children (as workload_engine.tables
/// assigns them in the table metadata). `cols` are the table columns the schema holds.
pub fn with_field_ids(all: &[Column], cols: &[usize], schema: &SchemaRef) -> SchemaRef {
    let mut next = all.len() as i32 + 1;
    let mut fields: Vec<Option<Field>> = vec![None; all.len()];
    for (i, c) in all.iter().enumerate() {
        let id = i as i32 + 1;
        match cols.iter().position(|&k| k == i) {
            Some(pos) => fields[i] = Some(ids(schema.field(pos), &c.dtype, id, &mut next)),
            None => {
                let f = field(&c.name, &c.dtype, true);
                ids(&f, &c.dtype, id, &mut next); // advances `next` as the column would
            }
        }
    }
    Arc::new(Schema::new(
        cols.iter()
            .map(|&k| fields[k].clone().expect("column in schema"))
            .collect::<Vec<_>>(),
    ))
}

/// Delta add-action statistics of a written Parquet file (types: the file's column types):
/// numRecords; nullCount of every flat column; minValues / maxValues of integer, date and string
/// columns (strings only when the Parquet statistics hold them exactly).
pub fn delta_stats(
    meta: &parquet::file::metadata::ParquetMetaData,
    cs: &[&Column],
    types: &[DType],
) -> String {
    use parquet::file::statistics::Statistics as S;
    #[derive(PartialEq, PartialOrd, Clone)]
    enum V {
        I(i64),
        D(i64),
        S(String),
    }
    let json = |v: &V| match v {
        V::I(x) => serde_json::Value::from(*x),
        V::D(d) => {
            let (y, m, dd) = crate::render::civil_from_days(*d);
            serde_json::Value::from(format!("{y:04}-{m:02}-{dd:02}"))
        }
        V::S(s) => serde_json::Value::from(s.clone()),
    };
    let rows: i64 = meta.row_groups().iter().map(|g| g.num_rows()).sum();
    let (mut nulls, mut mins, mut maxs) = (
        serde_json::Map::new(),
        serde_json::Map::new(),
        serde_json::Map::new(),
    );
    let mut leaf = 0usize;
    for (c, t) in cs.iter().zip(types) {
        if t.is_nested() {
            leaf += leaves(t);
            continue;
        }
        let (mut nc, mut lo, mut hi, mut all_nulls, mut ok) =
            (0u64, None::<V>, None::<V>, true, true);
        for g in meta.row_groups() {
            let Some(st) = g.column(leaf).statistics() else {
                ok = false;
                break;
            };
            let Some(n) = st.null_count_opt() else {
                ok = false;
                break;
            };
            nc += n;
            let pair = match (st, t) {
                (S::Int32(v), DType::Int { .. }) => v
                    .min_opt()
                    .zip(v.max_opt())
                    .map(|(a, b)| (V::I(*a as i64), V::I(*b as i64))),
                (S::Int64(v), DType::Int { .. }) => v
                    .min_opt()
                    .zip(v.max_opt())
                    .map(|(a, b)| (V::I(*a), V::I(*b))),
                (S::Int32(v), DType::Date) => v
                    .min_opt()
                    .zip(v.max_opt())
                    .map(|(a, b)| (V::D(*a as i64), V::D(*b as i64))),
                (S::ByteArray(v), DType::Str) if v.min_is_exact() && v.max_is_exact() => {
                    v.min_opt().zip(v.max_opt()).and_then(|(a, b)| {
                        let a = std::str::from_utf8(a.data()).ok()?;
                        let b = std::str::from_utf8(b.data()).ok()?;
                        Some((V::S(a.to_string()), V::S(b.to_string())))
                    })
                }
                _ => None,
            };
            match pair {
                Some((a, b)) => {
                    all_nulls = false;
                    if lo.as_ref().is_none_or(|x| a < *x) {
                        lo = Some(a);
                    }
                    if hi.as_ref().is_none_or(|x| b > *x) {
                        hi = Some(b);
                    }
                }
                None if (g.num_rows() as u64) > n => {
                    lo = None; // values without bounds in some row group: no bounds at all
                    hi = None;
                    all_nulls = true;
                    ok = ok && !matches!(t, DType::Int { .. } | DType::Date | DType::Str);
                    if matches!(t, DType::Int { .. } | DType::Date | DType::Str) {
                        break;
                    }
                }
                None => {}
            }
        }
        if ok {
            nulls.insert(c.name.clone(), nc.into());
        }
        if let (false, Some(a), Some(b)) = (all_nulls, &lo, &hi) {
            if ok {
                mins.insert(c.name.clone(), json(a));
                maxs.insert(c.name.clone(), json(b));
            }
        }
        leaf += 1;
    }
    serde_json::json!({"numRecords": rows, "minValues": mins, "maxValues": maxs, "nullCount": nulls})
        .to_string()
}

fn leaves(t: &DType) -> usize {
    match t {
        DType::List { element, .. } => leaves(element),
        DType::Map { key, value } => leaves(key) + leaves(value),
        DType::Struct(fs) => fs.iter().map(|(_, ft)| leaves(ft)).sum(),
        _ => 1,
    }
}

/// The batch under `schema`: the same arrays, their (nested) field metadata taken from the schema.
pub fn relabel(b: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch, String> {
    let cols: Vec<ArrayRef> = b
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(a, f)| relabel_data(a.to_data(), f.data_type()).map(arrow_array::make_array))
        .collect::<Result<_, _>>()?;
    RecordBatch::try_new(schema.clone(), cols).map_err(|e| e.to_string())
}

fn relabel_data(d: arrow_data::ArrayData, t: &DataType) -> Result<arrow_data::ArrayData, String> {
    let child_types: Vec<DataType> = match t {
        DataType::List(f) | DataType::FixedSizeList(f, _) | DataType::Map(f, _) => {
            vec![f.data_type().clone()]
        }
        DataType::Struct(fs) => fs.iter().map(|f| f.data_type().clone()).collect(),
        _ => Vec::new(),
    };
    if child_types.is_empty() {
        return Ok(d);
    }
    let children = d
        .child_data()
        .iter()
        .zip(&child_types)
        .map(|(c, ct)| relabel_data(c.clone(), ct))
        .collect::<Result<Vec<_>, _>>()?;
    d.into_builder()
        .data_type(t.clone())
        .child_data(children)
        .build()
        .map_err(|e| e.to_string())
}

fn ids(f: &Field, t: &DType, id: i32, next: &mut i32) -> Field {
    let dt = match (f.data_type(), t) {
        (DataType::List(e), DType::List { element, .. }) => {
            let eid = *next;
            *next += 1;
            DataType::List(Arc::new(ids(e, element, eid, next)))
        }
        (DataType::FixedSizeList(e, n), DType::List { element, .. }) => {
            let eid = *next;
            *next += 1;
            DataType::FixedSizeList(Arc::new(ids(e, element, eid, next)), *n)
        }
        (DataType::Map(entries, sorted), DType::Map { key, value }) => {
            let (kid, vid) = (*next, *next + 1);
            *next += 2;
            let DataType::Struct(kv) = entries.data_type() else {
                unreachable!("map entries are a struct")
            };
            let k = ids(&kv[0], key, kid, next);
            let v = ids(&kv[1], value, vid, next);
            let e = entries
                .as_ref()
                .clone()
                .with_data_type(DataType::Struct(vec![k, v].into()));
            DataType::Map(Arc::new(e), *sorted)
        }
        (DataType::Struct(fs), DType::Struct(defs)) => {
            let base = *next;
            *next += defs.len() as i32;
            let new: Vec<Field> = fs
                .iter()
                .zip(defs)
                .enumerate()
                .map(|(i, (ff, (_, dt)))| ids(ff, dt, base + i as i32, next))
                .collect();
            DataType::Struct(new.into())
        }
        (d, _) => d.clone(),
    };
    let mut md = f.metadata().clone();
    md.insert("PARQUET:field_id", id.to_string());
    f.clone().with_data_type(dt).with_metadata(md)
}

/// Schema of the given columns of a table, in that order.
pub fn schema(cols: &[&Column]) -> SchemaRef {
    Arc::new(Schema::new(
        cols.iter()
            .map(|c| field(&c.name, &c.dtype, c.nullable))
            .collect::<Vec<_>>(),
    ))
}

enum B {
    I8(Int8Builder),
    I16(Int16Builder),
    I32(Int32Builder),
    I64(Int64Builder),
    U8(UInt8Builder),
    U16(UInt16Builder),
    U32(UInt32Builder),
    U64(UInt64Builder),
    F32(Float32Builder),
    F64(Float64Builder),
    Bool(BooleanBuilder),
    D128(Decimal128Builder, u8, u32),
    D256(Decimal256Builder, u32), // precision > 38: every i128 fits
    Date(Date32Builder),
    Time(Time64MicrosecondBuilder),
    Ts(TimestampMicrosecondBuilder),
    Uuid(FixedSizeBinaryBuilder),
    Bin(BinaryBuilder),
    Str(StringBuilder),
    Nested(Box<NestedBuilder>, DType),
}

/// Builds one column's array, value by value.
pub struct ColumnBuilder {
    b: B,
    nullable: bool,
    scratch: Vec<u8>,
}

fn pow10(n: u8) -> i128 {
    10i128.pow(n as u32)
}

impl ColumnBuilder {
    pub fn new(t: &DType, nullable: bool, cap: usize) -> ColumnBuilder {
        let b = match t {
            DType::Int { bits, signed } => match (bits, signed) {
                (8, true) => B::I8(Int8Builder::with_capacity(cap)),
                (16, true) => B::I16(Int16Builder::with_capacity(cap)),
                (32, true) => B::I32(Int32Builder::with_capacity(cap)),
                (64, true) => B::I64(Int64Builder::with_capacity(cap)),
                (8, false) => B::U8(UInt8Builder::with_capacity(cap)),
                (16, false) => B::U16(UInt16Builder::with_capacity(cap)),
                (32, false) => B::U32(UInt32Builder::with_capacity(cap)),
                _ => B::U64(UInt64Builder::with_capacity(cap)),
            },
            DType::Float32 => B::F32(Float32Builder::with_capacity(cap)),
            DType::Float64 => B::F64(Float64Builder::with_capacity(cap)),
            DType::Bool => B::Bool(BooleanBuilder::with_capacity(cap)),
            DType::Decimal { precision, scale } if *precision <= 38 => B::D128(
                Decimal128Builder::with_capacity(cap)
                    .with_precision_and_scale(*precision, *scale)
                    .expect("precision and scale checked when parsing the type"),
                *precision,
                *scale as u32,
            ),
            DType::Decimal { precision, scale } => B::D256(
                Decimal256Builder::with_capacity(cap)
                    .with_precision_and_scale(*precision, *scale)
                    .expect("precision and scale checked when parsing the type"),
                *scale as u32,
            ),
            DType::Date => B::Date(Date32Builder::with_capacity(cap)),
            DType::Time => B::Time(Time64MicrosecondBuilder::with_capacity(cap)),
            DType::Timestamp { tz } => {
                let b = TimestampMicrosecondBuilder::with_capacity(cap);
                B::Ts(if *tz { b.with_timezone(UTC) } else { b })
            }
            DType::Uuid => B::Uuid(FixedSizeBinaryBuilder::with_capacity(cap, 16)),
            DType::Binary => B::Bin(BinaryBuilder::with_capacity(cap, cap * 16)),
            DType::Str => B::Str(StringBuilder::with_capacity(cap, cap * 16)),
            DType::List { .. } | DType::Map { .. } | DType::Struct(_) => {
                B::Nested(Box::new(NestedBuilder::new(t, nullable, cap)), t.clone())
            }
        };
        ColumnBuilder {
            b,
            nullable,
            scratch: Vec::new(),
        }
    }

    /// Appends a value (as the column's generator or witness gives it).
    pub fn push(&mut self, v: &Value) -> Result<(), String> {
        if matches!(v, Value::Null) {
            if !self.nullable {
                return Err("null in a column that is not nullable".into());
            }
            self.append_null();
            return Ok(());
        }
        if let B::Nested(b, t) = &mut self.b {
            // a nested value is its canonical JSON text
            return match v {
                Value::Str(text) => b.push_json(t, &parse_json(text)?),
                _ => Err(format!("value {v:?} is not a nested value")),
            };
        }
        let bad = || format!("value {v:?} does not fit the column type");
        macro_rules! int {
            ($b:expr, $t:ty) => {
                match v {
                    Value::Int(i) => $b.append_value(<$t>::try_from(*i).map_err(|_| bad())?),
                    _ => return Err(bad()),
                }
            };
        }
        match &mut self.b {
            B::I8(b) => int!(b, i8),
            B::I16(b) => int!(b, i16),
            B::I32(b) => int!(b, i32),
            B::I64(b) => int!(b, i64),
            B::U8(b) => int!(b, u8),
            B::U16(b) => int!(b, u16),
            B::U32(b) => int!(b, u32),
            B::U64(b) => int!(b, u64),
            B::F32(b) => b.append_value(match v {
                Value::F32(f) => *f,
                Value::F64(f) => *f as f32,
                Value::Int(i) => *i as f32,
                _ => return Err(bad()),
            }),
            B::F64(b) => b.append_value(match v {
                Value::F64(f) => *f,
                Value::F32(f) => *f as f64,
                Value::Int(i) => *i as f64,
                _ => return Err(bad()),
            }),
            B::Bool(b) => match v {
                Value::Bool(x) => b.append_value(*x),
                _ => return Err(bad()),
            },
            B::D128(b, p, s) => {
                let u = units(v, *s).ok_or_else(bad)?;
                if u.unsigned_abs() >= pow10(*p) as u128 {
                    return Err(format!("{} exceeds decimal precision {p}", text(v)));
                }
                b.append_value(u)
            }
            B::D256(b, s) => b.append_value(i256::from_i128(units(v, *s).ok_or_else(bad)?)),
            B::Date(b) => match v {
                Value::Date(d) => b.append_value(i32::try_from(*d).map_err(|_| bad())?),
                _ => return Err(bad()),
            },
            B::Time(b) => match v {
                Value::Time(s) => b.append_value(*s as i64 * MICROS),
                _ => return Err(bad()),
            },
            B::Ts(b) => match v {
                Value::Ts(s) => b.append_value(s.checked_mul(MICROS).ok_or_else(bad)?),
                Value::Date(d) => b.append_value(d * 86400 * MICROS),
                _ => return Err(bad()),
            },
            B::Uuid(b) => match v {
                Value::Uuid(u) => b.append_value(u.to_be_bytes()).map_err(|e| e.to_string())?,
                _ => return Err(bad()),
            },
            B::Bin(b) => match v {
                Value::Bytes(x) => b.append_value(x),
                Value::Str(s) => b.append_value(s.as_bytes()),
                _ => return Err(bad()),
            },
            B::Str(b) => match v {
                Value::Str(s) => b.append_value(s),
                // any other value as its canonical text, as CSV writes it
                other => {
                    self.scratch.clear();
                    push_text(&mut self.scratch, other, crate::render::ColType::Str);
                    b.append_value(std::str::from_utf8(&self.scratch).map_err(|_| bad())?)
                }
            },
            B::Nested(..) => unreachable!("handled above"),
        }
        Ok(())
    }

    fn append_null(&mut self) {
        match &mut self.b {
            B::I8(b) => b.append_null(),
            B::I16(b) => b.append_null(),
            B::I32(b) => b.append_null(),
            B::I64(b) => b.append_null(),
            B::U8(b) => b.append_null(),
            B::U16(b) => b.append_null(),
            B::U32(b) => b.append_null(),
            B::U64(b) => b.append_null(),
            B::F32(b) => b.append_null(),
            B::F64(b) => b.append_null(),
            B::Bool(b) => b.append_null(),
            B::D128(b, ..) => b.append_null(),
            B::D256(b, ..) => b.append_null(),
            B::Date(b) => b.append_null(),
            B::Time(b) => b.append_null(),
            B::Ts(b) => b.append_null(),
            B::Uuid(b) => b.append_null(),
            B::Bin(b) => b.append_null(),
            B::Str(b) => b.append_null(),
            B::Nested(b, _) => b.push_null().expect("a nested null always fits"),
        }
    }

    pub fn finish(&mut self) -> Result<ArrayRef, String> {
        Ok(match &mut self.b {
            B::I8(b) => Arc::new(b.finish()),
            B::I16(b) => Arc::new(b.finish()),
            B::I32(b) => Arc::new(b.finish()),
            B::I64(b) => Arc::new(b.finish()),
            B::U8(b) => Arc::new(b.finish()),
            B::U16(b) => Arc::new(b.finish()),
            B::U32(b) => Arc::new(b.finish()),
            B::U64(b) => Arc::new(b.finish()),
            B::F32(b) => Arc::new(b.finish()),
            B::F64(b) => Arc::new(b.finish()),
            B::Bool(b) => Arc::new(b.finish()),
            B::D128(b, ..) => Arc::new(b.finish()),
            B::D256(b, ..) => Arc::new(b.finish()),
            B::Date(b) => Arc::new(b.finish()),
            B::Time(b) => Arc::new(b.finish()),
            B::Ts(b) => Arc::new(b.finish()),
            B::Uuid(b) => Arc::new(b.finish()),
            B::Bin(b) => Arc::new(b.finish()),
            B::Str(b) => Arc::new(b.finish()),
            B::Nested(b, _) => b.finish()?,
        })
    }
}

/// Unscaled units of a decimal value at scale `s` (as CSV rounds it: half to even).
fn units(v: &Value, s: u32) -> Option<i128> {
    match v {
        Value::Int(i) => Some(rescale(*i, 0, s)),
        Value::Dec(u, sc) => Some(rescale(*u, *sc, s)),
        Value::Str(t) => parse_decimal(t).map(|(u, sc)| rescale(u, sc, s)),
        _ => None,
    }
}

fn text(v: &Value) -> String {
    let mut out = Vec::new();
    push_text(&mut out, v, crate::render::ColType::Str);
    String::from_utf8_lossy(&out).into_owned()
}

/// A record batch of the given rows (in this order) and columns of table t.
pub fn batch(
    plan: &Plan,
    t: usize,
    rows: &[u64],
    cols: &[usize],
    schema: &SchemaRef,
) -> Result<RecordBatch, String> {
    let tab = &plan.tables[t];
    let types: Vec<DType> = cols.iter().map(|&c| tab.columns[c].dtype.clone()).collect();
    batch_as(plan, t, rows, cols, &types, schema)
}

/// Schema of the given columns of a table with the given types (a format's own mapping).
pub fn schema_as(cols: &[&Column], types: &[DType]) -> SchemaRef {
    Arc::new(Schema::new(
        cols.iter()
            .zip(types)
            .map(|(c, t)| field(&c.name, t, c.nullable))
            .collect::<Vec<_>>(),
    ))
}

/// A record batch of the given rows and columns of table t, each column built as `types` says.
pub fn batch_as(
    plan: &Plan,
    t: usize,
    rows: &[u64],
    cols: &[usize],
    types: &[DType],
    schema: &SchemaRef,
) -> Result<RecordBatch, String> {
    let tab = &plan.tables[t];
    let mut builders: Vec<ColumnBuilder> = cols
        .iter()
        .zip(types)
        .map(|(&c, ty)| ColumnBuilder::new(ty, tab.columns[c].nullable, rows.len()))
        .collect();
    for &r in rows {
        let w = if tab.witness.is_empty() {
            None
        } else {
            tab.witness.get(&r)
        };
        for (b, &c) in builders.iter_mut().zip(cols) {
            b.push(&plan.value_in(t, r, c, w))
                .map_err(|e| format!("{}.{} row {r}: {e}", tab.name, tab.columns[c].name))?;
        }
    }
    let arrays: Vec<ArrayRef> = builders
        .iter_mut()
        .map(|b| b.finish())
        .collect::<Result<_, _>>()
        .map_err(|e| format!("{}: {e}", tab.name))?;
    RecordBatch::try_new(schema.clone(), arrays).map_err(|e| format!("{}: {e}", tab.name))
}
