//! Nested values (lists, maps, structs) as native Arrow columns. A nested cell's value is its
//! canonical JSON text (generator-semantics.md 6.1: generated, pinned by a witness, or a default);
//! it is parsed back here and appended level by level, so every format stores the same value.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, FixedSizeListArray, ListArray, MapArray, StructArray};
use arrow_buffer::{BooleanBufferBuilder, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, FieldRef, Fields};

use crate::columnar::{field, ColumnBuilder};
use crate::render::{parse_date, parse_decimal, parse_time, parse_timestamp, Value};
use crate::typed_out::avro_name;
use crate::types::DType;

/// A parsed canonical JSON value (numbers kept as their text, object members in order).
#[derive(Debug, Clone, PartialEq)]
pub enum JNode {
    Null,
    Bool(bool),
    Num(String),
    Str(String),
    Arr(Vec<JNode>),
    Obj(Vec<(String, JNode)>),
}

/// Parses canonical JSON text (no whitespace is needed; whitespace between tokens is accepted).
pub fn parse_json(text: &str) -> Result<JNode, String> {
    let mut p = JParser {
        s: text.as_bytes(),
        i: 0,
    };
    let v = p.value()?;
    p.ws();
    if p.i != p.s.len() {
        return Err(format!("JSON text continues after the value at {}", p.i));
    }
    Ok(v)
}

struct JParser<'a> {
    s: &'a [u8],
    i: usize,
}

impl JParser<'_> {
    fn ws(&mut self) {
        while self.i < self.s.len() && matches!(self.s[self.i], b' ' | b'\t' | b'\n' | b'\r') {
            self.i += 1;
        }
    }

    fn err<T>(&self, what: &str) -> Result<T, String> {
        Err(format!("JSON: {what} at {}", self.i))
    }

    fn lit(&mut self, word: &[u8], v: JNode) -> Result<JNode, String> {
        if self.s[self.i..].starts_with(word) {
            self.i += word.len();
            Ok(v)
        } else {
            self.err("unexpected text")
        }
    }

    fn value(&mut self) -> Result<JNode, String> {
        self.ws();
        match self.s.get(self.i) {
            None => self.err("unexpected end"),
            Some(b'n') => self.lit(b"null", JNode::Null),
            Some(b't') => self.lit(b"true", JNode::Bool(true)),
            Some(b'f') => self.lit(b"false", JNode::Bool(false)),
            Some(b'"') => Ok(JNode::Str(self.string()?)),
            Some(b'[') => {
                self.i += 1;
                let mut out = Vec::new();
                self.ws();
                if self.s.get(self.i) == Some(&b']') {
                    self.i += 1;
                    return Ok(JNode::Arr(out));
                }
                loop {
                    out.push(self.value()?);
                    self.ws();
                    match self.s.get(self.i) {
                        Some(b',') => self.i += 1,
                        Some(b']') => {
                            self.i += 1;
                            return Ok(JNode::Arr(out));
                        }
                        _ => return self.err("expected ',' or ']'"),
                    }
                }
            }
            Some(b'{') => {
                self.i += 1;
                let mut out = Vec::new();
                self.ws();
                if self.s.get(self.i) == Some(&b'}') {
                    self.i += 1;
                    return Ok(JNode::Obj(out));
                }
                loop {
                    self.ws();
                    if self.s.get(self.i) != Some(&b'"') {
                        return self.err("expected a member name");
                    }
                    let k = self.string()?;
                    self.ws();
                    if self.s.get(self.i) != Some(&b':') {
                        return self.err("expected ':'");
                    }
                    self.i += 1;
                    out.push((k, self.value()?));
                    self.ws();
                    match self.s.get(self.i) {
                        Some(b',') => self.i += 1,
                        Some(b'}') => {
                            self.i += 1;
                            return Ok(JNode::Obj(out));
                        }
                        _ => return self.err("expected ',' or '}'"),
                    }
                }
            }
            Some(_) => {
                let start = self.i;
                while self.i < self.s.len()
                    && matches!(
                        self.s[self.i],
                        b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9'
                    )
                {
                    self.i += 1;
                }
                if start == self.i {
                    return self.err("unexpected character");
                }
                Ok(JNode::Num(
                    String::from_utf8(self.s[start..self.i].to_vec()).expect("ascii"),
                ))
            }
        }
    }

    fn string(&mut self) -> Result<String, String> {
        self.i += 1; // the opening quote
        let mut out: Vec<u8> = Vec::new();
        loop {
            match self.s.get(self.i) {
                None => return self.err("unterminated string"),
                Some(b'"') => {
                    self.i += 1;
                    return String::from_utf8(out).map_err(|_| "JSON string is not UTF-8".into());
                }
                Some(b'\\') => {
                    let c = *self.s.get(self.i + 1).ok_or("JSON: bad escape")?;
                    self.i += 2;
                    match c {
                        b'"' | b'\\' | b'/' => out.push(c),
                        b'n' => out.push(b'\n'),
                        b'r' => out.push(b'\r'),
                        b't' => out.push(b'\t'),
                        b'b' => out.push(8),
                        b'f' => out.push(12),
                        b'u' => {
                            let h = self
                                .s
                                .get(self.i..self.i + 4)
                                .and_then(|h| std::str::from_utf8(h).ok())
                                .and_then(|h| u32::from_str_radix(h, 16).ok())
                                .ok_or("JSON: bad \\u escape")?;
                            self.i += 4;
                            let ch =
                                char::from_u32(h).ok_or("JSON: \\u escape is not a character")?;
                            let mut b = [0u8; 4];
                            out.extend_from_slice(ch.encode_utf8(&mut b).as_bytes());
                        }
                        _ => return self.err("bad escape"),
                    }
                }
                Some(&c) => {
                    out.push(c);
                    self.i += 1;
                }
            }
        }
    }
}

/// The typed value of a leaf of a nested value, from its JSON (a number, true/false, or the
/// string of its canonical text; map keys are always strings).
pub fn leaf_value(t: &DType, j: &JNode) -> Result<Value, String> {
    let text: &str = match j {
        JNode::Null => return Ok(Value::Null),
        JNode::Bool(b) => {
            return match t {
                DType::Bool => Ok(Value::Bool(*b)),
                _ => Err(format!("{b} is not a {t:?}")),
            }
        }
        JNode::Num(s) | JNode::Str(s) => s,
        _ => return Err(format!("a nested value where a {t:?} belongs")),
    };
    let bad = || format!("{text:?} is not a {t:?}");
    Ok(match t {
        DType::Int { .. } => Value::Int(text.parse::<i128>().map_err(|_| bad())?),
        DType::Decimal { .. } => {
            let (u, s) = parse_decimal(text).ok_or_else(bad)?;
            Value::Dec(u, s)
        }
        DType::Float32 => Value::F32(text.parse::<f32>().map_err(|_| bad())?),
        DType::Float64 => Value::F64(text.parse::<f64>().map_err(|_| bad())?),
        DType::Bool => match text {
            "true" => Value::Bool(true),
            "false" => Value::Bool(false),
            _ => return Err(bad()),
        },
        DType::Date => Value::Date(parse_date(text).ok_or_else(bad)?),
        DType::Time => Value::Time(parse_time(text).ok_or_else(bad)?),
        DType::Timestamp { .. } => Value::Ts(parse_timestamp(text).ok_or_else(bad)?),
        DType::Uuid => {
            Value::Uuid(u128::from_str_radix(&text.replace('-', ""), 16).map_err(|_| bad())?)
        }
        DType::Binary => {
            if !text.len().is_multiple_of(2) {
                return Err(bad());
            }
            let b: Result<Vec<u8>, _> = (0..text.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&text[i..i + 2], 16))
                .collect();
            Value::Bytes(b.map_err(|_| bad())?)
        }
        DType::Str => Value::Str(text.to_string()),
        DType::List { .. } | DType::Map { .. } | DType::Struct(_) => return Err(bad()),
    })
}

/// Name of a list's element field (as the Parquet LIST spec names it).
pub const ELEMENT: &str = "element";

/// Arrow type of a nested canonical type: element and value fields nullable, map keys not.
pub fn nested_arrow_type(t: &DType) -> DataType {
    match t {
        DType::List {
            element,
            size: None,
        } => DataType::List(Arc::new(field(ELEMENT, element, true))),
        DType::List {
            element,
            size: Some(n),
        } => DataType::FixedSizeList(Arc::new(field(ELEMENT, element, true)), *n),
        DType::Map { key, value } => DataType::Map(Arc::new(entries_field(key, value)), false),
        DType::Struct(fs) => DataType::Struct(struct_fields(fs)),
        _ => unreachable!("only nested types"),
    }
}

fn entries_field(key: &DType, value: &DType) -> Field {
    Field::new(
        "key_value",
        DataType::Struct(Fields::from(vec![
            field("key", key, false),
            field("value", value, true),
        ])),
        false,
    )
}

fn struct_fields(fs: &[(String, DType)]) -> Fields {
    Fields::from(
        fs.iter()
            .map(|(n, t)| field(n, t, true))
            .collect::<Vec<_>>(),
    )
}

/// Builds a nested column (or a nested child) value by value.
pub enum NestedBuilder {
    Leaf(ColumnBuilder),
    List {
        element_field: FieldRef,
        size: Option<i32>,
        offsets: Vec<i32>,
        valid: BooleanBufferBuilder,
        child: Box<NestedBuilder>,
    },
    Map {
        entries: FieldRef,
        offsets: Vec<i32>,
        valid: BooleanBufferBuilder,
        key: Box<NestedBuilder>,
        value: Box<NestedBuilder>,
    },
    Struct {
        fields: Fields,
        names: Vec<String>,
        valid: BooleanBufferBuilder,
        children: Vec<NestedBuilder>,
    },
}

impl NestedBuilder {
    pub fn new(t: &DType, nullable: bool, cap: usize) -> NestedBuilder {
        match t {
            DType::List { element, size } => NestedBuilder::List {
                element_field: Arc::new(field(ELEMENT, element, true)),
                size: *size,
                offsets: vec![0],
                valid: BooleanBufferBuilder::new(cap),
                child: Box::new(NestedBuilder::new(element, true, cap * 4)),
            },
            DType::Map { key, value } => NestedBuilder::Map {
                entries: Arc::new(entries_field(key, value)),
                offsets: vec![0],
                valid: BooleanBufferBuilder::new(cap),
                key: Box::new(NestedBuilder::new(key, false, cap * 4)),
                value: Box::new(NestedBuilder::new(value, true, cap * 4)),
            },
            DType::Struct(fs) => NestedBuilder::Struct {
                fields: struct_fields(fs),
                names: fs.iter().map(|(n, _)| n.clone()).collect(),
                valid: BooleanBufferBuilder::new(cap),
                children: fs
                    .iter()
                    .map(|(_, ft)| NestedBuilder::new(ft, true, cap))
                    .collect(),
            },
            leaf => NestedBuilder::Leaf(ColumnBuilder::new(leaf, nullable, cap)),
        }
    }

    /// Appends a null at this level (struct fields and fixed-size list elements get null
    /// placeholders, so child arrays stay aligned).
    pub fn push_null(&mut self) -> Result<(), String> {
        match self {
            NestedBuilder::Leaf(b) => b.push(&Value::Null),
            NestedBuilder::List {
                size,
                offsets,
                valid,
                child,
                ..
            } => {
                if let Some(n) = size {
                    for _ in 0..*n {
                        child.push_null()?;
                    }
                    let last = *offsets.last().expect("offsets start at 0");
                    offsets.push(last + *n);
                } else {
                    let last = *offsets.last().expect("offsets start at 0");
                    offsets.push(last);
                }
                valid.append(false);
                Ok(())
            }
            NestedBuilder::Map { offsets, valid, .. } => {
                let last = *offsets.last().expect("offsets start at 0");
                offsets.push(last);
                valid.append(false);
                Ok(())
            }
            NestedBuilder::Struct {
                valid, children, ..
            } => {
                for c in children {
                    c.push_null()?;
                }
                valid.append(false);
                Ok(())
            }
        }
    }

    /// Appends a value given as parsed canonical JSON.
    pub fn push_json(&mut self, t: &DType, j: &JNode) -> Result<(), String> {
        if matches!(j, JNode::Null) {
            return self.push_null();
        }
        match (self, t) {
            (NestedBuilder::Leaf(b), _) => b.push(&leaf_value(t, j)?),
            (
                NestedBuilder::List {
                    size,
                    offsets,
                    valid,
                    child,
                    ..
                },
                DType::List { element, .. },
            ) => {
                let JNode::Arr(items) = j else {
                    return Err("a list value must be a JSON array".into());
                };
                if let Some(n) = size {
                    if items.len() != *n as usize {
                        return Err(format!(
                            "a list of {} elements in a list<..>[{n}]",
                            items.len()
                        ));
                    }
                }
                for e in items {
                    child.push_json(element, e)?;
                }
                let last = *offsets.last().expect("offsets start at 0");
                offsets.push(last + i32::try_from(items.len()).map_err(|_| "list too long")?);
                valid.append(true);
                Ok(())
            }
            (
                NestedBuilder::Map {
                    offsets,
                    valid,
                    key,
                    value,
                    ..
                },
                DType::Map { key: kt, value: vt },
            ) => {
                let JNode::Obj(members) = j else {
                    return Err("a map value must be a JSON object".into());
                };
                for (k, v) in members {
                    key.push_json(kt, &JNode::Str(k.clone()))?;
                    value.push_json(vt, v)?;
                }
                let last = *offsets.last().expect("offsets start at 0");
                offsets.push(last + i32::try_from(members.len()).map_err(|_| "map too long")?);
                valid.append(true);
                Ok(())
            }
            (
                NestedBuilder::Struct {
                    names,
                    valid,
                    children,
                    ..
                },
                DType::Struct(fs),
            ) => {
                let JNode::Obj(members) = j else {
                    return Err("a struct value must be a JSON object".into());
                };
                // canonical JSON has every field in declaration order; accept any order and
                // missing fields (null), but no unknown fields
                // (Avro output renames fields to Avro names: a member matches its field by name
                // or by Avro name, which typed_out keeps unique)
                let matches = |m: &String, name: &String| m == name || avro_name(m) == *name;
                for (m, _) in members {
                    if !names.iter().any(|n| matches(m, n)) {
                        return Err(format!("struct has no field {m:?}"));
                    }
                }
                for ((name, ft), c) in fs.iter().zip(children.iter_mut()) {
                    match members.iter().find(|(m, _)| matches(m, name)) {
                        Some((_, v)) => c.push_json(ft, v)?,
                        None => c.push_null()?,
                    }
                }
                valid.append(true);
                Ok(())
            }
            _ => Err("value does not match its nested type".into()),
        }
    }

    pub fn finish(&mut self) -> Result<ArrayRef, String> {
        let nulls = |v: &mut BooleanBufferBuilder| {
            let b = v.finish();
            if b.count_set_bits() == b.len() {
                None
            } else {
                Some(NullBuffer::new(b))
            }
        };
        Ok(match self {
            NestedBuilder::Leaf(b) => b.finish()?,
            NestedBuilder::List {
                element_field,
                size,
                offsets,
                valid,
                child,
            } => {
                let values = child.finish()?;
                let n = nulls(valid);
                let offs = std::mem::replace(offsets, vec![0]);
                match size {
                    Some(sz) => Arc::new(
                        FixedSizeListArray::try_new(element_field.clone(), *sz, values, n)
                            .map_err(|e| e.to_string())?,
                    ),
                    None => Arc::new(
                        ListArray::try_new(
                            element_field.clone(),
                            OffsetBuffer::new(ScalarBuffer::from(offs)),
                            values,
                            n,
                        )
                        .map_err(|e| e.to_string())?,
                    ),
                }
            }
            NestedBuilder::Map {
                entries,
                offsets,
                valid,
                key,
                value,
            } => {
                let (k, v) = (key.finish()?, value.finish()?);
                let DataType::Struct(ef) = entries.data_type() else {
                    unreachable!("map entries are a struct")
                };
                let st = StructArray::try_new(ef.clone(), vec![k, v], None)
                    .map_err(|e| e.to_string())?;
                let n = nulls(valid);
                let offs = std::mem::replace(offsets, vec![0]);
                Arc::new(
                    MapArray::try_new(
                        entries.clone(),
                        OffsetBuffer::new(ScalarBuffer::from(offs)),
                        st,
                        n,
                        false,
                    )
                    .map_err(|e| e.to_string())?,
                )
            }
            NestedBuilder::Struct {
                fields,
                valid,
                children,
                ..
            } => {
                let cs: Vec<ArrayRef> = children
                    .iter_mut()
                    .map(|c| c.finish())
                    .collect::<Result<_, _>>()?;
                let n = nulls(valid);
                if fields.is_empty() {
                    return Err("a struct needs at least one field".into());
                }
                let a = StructArray::try_new(fields.clone(), cs, n).map_err(|e| e.to_string())?;
                debug_assert!(a.len() == a.column(0).len());
                Arc::new(a)
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json() {
        let j = parse_json(r#"{"a":[1,-2.50,null],"b\"\\\u0001":{"x":true}}"#).unwrap();
        assert_eq!(
            j,
            JNode::Obj(vec![
                (
                    "a".into(),
                    JNode::Arr(vec![
                        JNode::Num("1".into()),
                        JNode::Num("-2.50".into()),
                        JNode::Null
                    ])
                ),
                (
                    "b\"\\\u{1}".into(),
                    JNode::Obj(vec![("x".into(), JNode::Bool(true))])
                ),
            ])
        );
        assert!(parse_json("[1,").is_err());
        assert!(parse_json("[1] x").is_err());
    }

    #[test]
    fn builds_nested_arrays() {
        let t = DType::parse("list<struct<a:int32,b:map<string,date>>>").unwrap();
        let mut b = NestedBuilder::new(&t, true, 4);
        for text in [
            r#"[{"a":1,"b":{"k":"2020-01-02"}},null,{"a":null,"b":{}}]"#,
            "[]",
            "null",
        ] {
            b.push_json(&t, &parse_json(text).unwrap()).unwrap();
        }
        let a = b.finish().unwrap();
        assert_eq!(a.len(), 3);
        assert_eq!(a.null_count(), 1);
        assert_eq!(a.data_type(), &nested_arrow_type(&t));
        let fixed = DType::parse("list<int16>[2]").unwrap();
        let mut b = NestedBuilder::new(&fixed, true, 2);
        b.push_json(&fixed, &parse_json("[1,2]").unwrap()).unwrap();
        b.push_null().unwrap();
        assert!(b.push_json(&fixed, &parse_json("[1]").unwrap()).is_err());
        let a = b.finish().unwrap();
        assert_eq!((a.len(), a.null_count()), (2, 1));
    }
}
