//! Column types as plan.json labels them (`columns[].type`, written by the planner's
//! `normalize.datatypes.type_label`), parsed into a tree: what typed output formats need.

/// A canonical type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DType {
    Int {
        bits: u8,
        signed: bool,
    },
    Float32,
    Float64,
    Bool,
    Decimal {
        precision: u8,
        scale: i8,
    },
    Date,
    Time,
    Timestamp {
        tz: bool,
    },
    Uuid,
    Binary,
    /// string, char(n), varchar(n)
    Str,
    List {
        element: Box<DType>,
        size: Option<i32>,
    },
    Map {
        key: Box<DType>,
        value: Box<DType>,
    },
    /// fields in declaration order
    Struct(Vec<(String, DType)>),
}

impl DType {
    pub fn is_nested(&self) -> bool {
        matches!(
            self,
            DType::List { .. } | DType::Map { .. } | DType::Struct(_)
        )
    }

    /// Parses a type label ("int32", "decimal(7,2)", "list<struct<a:int32,b:string>>[3]", ...).
    pub fn parse(label: &str) -> Result<DType, String> {
        let mut p = Parser {
            s: label.as_bytes(),
            i: 0,
        };
        let t = p.ty()?;
        if p.i != p.s.len() {
            return Err(format!("type {label:?}: unexpected text at {}", p.i));
        }
        Ok(t)
    }
}

struct Parser<'a> {
    s: &'a [u8],
    i: usize,
}

impl Parser<'_> {
    fn eat(&mut self, c: u8) -> Result<(), String> {
        if self.s.get(self.i) == Some(&c) {
            self.i += 1;
            Ok(())
        } else {
            Err(format!(
                "type {:?}: expected {:?} at {}",
                String::from_utf8_lossy(self.s),
                c as char,
                self.i
            ))
        }
    }

    fn word(&mut self) -> &str {
        let start = self.i;
        while self.i < self.s.len() && (self.s[self.i].is_ascii_alphanumeric()) {
            self.i += 1;
        }
        std::str::from_utf8(&self.s[start..self.i]).expect("ascii")
    }

    fn number(&mut self) -> Result<u32, String> {
        let start = self.i;
        while self.i < self.s.len() && self.s[self.i].is_ascii_digit() {
            self.i += 1;
        }
        std::str::from_utf8(&self.s[start..self.i])
            .expect("ascii")
            .parse()
            .map_err(|_| format!("type: expected a number at {start}"))
    }

    fn ty(&mut self) -> Result<DType, String> {
        let w = self.word().to_string();
        let int = |bits: u8, signed: bool| Ok(DType::Int { bits, signed });
        match w.as_str() {
            "int8" => int(8, true),
            "int16" => int(16, true),
            "int32" => int(32, true),
            "int64" => int(64, true),
            "uint8" => int(8, false),
            "uint16" => int(16, false),
            "uint32" => int(32, false),
            "uint64" => int(64, false),
            "float32" => Ok(DType::Float32),
            "float64" => Ok(DType::Float64),
            "bool" => Ok(DType::Bool),
            "date" => Ok(DType::Date),
            "time" => Ok(DType::Time),
            "timestamp" => Ok(DType::Timestamp { tz: false }),
            "timestamptz" => Ok(DType::Timestamp { tz: true }),
            "uuid" => Ok(DType::Uuid),
            "string" => Ok(DType::Str),
            "decimal" => {
                self.eat(b'(')?;
                let p = self.number()?;
                self.eat(b',')?;
                let s = self.number()?;
                self.eat(b')')?;
                if p == 0 || p > 76 || s > p {
                    return Err(format!("decimal({p},{s}) is not supported"));
                }
                Ok(DType::Decimal {
                    precision: p as u8,
                    scale: s as i8,
                })
            }
            "char" | "varchar" | "binary" => {
                if self.s.get(self.i) == Some(&b'(') {
                    self.eat(b'(')?;
                    self.number()?;
                    self.eat(b')')?;
                }
                Ok(if w == "binary" {
                    DType::Binary
                } else {
                    DType::Str
                })
            }
            "list" => {
                self.eat(b'<')?;
                let element = Box::new(self.ty()?);
                self.eat(b'>')?;
                let size = if self.s.get(self.i) == Some(&b'[') {
                    self.eat(b'[')?;
                    let n = self.number()?;
                    self.eat(b']')?;
                    Some(i32::try_from(n).map_err(|_| "list size too large".to_string())?)
                } else {
                    None
                };
                Ok(DType::List { element, size })
            }
            "map" => {
                self.eat(b'<')?;
                let key = Box::new(self.ty()?);
                self.eat(b',')?;
                let value = Box::new(self.ty()?);
                self.eat(b'>')?;
                Ok(DType::Map { key, value })
            }
            "struct" => {
                self.eat(b'<')?;
                let mut fields = Vec::new();
                loop {
                    // a field name runs to the first ':' (the label does not escape names)
                    let start = self.i;
                    while self.i < self.s.len() && self.s[self.i] != b':' {
                        self.i += 1;
                    }
                    let name = String::from_utf8(self.s[start..self.i].to_vec())
                        .map_err(|_| "struct field name is not UTF-8".to_string())?;
                    self.eat(b':')?;
                    fields.push((name, self.ty()?));
                    match self.s.get(self.i) {
                        Some(b',') => self.i += 1,
                        Some(b'>') => {
                            self.i += 1;
                            break;
                        }
                        _ => return Err("struct type: expected ',' or '>'".into()),
                    }
                }
                Ok(DType::Struct(fields))
            }
            other => Err(format!("unknown type {other:?}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels() {
        assert_eq!(
            DType::parse("uint16").unwrap(),
            DType::Int {
                bits: 16,
                signed: false
            }
        );
        assert_eq!(
            DType::parse("decimal(15,2)").unwrap(),
            DType::Decimal {
                precision: 15,
                scale: 2
            }
        );
        assert_eq!(DType::parse("varchar(25)").unwrap(), DType::Str);
        assert_eq!(DType::parse("binary(16)").unwrap(), DType::Binary);
        let t = DType::parse(r#"struct<a:list<int16>[3],we"ird\name:map<date,struct<x:int32>>>"#)
            .unwrap();
        let DType::Struct(f) = t else { panic!() };
        assert_eq!(f[0].0, "a");
        assert_eq!(
            f[0].1,
            DType::List {
                element: Box::new(DType::Int {
                    bits: 16,
                    signed: true
                }),
                size: Some(3)
            }
        );
        assert_eq!(f[1].0, r#"we"ird\name"#);
        assert!(DType::parse("list<int32").is_err());
        assert!(DType::parse("decimal(5,7)").is_err());
        assert!(DType::parse("int32x").is_err());
    }
}
