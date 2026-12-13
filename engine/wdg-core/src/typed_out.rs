//! Arrow IPC files (Feather v2) and Avro object container files: the same typed columns as
//! Parquet (columnar.rs), written by arrow-rs. Avro has no unsigned 64-bit integers and only
//! string map keys: avro_type gives its mapping (docs/design/output-formats.md).

use std::cell::Cell;
use std::io::Write;

use arrow_avro::compression::CompressionCodec;
use arrow_avro::schema::{AvroSchema, SCHEMA_METADATA_KEY};
use arrow_avro::writer::format::AvroFormat;
use arrow_avro::writer::WriterBuilder;
use arrow_ipc::writer::{FileWriter, IpcWriteOptions};
use arrow_ipc::CompressionType;
use arrow_schema::Schema;
use sha2::{Digest, Sha256};

use crate::columnar::{batch_as, schema_as};
use crate::plan::Plan;
use crate::types::DType;
use crate::write::{Compression, TypedOptions};

/// Writes rows (in this order) and columns of table t as one Arrow IPC file.
pub fn write_arrow<W: Write>(
    plan: &Plan,
    t: usize,
    rows: &[u64],
    cols: &[usize],
    o: &TypedOptions,
    w: W,
) -> Result<(), String> {
    let tab = &plan.tables[t];
    let cs: Vec<_> = cols.iter().map(|&c| &tab.columns[c]).collect();
    let types: Vec<DType> = cs.iter().map(|c| c.dtype.clone()).collect();
    let schema = schema_as(&cs, &types);
    let compression = match o.compression {
        Compression::None => None,
        Compression::Zstd(_) => Some(CompressionType::ZSTD),
        Compression::Lz4 => Some(CompressionType::LZ4_FRAME),
        c => return Err(format!("Arrow does not take {c:?} compression")),
    };
    let opts = IpcWriteOptions::default()
        .try_with_compression(compression)
        .map_err(|e| e.to_string())?;
    let mut fw = FileWriter::try_new_with_options(w, &schema, opts).map_err(|e| e.to_string())?;
    for part in rows.chunks(o.rows.max(1)) {
        let b = batch_as(plan, t, part, cols, &types, &schema)?;
        fw.write(&b).map_err(|e| e.to_string())?;
    }
    fw.finish().map_err(|e| e.to_string())?;
    Ok(())
}

/// Avro's version of a type: uint64 as decimal(20,0) (Avro's long is signed 64-bit), map keys as
/// strings (their canonical text; Avro maps have string keys), struct fields under their Avro
/// names (avro_name); everything else as it is.
pub fn avro_type(t: &DType) -> DType {
    match t {
        DType::Int {
            bits: 64,
            signed: false,
        } => DType::Decimal {
            precision: 20,
            scale: 0,
        },
        DType::List { element, size } => DType::List {
            element: Box::new(avro_type(element)),
            size: *size,
        },
        DType::Map { value, .. } => DType::Map {
            key: Box::new(DType::Str),
            value: Box::new(avro_type(value)),
        },
        DType::Struct(fs) => DType::Struct(
            fs.iter()
                .map(|(n, ft)| (avro_name(n), avro_type(ft)))
                .collect(),
        ),
        other => other.clone(),
    }
}

thread_local! {
    /// Sync marker of the next Avro file this thread starts (set just before building its writer).
    static NEXT_SYNC: Cell<[u8; 16]> = const { Cell::new([0; 16]) };
}

/// Sync marker of an Avro file: the first 16 bytes of SHA-256 over the plan seed, table and the
/// file's first row, so it is the same in every run (Avro writers usually pick it at random).
pub fn sync_marker(seed: &str, table: &str, first_row: u64) -> [u8; 16] {
    let mut h = Sha256::new();
    for part in ["wdg-avro-sync/1", seed, table] {
        h.update((part.len() as u64).to_le_bytes());
        h.update(part.as_bytes());
    }
    h.update(first_row.to_le_bytes());
    h.finalize()[..16].try_into().expect("16 bytes")
}

/// Avro object container file with a given (deterministic) sync marker; otherwise as arrow-avro's
/// own OCF format writes it.
#[derive(Debug)]
struct FixedSyncOcf {
    sync: [u8; 16],
}

impl Default for FixedSyncOcf {
    fn default() -> Self {
        FixedSyncOcf {
            sync: NEXT_SYNC.with(|s| s.get()),
        }
    }
}

fn put_long<W: Write + ?Sized>(w: &mut W, v: i64) -> std::io::Result<()> {
    let mut z = ((v << 1) ^ (v >> 63)) as u64;
    loop {
        let b = (z & 0x7f) as u8;
        z >>= 7;
        if z == 0 {
            return w.write_all(&[b]);
        }
        w.write_all(&[b | 0x80])?;
    }
}

fn put_bytes<W: Write + ?Sized>(w: &mut W, b: &[u8]) -> std::io::Result<()> {
    put_long(w, b.len() as i64)?;
    w.write_all(b)
}

impl AvroFormat for FixedSyncOcf {
    const NEEDS_PREFIX: bool = false;

    fn start_stream<W: Write>(
        &mut self,
        writer: &mut W,
        schema: &Schema,
        compression: Option<CompressionCodec>,
    ) -> Result<(), arrow_avro::errors::AvroError> {
        let avro_schema = AvroSchema::try_from(schema)
            .map_err(|e| arrow_avro::errors::AvroError::SchemaError(format!("{e:?}")))?;
        let codec = match compression {
            Some(CompressionCodec::Deflate) => "deflate",
            Some(CompressionCodec::Snappy) => "snappy",
            Some(CompressionCodec::ZStandard) => "zstandard",
            Some(CompressionCodec::Bzip2) => "bzip2",
            Some(CompressionCodec::Xz) => "xz",
            None => "null",
        };
        let io = |e: std::io::Error| {
            arrow_avro::errors::AvroError::IoError(format!("Avro header: {e}"), e)
        };
        writer.write_all(b"Obj\x01").map_err(io)?;
        put_long(writer, 2).map_err(io)?;
        put_bytes(writer, SCHEMA_METADATA_KEY.as_bytes()).map_err(io)?;
        put_bytes(writer, avro_schema.json_string.as_bytes()).map_err(io)?;
        put_bytes(writer, b"avro.codec").map_err(io)?;
        put_bytes(writer, codec.as_bytes()).map_err(io)?;
        put_long(writer, 0).map_err(io)?;
        writer.write_all(&self.sync).map_err(io)?;
        Ok(())
    }

    fn sync_marker(&self) -> Option<&[u8; 16]> {
        Some(&self.sync)
    }
}

/// Avro field and record names: letters, digits and '_' (others become '_'), not starting with a
/// digit. Two columns (or struct fields) whose names map to the same Avro name are refused.
pub fn avro_name(name: &str) -> String {
    let mut out: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if out.is_empty() || out.as_bytes()[0].is_ascii_digit() {
        out.insert(0, '_');
    }
    out
}

fn check_names(where_: &str, names: &[&str]) -> Result<(), String> {
    let mut seen: Vec<String> = Vec::new();
    for n in names {
        let a = avro_name(n);
        if seen.contains(&a) {
            return Err(format!(
                "{where_}: two names become the Avro name {a:?}; Avro names allow only letters, digits and '_'"
            ));
        }
        seen.push(a);
    }
    Ok(())
}

fn check_struct_names(where_: &str, t: &DType) -> Result<(), String> {
    match t {
        DType::Struct(fs) => {
            let names: Vec<&str> = fs.iter().map(|(n, _)| n.as_str()).collect();
            check_names(where_, &names)?;
            for (n, ft) in fs {
                check_struct_names(&format!("{where_}.{n}"), ft)?;
            }
            Ok(())
        }
        DType::List { element, .. } => check_struct_names(where_, element),
        DType::Map { value, .. } => check_struct_names(where_, value),
        _ => Ok(()),
    }
}

/// Writes rows (in this order) and columns of table t as one Avro object container file, one
/// block per `o.rows` rows.
pub fn write_avro<W: Write>(
    plan: &Plan,
    t: usize,
    rows: &[u64],
    cols: &[usize],
    o: &TypedOptions,
    w: W,
) -> Result<(), String> {
    let tab = &plan.tables[t];
    let cs: Vec<_> = cols.iter().map(|&c| &tab.columns[c]).collect();
    let names: Vec<&str> = cs.iter().map(|c| c.name.as_str()).collect();
    check_names(&tab.name, &names)?;
    for c in &cs {
        check_struct_names(&format!("{}.{}", tab.name, c.name), &c.dtype)?;
    }
    let types: Vec<DType> = cs.iter().map(|c| avro_type(&c.dtype)).collect();
    let schema = std::sync::Arc::new(Schema::new(
        cs.iter()
            .zip(&types)
            .map(|(c, t)| crate::columnar::field(&avro_name(&c.name), t, c.nullable))
            .collect::<Vec<_>>(),
    ));
    let codec = match o.compression {
        Compression::None => None,
        Compression::Deflate => Some(CompressionCodec::Deflate),
        Compression::Snappy => Some(CompressionCodec::Snappy),
        Compression::Zstd(_) => Some(CompressionCodec::ZStandard),
        c => return Err(format!("Avro does not take {c:?} compression")),
    };
    NEXT_SYNC.with(|s| {
        s.set(sync_marker(
            &plan.seed,
            &tab.name,
            rows.first().copied().unwrap_or(0),
        ))
    });
    let mut aw = WriterBuilder::new((*schema).clone())
        .with_compression(codec)
        .build::<W, FixedSyncOcf>(w)
        .map_err(|e| e.to_string())?;
    for part in rows.chunks(o.rows.max(1)) {
        let b = batch_as(plan, t, part, cols, &types, &schema)?;
        aw.write(&b).map_err(|e| e.to_string())?;
    }
    aw.finish().map_err(|e| e.to_string())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn longs_zigzag() {
        let enc = |v: i64| {
            let mut b = Vec::new();
            put_long(&mut b, v).unwrap();
            b
        };
        assert_eq!(enc(0), vec![0]);
        assert_eq!(enc(-1), vec![1]);
        assert_eq!(enc(1), vec![2]);
        assert_eq!(enc(64), vec![0x80, 0x01]);
        assert_eq!(enc(-65), vec![0x81, 0x01]);
    }

    #[test]
    fn avro_types_and_names() {
        assert_eq!(
            avro_type(&DType::parse("map<int32,list<uint64>>").unwrap()),
            DType::parse("map<string,list<decimal(20,0)>>").unwrap()
        );
        assert_eq!(avro_name("we\"ird\\name"), "we_ird_name");
        assert_eq!(avro_name("1x"), "_1x");
        assert!(check_names("t", &["a-b", "a_b"]).is_err());
        assert_ne!(sync_marker("s", "t", 0), sync_marker("s", "t", 1));
    }
}
