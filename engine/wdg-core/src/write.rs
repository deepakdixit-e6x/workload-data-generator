//! Chunk files on local disk: <out>/<table>/part-<chunk:05>.<csv|parquet>, in canonical CSV or
//! Parquet (docs/design/output-formats.md).
//!
//! Each file is written as <file>.tmp and renamed into place once complete, so a chunk file that
//! exists under its final name is always whole. A journal (optional) gets one JSON line per
//! completed file, after its rename: a resumed run skips the chunks it lists.
//!
//! With an object sink (sink.rs), `out` is a local staging folder: each file is uploaded once
//! complete and then removed from it, and the journal is one object per chunk.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use rayon::prelude::*;
use sha2::{Digest, Sha256};

use parquet::arrow::ArrowWriter;

use crate::types::DType;
use parquet::basic::{Compression as PqCompression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};

use crate::columnar;
use crate::layout::{partition_dir, partition_text, sort_key, Layout, SortKey};
use crate::plan::Plan;
use crate::render::push_csv;
use crate::sink::ObjectSink;

const FLUSH_BYTES: usize = 1 << 20;

/// Compression of Parquet pages, Arrow IPC buffers or Avro blocks (each format takes some).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    /// zstd at a level (1..=22; Parquet only, Arrow and Avro use their library's fixed level)
    Zstd(i32),
    Snappy,
    Deflate,
    Lz4,
    None,
}

/// Options of Arrow IPC and Avro files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TypedOptions {
    pub compression: Compression,
    /// rows per record batch (Arrow) or block (Avro)
    pub rows: usize,
}

/// Options of Parquet files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParquetOptions {
    pub compression: Compression,
    /// rows per row group (a chunk with more rows gets several row groups)
    pub row_group_rows: usize,
    /// the table format the files are for: its type mapping (and Iceberg's field ids)
    pub flavor: Flavor,
}

/// Table format of Parquet output (docs/design/table-formats.md).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Flavor {
    /// plain Parquet: the plan's types as they are
    #[default]
    Plain,
    /// Iceberg data files: Iceberg types (int, long, decimal(20,0) for uint64) and field ids
    Iceberg,
    /// Delta data files: Delta types (wider signed ints for unsigned, decimal(20,0) for uint64,
    /// time and uuid as text) and add-action statistics
    Delta,
}

pub const DEFAULT_ZSTD_LEVEL: i32 = 3;
pub const DEFAULT_ROW_GROUP_ROWS: usize = 1 << 20;

impl Default for ParquetOptions {
    fn default() -> Self {
        ParquetOptions {
            compression: Compression::Zstd(DEFAULT_ZSTD_LEVEL),
            row_group_rows: DEFAULT_ROW_GROUP_ROWS,
            flavor: Flavor::Plain,
        }
    }
}

/// The file format of the chunk files.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Format {
    #[default]
    Csv,
    Parquet(ParquetOptions),
    /// Arrow IPC file format (Feather v2)
    Arrow(TypedOptions),
    /// Avro object container file
    Avro(TypedOptions),
}

impl Format {
    pub fn extension(&self) -> &'static str {
        match self {
            Format::Csv => "csv",
            Format::Parquet(_) => "parquet",
            Format::Arrow(_) => "arrow",
            Format::Avro(_) => "avro",
        }
    }
}

/// `created_by` of every Parquet file: the engine and its version, nothing that varies by run.
pub fn created_by() -> String {
    format!(
        "workload-data-generator wdg-core {}",
        env!("CARGO_PKG_VERSION")
    )
}

/// Writer properties: every setting fixed here, so files do not change with library defaults
/// within one engine version, and nothing in them depends on time, host or thread.
fn parquet_properties(o: &ParquetOptions) -> Result<WriterProperties, String> {
    let compression = match o.compression {
        Compression::Zstd(l) => {
            PqCompression::ZSTD(ZstdLevel::try_new(l).map_err(|e| e.to_string())?)
        }
        Compression::Snappy => PqCompression::SNAPPY,
        Compression::None => PqCompression::UNCOMPRESSED,
        c => return Err(format!("Parquet does not take {c:?} compression")),
    };
    Ok(WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_created_by(created_by())
        .set_compression(compression)
        .set_dictionary_enabled(true)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_max_row_group_row_count(Some(o.row_group_rows.max(1)))
        .set_max_row_group_bytes(None)
        .set_data_page_size_limit(1 << 20)
        .set_dictionary_page_size_limit(1 << 20)
        .set_write_batch_size(1024)
        .set_bloom_filter_enabled(false)
        .set_key_value_metadata(None)
        .build())
}

/// Bytes written to a file, with their count and SHA-256.
pub struct HashWriter {
    w: BufWriter<File>,
    h: Sha256,
    n: u64,
}

impl Write for HashWriter {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        let k = self.w.write(b)?;
        self.h.update(&b[..k]);
        self.n += k as u64;
        Ok(k)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.w.flush()
    }
}

/// One written chunk file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileResult {
    pub table: String,
    pub chunk: u64,
    pub start: u64,
    pub end: u64,
    /// relative to the output directory, '/'-separated
    pub path: String,
    pub bytes: u64,
    pub sha256: String,
    /// rows in the file
    pub rows: u64,
    /// Delta add-action statistics (JSON) of a Delta data file
    pub stats: Option<String>,
    /// (column, canonical text or None for Hive's default partition) of a partitioned file
    pub partition: Vec<(String, Option<String>)>,
}

/// Directory name of a table: bytes outside [A-Za-z0-9._-] as %XX; "." and ".." escaped too.
pub fn table_dir(name: &str) -> String {
    if name == "." || name == ".." {
        return name.replace('.', "%2E");
    }
    let mut out = String::new();
    for b in name.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Folder of a table's files: the layout's folder, else `table_dir(name)`.
pub fn table_folder(name: &str, layout: Option<&Layout>) -> String {
    match layout.and_then(|l| l.folder.as_ref()) {
        Some(f) => f.clone(),
        None => table_dir(name),
    }
}

pub fn chunk_file(name: &str, k: u64) -> String {
    chunk_file_as(name, k, Format::Csv)
}

/// Relative path of chunk k of a table in a format: <table>/part-<k:05>.<extension>.
pub fn chunk_file_as(name: &str, k: u64, f: Format) -> String {
    format!("{}/part-{k:05}.{}", table_dir(name), f.extension())
}

/// Appends rows [start, end) of table t as canonical CSV, calling `flush` whenever the buffer
/// passes FLUSH_BYTES (and at the end).
pub fn write_rows<F: FnMut(&[u8]) -> std::io::Result<()>>(
    plan: &Plan,
    t: usize,
    start: u64,
    end: u64,
    buf: &mut Vec<u8>,
    mut flush: F,
) -> std::io::Result<()> {
    let tab = &plan.tables[t];
    let ncols = tab.columns.len();
    let mut scratch = Vec::new();
    for row in start..end.min(tab.rows) {
        let w = if tab.witness.is_empty() {
            None
        } else {
            tab.witness.get(&row)
        };
        for c in 0..ncols {
            if c > 0 {
                buf.push(b'|');
            }
            let v = plan.value_in(t, row, c, w);
            push_csv(buf, &v, tab.columns[c].ty, &mut scratch);
        }
        buf.push(b'\n');
        if buf.len() >= FLUSH_BYTES {
            flush(buf)?;
            buf.clear();
        }
    }
    if !buf.is_empty() {
        flush(buf)?;
        buf.clear();
    }
    Ok(())
}

/// Canonical CSV of rows [start, end) of a table, in memory.
pub fn csv_rows(plan: &Plan, t: usize, start: u64, end: u64) -> Vec<u8> {
    let mut out = Vec::new();
    let mut buf = Vec::new();
    write_rows(plan, t, start, end, &mut buf, |b| {
        out.extend_from_slice(b);
        Ok(())
    })
    .expect("writing to memory cannot fail");
    out
}

/// Temporary name of a chunk file while it is written.
pub fn temp_file(rel: &str) -> String {
    format!("{rel}.tmp")
}

/// Writes what `fill` writes to <rel>.tmp under `out`, then renames it to <rel>; returns
/// (bytes, sha256).
fn write_file<F>(out: &Path, rel: &str, fill: F) -> Result<(u64, String), String>
where
    F: FnOnce(&mut HashWriter) -> Result<(), String>,
{
    let path: PathBuf = out.join(rel);
    let tmp: PathBuf = out.join(temp_file(rel));
    let written = (|| -> Result<(u64, String), String> {
        let f = File::create(&tmp).map_err(|e| format!("{}: {e}", tmp.display()))?;
        let mut hw = HashWriter {
            w: BufWriter::with_capacity(1 << 16, f),
            h: Sha256::new(),
            n: 0,
        };
        fill(&mut hw).map_err(|e| format!("{}: {e}", tmp.display()))?;
        hw.flush().map_err(|e| format!("{}: {e}", tmp.display()))?;
        Ok((
            hw.n,
            hw.h.finalize().iter().map(|b| format!("{b:02x}")).collect(),
        ))
    })();
    let written = match written {
        Ok(v) => v,
        Err(e) => {
            let _ = fs::remove_file(&tmp); // the error being returned is the one that matters
            return Err(e);
        }
    };
    if let Err(e) = fs::rename(&tmp, &path) {
        let _ = fs::remove_file(&tmp); // as above
        return Err(format!("{}: {e}", path.display()));
    }
    Ok(written)
}

/// Writes rows (in this order) and columns of table t as one typed file (Parquet, Arrow, Avro).
fn write_typed<W: Write + Send>(
    plan: &Plan,
    t: usize,
    rows: &[u64],
    cols: &[usize],
    fmt: Format,
    w: W,
    stats: &mut Option<String>,
) -> Result<(), String> {
    match fmt {
        Format::Parquet(o) => {
            *stats = write_parquet(plan, t, rows, cols, &o, w)?;
            Ok(())
        }
        Format::Arrow(o) => crate::typed_out::write_arrow(plan, t, rows, cols, &o, w),
        Format::Avro(o) => crate::typed_out::write_avro(plan, t, rows, cols, &o, w),
        Format::Csv => unreachable!("CSV is written as text"),
    }
}

/// Writes rows (in this order) and columns of table t as one Parquet file to `w`; returns the
/// Delta statistics of a Delta data file.
fn write_parquet<W: Write + Send>(
    plan: &Plan,
    t: usize,
    rows: &[u64],
    cols: &[usize],
    o: &ParquetOptions,
    w: W,
) -> Result<Option<String>, String> {
    let tab = &plan.tables[t];
    let cs: Vec<_> = cols.iter().map(|&c| &tab.columns[c]).collect();
    let types: Vec<_> = cs
        .iter()
        .map(|c| columnar::flavor_type(o.flavor, &c.dtype))
        .collect();
    let mut schema = columnar::schema_as(&cs, &types);
    let plain = schema.clone();
    if o.flavor == Flavor::Iceberg {
        schema = columnar::with_field_ids(&tab.columns, cols, &schema);
    }
    let mut pw = ArrowWriter::try_new(w, schema.clone(), Some(parquet_properties(o)?))
        .map_err(|e| e.to_string())?;
    // Iceberg: NaN count of each float leaf reached through structs (Parquet statistics leave NaN
    // out; leaves under lists and maps get no counts, as in Iceberg's own writers)
    let mut nans: Vec<Option<u64>> = cs
        .iter()
        .zip(&types)
        .flat_map(|(c, t)| crate::stats::leaf_list(&c.name, t))
        .map(|l| (!l.repeated && matches!(l.dtype, DType::Float32 | DType::Float64)).then_some(0))
        .collect();
    for part in rows.chunks(o.row_group_rows.max(1)) {
        let mut b = columnar::batch_as(plan, t, part, cols, &types, &plain)?;
        if o.flavor == Flavor::Iceberg {
            count_nans(&b, &mut nans);
            b = columnar::relabel(&b, &schema)?;
        }
        pw.write(&b).map_err(|e| e.to_string())?;
        pw.flush().map_err(|e| e.to_string())?;
    }
    let meta = pw.close().map_err(|e| e.to_string())?;
    Ok(match o.flavor {
        Flavor::Delta => Some(crate::stats::delta_stats(&meta, &cs, &types)),
        Flavor::Iceberg => Some(crate::stats::iceberg_stats(&meta, &cs, &types, &nans)),
        Flavor::Plain => None,
    })
}

/// Adds the NaN values of each float leaf of batch `b` to `nans` (one entry per Parquet leaf, None
/// for leaves not counted). Struct fields count only where every enclosing struct is valid.
fn count_nans(b: &arrow_array::RecordBatch, nans: &mut [Option<u64>]) {
    use arrow_array::Array;
    let mut leaf = 0usize;
    for a in b.columns() {
        let valid: Vec<bool> = (0..a.len()).map(|k| a.is_valid(k)).collect();
        nan_leaves(a.as_ref(), &valid, nans, &mut leaf);
    }
}

fn nan_leaves(
    a: &dyn arrow_array::Array,
    valid: &[bool],
    nans: &mut [Option<u64>],
    leaf: &mut usize,
) {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Float32Type, Float64Type};
    use arrow_array::Array;
    use arrow_schema::DataType;
    match a.data_type() {
        DataType::Struct(_) => {
            let s = a.as_struct();
            for c in s.columns() {
                let v: Vec<bool> = (0..c.len()).map(|k| valid[k] && c.is_valid(k)).collect();
                nan_leaves(c.as_ref(), &v, nans, leaf);
            }
        }
        DataType::List(f) | DataType::FixedSizeList(f, _) | DataType::Map(f, _) => {
            *leaf += leaf_count(f.data_type()); // not counted under lists and maps
        }
        DataType::Float32 => {
            let p = a.as_primitive::<Float32Type>();
            if let Some(n) = nans[*leaf].as_mut() {
                *n += (0..p.len())
                    .filter(|&k| valid[k] && p.value(k).is_nan())
                    .count() as u64;
            }
            *leaf += 1;
        }
        DataType::Float64 => {
            let p = a.as_primitive::<Float64Type>();
            if let Some(n) = nans[*leaf].as_mut() {
                *n += (0..p.len())
                    .filter(|&k| valid[k] && p.value(k).is_nan())
                    .count() as u64;
            }
            *leaf += 1;
        }
        _ => *leaf += 1,
    }
}

fn leaf_count(t: &arrow_schema::DataType) -> usize {
    use arrow_schema::DataType;
    match t {
        DataType::Struct(fs) => fs.iter().map(|f| leaf_count(f.data_type())).sum(),
        DataType::List(f) | DataType::FixedSizeList(f, _) | DataType::Map(f, _) => {
            leaf_count(f.data_type())
        }
        _ => 1,
    }
}

fn write_chunk(
    plan: &Plan,
    out: &Path,
    t: usize,
    k: u64,
    layout: Option<&Layout>,
    fmt: Format,
) -> Result<Vec<FileResult>, String> {
    let tab = &plan.tables[t];
    let (start, end) = tab.chunk_range(k);
    let folder = table_folder(&tab.name, layout);
    let file =
        |rel: String, partition: Vec<(String, Option<String>)>, rows: u64, (bytes, sha256)| {
            FileResult {
                table: tab.name.clone(),
                chunk: k,
                start,
                end,
                path: rel,
                bytes,
                sha256,
                rows,
                partition,
                stats: None,
            }
        };
    let layout = match layout {
        Some(l) if !(l.partition.is_empty() && l.sort.is_empty()) => l,
        _ => {
            let rel = format!("{folder}/part-{k:05}.{}", fmt.extension());
            let mut stats = None;
            let w = match fmt {
                Format::Csv => {
                    let mut buf = Vec::with_capacity(FLUSH_BYTES + (1 << 16));
                    write_file(out, &rel, |hw| {
                        write_rows(plan, t, start, end, &mut buf, |b| hw.write_all(b))
                            .map_err(|e| e.to_string())
                    })?
                }
                typed => {
                    let rows: Vec<u64> = (start..end.min(tab.rows)).collect();
                    let cols: Vec<usize> = (0..tab.columns.len()).collect();
                    write_file(out, &rel, |hw| {
                        write_typed(plan, t, &rows, &cols, typed, hw, &mut stats)
                    })?
                }
            };
            let mut f = file(rel, Vec::new(), end.min(tab.rows) - start, w);
            f.stats = stats;
            return Ok(vec![f]);
        }
    };
    let names: Vec<&str> = layout
        .partition
        .iter()
        .map(|&c| tab.columns[c].name.as_str())
        .collect();
    // (folder, sort keys, row, partition values) of every row, ordered by folder, keys, row
    type Keyed = (String, Vec<SortKey>, u64, Vec<Option<String>>);
    let mut rows: Vec<Keyed> = (start..end.min(tab.rows))
        .map(|r| {
            let w = tab.witness.get(&r);
            let part: Vec<Option<String>> = layout
                .partition
                .iter()
                .map(|&c| partition_text(&plan.value_in(t, r, c, w), tab.columns[c].ty))
                .collect();
            let keys = layout
                .sort
                .iter()
                .map(|&c| sort_key(&plan.value_in(t, r, c, w), tab.columns[c].ty))
                .collect();
            let dir = if names.is_empty() {
                String::new()
            } else {
                partition_dir(&names, &part)
            };
            (dir, keys, r, part)
        })
        .collect();
    rows.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| a.1.cmp(&b.1))
            .then(a.2.cmp(&b.2))
    });
    // folders that differ only in letter case would be one folder on case-insensitive file systems
    let mut seen: HashMap<String, &str> = HashMap::new();
    for (dir, ..) in &rows {
        if let Some(other) = seen.insert(dir.to_lowercase(), dir) {
            if other != dir {
                return Err(format!(
                    "layout: {}: partition folders {other} and {dir} differ only in letter case",
                    tab.name
                ));
            }
        }
    }
    // Iceberg data files keep their partition columns (readers need every required field)
    let keep_all = matches!(fmt, Format::Parquet(o) if o.flavor == Flavor::Iceberg);
    let cols: Vec<usize> = (0..tab.columns.len())
        .filter(|c| keep_all || !layout.partition.contains(c))
        .collect();
    let mut results = Vec::new();
    let mut i = 0;
    while i < rows.len() {
        let dir = &rows[i].0;
        let mut j = i + 1;
        while j < rows.len() && rows[j].0 == *dir {
            j += 1;
        }
        let rel = if dir.is_empty() {
            format!("{folder}/part-{k:05}.{}", fmt.extension())
        } else {
            let d = format!("{folder}/{dir}");
            fs::create_dir_all(out.join(&d)).map_err(|e| format!("{d}: {e}"))?;
            format!("{d}/part-{k:05}.{}", fmt.extension())
        };
        let group = &rows[i..j];
        let mut stats = None;
        let w = if fmt != Format::Csv {
            let rs: Vec<u64> = group.iter().map(|g| g.2).collect();
            write_file(out, &rel, |hw| {
                write_typed(plan, t, &rs, &cols, fmt, hw, &mut stats)
            })?
        } else {
            write_file(out, &rel, |sink| {
                let mut buf = Vec::with_capacity(FLUSH_BYTES + (1 << 16));
                let mut scratch = Vec::new();
                for (_, _, r, _) in group {
                    let wit = tab.witness.get(r);
                    for (n, &c) in cols.iter().enumerate() {
                        if n > 0 {
                            buf.push(b'|');
                        }
                        push_csv(
                            &mut buf,
                            &plan.value_in(t, *r, c, wit),
                            tab.columns[c].ty,
                            &mut scratch,
                        );
                    }
                    buf.push(b'\n');
                    if buf.len() >= FLUSH_BYTES {
                        sink.write_all(&buf).map_err(|e| e.to_string())?;
                        buf.clear();
                    }
                }
                if !buf.is_empty() {
                    sink.write_all(&buf).map_err(|e| e.to_string())?;
                }
                Ok(())
            })?
        };
        let part = names
            .iter()
            .map(|n| n.to_string())
            .zip(group[0].3.iter().cloned())
            .collect();
        let mut f = file(rel, part, (j - i) as u64, w);
        f.stats = stats;
        results.push(f);
        i = j;
    }
    Ok(results)
}

/// One journal line per finished chunk: its files.
fn journal_line(files: &[FileResult], table: &str, chunk: u64, start: u64, end: u64) -> String {
    let fs: Vec<serde_json::Value> = files
        .iter()
        .map(|f| {
            let mut v = serde_json::json!({"path": f.path, "bytes": f.bytes, "sha256": f.sha256, "rows": f.rows});
            if let Some(s) = &f.stats {
                v["stats"] = serde_json::Value::String(s.clone());
            }
            if !f.partition.is_empty() {
                v["partition"] = serde_json::Value::Array(
                    f.partition
                        .iter()
                        .map(|(n, x)| serde_json::json!([n, x]))
                        .collect(),
                );
            }
            v
        })
        .collect();
    let v = serde_json::json!({"table": table, "chunk": chunk, "start": start, "end": end, "files": fs});
    format!("{v}\n")
}

/// Writes the given chunks (table name, chunk number) under `out`, in parallel on `threads`
/// threads (all cores if None), with each table's layout (by table index; none: one file per
/// chunk in row order). With `journal`, appends one JSON line per completed chunk to it.
/// Results are in the order of `work`, a chunk's files ordered by folder.
///
/// With `sink`, `out` is a local staging folder: every file is uploaded to the sink under its
/// relative name once written, then removed from `out`; the journal is then an object name
/// prefix, and each chunk's journal line the object <journal>/<table folder>/<chunk:05>.json.
#[allow(clippy::too_many_arguments)]
pub fn generate_chunks(
    plan: &Plan,
    out: &Path,
    threads: Option<usize>,
    work: &[(String, u64)],
    layouts: &HashMap<usize, Layout>,
    journal: Option<&Path>,
    fmt: Format,
    sink: Option<&ObjectSink>,
) -> Result<Vec<FileResult>, String> {
    let mut idx = Vec::with_capacity(work.len());
    for (name, k) in work {
        let t = plan
            .table(name)
            .ok_or_else(|| format!("unknown table {name}"))?;
        if *k >= plan.tables[t].chunk_count {
            return Err(format!(
                "{name} has {} chunks, not chunk {k}",
                plan.tables[t].chunk_count
            ));
        }
        idx.push((t, *k));
    }
    let mut dirs: Vec<usize> = idx.iter().map(|&(t, _)| t).collect();
    dirs.sort_unstable();
    dirs.dedup();
    for t in dirs {
        let dir = out.join(table_folder(&plan.tables[t].name, layouts.get(&t)));
        fs::create_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    }
    let journal_prefix = journal.map(|p| p.to_string_lossy().into_owned());
    let journal = match journal {
        None => None,
        Some(_) if sink.is_some() => None,
        Some(p) => Some(Mutex::new(
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(p)
                .map_err(|e| format!("{}: {e}", p.display()))?,
        )),
    };
    let mut pool = rayon::ThreadPoolBuilder::new();
    if let Some(n) = threads {
        pool = pool.num_threads(n.max(1));
    }
    let pool = pool.build().map_err(|e| e.to_string())?;
    let results: Vec<Result<Vec<FileResult>, String>> = pool.install(|| {
        idx.par_iter()
            .map(|&(t, k)| {
                let files = write_chunk(plan, out, t, k, layouts.get(&t), fmt)?;
                if let Some(sk) = sink {
                    for f in &files {
                        let local = out.join(&f.path);
                        sk.put_file(&local, &f.path, &f.sha256)?;
                        fs::remove_file(&local).map_err(|e| format!("{}: {e}", local.display()))?;
                    }
                    if let Some(prefix) = &journal_prefix {
                        let (start, end) = plan.tables[t].chunk_range(k);
                        let line = journal_line(&files, &plan.tables[t].name, k, start, end);
                        let name =
                            format!("{prefix}/{}/{k:05}.json", table_dir(&plan.tables[t].name));
                        sk.put_bytes(&name, line.into_bytes())?;
                    }
                }
                if let Some(j) = &journal {
                    let (start, end) = plan.tables[t].chunk_range(k);
                    let line = journal_line(&files, &plan.tables[t].name, k, start, end);
                    let mut j = j.lock().map_err(|_| "journal lock poisoned".to_string())?;
                    j.write_all(line.as_bytes())
                        .and_then(|_| j.flush())
                        .map_err(|e| format!("journal: {e}"))?;
                }
                Ok(files)
            })
            .collect()
    });
    let mut all = Vec::new();
    for r in results {
        all.extend(r?);
    }
    Ok(all)
}

/// Writes every chunk of the given tables (all if None) under `out`, in parallel on `threads`
/// threads (all cores if None). Results are in table order, then chunk order.
pub fn generate(
    plan: &Plan,
    out: &Path,
    threads: Option<usize>,
    tables: Option<&[String]>,
) -> Result<Vec<FileResult>, String> {
    let selected: Vec<usize> = match tables {
        None => (0..plan.tables.len()).collect(),
        Some(names) => {
            let mut v = Vec::new();
            for n in names {
                v.push(plan.table(n).ok_or_else(|| format!("unknown table {n}"))?);
            }
            v.sort_unstable();
            v.dedup();
            v
        }
    };
    let work: Vec<(String, u64)> = selected
        .iter()
        .flat_map(|&t| {
            (0..plan.tables[t].chunk_count).map(move |k| (plan.tables[t].name.clone(), k))
        })
        .collect();
    generate_chunks(
        plan,
        out,
        threads,
        &work,
        &HashMap::new(),
        None,
        Format::Csv,
        None,
    )
}
