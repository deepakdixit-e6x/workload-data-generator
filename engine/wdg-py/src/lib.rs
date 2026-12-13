//! Python module `workload_engine._engine`: the Rust generator behind workload_engine.generate.

use std::collections::HashMap;
use std::path::Path;

use pyo3::exceptions::{PyOSError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

/// A plan read once, for any number of generate / csv_rows calls.
#[pyclass(frozen, module = "workload_engine._engine")]
struct Engine {
    plan: wdg_core::Plan,
}

/// An object-store folder (s3://, gs://, az://, abfs[s]://), credentials from the environment.
#[pyclass(frozen, module = "workload_engine._engine")]
struct ObjectStore {
    sink: wdg_core::ObjectSink,
}

#[pymethods]
impl ObjectStore {
    #[new]
    #[pyo3(signature = (url, part_size=None))]
    fn new(url: &str, part_size: Option<usize>) -> PyResult<Self> {
        let sink = wdg_core::ObjectSink::open(url, part_size).map_err(PyValueError::new_err)?;
        Ok(ObjectStore { sink })
    }

    /// The URL without credentials, query or fragment.
    #[getter]
    fn location(&self) -> String {
        self.sink.location().to_string()
    }

    fn put_file(&self, py: Python<'_>, local: &str, name: &str, sha256: &str) -> PyResult<()> {
        py.allow_threads(|| self.sink.put_file(Path::new(local), name, sha256))
            .map_err(PyOSError::new_err)
    }

    fn put(&self, py: Python<'_>, name: &str, data: Vec<u8>) -> PyResult<()> {
        py.allow_threads(|| self.sink.put_bytes(name, data))
            .map_err(PyOSError::new_err)
    }

    /// The object's bytes, or None if there is none.
    fn get<'py>(&self, py: Python<'py>, name: &str) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let got = py
            .allow_threads(|| self.sink.get(name))
            .map_err(PyOSError::new_err)?;
        Ok(got.map(|b| PyBytes::new(py, &b)))
    }

    /// (size, SHA-256 recorded at upload or None), or None if there is no such object.
    fn head(&self, py: Python<'_>, name: &str) -> PyResult<Option<(u64, Option<String>)>> {
        py.allow_threads(|| self.sink.head(name))
            .map_err(PyOSError::new_err)
    }

    /// Sorted names of the objects under a prefix (a folder name).
    fn list(&self, py: Python<'_>, prefix: &str) -> PyResult<Vec<String>> {
        py.allow_threads(|| self.sink.list(prefix))
            .map_err(PyOSError::new_err)
    }

    fn delete(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        py.allow_threads(|| self.sink.delete(name))
            .map_err(PyOSError::new_err)
    }
}

/// (partition columns, sort columns) of a table.
type ColumnLists = (Vec<String>, Vec<String>);

type FileTuple = (
    String,
    u64,
    u64,
    u64,
    String,
    u64,
    String,
    Vec<(String, Option<String>)>,
    u64,
    Option<String>,
);

#[pymethods]
impl Engine {
    #[new]
    fn new(plan_json: &str) -> PyResult<Self> {
        let plan = wdg_core::Plan::from_json(plan_json).map_err(PyValueError::new_err)?;
        Ok(Engine { plan })
    }

    /// Writes every chunk of `tables` (all if None) under out_dir; returns one tuple per file:
    /// (table, chunk, start row, end row, relative path, bytes, sha256).
    #[pyo3(signature = (out_dir, threads=None, tables=None))]
    fn generate(
        &self,
        py: Python<'_>,
        out_dir: &str,
        threads: Option<usize>,
        tables: Option<Vec<String>>,
    ) -> PyResult<Vec<FileTuple>> {
        let out = Path::new(out_dir).to_path_buf();
        let res =
            py.allow_threads(|| wdg_core::generate(&self.plan, &out, threads, tables.as_deref()));
        let files = res.map_err(PyOSError::new_err)?;
        Ok(files
            .into_iter()
            .map(|f| {
                (
                    f.table,
                    f.chunk,
                    f.start,
                    f.end,
                    f.path,
                    f.bytes,
                    f.sha256,
                    f.partition,
                    f.rows,
                    f.stats,
                )
            })
            .collect())
    }

    /// Writes the given chunks ((table, chunk) pairs) under out_dir, each file through a
    /// temporary file renamed into place, with `layouts`: table -> (partition columns, sort
    /// columns). With `journal`, appends a JSON line per completed chunk to it. Returns one tuple
    /// per file, in the order of `work`. With `store`, out_dir is a staging folder: each file is
    /// uploaded once written and removed, and `journal` is an object name prefix (one object per
    /// chunk).
    /// `format`: "csv", "parquet", "arrow" or "avro"; `compression` (zstd at `compression_level`
    /// for Parquet), `row_group_rows`: rows per Parquet row group, Arrow batch or Avro block.
    #[pyo3(signature = (out_dir, work, threads=None, layouts=None, journal=None, format="csv", compression="zstd", compression_level=None, row_group_rows=None, store=None, table_format=None, folders=None))]
    #[allow(clippy::too_many_arguments)]
    fn generate_chunks(
        &self,
        py: Python<'_>,
        out_dir: &str,
        work: Vec<(String, u64)>,
        threads: Option<usize>,
        layouts: Option<HashMap<String, ColumnLists>>,
        journal: Option<String>,
        format: &str,
        compression: &str,
        compression_level: Option<i32>,
        row_group_rows: Option<usize>,
        store: Option<PyRef<'_, ObjectStore>>,
        table_format: Option<&str>,
        folders: Option<HashMap<String, String>>,
    ) -> PyResult<Vec<FileTuple>> {
        let mut fmt = output_format(format, compression, compression_level, row_group_rows)?;
        if let Some(tf) = table_format {
            let wdg_core::Format::Parquet(o) = &mut fmt else {
                return Err(PyValueError::new_err("table formats take Parquet files"));
            };
            o.flavor = match tf {
                "iceberg" => wdg_core::Flavor::Iceberg,
                "delta" => wdg_core::Flavor::Delta,
                other => {
                    return Err(PyValueError::new_err(format!(
                        "unknown table format {other:?}"
                    )))
                }
            };
        }
        let mut by_index = HashMap::new();
        for (table, (partition, sort)) in layouts.unwrap_or_default() {
            let t = self
                .plan
                .table(&table)
                .ok_or_else(|| PyValueError::new_err(format!("unknown table {table}")))?;
            let col = |name: &String| {
                self.plan.tables[t]
                    .columns
                    .iter()
                    .position(|c| &c.name == name)
                    .ok_or_else(|| PyValueError::new_err(format!("{table} has no column {name}")))
            };
            let layout = wdg_core::Layout {
                partition: partition.iter().map(col).collect::<PyResult<_>>()?,
                sort: sort.iter().map(col).collect::<PyResult<_>>()?,
                folder: None,
            };
            by_index.insert(t, layout);
        }
        // `folders`: table -> folder relative to out_dir, instead of the table's name
        for (table, folder) in folders.unwrap_or_default() {
            let t = self
                .plan
                .table(&table)
                .ok_or_else(|| PyValueError::new_err(format!("unknown table {table}")))?;
            let ok = !folder.is_empty()
                && folder
                    .split('/')
                    .all(|p| !p.is_empty() && p != "." && p != "..")
                && !folder.contains('\\');
            if !ok {
                return Err(PyValueError::new_err(format!(
                    "bad folder {folder:?} for {table}"
                )));
            }
            by_index.entry(t).or_default().folder = Some(folder);
        }
        let out = Path::new(out_dir).to_path_buf();
        let sink = store.as_ref().map(|s| &s.sink);
        let res = py.allow_threads(|| {
            wdg_core::generate_chunks(
                &self.plan,
                &out,
                threads,
                &work,
                &by_index,
                journal.as_deref().map(Path::new),
                fmt,
                sink,
            )
        });
        // a layout the data cannot take is the caller's error; anything else is the file system's
        let files = res.map_err(|e| match e.strip_prefix("layout: ") {
            Some(m) => PyValueError::new_err(m.to_string()),
            None => PyOSError::new_err(e),
        })?;
        Ok(files
            .into_iter()
            .map(|f| {
                (
                    f.table,
                    f.chunk,
                    f.start,
                    f.end,
                    f.path,
                    f.bytes,
                    f.sha256,
                    f.partition,
                    f.rows,
                    f.stats,
                )
            })
            .collect())
    }

    /// Canonical CSV of rows [start, end) of a table.
    fn csv_rows<'py>(
        &self,
        py: Python<'py>,
        table: &str,
        start: u64,
        end: u64,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let t = self
            .plan
            .table(table)
            .ok_or_else(|| PyValueError::new_err(format!("unknown table {table}")))?;
        let data = py.allow_threads(|| wdg_core::csv_rows(&self.plan, t, start, end));
        Ok(PyBytes::new(py, &data))
    }

    /// (table name, rows, rows per chunk, chunk count) of every table, in plan order.
    fn tables(&self) -> Vec<(String, u64, u64, u64)> {
        self.plan
            .tables
            .iter()
            .map(|t| (t.name.clone(), t.rows, t.rows_per_chunk, t.chunk_count))
            .collect()
    }
}

/// Rows per Arrow record batch and per Avro block, unless given.
const DEFAULT_BATCH_ROWS: usize = 65_536;

/// The output format named by the Python API's arguments: `rows` is rows per Parquet row group,
/// Arrow record batch or Avro block.
fn output_format(
    format: &str,
    compression: &str,
    level: Option<i32>,
    rows: Option<usize>,
) -> PyResult<wdg_core::Format> {
    use wdg_core::Compression as C;
    let bad = |m: String| Err(PyValueError::new_err(m));
    if rows == Some(0) {
        return bad("rows per row group, batch or block must be positive".into());
    }
    let comp = match (compression, level) {
        ("zstd", l) => {
            let l = l.unwrap_or(wdg_core::write::DEFAULT_ZSTD_LEVEL);
            if !(1..=22).contains(&l) {
                return bad("zstd level must be 1..22".into());
            }
            C::Zstd(l)
        }
        (c, Some(_)) => return bad(format!("{c} takes no compression level")),
        ("snappy", None) => C::Snappy,
        ("deflate", None) => C::Deflate,
        ("lz4", None) => C::Lz4,
        ("none", None) => C::None,
        (c, None) => return bad(format!("unknown compression {c:?}")),
    };
    let allowed: &[&str] = match format {
        "csv" => return Ok(wdg_core::Format::Csv),
        "parquet" => &["zstd", "snappy", "none"],
        "arrow" => &["zstd", "lz4", "none"],
        "avro" => &["deflate", "snappy", "zstd", "none"],
        other => {
            return bad(format!(
                "unknown format {other:?}: csv, parquet, arrow or avro"
            ))
        }
    };
    if !allowed.contains(&compression) {
        return bad(format!(
            "{format} takes compression {}, not {compression}",
            allowed.join(", ")
        ));
    }
    if format != "parquet" && level.is_some() {
        return bad(format!("{format} takes no compression level"));
    }
    Ok(match format {
        "parquet" => wdg_core::Format::Parquet(wdg_core::ParquetOptions {
            compression: comp,
            row_group_rows: rows.unwrap_or(wdg_core::write::DEFAULT_ROW_GROUP_ROWS),
            flavor: wdg_core::Flavor::Plain,
        }),
        "arrow" => wdg_core::Format::Arrow(wdg_core::TypedOptions {
            compression: comp,
            rows: rows.unwrap_or(DEFAULT_BATCH_ROWS),
        }),
        _ => wdg_core::Format::Avro(wdg_core::TypedOptions {
            compression: comp,
            rows: rows.unwrap_or(DEFAULT_BATCH_ROWS),
        }),
    })
}

/// Folder name of a table (bytes outside [A-Za-z0-9._-] as %XX), as chunk files use it.
#[pyfunction]
fn table_dir(name: &str) -> String {
    wdg_core::write::table_dir(name)
}

#[pyfunction]
#[pyo3(signature = (table, chunk, format="csv"))]
fn chunk_file(table: &str, chunk: u64, format: &str) -> PyResult<String> {
    let c = if format == "avro" { "deflate" } else { "none" };
    let f = output_format(
        format,
        if format == "parquet" { "zstd" } else { c },
        None,
        None,
    )?;
    Ok(wdg_core::write::chunk_file_as(table, chunk, f))
}

#[pymodule]
fn _engine(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Engine>()?;
    m.add_class::<ObjectStore>()?;
    m.add_function(wrap_pyfunction!(chunk_file, m)?)?;
    m.add_function(wrap_pyfunction!(table_dir, m)?)?;
    m.add("VERSION", env!("CARGO_PKG_VERSION"))?;
    m.add("CREATED_BY", wdg_core::write::created_by())?;
    m.add("DEFAULT_ZSTD_LEVEL", wdg_core::write::DEFAULT_ZSTD_LEVEL)?;
    m.add(
        "DEFAULT_ROW_GROUP_ROWS",
        wdg_core::write::DEFAULT_ROW_GROUP_ROWS,
    )?;
    m.add("DEFAULT_BATCH_ROWS", DEFAULT_BATCH_ROWS)?;
    Ok(())
}
