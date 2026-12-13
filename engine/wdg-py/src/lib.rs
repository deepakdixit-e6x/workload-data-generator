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
                )
            })
            .collect())
    }

    /// Writes the given chunks ((table, chunk) pairs) under out_dir, each file through a
    /// temporary file renamed into place, with `layouts`: table -> (partition columns, sort
    /// columns). With `journal`, appends a JSON line per completed chunk to it. Returns one tuple
    /// per file, in the order of `work`.
    /// `format`: "csv" or "parquet"; Parquet: `compression` "zstd" (at `compression_level`),
    /// "snappy" or "none", `row_group_rows` rows per row group.
    #[pyo3(signature = (out_dir, work, threads=None, layouts=None, journal=None, format="csv", compression="zstd", compression_level=None, row_group_rows=None))]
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
    ) -> PyResult<Vec<FileTuple>> {
        let fmt = output_format(format, compression, compression_level, row_group_rows)?;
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
            };
            by_index.insert(t, layout);
        }
        let out = Path::new(out_dir).to_path_buf();
        let res = py.allow_threads(|| {
            wdg_core::generate_chunks(
                &self.plan,
                &out,
                threads,
                &work,
                &by_index,
                journal.as_deref().map(Path::new),
                fmt,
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

/// The output format named by the Python API's arguments.
fn output_format(
    format: &str,
    compression: &str,
    level: Option<i32>,
    row_group_rows: Option<usize>,
) -> PyResult<wdg_core::Format> {
    match format {
        "csv" => Ok(wdg_core::Format::Csv),
        "parquet" => {
            let compression = match (compression, level) {
                ("zstd", l) => {
                    let l = l.unwrap_or(wdg_core::write::DEFAULT_ZSTD_LEVEL);
                    if !(1..=22).contains(&l) {
                        return Err(PyValueError::new_err("zstd level must be 1..22"));
                    }
                    wdg_core::Compression::Zstd(l)
                }
                ("snappy", None) => wdg_core::Compression::Snappy,
                ("none", None) => wdg_core::Compression::None,
                (c, Some(_)) if c == "snappy" || c == "none" => {
                    return Err(PyValueError::new_err(format!(
                        "{c} takes no compression level"
                    )))
                }
                (c, _) => {
                    return Err(PyValueError::new_err(format!(
                        "unknown compression {c:?}: zstd, snappy or none"
                    )))
                }
            };
            let row_group_rows = row_group_rows.unwrap_or(wdg_core::write::DEFAULT_ROW_GROUP_ROWS);
            if row_group_rows == 0 {
                return Err(PyValueError::new_err("row_group_rows must be positive"));
            }
            Ok(wdg_core::Format::Parquet(wdg_core::ParquetOptions {
                compression,
                row_group_rows,
            }))
        }
        other => Err(PyValueError::new_err(format!(
            "unknown format {other:?}: csv or parquet"
        ))),
    }
}

#[pyfunction]
#[pyo3(signature = (table, chunk, format="csv"))]
fn chunk_file(table: &str, chunk: u64, format: &str) -> PyResult<String> {
    let f = output_format(format, "zstd", None, None)?;
    Ok(wdg_core::write::chunk_file_as(table, chunk, f))
}

#[pymodule]
fn _engine(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Engine>()?;
    m.add_function(wrap_pyfunction!(chunk_file, m)?)?;
    m.add("VERSION", env!("CARGO_PKG_VERSION"))?;
    m.add("CREATED_BY", wdg_core::write::created_by())?;
    m.add("DEFAULT_ZSTD_LEVEL", wdg_core::write::DEFAULT_ZSTD_LEVEL)?;
    m.add(
        "DEFAULT_ROW_GROUP_ROWS",
        wdg_core::write::DEFAULT_ROW_GROUP_ROWS,
    )?;
    Ok(())
}
