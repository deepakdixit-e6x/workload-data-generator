//! Python module `workload_engine._engine`: the Rust generator behind workload_engine.generate.

use std::path::Path;

use pyo3::exceptions::{PyOSError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

/// A plan read once, for any number of generate / csv_rows calls.
#[pyclass(frozen, module = "workload_engine._engine")]
struct Engine {
    plan: wdg_core::Plan,
}

type FileTuple = (String, u64, u64, u64, String, u64, String);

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
            .map(|f| (f.table, f.chunk, f.start, f.end, f.path, f.bytes, f.sha256))
            .collect())
    }

    /// Writes the given chunks ((table, chunk) pairs) under out_dir, each through a temporary
    /// file renamed into place; with `journal`, appends a JSON line per completed file to it.
    /// Returns one tuple per file, in the order of `work`.
    #[pyo3(signature = (out_dir, work, threads=None, journal=None))]
    fn generate_chunks(
        &self,
        py: Python<'_>,
        out_dir: &str,
        work: Vec<(String, u64)>,
        threads: Option<usize>,
        journal: Option<String>,
    ) -> PyResult<Vec<FileTuple>> {
        let out = Path::new(out_dir).to_path_buf();
        let res = py.allow_threads(|| {
            wdg_core::generate_chunks(
                &self.plan,
                &out,
                threads,
                &work,
                journal.as_deref().map(Path::new),
            )
        });
        let files = res.map_err(PyOSError::new_err)?;
        Ok(files
            .into_iter()
            .map(|f| (f.table, f.chunk, f.start, f.end, f.path, f.bytes, f.sha256))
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

#[pyfunction]
fn chunk_file(table: &str, chunk: u64) -> String {
    wdg_core::write::chunk_file(table, chunk)
}

#[pymodule]
fn _engine(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<Engine>()?;
    m.add_function(wrap_pyfunction!(chunk_file, m)?)?;
    m.add("VERSION", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}
