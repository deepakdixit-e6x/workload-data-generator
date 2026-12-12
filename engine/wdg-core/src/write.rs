//! Canonical CSV chunk files on local disk: <out>/<table>/part-<chunk:05>.csv.
//!
//! Each file is written as <file>.tmp and renamed into place once complete, so a chunk file that
//! exists under its final name is always whole. A journal (optional) gets one JSON line per
//! completed file, after its rename: a resumed run skips the chunks it lists.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use rayon::prelude::*;
use sha2::{Digest, Sha256};

use crate::plan::Plan;
use crate::render::push_csv;

const FLUSH_BYTES: usize = 1 << 20;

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

pub fn chunk_file(name: &str, k: u64) -> String {
    format!("{}/part-{k:05}.csv", table_dir(name))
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

fn write_chunk(plan: &Plan, out: &Path, t: usize, k: u64) -> Result<FileResult, String> {
    let tab = &plan.tables[t];
    let (start, end) = tab.chunk_range(k);
    let rel = chunk_file(&tab.name, k);
    let path: PathBuf = out.join(&rel);
    let tmp: PathBuf = out.join(temp_file(&rel));
    let written = (|| -> Result<(u64, String), String> {
        let mut f = File::create(&tmp).map_err(|e| format!("{}: {e}", tmp.display()))?;
        let mut h = Sha256::new();
        let mut bytes = 0u64;
        let mut buf = Vec::with_capacity(FLUSH_BYTES + (1 << 16));
        write_rows(plan, t, start, end, &mut buf, |b| {
            h.update(b);
            bytes += b.len() as u64;
            f.write_all(b)
        })
        .map_err(|e| format!("{}: {e}", tmp.display()))?;
        f.flush().map_err(|e| format!("{}: {e}", tmp.display()))?;
        Ok((
            bytes,
            h.finalize().iter().map(|b| format!("{b:02x}")).collect(),
        ))
    })();
    let (bytes, sha256) = match written {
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
    Ok(FileResult {
        table: tab.name.clone(),
        chunk: k,
        start,
        end,
        path: rel,
        bytes,
        sha256,
    })
}

fn journal_line(f: &FileResult) -> String {
    let v = serde_json::json!({
        "table": f.table,
        "chunk": f.chunk,
        "start": f.start,
        "end": f.end,
        "path": f.path,
        "bytes": f.bytes,
        "sha256": f.sha256,
    });
    format!("{v}\n")
}

/// Writes the given chunks (table name, chunk number) under `out`, in parallel on `threads`
/// threads (all cores if None). With `journal`, appends one JSON line per completed file to it.
/// Results are in the order of `work`.
pub fn generate_chunks(
    plan: &Plan,
    out: &Path,
    threads: Option<usize>,
    work: &[(String, u64)],
    journal: Option<&Path>,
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
        let dir = out.join(table_dir(&plan.tables[t].name));
        fs::create_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    }
    let journal = match journal {
        None => None,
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
    let results: Vec<Result<FileResult, String>> = pool.install(|| {
        idx.par_iter()
            .map(|&(t, k)| {
                let f = write_chunk(plan, out, t, k)?;
                if let Some(j) = &journal {
                    let mut j = j.lock().map_err(|_| "journal lock poisoned".to_string())?;
                    j.write_all(journal_line(&f).as_bytes())
                        .and_then(|_| j.flush())
                        .map_err(|e| format!("journal: {e}"))?;
                }
                Ok(f)
            })
            .collect()
    });
    results.into_iter().collect()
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
    generate_chunks(plan, out, threads, &work, None)
}
