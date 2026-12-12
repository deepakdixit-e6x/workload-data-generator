//! Canonical CSV chunk files on local disk: <out>/<table>/part-<chunk:05>.csv.
//!
//! Each file is written as <file>.tmp and renamed into place once complete, so a chunk file that
//! exists under its final name is always whole. A journal (optional) gets one JSON line per
//! completed file, after its rename: a resumed run skips the chunks it lists.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use rayon::prelude::*;
use sha2::{Digest, Sha256};

use crate::layout::{partition_dir, partition_text, sort_key, Layout, SortKey};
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

/// Writes `fill`'s bytes to <rel>.tmp under `out`, then renames it to <rel>; returns (bytes, sha256).
fn write_file<F>(out: &Path, rel: &str, fill: F) -> Result<(u64, String), String>
where
    F: FnOnce(&mut dyn FnMut(&[u8]) -> std::io::Result<()>) -> std::io::Result<()>,
{
    let path: PathBuf = out.join(rel);
    let tmp: PathBuf = out.join(temp_file(rel));
    let written = (|| -> Result<(u64, String), String> {
        let mut f = File::create(&tmp).map_err(|e| format!("{}: {e}", tmp.display()))?;
        let mut h = Sha256::new();
        let mut bytes = 0u64;
        fill(&mut |b: &[u8]| {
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

fn write_chunk(
    plan: &Plan,
    out: &Path,
    t: usize,
    k: u64,
    layout: Option<&Layout>,
) -> Result<Vec<FileResult>, String> {
    let tab = &plan.tables[t];
    let (start, end) = tab.chunk_range(k);
    let file =
        |rel: String, partition: Vec<(String, Option<String>)>, (bytes, sha256)| FileResult {
            table: tab.name.clone(),
            chunk: k,
            start,
            end,
            path: rel,
            bytes,
            sha256,
            partition,
        };
    let layout = match layout {
        Some(l) if !(l.partition.is_empty() && l.sort.is_empty()) => l,
        _ => {
            let rel = chunk_file(&tab.name, k);
            let mut buf = Vec::with_capacity(FLUSH_BYTES + (1 << 16));
            let w = write_file(out, &rel, |sink| {
                write_rows(plan, t, start, end, &mut buf, sink)
            })?;
            return Ok(vec![file(rel, Vec::new(), w)]);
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
    let cols: Vec<usize> = (0..tab.columns.len())
        .filter(|c| !layout.partition.contains(c))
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
            chunk_file(&tab.name, k)
        } else {
            let d = format!("{}/{dir}", table_dir(&tab.name));
            fs::create_dir_all(out.join(&d)).map_err(|e| format!("{d}: {e}"))?;
            format!("{d}/part-{k:05}.csv")
        };
        let group = &rows[i..j];
        let w = write_file(out, &rel, |sink| {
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
                    sink(&buf)?;
                    buf.clear();
                }
            }
            if !buf.is_empty() {
                sink(&buf)?;
            }
            Ok(())
        })?;
        let part = names
            .iter()
            .map(|n| n.to_string())
            .zip(group[0].3.iter().cloned())
            .collect();
        results.push(file(rel, part, w));
        i = j;
    }
    Ok(results)
}

/// One journal line per finished chunk: its files.
fn journal_line(files: &[FileResult], table: &str, chunk: u64, start: u64, end: u64) -> String {
    let fs: Vec<serde_json::Value> = files
        .iter()
        .map(|f| {
            let mut v = serde_json::json!({"path": f.path, "bytes": f.bytes, "sha256": f.sha256});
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
pub fn generate_chunks(
    plan: &Plan,
    out: &Path,
    threads: Option<usize>,
    work: &[(String, u64)],
    layouts: &HashMap<usize, Layout>,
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
    let results: Vec<Result<Vec<FileResult>, String>> = pool.install(|| {
        idx.par_iter()
            .map(|&(t, k)| {
                let files = write_chunk(plan, out, t, k, layouts.get(&t))?;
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
    generate_chunks(plan, out, threads, &work, &HashMap::new(), None)
}
