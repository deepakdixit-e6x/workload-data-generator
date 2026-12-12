# workload-engine

Generates the data of a `plan.json` (from workload-planner): canonical CSV chunk files on local
disk. The generator is Rust (`engine/`), exposed to Python through PyO3; there is no command line.

```python
from workload_planner import Workload, plan
from workload_engine import generate, csv_rows

p = plan(Workload.from_sql("duckdb", ddl=["tpch/dss.ddl"], queries=["tpch/queries"]), seed=42, size="1GB")
m = generate(p, "out/tpch_1gb", threads=None)  # all cores; the bytes do not depend on threads
m.tables[0].files[
    0
]  # ChunkFile(chunk=0, start_row=0, end_row=..., path="nation/part-00000.csv", bytes=..., sha256=...)
csv_rows(p, "lineitem", 1_000_000, 1_000_010)  # any row range, without the rows before it
```

- `generate(plan, out_dir, *, threads=None, tables=None)` writes `<table>/part-<chunk:05>.csv` for
  every chunk of the plan (or of `tables`) and `manifest.json` (`workload_models.manifest`): rows,
  bytes and SHA-256 per file. Table names outside `[A-Za-z0-9._-]` are %-encoded in folder names.
- `generate(..., shard=(k, n))` writes only shard k of n, for n processes or machines sharing one
  output folder: chunk i of the plan (every chunk of every table, in plan order) belongs to shard
  i mod n (`shard_chunks(plan, (k, n))` lists them). Each shard writes
  `manifest.shard-<k>-of-<n>.json`; `merge_shards(plan, out_dir, n)` joins them into
  `manifest.json`, equal to the manifest of one unsharded run. Files do not depend on sharding.
- Every chunk file is written as `<file>.tmp` and renamed when complete, so a file under its final
  name is always whole. While a run is going, `.progress[.shard-<k>-of-<n>].jsonl` lists the
  finished files. `generate(..., resume=True)` skips the chunks a run of the same plan and shard
  finished (from that list or the manifest, if the file is there with the recorded size) and
  writes the rest; the result equals an uninterrupted run. After a power loss, rerun without
  `resume` (a file may have its size but not its bytes).
- `generate(..., layout={table: {"partition_by": [columns], "sort_by": [columns]}})` lays files
  out Hive-style: `<table>/<column>=<value>/.../part-<chunk:05>.csv`, one file per chunk and
  partition value. Partition columns are left out of the files (their values are in the folder
  names and in the manifest's `partition`); null and the empty string go to
  `__HIVE_DEFAULT_PARTITION__`; `"#%'*/:=?\{[]^`, control characters and DEL are written as
  `%XX`. Rows inside each file are ordered by `sort_by` (nulls first; numbers, dates and times by
  value, texts bytewise), then by row number. Tables not in `layout` use their DDL partition
  columns (`PARTITIONED BY`), if any; give `{"partition_by": []}` to turn that off. Partition
  values that differ only in letter case are refused (one folder on macOS and Windows). Layout
  never changes values; `verify_data` loads laid-out folders.
- `plan` is a `PlanResult`, a `workload_models.plan.Plan`, plan.json as a dict, or a plan.json path.
  Plans of another major format are refused.
- Values are defined by `docs/design/generator-semantics.md` and are byte-identical to the Python
  reference (`workload_planner.generate.ReferenceGenerator`); tests check both against frozen
  vectors.

CSV: `|` delimiter, no header, `\n` line ends, null as an empty field and the empty string as `""`.
When loading, keep `""` apart from null (DuckDB: `allow_quoted_nulls=false`).

Build: `uv sync` builds the extension with maturin (needs a Rust toolchain). Rust tests:
`cargo test --manifest-path engine/Cargo.toml`.
