# workload-engine

Generates the data of a `plan.json` (from workload-planner): chunk files on local disk, in
canonical CSV, Parquet, Arrow IPC or Avro. The generator is Rust (`engine/`), exposed to Python through PyO3; there is no command line.

```python
from workload_planner import Workload, plan
from workload_engine import generate, csv_rows

p = plan(Workload.from_sql("duckdb", ddl=["tpch/dss.ddl"], queries=["tpch/queries"]), seed=42, size="1GB")
m = generate(p, "out/tpch_1gb", threads=None)  # all cores; the bytes do not depend on threads
m.tables[0].files[
    0
]  # ChunkFile(chunk=0, start_row=0, end_row=..., path="nation/part-00000.csv", bytes=..., sha256=...)
csv_rows(p, "lineitem", 1_000_000, 1_000_010)  # any row range, without the rows before it
generate(p, "out/tpch_1gb_pq", format="parquet")  # same values, typed; zstd level 3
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
  never changes values; `verify_data` loads laid-out folders, CSV or Parquet.
- `generate(..., format="parquet", compression="zstd", compression_level=3,
  row_group_rows=1_048_576)` writes the same values as Parquet (`<table>/part-<chunk:05>.parquet`;
  compression `zstd` (levels 1..22), `snappy` or `none`). Files are byte-identical for any thread
  count. Types, determinism and what each plan type becomes: `docs/design/output-formats.md`.
  The manifest records the format and options (`data_format`, `parquet`); `planned_bytes` stay in
  canonical CSV bytes (the size target), `bytes` are what was written. Lists, maps and structs
  are native nested Parquet columns.
- `generate(..., format="arrow", compression="none", batch_rows=65_536)` writes Arrow IPC files
  (Feather v2, `.arrow`; compression `none`, `zstd` or `lz4`); `format="avro"` writes Avro
  object container files (`.avro`; compression `deflate` (default), `snappy`, `zstd` or `none`).
  Same values, byte-identical for any thread count. Avro type mapping (uint64 as decimal(20,0),
  map keys as text, names limited to letters, digits and `_`) and its fixed sync markers:
  `docs/design/output-formats.md`. `verify_data` reads CSV and Parquet only.
- `plan` is a `PlanResult`, a `workload_models.plan.Plan`, plan.json as a dict, or a plan.json path.
  Plans of another major format are refused.
- Values are defined by `docs/design/generator-semantics.md` and are byte-identical to the Python
  reference (`workload_planner.generate.ReferenceGenerator`); tests check both against frozen
  vectors.

CSV: `|` delimiter, no header, `\n` line ends, null as an empty field and the empty string as `""`.
When loading, keep `""` apart from null (DuckDB: `allow_quoted_nulls=false`).

Build: `uv sync` builds the extension with maturin (needs a Rust toolchain). Rust tests:
`cargo test --manifest-path engine/Cargo.toml`.

## Wheels

Test build 0.1.0rc1 is available as a container image and as wheels on a GitHub pre-release:
[docs/ext/container-and-wheels.md](../../docs/ext/container-and-wheels.md). The image is built from
the repository's `Dockerfile`.

The engine ships as one binary wheel per platform. Each wheel is `abi3` (tag `cp312-abi3`), so the
same file works on CPython 3.12 and every later version. Supported platforms:

| Platform | Rust target | Wheel tag |
|---|---|---|
| macOS, Apple silicon | `aarch64-apple-darwin` | `macosx_11_0_arm64` |
| macOS, Intel | `x86_64-apple-darwin` | `macosx_10_12_x86_64` |
| Linux x86_64 (glibc 2.28+) | `x86_64-unknown-linux-gnu` | `manylinux_2_28_x86_64` |
| Linux aarch64 (glibc 2.28+) | `aarch64-unknown-linux-gnu` | `manylinux_2_28_aarch64` |

Versions: the wheel, `workload_engine.__version__`, `workload_engine.ENGINE_VERSION` and the
`engine_version` in every `manifest.json` are the same number. It is set twice, in
`engine/Cargo.toml` (`[workspace.package] version`) and in this `pyproject.toml`; a test checks
that they agree.

Build a wheel for this machine, with the source archive, into `dist/` (from the repository root):

```sh
uv build --package workload-engine --out-dir dist
```

Build for each platform from `packages/workload-engine` (checked on macOS arm64: all four wheels
build; the Linux wheels were not run there). Another macOS architecture needs the Xcode command
line tools:

```sh
cd packages/workload-engine
rustup target add x86_64-apple-darwin aarch64-apple-darwin
uvx maturin build --release --target aarch64-apple-darwin --out ../../dist
uvx maturin build --release --target x86_64-apple-darwin --out ../../dist
```

Linux wheels, from macOS or Linux, with zig as the cross linker:

```sh
cd packages/workload-engine
rustup target add x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu
uvx --with ziglang maturin build --release --target x86_64-unknown-linux-gnu --manylinux 2_28 --zig --out ../../dist
uvx --with ziglang maturin build --release --target aarch64-unknown-linux-gnu --manylinux 2_28 --zig --out ../../dist
```

The wheel needs `workload-models`. Until the packages are published, install both from local
files:

```sh
uv build --package workload-models --out-dir dist
python3.12 -m venv /tmp/wdg-venv
/tmp/wdg-venv/bin/pip install --find-links dist workload-engine  # picks this platform's wheel
/tmp/wdg-venv/bin/python -c "import workload_engine; print(workload_engine.__version__)"
```

Publishing is not set up: no wheel is uploaded anywhere.

## Object stores

`generate(plan, "s3://bucket/prefix")` (also `gs://`, `az://`, `abfs[s]://`) uploads every file
once written (multipart above `part_size`, default 16 MiB; at most `upload_requests` requests in
flight, default 8, each with a `request_timeout` of 600 s), writes the manifest last, and records
the URL without credentials as `location`. Credentials come from the environment only.
`resume=True` skips objects whose size and recorded SHA-256 match; shards and `merge_shards` work
across processes. `download(url, local_dir)` copies the output back (checking hashes), table
metadata and catalog file included, for `verify_data`; `relocate_tables(plan, local_dir)` then
points a copied output's Iceberg tables at its new folder for Iceberg readers. Details: `docs/design/sinks.md`.

## Table formats

Parquet output is written once; Iceberg and Delta metadata are added over the same files, without
rewriting them (local folder or object-store URL):

```python
m = generate(plan, out, format="parquet")
add_table_metadata(plan, out, "iceberg")  # <table>/metadata/ + catalog.db
add_table_metadata(plan, out, "delta")  # <table>/_delta_log/
```

`generate(..., format="parquet", table_format="iceberg" | "delta")` does both steps. Each Iceberg
table is an Iceberg v2 table in its Parquet folder `<table>/` (`metadata/v1.metadata.json`,
`version-hint.text`, Avro manifests; identity partition spec from the layout), its namespace the
table's schema in the plan. `catalog.db` is a SQLite file with the tables of Iceberg's JDBC
catalog, which pyiceberg reads:

```python
from pyiceberg.catalog.sql import SqlCatalog

cat = SqlCatalog("wdg", uri="sqlite:///out/catalog.db", warehouse="file:///abs/path/out")
cat.load_table(("default", "lineitem")).scan().to_arrow()
```

Iceberg's Java `JdbcCatalog` (what Spark's `type=jdbc` uses) reads it too; that check is opt-in
(`WDG_TEST_JAVA_ICEBERG=1`, needs `java` and `mvn`).
`catalog_name` (default `"wdg"`) and `catalog_file` (default `"catalog.db"`) change it;
`iceberg_catalog=None` leaves it out. Fixed timestamps, seed-derived ids, the catalog schema and
which readers are tested: `docs/design/table-formats.md`.
`register_statements(out, engine, catalog=...)` returns the SQL that registers every generated
Iceberg table in an existing Spark, Trino or Snowflake catalog (Delta: Spark, Trino and Databricks
Unity Catalog), schemas first; identifiers are quoted per dialect with sqlglot and nothing is run.
`register_requests(out, "glue" | "rest")` returns the matching API requests instead: AWS Glue
`create_database`/`create_table` arguments for boto3 (Iceberg or Delta), or Iceberg REST catalog
namespace and `register` requests (method, path, JSON body). Unity Catalog cannot register an
existing Iceberg table (`register.UNITY_ICEBERG` says why). Customer page:
`docs/ext/registering-tables.md`.

Delta adds `<table>/_delta_log/00000000000000000000.json` (protocol, metaData, add actions with
numRecords, nullCount and min/max statistics). With both formats, `register_statements` and
`register_requests` take `table_format=` to choose one.
