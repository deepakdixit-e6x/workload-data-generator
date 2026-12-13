# Table formats: Iceberg and Delta

Parquet output is written once and can then be made an Iceberg table, a Delta table, or both,
without rewriting a data file (decision 0003):

```python
m = generate(plan, out, format="parquet")              # local folder or s3:// gs:// az:// URL
add_table_metadata(plan, out, "iceberg")              # <table>/metadata/ + catalog.db
add_table_metadata(plan, out, "delta")                # <table>/_delta_log/
```

`generate(plan, out, format="parquet", table_format=...)` is generate, then
`add_table_metadata` (by `merge_shards` for a sharded run): the same result as the two calls.

Every Parquet file is in the one type mapping that plain Parquet, Iceberg and Delta readers take,
with Iceberg field ids, and without its partition columns (Hive convention; `output-formats.md`).
While writing, the engine records each file's `rows`, `iceberg_stats` (the Iceberg manifest
entry's metrics) and `delta_stats` (the Delta add action's statistics) in the manifest (format
1.11). `add_table_metadata(plan, out, table_format, *, iceberg_catalog="sqlite",
catalog_name=None, catalog_file=None)` reads `manifest.json` (local or object store), checks it
was generated from `plan`, builds the format's metadata from those records alone, writes it
through the sink, and rewrites `manifest.json` with:

- `table_formats`: the formats added, sorted (`table_format`, one format, is the pre-1.11 field);
- `metadata_files`: every table-format file with its size and SHA-256 (table metadata, manifest
  lists, manifests, Delta logs, then the catalog file), sorted by path; adding a format replaces
  that format's files and keeps the other's. `download` copies them and `verify_data` checks them;
- for Iceberg, each table's `iceberg` (namespace, name, folder) and `iceberg_catalog`.

Calling it again gives the same files and manifest. `relocate_tables(plan, folder)` writes every
format's metadata again for another local folder (a copy). Output written before 1.11 with a table
format has no per-file statistics for the other format: generate it again.

Layout (the data files are where plain Parquet output puts them):

```
manifest.json
catalog.db                                       SQLite catalog (Iceberg; below)
<table>/part-00000.parquet ...                   data files (Hive folders <col>=<value>/ when partitioned)
<table>/metadata/v1.metadata.json                Iceberg table metadata (one snapshot, "append")
<table>/metadata/version-hint.text               "1"
<table>/metadata/snap-<id>-1-<uuid>.avro         Iceberg manifest list
<table>/metadata/<uuid>-m0.avro                  Iceberg manifest (every data file, partition values, row count)
<table>/_delta_log/00000000000000000000.json     Delta log
```

Determinism: data files are byte-identical for a given plan and options, whatever metadata is
added. Metadata is too, for a given output location. Iceberg metadata holds absolute paths, so it
changes with the folder; the Delta log holds relative paths. No wall clock is used: every
commit/snapshot time is the constant `TIMESTAMP_MS` = 1767225600000 (2026-01-01T00:00:00Z), and
ids (snapshot id, table uuid) come from SHA-256 of the plan seed and the table name.

## Iceberg (`table_format="iceberg"`)

Each table is an Iceberg v2 table whose location is its Parquet folder, `<out>/<table>`, with a
version hint.

- **Namespace:** the table's schema in the plan (`tables[].location.schema`). When the plan's
  tables come from more than one catalog, the catalog is a first level (namespace `shop.sales`,
  table `orders`). Tables without a location, or without a schema, are in namespace `default`.
  The table's name is its name in its location (not the plan's key, which may carry a schema
  prefix). Two tables that would be the same Iceberg table (letter case aside) are refused.
- **Manifest:** each table's `iceberg` records its namespace, name and folder (the table's
  Parquet folder); `iceberg_catalog` records the catalog file.

Before manifest 1.11 tables were at `<out>/<namespace>/<table>/` (Iceberg's Hadoop-catalog
paths), data under `data/`. They are no longer: read them through the catalog or by metadata path.

### SQLite catalog (`iceberg_catalog="sqlite"`, the default)

After the table metadata, `add_table_metadata` writes `catalog_file`
(default `catalog.db`, a path inside the output folder): a SQLite database with the two tables
Iceberg's JDBC catalog creates, in its schema V1 (`JdbcUtil` in Iceberg's core module):

```sql
CREATE TABLE iceberg_tables(catalog_name VARCHAR(255) NOT NULL, table_namespace VARCHAR(255) NOT NULL,
  table_name VARCHAR(255) NOT NULL, metadata_location VARCHAR(1000), previous_metadata_location VARCHAR(1000),
  iceberg_type VARCHAR(5), PRIMARY KEY (catalog_name, table_namespace, table_name))
CREATE TABLE iceberg_namespace_properties(catalog_name VARCHAR(255) NOT NULL, namespace VARCHAR(255) NOT NULL,
  property_key VARCHAR(255), property_value VARCHAR(1000), PRIMARY KEY (catalog_name, namespace, property_key))
```

- One `iceberg_tables` row per table: `catalog_name`, the namespace levels joined by `.`, the
  table name, the absolute URI of `metadata/v1.metadata.json` (`file:///...` on local disk, the
  URL in an object store), no previous metadata, `iceberg_type` `TABLE`.
- One `iceberg_namespace_properties` row per namespace that holds tables: property `exists` =
  `true`, as both catalogs write for a created namespace. Parent namespaces are not listed
  separately (both catalogs find them from their children).
- `catalog_name` (default `wdg`) is in every row: a reader's catalog must have that name
  (`SqlCatalog("wdg", ...)`, `spark.sql.catalog.wdg`).
- A namespace level containing `.` cannot be stored (the catalogs split on it): it is refused
  unless `iceberg_catalog=None`.
- In an object store, the file is built locally and uploaded like the metadata files.
- **Determinism:** SQLite does not fix its file bytes, so determinism is of the content: rows are
  inserted in sorted order, nothing carries a time, and `workload_engine.catalog_rows(path)` gives
  the rows of both tables, sorted (what the tests compare).
- Metadata locations are absolute (Iceberg requires it): a warehouse moved elsewhere needs its
  metadata and catalog written again (generate into the final location).

Readers:

| Reader | How | Tested |
|---|---|---|
| pyiceberg | `SqlCatalog("wdg", uri="sqlite:///<warehouse>/catalog.db", warehouse="file:///<warehouse>")` (extra `pyiceberg[sql-sqlite]`) | yes |
| Spark | `spark.sql.catalog.wdg=org.apache.iceberg.spark.SparkCatalog`, `.type=jdbc`, `.uri=jdbc:sqlite:<warehouse>/catalog.db`, `.warehouse=<warehouse>`, `.jdbc.schema-version=V1`, sqlite-jdbc on the classpath | yes: Spark 4.1.1, iceberg-spark-runtime-4.1_2.13 1.12.0 (opt-in test below) |
| Spark / Flink, Hadoop catalog | not supported from manifest 1.11: tables are in their Parquet folders, not at `<warehouse>/<namespace>/<table>` | no |
| Java `JdbcCatalog` | properties `uri=jdbc:sqlite:...`, `warehouse`, `jdbc.schema-version=V1` | yes: Iceberg 1.10.0, sqlite-jdbc 3.50.3.0 (opt-in test below) |
| DuckDB | `iceberg_scan('<out>/<table>/metadata/v1.metadata.json')` per table (no SQLite catalog support) | yes: DuckDB 2.0.1 iceberg extension (opt-in test below) |
| Trino | its JDBC catalog supports PostgreSQL, MySQL and Oracle, not SQLite; register tables in another catalog with `register_table` | no |

The schema was checked against Iceberg's `JdbcUtil` source and pyiceberg's `SqlCatalog` models.

Java `JdbcCatalog` is tested by `packages/workload-engine/tests/test_iceberg_java.py`, which builds
the small Maven project in `tests/java_iceberg/` and runs it on generated warehouses: the vector
plans (every flat and nested type, TPC-H with identity partitions) and a plan with two catalogs and
several schemas (multi-level namespaces such as `shop.sales`). For every table, the row count, the
non-null count per column, the sums of integer and decimal columns, the partition spec and the
snapshot id must equal the Python reference and the written metadata; a non-default
`catalog_name`/`catalog_file` is read too. Maven downloads Iceberg, Hadoop and sqlite-jdbc on first
use, so the test is opt-in: `WDG_TEST_JAVA_ICEBERG=1` with `java` (21+) and `mvn` on PATH.

Spark and DuckDB are tested by `packages/workload-engine/tests/test_iceberg_readers.py`: the
vector plans (every flat and nested type), TPC-H with identity partitions and a plan with two
catalogs; for every table the row count, non-null count per column and sums of integer and decimal
columns must equal the Python reference. Spark runs in Docker (`WDG_TEST_SPARK_ICEBERG=docker`;
image `WDG_TEST_SPARK_IMAGE`, default `apache/spark:4.1.1`, and runtime `WDG_TEST_SPARK_PACKAGES`)
with `type=jdbc`; DuckDB installs its iceberg extension
(`WDG_TEST_DUCKDB_ICEBERG=1`). Both download software, so they are opt-in. Two reader limits found:
Spark cannot read Iceberg `time` columns ("Spark does not support time fields"; before 1.11 those
tables were skipped in the Spark test; `time` is now text), and the Iceberg 1.12 runtime does not run on Spark 4.3 (the newest
runtime is built for Spark 4.1).

Two things Java shows that pyiceberg does not: `listNamespaces()` returns one level (walk children
for `shop.sales`), and `loadNamespaceMetadata()` reports the namespace's `location`
(`<warehouse>/<levels>`) instead of the stored `exists` row.

### Table metadata

- **Schema:** column i gets field id i + 1. Nested fields get ids from n + 1 on (n columns), column
  by column, depth first: a list's element; a map's key, then value; all fields of a struct before
  their children. The Parquet files carry the same ids (`PARQUET:field_id`).
- **Types** (the Parquet files' mapping): integers up to 32 bits and `uint8`/`uint16` are `int`;
  `int64` and `uint32` are `long`; `uint64` is `decimal(20, 0)`. `time` and `uuid` are `string`
  (their canonical text), `timestamp` is `timestamp`, `timestamptz` is `timestamptz`. Decimals
  may have at most 38 digits.
- **Partitioning:** the layout's `partition_by` (or the DDL's) gives an identity partition spec
  (field ids 1000+). As in plain Parquet, the data files leave the partition columns out; readers
  fill them from each file's partition value (Iceberg spec, column projection). pyiceberg does so
  only for optional fields, so partition columns are optional in the schema. Checked with
  pyiceberg, Java `JdbcCatalog` and DuckDB. Partition columns must be integers, decimals,
  strings, booleans, dates or timestamps.
- **Manifests:** each data file's record count and size, and metrics keyed by the field id of
  each primitive leaf, as Iceberg's own Java writer records them from the Parquet footer
  (`ParquetMetrics` in Iceberg 1.10): every leaf, nested ones included, gets `column_sizes`; leaves
  reached through structs only (top-level columns and struct fields, at any depth) also get the
  counts and bounds below; leaves under a list or map get no counts or bounds (Iceberg's metrics
  visitor returns none for list and map children). A struct field's null count includes rows
  where an enclosing struct is null, as in the Parquet footer. The metrics:
  `column_sizes` (compressed bytes), `value_counts` (values, nulls included), `null_value_counts`,
  `nan_value_counts` (float and double columns; counted while writing, since Parquet statistics
  leave NaN out), and `lower_bounds` / `upper_bounds` in Iceberg's single-value serialization
  (spec Appendix D). Strings keep at most 16 characters and binary 16 bytes (metrics mode
  `truncate(16)`, Iceberg's default); a truncated upper bound has its last kept character
  (byte) incremented, and is left out if none can be. Bounds exclude NaN and nulls; a column with
  only nulls in a file has none. Readers use the bounds to skip files (tested with pyiceberg's scan
  planning, on a top-level column and on a struct field).
  Manifest Avro files are written by `workload_engine.tables.avro_file`: codec null, with a sync
  marker derived from the seed.

Tests read the tables with pyiceberg (test-only; DuckDB's iceberg extension cannot be installed
offline). pyiceberg returns null lists and maps nested inside other nested values as empty, so for
nested columns the tests compare the data files themselves.

## Delta (`table_format="delta"`)

One commit, `<table>/_delta_log/00000000000000000000.json`, with these lines:

- `commitInfo`: timestamp `TIMESTAMP_MS`, operation WRITE, engine version; no wall clock.
- `protocol`: reader 1 / writer 2, or reader 3 / writer 7 with the `timestampNtz` feature when the
  table has a `timestamp` (no time zone) column.
- `metaData`: id from the seed, `schemaString`, and `partitionColumns` (the layout's
  `partition_by`).
- One `add` per data file, holding its path (relative, URI-encoded), `partitionValues` (canonical
  text; null for the default partition), size, `modificationTime` `TIMESTAMP_MS`, and `stats`:
  - `numRecords`;
  - `nullCount` for every non-nested column and every struct field;
  - `minValues` / `maxValues` for integer, float, double, decimal, date, timestamp and string
    columns and struct fields, read from the Parquet footer. Struct fields nest as objects
    (`{"s": {"n": 1}}`), as the Delta protocol describes; lists and maps have no statistics. Floats are JSON numbers (shortest text that reads back
    as the same value; NaN and infinities leave the column out), decimals are JSON numbers with
    every digit, timestamps are milliseconds (`yyyy-MM-ddTHH:mm:ss.SSSZ`, no `Z` for `timestamp`
    without time zone) with the minimum rounded down and the maximum rounded up, so the bounds
    still hold every value. Strings are included only when the footer holds them exactly;
    booleans, times, UUIDs and binary are omitted.

The log is the same wherever the table is written: its paths are relative. As in plain Parquet
output, partition columns are not in the data files; Delta readers take them from
`partitionValues`.

**Types:**

| Plan type | Delta type |
|---|---|
| `int8`, `int16`, `int32`, `uint8`, `uint16` | `integer` |
| `int64`, `uint32` | `long` |
| `uint64` | `decimal(20,0)` |
| `timestamp` | `timestamp_ntz` |
| `timestamptz` | `timestamp` |
| `time` | `string` (canonical text) |
| `uuid` | `string` (canonical text) |
| nested types | `array`, `map`, `struct` |

These are the Parquet files' types (before 1.11 Delta files had `byte` and `short`).

Tests read the tables with DuckDB's `delta_scan` (the delta extension is available offline) and
compare every value with the Python reference. `verify_data` reads Delta output like any
partitioned Parquet output.
