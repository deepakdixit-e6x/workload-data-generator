# 0003 One set of Parquet files for plain Parquet, Iceberg and Delta

## Context

Until manifest format 1.10, `generate(..., table_format=...)` wrote Parquet in a flavor per table
format: plain Parquet kept the plan's narrow, unsigned, TIME and UUID types; Iceberg files carried
field ids, kept their partition columns and sat in a warehouse layout (`<namespace>/<table>/data/`);
Delta files used Delta's types. A large output written once (say to an object store) could
not become an Iceberg or Delta table without generating it again, and the same data could not be
read as both.

## Decision

- **One type mapping** for every Parquet file (`wdg-core` `columnar::lake_type`): integers are
  INT32 (8- to 32-bit signed, 8- and 16-bit unsigned) or INT64 (`int64`, `uint32`), `uint64` is
  `decimal(20,0)`, `time` and `uuid` are their canonical text; everything else is unchanged. It
  is what Iceberg (no 8/16-bit or unsigned integers) and Delta (no unsigned, time or uuid types)
  both accept, and plain readers read it as is. Arrow and Avro output are unchanged.
- **Field ids always** (`PARQUET:field_id`, Iceberg's numbering); plain readers ignore them.
- **Partition columns stay out of the files** (Hive convention, as plain Parquet and Delta
  already did). Iceberg readers fill an identity-partition column missing from a data file from
  the file's partition value; pyiceberg 0.12 does so only for optional fields, so partition
  columns are optional in the Iceberg schema. Checked with pyiceberg (SqlCatalog), Java
  `JdbcCatalog` (Iceberg 1.10) and DuckDB `iceberg_scan`; Delta with DuckDB `delta_scan`.
- **Layout**: data files stay where plain Parquet puts them (`<table>/part-*.parquet`, or
  partition folders). Iceberg metadata is `<table>/metadata/`, the table's location is
  `<out>/<table>`; Delta's log is `<table>/_delta_log/`. `catalog.db` stays at `<out>/` with the
  same namespace and name per table.
- **Statistics at write time**: the engine records every Parquet file's rows, Iceberg metrics and
  Delta statistics in the manifest (format 1.11: `rows`, `iceberg_stats`, `delta_stats`).
- **`add_table_metadata(plan, out, table_format)`** builds a format's metadata from the manifest
  alone, writes it through the sink (local or object store), records it in `metadata_files` and
  `table_formats`, and rewrites `manifest.json`. Calling it again gives the same result; both
  formats can be added. `generate(..., table_format=...)` is generate, then this call.

## Consequences

- Parquet output bytes changed (types, field ids, partition columns out of Iceberg files); CSV,
  Arrow and Avro did not.
- Iceberg tables are no longer at Iceberg's Hadoop-catalog paths (`<warehouse>/<namespace>/<table>`):
  read them through the SQLite catalog, by metadata path, or register them elsewhere. Spark's
  `type=hadoop` reader is no longer supported.
- Resume no longer depends on the table format: the data files are the same.
- Manifests before 1.11 with a table format are read but not resumed, merged or extended; their
  output is generated again.
