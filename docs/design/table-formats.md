# Table formats: Iceberg and Delta

`generate(plan, out, format="parquet", table_format=...)` writes each table as Parquet data files
(as for `format="parquet"`) plus the table format's metadata, in the table's folder
(`<out>/<table>/`). The folder can be local or an object-store URL (`docs/design/sinks.md`).
Metadata is written after every data file, just before `manifest.json`. A sharded run writes it
in `merge_shards`. `manifest.json` records `table_format`, and each file's `rows`.

Determinism: data files are byte-identical for a given plan and options. Metadata is too, for a
given output location. Iceberg metadata holds absolute paths, so it changes with the folder. No
wall clock is used: every commit/snapshot time is the constant `TIMESTAMP_MS` = 1767225600000
(2026-01-01T00:00:00Z), and ids (snapshot id, table uuid) come from SHA-256 of the plan seed and
the table name.

## Iceberg (`table_format="iceberg"`)

Iceberg v2, catalog-less, in the version-hint layout:

```
<table>/part-00000.parquet ...           data files (Hive folders when partitioned)
<table>/metadata/v1.metadata.json        table metadata (one snapshot, "append")
<table>/metadata/version-hint.text       "1"
<table>/metadata/snap-<id>-1-<uuid>.avro manifest list
<table>/metadata/<uuid>-m0.avro          manifest (every data file, with partition values and row count)
```

Open it with any reader that takes a metadata file or a table folder: for example pyiceberg's
`StaticTable.from_metadata(".../metadata/v1.metadata.json")`, DuckDB's
`iceberg_scan('.../<table>')`, or Spark/Trino `register_table` (those two not tested yet). A REST or Glue catalog is not
written (later).

- **Schema:** column i gets field id i + 1. Nested fields get ids from n + 1 on (n columns), column
  by column, depth first: a list's element; a map's key, then value; all fields of a struct before
  their children. The Parquet files carry the same ids (`PARQUET:field_id`).
- **Types:** integers up to 32 bits and `uint8`/`uint16` are `int`; `int64` and `uint32` are
  `long`; `uint64` is `decimal(20, 0)`. The data files are written with these types. `time` is
  `time`, `timestamp` is `timestamp`, `timestamptz` is `timestamptz`, `uuid` is `uuid`. Decimals
  may have at most 38 digits.
- **Partitioning:** the layout's `partition_by` (or the DDL's) gives an identity partition spec
  (field ids 1000+). Unlike plain Parquet output, the data files keep their partition columns;
  readers need every required field. Partition columns must be integers, decimals, strings,
  booleans, dates or timestamps.
- **Manifests:** they hold record counts and file sizes, but no column statistics (later).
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
  - `nullCount` for every non-nested column;
  - `minValues` / `maxValues` for integer, date and string columns, read from the Parquet
    footer. Strings are included only when the footer holds them exactly; floats, decimals,
    timestamps and binary are omitted.

The log is the same wherever the table is written: its paths are relative. As in plain Parquet
output, partition columns are not in the data files; Delta readers take them from
`partitionValues`.

**Types:**

| Plan type | Delta type |
|---|---|
| signed integers | `byte`, `short`, `integer`, `long` |
| `uint8` | `short` |
| `uint16` | `integer` |
| `uint32` | `long` |
| `uint64` | `decimal(20,0)` |
| `timestamp` | `timestamp_ntz` |
| `timestamptz` | `timestamp` |
| `time` | `string` (canonical text) |
| `uuid` | `string` (canonical text) |
| nested types | `array`, `map`, `struct` |

The data files are written with these types.

Tests read the tables with DuckDB's `delta_scan` (the delta extension is available offline) and
compare every value with the Python reference. `verify_data` reads Delta output like any
partitioned Parquet output.
