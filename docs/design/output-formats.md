# Output formats

How the engine writes a plan's data in each output format. Values come from
[generator-semantics.md](generator-semantics.md) and are the same in every format: canonical CSV
(section 6 there) is the reference rendering, and a typed format stores each value as its type's
native value instead of its text. Reading a typed file and writing each value as canonical text
gives the CSV file, byte for byte (the tests check this against the Python reference).

The size target is in canonical CSV bytes for every format. Row counts do not depend on the
format; the manifest records each table's planned (CSV) bytes and the bytes actually written.

## Files

Chunk `k` of a table is `<table>/part-<k:05>.<extension>` (`csv`, `parquet`, `arrow`, `avro`), with the same
table-name escaping and the same layout (partition folders, sort order) as CSV. A layout never
changes values. Sharding and resume work the same way for every format; a resumed run reuses only
files written with the same format and options.

## Parquet

`generate(plan, out, format="parquet", compression="zstd", compression_level=3,
row_group_rows=1_048_576)`.

**One file per chunk** (and partition value), row groups of at most `row_group_rows` rows, in row
order (or `sort_by` order).

**Determinism.** The same plan, seed and options give the same bytes, for any thread count and on
any machine, within one engine version:

- `created_by` is `workload-data-generator wdg-core <engine version>`; no time, host, user or path
  is written anywhere.
- The only key-value metadata is `ARROW:schema` (the Arrow schema, so Arrow readers get the
  time zone back).
- Every writer setting is fixed in the engine (`wdg-core/src/write.rs`, `parquet_properties`):
  format version 1.0 pages, dictionary encoding on, column-chunk statistics, 1 MiB data and
  dictionary page limits, no bloom filters. A change to any of them is a change of output, made
  with an engine version bump.

**Compression**: `zstd` (default; level 1..22, default 3), `snappy` or `none`.

**Types** (plan `columns[].type` → Parquet). One mapping, the "lake" mapping
(`wdg-core` `columnar::lake_type`), valid for plain Parquet, Iceberg and Delta readers at once, so
`add_table_metadata` can make the same files Iceberg and Delta tables (`table-formats.md`):

| Plan type | Parquet physical | Parquet logical type | Value |
|---|---|---|---|
| `int8`, `int16`, `int32`, `uint8`, `uint16` | INT32 | | the integer |
| `int64`, `uint32` | INT64 | | |
| `uint64` | FIXED_LEN_BYTE_ARRAY | DECIMAL(20, 0) | |
| `float32` / `float64` | FLOAT / DOUBLE | | the binary32 / binary64 value |
| `bool` | BOOLEAN | | |
| `decimal(p,s)`, p ≤ 9 / ≤ 18 / ≤ 38 | INT32 / INT64 / FIXED_LEN_BYTE_ARRAY | DECIMAL(p, s) | unscaled integer at scale `s`, rounded as canonical text rounds |
| `decimal(p,s)`, 38 < p ≤ 76 | FIXED_LEN_BYTE_ARRAY | DECIMAL(p, s) | |
| `date` | INT32 | DATE | days since 1970-01-01 |
| `time` | BYTE_ARRAY | STRING | the canonical text (`HH:MM:SS[.ffffff]`) |
| `timestamp` | INT64 | TIMESTAMP(MICROS, isAdjustedToUTC=false) | microseconds since 1970-01-01 00:00:00 |
| `timestamptz` | INT64 | TIMESTAMP(MICROS, isAdjustedToUTC=true) | the UTC instant (the canonical text is that instant in UTC) |
| `uuid` | BYTE_ARRAY | STRING | the canonical text (lowercase, hyphenated) |
| `binary`, `binary(n)` | BYTE_ARRAY | | the bytes |
| `string`, `char(n)`, `varchar(n)` | BYTE_ARRAY | STRING | the text |
| `list<..>`, `list<..>[n]`, `map<..>`, `struct<..>` | nested group | LIST, MAP, or a group | see "Nested columns" |

Why this mapping (manifest format 1.11, decision 0003): Iceberg has no 8- or 16-bit integers and
no unsigned types; Delta has no unsigned, `time` or `uuid` types. So
every integer is INT32 or INT64 with no width annotation (unsigned ones widened, `uint64` as
`decimal(20,0)`), and `time` and `uuid` are their canonical text. Values are unchanged; a reader
that wants the plan type casts (`verify_data` does). Before 1.11 plain Parquet kept the narrow,
unsigned, TIME and UUID types.

**Field ids.** Every field carries its Iceberg field id (`PARQUET:field_id`): column i is i + 1,
nested fields from n + 1 on (table-formats.md, "Table metadata"). Plain Parquet readers ignore
them.

**Partition columns** are not in the files: their values are in the folder names (Hive
convention), and Iceberg and Delta readers take them from the partition values in the table
metadata.

**Per-file statistics.** The engine records each Parquet file's row count and its Iceberg metrics
and Delta statistics (from the footer, NaNs counted while writing) in the manifest
(`rows`, `iceberg_stats`, `delta_stats`), which is all `add_table_metadata` needs.

**Nested columns** are native Parquet nested columns (written by arrow-rs with the standard
definition and repetition levels):

- `list<T>` is a LIST (three-level: `<column>.list.element`), the element OPTIONAL.
- `list<T>[n]` is a LIST too (Parquet has no fixed-size list); every non-null value has exactly `n`
  elements, and a null list stores no elements.
- `map<K,V>` is a MAP (`<column>.key_value.key`, `.value`); keys REQUIRED, values OPTIONAL.
  Entries keep the order of the canonical JSON (generator-semantics.md 4.7); keys are typed (an
  `int32` key is an INT32, not text).
- `struct<..>` is a group with one OPTIONAL field per struct field, in declaration order.
- Leaves map as the flat types above (a `uuid` field is its text, a `uint64` a decimal, and so on).

Nulls are kept at every level: a null list, map or struct, a null element, map value or field.
The engine builds a nested cell from its canonical JSON text (generated, pinned by a witness, or
the empty default), so a typed nested value and its CSV text are always the same value.

**Nullability.** A column the plan marks `nullable: false` is a REQUIRED field; a null in it is an
error, never written. Others are OPTIONAL.

**Errors.** A value that does not fit the column type (an integer beyond its width, a decimal
beyond its precision) stops the run with the table, column and row; nothing is written for that
chunk.

## Arrow IPC

`generate(plan, out, format="arrow", compression="none", batch_rows=65_536)`: the Arrow IPC file
format (Feather v2), one file per chunk, record batches of at most `batch_rows` rows. The Arrow
types are those Parquet is written from (the table above, before Parquet's own encoding):
integers keep their width and signedness, `list<T>[n]` is a FixedSizeList, `map<K,V>` a Map with
typed keys, `uuid` a 16-byte FixedSizeBinary with the `arrow.uuid` extension type, `timestamptz`
a microsecond timestamp in "UTC". Compression: `none` (default), `zstd` or `lz4` (IPC buffer
compression; some readers do not support it). The files hold no time, host or path; the same
plan and options give the same bytes.

## Avro

`generate(plan, out, format="avro", compression="deflate", batch_rows=65_536)`: Avro object
container files, one per chunk, one block per `batch_rows` rows. Compression (the `avro.codec`):
`deflate` (default; every Avro reader has it), `snappy`, `zstd` (`zstandard`) or `none` (`null`).

Avro has fewer types; the mapping:

| Plan type | Avro |
|---|---|
| `int8` .. `int32`, `uint8`, `uint16` | `int` |
| `int64`, `uint32` | `long` |
| `uint64` | `bytes` with logical type `decimal(20, 0)` (Avro's `long` is signed) |
| `float32` / `float64` | `float` / `double` |
| `bool` | `boolean` |
| `decimal(p,s)` | `bytes`, logical type `decimal(p, s)` |
| `date` | `int`, `date` |
| `time` | `long`, `time-micros` |
| `timestamp` | `long`, `local-timestamp-micros` |
| `timestamptz` | `long`, `timestamp-micros` (UTC) |
| `uuid` | `string`, `uuid` |
| `binary` | `bytes` |
| strings | `string` |
| `list<T>`, `list<T>[n]` | `array` |
| `map<K,V>` | `map`: Avro map keys are strings, so keys are their canonical text (`"7"`, `"true"`, `"2020-01-02"`) |
| `struct<..>` | `record` |

A nullable column, element or field is a union `["null", T]`.

**Names.** Avro names allow only letters, digits and `_`, and cannot start with a digit: every
other character becomes `_`, and a leading digit gets a `_` before it (`we"ird\name` is
`we_ird_name`). A table whose columns (or a struct whose fields) would get the same Avro name is
refused.

**Sync marker.** Avro writers usually pick a file's 16-byte sync marker at random. Here it is the
first 16 bytes of SHA-256 over (`wdg-avro-sync/1`, the plan seed, the table name, the file's first
row), each length-prefixed, so the same plan and options give the same bytes.

## Verification

`verify_data(plan, workload, data_dir)` reads CSV or Parquet output (Arrow IPC and Avro output is
refused: DuckDB reads neither without extensions it cannot load offline; the tests read those files
with pyarrow and fastavro and check every value against the Python reference) (as `manifest.json` names it)
into DuckDB and runs the same checks on either: rows per table, primary and foreign keys, the rows
each query returns. The tests check that the Parquet and CSV of one plan load into equal tables and
give equal query results. Planned bytes are canonical CSV bytes whatever the format; for Parquet
the written bytes are smaller (TPC-H SF1: 625 MB of Parquet for 1.00 GB planned).
