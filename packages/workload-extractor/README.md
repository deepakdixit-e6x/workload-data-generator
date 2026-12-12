# workload-extractor

Gets what the data generator needs from a customer's query engine: **schema** (DDL), **query
history** and, optionally, per-table **statistics** (phase 2). Table rows are never exported:
with statistics off (the default) no table is read at all; with statistics on, only aggregates
(counts, distinct counts, lengths, and optionally min/max/top values) leave the engine.

Engines: DuckDB, Snowflake, Databricks, Starburst Galaxy, Trino, Spark, ClickHouse.

Status: design agreed, not implemented. First engine: DuckDB, which can be tested locally end to
end.

## Three ways to extract

All three are built from the same SQL templates and produce the same output files.

| Option | Customer gives | We give back | Who runs the SQL |
|---|---|---|---|
| **1. Documentation** | Nothing | Per-engine guide in `docs/ext/query-engines/`, with the queries rendered with placeholders (`<catalog>.<schema>`) | Customer, by hand |
| **2. Generated script** | Fully qualified table names | A ready-to-run script for their engine, with their tables filled in and the file name to save each result as | Customer |
| **3. Connection** | Connection details and credentials, plus either table names or just a schema ("extract all tables") | The extracted files | Us, or the customer (for example in a notebook) so credentials stay on their side |

There is no customer-facing CLI. Option 3 is a library call, wrapped in a notebook per platform
where one exists.

## How it works

```
 SQL templates (one set per engine)
   sql/<engine>/context.sql  list_tables.sql  ddl.sql  query_history.sql  table_stats.sql  column_stats.sql
                 │  rendered with: tables, scope, time window, options (stats on/off, …)
                 ▼
 common API (same for every engine)
   render(engine, tables, window)                       -> steps   (options 1 and 2)
   run(engine, url, tables | schemas, window, out_dir)  -> files   (option 3)
                 │
                 ▼
 output files (same layout in every option)
   manifest.json  context.json  tables.csv  ddl.jsonl  query_history.jsonl  [table_stats.csv  column_stats.csv]
                 │
                 ▼
 workload-planner adapter (one per engine) -> common records -> analysis
```

### Templates

- **One template set per engine.** Extraction reads each engine's own system tables
  (`ACCOUNT_USAGE.QUERY_HISTORY`, `system.query.history`, `system.query_log`, …). Their columns
  and meanings differ, so one SQL cannot be transpiled into the others.
- **A shared output contract per step.** Every engine's template returns the same columns for a
  given step, so everything after extraction is engine-independent:

| Step | Output | Columns |
|---|---|---|
| `context` | `context.json` | server time, engine name and version, current user and role, current catalog/schema |
| `list_tables` | `tables.csv` | catalog, schema, name, kind (table / view / materialized view) |
| `ddl` | `ddl.jsonl` | catalog, schema, name, kind, sql (CREATE statement in the engine's dialect) |
| `query_history` | `query_history.jsonl` | query_id, sql, session_catalog, session_schema, status, started_at, duration_ms, result_rows, rows_scanned, bytes_scanned |
| `table_stats` (optional) | `table_stats.csv` | catalog, schema, table, metric, value, source |
| `column_stats` (optional) | `column_stats.csv` | catalog, schema, table, column, metric, value, source |

  The contract is defined as Pydantic models in `packages/workload-models`.
- **Rendering is injection-safe.** Identifiers are quoted per dialect (via sqlglot) and values are
  bound as parameters, never pasted into the SQL text. Jinja2 handles only the structure (loops
  over tables, optional filters).
- **The docs are generated from the templates**, so the manual steps and the code cannot drift.

### Steps that are not one query

- DDL is often one statement per table (`SHOW CREATE TABLE x`): the step expands per table.
- Spark history comes from the Spark History Server REST API, not SQL.
- DuckDB keeps no query history: the step is marked unavailable, and plain SQL files or a query log
  are used instead.

Option 1 and 2 output these as instructions instead of SQL.

### Table list and history filtering

- Table names must be fully qualified (`catalog.schema.table` or the engine's equivalent);
  otherwise the same name in two schemas is ambiguous.
- The table list is given by the customer, or found by running `list_tables` on a scope first (in
  option 2 that is two rounds: discovery, then the rest).
- In option 3 the customer can give only a schema (or several, or a whole catalog) and ask for all
  tables: `run` executes `list_tables` on that scope, then extracts DDL, history and stats for every
  table and view found. Optional include/exclude patterns narrow it (`include=["fct_*", "dim_*"]`,
  `exclude=["tmp_*", "*_bak"]`). The resolved table list is written to `tables.csv`, so the output
  always records exactly what was extracted.
- History is filtered to the given tables where the engine records which tables a query read
  (Snowflake `ACCESS_HISTORY`, for example). Elsewhere it is filtered by time window and schema,
  and the planner drops queries that touch none of the tables.

### Bundle manifest

Every bundle carries `manifest.json`, so a bundle explains itself months later:

| Field | Content |
|---|---|
| `bundle_format` | Format version of the bundle |
| `extracted_at` | Start and end time of the extraction (UTC), plus the engine's own clock from `context` |
| `extractor_version`, `template_version` | Versions of the library and of the engine's template set |
| `option` | `documentation`, `script` or `connection` |
| `engine` | Engine name and version (from `context`) |
| `target` | Account / host / workspace, with no credentials; current user and role |
| `request` | What was asked for: tables or schemas, include/exclude patterns, history window, stats mode |
| `resolved` | What was extracted: table and view count (the list itself is `tables.csv`) |
| `steps` | Per step: status (ok / skipped / unavailable / failed), rows written, duration, error message |
| `literal_policy` | Whether value-bearing statistics were included |
| `files` | Every output file with its SHA-256 |

In option 3 the library writes it. In option 2 the generated script ends with the `context` step
and a short manifest template the customer fills in (or a helper fills in from the saved files),
so the same fields exist whichever way the bundle was made.

### Per-table statistics (optional, off by default)

Phase-2 input. Off unless asked for, because it is the only part that reads tables (aggregates
only) and can cost warehouse time. Available in option 2 (rendered into the script) and option 3
(`stats=True`); option 1 documents the same queries.

What is collected, and what the generator uses it for:

| Level | Metric | Value-bearing | Used for |
|---|---|---|---|
| Table | `row_count` | No | Per-table row counts and ratios between tables (sizing) |
| Table | `size_bytes`, `file_count`, `partition_count` | No | Average row width, partition layout |
| Column | `null_count` | No | Null fraction |
| Column | `distinct_count` (approximate) | No | NDV: key ranges, domain sizes, join fan-out |
| Column | `avg_length`, `max_length` (strings, binary) | No | String widths, sizing in bytes |
| Column | `min`, `max` | **Yes** | Value ranges (numbers, dates, timestamps) |
| Column | `top_values` (value + count, top 20) | **Yes** | Frequent values and skew |
| Column | `quantiles` (numbers, dates; p0, p1, p5, p25, p50, p75, p95, p99, p100) | **Yes** | Distribution shape |

Options:

- `stats=False` (default): no statistics step runs.
- `stats=True`: only the value-free metrics.
- `stats_values=True` (also off by default): adds the value-bearing metrics. This is the literal
  opt-in: real values from the customer's tables leave the engine only with it.
- `stats_sample=` a percentage: compute column statistics on a sample (`TABLESAMPLE` where the
  engine supports it). Table row counts always come from metadata or a full count.
- `stats_columns=` include/exclude patterns, to skip wide or sensitive columns.

Sources, in order of preference: the engine's own statistics where they exist and are fresh
(Databricks/Spark `ANALYZE TABLE` results, Trino `SHOW STATS`, ClickHouse `system.parts`,
Snowflake `INFORMATION_SCHEMA.TABLES` row counts), then computed aggregates using approximate
functions (`APPROX_COUNT_DISTINCT` and the engine's equivalents). The `source` column says which
one each value came from.

### Execution (option 3)

- Connections are given as SQLAlchemy URLs, for example
  `snowflake://user@account/SALES?warehouse=WH&role=READER`.
- Queries run through SQLAlchemy, with a fallback to the driver's DB-API cursor where SQLAlchemy
  handles a statement badly (`SHOW …`, multi-statement scripts).
- One dependency extra per engine: `workload-extractor[snowflake]`, `[databricks]`, `[trino]`,
  `[starburst-galaxy]`, `[clickhouse]`, `[duckdb]`, `[spark]`.
- Read-only access is enough. Each engine guide lists the exact privileges.

## API (planned)

```python
from workload_extractor import extract

# options 1 and 2: SQL to hand over
steps = extract.render(
    "snowflake", tables=["SALES.PUBLIC.ORDERS", "SALES.PUBLIC.LINEITEM"], window=("2026-11-01", "2026-12-01")
)
for s in steps:
    print(s.name, s.output, s.sql)

# option 3: run it
extract.run(
    "snowflake",
    url="snowflake://user@account/SALES?warehouse=WH&role=READER",
    tables=["SALES.PUBLIC.ORDERS", "SALES.PUBLIC.LINEITEM"],
    window=("2026-11-01", "2026-12-01"),
    out_dir="bundle/",
)

# option 3, whole schema: every table and view in SALES.PUBLIC
extract.run(
    "snowflake",
    url="snowflake://user@account/SALES?warehouse=WH&role=READER",
    schemas=["SALES.PUBLIC"],
    exclude=["TMP_*"],
    window=("2026-11-01", "2026-12-01"),
    out_dir="bundle/",
)
```

`run` takes either `tables` or `schemas` (a schema, `catalog.schema`, or a whole catalog), not both.

Statistics (off by default; `render` takes the same options):

```python
extract.run(
    "snowflake",
    url=...,
    schemas=["SALES.PUBLIC"],
    window=(...),
    out_dir="bundle/",
    stats=True,  # value-free metrics: row counts, nulls, NDV, lengths
    stats_values=False,  # True adds min/max, top values, quantiles
    stats_sample=10,  # percent; column statistics on a 10% sample
    stats_columns={"exclude": ["*_EMAIL", "*_SSN"]},
)
```

## Layout

```
src/workload_extractor/
  extract.py          render() and run()
  steps.py            Step: name, output file, SQL or instructions
  engines/
    base.py           engine interface
    <engine>.py       per-engine specifics (quoting, per-table expansion, non-SQL steps)
  sql/<engine>/       the templates
```
