# workload-extractor

Gets what the data generator needs from a customer's query engine: **schema** (DDL), **query
history** and, optionally, per-table **statistics** (phase 2). Table rows are never exported:
with statistics off (the default) no table is read at all; with statistics on, only aggregates
(counts, distinct counts, lengths, and optionally min/max/top values) leave the engine.

Engines: DuckDB, Snowflake, Databricks, Starburst Galaxy, Trino, Spark, ClickHouse.

Status: **all seven engines implemented** (all three options). Checked against a live engine so
far: DuckDB, ClickHouse (26.11 and 24.8 in Docker), Trino 484 in Docker (also the SQL Starburst
Galaxy shares) and Spark 4.3.0 in Docker (Thrift Server, History Server, local PySpark).
Snowflake, Databricks and Galaxy itself are not yet checked against a live account; their pages
are drafts.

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
   sql/<engine>/context  list_tables  list_columns  ddl  query_history  table_stats  column_stats  (.sql.j2)
                 │  rendered with: tables, scope, time window, options (stats on/off, …)
                 ▼
 common API (same for every engine)
   render(engine, tables | schemas, …)          -> steps    (options 1 and 2)
   script(engine, steps)                         -> script   (option 2, the engine's own form)
   run(engine, url, tables | schemas, …)         -> files    (option 3)
   finalize(engine, out_dir, request)            -> manifest (for a bundle made with a script)
                 │
                 ▼
 output files (same layout in every option)
   manifest.json  context.json  tables.csv  columns.csv  ddl.jsonl  query_history.jsonl
   [table_stats.csv  column_stats.csv]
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
| `list_columns` | `columns.csv` | catalog, schema, table, column, ordinal, data_type, nullable |
| `ddl` | `ddl.jsonl` | catalog, schema, name, kind, sql (CREATE statement in the engine's dialect) |
| `query_history` | `query_history.jsonl` | query_id, sql, session_catalog, session_schema, status, started_at, duration_ms, result_rows, rows_scanned, bytes_scanned |
| `table_stats` (optional) | `table_stats.csv` | catalog, schema, table, metric, value, source |
| `column_stats` (optional) | `column_stats.csv` | catalog, schema, table, column, metric, value, source |

  The contract is defined as Pydantic models in `packages/workload-models`. Every value in a step
  file is text or null; exact numbers are integers or `"p/q"` fractions, never floats.
- **Rendering is injection-safe.** The same SQL text must work when pasted by a customer, so
  values are written into it, never by plain string formatting: identifiers are quoted and string
  values escaped per dialect by sqlglot. A template can only print values that went through these
  quoting helpers; printing anything else raises. Jinja2 handles only the structure (loops over
  tables and columns, optional parts).
- **Every rendered statement is checked** to parse as exactly one read-only query (no DDL, DML,
  `COPY` or session commands) before it is returned or run.
- **The script form writes the same bytes as `run`.** DuckDB's script writes its files with
  `COPY … (HEADER, FORCE_QUOTE *)` and `(FORMAT JSON)`; `run` writes CSV and JSON Lines
  byte-identical to that, so a bundle does not depend on how it was made.
- **The docs are generated from the templates**, so the manual steps and the code cannot drift.

### Steps that are not one query

- DDL is often one statement per table (`SHOW CREATE TABLE x`): the engine returns a `PerTable`
  step, one statement per table. `run` executes each, and a table that fails (no privilege,
  dropped meanwhile) is counted in the step's note instead of failing the step. The script form
  lists each statement with a numbered file to save its result text as (`ddl/0001.sql`, …), and
  `finalize` builds `ddl.jsonl` from those files. The text is stripped of leading and trailing
  white space in both forms.
- An engine with no queryable catalog (Spark) lists tables and columns with metadata commands, one
  per schema (`SHOW TABLES IN s`, `SHOW VIEWS IN s`) or per table (`DESCRIBE TABLE t`). That is a
  `PerTable` step with `result="rows"`: every result row of every item, as `{column: value}`, goes
  to the engine's `per_table_rows` in one call, which returns the step's rows (it can merge items,
  filter by name patterns, sort). The script form saves each result as JSON Lines
  (`tables/0001.jsonl`, one object per row, keys = the result's column names) and `finalize` makes
  the same call. An item that fails is counted in the note, as for DDL.
- When `list_columns` itself needs the table list (`needs["list_columns"] = "tables"`), discovery
  takes rounds: `run` executes steps as soon as what they need is known (tables, then columns). In
  the script form each round is a script; `finalize` on the customer's folder builds `tables.csv`
  (then `columns.csv`) from the saved results, and `render(discovered=<folder>)` gives the next
  round. `finalize` rebuilds a per-table step's file from its folder every time it runs.
- `SHOW` and `DESCRIBE` statements do not parse as queries in sqlglot, so they get narrower checks:
  exactly `SHOW CREATE TABLE|VIEW|MATERIALIZED VIEW <quoted name>` (`check_show_create`), or
  exactly `SHOW TABLES IN <quoted schema>`, `SHOW VIEWS IN <quoted schema>`,
  `DESCRIBE TABLE <quoted name>` (`check_metadata_command`); the name must re-render identically,
  every part quoted, with no clause, pattern or option after it. Nothing else runs.
- A step that is not SQL at all (Spark history, from the Spark History Server REST API) is
  `External`: `run` calls the engine's `run_external` (it may raise `SkipStep`, recorded as
  skipped, for example when no server URL was given), the script form shows the engine's note,
  and `finalize` calls `assemble_external` on what the customer saved in the step's folder
  (`query_history/`).
- DuckDB keeps no query history: the step is marked unavailable, and plain SQL files or a query log
  are used instead.

### Table list and history filtering

- Table names must be fully qualified (`catalog.schema.table` or the engine's equivalent);
  otherwise the same name in two schemas is ambiguous.
- The table list is given by the customer, or found by running `list_tables` on a scope first.
  Steps that need the table list (DDL per table, statistics) always use what `list_tables`
  returned, even when the customer named the tables: it gives each table's kind (table or view)
  and the name as the engine stores it. In option 2 that is two rounds: discovery, then the rest.
- Names the customer types follow the engine's case rule, applied once when the request is read
  (`Engine.name_case`):

  | Rule | Engines | Unquoted name | Quoted name | include/exclude patterns |
  |---|---|---|---|---|
  | `upper` | Snowflake | upper-cased | kept as typed | ignore case |
  | `lower` | Databricks, Starburst Galaxy, Trino, Spark | lower-cased | lower-cased | ignore case |
  | `exact` | ClickHouse | kept as typed | kept as typed | match case |
  | `ignore` | DuckDB | compared ignoring case | compared ignoring case | ignore case |

  Names returned by `list_tables` are the stored names and are used as they are, always quoted.
- In option 3 the customer can give only a schema (or several, or a whole catalog) and ask for all
  tables: `run` executes `list_tables` on that scope, then extracts DDL, history and stats for every
  table and view found. Optional include/exclude patterns narrow it (`include=["fct_*", "dim_*"]`,
  `exclude=["tmp_*", "*_bak"]`). The resolved table list is written to `tables.csv`, so the output
  always records exactly what was extracted.
- The history window is `(start, end)` in ISO 8601, start inclusive, end exclusive. A time without
  an offset is UTC; the manifest stores it in UTC. Without a window the last 30 days are
  extracted. One window covers at most 366 days.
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

- Pass a DB-API connection made with the engine's own driver (`connection=`), which keeps every
  login method the driver supports (SSO, key pair, OAuth, tokens), or a URL the engine documents
  (`url=`). URLs never carry secrets: passwords and tokens come from environment variables named
  on each engine page. `target` in the manifest is the URL without user info or query string.
- Steps run through the DB-API cursor (`execute`, `description`, `fetchall`); an engine whose
  driver differs wraps it (`Engine.adapt_connection` for what callers pass as `connection=`: Spark
  accepts a `SparkSession`).
- Options only one engine needs go in `engine_options=` (`Engine.options` lists the names, for
  example Spark's `{"history_url": ...}`); `run` rejects names the engine does not take. Never
  secrets.
- One dependency extra per engine: `workload-extractor[snowflake]`, `[databricks]`, `[trino]`,
  `[starburst-galaxy]`, `[clickhouse]`, `[duckdb]`, `[spark]`.
- Read-only access is enough. Each engine guide lists the exact privileges.

### Adding an engine

1. `src/workload_extractor/engines/<engine>.py` (dashes become underscores) with an
   `engines.base.Engine` subclass and `ENGINE = <that class>`. `get_engine` finds it by module
   name; no registry to edit.
2. Templates in `sql/<engine>/*.sql.j2`, one per SQL step, returning exactly the step's contract
   columns as text (cast in SQL).
3. `name_case`, `template_dirs` (to share templates with another engine: own folder first),
   `needs` (what each step needs first), `unavailable` (steps the engine cannot provide, with the
   reason shown to customers), `doc_example`, and `script` if the engine has a better script form
   than the generic one. An engine without a queryable catalog returns `PerTable(..., result="rows")`
   for `list_tables` / `list_columns` and implements `per_table_rows`; one with a step that is not
   SQL returns `External` and implements `run_external` / `assemble_external` (plus `options` if
   that step needs one); one whose callers pass something other than a DB-API connection
   implements `adapt_connection`.
4. Tests in `tests/test_<engine>.py`: rendering, the read-only checks, hostile names, the script
   form. Tests against a live engine are marked `@pytest.mark.engine` and skip unless the
   engine's connection variable is set.
5. The customer page `docs/ext/query-engines/<engine>.md` with a `<!-- generated:script -->`
   block, filled by `scripts/build_engine_docs.py`.

## API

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
  extract.py          render(), script(), run(), finalize(), request_for()
  steps.py            step specs and output contracts, Step, Options, PerTable, External
  scope.py            table / schema names, include and exclude patterns
  sqlrender.py        quoting helpers, safe Jinja environment, read-only, SHOW CREATE and metadata
                      command checks, template version
  bundle_io.py        CSV / JSON Lines writing and reading, hashes
  engines/
    base.py           engine interface, generic script form
    duckdb.py         DuckDB: scope filters, statistics columns, COPY script, read-only connection
    snowflake.py      Snowflake: per-database INFORMATION_SCHEMA, GET_DDL, ACCOUNT_USAGE history
    databricks.py     Databricks: system.information_schema, SHOW CREATE TABLE, system.query.history
    trino_common.py   Trino SQL shared by Trino-based engines; shell script for the Trino CLI
    trino.py          Trino: TrinoBase plus system.runtime.queries history
    starburst_galaxy.py  Starburst Galaxy: Trino plus galaxy_telemetry history
    clickhouse.py     ClickHouse: system tables, query_log history, clickhouse-client script,
                      a small DB-API wrapper over clickhouse-connect
    spark.py          Spark: SHOW TABLES/VIEWS and DESCRIBE TABLE, SHOW CREATE TABLE, History
                      Server REST API history, PySpark script, a SparkSession adapter
  sql/<engine>/       the templates (*.sql.j2); sql/trino/ is shared by Starburst Galaxy
```

## Engine notes

| | DuckDB | Snowflake | Databricks | Starburst Galaxy | ClickHouse | Trino | Spark |
|---|---|---|---|---|---|---|---|
| Names (`name_case`) | ignore case | `upper` | `lower` | `lower` | `exact` | `lower` | `lower` |
| DDL | one query (catalog functions) | `GET_DDL` per table (one query in the script) | `SHOW CREATE TABLE` per table | `SHOW CREATE TABLE/VIEW/MATERIALIZED VIEW` per table | one query (`system.tables`) | `SHOW CREATE TABLE/VIEW/MATERIALIZED VIEW` per table | `SHOW CREATE TABLE` per table |
| Query history | not available | `ACCOUNT_USAGE.QUERY_HISTORY`, read queries, databases in scope | `system.query.history`, `SELECT` statements | `galaxy_telemetry.public.query_history` (30 days), time window only | `system.query_log`, `Select` queries that read a table in scope | `system.runtime.queries`: recent queries in coordinator memory only | Spark History Server REST API: Thrift Server and `spark-sql` statements |
| Table statistics | exact count | metadata row count and bytes | `count(*)` | `count(*)` | metadata rows, bytes, partitions | `count(*)` | `count(*)` |
| Sampling | `TABLESAMPLE … REPEATABLE (42)` | `SAMPLE BERNOULLI … SEED (42)` | `TABLESAMPLE … REPEATABLE (42)` | `TABLESAMPLE BERNOULLI`, no seed: changes per run | hash of the row: same rows every run | `TABLESAMPLE BERNOULLI`, no seed: changes per run | `TABLESAMPLE … REPEATABLE (42)` |
| Script form | DuckDB SQL with `COPY` | SQL to run and save by hand | SQL to run and save by hand | `sh` script for the Trino CLI | `sh` script for `clickhouse-client` | `sh` script for the Trino CLI | PySpark script that writes the files |
| Secrets for `url=` | none (file) | `SNOWFLAKE_PASSWORD`, `SNOWFLAKE_TOKEN`, `SNOWFLAKE_PRIVATE_KEY_FILE` | `DATABRICKS_TOKEN` | `STARBURST_PASSWORD` | `CLICKHOUSE_PASSWORD` | `TRINO_PASSWORD` (https only) | `SPARK_THRIFT_PASSWORD` |

Each engine's page in `docs/ext/query-engines/` lists the privileges, the manual steps and the
known limits. Scripts that run in a shell keep every statement in a here-document with a quoted
delimiter, so names in the SQL are never expanded by the shell.

### DuckDB

- Names keep the case they were created with (`CREATE TABLE LINEITEM` is extracted as
  `LINEITEM`).
- `avg_length` is in bytes (UTF-8), the unit the generator sizes data in.
- Nested columns (lists, structs, maps) get only `rows_examined` and `null_count`.
- Sampling uses `TABLESAMPLE bernoulli(p PERCENT) REPEATABLE (42)`: the same sample on every run.
  Table row counts are always exact.
- Statistics read only tables, not views.
- Customer docs: `docs/ext/query-engines/duckdb.md`. Its script is generated from the templates by
  `scripts/build_engine_docs.py`; `scripts/check.sh` fails if it is out of date.
