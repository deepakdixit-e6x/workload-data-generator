# ClickHouse

**Draft: checked against ClickHouse 26.11 and 24.8 in Docker, not yet against ClickHouse Cloud.**

## What we collect

| Item | Needed for | Source in ClickHouse |
|---|---|---|
| Tables, views, materialized views and their columns | Always | `system.tables`, `system.columns` |
| CREATE statements | Always | The `create_table_query` column of `system.tables`. ClickHouse shows passwords in table engine settings as `[HIDDEN]` |
| Query history | Result/scan row fidelity | `system.query_log`: `SELECT` queries sent by clients that read a table in your databases, from the last 30 days unless you give a time window. We take the query text, status (succeeded, failed, cancelled), start time, duration, result rows, and rows and bytes read |
| Statistics (optional, off by default) | Closer column distributions | Row counts, size on disk and partition counts from `system.tables` and `system.parts`; computed with aggregate queries: null counts, approximate distinct counts, lengths; min/max, top values and quantiles only if you agree to share values |

No table rows are read or exported. The statistics queries, if you enable them, return only
aggregates.

## Prerequisites

- `clickhouse-client`, connected as a user with the privileges below.
- Query logging must be on. It is on by default (`log_queries = 1`). Your server keeps the log for
  as long as its `query_log` settings allow, which may be less than 30 days.
- On a new server, `system.query_log` exists only after the first queries have been logged.

Privileges for a dedicated read-only user (replace `my_database`, and repeat the lines that name
it for every database you extract):

```sql
CREATE USER wdg_reader IDENTIFIED BY '<password>' SETTINGS readonly = 1;
GRANT SHOW TABLES, SHOW COLUMNS ON my_database.* TO wdg_reader;
GRANT SELECT ON system.query_log TO wdg_reader;
-- only for statistics:
GRANT SELECT ON system.parts TO wdg_reader;
GRANT SELECT ON my_database.* TO wdg_reader;
```

The extraction only reads: every query runs with `readonly = 1`.

### Clusters and ClickHouse Cloud

Each server keeps its own `system.query_log`, with the queries that clients sent to that server.
The script reads the log of the server it connects to. If clients send queries to several
servers (a cluster, or a ClickHouse Cloud service with several replicas), either run the script
against each of them, or, in the `query_history` step, replace `FROM system.query_log` with
`FROM clusterAllReplicas('<cluster name>', system.query_log)`. ClickHouse Cloud services use the
cluster name `default`. This has not been checked yet.

## Extract by hand

Save the script below as `extract_clickhouse.sh`. Replace every `my_database` with your database
name. If the name has characters other than letters, digits and `_`, ask us for a generated
script instead. Then run it with the connection options you normally give `clickhouse-client`:

```sh
export CLICKHOUSE_PASSWORD='<password>'
sh extract_clickhouse.sh --host <your host> --secure --user wdg_reader
```

It writes `context.json`, `tables.csv`, `columns.csv`, `ddl.jsonl` and `query_history.jsonl` into
`bundle/`. Older `clickhouse-client` versions do not read `CLICKHOUSE_PASSWORD`; put the password
in the client's configuration file instead.

To extract several databases, repeat the `("database" = 'my_database')` condition with `OR`, and
add the database to the list in `hasAny("ql"."databases", [...])`, in both forms that list shows.

<!-- generated:script -->
```sh
#!/bin/sh
# workload-extractor: ClickHouse extraction script
# It only reads (every query runs with readonly=1) and writes the files below. Run it with
# the clickhouse-client connection options you normally use; the password can come from
# CLICKHOUSE_PASSWORD (recent clients) or the client's config file:
#   sh extract_clickhouse.sh --host <host> --secure --user <user>
# request: {"exclude": [], "history_window": null, "include": [], "schemas": ["my_database"], "stats": false, "stats_columns_exclude": [], "stats_columns_include": [], "stats_sample_percent": null, "stats_values": false, "tables": []}

set -u
OUT=bundle
mkdir -p "$OUT"

# step context -> bundle/context.json
: > "$OUT/context.json"
clickhouse-client "$@" --readonly=1 --format=TSVRaw >> "$OUT/context.json" <<'WDG_SQL' || { rm -f "$OUT/context.json"; echo "workload-extractor: step context failed" >&2; }
/* workload-extractor */
SELECT concat('{', arrayStringConcat(arrayMap((__wdg_k, __wdg_v) -> concat(__wdg_k, if(isNull(__wdg_v), 'null', concat('"', if(match(assumeNotNull(__wdg_v), '[\\x00-\\x1f]'), arrayStringConcat(arrayMap(__wdg_ch -> multiIf(__wdg_ch = '\\', '\\\\', __wdg_ch = '"', '\\"', __wdg_ch = '\n', '\\n', __wdg_ch = '\r', '\\r', __wdg_ch = '\t', '\\t', __wdg_ch = '\b', '\\b', __wdg_ch = '\f', '\\f', __wdg_ch < ' ', concat('\\u00', lower(hex(__wdg_ch))), __wdg_ch), splitByRegexp('', assumeNotNull(__wdg_v)))), replaceAll(replaceAll(assumeNotNull(__wdg_v), '\\', '\\\\'), '"', '\\"')), '"'))), ['"server_time":', '"engine_version":', '"current_user":', '"current_role":', '"current_catalog":', '"current_schema":'], ["server_time", "engine_version", "current_user", "current_role", "current_catalog", "current_schema"]), ','), '}') AS "__wdg_line"
FROM (
/* workload-extractor */
SELECT
    concat(replaceOne(toString(now64(3, 'UTC')), ' ', 'T'), 'Z') AS "server_time",
    version() AS "engine_version",
    currentUser() AS "current_user",
    nullIf(arrayStringConcat(arraySort(currentRoles()), ','), '') AS "current_role",
    CAST(NULL AS Nullable(String)) AS "current_catalog",
    currentDatabase() AS "current_schema"
)
WDG_SQL

# step list_tables -> bundle/tables.csv
printf '%s\n' '"catalog","schema","name","kind"' > "$OUT/tables.csv"
clickhouse-client "$@" --readonly=1 --format=TSVRaw >> "$OUT/tables.csv" <<'WDG_SQL' || { rm -f "$OUT/tables.csv"; echo "workload-extractor: step list_tables failed" >&2; }
/* workload-extractor */
SELECT arrayStringConcat(arrayMap(__wdg_v -> if(isNull(__wdg_v), '', concat('"', replaceAll(assumeNotNull(__wdg_v), '"', '""'), '"')), ["catalog", "schema", "name", "kind"]), ',') AS "__wdg_line"
FROM (
/* workload-extractor */
SELECT
    CAST(NULL AS Nullable(String)) AS "catalog",
    "database" AS "schema",
    "name" AS "name",
    multiIf("engine" = 'View', 'view', "engine" = 'MaterializedView', 'materialized_view', 'table') AS "kind"
FROM system.tables
WHERE NOT "is_temporary" AND NOT startsWith("name", '.inner') AND (("database" = 'my_database'))
ORDER BY "schema", "name"
)
ORDER BY "schema", "name"
WDG_SQL

# step list_columns -> bundle/columns.csv
printf '%s\n' '"catalog","schema","table","column","ordinal","data_type","nullable"' > "$OUT/columns.csv"
clickhouse-client "$@" --readonly=1 --format=TSVRaw >> "$OUT/columns.csv" <<'WDG_SQL' || { rm -f "$OUT/columns.csv"; echo "workload-extractor: step list_columns failed" >&2; }
/* workload-extractor */
SELECT arrayStringConcat(arrayMap(__wdg_v -> if(isNull(__wdg_v), '', concat('"', replaceAll(assumeNotNull(__wdg_v), '"', '""'), '"')), ["catalog", "schema", "table", "column", "ordinal", "data_type", "nullable"]), ',') AS "__wdg_line"
FROM (
/* workload-extractor */
SELECT
    CAST(NULL AS Nullable(String)) AS "catalog",
    "database" AS "schema",
    "table" AS "table",
    "name" AS "column",
    toString("position") AS "ordinal",
    "type" AS "data_type",
    if(startsWith("type", 'Nullable(') OR startsWith("type", 'LowCardinality(Nullable('), 'true', 'false') AS "nullable"
FROM system.columns
WHERE "default_kind" != 'EPHEMERAL' AND NOT startsWith("table", '.inner') AND (("database" = 'my_database'))
ORDER BY "schema", "table", toUInt64("ordinal")
)
ORDER BY "schema", "table", toUInt64("ordinal")
WDG_SQL

# step ddl -> bundle/ddl.jsonl
: > "$OUT/ddl.jsonl"
clickhouse-client "$@" --readonly=1 --format=TSVRaw >> "$OUT/ddl.jsonl" <<'WDG_SQL' || { rm -f "$OUT/ddl.jsonl"; echo "workload-extractor: step ddl failed" >&2; }
/* workload-extractor */
SELECT concat('{', arrayStringConcat(arrayMap((__wdg_k, __wdg_v) -> concat(__wdg_k, if(isNull(__wdg_v), 'null', concat('"', if(match(assumeNotNull(__wdg_v), '[\\x00-\\x1f]'), arrayStringConcat(arrayMap(__wdg_ch -> multiIf(__wdg_ch = '\\', '\\\\', __wdg_ch = '"', '\\"', __wdg_ch = '\n', '\\n', __wdg_ch = '\r', '\\r', __wdg_ch = '\t', '\\t', __wdg_ch = '\b', '\\b', __wdg_ch = '\f', '\\f', __wdg_ch < ' ', concat('\\u00', lower(hex(__wdg_ch))), __wdg_ch), splitByRegexp('', assumeNotNull(__wdg_v)))), replaceAll(replaceAll(assumeNotNull(__wdg_v), '\\', '\\\\'), '"', '\\"')), '"'))), ['"catalog":', '"schema":', '"name":', '"kind":', '"sql":'], ["catalog", "schema", "name", "kind", "sql"]), ','), '}') AS "__wdg_line"
FROM (
/* workload-extractor */
SELECT
    CAST(NULL AS Nullable(String)) AS "catalog",
    "database" AS "schema",
    "name" AS "name",
    multiIf("engine" = 'View', 'view', "engine" = 'MaterializedView', 'materialized_view', 'table') AS "kind",
    toValidUTF8("create_table_query") AS "sql"
FROM system.tables
WHERE NOT "is_temporary" AND NOT startsWith("name", '.inner') AND "create_table_query" != '' AND (("database" = 'my_database'))
ORDER BY "schema", "name"
)
ORDER BY "schema", "name"
WDG_SQL

# step query_history -> bundle/query_history.jsonl
: > "$OUT/query_history.jsonl"
clickhouse-client "$@" --readonly=1 --format=TSVRaw >> "$OUT/query_history.jsonl" <<'WDG_SQL' || { rm -f "$OUT/query_history.jsonl"; echo "workload-extractor: step query_history failed" >&2; }
/* workload-extractor */
SELECT concat('{', arrayStringConcat(arrayMap((__wdg_k, __wdg_v) -> concat(__wdg_k, if(isNull(__wdg_v), 'null', concat('"', if(match(assumeNotNull(__wdg_v), '[\\x00-\\x1f]'), arrayStringConcat(arrayMap(__wdg_ch -> multiIf(__wdg_ch = '\\', '\\\\', __wdg_ch = '"', '\\"', __wdg_ch = '\n', '\\n', __wdg_ch = '\r', '\\r', __wdg_ch = '\t', '\\t', __wdg_ch = '\b', '\\b', __wdg_ch = '\f', '\\f', __wdg_ch < ' ', concat('\\u00', lower(hex(__wdg_ch))), __wdg_ch), splitByRegexp('', assumeNotNull(__wdg_v)))), replaceAll(replaceAll(assumeNotNull(__wdg_v), '\\', '\\\\'), '"', '\\"')), '"'))), ['"query_id":', '"sql":', '"session_catalog":', '"session_schema":', '"status":', '"started_at":', '"duration_ms":', '"result_rows":', '"rows_scanned":', '"bytes_scanned":'], ["query_id", "sql", "session_catalog", "session_schema", "status", "started_at", "duration_ms", "result_rows", "rows_scanned", "bytes_scanned"]), ','), '}') AS "__wdg_line"
FROM (
/* workload-extractor */
SELECT
    "ql"."query_id" AS "query_id",
    toValidUTF8("ql"."query") AS "sql",
    CAST(NULL AS Nullable(String)) AS "session_catalog",
    toString("ql"."current_database") AS "session_schema",
    multiIf("ql"."type" = 'QueryFinish', 'succeeded', startsWith(errorCodeToName("ql"."exception_code"), 'QUERY_WAS_CANCELLED'), 'cancelled', 'failed') AS "status",
    concat(replaceOne(substring(toString(toTimeZone("ql"."query_start_time_microseconds", 'UTC')), 1, 23), ' ', 'T'), 'Z') AS "started_at",
    toString("ql"."query_duration_ms") AS "duration_ms",
    if("ql"."type" = 'QueryFinish', toString("ql"."result_rows"), NULL) AS "result_rows",
    toString("ql"."read_rows") AS "rows_scanned",
    toString("ql"."read_bytes") AS "bytes_scanned"
FROM system.query_log AS "ql"
WHERE "ql"."type" IN ('QueryFinish', 'ExceptionBeforeStart', 'ExceptionWhileProcessing')
    AND "ql"."is_initial_query" = 1
    AND "ql"."query_kind" = 'Select'
    AND "ql"."event_date" >= today() - 31 AND "ql"."query_start_time" >= now() - INTERVAL 30 DAY
    AND hasAny("ql"."databases", ['my_database', '`my_database`'])
    AND position("ql"."query", '/* workload-extractor */') = 0
ORDER BY "started_at", "query_id"
)
ORDER BY "started_at", "query_id"
WDG_SQL

# step table_stats -> bundle/table_stats.csv
# skipped: statistics are off (stats=True enables them)

# step column_stats -> bundle/column_stats.csv
# skipped: statistics are off (stats=True enables them)
```
<!-- /generated:script -->

## Statistics (optional)

Statistics queries name your exact tables and columns, so we generate them for you: send us
`bundle/tables.csv` and `bundle/columns.csv` from the step above, and say whether values (min/max,
top values, quantiles) may be included. You get back a second script that writes
`table_stats.csv` and `column_stats.csv`.

What to know before you run it:

- Row counts and sizes come from ClickHouse's own metadata; no table is read for them. A row count
  includes rows that are not merged yet (for example duplicates in a `ReplacingMergeTree`). The
  size is the compressed size on disk.
- Column statistics read each table once, plus once per column for its top values. Distinct
  counts are approximate (`uniq`). Lengths are in bytes. Quantiles are exact
  (`quantilesExactLow`), which needs memory for every value of a column; for large tables, ask for
  a sample.
- A sample is chosen by a hash of each row's values: the same rows on every run. ClickHouse still
  reads the whole table; only the aggregation is smaller. Rows that are exactly equal are all in or
  all out of the sample.
- Statistics read tables only, not views or materialized views. Tables whose engine reads another
  system (for example `MySQL`, `S3`, `URL` or `Kafka`) are read as well: leave them out with an
  exclude pattern.

## Other ways to extract

- **Generated script**: send us the table names (`database.table`) or the database names, and we
  send back a ready-to-run script, with statistics if you want them.
- **Connection**: run the extraction yourself with the `workload-extractor` Python package
  (`pip install "workload-extractor[clickhouse]"`), so nothing leaves your machine until you send
  the bundle. The password comes from `CLICKHOUSE_PASSWORD`, never from the URL:

  ```python
  from workload_extractor import extract

  extract.run(
      "clickhouse",
      url="clickhouses://wdg_reader@your-host:8443/",  # clickhouse://...:8123 without TLS
      schemas=["my_database"],
      out_dir="bundle/",
  )
  ```

  To use your own `clickhouse-connect` client (any login it supports), wrap it:

  ```python
  import clickhouse_connect
  from workload_extractor import extract
  from workload_extractor.engines.clickhouse import Connection

  client = clickhouse_connect.get_client(host="your-host", username="wdg_reader", password="...",
                                         secure=True, settings={"readonly": 1})
  extract.run("clickhouse", connection=Connection(client), schemas=["my_database"], out_dir="bundle/")
  ```

## What to send us

The whole `bundle/` folder.
