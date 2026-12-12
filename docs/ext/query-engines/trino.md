# Trino

**Checked against open-source Trino 484 in Docker.** This page is for a Trino server you run
yourself. For Starburst Galaxy, see [Starburst Galaxy](starburst-galaxy.md).

## What we collect

| Item | Needed for | Source in Trino |
|---|---|---|
| Tables, views and their columns | Always | `<catalog>.information_schema.tables` and `.columns`, plus `system.metadata.materialized_views` to recognise materialized views |
| CREATE statements | Always | `SHOW CREATE TABLE`, `SHOW CREATE VIEW` or `SHOW CREATE MATERIALIZED VIEW`, one per table |
| Query history | Result/scan row fidelity | `system.runtime.queries`: only the recent queries your coordinator still holds in memory (see [Query history](#query-history)) |
| Statistics (optional, off by default) | Closer column distributions | Computed with aggregate queries: row counts, null counts, approximate distinct counts, lengths; min/max, top values and quantiles only if you agree to share values |

No table rows are read or exported. The statistics queries, if you enable them, return only
aggregates.

## Prerequisites

- A Trino user that can see the catalogs, schemas and tables to extract. `SHOW CREATE` needs the
  same visibility; statistics need `SELECT` on each table.
- For query history, the user must be allowed to view other users' queries. Every user can
  always see their own queries in `system.runtime.queries`. With Trino's default access control,
  every user can see every query. With file-based access control, add a query rule that lets the
  extracting user view queries of all owners, for example:

  ```json
  {"queries": [{"user": "wdg_reader", "queryOwner": ".*", "allow": ["view"]}]}
  ```

  Query rules apply top to bottom and the first match wins, so put this rule before broader
  rules. Without this right, the history holds only the extracting user's own queries.
- The [Trino command line client](https://trino.io/docs/current/client/cli.html) to run the
  script below, or Python for the `workload-extractor` package.
- Your server address (for example `https://trino.example.com:443`) and your user name.

## Extract by hand

Save the script below as `extract_trino.sh`. Replace `my_catalog` and `my_schema` with your
catalog and schema (keep the quotes), then run:

```sh
export TRINO_SERVER=https://trino.example.com:443
export TRINO_USER=wdg_reader
export TRINO_PASSWORD='<your password>'   # only if your server uses password logins
sh extract_trino.sh
```

Trino accepts passwords over HTTPS only. Without `TRINO_PASSWORD`, the client connects without a
password. For other logins (Kerberos, OAuth 2.0, certificates), add the
[client options](https://trino.io/docs/current/client/cli.html) you normally use to the `run()`
line of the script.

It writes `context.json`, `tables.csv`, `columns.csv` and `query_history.jsonl` into `bundle/`.
To extract several schemas, repeat the `("table_schema" = 'my_schema')` condition with `OR`, or
send us the schema names and we generate the script for you. A step that fails prints
`failed: <file>` and the script goes on.

CREATE statements are one statement per table, so they need your table list first: send us
`bundle/tables.csv` and `bundle/columns.csv`, and you get back a second script that saves each
CREATE statement as `bundle/ddl/0001.sql`, `bundle/ddl/0002.sql`, and so on.

<!-- generated:script -->
```sh
#!/bin/sh
# workload-extractor: trino extraction script
# Needs the Trino command line client: https://trino.io/docs/current/client/cli.html
# Set these first (a password, if your server needs one, is read from the environment):
#   export TRINO_SERVER=https://trino.example.com:443    (or http://<host>:8080)
#   export TRINO_USER=<user>
#   export TRINO_PASSWORD=<your password>                 (only for password logins, over https)
# It only reads; it writes the files below. Run it with:  sh <this script>
# request: {"exclude": [], "history_window": null, "include": [], "schemas": ["my_catalog.my_schema"], "stats": false, "stats_columns_exclude": [], "stats_columns_include": [], "stats_sample_percent": null, "stats_values": false, "tables": []}
set -u
OUT=bundle
mkdir -p "$OUT" || exit 1
run() { trino --server "$TRINO_SERVER" --user "$TRINO_USER" ${TRINO_PASSWORD:+--password} --output-format "$1"; }

# step context -> bundle/context.json
run JSON > "$OUT/context.json" <<'WDG_SQL_END' || { rm -f "$OUT/context.json"; echo 'failed: context.json' >&2; }
/* workload-extractor */
SELECT
    CAST(at_timezone(current_timestamp, 'UTC') AS VARCHAR) AS "server_time",
    CAST(version() AS VARCHAR) AS "engine_version",
    CAST(current_user AS VARCHAR) AS "current_user",
    CAST(NULL AS VARCHAR) AS "current_role",
    CAST(current_catalog AS VARCHAR) AS "current_catalog",
    CAST(current_schema AS VARCHAR) AS "current_schema";
WDG_SQL_END

# step list_tables -> bundle/tables.csv
run CSV_HEADER > "$OUT/tables.csv" <<'WDG_SQL_END' || { rm -f "$OUT/tables.csv"; echo 'failed: tables.csv' >&2; }
/* workload-extractor */
SELECT * FROM (
SELECT
        CAST(t.table_catalog AS VARCHAR) AS "catalog",
        CAST(t.table_schema AS VARCHAR) AS "schema",
        CAST(t.table_name AS VARCHAR) AS "name",
        CASE WHEN m.name IS NOT NULL THEN 'materialized_view' WHEN t.table_type = 'VIEW' THEN 'view' ELSE 'table' END AS "kind"
    FROM "my_catalog"."information_schema"."tables" AS t
    LEFT JOIN (
        SELECT schema_name, name FROM system.metadata.materialized_views WHERE catalog_name = 'my_catalog'
    ) AS m ON m.schema_name = t.table_schema AND m.name = t.table_name
    WHERE "table_schema" <> 'information_schema' AND (("table_schema" = 'my_schema'))
)
ORDER BY "catalog", "schema", "name";
WDG_SQL_END

# step list_columns -> bundle/columns.csv
run CSV_HEADER > "$OUT/columns.csv" <<'WDG_SQL_END' || { rm -f "$OUT/columns.csv"; echo 'failed: columns.csv' >&2; }
/* workload-extractor */
SELECT "catalog", "schema", "table", "column", "ordinal", "data_type", "nullable" FROM (
SELECT
        CAST(table_catalog AS VARCHAR) AS "catalog",
        CAST(table_schema AS VARCHAR) AS "schema",
        CAST(table_name AS VARCHAR) AS "table",
        CAST(column_name AS VARCHAR) AS "column",
        CAST(ordinal_position AS VARCHAR) AS "ordinal",
        CAST(data_type AS VARCHAR) AS "data_type",
        CASE WHEN is_nullable = 'YES' THEN 'true' ELSE 'false' END AS "nullable",
        ordinal_position AS "position"
    FROM "my_catalog"."information_schema"."columns"
    WHERE "table_schema" <> 'information_schema' AND (("table_schema" = 'my_schema'))
)
ORDER BY "catalog", "schema", "table", "position";
WDG_SQL_END

# step ddl -> bundle/ddl.jsonl
# needs_discovery: run list_tables and list_columns first, then render again with discovered=<their folder>

# step query_history -> bundle/query_history.jsonl
run JSON > "$OUT/query_history.jsonl" <<'WDG_SQL_END' || { rm -f "$OUT/query_history.jsonl"; echo 'failed: query_history.jsonl' >&2; }
/* workload-extractor */
SELECT
    CAST(query_id AS VARCHAR) AS "query_id",
    CAST(query AS VARCHAR) AS "sql",
    CAST(NULL AS VARCHAR) AS "session_catalog",
    CAST(NULL AS VARCHAR) AS "session_schema",
    CASE
        WHEN state = 'FINISHED' THEN 'succeeded'
        WHEN state = 'FAILED' AND error_code = 'USER_CANCELED' THEN 'cancelled'
        WHEN state = 'FAILED' THEN 'failed'
        ELSE 'unknown'
    END AS "status",
    to_iso8601(CAST(at_timezone(created, 'UTC') AS TIMESTAMP(3))) || 'Z' AS "started_at",
    CAST(date_diff('millisecond', created, "end") AS VARCHAR) AS "duration_ms",
    CAST(NULL AS VARCHAR) AS "result_rows",
    CAST(NULL AS VARCHAR) AS "rows_scanned",
    CAST(NULL AS VARCHAR) AS "bytes_scanned"
FROM "system"."runtime"."queries"
WHERE CAST(at_timezone(created, 'UTC') AS TIMESTAMP(3)) >= CAST(at_timezone(current_timestamp, 'UTC') AS TIMESTAMP(3)) - INTERVAL '30' DAY
    AND NOT starts_with(query, '/* workload-extractor */')
    AND NOT regexp_like(query, '(?i)^\s*(insert|update|delete|merge|create|drop|alter|truncate|comment|grant|revoke|deny|set|reset|use|show|describe|desc|explain|call|prepare|execute|deallocate|start|commit|rollback|analyze|refresh)\b')
ORDER BY created, query_id;
WDG_SQL_END

# step table_stats -> bundle/table_stats.csv
# skipped: statistics are off (stats=True enables them)

# step column_stats -> bundle/column_stats.csv
# skipped: statistics are off (stats=True enables them)
```
<!-- /generated:script -->

Every query in the script starts with the comment `/* workload-extractor */`. The query history
leaves out queries that start with it, so the extraction does not appear in its own history.

## Query history

Open-source Trino keeps no lasting query history. `system.runtime.queries` lists only the queries
the coordinator still holds in memory:

- By default, Trino keeps each finished query for at least 15 minutes (`query.min-expire-age`);
  after that, only the last 100 finished queries (`query.max-history`). Older queries are dropped.
- A restart of the coordinator clears the list.

The script exports, for the last 30 days (or the period you ask for) of what is still held: query
ID, query text, status (succeeded, failed, cancelled; queries still running are marked unknown),
start time and duration. This table has no session catalog and schema, result rows, or rows and
bytes read, so these stay empty. Without the session catalog and schema, a query that names a
table without its schema (`FROM orders`) is matched by name alone: if more than one of the schemas
you export has a table with that name, that query is planned less precisely. Statements that do not read data (`INSERT`, `CREATE`, `DROP`,
`SHOW`, `DESCRIBE`, `EXPLAIN`, `SET` and similar) are left out. History is filtered by time only,
not by table: we drop queries on other tables when we read it.

To give us more history:

- **Raise the limits** on the coordinator before your workload runs, for example
  `query.max-history=5000` and `query.min-expire-age=1d` in `config.properties`, then extract
  before the next restart. This uses more coordinator memory.
- **Record history with an event listener.** Trino can write every query to a MySQL database
  ([MySQL event listener](https://trino.io/docs/current/admin/event-listeners-mysql.html), table
  `trino_queries`) or send it to an HTTP endpoint
  ([HTTP event listener](https://trino.io/docs/current/admin/event-listeners-http.html)). Send us
  an export of the queries from there: query text, status, start time and, if recorded, catalog,
  schema and row counts. The script does not read these yet; tell us which listener you use.
- **Send your queries as `.sql` files** (one or more statements per file).

## Statistics (optional)

Statistics queries name your exact tables and columns, so we generate them for you: send us
`bundle/tables.csv` and `bundle/columns.csv`, and say whether values (min/max, top values,
quantiles) may be included. You get back a script that writes `table_stats.csv` and
`column_stats.csv`.

- Row counts are exact (`count(*)`); column statistics read each table once, plus once per column
  for its top values if values are included.
- Distinct counts and quantiles are approximate (`approx_distinct`, `approx_percentile`).
  Quantiles are computed for numbers only.
- Nested columns (arrays, maps, rows, JSON) get only a null count. Binary columns get lengths but
  no values.
- On a sample (`TABLESAMPLE BERNOULLI`), Trino cannot fix the sample: each run reads a different
  sample, so sampled statistics differ slightly between runs.
- Views are not scanned.

## Other ways to extract

- **Generated script**: send us the fully qualified table names (or schemas) and we send back a
  ready-to-run script, with statistics if you want them.
- **Connection**: run the extraction yourself with the `workload-extractor` Python package
  (`pip install "workload-extractor[trino]"`), so nothing leaves your machine until you send the
  bundle. Pass a connection URL:

  ```python
  from workload_extractor import extract

  extract.run(
      "trino",
      url="trinos://wdg_reader@trino.example.com:443/my_catalog",
      schemas=["my_catalog.my_schema"],
      out_dir="bundle/",
  )
  ```

  `trino://` connects over HTTP (port 8080 if none is given), `trinos://` over HTTPS (port 443).
  The password, if you need one, comes from the `TRINO_PASSWORD` environment variable, never from
  the URL, and only with `trinos://`. For other logins, make the connection with the `trino`
  package and pass it as `connection=`:

  ```python
  import os

  import trino
  from workload_extractor import extract

  con = trino.dbapi.connect(
      host="trino.example.com",
      port=443,
      http_scheme="https",
      user="wdg_reader",
      auth=trino.auth.BasicAuthentication("wdg_reader", os.environ["TRINO_PASSWORD"]),
  )
  extract.run("trino", connection=con, schemas=["my_catalog.my_schema"], out_dir="bundle/")
  ```

  Names are matched in lower case, as Trino stores them, so `Sales.Orders` and `sales.orders` are
  the same table. `schemas` also takes `my_catalog.*` for a whole catalog; `include` and `exclude`
  take name patterns with `*` and `?`, matched ignoring case.

## What to send us

The whole `bundle/` folder (with the `ddl/` folder if you used the script).
