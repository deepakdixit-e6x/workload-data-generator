# Starburst Galaxy

**Draft: verified against open-source Trino 484, not yet against Starburst Galaxy.** The query
history part follows the Starburst Galaxy documentation and has not been run on Galaxy yet.

## What we collect

| Item | Needed for | Source in Starburst Galaxy |
|---|---|---|
| Tables, views and their columns | Always | `<catalog>.information_schema.tables` and `.columns`, plus `system.metadata.materialized_views` to recognise materialized views |
| CREATE statements | Always | `SHOW CREATE TABLE`, `SHOW CREATE VIEW` or `SHOW CREATE MATERIALIZED VIEW`, one per table |
| Query history | Result/scan row fidelity | `galaxy_telemetry.public.query_history`: the last 30 days, all clusters of your account |
| Statistics (optional, off by default) | Closer column distributions | Computed with aggregate queries: row counts, null counts, approximate distinct counts, lengths; min/max, top values and quantiles only if you agree to share values |

No table rows are read or exported. The statistics queries, if you enable them, return only
aggregates.

## Prerequisites

- A role that can see the catalogs, schemas and tables to extract. `SHOW CREATE` needs the same
  visibility; statistics need **Select from table** on each table.
- For query history: the `galaxy_telemetry` catalog. It is read-only, owned by `accountadmin`,
  and other roles can be granted access to it. It can only be queried from a cluster in AWS
  `us-east-1` that has the catalog added: add it to such a cluster and run the extraction there.
- The [Trino command line client](https://trino.io/docs/current/client/cli.html) to run the
  script below, or Python for the `workload-extractor` package.
- Your cluster's host name and your Galaxy user name with a role (`<email>/<role>`), shown under
  **Connection info** for the cluster in Galaxy.

## Extract by hand

Save the script below as `extract_galaxy.sh`. Replace `my_catalog` and `my_schema` with your
catalog and schema (keep the quotes), then run:

```sh
export GALAXY_HOST=<account>-<cluster>.trino.galaxy.starburst.io
export GALAXY_USER='me@example.com/reader'
export TRINO_PASSWORD='<your password>'
sh extract_galaxy.sh
```

It writes `context.json`, `tables.csv`, `columns.csv` and `query_history.jsonl` into `bundle/`.
To extract several schemas, repeat the `("table_schema" = 'my_schema')` condition with `OR`, or
send us the schema names and we generate the script for you. A step that fails (for example query
history without access to `galaxy_telemetry`) prints `failed: <file>` and the script goes on.

CREATE statements are one statement per table, so they need your table list first: send us
`bundle/tables.csv` and `bundle/columns.csv`, and you get back a second script that saves each
CREATE statement as `bundle/ddl/0001.sql`, `bundle/ddl/0002.sql`, and so on.

<!-- generated:script -->
```sh
#!/bin/sh
# workload-extractor: starburst-galaxy extraction script
# Needs the Trino command line client: https://trino.io/docs/current/client/cli.html
# Set these first (the password is read from the environment, never stored):
#   export GALAXY_HOST=<account>-<cluster>.trino.galaxy.starburst.io
#   export GALAXY_USER=<email>/<role>        for example me@example.com/reader
#   export TRINO_PASSWORD=<your password>
# It only reads; it writes the files below. Run it with:  sh <this script>
# request: {"exclude": [], "history_window": null, "include": [], "schemas": ["my_catalog.my_schema"], "stats": false, "stats_columns_exclude": [], "stats_columns_include": [], "stats_sample_percent": null, "stats_values": false, "tables": []}
set -u
OUT=bundle
mkdir -p "$OUT" || exit 1
run() { trino --server "https://$GALAXY_HOST:443" --user "$GALAXY_USER" --password --output-format "$1"; }

# step context -> bundle/context.json
run JSON > "$OUT/context.json" <<'WDG_SQL_END' || { rm -f "$OUT/context.json"; echo 'failed: context.json' >&2; }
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
SELECT
    CAST(query_id AS VARCHAR) AS "query_id",
    CAST(query AS VARCHAR) AS "sql",
    CAST(session_catalog AS VARCHAR) AS "session_catalog",
    CAST(session_schema AS VARCHAR) AS "session_schema",
    CASE
        WHEN query_state = 'FINISHED' THEN 'succeeded'
        WHEN query_state = 'FAILED' AND error_code_name = 'USER_CANCELED' THEN 'cancelled'
        WHEN query_state = 'FAILED' THEN 'failed'
        ELSE 'unknown'
    END AS "status",
    to_iso8601(CAST(create_time AS TIMESTAMP(3))) || 'Z' AS "started_at",
    CAST(date_diff('millisecond', create_time, end_time) AS VARCHAR) AS "duration_ms",
    CAST(output_rows AS VARCHAR) AS "result_rows",
    CAST(physical_input_rows AS VARCHAR) AS "rows_scanned",
    CAST(physical_input_bytes AS VARCHAR) AS "bytes_scanned"
FROM "galaxy_telemetry"."public"."query_history"
WHERE CAST(create_time AS TIMESTAMP(3)) >= CAST(at_timezone(current_timestamp, 'UTC') AS TIMESTAMP(3)) - INTERVAL '30' DAY
ORDER BY create_time, query_id;
WDG_SQL_END

# step table_stats -> bundle/table_stats.csv
# skipped: statistics are off (stats=True enables them)

# step column_stats -> bundle/column_stats.csv
# skipped: statistics are off (stats=True enables them)
```
<!-- /generated:script -->

## Query history

Galaxy keeps the last 30 days of queries from all clusters of your account in
`galaxy_telemetry.public.query_history`. New queries appear about two hours after they finish.
The script exports, for the last 30 days (or the period you ask for): query ID, query text,
session catalog and schema, status, start time, duration, result rows, and rows and bytes read.
History is filtered by time only, not by table: we drop queries on other tables when we read it.

Not possible:

- History older than 30 days. To cover a longer period, extract every few weeks.
- Without access to `galaxy_telemetry` (or without a cluster in AWS `us-east-1`), there is no SQL
  source for history. Send your queries as `.sql` files instead (one or more statements per file).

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
  (`pip install "workload-extractor[starburst-galaxy]"`), so nothing leaves your machine until you
  send the bundle. Make the connection with the `trino` package, which supports password and
  OAuth logins:

  ```python
  import os

  import trino
  from workload_extractor import extract

  con = trino.dbapi.connect(
      host="<account>-<cluster>.trino.galaxy.starburst.io",
      port=443,
      http_scheme="https",
      user="me@example.com/reader",
      auth=trino.auth.BasicAuthentication("me@example.com/reader", os.environ["TRINO_PASSWORD"]),
  )
  extract.run("starburst-galaxy", connection=con, schemas=["my_catalog.my_schema"], out_dir="bundle/")
  ```

  Names are matched in lower case, as Trino stores them, so `Sales.Orders` and `sales.orders` are
  the same table. `schemas` also takes `my_catalog.*` for a whole catalog; `include` and `exclude`
  take name patterns with `*` and `?`, matched ignoring case.

## What to send us

The whole `bundle/` folder (with the `ddl/` folder if you used the script).
