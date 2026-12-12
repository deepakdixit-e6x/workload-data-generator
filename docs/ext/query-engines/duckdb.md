# DuckDB

Checked against DuckDB 2.0.1.

## What we collect

| Item | Needed for | Source in DuckDB |
|---|---|---|
| Tables, views and their columns | Always | `duckdb_tables()`, `duckdb_views()`, `duckdb_columns()` |
| CREATE statements | Always | The `sql` column of `duckdb_tables()` and `duckdb_views()` (constraints included) |
| Query history | Result/scan row fidelity | Not available: DuckDB keeps no query history. Send your queries as `.sql` files instead |
| Statistics (optional, off by default) | Closer column distributions | Computed with aggregate queries: row counts, null counts, approximate distinct counts, lengths; min/max, top values and quantiles only if you agree to share values |

No table rows are read or exported. The statistics queries, if you enable them, return only
aggregates.

## Prerequisites

- The DuckDB command line client, and read access to the database file.
- The file is opened read-only (`-readonly`); nothing in it is changed.

## Extract by hand

Save the script below as `extract_duckdb.sql`, replace `my_schema` with your schema (keep the
quotes), and run:

```sh
mkdir -p bundle && duckdb -readonly your_database.duckdb -f extract_duckdb.sql
```

It writes `context.json`, `tables.csv`, `columns.csv` and `ddl.jsonl` into `bundle/`.
To extract several schemas, repeat the `("database_name" = current_database() AND
"schema_name" = 'my_schema')` condition with `OR`.

<!-- generated:script -->
```sql
-- workload-extractor: DuckDB extraction script
-- Run it from a shell; it only reads the database and writes the files below:
--   mkdir -p bundle && duckdb -readonly <database file> -f <this script>
-- request: {"exclude": [], "history_window": null, "include": [], "schemas": ["my_schema"], "stats": false, "stats_columns_exclude": [], "stats_columns_include": [], "stats_sample_percent": null, "stats_values": false, "tables": []}

-- step context -> bundle/context.json
COPY (
SELECT
    CAST(get_current_timestamp() AS VARCHAR) AS "server_time",
    version() AS "engine_version",
    CAST(session_user_name AS VARCHAR) AS "current_user",
    CAST(NULL AS VARCHAR) AS "current_role",
    current_database() AS "current_catalog",
    current_schema() AS "current_schema"
FROM (SELECT current_user AS session_user_name)
) TO 'bundle/context.json' (FORMAT JSON);

-- step list_tables -> bundle/tables.csv
COPY (
SELECT * FROM (
    SELECT database_name AS "catalog", schema_name AS "schema", table_name AS "name", 'table' AS "kind"
    FROM duckdb_tables()
    WHERE NOT internal AND NOT temporary AND ((lower("database_name") = lower(current_database()) AND lower("schema_name") = 'my_schema'))
    UNION ALL
    SELECT database_name, schema_name, view_name, 'view'
    FROM duckdb_views()
    WHERE NOT internal AND NOT temporary AND ((lower("database_name") = lower(current_database()) AND lower("schema_name") = 'my_schema'))
)
ORDER BY "catalog", "schema", "name"
) TO 'bundle/tables.csv' (HEADER, FORCE_QUOTE *);

-- step list_columns -> bundle/columns.csv
COPY (
SELECT
    database_name AS "catalog",
    schema_name AS "schema",
    table_name AS "table",
    column_name AS "column",
    CAST(column_index AS VARCHAR) AS "ordinal",
    data_type AS "data_type",
    CASE WHEN is_nullable THEN 'true' ELSE 'false' END AS "nullable"
FROM duckdb_columns()
WHERE NOT internal AND ((lower("database_name") = lower(current_database()) AND lower("schema_name") = 'my_schema'))
ORDER BY "catalog", "schema", "table", column_index
) TO 'bundle/columns.csv' (HEADER, FORCE_QUOTE *);

-- step ddl -> bundle/ddl.jsonl
COPY (
SELECT * FROM (
    SELECT database_name AS "catalog", schema_name AS "schema", table_name AS "name", 'table' AS "kind", sql AS "sql"
    FROM duckdb_tables()
    WHERE NOT internal AND NOT temporary AND ((lower("database_name") = lower(current_database()) AND lower("schema_name") = 'my_schema'))
    UNION ALL
    SELECT database_name, schema_name, view_name, 'view', sql
    FROM duckdb_views()
    WHERE NOT internal AND NOT temporary AND ((lower("database_name") = lower(current_database()) AND lower("schema_name") = 'my_schema'))
)
ORDER BY "catalog", "schema", "name"
) TO 'bundle/ddl.jsonl' (FORMAT JSON);

-- step query_history -> bundle/query_history.jsonl
-- unavailable: DuckDB keeps no query history. Send your queries as .sql files instead (one or more statements per file).

-- step table_stats -> bundle/table_stats.csv
-- skipped: statistics are off (stats=True enables them)

-- step column_stats -> bundle/column_stats.csv
-- skipped: statistics are off (stats=True enables them)
```
<!-- /generated:script -->

## Statistics (optional)

Statistics queries name your exact tables and columns, so we generate them for you: send us
`bundle/tables.csv` and `bundle/columns.csv` from the step above, and say whether values (min/max,
top values, quantiles) may be included. You get back a second script that writes
`table_stats.csv` and `column_stats.csv`.

## Other ways to extract

- **Generated script**: send us the fully qualified table names (or schemas) and we send back a
  ready-to-run script, with statistics if you want them.
- **Connection**: run the extraction yourself with the `workload-extractor` Python package
  (`pip install "workload-extractor[duckdb]"`), so nothing leaves your machine until you send the
  bundle:

  ```python
  from workload_extractor import extract

  extract.run("duckdb", url="duckdb:///your_database.duckdb", schemas=["my_schema"], out_dir="bundle/")
  ```

## What to send us

The whole `bundle/` folder, plus your queries as `.sql` files.
