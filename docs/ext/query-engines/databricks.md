# Databricks

**Draft: not yet checked against a live Databricks workspace.** The queries were checked for
syntax and tested on open-source Spark, which has no Unity Catalog or system tables.

This page is for workspaces that use Unity Catalog. Tables in the legacy `hive_metastore` catalog
are not listed by `system.information_schema`; see [Hive metastore](#hive-metastore) below.

## What we collect

| Item | Needed for | Source in Databricks |
|---|---|---|
| Tables, views and their columns | Always | `system.information_schema.tables` and `system.information_schema.columns` |
| CREATE statements | Always | `SHOW CREATE TABLE <table>`, one statement per table or view |
| Query history | Result/scan row fidelity | `system.query.history`: `SELECT` statements in a time window (default: the last 30 days) |
| Statistics (optional, off by default) | Closer column distributions | Computed with aggregate queries: row counts, null counts, approximate distinct counts, lengths; min/max, top values and quantiles only if you agree to share values |

No table rows are read or exported. The statistics queries, if you enable them, return only
aggregates.

Object types:

- Managed, external, shallow-clone and streaming tables are extracted as tables.
- Views and materialized views are extracted as views and materialized views.
- Foreign (federated) tables are left out. Extract them from the system that holds them.

## Prerequisites

- A SQL warehouse, or a cluster on Databricks Runtime 14.1 or later. `SHOW CREATE TABLE` on
  materialized views and streaming tables needs 14.1 or later.
- On the tables you want to extract: `USE CATALOG`, `USE SCHEMA`, and `SELECT` (or ownership).
  `SELECT` is also what statistics need:

  ```sql
  GRANT USE CATALOG ON CATALOG my_catalog TO `reader@example.com`;
  GRANT USE SCHEMA ON SCHEMA my_catalog.my_schema TO `reader@example.com`;
  GRANT SELECT ON SCHEMA my_catalog.my_schema TO `reader@example.com`;
  ```

- For query history: access to the `system.query.history` system table. By default only admins can
  read it. A metastore admin can grant it:

  ```sql
  GRANT USE CATALOG ON CATALOG system TO `reader@example.com`;
  GRANT USE SCHEMA ON SCHEMA system.query TO `reader@example.com`;
  GRANT SELECT ON TABLE system.query.history TO `reader@example.com`;
  ```

  Query text is shown as `<REDACTED>` unless the user is an account admin or a member of the
  `databricks_pii_access` account group. Without the full text the history is of no use to us.
  If you cannot grant this, send your queries as `.sql` files instead.

- `system.information_schema` shows only the objects the user has privileges on. A table that is
  missing from `tables.csv` usually means a missing grant.

Names are not case-sensitive in Unity Catalog and are stored in lower case. You can write table
and schema names in any case, quoted or not, and name patterns (such as `fct_*`) match in any case.
The extracted names are in lower case.

## Extract by hand

The queries below are for the schema `my_catalog.my_schema`; replace it with yours (keep the
quotes). To extract several schemas, repeat the ``(`table_catalog` = 'my_catalog' AND
`table_schema` = 'my_schema')`` condition with `OR`.

Run each query in a notebook attached to a SQL warehouse or cluster, and save its full result
under the file name given above it, in a folder named `bundle`: `.csv` as CSV with a header row,
`.json` and `.jsonl` as one JSON object per line. For example, in a Python cell (pass each query
without its final `;`):

```python
def save(query, name, folder="/Volumes/my_catalog/my_schema/my_volume/bundle"):
    df = spark.sql(query).toPandas()
    if name.endswith(".csv"):
        df.to_csv(f"{folder}/{name}", index=False)
    else:
        df.to_json(f"{folder}/{name}", orient="records", lines=True, force_ascii=False)
```

The `ddl` step needs the table list, so it runs in a second round: send us `bundle/tables.csv`
and `bundle/columns.csv` and we send back one `SHOW CREATE TABLE` statement per table. Save the
text of each result as the numbered file given above it (`bundle/ddl/0001.sql`, ...).

<!-- generated:script -->
```sql
-- workload-extractor: databricks extraction queries
-- Run each query and save its full result under the file name given above it,
-- as CSV with a header row (.csv) or one JSON object per line (.json, .jsonl).
-- request: {"exclude": [], "history_window": null, "include": [], "schemas": ["my_catalog.my_schema"], "stats": false, "stats_columns_exclude": [], "stats_columns_include": [], "stats_sample_percent": null, "stats_values": false, "tables": []}

-- step context: save as bundle/context.json
SELECT
    date_format(to_utc_timestamp(current_timestamp(), current_timezone()), 'yyyy-MM-dd\'T\'HH:mm:ss.SSS\'Z\'') AS `server_time`,
    CAST(version() AS STRING) AS `engine_version`,
    CAST(current_user() AS STRING) AS `current_user`,
    CAST(NULL AS STRING) AS `current_role`,
    CAST(current_catalog() AS STRING) AS `current_catalog`,
    CAST(current_schema() AS STRING) AS `current_schema`;

-- step list_tables: save as bundle/tables.csv
SELECT
    CAST(`table_catalog` AS STRING) AS `catalog`,
    CAST(`table_schema` AS STRING) AS `schema`,
    CAST(`table_name` AS STRING) AS `name`,
    CASE `table_type` WHEN 'MANAGED' THEN 'table' WHEN 'EXTERNAL' THEN 'table' WHEN 'MANAGED_SHALLOW_CLONE' THEN 'table' WHEN 'EXTERNAL_SHALLOW_CLONE' THEN 'table' WHEN 'STREAMING_TABLE' THEN 'table' WHEN 'VIEW' THEN 'view' WHEN 'MATERIALIZED_VIEW' THEN 'materialized_view' END AS `kind`
FROM `system`.`information_schema`.`tables`
WHERE `table_type` IN ('MANAGED', 'EXTERNAL', 'MANAGED_SHALLOW_CLONE', 'EXTERNAL_SHALLOW_CLONE', 'STREAMING_TABLE', 'VIEW', 'MATERIALIZED_VIEW') AND ((`table_catalog` = 'my_catalog' AND `table_schema` = 'my_schema'))
ORDER BY `catalog`, `schema`, `name`;

-- step list_columns: save as bundle/columns.csv
SELECT
    CAST(c.`table_catalog` AS STRING) AS `catalog`,
    CAST(c.`table_schema` AS STRING) AS `schema`,
    CAST(c.`table_name` AS STRING) AS `table`,
    CAST(c.`column_name` AS STRING) AS `column`,
    CAST(c.`ordinal_position` + 1 AS STRING) AS `ordinal`,
    CAST(c.`full_data_type` AS STRING) AS `data_type`,
    CASE WHEN c.`is_nullable` = 'YES' THEN 'true' ELSE 'false' END AS `nullable`
FROM `system`.`information_schema`.`columns` AS c
JOIN `system`.`information_schema`.`tables` AS t
    ON t.`table_catalog` = c.`table_catalog` AND t.`table_schema` = c.`table_schema` AND t.`table_name` = c.`table_name`
WHERE t.`table_type` IN ('MANAGED', 'EXTERNAL', 'MANAGED_SHALLOW_CLONE', 'EXTERNAL_SHALLOW_CLONE', 'STREAMING_TABLE', 'VIEW', 'MATERIALIZED_VIEW') AND ((c.`table_catalog` = 'my_catalog' AND c.`table_schema` = 'my_schema'))
ORDER BY `catalog`, `schema`, `table`, c.`ordinal_position`;

-- step ddl: save as bundle/ddl.jsonl
-- needs_discovery: run list_tables and list_columns first, then render again with discovered=<their folder>

-- step query_history: save as bundle/query_history.jsonl
SELECT
    CAST(`statement_id` AS STRING) AS `query_id`,
    CAST(`statement_text` AS STRING) AS `sql`,
    CAST(NULL AS STRING) AS `session_catalog`,
    CAST(NULL AS STRING) AS `session_schema`,
    CASE `execution_status`
        WHEN 'FINISHED' THEN 'succeeded'
        WHEN 'FAILED' THEN 'failed'
        WHEN 'CANCELED' THEN 'cancelled'
        ELSE 'unknown'
    END AS `status`,
    date_format(to_utc_timestamp(`start_time`, current_timezone()), 'yyyy-MM-dd\'T\'HH:mm:ss.SSS\'Z\'') AS `started_at`,
    CAST(`total_duration_ms` AS STRING) AS `duration_ms`,
    CAST(`produced_rows` AS STRING) AS `result_rows`,
    CAST(`read_rows` AS STRING) AS `rows_scanned`,
    CAST(`read_bytes` AS STRING) AS `bytes_scanned`
FROM `system`.`query`.`history`
WHERE `statement_type` = 'SELECT' AND `statement_text` IS NOT NULL AND `start_time` >= current_timestamp() - INTERVAL 30 DAYS
ORDER BY `start_time`, `statement_id`;

-- step table_stats: save as bundle/table_stats.csv
-- skipped: statistics are off (stats=True enables them)

-- step column_stats: save as bundle/column_stats.csv
-- skipped: statistics are off (stats=True enables them)
```
<!-- /generated:script -->

The history query takes the last 30 days. For another period, replace its `start_time` condition
with, for example:

```sql
`start_time` >= CAST('2026-11-01T00:00:00Z' AS TIMESTAMP) AND `start_time` < CAST('2026-12-01T00:00:00Z' AS TIMESTAMP)
```

Times ending in `Z` are UTC. The start is included, the end is not. Only `SELECT` statements are
extracted. `system.query.history` has no column for the session's current catalog or schema, so
those fields are empty.

## Statistics (optional)

Statistics queries name your exact tables and columns, so we generate them for you: send us
`bundle/tables.csv` and `bundle/columns.csv` from the step above, and say whether values (min/max,
top values, quantiles) may be included. You get back queries that produce `table_stats.csv` and
`column_stats.csv`.

- Row counts use `count(*)` on each table, never sampled.
- Column statistics are computed in one pass per table: null counts, approximate distinct counts
  (`approx_count_distinct`), and for text and binary columns the average and maximum length in
  bytes.
- With values allowed: min and max, the 20 most frequent values, and quantiles. Quantiles are
  approximate (`approx_percentile`), for numbers, dates and timestamps. `TIMESTAMP` values are
  shown in UTC.
- Columns of type `ARRAY`, `MAP`, `STRUCT` and `VARIANT` get only null counts.
- Only tables are read, not views.
- You can ask for column statistics on a sample (`TABLESAMPLE (p PERCENT) REPEATABLE (42)`: the
  same sample on every run) and leave out columns by name.
- File sizes and file counts (`DESCRIBE DETAIL`) are not collected.

## Hive metastore

Tables in `hive_metastore` are not in `system.information_schema`. For them, send us the output
of `SHOW TABLES IN hive_metastore.my_schema` and the result of `SHOW CREATE TABLE` for each table.
Queries on them are in `system.query.history` like any other.

## Other ways to extract

- **Generated script**: send us the fully qualified table names (or schemas) and we send back the
  queries with your tables filled in, with statistics if you want them.
- **Connection**: run the extraction yourself with the `workload-extractor` Python package
  (`pip install "workload-extractor[databricks]"`), so nothing leaves your side until you send the
  bundle. Make the connection with `databricks-sql-connector` in any way it supports (OAuth,
  personal access token, ...):

  ```python
  from databricks import sql
  from workload_extractor import extract

  connection = sql.connect(
      server_hostname="dbc-1234abcd-5678.cloud.databricks.com",
      http_path="/sql/1.0/warehouses/abcdef1234567890",
      auth_type="databricks-oauth",
  )
  extract.run("databricks", connection=connection, schemas=["my_catalog.my_schema"], out_dir="bundle/")
  ```

  Or with a personal access token in the `DATABRICKS_TOKEN` environment variable:

  ```python
  extract.run(
      "databricks",
      url="databricks://dbc-1234abcd-5678.cloud.databricks.com/sql/1.0/warehouses/abcdef1234567890",
      schemas=["my_catalog.my_schema"],
      out_dir="bundle/",
  )
  ```

  The URL must not contain a token or password. The bundle records only the host name.

## What to send us

The whole `bundle/` folder.
