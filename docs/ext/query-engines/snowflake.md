# Snowflake

**Draft: not yet checked against a live Snowflake.** The queries are generated from the same
templates the extractor runs, but no step has been run on a real account yet.

## What we collect

| Item | Needed for | Source in Snowflake |
|---|---|---|
| Tables, views and their columns | Always | `<database>.INFORMATION_SCHEMA.TABLES` and `.COLUMNS`, one database at a time |
| CREATE statements | Always | `GET_DDL('TABLE', ...)` and `GET_DDL('VIEW', ...)` for each table and view |
| Query history | Result/scan row fidelity | `SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY`: read queries (`SELECT`) only |
| Statistics (optional, off by default) | Closer column distributions | Row counts and sizes from `INFORMATION_SCHEMA.TABLES`; column statistics computed with aggregate queries: null counts, approximate distinct counts, lengths; min/max, top values and quantiles only if you agree to share values |

No table rows are read or exported. The statistics queries, if you enable them, return only
aggregates.

## Prerequisites

- A role that can see the tables, read query history and use a warehouse. A role made only for
  this:

  ```sql
  CREATE ROLE WDG_EXTRACT;
  GRANT USAGE ON WAREHOUSE MY_WH TO ROLE WDG_EXTRACT;
  GRANT USAGE ON DATABASE MY_DB TO ROLE WDG_EXTRACT;
  GRANT USAGE ON SCHEMA MY_DB.MY_SCHEMA TO ROLE WDG_EXTRACT;
  GRANT REFERENCES ON ALL TABLES IN SCHEMA MY_DB.MY_SCHEMA TO ROLE WDG_EXTRACT;
  GRANT REFERENCES ON ALL VIEWS IN SCHEMA MY_DB.MY_SCHEMA TO ROLE WDG_EXTRACT;
  -- query history (SNOWFLAKE.ACCOUNT_USAGE):
  GRANT DATABASE ROLE SNOWFLAKE.GOVERNANCE_VIEWER TO ROLE WDG_EXTRACT;
  -- statistics only (they read the tables):
  GRANT SELECT ON ALL TABLES IN SCHEMA MY_DB.MY_SCHEMA TO ROLE WDG_EXTRACT;
  GRANT ROLE WDG_EXTRACT TO USER MY_USER;
  ```

- Instead of the `GOVERNANCE_VIEWER` database role, `GRANT IMPORTED PRIVILEGES ON DATABASE
  SNOWFLAKE TO ROLE WDG_EXTRACT` also gives access to query history.
- `INFORMATION_SCHEMA` shows only the tables and views your role has a privilege on. Tables you
  cannot see are not extracted.
- For a secure view, only its owner role sees the view definition.

## Names and upper case

Snowflake stores names you write without quotes in upper case. We follow the same rule when you
give us names: `my_db.my_schema.orders` means `MY_DB.MY_SCHEMA.ORDERS`. Put a name in double quotes
to keep its case: `MY_DB.MY_SCHEMA."Orders"`. Include and exclude patterns (`ORDERS_*`, `TMP_?`)
match names ignoring case, so `tmp_*` also matches `TMP_ORDERS`. Patterns support `*` and `?`.

## Extract by hand

The extraction takes two rounds, because the CREATE statements and the statistics queries name
your exact tables.

1. Run the queries below in a Snowsight worksheet, with the role above. Replace `MY_DB` and
   `MY_SCHEMA` with your database and schema (keep the quotes). Save each result under the file
   name given above it:
   - `.csv` files: download the result as CSV (with the header row).
   - `.json` and `.jsonl` files: one JSON object per line. Snowsight downloads CSV only, so use the
     Python package below, or the Snowflake CLI (draft, not yet checked):
     `snow sql --format JSON -f query.sql | jq -c '.[]' > bundle/query_history.jsonl`.
2. Send us `bundle/tables.csv` and `bundle/columns.csv`. You get back a second set of queries with
   your tables filled in: the CREATE statements and, if you want them, the statistics. The CREATE
   statements come from one query with a line per table. If it fails because your role cannot read
   one table, delete that table's line and run it again.

To extract several schemas of one database, repeat the `(TABLE_SCHEMA = 'MY_SCHEMA')` condition
with `OR`. For a second database, copy the part from `SELECT` to the end of the `WHERE` line,
join the two with `UNION`, and change the database name in `FROM "MY_DB".INFORMATION_SCHEMA...`.

<!-- generated:script -->
```sql
-- workload-extractor: snowflake extraction queries
-- Run each query in a Snowsight worksheet (or SnowSQL / Snowflake CLI) with a role that has the
-- privileges listed on the Snowflake page of the extraction guide. Every query only reads metadata,
-- query history or aggregates; none returns table rows.
-- Run each query and save its full result under the file name given above it,
-- as CSV with a header row (.csv) or one JSON object per line (.json, .jsonl).
-- request: {"exclude": [], "history_window": null, "include": [], "schemas": ["MY_DB.MY_SCHEMA"], "stats": false, "stats_columns_exclude": [], "stats_columns_include": [], "stats_sample_percent": null, "stats_values": false, "tables": []}

-- step context: save as bundle/context.json
SELECT
    TO_VARCHAR(CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP()), 'YYYY-MM-DD HH24:MI:SS.FF3 TZH:TZM') AS "server_time",
    CURRENT_VERSION() AS "engine_version",
    CURRENT_USER() AS "current_user",
    CURRENT_ROLE() AS "current_role",
    CURRENT_DATABASE() AS "current_catalog",
    CURRENT_SCHEMA() AS "current_schema";

-- step list_tables: save as bundle/tables.csv
SELECT * FROM (
SELECT
        TABLE_CATALOG AS "catalog",
        TABLE_SCHEMA AS "schema",
        TABLE_NAME AS "name",
        CASE TABLE_TYPE WHEN 'VIEW' THEN 'view' WHEN 'MATERIALIZED VIEW' THEN 'materialized_view' ELSE 'table' END AS "kind"
    FROM "MY_DB".INFORMATION_SCHEMA.TABLES
    WHERE TABLE_TYPE IN ('BASE TABLE', 'EXTERNAL TABLE', 'VIEW', 'MATERIALIZED VIEW') AND TABLE_SCHEMA <> 'INFORMATION_SCHEMA' AND ((TABLE_SCHEMA = 'MY_SCHEMA'))
)
ORDER BY "catalog", "schema", "name";

-- step list_columns: save as bundle/columns.csv
SELECT "catalog", "schema", "table", "column", "ordinal", "data_type", "nullable" FROM (
SELECT
        TABLE_CATALOG AS "catalog",
        TABLE_SCHEMA AS "schema",
        TABLE_NAME AS "table",
        COLUMN_NAME AS "column",
        CAST(ORDINAL_POSITION AS VARCHAR) AS "ordinal",
        COALESCE(CASE
            WHEN DATA_TYPE = 'NUMBER' THEN 'NUMBER(' || NUMERIC_PRECISION || ',' || NUMERIC_SCALE || ')'
            WHEN DATA_TYPE = 'TEXT' THEN 'VARCHAR(' || CHARACTER_MAXIMUM_LENGTH || ')'
            WHEN DATA_TYPE = 'BINARY' THEN 'BINARY(' || CHARACTER_MAXIMUM_LENGTH || ')'
        END, DATA_TYPE) AS "data_type",
        CASE WHEN IS_NULLABLE = 'YES' THEN 'true' ELSE 'false' END AS "nullable",
        ORDINAL_POSITION AS "position"
    FROM "MY_DB".INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA <> 'INFORMATION_SCHEMA' AND ((TABLE_SCHEMA = 'MY_SCHEMA'))
)
ORDER BY "catalog", "schema", "table", "position";

-- step ddl: save as bundle/ddl.jsonl
-- needs_discovery: run list_tables and list_columns first, then render again with discovered=<their folder>

-- step query_history: save as bundle/query_history.jsonl
SELECT
    QUERY_ID AS "query_id",
    QUERY_TEXT AS "sql",
    DATABASE_NAME AS "session_catalog",
    SCHEMA_NAME AS "session_schema",
    CASE
        WHEN UPPER(EXECUTION_STATUS) = 'SUCCESS' THEN 'succeeded'
        WHEN ERROR_CODE = 604 THEN 'cancelled'
        WHEN UPPER(EXECUTION_STATUS) IN ('FAIL', 'INCIDENT') THEN 'failed'
        ELSE 'unknown'
    END AS "status",
    TO_VARCHAR(CONVERT_TIMEZONE('UTC', START_TIME), 'YYYY-MM-DD"T"HH24:MI:SS.FF3"Z"') AS "started_at",
    CAST(TOTAL_ELAPSED_TIME AS VARCHAR) AS "duration_ms",
    CAST(ROWS_PRODUCED AS VARCHAR) AS "result_rows",
    CAST(NULL AS VARCHAR) AS "rows_scanned",
    CAST(BYTES_SCANNED AS VARCHAR) AS "bytes_scanned"
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE QUERY_TYPE = 'SELECT'
    AND START_TIME >= DATEADD(day, -30, CURRENT_TIMESTAMP())
    AND START_TIME < CURRENT_TIMESTAMP()
    AND DATABASE_NAME IN ('MY_DB')
    AND COALESCE(QUERY_TAG, '') <> 'workload-extractor'
ORDER BY START_TIME, QUERY_ID;

-- step table_stats: save as bundle/table_stats.csv
-- skipped: statistics are off (stats=True enables them)

-- step column_stats: save as bundle/column_stats.csv
-- skipped: statistics are off (stats=True enables them)
```
<!-- /generated:script -->

## Query history

- Source: `SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY`. It keeps 365 days, and new queries appear after
  up to 45 minutes.
- Without a time window we extract the last 30 days. A window is at most 366 days.
- Only read queries (`QUERY_TYPE = 'SELECT'`) are extracted. Inserts, updates, DDL, `SHOW`, `USE`
  and similar statements are left out.
- A query is included when its session database (the database in use when it ran) is one of the
  databases you asked for. A query that ran in another database, or with no database selected,
  and named your tables in full is not included. If that matters to you, tell us: Snowflake
  Enterprise Edition records the tables each query read (`ACCESS_HISTORY`), and we can filter by
  table instead.
- Queries run by the extractor itself (query tag `workload-extractor`) are left out.
- If you cannot get access to `ACCOUNT_USAGE`, the `INFORMATION_SCHEMA.QUERY_HISTORY()` table
  function needs fewer privileges but keeps only 7 days. Ask us for that version of the query.

## Statistics (optional)

Statistics queries name your exact tables and columns, so we generate them for you: send us
`bundle/tables.csv` and `bundle/columns.csv` from the first round, and say whether values (min/max,
top values, quantiles) may be included.

- Table row counts and sizes come from `INFORMATION_SCHEMA.TABLES`. This reads no table data.
- Column statistics scan each table once (and, with values, once per column for its top values).
  They use your warehouse. To reduce the cost, ask for a sample: `SAMPLE BERNOULLI (10) SEED (42)`
  reads about 10% of rows, and gives the same sample on every run.
- Lengths are in bytes. Dates and timestamps are written in a fixed format; timestamps with a
  time zone are converted to UTC. Binary values are written in hex.
- Views get no statistics. `VARIANT`, `OBJECT`, `ARRAY` and geospatial columns get row and null
  counts only.
- You can leave out columns by name, for example every column matching `*_email` (ignoring case).

## Other ways to extract

- **Generated script**: send us the fully qualified table names (or schemas) and we send back the
  queries with your tables filled in, with statistics if you want them.
- **Python package (recommended)**: run the whole extraction yourself with the
  `workload-extractor` package (`pip install "workload-extractor[snowflake]"`), so nothing leaves
  your side until you send the bundle. Pass a connection you open yourself, so every Snowflake
  login method works (SSO, key pair, OAuth):

  ```python
  import snowflake.connector
  from workload_extractor import extract

  con = snowflake.connector.connect(
      account="my_account", user="MY_USER", authenticator="externalbrowser", warehouse="MY_WH", role="WDG_EXTRACT"
  )
  extract.run("snowflake", connection=con, schemas=["MY_DB.MY_SCHEMA"], out_dir="bundle/")
  ```

  The package gets each CREATE statement with its own query. A table your role cannot read is
  left out and counted in `manifest.json`; the other tables are still extracted.

  Or give a URL. It never contains a password: the password is read from the environment
  variable `SNOWFLAKE_PASSWORD` (or a key file from `SNOWFLAKE_PRIVATE_KEY_FILE`, or use
  `authenticator=externalbrowser`):

  ```python
  extract.run(
      "snowflake",
      url="snowflake://MY_USER@my_account/MY_DB?warehouse=MY_WH&role=WDG_EXTRACT",
      schemas=["MY_DB.MY_SCHEMA"],
      window=("2026-11-01", "2026-12-01"),
      out_dir="bundle/",
  )
  ```

## What to send us

The whole `bundle/` folder.
