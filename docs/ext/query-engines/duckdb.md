# DuckDB

Status: draft. Commands below are starting points and still have to be checked against a live DuckDB.

## What we collect

| Item | Needed for | Source in DuckDB |
|---|---|---|
| Table and view list, CREATE statements | Always | `duckdb_tables()` / `duckdb_views()` (the `sql` column holds the CREATE statement) |
| Query history | Result/scan row fidelity (L1/L2) | No built-in query history. Use a query log your application keeps, or DuckDB profiling output (`PRAGMA enable_profiling = 'json'`), or plain SQL files. |
| Statistics | Phase 2 (optional) | `duckdb_columns()`, `SUMMARIZE <table>` |

## Prerequisites and permissions

To be written: the role or privileges needed to read metadata, history and statistics.

## Schema (manual)

To be written: list tables and views, then export each CREATE statement in DuckDB syntax.

## Query history (manual)

To be written: the query to export history for a time window, its columns, and the export format.

## Statistics (manual, phase 2)

To be written.

## Other ways to extract

- **Generated script**: send us the fully qualified table names and we send back the queries above
  with your tables filled in.
- **Connection**: give a read-only connection and we run the extraction, or run it yourself with
  `workload-extractor` (Python) so credentials stay on your side.

Not implemented yet.

## What to send us

The `bundle/` directory (see [bundle format](../bundle-format.md)), or the manual exports above.
