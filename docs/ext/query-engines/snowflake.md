# Snowflake

Status: draft. Commands below are starting points and still have to be checked against a live Snowflake.

## What we collect

| Item | Needed for | Source in Snowflake |
|---|---|---|
| Table and view list, CREATE statements | Always | `SHOW TABLES` / `SHOW VIEWS`, `SELECT GET_DDL('TABLE', '<db>.<schema>.<table>')` |
| Query history | Result/scan row fidelity (L1/L2) | `SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY` (rows produced, rows scanned via operator stats, database/schema per query) |
| Statistics | Phase 2 (optional) | `INFORMATION_SCHEMA.TABLES` (row count, bytes); column statistics computed with queries |

## Prerequisites and permissions

To be written: the role or privileges needed to read metadata, history and statistics.

## Schema (manual)

To be written: list tables and views, then export each CREATE statement in Snowflake syntax.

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
