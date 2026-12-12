# Databricks

Status: draft. Commands below are starting points and still have to be checked against a live Databricks.

## What we collect

| Item | Needed for | Source in Databricks |
|---|---|---|
| Table and view list, CREATE statements | Always | `SHOW TABLES IN <catalog>.<schema>`, `SHOW CREATE TABLE <table>` |
| Query history | Result/scan row fidelity (L1/L2) | `system.query.history` (statement text, rows produced, rows read, catalog/schema per statement) |
| Statistics | Phase 2 (optional) | `DESCRIBE TABLE EXTENDED ... AS JSON`, `ANALYZE TABLE ... COMPUTE STATISTICS FOR ALL COLUMNS` |

## Prerequisites and permissions

To be written: the role or privileges needed to read metadata, history and statistics.

## Schema (manual)

To be written: list tables and views, then export each CREATE statement in Databricks syntax.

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
