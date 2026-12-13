# Workload data generator: what we need from you

We generate synthetic data for your schema so your queries can be run without your data.
What we need, in order of importance:

1. **Schema**: the CREATE TABLE and CREATE VIEW statements of the tables your queries use.
2. **Queries**: your query history (query text plus run counts and row counts), or plain SQL files.
3. **Statistics** (optional, later): row counts and basic column statistics.

No table data is ever collected.

- [Supported query engines](query-engines/index.md): how to extract each item, by hand or with `workload-extractor`
- [Privacy](privacy.md): what is collected and how literal values can be redacted
- [Bundle format](bundle-format.md): what the extractor produces
- [Using the generated tables](registering-tables.md): register generated Iceberg or Delta tables in your own catalog (draft)
- [Installing the test build](container-and-wheels.md): container image or wheels from the GitHub pre-release (draft)
