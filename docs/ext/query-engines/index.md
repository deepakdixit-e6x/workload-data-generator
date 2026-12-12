# Supported query engines

| Engine | Schema (DDL) | Query history | Statistics (phase 2) | Extractor |
|---|---|---|---|---|
| [DuckDB](duckdb.md) | yes | not available in DuckDB (send .sql files) | yes | implemented |
| [Snowflake](snowflake.md) | yes | yes (`ACCOUNT_USAGE.QUERY_HISTORY`, read queries) | yes | implemented (draft: not yet checked against a live Snowflake) |
| [Databricks](databricks.md) | yes (Unity Catalog) | yes (`system.query.history`) | yes | implemented (draft, not checked on a live workspace) |
| [Starburst Galaxy](starburst-galaxy.md) | yes | yes, last 30 days (`galaxy_telemetry` catalog) | yes | implemented (draft: checked on open-source Trino) |
| [Trino](trino.md) | yes | recent queries only (`system.runtime.queries`, held in coordinator memory) | yes | implemented (checked on Trino 484 in Docker) |
| [Spark](spark.md) | yes (Hive metastore or built-in catalog) | yes (Spark History Server: Thrift Server and `spark-sql` queries) | yes | implemented (draft: checked on Spark 4.3.0 in Docker) |
| [ClickHouse](clickhouse.md) | yes | yes (`system.query_log`) | yes | implemented (draft: not yet checked against ClickHouse Cloud) |

Each engine page has the same sections: what we collect, prerequisites and permissions, schema,
query history, statistics, the automated extractor command, and what to send us.
