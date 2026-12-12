# Benchmarks

Public inputs used to develop and test the planner. Only DDL and query text; no data.

| Folder | Content | Source |
|---|---|---|
| `tpch/dss.ddl`, `tpch/dss.ri` | TPC-H DDL and constraints (`dss.ri` is DB2 syntax, kept for reference) | github.com/electrum/tpch-dbgen |
| `tpch/constraints_ansi.sql` | ANSI rewrite of `dss.ri` (8 PKs, 8 FKs) | ours |
| `tpch/queries/` | 22 queries | duckdb, `extension/tpch/dbgen/queries` |
| `tpcds/tpcds.sql`, `tpcds/tpcds_ri.sql` | TPC-DS DDL and constraints | github.com/gregrahn/tpcds-kit |
| `tpcds/queries/` | 99 queries | duckdb, `extension/tpcds/dsdgen/queries` |
| `clickbench/create.sql`, `clickbench/queries.sql` | ClickBench `hits` table and 43 queries (PostgreSQL variant) | github.com/ClickHouse/ClickBench |
| `*/row_counts*.json` | Reference row counts (SF1 for TPC-H/TPC-DS, full dataset for ClickBench) | ours, from the benchmark specs |

TPC-H and TPC-DS are trademarks of the TPC; these files are used for testing only.
