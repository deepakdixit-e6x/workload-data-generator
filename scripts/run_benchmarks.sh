#!/bin/sh
# Plan and verify the public benchmarks (TPC-H 10GB, TPC-DS SF100, ClickBench 10GB).
# Run from anywhere; outputs go to out/benchmarks/.
set -e
ROOT=$(cd "$(dirname "$0")/.." && pwd)
B=$ROOT/benchmarks
O=$ROOT/out/benchmarks
mkdir -p "$O"
cd "$ROOT"
run() { uv run workload-planner "$@"; }

run plan --dialect duckdb --ddl $B/tpch/dss.ddl --ddl $B/tpch/constraints_ansi.sql \
  --workload $B/tpch/queries --seed 42 --size 10GB --row-counts $B/tpch/row_counts_sf1.json \
  --out $O/tpch_10gb.json --report $O/tpch_10gb.md
run verify --plan $O/tpch_10gb.json --dialect duckdb --workload $B/tpch/queries --out $O/tpch_10gb.verify.json

run plan --dialect duckdb --ddl $B/tpcds/tpcds.sql --ddl $B/tpcds/tpcds_ri.sql \
  --workload $B/tpcds/queries --seed 42 --scale-factor 100 --row-counts $B/tpcds/row_counts_sf1.json \
  --out $O/tpcds_sf100.json --report $O/tpcds_sf100.md
run verify --plan $O/tpcds_sf100.json --dialect duckdb --workload $B/tpcds/queries --out $O/tpcds_sf100.verify.json

run plan --dialect postgres --ddl $B/clickbench/create.sql --workload $B/clickbench/queries.sql \
  --seed 42 --size 10GB --out $O/clickbench_10gb.json --report $O/clickbench_10gb.md
run verify --plan $O/clickbench_10gb.json --dialect postgres --workload $B/clickbench/queries.sql --out $O/clickbench_10gb.verify.json
