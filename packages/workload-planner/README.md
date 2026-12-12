# workload-planner

DDL + workload (+ history and statistics, later) → workload profile → `plan.json`, the contract the
engine executes. Prototype: plain SQL input only; the profile is still embedded in the plan.

```sh
uv run workload-planner plan --dialect duckdb \
  --ddl benchmarks/tpch/dss.ddl --ddl benchmarks/tpch/constraints_ansi.sql \
  --workload benchmarks/tpch/queries \
  --seed 42 --size 10GB \
  --row-counts benchmarks/tpch/row_counts_sf1.json \
  --out out/plan.json --report out/plan.md
# --scale-factor 10 instead of --size; --overrides FILE; --no-name-rules; --chunk-size

uv run workload-planner verify --plan out/plan.json --dialect duckdb --workload benchmarks/tpch/queries
```

`verify` materializes only the witness rows plus every row they reference, loads them into DuckDB
and runs the real queries; every query marked `guaranteed` must return a row.

## Layout (`src/workload_planner/`)

| Package | Layer | Modules |
|---|---|---|
| `adapters/` | 1. inputs → records | `plain_sql` (history adapters to come) |
| `normalize/` | 2. types, constant folding | `datatypes`, `constfold` |
| `analyze/` | 3–4. schema graph, workload analysis | `model`, `ddl`, `workload`, `relationships`, `classify`, `namerules` |
| `plan/` | 5. generation decisions | `domains`, `keys`, `canonical`, `sizing`, `witness`, `build`, `report` |
| `verify/` | 7. checks | `run` |

## Not yet

History adapters and per-template instances, views, `analyze` command and separate profile,
Pydantic models for the plan, L1/L2 solver, phase-2 statistics.
