# workload-data-generator

Synthetic data for a customer's schema when the customer's data cannot be shared. Input is DDL plus
the customer's workload (query history or plain SQL), and optionally column statistics. Output is
reproducible data at a requested size or scale factor, on which the workload returns results.

| Module | Status |
|---|---|
| [`packages/workload-extractor`](packages/workload-extractor) | Extracts DDL, query history and stats. DuckDB, Snowflake, Databricks, Starburst Galaxy, Trino, Spark and ClickHouse implemented (Snowflake, Databricks and Galaxy not yet checked on a live account) |
| [`packages/workload-planner`](packages/workload-planner) | DDL + workload → `plan.json`, plus witness verification in DuckDB. Prototype |
| [`packages/workload-models`](packages/workload-models) | Shared Pydantic contracts: bundle, plan, generation manifest |
| [`engine`](engine), [`packages/workload-engine`](packages/workload-engine) | Rust generator reading `plan.json`, with a Python API: canonical CSV or Parquet on local disk, sharding, resume, partition layout |

## Layout

```
docs/ext/        customer-facing: what we need, per-engine extraction guides, privacy, bundle format
docs/design/     specs, architecture, decisions
packages/        Python packages (one uv workspace)
engine/          Rust engine
benchmarks/      public TPC-H, TPC-DS, ClickBench DDL and queries
scripts/         check.sh, run_benchmarks.py, build_spec_html.py
out/             generated output (gitignored)
```

## Quick start

```sh
uv sync                        # all packages + dev tools
scripts/check.sh               # lint + format check + tests
uv run python scripts/run_benchmarks.py   # plan + verify the three benchmarks into out/benchmarks/
uv run python scripts/run_benchmarks.py --data-sf 1   # also generate + verify full CSV at SF1 (max SF10; deleted after)
uv run python scripts/run_benchmarks.py --data-sf 1 --data-format parquet   # the same as Parquet
```

Start with [docs/design/architecture.md](docs/design/architecture.md). Contribution rules: [AGENTS.md](AGENTS.md).
