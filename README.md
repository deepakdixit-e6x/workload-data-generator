# workload-data-generator

Synthetic data for a customer's schema when the customer's data cannot be shared. Input is DDL plus
the customer's workload (query history or plain SQL), and optionally column statistics. Output is
reproducible data at a requested size or scale factor, on which the workload returns results.

| Module | Status |
|---|---|
| [`packages/workload-extractor`](packages/workload-extractor) | Extracts DDL, query history and stats from DuckDB, Snowflake, Databricks, Starburst Galaxy, Trino, Spark, ClickHouse. Skeleton |
| [`packages/workload-planner`](packages/workload-planner) | DDL + workload → `plan.json`, plus witness verification in DuckDB. Prototype |
| [`packages/workload-models`](packages/workload-models) | Shared Pydantic contracts. Bundle records only so far |
| [`engine`](engine) | Rust generator reading `plan.json`. Not started |

## Layout

```
docs/ext/        customer-facing: what we need, per-engine extraction guides, privacy, bundle format
docs/design/     specs, architecture, decisions
packages/        Python packages (one uv workspace)
engine/          Rust engine
benchmarks/      public TPC-H, TPC-DS, ClickBench DDL and queries
scripts/         check.sh, run_benchmarks.sh, build_spec_html.py
out/             generated output (gitignored)
```

## Quick start

```sh
uv sync                        # all packages + dev tools
scripts/check.sh               # lint + format check + tests
scripts/run_benchmarks.sh      # plan + verify the three benchmarks into out/benchmarks/
```

Packages: `wdg-extractor` and `wdg-models` are on PyPI; `wdg-planner` is released as a wheel on
GitHub Releases. See [RELEASING.md](RELEASING.md).

Start with [docs/design/architecture.md](docs/design/architecture.md). Contribution rules: [AGENTS.md](AGENTS.md).

## License

Apache License 2.0. See [LICENSE](LICENSE).
