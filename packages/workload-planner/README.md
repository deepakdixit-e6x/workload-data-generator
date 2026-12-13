# workload-planner

DDL + workload (+ history and statistics, later) → workload profile → `plan.json`, the contract the
engine executes. A Python API; there is no command line. Prototype: the profile is still embedded
in the plan.

```python
from pathlib import Path

from workload_models.bundle import ExtractedWorkloadBundle
from workload_planner import Workload, plan, verify

# from a bundle written by workload-extractor: DDL + query history (+ any plain SQL you add)
w = Workload.from_bundle(ExtractedWorkloadBundle.open("bundle/"), extra_queries=["more_queries/"])
# or from plain SQL files and directories
w = Workload.from_sql("duckdb", ddl=["benchmarks/tpch/dss.ddl"], queries=["benchmarks/tpch/queries"])

p = plan(w, seed=42, size="10GB")  # or scale_factor=10; row_counts=, overrides=, name_rules=, chunk_size=
Path("out/plan.json").write_text(p.to_json())
Path("out/plan.md").write_text(p.report())
p.diagnostics  # what was left out or could not be analyzed, and why

r = verify(p, w)  # needs the verify extra (duckdb)
r.ok, r.summary, r.guaranteed_failures
```

`verify` materializes only the witness rows plus every row they reference, loads them into DuckDB
and runs the real queries; every query marked `guaranteed` must return a row. Their values are the
ones the generators make (`docs/design/generator-semantics.md`).

### Verification on the full data

`verify_data` runs the workload on data a generator wrote (`workload_engine.generate`):

```python
from workload_engine import generate
from workload_planner import verify_data

generate(p, "out/data")
r = verify_data(p, w, "out/data")  # needs the verify extra (duckdb)
r.ok, r.sizing, r.primary_keys, r.foreign_keys, r.summary
```

- Loads every chunk file listed in `manifest.json` into DuckDB, CSV or Parquet (`manifest.json`
  says which; empty strings stay apart from nulls), after checking each file's size and SHA-256 against the manifest (`check_files=False` skips the
  hashing). A folder generated from another plan raises `DataError`.
- Reports planned against written bytes (in total and per table; planned bytes are canonical CSV
  bytes for every format, so Parquet is smaller than planned; `r.data_format` names the format), rows loaded per table, primary
  key duplicates and nulls, foreign keys without a parent row, and the rows every query returns.
- `ok`: every guaranteed query returns rows, every row loaded, keys unique, foreign keys resolved.

### Reference generator

`workload_planner.generate.ReferenceGenerator` is the generation semantics in plain Python: any
cell, row range or chunk of a plan, without generating earlier rows. It is the reference the Rust
engine is tested against; it is slow, so use it for small tables and samples.

```python
from workload_planner.generate import ReferenceGenerator

g = ReferenceGenerator(p.plan)  # a PlanResult's plan, plan.json as a dict, or a workload_models Plan
g.value("orders", 17, "o_orderdate"), g.text("orders", 17, "o_orderdate")
list(g.rows("orders", 1000, 1010))
g.chunk_csv("orders", 0)  # canonical CSV bytes of chunk 0
```

Bad arguments raise `ValueError`; a workload no plan can be made for raises `PlanningError`
(its `diags` say why). Nothing is printed or written to disk.

### Workload from a bundle

- DDL comes from `ddl.jsonl`, queries from the SQL text in `query_history.jsonl`. Plain SQL given as
  `extra_queries` is added to the history queries, in the bundle's dialect.
- Failed and cancelled queries are left out. Repeats of the same text in the same session catalog
  and schema become one query with a run count (`Query.runs`), named `history/<smallest query id>`.
- During planning, history statements that are not queries (`SHOW`, `DESCRIBE`, `INSERT`, ...) and
  queries that read no table of the schema (system catalogs, `SELECT 1`) are left out. Text that
  does not parse (for example cut off by the engine) is reported and skipped. Each is counted in
  `diagnostics`.
- A bundle without history plans from the DDL alone; `diagnostics` says why there was none.

### What the history adds

- **Run counts weigh literals.** A literal counts once per query times the query's runs, so values
  of often-run queries get more of the data. `literal_registry` then shows `runs` instead of
  `queries`, and the generator rule says "by query runs".
- **Query shapes group into templates.** History queries with the same shape (template) in the
  same session catalog and schema, differing only in literals, form one template in
  `queries.templates` (variants, total runs, tables). Every variant's literals feed the data; only
  the `witness_variants` most-run variants (default 3) get witness rows and appear in
  `queries.items`. The rest are counted as `not_witnessed` in `queries.summary`, and `verify` does
  not run them. A history of 10,000 variants of one query plans in a few seconds.
- **Foreign keys can be skewed.** `plan(fk_skew="default")` (the default) gives foreign keys from
  fact to dimension tables a moderate skew: the hottest 1% of parents get 1/5 of the child rows,
  the next 9% get 3/10, the other 90% get 1/2. Others stay uniform. Column statistics on the
  foreign key column override it (distinct count: parents never referenced stay childless;
  frequent values, with value statistics allowed: the hottest parents at their observed share).
  `fk_skew="uniform"` turns it off (the data plans made before skew); a mapping
  `{relationship id: "uniform" | "default" | [(parents, share), ...]}` sets single relationships.
  `relationships[].fan_out` records the choice and where it came from; `verify_data` reports the
  observed spread.
- **Skew follows history.** When history shows a filtered parent group with more or fewer
  children than its share of parents (5% of customers placing 30% of orders), the result-size
  solver makes the filtered values lean to busy or quiet parents (mixture `by_tier`, plan format
  1.5), so both the parent-only and the joined result sizes hold. The tiers bound how far it can
  go; beyond that it reports a compromise. `queries.solver.columns_correlated` lists the columns.
- **Observed numbers are recorded as targets.** For each witnessed history query and each template,
  `observed` gives what the engine reported for its runs: `result_rows`, `rows_scanned`,
  `bytes_scanned`, `duration_ms`, each as `runs` reporting it, `min`, `max` and exact `mean`. They
  are the customer's numbers at the customer's size. Nothing enforces them yet: matching result
  sizes needs the L1/L2 solver.
- Plain SQL is never grouped and carries no `runs` or `observed` (plan format 0.3).

### Reference row counts

Each table's reference row count (its size at the SF1 reference, before scaling to the target)
comes from the first of these that has one, and `tables[].reference_rows_source` says which:

1. `given`: `row_counts` passed to `plan()`.
2. `table_stats`: the bundle's table statistics (`row_count`), when statistics were extracted. A
   statistic for a table not in the DDL, or one that fits several tables, is skipped and reported;
   0 rows plans 1.
3. `history_estimate`: the most rows any full scan of the table read in the history (a single-table
   `SELECT` with no `WHERE`, join, subquery, `LIMIT` or sample; the engine's `rows_scanned`).
4. `default`: the sizing defaults (dimension 10,000, fixed 100, calendar by date range, facts
   solved to about 1 GB together).

When some tables have real counts and others fall back to defaults, a warning names the default
ones: their ratios to the rest are guesses. The report's table section ends with a count per
source.

### Column statistics

When the bundle holds column statistics:

- null fraction = `null_count / rows_examined` (instead of 1/20) for nullable non-key columns;
  witness rows are still never nulled;
- string lengths from `avg_length` and `max_length`;
- `distinct_count` sets the number of distinct background values for columns that are not nearly
  unique (at most half the rows examined);
- only if the bundle was extracted with value-bearing statistics (`literal_policy` `values`):
  `min`/`max` set the value range, and `top_values` become frequent values at their observed
  share for columns the workload has no literals for.

Each column's `stats_sources` in `plan.json` says which of these came from statistics.
Statistics for columns not in the DDL are reported (`stats.column_skipped`) and not used.

### Views

Views (and materialized views) in the DDL, or in a bundle's `ddl.jsonl`, are not generated. A
query on a view is planned on the view's query, put in place of each reference; names inside a
view resolve in the view's own catalog and schema. A name that fits a table means the table.
`queries[].views` lists the views a query used. A view that does not parse, or refers to itself,
is reported and does not stop planning.

### Table names

- A table is keyed by its bare name (`orders`), or, when tables of that name exist in several
  schemas, by the shortest end of `catalog.schema.name` that tells them apart (`sales.orders`,
  `archive.orders`). Plans, `row_counts` and `overrides` use these keys.
- Where a table lives comes from the bundle (each DDL record's catalog and schema) or, for plain
  SQL, from the name written in `CREATE TABLE`. `plan.json` gives it as `tables[].location`
  (`catalog`, `schema`, `table`) when it is known (plan format 0.2).
- A table reference in a query resolves by the qualifiers written in it, then by the query's
  session catalog and schema (from the history), comparing names exactly and then without case.
  A reference that still fits several tables is reported (`workload.ambiguous_table`) and the
  query is not guaranteed. Foreign keys and `ALTER TABLE` resolve the same way, from the location
  of the table that declares them.
- Name rules (calendar tables, `<entity>_id` keys) read the bare name, and prefer a parent in the
  child's own schema.
- `verify` creates each located table in its catalog and schema in DuckDB and runs each query in
  its session's schema.

### Live engine test

`tests/test_trino_e2e.py` runs a small workload on a live open-source Trino (memory and tpch
catalogs), extracts a bundle with statistics and history, plans from the bundle and verifies. It
runs only with `TRINO_TEST_URL` set and the `trino` driver installed:

```sh
docker run -d --name wdg-trino -p 18081:8080 trinodb/trino:latest
TRINO_TEST_URL=http://localhost:18081 uv run --with trino pytest -m engine packages/workload-planner
```

## Layout (`src/workload_planner/`)

| Package | Layer | Modules |
|---|---|---|
| `workload.py`, `adapters/` | 1. inputs → `Workload` | `Workload.from_sql`, `Workload.from_bundle`; `plain_sql` |
| `normalize/` | 2. types, constant folding | `datatypes`, `constfold` |
| `analyze/` | 3–4. schema graph, workload analysis | `model`, `ddl`, `workload`, `relationships`, `classify`, `namerules` |
| `plan/` | 5. generation decisions | `domains`, `keys`, `canonical`, `sizing`, `witness`, `build`, `report` |
| `verify/` | 7. checks | `run` |
| `api.py` | public API | `plan`, `verify`, `PlanResult`, `VerifyResult`, `parse_size` |

## Not yet

Solving rows scanned (L2; reported only), jointly constrained ranges (region LPs), parents two joins
away from a query's root following history, fitting the foreign-key tiers themselves to history,
one analysis per template instead of per variant, a separate profile file, CTAS.
