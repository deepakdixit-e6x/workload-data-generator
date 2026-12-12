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
and runs the real queries; every query marked `guaranteed` must return a row.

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
- Not used yet: run counts, result row counts, session catalog and schema (tables are still keyed
  by bare name, so the same table name in two schemas is an error).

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

Weighing by run counts, result row counts, schema-qualified table names, per-template instances,
views, separate profile, Pydantic models for the plan, L1/L2 solver, phase-2 statistics.
