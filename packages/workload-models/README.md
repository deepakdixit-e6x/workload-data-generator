# workload-models

Shared contracts between the modules, as Pydantic v2 models. JSON Schemas generated from them live
in `schemas/` and are checked in.

| Model | Written by | Read by |
|---|---|---|
| `bundle` (DDL, query and stats records + manifest) | workload-extractor | workload-planner, via `ExtractedWorkloadBundle` |
| `profile` (schema graph, templates, instances) | `workload-planner analyze` | `workload-planner plan` |
| `plan` | `workload-planner plan` | engine (Rust) |
| `manifest` (generated files) | engine | verify |

## Reading a bundle

`ExtractedWorkloadBundle` opens a folder written by workload-extractor and returns the validated
records of each step file:

```python
from workload_models.bundle import ExtractedWorkloadBundle

b = ExtractedWorkloadBundle.open("bundle/")  # checks the format version and every file's SHA-256
b.engine, b.dialect  # "starburst-galaxy", "trino" (sqlglot dialect of the SQL text)
b.manifest  # BundleManifest
b.context()  # Context, or None
b.tables(), b.columns(), b.ddl(), b.queries(), b.table_stats(), b.column_stats()
b.step("query_history")  # StepResult: ok / skipped / unavailable / failed / missing
```

- A bundle of another major format, or a newer minor one, is refused (`BundleError`).
- A file whose SHA-256 differs from the manifest, or a listed file that is missing, is refused.
  `open(path, verify=False)` skips the hashing.
- Only files the manifest lists are read. A step that did not produce its file reads as no rows;
  `step(name)` says why.
- It only reads files: filtering queries (failed, system, `SHOW`) and parsing SQL belong to the
  planner.

`bundle_io` has the file helpers the extractor writes with (CSV and JSON Lines byte-identical to
DuckDB's `COPY`, NULL vs empty string kept apart).

Rules: `extra="forbid"`; exact numbers as `"p/q"` strings, never floats; integers outside ±2^53 as
strings; each contract carries a format version (major = breaking).
