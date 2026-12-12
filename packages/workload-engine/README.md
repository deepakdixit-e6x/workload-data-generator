# workload-engine

Generates the data of a `plan.json` (from workload-planner): canonical CSV chunk files on local
disk. The generator is Rust (`engine/`), exposed to Python through PyO3; there is no command line.

```python
from workload_planner import Workload, plan
from workload_engine import generate, csv_rows

p = plan(Workload.from_sql("duckdb", ddl=["tpch/dss.ddl"], queries=["tpch/queries"]), seed=42, size="1GB")
m = generate(p, "out/tpch_1gb", threads=None)  # all cores; the bytes do not depend on threads
m.tables[0].files[
    0
]  # ChunkFile(chunk=0, start_row=0, end_row=..., path="nation/part-00000.csv", bytes=..., sha256=...)
csv_rows(p, "lineitem", 1_000_000, 1_000_010)  # any row range, without the rows before it
```

- `generate(plan, out_dir, *, threads=None, tables=None)` writes `<table>/part-<chunk:05>.csv` for
  every chunk of the plan (or of `tables`) and `manifest.json` (`workload_models.manifest`): rows,
  bytes and SHA-256 per file. Table names outside `[A-Za-z0-9._-]` are %-encoded in folder names.
- `plan` is a `PlanResult`, a `workload_models.plan.Plan`, plan.json as a dict, or a plan.json path.
  Plans of another major format are refused.
- Values are defined by `docs/design/generator-semantics.md` and are byte-identical to the Python
  reference (`workload_planner.generate.ReferenceGenerator`); tests check both against frozen
  vectors.

CSV: `|` delimiter, no header, `\n` line ends, null as an empty field and the empty string as `""`.
When loading, keep `""` apart from null (DuckDB: `allow_quoted_nulls=false`).

Build: `uv sync` builds the extension with maturin (needs a Rust toolchain). Rust tests:
`cargo test --manifest-path engine/Cargo.toml`.
