# AGENTS.md

Guide for anyone changing this repo, human or AI agent. Read it before the first change.

## What this is

workload-data-generator makes synthetic data for a customer's schema when the customer's data
cannot be shared. Inputs: DDL, query workload or query history, optional statistics. Output:
reproducible data at a requested size on which the workload returns results.

Start with `docs/design/architecture.md`. Details are in `docs/design/spec-v2.md`.

## Layout

| Path | What |
|---|---|
| `packages/workload-extractor/` | Gets DDL, history and stats from customer engines: SQL templates + `render()` / `run()` |
| `packages/workload-planner/` | Adapters → normalize → analyze → plan → verify. `src/workload_planner/<layer>/` |
| `packages/workload-models/` | Shared Pydantic contracts (bundle, profile, plan, manifest) |
| `engine/` | Rust generator: `wdg-core` (plan.json → canonical CSV chunks), `wdg-py` (PyO3 module) |
| `packages/workload-engine/` | Python API of the engine: `generate(plan, out_dir)` → manifest |
| `docs/ext/` | Customer-facing docs. Plain language; no internal terms |
| `docs/design/` | Specs, architecture, decisions (`decisions/NNNN-title.md`) |
| `benchmarks/` | Public TPC-H, TPC-DS, ClickBench DDL and queries (test inputs) |
| `scripts/` | `check.sh`, `run_benchmarks.py`, `build_spec_html.py` |
| `out/` | Generated output. Gitignored; never edit by hand |

## Commands

```sh
uv sync                       # install all packages + dev tools (one workspace, one lock file; builds the Rust engine)
scripts/check.sh              # lint + format check + tests (Python and Rust): run before every commit
uv run python scripts/run_benchmarks.py   # plan + verify the three benchmarks into out/benchmarks/
uv run python scripts/run_benchmarks.py --data-sf 1   # also generate + verify full CSV at SF1 (max SF10; deleted after)
uv run python scripts/run_benchmarks.py --data-sf 1 --data-format parquet   # the same as Parquet
```

## Rules that must not break

### Determinism

Same inputs + seed + scale factor + version must give byte-identical plans and data.

- No unseeded randomness. Derive every random choice from a hash of (seed, stable identifiers).
- Never let the iteration order of a `set` or `dict` built from unordered data reach output: sort
  first. Output must not depend on `PYTHONHASHSEED`.
- No wall-clock time, hostnames, absolute paths or thread counts in a plan. (Bundle manifests
  record extraction time on purpose; plans do not.)
- Serialize contracts canonically (sorted keys, fixed separators).
- After a change that could affect plans, run the benchmarks twice and compare the outputs.

### Exact numbers

- Sizing and distributions use `fractions.Fraction` and integers. No floats in planning
  arithmetic or in contracts.
- In JSON, exact numbers are `"p/q"` strings, and integers outside ±2^53 are strings.

### Contracts

- Everything written to disk for another step is a Pydantic model in `workload-models` with
  `extra="forbid"`. Do not hand-build dicts for new outputs.
- Each contract has a format version. Breaking change = major bump, and readers must reject
  unknown majors. Additive optional field = minor bump.
- Regenerate the JSON Schemas in `packages/workload-models/schemas/` when a model changes.

### sqlglot

- Pinned to an exact version: parse tree shapes are part of planner behavior.
- To upgrade: bump the pin, run `scripts/check.sh` and `scripts/run_benchmarks.py`, diff the
  plans against the previous version, and explain every difference in the change description.

### Privacy and security

- **Never commit customer material**: DDL, query text, history, statistics, bundles, plans or
  generated data from a customer. Keep customer cases outside the repo, or under `cases/`, which
  is gitignored.
- **Never put credentials** in code, tests, logs, error messages, manifests or docs. Manifests
  record the target (account/host) and user, never secrets. Read connection details from the
  environment or a secrets manager.
- Extractor SQL is **read-only**: metadata, history and aggregate statistics only. No statement
  may return table rows.
- Identifiers in extractor SQL are quoted per dialect (via sqlglot); values are bound parameters.
  Never format user input into SQL text.
- Statistics are off by default; value-bearing statistics (min/max, top values, quantiles) need
  their own explicit opt-in.
- Do not send customer material to external services (including AI tools) without the customer's
  agreement.

## Making a change

1. Read the relevant section of `docs/design/architecture.md` / `spec-v2.md` and the code it
   points to.
2. Keep each layer in its package: adapters know source formats, not SQL semantics; analysis
   knows SQL, not generation; planning does not parse SQL; the engine reads only `plan.json`.
3. Add or update tests (see below).
4. Run `scripts/check.sh`. If planning, analysis or keys changed, also run
   `scripts/run_benchmarks.py`: every `guaranteed` query must still return rows, with zero
   engine errors.
5. Update docs in the same change:
   - behavior or design change → `docs/design/` (and an ADR in `decisions/` for a real decision)
   - extraction change → the engine page in `docs/ext/query-engines/` and the extractor README
6. Describe in the change description what changed in benchmark results, if anything.

## Code conventions

- Every package is a Python API (functions and classes); no command-line tools. Library code
  returns values and raises exceptions; it does not print or choose where files go.
- Python 3.12, type hints on public functions. `ruff` for lint and format (config in the root
  `pyproject.toml`, line length 120).
- Dataclasses for internal state; Pydantic only for what is written to disk.
- Report problems through `Diagnostics` (planner) or step results (extractor); no bare `print`
  in library code and no `except Exception: pass`. Catch specific errors, and if a broad catch
  is unavoidable, record what was caught.
- `zip(..., strict=True)` when the sequences must have the same length.
- Keep the extractor's dependencies minimal: it runs inside customer environments. Engine drivers
  are optional extras, imported only inside the engine that needs them.
- New dependencies need a reason in the change description.

## Tests

- Unit tests for pure constructions (keys, widths, sizing, rendering) with brute-force checks
  where possible.
- End-to-end tests on the public benchmarks: classification, size target, determinism, and
  witness verification in DuckDB.
- Every bug fix adds a test that fails without the fix.
- Tests run offline: no network, no credentials. Tests against live engines are marked
  (`@pytest.mark.engine`) and skip unless their connection variable is set.

## Docs

- `docs/ext/` is read by customers: short sentences, no internal jargon, every command copyable.
  Mark anything not yet checked against a live engine as draft.
- Extraction queries in docs are generated from the extractor templates, not copied by hand.
- Keep READMEs current with what exists; label planned parts as planned.

## Commits

- One logical change per commit, message in imperative mood (`Add Snowflake history template`).
- Never commit `out/`, `.venv/`, `cases/`, `.env*` or credentials.
