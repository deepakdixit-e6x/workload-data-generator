# Architecture

Status: agreed direction (December 2026). Details of each layer are in `spec-v2.md`; where the two
differ, this file is newer.

## Modules

| Module | Runs where | Does |
|---|---|---|
| `workload-extractor` | Customer environment | Extracts DDL, query history and statistics from a supported engine into a bundle |
| `workload-planner` | Our side | Bundle or manual exports → workload profile → generation plan; verifies results |
| `engine` (Rust, later) | Our side | `plan.json` → data files in the requested format and sink |
| `workload-models` | Shared | Pydantic contracts and JSON Schemas between the modules |

Supported engines: DuckDB, Snowflake, Databricks, Starburst Galaxy, Trino, Spark, ClickHouse.

## Layers

```
 inputs: DDL dumps · query history dumps · plain SQL · statistics (phase 2)
   │
 1 ADAPTERS          source-specific: read dump formats, map fields, session catalog/schema,
   │                 filter (failed, SHOW/DESCRIBE, system queries), flag truncation/redaction
   │                 → DdlRecord / QueryRecord / StatsRecord
 2 NORMALIZE         sqlglot: parse in source dialect, normalize identifiers per dialect,
   │                 qualify with session schema, template id, literals per instance
 3 SCHEMA GRAPH      tables, columns, views, declared constraints
 4 WORKLOAD ANALYSIS views/CTEs expanded per reference; joins, predicates, literals;
   │                 relationships (DDL → joins → name rules); usage weighted by runs;
   │                 table roles; history targets per template/instance
   ▼
 workload_profile    CONTRACT 1 — consumable on its own; phase-2 stats merged here (stats win)
   │  + size or SF, seed, optional row counts / overrides
 5 PLAN              scaling classes, domains + literal registry, keys, sizing,
   │                 L1/L2 solver, witness rows (L0), chunking, report
   ▼
 plan.json           CONTRACT 2 — no SQL, exact numbers, fingerprinted
   │  + format, sink, threads
 6 EXECUTE (Rust) → sinks → 7 VERIFY (DuckDB)
```

The adapter layer parses the dump files (JSON/CSV/Parquet exports, system tables, logs). sqlglot
parses the SQL text inside them. They meet at the record's `dialect` field.

## Data model

Two layers.

**Layer 1: schema and usage graph (aggregate).** Nodes are tables and their columns. Edges are
relationships (child columns → parent columns; source DDL/join/name rule; evidence; direction;
fan-out) and non-key joins (shared value domains). Weights are sums over layer 2, by run count.

**Layer 2: queries.** A template is a small graph of its own: nodes are table instances (a table
can appear several times), edges are join conditions pointing at layer-1 edges, filters sit on
instances with `?` slots. Instances are literal vectors with run counts and metrics (result rows,
rows scanned, time).

Layer 2 is the source of truth: a query's result count, its co-occurring predicates and its
self-joins cannot be recovered from the aggregate graph.

Templates replace only values compared against columns. Structural literals stay in the template:
`LIMIT`/`OFFSET`, interval units and lengths, function arguments such as `DATE_TRUNC('month', …)`,
and the length of `IN` lists. Relative dates (`CURRENT_DATE - 7`) are resolved with the execution
time from history.

## Contracts and storage

Files, not a database; one directory per case:

```
case/
  inputs/      as received, hashes recorded
  profile/     profile.json (graph + templates) · instances.jsonl (template × literals × metrics)
  plans/<name>/plan.json · report.md
  data/        engine output, or the URI where it was written
```

- Every machine-read output is JSON defined by a Pydantic model in `workload-models`; humans get
  Markdown rendered from the same models.
- `extra="forbid"`; exact numbers as `"p/q"` strings; integers outside ±2^53 as strings;
  canonical serialization (sorted keys) for fingerprints; format version per contract (major =
  breaking); JSON Schemas generated and checked in.
- JSON Lines for the one list that grows with history size (instances). DuckDB can query the
  files directly for ad-hoc analysis.

## Inputs and what they buy

| Inputs | Result |
|---|---|
| DDL only | Valid data at the target size; queries may return empty results |
| + plain SQL | L0: every supported query returns rows (witness rows) |
| + query history | L1/L2: result and scan row counts approximate the original; weights by real run counts |
| + statistics | Column marginals match the original |

## Origin

The approach follows Hydra (IISc): query metadata instead of data as input, constraints solved
once into a summary, and data regenerated from it at any scale. See `spec-v2.md`, "Origin and
motivation".
