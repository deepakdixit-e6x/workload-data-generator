# workload-models

Shared contracts between the modules, as Pydantic v2 models. JSON Schemas generated from them live
in `schemas/` and are checked in.

| Model | Written by | Read by |
|---|---|---|
| `bundle` (DDL, query and stats records + manifest) | workload-extractor, planner adapters | workload-planner |
| `profile` (schema graph, templates, instances) | `workload-planner analyze` | `workload-planner plan` |
| `plan` | `workload-planner plan` | engine (Rust) |
| `manifest` (generated files) | engine | verify |

Rules: `extra="forbid"`; exact numbers as `"p/q"` strings, never floats; integers outside ±2^53 as
strings; each contract carries a format version (major = breaking).
