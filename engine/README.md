# engine

Rust generator. Reads `plan.json` (contract: `packages/workload-models`, semantics:
`docs/design/generator-semantics.md`) and writes canonical CSV chunk files to local disk, every
chunk independently and in parallel (rayon). Python calls it through `packages/workload-engine`
(`workload_engine.generate`); there is no command line.

| Crate | What |
|---|---|
| `wdg-core` | plan loading (`plan.rs`), draws (`prng.rs`), key constructions (`keys.rs`), cell values (`gen.rs`), canonical text (`render.rs`), chunk files (`write.rs`) |
| `wdg-py` | PyO3 module `workload_engine._engine` (built by maturin through `uv sync`) |

Output: `<out>/<table>/part-<chunk:05>.csv`, byte-identical to the Python reference generator for
any thread count. Tests: `cargo test --release` (unit tests and the frozen vectors in
`packages/workload-planner/tests/vectors`); `scripts/check.sh` also runs `cargo fmt` and `clippy`.

Packaging: one `abi3` wheel per platform (macOS arm64 and x86_64, manylinux x86_64 and aarch64),
built with maturin; see `packages/workload-engine/README.md`, "Wheels".

Nested columns (lists, maps, structs) are written as canonical JSON text (generator-semantics.md
4.7 and 6.1). Planned: Parquet, Avro/Arrow, object stores and Iceberg/Delta.
