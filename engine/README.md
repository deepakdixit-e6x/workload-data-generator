# engine

Rust generator. Reads `plan.json` (contract: `packages/workload-models`, semantics:
`docs/design/generator-semantics.md`) and writes chunk files to local disk, in canonical CSV,
Parquet, Arrow IPC or Avro (`docs/design/output-formats.md`), every
chunk independently and in parallel (rayon). Python calls it through `packages/workload-engine`
(`workload_engine.generate`); there is no command line.

| Crate | What |
|---|---|
| `wdg-core` | plan loading (`plan.rs`), draws (`prng.rs`), key constructions (`keys.rs`), cell values (`gen.rs`), canonical text (`render.rs`), plan types (`types.rs`), Arrow columns (`columnar.rs`, nested ones `nested_out.rs`), chunk files (`write.rs`; Arrow IPC and Avro in `typed_out.rs`) |
| `wdg-py` | PyO3 module `workload_engine._engine` (built by maturin through `uv sync`) |

Output: `<out>/<table>/part-<chunk:05>.csv` (or `.parquet`), byte-identical to the Python
reference generator (CSV) for any thread count; Parquet files hold the same values and are
byte-identical for any thread count. Tests: `cargo test --release` (unit tests and the frozen vectors in
`packages/workload-planner/tests/vectors`); `scripts/check.sh` also runs `cargo fmt` and `clippy`.

Packaging: one `abi3` wheel per platform (macOS arm64 and x86_64, manylinux x86_64 and aarch64),
built with maturin; see `packages/workload-engine/README.md`, "Wheels".

Nested columns (lists, maps, structs) are canonical JSON text in CSV (generator-semantics.md 4.7
and 6.1) and native nested columns in Parquet (`nested_out.rs`). Object stores (`sink.rs`,
`docs/design/sinks.md`): s3://, gs://, az://. Parquet files are written once, in
one type mapping for plain Parquet, Iceberg and Delta (`columnar::lake_type`), with Iceberg field
ids; each file's Iceberg metrics and Delta add-action statistics come back from the footer, for
`add_table_metadata` (metadata in `workload_engine.tables`).

Dependencies: `arrow-array`, `arrow-buffer`, `arrow-schema` and `parquet` (arrow-rs) for Parquet,
with only the `zstd` and `snap` codecs; `arrow-ipc` (zstd, lz4) and `arrow-avro` (deflate, snappy,
zstd) for Arrow IPC and Avro; `object_store` (aws, gcp, azure; rustls) with `tokio`, `futures` and
`url` for object-store output.
