# engine

Rust generator: reads `plan.json` (contract in `packages/workload-models`), generates every chunk
independently and in parallel, and writes Parquet, CSV, Avro, Arrow, Iceberg or Delta to local
disk or object storage. Not started.
