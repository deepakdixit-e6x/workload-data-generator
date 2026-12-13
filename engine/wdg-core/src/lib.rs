//! Data generator core: reads plan.json and writes chunk files (CSV, Parquet, Arrow IPC, Avro).
//! Semantics: docs/design/generator-semantics.md (the Python reference is
//! workload_planner.generate.ReferenceGenerator).

pub mod columnar;
pub mod gen;
pub mod keys;
pub mod layout;
pub mod nested_out;
pub mod plan;
pub mod prng;
pub mod render;
pub mod typed_out;
pub mod types;
pub mod write;

pub use layout::Layout;
pub use plan::Plan;
pub use write::{
    csv_rows, generate, generate_chunks, Compression, FileResult, Format, ParquetOptions,
    TypedOptions,
};
