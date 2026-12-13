//! Parquet output: files read back to the values the plan gives, the same bytes for any thread
//! count, every setting that could vary fixed.

use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};

use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde_json::Value as J;
use wdg_core::columnar::{batch_as, lake_type, schema_as, with_field_ids, ColumnBuilder};
use wdg_core::render::Value;
use wdg_core::types::DType;
use wdg_core::{generate_chunks, Compression, Format, ParquetOptions, Plan};

fn vector_plan(name: &str) -> Plan {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../packages/workload-planner/tests/vectors")
        .join(name);
    let v: J = serde_json::from_str(&std::fs::read_to_string(p).unwrap()).unwrap();
    Plan::from_json(&v["plan"].to_string()).unwrap()
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> TempDir {
        let p = std::env::temp_dir().join(format!("wdg-parquet-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        TempDir(p)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn all_chunks(plan: &Plan) -> Vec<(String, u64)> {
    plan.tables
        .iter()
        .flat_map(|t| (0..t.chunk_count).map(move |k| (t.name.clone(), k)))
        .collect()
}

fn write(plan: &Plan, out: &Path, threads: usize, o: ParquetOptions) -> Vec<(String, String)> {
    let files = generate_chunks(
        plan,
        out,
        Some(threads),
        &all_chunks(plan),
        &HashMap::new(),
        None,
        Format::Parquet(o),
        None,
    )
    .unwrap();
    files.into_iter().map(|f| (f.path, f.sha256)).collect()
}

#[test]
fn files_read_back_to_the_plan_values() {
    read_back("small_plan.json");
}

#[test]
fn nested_columns_read_back_to_the_plan_values() {
    read_back("nested_plan.json");
}

fn read_back(name: &str) {
    let plan = vector_plan(name);
    let d = TempDir::new(name.trim_end_matches(".json"));
    let o = ParquetOptions {
        row_group_rows: 7,
        ..Default::default()
    };
    write(&plan, &d.0, 4, o);
    for (t, tab) in plan.tables.iter().enumerate() {
        let cols: Vec<usize> = (0..tab.columns.len()).collect();
        let cs: Vec<_> = tab.columns.iter().collect();
        // the files hold the lake type mapping (one for plain Parquet, Iceberg and Delta)
        let types: Vec<DType> = cs.iter().map(|c| lake_type(&c.dtype)).collect();
        let sch = schema_as(&cs, &types);
        let ids = with_field_ids(&tab.columns, &cols, &sch);
        for k in 0..tab.chunk_count {
            let (start, end) = tab.chunk_range(k);
            let rows: Vec<u64> = (start..end).collect();
            let want = batch_as(&plan, t, &rows, &cols, &types, &sch).unwrap();
            let path = d.0.join(wdg_core::write::chunk_file_as(
                &tab.name,
                k,
                Format::Parquet(o),
            ));
            let file = File::open(&path).unwrap();
            // the file's schema carries the Iceberg field ids; values are read without them
            let found =
                ParquetRecordBatchReaderBuilder::try_new(file.try_clone().unwrap()).unwrap();
            assert_eq!(
                found.schema().fields(),
                ids.fields(),
                "{} field ids",
                tab.name
            );
            let options = ArrowReaderOptions::new().with_schema(sch.clone());
            let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(file, options)
                .unwrap()
                .build()
                .unwrap();
            let mut at = 0;
            for got in reader {
                let got = got.unwrap();
                let want = want.slice(at, got.num_rows());
                at += got.num_rows();
                for c in 0..cols.len() {
                    assert_eq!(
                        got.column(c).to_data(),
                        want.column(c).to_data(),
                        "{}.{}",
                        tab.name,
                        tab.columns[c].name
                    );
                }
                assert_eq!(got.schema().fields(), want.schema().fields());
            }
            assert_eq!(at, want.num_rows(), "{} chunk {k}", tab.name);
            let r = SerializedFileReader::new(File::open(&path).unwrap()).unwrap();
            let groups: Vec<i64> = r
                .metadata()
                .row_groups()
                .iter()
                .map(|g| g.num_rows())
                .collect();
            assert_eq!(groups.len(), rows.len().div_ceil(7), "row groups of 7 rows");
            assert!(groups.iter().all(|&n| n <= 7));
        }
    }
}

#[test]
fn bytes_do_not_depend_on_threads_or_runs() {
    let plan = vector_plan("tpch_2mb.json");
    let (a, b) = (TempDir::new("t1"), TempDir::new("t8"));
    let o = ParquetOptions::default();
    let one = write(&plan, &a.0, 1, o);
    let many = write(&plan, &b.0, 8, o);
    assert_eq!(one, many);
    for (path, _) in &one {
        assert_eq!(
            std::fs::read(a.0.join(path)).unwrap(),
            std::fs::read(b.0.join(path)).unwrap()
        );
    }
    let again = write(&plan, &a.0, 3, o);
    assert_eq!(one, again);
}

#[test]
fn compression_and_metadata() {
    let plan = vector_plan("small_plan.json");
    let mut seen = Vec::new();
    for c in [
        Compression::Zstd(3),
        Compression::Zstd(19),
        Compression::Snappy,
        Compression::None,
    ] {
        let d = TempDir::new(&format!("{c:?}").replace(['(', ')'], ""));
        let o = ParquetOptions {
            compression: c,
            ..Default::default()
        };
        let files = write(&plan, &d.0, 2, o);
        let item = files.iter().find(|f| f.0.starts_with("item/")).unwrap();
        seen.push(item.1.clone());
        let r = SerializedFileReader::new(File::open(d.0.join(&item.0)).unwrap()).unwrap();
        let meta = r.metadata().file_metadata();
        assert_eq!(
            meta.created_by(),
            Some(wdg_core::write::created_by().as_str())
        );
        let keys: Vec<&str> = meta
            .key_value_metadata()
            .map(|kv| kv.iter().map(|k| k.key.as_str()).collect())
            .unwrap_or_default();
        assert_eq!(keys, vec!["ARROW:schema"]);
        let col = r.metadata().row_group(0).column(0);
        let want = match c {
            Compression::Zstd(_) => "ZSTD",
            Compression::Snappy => "SNAPPY",
            Compression::None => "UNCOMPRESSED",
            _ => unreachable!("not a Parquet compression"),
        };
        assert!(format!("{:?}", col.compression()).starts_with(want));
    }
    seen.sort();
    seen.dedup();
    assert_eq!(seen.len(), 4, "every compression gives other bytes");
}

#[test]
fn values_that_do_not_fit_are_errors() {
    let mut b = ColumnBuilder::new(&DType::parse("int8").unwrap(), true, 4);
    assert!(b.push(&Value::Int(127)).is_ok());
    assert!(b.push(&Value::Int(128)).is_err());
    let mut b = ColumnBuilder::new(&DType::parse("uint16").unwrap(), true, 4);
    assert!(b.push(&Value::Int(-1)).is_err());
    let mut b = ColumnBuilder::new(&DType::parse("decimal(5,2)").unwrap(), true, 4);
    assert!(b.push(&Value::Dec(99999, 2)).is_ok());
    assert!(b.push(&Value::Int(1000)).is_err()); // 1000.00 needs precision 6
    let mut b = ColumnBuilder::new(&DType::parse("int32").unwrap(), false, 4);
    assert!(b.push(&Value::Null).is_err());
    let mut b = ColumnBuilder::new(&DType::parse("date").unwrap(), true, 4);
    assert!(b.push(&Value::Str("x".into())).is_err());
}
