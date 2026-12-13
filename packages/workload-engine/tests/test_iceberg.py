"""Iceberg output: Parquet data files plus Iceberg v2 metadata, read back with pyiceberg (test-only;
DuckDB's iceberg extension is not available offline) and compared with the Python reference."""

from __future__ import annotations

import glob
import io
import json

import pytest
from test_arrow_avro import _plan, _text
from test_verify_data import LAYOUT, _tpch

from workload_engine import generate, merge_shards
from workload_engine.tables import TIMESTAMP_MS, avro_file
from workload_planner import verify_data
from workload_planner.generate import ReferenceGenerator

StaticTable = pytest.importorskip("pyiceberg.table").StaticTable
pq = pytest.importorskip("pyarrow.parquet")
pa = pytest.importorskip("pyarrow")
fastavro = pytest.importorskip("fastavro")

TPCH_LAYOUT = {k: v for k, v in LAYOUT.items() if k != "lineitem"}


def _folder(m, table: str) -> str:
    return next(t for t in m.tables if t.name == table).iceberg.folder


def _scan(root, m, table: str):
    return StaticTable.from_metadata(f"{root}/{_folder(m, table)}/metadata/v1.metadata.json").scan().to_arrow()


def _rows(arrow, columns: list[dict]) -> list[list[str | None]]:
    names = [c["name"] for c in columns]
    vals = [arrow.column(n).to_pylist() for n in names]
    return sorted(
        ([_text(v, c["type"], False) for v, c in zip(r, columns, strict=True)] for r in zip(*vals, strict=True)),
        key=str,
    )


def _want(plan: dict, t: dict) -> list[list[str | None]]:
    ref = ReferenceGenerator(plan)
    names = [c["name"] for c in t["columns"]]
    return sorted(([ref.text(t["name"], r, c) for c in names] for r in range(t["rows"])), key=str)


@pytest.mark.parametrize("name", ["small_plan.json", "nested_plan.json", "tpch_2mb.json"])
def test_values_equal_the_reference(tmp_path, name):
    plan = _plan(name)
    layout = TPCH_LAYOUT if name == "tpch_2mb.json" else None
    m = generate(plan, tmp_path, format="parquet", table_format="iceberg", layout=layout, row_group_rows=7)
    assert m.formats() == ["iceberg"] and all(f.rows is not None for t in m.tables for f in t.files)
    for t in plan["tables"]:
        want = _want(plan, t)
        out = next(o for o in m.tables if o.name == t["name"])
        part = set(out.partition_by or [])
        # the data files hold every value but the partition columns' (in folder names; Hive convention)
        files = sorted(glob.glob(f"{tmp_path}/{_folder(m, t['name'])}/**/*.parquet", recursive=True))
        raw = pa.concat_tables([pq.read_table(f, partitioning=None) for f in files])
        keep = [i for i, c in enumerate(t["columns"]) if c["name"] not in part]
        assert raw.column_names == [t["columns"][i]["name"] for i in keep]
        assert _rows(raw, [t["columns"][i] for i in keep]) == sorted(([r[i] for i in keep] for r in want), key=str)
        cols = t["columns"]
        if name == "nested_plan.json":  # pyiceberg reads null lists and maps inside nested values as empty
            cols = [c for c in cols if "<" not in c["type"]]
            want = sorted(([r[i] for i, c in enumerate(t["columns"]) if "<" not in c["type"]] for r in want), key=str)
        got = _rows(_scan(tmp_path, m, t["name"]), cols)
        assert got == want, t["name"]


def test_metadata(tmp_path):
    plan = _plan("tpch_2mb.json")
    m = generate(plan, tmp_path, format="parquet", table_format="iceberg", layout=TPCH_LAYOUT)
    meta = json.loads((tmp_path / "nation/metadata/v1.metadata.json").read_text())
    assert (tmp_path / "nation/metadata/version-hint.text").read_text() == "1"
    assert meta["format-version"] == 2 and meta["location"] == (tmp_path / "nation").resolve().as_uri()
    spec = meta["partition-specs"][0]["fields"]
    assert [(f["name"], f["transform"], f["source-id"]) for f in spec] == [
        ("n_regionkey", "identity", 3),
        ("n_name", "identity", 2),
    ]
    snap = meta["snapshots"][0]
    assert snap["timestamp-ms"] == meta["last-updated-ms"] == TIMESTAMP_MS
    assert snap["summary"]["total-records"] == "25"
    # the same plan gives the same ids and metadata; the paths follow the folder
    m2 = generate(plan, tmp_path / "again", format="parquet", table_format="iceberg", layout=TPCH_LAYOUT)
    again = json.loads((tmp_path / "again/nation/metadata/v1.metadata.json").read_text())
    assert (again["current-snapshot-id"], again["table-uuid"]) == (meta["current-snapshot-id"], meta["table-uuid"])
    # Iceberg metadata holds absolute paths: the same files, but their hashes follow the folder
    assert [f.path for f in m2.metadata_files] == [f.path for f in m.metadata_files]
    assert m2.model_copy(update={"metadata_files": None}) == m.model_copy(update={"metadata_files": None})
    # field ids in the data files are the schema's
    schema = pq.read_schema(next((tmp_path / "customer").rglob("*.parquet")))
    cust = json.loads((tmp_path / "customer/metadata/v1.metadata.json").read_text())["schemas"][0]["fields"]
    ids = {f["name"]: f["id"] for f in cust if f["name"] != "c_nationkey"}  # the partition column is not in files
    assert {f.name: int(f.metadata[b"PARQUET:field_id"]) for f in schema} == ids
    assert not next(f for f in cust if f["name"] == "c_nationkey")["required"]  # read from partition values
    with (tmp_path / "nation/metadata").glob("snap-*.avro").__next__().open("rb") as f:
        r = fastavro.reader(f)
        (entry,) = list(r)
        assert entry["added_rows_count"] == 25 and r.metadata["format-version"] == "2"


def test_nested_field_ids(tmp_path):
    m = generate(_plan("nested_plan.json"), tmp_path, format="parquet", table_format="iceberg")
    meta = json.loads((tmp_path / "doc/metadata/v1.metadata.json").read_text())
    schema = pq.read_schema(tmp_path / m.tables[0].files[0].path)

    def ice_ids(t, out):
        if isinstance(t, dict):
            if t["type"] == "struct":
                out += [f["id"] for f in t["fields"]]
                for f in t["fields"]:
                    ice_ids(f["type"], out)
            elif t["type"] == "list":
                out.append(t["element-id"])
                ice_ids(t["element"], out)
            elif t["type"] == "map":
                out += [t["key-id"], t["value-id"]]
                ice_ids(t["key"], out)
                ice_ids(t["value"], out)
        return out

    every = sorted(ice_ids({"type": "struct", "fields": meta["schemas"][0]["fields"]}, []))
    assert every == list(range(1, meta["last-column-id"] + 1))  # unique, dense
    parquet_ids = sorted(int(f.metadata[b"PARQUET:field_id"]) for f in schema)
    assert parquet_ids == list(range(1, len(schema) + 1))


def test_verify_data_reads_iceberg_output(tmp_path):
    w, p = _tpch()
    generate(p, tmp_path / "csv", layout=TPCH_LAYOUT)
    generate(p, tmp_path / "ice", format="parquet", table_format="iceberg", layout=TPCH_LAYOUT)
    c, r = verify_data(p, w, tmp_path / "csv"), verify_data(p, w, tmp_path / "ice")
    assert r.ok and r.results == c.results and r.summary == c.summary


def test_shards_and_resume(tmp_path):
    plan = _plan("tpch_2mb.json")
    one = generate(plan, tmp_path / "one", format="parquet", table_format="iceberg")
    for k in range(2):
        generate(plan, tmp_path / "sh", format="parquet", table_format="iceberg", shard=(k, 2))
    assert not (tmp_path / "sh/nation/metadata").exists()  # written by merge_shards
    merged = merge_shards(plan, tmp_path / "sh", 2)  # metadata hashes follow the folder (absolute paths)
    assert merged.model_copy(update={"metadata_files": None}) == one.model_copy(update={"metadata_files": None})
    assert [f.path for f in merged.metadata_files] == [f.path for f in one.metadata_files]
    assert (tmp_path / "sh/nation/metadata/v1.metadata.json").is_file()
    assert generate(plan, tmp_path / "one", format="parquet", table_format="iceberg", resume=True) == one
    plain = generate(plan, tmp_path / "one", format="parquet", resume=True)  # the same data files: all kept
    assert plain.formats() == [] and plain.tables == [t.model_copy(update={"iceberg": None}) for t in one.tables]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"table_format": "iceberg"},  # CSV
        {"format": "avro", "table_format": "iceberg"},
        {"format": "parquet", "table_format": "hudi"},
        {"format": "parquet", "table_format": "iceberg", "layout": {"item": {"partition_by": ["i_weight"]}}},
    ],
)
def test_bad_options(tmp_path, kwargs):
    with pytest.raises(ValueError):
        generate(_plan("small_plan.json"), tmp_path, **kwargs)


def test_avro_files_read_back():
    schema = {"type": "record", "name": "r", "fields": [
        {"name": "a", "type": "long"}, {"name": "b", "type": ["null", "string"]},
        {"name": "c", "type": {"type": "array", "items": "int"}}]}  # fmt: skip
    rows = [{"a": -5, "b": None, "c": [1, 2]}, {"a": 1 << 40, "b": "x", "c": []}]
    data = avro_file(schema, rows, {"k": "v"}, b"s" * 16)
    r = fastavro.reader(io.BytesIO(data))
    assert list(r) == rows and r.metadata["k"] == "v"
