"""Parquet output: the values of canonical CSV (the Python reference), typed; same bytes for any
thread count; options recorded in the manifest; sharding, resume and layout as for CSV."""

from __future__ import annotations

import json
from functools import cache
from pathlib import Path

import duckdb
import pytest

from workload_engine import chunk_path, generate, merge_shards
from workload_models.manifest import load_manifest
from workload_planner.generate import ReferenceGenerator
from workload_planner.generate.reference import col_type, json_string, text_of

VECTORS = Path(__file__).resolve().parents[2] / "workload-planner" / "tests" / "vectors"


@cache
def _plan(name: str) -> dict:
    return json.loads((VECTORS / name).read_text())["plan"]


def _con() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    return con


def _label(s: str, i: int = 0) -> tuple[tuple, int]:
    """A type label as a tree: ("list", element) / ("map", key, value) / ("struct", [(name, t)]) /
    ("leaf", label)."""
    for kind in ("list<", "map<", "struct<"):
        if s.startswith(kind, i):
            i += len(kind)
            if kind == "list<":
                e, i = _label(s, i)
                i += 1  # >
                if i < len(s) and s[i] == "[":
                    i = s.index("]", i) + 1
                return ("list", e), i
            if kind == "map<":
                k, i = _label(s, i)
                v, i = _label(s, i + 1)
                return ("map", k, v), i + 1
            fields = []
            while True:
                j = s.index(":", i)  # a field name runs to the first ':'
                t, k = _label(s, j + 1)
                fields.append((s[i:j], t))
                i = k + 1
                if s[k] == ">":
                    return ("struct", fields), i
    j = i
    depth = 0
    while j < len(s) and (depth or s[j] not in ",>"):
        depth += s[j] == "("
        depth -= s[j] == ")"
        j += 1
    return ("leaf", s[i:j]), j


def _json(v, t: tuple) -> str:
    """Canonical JSON text (generator-semantics.md 6.1) of a nested value DuckDB read."""
    if v is None:
        return "null"
    if t[0] == "list":
        return "[" + ",".join(_json(e, t[1]) for e in v) + "]"
    if t[0] == "map":
        items = v.items() if isinstance(v, dict) else zip(v["key"], v["value"], strict=True)
        return (
            "{" + ",".join(json_string(_leaf_text(k, col_type(t[1][1]))) + ":" + _json(x, t[2]) for k, x in items) + "}"
        )
    if t[0] == "struct":
        return "{" + ",".join(json_string(n) + ":" + _json(v[n], ft) for n, ft in t[1]) + "}"
    ct = col_type(t[1])
    text = _leaf_text(v, ct)
    return text if ct.kind in ("int", "decimal", "float", "bool") else json_string(text)


def _text(v, label: str) -> str | None:
    if v is None:
        return None
    ct = col_type(label)
    if ct.kind == "complex":
        return _json(v, _label(label)[0])
    return _leaf_text(v, ct)


def _leaf_text(v, ct) -> str:
    """Canonical text of a leaf value read from Parquet: time and uuid are stored as that text."""
    return v if ct.kind in ("time", "uuid") and isinstance(v, str) else text_of(v, ct)


def _texts(con, path: Path, columns: list[dict]) -> list[list[str | None]]:
    """Each row of a Parquet file as canonical texts (None for null)."""
    rows = con.execute(f"SELECT * FROM read_parquet('{path}')").fetchall()
    return [[_text(v, c["type"]) for v, c in zip(r, columns, strict=True)] for r in rows]


@pytest.mark.parametrize("name", ["small_plan.json", "nested_plan.json", "tpch_2mb.json"])
def test_values_equal_the_reference(tmp_path, name):
    plan = _plan(name)
    m = generate(plan, tmp_path, format="parquet", row_group_rows=50)
    ref = ReferenceGenerator(plan)
    con = _con()
    for t in plan["tables"]:
        out = next(o for o in m.tables if o.name == t["name"])
        cols = [c["name"] for c in t["columns"]]
        for f in out.files:
            assert f.path == chunk_path(t["name"], f.chunk, "parquet")
            got = _texts(con, tmp_path / f.path, t["columns"])
            want = [[ref.text(t["name"], r, c) for c in cols] for r in range(f.start_row, f.end_row)]
            assert got == want, (t["name"], f.chunk)


def test_types_in_the_file(tmp_path):
    generate(_plan("small_plan.json"), tmp_path, format="parquet", tables=["item"])
    con = _con()
    f = tmp_path / "item" / "part-00000.parquet"
    schema = {
        r[0]: r[1:]
        for r in con.execute(
            f"SELECT name, type, logical_type, converted_type FROM parquet_schema('{f}') WHERE name <> 'arrow_schema'"
        ).fetchall()
    }
    # the lake type mapping, one for plain Parquet, Iceberg and Delta readers (output-formats.md)
    assert schema["i_price"][0] == "INT32" and "precision=7" in schema["i_price"][1]
    assert schema["i_guid"][0] == "BYTE_ARRAY" and schema["i_guid"][2] == "UTF8"  # uuid as its text
    assert schema["i_t"][0] == "BYTE_ARRAY" and schema["i_t"][2] == "UTF8"  # time as its text
    assert schema["i_ts"][0] == "INT64" and "isAdjustedToUTC=0" in schema["i_ts"][1].replace("false", "0")
    assert schema["i_ubig"][0] == "FIXED_LEN_BYTE_ARRAY" and "precision=20" in schema["i_ubig"][1]
    assert schema["i_small"][0] == "INT32" and schema["i_small"][2] is None  # int16 widened to int32
    described = dict(con.execute(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM '{f}')").fetchall())
    assert described["i_guid"] == "VARCHAR" and described["i_t"] == "VARCHAR" and described["i_blob"] == "BLOB"
    assert described["i_ratio"] == "FLOAT" and described["i_ubig"] == "DECIMAL(20,0)"
    assert described["i_small"] == "INTEGER" and described["i_big"] == "BIGINT"
    ids = con.execute(f"SELECT name, field_id FROM parquet_schema('{f}') WHERE num_children IS NULL").fetchall()
    assert all(i is not None for n, i in ids if n != "list"), ids  # Iceberg field ids on every leaf
    meta = con.execute(f"SELECT created_by FROM parquet_file_metadata('{f}')").fetchone()
    assert meta[0].startswith("workload-data-generator wdg-core ")


def test_timestamptz_is_utc(tmp_path):
    plan = json.loads(json.dumps(_plan("small_plan.json")))
    plan["tables"] = [t for t in plan["tables"] if t["name"] == "item"]
    plan["witnesses"] = {}
    plan["tables"][0]["columns"] = [c for c in plan["tables"][0]["columns"] if c["name"] in ("i_item_sk", "i_ts")]
    plan["tables"][0]["columns"][1]["type"] = "timestamptz"
    generate(plan, tmp_path / "c")
    generate(plan, tmp_path / "p", format="parquet")
    con = _con()
    got = con.execute(f"SELECT i_ts FROM '{tmp_path}/p/item/*.parquet' ORDER BY i_item_sk").fetchall()
    want = con.execute(
        f"SELECT CAST(column1 AS TIMESTAMPTZ) FROM read_csv('{tmp_path}/c/item/*.csv', delim='|', header=false, "
        "columns={'column0': 'INTEGER', 'column1': 'VARCHAR'}) ORDER BY column0"
    ).fetchall()
    assert got == want and all(v[0] is None or v[0].tzinfo is not None for v in got)


def test_same_bytes_for_any_thread_count(tmp_path):
    plan = _plan("tpch_2mb.json")
    one = generate(plan, tmp_path / "one", format="parquet", threads=1)
    many = generate(plan, tmp_path / "many", format="parquet", threads=8)
    assert one == many
    assert (tmp_path / "one" / "manifest.json").read_bytes() == (tmp_path / "many" / "manifest.json").read_bytes()
    for t in one.tables:
        for f in t.files:
            assert (tmp_path / "one" / f.path).read_bytes() == (tmp_path / "many" / f.path).read_bytes()


def test_manifest_records_format_and_options(tmp_path):
    plan = _plan("tpch_2mb.json")
    csv = generate(plan, tmp_path / "c")
    m = generate(plan, tmp_path / "p", format="parquet", compression="zstd", compression_level=9)
    assert csv.data_format == "csv" and csv.parquet is None
    assert m.data_format == "parquet"
    assert (m.parquet.compression, m.parquet.compression_level, m.parquet.row_group_rows) == ("zstd", 9, 1 << 20)
    assert m.parquet.created_by.startswith("workload-data-generator wdg-core ")
    assert [(t.name, t.rows, t.planned_bytes) for t in m.tables] == [
        (t.name, t.rows, t.planned_bytes) for t in csv.tables
    ]
    assert all(f.path.endswith(".parquet") for t in m.tables for f in t.files)
    assert load_manifest((tmp_path / "p" / "manifest.json").read_text()) == m
    s = generate(plan, tmp_path / "s", format="parquet", compression="snappy")
    assert s.parquet.compression_level is None
    assert [f.sha256 for t in s.tables for f in t.files] != [f.sha256 for t in m.tables for f in t.files]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"format": "orc"},
        {"compression": "zstd"},  # CSV takes no compression
        {"format": "parquet", "compression": "gzip"},
        {"format": "parquet", "compression": "snappy", "compression_level": 3},
        {"format": "parquet", "compression_level": 23},
        {"format": "parquet", "row_group_rows": 0},
    ],
)
def test_bad_options(tmp_path, kwargs):
    with pytest.raises(ValueError):
        generate(_plan("small_plan.json"), tmp_path, **kwargs)


def test_shards_and_resume(tmp_path):
    plan = _plan("tpch_2mb.json")
    whole = generate(plan, tmp_path / "whole", format="parquet")
    for k in range(3):
        generate(plan, tmp_path / "sh", format="parquet", shard=(k, 3))
    assert merge_shards(plan, tmp_path / "sh", 3) == whole
    # an interrupted run: one file missing, one cut short
    files = [f for t in whole.tables for f in t.files]
    (tmp_path / "whole" / files[0].path).unlink()
    p = tmp_path / "whole" / files[-1].path
    p.write_bytes(p.read_bytes()[:10])
    assert generate(plan, tmp_path / "whole", format="parquet", resume=True) == whole
    for f in files:
        assert len((tmp_path / "whole" / f.path).read_bytes()) == f.bytes
    # resume with other options writes everything again
    other = generate(plan, tmp_path / "whole", format="parquet", compression="none", resume=True)
    assert other.parquet.compression == "none"
    assert all(a.sha256 != b.sha256 for a, b in zip(files, [f for t in other.tables for f in t.files], strict=True))


def test_layout(tmp_path):
    plan = _plan("small_plan.json")
    layout = {"item": {"partition_by": ["i_flag"], "sort_by": ["i_price"]}}
    m = generate(plan, tmp_path, format="parquet", tables=["item"], layout=layout)
    item = m.tables[0]
    assert item.partition_by == ["i_flag"] and item.sort_by == ["i_price"]
    folders = {f.path.split("/")[1] for f in item.files}
    assert folders == {"i_flag=true", "i_flag=false", "i_flag=__HIVE_DEFAULT_PARTITION__"}
    con = _con()
    ref = ReferenceGenerator(plan)
    got = con.execute(
        f"SELECT i_item_sk, i_price, i_flag FROM read_parquet('{tmp_path}/item/**/*.parquet', hive_partitioning=true)"
    ).fetchall()
    assert len(got) == ref.n_rows["item"]
    for f in item.files:
        prices = [r[0] for r in con.execute(f"SELECT i_price FROM '{tmp_path / f.path}'").fetchall()]
        assert prices == sorted(prices, key=lambda x: (x is not None, x))
        names = [r[0] for r in con.execute(f"SELECT name FROM parquet_schema('{tmp_path / f.path}')").fetchall()]
        assert "i_flag" not in names


def test_nested_columns_are_native(tmp_path):
    generate(_plan("nested_plan.json"), tmp_path, format="parquet")
    con = _con()
    types = dict(
        con.execute(
            f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM '{tmp_path}/doc/*.parquet')"
        ).fetchall()
    )
    assert types["d_tags"] == "VARCHAR[]"
    assert types["d_fixed"] == "INTEGER[]"  # Parquet has no fixed-size list: a list of 3; int16 as int32
    assert types["d_attrs"] == "MAP(VARCHAR, INTEGER)"
    assert types["d_codes"] == "MAP(INTEGER, DOUBLE[])"
    assert types["d_when"].startswith("STRUCT(d DATE, ts TIMESTAMP, t VARCHAR, id VARCHAR, raw BLOB")
    assert types["d_nums"] == ('STRUCT(i BIGINT, u DECIMAL(20,0), "dec" DECIMAL(9,3), f FLOAT, g DOUBLE, b BOOLEAN)[]')
    sizes = con.execute(
        f"SELECT DISTINCT len(d_fixed) FROM '{tmp_path}/doc/*.parquet' WHERE d_fixed IS NOT NULL"
    ).fetchall()
    assert sizes == [(3,)]
