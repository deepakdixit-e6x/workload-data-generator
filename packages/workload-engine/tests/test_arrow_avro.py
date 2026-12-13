"""Arrow IPC and Avro output: the values of canonical CSV (the Python reference), read back with
independent readers (pyarrow, fastavro); same bytes for any thread count and run; options in the
manifest."""

from __future__ import annotations

import json
import re
import uuid
from functools import cache
from pathlib import Path

import pytest

from workload_engine import chunk_path, generate, merge_shards
from workload_models.manifest import load_manifest
from workload_planner.generate import ReferenceGenerator
from workload_planner.generate.reference import col_type, json_string, text_of

feather = pytest.importorskip("pyarrow.feather")
fastavro = pytest.importorskip("fastavro")

VECTORS = Path(__file__).resolve().parents[2] / "workload-planner" / "tests" / "vectors"


@cache
def _plan(name: str) -> dict:
    return json.loads((VECTORS / name).read_text())["plan"]


def avro_name(n: str) -> str:
    out = re.sub(r"[^A-Za-z0-9_]", "_", n)
    return "_" + out if not out or out[0].isdigit() else out


def _label(s: str, i: int = 0) -> tuple[tuple, int]:
    """A type label as a tree (see test_parquet)."""
    for kind in ("list<", "map<", "struct<"):
        if s.startswith(kind, i):
            i += len(kind)
            if kind == "list<":
                e, i = _label(s, i)
                i += 1
                if i < len(s) and s[i] == "[":
                    i = s.index("]", i) + 1
                return ("list", e), i
            if kind == "map<":
                k, i = _label(s, i)
                v, i = _label(s, i + 1)
                return ("map", k, v), i + 1
            fields = []
            while True:
                j = s.index(":", i)
                t, k = _label(s, j + 1)
                fields.append((s[i:j], t))
                i = k + 1
                if s[k] == ">":
                    return ("struct", fields), i
    j, depth = i, 0
    while j < len(s) and (depth or s[j] not in ",>"):
        depth += s[j] == "("
        depth -= s[j] == ")"
        j += 1
    return ("leaf", s[i:j]), j


def _leaf(v, label: str) -> str:
    ct = col_type(label)
    if isinstance(v, str) and ct.kind in ("time", "uuid"):
        return v  # Delta stores them as their canonical text
    if ct.kind == "uuid" and isinstance(v, bytes):
        v = uuid.UUID(bytes=v)
    if ct.kind == "int":
        v = int(v)  # Avro: uint64 is decimal(20,0)
    return text_of(v, ct)


def _json(v, t: tuple, avro: bool) -> str:
    if v is None:
        return "null"
    if t[0] == "list":
        return "[" + ",".join(_json(e, t[1], avro) for e in v) + "]"
    if t[0] == "map":
        items = v.items() if isinstance(v, dict) else v
        keys = (k if isinstance(k, str) and avro else _leaf(k, t[1][1]) for k, _ in items)
        vals = (x for _, x in (v.items() if isinstance(v, dict) else v))
        return (
            "{" + ",".join(json_string(k) + ":" + _json(x, t[2], avro) for k, x in zip(keys, vals, strict=True)) + "}"
        )
    if t[0] == "struct":
        return (
            "{"
            + ",".join(json_string(n) + ":" + _json(v[avro_name(n) if avro else n], ft, avro) for n, ft in t[1])
            + "}"
        )
    text = _leaf(v, t[1])
    return text if col_type(t[1]).kind in ("int", "decimal", "float", "bool") else json_string(text)


def _text(v, label: str, avro: bool) -> str | None:
    if v is None:
        return None
    if col_type(label).kind == "complex":
        return _json(v, _label(label)[0], avro)
    return _leaf(v, label)


def _rows(path: Path, fmt: str, columns: list[dict]) -> list[list[str | None]]:
    if fmt == "arrow":
        t = feather.read_table(path)
        assert t.column_names == [c["name"] for c in columns]
        cols = [t.column(i).to_pylist() for i in range(t.num_columns)]
        recs = list(zip(*cols, strict=True)) if cols else []
        return [[_text(v, c["type"], False) for v, c in zip(r, columns, strict=True)] for r in recs]
    with path.open("rb") as f:
        recs = list(fastavro.reader(f))
    return [[_text(r[avro_name(c["name"])], c["type"], True) for c in columns] for r in recs]


@pytest.mark.parametrize("fmt", ["arrow", "avro"])
@pytest.mark.parametrize("name", ["small_plan.json", "nested_plan.json", "tpch_2mb.json"])
def test_values_equal_the_reference(tmp_path, fmt, name):
    plan = _plan(name)
    m = generate(plan, tmp_path, format=fmt, batch_rows=7)
    assert m.data_format == fmt
    ref = ReferenceGenerator(plan)
    for t in plan["tables"]:
        out = next(o for o in m.tables if o.name == t["name"])
        cols = [c["name"] for c in t["columns"]]
        for f in out.files:
            assert f.path == chunk_path(t["name"], f.chunk, fmt)
            got = _rows(tmp_path / f.path, fmt, t["columns"])
            want = [[ref.text(t["name"], r, c) for c in cols] for r in range(f.start_row, f.end_row)]
            assert got == want, (fmt, t["name"], f.chunk)


@pytest.mark.parametrize("fmt", ["arrow", "avro"])
def test_same_bytes_for_any_thread_count_and_run(tmp_path, fmt):
    plan = _plan("tpch_2mb.json")
    one = generate(plan, tmp_path / "one", format=fmt, threads=1)
    many = generate(plan, tmp_path / "many", format=fmt, threads=8)
    again = generate(plan, tmp_path / "again", format=fmt, threads=3)
    assert one == many == again
    for t in one.tables:
        for f in t.files:
            assert (tmp_path / "one" / f.path).read_bytes() == (tmp_path / "many" / f.path).read_bytes()


def test_avro_sync_markers_are_per_file_and_fixed(tmp_path):
    m = generate(_plan("tpch_2mb.json"), tmp_path, format="avro", tables=["lineitem"])
    markers = []
    for f in m.tables[0].files:
        data = (tmp_path / f.path).read_bytes()
        with (tmp_path / f.path).open("rb") as fh:
            r = fastavro.reader(fh)
            assert r.codec == "deflate"
            markers.append(data[-16:])  # every block ends with the file's sync marker
    assert len(set(markers)) == len(markers) > 1


def test_avro_types_and_names(tmp_path):
    m = generate(_plan("nested_plan.json"), tmp_path, format="avro", compression="none")
    with (tmp_path / m.tables[0].files[0].path).open("rb") as f:
        schema = fastavro.reader(f).writer_schema
    fields = {x["name"]: x["type"] for x in schema["fields"]}
    when = next(t for t in fields["d_when"] if t != "null")
    assert "we_ird_name" in [x["name"] for x in when["fields"]]  # Avro names: letters, digits, _
    nums = next(t for t in fields["d_nums"] if t != "null")["items"]
    nums = next(t for t in nums if t != "null")
    u = next(x["type"] for x in nums["fields"] if x["name"] == "u")
    u = next(t for t in u if t != "null")
    assert (u["logicalType"], u["precision"], u["scale"]) == ("decimal", 20, 0)  # uint64
    m2 = generate(_plan("small_plan.json"), tmp_path / "s", format="avro", tables=["item"])
    with (tmp_path / "s" / m2.tables[0].files[0].path).open("rb") as f:
        schema = fastavro.reader(f).writer_schema
    types = {x["name"]: x["type"] for x in schema["fields"]}
    logical = {n: next(t for t in ts if t != "null") for n, ts in types.items() if isinstance(ts, list)}
    assert logical["i_guid"]["logicalType"] == "uuid"
    assert logical["i_t"]["logicalType"] == "time-micros"
    assert logical["i_ts"]["logicalType"] == "local-timestamp-micros"
    assert logical["i_added"]["logicalType"] == "date"


def test_manifest_and_options(tmp_path):
    plan = _plan("tpch_2mb.json")
    a = generate(plan, tmp_path / "a", format="arrow", compression="zstd", batch_rows=1000)
    assert a.arrow.compression == "zstd" and a.arrow.batch_rows == 1000 and a.parquet is None
    v = generate(plan, tmp_path / "v", format="avro")
    assert (v.avro.compression, v.avro.batch_rows) == ("deflate", 65536)
    assert load_manifest((tmp_path / "v" / "manifest.json").read_text()) == v
    for k in range(2):
        generate(plan, tmp_path / "sh", format="avro", shard=(k, 2))
    assert merge_shards(plan, tmp_path / "sh", 2) == v
    assert generate(plan, tmp_path / "v", format="avro", resume=True) == v
    other = generate(plan, tmp_path / "v", format="avro", compression="snappy", resume=True)
    assert all(
        x.sha256 != y.sha256
        for x, y in zip([f for t in v.tables for f in t.files], [f for t in other.tables for f in t.files], strict=True)
    )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"format": "arrow", "compression": "snappy"},
        {"format": "avro", "compression": "lz4"},
        {"format": "arrow", "compression_level": 3},
        {"format": "avro", "row_group_rows": 10},
        {"format": "parquet", "batch_rows": 10},
        {"format": "avro", "batch_rows": 0},
        {"batch_rows": 10},
    ],
)
def test_bad_options(tmp_path, kwargs):
    with pytest.raises(ValueError):
        generate(_plan("small_plan.json"), tmp_path, **kwargs)


def test_verify_data_refuses_arrow_and_avro(tmp_path):
    from workload_planner.verify.data import DataError, verify_data

    plan = _plan("small_plan.json")
    generate(plan, tmp_path, format="avro")
    with pytest.raises(DataError, match="avro"):
        verify_data(plan, [], "duckdb", tmp_path)
