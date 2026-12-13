"""Column statistics in table-format metadata: Iceberg manifest metrics (column sizes, value, null
and NaN counts, lower/upper bounds) and Delta minValues/maxValues/nullCount. Every bound is checked
against the values of its data file, read independently with pyarrow."""

from __future__ import annotations

import datetime as dt
import json
import struct
import uuid
from decimal import Decimal
from pathlib import Path

import pytest
from test_arrow_avro import _plan

from workload_engine import generate

pq = pytest.importorskip("pyarrow.parquet")
SqlCatalog = pytest.importorskip("pyiceberg.catalog.sql").SqlCatalog
from_bytes = pytest.importorskip("pyiceberg.conversions").from_bytes

EPOCH = dt.date(1970, 1, 1)
UTC_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.UTC)


def _comparable(v):
    """A pyarrow value in the form pyiceberg decodes bounds to."""
    if isinstance(v, dt.datetime):
        base = UTC_EPOCH if v.tzinfo else UTC_EPOCH.replace(tzinfo=None)
        d = v - base
        return (d.days * 86_400 + d.seconds) * 1_000_000 + d.microseconds
    if isinstance(v, dt.date):
        return (v - EPOCH).days
    if isinstance(v, dt.time):
        return ((v.hour * 60 + v.minute) * 60 + v.second) * 1_000_000 + v.microsecond
    if isinstance(v, uuid.UUID):
        return v.bytes
    return v


def _values(path: Path, name: str | tuple[str, ...]) -> list:
    """Non-null values of a column, or of a struct field given as (column, field, ...)."""
    names = (name,) if isinstance(name, str) else name
    vals = []
    for v in pq.read_table(path).column(names[0]).to_pylist():
        for f in names[1:]:
            v = None if v is None else v[f]
        if v is not None:
            vals.append(v)
    return [_comparable(v) for v in vals]


def _leaves(fields, path=(), repeated=False):
    """(field id, field, path, under a list or map) of every primitive leaf of a pyiceberg schema."""
    for f in fields:
        t = f.field_type
        if t.is_primitive:
            yield f.field_id, f, (*path, f.name), repeated
        elif hasattr(t, "element_field"):
            yield from _leaves([t.element_field], (*path, f.name), True)
        elif hasattr(t, "key_field"):
            yield from _leaves([t.key_field, t.value_field], (*path, f.name), True)
        else:
            yield from _leaves(t.fields, (*path, f.name), repeated)


@pytest.mark.parametrize("name", ["small_plan.json", "tpch_2mb.json", "nested_plan.json"])
def test_iceberg_metrics_hold_the_file_values(tmp_path, name):
    plan = _plan(name)
    m = generate(plan, tmp_path, format="parquet", table_format="iceberg", row_group_rows=3)
    root = tmp_path.resolve()
    cat = SqlCatalog("wdg", uri=f"sqlite:///{root / 'catalog.db'}", warehouse=root.as_uri())
    checked = 0
    for t in m.tables:
        table = cat.load_table((*t.iceberg.namespace, t.iceberg.name))
        leaves = list(_leaves(table.schema().fields))
        # as Iceberg's Java writer: sizes for every leaf; counts and bounds for leaves reached
        # through structs only (none under lists and maps)
        counted = {fid: (field, p) for fid, field, p, repeated in leaves if not repeated}
        for task in table.scan().plan_files():
            df = task.file
            path = Path(df.file_path.removeprefix("file://"))
            assert set(df.column_sizes) == {fid for fid, *_ in leaves}
            assert set(df.value_counts) == set(counted) == set(df.null_value_counts)
            assert set(df.lower_bounds or {}) <= set(counted)
            for fid, (field, p) in counted.items():
                vals = _values(path, p)
                assert df.value_counts[fid] == df.record_count
                assert df.null_value_counts[fid] == df.record_count - len(vals)
                assert df.column_sizes[fid] > 0
                ftype = str(field.field_type)
                if ftype in ("float", "double"):
                    assert df.nan_value_counts[fid] == sum(1 for v in vals if v != v)
                if not vals:
                    assert fid not in (df.lower_bounds or {})
                    continue
                lo, hi = (
                    from_bytes(field.field_type, df.lower_bounds[fid]),
                    from_bytes(field.field_type, df.upper_bounds[fid]),
                )
                if ftype == "uuid":
                    lo, hi = (
                        lo.bytes if isinstance(lo, uuid.UUID) else lo,
                        hi.bytes if isinstance(hi, uuid.UUID) else hi,
                    )
                if ftype == "string" and max(len(v) for v in vals) > 16:  # truncate(16)
                    assert lo == min(vals)[:16] and len(hi) <= 16 and hi >= max(vals)[:16] and hi > lo
                elif ftype == "binary" and max(len(v) for v in vals) > 16:
                    assert lo == min(vals)[:16] and hi >= max(vals)[:16]
                else:
                    assert (lo, hi) == (min(vals), max(vals)), (t.name, p)
                checked += 1 + 1000 * (len(p) > 1)
    assert checked > 0
    if name == "nested_plan.json":
        assert checked > 1000  # struct fields have bounds


STRUCT_DDL = """CREATE TABLE ev (id INTEGER PRIMARY KEY, s STRUCT(n INTEGER, x DOUBLE, label VARCHAR, d DATE),
  tags VARCHAR[], attrs MAP(VARCHAR, INTEGER));"""


def _struct_plan(tmp_path) -> dict:
    from workload_planner import Workload, plan

    (tmp_path / "ddl.sql").write_text(STRUCT_DDL)
    (tmp_path / "q.sql").write_text("SELECT count(*) FROM ev WHERE s.n > 5;")
    w = Workload.from_sql("duckdb", ddl=[tmp_path / "ddl.sql"], queries=[tmp_path / "q.sql"])
    return plan(w, seed=11, size="600KB", chunk_size="64KB").plan


def test_iceberg_struct_field_metrics_allow_file_pruning(tmp_path):
    plan = _struct_plan(tmp_path)
    generate(plan, tmp_path / "wh", format="parquet", table_format="iceberg")
    root = (tmp_path / "wh").resolve()
    cat = SqlCatalog("wdg", uri=f"sqlite:///{root / 'catalog.db'}", warehouse=root.as_uri())
    table = cat.load_table(("default", "ev"))
    n = table.schema().find_field("s.n")
    files = list(table.scan().plan_files())
    assert len(files) > 2
    lowest = min(from_bytes(n.field_type, f.file.lower_bounds[n.field_id]) for f in files)
    picked = list(table.scan(row_filter=f"s.n <= {lowest}").plan_files())
    assert 1 <= len(picked) < len(files)  # struct-field bounds let the reader skip files
    rows = table.scan(row_filter=f"s.n <= {lowest}").to_arrow()
    assert rows.num_rows >= 1 and all(r["n"] <= lowest for r in rows.column("s").to_pylist())


def test_delta_struct_field_stats(tmp_path):
    plan = _struct_plan(tmp_path)
    m = generate(plan, tmp_path / "out", format="parquet", table_format="delta")
    log = (tmp_path / "out/ev/_delta_log/00000000000000000000.json").read_text().splitlines()
    adds = [json.loads(x, parse_float=Decimal)["add"] for x in log if x.startswith('{"add"')]
    assert len(adds) == len(m.tables[0].files) > 1
    for a in adds:
        st = json.loads(a["stats"], parse_float=Decimal)
        path = tmp_path / "out/ev" / a["path"]
        # struct fields nest as objects; lists and maps have no statistics
        assert set(st["nullCount"]) == {"id", "s"} and set(st["nullCount"]["s"]) == {"n", "x", "label", "d"}
        for f in ("n", "x", "label", "d"):
            vals = _values(path, ("s", f))
            rows = pq.read_table(path).num_rows
            assert st["nullCount"]["s"][f] == rows - len(vals), f
            lo, hi = st["minValues"]["s"][f], st["maxValues"]["s"][f]
            if f == "d":
                lo, hi = (dt.date.fromisoformat(x) for x in (lo, hi))
                vals = [EPOCH + dt.timedelta(days=v) for v in vals]
            assert float(lo) == min(vals) and float(hi) == max(vals) if f == "x" else (lo, hi) == (min(vals), max(vals))


def test_iceberg_metrics_allow_file_pruning(tmp_path):
    plan = _plan("tpch_2mb.json")
    m = generate(
        plan, tmp_path, format="parquet", table_format="iceberg", layout={"lineitem": {"sort_by": ["l_orderkey"]}}
    )
    root = tmp_path.resolve()
    cat = SqlCatalog("wdg", uri=f"sqlite:///{root / 'catalog.db'}", warehouse=root.as_uri())
    table = cat.load_table(("default", "lineitem"))
    files = list(table.scan().plan_files())
    assert len(files) > 1
    lowest = min(from_bytes(table.schema().find_field("l_orderkey").field_type, f.file.lower_bounds[1]) for f in files)
    picked = list(table.scan(row_filter=f"l_orderkey <= {lowest}").plan_files())
    assert 1 <= len(picked) < len(files)  # bounds let the reader skip files
    assert sum(f.rows for t in m.tables if t.name == "lineitem" for f in t.files) == sum(
        f.file.record_count for f in files
    )


def test_delta_stats_hold_the_file_values(tmp_path):
    plan = _plan("small_plan.json")
    m = generate(plan, tmp_path, format="parquet", table_format="delta", row_group_rows=3)
    types = {(t["name"], c["name"]): c["type"] for t in plan["tables"] for c in t["columns"]}
    seen = set()
    for t in m.tables:
        log = (tmp_path / t.name / "_delta_log/00000000000000000000.json").read_text().splitlines()
        adds = [json.loads(x, parse_float=Decimal)["add"] for x in log if x.startswith('{"add"')]
        for a in adds:
            st = json.loads(a["stats"], parse_float=Decimal)
            path = tmp_path / t.name / a["path"]
            for col, lo in st["minValues"].items():
                hi = st["maxValues"][col]
                ty = types[(t.name, col)]
                vals = [v for v in pq.read_table(path).column(col).to_pylist() if v is not None]
                if ty.startswith("timestamp"):  # milliseconds: the bounds round outwards
                    fmt = "%Y-%m-%dT%H:%M:%S.%f" + ("Z" if lo.endswith("Z") else "")
                    lo_t, hi_t = (dt.datetime.strptime(x, fmt) for x in (lo, hi))
                    vs = [v.replace(tzinfo=None) for v in vals]
                    assert lo_t <= min(vs) and hi_t >= max(vs) and hi_t - max(vs) < dt.timedelta(milliseconds=1)
                elif ty == "float32":  # the shortest text that reads back as the same binary32
                    f32 = lambda x: struct.unpack("<f", struct.pack("<f", float(x)))[0]  # noqa: E731
                    assert (f32(lo), f32(hi)) == (min(vals), max(vals)), col
                elif ty.startswith("float") or ty.startswith("decimal"):
                    assert Decimal(str(lo)) == Decimal(str(min(vals))) or float(lo) == min(vals), (col, lo, min(vals))
                    assert Decimal(str(hi)) == Decimal(str(max(vals))) or float(hi) == max(vals), (col, hi, max(vals))
                elif ty == "date":
                    assert (lo, hi) == (str(min(vals)), str(max(vals)))
                else:
                    assert (lo, hi) == (min(vals), max(vals)), col
                seen.add(ty.split("(")[0])
    assert {"float32", "float64", "decimal", "timestamp", "int32", "string", "date"} <= seen
