"""Delta output: Parquet data files plus _delta_log/00000000000000000000.json, read back with
DuckDB's delta extension (delta_scan) and compared with the Python reference."""

from __future__ import annotations

import json

import duckdb
import pytest
from test_arrow_avro import _plan, _text
from test_verify_data import LAYOUT, _tpch

from workload_engine import generate, merge_shards
from workload_engine.tables import DELTA_LOG, TIMESTAMP_MS
from workload_planner import verify_data
from workload_planner.generate import ReferenceGenerator

pytest.importorskip("pyarrow")


def _con():
    con = duckdb.connect()
    try:
        con.execute("LOAD delta")
    except duckdb.Error as e:  # not installed: these tests need the extension
        pytest.skip(f"DuckDB delta extension: {e}")
    con.execute("SET TimeZone='UTC'")
    return con


def _folder(m, table: str) -> str:
    return next(t for t in m.tables if t.name == table).files[0].path.split("/")[0]


@pytest.mark.parametrize("name", ["small_plan.json", "nested_plan.json", "tpch_2mb.json"])
def test_values_equal_the_reference(tmp_path, name):
    plan = _plan(name)
    layout = LAYOUT if name == "tpch_2mb.json" else None
    m = generate(plan, tmp_path, format="parquet", table_format="delta", layout=layout, row_group_rows=7)
    con = _con()
    for t in plan["tables"]:
        names = [c["name"] for c in t["columns"]]
        cols = ", ".join('"' + n.replace('"', '""') + '"' for n in names)
        arrow = con.sql(f"SELECT {cols} FROM delta_scan('{tmp_path / _folder(m, t['name'])}')").to_arrow_table()
        vals = [arrow.column(i).to_pylist() for i in range(len(names))]
        got = sorted(
            (
                [_text(v, c["type"], False) for v, c in zip(r, t["columns"], strict=True)]
                for r in zip(*vals, strict=True)
            ),
            key=str,
        )
        ref = ReferenceGenerator(plan)
        want = sorted(([ref.text(t["name"], r, c) for c in names] for r in range(t["rows"])), key=str)
        assert got == want, t["name"]


def test_log(tmp_path):
    plan = _plan("tpch_2mb.json")
    m = generate(plan, tmp_path, format="parquet", table_format="delta", layout=LAYOUT)
    lines = [json.loads(x) for x in (tmp_path / "nation" / DELTA_LOG).read_text().splitlines()]
    assert [next(iter(x)) for x in lines[:3]] == ["commitInfo", "protocol", "metaData"]
    assert lines[0]["commitInfo"]["timestamp"] == TIMESTAMP_MS
    assert lines[1]["protocol"] == {"minReaderVersion": 1, "minWriterVersion": 2}
    meta = lines[2]["metaData"]
    assert meta["partitionColumns"] == ["n_regionkey", "n_name"] and meta["createdTime"] == TIMESTAMP_MS
    adds = [x["add"] for x in lines[3:]]
    nation = next(t for t in m.tables if t.name == "nation")
    assert len(adds) == len(nation.files) and sum(f.rows for f in nation.files) == 25
    for a, f in zip(adds, nation.files, strict=True):
        stats = json.loads(a["stats"])
        assert stats["numRecords"] == f.rows and stats["nullCount"]["n_nationkey"] == 0
        assert a["partitionValues"] == {k: v or None for k, v in f.partition.items()}
    # min/max/nullCount equal the data
    lineitem = [json.loads(x)["add"] for x in (tmp_path / "lineitem" / DELTA_LOG).read_text().splitlines()[3:]]
    con = _con()
    for a in lineitem:
        s = json.loads(a["stats"])
        q = "SELECT min(l_orderkey), max(l_orderkey), min(l_shipdate)::VARCHAR, max(l_shipdate)::VARCHAR, count(*)"
        q += f" FROM '{tmp_path / 'lineitem' / a['path']}'"
        lo, hi, dlo, dhi, n = con.execute(q).fetchone()
        assert (s["minValues"]["l_orderkey"], s["maxValues"]["l_orderkey"], s["numRecords"]) == (lo, hi, n)
        assert (s["minValues"]["l_shipdate"], s["maxValues"]["l_shipdate"]) == (dlo, dhi)
    # the same plan gives the same log, wherever it is written
    generate(plan, tmp_path / "again", format="parquet", table_format="delta", layout=LAYOUT)
    assert (tmp_path / "again/nation" / DELTA_LOG).read_bytes() == (tmp_path / "nation" / DELTA_LOG).read_bytes()


def test_timestamp_ntz_needs_its_feature(tmp_path):
    m = generate(_plan("small_plan.json"), tmp_path, format="parquet", table_format="delta")
    proto = json.loads((tmp_path / _folder(m, "item") / DELTA_LOG).read_text().splitlines()[1])["protocol"]
    assert proto["readerFeatures"] == ["timestampNtz"] and proto["minReaderVersion"] == 3


def test_verify_data_reads_delta_output(tmp_path):
    w, p = _tpch()
    generate(p, tmp_path / "csv", layout=LAYOUT)
    generate(p, tmp_path / "delta", format="parquet", table_format="delta", layout=LAYOUT)
    c, r = verify_data(p, w, tmp_path / "csv"), verify_data(p, w, tmp_path / "delta")
    assert r.ok and r.results == c.results and r.summary == c.summary


def test_shards_and_resume(tmp_path):
    plan = _plan("tpch_2mb.json")
    one = generate(plan, tmp_path / "one", format="parquet", table_format="delta")
    for k in range(3):
        generate(plan, tmp_path / "sh", format="parquet", table_format="delta", shard=(k, 3))
    assert merge_shards(plan, tmp_path / "sh", 3) == one
    for t in one.tables:
        f = _folder(one, t.name)
        assert (tmp_path / "sh" / f / DELTA_LOG).read_bytes() == (tmp_path / "one" / f / DELTA_LOG).read_bytes()
    assert generate(plan, tmp_path / "one", format="parquet", table_format="delta", resume=True) == one
