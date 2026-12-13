"""verify_data on Parquet written by the engine: the same tables, query results and key checks as on
the CSV of the same plan; layouts load; bytes reported against the planned (canonical CSV) bytes."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from test_verify_data import LAYOUT, _small_workload, _tpch

from workload_engine import generate
from workload_models.manifest import load_manifest
from workload_planner import verify_data
from workload_planner.verify.data import load_data

duckdb = pytest.importorskip("duckdb")
VECTORS = Path(__file__).resolve().parents[2] / "workload-planner" / "tests" / "vectors"


def _norm(v):
    """Values comparable across formats: binary inside nested values is hex text in CSV, bytes in
    Parquet."""
    if isinstance(v, (bytes, bytearray)):
        return bytes(v).hex()
    if isinstance(v, list | tuple):
        return [_norm(x) for x in v]
    if isinstance(v, dict):
        return {k: _norm(x) for k, x in v.items()}
    return v


def _tables(plan: dict, data_dir: Path) -> dict[str, list]:
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    places, rows = load_data(con, plan, load_manifest((data_dir / "manifest.json").read_text()), data_dir)
    assert all(r["rows_loaded"] == r["rows_planned"] for r in rows)
    out = {}
    for t in plan["tables"]:
        key = [c["name"] for c in t["columns"]][0]
        out[t["name"]] = [_norm(r) for r in con.execute(f"SELECT * FROM {places[t['name']]} ORDER BY ALL").fetchall()]
        assert len(out[t["name"]]) == t["rows"], key
    return out


@pytest.mark.parametrize("name", ["small_plan.json", "nested_plan.json"])
def test_parquet_tables_equal_csv_tables(tmp_path, name):
    plan = json.loads((VECTORS / name).read_text())["plan"]
    generate(plan, tmp_path / "csv")
    generate(plan, tmp_path / "pq", format="parquet", row_group_rows=16)
    assert _tables(plan, tmp_path / "pq") == _tables(plan, tmp_path / "csv")


def test_tpch_full_data_parquet(tmp_path):
    w, p = _tpch()
    generate(p, tmp_path / "csv")
    m = generate(p, tmp_path / "pq", format="parquet")
    c = verify_data(p, w, tmp_path / "csv")
    r = verify_data(p, w, tmp_path / "pq")
    assert r.ok and r.data_format == "parquet" and c.data_format == "csv"
    assert r.results == c.results
    assert (r.primary_keys, r.foreign_keys, r.summary) == (c.primary_keys, c.foreign_keys, c.summary)
    # planned bytes are canonical CSV bytes for every format; written bytes are the Parquet files
    assert r.sizing["planned_bytes"] == c.sizing["planned_bytes"] == p.plan["sizing"]["planned_bytes"]
    assert r.sizing["bytes"] == sum(t.bytes for t in m.tables) < c.sizing["bytes"]
    assert [t["planned_bytes"] for t in r.tables] == [t["planned_bytes"] for t in c.tables]


def test_small_plan_parquet_reports_like_csv(tmp_path):
    _, w = _small_workload()
    plan = json.loads((VECTORS / "small_plan.json").read_text())["plan"]
    generate(plan, tmp_path / "csv")
    generate(plan, tmp_path / "pq", format="parquet")
    c = verify_data(plan, w, tmp_path / "csv")
    r = verify_data(plan, w, tmp_path / "pq")
    assert r.results == c.results and r.primary_keys == c.primary_keys
    q6 = next(x for x in r.results if x["id"] == "q.sql#6")  # i_note = '': empty string apart from null
    assert q6["rows"]


def test_laid_out_parquet(tmp_path):
    w, p = _tpch()
    generate(p, tmp_path, format="parquet", layout=LAYOUT, threads=3)
    r = verify_data(p, w, tmp_path)
    assert r.ok and all(t["rows_loaded"] == t["rows_planned"] for t in r.tables)
