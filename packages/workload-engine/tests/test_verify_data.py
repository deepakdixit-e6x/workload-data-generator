"""verify_data on CSV written by the engine: queries on the full data, planned against actual bytes,
primary and foreign keys, and refusal of folders that do not belong to the plan."""

from __future__ import annotations

import importlib.util
import json
from fractions import Fraction
from pathlib import Path

import pytest

from workload_engine import generate
from workload_planner import DataError, Workload, plan, verify_data
from workload_planner.workload import Query

ROOT = Path(__file__).resolve().parents[3]
BENCH = ROOT / "benchmarks"

pytest.importorskip("duckdb")


def _tpch(size: str = "20MB"):
    w = Workload.from_sql(
        "duckdb", ddl=[BENCH / "tpch/dss.ddl", BENCH / "tpch/constraints_ansi.sql"], queries=[BENCH / "tpch/queries"]
    )
    counts = json.loads((BENCH / "tpch/row_counts_sf1.json").read_text())
    return w, plan(w, seed=42, size=size, row_counts=counts, chunk_size="2MB")


def test_tpch_full_data(tmp_path):
    w, p = _tpch()
    generate(p, tmp_path)
    r = verify_data(p, w, tmp_path)
    assert r.ok, (r.guaranteed_failures, r.primary_keys, r.foreign_keys)
    assert r.summary["guaranteed"]["non_empty"] == r.summary["guaranteed"]["queries"] >= 10
    assert all(s["errors"] == 0 for s in r.summary.values())
    assert all(t["rows_loaded"] == t["rows_planned"] for t in r.tables)
    assert r.sizing["planned_bytes"] == p.plan["sizing"]["planned_bytes"]
    assert abs(Fraction(r.sizing["difference_bytes"], r.sizing["planned_bytes"])) < Fraction(1, 100)
    assert {k["table"] for k in r.primary_keys} >= {"orders", "lineitem", "partsupp"}
    assert r.foreign_keys and all(f["orphans"] == 0 for f in r.foreign_keys)


def test_refuses_changed_missing_and_foreign_data(tmp_path):
    w, p = _tpch("5MB")
    m = generate(p, tmp_path)
    f = tmp_path / m.tables[0].files[0].path
    data = f.read_bytes()
    f.write_bytes(data[:-2] + (b"9\n" if data[-2:] != b"9\n" else b"8\n"))  # same size, other content
    with pytest.raises(DataError, match="SHA-256"):
        verify_data(p, w, tmp_path)
    verify_data(p, w, tmp_path, check_files=False)  # sizes still match: loads
    f.unlink()
    with pytest.raises(DataError, match="missing"):
        verify_data(p, w, tmp_path)
    _, other = _tpch("6MB")  # same inputs and seed, another size: another plan
    generate(other, tmp_path / "other")
    with pytest.raises(DataError, match="another plan"):
        verify_data(p, w, tmp_path / "other")


def _small_workload() -> Workload:
    spec = importlib.util.spec_from_file_location("build_vectors", ROOT / "scripts" / "build_vectors.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod, Workload("duckdb", (("vectors.sql", mod.SMALL_DDL),), (Query("q.sql", mod.SMALL_QUERIES),))


def test_reports_duplicate_keys_and_empty_strings_apart_from_nulls(tmp_path):
    mod, w = _small_workload()
    vectors = json.loads((ROOT / "packages/workload-planner/tests/vectors/small_plan.json").read_text())
    generate(vectors["plan"], tmp_path)
    r = verify_data(vectors["plan"], w, tmp_path)
    # a witness pins sales.s_item = 3 (a composite key component): the planner does not keep that
    # key unique, and verify_data reports it
    dup = {k["table"]: k["duplicates"] for k in r.primary_keys}
    assert dup["sales"] == 1 and not r.ok
    assert all(f["orphans"] == 0 for f in r.foreign_keys)
    assert r.summary["guaranteed"]["non_empty"] == r.summary["guaranteed"]["queries"]
    # q.sql#6 asks for i_note = '': it needs the empty string kept apart from null
    q6 = next(x for x in r.results if x["id"] == "q.sql#6")
    assert q6["rows"] and q6["l0"] == "guaranteed"
