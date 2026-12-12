"""What the query history adds: run counts weigh literals, query shapes group into templates with
capped witness rows, and the engine's observed numbers are carried into the plan."""

from __future__ import annotations

import random
from datetime import UTC, datetime
from fractions import Fraction
from pathlib import Path

import pytest

from workload_models.bundle import (
    BundleManifest,
    DdlRecord,
    ExtractedWorkloadBundle,
    QueryRecord,
    Request,
    StepResult,
)
from workload_models.bundle_io import sha256, write_rows
from workload_planner import Workload, plan, verify
from workload_planner.workload import Observed

DDL = [
    ["shop", "main", "customer", "CREATE TABLE customer (c_id INTEGER PRIMARY KEY, c_segment VARCHAR)"],
    [
        "shop",
        "main",
        "orders",
        "CREATE TABLE orders (o_id INTEGER PRIMARY KEY, o_cust INTEGER REFERENCES customer (c_id), "
        "o_date DATE, o_status VARCHAR)",
    ],
]
STATUS_F = "SELECT count(*) FROM orders WHERE o_status = 'F'"
STATUS_O = "SELECT count(*) FROM orders WHERE o_status = 'O'"
JOIN = "SELECT c_segment, count(*) FROM orders JOIN customer ON o_cust = c_id GROUP BY c_segment"
DAY_RUNS = {1: 5, 2: 4, 3: 3, 4: 1, 5: 1, 6: 1, 7: 1, 8: 1, 9: 1, 10: 1}


def _day(d: int) -> str:
    return f"SELECT o_id FROM orders WHERE o_date = DATE '2026-11-{d:02d}'"


def _row(qid: str, sql: str, result_rows: str | None = None, scanned: str | None = None) -> list:
    return [qid, sql, "shop", "main", "succeeded", None, "5", result_rows, scanned, None]


def _history() -> list[list]:
    rows = [_row(f"f-{i:03d}", STATUS_F, str(i), "1000") for i in range(1, 51)]  # 50 runs, 1..50 rows
    rows.append(_row("o-1", STATUS_O, "n/a", None))  # not a whole number: not counted
    rows.append(_row("j-1", JOIN, "4", "2000"))
    for d, n in DAY_RUNS.items():
        rows += [_row(f"d{d:02d}-{k}", _day(d), str(d * 10), "500") for k in range(n)]
    return rows


def _bundle(folder: Path, history: list[list]) -> ExtractedWorkloadBundle:
    folder.mkdir()
    write_rows(folder / "ddl.jsonl", DdlRecord, [[c, s, n, "table", sql] for c, s, n, sql in DDL])
    write_rows(folder / "query_history.jsonl", QueryRecord, history)
    files = ["ddl.jsonl", "query_history.jsonl"]
    manifest = BundleManifest(
        option="connection",
        engine="duckdb",
        engine_version=None,
        extractor_version="0.1.0",
        template_version="t",
        extraction_started_at=None,
        extraction_finished_at=datetime(2026, 12, 1, tzinfo=UTC),
        target="shop",
        user=None,
        role=None,
        request=Request(),
        resolved_tables=2,
        resolved_views=0,
        steps=[
            StepResult(name="ddl", output="ddl.jsonl", status="ok", rows=2),
            StepResult(name="query_history", output="query_history.jsonl", status="ok", rows=len(history)),
        ],
        literal_policy="no_values",
        files={f: sha256(folder / f) for f in files},
    )
    (folder / "manifest.json").write_text(manifest.model_dump_json(by_alias=True), encoding="utf-8")
    return ExtractedWorkloadBundle.open(folder)


@pytest.fixture
def workload(tmp_path: Path) -> Workload:
    return Workload.from_bundle(_bundle(tmp_path / "b", _history()))


@pytest.fixture
def planned(workload):
    return plan(workload, seed=5, size="10MB")


def test_repeats_carry_runs_and_observed_numbers(workload):
    by = {q.sql: q for q in workload.queries}
    f = by[STATUS_F]
    assert f.id == "history/f-001" and f.runs == 50
    assert f.observed == (
        Observed("result_rows", 50, 1, 50, sum(range(1, 51))),
        Observed("rows_scanned", 50, 1000, 1000, 50_000),
        Observed("duration_ms", 50, 5, 5, 250),
    )
    assert [o.metric for o in by[STATUS_O].observed] == ["duration_ms"]  # "n/a" and None are skipped


def test_literals_are_weighted_by_runs(planned):
    status = {e["value"]: e["runs"] for e in planned.plan["literal_registry"]["values"]["orders.o_status"]}
    assert status == {"F": 50, "O": 1}
    col = next(
        c for t in planned.plan["tables"] if t["name"] == "orders" for c in t["columns"] if c["name"] == "o_status"
    )
    weights = {e["value"]: Fraction(e["weight"]) for e in col["generator"]["entries"]}
    assert weights["F"] == 50 * weights["O"]
    assert "workload literals mixed in (total weight 1/2, by query runs)" in col["rules"]


def test_variants_group_into_templates_with_capped_witnesses(planned):
    q = planned.plan["queries"]
    days = next(t for t in q["templates"] if t["queries"] == 10)
    assert days["runs"] == sum(DAY_RUNS.values())
    assert days["witnessed"] == ["history/d01-0", "history/d02-0", "history/d03-0"]  # most-run first
    assert days["session"] == {"catalog": "shop", "schema": "main"}
    status = next(t for t in q["templates"] if t["queries"] == 2)
    assert status["runs"] == 51 and status["witnessed"] == ["history/f-001", "history/o-1"]
    assert [t["runs"] for t in q["templates"]] == sorted((t["runs"] for t in q["templates"]), reverse=True)
    assert q["summary"]["not_witnessed"] == 7
    ids = {i["id"] for i in q["items"]}
    assert len(ids) == 3 + 2 + 1 and "history/d04-0" not in ids
    assert all(i["l0"] == "guaranteed" for i in q["items"]), q["items"]


def test_observed_numbers_in_items_and_templates(planned):
    q = planned.plan["queries"]
    f = next(i for i in q["items"] if i["id"] == "history/f-001")
    assert f["runs"] == 50
    assert f["observed"]["result_rows"] == {"runs": 50, "min": 1, "max": 50, "mean": "51/2"}
    days = next(t for t in q["templates"] if t["queries"] == 10)
    # result rows over the 19 runs of the 10 day variants: day d returned d * 10 rows, DAY_RUNS[d] times
    total = sum(d * 10 * n for d, n in DAY_RUNS.items())
    assert total == 710
    assert days["observed"]["result_rows"] == {"runs": 19, "min": 10, "max": 100, "mean": "710/19"}


def test_witness_variants_option(workload):
    q = plan(workload, seed=5, size="10MB", witness_variants=1).plan["queries"]
    days = next(t for t in q["templates"] if t["queries"] == 10)
    assert days["witnessed"] == ["history/d01-0"] and q["summary"]["not_witnessed"] == 9 + 1
    with pytest.raises(ValueError, match="witness_variants"):
        plan(workload, seed=5, size="10MB", witness_variants=0)


def test_history_order_does_not_change_the_plan(tmp_path, planned):
    rows = _history()
    random.Random(7).shuffle(rows)
    shuffled = plan(Workload.from_bundle(_bundle(tmp_path / "shuffled", rows)), seed=5, size="10MB")
    assert shuffled.to_json() == planned.to_json()


def test_verify_runs_the_witnessed_variants(workload, planned):
    pytest.importorskip("duckdb")
    r = verify(planned, workload)
    assert r.ok and len(r.results) == 6 and all("error" not in x for x in r.results)


def test_plain_sql_has_no_history_fields(tmp_path):
    ddl = tmp_path / "ddl.sql"
    ddl.write_text(";\n".join(sql for *_, sql in DDL))
    q = tmp_path / "q.sql"
    q.write_text(f"{STATUS_F};\n{STATUS_F};\n{STATUS_O}")
    p = plan(Workload.from_sql("duckdb", [ddl], [q]), seed=5, size="10MB").plan
    assert "templates" not in p["queries"] and "not_witnessed" not in p["queries"]["summary"]
    assert all("runs" not in i and "observed" not in i for i in p["queries"]["items"])
    assert len(p["queries"]["items"]) == 3  # plain SQL is never grouped
    assert {e["value"]: e["queries"] for e in p["literal_registry"]["values"]["orders.o_status"]} == {"F": 2, "O": 1}
