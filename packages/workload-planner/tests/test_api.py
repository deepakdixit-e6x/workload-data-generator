"""Planner API: Workload from plain SQL and from an extractor bundle, plan() arguments, verify()."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
import sqlglot

from workload_models.bundle import (
    BundleManifest,
    DdlRecord,
    ExtractedWorkloadBundle,
    QueryRecord,
    Request,
    StepResult,
)
from workload_models.bundle_io import sha256, write_rows
from workload_planner import PlanningError, Workload, plan, verify

BENCH = Path(__file__).resolve().parents[3] / "benchmarks"
TPCH_DDL = BENCH / "tpch/dss.ddl"
TPCH_QUERIES = sorted((BENCH / "tpch/queries").glob("*.sql"))
TPCH_COUNTS = json.loads((BENCH / "tpch/row_counts_sf1.json").read_text())

# history rows besides the 22 TPC-H queries: (sql, status, expected fate)
NOISE = [
    ("SHOW TABLES", "succeeded"),  # not a query
    ("INSERT INTO nation SELECT * FROM nation", "succeeded"),  # not a query
    ("SELECT 1", "succeeded"),  # reads no table
    ("SELECT table_name FROM information_schema.tables", "succeeded"),  # reads no table of the schema
    ("SELECT * FROM lineitem WHERE l_quantity >", "succeeded"),  # truncated: does not parse
    ("SELECT count(*) FROM orders", "failed"),
    ("SELECT count(*) FROM customer", "cancelled"),
]


def _history_row(qid: str | None, sql: str, status: str = "succeeded") -> list:
    return [qid, sql, "tpch", "main", status, "2026-11-30T10:00:00Z", "12", "1", "10", None]


def _write_bundle(folder: Path, history: list[list] | None) -> ExtractedWorkloadBundle:
    folder.mkdir()
    ddl = [
        ["tpch", "main", s.this.name.lower(), "table", s.sql("duckdb")]
        for s in sqlglot.parse(TPCH_DDL.read_text(), read="duckdb")
        if s is not None
    ]
    steps = [
        StepResult(name="ddl", output="ddl.jsonl", status="ok", rows=write_rows(folder / "ddl.jsonl", DdlRecord, ddl))
    ]
    files = ["ddl.jsonl"]
    if history is None:
        steps.append(
            StepResult(name="query_history", output="query_history.jsonl", status="unavailable", note="no history")
        )
    else:
        n = write_rows(folder / "query_history.jsonl", QueryRecord, history)
        steps.append(StepResult(name="query_history", output="query_history.jsonl", status="ok", rows=n))
        files.append("query_history.jsonl")
    manifest = BundleManifest(
        option="connection",
        engine="duckdb",
        engine_version="1.4.0",
        extractor_version="0.1.0",
        template_version="t",
        extraction_started_at=None,
        extraction_finished_at=datetime(2026, 12, 1, tzinfo=UTC),
        target="tpch",
        user=None,
        role=None,
        request=Request(),
        resolved_tables=len(ddl),
        resolved_views=0,
        steps=steps,
        literal_policy="no_values",
        files={f: sha256(folder / f) for f in files},
    )
    (folder / "manifest.json").write_text(manifest.model_dump_json(by_alias=True), encoding="utf-8")
    return ExtractedWorkloadBundle.open(folder)


@pytest.fixture
def history_bundle(tmp_path: Path) -> ExtractedWorkloadBundle:
    rows = [_history_row(f"{q.stem.lower()}-a", q.read_text()) for q in TPCH_QUERIES]
    first = TPCH_QUERIES[0].read_text()
    rows += [_history_row("q01-c", first), _history_row("q01-b", first)]  # same text, ran 3 times
    rows += [_history_row(f"noise-{i}", sql, status) for i, (sql, status) in enumerate(NOISE)]
    return _write_bundle(tmp_path / "bundle", rows)


def test_from_bundle_reads_history_and_collapses_repeats(history_bundle):
    w = Workload.from_bundle(history_bundle)
    assert w.dialect == "duckdb" and len(w.ddl) == 8
    by_id = {q.id: q for q in w.queries}
    assert by_id["history/q01-a"].runs == 3  # named after the smallest id of the repeats
    assert by_id["history/q01-a"].session_schema == "main"
    assert len(w.queries) == 22 + 5  # failed and cancelled left out
    assert all(q.from_history for q in w.queries)
    assert ("workload.history_status", "1 cancelled queries in the history left out") in w.notes
    assert ("workload.history_status", "1 failed queries in the history left out") in w.notes


def test_history_plan_matches_plain_sql_plan(history_bundle):
    """The 22 TPC-H queries from the history plan like the same queries from .sql files; the noise is
    left out and counted."""
    from_history = plan(Workload.from_bundle(history_bundle), seed=42, size="1GB", row_counts=TPCH_COUNTS)
    from_files = plan(
        Workload.from_sql("duckdb", [TPCH_DDL], TPCH_QUERIES), seed=42, size="1GB", row_counts=TPCH_COUNTS
    )
    ids = sorted(q["id"] for q in from_history.plan["queries"]["items"])
    assert ids == sorted(f"history/{q.stem.lower()}-a" for q in TPCH_QUERIES)
    assert from_history.plan["queries"]["summary"] == from_files.plan["queries"]["summary"]
    classes = lambda p: {t["name"]: t["class"] for t in p.plan["tables"]}  # noqa: E731
    assert classes(from_history) == classes(from_files)
    codes = [d["code"] for d in from_history.diagnostics]
    assert "workload.parse_error" in codes  # the truncated query
    messages = {d["code"]: d["message"] for d in from_history.diagnostics}
    assert messages["workload.history_not_query"].startswith("2 statements")
    assert messages["workload.history_no_table"].startswith("2 queries")


def test_plain_sql_is_added_to_the_history(history_bundle, tmp_path):
    extra = tmp_path / "extra.sql"
    extra.write_text("SELECT n_name FROM nation WHERE n_regionkey = 3")
    w = Workload.from_bundle(history_bundle, extra_queries=[extra])
    assert w.queries[-1].id == "extra.sql" and not w.queries[-1].from_history
    ids = {q["id"] for q in plan(w, seed=42, size="1GB").plan["queries"]["items"]}
    assert "extra.sql" in ids and "history/q01-a" in ids


def test_plain_sql_statements_are_kept_as_before(tmp_path):
    """Non-query statements in plain SQL stay in the plan (marked), as they always were; only
    history statements are filtered."""
    q = tmp_path / "q.sql"
    q.write_text("SHOW TABLES; SELECT 1")
    ids = {
        x["id"] for x in plan(Workload.from_sql("duckdb", [TPCH_DDL], [q]), seed=1, size="1MB").plan["queries"]["items"]
    }
    assert ids == {"q.sql#1", "q.sql#2"}


def test_bundle_without_history_plans_from_ddl(tmp_path):
    b = _write_bundle(tmp_path / "bundle", None)
    w = Workload.from_bundle(b)
    assert w.queries == ()
    p = plan(w, seed=42, size="1GB")
    assert len(p.plan["tables"]) == 8
    notes = [d for d in p.diagnostics if d["code"] == "workload.no_history"]
    assert notes and "unavailable: no history" in notes[0]["message"]


def test_verify_runs_the_planned_history_queries(history_bundle):
    pytest.importorskip("duckdb")
    w = Workload.from_bundle(history_bundle)
    p = plan(w, seed=42, size="1GB", row_counts=TPCH_COUNTS)
    r = verify(p, w)
    assert r.ok and len(r.results) == 22
    assert verify(json.loads(p.to_json()), w).results == r.results  # a plan read back from plan.json


def test_plan_is_deterministic_and_reports(history_bundle):
    w = Workload.from_bundle(history_bundle)
    a, b = (plan(w, seed=7, scale_factor="0.5") for _ in range(2))
    assert a.to_json() == b.to_json()
    assert a.report().startswith("#")


@pytest.mark.parametrize(
    "kwargs,message",
    [
        ({"seed": -1, "size": "1GB"}, "seed"),
        ({"seed": True, "size": "1GB"}, "seed"),
        ({"seed": 1}, "give size or scale_factor"),
        ({"seed": 1, "size": "1GB", "scale_factor": 1}, "not both"),
        ({"seed": 1, "size": "ten"}, "invalid size"),
        ({"seed": 1, "scale_factor": 0.5}, "invalid scale factor"),
        ({"seed": 1, "row_counts": {"nation": 0}}, "positive integer"),
        ({"seed": 1, "row_counts": {"nation": {"rows": 25, "mode": "exact"}}}, "fixed or reference"),
        ({"seed": 1, "size": "1GB", "chunk_size": "0"}, "positive whole number"),
    ],
)
def test_bad_arguments(kwargs, message):
    w = Workload.from_sql("duckdb", [TPCH_DDL])
    with pytest.raises(ValueError, match=message):
        plan(w, **kwargs)


def test_unknown_table_in_row_counts_is_a_planning_error():
    with pytest.raises(PlanningError) as e:
        plan(Workload.from_sql("duckdb", [TPCH_DDL]), seed=1, row_counts={"nope": 5})
    assert any(d["code"] == "input.unknown_table" for d in e.value.diags.items)


def test_verify_stays_the_function_after_a_call():
    """The first verify() imports the verify subpackage; that must not replace the function."""
    import workload_planner

    w = Workload("duckdb", ddl=(("t.sql", "CREATE TABLE t (id INT PRIMARY KEY)"),), queries=())
    workload_planner.verify(plan(w, seed=1, size="10KB"), w)
    assert callable(workload_planner.verify)
    from workload_planner.verify import run  # noqa: F401

    assert callable(workload_planner.verify)
