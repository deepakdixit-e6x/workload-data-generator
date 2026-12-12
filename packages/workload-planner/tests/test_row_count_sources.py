"""Reference row counts by source: given row_counts, then table statistics, then estimates from
full scans in the history, then sizing defaults."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from workload_models.bundle import (
    BundleManifest,
    DdlRecord,
    ExtractedWorkloadBundle,
    QueryRecord,
    Request,
    StepResult,
    TableStat,
)
from workload_models.bundle_io import sha256, write_rows
from workload_planner import Workload, plan

DDL = [
    ["shop", "main", "region", "CREATE TABLE region (r_id INTEGER PRIMARY KEY, r_name VARCHAR)"],
    [
        "shop",
        "main",
        "customer",
        "CREATE TABLE customer (c_id INTEGER PRIMARY KEY, c_region INTEGER REFERENCES region (r_id))",
    ],
    [
        "shop",
        "main",
        "orders",
        "CREATE TABLE orders (o_id INTEGER PRIMARY KEY, o_cust INTEGER REFERENCES customer (c_id))",
    ],
    [
        "shop",
        "main",
        "lineitem",
        "CREATE TABLE lineitem (l_id INTEGER PRIMARY KEY, l_order INTEGER REFERENCES orders (o_id))",
    ],
    ["shop", "other", "notes", "CREATE TABLE notes (n_id INTEGER PRIMARY KEY)"],
]


def _q(qid: str, sql: str, scanned: str | None) -> list:
    return [qid, sql, "shop", "main", "succeeded", None, None, None, scanned, None]


HISTORY = [
    _q("a1", "SELECT count(*) FROM lineitem", "6000000"),  # full scan: lineitem has 6,000,000 rows
    _q("a2", "SELECT count(*) FROM lineitem", "6000123"),  # a later run read more: the most is used
    _q("b1", "SELECT * FROM orders WHERE o_id = 3", "1"),  # filtered: not a table size
    _q("c1", "SELECT o_id FROM orders LIMIT 10", "10"),  # limited: not a table size
    _q("d1", "SELECT c_id FROM customer", "150000"),  # full scan, but table statistics win
    _q("e1", "SELECT count(*) FROM orders JOIN customer ON o_cust = c_id", "1650000"),  # join: not used
]


def _bundle(folder: Path, stats: list[list] | None, history: list[list] | None) -> ExtractedWorkloadBundle:
    folder.mkdir()
    files, steps = ["ddl.jsonl"], []
    steps.append(
        StepResult(
            name="ddl",
            output="ddl.jsonl",
            status="ok",
            rows=write_rows(folder / "ddl.jsonl", DdlRecord, [[c, s, n, "table", q] for c, s, n, q in DDL]),
        )
    )
    if history is not None:
        n = write_rows(folder / "query_history.jsonl", QueryRecord, history)
        steps.append(StepResult(name="query_history", output="query_history.jsonl", status="ok", rows=n))
        files.append("query_history.jsonl")
    if stats is not None:
        n = write_rows(folder / "table_stats.csv", TableStat, stats)
        steps.append(StepResult(name="table_stats", output="table_stats.csv", status="ok", rows=n))
        files.append("table_stats.csv")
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
        request=Request(stats=stats is not None),
        resolved_tables=len(DDL),
        resolved_views=0,
        steps=steps,
        literal_policy="no_values",
        files={f: sha256(folder / f) for f in files},
    )
    (folder / "manifest.json").write_text(manifest.model_dump_json(by_alias=True), encoding="utf-8")
    return ExtractedWorkloadBundle.open(folder)


STATS = [
    ["shop", "main", "customer", "row_count", "150000", "engine_statistics"],
    ["shop", "main", "region", "row_count", "5", "engine_statistics"],
    ["shop", "main", "region", "size_bytes", "4096", "metadata"],  # not a row count
    ["shop", "main", "gone", "row_count", "9", "engine_statistics"],  # not in the DDL
    ["shop", "other", "notes", "row_count", "0", "engine_statistics"],  # empty table
]


def _tables(p) -> dict[str, tuple[int, str]]:
    return {t["name"]: (t["reference_rows"], t["reference_rows_source"]) for t in p.plan["tables"]}


def test_sources_by_precedence(tmp_path):
    w = Workload.from_bundle(_bundle(tmp_path / "b", STATS, HISTORY))
    p = plan(w, seed=1, size="1GB", row_counts={"orders": 1_500_000})
    t = _tables(p)
    assert t["orders"] == (1_500_000, "given")  # given beats the history and everything else
    assert t["customer"] == (150_000, "table_stats")  # statistics beat the history estimate
    assert t["region"] == (5, "table_stats")
    assert t["lineitem"] == (6_000_123, "history_estimate")  # most rows any full scan read
    assert t["notes"] == (1, "table_stats")  # 0 rows reported, at least 1 planned
    codes = {d["code"]: d for d in p.diagnostics}
    assert "gone is not in the DDL" in codes["sizing.table_stats_skipped"]["message"]
    assert "using 1" in codes["sizing.table_stats_empty"]["message"]
    assert codes["sizing.reference_sources"]["message"] == (
        "reference rows: 1 given, 3 table_stats, 1 history_estimate"
    )
    assert "sizing.default_reference_rows" not in codes
    assert "Reference rows from: 1 given, 3 table statistics, 1 history estimates" in p.report()


def test_real_counts_set_the_ratios(tmp_path):
    """With counts from statistics and history, table sizes keep the customer's ratios."""
    p = plan(Workload.from_bundle(_bundle(tmp_path / "b", STATS, HISTORY)), seed=1, size="10GB")
    rows = {t["name"]: t["rows"] for t in p.plan["tables"]}
    assert rows["region"] == 5  # fewer than 1000 rows: a fixed table
    assert rows["lineitem"] > rows["customer"]  # 6,000,123 vs 150,000 reference rows


def test_tables_left_on_defaults_are_named(tmp_path):
    p = plan(Workload.from_bundle(_bundle(tmp_path / "b", STATS[:2], None)), seed=1, size="1GB")
    t = _tables(p)
    assert t["orders"][1] == t["lineitem"][1] == t["notes"][1] == "default"
    warn = next(d for d in p.diagnostics if d["code"] == "sizing.default_reference_rows")
    assert warn["context"]["tables"] == ["lineitem", "notes", "orders"]


def test_ambiguous_statistics_table_is_skipped(tmp_path):
    ddl = tmp_path / "ddl.sql"
    ddl.write_text("CREATE TABLE a.t (x INTEGER); CREATE TABLE b.t (x INTEGER); CREATE TABLE f (y INTEGER);")
    w = Workload.from_sql("duckdb", [ddl])
    from dataclasses import replace

    from workload_planner.workload import TableCount

    w = replace(w, table_counts=(TableCount(None, None, "t", 50), TableCount(None, "a", "t", 70)))
    p = plan(w, seed=1, size="1MB")
    assert _tables(p)["a.t"] == (70, "table_stats")
    assert _tables(p)["b.t"][1] == "default"
    skipped = next(d for d in p.diagnostics if d["code"] == "sizing.table_stats_skipped")
    assert "could mean a.t, b.t" in skipped["message"]


def test_plain_sql_uses_given_or_defaults(tmp_path):
    ddl = tmp_path / "ddl.sql"
    ddl.write_text(";".join(sql for *_, sql in DDL[:4]))
    p = plan(Workload.from_sql("duckdb", [ddl]), seed=1, size="1GB", row_counts={"region": 5})
    assert {s for _, s in _tables(p).values()} == {"given", "default"}
    assert not any(d["code"] == "sizing.reference_sources" for d in p.diagnostics)


def test_history_estimate_needs_a_full_scan(tmp_path):
    w = Workload.from_bundle(_bundle(tmp_path / "b", None, HISTORY))
    t = _tables(plan(w, seed=1, size="1GB"))
    assert t["orders"][1] == "default"  # its history is filtered, limited or joined
    assert t["customer"] == (150_000, "history_estimate")


@pytest.mark.parametrize("bad", ["n/a", "-5", ""])
def test_non_numeric_statistics_are_ignored(tmp_path, bad):
    stats = [["shop", "main", "customer", "row_count", bad, "engine_statistics"]]
    w = Workload.from_bundle(_bundle(tmp_path / "b", stats, None))
    assert w.table_counts == ()
