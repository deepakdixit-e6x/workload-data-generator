"""Column statistics in planning: null fractions, distinct counts and string lengths always; value
ranges and frequent values only when the bundle allows value-bearing statistics."""

from __future__ import annotations

from fractions import Fraction
from pathlib import Path

import pytest

from workload_models.bundle import ExtractedWorkloadBundle
from workload_planner import Workload, plan, verify

duckdb = pytest.importorskip("duckdb")
extract = pytest.importorskip("workload_extractor.extract")

SEGMENTS = ["AUTO", "BUILDING", "FURNITURE", "HOUSEHOLD", "MACHINERY"]


@pytest.fixture(scope="module")
def database(tmp_path_factory) -> Path:
    db = tmp_path_factory.mktemp("db") / "shop.duckdb"
    con = duckdb.connect(str(db))
    con.execute("""
        CREATE TABLE customer (c_id INTEGER PRIMARY KEY, c_segment VARCHAR, c_note VARCHAR, c_age INTEGER,
                               c_code VARCHAR NOT NULL);
        CREATE TABLE orders (o_id INTEGER PRIMARY KEY, o_cust INTEGER REFERENCES customer (c_id),
                             o_status VARCHAR, o_total DECIMAL(10, 2));
    """)
    con.execute(f"""
        INSERT INTO customer
        SELECT i, {SEGMENTS!r}[1 + i % 5], CASE WHEN i % 4 = 0 THEN NULL ELSE 'note ' || i END,
               18 + i % 73, 'C' || i
        FROM range(200) t(i)
    """)
    con.execute("""
        INSERT INTO orders
        SELECT i, CASE WHEN i % 10 = 0 THEN NULL ELSE i % 200 END,
               CASE WHEN i % 10 < 7 THEN 'F' WHEN i % 10 < 9 THEN 'O' ELSE 'P' END, (i * 37 % 100000) / 100
        FROM range(1000) t(i)
    """)
    con.close()
    return db


def _workload(database: Path, tmp_path: Path, values: bool) -> Workload:
    out = tmp_path / ("values" if values else "plain")
    extract.run("duckdb", url=f"duckdb:///{database}", schemas=["main"], out_dir=out, stats=True, stats_values=values)
    q = tmp_path / "q.sql"
    q.write_text("SELECT count(*) FROM orders JOIN customer ON o_cust = c_id WHERE c_segment = 'AUTO';\n")
    return Workload.from_bundle(ExtractedWorkloadBundle.open(out), extra_queries=[q])


def _cols(p) -> dict[tuple[str, str], dict]:
    return {(t["name"], c["name"]): c for t in p.plan["tables"] for c in t["columns"]}


def test_value_free_statistics(database, tmp_path):
    w = _workload(database, tmp_path, values=False)
    assert w.column_stats and not w.stats_values
    p = plan(w, seed=1, size="1MB")
    c = _cols(p)
    assert c[("orders", "o_cust")]["null_fraction"] == "1/10"  # a joined foreign key keeps its real nulls
    assert c[("customer", "c_note")]["null_fraction"] == "1/4"
    assert c[("customer", "c_note")]["stats_sources"]["null_fraction"] == "column_stats"
    assert c[("customer", "c_id")]["null_fraction"] == "0" and "stats_sources" not in c[("customer", "c_id")]
    assert c[("customer", "c_code")]["null_fraction"] == "0"  # NOT NULL in the DDL
    status = c[("orders", "o_status")]["generator"]
    assert status["kind"] == "string" and status["distinct"] == 3 and status["length"] == {"min": 1, "max": 1}
    seg = c[("customer", "c_segment")]["generator"]
    assert seg["kind"] == "mixture" and seg["background"]["distinct"] == 5  # literal 'AUTO' kept
    assert seg["background"]["length"]["max"] == 9  # FURNITURE, MACHINERY
    age = c[("customer", "c_age")]["generator"]
    assert 60 <= age["distinct"] <= 85 and (age["min"], age["max"]) != (18, 90)  # no range without values
    assert "distinct" not in c[("orders", "o_total")]["generator"]  # nearly unique: domain kept
    assert all(i["l0"] == "guaranteed" for i in p.plan["queries"]["items"])
    assert verify(p, w).ok


def test_value_bearing_statistics_need_the_opt_in(database, tmp_path):
    w = _workload(database, tmp_path, values=True)
    assert w.stats_values
    c = _cols(plan(w, seed=1, size="1MB"))
    age = c[("customer", "c_age")]
    assert age["generator"]["kind"] == "mixture"  # its 20 most frequent values, then the range
    assert (age["generator"]["background"]["min"], age["generator"]["background"]["max"]) == (18, 90)
    assert age["stats_sources"]["range"] == "column_stats"
    status = c[("orders", "o_status")]["generator"]
    assert status["kind"] == "mixture"  # no workload literals: frequent values at their share
    shares = {e["value"]: Fraction(e["weight"]) for e in status["entries"]}
    assert shares == {"F": Fraction(7, 10), "O": Fraction(2, 10), "P": Fraction(1, 10)}
    seg = c[("customer", "c_segment")]["generator"]
    assert [e["value"] for e in seg["entries"]] == ["AUTO"]  # workload literals win over frequent values


def test_statistics_for_unknown_columns_are_reported(tmp_path):
    ddl = tmp_path / "ddl.sql"
    ddl.write_text("CREATE TABLE t (a INTEGER, B VARCHAR)")
    from dataclasses import replace

    w = replace(
        Workload.from_sql("duckdb", [ddl]),
        column_stats=(
            (None, None, "t", "a", "rows_examined", "10"),
            (None, None, "t", "a", "null_count", "5"),
            (None, None, "t", "b", "rows_examined", "10"),  # matched without case
            (None, None, "t", "b", "null_count", "1"),
            (None, None, "t", "gone", "null_count", "1"),
            (None, None, "u", "x", "null_count", "1"),
        ),
    )
    p = plan(w, seed=1, size="1MB")
    c = _cols(p)
    assert c[("t", "a")]["null_fraction"] == "1/2" and c[("t", "b")]["null_fraction"] == "1/10"
    d = next(x for x in p.diagnostics if x["code"] == "stats.column_skipped")
    assert d["context"]["columns"] == ["t.gone", "u.x"]
