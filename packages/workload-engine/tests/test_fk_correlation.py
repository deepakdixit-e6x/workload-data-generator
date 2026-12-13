"""Join result sizes through a skewed foreign key (mixture by_tier, plan format 1.5): when history
shows a filtered parent group with more (or fewer) children than its share of parents, the solver
gives the parent column's literal a weight per tier, so both the parent-only and the joined result
sizes hold on the generated data."""

from __future__ import annotations

import hashlib
from fractions import Fraction
from pathlib import Path

import pytest

from workload_engine import generate
from workload_planner import Query, Workload, plan, verify, verify_data
from workload_planner.workload import Observed

pytest.importorskip("duckdb")

DDL = """CREATE TABLE customer (c_id INTEGER PRIMARY KEY, c_segment VARCHAR(10), c_code VARCHAR(6));
CREATE TABLE orders (o_id INTEGER PRIMARY KEY, o_cust INTEGER REFERENCES customer (c_id), o_status VARCHAR(1));"""
COUNTS = {"customer": 20000, "orders": 100000}
SEG = "SELECT c_id FROM customer WHERE c_segment = 'ENT'"
SEG_ORDERS = "SELECT o_id FROM orders JOIN customer ON o_cust = c_id WHERE c_segment = 'ENT'"
CODE = "SELECT c_id FROM customer WHERE c_code = 'ZZ'"
CODE_ORDERS = "SELECT o_id FROM orders JOIN customer ON o_cust = c_id WHERE c_code = 'ZZ'"


def _workload(cases: dict) -> Workload:
    qs = tuple(
        Query(i, q, from_history=True, observed=(Observed("result_rows", 1, n, n, n),)) for i, (q, n) in cases.items()
    )
    return Workload("duckdb", ddl=(("d.sql", DDL),), queries=qs)


def _gen(p, column: str) -> dict:
    return next(c["generator"] for t in p.plan["tables"] for c in t["columns"] if c["name"] == column)


def _abs_errors(p, w, out: Path) -> list[float]:
    generate(p, out)
    r = verify_data(p, w, out)
    assert r.ok
    return [t["abs_log_ratio"] for t in r.cardinality["templates"]]


def test_busier_parents_meet_both_targets(tmp_path):
    # ENT: 5% of customers, 30% of orders
    w = _workload({"seg": (SEG, 1000), "seg_orders": (SEG_ORDERS, 30000)})
    p = plan(w, seed=3, size="2MB", row_counts=COUNTS)
    g = _gen(p, "c_segment")
    assert g["by_tier"]["relationship"] == "orders(o_cust)->customer(c_id)"
    assert p.plan["queries"]["solver"]["columns_correlated"] == ["customer.c_segment"]
    errs = _abs_errors(p, w, tmp_path)
    assert len(errs) == 2 and max(errs) <= 0.1, errs


def test_quieter_parents_meet_both_targets(tmp_path):
    # ZZ: 10% of customers, 7% of orders (the coldest tier, 90% of customers, has half the orders:
    # a group of 10% can go down to about 5.6%)
    w = _workload({"code": (CODE, 2000), "code_orders": (CODE_ORDERS, 7000)})
    p = plan(w, seed=3, size="2MB", row_counts=COUNTS)
    weights = _gen(p, "c_code")["by_tier"]["weights"]
    hot, cold = (Fraction(r[0]) for r in (weights[0], weights[-1]))
    assert hot < Fraction(1, 10) < cold  # ZZ leans to the quiet tier
    errs = _abs_errors(p, w, tmp_path)
    assert max(errs) <= 0.1, errs


def test_joined_target_alone_moves_the_parent_share(tmp_path):
    # no parent-only target: the joined filter moves the literal's parent share as before, and
    # no lean is needed (no by_tier)
    w = _workload({"seg_orders": (SEG_ORDERS, 40000)})
    p = plan(w, seed=3, size="2MB", row_counts=COUNTS)
    assert "by_tier" not in _gen(p, "c_segment")
    (err,) = _abs_errors(p, w, tmp_path)
    assert err <= 0.1


def test_out_of_reach_target_is_a_compromise(tmp_path):
    # 5% of customers cannot hold 40% of orders under the default tiers (at most about a third):
    # the busiest tier is all ENT and the next takes the rest of the 5%
    w = _workload({"seg": (SEG, 1000), "seg_orders": (SEG_ORDERS, 40000)})
    p = plan(w, seed=3, size="2MB", row_counts=COUNTS)
    weights = _gen(p, "c_segment")["by_tier"]["weights"]
    assert weights[0] == ["1"] and weights[-1] == ["0"]
    errs = _abs_errors(p, w, tmp_path)
    assert max(errs) <= 0.693147, errs  # within the acceptance threshold (a factor of 2)


def test_contradictory_targets_warn_without_failing(tmp_path):
    w = _workload({"seg": (SEG, 1000), "seg_orders": (SEG_ORDERS, 95000)})
    p = plan(w, seed=3, size="2MB", row_counts=COUNTS)
    generate(p, tmp_path)
    r = verify_data(p, w, tmp_path)
    assert r.ok
    assert "warn" in {t["acceptance"] for t in r.cardinality["templates"]}


def test_uniform_foreign_keys_are_not_correlated(tmp_path):
    w = _workload({"seg": (SEG, 1000), "seg_orders": (SEG_ORDERS, 30000)})
    p = plan(w, seed=3, size="2MB", row_counts=COUNTS, fk_skew="uniform")
    assert "by_tier" not in _gen(p, "c_segment")
    assert "columns_correlated" not in p.plan["queries"]["solver"]


def test_plain_sql_has_no_by_tier():
    p = plan(Workload("duckdb", ddl=(("d.sql", DDL),), queries=(Query("q", SEG_ORDERS),)), seed=3, size="2MB")
    assert all("by_tier" not in c["generator"] for t in p.plan["tables"] for c in t["columns"])


def test_witness_rows_and_thread_counts(tmp_path):
    w = _workload({"seg": (SEG, 1000), "seg_orders": (SEG_ORDERS, 30000)})
    p = plan(w, seed=3, size="2MB", row_counts=COUNTS)
    assert verify(p, w).ok  # witness rows still give every guaranteed query rows
    a, b = tmp_path / "a", tmp_path / "b"
    generate(p, a, threads=1)
    generate(p, b, threads=4)
    files = sorted(x.relative_to(a) for x in a.rglob("*.csv"))
    assert files
    for f in files:
        assert hashlib.sha256((a / f).read_bytes()).digest() == hashlib.sha256((b / f).read_bytes()).digest()
