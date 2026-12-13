"""Result-size targets of OR, IN, NOT and string-range filters hold on generated data, and
verify_data reports pass / warn against the acceptance threshold (|ln ratio| <= ln 2)."""

from __future__ import annotations

import pytest

from workload_engine import generate
from workload_planner import Query, Workload, plan, verify_data
from workload_planner.verify.data import ACCEPT_ABS_LOG_RATIO
from workload_planner.workload import Observed

pytest.importorskip("duckdb")

DDL = """CREATE TABLE customer (c_id INTEGER PRIMARY KEY, c_segment VARCHAR(10));
CREATE TABLE orders (o_id INTEGER PRIMARY KEY, o_cust INTEGER REFERENCES customer (c_id), o_status VARCHAR(1),
  o_total DECIMAL(10,2), o_date DATE);"""
COUNTS = {"customer": 20000, "orders": 100000}
CASES = {  # id: (query, result rows at the customer)
    "or_one_column": ("SELECT o_id FROM orders WHERE o_status = 'F' OR o_status = 'O'", 30000),
    "or_two_columns": ("SELECT o_id FROM orders WHERE o_status = 'F' OR o_total > 500", 40000),
    "in_list": ("SELECT o_id FROM orders WHERE o_status IN ('F', 'O', 'P')", 45000),
    "not_equal": ("SELECT o_id FROM orders WHERE o_status <> 'F'", 80000),
    "not_in": ("SELECT o_id FROM orders WHERE o_status NOT IN ('F', 'O')", 70000),
    "string_range_and_literal": (
        "SELECT o_id FROM orders JOIN customer ON o_cust = c_id WHERE c_segment >= 'M' AND o_status = 'F'",
        4000,
    ),
}


def _workload(cases: dict) -> Workload:
    qs = tuple(
        Query(i, q, from_history=True, observed=(Observed("result_rows", 1, n, n, n),)) for i, (q, n) in cases.items()
    )
    return Workload("duckdb", ddl=(("d.sql", DDL),), queries=qs)


@pytest.mark.parametrize("case", sorted(CASES))
def test_target_holds_on_generated_data(tmp_path, case):
    w = _workload({case: CASES[case]})
    p = plan(w, seed=3, size="2MB", row_counts=COUNTS)
    rr = p.plan["queries"]["templates"][0]["cardinality"]["result_rows"]
    assert rr["status"] == "solved", rr
    generate(p, tmp_path)
    r = verify_data(p, w, tmp_path)
    assert r.ok
    (t,) = r.cardinality["templates"]
    assert t["abs_log_ratio"] <= 0.1, t  # within ~10% of the target on the full data
    assert t["acceptance"] == "pass" and r.cardinality["acceptance"] == "pass"


def test_acceptance_warns_without_failing_the_run(tmp_path):
    # contradictory targets: F on 10% of orders, and not-F on only 20%: one weight cannot do both
    cases = {
        "f": ("SELECT o_id FROM orders WHERE o_status = 'F'", 10000),
        "not_f": ("SELECT o_id FROM orders WHERE o_status <> 'F'", 20000),
    }
    w = _workload(cases)
    p = plan(w, seed=3, size="2MB", row_counts=COUNTS)
    generate(p, tmp_path)
    r = verify_data(p, w, tmp_path)
    assert r.ok  # result sizes never fail the run
    card = r.cardinality
    assert card["threshold_abs_log_ratio"] == ACCEPT_ABS_LOG_RATIO == 0.693147
    assert {t["acceptance"] for t in card["templates"]} == {"pass", "warn"}
    assert card["acceptance"] in ("pass", "warn") and card["median_abs_log_ratio"] is not None
