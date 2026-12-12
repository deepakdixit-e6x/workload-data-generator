"""Result sizes (L1) on generated data: history targets set by the solver hold on the full data,
and verify_data reports actual against target rows with the median absolute log-ratio error."""

from __future__ import annotations

import pytest

from workload_engine import generate
from workload_planner import Query, Workload, plan, verify_data
from workload_planner.workload import Observed

pytest.importorskip("duckdb")

DDL = """CREATE TABLE customer (c_id INTEGER PRIMARY KEY, c_segment VARCHAR(10));
CREATE TABLE orders (o_id INTEGER PRIMARY KEY, o_cust INTEGER REFERENCES customer (c_id), o_status VARCHAR(1),
  o_total DECIMAL(10,2), o_date DATE);"""
COUNTS = {"customer": 20000, "orders": 100000}  # the customer's row counts
HISTORY = [  # (id, query, result rows at the customer)
    ("status", "SELECT o_id FROM orders WHERE o_status = 'F'", 10000),  # 10%
    ("total", "SELECT o_id FROM orders WHERE o_total > 500", 25000),  # 25%
    ("segment", "SELECT o_id FROM orders JOIN customer ON o_cust = c_id WHERE c_segment = 'AUTO'", 20000),
    ("quarter", "SELECT o_id FROM orders WHERE o_date >= DATE '2020-01-01' AND o_date < DATE '2020-04-01'", 3000),
    ("both", "SELECT o_id, o_total FROM orders WHERE o_status = 'F' AND o_total > 500", 2500),
    ("count", "SELECT count(*) FROM orders WHERE o_status = 'F'", 1),  # not modeled: an aggregate
]


def test_history_result_sizes_hold_on_generated_data(tmp_path):
    w = Workload(
        "duckdb",
        ddl=(("d.sql", DDL),),
        queries=tuple(
            Query(i, q, from_history=True, observed=(Observed("result_rows", 1, n, n, n),)) for i, q, n in HISTORY
        ),
    )
    p = plan(w, seed=3, size="2MB", row_counts=COUNTS)
    generate(p, tmp_path)
    r = verify_data(p, w, tmp_path)
    assert r.ok
    card = r.cardinality
    assert len(card["templates"]) == 5  # the aggregate is not modeled, so not reported
    for t in card["templates"]:
        assert t["status"] == "solved"
        assert t["abs_log_ratio"] < 0.15, t  # within about 15% on a few thousand rows
    assert card["median_abs_log_ratio"] < 0.1
