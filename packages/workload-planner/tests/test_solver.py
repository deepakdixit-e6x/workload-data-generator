"""Result-size solver (L1): history result rows become literal weights and domain bounds, exactly
and deterministically; conflicting targets get a reported compromise; without targets nothing
changes."""

from __future__ import annotations

import json
from fractions import Fraction

import pytest

from workload_planner import Query, Workload, plan
from workload_planner.plan.solver import coverage, root, solve_upper
from workload_planner.workload import Observed

DDL = """CREATE TABLE customer (c_id INTEGER PRIMARY KEY, c_segment VARCHAR(10));
CREATE TABLE orders (o_id INTEGER PRIMARY KEY, o_cust INTEGER REFERENCES customer (c_id), o_status VARCHAR(1),
  o_total DECIMAL(10,2), o_date DATE);
CREATE TABLE date_dim (d_date_sk INTEGER PRIMARY KEY, d_date DATE, d_year INTEGER);
CREATE TABLE sales (s_id INTEGER PRIMARY KEY, s_date INTEGER REFERENCES date_dim (d_date_sk), s_qty INTEGER);"""
COUNTS = {"customer": 20000, "orders": 100000, "date_dim": 3653, "sales": 500000}


def _workload(history: list[tuple[str, str, int | None]], ddl: str = DDL) -> Workload:
    qs = tuple(
        Query(i, q, from_history=True, observed=(Observed("result_rows", 1, n, n, n),) if n is not None else ())
        for i, q, n in history
    )
    return Workload("duckdb", ddl=(("d.sql", ddl),), queries=qs)


def _plan(history, counts=COUNTS, **kw) -> dict:
    return json.loads(plan(_workload(history), seed=3, size="2MB", row_counts=counts, **kw).to_json())


def _results(p: dict) -> dict[str, dict]:
    """Result rows per template, by its (single) query id."""
    out = {}
    for t in p["queries"]["templates"]:
        r = t["cardinality"]["result_rows"]
        out[r["queries"][0]] = r
    return out


def _gen(p: dict, table: str, column: str) -> dict:
    t = next(t for t in p["tables"] if t["name"] == table)
    return next(c for c in t["columns"] if c["name"] == column)


def test_a_ten_percent_literal_target_sets_the_literal_weight():
    p = _plan([("s", "SELECT o_id FROM orders WHERE o_status = 'F'", 10000)])
    r = _results(p)["s"]
    assert r["status"] == "solved" and r["root"] == "orders" and r["target_selectivity"] == "1/10"
    orders = next(t for t in p["tables"] if t["name"] == "orders")
    assert Fraction(r["target_rows"]) == Fraction(orders["rows"], 10)
    col = _gen(p, "orders", "o_status")
    w = Fraction(col["generator"]["entries"][0]["weight"])
    keep = 1 - Fraction(col["null_fraction"])
    assert abs(w * keep - Fraction(1, 10)) <= Fraction(1, 2**31)  # on the 2^-32 grid
    assert w.denominator & (w.denominator - 1) == 0  # a power of two: mixtures stay small
    assert any("result-size solver" in x for x in col["rules"])
    assert p["queries"]["solver"]["columns_changed"] == ["orders.o_status"]


def test_range_join_and_calendar_targets():
    p = _plan(
        [
            ("t", "SELECT o_id FROM orders WHERE o_total > 500", 25000),
            ("j", "SELECT o_id FROM orders JOIN customer ON o_cust = c_id WHERE c_segment = 'AUTO'", 20000),
            ("d", "SELECT o_id FROM orders WHERE o_date >= DATE '2020-01-01' AND o_date < DATE '2020-04-01'", 3000),
            # the calendar part is counted, not changed: the quantity range takes the rest
            (
                "c",
                "SELECT s_id FROM sales JOIN date_dim ON s_date = d_date_sk WHERE d_year = 2001 AND s_qty < 10",
                5000,
            ),
        ]
    )
    res = _results(p)
    for q in "tjdc":
        r = res[q]
        assert r["status"] == "solved", (q, r)
        assert abs(Fraction(r["estimate_rows"]) / Fraction(r["target_rows"]) - 1) < Fraction(1, 50), q
    assert res["j"]["root"] == "orders" and res["c"]["root"] == "sales"
    assert _gen(p, "date_dim", "d_year")["generator"]["kind"] == "calendar_part"
    assert "sales.s_qty" in p["queries"]["solver"]["columns_changed"]
    assert not any(c.startswith("date_dim.") for c in p["queries"]["solver"]["columns_changed"])


def test_conflicting_targets_get_a_reported_compromise():
    p = _plan(
        [
            ("a", "SELECT o_id FROM orders WHERE o_status = 'F'", 10000),  # 10%
            ("b", "SELECT o_id, o_total FROM orders WHERE o_status = 'F'", 40000),  # 40%, same literal
        ]
    )
    res = _results(p)
    assert {res["a"]["status"], res["b"]["status"]} >= {"compromise"}
    est = Fraction(res["a"]["estimate_rows"])
    assert est == Fraction(res["b"]["estimate_rows"])  # one weight serves both
    # the run-weighted median: here the lower target (equal runs), up to the 2^-32 weight grid
    assert Fraction(res["a"]["target_rows"]) * Fraction(999, 1000) <= est <= Fraction(res["b"]["target_rows"])
    assert p["queries"]["solver"]["constraints"] == 2


def test_not_modeled_queries_say_why():
    p = _plan(
        [
            ("g", "SELECT o_status, count(*) FROM orders GROUP BY o_status", 3),
            ("n", "SELECT o_id FROM orders WHERE o_status = 'F'", 10000),
        ],
        counts={"customer": 20000},  # orders: no customer row count
    )
    res = [t["cardinality"]["result_rows"] for t in p["queries"]["templates"]]
    assert all(r["status"] == "not_modeled" for r in res)
    assert sorted(r["reason"] for r in res) == [
        "no customer row count for orders",
        "result rows are not the qualifying rows (aggregate, DISTINCT, LIMIT, ...)",
    ]
    assert p["queries"]["solver"]["variables"] == 0


def test_without_targets_nothing_changes():
    hist = [("s", "SELECT o_id FROM orders WHERE o_status = 'F'", None)]
    p = _plan(hist)
    assert "solver" not in p["queries"] and all("cardinality" not in t for t in p["queries"]["templates"])
    plain = Workload("duckdb", ddl=(("d.sql", DDL),), queries=(Query("s", hist[0][1]),))
    q = json.loads(plan(plain, seed=3, size="2MB", row_counts=COUNTS).to_json())
    assert "solver" not in q["queries"] and "templates" not in q["queries"]
    # the literal keeps its default weight (1/2) in both
    for x in (p, q):
        assert _gen(x, "orders", "o_status")["generator"]["entries"][0]["weight"] == "1/2"


def test_solver_is_deterministic_and_in_the_fingerprint():
    hist = [
        ("a", "SELECT o_id FROM orders WHERE o_status = 'F'", 10000),
        ("t", "SELECT o_id FROM orders WHERE o_total > 500", 25000),
    ]
    one = plan(_workload(hist), seed=3, size="2MB", row_counts=COUNTS).to_json()
    assert plan(_workload(hist), seed=3, size="2MB", row_counts=COUNTS).to_json() == one
    a = json.loads(one)
    b = json.loads(plan(_workload(list(reversed(hist))), seed=3, size="2MB", row_counts=COUNTS).to_json())
    for x in (a, b):  # the workload's order is part of the fingerprint and of the file list
        x.pop("config_fingerprint")
        x["inputs"].pop("workload_files")
    assert a["tables"] == b["tables"] and a["queries"]["solver"] == b["queries"]["solver"]
    other = json.loads(
        plan(_workload([hist[0][:2] + (20000,), hist[1]]), seed=3, size="2MB", row_counts=COUNTS).to_json()
    )
    assert other["config_fingerprint"] != json.loads(one)["config_fingerprint"]


@pytest.mark.parametrize("a,b", [(5, None), (None, 30), (10, 20), (0, 0)])
def test_domain_bound_search_matches_brute_force(a, b):
    lo, cap = 0, 400
    for want in [Fraction(k, 37) for k in range(1, 37)]:
        h = solve_upper(lo, cap, a, b, want)
        side = range(max(lo, a), cap + 1) if b is None else range(max(lo, b), cap + 1)
        best = min(abs(coverage(lo, x, a, b) - want) for x in side)
        assert abs(coverage(lo, h, a, b) - want) == best, (want, h)


def test_integer_roots_on_the_grid():
    for r in [Fraction(1, 3), Fraction(7, 2), Fraction(1, 10**6), Fraction(1)]:
        for k in (1, 2, 3, 5):
            x = root(r, k)
            assert x**k <= r < (x + Fraction(1, 2**32)) ** k or k == 1


# ---- OR, IN, NOT, string ranges ------------------------------------------------------------------------
def _sel(r: dict) -> Fraction:
    return Fraction(r["estimate_rows"]) / Fraction(r["target_rows"])


@pytest.mark.parametrize(
    ("query", "rows"),
    [
        ("SELECT o_id FROM orders WHERE o_status = 'F' OR o_status = 'O'", 30000),  # one column: a literal union
        ("SELECT o_id FROM orders WHERE o_status = 'F' OR o_total > 500", 40000),  # across columns
        ("SELECT o_id FROM orders WHERE o_status IN ('F', 'O', 'P')", 45000),
        ("SELECT o_id FROM orders WHERE o_status <> 'F'", 80000),
        ("SELECT o_id FROM orders WHERE o_status NOT IN ('F', 'O')", 70000),
    ],
)
def test_or_in_and_not_targets_are_solved(query, rows):
    p = _plan([("q", query, rows)])
    r = _results(p)["q"]
    assert r["status"] == "solved", r
    assert abs(_sel(r) - 1) < Fraction(1, 50), r
    assert "orders.o_status" in p["queries"]["solver"]["columns_changed"]


def test_or_across_columns_shares_the_correction_between_branches():
    p = _plan([("q", "SELECT o_id FROM orders WHERE o_status = 'F' OR o_total > 500", 40000)])
    changed = p["queries"]["solver"]["columns_changed"]
    assert changed == ["orders.o_status", "orders.o_total"]


def test_or_with_a_join_inside_a_branch_is_not_modeled():
    q = "SELECT o_id FROM orders, customer WHERE o_cust = c_id AND (o_status = 'F' OR c_segment = 'AUTO')"
    r = _results(_plan([("q", q, 30000)]))["q"]
    assert r["status"] == "solved"  # branches on two joined tables are still single-column filters
    q2 = "SELECT o_id FROM orders, customer WHERE o_status = 'F' OR o_cust = c_id"
    r2 = _plan([("q", q2, 30000)])["queries"]["templates"][0]["cardinality"]["result_rows"]
    assert r2["status"] == "not_modeled"  # a join condition inside an OR


def test_not_like_without_a_pattern_entry_is_estimated_not_solved():
    # NOT LIKE literals are values the data should avoid: no mixture entry, nothing to solve
    p = _plan([("q", "SELECT o_id FROM orders WHERE o_status NOT LIKE 'F%'", 75000)])
    r = _results(p)["q"]
    g = _gen(p, "orders", "o_status")
    rows = next(t["rows"] for t in p["tables"] if t["name"] == "orders")
    assert r["status"] == "compromise" and Fraction(r["estimate_rows"]) == rows * (1 - Fraction(g["null_fraction"]))


def test_string_range_is_estimated_exactly():
    from workload_planner.plan.solver import string_share

    p = _plan([("q", "SELECT c_id FROM customer WHERE c_segment >= 'M' AND c_segment < 'm'", 5000)])
    r = _results(p)["q"]
    assert r["status"] in ("solved", "compromise"), r
    g = _gen(p, "customer", "c_segment")
    bg = g["generator"].get("background", g["generator"])
    keep = 1 - Fraction(g["null_fraction"])
    share = string_share(bg["length"]["min"], bg["length"]["max"], [("ge", "M"), ("lt", "m")])
    rows = next(t["rows"] for t in p["tables"] if t["name"] == "customer")
    assert Fraction(r["estimate_rows"]) == rows * keep * share


@pytest.mark.parametrize(
    "bounds",
    [
        [("ge", "M")],
        [("lt", "m")],
        [("gt", "B2"), ("le", "x")],
        [("ge", "0"), ("lt", "0")],
        [("le", "~")],
        [("gt", "")],
    ],
)
def test_string_share_matches_brute_force(bounds):
    from itertools import product

    from workload_planner.plan.solver import ALNUM, string_share

    chars = [bytes([c]) for c in ALNUM]
    hits = Fraction(0)
    for n in range(3):
        strings = [b"".join(t) for t in product(chars, repeat=n)]
        ok = sum(
            1
            for s in strings
            if all({"lt": s < b, "le": s <= b, "gt": s > b, "ge": s >= b}[op] for op, v in bounds for b in [v.encode()])
        )
        hits += Fraction(ok, len(strings))
    assert string_share(0, 2, bounds) == hits / 3


def test_contradicting_literal_and_not_targets_get_a_compromise():
    p = _plan(
        [
            ("a", "SELECT o_id FROM orders WHERE o_status = 'F'", 10000),  # F on 10%
            ("b", "SELECT o_id FROM orders WHERE o_status <> 'F'", 50000),  # but not-F on only 50%
        ]
    )
    res = _results(p)
    assert {res["a"]["status"], res["b"]["status"]} == {"compromise"} or "compromise" in {
        res["a"]["status"],
        res["b"]["status"],
    }
