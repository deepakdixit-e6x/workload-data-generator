"""Skewed foreign keys (plan format 1.4, generator-semantics.md 4.2): the parent choice, the
planner's defaults and options, column statistics, and the spread verify_data reports."""

from __future__ import annotations

import math
from collections import Counter
from dataclasses import replace
from fractions import Fraction

import pytest

from workload_planner import PlanningError, Workload, plan, verify, verify_data
from workload_planner.generate import ReferenceGenerator
from workload_planner.generate.reference import FkChoice, bounded
from workload_planner.plan.domains import DEFAULT_FK_TIERS
from workload_planner.verify.data import planned_spread

DEFAULT = {"kind": "tiers", "tiers": [{"parents": f, "share": s} for f, s in DEFAULT_FK_TIERS]}

DDL = """
CREATE TABLE cust (c_id INTEGER PRIMARY KEY, c_name VARCHAR);
CREATE TABLE region (r_id INTEGER PRIMARY KEY, r_name VARCHAR);
CREATE TABLE sale (
  s_no INTEGER PRIMARY KEY,
  s_cust INTEGER NOT NULL REFERENCES cust (c_id),
  s_amt INTEGER
);
CREATE TABLE shop (h_id INTEGER PRIMARY KEY, h_region INTEGER NOT NULL REFERENCES region (r_id));
"""
QUERIES = "SELECT c_name, sum(s_amt) FROM sale JOIN cust ON s_cust = c_id WHERE c_name = 'Ann' GROUP BY c_name;\n"
COUNTS = {"cust": 2000, "region": 30, "sale": 40000, "shop": 300}
CLASSES = {"cust": {"class": "dimension"}, "region": {"class": "dimension"}, "sale": {"class": "fact"}}
REL = "sale(s_cust)->cust(c_id)"


def _workload(tmp_path, ddl: str = DDL, queries: str = QUERIES) -> Workload:
    (tmp_path / "s.sql").write_text(ddl)
    (tmp_path / "q.sql").write_text(queries)
    return Workload.from_sql("duckdb", ddl=[tmp_path / "s.sql"], queries=[tmp_path / "q.sql"])


def _plan(w: Workload, **kw) -> dict:
    return plan(w, seed=3, row_counts=COUNTS, overrides=CLASSES, chunk_size="64KB", **kw).plan


def _gen(p: dict, table: str, column: str) -> dict:
    t = next(t for t in p["tables"] if t["name"] == table)
    return next(c for c in t["columns"] if c["name"] == column)["generator"]


def _rel(p: dict, rid: str) -> dict:
    return next(r for r in p["relationships"] if r["id"] == rid)


# ---- the parent choice ----------------------------------------------------------------------------
def _bounds(dist: dict, n: int) -> list[tuple[int, int]]:
    out, cum, lo = [], Fraction(0), 0
    for i, t in enumerate(dist["tiers"]):
        cum += Fraction(t["parents"])
        hi = n if i == len(dist["tiers"]) - 1 else min(n, math.ceil(cum * n))
        out.append((lo, hi))
        lo = hi
    return out


@pytest.mark.parametrize("n", [1, 2, 3, 7, 10, 64, 97, 100, 101, 1000])
def test_rank_permutation_is_a_bijection(n):
    c = FkChoice(5, 6, n, DEFAULT)
    assert sorted((c.a * r + c.b) % n for r in range(n)) == list(range(n))
    assert math.gcd(c.a, n) == 1 and 0 <= c.b < n


@pytest.mark.parametrize("n", [1, 7, 50, 1000])
def test_tier_shares_match_by_brute_force(n):
    c = FkChoice(9, 10, n, DEFAULT)
    rank_of = {(c.a * r + c.b) % n: r for r in range(n)}
    hits = Counter()
    rows = 60_000
    bounds = _bounds(DEFAULT, n)
    for r in range(rows):
        rank = rank_of[c.parent_row(r)]
        hits[next(i for i, (lo, hi) in enumerate(bounds) if lo <= rank < hi)] += 1
    live = [(i, Fraction(DEFAULT["tiers"][i]["share"])) for i, (lo, hi) in enumerate(bounds) if hi > lo]
    total = sum(s for _, s in live)
    for i, s in live:  # a binomial count: within 5 standard deviations
        p = s / total
        sd = math.sqrt(rows * p * (1 - p))
        assert abs(hits[i] - rows * p) <= 5 * sd + 1, (n, i, hits)
    assert set(hits) == {i for i, _ in live}


def test_share_zero_tier_and_uniform():
    dist = {"kind": "tiers", "tiers": [{"parents": "1/4", "share": "1"}, {"parents": "3/4", "share": "0"}]}
    c = FkChoice(1, 2, 40, dist)
    hot = {(c.a * r + c.b) % 40 for r in range(10)}
    assert {c.parent_row(r) for r in range(5000)} == hot
    u = FkChoice(1, 2, 40, "uniform")
    assert [u.parent_row(r) for r in range(100)] == [bounded(40, 1, r, 0) for r in range(100)]


# ---- planner --------------------------------------------------------------------------------------
def test_default_skews_fact_to_dimension_only(tmp_path):
    p = _plan(_workload(tmp_path))
    assert p["plan_format"].endswith("/1.4")
    assert _gen(p, "sale", "s_cust")["distribution"] == DEFAULT | {
        "tiers": [{"parents": str(f), "share": str(s)} for f, s in DEFAULT_FK_TIERS]
    }
    assert _rel(p, REL)["fan_out"] == {
        "distribution": "tiers",
        "source": "default",
        "reason": "fact to dimension: the hottest 1% of parents get 1/5 of the rows, the next 9% get 3/10",
    }
    assert _gen(p, "shop", "h_region")["distribution"] == "uniform"  # shop -> region: not fact to dimension
    assert _rel(p, "shop(h_region)->region(r_id)")["fan_out"]["source"] == "default"


def test_uniform_option_changes_only_distributions(tmp_path):
    w = _workload(tmp_path)
    skew, flat = _plan(w), _plan(w, fk_skew="uniform")
    assert _gen(flat, "sale", "s_cust")["distribution"] == "uniform"
    assert _rel(flat, REL)["fan_out"]["source"] == "uniform"
    for p in (skew, flat):
        _gen(p, "sale", "s_cust")["distribution"] = "uniform"
        for r in p["relationships"]:
            r.pop("fan_out", None)
        p.pop("config_fingerprint")
    assert skew == flat


def test_skewed_children_concentrate_on_hot_parents(tmp_path):
    p = _plan(_workload(tmp_path))
    g = ReferenceGenerator(p)
    counts = sorted(Counter(g.value("sale", r, "s_cust") for r in range(40_000)).values(), reverse=True)
    top = sum(counts[:20]) / 40_000  # the busiest 1% of 2000 customers
    assert 0.19 < top < 0.23
    flat = ReferenceGenerator(_plan(_workload(tmp_path), fk_skew="uniform"))
    counts = sorted(Counter(flat.value("sale", r, "s_cust") for r in range(40_000)).values(), reverse=True)
    assert sum(counts[:20]) / 40_000 < 0.03


def test_given_tiers_and_bad_options(tmp_path):
    w = _workload(tmp_path)
    p = _plan(w, fk_skew={REL: [("1/10", "9/10"), ("9/10", "1/10")]})
    assert _gen(p, "sale", "s_cust")["distribution"]["tiers"] == [
        {"parents": "1/10", "share": "9/10"},
        {"parents": "9/10", "share": "1/10"},
    ]
    assert _rel(p, REL)["fan_out"]["source"] == "given"
    assert _gen(_plan(w, fk_skew={REL: "uniform"}), "sale", "s_cust")["distribution"] == "uniform"
    with pytest.raises(ValueError, match="sum to 1"):
        _plan(w, fk_skew={REL: [("1/2", "1/2")]})
    with pytest.raises(ValueError, match="exact"):
        _plan(w, fk_skew={REL: [(0.5, 1), (0.5, 0)]})
    with pytest.raises(ValueError, match="fk_skew"):
        _plan(w, fk_skew="zipf")
    with pytest.raises(PlanningError, match="unknown relationships"):
        _plan(w, fk_skew={"nope": "uniform"})


def test_column_statistics_set_referenced_parents_and_hot_ones(tmp_path):
    base = _workload(tmp_path)
    stats = (
        (None, None, "sale", "s_cust", "rows_examined", "400000"),
        (None, None, "sale", "s_cust", "null_count", "0"),
        (None, None, "sale", "s_cust", "distinct_count", "500"),
        (
            None,
            None,
            "sale",
            "s_cust",
            "top_values",
            '[{"value": "7", "count": 120000}, {"value": "9", "count": 40000}]',
        ),
    )
    p = _plan(replace(base, column_stats=stats))  # top values need value-bearing statistics
    d = _gen(p, "sale", "s_cust")["distribution"]
    # 500 of 2000 customers referenced; the default shape among them; the rest childless
    assert d["tiers"][-1] == {"parents": "3/4", "share": "0"}
    assert _rel(p, REL)["fan_out"]["source"] == "column_stats"
    g = ReferenceGenerator(p)
    assert len({g.value("sale", r, "s_cust") for r in range(40_000)}) <= 500
    p = _plan(replace(base, column_stats=stats, stats_values=True))
    d = _gen(p, "sale", "s_cust")["distribution"]
    # 2 hot parents (2 of the 500 referenced) hold 160000/400000 = 2/5 of the rows
    assert d["tiers"] == [
        {"parents": "1/1000", "share": "2/5"},
        {"parents": "249/1000", "share": "3/5"},
        {"parents": "3/4", "share": "0"},
    ]


def test_witness_rows_keep_their_parents_and_queries_stay_guaranteed(tmp_path):
    w = _workload(tmp_path)
    p = _plan(w)
    res = verify(p, w)
    assert res.summary["guaranteed"]["queries"] == res.summary["guaranteed"]["non_empty"] >= 1
    g = ReferenceGenerator(p)
    for wr in p["witnesses"].get("sale", []):
        if REL in wr.get("fk_rows", {}):
            assert g.value("sale", wr["row"], "s_cust") == g.value("cust", wr["fk_rows"][REL], "c_id")


def test_planned_spread_is_exact_for_the_default():
    top, empty = planned_spread(DEFAULT, 1000, 10_000)
    assert top == Fraction(1, 5)
    # tiers: 10 parents with 200 children each, 90 with ~33, 900 with ~5.6: almost none childless
    assert 0.003 < empty < 0.004


def test_verify_data_reports_the_spread(tmp_path):
    engine = pytest.importorskip("workload_engine")
    w = _workload(tmp_path)
    p = plan(w, seed=3, row_counts=COUNTS, overrides=CLASSES, chunk_size="64KB")
    engine.generate(p, tmp_path / "data")
    v = verify_data(p, w, tmp_path / "data")
    s = next(f for f in v.foreign_keys if f["relationship"] == REL)["spread"]
    assert s["distribution"] == "tiers" and s["parents"] == 2000 and s["children"] == 40000
    assert s["planned_top_1pct_share"] == "0.2000"
    assert abs(float(s["top_1pct_share"]) - 0.2) < 0.03
    assert abs(float(s["childless_share"]) - float(s["planned_childless_share"])) < 0.03
    assert all(f["orphans"] == 0 for f in v.foreign_keys)
