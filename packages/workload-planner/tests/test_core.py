"""Unit tests for the pure constructions plus end-to-end plan checks on the public benchmarks."""

from __future__ import annotations

import argparse
import json
from fractions import Fraction
from itertools import product
from pathlib import Path

import pytest
import sqlglot

from workload_planner.analyze.workload import inline_ctes
from workload_planner.cli import main, parse_scale_factor, parse_size
from workload_planner.plan.canonical import avg_int_width, iroot
from workload_planner.plan.keys import IntKey, composite_capacity, composite_components, first_child, lead_row
from workload_planner.plan.sizing import G_DENOM, rows_at

BENCH = Path(__file__).resolve().parents[3] / "benchmarks"


# ---- keys ----------------------------------------------------------------------------------
@pytest.mark.parametrize(
    "n,lits",
    [
        (1, []),
        (10, []),
        (10, [3, 7]),
        (50, [0, -4, 1, 2, 49, 50, 51, 1000]),
        (7, [5, 6, 7, 8, 9, 10, 11, 12, 13]),
        (200, list(range(1, 200, 3))),
    ],
)
def test_intkey_unique_inverse_and_literals(n, lits):
    k = IntKey(n, lits)
    keys = [k.key(i) for i in range(n)]
    assert len(set(keys)) == n
    assert all(k.row_for_key(v) == i for i, v in enumerate(keys))
    kept = sorted(set(lits))[:n]
    assert set(kept) <= set(keys)
    assert k.row_for_key(max(keys) + 10**6) is None


@pytest.mark.parametrize("n,n_lead", [(10, 3), (3, 10), (100, 100), (101, 7), (1, 1), (1000, 999)])
def test_lead_row_spreads_evenly(n, n_lead):
    groups = [lead_row(i, n, n_lead) for i in range(n)]
    assert groups == sorted(groups)
    sizes = [groups.count(p) for p in set(groups)]
    assert max(sizes) - min(sizes) <= 1
    if n >= n_lead:
        assert set(groups) == set(range(n_lead))  # every parent has children
    for p in set(groups):
        assert groups.index(p) == first_child(p, n, n_lead)


@pytest.mark.parametrize(
    "n,n_lead,sizes", [(60, 5, [4, 3]), (100, 10, [None]), (40, 4, [0, 11]), (30, 30, [5]), (90, 3, [2, None, 5])]
)
def test_composite_keys_unique(n, n_lead, sizes):
    cap = composite_capacity(sizes)
    assert cap is None or -(-n // n_lead) <= cap
    tuples = {(lead_row(i, n, n_lead), *composite_components(i, n, n_lead, sizes)) for i in range(n)}
    assert len(tuples) == n
    for i in range(n):
        comps = composite_components(i, n, n_lead, sizes)
        for s, c in zip(sizes, comps, strict=True):
            if s:
                assert 0 <= c < s
            if s == 0:
                assert c == lead_row(i, n, n_lead)


# ---- widths and sizing ---------------------------------------------------------------------
@pytest.mark.parametrize("lo,hi", [(0, 0), (1, 9), (0, 10), (-5, 5), (-1000, -3), (7, 12345), (-99, 0)])
def test_avg_int_width_matches_brute_force(lo, hi):
    brute = Fraction(sum(len(str(v)) for v in range(lo, hi + 1)), hi - lo + 1)
    assert avg_int_width(lo, hi) == brute


@pytest.mark.parametrize("n,k", list(product([0, 1, 2, 15, 16, 17, 10**18, 10**40 + 3], [1, 2, 3, 5])))
def test_iroot_exact(n, k):
    r = iroot(n, k)
    assert r**k <= n < (r + 1) ** k


def test_parse_size_and_scale_factor():
    assert parse_size("10GB") == 10 * 10**9
    assert parse_size("512MiB") == 512 * 2**20
    assert parse_size("1.5TB") == 15 * 10**11
    assert parse_scale_factor("100") == 100
    for bad in ("10XB", "-1GB", "abc"):
        with pytest.raises(argparse.ArgumentTypeError):
            parse_size(bad)
    with pytest.raises(argparse.ArgumentTypeError):
        parse_scale_factor("0.01")


def test_rows_at_scaling_classes():
    R = {"fact": 1000, "dim": 400, "fixed": 25}
    alpha = {"fact": Fraction(1), "dim": Fraction(1, 2), "fixed": Fraction(0)}
    rows = rows_at(R, alpha, 4 * G_DENOM)  # g = 4
    assert rows == {"fact": 4000, "dim": 800, "fixed": 25}
    assert rows_at(R, alpha, G_DENOM) == R


# ---- workload ------------------------------------------------------------------------------
def test_inline_ctes_per_reference():
    stmt = sqlglot.parse_one("WITH c AS (SELECT a FROM t) SELECT * FROM c x JOIN c y ON x.a = y.a")
    out = inline_ctes(stmt)
    assert out.find(sqlglot.exp.With) is None
    assert len(list(out.find_all(sqlglot.exp.Subquery))) == 2


# ---- end to end ----------------------------------------------------------------------------
def _plan(tmp_path: Path, name: str, args: list[str]) -> dict:
    out = tmp_path / f"{name}.json"
    assert main(["plan", *args, "--seed", "42", "--out", str(out)]) == 0
    return json.loads(out.read_text())


TPCH = [
    "--dialect",
    "duckdb",
    "--ddl",
    str(BENCH / "tpch/dss.ddl"),
    "--ddl",
    str(BENCH / "tpch/constraints_ansi.sql"),
    "--workload",
    str(BENCH / "tpch/queries"),
    "--row-counts",
    str(BENCH / "tpch/row_counts_sf1.json"),
]
TPCDS = [
    "--dialect",
    "duckdb",
    "--ddl",
    str(BENCH / "tpcds/tpcds.sql"),
    "--ddl",
    str(BENCH / "tpcds/tpcds_ri.sql"),
    "--workload",
    str(BENCH / "tpcds/queries"),
    "--row-counts",
    str(BENCH / "tpcds/row_counts_sf1.json"),
]


def test_tpch_plan_classes_size_and_determinism(tmp_path):
    a = _plan(tmp_path, "a", TPCH + ["--size", "10GB"])
    b = _plan(tmp_path, "b", TPCH + ["--size", "10GB"])
    assert a == b
    cls = {t["name"]: t["class"] for t in a["tables"]}
    assert cls == {
        "nation": "fixed",
        "region": "fixed",
        "part": "dimension",
        "supplier": "dimension",
        "customer": "dimension",
        "partsupp": "fact",
        "orders": "fact",
        "lineitem": "fact",
    }
    total = sum(t["planned_bytes"] for t in a["tables"])
    assert 0.999 * 10**10 <= total <= 10**10
    assert a["queries"]["summary"].get("at_risk", 0) == 0


def test_tpcds_plan_classes(tmp_path):
    p = _plan(tmp_path, "ds", TPCDS + ["--scale-factor", "1"])
    cls = {t["name"]: t["class"] for t in p["tables"]}
    for t in ("store_sales", "catalog_sales", "web_sales", "store_returns", "inventory"):
        assert cls[t] == "fact", t
    assert cls["date_dim"] == cls["time_dim"] == "calendar"
    assert cls["customer"] == "dimension"
    assert p["queries"]["summary"].get("at_risk", 0) == 0


def test_small_target_shrinks_but_keeps_witnesses(tmp_path):
    p = _plan(tmp_path, "small", TPCH + ["--size", "1MB"])
    assert sum(t["planned_bytes"] for t in p["tables"]) <= 10**6
    rows = {t["name"]: t["rows"] for t in p["tables"]}
    for t, ws in p["witnesses"].items():
        assert all(w["row"] < rows[t] for w in ws)


@pytest.mark.parametrize(
    "name,args,workload,dialect",
    [
        ("tpch", TPCH + ["--size", "1GB"], BENCH / "tpch/queries", "duckdb"),
        ("tpcds", TPCDS + ["--scale-factor", "1"], BENCH / "tpcds/queries", "duckdb"),
    ],
)
def test_witnesses_make_guaranteed_queries_non_empty(tmp_path, name, args, workload, dialect):
    duckdb = pytest.importorskip("duckdb")  # noqa: F841
    from workload_planner.adapters.plain_sql import read_sql_paths, split_workload
    from workload_planner.analyze.model import Diagnostics
    from workload_planner.verify.run import verify

    plan = _plan(tmp_path, name, args)
    stmts = split_workload(read_sql_paths([str(workload)]), dialect, Diagnostics())
    res = verify(plan, stmts, dialect)
    assert res["guaranteed_failures"] == []
    assert all("error" not in r for r in res["results"])
