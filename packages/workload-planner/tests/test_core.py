"""Unit tests for the pure constructions plus end-to-end plan checks on the public benchmarks."""

from __future__ import annotations

import json
from fractions import Fraction
from itertools import product
from pathlib import Path

import pytest
import sqlglot

from workload_planner import Workload, parse_scale_factor, parse_size, plan, verify
from workload_planner.analyze.workload import inline_ctes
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
        with pytest.raises(ValueError):
            parse_size(bad)
    with pytest.raises(ValueError):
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
def _counts(name: str) -> dict:
    return json.loads((BENCH / name).read_text())


TPCH = Workload.from_sql(
    "duckdb", ddl=[BENCH / "tpch/dss.ddl", BENCH / "tpch/constraints_ansi.sql"], queries=[BENCH / "tpch/queries"]
)
TPCDS = Workload.from_sql(
    "duckdb", ddl=[BENCH / "tpcds/tpcds.sql", BENCH / "tpcds/tpcds_ri.sql"], queries=[BENCH / "tpcds/queries"]
)
TPCH_COUNTS = _counts("tpch/row_counts_sf1.json")
TPCDS_COUNTS = _counts("tpcds/row_counts_sf1.json")


def test_tpch_plan_classes_size_and_determinism():
    a = plan(TPCH, seed=42, size="10GB", row_counts=TPCH_COUNTS)
    b = plan(TPCH, seed=42, size="10GB", row_counts=TPCH_COUNTS)
    assert a.to_json() == b.to_json()
    cls = {t["name"]: t["class"] for t in a.plan["tables"]}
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
    total = sum(t["planned_bytes"] for t in a.plan["tables"])
    assert 0.999 * 10**10 <= total <= 10**10
    assert a.plan["queries"]["summary"].get("at_risk", 0) == 0


def test_tpcds_plan_classes():
    p = plan(TPCDS, seed=42, scale_factor=1, row_counts=TPCDS_COUNTS).plan
    cls = {t["name"]: t["class"] for t in p["tables"]}
    for t in ("store_sales", "catalog_sales", "web_sales", "store_returns", "inventory"):
        assert cls[t] == "fact", t
    assert cls["date_dim"] == cls["time_dim"] == "calendar"
    assert cls["customer"] == "dimension"
    assert p["queries"]["summary"].get("at_risk", 0) == 0


def test_small_target_shrinks_but_keeps_witnesses():
    p = plan(TPCH, seed=42, size="1MB", row_counts=TPCH_COUNTS).plan
    assert sum(t["planned_bytes"] for t in p["tables"]) <= 10**6
    rows = {t["name"]: t["rows"] for t in p["tables"]}
    for t, ws in p["witnesses"].items():
        assert all(w["row"] < rows[t] for w in ws)


@pytest.mark.parametrize(
    "workload,target",
    [
        (TPCH, {"size": "1GB", "row_counts": TPCH_COUNTS}),
        (TPCDS, {"scale_factor": 1, "row_counts": TPCDS_COUNTS}),
    ],
    ids=["tpch", "tpcds"],
)
def test_witnesses_make_guaranteed_queries_non_empty(workload, target):
    pytest.importorskip("duckdb")
    res = verify(plan(workload, seed=42, **target), workload)
    assert res.ok and res.guaranteed_failures == []
    assert all("error" not in r for r in res.results)


def test_nullable_columns_keep_nulls_when_joined_or_filtered(tmp_path):
    """Joining on a nullable column or filtering it IS NOT NULL keeps its null fraction; witness rows
    still make the queries guaranteed. NOT NULL and primary key columns get no nulls."""
    ddl = tmp_path / "ddl.sql"
    ddl.write_text(
        "CREATE TABLE rep (r_id INTEGER PRIMARY KEY, r_name VARCHAR NOT NULL);"
        "CREATE TABLE orders (o_id INTEGER PRIMARY KEY, o_rep INTEGER REFERENCES rep (r_id), "
        "o_note VARCHAR, o_flag VARCHAR, o_total INTEGER NOT NULL);"
    )
    q = tmp_path / "q.sql"
    q.write_text(
        "SELECT r_name FROM orders JOIN rep ON o_rep = r_id WHERE o_note IS NOT NULL;\n"
        "SELECT count(*) FROM orders WHERE o_flag = 'x';\n"
    )
    w = Workload.from_sql("duckdb", [ddl], [q])
    p = plan(w, seed=1, size="1MB").plan
    nf = {(t["name"], c["name"]): c["null_fraction"] for t in p["tables"] for c in t["columns"]}
    assert nf[("orders", "o_rep")] == "1/20"  # joined
    assert nf[("orders", "o_note")] == "1/20"  # IS NOT NULL filtered
    assert nf[("orders", "o_flag")] == "1/20"
    assert nf[("orders", "o_id")] == nf[("orders", "o_total")] == nf[("rep", "r_name")] == "0"
    assert all(i["l0"] == "guaranteed" for i in p["queries"]["items"])
    assert p["sizing"]["defaults"]["null_fraction_witness_rows"].startswith("0: witness rows are never nulled")
    pytest.importorskip("duckdb")
    assert verify(plan(w, seed=1, size="1MB"), w).ok


def test_witness_pins_keep_composite_keys_unique(tmp_path):
    """Witness cells that pin part of a composite primary key (a sale's item taken from another
    sale, an order number taken from another row) must not repeat the key of any other row."""
    from collections import Counter

    from workload_planner.generate.reference import ReferenceGenerator

    ddl = tmp_path / "ddl.sql"
    ddl.write_text(
        "CREATE TABLE item (i_id INTEGER PRIMARY KEY, i_name VARCHAR NOT NULL);"
        "CREATE TABLE sale (s_item INTEGER NOT NULL REFERENCES item (i_id), s_order INTEGER NOT NULL, "
        "s_qty INTEGER, PRIMARY KEY (s_item, s_order));"
        "CREATE TABLE web (w_item INTEGER NOT NULL REFERENCES item (i_id), w_order INTEGER NOT NULL, "
        "w_qty INTEGER, PRIMARY KEY (w_item, w_order));"
    )
    q = tmp_path / "q.sql"
    q.write_text(
        "SELECT count(*) FROM sale, web WHERE s_item = w_item AND s_qty = 3 AND w_qty = 4;\n"
        "SELECT count(*) FROM web a, web b WHERE a.w_order = b.w_order AND a.w_qty = 5 AND b.w_qty = 6;\n"
    )
    w = Workload.from_sql("duckdb", [ddl], [q])
    p = plan(w, seed=7, row_counts={"item": 50, "sale": 400, "web": 300}).plan
    pinned = [
        (t, r["row"])
        for t, rs in p["witnesses"].items()
        if t != "item"
        for r in rs
        if set(r["cells"]) & {"s_item", "s_order", "w_item", "w_order"}
    ]
    assert pinned, "the queries should pin key components"
    g = ReferenceGenerator(p)
    for t, cols in (("sale", ("s_item", "s_order")), ("web", ("w_item", "w_order"))):
        keys = Counter(tuple(g.value(t, r, c) for c in cols) for r in range(g.n_rows[t]))
        assert [k for k, c in keys.items() if c > 1] == [], t


def test_calendar_columns_are_never_null(tmp_path):
    """Calendar dates and their derived parts get no nulls, even when nullable: a null month_seq
    makes "SELECT DISTINCT d_month_seq ... WHERE d_year = 2001 AND d_moy = 1" return two rows
    (TPC-DS 06.sql fails on that as a scalar subquery)."""
    from workload_planner.generate.reference import ReferenceGenerator

    ddl = tmp_path / "ddl.sql"
    ddl.write_text(
        "CREATE TABLE date_dim (d_date_sk INTEGER PRIMARY KEY, d_date DATE, d_year INTEGER, "
        "d_moy INTEGER, d_month_seq INTEGER);"
        "CREATE TABLE sales (s_date_sk INTEGER REFERENCES date_dim (d_date_sk), s_amount INTEGER);"
    )
    q = tmp_path / "q.sql"
    q.write_text(
        "SELECT count(*) FROM sales, date_dim WHERE s_date_sk = d_date_sk AND d_month_seq = "
        "(SELECT DISTINCT d_month_seq FROM date_dim WHERE d_year = 2001 AND d_moy = 1);\n"
    )
    w = Workload.from_sql("duckdb", [ddl], [q])
    p = plan(w, seed=3, row_counts={"sales": 100}).plan
    cols = {c["name"]: c for t in p["tables"] if t["name"] == "date_dim" for c in t["columns"]}
    assert cols["d_date"]["generator"]["kind"] == "calendar_sequence"
    assert {cols[c]["generator"]["kind"] for c in ("d_year", "d_moy", "d_month_seq")} == {"calendar_part"}
    assert all(cols[c]["null_fraction"] == "0" for c in ("d_date", "d_year", "d_moy", "d_month_seq"))
    g = ReferenceGenerator(p)
    seqs = {
        g.value("date_dim", r, "d_month_seq")
        for r in range(g.n_rows["date_dim"])
        if g.value("date_dim", r, "d_year") == 2001 and g.value("date_dim", r, "d_moy") == 1
    }
    assert len(seqs) == 1


def test_config_fingerprint_covers_size_and_chunking(tmp_path):
    """Two plans that give different data must not share a config fingerprint."""
    ddl = tmp_path / "ddl.sql"
    ddl.write_text("CREATE TABLE t (id INTEGER PRIMARY KEY, v VARCHAR);")
    w = Workload.from_sql("duckdb", [ddl], [])
    fps = {
        plan(w, seed=1, size="1MB").plan["config_fingerprint"],
        plan(w, seed=1, size="2MB").plan["config_fingerprint"],
        plan(w, seed=1, scale_factor=1).plan["config_fingerprint"],
        plan(w, seed=1, scale_factor=2).plan["config_fingerprint"],
        plan(w, seed=1, size="1MB", chunk_size="64KB").plan["config_fingerprint"],
    }
    assert len(fps) == 5
    assert plan(w, seed=1, size="1MB").plan["config_fingerprint"] in fps  # stable


def test_witness_reaches_item_through_return_key_chain(tmp_path):
    """A return's item is its own key component, taken from the sale it returns, which takes it
    from the item: the witness must place the return row so that this chain reaches the item the
    query joins (TPC-DS 83.sql at SF0.1 returned no rows)."""
    from workload_planner.generate.reference import ReferenceGenerator

    ddl = tmp_path / "ddl.sql"
    ddl.write_text(
        "CREATE TABLE item (i_item_sk INTEGER PRIMARY KEY, i_item_id VARCHAR(16) NOT NULL);"
        "CREATE TABLE sale (s_item_sk INTEGER NOT NULL REFERENCES item (i_item_sk), s_no INTEGER NOT NULL, "
        "PRIMARY KEY (s_item_sk, s_no));"
        "CREATE TABLE ret (r_item_sk INTEGER NOT NULL REFERENCES item (i_item_sk), r_no INTEGER NOT NULL, "
        "r_qty INTEGER, PRIMARY KEY (r_item_sk, r_no), "
        "FOREIGN KEY (r_item_sk, r_no) REFERENCES sale (s_item_sk, s_no));"
        "CREATE TABLE wret (w_item_sk INTEGER NOT NULL REFERENCES item (i_item_sk), w_no INTEGER NOT NULL, "
        "w_qty INTEGER, PRIMARY KEY (w_item_sk, w_no), "
        "FOREIGN KEY (w_item_sk, w_no) REFERENCES sale (s_item_sk, s_no));"
    )
    q = tmp_path / "q.sql"
    q.write_text(
        "WITH a AS (SELECT i_item_id id, sum(r_qty) q FROM ret, item WHERE r_item_sk = i_item_sk GROUP BY i_item_id),"
        " b AS (SELECT i_item_id id, sum(w_qty) q FROM wret, item WHERE w_item_sk = i_item_sk GROUP BY i_item_id)"
        " SELECT a.id FROM a, b WHERE a.id = b.id;\n"
        "SELECT count(*) FROM ret WHERE r_qty = 7;\n"  # moves the first query's ret row off the middle
    )
    w = Workload.from_sql("duckdb", [ddl], [q])
    p = plan(w, seed=5, row_counts={"item": 100000, "sale": 200000, "ret": 30, "wret": 20}).plan
    assert all(i["l0"] == "guaranteed" for i in p["queries"]["items"])
    g = ReferenceGenerator(p)

    def ids(t: str, col: str) -> set:
        items = {g.value("item", r, "i_item_sk"): r for r in range(g.n_rows["item"])}
        return {g.value("item", items[g.value(t, r, col)], "i_item_id") for r in range(g.n_rows[t])}

    # the id the witness item rows share is reached from both return tables
    wid = {g.value("item", int(x["row"]), "i_item_id") for x in p["witnesses"]["item"]}
    assert len(wid) == 1
    assert wid <= ids("ret", "r_item_sk") & ids("wret", "w_item_sk")
