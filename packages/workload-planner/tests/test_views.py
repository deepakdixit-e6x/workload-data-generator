"""Views: not generated; each reference to a view is replaced by the view's query, whose names
resolve where the view lives."""

from __future__ import annotations

from workload_planner import Workload, plan, verify

TWO_SCHEMAS = """
CREATE TABLE sales.orders (o_id INTEGER PRIMARY KEY, o_cust INTEGER REFERENCES sales.customer (c_id), o_total INTEGER);
CREATE TABLE sales.customer (c_id INTEGER PRIMARY KEY, c_region VARCHAR);
CREATE TABLE archive.orders (o_id INTEGER PRIMARY KEY, o_note VARCHAR);
-- names in a view's query resolve in the view's own schema: orders here is sales.orders
CREATE VIEW sales.big_orders AS SELECT o_id, o_cust, o_total FROM orders WHERE o_total > 500;
CREATE VIEW sales.emea_big (id, cust) AS
    SELECT b.o_id, c.c_id FROM big_orders b JOIN customer c ON b.o_cust = c.c_id WHERE c.c_region = 'EMEA';
"""


def _workload(tmp_path, ddl: str, queries: str) -> Workload:
    (tmp_path / "ddl.sql").write_text(ddl)
    (tmp_path / "q.sql").write_text(queries)
    return Workload.from_sql("duckdb", [tmp_path / "ddl.sql"], [tmp_path / "q.sql"])


def test_view_in_another_schema_and_nested_views(tmp_path):
    w = _workload(
        tmp_path,
        TWO_SCHEMAS,
        """
        -- q1
        SELECT count(*) FROM sales.big_orders WHERE o_total < 900;
        -- q2
        SELECT id FROM sales.emea_big WHERE cust = 7;
        -- q3: archive.orders is a table; orders inside the view is sales.orders
        SELECT (SELECT count(*) FROM archive.orders WHERE o_note = 'old'), (SELECT count(*) FROM sales.big_orders);
        """,
    )
    p = plan(w, seed=1, size="1MB")
    names = [t["name"] for t in p.plan["tables"]]
    assert "big_orders" not in names and "emea_big" not in names  # views are not generated
    items = {q["id"]: q for q in p.plan["queries"]["items"]}
    assert all(q["l0"] == "guaranteed" for q in items.values()), items
    assert items["q.sql#2"]["views"] == ["sales.emea_big", "sales.big_orders"]
    assert items["q.sql#3"]["tables"] == ["archive.orders", "sales.orders"]
    lits = {(c["table"], c["column"]) for q in items.values() for c in q.get("literals", [])}
    assert not any("archive" in t for t, _ in lits)
    customer = next(t for t in p.plan["tables"] if t["name"] == "customer")
    region = next(c for c in customer["columns"] if c["name"] == "c_region")
    assert [e["value"] for e in region["generator"]["entries"]] == ["EMEA"]  # a literal inside a nested view
    v = verify(p, w)
    assert v.ok and all(r["rows"] for r in v.results), v.results


def test_unparseable_view_is_reported_not_fatal(tmp_path):
    w = _workload(
        tmp_path,
        "CREATE TABLE t (x INTEGER);\nCREATE VIEW broken AS SELECT FROM WHERE ((;\nCREATE VIEW ok AS SELECT x FROM t;",
        "-- q1\nSELECT x FROM ok WHERE x = 3;\n-- q2\nSELECT x FROM broken;\n",
    )
    p = plan(w, seed=1, size="1MB")
    assert any(d["code"] == "ddl.parse_error" for d in p.diagnostics)
    items = {q["id"]: q for q in p.plan["queries"]["items"]}
    assert items["q.sql#1"]["l0"] == "guaranteed"
    assert items["q.sql#2"]["l0"] != "guaranteed"


def test_view_cycle_is_reported(tmp_path):
    w = _workload(
        tmp_path,
        "CREATE TABLE t (x INTEGER);\nCREATE VIEW a AS SELECT x FROM b;\nCREATE VIEW b AS SELECT x FROM a;",
        "-- q1\nSELECT x FROM a;\n",
    )
    p = plan(w, seed=1, size="1MB")
    assert any(d["code"] == "workload.view_cycle" for d in p.diagnostics)


def test_a_table_wins_over_a_view_of_the_same_name(tmp_path):
    w = _workload(
        tmp_path,
        "CREATE TABLE s.t (x INTEGER);\nCREATE VIEW r.t AS SELECT x + 1 AS y FROM s.t;",
        "-- q1\nSELECT x FROM t WHERE x = 3;\n-- q2\nSELECT y FROM r.t;\n",
    )
    p = plan(w, seed=1, size="1MB")
    items = {q["id"]: q for q in p.plan["queries"]["items"]}
    assert items["q.sql#1"]["l0"] == items["q.sql#2"]["l0"] == "guaranteed"
    assert "views" not in items["q.sql#1"] and items["q.sql#2"]["views"] == ["r.t"]
    assert verify(p, w).ok


def test_views_from_a_bundle(tmp_path):
    import pytest

    duckdb = pytest.importorskip("duckdb")
    extract = pytest.importorskip("workload_extractor.extract")
    from workload_models.bundle import ExtractedWorkloadBundle

    db = tmp_path / "shop.duckdb"
    con = duckdb.connect(str(db))
    con.execute("CREATE SCHEMA rpt; CREATE TABLE t (a INTEGER, s VARCHAR)")
    con.execute("CREATE VIEW rpt.v AS SELECT a, s FROM main.t WHERE a > 1")
    con.close()
    extract.run("duckdb", url=f"duckdb:///{db}", schemas=["main", "rpt"], out_dir=tmp_path / "b")
    (tmp_path / "q.sql").write_text("SELECT s FROM rpt.v WHERE s = 'x';\n")
    w = Workload.from_bundle(ExtractedWorkloadBundle.open(tmp_path / "b"), extra_queries=[tmp_path / "q.sql"])
    p = plan(w, seed=1, size="1MB")
    assert [t["name"] for t in p.plan["tables"]] == ["t"]
    q = p.plan["queries"]["items"][0]
    assert q["l0"] == "guaranteed" and q["views"] == ["shop.rpt.v"]
    v = verify(p, w)
    assert v.ok and v.results[0]["rows"]
