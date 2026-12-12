"""End to end on a live open-source Trino: run a workload, extract a bundle with statistics and
the server's query history, plan from the bundle alone and verify in DuckDB.

Runs only with TRINO_TEST_URL set (for example http://localhost:18081, a plain Trino with the
memory and tpch catalogs) and the `trino` driver installed.
"""

from __future__ import annotations

import os
import uuid
from dataclasses import replace
from urllib.parse import urlsplit

import pytest

from workload_extractor import extract
from workload_models.bundle import ExtractedWorkloadBundle
from workload_planner import Workload, plan, verify

LIVE = os.environ.get("TRINO_TEST_URL")


def _connect(user: str, **kw):
    trino = pytest.importorskip("trino")
    u = urlsplit(LIVE)
    return trino.dbapi.connect(host=u.hostname, port=u.port or 8080, user=user, http_scheme=u.scheme or "http", **kw)


def _exec(con, sql: str):
    cur = con.cursor()
    cur.execute(sql)
    return cur.fetchall()


@pytest.fixture(scope="module")
def bundle(tmp_path_factory):
    if not LIVE:
        pytest.skip("TRINO_TEST_URL not set")
    s = "e2e_" + uuid.uuid4().hex[:8]  # a fresh schema: history from other runs names other tables
    con = _connect("wdg-setup")
    for sql in [
        f"CREATE SCHEMA memory.{s}",
        f"CREATE TABLE memory.{s}.nation AS SELECT * FROM tpch.tiny.nation",
        f"CREATE TABLE memory.{s}.customer AS SELECT * FROM tpch.tiny.customer",
        f"CREATE TABLE memory.{s}.orders AS SELECT * FROM tpch.tiny.orders",
        f"CREATE VIEW memory.{s}.big_orders AS SELECT * FROM memory.{s}.orders WHERE totalprice > 300000",
    ]:
        _exec(con, sql)
    work = _connect("wdg-analyst")
    for sql in [
        f"SELECT count(*) FROM memory.{s}.orders",
        f"SELECT count(*) FROM memory.{s}.orders",  # a repeat: one query, two runs
        f"SELECT n.name, count(*) FROM memory.{s}.customer c JOIN memory.{s}.nation n"
        " ON c.nationkey = n.nationkey WHERE n.name = 'GERMANY' GROUP BY n.name",
        f"SELECT o.orderkey FROM memory.{s}.orders o JOIN memory.{s}.customer c ON o.custkey = c.custkey"
        " WHERE c.mktsegment = 'BUILDING' AND o.orderdate >= DATE '1995-03-01'",
        f"SELECT orderpriority, count(*) FROM memory.{s}.big_orders WHERE orderstatus = 'F' GROUP BY orderpriority",
        f"SELECT count(*) FROM memory.{s}.customer WHERE acctbal > 9000",
    ]:
        _exec(work, sql)
    with pytest.raises(Exception, match="(?i)division by zero"):
        _exec(work, f"SELECT 1 / 0 FROM memory.{s}.nation")  # failed: left out
    out = tmp_path_factory.mktemp("bundle") / "b"
    m = extract.run("trino", connection=_connect("wdg-extractor"), out_dir=out, schemas=[f"memory.{s}"], stats=True)
    assert all(st.status == "ok" for st in m.steps), [(st.name, st.status, st.note) for st in m.steps]
    yield s, ExtractedWorkloadBundle.open(out)
    _exec(con, f"DROP SCHEMA memory.{s} CASCADE")


@pytest.mark.engine
def test_plan_from_a_trino_bundle(bundle):
    s, b = bundle
    w = Workload.from_bundle(b)
    # the server's history holds every query it still keeps: plan this run's queries only
    w = replace(w, queries=tuple(q for q in w.queries if s in q.sql))
    assert sorted(q.runs for q in w.queries) == [1, 1, 1, 1, 2]  # the failed query is left out
    p = plan(w, seed=7, size="50MB")
    tables = {t["name"]: t for t in p.plan["tables"]}
    assert set(tables) == {"customer", "nation", "orders"}  # the view is not generated
    assert {t["reference_rows_source"] for t in tables.values()} == {"table_stats"}
    assert (tables["nation"]["reference_rows"], tables["customer"]["reference_rows"]) == (25, 1500)
    assert tables["orders"]["reference_rows"] == 15000
    assert tables["nation"]["rows"] == 25 and tables["orders"]["rows"] > tables["customer"]["rows"]
    assert tables["orders"]["location"] == {"catalog": "memory", "schema": s, "table": "orders"}
    items = p.plan["queries"]["items"]
    assert len(items) == 5 and all(q["l0"] == "guaranteed" for q in items), items
    assert [q["views"] for q in items if "views" in q] == [[f"memory.{s}.big_orders"]]
    assert sorted(q["runs"] for q in items) == [1, 1, 1, 1, 2]
    assert "workload.history_status" in {d["code"] for d in p.diagnostics}
    v = verify(p, w)
    assert v.ok and all(r["rows"] for r in v.results), v.results
