"""Queries that read a table without any condition on it (SELECT a FROM t, cross joins, derived
tables, CTEs) still get a witness row in that table, so witness verification, which loads only
witness rows, returns rows for them. Before the fix such a workload verified empty."""

from __future__ import annotations

import json

from workload_planner import Query, Workload, plan, verify

DDL = """CREATE TABLE t (id INT PRIMARY KEY, a VARCHAR, b INT);
CREATE TABLE u (id INT PRIMARY KEY, t_id INT REFERENCES t(id), c INT);
CREATE TABLE z (k INT, v INT)"""
QUERIES = {
    "plain": "SELECT a FROM t",
    "group": "SELECT b, count(*) FROM t GROUP BY b",
    "cross": "SELECT 1 FROM t, u",
    "derived": "SELECT a FROM (SELECT a FROM t) s",
    "cte": "WITH x AS (SELECT * FROM u) SELECT c FROM x",
    "no_key": "SELECT k FROM z",
    "filtered": "SELECT * FROM z WHERE v = 4",
}


def _plan(queries: dict[str, str]):
    w = Workload("duckdb", ddl=(("d.sql", DDL),), queries=tuple(Query(k, q) for k, q in queries.items()))
    return w, plan(w, seed=1, size="100KB")


def test_unconstrained_queries_return_rows_on_witness_rows():
    w, r = _plan(QUERIES)
    items = {q["id"]: q for q in json.loads(r.to_json())["queries"]["items"]}
    assert {q: s["l0"] for q, s in items.items()} == dict.fromkeys(QUERIES, "guaranteed")
    assert items["cross"]["witness_rows"] == 2 and all(s["witness_rows"] >= 1 for s in items.values())
    v = verify(r, w)
    assert v.ok, v.guaranteed_failures
    assert all(x["rows"] >= 1 for x in v.results), v.results


def test_unconstrained_tables_reuse_a_pinned_row():
    _, r = _plan(QUERIES)
    z = json.loads(r.to_json())["witnesses"]["z"]
    # SELECT k FROM z takes the row placed for the filtered query instead of a row of its own
    assert len(z) == 1 and z[0]["queries"] == ["no_key", "filtered"]
    assert z[0]["cells"]["v"] == {"value": 4}


def test_negated_tables_get_no_row():
    _, r = _plan({"anti": "SELECT a FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.t_id = t.id)"})
    p = json.loads(r.to_json())
    assert "u" not in p["witnesses"] and len(p["witnesses"]["t"]) == 1
