"""Literals of filters inside nested columns (struct fields, list elements, map keys and values)
are mixed into the nested column's node generators, so the full generated data has matching
values, not only the witness rows. Checked with the witness rows taken out of the plan."""

from __future__ import annotations

import json

import pytest

from workload_engine import generate
from workload_planner import Query, Workload, plan, verify_data
from workload_planner.generate.reference import ReferenceGenerator

pytest.importorskip("duckdb")

DDL = {
    "duckdb": """CREATE TABLE doc (id INTEGER PRIMARY KEY, info STRUCT(city VARCHAR, zip INTEGER),
      tags VARCHAR[], attrs MAP(VARCHAR, INTEGER), items STRUCT(sku VARCHAR, qty INTEGER)[])""",
    "databricks": """CREATE TABLE doc (id INT NOT NULL, info STRUCT<city: STRING, zip: INT>, tags ARRAY<STRING>,
      attrs MAP<STRING, INT>, items ARRAY<STRUCT<sku: STRING, qty: INT>>, PRIMARY KEY (id))""",
}
QUERIES = {
    "duckdb": {
        "field_eq": "SELECT id FROM doc WHERE info.city = 'Paris'",
        "field_in": "SELECT id FROM doc WHERE info.zip IN (10115, 75001)",
        "field_like": "SELECT id FROM doc WHERE info.city LIKE 'Ber%'",
        "element": "SELECT id FROM doc WHERE list_contains(tags, 'red')",
        "map_value": "SELECT id FROM doc WHERE attrs['size'] = 3",
        "unnested": "SELECT id FROM doc, UNNEST(items) AS u(it) WHERE it.sku = 'A-1'",
    },
    "databricks": {
        "field_eq": "SELECT id FROM doc WHERE info.city = 'Paris'",
        "element": "SELECT id FROM doc WHERE array_contains(tags, 'red')",
        "map_value": "SELECT id FROM doc WHERE attrs['size'] = 3",
        "map_key": "SELECT id FROM doc WHERE map_contains_key(attrs, 'color')",
        "exploded": "SELECT id FROM doc LATERAL VIEW explode(items) x AS it WHERE it.sku = 'A-1'",
    },
}


def _without_witnesses(p) -> dict:
    d = json.loads(p.to_json())
    d["witnesses"] = {}
    return d


@pytest.mark.parametrize("dialect", ["duckdb", "databricks"])
def test_nested_filters_match_without_witness_rows(tmp_path, dialect):
    queries = tuple(Query(n, sql) for n, sql in QUERIES[dialect].items())
    w = Workload(dialect, ddl=(("doc.sql", DDL[dialect]),), queries=queries)
    p = plan(w, seed=5, size="1MB", chunk_size="256KB")
    statuses = {q["id"]: q["l0"] for q in p.plan["queries"]["items"]}
    assert all(s == "guaranteed" for s in statuses.values()), statuses
    d = _without_witnesses(p)
    generate(d, tmp_path, threads=2)
    r = verify_data(d, w, tmp_path)
    assert not [x for x in r.results if "error" in x], r.results
    rows = {x["id"]: x["rows"] for x in r.results}
    assert all(n > 0 for n in rows.values()), rows


def test_node_mixtures_in_the_plan_and_their_shares():
    sql = "SELECT id FROM doc WHERE info.city = 'Paris';\nSELECT id FROM doc WHERE list_contains(tags, 'red');\n"
    w = Workload("duckdb", ddl=(("doc.sql", DDL["duckdb"]),), queries=(Query("q.sql", sql),))
    p = plan(w, seed=5, row_counts={"doc": {"rows": 4000, "mode": "fixed"}})
    cols = {c["name"]: c for c in p.plan["tables"][0]["columns"]}
    city = cols["info"]["generator"]["fields"][0]["generator"]
    assert city["kind"] == "mixture" and city["entries"] == [{"value": "Paris", "weight": "1/2"}]
    assert cols["tags"]["generator"]["element"]["generator"]["entries"] == [{"value": "red", "weight": "1/2"}]
    assert cols["items"]["generator"]["element"]["generator"]["kind"] == "struct"  # no literal: unchanged
    d = _without_witnesses(p)
    ref = ReferenceGenerator(d)
    cities = [json.loads(ref.text("doc", r, "info") or "null") for r in range(4000)]
    share = sum(1 for c in cities if c and c["city"] == "Paris") / 4000
    assert 0.40 < share < 0.55, share  # 1/2 of non-null cities (struct nulls 1/20, field nulls 1/20)


def test_not_contains_literals_are_not_mixed_in():
    w = Workload(
        "duckdb",
        ddl=(("doc.sql", DDL["duckdb"]),),
        queries=(Query("q.sql", "SELECT id FROM doc WHERE NOT list_contains(tags, 'red')"),),
    )
    p = plan(w, seed=5, size="1MB")
    tags = next(c for c in p.plan["tables"][0]["columns"] if c["name"] == "tags")
    assert tags["generator"]["element"]["generator"]["kind"] == "string"
