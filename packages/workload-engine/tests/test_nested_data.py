"""Nested columns end to end: the engine writes canonical JSON text, byte-identical to the
reference generator, and verify_data loads it into DuckDB as typed lists, maps and structs."""

from __future__ import annotations

import json

import pytest

from workload_engine import csv_rows, generate
from workload_planner import Query, Workload, plan, verify_data
from workload_planner.generate.reference import ReferenceGenerator

pytest.importorskip("duckdb")

DDL = {
    "databricks": """CREATE TABLE events (id BIGINT NOT NULL, tags ARRAY<STRING>, scores ARRAY<INT>,
      attrs MAP<STRING, INT>, info STRUCT<country: STRING NOT NULL, age: INT, address: STRUCT<city: STRING, zip: INT>>,
      items ARRAY<STRUCT<sku: STRING, qty: INT, price: DECIMAL(10,2)>>, seen ARRAY<DATE>, PRIMARY KEY (id))""",
    "duckdb": """CREATE TABLE events (id BIGINT PRIMARY KEY, tags VARCHAR[], scores INTEGER[],
      attrs MAP(VARCHAR, INTEGER), info STRUCT(country VARCHAR, age INTEGER, address STRUCT(city VARCHAR, zip INTEGER)),
      items STRUCT(sku VARCHAR, qty INTEGER, price DECIMAL(10,2))[], seen DATE[], pair SMALLINT[2])""",
}
# each returns rows only when the column is loaded with its nested type
TYPED = {
    "databricks": {
        "empty_list": "SELECT id FROM events WHERE size(tags) = 0",
        "null_list": "SELECT id FROM events WHERE tags IS NULL",
        "struct_field": "SELECT id FROM events WHERE info.address.zip >= 0 AND info.country IS NOT NULL",
        "map_lookup": "SELECT id FROM events WHERE size(map_keys(attrs)) > 0",
        "exploded": "SELECT id, i.price FROM events LATERAL VIEW explode(items) x AS i WHERE i.price >= 0",
        "dates": "SELECT id FROM events WHERE array_contains(seen, seen[0])",
        "witnessed": "SELECT id, info.country FROM events WHERE id = 7",
    },
    "duckdb": {
        "empty_list": "SELECT id FROM events WHERE len(tags) = 0",
        "null_list": "SELECT id FROM events WHERE tags IS NULL",
        "struct_field": "SELECT id FROM events WHERE info.address.zip >= 0 AND info.country IS NOT NULL",
        "map_lookup": "SELECT id FROM events WHERE cardinality(attrs) > 0",
        "exploded": "SELECT id, unnest(items).price AS p FROM events",
        "dates": "SELECT id FROM events WHERE seen[1] >= DATE '1900-01-01'",
        "fixed": "SELECT id FROM events WHERE pair[2] >= 0",
        "witnessed": "SELECT id, info.country FROM events WHERE id = 7",
    },
}


@pytest.mark.parametrize("dialect", ["databricks", "duckdb"])
def test_nested_columns_load_typed_and_queries_run(tmp_path, dialect):
    queries = tuple(Query(name, sql) for name, sql in TYPED[dialect].items())
    w = Workload(dialect, ddl=(("events.sql", DDL[dialect]),), queries=queries)
    p = plan(w, seed=9, size="1MB", chunk_size="256KB")
    m = generate(p, tmp_path, threads=2)
    pj = json.loads(p.to_json())
    ref = ReferenceGenerator(pj)
    for k in range(pj["tables"][0]["chunks"]["count"]):
        f = tmp_path / m.tables[0].files[k].path
        assert f.read_bytes() == ref.chunk_csv("events", k), k  # engine == reference, byte for byte
    assert csv_rows(p, "events", 5, 9) == ref.csv("events", 5, 9)

    r = verify_data(p, w, tmp_path)
    assert r.ok, r.guaranteed_failures
    rows = {x["id"]: x for x in r.results}
    assert not [x for x in r.results if "error" in x], r.results
    assert all(x["rows"] > 0 for x in rows.values()), rows
    assert r.tables[0]["rows_loaded"] == r.tables[0]["rows_planned"]
    diff = abs(r.sizing["difference_bytes"]) / r.sizing["planned_bytes"]
    assert diff < 0.03, r.sizing


def test_nested_columns_cannot_partition_or_sort(tmp_path):
    w = Workload("duckdb", ddl=(("events.sql", DDL["duckdb"]),), queries=())
    p = plan(w, seed=9, size="50KB")
    for spec in ({"partition_by": ["tags"]}, {"sort_by": ["info"]}):
        with pytest.raises(ValueError, match="nested columns"):
            generate(p, tmp_path, layout={"events": spec})
