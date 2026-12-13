"""Nested types (list, map, struct) from Databricks/Spark and DuckDB DDL: canonical types, plan
generators, canonical JSON text, sizing, and witness verification of queries on nested fields."""

from __future__ import annotations

import csv
import io
import json
from fractions import Fraction
from pathlib import Path

import pytest
import sqlglot
from sqlglot import exp

from workload_models.plan import PLAN_FORMAT, load_plan
from workload_planner import Query, Workload, plan, verify
from workload_planner.generate.reference import ReferenceGenerator, csv_field, json_string
from workload_planner.normalize.datatypes import UnsupportedType, canonical_type, type_label
from workload_planner.verify.run import column_type

VECTORS = Path(__file__).parent / "vectors"

SPARK_DDL = """CREATE TABLE events (id BIGINT NOT NULL, tags ARRAY<STRING>, scores ARRAY<INT>,
  attrs MAP<STRING, INT>, info STRUCT<country: STRING NOT NULL, age: INT, address: STRUCT<city: STRING, zip: INT>>,
  items ARRAY<STRUCT<sku: STRING, qty: INT, price: DECIMAL(10,2)>>, PRIMARY KEY (id))"""
DUCK_DDL = """CREATE TABLE events (id BIGINT PRIMARY KEY, tags VARCHAR[], scores INTEGER[],
  attrs MAP(VARCHAR, INTEGER), info STRUCT(country VARCHAR, age INTEGER, address STRUCT(city VARCHAR, zip INTEGER)),
  items STRUCT(sku VARCHAR, qty INTEGER, price DECIMAL(10,2))[])"""
SPARK_QUERIES = [
    "SELECT id, info.country, info.address.city FROM events WHERE id = 7",
    "SELECT id FROM events WHERE size(tags) > 0 AND id = 3",
    "SELECT id, attrs['k'] FROM events WHERE id = 2",
    "SELECT e.id FROM events e WHERE e.info.age > 30 AND e.info.country = 'US'",
    "SELECT id FROM events WHERE array_contains(scores, 5)",
    "SELECT id, i.sku FROM events LATERAL VIEW explode(items) x AS i WHERE i.qty > 3",
]
DUCK_QUERIES = [
    "SELECT id, info.country, info.address.city FROM events WHERE id = 7",
    "SELECT id FROM events WHERE len(tags) > 0 AND id = 3",
    "SELECT id, attrs['k'] FROM events WHERE id = 2",
    "SELECT id, unnest(items).sku FROM events WHERE id = 7",
    "SELECT id FROM events WHERE list_contains(scores, 5)",
]
LABELS = {
    "id": "int64",
    "tags": "list<string>",
    "scores": "list<int32>",
    "attrs": "map<string,int32>",
    "info": "struct<country:string,age:int32,address:struct<city:string,zip:int32>>",
    "items": "list<struct<sku:string,qty:int32,price:decimal(10,2)>>",
}


def _workload(dialect: str) -> Workload:
    ddl, qs = (SPARK_DDL, SPARK_QUERIES) if dialect == "databricks" else (DUCK_DDL, DUCK_QUERIES)
    return Workload(dialect, ddl=(("events.sql", ddl),), queries=tuple(Query(f"q{i}", q) for i, q in enumerate(qs)))


def _type(sql: str, dialect: str) -> dict:
    return canonical_type(sqlglot.parse_one(f"CREATE TABLE t (c {sql})", read=dialect).find(exp.ColumnDef).args["kind"])


@pytest.mark.parametrize("dialect", ["databricks", "spark", "duckdb"])
def test_nested_types_from_ddl(dialect):
    ddl = DUCK_DDL if dialect == "duckdb" else SPARK_DDL
    cols = {c.name: c for c in sqlglot.parse_one(ddl, read=dialect).find_all(exp.ColumnDef) if c.name in LABELS}
    assert {n: type_label(canonical_type(c.args["kind"])) for n, c in cols.items()} == LABELS


def test_struct_field_nullability_fixed_arrays_and_refusals():
    t = _type("STRUCT<a: INT NOT NULL, b: STRING>", "databricks")
    assert [f["nullable"] for f in t["fields"]] == [False, True]
    assert type_label(_type("INTEGER[3]", "duckdb")) == "list<int32>[3]"
    assert type_label(_type("INTEGER[][]", "duckdb")) == "list<list<int32>>"
    with pytest.raises(UnsupportedType, match="nested key"):
        _type("MAP(INTEGER[], VARCHAR)", "duckdb")
    assert type_label(_type("INTEGER" + "[]" * 8, "duckdb")).count("list<") == 8
    with pytest.raises(UnsupportedType, match="8 levels"):
        _type("INTEGER" + "[]" * 9, "duckdb")


@pytest.mark.parametrize("dialect", ["databricks", "duckdb"])
def test_plan_has_nested_generators(dialect):
    r = plan(_workload(dialect), seed=3, size="200KB")
    p = json.loads(r.to_json())
    assert p["plan_format"] == PLAN_FORMAT == "workload-data-generator.plan/1.2"
    load_plan(r.to_json())  # the contract accepts it
    cols = {c["name"]: c for c in p["tables"][0]["columns"]}
    assert {n: c["type"] for n, c in cols.items()} == LABELS
    tags = cols["tags"]["generator"]
    assert tags == {
        "kind": "list",
        "length": {"min": 0, "max": 8},
        "element": {"type": "string", "null_fraction": "1/20", "generator": tags["element"]["generator"]},
    }
    attrs = cols["attrs"]["generator"]
    assert attrs["kind"] == "map" and attrs["key"]["null_fraction"] == "0" and attrs["value"]["null_fraction"] == "1/20"
    info = cols["info"]["generator"]
    assert [f["name"] for f in info["fields"]] == ["country", "age", "address"]
    assert info["fields"][2]["generator"]["kind"] == "struct"
    # Spark's NOT NULL struct field is never null; DuckDB DDL has no field constraints
    assert info["fields"][0]["null_fraction"] == ("0" if dialect == "databricks" else "1/20")
    assert cols["items"]["generator"]["element"]["generator"]["kind"] == "struct"
    assert all(c["null_fraction"] == "1/20" for n, c in cols.items() if n != "id")  # the columns keep nulls


@pytest.mark.parametrize("dialect", ["databricks", "duckdb"])
def test_witness_verification_runs_queries_on_nested_fields(dialect):
    w = _workload(dialect)
    r = plan(w, seed=3, size="200KB")
    v = verify(r, w)
    assert v.ok, v.guaranteed_failures
    assert all(s["errors"] == 0 for s in v.summary.values()), [x for x in v.results if x.get("error")]
    # predicates on struct fields and list elements are witnessed; LATERAL VIEW explode is not
    status = {q["id"]: q["l0"] for q in json.loads(r.to_json())["queries"]["items"]}
    want = dict.fromkeys(status, "guaranteed")
    if dialect == "databricks":
        want["q5"] = "approximate"
    assert status == want


def _vector_rows() -> tuple[dict, list[dict]]:
    v = json.loads((VECTORS / "nested_plan.json").read_text())
    cols = [c["name"] for c in v["plan"]["tables"][0]["columns"]]
    reader = csv.reader(io.StringIO(v["tables"]["doc"]["csv"]), delimiter="|", quotechar='"')
    return v, [dict(zip(cols, row, strict=True)) for row in reader]


def _unique_keys(pairs: list) -> dict:
    assert len({k for k, _ in pairs}) == len(pairs), pairs  # no repeated object keys
    return dict(pairs)


def test_nested_text_is_json_and_empty_is_not_null():
    v, rows = _vector_rows()
    nested = [c["name"] for c in v["plan"]["tables"][0]["columns"] if c["name"] != "d_id"]
    raw = v["tables"]["doc"]["csv"].splitlines()
    seen = set()
    for row in rows:
        for c in nested:
            if row[c] == "":  # null is the empty field; empty lists and maps are [] and {}
                seen.add((c, "null"))
                continue
            value = json.loads(row[c], object_pairs_hook=_unique_keys)
            seen.add((c, "empty" if value in ([], {}) else "value"))
    for c in ("d_tags", "d_attrs"):
        assert {(c, "null"), (c, "empty"), (c, "value")} <= seen
    assert any("|[]|" in line or "|{}|" in line for line in raw)
    fixed = [json.loads(r["d_fixed"]) for r in rows if r["d_fixed"]]
    assert fixed and all(len(x) == 3 for x in fixed)


def test_map_entries_with_a_repeated_key_are_left_out():
    v = json.loads((VECTORS / "nested_plan.json").read_text())
    g = ReferenceGenerator(v["plan"])
    col = next(c for c in v["plan"]["tables"][0]["columns"] if c["name"] == "d_codes")
    assert col["generator"]["length"] == {"min": 2, "max": 5} and col["generator"]["key"]["generator"]["max"] == 3
    c = g.cols["doc"]["d_codes"]
    sizes = []
    for r in range(g.n_rows["doc"]):
        pairs = g._nested(c.node, r)
        keys = [k for k, _ in pairs]
        assert len(keys) == len(set(keys)) <= 3
        sizes.append(len(pairs))
    assert max(sizes) <= 3 < 5  # five entries asked for, at most three distinct keys


def test_json_strings():
    v = json.loads((VECTORS / "nested_plan.json").read_text())
    for text, want in v["json_string"]:
        assert json_string(text) == want
        assert json.loads(want) == text


def test_pinned_nested_value_is_written_as_is():
    v, rows = _vector_rows()
    assert rows[0]["d_tags"] == '["x|y","say \\"hi\\""]'
    assert csv_field(rows[0]["d_tags"]) in v["tables"]["doc"]["csv"]


def test_planned_width_matches_generated_text():
    r = plan(_workload("databricks"), seed=5, size="1MB")
    p = json.loads(r.to_json())
    g = ReferenceGenerator(p)
    n = g.n_rows["events"]
    assert n > 1000
    for c in p["tables"][0]["columns"]:
        actual = Fraction(sum(len(csv_field(g.text("events", i, c["name"])).encode()) for i in range(n)), n)
        planned = Fraction(c["expected_width"])
        assert abs(actual - planned) / planned < Fraction(1, 20), c["name"]


def test_duckdb_types_of_nested_columns():
    p = json.loads(plan(_workload("databricks"), seed=3, size="200KB").to_json())
    cols = {c["name"]: c for c in p["tables"][0]["columns"]}
    assert column_type(cols["tags"]) == "VARCHAR[]"
    assert column_type(cols["attrs"]) == "MAP(VARCHAR, INTEGER)"
    assert column_type(cols["info"]) == (
        'STRUCT("country" VARCHAR, "age" INTEGER, "address" STRUCT("city" VARCHAR, "zip" INTEGER))'
    )
    assert column_type(cols["items"]) == 'STRUCT("sku" VARCHAR, "qty" INTEGER, "price" DECIMAL(10,2))[]'
    v = json.loads((VECTORS / "nested_plan.json").read_text())
    vc = {c["name"]: c for c in v["plan"]["tables"][0]["columns"]}
    assert column_type(vc["d_fixed"]) == "SMALLINT[3]"
    assert '"raw" VARCHAR' in column_type(vc["d_when"])  # binary inside nested values stays hex text
