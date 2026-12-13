"""Filters inside nested columns are guaranteed: struct fields, list elements (by index, contains,
exists), map entries and sizes, in Databricks/Spark, DuckDB, Snowflake, Trino and ClickHouse
syntax. Witness rows pin a whole nested value that satisfies them."""

from __future__ import annotations

import json
import shutil

import pytest
import sqlglot

from workload_planner import Query, Workload, plan, verify
from workload_planner.analyze.ddl import load_schema
from workload_planner.analyze.model import Diagnostics
from workload_planner.analyze.workload import Pred, analyze_workload
from workload_planner.plan.canonical import json_text

SPARK_DDL = """CREATE TABLE events (id BIGINT NOT NULL, tags ARRAY<STRING>, scores ARRAY<INT>,
  attrs MAP<STRING, INT>, codes MAP<INT, STRING>,
  info STRUCT<country: STRING NOT NULL, age: INT, address: STRUCT<city: STRING, zip: INT>>,
  items ARRAY<STRUCT<sku: STRING, qty: INT, price: DECIMAL(10,2)>>, PRIMARY KEY (id))"""
DUCK_DDL = """CREATE TABLE events (id BIGINT PRIMARY KEY, tags VARCHAR[], scores INTEGER[],
  attrs MAP(VARCHAR, INTEGER), codes MAP(INTEGER, VARCHAR), trio INTEGER[3],
  info STRUCT(country VARCHAR, age INTEGER, address STRUCT(city VARCHAR, zip INTEGER)),
  items STRUCT(sku VARCHAR, qty INTEGER, price DECIMAL(10,2))[])"""

SPARK_QUERIES = {
    "struct_dot": "SELECT id FROM events e WHERE e.info.age > 30 AND e.info.country = 'US'",
    "struct_deep": "SELECT id FROM events WHERE info.address.city = 'Pune' AND info.address.zip BETWEEN 10 AND 20",
    "struct_bracket": "SELECT id FROM events WHERE info['country'] IN ('IN', 'NP')",
    "struct_like": "SELECT id FROM events WHERE info.country LIKE 'U%' AND info.age IS NOT NULL",
    "list_index": "SELECT id FROM events WHERE scores[0] = 7 AND scores[2] > 100",
    "element_at": "SELECT id FROM events WHERE element_at(tags, 2) = 'b'",
    "contains": "SELECT id FROM events WHERE array_contains(scores, 5) AND array_contains(scores, 6)",
    "exists": "SELECT id FROM events WHERE exists(items, x -> x.qty > 3 AND x.sku = 'A-1')",
    "map_key": "SELECT id FROM events WHERE attrs['k'] = 3",
    "map_element_at": "SELECT id FROM events WHERE element_at(attrs, 'z') >= 10",
    "map_int_key": "SELECT id FROM events WHERE codes[1] = 'one'",
    "map_has_key": "SELECT id FROM events WHERE map_contains_key(attrs, 'q')",
    "size": "SELECT id FROM events WHERE size(tags) >= 3 AND size(attrs) = 2",
    "field_null": "SELECT id FROM events WHERE info.age IS NULL",
    "with_join": "SELECT a.id FROM events a JOIN events b ON a.id = b.id WHERE b.info.age < 18",
}
DUCK_QUERIES = {
    "struct_dot": "SELECT id FROM events WHERE info.age > 30 AND info.country = 'US'",
    "struct_extract": "SELECT id FROM events WHERE struct_extract(info, 'country') = 'NP'",
    "list_index": "SELECT id FROM events WHERE scores[1] = 7 AND scores[3] > 100",
    "fixed_index": "SELECT id FROM events WHERE trio[3] = 9",
    "contains": "SELECT id FROM events WHERE list_contains(scores, 5)",
    "any": "SELECT id FROM events WHERE 11 = ANY(scores)",
    "map_key": "SELECT id FROM events WHERE attrs['k'] = 3",
    "map_int_key": "SELECT id FROM events WHERE codes[1] = 'one'",
    "len": "SELECT id FROM events WHERE len(tags) > 4",
    "list_of_struct": "SELECT id FROM events WHERE items[1].qty = 2 AND items[1].sku = 'S'",
}
SNOW_DDL = "CREATE TABLE events (id NUMBER PRIMARY KEY, scores ARRAY(INT), attrs MAP(VARCHAR, INT))"
SNOW_QUERIES = {
    "index": "SELECT id FROM events WHERE scores[0] = 4",
    "contains": "SELECT id FROM events WHERE ARRAY_CONTAINS(5::VARIANT, scores)",
    "map_key": "SELECT id FROM events WHERE attrs['k'] = 3",
    "size": "SELECT id FROM events WHERE ARRAY_SIZE(scores) = 2",
}
TRINO_DDL = """CREATE TABLE events (id BIGINT, scores ARRAY(INTEGER), attrs MAP(VARCHAR, INTEGER),
  info ROW(country VARCHAR, age INTEGER))"""
TRINO_QUERIES = {
    "row": "SELECT id FROM events WHERE info.country = 'US' AND info.age >= 21",
    "contains": "SELECT id FROM events WHERE contains(scores, 5)",
    "index": "SELECT id FROM events WHERE scores[2] = 8",
    "element_at": "SELECT id FROM events WHERE element_at(attrs, 'k') = 3",
    "cardinality": "SELECT id FROM events WHERE cardinality(scores) = 4",
}
CH_DDL = """CREATE TABLE events (id Int64, scores Array(Int32), attrs Map(String, Int32),
  info Tuple(country String, age Int32)) ENGINE = MergeTree ORDER BY id"""
CH_QUERIES = {
    "has": "SELECT id FROM events WHERE has(scores, 5)",
    "index": "SELECT id FROM events WHERE scores[1] = 8",
    "map": "SELECT id FROM events WHERE attrs['k'] = 3",
    "tuple_name": "SELECT id FROM events WHERE tupleElement(info, 'country') = 'US'",
    "tuple_pos": "SELECT id FROM events WHERE tupleElement(info, 2) = 40",
}
CASES = {
    "databricks": (SPARK_DDL, SPARK_QUERIES),
    "spark": (SPARK_DDL, SPARK_QUERIES),
    "duckdb": (DUCK_DDL, DUCK_QUERIES),
    "snowflake": (SNOW_DDL, SNOW_QUERIES),
    "trino": (TRINO_DDL, TRINO_QUERIES),
    "clickhouse": (CH_DDL, CH_QUERIES),
}


def _workload(dialect: str) -> Workload:
    ddl, qs = CASES[dialect]
    return Workload(dialect, ddl=(("events.sql", ddl),), queries=tuple(Query(k, q) for k, q in qs.items()))


def _statuses(r) -> dict[str, dict]:
    return {q["id"]: q for q in json.loads(r.to_json())["queries"]["items"]}


@pytest.mark.parametrize("dialect", sorted(CASES))
def test_nested_filters_are_guaranteed_and_return_rows(dialect):
    w = _workload(dialect)
    r = plan(w, seed=11, size="200KB")
    st = _statuses(r)
    assert {q: s["l0"] for q, s in st.items()} == dict.fromkeys(CASES[dialect][1], "guaranteed"), {
        q: s.get("notes") or s.get("risks") for q, s in st.items() if s["l0"] != "guaranteed"
    }
    v = verify(r, w)
    assert v.ok, v.guaranteed_failures
    assert all(x.get("rows", 0) >= 1 and not x.get("error") for x in v.results), v.results


def _analysis(dialect: str, sql: str):
    ddl, _ = CASES[dialect]
    diags = Diagnostics()
    schema, _ = load_schema([("events.sql", ddl)], dialect, diags)
    stmt = sqlglot.parse_one(sql, read=dialect)
    return analyze_workload([("q", "q", stmt)], schema, dialect, diags)[0]


def _preds(dialect: str, sql: str) -> list[tuple]:
    return [(p.cell.col, p.op, p.value, p.path) for p in _analysis(dialect, sql).preds]


def test_subscripts_are_zero_based_whatever_the_dialect():
    assert _preds("spark", "SELECT id FROM events WHERE scores[0] = 7") == [("scores", "eq", 7, (("index", 0),))]
    assert _preds("spark", "SELECT id FROM events WHERE element_at(scores, 1) = 7") == [
        ("scores", "eq", 7, (("index", 0),))
    ]
    assert _preds("duckdb", "SELECT id FROM events WHERE scores[1] = 7") == [("scores", "eq", 7, (("index", 0),))]
    assert _preds("trino", "SELECT id FROM events WHERE scores[1] = 7") == [("scores", "eq", 7, (("index", 0),))]


def test_integer_map_keys_are_not_moved_like_list_subscripts():
    # DuckDB's parser moves x[1] to base 0 before it knows x is a map
    assert _preds("duckdb", "SELECT id FROM events WHERE codes[1] = 'one'") == [("codes", "eq", "one", (("key", 1),))]
    assert _preds("spark", "SELECT id FROM events WHERE codes[1] = 'one'") == [("codes", "eq", "one", (("key", 1),))]


def test_unsupported_nested_conditions_stay_approximate():
    qs = {
        "negative_subscript": "SELECT id FROM events WHERE scores[-1] = 3",  # NULL in Spark
        # NOT of a body with two conditions is an OR: not modeled
        "not_exists_and": "SELECT id FROM events WHERE NOT exists(items, x -> x.qty > 3 AND x.sku = 'A')",
        # a position range does not pin an element
        "posexplode_range": "SELECT id FROM events LATERAL VIEW posexplode(scores) x AS p, v WHERE p > 1 AND v = 3",
    }
    w = Workload("databricks", ddl=(("events.sql", SPARK_DDL),), queries=tuple(Query(k, q) for k, q in qs.items()))
    r = plan(w, seed=1, size="200KB")
    assert {q: s["l0"] for q, s in _statuses(r).items()} == dict.fromkeys(qs, "approximate")
    assert verify(r, w).ok


def test_conflicting_nested_conditions_are_at_risk():
    qs = {
        "fixed_size": "SELECT id FROM events WHERE trio[5] = 1",  # INTEGER[3] has no fifth element
        "sizes": "SELECT id FROM events WHERE len(tags) > 3 AND len(tags) < 2",
    }
    w = Workload("duckdb", ddl=(("events.sql", DUCK_DDL),), queries=tuple(Query(k, q) for k, q in qs.items()))
    st = _statuses(plan(w, seed=1, size="200KB"))
    assert {q: s["l0"] for q, s in st.items()} == dict.fromkeys(qs, "at_risk")


def test_pinned_value_is_canonical_json_of_the_column_type():
    w = Workload(
        "databricks",
        ddl=(("events.sql", SPARK_DDL),),
        queries=(Query("q", "SELECT id FROM events WHERE info.address.city = 'Pune' AND info.age = 40"),),
    )
    p = json.loads(plan(w, seed=2, size="200KB").to_json())
    cells = [row["cells"]["info"] for row in p["witnesses"]["events"] if "info" in row["cells"]]
    assert len(cells) == 1
    info = json.loads(cells[0]["value"])
    assert list(info) == ["country", "age", "address"] and list(info["address"]) == ["city", "zip"]
    assert info["age"] == 40 and info["address"]["city"] == "Pune" and info["country"] is not None
    assert cells[0]["value"] == json.dumps(info, separators=(",", ":"), ensure_ascii=False)


def test_json_text_of_nested_values():
    t = {
        "kind": "map",
        "key": {"kind": "int", "bits": 32, "signed": True},
        "value": {"kind": "list", "element": {"kind": "string"}},
    }
    assert json_text([(1, ["a", None]), (2, [])], t) == '{"1":["a",null],"2":[]}'
    s = {"kind": "struct", "fields": [{"name": "d", "type": {"kind": "decimal", "precision": 5, "scale": 2}}]}
    assert json_text([3], s) == '{"d":3.00}'


@pytest.mark.parametrize("dialect", ["databricks", "duckdb"])
def test_full_data_returns_rows_for_nested_filters(dialect, tmp_path):
    workload_engine = pytest.importorskip("workload_engine")
    from workload_planner import verify_data

    w = _workload(dialect)
    r = plan(w, seed=11, size="300KB")
    out = tmp_path / "data"
    try:
        workload_engine.generate(json.loads(r.to_json()), str(out), threads=2)
        res = verify_data(r, w, out)
        assert not res.guaranteed_failures, res.guaranteed_failures
        rows = {x["id"]: x for x in res.results}
        assert all(rows[q].get("rows", 0) >= 1 and not rows[q].get("error") for q in CASES[dialect][1]), rows
    finally:
        shutil.rmtree(out, ignore_errors=True)


def test_pred_paths_default_to_the_column():
    assert Pred(cell=None, op="eq", value=1).path == ()


# negation, positions from the end, and filters on unnested elements
GAP_CASES = {
    "spark": {
        "not_contains": "SELECT id FROM events WHERE NOT array_contains(scores, 5)",
        "not_has_key": "SELECT id FROM events WHERE NOT map_contains_key(attrs, 'q') AND attrs['k'] = 1",
        "neg_element_at": "SELECT id FROM events WHERE element_at(tags, -1) = 'z' AND element_at(tags, 1) = 'a'",
        "explode": "SELECT id FROM events LATERAL VIEW explode(scores) t AS s WHERE s = 5",
        "explode_struct": "SELECT id FROM events LATERAL VIEW explode(items) t AS it WHERE it.qty = 4 AND it.sku = 'Q'",
    },
    "duckdb": {
        "neg_index": "SELECT id FROM events WHERE scores[-1] = 7 AND scores[-2] = 6",
        "unnest": "SELECT id FROM events, unnest(scores) AS u(s) WHERE s > 90 AND s < 95",
        "not_contains": "SELECT id FROM events WHERE NOT list_contains(scores, 5)",
    },
    "trino": {
        "neg_element_at": "SELECT id FROM events WHERE element_at(scores, -1) = 8",
        "unnest": "SELECT id FROM events CROSS JOIN UNNEST(scores) AS u(s) WHERE u.s = 5",
    },
    "clickhouse": {
        "neg_index": "SELECT id FROM events WHERE scores[-1] = 8",
        "array_join": "SELECT id FROM events ARRAY JOIN scores AS s WHERE s = 5",
    },
    "snowflake": {"flatten": "SELECT id FROM events, LATERAL FLATTEN(input => scores) f WHERE f.value = 5"},
}


@pytest.mark.parametrize("dialect", sorted(GAP_CASES))
def test_negation_end_positions_and_unnest_are_guaranteed(dialect):
    ddl, _ = CASES[dialect]
    qs = GAP_CASES[dialect]
    w = Workload(dialect, ddl=(("events.sql", ddl),), queries=tuple(Query(k, q) for k, q in qs.items()))
    r = plan(w, seed=11, size="200KB")
    st = _statuses(r)
    assert {q: s["l0"] for q, s in st.items()} == dict.fromkeys(qs, "guaranteed"), {
        q: s.get("notes") for q, s in st.items() if s["l0"] != "guaranteed"
    }
    v = verify(r, w)
    assert v.ok, v.guaranteed_failures
    assert all(x.get("rows", 0) >= 1 and not x.get("error") for x in v.results), v.results


def test_end_positions_and_negation_preds():
    assert _preds("duckdb", "SELECT id FROM events WHERE scores[-1] = 7") == [("scores", "eq", 7, (("index_end", 1),))]
    assert _preds("spark", "SELECT id FROM events WHERE element_at(scores, -2) = 7") == [
        ("scores", "eq", 7, (("index_end", 2),))
    ]
    # a negative subscript is NULL (Spark) or an error (Trino): not used
    assert _preds("spark", "SELECT id FROM events WHERE scores[-1] = 7") == []
    assert _preds("spark", "SELECT id FROM events WHERE NOT array_contains(scores, 5)") == [
        ("scores", "not_null", None, ()),
        ("scores", "not_null", None, (("every", None),)),
        ("scores", "ne", 5, (("every", None),)),
    ]
