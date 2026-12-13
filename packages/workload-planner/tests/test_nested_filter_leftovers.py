"""Follow-ups to nested filters: negated and universal list quantifiers (NOT exists, forall,
all_match / any_match / none_match, arrayAll / arrayExists), positions of unnested elements
(posexplode, WITH ORDINALITY, FLATTEN's INDEX and PATH), FLATTEN of a map (KEY, VALUE) and DuckDB's
map functions (map_contains, map_contains_value, map_contains_entry, map_extract[_value]).
Each becomes guaranteed and returns rows on the witness check; DuckDB runs their translations."""

from __future__ import annotations

import duckdb
import pytest
import sqlglot
from test_nested_filters import CASES, _preds, _statuses

from workload_planner import Query, Workload, plan, verify
from workload_planner.verify.run import duckdb_sql

LEFTOVERS = {
    "spark": {
        "not_exists": "SELECT id FROM events WHERE NOT exists(scores, e -> e > 50)",
        "forall": "SELECT id FROM events WHERE forall(items, x -> x.qty > 2)",
        "not_forall": "SELECT id FROM events WHERE NOT forall(scores, e -> e < 1000)",
        "posexplode": "SELECT id FROM events LATERAL VIEW posexplode(tags) t AS pos, s WHERE pos = 1 AND s = 'b'",
        "posexplode_outer": (
            "SELECT id FROM events LATERAL VIEW OUTER posexplode(scores) t AS p, v WHERE p = 0 AND v > 5"
        ),
        "lateral_posexplode": "SELECT id FROM events, LATERAL posexplode(scores) AS t(p, v) WHERE t.p = 2 AND t.v = 9",
    },
    "trino": {
        "ordinality": (
            "SELECT id FROM events CROSS JOIN UNNEST(scores) WITH ORDINALITY AS u(s, n) WHERE n = 2 AND s = 8"
        ),
        "all_match": "SELECT id FROM events WHERE all_match(scores, e -> e >= 3)",
        "none_match": "SELECT id FROM events WHERE none_match(scores, e -> e = 5)",
        "any_match": "SELECT id FROM events WHERE any_match(scores, e -> e = 5)",
    },
    "duckdb": {
        "ordinality": "SELECT id FROM events, UNNEST(scores) WITH ORDINALITY AS u(s, n) WHERE n = 3 AND s = 4",
        "map_contains": "SELECT id FROM events WHERE map_contains(attrs, 'q')",
        "not_map_contains": "SELECT id FROM events WHERE NOT map_contains(attrs, 'q')",
        "map_contains_value": "SELECT id FROM events WHERE map_contains_value(attrs, 42)",
        "map_contains_entry": "SELECT id FROM events WHERE map_contains_entry(attrs, 'k', 7)",
        "map_extract_value": "SELECT id FROM events WHERE map_extract_value(attrs, 'z') = 8",
        "map_extract": "SELECT id FROM events WHERE map_extract(attrs, 'y')[1] = 9",
    },
    "clickhouse": {
        "array_all": "SELECT id FROM events WHERE arrayAll(e -> e > 3, scores)",
        "array_exists": "SELECT id FROM events WHERE arrayExists(e -> e = 6, scores)",
    },
    "snowflake": {
        "flatten_index": "SELECT id FROM events, LATERAL FLATTEN(input => scores) f WHERE f.index = 1 AND f.value = 5",
        "flatten_path": (
            "SELECT id FROM events, LATERAL FLATTEN(input => scores) f WHERE f.path = '[0]' AND f.value = 3"
        ),
        "flatten_key": "SELECT id FROM events, LATERAL FLATTEN(input => attrs) f WHERE f.key = 'k' AND f.value = 3",
        "flatten_map_value": "SELECT id FROM events, LATERAL FLATTEN(input => attrs) f WHERE f.value = 77",
        "table_flatten": "SELECT id FROM events, TABLE(FLATTEN(input => scores)) f WHERE f.index = 0 AND f.value = 2",
    },
}


@pytest.mark.parametrize("dialect", sorted(LEFTOVERS))
def test_leftover_forms_are_guaranteed_and_return_rows(dialect):
    ddl, _ = CASES[dialect]
    qs = LEFTOVERS[dialect]
    w = Workload(dialect, ddl=(("events.sql", ddl),), queries=tuple(Query(k, q) for k, q in qs.items()))
    r = plan(w, seed=11, size="200KB")
    st = _statuses(r)
    assert {q: s["l0"] for q, s in st.items()} == dict.fromkeys(qs, "guaranteed"), {
        q: s.get("notes") for q, s in st.items() if s["l0"] != "guaranteed"
    }
    v = verify(r, w)
    assert v.ok, v.guaranteed_failures
    assert all(x.get("rows", 0) >= 1 and not x.get("error") for x in v.results), v.results


def test_quantifier_preds():
    assert _preds("spark", "SELECT id FROM events WHERE NOT exists(scores, e -> e > 50)") == [
        ("scores", "not_null", None, ()),
        ("scores", "not_null", None, (("every", None),)),
        ("scores", "le", 50, (("every", None),)),
    ]
    assert _preds("trino", "SELECT id FROM events WHERE all_match(scores, e -> e >= 3)") == [
        ("scores", "not_null", None, ()),
        ("scores", "ge", 3, (("all", None),)),
    ]
    # NOT forall: one element fails the body
    assert _preds("spark", "SELECT id FROM events WHERE NOT forall(scores, e -> e < 9)") == [
        ("scores", "ge", 9, (("any", 1),)),
    ]
    assert _preds("duckdb", "SELECT id FROM events WHERE map_contains_value(attrs, 42)") == [
        ("attrs", "eq", 42, (("any", 1),)),
    ]


def test_positions_pin_the_element():
    # posexplode counts from 0, WITH ORDINALITY from 1, FLATTEN's INDEX from 0; the condition on the
    # position is used up and the element is the list's element at that index
    assert _preds(
        "spark", "SELECT id FROM events LATERAL VIEW posexplode(tags) t AS pos, s WHERE pos = 1 AND s = 'b'"
    ) == [
        ("tags", "present", None, (("index", 1),)),
        ("tags", "eq", "b", (("index", 1),)),
    ]
    assert _preds(
        "trino", "SELECT id FROM events CROSS JOIN UNNEST(scores) WITH ORDINALITY AS u(s, n) WHERE n = 2"
    ) == [
        ("scores", "present", None, (("index", 1),)),
    ]
    assert _preds("snowflake", "SELECT id FROM events, LATERAL FLATTEN(input => attrs) f WHERE f.key = 'k'") == [
        ("ATTRS", "present", None, (("key", "k"),)),
    ]
    assert _preds("snowflake", "SELECT id FROM events, LATERAL FLATTEN(input => scores) f WHERE f.path = '[3]'") == [
        ("SCORES", "present", None, (("index", 3),)),
    ]


def test_unpinned_positions_stay_approximate():
    qs = {
        "pos_range": "SELECT id FROM events LATERAL VIEW posexplode(tags) t AS pos, s WHERE pos > 1 AND s = 'b'",
        "two_positions": "SELECT id FROM events LATERAL VIEW posexplode(tags) t AS pos, s WHERE pos = 1 AND pos = 2",
        "not_exists_or": "SELECT id FROM events WHERE NOT exists(scores, e -> e > 3 OR e < 1)",
    }
    w = Workload("spark", ddl=(("events.sql", CASES["spark"][0]),), queries=tuple(Query(k, q) for k, q in qs.items()))
    r = plan(w, seed=1, size="200KB")
    assert {q: s["l0"] for q, s in _statuses(r).items()} == dict.fromkeys(qs, "approximate")
    assert verify(r, w).ok


def _duck(dialect: str, sql: str, plan: dict) -> list[tuple]:
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE events AS SELECT * FROM (VALUES (1, [1, 7]), (2, []), (3, [9, NULL]), (4, NULL), (5, [NULL])) "
        "AS v(id, scores)"
    )
    return sorted(con.execute(duckdb_sql(sqlglot.parse_one(sql, read=dialect), dialect, plan)).fetchall())


def test_quantifier_translations_keep_three_valued_results():
    p = {"tables": [{"name": "events", "columns": [{"name": "scores", "type": "list<int32>"}]}]}
    q = "SELECT id FROM events WHERE "
    # forall: true on an empty list, NULL when an element gives NULL and none fails
    assert _duck("spark", q + "forall(scores, e -> e > 0)", p) == [(1,), (2,)]
    # [9, NULL]: 9 > 8 and NULL > 8 is unknown, so forall is NULL and so is its NOT
    assert _duck("spark", q + "NOT forall(scores, e -> e > 8)", p) == [(1,)]
    assert _duck("trino", q + "any_match(scores, e -> e = 7)", p) == [(1,)]
    # NOT exists: [9, NULL] has an element > 8; [NULL] gives NULL; so only 1 and 2
    assert _duck("spark", q + "NOT exists(scores, e -> e > 8)", p) == [(1,), (2,)]
    assert _duck("trino", q + "none_match(scores, e -> e = 1)", p) == [(2,)]
    assert _duck("clickhouse", q + "arrayExists(e -> e > 8, scores)", p) == [(3,)]
