"""Snowflake extractor: rendering, quoting, name case, statistics options and the script form.

No Snowflake account is needed for these tests: they check the rendered SQL (it parses as one
read-only Snowflake query, names are quoted and escaped) and the connection arguments. The live test
at the end runs only when SNOWFLAKE_TEST_ACCOUNT is set.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
import sqlglot
from sqlglot import exp

from workload_extractor import extract
from workload_extractor.engines import get_engine
from workload_extractor.engines.snowflake import (
    PASSWORD_ENV,
    QUANTILES,
    QUERY_TAG,
    connect_args,
    glob_to_like,
)
from workload_extractor.scope import make_scope
from workload_extractor.sqlrender import check_read_only
from workload_extractor.steps import Step

INJECTION = "x'); DROP TABLE customer; --"
WEIRD_SCHEMA = 'we"ird'
STEPS = ["context", "list_tables", "list_columns", "ddl", "query_history", "table_stats", "column_stats"]

COLUMNS = [
    ("C_TEXT", "VARCHAR(100)"),
    ("C_NUM", "NUMBER(12,2)"),
    ("C_FLOAT", "FLOAT"),
    ("C_DATE", "DATE"),
    ("C_TIME", "TIME(9)"),
    ("C_NTZ", "TIMESTAMP_NTZ(9)"),
    ("C_LTZ", "TIMESTAMP_LTZ(9)"),
    ("C_BIN", "BINARY(8)"),
    ("C_BOOL", "BOOLEAN"),
    ("C_VAR", "VARIANT"),
    ("C_ARR", "ARRAY"),
    ("C_EMAIL", "VARCHAR(50)"),
]


def _csv(*cells: str) -> str:
    return ",".join('"' + c.replace('"', '""') + '"' for c in cells) + "\n"


@pytest.fixture
def discovered(tmp_path: Path) -> Path:
    """tables.csv and columns.csv as a first round would return them: one ordinary table, the hostile
    table in schema we"ird, and a view."""
    d = tmp_path / "found"
    d.mkdir()
    tables = [("SALES", "PUBLIC", "ORDERS", "table"), ("SALES", WEIRD_SCHEMA, INJECTION, "table")]
    tables.append(("SALES", "PUBLIC", "BIG_ORDERS", "view"))
    (d / "tables.csv").write_text(_csv("catalog", "schema", "name", "kind") + "".join(_csv(*t) for t in tables))
    rows = _csv("catalog", "schema", "table", "column", "ordinal", "data_type", "nullable")
    for cat, sch, name, _ in tables:
        for i, (col, dtype) in enumerate(COLUMNS, 1):
            rows += _csv(cat, sch, name, col, str(i), dtype, "true")
    (d / "columns.csv").write_text(rows)
    return d


def _ready(steps: list[Step]) -> dict[str, str]:
    """SQL of each ready step; a per-table step's statements joined by newlines."""
    return {s.name: s.sql or "\n".join(sql for _, sql in s.per_table) for s in steps if s.status == "ready"}


def _statements(steps: list[Step]) -> list[tuple[str, str]]:
    out = []
    for s in steps:
        if s.status == "ready":
            out += [(s.name, s.sql)] if s.sql else [(s.name, sql) for _, sql in s.per_table]
    return out


def _ddl_names(steps: list[Step]) -> list[str]:
    """The name argument of every GET_DDL call of the per-table DDL step."""
    st = next(s for s in steps if s.name == "ddl")
    assert st.status == "ready" and st.sql is None and st.per_table
    out = []
    for _, sql in st.per_table:
        call = next(f for f in _parse(sql).find_all(exp.Anonymous) if f.name.upper() == "GET_DDL")
        out.append(call.expressions[1].this)
    return out


def _parse(sql: str) -> exp.Expression:
    check_read_only(sql, "snowflake")
    return sqlglot.parse_one(sql, read="snowflake")


SCOPES = [
    {"tables": ["SALES.PUBLIC.ORDERS", "sales.public.lineitem"]},
    {"schemas": ["SALES.PUBLIC"]},
    {"schemas": ["SALES.*"]},
    {"schemas": ["PUBLIC", "OTHER_DB.S1"], "include": ["FCT_*", "DIM_?"], "exclude": ["*_BAK"]},
]
OPTIONS = [
    {},
    {"stats": True},
    {"stats": True, "stats_values": True},
    {"stats": True, "stats_values": True, "stats_sample": "12.5"},
    {"window": ("2026-11-01", "2026-12-01T06:00:00+02:00")},
    {"stats": True, "stats_columns": {"include": ["C_*"], "exclude": ["*_EMAIL"]}},
]


@pytest.mark.parametrize("scope", SCOPES)
@pytest.mark.parametrize("opts", OPTIONS)
def test_every_step_renders_read_only_snowflake(scope, opts, discovered):
    for disc in (None, discovered):
        steps = extract.render("snowflake", discovered=disc, **scope, **opts)
        assert [s.name for s in steps] == STEPS
        for name, sql in _statements(steps):
            assert isinstance(_parse(sql), exp.Query), name
        status = {s.name: s.status for s in steps}
        assert status["query_history"] == "ready"
        if disc is None:
            assert status["ddl"] == "needs_discovery"  # even with explicit tables: kinds come from list_tables
        else:
            assert status["ddl"] == "ready"
            if opts.get("stats"):
                assert status["table_stats"] == status["column_stats"] == "ready"


def test_contract_columns_in_order(discovered):
    from workload_extractor.steps import SPEC_BY_NAME

    steps = extract.render("snowflake", schemas=["SALES.PUBLIC"], discovered=discovered, stats=True, stats_values=True)
    for name, sql in _statements(steps):
        tree = _parse(sql)
        if name == "ddl":
            assert tree.named_selects == ["sql"]  # per table: the value column only
            continue
        assert tree.named_selects == SPEC_BY_NAME[name].model.columns() or tree.named_selects == ["*"], name
        outer = sqlglot.parse_one(f"SELECT * FROM ({sql}) AS x", read="snowflake")
        assert outer is not None


def test_names_follow_snowflake_case_rules(tmp_path):
    eng = get_engine("snowflake")
    assert (eng.dialect, eng.name_case) == ("snowflake", "upper")
    scope = make_scope(eng.dialect, ['sales.public."MixedCase"', "Sales.Public.Orders"], None, case=eng.name_case)
    assert [(t.catalog, t.schema, t.name) for t in scope.tables] == [
        ("SALES", "PUBLIC", "MixedCase"),
        ("SALES", "PUBLIC", "ORDERS"),
    ]
    scope = make_scope(eng.dialect, None, ['"lower_db".s', "db.*", '"Quoted"'], case=eng.name_case)
    assert [(s.catalog, s.schema) for s in scope.schemas] == [(None, "Quoted"), ("DB", None), ("lower_db", "S")]
    sql = _ready(extract.render("snowflake", tables=["sales.public.orders"]))["list_tables"]
    assert '"SALES".INFORMATION_SCHEMA.TABLES' in sql and "TABLE_NAME = 'ORDERS'" in sql
    sql = _ready(extract.render("snowflake", tables=['sales.public."orders"']))["list_tables"]
    assert "TABLE_NAME = 'orders'" in sql


def test_scope_one_information_schema_per_database():
    sql = _ready(extract.render("snowflake", schemas=["PUBLIC", "B.S", "A.*"]))["list_tables"]
    assert sql.index('"A".INFORMATION_SCHEMA') < sql.index('"B".INFORMATION_SCHEMA')
    assert "FROM INFORMATION_SCHEMA.TABLES" in sql  # current database for PUBLIC
    assert sql.count("UNION SELECT") == 2
    hist = _ready(extract.render("snowflake", schemas=["PUBLIC", "B.S", "A.*"]))["query_history"]
    assert "DATABASE_NAME IN (CURRENT_DATABASE(), 'A', 'B')" in hist


def test_include_exclude_patterns():
    assert glob_to_like("FCT_*") == "FCT!_%"
    assert glob_to_like("a?b%c!") == "a_b!%c!!"
    with pytest.raises(ValueError):
        glob_to_like("[ab]*")
    # patterns match ignoring case (name_case "upper"), as typed
    sql = _ready(extract.render("snowflake", schemas=["S"], include=["fct_*"], exclude=["*_BAK"]))["list_tables"]
    assert "AND (TABLE_NAME ILIKE 'fct!_%' ESCAPE '!')" in sql
    assert "AND NOT (TABLE_NAME ILIKE '%!_BAK' ESCAPE '!')" in sql


def test_hostile_names_are_quoted_everywhere(discovered):
    steps = extract.render(
        "snowflake",
        tables=[f'SALES."{WEIRD_SCHEMA.replace(chr(34), chr(34) * 2)}"."{INJECTION}"'],
        discovered=discovered,
        stats=True,
        stats_values=True,
        stats_sample=5,
    )
    sqls = _ready(steps)
    for name, sql in _statements(steps):
        tree = _parse(sql)
        # the injected DROP never becomes SQL: it only appears inside literals and quoted identifiers
        assert not list(tree.find_all(exp.Drop)), name
    names = _ddl_names(steps)
    assert '"SALES"."we""ird"."x\'); DROP TABLE customer; --"' in names
    # the GET_DDL argument is itself a properly quoted three-part name
    target = exp.to_table(next(n for n in names if "DROP" in n), dialect="snowflake")
    assert (target.catalog, target.db, target.name) == ("SALES", WEIRD_SCHEMA, INJECTION)
    assert all(p.quoted for p in target.parts)
    stats = sqls["column_stats"]
    tables = [t for t in _parse(stats).find_all(exp.Table) if t.name == INJECTION]
    assert tables and {(t.catalog, t.db) for t in tables} == {("SALES", WEIRD_SCHEMA)}
    assert all(p.quoted for t in tables for p in t.parts)
    lists = sqls["list_tables"]
    assert "TABLE_NAME = 'x\\'); DROP TABLE customer; --'" in lists and "TABLE_SCHEMA = 'we\"ird'" in lists


def test_backslash_in_names_is_escaped(tmp_path):
    (tmp_path / "tables.csv").write_text(_csv("catalog", "schema", "name", "kind") + _csv("DB", "S", "a\\b'c", "view"))
    (tmp_path / "columns.csv").write_text(
        _csv("catalog", "schema", "table", "column", "ordinal", "data_type", "nullable")
    )
    steps = extract.render("snowflake", tables=['DB.S."a\\b\'c"'], discovered=tmp_path)
    assert _ddl_names(steps) == ['"DB"."S"."a\\b\'c"']
    assert "GET_DDL('VIEW', " in _ready(steps)["ddl"]


def test_statistics_off_by_default_and_values_need_opt_in(discovered):
    status = {s.name: s.status for s in extract.render("snowflake", schemas=["SALES.PUBLIC"], discovered=discovered)}
    assert status["table_stats"] == status["column_stats"] == "skipped"
    plain = _ready(extract.render("snowflake", schemas=["SALES.PUBLIC"], discovered=discovered, stats=True))
    for word in ("MIN(", "PERCENTILE_DISC", "LISTAGG", "'min'", "'top_values'", "'quantiles'"):
        assert word not in plain["column_stats"], word
    for word in ("APPROX_COUNT_DISTINCT", "OCTET_LENGTH", "'avg_length'", "'null_count'", "'rows_examined'"):
        assert word in plain["column_stats"], word
    assert "SAMPLE" not in plain["column_stats"] and "'computed'" in plain["column_stats"]
    assert "'metadata'" in plain["table_stats"] and "ROW_COUNT" in plain["table_stats"]
    values = _ready(
        extract.render("snowflake", schemas=["SALES.PUBLIC"], discovered=discovered, stats=True, stats_values=True)
    )["column_stats"]
    for word in ("'min'", "'max'", "'top_values'", "'quantiles'", "LIMIT 20"):
        assert word in values, word
    assert values.count("PERCENTILE_DISC(0.99)") == 2 * 6  # 2 tables x (number, float, date, time, ntz, ltz)
    with pytest.raises(ValueError):
        extract.render("snowflake", schemas=["S"], stats_values=True)


def test_statistics_columns_types_and_sampling(discovered):
    sql = _ready(
        extract.render(
            "snowflake",
            tables=["SALES.PUBLIC.ORDERS"],
            discovered=discovered,
            stats=True,
            stats_values=True,
            stats_sample=10,
            stats_columns={"exclude": ["*_EMAIL", "C_TIME"]},
        )
    )["column_stats"]
    assert '"C_EMAIL"' not in sql and '"C_TIME"' not in sql
    assert '"BIG_ORDERS"' not in sql  # views get no statistics
    assert "SAMPLE BERNOULLI (10) SEED (42)" in sql and "'computed_sample'" in sql
    tree = _parse(sql)
    samples = list(tree.find_all(exp.TableSample))
    assert samples and all(s.args.get("seed") is not None for s in samples)
    # nested columns: rows and null count only
    assert 'COUNT("C_VAR")' in sql and 'APPROX_COUNT_DISTINCT("C_VAR")' not in sql
    # byte lengths for text and binary only
    assert 'OCTET_LENGTH("C_TEXT")' in sql and 'OCTET_LENGTH("C_BIN")' in sql and 'OCTET_LENGTH("C_NUM")' not in sql
    # quantiles use the same points as DuckDB
    assert QUANTILES == ("0", "0.01", "0.05", "0.25", "0.5", "0.75", "0.95", "0.99", "1")
    # values are formatted explicitly, never by session settings
    assert "CONVERT_TIMEZONE('UTC', MIN(\"C_LTZ\"))" in sql and "TO_VARCHAR(\"C_BIN\", 'HEX')" in sql
    # top values: DuckDB's JSON shape, ordered by count then value
    assert '\'{"value":\' || TO_JSON(TO_VARIANT("v")) || \',"count":\'' in sql
    assert 'WITHIN GROUP (ORDER BY "k" DESC, "v")' in sql


def test_history_window_and_status_mapping():
    sql = _ready(extract.render("snowflake", schemas=["DB.S"], window=("2026-11-01", "2026-12-01T06:00:00+02:00")))[
        "query_history"
    ]
    assert "START_TIME >= TO_TIMESTAMP_TZ('2026-11-01 00:00:00 +00:00'" in sql
    assert "START_TIME < TO_TIMESTAMP_TZ('2026-12-01 04:00:00 +00:00'" in sql
    assert "SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY" in sql and "QUERY_TYPE = 'SELECT'" in sql
    assert "ORDER BY START_TIME, QUERY_ID" in sql and f"<> '{QUERY_TAG}'" in sql
    assert '\'YYYY-MM-DD"T"HH24:MI:SS.FF3"Z"\'' in sql
    for status in ("'succeeded'", "'failed'", "'cancelled'", "'unknown'"):
        assert status in sql
    default = _ready(extract.render("snowflake", schemas=["DB.S"]))["query_history"]
    assert "DATEADD(day, -30, CURRENT_TIMESTAMP())" in default


def test_rendering_is_deterministic(discovered):
    kw = {"schemas": ["SALES.PUBLIC", "B.*"], "discovered": discovered, "stats": True, "stats_values": True}
    a = extract.render("snowflake", **kw)
    b = extract.render("snowflake", **{**kw, "schemas": ["B.*", "SALES.PUBLIC"]})
    assert a == b
    req = extract.request_for(schemas=["SALES.PUBLIC"])
    assert extract.script("snowflake", a, request=req) == extract.script("snowflake", b, request=req)


def test_script_form(discovered):
    steps = extract.render("snowflake", schemas=["SALES.PUBLIC"], discovered=discovered, stats=True)
    text = extract.script("snowflake", steps, out_dir="bundle", request=extract.request_for(schemas=["SALES.PUBLIC"]))
    assert text.startswith("-- workload-extractor: snowflake extraction queries\n")
    for st in steps:
        assert f"-- step {st.name}: save as bundle/{st.output}" in text
        if st.sql:
            assert st.sql + ";" in text
    assert "Snowsight" in text and '"schemas": ["SALES.PUBLIC"]' in text
    first = extract.script("snowflake", extract.render("snowflake", schemas=["SALES.PUBLIC"]))
    assert "-- needs_discovery:" in first and "-- skipped: statistics are off" in first
    # DDL: one query for all tables in the script (saved as ddl.jsonl), not one file per table
    ddl = text[text.index("-- step ddl: save as bundle/ddl.jsonl") :].split(";\n", 1)[0]
    assert ddl.count("GET_DDL(") == 3 and "bundle/ddl/0001.sql" not in text
    _parse(ddl.split("\n", 1)[1])


class _Cursor:
    """DB-API cursor answering the extractor's queries from fixed rows. GET_DDL of a table whose
    name contains "DENIED" fails, as a table without privilege would."""

    def __init__(self, tables: list[tuple[str, str, str, str]]):
        self.tables, self.description, self.rows = tables, None, []

    def execute(self, sql: str) -> None:
        if sql.startswith("SELECT GET_DDL("):
            if "DENIED" in sql:
                raise RuntimeError("002003 (02000): SQL compilation error: does not exist or not authorized")
            self.description, self.rows = [("sql",)], [("create or replace TABLE X (A NUMBER(38,0));",)]
            return
        step = next(st for st in STEPS if f'AS "{_FIRST[st]}"' in sql)
        from workload_extractor.steps import SPEC_BY_NAME

        self.description = [(c,) for c in SPEC_BY_NAME[step].model.columns()]
        self.rows = {
            "context": [("2026-12-12 00:00:00.000 +00:00", "9.0.0", "ME", "R", "SALES", "PUBLIC")],
            "list_tables": self.tables,
            "list_columns": [(*t[:3], "A", "1", "NUMBER(38,0)", "true") for t in self.tables],
        }.get(step, [])

    def fetchall(self) -> list[tuple]:
        return self.rows

    def fetchone(self) -> tuple | None:
        return self.rows[0] if self.rows else None

    def close(self) -> None:
        pass


_FIRST = {
    "context": "server_time",
    "list_tables": "kind",
    "list_columns": "nullable",
    "ddl": "sql",
    "query_history": "query_id",
    "table_stats": "metric",
    "column_stats": "column",
}


class _Connection:
    def __init__(self, tables):
        self.tables = tables

    def cursor(self) -> _Cursor:
        return _Cursor(self.tables)


def test_run_ddl_per_table_survives_an_unreadable_table(tmp_path):
    tables = [("SALES", "PUBLIC", "DENIED", "table"), ("SALES", "PUBLIC", "ORDERS", "table")]
    m = extract.run("snowflake", connection=_Connection(tables), schemas=["sales.public"], out_dir=tmp_path)
    ddl = next(s for s in m.steps if s.name == "ddl")
    assert (ddl.status, ddl.rows) == ("ok", 1) and "1 of 2 tables failed" in (ddl.note or "")
    rows = [json.loads(x) for x in (tmp_path / "ddl.jsonl").read_text().splitlines()]
    assert [(r["name"], r["kind"]) for r in rows] == [("ORDERS", "table")]


def test_connection_arguments_never_take_secrets_from_the_url():
    env = {PASSWORD_ENV: "pw"}
    args = connect_args("snowflake://me@acme-xy123/SALES?warehouse=WH&role=READER", env)
    assert args["account"] == "acme-xy123" and args["user"] == "me" and args["database"] == "SALES"
    assert (args["warehouse"], args["role"], args["password"]) == ("WH", "READER", "pw")
    assert args["session_parameters"] == {"QUERY_TAG": QUERY_TAG}
    assert "password" not in connect_args("snowflake://me@acct?authenticator=externalbrowser", env)
    assert connect_args("snowflake://me@acct?authenticator=oauth", {"SNOWFLAKE_TOKEN": "t"})["token"] == "t"
    key = connect_args("snowflake://me@acct", {"SNOWFLAKE_PRIVATE_KEY_FILE": "/k.p8"})
    assert key["private_key_file"] == "/k.p8" and "password" not in key
    for bad in (
        "snowflake://me:secret@acct/DB",
        "snowflake://acct/DB",
        "postgres://me@acct/DB",
        "snowflake://me@acct/DB?password=x",
        "snowflake://me@acct/DB?authenticator=snowflake_jwt",
    ):
        with pytest.raises(ValueError):
            connect_args(bad, env)
    with pytest.raises(ValueError):
        connect_args("snowflake://me@acct/DB", {})
    eng = get_engine("snowflake")
    assert eng.target("snowflake://me@acme-xy123/SALES?warehouse=WH") == "snowflake://acme-xy123/SALES"


def test_docs_example_renders():
    eng = get_engine("snowflake")
    assert eng.doc_example == {"schemas": ["MY_DB.MY_SCHEMA"]}
    sql = _ready(extract.render("snowflake", **eng.doc_example))["list_tables"]
    assert '"MY_DB".INFORMATION_SCHEMA.TABLES' in sql and "TABLE_SCHEMA = 'MY_SCHEMA'" in sql


@pytest.mark.engine
@pytest.mark.skipif(not os.environ.get("SNOWFLAKE_TEST_ACCOUNT"), reason="SNOWFLAKE_TEST_ACCOUNT not set")
def test_live_snowflake(tmp_path):
    """Live run: SNOWFLAKE_TEST_ACCOUNT, SNOWFLAKE_TEST_USER, SNOWFLAKE_TEST_SCHEMA (DB.SCHEMA), optional
    SNOWFLAKE_TEST_WAREHOUSE / SNOWFLAKE_TEST_ROLE, and the password in SNOWFLAKE_PASSWORD (or key file)."""
    e = os.environ
    query = "&".join(
        f"{k}={e[v]}"
        for k, v in (("warehouse", "SNOWFLAKE_TEST_WAREHOUSE"), ("role", "SNOWFLAKE_TEST_ROLE"))
        if e.get(v)
    )
    url = f"snowflake://{e['SNOWFLAKE_TEST_USER']}@{e['SNOWFLAKE_TEST_ACCOUNT']}" + (f"?{query}" if query else "")
    m = extract.run(
        "snowflake",
        url=url,
        schemas=[e["SNOWFLAKE_TEST_SCHEMA"]],
        out_dir=tmp_path,
        stats=True,
        stats_values=True,
        stats_sample=10,
    )
    by = {s.name: s for s in m.steps}
    for name in ("context", "list_tables", "list_columns", "ddl", "table_stats", "column_stats"):
        assert by[name].status == "ok", (name, by[name].note)
    assert by["query_history"].status in ("ok", "failed")  # failed without ACCOUNT_USAGE access
