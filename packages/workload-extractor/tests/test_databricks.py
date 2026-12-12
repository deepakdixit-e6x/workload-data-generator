"""Databricks extractor: rendering, read-only checks, quoting, and the run path with a fake
connection. No workspace is needed; the live test at the end runs only with DATABRICKS_TEST_HOST."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
import sqlglot
from sqlglot import exp

from workload_extractor import extract
from workload_extractor.bundle_io import read_rows
from workload_extractor.engines import get_engine, implemented
from workload_extractor.engines.databricks import Databricks, like_pattern
from workload_extractor.scope import TableRef
from workload_extractor.sqlrender import NotReadOnly, check_read_only, check_show_create
from workload_models.bundle import ColumnEntry, DdlRecord, QueryRecord, TableEntry

INJECTION = "x'); DROP TABLE customer; --"
WEIRD = 'we"ird'
TICK = "back`tick"

SCOPES = [
    {"tables": ["main.sales.orders", "sales.customer", "lineitem"]},
    {"schemas": ["main.sales"]},
    {"schemas": ["sales"]},
    {"schemas": ["main.*"]},
    {"schemas": ["main.sales", "other.*"], "include": ["fct_*", "dim_?"], "exclude": ["*_bak"]},
]
STATS = [
    {},
    {"stats": True},
    {"stats": True, "stats_values": True},
    {"stats": True, "stats_values": True, "stats_sample": "12.5"},
    {"stats": True, "stats_columns": {"include": ["c_*"], "exclude": ["*_name"]}},
]
WINDOWS = [None, ("2026-11-01", "2026-12-01T06:30:00+05:30")]


def _col(table: str, column: str, ordinal: int, dtype: str, schema: str = "sales") -> ColumnEntry:
    return ColumnEntry(
        catalog="main",
        schema=schema,
        table=table,
        column=column,
        ordinal=str(ordinal),
        data_type=dtype,
        nullable="true",
    )


TABLES = [
    ("main", "sales", "customer", "table"),
    ("main", "sales", "orders", "table"),
    ("main", "sales", "big_orders", "view"),
    ("main", "sales", "mv_daily", "materialized_view"),
    ("main", WEIRD, INJECTION, "table"),
    ("main", WEIRD, TICK, "table"),
]
COLUMNS = [
    _col("customer", "c_id", 1, "bigint"),
    _col("customer", "c_name", 2, "string"),
    _col("customer", "c_blob", 3, "binary"),
    _col("customer", "c_flag", 4, "boolean"),
    _col("orders", "o_id", 1, "bigint"),
    _col("orders", "o_date", 2, "date"),
    _col("orders", "o_ts", 3, "timestamp_ntz"),
    _col("orders", "o_total", 4, "decimal(12,2)"),
    _col("orders", "o_tags", 5, "array<string>"),
    _col("orders", "o_attrs", 6, "map<string,int>"),
    _col("orders", "o_v", 7, "variant"),
    _col("orders", "o_at", 8, "timestamp"),
    _col("big_orders", "o_id", 1, "bigint"),
    _col(INJECTION, INJECTION, 1, "string", WEIRD),
    _col(TICK, TICK, 1, "varchar(10)", WEIRD),
]


@pytest.fixture
def discovered(tmp_path: Path) -> Path:
    """tables.csv and columns.csv as the customer's first round would write them."""
    from workload_extractor.bundle_io import write_rows

    write_rows(tmp_path / "tables.csv", TableEntry, TABLES)
    write_rows(tmp_path / "columns.csv", ColumnEntry, [list(c.model_dump(by_alias=True).values()) for c in COLUMNS])
    return tmp_path


def _all_sql(steps) -> list[str]:
    out = []
    for s in steps:
        if s.status == "ready":
            out += [s.sql] if s.sql else [sql for _, sql in s.per_table]
    return out


def _check(sql: str) -> None:
    if sql.startswith("SHOW CREATE"):
        check_show_create(sql, "databricks")
    else:
        check_read_only(sql, "databricks")
        assert isinstance(sqlglot.parse_one(sql, read="databricks"), exp.Query)


def test_engine_is_found():
    assert "databricks" in implemented()
    assert isinstance(get_engine("databricks"), Databricks)


@pytest.mark.parametrize("scope", SCOPES)
@pytest.mark.parametrize("stats", STATS)
@pytest.mark.parametrize("window", WINDOWS)
def test_every_step_renders_read_only(scope, stats, window, discovered):
    for disc in (None, discovered):
        steps = extract.render("databricks", **scope, **stats, window=window, discovered=disc)
        by = {s.name: s for s in steps}
        assert by["context"].status == by["list_tables"].status == by["list_columns"].status == "ready"
        assert by["query_history"].status == "ready"  # history needs no table list
        if disc is not None:
            assert by["ddl"].status == "ready" and by["ddl"].per_table
            if stats:
                assert by["table_stats"].status == by["column_stats"].status == "ready"
        sqls = _all_sql(steps)
        assert sqls
        for sql in sqls:
            _check(sql)
        # deterministic: rendering twice gives the same text
        again = extract.render("databricks", **scope, **stats, window=window, discovered=disc)
        assert _all_sql(again) == sqls


def test_step_columns_match_contracts(discovered):
    from workload_extractor.steps import SPEC_BY_NAME

    steps = extract.render("databricks", schemas=["main.sales"], stats=True, stats_values=True, discovered=discovered)
    for s in steps:
        if s.status != "ready" or not s.sql:
            continue
        tree = sqlglot.parse_one(s.sql, read="databricks")
        names = tree.named_selects
        if names == ["*"]:  # SELECT * FROM (... UNION ALL ...): the first branch names the columns
            inner = tree.find(exp.From).this.this
            while isinstance(inner, exp.Union):
                inner = inner.this
            names = inner.named_selects
        assert names == SPEC_BY_NAME[s.name].model.columns(), s.name


def test_names_are_lowercased():
    steps = {s.name: s for s in extract.render("databricks", tables=["Main.`Sales`.ORDERS"], include=["ORD*"])}
    sql = steps["list_tables"].sql
    # names are lower-cased, quoted or not; patterns match ignoring case, in SQL
    assert "`table_catalog` = 'main' AND `table_schema` = 'sales' AND `table_name` = 'orders'" in sql
    assert "lower(`table_name`) LIKE lower('ORD%')" in sql
    assert steps["ddl"].status == "needs_discovery"  # DDL waits for the discovered table list
    steps = {s.name: s for s in extract.render("databricks", schemas=["Main.*"])}
    assert "`table_catalog` = 'main' AND `table_schema` <> 'information_schema'" in steps["list_tables"].sql


def test_unqualified_names_use_the_session():
    sql = {s.name: s for s in extract.render("databricks", tables=["orders"])}["list_tables"].sql
    assert "`table_catalog` = current_catalog() AND `table_schema` = current_schema()" in sql


def test_like_patterns():
    assert like_pattern("tmp_*") == "tmp\\_%"
    assert like_pattern("a?b%c\\") == "a_b\\%c\\\\"
    with pytest.raises(ValueError):
        like_pattern("[ab]*")
    sql = {s.name: s for s in extract.render("databricks", schemas=["s"], exclude=["tmp_*"])}["list_tables"].sql
    assert "NOT (lower(`table_name`) LIKE lower('tmp\\\\_%'))" in sql  # the literal holds tmp\_%


def test_hostile_names_are_quoted(discovered):
    steps = extract.render(
        "databricks",
        schemas=['main.`we"ird`'],
        include=[INJECTION],
        stats=True,
        stats_values=True,
        stats_sample=50,
        discovered=discovered,
    )
    sqls = _all_sql(steps)
    text = "\n".join(sqls)
    assert "SHOW CREATE TABLE `main`.`we\"ird`.`x'); DROP TABLE customer; --`" in text
    assert 'SHOW CREATE TABLE `main`.`we"ird`.`back``tick`' in text
    assert "'x\\'); DROP TABLE customer; --'" in text  # string literal, backslash-escaped
    for sql in sqls:
        _check(sql)
        if not sql.startswith("SHOW"):
            assert not list(sqlglot.parse_one(sql, read="databricks").find_all(exp.Drop))
    # the hostile names survive parsing as whole identifiers and strings, never as SQL
    tree = sqlglot.parse_one({s.name: s for s in steps}["column_stats"].sql, read="databricks")
    idents = {i.name for i in tree.find_all(exp.Identifier)}
    strings = {s.this for s in tree.find_all(exp.Literal) if s.is_string}
    assert {INJECTION, TICK} <= idents and {INJECTION, TICK, WEIRD} <= strings


def test_show_create_uses_table_keyword_for_every_kind():
    eng = Databricks()
    for kind in ("table", "view", "materialized_view"):
        sql = eng.show_create(TableRef("c", WEIRD, TICK, kind))
        assert sql == 'SHOW CREATE TABLE `c`.`we"ird`.`back``tick`'
        check_show_create(sql, "databricks")


def test_history_window():
    def hist(**kw):
        return {s.name: s for s in extract.render("databricks", schemas=["s"], **kw)}["query_history"].sql

    default = hist()
    assert "`start_time` >= current_timestamp() - INTERVAL 30 DAYS" in default
    given = hist(window=("2026-11-01", "2026-12-01T06:30:00+05:30"))
    assert (
        "`start_time` >= CAST('2026-11-01T00:00:00Z' AS TIMESTAMP)"
        " AND `start_time` < CAST('2026-12-01T01:00:00Z' AS TIMESTAMP)" in given
    )
    assert "`statement_type` = 'SELECT'" in given and "ORDER BY `start_time`, `statement_id`" in given


def _column_stats(discovered, **kw) -> str:
    steps = extract.render("databricks", schemas=["main.sales"], stats=True, discovered=discovered, **kw)
    return {s.name: s for s in steps}["column_stats"].sql


def test_statistics_off_by_default_and_values_need_opt_in(discovered):
    steps = {s.name: s for s in extract.render("databricks", schemas=["main.sales"], discovered=discovered)}
    assert steps["table_stats"].status == steps["column_stats"].status == "skipped"
    plain = _column_stats(discovered)
    for word in ("min(", "max(`", "approx_percentile", "collect_list", "'min'", "'top_values'", "'quantiles'"):
        assert word not in plain, word
    assert "approx_count_distinct" in plain and "octet_length(`c_name`)" in plain and "'computed'" in plain
    values = _column_stats(discovered, stats_values=True)
    assert "approx_percentile(`o_total`" in values and "approx_percentile(`o_date`" in values
    assert "approx_percentile(`c_name`" not in values and "approx_percentile(`c_flag`" not in values
    assert "min(`c_flag`)" in values
    # TIMESTAMP values are reported as UTC time whatever the session time zone; TIMESTAMP_NTZ as stored
    assert "min(CAST(to_utc_timestamp(`o_at`, current_timezone()) AS TIMESTAMP_NTZ))" in values
    assert "approx_percentile(CAST(to_utc_timestamp(`o_at`, current_timezone()) AS TIMESTAMP_NTZ)" in values
    assert "min(`o_ts`)" in values
    # nested and unknown types: rows_examined and null_count only
    for c in ("o_tags", "o_attrs", "o_v"):
        assert f"approx_count_distinct(`{c}`)" not in values and f"min(`{c}`)" not in values
    with pytest.raises(ValueError):
        extract.render("databricks", schemas=["s"], stats_values=True)


def test_sampling_and_column_filters(discovered):
    sql = _column_stats(discovered, stats_sample=10, stats_columns={"exclude": ["*_NAME"]})  # ignoring case
    assert "TABLESAMPLE (10 PERCENT) REPEATABLE (42)" in sql and "'computed_sample'" in sql
    assert "`c_name`" not in sql
    steps = extract.render("databricks", schemas=["main.sales"], stats=True, stats_sample=10, discovered=discovered)
    table_stats = {s.name: s for s in steps}["table_stats"].sql
    assert "TABLESAMPLE" not in table_stats and "'computed'" in table_stats
    assert "`big_orders`" not in table_stats and "`mv_daily`" not in table_stats  # tables only


def test_url_and_target(monkeypatch):
    eng = Databricks()
    url = "databricks://dbc-1234.cloud.databricks.com/sql/1.0/warehouses/abc"
    assert eng.parse_url(url) == ("dbc-1234.cloud.databricks.com", "/sql/1.0/warehouses/abc")
    assert eng.target(url) == "dbc-1234.cloud.databricks.com"
    for bad in (
        "databricks://token:dapi123@host/sql/1.0/warehouses/abc",
        "databricks://host/sql/1.0/warehouses/abc?token=dapi123",
        "databricks://host",
        "jdbc://host/x",
    ):
        with pytest.raises(ValueError) as e:
            eng.parse_url(bad)
        assert "dapi123" not in str(e.value)
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    with pytest.raises(ValueError, match="DATABRICKS_TOKEN"):
        eng.connect(url)


# ---- run path with a fake DB-API connection --------------------------------------------------
class FakeCursor:
    def __init__(self, con: FakeConnection):
        self.con = con
        self.rows: list[tuple] = []
        self.description: list[tuple] | None = None

    def execute(self, sql: str) -> None:
        self.con.executed.append(sql)
        for key, (cols, rows) in self.con.answers.items():
            if key in sql:
                if isinstance(rows, Exception):
                    raise rows
                self.description = [(c, "string", None, None, None, None, None) for c in cols]
                self.rows = list(rows)
                return
        raise RuntimeError(f"no answer for {sql[:60]!r}")

    def fetchall(self) -> list[tuple]:
        return self.rows

    def fetchone(self) -> tuple | None:
        return self.rows[0] if self.rows else None

    def close(self) -> None:
        pass


class FakeConnection:
    def __init__(self, answers: dict):
        self.answers = answers
        self.executed: list[str] = []

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def close(self) -> None:
        pass


def _answers() -> dict:
    tab_cols = TableEntry.columns()
    return {
        "AS `server_time`": (
            ["server_time", "engine_version", "current_user", "current_role", "current_catalog", "current_schema"],
            [("2026-12-01T00:00:00.000Z", "4.0.0", "reader@example.com", None, "main", "default")],
        ),
        "FROM `system`.`information_schema`.`tables`": (tab_cols, [r for r in TABLES if r[1] == "sales"]),
        "FROM `system`.`information_schema`.`columns`": (
            ColumnEntry.columns(),
            [tuple(c.model_dump(by_alias=True).values()) for c in COLUMNS if c.schema_name == "sales"],
        ),
        "SHOW CREATE TABLE `main`.`sales`.`customer`": (
            ["createtab_stmt"],
            [("CREATE TABLE main.sales.customer (x INT)",)],
        ),
        "SHOW CREATE TABLE `main`.`sales`.`orders`": (
            ["createtab_stmt"],
            [("CREATE TABLE main.sales.orders (x INT)",)],
        ),
        "SHOW CREATE TABLE `main`.`sales`.`big_orders`": (
            ["createtab_stmt"],
            [("CREATE VIEW main.sales.big_orders AS SELECT 1",)],
        ),
        "SHOW CREATE TABLE `main`.`sales`.`mv_daily`": (["createtab_stmt"], PermissionError("PERMISSION_DENIED")),
        "FROM `system`.`query`.`history`": (
            QueryRecord.columns(),
            [("01ef", "SELECT 1", None, None, "succeeded", "2026-11-30T10:00:00.123Z", "5", "1", "0", "0")],
        ),
        "'row_count' AS `metric`": (
            ["catalog", "schema", "table", "metric", "value", "source"],
            [("main", "sales", "customer", "row_count", "3", "computed")],
        ),
        "approx_count_distinct": (
            ["catalog", "schema", "table", "column", "metric", "value", "source"],
            [("main", "sales", "customer", "c_name", "avg_length", "10/3", "computed")],
        ),
    }


def test_run_with_fake_connection(tmp_path):
    con = FakeConnection(_answers())
    m = extract.run("databricks", connection=con, schemas=["Main.Sales"], out_dir=tmp_path / "b", stats=True)
    by = {s.name: s for s in m.steps}
    assert {n: s.status for n, s in by.items()} == dict.fromkeys(
        ("context", "list_tables", "list_columns", "ddl", "query_history", "table_stats", "column_stats"), "ok"
    )
    assert by["ddl"].rows == 3
    assert by["ddl"].note.startswith("1 of 4 tables failed; first: main.sales.mv_daily: PermissionError")
    ddl = read_rows(tmp_path / "b" / "ddl.jsonl", DdlRecord)
    assert [(d.name, d.kind) for d in ddl] == [("customer", "table"), ("orders", "table"), ("big_orders", "view")]
    assert m.engine == "databricks" and m.user == "reader@example.com" and m.target == "main"
    assert (m.resolved_tables, m.resolved_views) == (2, 2)
    for sql in con.executed:
        _check(sql)
    hist = read_rows(tmp_path / "b" / "query_history.jsonl", QueryRecord)
    assert hist[0].status == "succeeded"


def test_script_and_finalize_assemble_ddl(tmp_path):
    out = tmp_path / "bundle"
    out.mkdir()
    req = extract.request_for(schemas=["main.sales"])
    first = extract.script("databricks", extract.render("databricks", schemas=["main.sales"]), str(out), req)
    assert "-- step query_history: save as" in first and "-- needs_discovery" in first
    # the customer saves the first round's results
    from workload_extractor.bundle_io import write_rows

    answers = _answers()
    write_rows(out / "tables.csv", TableEntry, answers["FROM `system`.`information_schema`.`tables`"][1])
    write_rows(out / "columns.csv", ColumnEntry, answers["FROM `system`.`information_schema`.`columns`"][1])
    steps = extract.render("databricks", schemas=["main.sales"], discovered=out)
    text = extract.script("databricks", steps, str(out), req)
    assert f"-- save as {out}/ddl/0004.sql\nSHOW CREATE TABLE `main`.`sales`.`mv_daily`;" in text
    ddl_step = {s.name: s for s in steps}["ddl"]
    (out / "ddl").mkdir()
    for i, (ref, sql) in enumerate(ddl_step.per_table, 1):
        if ref.name != "mv_daily":  # one table the customer could not export
            (out / "ddl" / f"{i:04d}.sql").write_text(answers[sql][1][0][0] + "\n", encoding="utf-8")
    m = extract.finalize("databricks", out, req)
    ddl = {s.name: s for s in m.steps}["ddl"]
    assert (ddl.status, ddl.rows, ddl.note) == ("ok", 3, "1 of 4 table files missing")
    names = [json.loads(x)["name"] for x in (out / "ddl.jsonl").read_text().splitlines()]
    assert names == ["customer", "orders", "big_orders"]  # in tables.csv order


def test_doc_example_renders():
    steps = extract.render("databricks", **Databricks.doc_example)
    for sql in _all_sql(steps):
        _check(sql)


def test_check_rejects_writes_in_databricks_dialect():
    for bad in ("DROP TABLE t", "SELECT 1; SELECT 2", "INSERT INTO t VALUES (1)", "DESCRIBE DETAIL t"):
        with pytest.raises(NotReadOnly):
            check_read_only(bad, "databricks")


# ---- live workspace (skipped unless configured) ---------------------------------------------
@pytest.mark.engine
@pytest.mark.skipif(not os.environ.get("DATABRICKS_TEST_HOST"), reason="DATABRICKS_TEST_HOST not set")
def test_live_workspace(tmp_path):
    """DATABRICKS_TEST_HOST, DATABRICKS_TEST_HTTP_PATH, DATABRICKS_TOKEN and DATABRICKS_TEST_SCHEMA
    (catalog.schema) select the workspace and what to extract."""
    url = f"databricks://{os.environ['DATABRICKS_TEST_HOST']}{os.environ['DATABRICKS_TEST_HTTP_PATH']}"
    m = extract.run(
        "databricks",
        url=url,
        schemas=[os.environ["DATABRICKS_TEST_SCHEMA"]],
        out_dir=tmp_path / "b",
        stats=True,
        stats_values=True,
        window=None,
    )
    by = {s.name: s for s in m.steps}
    assert all(by[n].status == "ok" for n in ("context", "list_tables", "list_columns", "ddl")), m.steps
    assert by["table_stats"].status in ("ok", "skipped") and by["column_stats"].status in ("ok", "skipped")
