"""Spark extractor: metadata commands, row conversion, History Server parsing, the PySpark script and
the run path, offline with a fake SparkSession and a local fake History Server. The live tests at
the end run only with SPARK_TEST_THRIFT_URL / SPARK_TEST_HISTORY_URL / SPARK_TEST_LOCAL_SESSION."""

from __future__ import annotations

import json
import os
import sys
import threading
import time
import types
from collections.abc import Iterator
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
import sqlglot
from sqlglot import exp

from workload_extractor import extract
from workload_extractor.bundle_io import read_rows
from workload_extractor.engines import get_engine, implemented
from workload_extractor.engines import spark as spark_mod
from workload_extractor.engines.spark import (
    SessionConnection,
    Spark,
    attempts,
    fetch_sql,
    history_rows,
    is_query,
)
from workload_extractor.scope import SchemaRef, ScopeError, TableRef, make_scope
from workload_extractor.sqlrender import NotReadOnly, check_metadata_command, check_read_only, check_show_create
from workload_extractor.steps import SPEC_BY_NAME, Options
from workload_models.bundle import ColumnEntry, QueryRecord, TableEntry

INJECTION = "x'); DROP TABLE customer; --"
WEIRD = 'we"ird col'
TICK = "back`tick"
STEPS = ("context", "list_tables", "list_columns", "ddl", "query_history", "table_stats", "column_stats")


def _check(sql: str) -> None:
    if sql.startswith("SHOW CREATE"):
        check_show_create(sql, "spark")
    elif sql.startswith(("SHOW ", "DESCRIBE ")):
        check_metadata_command(sql, "spark")
    else:
        check_read_only(sql, "spark")
        assert isinstance(sqlglot.parse_one(sql, read="spark"), exp.Query)


def _all_sql(steps) -> list[str]:
    out = []
    for s in steps:
        if s.status == "ready":
            out += [s.sql] if s.sql else [sql for _, sql in s.per_table]
    return out


# ---- the fake metastore: what SHOW TABLES / VIEWS and DESCRIBE return --------------------------
TABLES = {  # (schema, name) -> (kind, [(column, type)], partition columns)
    ("sales", "customer"): ("table", [("c_id", "bigint"), ("c_name", "string"), ("c_blob", "binary")], []),
    ("sales", "orders"): (
        "table",
        [("o_id", "bigint"), ("o_at", "timestamp"), ("o_total", "decimal(12,2)"), ("o_tags", "array<string>")]
        + [("o_date", "date")],
        ["o_date"],
    ),
    ("sales", "big_orders"): ("view", [("o_id", "bigint")], []),
    ("sales", "tmp_scratch"): ("table", [("x", "int")], []),
    ("sales", "hostile"): (
        "table",
        [(WEIRD, "string"), (INJECTION, "int"), (TICK, "int"), ("# Partition Information", "string")],
        [],
    ),
    ("other", "events"): ("table", [("e_id", "bigint")], []),
}


def _show_tables(schema: str, views: bool) -> list[dict]:
    rows = [
        {"namespace": s, ("viewName" if views else "tableName"): n, "isTemporary": False}
        for (s, n), (kind, _, _) in sorted(TABLES.items())
        if s == schema and (kind == "view" or not views)
    ]
    # session temporary views show up in every schema
    return [*rows, {"namespace": "", ("viewName" if views else "tableName"): "tmpv", "isTemporary": True}]


def _describe(schema: str, name: str) -> list[dict]:
    _, cols, parts = TABLES[(schema, name)]
    rows = [{"col_name": c, "data_type": t, "comment": None} for c, t in cols]
    if parts:
        rows.append({"col_name": "# Partition Information", "data_type": "", "comment": ""})
        rows.append({"col_name": "# col_name", "data_type": "data_type", "comment": "comment"})
        rows += [{"col_name": c, "data_type": t, "comment": None} for c, t in cols if c in parts]
    return rows


def _ident(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _answer(sql: str) -> tuple[list[str], list[dict]]:
    """The fake engine: the result of one statement as column names and rows."""
    for (s, n), (kind, _, _) in TABLES.items():
        ref = f"{_ident(s)}.{_ident(n)}"
        if sql == f"SHOW CREATE TABLE {ref}":
            if n == "tmp_scratch":
                raise PermissionError("no privilege")
            create = "VIEW" if kind == "view" else "TABLE"
            return ["createtab_stmt"], [{"createtab_stmt": f"CREATE {create} {s}.{n} (...)\n"}]
        if sql == f"DESCRIBE TABLE {ref}":
            return ["col_name", "data_type", "comment"], _describe(s, n)
    for s in {s for s, _ in TABLES}:
        if sql == f"SHOW TABLES IN {_ident(s)}":
            return ["namespace", "tableName", "isTemporary"], _show_tables(s, False)
        if sql == f"SHOW VIEWS IN {_ident(s)}":
            return ["namespace", "viewName", "isTemporary"], _show_tables(s, True)
    if sql.startswith("SHOW TABLES IN `missing`"):
        raise RuntimeError("[SCHEMA_NOT_FOUND] The schema `missing` cannot be found")
    if "AS `server_time`" in sql:
        cols = ["server_time", "engine_version", "current_user", "current_role", "current_catalog", "current_schema"]
        vals = ["2026-12-01T12:00:00.000Z", "4.3.0 abc", "reader", None, "spark_catalog", "default"]
        return cols, [dict(zip(cols, vals, strict=True))]
    if "'row_count' AS `metric`" in sql:
        cols = ["catalog", "schema", "table", "metric", "value", "source"]
        return cols, [dict(zip(cols, [None, "sales", "customer", "row_count", "3", "computed"], strict=True))]
    if "inline(array(" in sql:
        cols = ["catalog", "schema", "table", "column", "metric", "value", "source"]
        return cols, [
            dict(zip(cols, [None, "sales", "customer", "c_name", "avg_length", "10/3", "computed"], strict=True))
        ]
    raise RuntimeError(f"no answer for {sql[:60]!r}")


class FakeRow(tuple):
    def __new__(cls, names: list[str], values: list):
        row = super().__new__(cls, values)
        row.names = names
        return row

    def asDict(self) -> dict:  # noqa: N802 - pyspark's name
        return dict(zip(self.names, self, strict=True))


class FakeField:
    def __init__(self, name: str):
        self.name, self.nullable = name, True
        self.dataType = types.SimpleNamespace(simpleString=lambda: "string")


class FakeDataFrame:
    def __init__(self, cols: list[str], rows: list[dict]):
        self.columns = cols
        self.schema = [FakeField(c) for c in cols]
        self._rows = [FakeRow(cols, [r.get(c) for c in cols]) for r in rows]

    def collect(self) -> list[FakeRow]:
        return self._rows


class FakeSpark:
    """Enough of a SparkSession for SessionConnection and for the generated script."""

    def __init__(self):
        self.executed: list[str] = []

    def sql(self, sql: str) -> FakeDataFrame:
        self.executed.append(sql)
        return FakeDataFrame(*_answer(sql))


# ---- the fake History Server -------------------------------------------------------------------
def _exec(i: int, text: str, at: str, status: str = "COMPLETED", duration: int = 7, root: int | None = None) -> dict:
    return {
        "id": i,
        "status": status,
        "description": text,
        "planDescription": "",
        "submissionTime": at,
        "duration": duration,
        "runningJobIds": [],
        "successJobIds": [],
        "failedJobIds": [],
        "nodes": [],
        "edges": [],
        "errorMessage": "" if status != "FAILED" else "boom",
        "rootExecutionId": i if root is None else root,
    }


APPS = [
    {  # the Thrift Server: still running, so no end time
        "id": "local-1",
        "name": "Thrift JDBC/ODBC Server",
        "attempts": [
            {
                "startTime": "2026-10-01T00:00:00.000GMT",
                "endTime": "1969-12-31T23:59:59.999GMT",
                "completed": False,
            }
        ],
    },
    {  # a YARN application with two attempts; the first one ended long before the window
        "id": "application_1_0001",
        "name": "nightly",
        "attempts": [
            {
                "attemptId": "2",
                "startTime": "2026-11-20T00:00:00.000GMT",
                "endTime": "2026-11-20T01:00:00.000GMT",
                "completed": True,
            },
            {
                "attemptId": "1",
                "startTime": "2026-09-01T00:00:00.000GMT",
                "endTime": "2026-09-01T01:00:00.000GMT",
                "completed": True,
            },
        ],
    },
    {  # started after the window: not fetched
        "id": "local-late",
        "name": "later",
        "attempts": [
            {"startTime": "2027-01-05T00:00:00.000GMT", "endTime": "2027-01-05T01:00:00.000GMT", "completed": True}
        ],
    },
]
SQL = {
    "local-1": [
        _exec(0, "USE `default`", "2026-11-02T10:00:00.000GMT"),
        _exec(1, "SELECT count(*) FROM sales.orders", "2026-11-02T10:00:01.250GMT", duration=1200),
        _exec(2, "-- report\n/* q1 */ WITH x AS (SELECT 1) SELECT * FROM x", "2026-11-03T08:00:00.000GMT"),
        _exec(3, "SELECT * FROM sales.nope", "2026-11-03T08:00:01.000GMT", status="FAILED", duration=0),
        _exec(4, "SELECT 'still running'", "2026-11-30T23:59:59.000GMT", status="RUNNING", duration=3),
        _exec(5, "SELECT 1 AS sub", "2026-11-04T00:00:00.000GMT", root=4),  # part of execution 4
        _exec(6, "collect at /jobs/etl.py:12", "2026-11-04T00:00:00.000GMT"),  # a DataFrame job
        _exec(7, "SELECT 'before'", "2026-10-31T23:59:59.999GMT"),  # before the window
        _exec(8, "INSERT INTO t SELECT 1", "2026-11-05T00:00:00.000GMT"),
        _exec(9, "(SELECT 1) UNION ALL (SELECT 2)", "2026-11-05T00:00:00.000GMT"),
        _exec(10, "SELECT 'at the end'", "2026-12-01T00:00:00.000GMT"),  # the end is excluded
    ],
    "application_1_0001/2": [_exec(0, "FROM sales.orders SELECT o_id", "2026-11-20T00:10:00.000GMT")],
    "application_1_0001/1": [_exec(0, "SELECT 'old attempt'", "2026-09-01T00:10:00.000GMT")],
}
WINDOW = ("2026-11-01", "2026-12-01")
EXPECTED_IDS = [
    "local-1/1",
    "local-1/2",
    "local-1/3",
    "local-1/9",
    "application_1_0001/2/0",
    "local-1/4",
]


class _History(BaseHTTPRequestHandler):
    pages: list[str] = []

    def do_GET(self):  # noqa: N802 - http.server's name
        u = urlsplit(self.path)
        _History.pages.append(self.path)
        parts = u.path.split("/")
        body: object
        if u.path == "/api/v1/applications":
            body = APPS
        elif u.path.startswith("/api/v1/applications/") and parts[-1] == "sql" and "/".join(parts[4:-1]) in SQL:
            q = parse_qs(u.query)
            assert q["details"] == ["false"] and q["planDescription"] == ["false"]
            off, n = int(q["offset"][0]), int(q["length"][0])
            body = SQL["/".join(parts[4:-1])][off : off + n]
        else:
            self.send_error(404, "no such app")
            return
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        pass


@pytest.fixture
def history() -> Iterator[str]:
    """A History Server on the loopback interface serving the fixture JSON above."""
    server = ThreadingHTTPServer(("127.0.0.1", 0), _History)
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    _History.pages = []
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()


# ---- engine, rendering, checks -----------------------------------------------------------------
def test_engine_is_found():
    assert "spark" in implemented()
    eng = get_engine("spark")
    assert isinstance(eng, Spark) and eng.name_case == "lower" and eng.dialect == "spark"
    assert eng.templates() == ("spark",)


SCOPES = [
    {"schemas": ["sales"]},
    {"schemas": ["spark_catalog.sales", "other"], "include": ["c*", "o?ders"], "exclude": ["tmp_*"]},
    {"tables": ["sales.customer", "Spark_Catalog.Sales.ORDERS"]},
]


@pytest.mark.parametrize("scope", SCOPES)
@pytest.mark.parametrize("stats", [{}, {"stats": True}, {"stats": True, "stats_values": True, "stats_sample": "12.5"}])
def test_every_statement_passes_its_check(scope, stats, tmp_path):
    disc = _discovered(tmp_path)
    for d in (None, disc):
        steps = extract.render("spark", **scope, **stats, discovered=d)
        by = {s.name: s for s in steps}
        assert by["query_history"].status == "external" and "/api/v1/applications" in by["query_history"].note
        assert by["list_tables"].status == "ready" and by["list_tables"].per_table_result == "rows"
        if d is not None:
            assert by["list_columns"].per_table_result == "rows" and by["ddl"].per_table_result == "text"
        sqls = _all_sql(steps)
        for sql in sqls:
            _check(sql)
        assert _all_sql(extract.render("spark", **scope, **stats, discovered=d)) == sqls  # deterministic


def _discovered(folder: Path, columns: bool = True) -> Path:
    from workload_extractor.bundle_io import write_rows

    write_rows(folder / "tables.csv", TableEntry, [[None, s, n, k] for (s, n), (k, _, _) in sorted(TABLES.items())])
    if columns:
        rows = []
        for (s, n), (_, cols, _) in sorted(TABLES.items()):
            rows += [[None, s, n, c, str(i), t, "true"] for i, (c, t) in enumerate(cols, 1)]
        write_rows(folder / "columns.csv", ColumnEntry, rows)
    return folder


def test_discovery_takes_two_rounds_before_column_statistics(tmp_path):
    first = {s.name: s.status for s in extract.render("spark", schemas=["sales"], stats=True)}
    assert first["list_columns"] == first["ddl"] == first["table_stats"] == "needs_discovery"
    second = {
        s.name: s.status
        for s in extract.render("spark", schemas=["sales"], stats=True, discovered=_discovered(tmp_path, False))
    }
    assert second["list_columns"] == second["ddl"] == second["table_stats"] == "ready"
    assert second["column_stats"] == "needs_discovery"


def test_names_are_lower_cased_and_quoted(tmp_path):
    by = {s.name: s for s in extract.render("spark", tables=["Spark_Catalog.`Sales`.ORDERS", "OTHER.Events"])}
    assert [sql for _, sql in by["list_tables"].per_table] == [
        "SHOW TABLES IN `other`",
        "SHOW VIEWS IN `other`",
        "SHOW TABLES IN `spark_catalog`.`sales`",
        "SHOW VIEWS IN `spark_catalog`.`sales`",
    ]
    eng = Spark()
    for sql in (
        eng.command(f"DESCRIBE TABLE {eng.q.table(TableRef('c', 's', INJECTION))}"),
        eng.command(f"SHOW TABLES IN {eng._ns(SchemaRef(None, TICK))}"),
        eng.show_create(TableRef(None, "s", TICK, "view")),
    ):
        _check(sql)
    assert eng.q.table(TableRef("c", "s", INJECTION)) == "`c`.`s`.`x'); DROP TABLE customer; --`"
    assert eng._ns(SchemaRef(None, TICK)) == "`back``tick`"
    with pytest.raises(NotReadOnly):
        eng.command("SHOW TABLES IN `a` LIKE '*'")


def test_unsupported_scopes_are_refused():
    with pytest.raises(ScopeError, match="not catalog"):
        extract.render("spark", schemas=["spark_catalog.*"])
    with pytest.raises(ScopeError, match="schema.table"):
        extract.render("spark", tables=["orders"])


def test_hostile_column_names_in_statistics(tmp_path):
    steps = extract.render("spark", schemas=["sales"], stats=True, stats_values=True, discovered=_discovered(tmp_path))
    sql = {s.name: s for s in steps}["column_stats"].sql
    check_read_only(sql, "spark")
    tree = sqlglot.parse_one(sql, read="spark")
    idents = {i.name for i in tree.find_all(exp.Identifier)}
    strings = {s.this for s in tree.find_all(exp.Literal) if s.is_string}
    assert {INJECTION, TICK, WEIRD} <= idents and {INJECTION, TICK, WEIRD} <= strings
    assert not list(tree.find_all(exp.Drop))
    # one UNION ALL branch per table: Spark runs out of memory planning one branch per metric
    assert sql.count("SELECT inline(array(") == 5 and "`tmp_scratch`" in sql
    assert "approx_percentile(CAST(to_utc_timestamp(`o_at`, current_timezone()) AS TIMESTAMP_NTZ)" in sql
    assert "`big_orders`" not in sql  # views are not read


def test_column_statistics_return_the_contract_columns(tmp_path):
    for kw in ({}, {"stats_values": True}):
        steps = extract.render("spark", schemas=["sales"], stats=True, discovered=_discovered(tmp_path), **kw)
        tree = sqlglot.parse_one({s.name: s for s in steps}["column_stats"].sql, read="spark")
        structs = [i.this.expressions for i in tree.find_all(exp.Inline)]
        assert len(structs) == 5
        for rows in structs:
            for struct in rows:
                assert [e.name for e in struct.expressions] == SPEC_BY_NAME["column_stats"].model.columns()


# ---- row conversion ----------------------------------------------------------------------------
def test_tables_from_show_tables_and_views():
    eng = Spark()
    scope = make_scope("spark", None, ["sales"], ["*"], ["TMP_*"], "lower")
    results = [
        (SchemaRef(None, "sales"), _show_tables("sales", False)),
        (SchemaRef(None, "sales"), _show_tables("sales", True)),
    ]
    assert eng.per_table_rows("list_tables", scope, results) == [
        [None, "sales", "big_orders", "view"],
        [None, "sales", "customer", "table"],
        [None, "sales", "hostile", "table"],
        [None, "sales", "orders", "table"],
    ]
    # views first or tables first: the same answer; temporary views are never listed
    assert eng.per_table_rows("list_tables", scope, results[::-1]) == eng.per_table_rows("list_tables", scope, results)
    named = make_scope("spark", ["spark_catalog.sales.Orders", "spark_catalog.sales.big_orders"], None, case="lower")
    cat = [(SchemaRef("spark_catalog", "sales"), rows) for _, rows in results]
    assert eng.per_table_rows("list_tables", named, cat) == [
        ["spark_catalog", "sales", "big_orders", "view"],
        ["spark_catalog", "sales", "orders", "table"],
    ]
    # from saved JSON Lines, isTemporary may be text
    rows = [{"namespace": "sales", "tableName": "t", "isTemporary": "false"}, {"tableName": "v", "isTemporary": "true"}]
    assert eng.per_table_rows("list_tables", scope, [(SchemaRef(None, "sales"), rows)]) == [
        [None, "sales", "t", "table"]
    ]
    with pytest.raises(ValueError, match="unexpected"):
        eng.per_table_rows("list_tables", scope, [(SchemaRef(None, "sales"), [{"namespace": "sales"}])])


def test_columns_from_describe_stop_at_the_partition_section():
    eng = Spark()
    orders, hostile = TableRef(None, "sales", "orders"), TableRef(None, "sales", "hostile")
    rows = eng.per_table_rows(
        "list_columns",
        make_scope("spark", None, ["sales"]),
        [(orders, _describe("sales", "orders")), (hostile, _describe("sales", "hostile"))],
    )
    assert [r[3:6] for r in rows] == [
        ["o_id", "1", "bigint"],
        ["o_at", "2", "timestamp"],
        ["o_total", "3", "decimal(12,2)"],
        ["o_tags", "4", "array<string>"],
        ["o_date", "5", "date"],  # partition columns come once, in table order
        [WEIRD, "1", "string"],
        [INJECTION, "2", "int"],
        [TICK, "3", "int"],
        ["# Partition Information", "4", "string"],  # a column of that name is still a column
    ]
    assert {r[6] for r in rows} == {"true"}


# ---- history -----------------------------------------------------------------------------------
@pytest.mark.parametrize(
    ("text", "query"),
    [
        ("SELECT 1", True),
        ("  select 1", True),
        ("WITH x AS (SELECT 1) SELECT * FROM x", True),
        ("-- a\n-- b\nSELECT 1", True),
        ("/* hint */ SELECT 1", True),
        ("FROM t SELECT a", True),
        ("(SELECT 1)", True),
        ("VALUES (1)", True),
        ("TABLE t", True),
        ("INSERT INTO t SELECT 1", False),
        ("USE `default`", False),
        ("SHOW TABLES", False),
        ("collect at /job.py:3", False),
        ("showString at NativeMethodAccessorImpl.java:0", False),
        ("selection at x.py:1", False),
        ("-- only a comment", False),
        ("", False),
        (None, False),
    ],
)
def test_is_query(text, query):
    assert is_query(text) is query


def _window(start: str, end: str) -> tuple[datetime, datetime]:
    return tuple(datetime.fromisoformat(v).replace(tzinfo=UTC) for v in (start, end))


def test_attempts_in_the_window():
    assert attempts(APPS, _window(*WINDOW)) == [("local-1", None), ("application_1_0001", "2")]
    assert len(attempts(APPS, None)) == 4
    for bad in ([{"id": "../etc"}], [{"id": "a", "attempts": [{"attemptId": "1/2"}]}], {"id": "a"}):
        with pytest.raises(ValueError, match="unexpected|array"):
            attempts(bad, None)


def test_history_rows_filter_map_and_sort():
    execs = [("local-1", None, SQL["local-1"]), ("application_1_0001", "2", SQL["application_1_0001/2"])]
    rows = history_rows(execs, _window(*WINDOW))
    assert [r[0] for r in rows] == EXPECTED_IDS
    by = {r[0]: r for r in rows}
    assert by["local-1/1"] == [
        "local-1/1",
        "SELECT count(*) FROM sales.orders",
        None,
        None,
        "succeeded",
        "2026-11-02T10:00:01.250Z",
        "1200",
        None,
        None,
        None,
    ]
    assert by["local-1/3"][4:7] == ["failed", "2026-11-03T08:00:01.000Z", "0"]
    assert by["local-1/4"][4:7] == ["unknown", "2026-11-30T23:59:59.000Z", None]  # still running
    for r in rows:
        QueryRecord.model_validate(dict(zip(QueryRecord.columns(), r, strict=True)))
    assert len(history_rows(execs, None)) == len(rows) + 2  # no window: also before and at the end
    with pytest.raises(ValueError, match="expected a JSON array"):
        history_rows([("a", None, {"oops": 1})], None)


def test_history_window_defaults_to_30_days_before_the_engine_clock(tmp_path):
    from workload_extractor.bundle_io import write_rows
    from workload_models.bundle import Context

    now = datetime(2026, 12, 12, tzinfo=UTC)
    assert spark_mod.history_window(Options(), tmp_path, now) == (datetime(2026, 11, 12, tzinfo=UTC), now)
    assert spark_mod.history_window(Options(), tmp_path, None) is None
    write_rows(tmp_path / "context.json", Context, [["2026-12-01T00:00:00.000Z", None, None, None, None, None]])
    assert spark_mod.history_window(Options(), tmp_path, now) == _window("2026-11-01", "2026-12-01")
    opts = Options(window=("2026-01-01 00:00:00", "2026-01-02 00:00:00"))
    assert spark_mod.history_window(opts, tmp_path, now) == _window("2026-01-01", "2026-01-02")


def test_fetch_sql_pages_and_treats_404_as_none(history, monkeypatch):
    monkeypatch.setattr(spark_mod, "HISTORY_PAGE", 4)
    api = history + "/api/v1"
    assert [e["id"] for e in fetch_sql(api, "local-1", None)] == list(range(11))
    assert sum("/applications/local-1/sql" in p for p in _History.pages) == 3  # 4 + 4 + 3
    assert fetch_sql(api, "local-unknown", None) == []
    assert fetch_sql(api, "application_1_0001", "2")[0]["description"].startswith("FROM")


def test_history_url_is_checked():
    for bad in ("ftp://h", "http://user:pw@h:18080", "http://h?x=1", "h:18080"):
        with pytest.raises(ValueError) as e:
            spark_mod.history_api(bad)
        assert "pw" not in str(e.value)
    assert spark_mod.history_api("https://h/gateway/") == "https://h/gateway/api/v1"


# ---- run with a fake SparkSession, script with the same fake, both against the fake server ------
def _run(tmp_path: Path, history_url: str | None, **kw):
    spark = FakeSpark()
    opts = {"history_url": history_url} if history_url else None
    m = extract.run("spark", connection=spark, out_dir=tmp_path, engine_options=opts, **kw)
    return m, spark


def test_run_with_a_spark_session(tmp_path, history):
    m, spark = _run(tmp_path / "b", history, schemas=["sales", "missing"], window=WINDOW, stats=True)
    by = {s.name: s for s in m.steps}
    assert {n: s.status for n, s in by.items()} == dict.fromkeys(STEPS, "ok")
    assert by["list_tables"].note.startswith("2 of 4 schemas failed; first: None.missing: RuntimeError")
    assert by["ddl"].rows == 4 and by["ddl"].note.startswith("1 of 5 tables failed; first: None.sales.tmp_scratch")
    assert by["list_columns"].rows == 14
    tables = read_rows(tmp_path / "b" / "tables.csv", TableEntry)
    assert [(t.name, t.kind) for t in tables] == [
        ("big_orders", "view"),
        ("customer", "table"),
        ("hostile", "table"),
        ("orders", "table"),
        ("tmp_scratch", "table"),
    ]
    assert [q.query_id for q in read_rows(tmp_path / "b" / "query_history.jsonl", QueryRecord)] == EXPECTED_IDS
    assert m.engine == "spark" and m.user == "reader" and m.target == "spark_catalog" and m.engine_version
    for sql in spark.executed:
        _check(sql)


def test_run_without_a_history_server_skips_history(tmp_path):
    m, _ = _run(tmp_path / "b", None, schemas=["sales"])
    hist = {s.name: s for s in m.steps}["query_history"]
    assert hist.status == "skipped" and 'engine_options={"history_url"' in hist.note


def test_history_server_errors_fail_only_that_step(tmp_path):
    m, _ = _run(tmp_path / "b", "http://127.0.0.1:9", schemas=["sales"])  # nothing listens on port 9
    by = {s.name: s.status for s in m.steps}
    assert by["query_history"] == "failed" and by["list_tables"] == by["ddl"] == "ok"


def _run_script(text: str, spark: FakeSpark, history_url: str, monkeypatch) -> None:
    """Run a generated script the way spark-submit would, with the fake session."""
    pyspark = types.ModuleType("pyspark")
    sql_mod = types.ModuleType("pyspark.sql")
    builder = types.SimpleNamespace(getOrCreate=lambda: spark)
    sql_mod.SparkSession = types.SimpleNamespace(builder=builder)
    pyspark.sql = sql_mod
    monkeypatch.setitem(sys.modules, "pyspark", pyspark)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql_mod)
    text = text.replace('HISTORY_URL = ""', f"HISTORY_URL = {history_url!r}", 1)
    exec(compile(text, "extract_spark.py", "exec"), {"__name__": "__main__"})


def test_script_and_finalize_give_the_bytes_run_gives(tmp_path, history, monkeypatch):
    kw = {"schemas": ["sales"], "window": WINDOW, "stats": True, "stats_values": True}
    _run(tmp_path / "run", history, **kw)
    out = tmp_path / "script"
    req = extract.request_for(**kw)
    spark = FakeSpark()
    for round_ in range(3):  # tables, then columns, then column statistics
        steps = extract.render("spark", discovered=out if round_ else None, **kw)
        text = extract.script("spark", steps, out_dir=str(out), request=req)
        if round_ == 0:
            assert "fetch_history('2026-11-01T00:00:00Z', '2026-12-01T00:00:00Z')" in text
            assert 'save_rows(r"""SHOW TABLES IN `sales`""", \'tables/0001.jsonl\')' in text
        _run_script(text, spark, history, monkeypatch)
        extract.finalize("spark", out, req)
    m = extract.finalize("spark", out, req)
    by = {s.name: s for s in m.steps}
    assert {n: s.status for n, s in by.items()} == dict.fromkeys(STEPS, "ok")
    assert by["ddl"].note == "1 of 5 table files missing"
    assert (out / "query_history" / "application_1_0001_attempt2.json").exists()
    assert not (out / "query_history" / "local-late.json").exists()
    for spec in SPEC_BY_NAME.values():
        assert (out / spec.output).read_bytes() == (tmp_path / "run" / spec.output).read_bytes(), spec.output
    for sql in spark.executed:
        _check(sql)


def test_script_statements_are_exact_python_literals():
    for sql in ("SELECT 'a\\'b'", 'SELECT "x"', "SELECT '''", 'SELECT """x"""', "SELECT '\\\\'", "x\\", "é\n\t"):
        lit = spark_mod._py(sql)
        assert eval(lit) == sql  # noqa: S307 - our own literal


@pytest.mark.parametrize(
    "sql",
    [
        'SHOW TABLES IN `x"""; import os; os.system("touch pwned"); r"""`',
        "SELECT 1 FROM `a\\`\n__import__('os').system('touch pwned')",
        'DESCRIBE TABLE `q"\\"""\\`',
        "SELECT '\r\n\x00\u2028'",
    ],
)
def test_script_literals_cannot_escape_into_code(sql):
    import ast

    tree = ast.parse(spark_mod._py(sql), mode="eval")
    assert isinstance(tree.body, ast.Constant) and tree.body.value == sql


def test_script_is_valid_python_for_every_round(tmp_path):
    import ast

    for d in (None, _discovered(tmp_path)):
        steps = extract.render("spark", schemas=["sales"], stats=True, stats_values=True, discovered=d)
        ast.parse(extract.script("spark", steps, out_dir="bundle"))


def test_finalize_without_history_files_reports_missing(tmp_path, monkeypatch, history):
    out = tmp_path / "b"
    req = extract.request_for(schemas=["sales"])
    spark = FakeSpark()
    text = extract.script("spark", extract.render("spark", schemas=["sales"]), out_dir=str(out), request=req)
    _run_script(text.replace('HISTORY_URL = ""', 'HISTORY_URL = ""  #', 1), spark, "", monkeypatch)
    m = extract.finalize("spark", out, req)
    by = {s.name: s.status for s in m.steps}
    assert by["list_tables"] == "ok" and by["query_history"] == "missing"


# ---- connection --------------------------------------------------------------------------------
def test_url_and_target(monkeypatch):
    eng = Spark()
    assert eng.parse_url("spark://reader@thrift.example.com:10001/sales") == (
        "thrift.example.com",
        10001,
        "reader",
        "sales",
    )
    assert eng.parse_url("spark://thrift.example.com") == ("thrift.example.com", 10000, None, None)
    assert eng.target("spark://reader@thrift.example.com:10001/sales") == "thrift.example.com:10001"
    for bad in ("spark://u:secret@h:10000", "spark://h:10000?password=secret", "hive2://h:10000", "spark://"):
        with pytest.raises(ValueError) as e:
            eng.parse_url(bad)
        assert "secret" not in str(e.value)


def test_spark_session_is_adapted_and_dbapi_connections_are_not():
    eng = Spark()
    con = eng.adapt_connection(FakeSpark())
    assert isinstance(con, SessionConnection)
    cur = con.cursor()
    cur.execute("SHOW TABLES IN `sales`")
    assert [d[0] for d in cur.description] == ["namespace", "tableName", "isTemporary"]
    assert cur.fetchone() == ("sales", "big_orders", False)
    dbapi = types.SimpleNamespace(cursor=lambda: None, close=lambda: None)
    assert eng.adapt_connection(dbapi) is dbapi


# ---- live (docker: Spark Thrift Server + History Server; or a local pyspark session) ------------
THRIFT = os.environ.get("SPARK_TEST_THRIFT_URL")  # spark://localhost:10011
HISTORY = os.environ.get("SPARK_TEST_HISTORY_URL")  # http://localhost:18082
LOCAL = os.environ.get("SPARK_TEST_LOCAL_SESSION")  # 1: run a local pyspark session (pip install pyspark)
LIVE_SETUP = [
    "CREATE DATABASE IF NOT EXISTS wdg_live",
    "DROP TABLE IF EXISTS wdg_live.customer",
    "DROP TABLE IF EXISTS wdg_live.orders",
    "DROP TABLE IF EXISTS wdg_live.hostile",
    "DROP VIEW IF EXISTS wdg_live.big_orders",
    "CREATE TABLE wdg_live.customer (c_id BIGINT, c_name STRING, c_blob BINARY, c_flag BOOLEAN) USING parquet",
    "CREATE TABLE wdg_live.orders (o_id BIGINT, o_cust BIGINT, o_ts TIMESTAMP_NTZ, o_at TIMESTAMP,"
    " o_total DECIMAL(12,2), o_tags ARRAY<STRING>, o_date DATE) USING parquet PARTITIONED BY (o_date)",
    "CREATE TABLE wdg_live.hostile (`we\"ird col` STRING, `x'); DROP TABLE customer; --` INT, `back``tick` INT,"
    " `# Partition Information` STRING) USING parquet",
    "CREATE VIEW wdg_live.big_orders AS SELECT * FROM wdg_live.orders WHERE o_total > 100",
    "INSERT INTO wdg_live.customer VALUES (1, 'alice', X'00ff', true), (2, 'bob', NULL, false), (3, NULL, X'01', NULL)",
    "INSERT INTO wdg_live.orders VALUES (10, 1, TIMESTAMP_NTZ'2026-01-01 10:00:00', TIMESTAMP'2026-01-01 10:00:00',"
    " 150.25, array('a'), DATE'2026-01-01'), (11, 2, NULL, NULL, 50.00, NULL, DATE'2026-01-02')",
    "INSERT INTO wdg_live.hostile VALUES ('a', 1, 2, 'p')",
    "SELECT c_name, count(*) FROM wdg_live.customer c JOIN wdg_live.orders o ON o.o_cust = c.c_id GROUP BY c_name",
]
LIVE_KW = {"schemas": ["wdg_live"], "stats": True, "stats_values": True, "stats_sample": 50}


def _check_live_bundle(out: Path, m) -> None:
    by = {s.name: s for s in m.steps}
    for name in ("context", "list_tables", "list_columns", "ddl", "table_stats", "column_stats"):
        assert by[name].status == "ok" and not by[name].note, (name, by[name])
    tables = {(t.name, t.kind) for t in read_rows(out / "tables.csv", TableEntry)}
    assert tables >= {("customer", "table"), ("orders", "table"), ("hostile", "table"), ("big_orders", "view")}
    cols = [c for c in read_rows(out / "columns.csv", ColumnEntry) if c.table == "orders"]
    assert [c.column for c in cols] == ["o_id", "o_cust", "o_ts", "o_at", "o_total", "o_tags", "o_date"]
    hostile = [c.column for c in read_rows(out / "columns.csv", ColumnEntry) if c.table == "hostile"]
    assert hostile == [WEIRD, INJECTION, TICK, "# Partition Information"]
    assert by["ddl"].rows == by["list_tables"].rows


@pytest.mark.engine
@pytest.mark.skipif(not (THRIFT and HISTORY), reason="SPARK_TEST_THRIFT_URL and SPARK_TEST_HISTORY_URL are not set")
def test_live_thrift_server_and_history_server(tmp_path):
    pytest.importorskip("pyhive")
    eng = Spark()
    con = eng.connect(THRIFT)
    try:
        for sql in LIVE_SETUP:
            cur = con.cursor()
            cur.execute(sql)
            cur.close()
    finally:
        con.close()
    # the History Server picks up new events every few seconds (spark.history.fs.update.interval)
    api, deadline = spark_mod.history_api(HISTORY), time.monotonic() + 60
    while time.monotonic() < deadline:
        found = [
            e.get("description") or ""
            for app, attempt in attempts(spark_mod._get(f"{api}/applications"), None)
            for e in fetch_sql(api, app, attempt)
        ]
        if any("FROM wdg_live.customer c JOIN" in d for d in found):
            break
        time.sleep(2)
    m = extract.run("spark", url=THRIFT, out_dir=tmp_path / "b", engine_options={"history_url": HISTORY}, **LIVE_KW)
    _check_live_bundle(tmp_path / "b", m)
    assert m.target == eng.target(THRIFT)
    hist = {s.name: s for s in m.steps}["query_history"]
    assert hist.status == "ok", hist
    texts = [q.sql for q in read_rows(tmp_path / "b" / "query_history.jsonl", QueryRecord)]
    assert any(t.startswith("SELECT c_name, count(*) FROM wdg_live.customer") for t in texts)


@pytest.mark.engine
@pytest.mark.skipif(not LOCAL, reason="SPARK_TEST_LOCAL_SESSION is not set")
def test_live_local_session_run_and_script_agree(tmp_path):
    pyspark_sql = pytest.importorskip("pyspark.sql")
    spark = (
        pyspark_sql.SparkSession.builder.master("local[1]")
        .config("spark.sql.warehouse.dir", str(tmp_path / "warehouse"))
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        for sql in LIVE_SETUP:
            spark.sql(sql).collect()
        m = extract.run("spark", connection=spark, out_dir=tmp_path / "run", **LIVE_KW)
        _check_live_bundle(tmp_path / "run", m)
        out = tmp_path / "script"
        req = extract.request_for(**LIVE_KW)
        for round_ in range(3):
            steps = extract.render("spark", discovered=out if round_ else None, **LIVE_KW)
            text = extract.script("spark", steps, out_dir=str(out), request=req)
            exec(compile(text, "extract_spark.py", "exec"), {"__name__": "__main__"})
            extract.finalize("spark", out, req)
        m2 = extract.finalize("spark", out, req)
        _check_live_bundle(out, m2)
        for name in ("tables.csv", "columns.csv", "ddl.jsonl", "table_stats.csv", "column_stats.csv"):
            assert (out / name).read_bytes() == (tmp_path / "run" / name).read_bytes(), name
    finally:
        spark.stop()
