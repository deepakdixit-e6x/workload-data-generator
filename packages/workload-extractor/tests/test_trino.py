"""Trino extractor: rendering (offline) and extraction against a live open-source Trino.

The live tests run only with TRINO_TEST_URL set (for example http://localhost:18081, a plain
open-source Trino with the memory and tpch catalogs). Query history is read from that server's
system.runtime.queries. The script test also needs TRINO_TEST_CONTAINER: the name of the Docker
container running that Trino (its CLI runs there).
"""

from __future__ import annotations

import importlib
import json
import os
import re
import subprocess
import sys
import threading
import time
import types
import uuid
from pathlib import Path
from urllib.parse import urlsplit

import pytest
import sqlglot
from sqlglot import exp

from workload_extractor import extract
from workload_extractor.bundle_io import read_rows
from workload_extractor.engines import get_engine
from workload_extractor.engines.trino import MARKER, Trino
from workload_extractor.engines.trino_common import _heredoc, like_pattern
from workload_extractor.scope import TableRef
from workload_extractor.sqlrender import NotReadOnly, check_read_only, check_show_create
from workload_extractor.steps import Step
from workload_models.bundle import ColumnStat, QueryRecord, TableEntry, TableStat

ENGINE = "trino"
INJECTION = "x'); DROP TABLE customer; --"
WEIRD = 'we"ird'


# ---- offline: rendering -----------------------------------------------------------------------
def _discovered(folder: Path) -> Path:
    """tables.csv and columns.csv as a first round would return them."""
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "tables.csv").write_text(
        '"catalog","schema","name","kind"\n'
        '"memory","shop","customer","table"\n'
        '"memory","shop","big_orders","view"\n'
        '"memory","shop","orders_mv","materialized_view"\n'
        f'"memory","{WEIRD.replace(chr(34), 2 * chr(34))}","{INJECTION}","table"\n',
        encoding="utf-8",
    )
    cols = [
        ("shop", "customer", "c_id", "integer"),
        ("shop", "customer", "c_name", "varchar(25)"),
        ("shop", "customer", "c_email", "varchar"),
        ("shop", "customer", "c_blob", "varbinary"),
        ("shop", "customer", "c_total", "decimal(12,2)"),
        ("shop", "customer", "c_since", "timestamp(3) with time zone"),
        ("shop", "customer", "c_tags", 'array(row("x" integer))'),
        ("shop", "customer", "c_flag", "boolean"),
        ("shop", "customer", "c_id2", "uuid"),
        ("shop", "big_orders", "o_id", "bigint"),
        (WEIRD, INJECTION, "v", "varchar"),
    ]
    q = lambda s: '"' + s.replace('"', '""') + '"'  # noqa: E731
    (folder / "columns.csv").write_text(
        '"catalog","schema","table","column","ordinal","data_type","nullable"\n'
        + "".join(f'"memory",{q(s)},{q(t)},{q(c)},"{i}",{q(d)},"true"\n' for i, (s, t, c, d) in enumerate(cols, 1)),
        encoding="utf-8",
    )
    return folder


REQUESTS = [
    {"tables": ["memory.shop.customer", "shop.orders", "lineitem"]},
    {"schemas": ["memory.shop"]},
    {"schemas": ["shop"]},
    {"schemas": ["memory.*", "tpch.tiny"]},
    {"schemas": ["memory.shop"], "include": ["c*", "o?ders"], "exclude": ["*_bak", "tmp_%x"]},
    {"schemas": ['memory."we""ird"']},
]
OPTIONS = [
    {},
    {"window": ("2026-01-01", "2026-02-01T12:00:00+01:00")},
    {"stats": True},
    {"stats": True, "stats_values": True},
    {"stats": True, "stats_values": True, "stats_sample": "12.5"},
    {"stats": True, "stats_columns": {"include": ["C_*"], "exclude": ["*_EMAIL"]}},
]


def _check(step) -> None:
    if step.sql:
        check_read_only(step.sql, "trino")
        sqlglot.parse_one(step.sql, read="trino")
    for _, sql in step.per_table:
        check_show_create(sql, "trino")


@pytest.mark.parametrize("req", REQUESTS)
@pytest.mark.parametrize("opts", OPTIONS)
def test_every_step_renders_read_only(req, opts, tmp_path):
    for discovered in (None, _discovered(tmp_path / "d")):
        steps = extract.render(ENGINE, discovered=discovered, **req, **opts)
        by = {s.name: s for s in steps}
        for s in steps:
            assert s.status in ("ready", "skipped", "needs_discovery"), (s.name, s.status, s.note)
            _check(s)
        assert by["query_history"].status == "ready"  # filtered by time, needs no table list
        if discovered is not None:
            assert by["ddl"].status == "ready"
            if opts.get("stats"):
                assert by["table_stats"].status == "ready" and by["column_stats"].status == "ready"
        text = extract.script(ENGINE, steps, out_dir="out dir", request=extract.request_for(**req, **opts))
        assert text.startswith("#!/bin/sh\n") and "OUT='out dir'" in text


def test_scope_filters_and_case_normalisation(tmp_path):
    by = {
        s.name: s for s in extract.render(ENGINE, schemas=["Memory.Shop", "TPCH.*"], include=["C*"], exclude=["*_BAK"])
    }
    sql = by["list_tables"].sql
    assert '"memory"."information_schema"."tables"' in sql and "\"table_schema\" = 'shop'" in sql
    assert '"tpch"."information_schema"."tables"' in sql and "catalog_name = 'tpch'" in sql
    # names are lower-cased (name_case "lower"); patterns match ignoring case, in SQL
    assert "lower(\"table_name\") LIKE lower('C%') ESCAPE '\\'" in sql
    assert "NOT (lower(\"table_name\") LIKE lower('%\\_BAK') ESCAPE '\\')" in sql
    assert "Shop" not in sql and "Memory" not in by["list_columns"].sql
    # a schema without catalog, a table without schema: the session's catalog and schema
    sql = {s.name: s for s in extract.render(ENGINE, tables=["orders"])}["list_tables"].sql
    assert '"information_schema"."tables"' in sql and "current_catalog" in sql and "= current_schema AND" in sql
    by = {s.name: s for s in extract.render(ENGINE, tables=['"MEMORY".Shop."Customer"'])}
    assert "\"table_schema\" = 'shop' AND \"table_name\" = 'customer'" in by["list_tables"].sql
    assert by["ddl"].status == "needs_discovery"  # per-table steps wait for list_tables
    by = {s.name: s for s in extract.render(ENGINE, tables=["memory.shop.customer"], discovered=_discovered(tmp_path))}
    ddl = {t.name: sql for t, sql in by["ddl"].per_table}
    assert ddl["big_orders"] == 'SHOW CREATE VIEW "memory"."shop"."big_orders"'  # kind from list_tables


def test_like_pattern():
    assert like_pattern("fct_*") == "fct\\_%"
    assert like_pattern("a?b%c\\") == "a_b\\%c\\\\"
    with pytest.raises(ValueError, match="only"):
        like_pattern("[ab]*")


def test_hostile_names_are_quoted(tmp_path):
    steps = extract.render(
        ENGINE, schemas=['memory."we""ird"'], discovered=_discovered(tmp_path), stats=True, stats_values=True
    )
    by = {s.name: s for s in steps}
    assert "'x''); DROP TABLE customer; --'" in by["column_stats"].sql
    assert '"memory"."we""ird"."x\'); DROP TABLE customer; --"' in by["column_stats"].sql
    ddl = dict((t.name, sql) for t, sql in by["ddl"].per_table)
    assert ddl[INJECTION] == 'SHOW CREATE TABLE "memory"."we""ird"."x\'); DROP TABLE customer; --"'
    assert ddl["big_orders"].startswith("SHOW CREATE VIEW ") and ddl["orders_mv"].startswith(
        "SHOW CREATE MATERIALIZED VIEW "
    )
    for s in steps:
        _check(s)
        if s.sql:  # every statement parses as exactly one query
            assert isinstance(sqlglot.parse_one(s.sql, read="trino"), exp.Query)


SHELL_HOSTILE = [
    "a\nb",  # line break
    "$(touch pwned1)",
    "`touch pwned2`",
    "x'; touch pwned3; echo '",
    'q"$HOME\\',
    "\nWDG_SQL_END ",  # the delimiter, but not as a whole line
    "WDG_SQL_END\r",
]


def test_script_is_shell_safe_with_hostile_names(tmp_path):
    """Run the generated script with a stand-in `trino` that echoes its input: every statement
    must reach it unchanged, and nothing in a name may run in the shell."""
    names = SHELL_HOSTILE
    disc = tmp_path / "disc"
    disc.mkdir()
    q = lambda s: '"' + s.replace('"', '""') + '"'  # noqa: E731
    (disc / "tables.csv").write_text(
        '"catalog","schema","name","kind"\n' + "".join(f'"memory","$(touch pwned0)",{q(n)},"table"\n' for n in names),
        encoding="utf-8",
    )
    (disc / "columns.csv").write_text(
        '"catalog","schema","table","column","ordinal","data_type","nullable"\n'
        + "".join(f'"memory","$(touch pwned0)",{q(n)},{q(n)},"1","varchar","true"\n' for n in names),
        encoding="utf-8",
    )
    kw = {"schemas": ['memory."$(touch pwned0)"'], "stats": True, "stats_values": True}
    steps = extract.render(ENGINE, discovered=disc, **kw)
    text = extract.script(ENGINE, steps, out_dir="out $(touch pwned4)", request=extract.request_for(**kw))
    for n in names:  # names appear only inside the SQL of here-documents
        assert all(n not in line for line in text.splitlines() if line.startswith(("run ", "#", "OUT=", "mkdir")))
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "trino").write_text("#!/bin/sh\ncat\n", encoding="utf-8")
    (bin_dir / "trino").chmod(0o755)
    work = tmp_path / "work"
    work.mkdir()
    env = {"PATH": f"{bin_dir}:/usr/bin:/bin", "TRINO_SERVER": "h", "TRINO_USER": "u", "TRINO_PASSWORD": "p"}
    subprocess.run(["sh", "-c", text], cwd=work, env=env, check=True)
    out = work / "out $(touch pwned4)"
    assert not list(work.glob("pwned*")) and not list(out.glob("pwned*"))
    for st in steps:
        if st.status != "ready":
            continue
        if st.per_table:
            for i, (_, sql) in enumerate(st.per_table, 1):
                assert (out / "ddl" / f"{i:04d}.sql").read_text(encoding="utf-8") == sql + ";\n"
        else:
            assert (out / st.output).read_text(encoding="utf-8") == st.sql + ";\n", st.name
    assert len(next(s for s in steps if s.name == "ddl").per_table) == len(names)


def test_heredoc_refuses_its_delimiter():
    with pytest.raises(ValueError):
        _heredoc('SHOW CREATE TABLE "a\nWDG_SQL_END\nrm -rf x"')
    eng = get_engine(ENGINE)
    with pytest.raises(ValueError):
        st = Step("ddl", "ddl.jsonl", "ready", per_table=((TableRef("a", "b", "c"), "x\nWDG_SQL_END\n"),))
        eng.script([st], "bundle", {})


def test_read_only_and_show_create_checks():
    for bad in ("DROP TABLE t", "SELECT 1; SELECT 2", "INSERT INTO t VALUES (1)", "CALL system.flush()"):
        with pytest.raises(NotReadOnly):
            check_read_only(bad, "trino")
    for bad in ("SHOW CREATE TABLE a.b", 'SHOW CREATE TABLE "a"; DROP TABLE x', "SHOW STATS FOR t"):
        with pytest.raises(NotReadOnly):
            check_show_create(bad, "trino")


def test_statistics_off_by_default_and_values_need_opt_in(tmp_path):
    d = _discovered(tmp_path)
    by = {s.name: s for s in extract.render(ENGINE, schemas=["memory.shop"], discovered=d)}
    assert by["table_stats"].status == by["column_stats"].status == "skipped"
    sql = {s.name: s for s in extract.render(ENGINE, schemas=["memory.shop"], discovered=d, stats=True)}[
        "column_stats"
    ].sql
    for word in ("min(", 'max("c_', "approx_percentile", "array_agg", "'top_values'", "'quantiles'", "'min'"):
        assert word not in sql
    assert "approx_distinct" in sql and "TABLESAMPLE" not in sql
    sql = {
        s.name: s
        for s in extract.render(
            ENGINE, schemas=["memory.shop"], discovered=d, stats=True, stats_values=True, stats_sample=10
        )
    }["column_stats"].sql
    assert "approx_percentile" in sql and "'top_values'" in sql and "TABLESAMPLE BERNOULLI (10)" in sql
    assert "'computed_sample'" in sql
    assert 'approx_percentile(CAST("c_since"' not in sql  # no quantiles for timestamps
    assert '"c_tags") AS' in sql and 'approx_distinct("c_tags")' not in sql  # nested: null count only
    assert 'min("c_blob")' not in sql  # no values for binary
    with pytest.raises(ValueError):
        extract.render(ENGINE, schemas=["memory.shop"], stats_values=True)


def test_column_patterns_ignore_case(tmp_path):
    sql = {
        s.name: s
        for s in extract.render(
            ENGINE,
            schemas=["memory.shop"],
            discovered=_discovered(tmp_path),
            stats=True,
            stats_columns={"include": ["C_*"], "exclude": ["*_EMAIL"]},
        )
    }["column_stats"].sql
    assert "'c_name'" in sql and "c_email" not in sql


def _hist(**kw) -> str:
    return {s.name: s for s in extract.render(ENGINE, schemas=["memory.shop"], **kw)}["query_history"].sql


def test_history_window_and_filters():
    sql = _hist(window=("2026-01-01", "2026-02-01T12:00:00+01:00"))
    assert '"system"."runtime"."queries"' in sql
    assert ">= TIMESTAMP '2026-01-01 00:00:00'" in sql and "< TIMESTAMP '2026-02-01 11:00:00'" in sql
    assert f"NOT starts_with(query, '{MARKER}')" in sql and "NOT regexp_like(query, '(?i)^\\s*(insert|" in sql
    sql = _hist()
    assert "INTERVAL '30' DAY" in sql and "< TIMESTAMP" not in sql


def test_every_query_carries_the_marker(tmp_path):
    """The marker is how history leaves out the extractor's own queries."""
    steps = extract.render(ENGINE, schemas=["memory.shop"], discovered=_discovered(tmp_path), stats=True)
    sqls = [s.sql for s in steps if s.sql]
    assert len(sqls) == 6
    for sql in sqls:
        assert sql.startswith(MARKER + "\n") and sql.count(MARKER) == (2 if "runtime" in sql else 1)
    # SHOW CREATE statements are not marked; history leaves them out by their first keyword
    assert all(sql.startswith("SHOW CREATE ") for s in steps for _, sql in s.per_table)


NOT_READ = [
    "INSERT INTO t SELECT 1",
    "  create table t AS SELECT 1",
    "\nShow tables",
    "DESCRIBE t",
    "EXPLAIN SELECT 1",
    "SET SESSION x = 1",
    "CALL system.runtime.kill_query('x')",
    "use memory.shop",
]
READ = ["SELECT 1", "  with a AS (SELECT 1) SELECT * FROM a", "VALUES 1", "(SELECT 1)", "-- c\nINSERT INTO t VALUES 1"]


def test_not_read_pattern():
    """The same pattern, in Python's regex dialect (Trino's is a superset here)."""
    from workload_extractor.engines.trino import NOT_READ as pattern

    rx = re.compile(pattern)
    assert all(rx.search(s) for s in NOT_READ) and not any(rx.search(s) for s in READ)
    assert not rx.search("selection_tool_run")  # no prefix match on a word ("set" in "settings")
    assert not rx.search("settings") and not rx.search("describe_x")


def test_cli_settings_in_script():
    text = extract.script(ENGINE, extract.render(ENGINE, schemas=["memory.shop"]))
    assert 'run() { trino --server "$TRINO_SERVER" --user "$TRINO_USER" ${TRINO_PASSWORD:+--password} --output' in text
    assert "export TRINO_SERVER=" in text


def test_engine_module_does_not_shadow_the_driver(monkeypatch):
    """The engine module is named `trino`, like the driver: connect() must import the driver."""
    assert type(get_engine(ENGINE)) is Trino
    mod = sys.modules.get("trino")
    assert mod is None or not hasattr(mod, "ENGINE")
    calls = []
    fake = types.ModuleType("trino")
    fake.__path__ = []  # a package
    dbapi = types.ModuleType("trino.dbapi")
    dbapi.connect = lambda **kw: calls.append(kw) or "con"
    auth = types.ModuleType("trino.auth")
    auth.BasicAuthentication = lambda u, p: ("basic", u, p)
    fake.dbapi, fake.auth = dbapi, auth
    monkeypatch.setitem(sys.modules, "trino", fake)
    monkeypatch.setitem(sys.modules, "trino.dbapi", dbapi)
    monkeypatch.setitem(sys.modules, "trino.auth", auth)
    monkeypatch.delenv("TRINO_PASSWORD", raising=False)
    eng = Trino()
    assert eng.connect("trino://me@h/memory/shop") == "con"
    assert calls[-1] == {
        "host": "h",
        "port": 8080,
        "user": "me",
        "http_scheme": "http",
        "auth": None,
        "catalog": "memory",
        "schema": "shop",
        "source": "workload-extractor",
    }
    monkeypatch.setenv("TRINO_PASSWORD", "s3cret")
    eng.connect("trinos://a%40b.com@h.example.com")
    assert (calls[-1]["http_scheme"], calls[-1]["port"], calls[-1]["auth"]) == (
        "https",
        443,
        ("basic", "a@b.com", "s3cret"),
    )
    assert (calls[-1]["catalog"], calls[-1]["schema"]) == (None, None)


def test_driver_import_resolves_to_the_package():
    """With the driver installed, `trino` is the PyPI package even after the engine is loaded."""
    importlib.import_module("workload_extractor.engines.trino")
    try:
        drv = importlib.import_module("trino.dbapi")
    except ImportError:
        pytest.skip("trino driver not installed")
    assert not drv.__name__.startswith("workload_extractor") and hasattr(drv, "connect")


def test_connect_url_rules(monkeypatch):
    eng = Trino()
    assert eng.target("trino://me@trino.example.com/sales") == "trino.example.com:8080"
    assert eng.target("trinos://me@trino.example.com:8443/sales/s") == "trino.example.com:8443"
    assert eng.target("trinos://me@h") == "h:443" and eng.target(None) is None
    monkeypatch.delenv("TRINO_PASSWORD", raising=False)
    for bad, msg in [
        ("trino://u:secret@h:8080", "password in the URL"),
        ("https://u@h", "must look like"),
        ("trino://h:8080", "needs a user"),
        ("trino://u@h:8080?x=1", "no query parameters"),
        ("trino://u@h:8080/a/b/c", "path is"),
    ]:
        with pytest.raises(ValueError, match=msg):
            eng.connect(bad)
    monkeypatch.setenv("TRINO_PASSWORD", "p")
    with pytest.raises(ValueError, match="HTTPS only"):
        eng.connect("trino://u@h:8080")


# ---- live Trino -------------------------------------------------------------------------------
LIVE = os.environ.get("TRINO_TEST_URL")

SETUP = [
    "DROP SCHEMA IF EXISTS memory.shop CASCADE",
    'DROP SCHEMA IF EXISTS memory."we""ird" CASCADE',
    "CREATE SCHEMA memory.shop",
    'CREATE SCHEMA memory."we""ird"',
    "CREATE TABLE memory.shop.customer (c_id integer, c_name varchar(25), c_seg varchar, c_blob varbinary)",
    "INSERT INTO memory.shop.customer VALUES (1, 'Ann', 'A', X'6162'), (2, 'Bob', NULL, NULL), (3, 'Çé', 'B', X'')",
    "CREATE TABLE memory.shop.orders (o_id bigint, o_cust integer, o_date date, o_total decimal(12,2),"
    " o_tags array(varchar), o_flag boolean, o_ts timestamp(3) with time zone, o_id2 uuid)",
    "INSERT INTO memory.shop.orders VALUES"
    " (10, 1, DATE '2024-01-02', 50.5, ARRAY['x'], true, TIMESTAMP '2024-01-02 10:00:00 UTC', uuid()),"
    " (11, 1, DATE '2024-02-03', 150, NULL, false, NULL, NULL),"
    " (12, 3, NULL, 200.25, ARRAY[], NULL, TIMESTAMP '2024-03-04 00:00:00 UTC', uuid())",
    'CREATE TABLE memory.shop."TMP_Scratch" (x integer)',
    "CREATE VIEW memory.shop.big_orders AS SELECT * FROM memory.shop.orders WHERE o_total > 100",
    f'CREATE TABLE memory."we""ird"."{INJECTION}" (v varchar)',
    f'INSERT INTO memory."we""ird"."{INJECTION}" VALUES (\'a\'), (\'\'), (NULL)',
]
SCOPE = {"schemas": ["memory.shop", 'memory."we""ird"']}
OUTPUTS = ["tables.csv", "columns.csv", "ddl.jsonl", "query_history.jsonl", "table_stats.csv", "column_stats.csv"]
ISO_MS = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z")


def _connect(user: str = "wdg-test"):
    trino = pytest.importorskip("trino")
    u = urlsplit(LIVE)
    return trino.dbapi.connect(host=u.hostname, port=u.port or 8080, user=user, http_scheme=u.scheme or "http")


def _exec(con, sql: str):
    cur = con.cursor()
    cur.execute(sql)
    return cur.fetchall()


@pytest.fixture(scope="module")
def live():
    if not LIVE:
        pytest.skip("TRINO_TEST_URL not set")
    con = _connect()
    for sql in SETUP:
        _exec(con, sql)
    con.close()
    return LIVE


def _run(out: Path, **kw):
    con = _connect()
    try:
        return extract.run(ENGINE, connection=con, out_dir=out, **kw)
    finally:
        con.close()


@pytest.mark.engine
def test_live_bundle_content(live, tmp_path):
    m = _run(tmp_path / "b", **SCOPE, stats=True, stats_values=True)
    by = {s.name: s for s in m.steps}
    assert all(s.status == "ok" for s in m.steps), [(s.name, s.status, s.note) for s in m.steps]
    tables = {(t.schema_name, t.name, t.kind) for t in read_rows(tmp_path / "b" / "tables.csv", TableEntry)}
    assert tables == {
        ("shop", "customer", "table"),
        ("shop", "orders", "table"),
        ("shop", "tmp_scratch", "table"),  # created as "TMP_Scratch": Trino stores lower case
        ("shop", "big_orders", "view"),
        (WEIRD, INJECTION.lower(), "table"),
    }
    assert (m.resolved_tables, m.resolved_views) == (4, 1) and by["ddl"].rows == 5
    for d in (json.loads(x) for x in (tmp_path / "b" / "ddl.jsonl").read_text().splitlines()):
        assert isinstance(sqlglot.parse_one(d["sql"], read="trino"), exp.Create)
    rows = {(t.table, t.value) for t in read_rows(tmp_path / "b" / "table_stats.csv", TableStat)}
    assert rows == {("customer", "3"), ("orders", "3"), ("tmp_scratch", "0"), (INJECTION.lower(), "3")}
    stats = {(s.table, s.column, s.metric): s.value for s in read_rows(tmp_path / "b" / "column_stats.csv", ColumnStat)}
    assert stats[("customer", "c_seg", "null_count")] == "1"
    assert stats[("customer", "c_name", "avg_length")] == "10/3"  # bytes: Ann 3 + Bob 3 + Çé 4
    assert stats[("customer", "c_blob", "max_length")] == "2"
    assert stats[(INJECTION.lower(), "v", "null_count")] == "1"
    assert json.loads(stats[("orders", "o_cust", "top_values")]) == [
        {"value": "1", "count": 2},
        {"value": "3", "count": 1},
    ]
    assert ("orders", "o_tags", "distinct_count") not in stats
    assert m.engine == ENGINE
    con = _connect()
    assert _exec(con, "SELECT count(*) FROM memory.shop.customer") == [[3]]  # the injection did nothing
    con.close()


@pytest.mark.engine
def test_live_tpch_catalog(live, tmp_path):
    m = _run(tmp_path / "t", tables=["TPCH.Tiny.Nation", "tpch.tiny.region"], stats=True)
    assert all(s.status == "ok" for s in m.steps), [(s.name, s.status, s.note) for s in m.steps]
    names = {(t.catalog, t.schema_name, t.name) for t in read_rows(tmp_path / "t" / "tables.csv", TableEntry)}
    assert names == {("tpch", "tiny", "nation"), ("tpch", "tiny", "region")}
    rows = {(t.table, t.value) for t in read_rows(tmp_path / "t" / "table_stats.csv", TableStat)}
    assert rows == {("nation", "25"), ("region", "5")}


@pytest.mark.engine
def test_live_scope_patterns(live, tmp_path):
    _run(tmp_path / "a", schemas=["Memory.SHOP"], exclude=["TMP_*"])
    names = {t.name for t in read_rows(tmp_path / "a" / "tables.csv", TableEntry)}
    assert names == {"customer", "orders", "big_orders"}
    _run(tmp_path / "c", schemas=["memory.*"], include=["cust*"])
    names = {(t.schema_name, t.name) for t in read_rows(tmp_path / "c" / "tables.csv", TableEntry)}
    assert names == {("shop", "customer")}


@pytest.mark.engine
def test_live_history_from_runtime_queries(live, tmp_path):
    """Queries of every status reach the history; the extractor's own queries and statements that
    do not read data do not."""
    tag = "h" + uuid.uuid4().hex[:12]
    con = _connect("wdg-hist")
    _exec(con, f"SELECT '{tag}-ok', count(*) FROM memory.shop.orders")
    with pytest.raises(Exception, match="(?i)division by zero"):
        _exec(con, f"SELECT '{tag}-fail', 1 / 0")
    _exec(con, f"/* a client comment */ SELECT '{tag}-comment'")
    _exec(con, f"CREATE TABLE memory.shop.{tag} AS SELECT CAST('{tag}-ctas' AS varchar) AS x")
    _exec(con, f"INSERT INTO memory.shop.{tag} VALUES '{tag}-insert'")
    _exec(con, f"SHOW TABLES FROM memory.shop LIKE '{tag}%'")
    _exec(con, f"DROP TABLE memory.shop.{tag}")
    _exec(con, f"{MARKER}\nSELECT '{tag}-own'")
    # a long query, cancelled by the client
    cur = con.cursor()
    errors = []

    def long_query():
        try:
            cur.execute(f"SELECT '{tag}-cancel', count(*) FROM tpch.sf1000.lineitem")
            cur.fetchall()
        except Exception as e:  # noqa: BLE001 - the cancellation is the expected error
            errors.append(e)

    th = threading.Thread(target=long_query)
    th.start()
    time.sleep(3)
    cur.cancel()
    th.join(60)
    assert errors, "the long query was not cancelled"
    con.close()

    m = _run(tmp_path / "h", **SCOPE)
    assert {s.name: s.status for s in m.steps}["query_history"] == "ok"
    hist = read_rows(tmp_path / "h" / "query_history.jsonl", QueryRecord)
    mine = [h for h in hist if tag in h.sql]
    assert [(h.sql.split("'")[1].split("-")[1], h.status) for h in mine] == [
        ("ok", "succeeded"),
        ("fail", "failed"),
        ("comment", "succeeded"),
        ("cancel", "cancelled"),
    ]
    assert mine[2].sql.startswith("/* a client comment */")
    for h in mine:
        assert ISO_MS.fullmatch(h.started_at) and h.query_id
        assert h.duration_ms is not None and int(h.duration_ms) >= 0
        assert (h.session_catalog, h.result_rows, h.rows_scanned, h.bytes_scanned) == (None, None, None, None)
    assert not any(MARKER in h.sql for h in hist)  # the extractor's own queries are left out
    assert not any(h.sql.lstrip().upper().startswith(("SHOW", "CREATE", "INSERT", "DROP")) for h in hist)
    assert [(h.started_at, h.query_id) for h in hist] == sorted((h.started_at, h.query_id) for h in hist)
    # a window in the past finds nothing
    _run(tmp_path / "w", **SCOPE, window=("2020-01-01", "2020-02-01"))
    assert read_rows(tmp_path / "w" / "query_history.jsonl", QueryRecord) == []


@pytest.mark.engine
def test_live_extraction_is_deterministic(live, tmp_path):
    """Two runs give the same files, history included: the extractor's own queries never enter it."""
    for d in ("a", "b"):
        _run(tmp_path / d, **SCOPE, stats=True, stats_values=True)
    for name in OUTPUTS:
        assert (tmp_path / "a" / name).read_bytes() == (tmp_path / "b" / name).read_bytes(), name


@pytest.mark.engine
@pytest.mark.parametrize("kw", [{}, {"stats": True, "stats_values": True}])
def test_live_script_matches_run(live, tmp_path, kw):
    """Option 2: the generated shell script, run with the Trino CLI inside the container. The
    script's own queries carry the marker too, so the history is the same as the run's."""
    container = os.environ.get("TRINO_TEST_CONTAINER")
    if not container:
        pytest.skip("TRINO_TEST_CONTAINER not set")
    m1 = _run(tmp_path / "run", **SCOPE, **kw)
    out = tmp_path / "script"
    out.mkdir()
    req = extract.request_for(**SCOPE, **kw)
    for discovered in (None, out):
        steps = extract.render(ENGINE, discovered=discovered, **SCOPE, **kw)
        text = extract.script(ENGINE, steps, out_dir="/tmp/wdg-bundle", request=req)
        if discovered is None:
            text = text.replace('mkdir -p "$OUT"', 'rm -rf "$OUT" && mkdir -p "$OUT"')
        env = ["-e", "TRINO_SERVER=localhost:8080", "-e", "TRINO_USER=wdg-test"]
        subprocess.run(["docker", "exec", "-i", *env, container, "sh"], input=text.encode(), check=True)
        subprocess.run(["docker", "cp", f"{container}:/tmp/wdg-bundle/.", str(out)], check=True)
    m2 = extract.finalize(ENGINE, out, req)
    assert [s.status for s in m1.steps] == [s.status for s in m2.steps], [(s.name, s.note) for s in m2.steps]
    for name in OUTPUTS:
        a, b = tmp_path / "run" / name, out / name
        assert a.exists() == b.exists(), name
        if a.exists():
            assert a.read_bytes() == b.read_bytes(), name
