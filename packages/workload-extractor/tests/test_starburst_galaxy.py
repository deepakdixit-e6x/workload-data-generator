"""Starburst Galaxy extractor: rendering (offline) and extraction against a live Trino.

The live tests run only with TRINO_TEST_URL set (for example http://localhost:18080, a plain
open-source Trino with the memory catalog); Galaxy's query history table is stood in for by a
table of the same columns in the memory catalog. The script test also needs
TRINO_TEST_CONTAINER: the name of the Docker container running that Trino (its CLI runs there).
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from urllib.parse import urlsplit

import pytest
import sqlglot
from sqlglot import exp

from workload_extractor import extract
from workload_extractor.bundle_io import read_rows
from workload_extractor.engines import get_engine
from workload_extractor.engines.starburst_galaxy import StarburstGalaxy
from workload_extractor.engines.trino_common import _heredoc, like_pattern
from workload_extractor.scope import TableRef
from workload_extractor.sqlrender import NotReadOnly, check_read_only, check_show_create
from workload_extractor.steps import Step
from workload_models.bundle import ColumnStat, QueryRecord, TableEntry, TableStat

ENGINE = "starburst-galaxy"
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
    env = {"PATH": f"{bin_dir}:/usr/bin:/bin", "GALAXY_HOST": "h", "GALAXY_USER": "u", "TRINO_PASSWORD": "p"}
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


def test_history_window():
    def hist(**kw) -> str:
        return {s.name: s for s in extract.render(ENGINE, schemas=["memory.shop"], **kw)}["query_history"].sql

    sql = hist(window=("2026-01-01", "2026-02-01T12:00:00+01:00"))
    assert ">= TIMESTAMP '2026-01-01 00:00:00'" in sql and "< TIMESTAMP '2026-02-01 11:00:00'" in sql
    assert '"galaxy_telemetry"."public"."query_history"' in sql
    sql = hist()
    assert "INTERVAL '30' DAY" in sql and "< TIMESTAMP" not in sql


def test_rendering_is_deterministic(tmp_path):
    d = _discovered(tmp_path)
    kw = {"schemas": ["memory.*", "tpch.tiny"], "discovered": d, "stats": True, "stats_values": True}
    a = extract.script(ENGINE, extract.render(ENGINE, **kw), request=extract.request_for(schemas=["x"]))
    b = extract.script(ENGINE, extract.render(ENGINE, **kw), request=extract.request_for(schemas=["x"]))
    assert a == b


def test_script_and_finalize_from_numbered_files(tmp_path):
    out = _discovered(tmp_path / "bundle")
    req = extract.request_for(schemas=["memory.shop"])
    steps = extract.render(ENGINE, schemas=["memory.shop"], discovered=out)
    text = extract.script(ENGINE, steps, out_dir=str(out), request=req)
    assert "run CSV_UNQUOTED > \"$OUT/ddl/0004.sql\" <<'WDG_SQL_END'" in text
    assert 'run JSON > "$OUT/query_history.jsonl"' in text
    ddl = next(s for s in steps if s.name == "ddl")
    (out / "ddl").mkdir()
    for i, (ref, _) in enumerate(ddl.per_table, 1):
        if i != 2:  # one table failed: its file is missing
            (out / "ddl" / f"{i:04d}.sql").write_text(f'CREATE TABLE "{ref.name}" (x integer)\n', encoding="utf-8")
    m = extract.finalize(ENGINE, out, req)
    by = {s.name: s for s in m.steps}
    assert (by["ddl"].status, by["ddl"].rows, by["ddl"].note) == ("ok", 3, "1 of 4 table files missing")
    assert by["query_history"].status == "missing"
    assert m.engine == ENGINE and m.literal_policy == "no_values"


def test_connect_url_rules(monkeypatch):
    eng = StarburstGalaxy()
    assert eng.target("trino://me%40x.com%2Freader@acme-c1.trino.galaxy.starburst.io:443/sales") == (
        "acme-c1.trino.galaxy.starburst.io"
    )
    monkeypatch.delenv("STARBURST_PASSWORD", raising=False)
    for bad, msg in [
        ("trino://u:secret@h:443", "password in the URL"),
        ("https://u@h", "must look like"),
        ("trino://h:443", "needs a user"),
        ("trino://u@h:443?x=1", "no query parameters"),
        ("trino://u@h:443", "STARBURST_PASSWORD"),
    ]:
        with pytest.raises(ValueError, match=msg):
            eng.connect(bad)


# ---- live Trino -------------------------------------------------------------------------------
LIVE = os.environ.get("TRINO_TEST_URL")
HISTORY = ("memory", "telemetry", "query_history")  # stands in for galaxy_telemetry.public.query_history

SETUP = [
    "DROP SCHEMA IF EXISTS memory.shop CASCADE",
    'DROP SCHEMA IF EXISTS memory."we""ird" CASCADE',
    "DROP SCHEMA IF EXISTS memory.telemetry CASCADE",
    "CREATE SCHEMA memory.shop",
    'CREATE SCHEMA memory."we""ird"',
    "CREATE SCHEMA memory.telemetry",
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
    # Galaxy's query_history columns that the template reads (documented types)
    "CREATE TABLE memory.telemetry.query_history (query_id varchar, query varchar, session_catalog varchar,"
    " session_schema varchar, query_state varchar, error_code_name varchar, create_time timestamp(3),"
    " end_time timestamp(3), output_rows bigint, physical_input_rows bigint, physical_input_bytes bigint)",
    "INSERT INTO memory.telemetry.query_history VALUES"
    " ('q1', 'SELECT * FROM orders', 'memory', 'shop', 'FINISHED', NULL,"
    "  TIMESTAMP '2026-01-05 10:00:00.123', TIMESTAMP '2026-01-05 10:00:01.623', 3, 3, 100),"
    " ('q2', 'SELECT 1/0', NULL, NULL, 'FAILED', 'DIVISION_BY_ZERO',"
    "  TIMESTAMP '2026-01-06 00:00:00', TIMESTAMP '2026-01-06 00:00:00.010', NULL, 0, 0),"
    " ('q3', 'SELECT count(*) FROM lineitem', 'memory', 'shop', 'FAILED', 'USER_CANCELED',"
    "  TIMESTAMP '2026-01-07 00:00:00', NULL, NULL, NULL, NULL),"
    " ('q4', 'SELECT 2', NULL, NULL, 'RUNNING', NULL, TIMESTAMP '2026-01-31 23:59:59.999', NULL, NULL, NULL, NULL),"
    " ('q0', 'SELECT 0', NULL, NULL, 'FINISHED', NULL, TIMESTAMP '2025-12-31 23:59:59.999', NULL, 1, 1, 1),"
    " ('q5', 'SELECT 5', NULL, NULL, 'FINISHED', NULL, TIMESTAMP '2026-02-01 00:00:00', NULL, 1, 1, 1)",
]
SCOPE = {"schemas": ["memory.shop", 'memory."we""ird"']}
WINDOW = ("2026-01-01", "2026-02-01")
OUTPUTS = ["tables.csv", "columns.csv", "ddl.jsonl", "query_history.jsonl", "table_stats.csv", "column_stats.csv"]


def _connect():
    trino = pytest.importorskip("trino")
    u = urlsplit(LIVE)
    return trino.dbapi.connect(host=u.hostname, port=u.port or 8080, user="wdg-test", http_scheme=u.scheme or "http")


@pytest.fixture(scope="module")
def live():
    if not LIVE:
        pytest.skip("TRINO_TEST_URL not set")
    con = _connect()
    for sql in SETUP:
        cur = con.cursor()
        cur.execute(sql)
        cur.fetchall()
    con.close()
    return LIVE


@pytest.fixture
def galaxy(monkeypatch):
    monkeypatch.setattr(StarburstGalaxy, "history_table", HISTORY)


def _run(out: Path, **kw):
    con = _connect()
    try:
        return extract.run(ENGINE, connection=con, out_dir=out, **kw)
    finally:
        con.close()


@pytest.mark.engine
def test_live_bundle_content(live, galaxy, tmp_path):
    m = _run(tmp_path / "b", **SCOPE, window=WINDOW, stats=True, stats_values=True)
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
    assert stats[("customer", "c_name", "distinct_count")] == "3"
    assert stats[(INJECTION.lower(), "v", "null_count")] == "1"  # '' is a value, not NULL
    assert json.loads(stats[("orders", "o_total", "quantiles")])[-1] == 200.25
    assert json.loads(stats[("orders", "o_cust", "top_values")]) == [
        {"value": "1", "count": 2},
        {"value": "3", "count": 1},
    ]
    assert stats[("orders", "o_flag", "min")] == "false"
    assert stats[("orders", "o_date", "max")] == "2024-02-03"
    assert ("orders", "o_tags", "distinct_count") not in stats  # nested: null count only
    assert ("orders", "o_id2", "null_count") in stats and ("orders", "o_id2", "min") not in stats
    hist = read_rows(tmp_path / "b" / "query_history.jsonl", QueryRecord)
    assert [(h.query_id, h.status, h.started_at, h.duration_ms) for h in hist] == [
        ("q1", "succeeded", "2026-01-05T10:00:00.123Z", "1500"),
        ("q2", "failed", "2026-01-06T00:00:00.000Z", "10"),
        ("q3", "cancelled", "2026-01-07T00:00:00.000Z", None),
        ("q4", "unknown", "2026-01-31T23:59:59.999Z", None),
    ]
    assert (hist[0].result_rows, hist[0].rows_scanned, hist[0].bytes_scanned) == ("3", "3", "100")
    con = _connect()
    cur = con.cursor()
    cur.execute("SELECT count(*) FROM memory.shop.customer")
    assert cur.fetchall() == [[3]]  # the injection did nothing
    con.close()


@pytest.mark.engine
def test_live_scope_patterns_tables_and_sampling(live, galaxy, tmp_path):
    _run(tmp_path / "a", schemas=["Memory.SHOP"], exclude=["TMP_*"])
    names = {t.name for t in read_rows(tmp_path / "a" / "tables.csv", TableEntry)}
    assert names == {"customer", "orders", "big_orders"}
    _run(tmp_path / "b", tables=["memory.shop.Orders", "memory.shop.big_orders"], stats=True, stats_sample=50)
    names = {(t.name, t.kind) for t in read_rows(tmp_path / "b" / "tables.csv", TableEntry)}
    assert names == {("orders", "table"), ("big_orders", "view")}
    stats = read_rows(tmp_path / "b" / "column_stats.csv", ColumnStat)
    assert stats and {s.source for s in stats} == {"computed_sample"} and {s.table for s in stats} == {"orders"}
    assert {t.source for t in read_rows(tmp_path / "b" / "table_stats.csv", TableStat)} == {"computed"}
    _run(tmp_path / "c", schemas=["memory.*"], include=["cust*"])
    names = {(t.schema_name, t.name) for t in read_rows(tmp_path / "c" / "tables.csv", TableEntry)}
    assert names == {("shop", "customer")}


@pytest.mark.engine
def test_live_extraction_is_deterministic(live, galaxy, tmp_path):
    for d in ("a", "b"):
        _run(tmp_path / d, **SCOPE, window=WINDOW, stats=True, stats_values=True)
    for name in OUTPUTS:
        assert (tmp_path / "a" / name).read_bytes() == (tmp_path / "b" / name).read_bytes(), name


@pytest.mark.engine
@pytest.mark.parametrize("kw", [{}, {"stats": True, "stats_values": True}])
def test_live_script_matches_run(live, galaxy, tmp_path, kw):
    """Option 2: the generated shell script, run with the Trino CLI inside the container."""
    container = os.environ.get("TRINO_TEST_CONTAINER")
    if not container:
        pytest.skip("TRINO_TEST_CONTAINER not set")
    m1 = _run(tmp_path / "run", **SCOPE, window=WINDOW, **kw)
    out = tmp_path / "script"
    out.mkdir()
    req = extract.request_for(**SCOPE, window=WINDOW, **kw)
    for discovered in (None, out):
        steps = extract.render(ENGINE, discovered=discovered, **SCOPE, window=WINDOW, **kw)
        text = extract.script(ENGINE, steps, out_dir="/tmp/wdg-bundle", request=req)
        run_line = next(line for line in text.splitlines() if line.startswith("run() "))
        text = text.replace(run_line, 'run() { trino --server localhost:8080 --user wdg-test --output-format "$1"; }')
        if discovered is None:
            text = text.replace('mkdir -p "$OUT"', 'rm -rf "$OUT" && mkdir -p "$OUT"')
        subprocess.run(["docker", "exec", "-i", container, "sh"], input=text.encode(), check=True)
        subprocess.run(["docker", "cp", f"{container}:/tmp/wdg-bundle/.", str(out)], check=True)
    m2 = extract.finalize(ENGINE, out, req)
    assert [s.status for s in m1.steps] == [s.status for s in m2.steps], [(s.name, s.note) for s in m2.steps]
    for name in OUTPUTS:
        a, b = tmp_path / "run" / name, out / name
        assert a.exists() == b.exists(), name
        if a.exists():
            assert a.read_bytes() == b.read_bytes(), name
