"""ClickHouse extractor.

Offline tests render every step and check it; they need neither a server nor the driver.
Live tests are marked `engine` and run only with CLICKHOUSE_TEST_URL set, for example

    CLICKHOUSE_TEST_URL=clickhouse://default@localhost:8123/ CLICKHOUSE_PASSWORD=... \\
    uv run --with clickhouse-connect pytest -m engine packages/workload-extractor/tests/test_clickhouse.py

They create (and drop) the databases wdg_shop and `we"ird`. With CLICKHOUSE_TEST_CLIENT set to a
command that runs clickhouse-client against the same server (for example
`docker exec -i <container> clickhouse-client --password ...`), the script form is run too and
compared byte for byte with run().
"""

from __future__ import annotations

import json
import os
import random
import re
import shutil
import subprocess
import threading
import time
from fnmatch import fnmatchcase
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pytest
import sqlglot
from sqlglot import exp

from workload_extractor import extract
from workload_extractor.bundle_io import read_rows, write_rows
from workload_extractor.engines import get_engine
from workload_extractor.engines.clickhouse import Connection, base_type, glob_regex, name_forms
from workload_extractor.scope import ScopeError
from workload_extractor.sqlrender import check_read_only
from workload_models.bundle import ColumnEntry, ColumnStat, QueryRecord, TableEntry, TableStat

INJECTION = "x'); DROP TABLE customer; --"
WEIRD = 'we"ird'
OUTPUTS = ["tables.csv", "columns.csv", "ddl.jsonl", "query_history.jsonl", "table_stats.csv", "column_stats.csv"]
SCOPES = [
    {"schemas": ["wdg_shop", '`we"ird`']},
    {"tables": ["wdg_shop.orders", "customer", f"`{WEIRD}`.`{INJECTION}`"]},
    {"schemas": ["wdg_shop"], "include": ["o*", "c[a-u]st*"], "exclude": ["*_bak"]},
]
STATS = [
    {},
    {"stats": True},
    {"stats": True, "stats_values": True},
    {"stats": True, "stats_values": True, "stats_sample": "12.5"},
    {"stats": True, "stats_columns": {"exclude": ["*_name"]}},
]


# ---- offline ----------------------------------------------------------------------------------
@pytest.fixture
def discovered(tmp_path: Path) -> Path:
    """tables.csv and columns.csv as list_tables / list_columns would write them."""
    tables = [
        (None, "wdg_shop", "customer", "table"),
        (None, "wdg_shop", "orders", "table"),
        (None, "wdg_shop", "big_orders", "view"),
        (None, WEIRD, INJECTION, "table"),
    ]
    columns = [
        ("wdg_shop", "customer", "c_id", "UInt32"),
        ("wdg_shop", "customer", "c_name", "String"),
        ("wdg_shop", "customer", "c_seg", "LowCardinality(Nullable(String))"),
        ("wdg_shop", "orders", "o_date", "Nullable(Date)"),
        ("wdg_shop", "orders", "o_total", "Decimal(12, 2)"),
        ("wdg_shop", "orders", "o_f", "Float64"),
        ("wdg_shop", "orders", "o_tags", "Array(String)"),
        ("wdg_shop", "orders", "o_kind", "Enum8('a' = 1, 'b' = 2)"),
        ("wdg_shop", "big_orders", "o_total", "Decimal(12, 2)"),
        (WEIRD, INJECTION, 'we ird"col', "Nullable(String)"),
    ]
    write_rows(tmp_path / "tables.csv", TableEntry, tables)
    write_rows(
        tmp_path / "columns.csv",
        ColumnEntry,
        [
            (None, s, t, c, str(i), d, "true" if "Nullable" in d else "false")
            for i, (s, t, c, d) in enumerate(columns, 1)
        ],
    )
    return tmp_path


def _parse(sql: str) -> exp.Expression:
    check_read_only(sql, "clickhouse")
    return sqlglot.parse_one(sql, read="clickhouse")


@pytest.mark.parametrize("scope", SCOPES)
@pytest.mark.parametrize("stats", STATS)
@pytest.mark.parametrize("window", [None, ("2026-11-01", "2026-12-01T06:30:00+05:30")])
def test_every_step_renders_read_only(discovered, scope, stats, window):
    for disc in (None, discovered):
        steps = extract.render("clickhouse", discovered=disc, window=window, **scope, **stats)
        by = {s.name: s for s in steps}
        assert [s.name for s in steps] == list(by)
        for name in ("context", "list_tables", "list_columns", "ddl", "query_history"):
            assert by[name].status == "ready", name  # one round: these need only the request
        for s in steps:
            if s.status == "ready":
                assert s.sql and not s.per_table
                assert s.sql.startswith("/* workload-extractor */")
                _parse(s.sql)
                assert _parse(get_engine("clickhouse").format_rows(s))
        if not stats:
            assert by["table_stats"].status == by["column_stats"].status == "skipped"


def test_contract_columns_in_order(discovered):
    """Each step's outer SELECT names exactly the contract columns, in order."""
    from workload_extractor.steps import SPEC_BY_NAME

    steps = extract.render("clickhouse", discovered=discovered, schemas=["wdg_shop"], stats=True, stats_values=True)
    for s in steps:
        tree = _parse(s.sql)
        while tree.selects and isinstance(tree.selects[0], exp.Star):  # SELECT * FROM (...)
            tree = tree.args["from_"].this.this
        if isinstance(tree, exp.Union):
            tree = tree.left
        assert tree.named_selects == SPEC_BY_NAME[s.name].model.columns(), s.name


def test_history_window_and_default():
    def history(**kw):
        return next(s.sql for s in extract.render("clickhouse", schemas=["db"], **kw) if s.name == "query_history")

    sql = history(window=("2026-11-01", "2026-12-01T06:30:00+05:30"))
    assert "\"ql\".\"query_start_time\" >= toDateTime('2026-11-01 00:00:00', 'UTC')" in sql
    assert "\"ql\".\"query_start_time\" < toDateTime('2026-12-01 01:00:00', 'UTC')" in sql
    assert "toDate(toDateTime('2026-11-01 00:00:00', 'UTC')) - 1" in sql  # partition pruning, a day of margin
    default = history()
    assert '"ql"."query_start_time" >= now() - INTERVAL 30 DAY' in default
    assert "\"ql\".\"type\" IN ('QueryFinish', 'ExceptionBeforeStart', 'ExceptionWhileProcessing')" in default
    assert '"ql"."is_initial_query" = 1' in default and '"ql"."query_kind" = \'Select\'' in default


def test_history_matches_every_way_query_log_writes_a_name():
    sql = next(
        s.sql for s in extract.render("clickhouse", tables=["db.select", '`we"ird`.`a.b`']) if s.name == "query_history"
    )
    values = {lit.this for lit in _parse(sql).find_all(exp.Literal) if lit.is_string}
    assert {"db", "`db`", "select", "`select`", '`we"ird`', "`a.b`"} <= values
    assert 'we"ird' not in values and "a.b" not in values  # never written unquoted
    assert name_forms("a`b\\c\nd") == ["`a\\`b\\\\c\\nd`"]
    assert name_forms("orders") == ["orders", "`orders`"]


def test_hostile_names_are_quoted(discovered):
    steps = extract.render(
        "clickhouse", discovered=discovered, tables=[f"`{WEIRD}`.`{INJECTION}`"], stats=True, stats_values=True
    )
    for s in steps:
        if s.status != "ready":
            continue
        tree = _parse(s.sql)
        strings = {lit.this for lit in tree.find_all(exp.Literal) if lit.is_string}
        idents = {i.this for i in tree.find_all(exp.Identifier)}
        if s.name in ("list_tables", "list_columns", "ddl", "table_stats", "column_stats"):
            assert INJECTION in strings and WEIRD in strings, s.name
        if s.name == "column_stats":
            assert {INJECTION, WEIRD, 'we ird"col'} <= idents
        assert "DROP" not in {type(n).__name__.upper() for n in tree.walk()}


def test_scope_has_no_catalogs():
    for kw in (
        {"tables": ["cat.db.t"]},
        {"schemas": ["cat.db"]},
        {"schemas": ["db.*"]},
    ):
        with pytest.raises(ScopeError, match="no catalogs"):
            extract.render("clickhouse", **kw)


def test_statistics_off_by_default_and_values_need_opt_in(discovered):
    def column_stats(**kw):
        steps = extract.render("clickhouse", discovered=discovered, schemas=["wdg_shop", '`we"ird`'], **kw)
        return {s.name: s for s in steps}

    assert column_stats()["column_stats"].status == "skipped"
    assert column_stats()["table_stats"].status == "skipped"
    plain = column_stats(stats=True)["column_stats"].sql
    for value_bearing in ("quantilesExactLow", "min(", 'max("wdg', "'top_values'", "'min'", "'quantiles'"):
        assert value_bearing not in plain
    assert "uniq(" in plain and "'avg_length'" in plain
    values = column_stats(stats=True, stats_values=True)["column_stats"].sql
    assert "quantilesExactLow(0, 0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99, 1)" in values
    assert "'top_values'" in values and "LIMIT 20" in values
    # metrics per type class: nested columns get only rows_examined and null_count
    metrics = re.findall(r"tuple\('o_tags', '(\w+)'", values)
    assert metrics == ["rows_examined", "null_count"]
    assert re.findall(r"tuple\('o_kind', '(\w+)'", values) == [
        "rows_examined",
        "null_count",
        "distinct_count",
        "avg_length",
        "max_length",
        "min",
        "max",
        "top_values",
    ]
    assert "quantiles" in re.findall(r"tuple\('o_date', '(\w+)'", values)
    # statistics read tables only, not views
    assert "big_orders" not in values and "big_orders" not in column_stats(stats=True)["table_stats"].sql


def test_sampling_is_a_deterministic_hash_filter(discovered):
    def sql(**kw):
        steps = extract.render("clickhouse", discovered=discovered, schemas=["wdg_shop"], stats=True, **kw)
        return next(s.sql for s in steps if s.name == "column_stats")

    sampled = sql(stats_sample=12.5, stats_values=True)
    assert 'cityHash64(tuple("c_id", "c_name", "c_seg")) % 1000000 < 125000' in sampled
    assert "'computed_sample' AS \"source\"" in sampled and "'computed'" not in sampled
    # one scan per table, plus one per top-values column: customer 1 + 3, orders 1 + 4, the weird table 1 + 1
    assert sampled.count("cityHash64") == 4 + 5 + 2
    assert "cityHash64" not in sql() and "'computed' AS \"source\"" in sql()
    assert "% 1000000 < 1000000" in sql(stats_sample=100)
    assert "% 1000000 < 1" in sql(stats_sample="0.0001")
    assert sql(stats_columns={"include": ["c_*"]}).count("cityHash64") == 0


def test_rendering_and_script_are_deterministic(discovered):
    kw = {"discovered": discovered, "schemas": ["wdg_shop", '`we"ird`'], "stats": True, "stats_values": True}
    a, b = extract.render("clickhouse", **kw), extract.render("clickhouse", **kw)
    assert a == b
    req = extract.request_for(schemas=kw["schemas"], stats=True, stats_values=True)
    assert extract.script("clickhouse", a, request=req) == extract.script("clickhouse", b, request=req)


def test_script_form(discovered, tmp_path):
    kw = {"schemas": ["wdg_shop"], "stats": True}
    steps = extract.render("clickhouse", discovered=discovered, **kw)
    text = extract.script("clickhouse", steps, out_dir="my bundle", request=extract.request_for(**kw))
    assert text.startswith("#!/bin/sh\n") and "OUT='my bundle'" in text
    for st in steps:
        assert f'"$OUT/{st.output}"' in text
    assert 'printf \'%s\\n\' \'"catalog","schema","name","kind"\' > "$OUT/tables.csv"' in text
    assert text.count('clickhouse-client "$@" --readonly=1 --format=TSVRaw') == 7
    (tmp_path / "x.sh").write_text(text)
    if shutil.which("sh"):
        subprocess.run(["sh", "-n", str(tmp_path / "x.sh")], check=True)  # parses as a shell script
    # first round: discovery steps run, statistics wait for the table list
    first = extract.script("clickhouse", extract.render("clickhouse", **kw), request=extract.request_for(**kw))
    assert "# needs_discovery: run list_tables" in first


def test_script_heredoc_cannot_be_closed_by_a_name(tmp_path):
    name = "a\nWDG_SQL\nb"
    steps = extract.render("clickhouse", tables=[f"db.`{name}`"])
    sql = next(s.sql for s in steps if s.name == "list_tables")
    assert "\nWDG_SQL\n" not in sql  # names are quoted literals: the newline is escaped
    raw = [s for s in steps if s.name == "list_tables"]
    text = get_engine("clickhouse").script(raw, "out", {})
    end = re.search(r"<<'(\w+)'", text).group(1)
    assert text.count(f"\n{end}\n") == 1


def test_glob_regex_matches_fnmatchcase():
    rng = random.Random(7)
    names = ["".join(rng.choice("ab-]![.") for _ in range(rng.randint(0, 4))) for _ in range(300)]
    pats = ["".join(rng.choice("ab*?[]!-.") for _ in range(rng.randint(0, 5))) for _ in range(400)]
    checked = 0
    for p in pats:
        rx = glob_regex(p)
        if "\\x{" in rx:  # re2-only syntax (empty ranges); checked against ClickHouse in the live test
            continue
        r = re.compile(rx)
        for n in names:
            assert bool(r.match(n)) == fnmatchcase(n, p), (p, n, rx)
        checked += 1
    assert checked > 350
    assert glob_regex("fct_*") == "(?s)^fct_.*$"


def test_type_classes():
    assert base_type("LowCardinality(Nullable(String))") == "String"
    assert base_type("Nullable(DateTime64(3, 'UTC'))") == "DateTime64(3, 'UTC')"
    assert base_type("Array(Nullable(Int32))") == "Array(Nullable(Int32))"


def test_connect_url_rules(monkeypatch):
    eng = get_engine("clickhouse")
    for bad in (
        "clickhouse://u:secret@h:8123/db",  # no secrets in URLs
        "postgres://u@h/db",
        "clickhouse://u@h/db?secure=1",
        "clickhouse:///db",
    ):
        with pytest.raises(ValueError):
            eng.connect(bad)
    assert eng.target("clickhouse://u@ch.example.com/db") == "ch.example.com:8123"
    assert eng.target("clickhouses://u@ch.example.com:9440/db") == "ch.example.com:9440"
    assert eng.target(None) is None


def test_connection_sends_queries_unchanged():
    class Result:
        def __init__(self, names, rows):
            self.column_names, self.result_rows = names, rows

    class Client:
        sent: list[str] = []

        def query(self, sql):
            self.sent.append(sql)
            if "WHERE 0" in sql:
                return Result((), []) if sql.startswith("SELECT") else Result(("name", "type"), [("a", "String")])
            return Result(("a",), [("x",), ("y",)])

        def close(self):
            pass

    con = Connection(Client())
    cur = con.cursor()
    cur.execute("SELECT '%%{a:String}'")
    assert Client.sent == ["SELECT '%%{a:String}'"]  # the driver's DB-API cursor would send '%{a:String}'
    assert [d[0] for d in cur.description] == ["a"]
    assert cur.fetchone() == ("x",) and cur.fetchall() == [("y",)] and cur.fetchone() is None
    cur.execute("SELECT 'x' AS a WHERE 0")  # clickhouse-connect gives no column names for no rows
    assert [d[0] for d in cur.description] == ["a"] and cur.fetchall() == []
    assert Client.sent[-1] == "DESCRIBE TABLE (\nSELECT 'x' AS a WHERE 0\n)"
    cur.close()
    con.close()


# ---- live -------------------------------------------------------------------------------------
URL = os.environ.get("CLICKHOUSE_TEST_URL")
CLIENT = os.environ.get("CLICKHOUSE_TEST_CLIENT")
live = pytest.mark.skipif(not URL, reason="CLICKHOUSE_TEST_URL is not set")
ODD = ["select", "1abc", "b`t\\s", "nl\nx\ty", "ünï", "%%{a:String}"]
FIXTURE = [
    "DROP DATABASE IF EXISTS wdg_shop",
    'DROP DATABASE IF EXISTS `we"ird`',
    "CREATE DATABASE wdg_shop",
    'CREATE DATABASE `we"ird`',
    """CREATE TABLE wdg_shop.customer (c_id UInt32, c_name String, c_seg Nullable(String),
        c_cat LowCardinality(String), c_tags Array(String), c_code FixedString(2), c_when DateTime64(3, 'UTC'),
        c_eph UInt8 EPHEMERAL) ENGINE = MergeTree ORDER BY c_id""",
    """CREATE TABLE wdg_shop.orders (o_id UInt64, o_cust UInt32, o_date Nullable(Date), o_total Decimal(12, 2),
        o_tags Array(String), o_note LowCardinality(Nullable(String)), o_kind Enum8('a' = 1, 'b' = 2), o_f Float64,
        o_m Map(String, UInt8)) ENGINE = MergeTree PARTITION BY toYYYYMM(assumeNotNull(o_date)) ORDER BY o_id""",
    "CREATE TABLE wdg_shop.tmp_scratch (x Int32) ENGINE = Log",
    "CREATE TABLE wdg_shop.ticks (n UInt32) ENGINE = MergeTree ORDER BY n",
    "INSERT INTO wdg_shop.ticks SELECT number FROM numbers(30)",
    "CREATE TABLE wdg_shop.empty (x Int32, s String) ENGINE = MergeTree ORDER BY x",
    "CREATE TABLE wdg_shop.ctl (x Int8) ENGINE = Memory COMMENT 'a/b \\x1b \\x7f \\x01 \\0 \u2028 \\\\ \" \\b\\f\\r'",
    "CREATE VIEW wdg_shop.big_orders AS SELECT * FROM wdg_shop.orders WHERE o_total > 100",
    """CREATE MATERIALIZED VIEW wdg_shop.orders_by_cust ENGINE = SummingMergeTree ORDER BY o_cust
        AS SELECT o_cust, sum(o_total) AS total FROM wdg_shop.orders GROUP BY o_cust""",
    f'CREATE TABLE `we"ird`.`{INJECTION}` (v Nullable(String), `we ird"col` String)'
    " ENGINE = MergeTree ORDER BY tuple()",
    *[
        f"CREATE TABLE wdg_shop.{exp.to_identifier(n, quoted=True).sql('clickhouse')} (x Int8) ENGINE = Memory"
        for n in ODD
    ],
    """INSERT INTO wdg_shop.customer (c_id, c_name, c_seg, c_cat, c_tags, c_code, c_when) VALUES
        (1, 'Ann', 'A', 'x', ['a'], 'ab', '2024-01-01 10:00:00.123'), (2, 'Bob', NULL, 'x', [], 'cd', '2024-01-02'),
        (3, 'Çé', 'B', 'y', ['a', 'b'], 'ef', '2024-02-01')""",
    """INSERT INTO wdg_shop.orders VALUES (10, 1, '2024-01-02', 50.5, ['x'], 'n/1', 'a', 1.5, {'k': 1}),
        (11, 1, '2024-02-03', 150, [], NULL, 'b', 2.5, {}), (12, 3, NULL, 200.25, [], 'n"2', 'a', 3.5, {})""",
    f"INSERT INTO `we\"ird`.`{INJECTION}` VALUES ('a', 'p'), ('', 'q'), (NULL, 'r')",
    "INSERT INTO wdg_shop.tmp_scratch VALUES (1)",
]
WORKLOAD = [
    "SELECT count() FROM wdg_shop.orders WHERE o_id > 0",  # a bare count() may log no tables (ClickHouse 24.8)
    "SELECT * FROM wdg_shop.big_orders",
    f"SELECT * FROM `we\"ird`.`{INJECTION}` WHERE v != 'é\u2028/\\x1b'",
    "SELECT c.c_name, sum(o.o_total) FROM wdg_shop.customer c JOIN wdg_shop.orders o ON o.o_cust = c.c_id GROUP BY 1",
    *[f"SELECT * FROM wdg_shop.{exp.to_identifier(n, quoted=True).sql('clickhouse')}" for n in ODD],
]


def _admin():
    import clickhouse_connect

    p = urlsplit(URL)
    return clickhouse_connect.get_client(
        host=p.hostname,
        port=p.port or (8443 if p.scheme == "clickhouses" else 8123),
        username=unquote(p.username or "default"),
        password=os.environ.get("CLICKHOUSE_PASSWORD", ""),
        secure=p.scheme == "clickhouses",
    )


@pytest.fixture(scope="module")
def server():
    pytest.importorskip("clickhouse_connect")
    c = _admin()
    for sql in FIXTURE:
        c.command(sql)
    for sql in WORKLOAD:
        c.query(sql)
    with pytest.raises(Exception, match="TIMEOUT_EXCEEDED|159"):  # a failed query
        c.query("SELECT sleepEachRow(0.5) FROM wdg_shop.customer", settings={"max_execution_time": 1})
    _cancelled(c)
    c.command("SYSTEM FLUSH LOGS")
    yield c
    c.command("DROP DATABASE IF EXISTS wdg_shop")
    c.command('DROP DATABASE IF EXISTS `we"ird`')
    c.close()


def _cancelled(c) -> None:
    """A query killed while it runs: query_log records it with QUERY_WAS_CANCELLED."""
    qid = f"wdg-cancel-{time.time_ns()}"
    slow = "SELECT sleepEachRow(1) FROM wdg_shop.ticks SETTINGS function_sleep_max_microseconds_per_block = 60000000"

    def run():
        try:
            _admin().query(slow, settings={"query_id": qid})
        except Exception:  # noqa: BLE001 - expected: the query is killed
            pass

    t = threading.Thread(target=run)
    t.start()
    for _ in range(100):  # wait until it runs
        if c.query(f"SELECT count() FROM system.processes WHERE query_id = '{qid}'").result_rows[0][0]:
            break
        time.sleep(0.1)
    c.command(f"KILL QUERY WHERE query_id = '{qid}' SYNC")
    t.join(30)


def _run(out: Path, **kw):
    return extract.run("clickhouse", url=URL, out_dir=out, **kw)


LIVE_SCOPE = {"schemas": ["wdg_shop", '`we"ird`']}


@pytest.mark.engine
@live
def test_live_bundle_content(server, tmp_path):
    m = _run(tmp_path / "b", **LIVE_SCOPE, stats=True, stats_values=True)
    assert [s.status for s in m.steps] == ["ok"] * 7, [(s.name, s.note) for s in m.steps]
    assert m.target and "@" not in m.target and m.engine_version
    b = tmp_path / "b"
    tables = {(t.catalog, t.schema_name, t.name, t.kind) for t in read_rows(b / "tables.csv", TableEntry)}
    assert (None, "wdg_shop", "big_orders", "view") in tables
    assert (None, "wdg_shop", "orders_by_cust", "materialized_view") in tables
    assert (None, WEIRD, INJECTION, "table") in tables
    assert {n for _, _, n, _ in tables} >= set(ODD)
    assert not [n for _, _, n, _ in tables if n.startswith(".inner")]
    cols = {(c.table, c.column): c for c in read_rows(b / "columns.csv", ColumnEntry)}
    assert cols[("customer", "c_seg")].nullable == "true" and cols[("customer", "c_cat")].nullable == "false"
    assert cols[("orders", "o_note")].nullable == "true" and ("customer", "c_eph") not in cols
    ddl = [
        json.loads(x) for x in (b / "ddl.jsonl").read_text(encoding="utf-8").split("\n") if x
    ]  # not splitlines: U+2028
    assert {d["kind"] for d in ddl} == {"table", "view", "materialized_view"}
    assert all(d["sql"].startswith("CREATE ") for d in ddl)

    history = read_rows(b / "query_history.jsonl", QueryRecord)
    texts = {h.sql.removesuffix("\n FORMAT Native"): h for h in history}  # clickhouse-connect adds the format
    for q in WORKLOAD:
        assert texts[q].status == "succeeded" and texts[q].session_schema, q
    assert {h.status for h in history} == {"succeeded", "failed", "cancelled"}
    assert all(re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z", h.started_at) for h in history)
    assert texts[WORKLOAD[1]].result_rows == "2" and int(texts[WORKLOAD[0]].rows_scanned) >= 1
    assert not [h for h in history if "workload-extractor" in h.sql]  # the extractor's own queries are left out

    ts = {(t.table, t.metric): (t.value, t.source) for t in read_rows(b / "table_stats.csv", TableStat)}
    assert ts[("orders", "row_count")] == ("3", "metadata") and ts[("orders", "partition_count")] == ("3", "metadata")
    assert ts[(INJECTION, "row_count")] == ("3", "metadata")
    stats = {(s.table, s.column, s.metric): s.value for s in read_rows(b / "column_stats.csv", ColumnStat)}
    assert stats[("customer", "c_seg", "null_count")] == "1"
    assert stats[("customer", "c_name", "avg_length")] == "10/3"  # bytes: Ann 3 + Bob 3 + Çé 4
    assert stats[("customer", "c_code", "max_length")] == "2"
    assert stats[(INJECTION, "v", "null_count")] == "1"  # '' is a value, not NULL
    assert json.loads(stats[("orders", "o_total", "quantiles")]) == [
        50.5,
        50.5,
        50.5,
        50.5,
        150,
        200.25,
        200.25,
        200.25,
        200.25,
    ]
    assert json.loads(stats[("orders", "o_date", "quantiles")])[-1] == "2024-02-03"
    assert stats[("customer", "c_cat", "top_values")] == '[{"value":"x","count":2},{"value":"y","count":1}]'
    assert ("orders", "o_tags", "distinct_count") not in stats and ("orders", "o_m", "min") not in stats
    assert stats[("empty", "x", "rows_examined")] == "0" and ("empty", "x", "min") not in stats
    assert server.query("SELECT count() FROM wdg_shop.customer").result_rows == [(3,)]  # injection did nothing


@pytest.mark.engine
@live
def test_live_connection_is_read_only(server):
    con = get_engine("clickhouse").connect(URL)
    cur = con.cursor()
    cur.execute("SELECT getSetting('readonly')")
    assert cur.fetchone() == (1,)
    with pytest.raises(Exception, match="readonly|READONLY|164"):
        cur.execute("CREATE TABLE wdg_shop.nope (x Int8) ENGINE = Memory")
    con.close()


@pytest.mark.engine
@live
def test_live_scope_patterns_window_and_sample(server, tmp_path):
    _run(tmp_path / "a", schemas=["wdg_shop"], include=["c*", "o?ders", "[!a-m]*"], exclude=["*_by_*"])
    names = {t.name for t in read_rows(tmp_path / "a" / "tables.csv", TableEntry)}
    expected = {
        n for n in ["customer", "orders", "tmp_scratch", "ticks", "ctl", "orders_by_cust", "big_orders", "empty", *ODD]
    }
    expected = {
        n
        for n in expected
        if any(fnmatchcase(n, p) for p in ["c*", "o?ders", "[!a-m]*"]) and not fnmatchcase(n, "*_by_*")
    }
    assert names == expected
    m = _run(tmp_path / "w", tables=["wdg_shop.orders", "customer"], window=("2020-01-01", "2020-02-01"))
    assert next(s for s in m.steps if s.name == "query_history").rows == 0
    m = _run(tmp_path / "t", tables=["wdg_shop.orders"], stats=True)
    history = read_rows(tmp_path / "t" / "query_history.jsonl", QueryRecord)
    assert history and all("orders" in h.sql or "big_orders" in h.sql for h in history)
    _run(tmp_path / "s", **LIVE_SCOPE, stats=True, stats_sample=50, stats_columns={"exclude": ["*_name"]})
    stats = read_rows(tmp_path / "s" / "column_stats.csv", ColumnStat)
    assert stats and all(s.source == "computed_sample" for s in stats) and "c_name" not in {s.column for s in stats}
    assert {t.source for t in read_rows(tmp_path / "s" / "table_stats.csv", TableStat)} == {"metadata"}
    # a 100 % sample is every row, also rows holding NULL (a hash of a NULL argument is NULL)
    _run(tmp_path / "all", tables=["wdg_shop.customer", f"`{WEIRD}`.`{INJECTION}`"], stats=True, stats_sample=100)
    stats = {
        (s.table, s.column, s.metric): s.value for s in read_rows(tmp_path / "all" / "column_stats.csv", ColumnStat)
    }
    assert stats[("customer", "c_seg", "rows_examined")] == "3" and stats[("customer", "c_seg", "null_count")] == "1"
    assert stats[(INJECTION, "v", "rows_examined")] == "3"


@pytest.mark.engine
@live
def test_live_extraction_is_deterministic(server, tmp_path):
    kw = {**LIVE_SCOPE, "stats": True, "stats_values": True, "stats_sample": 50}
    server.command("SYSTEM FLUSH LOGS")  # earlier tests' queries are in the log before the first run
    for d in ("a", "b"):
        _run(tmp_path / d, **kw)
        server.command("SYSTEM FLUSH LOGS")
    for name in OUTPUTS:
        assert (tmp_path / "a" / name).read_bytes() == (tmp_path / "b" / name).read_bytes(), name


@pytest.mark.engine
@live
@pytest.mark.skipif(not CLIENT, reason="CLICKHOUSE_TEST_CLIENT is not set")
@pytest.mark.parametrize("kw", [{}, {"stats": True, "stats_values": True}, {"stats": True, "stats_sample": 50}])
def test_live_run_and_script_write_identical_files(server, tmp_path, kw):
    shim = tmp_path / "bin"
    shim.mkdir()
    (shim / "clickhouse-client").write_text(f'#!/bin/sh\nexec {CLIENT} "$@"\n')
    (shim / "clickhouse-client").chmod(0o755)
    env = {**os.environ, "PATH": f"{shim}{os.pathsep}{os.environ['PATH']}"}
    out = tmp_path / "script"
    out.mkdir()
    req = extract.request_for(**LIVE_SCOPE, **kw)
    server.command("SYSTEM FLUSH LOGS")
    for disc in (None, out):
        text = extract.script(
            "clickhouse", extract.render("clickhouse", discovered=disc, **LIVE_SCOPE, **kw), str(out), req
        )
        (tmp_path / "x.sh").write_text(text, encoding="utf-8")
        r = subprocess.run(["sh", str(tmp_path / "x.sh")], env=env, capture_output=True, text=True, check=False)
        assert r.returncode == 0 and not r.stderr, r.stderr
    m2 = extract.finalize("clickhouse", out, req)
    server.command("SYSTEM FLUSH LOGS")
    m1 = _run(tmp_path / "run", **LIVE_SCOPE, **kw)
    assert [s.status for s in m1.steps] == [s.status for s in m2.steps]
    for name in OUTPUTS:
        a, b = tmp_path / "run" / name, out / name
        assert a.exists() == b.exists(), name
        if a.exists():
            assert a.read_bytes() == b.read_bytes(), name


def test_script_out_dir_cannot_run_commands(tmp_path):
    """A line break in the output folder name stays data: in comments and in OUT=."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake = bin_dir / "clickhouse-client"
    fake.write_text("#!/bin/sh\ncat > /dev/null\n")
    fake.chmod(0o755)
    work = tmp_path / "work"
    work.mkdir()
    out = "out\ntouch pwned\n"
    steps = extract.render("clickhouse", schemas=["db"])
    text = extract.script("clickhouse", steps, out_dir=out, request=extract.request_for(schemas=["db"]))
    (tmp_path / "x.sh").write_text(text)
    env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}"}
    subprocess.run(["sh", str(tmp_path / "x.sh")], cwd=work, env=env, check=False, capture_output=True)
    assert not (work / "pwned").exists()
    assert (work / out).is_dir()
