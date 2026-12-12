"""DuckDB extractor: run (option 3) and generated script (option 2) on local databases."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import sqlglot
from sqlglot import exp

from workload_extractor import extract
from workload_extractor.scope import ScopeError
from workload_extractor.sqlrender import NotReadOnly, Quoter, UnsafeTemplateValue, check_read_only, environment
from workload_extractor.steps import STEP_SPECS
from workload_models.bundle import (
    STEP_FILES,
    BundleManifest,
    ColumnStat,
    ExtractedWorkloadBundle,
    TableEntry,
    TableStat,
)
from workload_models.bundle_io import read_rows, write_rows

duckdb = pytest.importorskip("duckdb")

BENCH = Path(__file__).resolve().parents[3] / "benchmarks"
INJECTION = "x'); DROP TABLE customer; --"
OUTPUTS = ["tables.csv", "columns.csv", "ddl.jsonl", "table_stats.csv", "column_stats.csv"]


@pytest.fixture
def shop(tmp_path: Path) -> str:
    db = tmp_path / "shop.duckdb"
    con = duckdb.connect(str(db))
    con.execute(f"""
        CREATE TABLE customer(c_id INTEGER PRIMARY KEY, c_name VARCHAR NOT NULL, c_seg VARCHAR, c_blob BLOB);
        CREATE TABLE orders(o_id BIGINT PRIMARY KEY, o_cust INTEGER REFERENCES customer(c_id), o_date DATE,
                            o_total DECIMAL(12,2), o_tags VARCHAR[]);
        CREATE TABLE tmp_scratch(x INTEGER);
        CREATE VIEW big_orders AS SELECT * FROM orders WHERE o_total > 100;
        CREATE SCHEMA "we""ird";
        CREATE TABLE "we""ird"."{INJECTION.replace('"', '""')}" (v VARCHAR);
        INSERT INTO customer VALUES (1, 'Ann', 'A', 'ab'), (2, 'Bob', NULL, NULL), (3, 'Çé', 'B', '');
        INSERT INTO orders VALUES (10, 1, '2024-01-02', 50.5, ['x']), (11, 1, '2024-02-03', 150, NULL),
                                  (12, 3, NULL, 200.25, []);
        INSERT INTO "we""ird"."{INJECTION.replace('"', '""')}" VALUES ('a'), (''), (NULL);
    """)
    con.close()
    return str(db)


def _run(db: str, out: Path, **kw) -> BundleManifest:
    return extract.run("duckdb", url=f"duckdb:///{db}", out_dir=out, **kw)


def _script(db: str, out: Path, **kw) -> BundleManifest:
    """Option 2: render, let DuckDB run the script (two rounds), then finalize."""
    out.mkdir(parents=True)
    req = extract.request_for(**kw)
    for discovered in (None, out):
        steps = extract.render("duckdb", discovered=discovered, **kw)
        con = duckdb.connect(db, read_only=True)
        con.execute(extract.script("duckdb", steps, out_dir=str(out), request=req))
        con.close()
    return extract.finalize("duckdb", out, req)


SCOPE = {"schemas": ["main", '"we""ird"']}


@pytest.mark.parametrize(
    "kw",
    [
        {},
        {"stats": True},
        {"stats": True, "stats_values": True},
        {"stats": True, "stats_values": True, "stats_sample": 50},
    ],
)
def test_run_and_script_write_identical_files(shop, tmp_path, kw):
    m1 = _run(shop, tmp_path / "run", **SCOPE, **kw)
    m2 = _script(shop, tmp_path / "script", **SCOPE, **kw)
    without_context = lambda files: {k: v for k, v in files.items() if k != "context.json"}  # noqa: E731
    assert without_context(m1.files) == without_context(m2.files)  # same files, same hashes; context has the time
    for name in OUTPUTS:
        a, b = tmp_path / "run" / name, tmp_path / "script" / name
        assert a.exists() == b.exists()
        if a.exists():
            assert a.read_bytes() == b.read_bytes(), name
    assert [s.status for s in m1.steps] == [s.status for s in m2.steps]
    assert not [s for s in m1.steps if s.status in ("failed", "missing")]


@pytest.mark.parametrize("make", [_run, _script])
def test_bundle_opens_with_the_reader(shop, tmp_path, make):
    """Both ways of making a bundle give one the reader accepts, with every ok step readable."""
    make(shop, tmp_path / "b", **SCOPE, stats=True)
    b = ExtractedWorkloadBundle.open(tmp_path / "b")
    assert b.dialect == "duckdb"
    assert {t.name for t in b.tables()} >= {"customer", "orders", "big_orders"}
    assert {d.name for d in b.ddl()} == {t.name for t in b.tables()}
    assert {c.table for c in b.columns()} == {t.name for t in b.tables()}
    assert b.table_stats() and b.column_stats() and b.context() is not None
    assert b.step("query_history").status == "unavailable" and b.queries() == []


def test_extractor_steps_match_the_reader():
    assert {s.output: s.model for s in STEP_SPECS} == STEP_FILES


def test_bundle_content(shop, tmp_path):
    m = _run(shop, tmp_path / "b", **SCOPE, stats=True, stats_values=True)
    by = {s.name: s for s in m.steps}
    assert by["query_history"].status == "unavailable"
    assert all(
        by[n].status == "ok" for n in ("context", "list_tables", "list_columns", "ddl", "table_stats", "column_stats")
    )
    tables = {(t.schema_name, t.name, t.kind) for t in read_rows(tmp_path / "b" / "tables.csv", TableEntry)}
    assert ("main", "big_orders", "view") in tables and ('we"ird', INJECTION, "table") in tables
    assert (m.resolved_tables, m.resolved_views) == (4, 1)
    rows = {(t.table, t.value) for t in read_rows(tmp_path / "b" / "table_stats.csv", TableStat)}
    assert {("customer", "3"), ("orders", "3"), ("tmp_scratch", "0"), (INJECTION, "3")} == rows
    stats = {(s.table, s.column, s.metric): s.value for s in read_rows(tmp_path / "b" / "column_stats.csv", ColumnStat)}
    assert stats[("customer", "c_seg", "null_count")] == "1"
    assert stats[("customer", "c_name", "avg_length")] == "10/3"  # bytes: Ann 3 + Bob 3 + Çé 4
    assert stats[("customer", "c_blob", "max_length")] == "2"
    assert stats[(INJECTION, "v", "null_count")] == "1"  # '' is a value, not NULL
    assert json.loads(stats[("orders", "o_total", "quantiles")])[-1] == 200.25
    assert ("orders", "o_tags", "distinct_count") not in stats  # nested: null count only
    for d in (json.loads(x) for x in (tmp_path / "b" / "ddl.jsonl").read_text().splitlines()):
        assert isinstance(sqlglot.parse_one(d["sql"], read="duckdb"), exp.Create)
    assert json.loads((tmp_path / "b" / "manifest.json").read_text())["engine"] == "duckdb"
    con = duckdb.connect(shop, read_only=True)
    assert con.execute("SELECT count(*) FROM customer").fetchone() == (3,)  # injection did nothing


def test_statistics_off_by_default_and_values_need_opt_in(shop, tmp_path):
    m = _run(shop, tmp_path / "a", **SCOPE)
    assert {s.name: s.status for s in m.steps}["column_stats"] == "skipped"
    assert not (tmp_path / "a" / "column_stats.csv").exists()
    assert m.literal_policy == "no_values"
    m = _run(shop, tmp_path / "b", **SCOPE, stats=True)
    metrics = {s.metric for s in read_rows(tmp_path / "b" / "column_stats.csv", ColumnStat)}
    assert metrics == {"rows_examined", "null_count", "distinct_count", "avg_length", "max_length"}
    assert m.literal_policy == "no_values"
    with pytest.raises(ValueError):
        _run(shop, tmp_path / "c", **SCOPE, stats_values=True)


def test_scope_patterns_and_explicit_tables(shop, tmp_path):
    _run(shop, tmp_path / "a", schemas=["main"], exclude=["tmp_*"])
    names = {t.name for t in read_rows(tmp_path / "a" / "tables.csv", TableEntry)}
    assert names == {"customer", "orders", "big_orders"}
    _run(shop, tmp_path / "b", tables=["main.orders", "customer"], stats=True)
    names = {t.name for t in read_rows(tmp_path / "b" / "tables.csv", TableEntry)}
    assert names == {"customer", "orders"}
    steps = {s.name: s.status for s in extract.render("duckdb", tables=["main.orders"], stats=True)}
    # explicit names do not replace discovery: kinds and stored names come from the table list
    assert steps["table_stats"] == "needs_discovery" and steps["column_stats"] == "needs_discovery"
    with pytest.raises(ScopeError):
        extract.render("duckdb", tables=["a"], schemas=["main"])
    with pytest.raises(ScopeError):
        extract.render("duckdb")


def test_column_filters_and_sampling_source(shop, tmp_path):
    _run(shop, tmp_path / "a", schemas=["main"], stats=True, stats_sample=10, stats_columns={"exclude": ["*_name"]})
    stats = read_rows(tmp_path / "a" / "column_stats.csv", ColumnStat)
    assert stats and all(s.source == "computed_sample" for s in stats)
    assert "c_name" not in {s.column for s in stats}
    # table row counts are never sampled
    assert {t.source for t in read_rows(tmp_path / "a" / "table_stats.csv", TableStat)} == {"computed"}


def test_extraction_is_deterministic(shop, tmp_path):
    for d in ("a", "b"):
        _run(shop, tmp_path / d, **SCOPE, stats=True, stats_values=True, stats_sample=50)
    for name in OUTPUTS:
        assert (tmp_path / "a" / name).read_bytes() == (tmp_path / "b" / name).read_bytes(), name


def test_read_only_check():
    for bad in ("DROP TABLE t", "SELECT 1; SELECT 2", "INSERT INTO t VALUES (1)", "COPY t TO 'x.csv'", "SELEC"):
        with pytest.raises(NotReadOnly):
            check_read_only(bad, "duckdb")
    check_read_only("WITH a AS (SELECT 1 AS x) SELECT * FROM a", "duckdb")


def test_templates_cannot_print_unquoted_values(tmp_path):
    env = environment("duckdb")
    with pytest.raises(UnsafeTemplateValue):
        env.from_string("SELECT * FROM {{ name }}").render(name="t; DROP TABLE x")
    q = Quoter("duckdb")
    assert env.from_string("SELECT {{ q.lit(v) }}").render(q=q, v="it's") == "SELECT 'it''s'"
    with pytest.raises(UnsafeTemplateValue):
        q.num("1; DROP TABLE x")


def test_csv_null_and_empty_string_round_trip(tmp_path):
    p = tmp_path / "t.csv"
    write_rows(p, TableEntry, [(None, "", "a,b\nc", "table"), ("c", 's"q', "x", "view")])
    rows = read_rows(p, TableEntry)
    assert (rows[0].catalog, rows[0].schema_name, rows[0].name) == (None, "", "a,b\nc")
    assert rows[1].schema_name == 's"q'


def test_tpch_ddl_round_trip(tmp_path):
    db = tmp_path / "tpch.duckdb"
    con = duckdb.connect(str(db))
    con.execute((BENCH / "tpch" / "dss.ddl").read_text())
    con.close()
    _run(str(db), tmp_path / "b", schemas=["main"])
    ddl = [json.loads(x) for x in (tmp_path / "b" / "ddl.jsonl").read_text().splitlines()]
    assert sorted(d["name"] for d in ddl) == sorted(  # DuckDB keeps the DDL's upper case
        ["CUSTOMER", "LINEITEM", "NATION", "ORDERS", "PART", "PARTSUPP", "REGION", "SUPPLIER"]
    )


def test_names_and_patterns_ignore_case(shop, tmp_path):
    _run(shop, tmp_path / "a", tables=["MAIN.Orders", '"CUSTOMER"'])
    assert {t.name for t in read_rows(tmp_path / "a" / "tables.csv", TableEntry)} == {"customer", "orders"}
    _run(
        shop,
        tmp_path / "b",
        schemas=["Main"],
        include=["ORD*", "Cust*"],
        stats=True,
        stats_columns={"exclude": ["C_NAME"]},
    )
    assert {t.name for t in read_rows(tmp_path / "b" / "tables.csv", TableEntry)} == {"customer", "orders"}
    cols = {s.column for s in read_rows(tmp_path / "b" / "column_stats.csv", ColumnStat)}
    assert "c_name" not in cols and "c_seg" in cols
