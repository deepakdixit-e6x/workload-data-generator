"""Tables keyed by catalog, schema and name: the same table name in two schemas, queries resolved
through their session schema, qualified DDL text, and verify on located tables."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from workload_models.bundle import (
    BundleManifest,
    DdlRecord,
    ExtractedWorkloadBundle,
    QueryRecord,
    Request,
    StepResult,
)
from workload_models.bundle_io import sha256, write_rows
from workload_planner import PlanningError, Workload, plan, verify
from workload_planner.analyze.model import Schema, Table

DDL = [
    ["shop", "sales", "customer", "CREATE TABLE customer (c_id INTEGER PRIMARY KEY, c_name VARCHAR)"],
    [
        "shop",
        "sales",
        "orders",
        "CREATE TABLE orders (o_id INTEGER PRIMARY KEY, o_cust INTEGER REFERENCES customer (c_id), "
        "o_total DECIMAL(10, 2))",
    ],
    ["shop", "archive", "orders", "CREATE TABLE orders (o_id INTEGER PRIMARY KEY, o_ref INTEGER, o_note VARCHAR)"],
]
# (query id, session schema, sql)
HISTORY = [
    ("q1", "sales", "SELECT o_total FROM orders JOIN customer ON o_cust = c_id WHERE c_name = 'Ann'"),
    ("q2", "archive", "SELECT o_note FROM orders WHERE o_id = 7"),
    ("q3", None, "SELECT o_note FROM shop.archive.orders WHERE o_note = 'x'"),
    ("q4", None, "SELECT count(*) FROM orders"),
    (
        "q5",
        "sales",
        "SELECT a.o_note FROM archive.orders AS a JOIN orders AS s ON a.o_ref = s.o_id WHERE s.o_total > 3",
    ),
]


def _bundle(folder: Path) -> ExtractedWorkloadBundle:
    folder.mkdir()
    write_rows(folder / "ddl.jsonl", DdlRecord, [[c, s, n, "table", sql] for c, s, n, sql in DDL])
    rows = [
        [qid, sql, "shop" if sch else None, sch, "succeeded", None, None, None, None, None] for qid, sch, sql in HISTORY
    ]
    write_rows(folder / "query_history.jsonl", QueryRecord, rows)
    files = ["ddl.jsonl", "query_history.jsonl"]
    manifest = BundleManifest(
        option="connection",
        engine="duckdb",
        engine_version=None,
        extractor_version="0.1.0",
        template_version="t",
        extraction_started_at=None,
        extraction_finished_at=datetime(2026, 12, 1, tzinfo=UTC),
        target="shop",
        user=None,
        role=None,
        request=Request(),
        resolved_tables=3,
        resolved_views=0,
        steps=[
            StepResult(name="ddl", output="ddl.jsonl", status="ok", rows=3),
            StepResult(name="query_history", output="query_history.jsonl", status="ok", rows=len(rows)),
        ],
        literal_policy="no_values",
        files={f: sha256(folder / f) for f in files},
    )
    (folder / "manifest.json").write_text(manifest.model_dump_json(by_alias=True), encoding="utf-8")
    return ExtractedWorkloadBundle.open(folder)


@pytest.fixture
def workload(tmp_path: Path) -> Workload:
    return Workload.from_bundle(_bundle(tmp_path / "b"))


def _items(p) -> dict[str, dict]:
    return {q["id"].removeprefix("history/"): q for q in p.plan["queries"]["items"]}


def test_same_name_in_two_schemas(workload):
    p = plan(workload, seed=1, size="10MB", row_counts={"sales.orders": 1000})
    tables = {t["name"]: t.get("location") for t in p.plan["tables"]}
    assert tables == {
        "customer": {"catalog": "shop", "schema": "sales", "table": "customer"},
        "sales.orders": {"catalog": "shop", "schema": "sales", "table": "orders"},
        "archive.orders": {"catalog": "shop", "schema": "archive", "table": "orders"},
    }
    rels = {(r["child"], r["parent"], r["source"]) for r in p.plan["relationships"]}
    assert ("sales.orders", "customer", "ddl") in rels  # REFERENCES customer, resolved in sales


def test_queries_resolve_through_session_and_qualifiers(workload):
    items = _items(plan(workload, seed=1, size="10MB"))
    assert items["q1"]["tables"] == ["customer", "sales.orders"]  # session sales
    assert items["q2"]["tables"] == ["archive.orders"]  # session archive
    assert items["q3"]["tables"] == ["archive.orders"]  # written catalog.schema.table
    assert items["q5"]["tables"] == ["archive.orders", "sales.orders"]  # both, in one query
    assert items["q4"]["tables"] == []  # no session, two tables named orders
    assert any("ambiguous table orders" in n for n in items["q4"]["notes"])
    assert items["q4"]["l0"] != "guaranteed"


def test_verify_runs_queries_on_located_tables(workload):
    pytest.importorskip("duckdb")
    p = plan(workload, seed=1, size="10MB")
    r = verify(p, workload)
    by = {x["id"].removeprefix("history/"): x for x in r.results}
    for q in ("q1", "q2", "q3", "q5"):
        assert "error" not in by[q], by[q]
    assert r.ok
    guaranteed = [q for q, x in _items(p).items() if x["l0"] == "guaranteed"]
    assert {"q1", "q2", "q3", "q5"} <= set(guaranteed)


def test_qualified_ddl_text_in_plain_sql(tmp_path):
    ddl = tmp_path / "ddl.sql"
    ddl.write_text(
        "CREATE TABLE sales.orders (o_id INTEGER PRIMARY KEY, o_total INTEGER);\n"
        "CREATE TABLE archive.orders (o_id INTEGER PRIMARY KEY, o_note VARCHAR);\n"
        "CREATE TABLE region (r_id INTEGER PRIMARY KEY);\n"
    )
    q = tmp_path / "q.sql"
    q.write_text("SELECT o_note FROM archive.orders WHERE o_id = 2")
    w = Workload.from_sql("duckdb", [ddl], [q])
    p = plan(w, seed=1, size="1MB")
    assert [t["name"] for t in p.plan["tables"]] == ["sales.orders", "archive.orders", "region"]
    assert "location" not in p.plan["tables"][2]
    assert p.plan["queries"]["items"][0]["tables"] == ["archive.orders"]
    pytest.importorskip("duckdb")
    assert verify(p, w).ok


def test_same_table_twice_in_one_schema_is_an_error(tmp_path):
    ddl = tmp_path / "ddl.sql"
    ddl.write_text("CREATE TABLE s.t (a INTEGER); CREATE TABLE s.t (b INTEGER); CREATE TABLE u.t (c INTEGER);")
    with pytest.raises(PlanningError) as e:
        plan(Workload.from_sql("duckdb", [ddl]), seed=1, size="1MB")
    errors = [d for d in e.value.diags.items if d["level"] == "error"]
    assert [d["code"] for d in errors] == ["ddl.duplicate_table"] and "s.t" in errors[0]["message"]


def _schema(*tables: tuple[str | None, str | None, str]) -> Schema:
    s = Schema()
    for cat, sch, name in tables:
        key = ".".join(p for p in (cat, sch, name) if p)
        s.tables[key] = Table(key, key, [], catalog=cat, schema=sch, bare=name)
    return s


def test_resolve_rules():
    s = _schema(("c", "a", "t"), ("c", "b", "t"), (None, None, "u"), ("c", "Mixed", "v"))
    assert s.resolve("t", "a")[0].name == "c.a.t"
    assert s.resolve("t", defaults=("c", "b"))[0].name == "c.b.t"
    table, several = s.resolve("t")
    assert table is None and [x.name for x in several] == ["c.a.t", "c.b.t"]
    assert s.resolve("t", "z") == (None, [])  # no schema z
    assert s.resolve("u", "any", "where")[0].name == "u"  # location unknown: fits any qualifier
    assert s.resolve("v", "mixed")[0].name == "c.Mixed.v"  # exact first, then without case
    assert s.resolve("nope") == (None, [])


def test_keys_take_the_shortest_distinguishing_suffix(tmp_path):
    ddl = tmp_path / "ddl.sql"
    ddl.write_text(
        "CREATE TABLE c1.s.t (a INTEGER); CREATE TABLE c2.s.t (a INTEGER); CREATE TABLE c1.x.t (a INTEGER);"
        "CREATE TABLE c1.s.solo (a INTEGER);"
    )
    p = plan(Workload.from_sql("duckdb", [ddl]), seed=1, size="1MB")
    assert [t["name"] for t in p.plan["tables"]] == ["c1.s.t", "c2.s.t", "x.t", "solo"]


def test_name_rules_read_the_bare_name(tmp_path):
    ddl = tmp_path / "ddl.sql"
    ddl.write_text(
        "CREATE TABLE a.date_dim (d_date_sk INTEGER PRIMARY KEY, d_date DATE);"
        "CREATE TABLE b.date_dim (d_date_sk INTEGER PRIMARY KEY, d_date DATE);"
        "CREATE TABLE a.sales (s_id INTEGER PRIMARY KEY, s_date_sk INTEGER REFERENCES date_dim (d_date_sk));"
    )
    p = plan(Workload.from_sql("duckdb", [ddl]), seed=1, size="1MB")
    assert {t["name"]: t["class"] for t in p.plan["tables"]} == {
        "a.date_dim": "calendar",
        "b.date_dim": "calendar",
        "sales": "fact",
    }


def test_snowflake_style_upper_case_names():
    """GET_DDL text is unqualified and the bundle says where each table lives; names are stored
    upper case and queries write them in any case."""
    from workload_planner import Query

    w = Workload(
        "snowflake",
        ddl=(
            (
                "d1",
                "create or replace TABLE ORDERS (O_ID NUMBER(38,0) NOT NULL, O_TOTAL NUMBER(10,2), "
                "primary key (O_ID));",
            ),
            (
                "d2",
                "create or replace TABLE ORDERS (O_ID NUMBER(38,0) NOT NULL, O_NOTE VARCHAR(20), primary key (O_ID));",
            ),
        ),
        queries=(
            Query(
                "history/a",
                "select o_total from orders where o_id = 5",
                session_catalog="SHOP",
                session_schema="SALES",
                from_history=True,
            ),
            Query("history/b", 'select o_note from shop.archive."ORDERS" where o_id = 6', from_history=True),
        ),
        ddl_locations=(("d1", "SHOP", "SALES"), ("d2", "SHOP", "ARCHIVE")),
    )
    p = plan(w, seed=1, size="1MB")
    assert [t["name"] for t in p.plan["tables"]] == ["SALES.ORDERS", "ARCHIVE.ORDERS"]
    assert {q["id"]: q["tables"] for q in p.plan["queries"]["items"]} == {
        "history/a": ["SALES.ORDERS"],
        "history/b": ["ARCHIVE.ORDERS"],
    }
    pytest.importorskip("duckdb")
    r = verify(p, w)
    assert r.ok and all("error" not in x for x in r.results), r.results


def test_real_duckdb_bundle_with_two_schemas(tmp_path):
    """Extract a DuckDB database with orders in two schemas, then plan and verify from the bundle,
    with plain SQL queries added (DuckDB records no history)."""
    duckdb = pytest.importorskip("duckdb")
    extract = pytest.importorskip("workload_extractor.extract")
    db = tmp_path / "shop.duckdb"
    con = duckdb.connect(str(db))
    con.execute("""
        CREATE SCHEMA sales; CREATE SCHEMA archive;
        CREATE TABLE sales.customer (c_id INTEGER PRIMARY KEY, c_name VARCHAR);
        CREATE TABLE sales.orders (o_id INTEGER PRIMARY KEY, o_cust INTEGER REFERENCES sales.customer (c_id));
        CREATE TABLE archive.orders (o_id INTEGER PRIMARY KEY, o_note VARCHAR);
    """)
    con.close()
    extract.run("duckdb", url=f"duckdb:///{db}", schemas=["sales", "archive"], out_dir=tmp_path / "bundle")
    q = tmp_path / "q.sql"
    q.write_text(
        "SELECT c_name FROM sales.orders JOIN sales.customer ON o_cust = c_id WHERE c_name = 'Bo';\n"
        "SELECT o_note FROM archive.orders WHERE o_note = 'late';\n"
    )
    w = Workload.from_bundle(ExtractedWorkloadBundle.open(tmp_path / "bundle"), extra_queries=[q])
    p = plan(w, seed=3, size="1MB")
    assert sorted(t["name"] for t in p.plan["tables"]) == ["archive.orders", "customer", "sales.orders"]
    assert {t["location"]["catalog"] for t in p.plan["tables"]} == {"shop"}
    assert [x["tables"] for x in p.plan["queries"]["items"]] == [["customer", "sales.orders"], ["archive.orders"]]
    assert all(x["l0"] == "guaranteed" for x in p.plan["queries"]["items"])
    r = verify(p, w)
    assert r.ok and all(x["rows"] for x in r.results), r.results
