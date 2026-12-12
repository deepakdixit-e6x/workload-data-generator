"""Engine-independent parts: per-table steps, the history window, engine lookup, SHOW CREATE check."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from workload_extractor import extract
from workload_extractor.engines import ENGINES, get_engine, implemented
from workload_extractor.engines.duckdb import DuckDB
from workload_extractor.scope import TableRef
from workload_extractor.sqlrender import NotReadOnly, Sql, check_read_only, check_show_create
from workload_extractor.steps import PerTable

duckdb = pytest.importorskip("duckdb")


class PerTableDuckDB(DuckDB):
    """DuckDB with its DDL step done one statement per table, the way engines with only
    SHOW CREATE TABLE do it. A table listed in `ghosts` does not exist, to exercise failures."""

    needs = {**DuckDB.needs, "ddl": "tables"}
    ghosts: tuple[TableRef, ...] = ()

    def step_sql(self, step, scope, opts, tables, columns):
        if step != "ddl":
            return super().step_sql(step, scope, opts, tables, columns)
        items = []
        for t in [*(tables or []), *self.ghosts]:
            fn = "duckdb_tables()" if t.kind == "table" else "duckdb_views()"
            col = "table_name" if t.kind == "table" else "view_name"
            sql = (
                f"SELECT sql FROM {fn} WHERE database_name = {self.q.lit(t.catalog)}"
                f" AND schema_name = {self.q.lit(t.schema)} AND {col} = {self.q.lit(t.name)}"
            )
            check_read_only(sql, self.dialect)
            items.append((t, Sql(sql)))
        return PerTable(tuple(items))


@pytest.fixture
def db(tmp_path: Path) -> str:
    path = tmp_path / "shop.duckdb"
    con = duckdb.connect(str(path))
    con.execute("""
        CREATE TABLE customer(c_id INTEGER PRIMARY KEY, c_name VARCHAR);
        CREATE TABLE orders(o_id BIGINT, o_cust INTEGER REFERENCES customer(c_id));
        CREATE VIEW v AS SELECT * FROM orders;
    """)
    con.close()
    return str(path)


@pytest.fixture
def per_table(monkeypatch):
    eng = PerTableDuckDB()
    monkeypatch.setattr(extract, "get_engine", lambda name: eng)
    return eng


def test_per_table_step_run_and_script_agree(db, tmp_path, per_table):
    ran = extract.run("duckdb", url=f"duckdb:///{db}", out_dir=tmp_path / "run", schemas=["main"])
    ddl = next(s for s in ran.steps if s.name == "ddl")
    assert (ddl.status, ddl.rows, ddl.note) == ("ok", 3, "")

    # option 2: first round lists tables; the second renders one statement per table
    out = tmp_path / "script"
    out.mkdir()
    req = extract.request_for(schemas=["main"])
    con = duckdb.connect(db, read_only=True)
    con.execute(extract.script("duckdb", extract.render("duckdb", schemas=["main"]), out_dir=str(out), request=req))
    steps = extract.render("duckdb", schemas=["main"], discovered=out)
    ddl_step = next(s for s in steps if s.name == "ddl")
    assert ddl_step.status == "ready" and ddl_step.sql is None and len(ddl_step.per_table) == 3
    text = extract.script("duckdb", steps, out_dir=str(out), request=req)
    assert f"-- save as {out}/ddl/0003.sql" in text
    # the customer saves each result as the numbered file
    (out / "ddl").mkdir()
    for i, (_, sql) in enumerate(ddl_step.per_table, 1):
        (out / "ddl" / f"{i:04d}.sql").write_text(con.execute(sql).fetchone()[0] + "\n", encoding="utf-8")
    con.close()
    manifest = extract.finalize("duckdb", out, req)
    assert next(s for s in manifest.steps if s.name == "ddl").status == "ok"
    assert (out / "ddl.jsonl").read_bytes() == (tmp_path / "run" / "ddl.jsonl").read_bytes()


def test_per_table_failures_are_counted_not_fatal(db, tmp_path, per_table):
    per_table.ghosts = (TableRef("shop", "main", "gone"),)
    ran = extract.run("duckdb", url=f"duckdb:///{db}", out_dir=tmp_path / "run", schemas=["main"])
    ddl = next(s for s in ran.steps if s.name == "ddl")
    assert ddl.status == "ok" and ddl.rows == 3
    assert ddl.note.startswith("1 of 4 tables failed; first: shop.main.gone: ValueError: empty result")


def test_history_window_is_normalized_to_utc():
    req = extract.request_for(schemas=["s"], window=("2026-01-01", "2026-01-31T12:00:00+05:30"))
    assert req.history_window == (datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 31, 6, 30, tzinfo=UTC))
    assert '"history_window":["2026-01-01T00:00:00Z","2026-01-31T06:30:00Z"]' in req.model_dump_json()
    for bad, msg in [
        (("2026-02-01", "2026-01-01"), "before its end"),
        (("yesterday", "2026-01-01"), "ISO 8601"),
        (("2024-01-01", "2026-01-01"), "366 days"),
    ]:
        with pytest.raises(ValueError, match=msg):
            extract.request_for(schemas=["s"], window=bad)


def test_engine_lookup():
    assert implemented()[0] == "duckdb" and set(implemented()) <= set(ENGINES)
    with pytest.raises(ValueError, match="unknown engine"):
        get_engine("oracle")
    with pytest.raises(NotImplementedError):
        get_engine("spark")


@pytest.mark.parametrize(
    "sql",
    [
        "SHOW CREATE TABLE a.b",  # unquoted
        "SHOW CREATE TABLE `a`; DROP TABLE x",
        "SHOW CREATE TABLE `a` -- x",
        "SHOW TABLES",
        "show create table `a`",
    ],
)
def test_show_create_check_rejects(sql):
    with pytest.raises(NotReadOnly):
        check_show_create(sql, "databricks")


def test_show_create_quotes_hostile_names():
    eng = DuckDB()
    for dialect in ("databricks", "trino", "snowflake", "clickhouse"):
        eng.dialect = dialect
        eng.q = type(eng.q)(dialect)
        sql = eng.show_create(TableRef("c", 's`x"y', "t; DROP TABLE z --", "view"))
        check_show_create(sql, dialect)
        assert sql.startswith("SHOW CREATE VIEW ")


def test_show_create_covers_every_object_kind():
    from typing import get_args

    from workload_models.bundle import ObjectKind

    eng = DuckDB()
    for kind in get_args(ObjectKind):
        check_show_create(eng.show_create(TableRef("c", "s", "t", kind)), eng.dialect)


@pytest.mark.parametrize(
    ("case", "text", "expected"),
    [
        ("upper", 'db.Sales."MixedCase"', ("DB", "SALES", "MixedCase")),
        ("lower", 'Cat."Sch".TBL', ("cat", "sch", "tbl")),
        ("exact", 'Db."We""ird".Tbl', ("Db", 'We"ird', "Tbl")),
        ("ignore", "Main.Orders", (None, "Main", "Orders")),
    ],
)
def test_name_case_rules(case, text, expected):
    from workload_extractor.scope import parse_table

    t = parse_table(text, "snowflake" if case == "upper" else "duckdb", case)
    assert (t.catalog, t.schema, t.name) == expected


def test_pattern_matching_follows_case_rule():
    from workload_extractor.scope import matches

    assert matches("FCT_SALES", "fct_*", "upper") and matches("fct_sales", "FCT_*", "lower")
    assert matches("Orders", "ord*", "ignore")
    assert not matches("Orders", "ord*", "exact") and matches("Orders", "Ord*", "exact")


def test_shared_template_folders(tmp_path, monkeypatch):
    from workload_extractor import sqlrender

    for d, files in {
        "own": {"a.sql.j2": "SELECT 1 AS own"},
        "shared": {"a.sql.j2": "SELECT 2", "b.sql.j2": "SELECT 3"},
    }.items():
        (tmp_path / d).mkdir()
        for name, text in files.items():
            (tmp_path / d / name).write_text(text)
    monkeypatch.setattr(sqlrender, "SQL_DIR", tmp_path)
    env = sqlrender.environment(("own", "shared"))
    assert env.get_template("a.sql.j2").render() == "SELECT 1 AS own"
    assert env.get_template("b.sql.j2").render() == "SELECT 3"
    v = sqlrender.template_version(("own", "shared"))
    (tmp_path / "shared" / "a.sql.j2").write_text("SELECT 99")  # shadowed: does not change the version
    assert sqlrender.template_version(("own", "shared")) == v
    (tmp_path / "shared" / "b.sql.j2").write_text("SELECT 4")
    assert sqlrender.template_version(("own", "shared")) != v
