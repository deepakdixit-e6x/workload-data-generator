"""Engine-independent parts: per-table and per-schema steps, external steps, discovery rounds, the history
window, engine lookup, the SHOW CREATE and metadata command checks."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from workload_extractor import extract
from workload_extractor.bundle_io import read_rows
from workload_extractor.engines import ENGINES, get_engine, implemented
from workload_extractor.engines.duckdb import DuckDB
from workload_extractor.scope import SchemaRef, TableRef
from workload_extractor.sqlrender import NotReadOnly, Sql, check_metadata_command, check_read_only, check_show_create
from workload_extractor.steps import External, PerTable, SkipStep
from workload_models.bundle import DdlRecord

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


def test_per_table_text_is_stripped_as_in_the_script_form(db, tmp_path, monkeypatch):
    """SHOW CREATE TABLE often ends with a newline; finalize() strips the saved text, so run() must too."""

    class Padded(PerTableDuckDB):
        def step_sql(self, step, scope, opts, tables, columns):
            st = super().step_sql(step, scope, opts, tables, columns)
            if step != "ddl":
                return st
            return PerTable(tuple((t, Sql(f"SELECT '\n' || ({sql}) || '\n  '")) for t, sql in st.items))

    eng = Padded()
    monkeypatch.setattr(extract, "get_engine", lambda name: eng)
    extract.run("duckdb", url=f"duckdb:///{db}", out_dir=tmp_path / "run", schemas=["main"])
    ddl = read_rows(tmp_path / "run" / "ddl.jsonl", DdlRecord)
    assert ddl and all(d.sql == d.sql.strip() and d.sql.startswith("CREATE") for d in ddl)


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
    missing = [e for e in ENGINES if e not in implemented()]
    for name in missing:
        with pytest.raises(NotImplementedError):
            get_engine(name)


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


# ---- metadata commands, per-schema row steps, external steps -----------------------------------
@pytest.mark.parametrize(
    "sql",
    [
        "SHOW TABLES IN `s`",
        "SHOW TABLES IN `c`.`s`",
        'SHOW VIEWS IN `we"ird`',
        "DESCRIBE TABLE `t`",
        "DESCRIBE TABLE `c`.`s`.`x'); DROP TABLE customer; --`",
        "DESCRIBE TABLE `s`.`back``tick`",
    ],
)
def test_metadata_command_check_accepts(sql):
    check_metadata_command(sql, "spark")


@pytest.mark.parametrize(
    "sql",
    [
        "SHOW TABLES IN s",  # unquoted
        "SHOW TABLES IN `s`.t",
        "SHOW TABLES IN `a`.`b`.`c`",  # a schema has at most two parts
        "DESCRIBE TABLE `a`.`b`.`c`.`d`",
        "SHOW TABLES",
        "SHOW TABLES IN `s` LIKE 'x*'",
        "SHOW TABLE EXTENDED IN `s` LIKE '*'",
        "DESCRIBE TABLE EXTENDED `t`",
        "DESCRIBE TABLE `t` PARTITION (p = 1)",
        "DESCRIBE TABLE `t` AS JSON",
        "DESCRIBE TABLE `t`; DROP TABLE `t`",
        "DESCRIBE TABLE `t` -- x",
        "DESCRIBE TABLE `t`\n",
        "DESCRIBE TABLE (SELECT 1)",
        "describe table `t`",
        "SHOW CREATE TABLE `t`",
        "SELECT 1",
    ],
)
def test_metadata_command_check_rejects(sql):
    with pytest.raises(NotReadOnly):
        check_metadata_command(sql, "spark")


class RowsDuckDB(DuckDB):
    """DuckDB driven the way an engine without information_schema is (Spark): tables listed per
    schema and columns per table, both "rows" steps, and history as an External step."""

    needs = {**DuckDB.needs, "list_columns": "tables", "ddl": "tables", "query_history": "scope"}
    unavailable = {}
    options = {"fake_history": "query text to report"}
    ghost_schema = False

    def step_sql(self, step, scope, opts, tables, columns):
        q = self.q
        if step == "list_tables":
            schemas = [s.schema for s in scope.schemas] + (["gone"] if self.ghost_schema else [])
            items = []
            for s in schemas:
                sql = (
                    "SELECT database_name AS db, table_name AS name, 'table' AS kind FROM duckdb_tables()"
                    f" WHERE schema_name = {q.lit(s)} UNION ALL SELECT database_name, view_name, 'view'"
                    f" FROM duckdb_views() WHERE NOT internal AND schema_name = {q.lit(s)}"
                )
                if s == "gone":
                    sql = "SELECT * FROM gone.nothing"
                check_read_only(sql, self.dialect)
                items.append((SchemaRef(None, s), Sql(sql)))
            return PerTable(tuple(items), result="rows")
        if step == "list_columns":
            items = []
            for t in tables or []:
                sql = (
                    "SELECT column_name, data_type, is_nullable FROM duckdb_columns()"
                    f" WHERE schema_name = {q.lit(t.schema)} AND table_name = {q.lit(t.name)} ORDER BY column_index"
                )
                check_read_only(sql, self.dialect)
                items.append((t, Sql(sql)))
            return PerTable(tuple(items), result="rows")
        if step == "query_history":
            return External("ask the fake history service")
        return super().step_sql(step, scope, opts, tables, columns)

    def per_table_rows(self, step, scope, results):
        if step == "list_tables":
            rows = [[r["db"], item.schema, r["name"], r["kind"]] for item, rs in results for r in rs]
            return sorted(rows, key=lambda r: (r[1], r[2]))
        out = []
        for ref, rs in results:
            for i, r in enumerate(rs, 1):
                nullable = "true" if r["is_nullable"] in (True, "true") else "false"
                out.append([ref.catalog, ref.schema, ref.name, r["column_name"], str(i), r["data_type"], nullable])
        return out

    def run_external(self, step, scope, opts, options, out):
        if "fake_history" not in options:
            raise SkipStep("no fake history given")
        return [["q1", options["fake_history"], None, None, "succeeded", None, None, None, None, None]]

    def assemble_external(self, step, scope, opts, folder, out):
        f = folder / "saved.txt"
        if not f.exists():
            return None
        return [["q1", f.read_text(encoding="utf-8"), None, None, "succeeded", None, None, None, None, None]]


@pytest.fixture
def rows_engine(monkeypatch):
    eng = RowsDuckDB()
    monkeypatch.setattr(extract, "get_engine", lambda name: eng)
    return eng


def _customer_runs(db: str, steps, out: Path) -> None:
    """What a customer does with a script round: every ready query saved as its step file, every
    per-table statement saved as its numbered file (text, or rows as JSON Lines)."""
    from workload_extractor.bundle_io import write_rows
    from workload_extractor.steps import SPEC_BY_NAME

    con = duckdb.connect(db, read_only=True)
    for st in steps:
        if st.status != "ready":
            continue
        if st.sql:
            cur = con.execute(st.sql)
            write_rows(out / st.output, SPEC_BY_NAME[st.name].model, cur.fetchall())
        for i, (_, sql) in enumerate(st.per_table, 1):
            f = out / st.per_table_file(i)
            f.parent.mkdir(exist_ok=True)
            cur = con.execute(sql)
            if st.per_table_result == "text":
                f.write_text(cur.fetchone()[0], encoding="utf-8")
            else:
                names = [d[0] for d in cur.description]
                lines = [json.dumps(dict(zip(names, r, strict=True))) + "\n" for r in cur.fetchall()]
                f.write_text("".join(lines), encoding="utf-8")
    con.close()


def test_row_steps_run_in_discovery_rounds_and_script_agrees(db, tmp_path, rows_engine):
    kw = {"schemas": ["main"], "stats": True}
    ran = extract.run(
        "duckdb", url=f"duckdb:///{db}", out_dir=tmp_path / "run", engine_options={"fake_history": "SELECT 1"}, **kw
    )
    status = {s.name: (s.status, s.rows) for s in ran.steps}
    assert status == {
        "context": ("ok", 1),
        "list_tables": ("ok", 3),
        "list_columns": ("ok", 6),  # needs the table list: second round
        "ddl": ("ok", 3),
        "query_history": ("ok", 1),
        "table_stats": ("ok", 2),
        "column_stats": ("ok", 12),  # needs the columns: third round
    }

    # option 2: one round per discovery step; finalize builds tables.csv, then columns.csv
    out = tmp_path / "script"
    out.mkdir()
    req = extract.request_for(**kw)
    first = extract.render("duckdb", **kw)
    assert {s.name: s.status for s in first}["list_columns"] == "needs_discovery"
    text = extract.script("duckdb", first, out_dir=str(out), request=req)
    assert f"-- save as {out}/tables/0001.jsonl\nSELECT database_name AS db" in text
    assert "-- step query_history -> " in text and "-- external: ask the fake history service" in text
    for round_ in range(3):
        steps = extract.render("duckdb", discovered=out if round_ else None, **kw)
        _customer_runs(db, steps, out)
        extract.finalize("duckdb", out, req)
    (out / "query_history").mkdir()
    (out / "query_history" / "saved.txt").write_text("SELECT 1", encoding="utf-8")
    m = extract.finalize("duckdb", out, req)
    assert {s.name: s.status for s in m.steps} == dict.fromkeys(status, "ok")
    for name in (
        "tables.csv",
        "columns.csv",
        "ddl.jsonl",
        "query_history.jsonl",
        "table_stats.csv",
        "column_stats.csv",
    ):
        assert (out / name).read_bytes() == (tmp_path / "run" / name).read_bytes(), name


def test_row_step_failures_are_counted_and_skips_recorded(db, tmp_path, rows_engine):
    rows_engine.ghost_schema = True
    m = extract.run("duckdb", url=f"duckdb:///{db}", out_dir=tmp_path / "run", schemas=["main"])
    by = {s.name: s for s in m.steps}
    assert by["list_tables"].status == "ok" and by["list_tables"].rows == 3
    assert by["list_tables"].note.startswith("1 of 2 schemas failed; first: None.gone: ")
    assert (by["query_history"].status, by["query_history"].note) == ("skipped", "no fake history given")
    with pytest.raises(ValueError, match="does not take engine_options \\['history_url'\\]"):
        extract.run(
            "duckdb",
            url=f"duckdb:///{db}",
            out_dir=tmp_path / "x",
            schemas=["main"],
            engine_options={"history_url": "http://h"},
        )


def test_finalize_reports_unusable_saved_results(db, tmp_path, rows_engine):
    out = tmp_path / "script"
    (out / "tables").mkdir(parents=True)
    (out / "tables" / "0001.jsonl").write_text('["not", "an", "object"]\n', encoding="utf-8")
    m = extract.finalize("duckdb", out, extract.request_for(schemas=["main"]))
    by = {s.name: s for s in m.steps}
    assert by["list_tables"].status == "failed" and "not a JSON object" in by["list_tables"].note
    assert by["list_columns"].status == by["ddl"].status == "missing"
    assert by["query_history"].status == "missing"


def test_engines_without_discovery_rounds_are_unchanged(db, tmp_path):
    """DuckDB lists tables and columns in one query each: one discovery round, as before."""
    m = extract.run("duckdb", url=f"duckdb:///{db}", out_dir=tmp_path / "run", schemas=["main"])
    assert [(s.name, s.status) for s in m.steps] == [
        ("context", "ok"),
        ("list_tables", "ok"),
        ("list_columns", "ok"),
        ("ddl", "ok"),
        ("query_history", "unavailable"),
        ("table_stats", "skipped"),
        ("column_stats", "skipped"),
    ]


def test_adapt_connection_is_used_for_given_connections(db, tmp_path, monkeypatch):
    seen = []

    class Wrapping(DuckDB):
        def adapt_connection(self, connection):
            seen.append(connection)
            return connection

    eng = Wrapping()
    monkeypatch.setattr(extract, "get_engine", lambda name: eng)
    con = duckdb.connect(db, read_only=True)
    extract.run("duckdb", connection=con, out_dir=tmp_path / "run", schemas=["main"])
    assert seen == [con]
    con.execute("SELECT 1")  # a given connection is left open
