"""Iceberg output as a warehouse: tables at <namespace>/<table>/ and a SQLite catalog file with the
tables of Iceberg's JDBC catalog, read back with pyiceberg's SqlCatalog (test-only) and compared
with the Python reference."""

from __future__ import annotations

import sqlite3

import pytest
from test_arrow_avro import _plan
from test_iceberg import TPCH_LAYOUT, _rows, _want

from workload_engine import catalog_rows, generate, merge_shards
from workload_planner import Workload, plan

SqlCatalog = pytest.importorskip("pyiceberg.catalog.sql").SqlCatalog

DDL = """
CREATE TABLE shop.sales.customer (c_id INTEGER PRIMARY KEY, c_name VARCHAR);
CREATE TABLE shop.sales.orders (o_id INTEGER PRIMARY KEY, o_cust INTEGER REFERENCES shop.sales.customer (c_id),
  o_total DECIMAL(10, 2));
CREATE TABLE shop.archive.orders (o_id INTEGER PRIMARY KEY, o_ref INTEGER, o_note VARCHAR);
CREATE TABLE lake.raw.events (e_id BIGINT, e_day DATE, e_kind VARCHAR);
"""


def _two_schemas(tmp_path, ddl: str = DDL, query: str = "SELECT count(*) FROM shop.sales.orders") -> dict:
    (tmp_path / "s.sql").write_text(ddl)
    (tmp_path / "q.sql").write_text(query)
    w = Workload.from_sql("duckdb", ddl=[tmp_path / "s.sql"], queries=[tmp_path / "q.sql"])
    return plan(w, seed=7, size="200KB", chunk_size="64KB").plan


def _catalog(root, name: str = "wdg", file: str = "catalog.db"):
    return SqlCatalog(name, uri=f"sqlite:///{root / file}", warehouse=root.resolve().as_uri())


def _check_tables(cat, plan: dict, m, flat_only: bool = False) -> None:
    refs = {t.name: t.iceberg for t in m.tables}
    for t in plan["tables"]:
        r = refs[t["name"]]
        table = cat.load_table((*r.namespace, r.name))
        cols, want = t["columns"], _want(plan, t)
        if flat_only:  # pyiceberg reads null lists and maps inside nested values as empty
            keep = [i for i, c in enumerate(cols) if "<" not in c["type"]]
            cols, want = [cols[i] for i in keep], sorted(([row[i] for i in keep] for row in want), key=str)
        assert _rows(table.scan().to_arrow(), cols) == want, t["name"]


def test_tpch_warehouse_through_the_catalog(tmp_path):
    plan = _plan("tpch_2mb.json")
    m = generate(plan, tmp_path, format="parquet", table_format="iceberg", layout=TPCH_LAYOUT)
    assert m.iceberg_catalog.model_dump() == {"type": "sqlite", "file": "catalog.db", "name": "wdg"}
    nation = next(t for t in m.tables if t.name == "nation")
    assert nation.iceberg.model_dump() == {"namespace": ["default"], "name": "nation", "folder": "default/nation"}
    assert all(f.path.startswith("default/nation/data/n_regionkey=") for f in nation.files)  # partitioned
    cat = _catalog(tmp_path)
    assert cat.list_namespaces() == [("default",)]
    assert sorted(cat.list_tables("default")) == sorted(("default", t["name"]) for t in plan["tables"])
    assert cat.load_namespace_properties("default") == {"exists": "true"}
    _check_tables(cat, plan, m)
    # the table metadata is where the catalog says, and the Hadoop layout (version-hint) is kept
    assert (tmp_path / "default/nation/metadata/version-hint.text").read_text() == "1"
    loc = cat.load_table(("default", "nation")).metadata_location
    assert loc == (tmp_path / "default/nation/metadata/v1.metadata.json").resolve().as_uri()


def test_namespaces_from_schemas_and_catalogs(tmp_path):
    p = _two_schemas(tmp_path)
    m = generate(p, tmp_path / "wh", format="parquet", table_format="iceberg")
    # two source catalogs (shop, lake): the catalog is a first namespace level
    got = {t.name: (t.iceberg.namespace, t.iceberg.name, t.iceberg.folder) for t in m.tables}
    assert got == {
        "customer": (["shop", "sales"], "customer", "shop/sales/customer"),
        "sales.orders": (["shop", "sales"], "orders", "shop/sales/orders"),
        "archive.orders": (["shop", "archive"], "orders", "shop/archive/orders"),
        "events": (["lake", "raw"], "events", "lake/raw/events"),
    }
    cat = _catalog(tmp_path / "wh")
    assert sorted(cat.list_namespaces()) == [("lake",), ("shop",)]
    assert sorted(cat.list_namespaces("shop")) == [("shop", "archive"), ("shop", "sales")]
    assert sorted(cat.list_tables("shop.sales")) == [("shop", "sales", "customer"), ("shop", "sales", "orders")]
    _check_tables(cat, p, m)
    # one source catalog: the schema alone is the namespace
    one = _two_schemas(tmp_path, DDL.replace("lake.raw.events", "shop.raw.events"))
    m1 = generate(one, tmp_path / "one", format="parquet", table_format="iceberg")
    assert sorted(t.iceberg.folder for t in m1.tables) == [
        "archive/orders",
        "raw/events",
        "sales/customer",
        "sales/orders",
    ]
    assert sorted(_catalog(tmp_path / "one").list_namespaces()) == [("archive",), ("raw",), ("sales",)]


def test_nested_types_through_the_catalog(tmp_path):
    plan = _plan("nested_plan.json")
    m = generate(plan, tmp_path, format="parquet", table_format="iceberg")
    _check_tables(_catalog(tmp_path), plan, m, flat_only=True)


def test_catalog_schema_is_jdbc_catalogs(tmp_path):
    generate(_plan("small_plan.json"), tmp_path, format="parquet", table_format="iceberg")
    con = sqlite3.connect(tmp_path / "catalog.db")
    cols = {t: [(r[1], r[2], r[3], r[5]) for r in con.execute(f"PRAGMA table_info({t})")] for t in (
        "iceberg_tables", "iceberg_namespace_properties")}  # fmt: skip
    con.close()
    # (name, type, not null, position in the primary key), as Iceberg's JdbcUtil creates them
    assert cols == {
        "iceberg_tables": [
            ("catalog_name", "VARCHAR(255)", 1, 1),
            ("table_namespace", "VARCHAR(255)", 1, 2),
            ("table_name", "VARCHAR(255)", 1, 3),
            ("metadata_location", "VARCHAR(1000)", 0, 0),
            ("previous_metadata_location", "VARCHAR(1000)", 0, 0),
            ("iceberg_type", "VARCHAR(5)", 0, 0),
        ],
        "iceberg_namespace_properties": [
            ("catalog_name", "VARCHAR(255)", 1, 1),
            ("namespace", "VARCHAR(255)", 1, 2),
            ("property_key", "VARCHAR(255)", 0, 3),
            ("property_value", "VARCHAR(1000)", 0, 0),
        ],
    }


def test_catalog_content_is_deterministic(tmp_path):
    plan = _plan("tpch_2mb.json")
    a = generate(plan, tmp_path, format="parquet", table_format="iceberg", threads=1)
    first = catalog_rows(tmp_path / "catalog.db")
    files = {p: p.read_bytes() for p in sorted(tmp_path.rglob("*")) if p.is_file() and p.name != "catalog.db"}
    b = generate(plan, tmp_path, format="parquet", table_format="iceberg", threads=8)
    assert b == a and catalog_rows(tmp_path / "catalog.db") == first
    assert {p: p.read_bytes() for p in files} == files
    assert [r[:3] for r in first["iceberg_tables"]] == sorted(("wdg", "default", t["name"]) for t in plan["tables"])


def test_shards_write_the_catalog_when_merged(tmp_path):
    plan = _plan("tpch_2mb.json")
    one = generate(plan, tmp_path / "one", format="parquet", table_format="iceberg", catalog_name="lake")
    for k in range(2):
        generate(plan, tmp_path / "sh", format="parquet", table_format="iceberg", catalog_name="lake", shard=(k, 2))
    assert not (tmp_path / "sh/catalog.db").exists()  # written by merge_shards
    merged = merge_shards(plan, tmp_path / "sh", 2)  # metadata hashes follow the folder (absolute paths)
    assert merged.model_copy(update={"metadata_files": None}) == one.model_copy(update={"metadata_files": None})
    assert [f.path for f in merged.metadata_files] == [f.path for f in one.metadata_files]

    def rows(root):
        base = root.resolve().as_uri()
        return {k: [tuple(x.replace(base, "") if isinstance(x, str) else x for x in r) for r in v]
                for k, v in catalog_rows(root / "catalog.db").items()}  # fmt: skip

    assert rows(tmp_path / "sh") == rows(tmp_path / "one")
    _check_tables(_catalog(tmp_path / "sh", "lake"), plan, one)
    again = generate(plan, tmp_path / "one", format="parquet", table_format="iceberg", catalog_name="lake", resume=True)
    assert again == one


def test_catalog_options(tmp_path):
    plan = _plan("small_plan.json")
    m = generate(plan, tmp_path / "none", format="parquet", table_format="iceberg", iceberg_catalog=None)
    assert m.iceberg_catalog is None and not (tmp_path / "none/catalog.db").exists()
    assert all(t.iceberg.folder == f"default/{t.name}" for t in m.tables)  # the same layout
    m = generate(
        plan, tmp_path / "named", format="parquet", table_format="iceberg", catalog_name="c1", catalog_file="cat/x.db"
    )
    assert m.iceberg_catalog.file == "cat/x.db"
    cat = _catalog(tmp_path / "named", "c1", "cat/x.db")
    _check_tables(cat, plan, m)
    assert _catalog(tmp_path / "named", "other", "cat/x.db").list_namespaces() == []  # rows carry the name


@pytest.mark.parametrize(
    "kwargs",
    [
        {"table_format": "iceberg", "iceberg_catalog": "rest"},
        {"table_format": "delta", "catalog_name": "x"},
        {"catalog_file": "x.db"},
        {"table_format": "iceberg", "iceberg_catalog": None, "catalog_name": "x"},
        {"table_format": "iceberg", "catalog_name": " "},
        {"table_format": "iceberg", "catalog_file": "../x.db"},
        {"table_format": "iceberg", "catalog_file": "/abs.db"},
    ],
)
def test_bad_catalog_options(tmp_path, kwargs):
    with pytest.raises(ValueError):
        generate(_plan("small_plan.json"), tmp_path, format="parquet", **kwargs)


def test_namespace_with_a_dot_is_refused(tmp_path):
    p = _two_schemas(
        tmp_path, 'CREATE TABLE shop."a.b".t (x INTEGER);\nCREATE TABLE shop.c.u (y INTEGER);', "SELECT y FROM shop.c.u"
    )
    with pytest.raises(ValueError, match="splits on"):
        generate(p, tmp_path / "wh", format="parquet", table_format="iceberg")
    m = generate(p, tmp_path / "wh", format="parquet", table_format="iceberg", iceberg_catalog=None)
    assert sorted(t.iceberg.folder for t in m.tables) == ["a.b/t", "c/u"]
