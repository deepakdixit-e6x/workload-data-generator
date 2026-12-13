"""Iceberg warehouse layout and its SQLite catalog (docs/design/table-formats.md).

Each table of an Iceberg output is at <namespace levels>/<table>/ under the output folder (the
warehouse): data files under data/, metadata under metadata/, as Iceberg's Hadoop and JDBC
catalogs place them. The namespace comes from the table's location in the plan: its schema, with
the catalog as a first level when the plan's tables come from more than one catalog; tables
without a location go to the namespace "default".

The catalog file is a SQLite database with the two tables Iceberg's JDBC catalog creates (schema
V1: iceberg_tables with iceberg_type, iceberg_namespace_properties), which Java's JdbcCatalog and
pyiceberg's SqlCatalog both read. It is written with Python's sqlite3; its bytes are not fixed by
SQLite, so determinism is of its content: `catalog_rows` gives the rows, sorted.
"""

from __future__ import annotations

import os
import sqlite3
import tempfile
from pathlib import Path

from workload_models.manifest import IcebergTable
from workload_models.plan import Plan

from . import _engine

CATALOG_TYPES = ("sqlite",)
DEFAULT_CATALOG_FILE = "catalog.db"
DEFAULT_CATALOG_NAME = "wdg"
DEFAULT_NAMESPACE = "default"
TABLE_TYPE = "TABLE"  # iceberg_tables.iceberg_type of a table (a view would be "VIEW")

# The tables exactly as Iceberg's JdbcCatalog creates them (JdbcUtil: V0_CREATE_CATALOG_SQL, then
# V1_UPDATE_CATALOG_SQL adds iceberg_type; CREATE_NAMESPACE_PROPERTIES_TABLE_SQL). pyiceberg's
# SqlCatalog declares the same columns and keys.
_DDL = (
    "CREATE TABLE iceberg_tables(catalog_name VARCHAR(255) NOT NULL,table_namespace VARCHAR(255) NOT NULL,"
    "table_name VARCHAR(255) NOT NULL,metadata_location VARCHAR(1000),previous_metadata_location VARCHAR(1000),"
    "iceberg_type VARCHAR(5),PRIMARY KEY (catalog_name, table_namespace, table_name))",
    "CREATE TABLE iceberg_namespace_properties(catalog_name VARCHAR(255) NOT NULL,namespace VARCHAR(255) NOT NULL,"
    "property_key VARCHAR(255),property_value VARCHAR(1000),PRIMARY KEY (catalog_name, namespace, property_key))",
)


def iceberg_tables(p: Plan) -> dict[str, IcebergTable]:
    """Namespace, name and folder of every table of the plan as an Iceberg table."""
    catalogs = {t.location.catalog for t in p.tables if t.location is not None}
    multi = len(catalogs) > 1
    out: dict[str, IcebergTable] = {}
    seen: dict[tuple[str, ...], str] = {}
    for t in p.tables:
        loc = t.location
        if loc is None:
            levels, name = [DEFAULT_NAMESPACE], t.name
        else:
            levels = [x for x in ((loc.catalog if multi else None), loc.schema_name) if x] or [DEFAULT_NAMESPACE]
            name = loc.table
        folder = "/".join(_engine.table_dir(x) for x in (*levels, name))
        key = tuple(x.lower() for x in (*levels, name))  # folders differing in case only would merge
        if key in seen:
            raise ValueError(f"tables {seen[key]} and {t.name} would be the same Iceberg table {'.'.join(key)}")
        seen[key] = t.name
        out[t.name] = IcebergTable(namespace=levels, name=name, folder=folder)
    return out


def data_folders(refs: dict[str, IcebergTable]) -> dict[str, str]:
    """The folder of each table's data files: <table folder>/data."""
    return {t: f"{r.folder}/data" for t, r in sorted(refs.items())}


def check_catalog(refs: dict[str, IcebergTable], catalog_name: str, file: str) -> None:
    """Refuses what the catalog cannot hold: a JDBC catalog stores a namespace as its levels joined
    by "." and splits it again on reading, so a level must not contain one."""
    if not isinstance(catalog_name, str) or not catalog_name.strip():
        raise ValueError("catalog_name must be a non-empty string")
    parts = file.split("/") if isinstance(file, str) else []
    if not parts or any(x in ("", ".", "..") for x in parts) or "\\" in file:
        raise ValueError(f"catalog_file must be a relative path inside the output folder, not {file!r}")
    for t, r in sorted(refs.items()):
        bad = [x for x in r.namespace if "." in x or not x.strip()]
        if bad:
            raise ValueError(
                f"{t}: namespace level {bad[0]!r} cannot be stored in an Iceberg JDBC catalog (it splits on '.'); "
                "use iceberg_catalog=None"
            )


def catalog_db(catalog_name: str, base: str, refs: dict[str, IcebergTable], metadata_file: str) -> bytes:
    """The catalog file: every namespace (with the "exists" property JdbcCatalog and SqlCatalog
    give a created namespace) and every table, with the absolute URI of its metadata file
    (`base` is the output folder's URI). Rows are inserted in sorted order."""
    namespaces = sorted({".".join(r.namespace) for r in refs.values()})
    tables = sorted((".".join(r.namespace), r.name, f"{base}/{r.folder}/{metadata_file}") for r in refs.values())
    fd, tmp = tempfile.mkstemp(prefix="wdg-catalog-", suffix=".db")
    os.close(fd)
    try:
        con = sqlite3.connect(tmp)
        try:
            for ddl in _DDL:
                con.execute(ddl)
            con.executemany(
                "INSERT INTO iceberg_namespace_properties VALUES (?,?,?,?)",
                [(catalog_name, ns, "exists", "true") for ns in namespaces],
            )
            con.executemany(
                "INSERT INTO iceberg_tables VALUES (?,?,?,?,NULL,?)",
                [(catalog_name, ns, name, loc, TABLE_TYPE) for ns, name, loc in tables],
            )
            con.commit()
        finally:
            con.close()
        return Path(tmp).read_bytes()
    finally:
        os.unlink(tmp)


def catalog_rows(path: str | os.PathLike) -> dict[str, list[tuple]]:
    """The content of a catalog file: each table's rows, sorted (what determinism is checked on)."""
    con = sqlite3.connect(f"file:{Path(path)}?mode=ro", uri=True)
    try:
        return {
            t: sorted(con.execute(f"SELECT * FROM {t}").fetchall(), key=repr)  # noqa: S608 (fixed names)
            for t in ("iceberg_tables", "iceberg_namespace_properties")
        }
    finally:
        con.close()
