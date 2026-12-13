"""Iceberg tables read by Spark (in Docker, through the SQLite catalog with type=jdbc) and by DuckDB's
iceberg extension. For every table: row count,
non-null count per column and sums of integer and decimal columns equal the Python reference.

Opt-in, because they download software: WDG_TEST_SPARK_ICEBERG=docker (pulls the Spark image and,
through Spark, the Iceberg runtime and sqlite-jdbc from Maven Central) and WDG_TEST_DUCKDB_ICEBERG=1
(installs DuckDB's iceberg extension)."""

from __future__ import annotations

import os
import re
import subprocess
import uuid

import pytest
from test_arrow_avro import _plan
from test_iceberg import TPCH_LAYOUT
from test_iceberg_catalog import _two_schemas
from test_iceberg_java import _expected

from workload_engine import generate

SPARK = os.environ.get("WDG_TEST_SPARK_ICEBERG") == "docker"
DUCKDB = os.environ.get("WDG_TEST_DUCKDB_ICEBERG") == "1"
SPARK_IMAGE = os.environ.get("WDG_TEST_SPARK_IMAGE", "apache/spark:4.1.1")
# the Iceberg runtime must match the image's Spark minor version and Scala version
SPARK_PACKAGES = os.environ.get(
    "WDG_TEST_SPARK_PACKAGES",
    "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.xerial:sqlite-jdbc:3.50.3.0",
)
SUMMED = re.compile(r"(u?int\d+|decimal\(\d+,\d+\))$")


def _warehouses(tmp_path) -> list[tuple[object, dict, object]]:
    """(root, plan, manifest) of the warehouses the readers check."""
    out = []
    for name in ("small_plan", "nested_plan", "tpch_2mb"):
        plan = _plan(f"{name}.json")
        layout = TPCH_LAYOUT if name == "tpch_2mb" else None
        m = generate(plan, tmp_path / name, format="parquet", table_format="iceberg", layout=layout)
        out.append(((tmp_path / name).resolve(), plan, m))
    (tmp_path / "in").mkdir(parents=True)
    plan = _two_schemas(tmp_path / "in")
    out.append(
        ((tmp_path / "two").resolve(), plan, generate(plan, tmp_path / "two", format="parquet", table_format="iceberg"))
    )
    return out


def _has_time(t: str) -> bool:
    return re.search(r"(^|[<,:])time($|[>,])", t) is not None


def _aggregate_sql(t: dict, source: str, quote, label: str) -> str:
    parts = [f"'{label}'", "count(*)"] + [f"count({quote(c['name'])})" for c in t["columns"]]
    parts += [
        f"CAST(sum(CAST({quote(c['name'])} AS DECIMAL(38, {_scale(c['type'])}))) AS VARCHAR(100))"
        for c in t["columns"]
        if SUMMED.match(c["type"])
    ]
    return f"SELECT {', '.join(parts)} FROM {source}"


def _scale(ty: str) -> int:
    m = re.match(r"decimal\(\d+,(\d+)\)", ty)
    return int(m.group(1)) if m else 0


def _want_row(plan: dict, t: dict) -> list[str]:
    e = _expected(plan, t)
    row = [str(e["rows"])] + [str(e["nonnull"][c["name"]]) for c in t["columns"]]
    row += [e["sums"].get(c["name"], "NULL") for c in t["columns"] if SUMMED.match(c["type"])]
    return row


# --- Spark ---------------------------------------------------------------------------------------


def _spark(root, sql: str, catalog: str, ivy) -> list[list[str]]:
    conf = {
        "spark.jars.ivy": str(ivy),
        "spark.sql.catalog.wdg": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.wdg.type": catalog,
        "spark.sql.catalog.wdg.warehouse": str(root),
        "spark.sql.ansi.enabled": "true",
    }
    if catalog == "jdbc":
        conf["spark.sql.catalog.wdg.uri"] = f"jdbc:sqlite:{root}/catalog.db"
        conf["spark.sql.catalog.wdg.jdbc.schema-version"] = "V1"
    (root / "q.sql").write_text(sql)
    cmd = ["docker", "run", "--rm", "--name", f"wdgtest-spark-{uuid.uuid4().hex[:8]}"]
    cmd += ["-v", f"{root}:{root}", "-v", f"{ivy}:{ivy}", SPARK_IMAGE, "/opt/spark/bin/spark-sql", "-S"]
    cmd += ["--packages", SPARK_PACKAGES]
    for k, v in conf.items():
        cmd += ["--conf", f"{k}={v}"]
    cmd += ["-f", str(root / "q.sql")]
    r = subprocess.run(cmd, capture_output=True, text=True)
    assert r.returncode == 0, r.stderr[-3000:]
    return [line.split("\t") for line in r.stdout.splitlines() if line.strip()]


@pytest.fixture(scope="module")
def ivy(tmp_path_factory):
    return tmp_path_factory.mktemp("ivy").resolve()


@pytest.mark.engine
@pytest.mark.skipif(not SPARK, reason="WDG_TEST_SPARK_ICEBERG=docker is not set")
# JDBC only: tables are in their Parquet folders, not at the Hadoop catalog's <namespace>/<table> paths
@pytest.mark.parametrize("catalog", ["jdbc"])
def test_spark_reads_the_warehouses(tmp_path, ivy, catalog):
    def quote(n: str) -> str:
        return "`" + n.replace("`", "``") + "`"

    checked = 0
    for root, plan, m in _warehouses(tmp_path / catalog):
        refs = {t.name: t.iceberg for t in m.tables}
        sql, want = [], {}
        for t in plan["tables"]:
            if any(_has_time(c["type"]) for c in t["columns"]):
                continue  # Spark cannot read Iceberg time columns ("Spark does not support time fields")
            r = refs[t["name"]]
            source = ".".join(quote(x) for x in ("wdg", *r.namespace, r.name))
            sql.append(_aggregate_sql(t, source, quote, t["name"]).replace("VARCHAR(100)", "STRING") + ";")
            want[t["name"]] = _want_row(plan, t)
        got = {row[0]: row[1:] for row in _spark(root, "\n".join(sql), catalog, ivy)}
        assert got == want, root.name
        checked += len(want)
    assert checked >= 12


# --- DuckDB --------------------------------------------------------------------------------------


@pytest.mark.engine
@pytest.mark.skipif(not DUCKDB, reason="WDG_TEST_DUCKDB_ICEBERG=1 is not set")
def test_duckdb_reads_the_tables(tmp_path):
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("INSTALL iceberg")
    con.execute("LOAD iceberg")
    con.execute("SET TimeZone = 'UTC'")

    def quote(n: str) -> str:
        return '"' + n.replace('"', '""') + '"'

    checked = 0
    for root, plan, m in _warehouses(tmp_path):
        refs = {t.name: t.iceberg for t in m.tables}
        for t in plan["tables"]:
            meta = str(root / refs[t["name"]].folder / "metadata" / "v1.metadata.json").replace("'", "''")
            got = con.execute(_aggregate_sql(t, f"iceberg_scan('{meta}')", quote, t["name"])).fetchone()
            got = [str(x) if x is not None else "NULL" for x in got[1:]]
            assert got == _want_row(plan, t), t["name"]
            checked += 1
    assert checked >= 15
