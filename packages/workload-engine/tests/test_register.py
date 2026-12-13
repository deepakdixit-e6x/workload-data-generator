"""register_statements: SQL that registers generated Iceberg/Delta tables in an existing catalog.
Statements parse in their dialect with the values and identifiers intact (odd names included); the
Spark ones are also run in Docker against a fresh catalog when WDG_TEST_SPARK_ICEBERG=docker."""

from __future__ import annotations

import os
import subprocess
import uuid

import pytest
import sqlglot
from sqlglot import exp
from test_arrow_avro import _plan
from test_iceberg_catalog import _two_schemas
from test_iceberg_readers import SPARK, SPARK_IMAGE, SPARK_PACKAGES

from workload_engine import generate, register_statements

ODD = "we'ird\"n`x\\y"


def _call_args(stmt: str, dialect: str) -> tuple[list[str], dict[str, str]]:
    """The procedure name parts and keyword arguments of a CALL statement (sqlglot has no CALL
    node: the part after CALL is parsed as a function call)."""
    assert stmt.startswith("CALL ")
    e = sqlglot.parse_one("SELECT " + stmt[5:], read=dialect).expressions[0]
    fn = e.this if isinstance(e, exp.Dot) else e
    while isinstance(fn, exp.Dot):
        fn = fn.expression
    kwargs = {k.this.name: k.expression.name for k in e.find_all(exp.Kwarg)}
    names = [p.name for p in e.find_all(exp.Identifier)] if not isinstance(e, exp.Anonymous) else [e.name]
    return names, kwargs


@pytest.fixture
def iceberg(tmp_path):
    (tmp_path / "in").mkdir()
    plan = _two_schemas(tmp_path / "in")
    return plan, generate(plan, tmp_path / "wh", format="parquet", table_format="iceberg"), tmp_path / "wh"


def test_spark_iceberg(iceberg):
    _, m, root = iceberg
    base = root.resolve().as_uri()
    stmts = register_statements(root, "spark", catalog="lake")
    creates = [s for s in stmts if s.startswith("CREATE")]
    calls = [s for s in stmts if s.startswith("CALL")]
    assert len(calls) == len(m.tables) and stmts[: len(creates)] == creates  # schemas first
    assert {sqlglot.parse_one(s, read="spark").sql("spark") for s in creates} == {
        "CREATE NAMESPACE IF NOT EXISTS `lake`.`lake`.`raw`",
        "CREATE NAMESPACE IF NOT EXISTS `lake`.`shop`.`archive`",
        "CREATE NAMESPACE IF NOT EXISTS `lake`.`shop`.`sales`",
    }
    meta = "metadata/v1.metadata.json"
    want = {
        f"`{'`.`'.join(t.iceberg.namespace)}`.`{t.iceberg.name}`": f"{base}/{t.iceberg.folder}/{meta}" for t in m.tables
    }
    got = {}
    for s in calls:
        names, kw = _call_args(s, "spark")
        assert s.startswith("CALL `lake`.system.register_table(")
        got[kw["table"]] = kw["metadata_file"]
    assert got == want


def test_trino_and_snowflake_iceberg(iceberg):
    _, m, root = iceberg
    base = root.resolve().as_uri()
    with pytest.raises(ValueError, match="trino takes at most 1"):
        register_statements(root, "trino", catalog="ice")
    smap = {"shop.sales": "sales", "shop.archive": "archive", "lake.raw": "raw"}
    stmts = register_statements(root, "trino", catalog="ice", schema_map=smap)
    assert [s for s in stmts if s.startswith("CREATE")] == [
        'CREATE SCHEMA IF NOT EXISTS "ice"."archive"',
        'CREATE SCHEMA IF NOT EXISTS "ice"."raw"',
        'CREATE SCHEMA IF NOT EXISTS "ice"."sales"',
    ]
    for s in stmts:
        if s.startswith("CREATE"):
            assert isinstance(sqlglot.parse_one(s, read="trino"), exp.Create)
            continue
        _, kw = _call_args(s, "trino")
        t = next(
            t
            for t in m.tables
            if t.iceberg.name == kw["table_name"] and smap[".".join(t.iceberg.namespace)] == kw["schema_name"]
        )
        assert kw == {
            "schema_name": smap[".".join(t.iceberg.namespace)],
            "table_name": t.iceberg.name,
            "table_location": f"{base}/{t.iceberg.folder}",
            "metadata_file_name": "v1.metadata.json",
        }
    sf = register_statements(root, "snowflake", external_volume="vol", catalog_integration="objcat")
    tables_sql = [sqlglot.parse_one(s, read="snowflake") for s in sf if s.startswith("CREATE ICEBERG")]
    assert len(tables_sql) == len(m.tables)
    paths = {
        p.this.name for s in tables_sql for p in s.find_all(exp.Property) if p.name.upper() == "METADATA_FILE_PATH"
    }
    text = "\n".join(sf)
    assert paths == {f"{t.iceberg.folder}/metadata/v1.metadata.json" for t in m.tables} or all(
        f"METADATA_FILE_PATH = '{t.iceberg.folder}/metadata/v1.metadata.json'" in text for t in m.tables
    )
    with pytest.raises(ValueError, match="not under the external volume"):
        register_statements(root, "snowflake", external_volume="v", catalog_integration="c", volume_location="s3://x")
    with pytest.raises(ValueError, match="external_volume and catalog_integration"):
        register_statements(root, "snowflake")


def test_odd_names_and_locations_are_quoted(iceberg):
    _, m, _ = iceberg
    t0 = m.tables[0]
    odd = m.model_copy(update={"tables": [t0.model_copy(update={"iceberg": t0.iceberg.model_copy(
        update={"namespace": [ODD], "name": ODD})})]})  # fmt: skip
    loc = "s3://bucket/it's here"
    for engine, d in (("spark", "spark"), ("trino", "trino")):
        stmts = register_statements(odd, engine, catalog=ODD, location=loc)
        create = sqlglot.parse_one(stmts[0], read=d)
        assert [i.name for i in create.find_all(exp.Identifier)] == [ODD, ODD]
        _, kw = _call_args(stmts[1], d)
        assert f"{loc}/{t0.iceberg.folder}" in (kw.get("metadata_file") or kw.get("table_location"))
        if engine == "trino":
            assert kw["schema_name"] == ODD and kw["table_name"] == ODD
        else:
            parsed = sqlglot.parse_one(kw["table"], read="spark")
            assert [i.name for i in parsed.find_all(exp.Identifier)] == [ODD, ODD]
    sf = register_statements(odd, "snowflake", location=loc, external_volume="v'1", catalog_integration="c")
    t = sqlglot.parse_one(sf[1], read="snowflake")
    assert [i.name for i in t.find_all(exp.Identifier)][:2] == [ODD, ODD]


def test_delta(tmp_path):
    plan = _plan("small_plan.json")
    m = generate(plan, tmp_path, format="parquet", table_format="delta")
    base = tmp_path.resolve().as_uri()
    spark = register_statements(tmp_path, "spark")
    assert spark[0] == "CREATE NAMESPACE IF NOT EXISTS `default`"
    for s in spark[1:]:
        e = sqlglot.parse_one(s, read="spark")
        assert isinstance(e, exp.Create) and "USING DELTA" in e.sql("spark")
    assert {s.split("LOCATION ")[1] for s in spark[1:]} == {f"'{base}/{t.name}'" for t in m.tables}
    trino = register_statements(tmp_path, "trino", catalog="delta")
    _, kw = _call_args(trino[1], "trino")
    assert set(kw) == {"schema_name", "table_name", "table_location"} and kw["schema_name"] == "default"
    with pytest.raises(ValueError, match="delta tables can be registered for spark, trino"):
        register_statements(tmp_path, "snowflake")


def test_errors(tmp_path):
    plan = _plan("small_plan.json")
    m = generate(plan, tmp_path / "plain", format="parquet")
    with pytest.raises(ValueError, match="no Iceberg or Delta"):
        register_statements(tmp_path / "plain", "spark")
    ice = generate(plan, tmp_path / "ice", format="parquet", table_format="iceberg")
    with pytest.raises(ValueError, match="no location"):
        register_statements(ice, "spark", catalog="c")
    with pytest.raises(ValueError, match="needs the catalog"):
        register_statements(tmp_path / "ice", "trino")
    with pytest.raises(ValueError, match="not 'athena'"):
        register_statements(tmp_path / "ice", "athena", catalog="c")
    assert m.formats() == []


@pytest.mark.engine
@pytest.mark.skipif(not SPARK, reason="WDG_TEST_SPARK_ICEBERG=docker is not set")
def test_spark_runs_the_statements(tmp_path):
    """The Spark statements register every table in a fresh JDBC catalog, which then reads them."""
    (tmp_path / "in").mkdir()
    plan = _two_schemas(tmp_path / "in")
    root = (tmp_path / "wh").resolve()
    m = generate(plan, root, format="parquet", table_format="iceberg", iceberg_catalog=None)
    stmts = register_statements(root, "spark", catalog="tgt")
    selects = [
        f"SELECT '{t.name}', count(*) FROM `tgt`.`{'`.`'.join(t.iceberg.namespace)}`.`{t.iceberg.name}`;"
        for t in m.tables
    ]
    (tmp_path / "q.sql").write_text("\n".join(s + ";" for s in stmts) + "\n" + "\n".join(selects))
    work, ivy = tmp_path.resolve(), (tmp_path / "ivy").resolve()
    ivy.mkdir()
    conf = {
        "spark.jars.ivy": str(ivy),
        "spark.sql.catalog.tgt": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.tgt.type": "jdbc",
        "spark.sql.catalog.tgt.uri": f"jdbc:sqlite:{work}/target.db",
        "spark.sql.catalog.tgt.jdbc.schema-version": "V1",
        "spark.sql.catalog.tgt.warehouse": str(work / "target"),
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    }
    cmd = ["docker", "run", "--rm", "--name", f"wdgtest-spark-{uuid.uuid4().hex[:8]}", "-v", f"{work}:{work}"]
    cmd += [SPARK_IMAGE, "/opt/spark/bin/spark-sql", "-S", "--packages", SPARK_PACKAGES]
    for k, v in conf.items():
        cmd += ["--conf", f"{k}={v}"]
    r = subprocess.run([*cmd, "-f", str(work / "q.sql")], capture_output=True, text=True)
    assert r.returncode == 0, r.stderr[-3000:]
    names = {t.name for t in m.tables}  # register_table prints rows of its own; keep the counts
    got = dict(f for f in (line.split("\t") for line in r.stdout.splitlines()) if len(f) == 2 and f[0] in names)
    assert got == {t.name: str(t.rows) for t in m.tables}
    assert not os.path.exists(root / "catalog.db")
