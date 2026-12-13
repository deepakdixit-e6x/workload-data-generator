"""Iceberg warehouses read through Iceberg's Java JdbcCatalog (SQLite), the catalog Spark's
`type=jdbc` uses. Builds the small Maven project in java_iceberg/ (Maven downloads Iceberg, Hadoop
and sqlite-jdbc on first use), so it runs only when WDG_TEST_JAVA_ICEBERG=1 and java and mvn are on
PATH. Each table's row count, non-null count per column, sums of integer and decimal columns,
partition spec and snapshot id must equal the Python reference and the written metadata."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from decimal import Decimal, localcontext
from pathlib import Path

import pytest
from test_arrow_avro import _plan
from test_iceberg import TPCH_LAYOUT
from test_iceberg_catalog import _two_schemas

from workload_engine import generate
from workload_planner.generate import ReferenceGenerator

JAVA_DIR = Path(__file__).resolve().parent / "java_iceberg"
LIVE = os.environ.get("WDG_TEST_JAVA_ICEBERG") == "1"
pytestmark = [
    pytest.mark.engine,
    pytest.mark.skipif(not LIVE, reason="WDG_TEST_JAVA_ICEBERG=1 is not set"),
    pytest.mark.skipif(not (shutil.which("java") and shutil.which("mvn")), reason="java and mvn are needed"),
]
INTEGER = re.compile(r"u?int\d+$")
DECIMAL = re.compile(r"decimal\(\d+,(\d+)\)$")


@pytest.fixture(scope="module")
def classpath(tmp_path_factory) -> str:
    build = tmp_path_factory.mktemp("java-build")
    cmd = ["mvn", "-q", "-B", "-f", str(JAVA_DIR / "pom.xml"), f"-Dwdg.build={build}", "package"]
    subprocess.run([*cmd, "dependency:copy-dependencies", f"-DoutputDirectory={build / 'lib'}"], check=True)
    return f"{build / 'classes'}{os.pathsep}{build / 'lib' / '*'}"


def _java(classpath: str, warehouse: Path, name: str = "wdg", file: str = "catalog.db") -> tuple[dict, dict]:
    out = subprocess.run(
        ["java", "-cp", classpath, "JdbcCheck", str(warehouse.resolve()), name, file],
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    namespaces, tables = {}, {}
    for line in out.splitlines():
        kind, ident, rest = line.split(" ", 2)
        if kind == "NAMESPACE":
            namespaces[ident] = rest
        elif kind == "TABLE":
            tables[ident] = json.loads(rest)
    return namespaces, tables


def _expected(plan: dict, t: dict) -> dict:
    ref = ReferenceGenerator(plan)
    names = [c["name"] for c in t["columns"]]
    nonnull = dict.fromkeys(names, 0)
    sums: dict[str, Decimal] = {}
    with localcontext() as ctx:
        ctx.prec = 200
        for r in range(t["rows"]):
            for c in t["columns"]:
                v = ref.text(t["name"], r, c["name"])
                if v is None:
                    continue
                nonnull[c["name"]] += 1
                if INTEGER.match(c["type"]) or DECIMAL.match(c["type"]):
                    sums[c["name"]] = sums.get(c["name"], Decimal(0)) + Decimal(v)
    fmt = {}
    for c in t["columns"]:
        if c["name"] in sums:
            d = DECIMAL.match(c["type"])
            fmt[c["name"]] = (
                format(sums[c["name"]].quantize(Decimal(1).scaleb(-int(d.group(1)))), "f")
                if d
                else str(int(sums[c["name"]]))
            )
        elif INTEGER.match(c["type"]) or DECIMAL.match(c["type"]):
            fmt[c["name"]] = None  # all null: Java reports no sum
    return {"rows": t["rows"], "nonnull": nonnull, "sums": {k: v for k, v in sorted(fmt.items()) if v is not None}}


def _check(classpath: str, root: Path, plan: dict, m, layout: dict | None = None) -> None:
    namespaces, tables = _java(classpath, root)
    refs = {t.name: t.iceberg for t in m.tables}
    assert sorted(namespaces) == sorted({".".join(r.namespace) for r in refs.values()})
    for ns, props in namespaces.items():  # JdbcCatalog reports a namespace's location, not its "exists" row
        assert props == "{location=" + str((root / ns.replace(".", "/")).resolve()) + "}", ns
    assert sorted(tables) == sorted(f"{'.'.join(r.namespace)}.{r.name}" for r in refs.values())
    for t in plan["tables"]:
        r = refs[t["name"]]
        got = tables[f"{'.'.join(r.namespace)}.{r.name}"]
        want = _expected(plan, t)
        assert {k: got[k] for k in ("rows", "nonnull", "sums")} == want, t["name"]
        parts = (layout or {}).get(t["name"], {}).get("partition_by", [])
        assert got["partition"] == [f"{p}:identity" for p in parts], t["name"]
        meta = json.loads((root / r.folder / "metadata" / "v1.metadata.json").read_text())
        assert got["snapshot"] == str(meta["current-snapshot-id"]), t["name"]


@pytest.mark.parametrize("name", ["small_plan.json", "nested_plan.json", "tpch_2mb.json"])
def test_vector_plans_through_java_jdbc_catalog(tmp_path, classpath, name):
    plan = _plan(name)
    layout = TPCH_LAYOUT if name == "tpch_2mb.json" else None
    m = generate(plan, tmp_path, format="parquet", table_format="iceberg", layout=layout)
    _check(classpath, tmp_path, plan, m, layout)


def test_two_catalogs_and_schemas_through_java_jdbc_catalog(tmp_path, classpath):
    (tmp_path / "in").mkdir()
    plan = _two_schemas(tmp_path / "in")
    m = generate(plan, tmp_path / "wh", format="parquet", table_format="iceberg")
    _check(classpath, tmp_path / "wh", plan, m)


def test_catalog_name_and_file_options(tmp_path, classpath):
    plan = _plan("small_plan.json")
    generate(plan, tmp_path, format="parquet", table_format="iceberg", catalog_name="lake", catalog_file="lake.db")
    namespaces, tables = _java(classpath, tmp_path, "lake", "lake.db")
    assert list(namespaces) == ["default"] and len(tables) == len(plan["tables"])
