"""register_requests (AWS Glue, Iceberg REST) and register_statements for Databricks: request shapes
and statements, checked offline; the REST requests are also sent to Iceberg's REST catalog fixture in
Docker, and the tables loaded back with pyiceberg, when WDG_TEST_ICEBERG_REST=docker."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import time
import urllib.error
import urllib.request
import uuid

import pytest
import sqlglot
from sqlglot import exp
from test_arrow_avro import _plan
from test_iceberg_catalog import _two_schemas

from workload_engine import generate, register_requests, register_statements
from workload_engine.register import UNITY_ICEBERG

META = "metadata/v1.metadata.json"
REST = os.environ.get("WDG_TEST_ICEBERG_REST") == "docker"
REST_IMAGE = os.environ.get("WDG_TEST_ICEBERG_REST_IMAGE", "apache/iceberg-rest-fixture:1.10.0")


@pytest.fixture
def iceberg(tmp_path):
    (tmp_path / "in").mkdir()
    plan = _two_schemas(tmp_path / "in")
    return plan, generate(plan, tmp_path / "wh", format="parquet", table_format="iceberg"), tmp_path / "wh"


@pytest.fixture
def delta(tmp_path):
    plan = _plan("small_plan.json")
    return plan, generate(plan, tmp_path / "d", format="parquet", table_format="delta"), tmp_path / "d"


def test_glue_iceberg(iceberg):
    _, m, root = iceberg
    base = root.resolve().as_uri()
    smap = {"shop.sales": "sales", "shop.archive": "archive", "lake.raw": "raw"}
    reqs = register_requests(root, "glue", schema_map=smap, catalog_id="123456789012")
    dbs = [r for r in reqs if r["operation"] == "create_database"]
    assert reqs[: len(dbs)] == dbs  # databases first
    assert [d["request"] for d in dbs] == [
        {"CatalogId": "123456789012", "DatabaseInput": {"Name": n}} for n in ("archive", "raw", "sales")
    ]
    folder = {(".".join(t.iceberg.namespace), t.iceberg.name): t.iceberg.folder for t in m.tables}
    want = {(smap[ns], name): f"{base}/{f}" for (ns, name), f in folder.items()}
    got = {}
    for r in reqs[len(dbs) :]:
        assert r["operation"] == "create_table"
        q = r["request"]
        t = q["TableInput"]
        assert q["CatalogId"] == "123456789012" and t["TableType"] == "EXTERNAL_TABLE"
        assert t["Parameters"] == {
            "EXTERNAL": "TRUE",
            "table_type": "ICEBERG",
            "metadata_location": f"{t['StorageDescriptor']['Location']}/{META}",
        }
        got[(q["DatabaseName"], t["Name"])] = t["StorageDescriptor"]["Location"]
    assert got == want
    json.dumps(reqs)  # plain JSON-able values only


def test_glue_needs_one_level_and_glue_names(iceberg, delta):
    _, _, root = iceberg
    with pytest.raises(ValueError, match="glue takes at most 1"):
        register_requests(root, "glue")
    with pytest.raises(ValueError, match="lowercase letters"):
        register_requests(root, "glue", schema_map={"shop.sales": "Sales", "shop.archive": "a", "lake.raw": "r"})
    _, m, droot = delta
    reqs = register_requests(droot, "glue", create_namespaces=False)
    assert [r["operation"] for r in reqs] == ["create_table"] * len(m.tables)
    for r in reqs:
        t = r["request"]["TableInput"]
        assert r["request"]["DatabaseName"] == "default" and "CatalogId" not in r["request"]
        assert t["Parameters"] == {"EXTERNAL": "TRUE", "table_type": "DELTA"}
        assert t["StorageDescriptor"]["Location"] == f"{droot.resolve().as_uri()}/{t['Name']}"


def test_rest_iceberg(iceberg):
    _, m, root = iceberg
    base = root.resolve().as_uri()
    reqs = register_requests(root, "rest", prefix="my cat")
    ns = [r for r in reqs if r["path"].endswith("/namespaces")]
    assert all(r["method"] == "POST" for r in reqs) and reqs[: len(ns)] == ns
    assert [r["body"] for r in ns] == [
        {"namespace": ["lake", "raw"], "properties": {}},
        {"namespace": ["shop", "archive"], "properties": {}},
        {"namespace": ["shop", "sales"], "properties": {}},
    ]
    assert {r["path"] for r in ns} == {"/v1/my%20cat/namespaces"}
    regs = reqs[len(ns) :]
    assert {(r["path"], r["body"]["name"], r["body"]["metadata-location"]) for r in regs} == {
        (
            "/v1/my%20cat/namespaces/" + "%1F".join(t.iceberg.namespace) + "/register",
            t.iceberg.name,
            f"{base}/{t.iceberg.folder}/{META}",
        )
        for t in m.tables
    }
    plain = register_requests(root, "rest", schema_map={"shop.sales": "a/b"}, create_namespaces=False)
    assert "/v1/namespaces/a%2Fb/register" in {r["path"] for r in plain}


def test_rest_is_iceberg_only(delta):
    with pytest.raises(ValueError, match="delta tables can be registered through glue, not 'rest'"):
        register_requests(delta[2], "rest")


def test_databricks_delta(delta):
    _, m, root = delta
    loc = "s3://bucket/wh"
    stmts = register_statements(m, "databricks", catalog="main", location=loc)
    assert stmts[0] == "CREATE SCHEMA IF NOT EXISTS `main`.`default`"
    for s, t in zip(stmts[1:], sorted(m.tables, key=lambda t: t.name), strict=True):
        e = sqlglot.parse_one(s, read="databricks")
        assert isinstance(e, exp.Create)
        tbl = e.this.this if isinstance(e.this, exp.Schema) else e.this
        assert (tbl.catalog, tbl.db, tbl.name) == ("main", "default", t.name)
        assert s.endswith(f"USING DELTA LOCATION '{loc}/{t.name}'")
    with pytest.raises(ValueError, match="cloud storage location"):
        register_statements(root, "databricks", catalog="main")
    with pytest.raises(ValueError, match="needs the catalog"):
        register_statements(m, "databricks", location=loc)


def test_databricks_iceberg_is_refused(iceberg):
    with pytest.raises(ValueError, match="Unity Catalog cannot register an existing Iceberg table"):
        register_statements(iceberg[2], "databricks", catalog="main")
    assert "catalog federation" in UNITY_ICEBERG
    with pytest.raises(ValueError, match="use register_requests"):
        register_statements(iceberg[2], "glue")


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.mark.engine
@pytest.mark.skipif(not REST, reason="WDG_TEST_ICEBERG_REST=docker is not set")
def test_rest_fixture_registers_and_reads(iceberg):
    plan, m, root = iceberg
    root = root.resolve()
    port, name = _free_port(), f"wdgtest-rest-{uuid.uuid4().hex[:8]}"
    subprocess.run(
        ["docker", "run", "-d", "--rm", "--name", name, "-p", f"127.0.0.1:{port}:8181"]
        + ["-v", f"{root}:{root}", "-e", f"CATALOG_WAREHOUSE={root.as_uri()}", REST_IMAGE],
        check=True,
        capture_output=True,
    )
    try:
        url = f"http://127.0.0.1:{port}"
        for _ in range(120):
            try:
                urllib.request.urlopen(url + "/v1/config", timeout=2).read()
                break
            except (urllib.error.URLError, ConnectionError, OSError):
                time.sleep(1)
        for r in register_requests(root, "rest"):
            req = urllib.request.Request(url + r["path"], data=json.dumps(r["body"]).encode(), method=r["method"])
            req.add_header("Content-Type", "application/json")
            urllib.request.urlopen(req, timeout=30).read()
        from pyiceberg.catalog.rest import RestCatalog

        cat = RestCatalog("rest", uri=url)
        rows = {t["name"]: t["rows"] for t in plan["tables"]}
        for t in m.tables:
            table = cat.load_table((*t.iceberg.namespace, t.iceberg.name))
            assert table.metadata_location == f"{root.as_uri()}/{t.iceberg.folder}/{META}"
            assert table.scan().to_arrow().num_rows == rows[t.name], t.name
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True)
