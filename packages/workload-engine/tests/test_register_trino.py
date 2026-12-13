"""register_statements for Trino, run live: Trino in Docker registers generated Iceberg tables (Iceberg
connector over Iceberg's REST catalog fixture) and Delta tables (Delta Lake connector over a file
metastore) with the statements we return, then counts every table's rows. Runs only when
WDG_TEST_TRINO_REGISTER=docker; it starts its own containers and network and removes them after.
The warehouse is mounted at the same path inside the containers, since Iceberg metadata holds
absolute paths."""

from __future__ import annotations

import json
import os
import subprocess
import time
import urllib.error
import urllib.request
import uuid

import pytest
from test_arrow_avro import _plan
from test_iceberg_catalog import _two_schemas

from workload_engine import generate, register_requests, register_statements

LIVE = os.environ.get("WDG_TEST_TRINO_REGISTER") == "docker"
TRINO_IMAGE = os.environ.get("WDG_TEST_TRINO_IMAGE", "trinodb/trino:latest")
REST_IMAGE = os.environ.get("WDG_TEST_ICEBERG_REST_IMAGE", "apache/iceberg-rest-fixture:1.10.0")
pytestmark = [pytest.mark.engine, pytest.mark.skipif(not LIVE, reason="WDG_TEST_TRINO_REGISTER=docker is not set")]
FS = "fs.native-local.enabled=true\nlocal.location=/\n"


def _docker(*args: str) -> str:
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True).stdout


def _trino(name: str, sql: str) -> list[list]:
    out = subprocess.run(
        ["docker", "exec", name, "trino", "--output-format", "JSON", "--execute", sql],
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert out.returncode == 0, f"{sql}\n{out.stderr[-2000:]}"
    return [list(json.loads(line).values()) for line in out.stdout.splitlines() if line.strip()]


@pytest.fixture(scope="module")
def trino(tmp_path_factory):
    """A Trino container and a REST catalog fixture on their own network, sharing the test's
    temporary folder at the same path. Yields (trino container name, REST URL on the host, base dir)."""
    base = tmp_path_factory.mktemp("trino-register").resolve()
    tag = uuid.uuid4().hex[:8]
    net, rest, trino = f"wdgtest-net-{tag}", f"wdgtest-rest-{tag}", f"wdgtest-trino-{tag}"
    cat = base / "catalog"
    cat.mkdir()
    (base / "metastore").mkdir()
    (cat / "ice.properties").write_text(
        "connector.name=iceberg\niceberg.catalog.type=rest\n"
        f"iceberg.rest-catalog.uri=http://{rest}:8181\niceberg.register-table-procedure.enabled=true\n" + FS
    )
    (cat / "dl.properties").write_text(
        "connector.name=delta_lake\nhive.metastore=file\n"
        f"hive.metastore.catalog.dir=local://{base}/metastore\ndelta.register-table-procedure.enabled=true\n" + FS
    )
    os.chmod(base / "metastore", 0o777)
    _docker("network", "create", net)
    try:
        mount = ["-v", f"{base}:{base}"]
        _docker("run", "-d", "--rm", "--name", rest, "--network", net, "-p", "127.0.0.1::8181", *mount, REST_IMAGE)
        _docker(
            "run", "-d", "--rm", "--name", trino, "--network", net, *mount,
            "-v", f"{cat}:/etc/trino/catalog:ro", TRINO_IMAGE,
        )  # fmt: skip
        port = _docker("port", rest, "8181/tcp").split(":")[-1].strip()
        url = f"http://127.0.0.1:{port}"
        deadline = time.time() + 240
        while True:
            try:
                urllib.request.urlopen(url + "/v1/config", timeout=2).read()
                if _docker("exec", trino, "trino", "--execute", "SELECT 1").strip() == '"1"':
                    break
            except (urllib.error.URLError, OSError, subprocess.CalledProcessError):
                pass
            if time.time() > deadline:
                raise TimeoutError(_docker("logs", "--tail", "50", trino))
            time.sleep(2)
        yield trino, url, base
    finally:
        subprocess.run(["docker", "rm", "-f", rest, trino], capture_output=True)
        subprocess.run(["docker", "network", "rm", net], capture_output=True)


def _rows(plan: dict) -> dict[str, int]:
    return {t["name"]: t["rows"] for t in plan["tables"]}


def test_trino_registers_iceberg_tables(trino):
    name, _, base = trino
    (base / "in").mkdir()
    plan = _two_schemas(base / "in")
    root = base / "ice"
    m = generate(plan, root, format="parquet", table_format="iceberg", iceberg_catalog=None)
    smap = {"shop.sales": "sales", "shop.archive": "archive", "lake.raw": "raw"}
    for stmt in register_statements(root, "trino", catalog="ice", schema_map=smap):
        _trino(name, stmt)
    rows = _rows(plan)
    for t in m.tables:
        schema = smap[".".join(t.iceberg.namespace)]
        got = _trino(name, f'SELECT count(*) FROM "ice"."{schema}"."{t.iceberg.name}"')
        assert got == [[rows[t.name]]], t.name


def test_trino_registers_delta_tables(trino):
    name, _, base = trino
    plan = _plan("small_plan.json")
    root = base / "delta"
    generate(plan, root, format="parquet", table_format="delta")
    for stmt in register_statements(root, "trino", catalog="dl"):
        _trino(name, stmt)
    for t, n in _rows(plan).items():
        assert _trino(name, f'SELECT count(*) FROM "dl"."default"."{t}"') == [[n]], t


def test_rest_requests_then_trino_reads(trino):
    name, url, base = trino
    plan = _plan("tpch_2mb.json")
    root = base / "rest"
    generate(plan, root, format="parquet", table_format="iceberg", iceberg_catalog=None)
    for r in register_requests(root, "rest"):
        req = urllib.request.Request(url + r["path"], data=json.dumps(r["body"]).encode(), method=r["method"])
        req.add_header("Content-Type", "application/json")
        urllib.request.urlopen(req, timeout=30).read()
    for t, n in _rows(plan).items():
        assert _trino(name, f'SELECT count(*) FROM "ice"."default"."{t}"') == [[n]], t
