"""Object-store output (s3://, gs://, az://). The offline tests check URL handling; the others run
against local emulators in Docker (MinIO, fake-gcs-server, Azurite) and skip unless
WDG_TEST_OBJECT_STORES=docker. The fixture starts its own containers on free ports, with unique
names, and removes them afterwards. Images (override with WDG_TEST_MINIO_IMAGE, WDG_TEST_GCS_IMAGE,
WDG_TEST_AZURITE_IMAGE): fake-gcs-server must accept XML API uploads (tustvold/fake-gcs-server, the
fork object_store tests with; on arm64 build it natively from its support-xml-api branch)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import socket
import subprocess
import sys
import time
import urllib.request
import uuid
from email.utils import formatdate
from pathlib import Path

import pytest
from test_verify_data import LAYOUT, _tpch

from workload_engine import (
    _engine,
    add_table_metadata,
    catalog_rows,
    download,
    generate,
    is_object_url,
    merge_shards,
    relocate_tables,
)
from workload_models.manifest import load_manifest
from workload_planner import verify_data

VECTORS = Path(__file__).resolve().parents[2] / "workload-planner" / "tests" / "vectors"
LIVE = os.environ.get("WDG_TEST_OBJECT_STORES") == "docker"
live = pytest.mark.skipif(not LIVE, reason="WDG_TEST_OBJECT_STORES=docker is not set")
SECRET = "wdgtest-secret-" + uuid.uuid4().hex[:8]  # emulator password; must never appear in output
AZ_ACCOUNT = "devstoreaccount1"
AZ_KEY = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="  # public


AZURITE_IMAGE = os.environ.get("WDG_TEST_AZURITE_IMAGE", "mcr.microsoft.com/azure-storage/azurite")
SIGNED = "host;x-amz-content-sha256;x-amz-date"
SHARD = (
    "import json,sys; from workload_engine import generate; "
    "generate(json.load(open(sys.argv[1])), sys.argv[2], shard=(int(sys.argv[3]), 3))"
)


def _plan(name: str) -> dict:
    return json.loads((VECTORS / name).read_text())["plan"]


# --- offline ---------------------------------------------------------------------------------


def test_urls_and_locations():
    assert is_object_url("s3://b/p") and is_object_url("gs://b") and is_object_url("abfss://c@a.dfs.core.windows.net/p")
    assert not is_object_url("out/data") and not is_object_url(Path("s3:/x"))
    with pytest.raises(ValueError, match="scheme"):
        is_object_url("ftp://host/x")
    s = _engine.ObjectStore("s3://user:pw@bucket/a/b/?X-Amz-Signature=abc#f")
    assert s.location == "s3://bucket/a/b"
    with pytest.raises(ValueError, match="5 MiB"):
        _engine.ObjectStore("s3://bucket/a", part_size=1 << 20)


def test_part_size_is_for_object_stores(tmp_path):
    with pytest.raises(ValueError, match="object-store"):
        generate(_plan("small_plan.json"), tmp_path, part_size=8 << 20)
    with pytest.raises(ValueError, match="object-store URL"):
        download(str(tmp_path), tmp_path / "x")


# --- emulators -------------------------------------------------------------------------------


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait(url: str) -> None:
    for _ in range(120):
        try:
            urllib.request.urlopen(url, timeout=1)
            return
        except urllib.error.HTTPError:
            return  # it answers
        except OSError:
            time.sleep(0.5)
    raise RuntimeError(f"{url} did not come up")


def _az_container(base: str, name: str) -> None:
    date, ver = formatdate(usegmt=True), "2021-08-06"
    ctype = "application/octet-stream"
    sts = f"PUT\n\n\n\n\n{ctype}\n" + "\n" * 6 + f"x-ms-date:{date}\nx-ms-version:{ver}\n"
    sts += f"/{AZ_ACCOUNT}/{AZ_ACCOUNT}/{name}\nrestype:container"
    sig = base64.b64encode(hmac.new(base64.b64decode(AZ_KEY), sts.encode(), hashlib.sha256).digest()).decode()
    headers = {"x-ms-date": date, "x-ms-version": ver, "Content-Type": ctype}
    headers["Authorization"] = f"SharedKey {AZ_ACCOUNT}:{sig}"
    req = urllib.request.Request(
        f"{base}/{AZ_ACCOUNT}/{name}?restype=container", data=b"", method="PUT", headers=headers
    )
    urllib.request.urlopen(req)


@pytest.fixture(scope="module")
def emulators(tmp_path_factory):
    tag = f"wdgtest-{os.getpid()}-{uuid.uuid4().hex[:6]}"
    s3p, gp, ap = _free_port(), _free_port(), _free_port()
    # WDG_TEST_GCS_IMAGE=none: no GCS emulator (its arm64 image must be built by hand); gs:// tests skip
    gcs = os.environ.get("WDG_TEST_GCS_IMAGE", "tustvold/fake-gcs-server") != "none"
    names = [f"{tag}-minio", f"{tag}-gcs", f"{tag}-azurite"]
    runs = [
        ["-p", f"127.0.0.1:{s3p}:9000", "-e", "MINIO_ROOT_USER=wdgtest", "-e", f"MINIO_ROOT_PASSWORD={SECRET}",
         os.environ.get("WDG_TEST_MINIO_IMAGE", "cgr.dev/chainguard/minio"), "server", "/data"],
        ["-p", f"127.0.0.1:{gp}:4443", os.environ.get("WDG_TEST_GCS_IMAGE", "tustvold/fake-gcs-server"),
         "-scheme", "http", "-backend", "memory", "-public-host", f"127.0.0.1:{gp}"],
        ["-p", f"127.0.0.1:{ap}:10000", AZURITE_IMAGE,
         "azurite-blob", "--blobHost", "0.0.0.0", "--skipApiVersionCheck", "--loose"],
    ]  # fmt: skip
    try:
        for name, args in zip(names, runs, strict=True):
            if gcs or not name.endswith("-gcs"):
                subprocess.run(["docker", "run", "-d", "--rm", "--name", name, *args], check=True, capture_output=True)
        for url in (
            f"http://127.0.0.1:{s3p}/minio/health/live",
            *([f"http://127.0.0.1:{gp}/storage/v1/b"] if gcs else []),
            f"http://127.0.0.1:{ap}/",
        ):
            _wait(url)
        sa = tmp_path_factory.mktemp("gcs") / "service-account.json"
        sa.write_text(json.dumps({"private_key": "x", "private_key_id": "x", "client_email": "x@x",
                                  "disable_oauth": True, "gcs_base_url": f"http://127.0.0.1:{gp}"}))  # fmt: skip
        env = {
            "AWS_ACCESS_KEY_ID": "wdgtest",
            "AWS_SECRET_ACCESS_KEY": SECRET,
            "AWS_ENDPOINT": f"http://127.0.0.1:{s3p}",
            "AWS_ALLOW_HTTP": "true",
            "AWS_REGION": "us-east-1",
            "GOOGLE_SERVICE_ACCOUNT": str(sa),
            "AZURE_STORAGE_USE_EMULATOR": "true",
            "AZURITE_BLOB_STORAGE_URL": f"http://127.0.0.1:{ap}",
        }
        os.environ.update(env)
        _s3_bucket(s3p)
        if gcs:
            req = urllib.request.Request(
                f"http://127.0.0.1:{gp}/storage/v1/b?project=test",
                method="POST",
                data=b'{"name":"wdg"}',
                headers={"Content-Type": "application/json"},
            )
            urllib.request.urlopen(req)
        _az_container(f"http://127.0.0.1:{ap}", "wdg")
        yield {"s3": "s3://wdg", **({"gs": "gs://wdg"} if gcs else {}), "az": "az://wdg"}
    finally:
        subprocess.run(["docker", "rm", "-f", *names], capture_output=True)


def _s3_bucket(port: int) -> None:
    """CreateBucket with a SigV4-signed PUT (no S3 client library needed)."""
    host, region, now = f"127.0.0.1:{port}", "us-east-1", time.gmtime()
    amz, day = time.strftime("%Y%m%dT%H%M%SZ", now), time.strftime("%Y%m%d", now)
    empty = hashlib.sha256(b"").hexdigest()
    canon = f"PUT\n/wdg\n\nhost:{host}\nx-amz-content-sha256:{empty}\nx-amz-date:{amz}\n\n{SIGNED}\n{empty}"
    scope = f"{day}/{region}/s3/aws4_request"
    sts = f"AWS4-HMAC-SHA256\n{amz}\n{scope}\n{hashlib.sha256(canon.encode()).hexdigest()}"
    k = ("AWS4" + SECRET).encode()
    for part in (day, region, "s3", "aws4_request"):
        k = hmac.new(k, part.encode(), hashlib.sha256).digest()
    sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
    auth = f"AWS4-HMAC-SHA256 Credential=wdgtest/{scope}, SignedHeaders={SIGNED}, Signature={sig}"
    headers = {"x-amz-date": amz, "x-amz-content-sha256": empty, "Authorization": auth}
    urllib.request.urlopen(urllib.request.Request(f"http://{host}/wdg", method="PUT", headers=headers))


STORES = ["s3", "gs", "az"]


def _url(emulators, kind: str, name: str) -> str:
    if kind not in emulators:
        pytest.skip(f"no {kind} emulator (WDG_TEST_GCS_IMAGE=none)")
    return f"{emulators[kind]}/{name}-{uuid.uuid4().hex[:8]}"


def _same_files(a: Path, b: Path, m) -> None:
    for t in m.tables:
        for f in t.files:
            assert (a / f.path).read_bytes() == (b / f.path).read_bytes(), f.path


@pytest.mark.engine
@live
@pytest.mark.parametrize("kind", STORES)
def test_output_equals_local_output(emulators, tmp_path, kind):
    w, p = _tpch()
    url = _url(emulators, kind, "csv")
    local = generate(p, tmp_path / "local")
    remote = generate(p, url + "/")
    assert remote.location == url and SECRET not in remote.model_dump_json()
    assert remote.model_copy(update={"location": None}) == local
    assert _engine.ObjectStore(url).list(".progress") == []  # the journal is gone once the manifest is written
    got = download(url, tmp_path / "down")
    assert got == remote
    _same_files(tmp_path / "local", tmp_path / "down", local)
    r = verify_data(p, w, tmp_path / "down")  # verify_data reads the downloaded copy
    assert r.ok and r.summary == verify_data(p, w, tmp_path / "local").summary


@pytest.mark.engine
@live
@pytest.mark.parametrize("kind", STORES)
def test_parquet_with_layout(emulators, tmp_path, kind):
    _, p = _tpch()
    url = _url(emulators, kind, "pq")
    local = generate(p, tmp_path / "local", format="parquet", layout=LAYOUT, tables=list(LAYOUT))
    remote = generate(p, url, format="parquet", layout=LAYOUT, tables=list(LAYOUT))
    assert remote.model_copy(update={"location": None}) == local
    download(url, tmp_path / "down")
    _same_files(tmp_path / "local", tmp_path / "down", local)


@pytest.mark.engine
@live
@pytest.mark.parametrize("kind", STORES)
def test_resume_rewrites_only_what_differs(emulators, kind):
    plan = _plan("tpch_2mb.json")
    url = _url(emulators, kind, "resume")
    m = generate(plan, url)
    store = _engine.ObjectStore(url)
    files = [f for t in m.tables for f in t.files]
    gone, changed, kept = files[0], files[1], files[2]
    store.delete(gone.path)
    store.put(changed.path, b"x" * changed.bytes)  # same size, no recorded hash: written again
    before = store.head(kept.path)
    assert generate(plan, url, resume=True) == m
    for f in (gone, changed, kept):
        assert store.head(f.path) == (f.bytes, f.sha256)
    assert before == store.head(kept.path)


@pytest.mark.engine
@live
@pytest.mark.parametrize("kind", STORES)
def test_shards_in_separate_processes(emulators, tmp_path, kind):
    plan = _plan("tpch_2mb.json")
    url = _url(emulators, kind, "shards")
    (tmp_path / "plan.json").write_text(json.dumps(plan))
    procs = [
        subprocess.Popen([sys.executable, "-c", SHARD, str(tmp_path / "plan.json"), url, str(k)]) for k in range(3)
    ]
    assert [pr.wait() for pr in procs] == [0, 0, 0]
    merged = merge_shards(plan, url, 3)
    assert merged == generate(plan, _url(emulators, kind, "one"), threads=2).model_copy(update={"location": url})


@pytest.mark.engine
@live
@pytest.mark.parametrize("kind", ["s3", "az"])  # the GCS emulator has no XML multipart uploads
def test_multipart_upload(emulators, tmp_path, kind):
    store = _engine.ObjectStore(_url(emulators, kind, "mp"), part_size=5 << 20)
    data = os.urandom(12 << 20)
    (tmp_path / "big").write_bytes(data)
    sha = hashlib.sha256(data).hexdigest()
    store.put_file(str(tmp_path / "big"), "a/big.bin", sha)
    assert store.head("a/big.bin") == (len(data), sha) and store.get("a/big.bin") == data


@pytest.mark.engine
@live
def test_errors_carry_no_secrets(emulators, monkeypatch):
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", SECRET + "-wrong")
    with pytest.raises(OSError) as e:
        generate(_plan("small_plan.json"), _url(emulators, "s3", "denied"))
    assert SECRET not in str(e.value) and "Signature=" not in str(e.value)


@pytest.mark.engine
@live
@pytest.mark.parametrize("kind", STORES)
def test_iceberg_tables_in_object_stores(emulators, tmp_path, kind):
    plan = _plan("tpch_2mb.json")
    url = _url(emulators, kind, "ice")
    m = generate(plan, url, format="parquet", table_format="iceberg")
    store = _engine.ObjectStore(url)
    meta = json.loads(store.get("nation/metadata/v1.metadata.json"))
    assert meta["location"] == f"{url}/nation"
    assert store.get("nation/metadata/version-hint.text") == b"1"
    snap = meta["snapshots"][0]["manifest-list"]
    assert snap.startswith(f"{url}/nation/metadata/") and store.head(snap[len(url) + 1 :]) is not None
    assert m.formats() == ["iceberg"]
    # the catalog file is in the warehouse too, pointing at the metadata by URL
    (tmp_path / "catalog.db").write_bytes(store.get("catalog.db"))
    rows = catalog_rows(tmp_path / "catalog.db")["iceberg_tables"]
    assert ("wdg", "default", "nation", f"{url}/nation/metadata/v1.metadata.json", None, "TABLE") in rows


@pytest.mark.engine
@live
@pytest.mark.parametrize("kind", STORES)
def test_delta_tables_in_object_stores(emulators, tmp_path, kind):
    plan = _plan("tpch_2mb.json")
    url = _url(emulators, kind, "delta")
    local = generate(plan, tmp_path / "local", format="parquet", table_format="delta")
    generate(plan, url, format="parquet", table_format="delta")
    log = "nation/_delta_log/00000000000000000000.json"
    assert _engine.ObjectStore(url).get(log) == (tmp_path / "local" / log).read_bytes()
    assert local.formats() == ["delta"]


@pytest.mark.engine
@live
@pytest.mark.parametrize("kind", STORES)
@pytest.mark.parametrize("table_format", ["iceberg", "delta"])
def test_download_table_formats(emulators, tmp_path, kind, table_format):
    """download copies the table format's files with the data; verify_data reads the copy, and a
    relocated Iceberg copy reads like one generated there."""
    w, p = _tpch()
    url = _url(emulators, kind, f"dl-{table_format}")
    m = generate(p, url, format="parquet", table_format=table_format, layout=LAYOUT)
    assert m.metadata_files
    got = download(url, tmp_path / "copy")
    assert got == m
    store = _engine.ObjectStore(url)
    for f in m.metadata_files:
        assert (tmp_path / "copy" / f.path).read_bytes() == store.get(f.path), f.path
    r = verify_data(p, w, tmp_path / "copy")
    assert r.ok, (r.guaranteed_failures, r.primary_keys, r.foreign_keys)
    local = relocate_tables(p, tmp_path / "copy")
    assert local.location is None
    if table_format == "delta":  # relative logs: unchanged
        assert local.metadata_files == m.metadata_files
        return
    from pyiceberg.catalog.sql import SqlCatalog

    copy = (tmp_path / "copy").resolve()
    cat = SqlCatalog("wdg", uri=f"sqlite:///{copy / 'catalog.db'}", warehouse=copy.as_uri())
    for t in local.tables:
        table = cat.load_table((*t.iceberg.namespace, t.iceberg.name))
        assert table.metadata.location == f"{copy.as_uri()}/{t.iceberg.folder}"
        assert table.scan().to_arrow().num_rows == t.rows, t.name


@pytest.mark.engine
@live
@pytest.mark.parametrize("kind", STORES)
def test_add_table_metadata_in_object_stores(emulators, tmp_path, kind):
    """Parquet written once to the store, then Iceberg and Delta metadata added over it in place:
    no data object is written again, and a download reads like a local run with both added."""
    w, p = _tpch()
    url = _url(emulators, kind, "add")
    m = generate(p, url, format="parquet", layout=LAYOUT)
    store = _engine.ObjectStore(url)
    heads = {f.path: store.head(f.path) for t in m.tables for f in t.files}
    add_table_metadata(p, url, "iceberg")
    both = add_table_metadata(p, url, "delta")
    assert add_table_metadata(p, url, "delta") == both  # idempotent
    assert {f.path: store.head(f.path) for t in m.tables for f in t.files} == heads
    assert both.formats() == ["delta", "iceberg"] and load_manifest(store.get("manifest.json").decode()) == both
    got = download(url, tmp_path / "copy")
    assert got == both
    r = verify_data(p, w, tmp_path / "copy")
    assert r.ok
    local = generate(p, tmp_path / "local", format="parquet", layout=LAYOUT)
    add_table_metadata(p, tmp_path / "local", "delta")
    log = "nation/_delta_log/00000000000000000000.json"
    assert store.get(log) == (tmp_path / "local" / log).read_bytes()  # relative paths: identical
    assert [t.files for t in local.tables] == [t.files for t in both.tables]
