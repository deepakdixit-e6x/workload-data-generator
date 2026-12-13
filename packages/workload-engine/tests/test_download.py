"""download() copies a table format's files (Iceberg metadata and catalog file, Delta logs) with the
data, hash-checked against the manifest; verify_data reads the copy; relocate_tables points a copy's
Iceberg metadata at its own folder. Offline: a stand-in object store serves a local folder (the
emulator tests in test_object_stores.py run the same calls against real S3/GCS/Azure APIs)."""

from __future__ import annotations

import json
import shutil

import pytest
from test_arrow_avro import _plan
from test_verify_data import _tpch

import workload_engine
from workload_engine import download, generate, relocate_tables
from workload_planner import verify_data

SqlCatalog = pytest.importorskip("pyiceberg.catalog.sql").SqlCatalog


class _Store:
    def __init__(self, root):
        self.root = root

    def get(self, name: str) -> bytes | None:
        p = self.root / name
        return p.read_bytes() if p.is_file() else None


class _FakeRemote:
    """Serves the local folder registered for a URL, like _Remote serves an object-store folder."""

    folders: dict = {}

    def __init__(self, url: str, part_size=None):
        self.location = url
        self.store = _Store(self.folders[url])

    def read_text(self, name: str) -> str | None:
        b = self.store.get(name)
        return None if b is None else b.decode()


@pytest.fixture
def remote(monkeypatch):
    monkeypatch.setattr(workload_engine, "_Remote", _FakeRemote)
    _FakeRemote.folders = {}

    def serve(url: str, folder):
        _FakeRemote.folders[url] = folder
        return url

    return serve


def _read_all(cat, m) -> dict[str, int]:
    return {t.name: cat.load_table((*t.iceberg.namespace, t.iceberg.name)).scan().to_arrow().num_rows for t in m.tables}


def test_iceberg_download_copies_metadata_and_catalog(tmp_path, remote):
    w, p = _tpch("4MB")
    m = generate(p, tmp_path / "src", format="parquet", table_format="iceberg")
    assert m.metadata_files and "catalog.db" in [f.path for f in m.metadata_files]
    assert any(f.path.endswith("metadata/v1.metadata.json") for f in m.metadata_files)
    assert any(f.path.endswith("metadata/version-hint.text") for f in m.metadata_files)
    url = remote("s3://bucket/wh", tmp_path / "src")
    got = download(url, tmp_path / "copy")
    assert got == m
    for f in m.metadata_files:  # copied unchanged
        assert (tmp_path / "copy" / f.path).read_bytes() == (tmp_path / "src" / f.path).read_bytes(), f.path
    r = verify_data(p, w, tmp_path / "copy")
    assert r.ok, (r.guaranteed_failures, r.primary_keys, r.foreign_keys)


def test_delta_download_copies_logs(tmp_path, remote):
    w, p = _tpch("4MB")
    m = generate(p, tmp_path / "src", format="parquet", table_format="delta")
    assert {f.path for f in m.metadata_files} == {f"{t.name}/_delta_log/00000000000000000000.json" for t in m.tables}
    download(remote("gs://bucket/delta", tmp_path / "src"), tmp_path / "copy")
    for f in m.metadata_files:
        assert (tmp_path / "copy" / f.path).read_bytes() == (tmp_path / "src" / f.path).read_bytes()
    assert verify_data(p, w, tmp_path / "copy").ok
    # Delta logs are relative: relocating changes nothing
    assert relocate_tables(p, tmp_path / "copy") == m


def test_download_refuses_changed_or_missing_metadata(tmp_path, remote):
    plan = _plan("small_plan.json")
    m = generate(plan, tmp_path / "src", format="parquet", table_format="iceberg")
    url = remote("az://c/wh", tmp_path / "src")
    meta = tmp_path / "src" / m.metadata_files[0].path
    meta.write_bytes(meta.read_bytes() + b" ")
    with pytest.raises(ValueError, match="differs from the manifest"):
        download(url, tmp_path / "copy1")
    meta.unlink()
    with pytest.raises(ValueError, match="missing or differs"):
        download(url, tmp_path / "copy2")


def test_download_refuses_table_formats_without_recorded_metadata(tmp_path, remote):
    plan = _plan("small_plan.json")
    generate(plan, tmp_path / "src", format="parquet", table_format="delta")
    mf = tmp_path / "src/manifest.json"
    d = json.loads(mf.read_text())
    d.pop("metadata_files")  # as written before manifest format 1.10
    mf.write_text(json.dumps(d))
    with pytest.raises(ValueError, match="lists no delta metadata files"):
        download(remote("s3://b/old", tmp_path / "src"), tmp_path / "copy")


def test_verify_data_reports_missing_metadata(tmp_path):
    w, p = _tpch("4MB")
    m = generate(p, tmp_path, format="parquet", table_format="iceberg")
    (tmp_path / "catalog.db").unlink()
    with pytest.raises(Exception, match="missing or changed"):
        verify_data(p, w, tmp_path)
    assert m.metadata_files


def test_relocate_tables_points_iceberg_at_the_copy(tmp_path, remote):
    plan = _plan("tpch_2mb.json")
    m = generate(plan, tmp_path / "src", format="parquet", table_format="iceberg")
    download(remote("s3://bucket/ice", tmp_path / "src"), tmp_path / "copy")
    shutil.rmtree(tmp_path / "src")  # the original location is gone
    copy = (tmp_path / "copy").resolve()
    cat = SqlCatalog("wdg", uri=f"sqlite:///{copy / 'catalog.db'}", warehouse=copy.as_uri())
    with pytest.raises(FileNotFoundError):  # the copied metadata still points at the original folder
        _read_all(cat, m)
    cat.engine.dispose()  # pyiceberg keeps the SQLite file open; relocating replaces it
    relocated = relocate_tables(plan, tmp_path / "copy")
    cat = SqlCatalog("wdg", uri=f"sqlite:///{copy / 'catalog.db'}", warehouse=copy.as_uri())
    assert _read_all(cat, relocated) == {t.name: t.rows for t in m.tables}
    # relocating gives what generating into that folder gives
    direct = generate(plan, tmp_path / "direct", format="parquet", table_format="iceberg")
    assert relocated.model_copy(update={"metadata_files": None}) == direct.model_copy(update={"metadata_files": None})
    meta = json.loads((copy / "default/nation/metadata/v1.metadata.json").read_text())
    assert meta["location"] == f"{copy.as_uri()}/default/nation"


def test_relocate_tables_checks_its_input(tmp_path):
    plan = _plan("small_plan.json")
    generate(plan, tmp_path / "plain", format="parquet")
    with pytest.raises(ValueError, match="no Iceberg or Delta"):
        relocate_tables(plan, tmp_path / "plain")
    generate(plan, tmp_path / "ice", format="parquet", table_format="iceberg")
    with pytest.raises(ValueError, match="another plan"):
        relocate_tables(_plan("nested_plan.json"), tmp_path / "ice")
    with pytest.raises(ValueError, match="local folder"):
        relocate_tables(plan, "s3://bucket/x")
