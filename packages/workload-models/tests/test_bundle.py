"""ExtractedWorkloadBundle: opening, checking and reading a bundle folder."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from workload_models.bundle import (
    DIALECTS,
    STEP_FILES,
    BundleError,
    BundleManifest,
    Context,
    DdlRecord,
    ExtractedWorkloadBundle,
    QueryRecord,
    Request,
    StepResult,
    TableEntry,
)
from workload_models.bundle_io import sha256, write_rows

CONTEXT = ["2026-12-01T00:00:00Z", "1.4.0", "ann", None, "shop", "main"]
TABLES = [["shop", "main", "orders", "table"], ["shop", "main", "big_orders", "view"]]
DDL = [["shop", "main", "orders", "table", "CREATE TABLE orders (o_id INT)"]]
QUERIES = [
    ["q1", "SELECT count(*) FROM orders", "shop", "main", "succeeded", "2026-11-30T10:00:00Z", "5", "1", "3", None],
    ["q2", "SELECT * FROM nope", "shop", None, "failed", None, None, None, None, None],
]


def _bundle(folder: Path, engine: str = "duckdb") -> Path:
    """A small bundle written the way the extractor writes one: step files, then the manifest."""
    folder.mkdir()
    files = {
        "context.json": (Context, [CONTEXT]),
        "tables.csv": (TableEntry, TABLES),
        "ddl.jsonl": (DdlRecord, DDL),
        "query_history.jsonl": (QueryRecord, QUERIES),
    }
    steps = []
    for name, (model, rows) in files.items():
        n = write_rows(folder / name, model, rows)
        steps.append(StepResult(name=name.split(".")[0], output=name, status="ok", rows=n))
    steps.append(StepResult(name="list_columns", output="columns.csv", status="failed", note="denied"))
    manifest = BundleManifest(
        option="connection",
        engine=engine,
        engine_version="1.4.0",
        extractor_version="0.1.0",
        template_version="abc",
        extraction_started_at=datetime(2026, 12, 1, tzinfo=UTC),
        extraction_finished_at=datetime(2026, 12, 1, 0, 1, tzinfo=UTC),
        target="shop",
        user="ann",
        role=None,
        request=Request(),
        resolved_tables=1,
        resolved_views=1,
        steps=steps,
        literal_policy="no_values",
        files={name: sha256(folder / name) for name in sorted(files)},
    )
    (folder / "manifest.json").write_text(manifest.model_dump_json(indent=2, by_alias=True) + "\n", encoding="utf-8")
    return folder


def _edit_manifest(folder: Path, **changes) -> None:
    path = folder / "manifest.json"
    raw = json.loads(path.read_text(encoding="utf-8"))
    raw.update(changes)
    path.write_text(json.dumps(raw), encoding="utf-8")


def test_reads_every_step_as_records(tmp_path):
    b = ExtractedWorkloadBundle.open(_bundle(tmp_path / "b"))
    assert b.engine == "duckdb" and b.dialect == "duckdb"
    assert b.context() == Context.model_validate(dict(zip(Context.columns(), CONTEXT, strict=True)))
    assert [(t.name, t.kind) for t in b.tables()] == [("orders", "table"), ("big_orders", "view")]
    assert [d.sql for d in b.ddl()] == ["CREATE TABLE orders (o_id INT)"]
    q1, q2 = b.queries()
    assert (q1.query_id, q1.session_schema, q1.result_rows, q1.bytes_scanned) == ("q1", "main", "1", None)
    assert (q2.status, q2.session_schema) == ("failed", None)


def test_step_not_listed_reads_as_no_rows_and_step_tells_why(tmp_path):
    folder = _bundle(tmp_path / "b")
    # a stray file the manifest does not list is not read
    (folder / "table_stats.csv").write_text('"catalog"\n"x"\n', encoding="utf-8")
    b = ExtractedWorkloadBundle.open(folder)
    assert b.columns() == [] and b.table_stats() == [] and b.column_stats() == []
    assert b.step("list_columns").status == "failed" and b.step("list_columns").note == "denied"
    assert b.step("column_stats") is None


def test_changed_file_is_refused(tmp_path):
    folder = _bundle(tmp_path / "b")
    with (folder / "query_history.jsonl").open("a", encoding="utf-8") as f:
        f.write("\n")
    with pytest.raises(BundleError, match="query_history.jsonl does not match"):
        ExtractedWorkloadBundle.open(folder)
    assert len(ExtractedWorkloadBundle.open(folder, verify=False).queries()) == 2


def test_missing_listed_file_is_refused(tmp_path):
    folder = _bundle(tmp_path / "b")
    (folder / "ddl.jsonl").unlink()
    with pytest.raises(BundleError, match="ddl.jsonl is listed in the manifest but missing"):
        ExtractedWorkloadBundle.open(folder)


def test_manifest_cannot_point_outside_the_bundle(tmp_path):
    folder = _bundle(tmp_path / "b")
    (tmp_path / "secret.txt").write_text("x", encoding="utf-8")
    _edit_manifest(folder, files={"../secret.txt": sha256(tmp_path / "secret.txt")})
    with pytest.raises(BundleError, match="not bundle files"):
        ExtractedWorkloadBundle.open(folder, verify=False)


@pytest.mark.parametrize(
    ("fmt", "message"),
    [("2.0", "reads 1.x"), ("1.1", "newer than this reader"), (None, "reads 1.x"), (1, "reads 1.x")],
)
def test_unknown_format_is_refused(tmp_path, fmt, message):
    folder = _bundle(tmp_path / "b")
    _edit_manifest(folder, bundle_format=fmt)
    with pytest.raises(BundleError, match=message):
        ExtractedWorkloadBundle.open(folder)


def test_not_a_bundle(tmp_path):
    with pytest.raises(BundleError, match="no manifest.json"):
        ExtractedWorkloadBundle.open(tmp_path)
    (tmp_path / "manifest.json").write_text("{", encoding="utf-8")
    with pytest.raises(BundleError, match="not JSON"):
        ExtractedWorkloadBundle.open(tmp_path)


def test_every_engine_has_a_dialect_and_every_step_a_file():
    from typing import get_args

    from workload_models.bundle import Engine

    assert sorted(DIALECTS) == sorted(get_args(Engine))
    assert len(STEP_FILES) == 7


@pytest.mark.parametrize("engine", ["starburst-galaxy", "trino"])
def test_trino_family_reads_as_trino(tmp_path, engine):
    assert ExtractedWorkloadBundle.open(_bundle(tmp_path / "b", engine)).dialect == "trino"
