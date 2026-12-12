"""Generate the data of a plan: canonical CSV chunk files on local disk.

    from workload_engine import generate

    m = generate(plan_result, "out/data", threads=8)   # GenerationManifest, also written as manifest.json
    m.tables[0].files[0].path                         # "lineitem/part-00000.csv"

Values follow docs/design/generator-semantics.md, byte for byte the same as the Python reference
(workload_planner.generate.ReferenceGenerator), for any thread count.
"""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

from workload_models.manifest import (
    MANIFEST_FORMAT,
    ChunkFile,
    GenerationManifest,
    TableOutput,
    dump_manifest,
)
from workload_models.plan import Plan, dump_plan, load_plan

from . import _engine

__all__ = ["ENGINE_VERSION", "GenerationManifest", "chunk_path", "csv_rows", "generate", "load_plan_text"]

ENGINE_VERSION = _engine.VERSION
MANIFEST_FILE = "manifest.json"


def load_plan_text(plan: Any) -> tuple[Plan, str]:
    """The plan as a validated Plan and its canonical plan.json text. `plan`: a PlanResult (anything
    with to_json()), a Plan, plan.json as a dict, or the path of a plan.json file."""
    if isinstance(plan, Plan):
        p = plan
    elif hasattr(plan, "to_json"):
        p = load_plan(plan.to_json())
    elif isinstance(plan, Mapping):
        p = load_plan(json.dumps(dict(plan)))
    elif isinstance(plan, (str, os.PathLike)):
        p = load_plan(Path(plan).read_text())
    else:
        raise TypeError(f"expected a plan, a PlanResult, a dict or a path, not {type(plan).__name__}")
    return p, dump_plan(p)


def _threads(threads: int | None) -> int | None:
    if threads is not None and (isinstance(threads, bool) or not isinstance(threads, int) or threads < 1):
        raise ValueError("threads must be a positive integer or None")
    return threads


def generate(
    plan: Any,
    out_dir: str | os.PathLike,
    *,
    threads: int | None = None,
    tables: Iterable[str] | None = None,
) -> GenerationManifest:
    """Write every chunk of the plan's tables (or of `tables`) as canonical CSV under out_dir:
    <table>/part-<chunk:05>.csv, plus manifest.json. Returns the manifest (rows, bytes and SHA-256
    per file). `threads`: worker threads (default: all cores); the output does not depend on it."""
    p, text = load_plan_text(plan)
    names = list(tables) if tables is not None else None
    if names is not None:
        unknown = sorted(set(names) - {t.name for t in p.tables})
        if unknown:
            raise ValueError(f"unknown tables: {', '.join(unknown)}")
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    engine = _engine.Engine(text)
    files = engine.generate(str(out), _threads(threads), names)
    by_table: dict[str, list[ChunkFile]] = {}
    for table, chunk, start, end, path, size, sha in files:
        by_table.setdefault(table, []).append(
            ChunkFile(chunk=chunk, start_row=start, end_row=end, path=path, bytes=size, sha256=sha)
        )
    outputs = [
        TableOutput(
            name=t.name,
            rows=t.rows,
            planned_bytes=t.planned_bytes,
            bytes=sum(f.bytes for f in by_table[t.name]),
            files=by_table[t.name],
        )
        for t in p.tables
        if t.name in by_table
    ]
    manifest = GenerationManifest(
        manifest_format=MANIFEST_FORMAT,
        engine_version=ENGINE_VERSION,
        plan_format=p.plan_format,
        config_fingerprint=p.config_fingerprint,
        seed=p.seed,
        data_format="csv",
        tables=outputs,
        plan_sha256=hashlib.sha256(text.encode()).hexdigest(),
    )
    (out / MANIFEST_FILE).write_text(dump_manifest(manifest))
    return manifest


def csv_rows(plan: Any, table: str, start: int, end: int) -> bytes:
    """Canonical CSV of rows [start, end) of a table, without generating the rows before them."""
    _, text = load_plan_text(plan)
    if start < 0 or end < start:
        raise ValueError("need 0 <= start <= end")
    return _engine.Engine(text).csv_rows(table, start, end)


def chunk_path(table: str, chunk: int) -> str:
    """Relative path of a chunk file: <table>/part-<chunk:05>.csv (table name %-encoded)."""
    return _engine.chunk_file(table, chunk)
