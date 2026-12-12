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
    Shard,
    TableOutput,
    dump_manifest,
    load_manifest,
)
from workload_models.plan import Plan, dump_plan, load_plan

from . import _engine

__all__ = [
    "ENGINE_VERSION",
    "GenerationManifest",
    "chunk_path",
    "csv_rows",
    "generate",
    "load_plan_text",
    "manifest_name",
    "merge_shards",
    "shard_chunks",
]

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


def _shard(shard: tuple[int, int] | None) -> tuple[int, int] | None:
    if shard is None:
        return None
    try:
        k, n = shard
    except (TypeError, ValueError):
        raise ValueError("shard must be (index, count)") from None
    if any(isinstance(x, bool) or not isinstance(x, int) for x in (k, n)) or not 0 <= k < n:
        raise ValueError("shard must be (index, count) with 0 <= index < count")
    return k, n


def manifest_name(shard: tuple[int, int] | None = None) -> str:
    """File name of the manifest of a run: manifest.json, or manifest.shard-<k>-of-<n>.json."""
    return MANIFEST_FILE if shard is None else f"manifest.shard-{shard[0]:05d}-of-{shard[1]:05d}.json"


def _journal_name(shard: tuple[int, int] | None) -> str:
    return ".progress.jsonl" if shard is None else f".progress.shard-{shard[0]:05d}-of-{shard[1]:05d}.jsonl"


def shard_chunks(plan: Any, shard: tuple[int, int] | None = None) -> list[tuple[str, int]]:
    """(table, chunk) pairs a shard writes: chunk i of the plan, counting every chunk of every table
    in plan order, belongs to shard i mod count. All chunks if shard is None."""
    p, _ = load_plan_text(plan)
    sh = _shard(shard)
    every = [(t.name, k) for t in p.tables for k in range(t.chunks.count)]
    return every if sh is None else [w for i, w in enumerate(every) if i % sh[1] == sh[0]]


def _done_files(out: Path, plan_sha: str, shard: tuple[int, int] | None) -> dict[tuple[str, int], ChunkFile]:
    """Chunks an earlier run of the same plan finished: from its manifest and its journal, each
    kept only if its file is there with the recorded size."""
    found: dict[tuple[str, int], ChunkFile] = {}
    mpath = out / manifest_name(shard)
    if mpath.is_file():
        try:
            m = load_manifest(mpath.read_text())
        except (ValueError, OSError):
            m = None  # unreadable: those chunks are written again
        if m is not None and m.plan_sha256 == plan_sha:
            for t in m.tables:
                for f in t.files:
                    found[(t.name, f.chunk)] = f
    jpath = out / _journal_name(shard)
    if jpath.is_file():
        lines = jpath.read_text().splitlines()
        header = json.loads(lines[0]) if lines else {}
        if header.get("plan_sha256") == plan_sha:
            for line in lines[1:]:
                try:
                    d = json.loads(line)
                except json.JSONDecodeError:
                    continue  # a line cut short by a crash: that chunk is written again
                found[(d["table"], d["chunk"])] = ChunkFile(
                    chunk=d["chunk"],
                    start_row=d["start"],
                    end_row=d["end"],
                    path=d["path"],
                    bytes=d["bytes"],
                    sha256=d["sha256"],
                )
    return {w: f for w, f in found.items() if (out / f.path).is_file() and (out / f.path).stat().st_size == f.bytes}


def _manifest(p: Plan, text: str, files: dict[tuple[str, int], ChunkFile], shard) -> GenerationManifest:
    by_table: dict[str, list[ChunkFile]] = {}
    for (table, _), f in sorted(files.items(), key=lambda kv: kv[0][1]):
        by_table.setdefault(table, []).append(f)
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
    return GenerationManifest(
        manifest_format=MANIFEST_FORMAT,
        engine_version=ENGINE_VERSION,
        plan_format=p.plan_format,
        config_fingerprint=p.config_fingerprint,
        seed=p.seed,
        data_format="csv",
        tables=outputs,
        plan_sha256=hashlib.sha256(text.encode()).hexdigest(),
        **({"shard": Shard(index=shard[0], count=shard[1])} if shard is not None else {}),
    )


def generate(
    plan: Any,
    out_dir: str | os.PathLike,
    *,
    threads: int | None = None,
    tables: Iterable[str] | None = None,
    shard: tuple[int, int] | None = None,
    resume: bool = False,
) -> GenerationManifest:
    """Write every chunk of the plan's tables (or of `tables`) as canonical CSV under out_dir:
    <table>/part-<chunk:05>.csv, plus manifest.json. Returns the manifest (rows, bytes and SHA-256
    per file). `threads`: worker threads (default: all cores); the output does not depend on it.

    `shard=(k, n)`: write only shard k of n (see shard_chunks), for n processes or machines sharing
    the work; the manifest is manifest.shard-<k>-of-<n>.json, and merge_shards joins the n of them
    into manifest.json. Files do not depend on sharding.

    Each file is written to <file>.tmp and renamed when complete. `resume=True` skips the chunks an
    earlier run of the same plan (and shard) finished, as its journal or manifest records them and
    their files show (same size); the result equals an uninterrupted run."""
    p, text = load_plan_text(plan)
    sh = _shard(shard)
    names = list(tables) if tables is not None else None
    if names is not None:
        unknown = sorted(set(names) - {t.name for t in p.tables})
        if unknown:
            raise ValueError(f"unknown tables: {', '.join(unknown)}")
    work = [w for w in shard_chunks(p, sh) if names is None or w[0] in names]
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    plan_sha = hashlib.sha256(text.encode()).hexdigest()
    wanted = set(work)
    done = {w: f for w, f in (_done_files(out, plan_sha, sh) if resume else {}).items() if w in wanted}
    todo = [w for w in work if w not in done]
    journal = out / _journal_name(sh)
    journal.write_text(json.dumps({"plan_sha256": plan_sha}) + "\n")
    with journal.open("a") as j:  # what this run keeps from the earlier one, for a later resume
        for (table, _), f in sorted(done.items()):
            j.write(
                json.dumps(
                    {
                        "table": table,
                        "chunk": f.chunk,
                        "start": f.start_row,
                        "end": f.end_row,
                        "path": f.path,
                        "bytes": f.bytes,
                        "sha256": f.sha256,
                    }
                )
                + "\n"
            )
    engine = _engine.Engine(text)
    written = engine.generate_chunks(str(out), todo, _threads(threads), str(journal))
    files = dict(done)
    for table, chunk, start, end, path, size, sha in written:
        files[(table, chunk)] = ChunkFile(chunk=chunk, start_row=start, end_row=end, path=path, bytes=size, sha256=sha)
    manifest = _manifest(p, text, files, sh)
    (out / manifest_name(sh)).write_text(dump_manifest(manifest))
    journal.unlink()
    return manifest


def merge_shards(plan: Any, out_dir: str | os.PathLike, count: int) -> GenerationManifest:
    """Join the manifests of shards 0..count-1 of a plan in out_dir into manifest.json. Every chunk
    of each table the shards wrote must be there. Returns the joined manifest, equal to the
    manifest of one unsharded run of those tables."""
    if isinstance(count, bool) or not isinstance(count, int) or count < 1:
        raise ValueError("count must be a positive integer")
    p, text = load_plan_text(plan)
    plan_sha = hashlib.sha256(text.encode()).hexdigest()
    out = Path(out_dir)
    files: dict[tuple[str, int], ChunkFile] = {}
    for k in range(count):
        path = out / manifest_name((k, count))
        if not path.is_file():
            raise ValueError(f"shard {k} of {count} has no manifest in {out}")
        m = load_manifest(path.read_text())
        if m.plan_sha256 != plan_sha or m.shard != Shard(index=k, count=count):
            raise ValueError(f"{path.name} is not shard {k} of {count} of this plan")
        for t in m.tables:
            for f in t.files:
                files[(t.name, f.chunk)] = f
    written = {t for t, _ in files}
    missing = [(t, k) for t, k in shard_chunks(p) if t in written and (t, k) not in files]
    if missing:
        t, k = missing[0]
        raise ValueError(f"{len(missing)} chunks are missing, e.g. chunk {k} of {t}")
    manifest = _manifest(p, text, files, None)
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
