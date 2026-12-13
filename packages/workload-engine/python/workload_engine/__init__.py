"""Generate the data of a plan: chunk files on local disk or in an object store (s3://, gs://,
az://, abfs[s]://), in canonical CSV, Parquet, Arrow IPC or Avro.

    from workload_engine import generate

    m = generate(plan_result, "out/data", threads=8)   # GenerationManifest, also written as manifest.json
    m.tables[0].files[0].path                         # "lineitem/part-00000.csv"
    generate(plan_result, "out/pq", format="parquet")  # lineitem/part-00000.parquet, zstd

Values follow docs/design/generator-semantics.md, byte for byte the same as the Python reference
(workload_planner.generate.ReferenceGenerator), for any thread count.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import shutil
import tempfile
from collections.abc import Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from workload_models.manifest import (
    MANIFEST_FORMAT,
    BatchOutput,
    ChunkFile,
    GenerationManifest,
    IcebergCatalog,
    IcebergTable,
    MetadataFile,
    ParquetOutput,
    Shard,
    TableOutput,
    dump_manifest,
    load_manifest,
)
from workload_models.plan import Plan, dump_plan, load_plan

from . import _engine, catalog, tables
from .register import register_requests, register_statements

__all__ = [
    "FORMATS",
    "ENGINE_VERSION",
    "__version__",
    "GenerationManifest",
    "add_table_metadata",
    "catalog_rows",
    "chunk_path",
    "csv_rows",
    "download",
    "generate",
    "load_plan_text",
    "manifest_name",
    "merge_shards",
    "register_requests",
    "register_statements",
    "relocate_tables",
    "shard_chunks",
]

ENGINE_VERSION = _engine.VERSION  # the Rust crates' version, recorded in every manifest
# the package and the engine share one version (checked by the tests); Cargo spells a pre-release
# "0.1.0-rc.1", Python (PEP 440) "0.1.0rc1"
__version__ = re.sub(r"-(a|b|rc)\.?(\d+)$", r"\1\2", ENGINE_VERSION)
MANIFEST_FILE = "manifest.json"
FORMATS = ("csv", "parquet", "arrow", "avro")
_COMPRESSIONS = {
    "parquet": ("zstd", "snappy", "none"),
    "arrow": ("none", "zstd", "lz4"),
    "avro": ("deflate", "snappy", "zstd", "none"),
}
Output = ParquetOutput | tuple[str, BatchOutput] | None  # Parquet options, (format, options), or CSV
catalog_rows = catalog.catalog_rows
Refs = dict[str, IcebergTable] | None  # Iceberg tables' namespaces and folders, or None
OBJECT_SCHEMES = ("s3", "s3a", "gs", "az", "abfs", "abfss", "azure")


def is_object_url(out_dir: str | os.PathLike) -> bool:
    """True for an object-store URL (s3://, gs://, az://, abfs[s]://); other URLs are refused."""
    if not isinstance(out_dir, str):
        return False
    m = re.match(r"([A-Za-z][A-Za-z0-9+.-]*)://", out_dir)
    if m is None:
        return False
    if m.group(1).lower() not in OBJECT_SCHEMES:
        raise ValueError(f"unsupported URL scheme {m.group(1)!r}: s3, gs, az or abfs[s], or a local path")
    return True


class _Local:
    """A local output folder."""

    remote = False
    location = None

    def __init__(self, out: str | os.PathLike):
        self.root = Path(out)

    def read_text(self, name: str) -> str | None:
        p = self.root / name
        return p.read_text() if p.is_file() else None

    def write_text(self, name: str, text: str) -> None:
        (self.root / name).write_text(text)

    def write_bytes(self, name: str, data: bytes) -> None:
        (self.root / name).parent.mkdir(parents=True, exist_ok=True)
        (self.root / name).write_bytes(data)

    def has(self, f: ChunkFile) -> bool:
        p = self.root / f.path
        return p.is_file() and p.stat().st_size == f.bytes

    def journal_lines(self, shard: tuple[int, int] | None) -> list[str]:
        text = self.read_text(_journal_name(shard))
        return text.splitlines() if text else []


class _Remote:
    """An object-store folder: files, manifests, and the journal as one object per chunk."""

    remote = True

    def __init__(
        self,
        url: str,
        part_size: int | None = None,
        max_requests: int | None = None,
        timeout: float | None = None,
    ):
        secs = None if timeout is None else max(1, math.ceil(timeout))
        self.store = _engine.ObjectStore(url, part_size, max_requests, secs)
        self.location = self.store.location

    def read_text(self, name: str) -> str | None:
        b = self.store.get(name)
        return None if b is None else b.decode()

    def write_text(self, name: str, text: str) -> None:
        self.store.put(name, text.encode())

    def write_bytes(self, name: str, data: bytes) -> None:
        self.store.put(name, data)

    def has(self, f: ChunkFile) -> bool:
        h = self.store.head(f.path)  # size, and the SHA-256 recorded at upload
        return h is not None and h == (f.bytes, f.sha256)

    def journal_lines(self, shard: tuple[int, int] | None) -> list[str]:
        prefix = _journal_prefix(shard)
        header = self.read_text(f"{prefix}/header.json")
        if header is None:
            return []
        names = [n for n in self.store.list(prefix) if n != f"{prefix}/header.json"]
        return [header.strip()] + [(self.read_text(n) or "").strip() for n in names]

    def clear_journal(self, shard: tuple[int, int] | None) -> None:
        for n in self.store.list(_journal_prefix(shard)):
            self.store.delete(n)


def _journal_prefix(shard: tuple[int, int] | None) -> str:
    return _journal_name(shard).removesuffix(".jsonl")


def _journal_object(shard: tuple[int, int] | None, table: str, chunk: int) -> str:
    return f"{_journal_prefix(shard)}/{_engine.chunk_file(table, chunk, 'csv').rsplit('/', 1)[0]}/{chunk:05d}.json"


def _folder(
    out_dir: str | os.PathLike,
    part_size: int | None = None,
    max_requests: int | None = None,
    timeout: float | None = None,
) -> _Local | _Remote:
    if is_object_url(out_dir):
        return _Remote(str(out_dir), part_size, max_requests, timeout)
    return _Local(out_dir)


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


Layouts = dict[str, tuple[list[str], list[str]]]  # table -> (partition columns, sort columns)


def _layouts(p: Plan, layout: Mapping[str, Mapping[str, Any]] | None) -> Layouts:
    """Each table's (partition_by, sort_by): from `layout`, else its DDL partition columns."""
    given = dict(layout or {})
    unknown = sorted(set(given) - {t.name for t in p.tables})
    if unknown:
        raise ValueError(f"layout names unknown tables: {', '.join(unknown)}")
    out: Layouts = {}
    for t in p.tables:
        cols = [c.name for c in t.columns]
        spec = given.get(t.name)
        if spec is None:
            part, sort = list(t.partitioned_by), []
            if not set(part) <= set(cols):
                raise ValueError(
                    f"{t.name} is partitioned by {', '.join(part)} in its DDL, which are not all columns; "
                    f"give layout={{{t.name!r}: {{'partition_by': [column, ...]}}}} (an empty list for none)"
                )
        else:
            if not isinstance(spec, Mapping) or not set(spec) <= {"partition_by", "sort_by"}:
                raise ValueError(f"layout of {t.name}: a mapping with partition_by and/or sort_by")
            part, sort = list(spec.get("partition_by", [])), list(spec.get("sort_by", []))
        for what, names in (("partition_by", part), ("sort_by", sort)):
            if any(not isinstance(n, str) for n in names) or len(set(names)) != len(names):
                raise ValueError(f"{what} of {t.name}: distinct column names")
            missing = [n for n in names if n not in cols]
            if missing:
                raise ValueError(f"{what} of {t.name}: no column {', '.join(missing)}")
        nested = [c.name for c in t.columns if c.generator.kind in ("list", "map", "struct", "default_complex")]
        bad = [n for n in (*part, *sort) if n in nested]
        if bad:
            raise ValueError(f"{t.name}: nested columns cannot be partition or sort columns: {', '.join(bad)}")
        if part and len(part) == len(cols):
            raise ValueError(f"{t.name}: at least one column must stay out of partition_by")
        if part or sort:
            out[t.name] = (part, sort)
    return out


def _chunk_file(d: Mapping[str, Any], f: Mapping[str, Any], rows: bool = False) -> ChunkFile:
    part = f.get("partition")
    return ChunkFile(
        chunk=d["chunk"],
        start_row=d["start"],
        end_row=d["end"],
        path=f["path"],
        bytes=f["bytes"],
        sha256=f["sha256"],
        **({"partition": {n: v for n, v in part}} if part else {}),
        **({"rows": f["rows"]} if rows else {}),
        **{k: f[k] for k in ("iceberg_stats", "delta_stats") if rows and f.get(k) is not None},
    )


def _journal_entry(table: str, files: list[ChunkFile]) -> str:
    f0 = files[0]
    fs = []
    for f in files:
        e: dict[str, Any] = {"path": f.path, "bytes": f.bytes, "sha256": f.sha256}
        if f.rows is not None:
            e["rows"] = f.rows
        for k in ("iceberg_stats", "delta_stats"):
            if getattr(f, k) is not None:
                e[k] = getattr(f, k)
        if f.partition is not None:
            e["partition"] = [[n, v] for n, v in f.partition.items()]
        fs.append(e)
    return json.dumps({"table": table, "chunk": f0.chunk, "start": f0.start_row, "end": f0.end_row, "files": fs})


def _done_files(
    out: _Local | _Remote,
    plan_sha: str,
    layouts: Layouts,
    shard: tuple[int, int] | None,
    pq: Output = None,
) -> dict[tuple[str, int], list[ChunkFile]]:
    """Chunks an earlier run of the same plan and layout finished, from its manifest and its
    journal; a chunk counts only if all its files are there with the recorded sizes (and, in an
    object store, the recorded SHA-256)."""
    found: dict[tuple[str, int], list[ChunkFile]] = {}
    text = out.read_text(manifest_name(shard))
    if text is not None:
        try:
            m = load_manifest(text)
        except ValueError:
            m = None  # unreadable: those chunks are written again
        if (
            m is not None
            and m.plan_sha256 == plan_sha
            and m.table_format is None  # before 1.11, table formats wrote other files
            and _format_of(_manifest_output(m)) == _format_of(pq)
        ):
            for t in m.tables:
                if (t.partition_by or [], t.sort_by or []) != tuple(layouts.get(t.name, ([], []))):
                    continue
                for f in t.files:
                    found.setdefault((t.name, f.chunk), []).append(f)
    lines = out.journal_lines(shard)
    if lines:
        try:
            header = json.loads(lines[0]) if lines else {}
        except json.JSONDecodeError:
            header = {}
        if header == _journal_header(plan_sha, layouts, pq):
            for line in lines[1:]:
                try:
                    d = json.loads(line)
                except json.JSONDecodeError:
                    continue  # a line cut short by a crash: that chunk is written again
                found[(d["table"], d["chunk"])] = [_chunk_file(d, f, isinstance(pq, ParquetOutput)) for f in d["files"]]
    return {w: fs for w, fs in found.items() if all(out.has(f) for f in fs)}


def _check_folder_case(files: dict[tuple[str, int], list[ChunkFile]]) -> None:
    """Partition folders that differ only in letter case are one folder on case-insensitive file
    systems (macOS, Windows): refuse such layouts everywhere, so the output is portable."""
    seen: dict[str, str] = {}
    for fs in files.values():
        for f in fs:
            folder = f.path.rsplit("/", 1)[0]
            other = seen.setdefault(folder.lower(), folder)
            if other != folder:
                raise ValueError(f"partition folders {other} and {folder} differ only in letter case")


def _output(
    format: str,
    compression: str | None,
    compression_level: int | None,
    row_group_rows: int | None,
    batch_rows: int | None = None,
) -> Output:
    """The options of a run, checked and with defaults filled in: ParquetOutput for Parquet,
    (format, BatchOutput) for Arrow and Avro, None for CSV."""
    if format not in FORMATS:
        raise ValueError(f"format must be one of {', '.join(FORMATS)}, not {format!r}")
    given = (compression, compression_level, row_group_rows, batch_rows)
    if format == "csv":
        if given != (None, None, None, None):
            raise ValueError("compression, row_group_rows and batch_rows do not apply to CSV")
        return None
    for name, v in (
        ("compression_level", compression_level),
        ("row_group_rows", row_group_rows),
        ("batch_rows", batch_rows),
    ):
        if v is not None and (isinstance(v, bool) or not isinstance(v, int)):
            raise ValueError(f"{name} must be an integer")
    allowed = _COMPRESSIONS[format]
    compression = allowed[0] if compression is None else compression
    if compression not in allowed:
        raise ValueError(f"{format} compression must be one of {', '.join(allowed)}, not {compression!r}")
    if format != "parquet":
        if compression_level is not None or row_group_rows is not None:
            raise ValueError(f"{format} takes no compression_level or row_group_rows (use batch_rows)")
        rows = _engine.DEFAULT_BATCH_ROWS if batch_rows is None else batch_rows
        if rows < 1:
            raise ValueError("batch_rows must be positive")
        return format, BatchOutput(compression=compression, batch_rows=rows)
    if batch_rows is not None:
        raise ValueError("parquet takes row_group_rows, not batch_rows")
    if compression == "zstd":
        level = _engine.DEFAULT_ZSTD_LEVEL if compression_level is None else compression_level
        if not 1 <= level <= 22:
            raise ValueError("zstd compression_level must be 1..22")
    elif compression_level is not None:
        raise ValueError(f"{compression} takes no compression_level")
    else:
        level = None
    rows = _engine.DEFAULT_ROW_GROUP_ROWS if row_group_rows is None else row_group_rows
    if rows < 1:
        raise ValueError("row_group_rows must be positive")
    return ParquetOutput(
        compression=compression, compression_level=level, row_group_rows=rows, created_by=_engine.CREATED_BY
    )


def _format_of(o: Output) -> dict[str, Any]:
    """The format and options of a run as the manifest records them."""
    if o is None:
        return {"data_format": "csv"}
    if isinstance(o, ParquetOutput):
        return {"data_format": "parquet", "parquet": o.model_dump(mode="json")}
    return {"data_format": o[0], o[0]: o[1].model_dump(mode="json")}


def _manifest_output(m: GenerationManifest) -> Output:
    if m.data_format == "parquet":
        return m.parquet
    if m.data_format in ("arrow", "avro"):
        return m.data_format, getattr(m, m.data_format)
    return None


def _engine_options(o: Output) -> dict[str, Any]:
    if o is None:
        return {}
    if isinstance(o, ParquetOutput):
        return {
            "format": "parquet",
            "compression": o.compression,
            "compression_level": o.compression_level,
            "row_group_rows": o.row_group_rows,
        }
    return {"format": o[0], "compression": o[1].compression, "row_group_rows": o[1].batch_rows}


def _journal_header(
    plan_sha: str,
    layouts: Layouts,
    pq: Output = None,
) -> dict[str, Any]:
    h = {"plan_sha256": plan_sha, "layout": {t: [p, s] for t, (p, s) in sorted(layouts.items())}}
    if pq is not None:
        h["output"] = _format_of(pq)
    return h


def _manifest(
    p: Plan,
    text: str,
    files: dict[tuple[str, int], list[ChunkFile]],
    layouts: Layouts,
    shard,
    pq: Output = None,
    location: str | None = None,
) -> GenerationManifest:
    by_table: dict[str, list[ChunkFile]] = {}
    for (table, _), fs in sorted(files.items(), key=lambda kv: kv[0][1]):
        by_table.setdefault(table, []).extend(fs)
    outputs = []
    for t in p.tables:
        if t.name not in by_table:
            continue
        part, sort = layouts.get(t.name, ([], []))
        outputs.append(
            TableOutput(
                name=t.name,
                rows=t.rows,
                planned_bytes=t.planned_bytes,
                bytes=sum(f.bytes for f in by_table[t.name]),
                files=by_table[t.name],
                **({"partition_by": part} if part else {}),
                **({"sort_by": sort} if sort else {}),
            )
        )
    return GenerationManifest(
        manifest_format=MANIFEST_FORMAT,
        engine_version=ENGINE_VERSION,
        plan_format=p.plan_format,
        config_fingerprint=p.config_fingerprint,
        seed=p.seed,
        tables=outputs,
        plan_sha256=hashlib.sha256(text.encode()).hexdigest(),
        **({"shard": Shard(index=shard[0], count=shard[1])} if shard is not None else {}),
        **_format_of(pq),
        **({"location": location} if location is not None else {}),
    )


def generate(
    plan: Any,
    out_dir: str | os.PathLike,
    *,
    threads: int | None = None,
    tables: Iterable[str] | None = None,
    shard: tuple[int, int] | None = None,
    resume: bool = False,
    layout: Mapping[str, Mapping[str, Any]] | None = None,
    format: str = "csv",
    compression: str | None = None,
    compression_level: int | None = None,
    row_group_rows: int | None = None,
    batch_rows: int | None = None,
    part_size: int | None = None,
    upload_requests: int | None = None,
    request_timeout: float | None = None,
    table_format: str | None = None,
    iceberg_catalog: str | None = "sqlite",
    catalog_name: str | None = None,
    catalog_file: str | None = None,
) -> GenerationManifest:
    """Write every chunk of the plan's tables (or of `tables`) under out_dir:
    <table>/part-<chunk:05>.<csv|parquet|arrow|avro>, plus manifest.json. Returns the manifest (rows,
    bytes and SHA-256 per file). `threads`: worker threads (default: all cores); the output does not
    depend on it.

    `format`: "csv" (canonical CSV, the default), "parquet", "arrow" (Arrow IPC file, Feather v2) or
    "avro" (Avro object container file): the same values, typed (docs/design/output-formats.md).
    Parquet: `compression` "zstd" (default, at `compression_level`, default 3), "snappy" or "none";
    `row_group_rows` rows per row group (default 1 048 576). Arrow: `compression` "none" (default),
    "zstd" or "lz4". Avro: `compression` "deflate" (default), "snappy", "zstd" or "none". Arrow and
    Avro: `batch_rows` rows per record batch or block (default 65 536). The planned sizes stay in
    canonical CSV bytes for every format: a table's rows do not depend on the format, and the
    manifest records both planned (CSV) and written bytes.

    `out_dir` may be an object-store URL: s3://bucket/prefix, gs://bucket/prefix, az://container/prefix
    or abfs[s]://container@account.dfs.core.windows.net/prefix, with credentials from the environment
    (docs/design/sinks.md). Each file is written to a local staging folder, uploaded (multipart above
    `part_size` bytes, default 16 MiB) and removed; the manifest is written last and records the URL
    (without credentials) as `location`. Resume skips objects whose size and recorded SHA-256 match.
    `upload_requests` caps the upload requests in flight across all threads (default 8; a single
    PUT takes one, a multipart upload up to 4 parts), and `request_timeout` is the time limit of one
    request in seconds (default 600): raise the first on a fast link, lower it on a slow one.

    Parquet files are written once, in one type mapping that plain Parquet, Iceberg and Delta readers
    all take (Iceberg field ids; int32/int64, uint64 as decimal(20,0), time and uuid as text), with
    the rows and the Iceberg and Delta statistics of each file in the manifest, so add_table_metadata
    can make the same files Iceberg and Delta tables later without touching them.

    `table_format="iceberg"` or `"delta"` (with format="parquet"): generate, then
    add_table_metadata(plan, out_dir, table_format, iceberg_catalog=..., catalog_name=...,
    catalog_file=...) (by merge_shards for sharded runs); the same as calling both.

    `shard=(k, n)`: write only shard k of n (see shard_chunks), for n processes or machines sharing
    the work; the manifest is manifest.shard-<k>-of-<n>.json, and merge_shards joins the n of them
    into manifest.json. Files do not depend on sharding.

    Each file is written to <file>.tmp and renamed when complete. `resume=True` skips the chunks an
    earlier run of the same plan, layout (and shard) finished, as its journal or manifest records
    them and their files show (same size); the result equals an uninterrupted run.

    `layout={table: {"partition_by": [columns], "sort_by": [columns]}}`: Hive-style folders
    <table>/<column>=<value>/.../part-<chunk:05>.csv, one file per chunk and partition value, without
    the partition columns (their values are in the folder names; null and the empty string go to
    __HIVE_DEFAULT_PARTITION__); rows inside each file ordered by sort_by (nulls first), then by row.
    Tables not in `layout` use their DDL partition columns (PARTITIONED BY), if any. Layout never
    changes values."""
    p, text = load_plan_text(plan)
    sh = _shard(shard)
    pq = _output(format, compression, compression_level, row_group_rows, batch_rows)
    layouts = _layouts(p, layout)
    tf = _table_format(table_format, format, p, layouts)
    _, cat = _iceberg(tf, p, iceberg_catalog, catalog_name, catalog_file)  # refuses bad options early
    names = list(tables) if tables is not None else None
    if names is not None:
        unknown = sorted(set(names) - {t.name for t in p.tables})
        if unknown:
            raise ValueError(f"unknown tables: {', '.join(unknown)}")
    work = [w for w in shard_chunks(p, sh) if names is None or w[0] in names]
    remote = {"part_size": part_size, "upload_requests": upload_requests, "request_timeout": request_timeout}
    for k, v in remote.items():
        if v is not None and not is_object_url(out_dir):
            raise ValueError(f"{k} applies to object-store output only")
    if upload_requests is not None and (isinstance(upload_requests, bool) or upload_requests < 1):
        raise ValueError("upload_requests must be a positive integer")
    if request_timeout is not None and not request_timeout > 0:
        raise ValueError("request_timeout must be positive (seconds)")
    out = _folder(out_dir, part_size, upload_requests, request_timeout)
    plan_sha = hashlib.sha256(text.encode()).hexdigest()
    wanted = set(work)
    found = _done_files(out, plan_sha, layouts, sh, pq) if resume else {}
    done = {w: fs for w, fs in found.items() if w in wanted}
    todo = [w for w in work if w not in done]
    header = json.dumps(_journal_header(plan_sha, layouts, pq))
    engine = _engine.Engine(text)
    opts = _engine_options(pq)
    if isinstance(out, _Remote):
        out.clear_journal(sh)  # what this run keeps from the earlier one, for a later resume
        out.write_text(f"{_journal_prefix(sh)}/header.json", header)
        for (table, k), fs in sorted(done.items()):
            out.write_text(_journal_object(sh, table, k), _journal_entry(table, fs))
        staging = tempfile.mkdtemp(prefix="wdg-staging-")
        try:
            written = engine.generate_chunks(
                staging, todo, _threads(threads), layouts, _journal_prefix(sh), store=out.store, **opts
            )
        finally:
            shutil.rmtree(staging, ignore_errors=True)
    else:
        out.root.mkdir(parents=True, exist_ok=True)
        journal = out.root / _journal_name(sh)
        with journal.open("w") as j:  # what this run keeps from the earlier one, for a later resume
            j.write(header + "\n")
            for (table, _), fs in sorted(done.items()):
                j.write(_journal_entry(table, fs) + "\n")
        written = engine.generate_chunks(str(out.root), todo, _threads(threads), layouts, str(journal), **opts)
    files = dict(done)
    for w in todo:
        files[w] = []
    typed = isinstance(pq, ParquetOutput)
    for table, chunk, start, end, path, size, sha, part, rows, istats, dstats in written:
        files[(table, chunk)].append(
            ChunkFile(
                chunk=chunk,
                start_row=start,
                end_row=end,
                path=path,
                bytes=size,
                sha256=sha,
                **({"partition": {n: v for n, v in part}} if part else {}),
                **({"rows": rows} if typed else {}),
                **({"iceberg_stats": istats} if istats is not None else {}),
                **({"delta_stats": dstats} if dstats is not None else {}),
            )
        )
    files = {w: fs for w, fs in files.items() if fs}  # a partitioned chunk always has rows; kept safe
    _check_folder_case(files)
    manifest = _manifest(p, text, files, layouts, sh, pq, out.location)
    if tf is not None and sh is not None:  # merge_shards adds the metadata
        manifest = manifest.model_copy(
            update={"table_formats": [tf], **({"iceberg_catalog": cat} if cat is not None else {})}
        )
    if tf is not None and sh is None:
        manifest = _add_metadata(out, p, manifest, tf, iceberg_catalog, catalog_name, catalog_file)
    out.write_text(manifest_name(sh), dump_manifest(manifest))  # the run is done once this is written
    if isinstance(out, _Remote):
        out.clear_journal(sh)
    else:
        journal.unlink()
    return manifest


def merge_shards(plan: Any, out_dir: str | os.PathLike, count: int) -> GenerationManifest:
    """Join the manifests of shards 0..count-1 of a plan in out_dir into manifest.json. Every chunk
    of each table the shards wrote must be there, with the same layout in every shard. Returns the
    joined manifest, equal to the manifest of one unsharded run of those tables."""
    if isinstance(count, bool) or not isinstance(count, int) or count < 1:
        raise ValueError("count must be a positive integer")
    p, text = load_plan_text(plan)
    plan_sha = hashlib.sha256(text.encode()).hexdigest()
    out = _folder(out_dir)
    files: dict[tuple[str, int], list[ChunkFile]] = {}
    layouts: Layouts = {}
    seen: dict[str, tuple[list[str], list[str]]] = {}
    output: list[GenerationManifest] = []
    for k in range(count):
        name = manifest_name((k, count))
        mtext = out.read_text(name)
        if mtext is None:
            raise ValueError(f"shard {k} of {count} has no manifest in {out_dir}")
        m = load_manifest(mtext)
        if m.plan_sha256 != plan_sha or m.shard != Shard(index=k, count=count):
            raise ValueError(f"{name} is not shard {k} of {count} of this plan")
        if m.table_format is not None:
            raise ValueError(f"{name} was written before manifest format 1.11; generate it again")
        if output and (
            _format_of(_manifest_output(m)) != _format_of(_manifest_output(output[0]))
            or m.formats() != output[0].formats()
            or m.iceberg_catalog != output[0].iceberg_catalog
        ):
            raise ValueError("shards wrote different formats or format options")
        output.append(m)
        for t in m.tables:
            lay = (t.partition_by or [], t.sort_by or [])
            if seen.setdefault(t.name, lay) != lay:
                raise ValueError(f"shards wrote {t.name} with different layouts")
            if lay != ([], []):
                layouts[t.name] = lay
            for f in t.files:
                files.setdefault((t.name, f.chunk), []).append(f)
    missing = [(t, k) for t, k in shard_chunks(p) if t in seen and (t, k) not in files]
    if missing:
        t, k = missing[0]
        raise ValueError(f"{len(missing)} chunks are missing, e.g. chunk {k} of {t}")
    cat = output[0].iceberg_catalog
    manifest = _manifest(p, text, files, layouts, None, _manifest_output(output[0]), out.location)
    for tf in output[0].formats():
        opts = (cat.type, cat.name, cat.file) if tf == "iceberg" and cat is not None else (None, None, None)
        manifest = _add_metadata(out, p, manifest, tf, *opts)
    out.write_text(MANIFEST_FILE, dump_manifest(manifest))
    return manifest


def _table_format(tf: str | None, format: str, p: Plan, layouts: Layouts) -> str | None:
    if tf is None:
        return None
    if tf not in tables.TABLE_FORMATS:
        raise ValueError(f"table_format must be one of {', '.join(tables.TABLE_FORMATS)}, not {tf!r}")
    if format != "parquet":
        raise ValueError(f"table_format={tf!r} needs format='parquet'")
    for t in p.tables:
        tables.check_partition_columns(tf, t.name, t.columns, layouts.get(t.name, ([], []))[0])
        if tf == "iceberg":
            tables.iceberg_schema(t.columns)  # refuses what Iceberg cannot hold
        else:
            tables.delta_schema(t.columns)
    return tf


def _iceberg(
    tf: str | None, p: Plan, kind: str | None, name: str | None, file: str | None
) -> tuple[Refs, IcebergCatalog | None]:
    """The Iceberg tables' namespaces and folders, and the catalog to write (None for other table
    formats, or with iceberg_catalog=None)."""
    if kind is not None and kind not in catalog.CATALOG_TYPES:
        raise ValueError(f"iceberg_catalog must be one of {', '.join(catalog.CATALOG_TYPES)} or None, not {kind!r}")
    if tf != "iceberg":
        if name is not None or file is not None:
            raise ValueError("catalog_name and catalog_file apply to table_format='iceberg' only")
        return None, None
    refs = catalog.iceberg_tables(p)
    if kind is None:
        if name is not None or file is not None:
            raise ValueError("catalog_name and catalog_file need iceberg_catalog='sqlite'")
        return refs, None
    cat = IcebergCatalog(
        type=kind, file=file or catalog.DEFAULT_CATALOG_FILE, name=name or catalog.DEFAULT_CATALOG_NAME
    )
    catalog.check_catalog(refs, cat.name, cat.file)
    return refs, cat


def _add_metadata(
    out: _Local | _Remote,
    p: Plan,
    m: GenerationManifest,
    tf: str,
    kind: str | None,
    name: str | None,
    file: str | None,
) -> GenerationManifest:
    """Write the table-format files of `tf` over the Parquet files of m (table metadata, then for
    Iceberg the catalog file) and return m with them: its formats, Iceberg tables and catalog, and
    metadata files (those of other formats kept), sorted by path. The data files are not touched."""
    layouts = {t.name: (t.partition_by or [], t.sort_by or []) for t in m.tables}
    _table_format(tf, m.data_format, p, layouts)
    refs, cat = _iceberg(tf, p, kind, name, file)
    for t in m.tables:
        for f in t.files:
            if f.rows is None or (f.iceberg_stats if tf == "iceberg" else f.delta_stats) is None:
                raise ValueError(
                    f"{f.path} has no {tf} statistics in the manifest (written before manifest format 1.11); "
                    "generate it again"
                )
    others = [x for x in m.formats() if x != tf]
    if tf == "iceberg":
        tabs = [t.model_copy(update={"iceberg": refs[t.name]}) for t in m.tables]
        m = m.model_copy(update={"tables": tabs, "iceberg_catalog": cat})
    m = m.model_copy(update={"table_formats": sorted([*others, tf]), "table_format": None})
    base = out.location if out.location is not None else out.root.resolve().as_uri()
    written = dict(tables.table_files(tf, p, m, base, ENGINE_VERSION))
    for n, data in written.items():
        out.write_bytes(n, data)
    if cat is not None:  # after the tables: the catalog points at their metadata
        written[cat.file] = catalog.catalog_db(cat.name, base, refs, tables.ICEBERG_METADATA)
        out.write_bytes(cat.file, written[cat.file])
    kept = [f for f in (m.metadata_files or []) if _metadata_format(f.path) != tf]
    new = [MetadataFile(path=n, bytes=len(d), sha256=hashlib.sha256(d).hexdigest()) for n, d in written.items()]
    return m.model_copy(update={"metadata_files": sorted(kept + new, key=lambda f: f.path)})


def _metadata_format(path: str) -> str:
    """The table format a metadata file belongs to: Delta logs, else Iceberg (metadata, catalog)."""
    return "delta" if "/_delta_log/" in path else "iceberg"


def add_table_metadata(
    plan: Any,
    out_dir: str | os.PathLike,
    table_format: str,
    *,
    iceberg_catalog: str | None = "sqlite",
    catalog_name: str | None = None,
    catalog_file: str | None = None,
) -> GenerationManifest:
    """Make the Parquet output in out_dir (a folder or object-store URL, with its manifest.json)
    Iceberg or Delta tables too, without rewriting its data files: write the table metadata from the
    manifest (rows and statistics of every file) and record it in manifest.json; returns the new
    manifest. Call it once per format; both can be added over the same files, and calling it again
    gives the same result. `plan` must be the plan the output was generated from.

    "iceberg": each table's metadata under <table>/metadata/ (v1.metadata.json, version-hint.text,
    Avro manifest list and manifest; identity partition spec from the layout, partition columns read
    from the partition values) and, with `iceberg_catalog="sqlite"` (the default), a catalog file
    `catalog_file` (default catalog.db) with the tables of Iceberg's JDBC catalog, namespace from the
    table's schema in the plan; its rows carry `catalog_name` (default "wdg"). "delta":
    <table>/_delta_log/00000000000000000000.json (one add action per file, with its statistics).
    See docs/design/table-formats.md."""
    p, text = load_plan_text(plan)
    out = _folder(out_dir)
    mtext = out.read_text(MANIFEST_FILE)
    if mtext is None:
        raise ValueError(f"{out_dir} has no {MANIFEST_FILE} (an unfinished or sharded run?)")
    m = load_manifest(mtext)
    if m.plan_sha256 != hashlib.sha256(text.encode()).hexdigest():
        raise ValueError(f"{out_dir} was generated from another plan")
    if m.table_format is not None:
        raise ValueError(f"{out_dir} was written before manifest format 1.11; generate it again")
    m = _add_metadata(out, p, m, table_format, iceberg_catalog, catalog_name, catalog_file)
    out.write_text(MANIFEST_FILE, dump_manifest(m))
    return m


def relocate_tables(plan: Any, local_dir: str | os.PathLike) -> GenerationManifest:
    """Rewrite the table-format files of Iceberg or Delta output that was copied to local_dir (for
    example by download) so they point at local_dir, and update its manifest.json; returns the new
    manifest. Iceberg metadata and the catalog file hold absolute paths, so a copy keeps reading the
    original location until it is relocated (Delta logs are relative and come out unchanged). Data
    files are not touched. `plan` must be the plan the output was generated from."""
    if is_object_url(local_dir):
        raise ValueError("relocate_tables takes a local folder; generate into the final location instead")
    p, text = load_plan_text(plan)
    out = _Local(local_dir)
    mtext = out.read_text(MANIFEST_FILE)
    if mtext is None:
        raise ValueError(f"{local_dir} has no {MANIFEST_FILE}")
    m = load_manifest(mtext)
    if not m.formats():
        raise ValueError(f"{local_dir} holds no Iceberg or Delta tables")
    if m.table_format is not None:
        raise ValueError(f"{local_dir} was written before manifest format 1.11; generate it again")
    if m.plan_sha256 != hashlib.sha256(text.encode()).hexdigest():
        raise ValueError(f"{local_dir} was generated from another plan")
    m = m.model_copy(update={"location": None})
    cat = m.iceberg_catalog
    for tf in m.formats():
        opts = (cat.type, cat.name, cat.file) if tf == "iceberg" and cat is not None else (None, None, None)
        m = _add_metadata(out, p, m, tf, *opts)
    out.write_text(MANIFEST_FILE, dump_manifest(m))
    return m


def download(url: str, local_dir: str | os.PathLike, threads: int = 8) -> GenerationManifest:
    """Copy generated output from an object store (its manifest.json, every data file and every
    table-format file it lists: Iceberg metadata and catalog file, Delta logs) to a local folder,
    checking each file's size and SHA-256; returns the manifest. Files are copied unchanged, so
    Iceberg metadata in the copy still points at `url`: workload_planner.verify_data reads the copy
    through the manifest, and relocate_tables makes Iceberg readers use the copy."""
    if not is_object_url(url):
        raise ValueError("download takes an object-store URL (s3://, gs://, az://, abfs[s]://)")
    src = _Remote(url)
    text = src.read_text(MANIFEST_FILE)
    if text is None:
        raise ValueError(f"{src.location} has no {MANIFEST_FILE} (an unfinished or sharded run?)")
    m = load_manifest(text)
    if m.formats() and m.metadata_files is None:
        raise ValueError(
            f"{src.location}/{MANIFEST_FILE} lists no {', '.join(m.formats())} metadata files (written before "
            "manifest format 1.10); generate it again to download it"
        )
    dest = Path(local_dir)

    def fetch(f: ChunkFile | MetadataFile) -> None:
        data = src.store.get(f.path)
        if data is None or len(data) != f.bytes or hashlib.sha256(data).hexdigest() != f.sha256:
            raise ValueError(f"{src.location}/{f.path} is missing or differs from the manifest")
        p = dest / f.path
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)

    with ThreadPoolExecutor(max(1, threads)) as pool:
        list(pool.map(fetch, [f for t in m.tables for f in t.files] + list(m.metadata_files or [])))
    (dest / MANIFEST_FILE).write_text(text)
    return m


def csv_rows(plan: Any, table: str, start: int, end: int) -> bytes:
    """Canonical CSV of rows [start, end) of a table, without generating the rows before them."""
    _, text = load_plan_text(plan)
    if start < 0 or end < start:
        raise ValueError("need 0 <= start <= end")
    return _engine.Engine(text).csv_rows(table, start, end)


def chunk_path(table: str, chunk: int, format: str = "csv") -> str:
    """Relative path of a chunk file: <table>/part-<chunk:05>.<csv|parquet|arrow|avro> (table name
    %-encoded)."""
    if format not in FORMATS:
        raise ValueError(f"format must be one of {', '.join(FORMATS)}, not {format!r}")
    return _engine.chunk_file(table, chunk, format)
