"""Extraction bundle: what the extractor (or a planner adapter for manual exports) produces.

One bundle per extraction: a manifest, the engine context, and one file per step (tables,
columns, DDL, query history, optional table and column statistics). Each step file has the same
columns for every engine; the models below define them. Field order is file column order.

Every value in step files is text (or null), so CSV and JSON written by the engine itself (option
2, generated script) and by the library (option 3) carry identical content. Exact numbers are
decimal integers or "p/q" fractions, never floats.
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from .bundle_io import read_rows, sha256

BUNDLE_FORMAT = "1.0"

Engine = Literal["duckdb", "snowflake", "databricks", "starburst-galaxy", "trino", "spark", "clickhouse"]
ObjectKind = Literal["table", "view", "materialized_view"]


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)


class Record(Strict):
    """A row of a step file. `schema` is a reserved name in Pydantic, hence the alias."""

    @classmethod
    def columns(cls) -> list[str]:
        return [f.alias or name for name, f in cls.model_fields.items()]


# ---- step files -----------------------------------------------------------------------------
class TableEntry(Record):
    """tables.csv: every table and view extracted."""

    catalog: str | None
    schema_name: str | None = Field(alias="schema")
    name: str
    kind: ObjectKind


class ColumnEntry(Record):
    """columns.csv: every column of the extracted tables and views, in table order."""

    catalog: str | None
    schema_name: str | None = Field(alias="schema")
    table: str
    column: str
    ordinal: str  # 1-based position, as text
    data_type: str  # as the engine names it
    nullable: Literal["true", "false"]


class DdlRecord(Record):
    """ddl.jsonl: one CREATE statement per table or view, in the engine's dialect."""

    catalog: str | None
    schema_name: str | None = Field(alias="schema")
    name: str
    kind: ObjectKind
    sql: str


class QueryRecord(Record):
    """query_history.jsonl: one executed query with its execution details."""

    query_id: str | None
    sql: str
    session_catalog: str | None
    session_schema: str | None
    status: Literal["succeeded", "failed", "cancelled", "unknown"]
    started_at: str | None  # ISO-8601 as reported by the engine
    duration_ms: str | None
    result_rows: str | None
    rows_scanned: str | None
    bytes_scanned: str | None


StatSource = Literal["engine_statistics", "metadata", "computed", "computed_sample"]


class TableStat(Record):
    """table_stats.csv (optional statistics mode)."""

    catalog: str | None
    schema_name: str | None = Field(alias="schema")
    table: str
    metric: Literal["row_count", "size_bytes", "file_count", "partition_count"]
    value: str
    source: StatSource


ValueFreeMetric = Literal["rows_examined", "null_count", "distinct_count", "avg_length", "max_length"]
ValueMetric = Literal["min", "max", "top_values", "quantiles"]


class ColumnStat(Record):
    """column_stats.csv (optional statistics mode).

    rows_examined: rows the column statistics were computed on (the sample size when sampled).
    avg_length is an exact fraction "total bytes/non-null count". top_values and quantiles are JSON text.
    Value-bearing metrics (min, max, top_values, quantiles) appear only with stats_values on.
    """

    catalog: str | None
    schema_name: str | None = Field(alias="schema")
    table: str
    column: str
    metric: ValueFreeMetric | ValueMetric
    value: str
    source: StatSource


class Context(Record):
    """context.json: the engine's own view at extraction time."""

    server_time: str
    engine_version: str | None
    current_user: str | None
    current_role: str | None
    current_catalog: str | None
    current_schema: str | None


# ---- manifest -------------------------------------------------------------------------------
class StepResult(Strict):
    name: str
    output: str
    status: Literal["ok", "skipped", "unavailable", "failed", "missing"]
    rows: int | None = None
    duration_ms: int | None = None
    note: str | None = None


class Request(Strict):
    tables: list[str] = []
    schemas: list[str] = []
    include: list[str] = []
    exclude: list[str] = []
    history_window: tuple[datetime, datetime] | None = None
    stats: bool = False
    stats_values: bool = False
    stats_sample_percent: str | None = None  # exact decimal text
    stats_columns_include: list[str] = []
    stats_columns_exclude: list[str] = []


class BundleManifest(Strict):
    bundle_format: Literal["1.0"] = "1.0"
    option: Literal["documentation", "script", "connection"]
    engine: Engine
    engine_version: str | None
    extractor_version: str
    template_version: str
    extraction_started_at: datetime | None  # unknown for a script the customer ran
    extraction_finished_at: datetime
    target: str | None  # database / account / host, never credentials
    user: str | None
    role: str | None
    request: Request
    resolved_tables: int
    resolved_views: int
    steps: list[StepResult]
    literal_policy: Literal["no_values", "values"]
    files: dict[str, str]  # output file -> sha256


# ---- reading a bundle -----------------------------------------------------------------------
STEP_FILES: dict[str, type[Record]] = {
    "context.json": Context,
    "tables.csv": TableEntry,
    "columns.csv": ColumnEntry,
    "ddl.jsonl": DdlRecord,
    "query_history.jsonl": QueryRecord,
    "table_stats.csv": TableStat,
    "column_stats.csv": ColumnStat,
}

# sqlglot dialect of the SQL text in a bundle, per engine
DIALECTS: dict[str, str] = {
    "duckdb": "duckdb",
    "snowflake": "snowflake",
    "databricks": "databricks",
    "starburst-galaxy": "trino",
    "trino": "trino",
    "spark": "spark",
    "clickhouse": "clickhouse",
}


class BundleError(ValueError):
    """The folder is not a bundle this version can read, or its files do not match the manifest."""


class ExtractedWorkloadBundle:
    """Read access to a bundle folder written by workload-extractor.

    `open` reads and checks the manifest, and checks every file it lists against its SHA-256. The
    readers then return the validated records of one step file each. Only files the manifest lists
    are read: a step that did not run, failed or was not requested reads as no rows (see `step`
    for why). Files are read on every call; nothing is cached.

        b = ExtractedWorkloadBundle.open("bundle/")
        for q in b.queries():
            ...
    """

    def __init__(self, path: Path, manifest: BundleManifest) -> None:
        self.path = path
        self.manifest = manifest

    @classmethod
    def open(cls, path: str | Path, *, verify: bool = True) -> ExtractedWorkloadBundle:
        """Open the bundle in `path`. With `verify` (the default) every listed file is hashed."""
        folder = Path(path)
        manifest_path = folder / "manifest.json"
        if not manifest_path.is_file():
            raise BundleError(f"{folder}: no manifest.json")
        try:
            raw = json.loads(manifest_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as e:
            raise BundleError(f"{manifest_path}: not JSON ({e})") from e
        fmt = raw.get("bundle_format") if isinstance(raw, dict) else None
        major = BUNDLE_FORMAT.split(".")[0]
        if not isinstance(fmt, str) or fmt.split(".")[0] != major:
            raise BundleError(f"{manifest_path}: bundle format {fmt!r}, this reader reads {major}.x")
        if fmt != BUNDLE_FORMAT:
            raise BundleError(f"{manifest_path}: bundle format {fmt} is newer than this reader ({BUNDLE_FORMAT})")
        manifest = BundleManifest.model_validate(raw)
        unknown = sorted(set(manifest.files) - set(STEP_FILES))
        if unknown:
            raise BundleError(f"{manifest_path}: lists files that are not bundle files: {unknown}")
        if verify:
            for name, digest in sorted(manifest.files.items()):
                file = folder / name
                if not file.is_file():
                    raise BundleError(f"{folder}: {name} is listed in the manifest but missing")
                if sha256(file) != digest:
                    raise BundleError(f"{folder}: {name} does not match its SHA-256 in the manifest")
        return cls(folder, manifest)

    @property
    def engine(self) -> str:
        return self.manifest.engine

    @property
    def dialect(self) -> str:
        """sqlglot dialect to parse the bundle's DDL and query text with."""
        return DIALECTS[self.manifest.engine]

    def step(self, name: str) -> StepResult | None:
        """The manifest's result for step `name` (e.g. "query_history"), None if it is not recorded."""
        return next((s for s in self.manifest.steps if s.name == name), None)

    def _read[R: Record](self, name: str, model: type[R]) -> list[R]:
        if name not in self.manifest.files:
            return []
        return read_rows(self.path / name, model)

    def context(self) -> Context | None:
        rows = self._read("context.json", Context)
        return rows[0] if rows else None

    def tables(self) -> list[TableEntry]:
        return self._read("tables.csv", TableEntry)

    def columns(self) -> list[ColumnEntry]:
        return self._read("columns.csv", ColumnEntry)

    def ddl(self) -> list[DdlRecord]:
        return self._read("ddl.jsonl", DdlRecord)

    def queries(self) -> list[QueryRecord]:
        return self._read("query_history.jsonl", QueryRecord)

    def table_stats(self) -> list[TableStat]:
        return self._read("table_stats.csv", TableStat)

    def column_stats(self) -> list[ColumnStat]:
        return self._read("column_stats.csv", ColumnStat)
