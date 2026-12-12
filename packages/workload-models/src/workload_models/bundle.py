"""Extraction bundle: what the extractor (or a planner adapter for manual exports) produces.

One bundle per extraction: a manifest, the engine context, and one file per step (tables,
columns, DDL, query history, optional table and column statistics). Each step file has the same
columns for every engine; the models below define them. Field order is file column order.

Every value in step files is text (or null), so CSV and JSON written by the engine itself (option
2, generated script) and by the library (option 3) carry identical content. Exact numbers are
decimal integers or "p/q" fractions, never floats.
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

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
