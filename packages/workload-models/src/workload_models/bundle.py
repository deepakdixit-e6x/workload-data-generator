"""Extraction bundle: what the extractor (or a planner adapter for manual exports) produces.

One bundle per extraction run: a manifest, the engine context, and record files (tables, DDL,
query history, optional table and column statistics). Records are source-neutral;
source-specific parsing happens before them, in the extractor or in a planner adapter.
"""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict

BUNDLE_FORMAT = "1.0"

Engine = Literal["duckdb", "snowflake", "databricks", "starburst-galaxy", "trino", "spark", "clickhouse"]


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class DdlRecord(Strict):
    """One CREATE TABLE / CREATE VIEW statement as the source engine reports it."""

    catalog: str | None = None
    schema_name: str | None = None
    object_name: str
    object_kind: Literal["table", "view", "materialized_view"]
    sql: str
    dialect: str


class QueryRecord(Strict):
    """One query from history (or one plain SQL statement: runs = 1, no metrics)."""

    query_id: str | None = None
    sql: str
    dialect: str
    session_catalog: str | None = None
    session_schema: str | None = None
    status: Literal["succeeded", "failed", "cancelled", "unknown"] = "unknown"
    runs: int = 1
    started_at: datetime | None = None
    duration_ms: int | None = None
    result_rows: int | None = None
    rows_scanned: int | None = None
    bytes_scanned: int | None = None
    text_truncated: bool = False
    literals_redacted: bool = False


StatSource = Literal["engine_statistics", "metadata", "computed", "computed_sample"]


class TableStat(Strict):
    """One table-level statistic (optional statistics mode)."""

    catalog: str | None = None
    schema_name: str | None = None
    table: str
    metric: Literal["row_count", "size_bytes", "file_count", "partition_count"]
    value: str  # exact textual value; numbers never as floats
    source: StatSource


class ColumnStat(Strict):
    """One column-level statistic. min/max/top_values/quantiles only with stats_values=True."""

    catalog: str | None = None
    schema_name: str | None = None
    table: str
    column: str
    metric: Literal["null_count", "distinct_count", "avg_length", "max_length", "min", "max", "top_values", "quantiles"]
    value: str  # top_values / quantiles: JSON text
    source: StatSource


class Context(Strict):
    """What the `context` step reports about the engine at extraction time."""

    server_time: datetime
    engine_version: str | None = None
    current_user: str | None = None
    current_role: str | None = None
    current_catalog: str | None = None
    current_schema: str | None = None


class StepResult(Strict):
    name: str
    status: Literal["ok", "skipped", "unavailable", "failed"]
    rows: int | None = None
    duration_ms: int | None = None
    error: str | None = None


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
    engine_version: str | None = None
    extractor_version: str
    template_version: str
    extraction_started_at: datetime
    extraction_finished_at: datetime
    target: str  # account / host / workspace, never credentials
    user: str | None = None
    role: str | None = None
    request: Request
    resolved_tables: int
    resolved_views: int
    steps: list[StepResult]
    literal_policy: Literal["no_values", "values"]
    files: dict[str, str]  # output file -> sha256
