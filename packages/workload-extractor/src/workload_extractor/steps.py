"""The extraction steps every engine provides, and their output contracts."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import TYPE_CHECKING, Literal

from workload_models.bundle import (
    ColumnEntry,
    ColumnStat,
    Context,
    DdlRecord,
    QueryRecord,
    Record,
    TableEntry,
    TableStat,
)

if TYPE_CHECKING:
    from .scope import TableRef


@dataclass(frozen=True)
class StepSpec:
    name: str
    output: str
    model: type[Record]
    stats: bool = False  # runs only in statistics mode


STEP_SPECS: tuple[StepSpec, ...] = (
    StepSpec("context", "context.json", Context),
    StepSpec("list_tables", "tables.csv", TableEntry),
    StepSpec("list_columns", "columns.csv", ColumnEntry),
    StepSpec("ddl", "ddl.jsonl", DdlRecord),
    StepSpec("query_history", "query_history.jsonl", QueryRecord),
    StepSpec("table_stats", "table_stats.csv", TableStat, stats=True),
    StepSpec("column_stats", "column_stats.csv", ColumnStat, stats=True),
)
SPEC_BY_NAME = {s.name: s for s in STEP_SPECS}

StepStatus = Literal["ready", "unavailable", "needs_discovery", "skipped"]

DEFAULT_HISTORY_DAYS = 30  # query history window when none is given


@dataclass(frozen=True)
class PerTable:
    """A step that is one statement per table (for example SHOW CREATE TABLE). The first cell of
    each statement's result is the step's value for that table."""

    items: tuple[tuple[TableRef, str], ...]


@dataclass(frozen=True)
class Step:
    """One extraction step: SQL to run (status `ready`) or why it does not run.

    A ready step has either `sql` (one query) or `per_table` (one statement per table)."""

    name: str
    output: str
    status: StepStatus
    sql: str | None = None
    note: str = ""
    per_table: tuple[tuple[TableRef, str], ...] = ()

    @property
    def per_table_dir(self) -> str:
        """Folder for per-table results in the script form: ddl.jsonl -> ddl/0001.sql, ..."""
        return self.output.split(".", 1)[0]


@dataclass(frozen=True)
class Options:
    stats: bool = False
    stats_values: bool = False
    stats_sample: Decimal | None = None  # percent, 0 < p <= 100
    stats_columns_include: tuple[str, ...] = ()
    stats_columns_exclude: tuple[str, ...] = ()
    window: tuple[str, str] | None = None  # UTC 'YYYY-MM-DD HH:MM:SS', start inclusive, end exclusive
