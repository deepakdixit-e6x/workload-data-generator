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
    from .scope import SchemaRef, TableRef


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

# external: the engine gets the step without SQL (see External)
StepStatus = Literal["ready", "unavailable", "needs_discovery", "skipped", "external"]
# how a per-table statement's result becomes step rows (see PerTable)
PerTableResult = Literal["text", "rows"]

DEFAULT_HISTORY_DAYS = 30  # query history window when none is given


@dataclass(frozen=True)
class PerTable:
    """A step that is one statement per item: per table (SHOW CREATE TABLE, DESCRIBE TABLE) or, for
    engines that list tables only with commands, per schema (SHOW TABLES IN <schema>).

    `result` says how the results become the step's rows:
    - "text": the first cell of each result is the value for that table (Engine.per_table_row).
    - "rows": every result row, as {column name: value}, of every item goes to
      Engine.per_table_rows in one call, which returns the step's rows (any number per item).
    """

    items: tuple[tuple[TableRef | SchemaRef, str], ...]
    result: PerTableResult = "text"


@dataclass(frozen=True)
class External:
    """A step the engine gets without SQL (for example Spark history from the History Server REST
    API). run() calls Engine.run_external; the script form shows `note`; finalize() calls
    Engine.assemble_external on what the customer saved in the step's folder."""

    note: str


class SkipStep(Exception):
    """Raised by Engine.run_external when the step cannot run with what was given (for example no
    history server URL); the step is recorded as skipped with this message."""


@dataclass(frozen=True)
class Step:
    """One extraction step: SQL to run (status `ready`) or why it does not run.

    A ready step has either `sql` (one query) or `per_table` (one statement per table or schema).
    An external step has neither; `note` says how to get it by hand."""

    name: str
    output: str
    status: StepStatus
    sql: str | None = None
    note: str = ""
    per_table: tuple[tuple[TableRef | SchemaRef, str], ...] = ()
    per_table_result: PerTableResult = "text"

    @property
    def per_table_dir(self) -> str:
        """Folder for per-table results in the script form (ddl.jsonl -> ddl/0001.sql, ...), and for
        what the customer saves for an external step."""
        return self.output.split(".", 1)[0]

    def per_table_file(self, i: int) -> str:
        """Script form: the file for the i-th statement (1-based), relative to the bundle folder:
        its result text (.sql) or its result rows as JSON Lines (.jsonl)."""
        return f"{self.per_table_dir}/{i:04d}.{'sql' if self.per_table_result == 'text' else 'jsonl'}"


@dataclass(frozen=True)
class Options:
    stats: bool = False
    stats_values: bool = False
    stats_sample: Decimal | None = None  # percent, 0 < p <= 100
    stats_columns_include: tuple[str, ...] = ()
    stats_columns_exclude: tuple[str, ...] = ()
    window: tuple[str, str] | None = None  # UTC 'YYYY-MM-DD HH:MM:SS', start inclusive, end exclusive
