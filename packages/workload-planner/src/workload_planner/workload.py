"""Workload: the planner's one input. DDL texts and query texts in one SQL dialect.

Built from plain SQL files (`from_sql`) or from a bundle written by workload-extractor
(`from_bundle`), where the queries come from the query history, with any plain SQL added to them.
This module reads sources and maps fields; it does not look inside the SQL. Statements from the
history that are not queries, or read no table of the schema, are dropped later, during planning.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from .adapters.plain_sql import read_sql_paths

if TYPE_CHECKING:
    from workload_models.bundle import ExtractedWorkloadBundle

HISTORY_PREFIX = "history/"

# query history statuses that count as queries the workload ran
_KEPT_STATUS = ("succeeded", "unknown")


OBSERVED_METRICS = ("result_rows", "rows_scanned", "bytes_scanned", "duration_ms")


@dataclass(frozen=True)
class Observed:
    """One execution metric over the runs that reported it, as the engine recorded it."""

    metric: str  # one of OBSERVED_METRICS
    count: int  # runs that reported the metric
    min: int
    max: int
    total: int

    def merge(self, other: Observed) -> Observed:
        return Observed(
            self.metric,
            self.count + other.count,
            min(self.min, other.min),
            max(self.max, other.max),
            self.total + other.total,
        )


@dataclass(frozen=True)
class Query:
    """One query text. A text may hold several statements (a .sql file); each becomes its own query.

    `runs` is how often the history recorded this exact text in this session catalog and schema
    (1 for plain SQL); planning weighs the query's literals by it. `observed` summarizes what the
    engine reported for those runs (result rows, rows and bytes scanned, duration).
    """

    id: str
    sql: str
    runs: int = 1
    session_catalog: str | None = None
    session_schema: str | None = None
    from_history: bool = False
    observed: tuple[Observed, ...] = ()


@dataclass(frozen=True)
class TableCount:
    """A table's row count as the engine's statistics report it (bundle table_stats)."""

    catalog: str | None
    schema: str | None
    table: str
    rows: int


@dataclass(frozen=True)
class Workload:
    dialect: str  # sqlglot dialect of every DDL and query text
    ddl: tuple[tuple[str, str], ...]  # (source name, text)
    queries: tuple[Query, ...] = ()
    # what reading the sources left out, for the plan's diagnostics: (code, message)
    notes: tuple[tuple[str, str], ...] = field(default=())
    # (source name, catalog, schema): where a DDL source's tables live, when known apart from its
    # text. A bundle knows it for every statement; in plain SQL only the text can say.
    ddl_locations: tuple[tuple[str, str | None, str | None], ...] = field(default=())
    # row counts from the bundle's table statistics (absent unless statistics were extracted)
    table_counts: tuple[TableCount, ...] = field(default=())
    # column statistics from the bundle: (catalog, schema, table, column, metric, value text)
    column_stats: tuple[tuple[str | None, str | None, str, str, str, str], ...] = field(default=())
    stats_values: bool = False  # the bundle holds value-bearing statistics (literal_policy "values")

    def sessions(self) -> dict[str, tuple[str | None, str | None]]:
        """(session catalog, session schema) per query id, for queries that recorded one."""
        return {
            q.id: (q.session_catalog, q.session_schema) for q in self.queries if q.session_catalog or q.session_schema
        }

    @classmethod
    def from_sql(cls, dialect: str, ddl: Sequence[str | Path], queries: Sequence[str | Path] = ()) -> Workload:
        """DDL and queries from .sql files, or directories of them (read in name order)."""
        return cls(dialect, tuple(read_sql_paths(_paths(ddl))), tuple(_sql_queries(queries)))

    @classmethod
    def from_bundle(cls, bundle: ExtractedWorkloadBundle, extra_queries: Sequence[str | Path] = ()) -> Workload:
        """DDL from the bundle's ddl.jsonl; queries from its query history, plus the queries in
        `extra_queries` (.sql files or directories, in the bundle's dialect).

        Failed and cancelled queries are left out. Repeats of the same text in the same session
        catalog and schema become one query with a run count.
        """
        records = bundle.ddl()
        names = [f"ddl.jsonl/{'.'.join(p for p in (d.catalog, d.schema_name, d.name) if p)}" for d in records]
        ddl = tuple((n, d.sql) for n, d in zip(names, records, strict=True))
        where = tuple((n, d.catalog, d.schema_name) for n, d in zip(names, records, strict=True))
        notes: list[tuple[str, str]] = []
        history = bundle.step("query_history")
        if history is None or history.status != "ok":
            why = f"{history.status}: {history.note}" if history and history.note else (history and history.status)
            notes.append(("workload.no_history", f"the bundle has no query history ({why or 'not recorded'})"))
        queries, dropped = _history_queries(bundle.queries())
        for status, n in sorted(dropped.items()):
            notes.append(("workload.history_status", f"{n} {status} queries in the history left out"))
        counts = tuple(
            TableCount(t.catalog, t.schema_name, t.table, int(t.value))
            for t in bundle.table_stats()
            if t.metric == "row_count" and _int(t.value) is not None and int(t.value) >= 0
        )
        column_stats = tuple(
            (c.catalog, c.schema_name, c.table, c.column, c.metric, c.value) for c in bundle.column_stats()
        )
        return cls(
            bundle.dialect,
            ddl,
            tuple(queries) + tuple(_sql_queries(extra_queries)),
            tuple(notes),
            where,
            counts,
            column_stats,
            bundle.manifest.literal_policy == "values",
        )


def _paths(paths: Iterable[str | Path]) -> list[str]:
    return [str(p) for p in paths]


def _sql_queries(paths: Sequence[str | Path]) -> list[Query]:
    return [Query(name, text) for name, text in read_sql_paths(_paths(paths))]


def _history_queries(records: Iterable) -> tuple[list[Query], dict[str, int]]:
    """Kept history records, one Query per (text, session catalog, session schema), in id order."""
    groups: dict[tuple[str, str | None, str | None], list] = {}
    dropped: dict[str, int] = {}
    for r in records:
        if r.status not in _KEPT_STATUS:
            dropped[r.status] = dropped.get(r.status, 0) + 1
            continue
        groups.setdefault((r.sql, r.session_catalog, r.session_schema), []).append(r)
    out = []
    for (sql, cat, sch), runs in groups.items():
        known = sorted(r.query_id for r in runs if r.query_id)
        if known:
            qid = known[0]
        else:  # the engine gave no id: name it after what makes the group
            key = "\x00".join((sql, cat or "", sch or ""))
            qid = hashlib.sha256(key.encode()).hexdigest()[:16]
        out.append(Query(HISTORY_PREFIX + qid, sql, len(runs), cat, sch, True, _observed(runs)))
    out.sort(key=lambda q: q.id)
    return out, dropped


def _observed(runs: list) -> tuple[Observed, ...]:
    """Count, min, max and total per metric, over the runs that reported a whole number for it."""
    out = []
    for metric in OBSERVED_METRICS:
        values = [v for v in (_int(getattr(r, metric)) for r in runs) if v is not None]
        if values:
            out.append(Observed(metric, len(values), min(values), max(values), sum(values)))
    return tuple(out)


def _int(text: str | None) -> int | None:
    if text is None or not text.strip().lstrip("-").isdigit():
        return None
    return int(text)
