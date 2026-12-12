"""Interface every engine extractor implements."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import datetime
from typing import Protocol

from workload_models.bundle import DdlRecord, QueryRecord, StatsRecord


class Extractor(Protocol):
    engine: str

    def list_tables(self, scope: list[str]) -> Iterator[tuple[str | None, str | None, str]]:
        """(catalog, schema, name) of every table and view in scope."""

    def ddl(self, scope: list[str]) -> Iterator[DdlRecord]:
        """CREATE statements, in this engine's dialect."""

    def history(self, scope: list[str], start: datetime, end: datetime) -> Iterator[QueryRecord]:
        """Queries run in [start, end) that touch the scope, with execution details."""

    def stats(self, scope: list[str], keep_literals: bool) -> Iterator[StatsRecord]:
        """Table and column statistics (phase 2)."""
