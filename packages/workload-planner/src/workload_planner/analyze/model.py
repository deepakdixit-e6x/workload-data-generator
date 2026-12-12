"""Core data model shared by the planner stages."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class Diagnostics:
    """Collects planner findings. Order of insertion is preserved (deterministic)."""

    items: list[dict[str, Any]] = field(default_factory=list)

    def add(self, level: str, code: str, message: str, **context: Any) -> None:
        entry: dict[str, Any] = {"level": level, "code": code, "message": message}
        if context:
            entry["context"] = context
        self.items.append(entry)

    def info(self, code: str, message: str, **context: Any) -> None:
        self.add("info", code, message, **context)

    def warn(self, code: str, message: str, **context: Any) -> None:
        self.add("warning", code, message, **context)

    def error(self, code: str, message: str, **context: Any) -> None:
        self.add("error", code, message, **context)

    @property
    def has_errors(self) -> bool:
        return any(i["level"] == "error" for i in self.items)


@dataclass
class Column:
    name: str
    type: dict[str, Any]  # canonical type, see types.py
    sql_type: str  # type text as sqlglot renders it, used for qualify()
    nullable: bool = True
    checks: list[str] = field(default_factory=list)
    default: str | None = None


@dataclass
class ForeignKeyDecl:
    columns: list[str]
    ref_table: str
    ref_columns: list[str] | None  # None: references the parent's primary key
    name: str | None = None


@dataclass
class Table:
    name: str
    qualified: str
    columns: list[Column]
    primary_key: list[str] | None = None
    primary_key_source: str | None = None  # "ddl" or "inferred"
    unique_keys: list[list[str]] = field(default_factory=list)
    foreign_keys: list[ForeignKeyDecl] = field(default_factory=list)
    partitioned_by: list[str] = field(default_factory=list)

    def column(self, name: str) -> Column | None:
        for c in self.columns:
            if c.name == name:
                return c
        return None

    def keys(self) -> list[list[str]]:
        """All declared or inferred unique keys, primary key first."""
        out: list[list[str]] = []
        if self.primary_key:
            out.append(list(self.primary_key))
        for k in self.unique_keys:
            if k not in out:
                out.append(list(k))
        return out

    def is_unique(self, cols: list[str]) -> bool:
        """True if some declared key is a subset of cols."""
        s = set(cols)
        return any(set(k) <= s for k in self.keys())


@dataclass
class Schema:
    tables: dict[str, Table] = field(default_factory=dict)  # DDL order

    def get(self, name: str) -> Table | None:
        return self.tables.get(name)
