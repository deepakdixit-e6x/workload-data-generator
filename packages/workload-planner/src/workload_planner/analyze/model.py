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
    ref_table: str  # as written; the parent's table key once resolved
    ref_columns: list[str] | None  # None: references the parent's primary key
    name: str | None = None
    ref_schema: str | None = None  # qualifiers as written in REFERENCES
    ref_catalog: str | None = None


@dataclass
class Table:
    """`name` is the table's key: its bare name, or as much of catalog.schema.name as tells it apart
    from tables of the same bare name in other schemas."""

    name: str
    qualified: str
    columns: list[Column]
    primary_key: list[str] | None = None
    primary_key_source: str | None = None  # "ddl" or "inferred"
    unique_keys: list[list[str]] = field(default_factory=list)
    foreign_keys: list[ForeignKeyDecl] = field(default_factory=list)
    partitioned_by: list[str] = field(default_factory=list)
    catalog: str | None = None  # where the table lives, when known
    schema: str | None = None
    bare: str = ""  # bare table name; set with the key

    @property
    def location(self) -> tuple[str | None, str | None]:
        return self.catalog, self.schema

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
class View:
    """A view: not generated, its query is put in place of each reference to it. Its body's names
    resolve where the view lives."""

    name: str  # as written: catalog.schema.name
    bare: str
    catalog: str | None
    schema: str | None
    body: Any  # sqlglot Query
    columns: list[str] | None = None  # CREATE VIEW v (a, b) AS ...


@dataclass
class Schema:
    tables: dict[str, Table] = field(default_factory=dict)  # by key, DDL order
    views: list[View] = field(default_factory=list)

    def resolve_view(
        self, name: str, schema: str | None = None, catalog: str | None = None, defaults: Location = (None, None)
    ) -> tuple[View | None, list[View]]:
        """Like `resolve`, for views."""
        return _resolve(self.views, name, schema, catalog, defaults)

    def get(self, name: str) -> Table | None:
        return self.tables.get(name)

    def resolve(
        self, name: str, schema: str | None = None, catalog: str | None = None, defaults: Location = (None, None)
    ) -> tuple[Table | None, list[Table]]:
        """The table a reference means: (table, []) when it is clear, (None, candidates) when
        several tables fit, (None, []) when none does.

        Qualifiers written in the reference must match where the table lives (a table whose
        location is unknown matches any). If several tables still fit, the default catalog and
        schema (the query's session, or the DDL statement's location) pick one. Names compare
        exactly, then without case.
        """
        return _resolve(list(self.tables.values()), name, schema, catalog, defaults)


def _resolve(objs: list, name: str, schema: str | None, catalog: str | None, defaults: Location) -> tuple[Any, list]:
    for fold in (False, True):
        f = (lambda x: x.lower()) if fold else (lambda x: x)
        same = [t for t in objs if f(t.bare or t.name) == f(name)]
        fit = [t for t in same if _fits(t, catalog, schema, f)]
        if len(fit) > 1:
            fit = [t for t in fit if _fits(t, catalog or defaults[0], schema or defaults[1], f, strict=True)] or fit
        if len(fit) == 1:
            return fit[0], []
        if fit:
            return None, fit
    return None, []


Location = tuple[str | None, str | None]  # (catalog, schema)


def _fits(t: Table, catalog: str | None, schema: str | None, f, strict: bool = False) -> bool:
    """Whether a table can be meant by these qualifiers. `strict`: an unknown location does not fit
    a given qualifier."""
    for have, want in ((t.catalog, catalog), (t.schema, schema)):
        if want is None:
            continue
        if have is None:
            if strict:
                return False
            continue
        if f(have) != f(want):
            return False
    return True
