"""What to extract: explicit tables, or schemas plus include/exclude name patterns."""

from __future__ import annotations

from dataclasses import dataclass

from sqlglot import exp


@dataclass(frozen=True)
class TableRef:
    catalog: str | None
    schema: str | None
    name: str
    kind: str = "table"

    def key(self) -> tuple[str, str, str]:
        return (self.catalog or "", self.schema or "", self.name)


@dataclass(frozen=True)
class SchemaRef:
    catalog: str | None
    schema: str | None  # None: the whole catalog


@dataclass(frozen=True)
class Scope:
    tables: tuple[TableRef, ...] = ()
    schemas: tuple[SchemaRef, ...] = ()
    include: tuple[str, ...] = ()
    exclude: tuple[str, ...] = ()


class ScopeError(ValueError):
    pass


def parse_table(text: str, dialect: str) -> TableRef:
    """`catalog.schema.table`, `schema.table` or `table`, quoted as the dialect allows."""
    t = exp.to_table(text, dialect=dialect)
    if not t.name:
        raise ScopeError(f"not a table name: {text!r}")
    return TableRef(t.catalog or None, t.db or None, t.name)


def parse_schema(text: str, dialect: str) -> SchemaRef:
    """`catalog.schema`, `schema`, or `catalog.*` for every schema of a catalog."""
    text = text.strip()
    if text.endswith(".*"):
        t = exp.to_table(text[:-2], dialect=dialect)
        if not t.name or t.db:
            raise ScopeError(f"not a catalog: {text!r}")
        return SchemaRef(t.name, None)
    t = exp.to_table(text, dialect=dialect)
    if t.catalog or not t.name:
        raise ScopeError(f"not a schema name: {text!r} (use catalog.schema, schema, or catalog.*)")
    return SchemaRef(t.db or None, t.name)


def make_scope(
    dialect: str,
    tables: list[str] | None,
    schemas: list[str] | None,
    include: list[str] | tuple[str, ...] = (),
    exclude: list[str] | tuple[str, ...] = (),
) -> Scope:
    if bool(tables) == bool(schemas):
        raise ScopeError("give either tables or schemas (exactly one of them)")
    return Scope(
        tables=tuple(sorted({parse_table(t, dialect) for t in tables or []}, key=TableRef.key)),
        schemas=tuple(
            sorted({parse_schema(s, dialect) for s in schemas or []}, key=lambda s: (s.catalog or "", s.schema or ""))
        ),
        include=tuple(include),
        exclude=tuple(exclude),
    )
