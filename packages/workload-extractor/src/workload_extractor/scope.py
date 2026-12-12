"""What to extract: explicit tables, or schemas plus include/exclude name patterns.

Names the customer types follow the engine's case rule (`NameCase`), applied here once:

- "upper": unquoted parts are upper-cased, quoted parts kept (Snowflake)
- "lower": every part is lower-cased, quoted or not (engines that store names in lower case)
- "exact": names kept as typed; patterns match case-sensitively (ClickHouse)
- "ignore": names kept as typed; the engine compares names and patterns ignoring case (DuckDB)

Names found by listing tables are the engine's stored names and are used as they are.
"""

from __future__ import annotations

from dataclasses import dataclass
from fnmatch import fnmatchcase
from typing import Literal

from sqlglot import exp

NameCase = Literal["upper", "lower", "exact", "ignore"]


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
    case: NameCase = "exact"

    @property
    def ignore_case(self) -> bool:
        """Whether name patterns (and, for "ignore", names) match regardless of case."""
        return self.case != "exact"


class ScopeError(ValueError):
    pass


def matches(name: str, pattern: str, case: NameCase) -> bool:
    """fnmatch-style match (* ? [...]) following the engine's case rule."""
    if case == "exact":
        return fnmatchcase(name, pattern)
    return fnmatchcase(name.lower(), pattern.lower())


def _name(part: exp.Expression | None, case: NameCase) -> str | None:
    if not isinstance(part, exp.Identifier) or not part.name:
        return None
    if case == "lower":
        return part.name.lower()
    if case == "upper" and not part.quoted:
        return part.name.upper()
    return part.name


def parse_table(text: str, dialect: str, case: NameCase = "exact") -> TableRef:
    """`catalog.schema.table`, `schema.table` or `table`, quoted as the dialect allows."""
    t = exp.to_table(text, dialect=dialect)
    name = _name(t.this, case)
    if not name:
        raise ScopeError(f"not a table name: {text!r}")
    return TableRef(_name(t.args.get("catalog"), case), _name(t.args.get("db"), case), name)


def parse_schema(text: str, dialect: str, case: NameCase = "exact") -> SchemaRef:
    """`catalog.schema`, `schema`, or `catalog.*` for every schema of a catalog."""
    text = text.strip()
    if text.endswith(".*"):
        t = exp.to_table(text[:-2], dialect=dialect)
        if not t.name or t.db:
            raise ScopeError(f"not a catalog: {text!r}")
        return SchemaRef(_name(t.this, case), None)
    t = exp.to_table(text, dialect=dialect)
    if t.catalog or not t.name:
        raise ScopeError(f"not a schema name: {text!r} (use catalog.schema, schema, or catalog.*)")
    return SchemaRef(_name(t.args.get("db"), case), _name(t.this, case))


def make_scope(
    dialect: str,
    tables: list[str] | None,
    schemas: list[str] | None,
    include: list[str] | tuple[str, ...] = (),
    exclude: list[str] | tuple[str, ...] = (),
    case: NameCase = "exact",
) -> Scope:
    if bool(tables) == bool(schemas):
        raise ScopeError("give either tables or schemas (exactly one of them)")
    return Scope(
        tables=tuple(sorted({parse_table(t, dialect, case) for t in tables or []}, key=TableRef.key)),
        schemas=tuple(
            sorted(
                {parse_schema(s, dialect, case) for s in schemas or []},
                key=lambda s: (s.catalog or "", s.schema or ""),
            )
        ),
        include=tuple(include),
        exclude=tuple(exclude),
        case=case,
    )
