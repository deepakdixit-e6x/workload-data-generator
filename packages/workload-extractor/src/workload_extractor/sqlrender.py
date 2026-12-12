"""Safe SQL rendering: Jinja templates whose every printed value went through a Quoter.

- Identifiers are quoted and string values escaped by sqlglot for the engine's dialect.
- A template can only print `Sql` (made by Quoter or by engine code) or plain integers; printing
  any other value raises, so user input cannot reach SQL text unquoted.
- Every rendered statement must parse as exactly one read-only query.
"""

from __future__ import annotations

import hashlib
import re
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from pathlib import Path
from typing import TYPE_CHECKING

import jinja2
import sqlglot
from sqlglot import exp

if TYPE_CHECKING:
    from .scope import TableRef

SQL_DIR = Path(__file__).parent / "sql"


class Sql(str):
    """Text that is safe to place into SQL."""


class UnsafeTemplateValue(Exception):
    pass


class NotReadOnly(Exception):
    pass


class Quoter:
    def __init__(self, dialect: str):
        self.dialect = dialect

    def ident(self, name: str) -> Sql:
        return Sql(exp.to_identifier(name, quoted=True).sql(self.dialect))

    def table(self, ref: TableRef) -> Sql:
        parts = [p for p in (ref.catalog, ref.schema, ref.name) if p is not None]
        return Sql(".".join(self.ident(p) for p in parts))

    def lit(self, value: str | None) -> Sql:
        if value is None:
            return Sql("NULL")
        return Sql(exp.Literal.string(str(value)).sql(self.dialect))

    def num(self, value: int | Fraction | Decimal | str) -> Sql:
        """A non-negative decimal number, validated (no expressions, no exponents)."""
        try:
            d = Decimal(str(value)) if not isinstance(value, Fraction) else Decimal(value.numerator) / value.denominator
        except InvalidOperation as e:
            raise UnsafeTemplateValue(f"not a number: {value!r}") from e
        if not d.is_finite() or d < 0:
            raise UnsafeTemplateValue(f"not a non-negative finite number: {value!r}")
        return Sql(format(d.normalize(), "f"))


def _finalize(value: object) -> object:
    if isinstance(value, Sql):
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    raise UnsafeTemplateValue(
        f"template printed {type(value).__name__} {value!r}; use q.ident / q.lit / q.table / q.num"
    )


def environment(dirs: str | tuple[str, ...]) -> jinja2.Environment:
    """Templates from sql/<dir> for each dir, the first one found winning."""
    dirs = (dirs,) if isinstance(dirs, str) else dirs
    return jinja2.Environment(
        loader=jinja2.FileSystemLoader([SQL_DIR / d for d in dirs]),
        undefined=jinja2.StrictUndefined,
        finalize=_finalize,
        autoescape=False,
        trim_blocks=True,
        lstrip_blocks=True,
    )


_WRITES = tuple(
    getattr(exp, n)
    for n in ("Insert", "Update", "Delete", "Merge", "Create", "Drop", "Alter", "Copy", "Command", "Set", "Use")
    if hasattr(exp, n)
)


def check_read_only(sql: str, dialect: str) -> None:
    """Raise unless `sql` is exactly one query that cannot write anything."""
    try:
        stmts = [s for s in sqlglot.parse(sql, read=dialect) if s is not None]
    except sqlglot.errors.ParseError as e:
        raise NotReadOnly(f"rendered SQL does not parse: {str(e).splitlines()[0]}") from e
    if len(stmts) != 1 or not isinstance(stmts[0], exp.Query):
        raise NotReadOnly(f"rendered SQL must be one query, got {[type(s).__name__ for s in stmts]}")
    for node in stmts[0].walk():
        if isinstance(node, _WRITES):
            raise NotReadOnly(f"rendered SQL contains {type(node).__name__}")


_SHOW_CREATE = re.compile(r"SHOW CREATE (TABLE|VIEW|MATERIALIZED VIEW) (\S.*)", re.S)


def check_show_create(sql: str, dialect: str) -> None:
    """Raise unless `sql` is exactly SHOW CREATE TABLE|VIEW|MATERIALIZED VIEW <quoted name>.

    sqlglot parses SHOW statements as opaque commands, so they get this narrow check instead of
    check_read_only: the name must re-render to exactly the same text."""
    m = _SHOW_CREATE.fullmatch(sql)
    if not m:
        raise NotReadOnly(f"not a SHOW CREATE statement: {sql[:80]!r}")
    try:
        table = exp.to_table(m.group(2), dialect=dialect)
    except sqlglot.errors.ParseError as e:
        raise NotReadOnly(f"SHOW CREATE target does not parse: {m.group(2)[:80]!r}") from e
    if not all(isinstance(p, exp.Identifier) and p.quoted for p in table.parts) or table.sql(dialect) != m.group(2):
        raise NotReadOnly(f"SHOW CREATE target is not a quoted name: {m.group(2)[:80]!r}")


def template_version(dirs: str | tuple[str, ...]) -> str:
    """Hash of the templates an engine uses (the first of each name across its folders),
    recorded in every manifest."""
    dirs = (dirs,) if isinstance(dirs, str) else dirs
    chosen: dict[str, Path] = {}
    for d in dirs:
        for f in (SQL_DIR / d).glob("*.sql.j2"):
            chosen.setdefault(f.name, f)
    h = hashlib.sha256()
    for name in sorted(chosen):
        h.update(name.encode() + b"\0" + chosen[name].read_bytes() + b"\0")
    return h.hexdigest()[:12]
