"""Workload analysis: resolve every predicate and join to base-table columns.

Each query becomes a QueryAnalysis holding:
- table instances (one per base-table alias per scope),
- equalities between instance columns (joins, semi-joins, correlations),
- single-column predicates usable for witness rows,
- literal observations for the literal registry,
- column usage (grouped, aggregated, filtered, joined, cast),
- notes on anything only approximated.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from fractions import Fraction
from typing import Any

from sqlglot import exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import Scope, traverse_scope

from ..normalize.constfold import NULL, NotConst, coerce, evaluate
from .model import Diagnostics, Location, Schema


@dataclass(frozen=True)
class Cell:
    inst: int
    col: str


@dataclass
class Instance:
    id: int
    table: str
    alias: str
    scope: int
    negated: bool


# A step into a nested value: ("field", name) of a struct, ("index", i) of a list (0-based),
# ("key", k) of a map, or ("any", g): some element of a list (or entry value of a map), the same
# one for every predicate of group g (array_contains, exists(list, x -> ...), x = ANY(list),
# map_contains_value). ("all", None): every element (forall); ("every", None): every element, for
# negations (NOT array_contains, NOT exists), whose literals are values the data should avoid.
Step = tuple[str, Any]


@dataclass
class Pred:
    cell: Cell
    op: str  # eq ne lt le gt ge in like not_like is_null not_null prefix prefix_in year_in size present
    value: Any = None
    # where inside a nested column the predicate applies; () is the column itself. "size" (value:
    # (comparison op, n)) applies to a list or map, "present" to a map entry (its key exists).
    path: tuple[Step, ...] = ()


@dataclass
class QueryAnalysis:
    id: str
    source: str
    sql: str
    template: str
    ok: bool = True
    instances: list[Instance] = field(default_factory=list)
    equalities: list[tuple[Cell, Cell]] = field(default_factory=list)
    join_pairs: list[tuple[str, str, str, str]] = field(default_factory=list)
    preds: list[Pred] = field(default_factory=list)
    col_cmps: list[tuple[Cell, str, Cell]] = field(default_factory=list)  # a op b between columns
    # OR conditions of the WHERE, for the result-size solver: per OR, the predicates of each branch
    # (None: a branch that is not a conjunction of single-column filters); `or_first` holds the
    # indices in `preds` of the first branches' predicates, which witness rows also use
    or_groups: list[list[list[Pred]] | None] = field(default_factory=list)
    or_first: set[int] = field(default_factory=set)
    literals: list[tuple[str, str, str, Any]] = field(default_factory=list)
    # literals of filters inside nested columns: (table, column, node path, op, value); the node
    # path names a node of the column's generator ("element", "map_key", "map_value", "field", f)
    nested_literals: list[tuple[str, str, tuple[str, ...], str, Any]] = field(default_factory=list)
    usage: set[tuple[str, str, str]] = field(default_factory=set)
    notes: list[str] = field(default_factory=list)
    ambiguous: bool = False  # a table reference fits several tables
    runs: int = 1  # how often the query ran (query history); weighs its literals
    full_scan: bool = False  # reads every row of one table: no filter, join, limit or sample
    row_query: bool = False  # returns its filtered, inner-joined rows: result rows = qualifying rows
    views: list[str] = field(default_factory=list)  # views inlined, in order of first use

    def note(self, text: str) -> None:
        if text not in self.notes:
            self.notes.append(text)

    def instance(self, inst_id: int) -> Instance:
        return self.instances[inst_id]

    @property
    def tables(self) -> list[str]:
        return sorted({i.table for i in self.instances})


OR_NOTE = "OR: witness rows satisfy the first branch"
_CMP = {exp.EQ: "eq", exp.NEQ: "ne", exp.LT: "lt", exp.LTE: "le", exp.GT: "gt", exp.GTE: "ge"}
_FLIP = {"eq": "eq", "ne": "ne", "lt": "gt", "le": "ge", "gt": "lt", "ge": "le"}


def template_id(stmt: exp.Expression, dialect: str) -> str:
    t = stmt.copy()
    for lit in list(t.find_all(exp.Literal)):
        lit.replace(exp.Placeholder())
    return hashlib.sha256(t.sql(dialect).encode()).hexdigest()[:16]


def inline_ctes(stmt: exp.Expression) -> exp.Expression:
    """Replace every reference to a (non-recursive) CTE with its body as a derived table, so each
    reference gets its own table instances and witness rows."""
    with_ = stmt.args.get("with_")
    if with_ is None or with_.args.get("recursive"):
        return stmt
    stmt = stmt.copy()
    with_ = stmt.args["with_"]
    bodies: dict[str, tuple[exp.Expression, exp.TableAlias]] = {}

    def replace_refs(node: exp.Expression) -> exp.Expression:
        for t in list(node.find_all(exp.Table)):
            if t.args.get("db") is None and t.name in bodies:
                body, cte_alias = bodies[t.name]
                alias = cte_alias.copy()
                alias.set("this", exp.to_identifier(t.alias_or_name))
                sub = exp.Subquery(this=body.copy(), alias=alias)
                if t is node:
                    return sub
                t.replace(sub)
        return node

    for cte in with_.expressions:
        body = replace_refs(cte.this.copy())
        bodies[cte.alias_or_name] = (body, cte.args["alias"])
    stmt.set("with_", None)
    return replace_refs(stmt)


class _Analyzer:
    def __init__(
        self,
        qa: QueryAnalysis,
        schema: Schema,
        scopes: list[Scope],
        index_offset: int = 0,
        negative_subscripts: bool = False,
    ):
        self.qa = qa
        # the dialect's first array index: sqlglot parses x[i] as x[i - index_offset]
        self.index_offset = index_offset
        # x[-k] is the k-th element from the end (DuckDB, ClickHouse); elsewhere it is NULL or an error
        self.negative_subscripts = negative_subscripts
        self.lambda_vars: dict[str, tuple[Cell, tuple[Step, ...], dict]] = {}
        # elements of unnested lists (UNNEST, LATERAL VIEW explode, ARRAY JOIN, FLATTEN): by
        # (source alias, column) and by column alone
        self.unnest_vars: dict[tuple[str, str], tuple[Cell, tuple[Step, ...], dict]] = {}
        self.unnest_bare: dict[str, tuple[Cell, tuple[Step, ...], dict]] = {}
        # position / key / path columns of unnested values (posexplode, WITH ORDINALITY, FLATTEN)
        self.unnest_meta: list[_UnnestSource] = []
        self.consumed: set[int] = set()  # conditions already used to bind an unnested element
        self.any_groups = 0
        self.capture: list[Pred] | None = None  # when set, predicates go here instead of qa.preds
        self.schema = schema
        self.scopes = scopes
        self.scope_index = {id(s): i for i, s in enumerate(scopes)}
        self.scope_by_expr = {id(s.expression): s for s in scopes}
        self.inst_by_key: dict[tuple[int, str], int] = {}
        self.negated = {id(s): self._is_negated(s) for s in scopes}

    # ---- structure -----------------------------------------------------------------
    def _is_negated(self, scope: Scope) -> bool:
        s = scope
        while s is not None and s.parent is not None:
            stop = s.parent.expression
            p = s.expression.parent
            while p is not None and p is not stop:
                if isinstance(p, exp.Not):
                    return True
                p = p.parent
            s = s.parent
        return False

    def build_instances(self) -> None:
        for s in self.scopes:
            idx = self.scope_index[id(s)]
            for alias, src in s.sources.items():
                if isinstance(src, exp.Table) and src.name in self.schema.tables:
                    iid = len(self.qa.instances)
                    self.qa.instances.append(Instance(iid, src.name, alias, idx, self.negated[id(s)]))
                    self.inst_by_key[(idx, alias)] = iid
                elif isinstance(src, exp.Table) and src.name not in self.schema.tables:
                    self.qa.note(f"unknown table {src.name}")

    def resolve(self, scope: Scope, col: exp.Column, depth: int = 0) -> Cell | None:
        if depth > 16:
            return None
        alias = col.table
        s = scope
        src = None
        while s is not None:
            if alias in s.sources:
                src = s.sources[alias]
                break
            s = s.parent
        if src is None:
            return None
        if isinstance(src, exp.Table):
            iid = self.inst_by_key.get((self.scope_index.get(id(s), -1), alias))
            if iid is None:
                return None
            table = self.schema.tables[self.qa.instances[iid].table]
            return Cell(iid, col.name) if table.column(col.name) is not None else None
        if isinstance(src, Scope):
            inner = src
            node = inner.expression
            if isinstance(node, exp.SetOperation):
                while isinstance(node, exp.SetOperation):
                    node = node.this
                inner = self.scope_by_expr.get(id(node))
                if inner is None:
                    return None
                self.qa.note("set operation: first branch used to resolve derived columns")
            sel = inner.expression
            if not isinstance(sel, exp.Select):
                return None
            for proj in sel.expressions:
                if proj.alias_or_name == col.name:
                    target = proj.this if isinstance(proj, exp.Alias) else proj
                    if isinstance(target, exp.Column):
                        return self.resolve(inner, target, depth + 1)
                    return None
        return None

    # ---- operands --------------------------------------------------------------------
    def operand(self, scope: Scope, node: exp.Expression):
        """('cell', Cell, transform) | ('const', value) | None"""
        while isinstance(node, exp.Paren):
            node = node.this
        nested = self.nested_operand(scope, node)
        if nested is not None:
            return nested
        if isinstance(node, exp.Column):
            c = self.resolve(scope, node)
            return ("cell", c, None) if c else None
        if isinstance(node, (exp.Cast, exp.TryCast)) and isinstance(node.this, exp.Column):
            c = self.resolve(scope, node.this)
            if c:
                self.use(c, f"cast:{node.to.sql()}")
                return ("cell", c, None)
            return None
        if isinstance(node, exp.Substring) and isinstance(node.this, exp.Column):
            start, length = node.args.get("start"), node.args.get("length")
            try:
                if start is not None and evaluate(start) == 1 and length is not None:
                    c = self.resolve(scope, node.this)
                    return ("cell", c, ("prefix", int(evaluate(length)))) if c else None
            except NotConst:
                return None
            return None
        if (
            isinstance(node, exp.Extract)
            and isinstance(node.expression, exp.Column)
            and node.this.name.upper() == "YEAR"
        ):
            c = self.resolve(scope, node.expression)
            return ("cell", c, ("year",)) if c else None
        if isinstance(node, exp.Year) and isinstance(node.this, exp.Column):
            c = self.resolve(scope, node.this)
            return ("cell", c, ("year",)) if c else None
        try:
            return ("const", evaluate(node))
        except NotConst:
            return None

    # ---- nested values ---------------------------------------------------------------
    def nested_operand(self, scope: Scope, node: exp.Expression):
        """A value inside a nested column, ('cell', cell, ('path', steps, leaf type)), or the size
        of a list or map, ('cell', cell, ('size', steps)). None if the node is neither."""
        if isinstance(node, (exp.Cast, exp.TryCast)):  # info:city::string
            inner = self.nested_operand(scope, node.this)
            if inner is not None and inner[2][0] == "path":
                return inner
            return None
        if isinstance(node, (exp.ArraySize, exp.Length)):  # size(x), cardinality(x), len(x)
            target = self.path_of(scope, node.this)
            if target is not None and target[2]["kind"] in ("list", "map"):
                return ("cell", target[0], ("size", target[1]))
            return None
        if not isinstance(node, (exp.Dot, exp.Bracket, exp.StructExtract, exp.JSONExtract, exp.Anonymous)):
            if not (isinstance(node, (exp.Column, exp.Identifier)) and node.name in self.lambda_vars):
                if not (isinstance(node, exp.Column) and self.unnested(node) is not None):
                    return None
        target = self.path_of(scope, node)
        if target is None or not target[1]:
            return None
        return ("cell", target[0], ("path", target[1], target[2]))

    def path_of(self, scope: Scope, node: exp.Expression) -> tuple[Cell, tuple[Step, ...], dict] | None:
        """(cell, steps, type at the end of the steps) of a nested column or a value inside one."""
        while isinstance(node, exp.Paren):
            node = node.this
        if isinstance(node, exp.Column) and self.unnested(node) is not None:
            return self.unnested(node)
        if isinstance(node, (exp.Column, exp.Identifier)):
            table = node.table if isinstance(node, exp.Column) else ""
            if not table and node.name in self.lambda_vars:
                return self.lambda_vars[node.name]
            if table in self.lambda_vars and isinstance(node, exp.Column):  # x.field in a lambda
                base = self.lambda_vars[table]
                return self.step(base, ("field", node.name))
            if not isinstance(node, exp.Column):
                return None
            c = self.resolve(scope, node)
            if c is None:
                return None
            t = self.coltype(c)
            return (c, (), t) if t["kind"] in ("list", "map", "struct") else None
        if isinstance(node, exp.Dot) and isinstance(node.expression, exp.Identifier):
            base = self.path_of(scope, node.this)
            return self.step(base, ("field", node.expression.name)) if base else None
        if isinstance(node, exp.StructExtract):
            base = self.path_of(scope, node.this)
            name = node.expression
            if base and isinstance(name, exp.Literal) and name.is_string:
                return self.step(base, ("field", name.this))
            return None
        if isinstance(node, exp.Anonymous) and node.name.lower() == "map_extract_value" and len(node.expressions) == 2:
            return self.map_entry(scope, node.expressions[0], node.expressions[1])  # DuckDB m[k]
        if isinstance(node, exp.Anonymous) and node.name.lower() == "tupleelement" and len(node.expressions) == 2:
            base = self.path_of(scope, node.expressions[0])
            arg = node.expressions[1]
            if base is None or base[2]["kind"] != "struct" or not isinstance(arg, exp.Literal):
                return None
            if arg.is_string:
                return self.step(base, ("field", arg.this))
            i = int(arg.this) - 1  # ClickHouse tuple positions start at 1
            fields = base[2]["fields"]
            return self.step(base, ("field", fields[i]["name"])) if 0 <= i < len(fields) else None
        if isinstance(node, exp.Bracket) and len(node.expressions) == 1:
            inner = node.this
            if (
                isinstance(inner, exp.Anonymous)
                and inner.name.lower() in ("map_extract", "element_at")
                and len(inner.expressions) == 2
            ):  # DuckDB map_extract(m, k)[1]: the one-element list of m's value at k
                try:
                    first = evaluate(node.expressions[0]) + self.index_offset == 1
                except (NotConst, TypeError):
                    first = False
                return self.map_entry(scope, inner.expressions[0], inner.expressions[1]) if first else None
            base = self.path_of(scope, node.this)
            if base is None:
                return None
            try:
                v = evaluate(node.expressions[0])
            except NotConst:
                self.qa.note(f"non-constant subscript: {node.sql()[:80]}")
                return None
            kind = base[2]["kind"]
            offset = node.args.get("offset")
            if kind == "struct" and isinstance(v, str):
                return self.step(base, ("field", v))
            if kind == "list" and isinstance(v, (int, Fraction)) and not isinstance(v, bool):
                # element_at keeps the written index and records its base; a subscript was moved
                # to base 0 by the parser
                i = int(v) - (int(offset) if offset is not None else 0)
                # the index as written: element_at keeps it, a subscript was moved by the base
                written = int(v) if offset is not None else int(v) + self.index_offset
                if v == int(v) and written < 0 and (offset is not None or self.negative_subscripts):
                    return self.step(base, ("index_end", -written))  # -1: the last element
                if v != int(v) or i < 0:
                    self.qa.note(f"list subscript not used for witnesses: {node.sql()[:80]}")
                    return None
                return self.step(base, ("index", i))
            if kind == "map":
                if offset is None and isinstance(v, int) and not isinstance(v, bool):
                    v += self.index_offset  # the parser took the key for a list index
                return self.step(base, ("key", v))
            return None
        if isinstance(node, exp.JSONExtract) and isinstance(node.expression, exp.JSONPath):
            cur = self.path_of(scope, node.this)
            for part in node.expression.expressions:
                if cur is None:
                    return None
                if isinstance(part, exp.JSONPathRoot):
                    continue
                if isinstance(part, exp.JSONPathKey):
                    k = part.this
                    cur = self.step(cur, ("key", k) if cur[2]["kind"] == "map" else ("field", k))
                elif isinstance(part, exp.JSONPathSubscript) and isinstance(part.this, int):
                    cur = self.step(cur, ("index", part.this) if cur[2]["kind"] == "list" else ("key", part.this))
                else:
                    return None
            return cur
        return None

    def step(self, base: tuple[Cell, tuple[Step, ...], dict], s: Step) -> tuple[Cell, tuple[Step, ...], dict] | None:
        """One step further into a nested value, checked against its type."""
        cell, steps, t = base
        kind = t["kind"]
        if s[0] == "field" and kind == "struct":
            fields = t["fields"]
            f = next((f for f in fields if f["name"] == s[1]), None)
            if f is None:  # names compare exactly, then case-folded
                f = next((f for f in fields if f["name"].casefold() == str(s[1]).casefold()), None)
            return (cell, (*steps, ("field", f["name"])), f["type"]) if f else None
        if s[0] in ("index", "index_end", "any", "all", "every") and kind == "list":
            return (cell, (*steps, s), t["element"])
        if s[0] == "any" and kind == "map":
            return (cell, (*steps, s), t["value"])
        if s[0] == "key" and kind == "map":
            try:
                k = coerce(s[1], t["key"])
            except NotConst:
                return None
            return (cell, (*steps, ("key", k)), t["value"])
        return None

    def nested_pred(self, witness: bool, cell: Cell, op: str, value: Any, steps: tuple, leaf: dict | None) -> None:
        """A predicate inside a nested column: its literal is coerced to the type it is compared
        with, and recorded for the generator node it applies to (map keys on the path too)."""
        self.use(cell, "filtered")
        if leaf is not None and op not in ("is_null", "not_null", "like", "not_like", "prefix", "prefix_in", "year_in"):
            try:
                value = [coerce(v, leaf) for v in value] if op == "in" else coerce(value, leaf)
            except NotConst as e:
                self.qa.note(f"literal {value!r} not coercible to a nested field: {e}")
                return
            if value is NULL:
                return
        self.nested_literal(cell, op, value, steps)
        self.pred(witness, cell, op, value, steps)

    _NESTED_VALUE_OPS = ("eq", "in", "ne", "like", "prefix", "prefix_in")

    def nested_literal(self, cell: Cell, op: str, value: Any, steps: tuple) -> None:
        """Record the literals of a nested predicate per generator node: the compared value (eq,
        in, ne, LIKE patterns, prefixes) at the node the steps end on, and the key of every map
        entry on the way. Nothing under NOT array_contains / NOT map_contains_key ("every",
        "absent"): those literals are values the data should avoid."""
        if any(s[0] in ("every", "absent") for s in steps):
            return
        t, c = self.tc(cell)
        typ = self.coltype(cell)
        path: list[str] = []
        lits = self.qa.nested_literals
        for s in steps:
            kind = typ["kind"]
            if s[0] == "field" and kind == "struct":
                path += ["field", s[1]]
                typ = next(f["type"] for f in typ["fields"] if f["name"] == s[1])
            elif s[0] in ("index", "index_end", "any", "all") and kind == "list":
                path.append("element")
                typ = typ["element"]
            elif s[0] == "any" and kind == "map":
                path.append("map_value")
                typ = typ["value"]
            elif s[0] == "key" and kind == "map":
                if s[1] is not NULL:
                    lits.append((t, c, (*path, "map_key"), "eq", s[1]))
                path.append("map_value")
                typ = typ["value"]
            else:
                return
        if op not in self._NESTED_VALUE_OPS or typ["kind"] in ("list", "map", "struct"):
            return
        if op in ("eq", "ne"):
            lits.append((t, c, tuple(path), op, value))
        elif op == "in":
            lits.extend((t, c, tuple(path), "in", v) for v in value if v is not NULL)
        elif typ["kind"] == "string" and isinstance(value, str) and op in ("like", "prefix"):
            lits.append((t, c, tuple(path), op, value))
        elif typ["kind"] == "string" and op == "prefix_in":
            lits.extend((t, c, tuple(path), "prefix", v) for v in value if isinstance(v, str))

    def handle_contains(self, scope: Scope, c: exp.Expression, witness: bool) -> bool:
        """array_contains / has / list_contains, map_contains_key and exists(list, x -> ...)."""
        if isinstance(c, exp.ArrayContains):
            target = self.path_of(scope, c.this)
            val = c.expression
            while isinstance(val, (exp.Cast, exp.TryCast)) and val.to.this == exp.DataType.Type.VARIANT:
                val = val.this  # Snowflake: ARRAY_CONTAINS(5::variant, a)
            try:
                v = evaluate(val)
            except NotConst:
                v = None
            if target is None or target[2]["kind"] != "list" or v is None or v is NULL:
                return False
            g = self.new_any_group()
            self.nested_pred(witness, target[0], "eq", v, (*target[1], ("any", g)), target[2]["element"])
            return True
        mck = _map_contains_key(c)
        if mck is not None:
            entry = self.map_entry(scope, *mck)
            if entry is None:
                return False
            self.nested_pred(witness, entry[0], "present", None, entry[1], None)
            return True
        if isinstance(c, exp.Anonymous) and len(c.expressions) in (2, 3):
            name, args = c.name.lower(), c.expressions
            if name == "map_contains_value" and len(args) == 2:  # DuckDB: some entry has value v
                target = self.path_of(scope, args[0])
                try:
                    v = evaluate(args[1])
                except NotConst:
                    return False
                if target is None or target[2]["kind"] != "map" or v is NULL:
                    return False
                g = self.new_any_group()
                self.nested_pred(witness, target[0], "eq", v, (*target[1], ("any", g)), target[2]["value"])
                return True
            if name == "map_contains_entry" and len(args) == 3:  # DuckDB: m[k] = v
                entry = self.map_entry(scope, args[0], args[1])
                try:
                    v = evaluate(args[2])
                except NotConst:
                    return False
                if entry is None or v is NULL:
                    return False
                self.nested_pred(witness, entry[0], "eq", v, entry[1], entry[2])
                return True
        q = _quantifier(c)
        if q is None:
            return False
        kind, lst, lam = q
        target = self.path_of(scope, lst)
        if target is None or target[2]["kind"] != "list" or len(lam.expressions) != 1:
            return False
        if kind == "exists":
            elem = self.step(target, ("any", self.new_any_group()))
            self.in_lambda(lam, elem, lambda: self.handle(scope, lam.this, witness))
            return True
        if kind == "all":  # every element satisfies the body
            self.nested_pred(witness, target[0], "not_null", None, target[1], None)
            elem = self.step(target, ("all", None))
            self.in_lambda(lam, elem, lambda: self.handle(scope, lam.this, witness))
            return True
        return self.quantified_not(scope, "exists", target, lam, witness)  # none_match

    def in_lambda(self, lam: exp.Lambda, elem: tuple, fn: Callable[[], None]) -> None:
        """Run fn with the lambda's parameter bound to `elem`."""
        name = lam.expressions[0].name
        saved = self.lambda_vars.get(name)
        self.lambda_vars[name] = elem
        try:
            fn()
        finally:
            if saved is None:
                del self.lambda_vars[name]
            else:
                self.lambda_vars[name] = saved

    def quantified_not(self, scope: Scope, kind: str, target: tuple, lam: exp.Lambda, witness: bool) -> bool:
        """NOT exists(x, e -> c): a non-null list whose elements are non-null and all fail c;
        NOT forall(x, e -> c): one element fails c. Only a body of one condition is negated."""
        parts = self.conjuncts(lam.this)
        if len(parts) != 1 or len(lam.expressions) != 1 or isinstance(parts[0], exp.Or):
            return False
        if kind == "exists":
            every = (*target[1], ("every", None))
            self.nested_pred(witness, target[0], "not_null", None, target[1], None)
            self.nested_pred(witness, target[0], "not_null", None, every, None)
            elem = (target[0], every, target[2]["element"])
        else:
            elem = self.step(target, ("any", self.new_any_group()))
        self.in_lambda(lam, elem, lambda: self.handle_not(scope, parts[0], witness))
        return True

    def map_entry(self, scope: Scope, m: exp.Expression, key: exp.Expression) -> tuple | None:
        """The value of map `m` at constant key `key`, as a path; None if either is not usable."""
        target = self.path_of(scope, m)
        try:
            k = evaluate(key)
        except NotConst:
            return None
        if target is None or target[2]["kind"] != "map" or k is NULL:
            return None
        return self.step(target, ("key", k))

    def unnested(self, col: exp.Column) -> tuple[Cell, tuple[Step, ...], dict] | None:
        """The list element an unnested column stands for (u.s, s), or a struct field of one
        (t.it.qty, it.qty); None for other columns."""
        name, table, db = col.name.lower(), col.table.lower(), (col.args.get("db") and col.db.lower()) or ""
        if (table, name) in self.unnest_vars:
            return self.unnest_vars[(table, name)]
        if not table and name in self.unnest_bare:
            return self.unnest_bare[name]
        base = self.unnest_vars.get((db, table)) if db else self.unnest_bare.get(table) if table else None
        if base is not None and base[2]["kind"] == "struct":
            return self.step(base, ("field", col.name))
        return None

    def bind_unnests(self, scope: Scope, sel: exp.Select) -> None:
        """Bind the columns of unnested lists in a SELECT's FROM to an element of the list: UNNEST(x)
        AS u(s) [WITH ORDINALITY], LATERAL VIEW [pos]explode(x) t AS [pos,] s, ARRAY JOIN x AS s,
        LATERAL FLATTEN(input => x) f (VALUE, and INDEX, KEY, PATH; also of a map). A filter on
        the element column then needs one element that satisfies it; position = k, key = 'k' or
        path = '[k]' in the WHERE pin which element (see bind_positions)."""
        sources: list[_UnnestSource] = []
        for lat in sel.args.get("laterals") or []:
            sources.extend(self._lateral(lat))
        for j in sel.args.get("joins") or []:
            src = j.this
            if (j.args.get("kind") or "").upper() == "ARRAY":  # ClickHouse ARRAY JOIN x [AS s]
                if isinstance(src, exp.Alias):
                    sources.append(_UnnestSource(src.this, "", src.alias))
                elif isinstance(src, exp.Column):
                    sources.append(_UnnestSource(src, "", src.name))
            elif isinstance(src, (exp.Lateral, exp.TableFromRows)):
                sources.extend(self._lateral(src))
            elif isinstance(src, exp.Unnest) and len(src.expressions) == 1:
                alias = src.args.get("alias")
                cols = alias.columns if alias is not None else []
                if len(cols) == 1:
                    off = src.args.get("offset")  # WITH ORDINALITY AS u(s, n): n counts from 1
                    pos = off.name if isinstance(off, exp.Identifier) else None
                    sources.append(_UnnestSource(src.expressions[0], alias.name, cols[0].name, pos=pos, base=1))
        for u in sources:
            target = self.path_of(scope, u.expr)
            if target is None or target[2]["kind"] not in ("list", "map"):
                continue
            if target[2]["kind"] == "map" and not u.flatten:
                continue  # only FLATTEN of a map is modeled
            u.target = target
            if u.elem:
                self.bind_element(u, self.step(target, ("any", self.new_any_group())))
            self.unnest_meta.append(u)

    def bind_element(self, u: _UnnestSource, elem: tuple | None) -> None:
        if elem is None:
            return
        u.bound = elem
        if u.elem:
            self.unnest_vars[(u.alias.lower(), u.elem.lower())] = elem
            self.unnest_bare[u.elem.lower()] = elem

    def bind_positions(self, sel: exp.Select, witness: bool) -> None:
        """Conditions of the WHERE that pin an unnested element: pos = k (posexplode, from 0),
        n = k (WITH ORDINALITY, from 1), f.index = k, f.key = 'k', f.path = '[k]' or 'k'
        (FLATTEN). The element is then the list's k-th element or the map's entry at k; the
        condition is used up. Other conditions on these columns stay unmodeled."""
        where = sel.args.get("where")
        if where is None or not self.unnest_meta:
            return
        for c in self.conjuncts(where.this):
            if type(c) is not exp.EQ:
                continue
            for col, other in ((c.this, c.expression), (c.expression, c.this)):
                hit = self._meta_column(col)
                if hit is None:
                    continue
                u, role = hit
                try:
                    v = evaluate(other)
                except NotConst:
                    break
                step = self._position_step(u, role, v)
                if step is None or u.pinned:
                    break
                elem = self.step(u.target, step)
                if elem is None:
                    break
                u.pinned = True
                self.consumed.add(id(c))
                self.bind_element(u, elem)
                self.nested_pred(witness, elem[0], "present", None, elem[1], None)
                break

    def _meta_column(self, col: exp.Expression) -> tuple[_UnnestSource, str] | None:
        if not isinstance(col, exp.Column):
            return None
        name, table = col.name.lower(), col.table.lower()
        hits = []
        for u in self.unnest_meta:
            for role in ("pos", "key", "path"):
                rc = getattr(u, role)
                if (
                    rc
                    and rc.lower() == name
                    and (table == u.alias.lower() or (not table and (u.elem or "").lower() != name))
                ):
                    hits.append((u, role))
        return hits[0] if len(hits) == 1 else None

    @staticmethod
    def _position_step(u: _UnnestSource, role: str, v: Any) -> Step | None:
        kind = u.target[2]["kind"]
        if role == "pos" and kind == "list" and isinstance(v, (int, Fraction)) and not isinstance(v, bool):
            i = int(v) - u.base
            return ("index", i) if v == int(v) and i >= 0 else None
        if role == "key" and kind == "map" and v is not NULL:
            return ("key", v)
        if role == "path" and isinstance(v, str):
            if kind == "list":
                m = re.fullmatch(r"\[(\d+)\]", v)
                return ("index", int(m.group(1))) if m else None
            m = re.fullmatch(r"\['((?:[^']|'')*)'\]", v)
            if m:
                return ("key", m.group(1).replace("''", "'"))
            return ("key", v) if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", v) else None
        return None

    @staticmethod
    def _lateral(lat: exp.Expression) -> list[_UnnestSource]:
        inner, alias = lat.this, lat.args.get("alias")
        if not isinstance(inner, (exp.Explode, exp.ExplodeOuter)) or alias is None:
            return []
        arg, cols = inner.this, [c.name for c in alias.columns]
        if isinstance(arg, exp.Kwarg):  # Snowflake FLATTEN(input => x): SEQ, KEY, PATH, INDEX, VALUE, THIS
            if arg.this.name.lower() != "input":
                return []
            if not cols:  # TABLE(FLATTEN(...)) f: the default column names
                cols = list(_FLATTEN_COLUMNS)
            if len(cols) != len(_FLATTEN_COLUMNS):
                return []
            by = {d: c for d, c in zip(_FLATTEN_COLUMNS, cols, strict=True)}
            return [
                _UnnestSource(
                    arg.expression,
                    alias.name,
                    by["value"],
                    pos=by["index"],
                    key=by["key"],
                    path=by["path"],
                    flatten=True,
                )
            ]
        if isinstance(inner, exp.Posexplode):  # posexplode(x) t AS pos, s: pos counts from 0
            return [_UnnestSource(arg, alias.name, cols[1], pos=cols[0])] if len(cols) == 2 else []
        return [_UnnestSource(arg, alias.name, cols[0])] if len(cols) == 1 else []

    def handle_not_contains(self, scope: Scope, c: exp.Expression, witness: bool) -> bool:
        """NOT array_contains(x, v): a non-null list none of whose elements is null or v; NOT
        map_contains_key(m, k): a non-null map without key k."""
        if isinstance(c, exp.ArrayContains):
            target = self.path_of(scope, c.this)
            val = c.expression
            while isinstance(val, (exp.Cast, exp.TryCast)) and val.to.this == exp.DataType.Type.VARIANT:
                val = val.this
            try:
                v = evaluate(val)
            except NotConst:
                return False
            if target is None or target[2]["kind"] != "list" or v is NULL:
                return False
            every = (*target[1], ("every", None))
            self.nested_pred(witness, target[0], "not_null", None, target[1], None)
            self.nested_pred(witness, target[0], "not_null", None, every, None)
            self.nested_pred(witness, target[0], "ne", v, every, target[2]["element"])
            return True
        q = _quantifier(c)
        if q is not None:
            kind, lst, lam = q
            target = self.path_of(scope, lst)
            if target is None or target[2]["kind"] != "list":
                return False
            if kind == "none":  # NOT none_match: some element satisfies the body
                if len(lam.expressions) != 1:
                    return False
                elem = self.step(target, ("any", self.new_any_group()))
                self.in_lambda(lam, elem, lambda: self.handle(scope, lam.this, witness))
                return True
            return self.quantified_not(scope, kind, target, lam, witness)
        mck = _map_contains_key(c)
        if mck is not None:
            target = self.path_of(scope, mck[0])
            try:
                k = evaluate(mck[1])
            except NotConst:
                return False
            if target is None or target[2]["kind"] != "map" or k is NULL:
                return False
            try:
                k = coerce(k, target[2]["key"])
            except NotConst:
                return False
            self.nested_pred(witness, target[0], "not_null", None, target[1], None)
            self.nested_pred(witness, target[0], "absent", None, (*target[1], ("absent", k)), None)
            return True
        return False

    def new_any_group(self) -> int:
        self.any_groups += 1
        return self.any_groups

    # ---- recording -------------------------------------------------------------------
    def tc(self, cell: Cell) -> tuple[str, str]:
        return self.qa.instances[cell.inst].table, cell.col

    def coltype(self, cell: Cell) -> dict:
        t, c = self.tc(cell)
        return self.schema.tables[t].column(c).type

    def use(self, cell: Cell, usage: str) -> None:
        t, c = self.tc(cell)
        self.qa.usage.add((t, c, usage))

    def literal(self, cell: Cell, op: str, value: Any) -> Any:
        """Coerce and register a literal. Returns the coerced value or None."""
        try:
            v = value if op in ("like", "not_like", "prefix", "year") else coerce(value, self.coltype(cell))
        except NotConst as e:
            t, c = self.tc(cell)
            self.qa.note(f"literal {value!r} not coercible to {t}.{c}: {e}")
            return None
        if v is NULL:
            return None
        t, c = self.tc(cell)
        self.qa.literals.append((t, c, op, v))
        return v

    def pred(self, witness: bool, cell: Cell, op: str, value: Any = None, path: tuple = ()) -> None:
        if witness and not self.qa.instances[cell.inst].negated:
            (self.capture if self.capture is not None else self.qa.preds).append(Pred(cell, op, value, path))

    def equal(self, witness: bool, a: Cell, b: Cell) -> None:
        ta, tb = self.tc(a), self.tc(b)
        self.use(a, "joined")
        self.use(b, "joined")
        if a.inst != b.inst:
            self.qa.join_pairs.append((ta[0], ta[1], tb[0], tb[1]))
        negated = self.qa.instances[a.inst].negated or self.qa.instances[b.inst].negated
        if witness and not negated:
            self.qa.equalities.append((a, b))

    # ---- predicates ------------------------------------------------------------------
    def conjuncts(self, node: exp.Expression) -> list[exp.Expression]:
        while isinstance(node, exp.Paren):
            node = node.this
        if isinstance(node, exp.And):
            return self.conjuncts(node.this) + self.conjuncts(node.expression)
        return [node]

    def _marks(self) -> tuple[int, int, int]:
        """What a filter on single columns does not add to: equalities, column comparisons, notes."""
        return len(self.qa.equalities), len(self.qa.col_cmps), len(self.qa.notes)

    def _capture(self, scope: Scope, branch: exp.Expression) -> list[Pred] | None:
        """The predicates a later OR branch would give witness rows, with every other effect of
        analyzing it again undone (the branch was analyzed already, without witnesses). None if
        the branch is more than filters on single columns (joins, column comparisons, notes)."""
        qa = self.qa
        saved = (
            len(qa.literals),
            len(qa.nested_literals),
            len(qa.equalities),
            len(qa.col_cmps),
            list(qa.notes),
            set(qa.usage),
            self.any_groups,
            len(qa.preds),
        )
        mark = self._marks()
        self.capture = []
        try:
            self.handle(scope, branch, True)
            out = self.capture if self._marks() == mark and len(qa.preds) == saved[7] else None
        finally:
            self.capture = None
            del qa.literals[saved[0] :]
            del qa.nested_literals[saved[1] :]
            del qa.equalities[saved[2] :]
            del qa.col_cmps[saved[3] :]
            qa.notes[:] = saved[4]
            qa.usage.clear()
            qa.usage.update(saved[5])
            self.any_groups = saved[6]
        return out

    def disjuncts(self, node: exp.Expression) -> list[exp.Expression]:
        while isinstance(node, exp.Paren):
            node = node.this
        if isinstance(node, exp.Or):
            return self.disjuncts(node.this) + self.disjuncts(node.expression)
        return [node]

    def handle(self, scope: Scope, cond: exp.Expression, witness: bool) -> None:
        for c in self.conjuncts(cond):
            self.handle_one(scope, c, witness)

    def handle_one(self, scope: Scope, c: exp.Expression, witness: bool) -> None:
        if id(c) in self.consumed:
            return
        if isinstance(c, exp.Or):
            branches = self.disjuncts(c)
            mark = self._marks()
            first = len(self.qa.preds)
            self.handle(scope, branches[0], witness)
            groups: list[list[Pred]] | None = [self.qa.preds[first:]] if self._marks() == mark else None
            for b in branches[1:]:
                self.handle(scope, b, False)
            if self.capture is not None:  # an OR inside a captured branch: the solver does not model it
                self.capture.append(Pred(Cell(0, ""), "or_inside_or"))
            if witness and self.capture is None:
                self.qa.note(OR_NOTE)
                for b in branches[1:]:
                    captured = self._capture(scope, b) if groups is not None else None
                    groups = None if captured is None else [*groups, captured]
                self.qa.or_groups.append(groups)
                if groups is not None:
                    self.qa.or_first.update(range(first, first + len(groups[0])))
            return
        if isinstance(c, exp.Not):
            self.handle_not(scope, c.this, witness)
            return
        if c.args.get("negate") and isinstance(c, (exp.Like, exp.ILike, exp.Is, exp.In, exp.Between)):
            self.handle_not(scope, c, witness, flagged=True)  # sqlglot: x NOT LIKE y, x IS NOT NULL
            return
        if type(c) in _CMP:
            self.handle_cmp(scope, _CMP[type(c)], c.this, c.expression, witness)
            return
        if isinstance(c, exp.Between):
            self.handle_cmp(scope, "ge", c.this, c.args["low"], witness)
            self.handle_cmp(scope, "le", c.this, c.args["high"], witness)
            return
        if isinstance(c, exp.In):
            self.handle_in(scope, c, witness, negated=False)
            return
        if isinstance(c, (exp.Like, exp.ILike)):
            self.handle_like(scope, c, witness, negated=False)
            return
        if isinstance(c, exp.Is):
            o = self.operand(scope, c.this)
            if o and o[0] == "cell" and isinstance(c.expression, exp.Null):
                self.use(o[1], "is_null")
                self.null_pred(witness, o, "is_null")
                return
        if self.handle_contains(scope, c, witness):
            return
        if isinstance(c, exp.Exists):
            return  # correlation predicates live in the subquery scope
        if isinstance(c, exp.Boolean):
            return
        self.qa.note(f"predicate not used for witnesses: {c.sql()[:80]}")

    def handle_not(self, scope: Scope, inner: exp.Expression, witness: bool, flagged: bool = False) -> None:
        """Negation of `inner`. flagged: inner carries negate=True itself (NOT LIKE, IS NOT NULL)."""
        while isinstance(inner, exp.Paren):
            inner = inner.this
        if not flagged and inner.args.get("negate") and isinstance(inner, (exp.Like, exp.ILike, exp.Is, exp.In)):
            # NOT (x NOT LIKE y) and the like: the two negations cancel
            if isinstance(inner, exp.In):
                self.handle_in(scope, inner, witness, negated=False)
            elif isinstance(inner, exp.Is):
                o = self.operand(scope, inner.this)
                if o and o[0] == "cell":
                    self.use(o[1], "is_null")
                    self.null_pred(witness, o, "is_null")
            else:
                self.handle_like(scope, inner, witness, negated=False)
            return
        if isinstance(inner, exp.Between):
            self.qa.note("NOT BETWEEN is not used for witnesses")
            return
        if isinstance(inner, exp.In):
            self.handle_in(scope, inner, witness, negated=True)
        elif isinstance(inner, (exp.Like, exp.ILike)):
            self.handle_like(scope, inner, witness, negated=True)
        elif isinstance(inner, exp.Is):
            o = self.operand(scope, inner.this)
            if o and o[0] == "cell":
                self.use(o[1], "not_null")
                self.null_pred(witness, o, "not_null")
        elif isinstance(inner, exp.Exists) and not isinstance(inner.args.get("expression"), exp.Lambda):
            self.qa.note("NOT EXISTS: anti-join not guaranteed by witnesses")
        elif self.handle_not_contains(scope, inner, witness):
            return
        elif type(inner) in _CMP:
            op = {"eq": "ne", "ne": "eq", "lt": "ge", "le": "gt", "gt": "le", "ge": "lt"}[_CMP[type(inner)]]
            self.handle_cmp(scope, op, inner.this, inner.expression, witness)
        else:
            self.qa.note(f"negated predicate not used for witnesses: {inner.sql()[:80]}")

    def null_pred(self, witness: bool, o: tuple, op: str) -> None:
        if o[2] is not None and o[2][0] == "path":
            self.nested_pred(witness, o[1], op, None, o[2][1], None)
        elif o[2] is not None and o[2][0] == "size":
            self.qa.note(f"{op} on a size is not used for witnesses")
        else:
            self.pred(witness, o[1], op)

    def handle_cmp(self, scope: Scope, op: str, left: exp.Expression, right: exp.Expression, witness: bool) -> None:
        for a, b, o in ((left, right, op), (right, left, _FLIP[op])):  # x = ANY(list)
            if isinstance(b, exp.Any) and o == "eq":
                target = self.path_of(scope, b.this)
                try:
                    v = evaluate(a)
                except NotConst:
                    v = None
                if target is not None and target[2]["kind"] == "list" and v is not None and v is not NULL:
                    g = self.new_any_group()
                    self.nested_pred(witness, target[0], "eq", v, (*target[1], ("any", g)), target[2]["element"])
                    return
        if isinstance(right, exp.Subquery) or isinstance(left, exp.Subquery):
            self.qa.note("comparison with a scalar subquery is not guaranteed")
            return
        lo, ro = self.operand(scope, left), self.operand(scope, right)
        if lo is None or ro is None:
            self.qa.note(f"comparison not used for witnesses: {exp.EQ(this=left, expression=right).sql()[:80]}")
            return
        if lo[0] == "const" and ro[0] == "cell":
            lo, ro, op = ro, lo, _FLIP[op]
        if lo[0] == "cell" and ro[0] == "cell":
            a, b = lo[1], ro[1]
            if op == "eq" and lo[2] is None and ro[2] is None:
                self.equal(witness, a, b)
            elif op in ("lt", "le", "gt", "ge", "ne") and lo[2] is None and ro[2] is None:
                self.use(a, "range")
                self.use(b, "range")
                negated = self.qa.instances[a.inst].negated or self.qa.instances[b.inst].negated
                if witness and not negated:
                    self.qa.col_cmps.append((a, op, b))
            else:
                self.qa.note("transformed column comparison is not guaranteed")
            return
        if lo[0] != "cell":
            return  # constant vs constant
        cell, transform, value = lo[1], lo[2], ro[1]
        if value is NULL:
            self.qa.note("comparison with NULL")
            return
        self.use(cell, "filtered")
        if transform is not None and transform[0] == "path":
            self.nested_pred(witness, cell, op, value, transform[1], transform[2])
            return
        if transform is not None and transform[0] == "size":
            if isinstance(value, bool) or not isinstance(value, (int, Fraction)) or value != int(value):
                self.qa.note(f"size compared with {value!r} is not used for witnesses")
                return
            self.pred(witness, cell, "size", (op, int(value)), transform[1])
            return
        if transform is None:
            self.use(cell, "eq" if op == "eq" else ("ne" if op == "ne" else "range"))
            v = self.literal(cell, op, value)
            if v is not None:
                self.pred(witness, cell, op, v)
        elif transform[0] == "prefix" and op == "eq":
            v = self.literal(cell, "prefix", str(value))
            self.pred(witness, cell, "prefix", v)
        elif transform[0] == "year" and op == "eq":
            v = self.literal(cell, "year", int(value))
            self.pred(witness, cell, "year_in", [v])
        elif transform[0] == "year" and op in ("lt", "le", "gt", "ge"):
            y = int(value)
            self.literal(cell, "year", y)
            if op in ("ge", "gt"):
                self.pred(witness, cell, "year_in", [y + (1 if op == "gt" else 0)])
            else:
                self.pred(witness, cell, "year_in", [y - (1 if op == "lt" else 0)])
        else:
            self.qa.note(f"function predicate not used for witnesses: {transform[0]} {op}")

    def handle_in(self, scope: Scope, c: exp.In, witness: bool, negated: bool) -> None:
        o = self.operand(scope, c.this)
        if o is None or o[0] != "cell":
            self.qa.note(f"IN predicate not used for witnesses: {c.sql()[:80]}")
            return
        cell, transform = o[1], o[2]
        query = c.args.get("query")
        if query is not None:
            sel = query.this if isinstance(query, exp.Subquery) else query
            inner = self.scope_by_expr.get(id(sel))
            target = None
            if inner is not None and isinstance(sel, exp.Select) and sel.expressions:
                proj = sel.expressions[0]
                proj = proj.this if isinstance(proj, exp.Alias) else proj
                if isinstance(proj, exp.Column):
                    target = self.resolve(inner, proj)
            if target is None:
                self.qa.note("IN subquery with a computed projection is not guaranteed")
                return
            if negated:
                self.use(cell, "joined")
                self.use(target, "joined")
                self.qa.join_pairs.append((*self.tc(cell), *self.tc(target)))
                self.qa.note("NOT IN subquery: anti-join not guaranteed by witnesses")
            else:
                self.equal(witness and transform is None, cell, target)
            return
        values = []
        for e in c.expressions:
            try:
                values.append(evaluate(e))
            except NotConst:
                self.qa.note(f"non-constant IN list item: {e.sql()[:40]}")
        values = [v for v in values if v is not NULL]
        if not values:
            return
        self.use(cell, "filtered")
        if transform is not None and transform[0] == "path":
            if negated:
                for v in values:
                    self.nested_pred(witness, cell, "ne", v, transform[1], transform[2])
            else:
                self.nested_pred(witness, cell, "in", values, transform[1], transform[2])
            return
        if transform is None:
            self.use(cell, "eq")
            coerced = [
                v for v in (self.literal(cell, "in" if not negated else "ne", v) for v in values) if v is not None
            ]
            if negated:
                for v in coerced:
                    self.pred(witness, cell, "ne", v)
            elif coerced:
                self.pred(witness, cell, "in", coerced)
        elif transform[0] == "prefix" and not negated:
            vs = [self.literal(cell, "prefix", str(v)) for v in values]
            self.pred(witness, cell, "prefix_in", vs)
        elif transform[0] == "year" and not negated:
            vs = [self.literal(cell, "year", int(v)) for v in values]
            self.pred(witness, cell, "year_in", vs)
        else:
            self.qa.note("negated function IN predicate is not guaranteed")

    def handle_like(self, scope: Scope, c: exp.Expression, witness: bool, negated: bool) -> None:
        o = self.operand(scope, c.this)
        try:
            pattern = evaluate(c.expression)
        except NotConst:
            pattern = None
        nested = o is not None and o[0] == "cell" and o[2] is not None and o[2][0] == "path"
        if o is None or o[0] != "cell" or (o[2] is not None and not nested) or not isinstance(pattern, str):
            self.qa.note(f"LIKE predicate not used for witnesses: {c.sql()[:80]}")
            return
        if nested:
            self.nested_pred(witness, o[1], "not_like" if negated else "like", pattern, o[2][1], o[2][2])
            return
        cell = o[1]
        self.use(cell, "filtered")
        self.use(cell, "like")
        op = "not_like" if negated else "like"
        self.literal(cell, op, pattern)
        self.pred(witness, cell, op, pattern)

    def null_supplying(self, scope: Scope) -> set[int]:
        """Instances on the null-supplying side of outer joins in this scope."""
        sel = scope.expression
        idx = self.scope_index[id(scope)]
        out: set[int] = set()
        aliases = [a for a in scope.sources]
        for j in sel.args.get("joins") or []:
            side = (j.args.get("side") or "").upper()
            right = j.this.alias_or_name
            names = []
            if side == "LEFT":
                names = [right]
            elif side == "RIGHT":
                names = [a for a in aliases if a != right]
            elif side == "FULL":
                names = aliases
            for a in names:
                iid = self.inst_by_key.get((idx, a))
                if iid is not None:
                    out.add(iid)
        return out

    def drop_anti_joins(self, nullable_insts: set[int]) -> None:
        """LEFT JOIN r ... WHERE r.col IS NULL keeps rows without a match: no witness for r."""
        anti = {
            p.cell.inst for p in self.qa.preds if p.op == "is_null" and not p.path and p.cell.inst in nullable_insts
        }
        if not anti:
            return
        for i in anti:
            self.qa.instances[i].negated = True
        self.qa.preds = [p for p in self.qa.preds if p.cell.inst not in anti]
        self.qa.col_cmps = [x for x in self.qa.col_cmps if x[0].inst not in anti and x[2].inst not in anti]
        self.qa.equalities = [(a, b) for a, b in self.qa.equalities if a.inst not in anti and b.inst not in anti]
        self.qa.note("outer join with IS NULL (anti-join): not guaranteed by witnesses")

    # ---- driver ----------------------------------------------------------------------
    def run(self) -> None:
        self.build_instances()
        nullable_insts: set[int] = set()
        for s in self.scopes:
            sel = s.expression
            if not isinstance(sel, exp.Select):
                continue
            witness = True
            nullable_insts |= self.null_supplying(s)
            self.bind_unnests(s, sel)
            self.bind_positions(sel, witness)
            conds = []
            where = sel.args.get("where")
            if where is not None:
                conds.append(where.this)
            for j in sel.args.get("joins") or []:
                on = j.args.get("on")
                if on is not None:
                    conds.append(on)
            for cond in conds:  # original nodes: subquery lookups rely on node identity
                self.handle(s, cond, witness)
            offset = sel.args.get("offset")
            if offset is not None and not self.negated[id(s)]:
                try:
                    if int(evaluate(offset.expression if isinstance(offset, exp.Offset) else offset)) > 0:
                        self.qa.note("OFFSET needs more result rows than witnesses provide")
                except (NotConst, TypeError, ValueError):
                    self.qa.note("non-constant OFFSET")
            if sel.args.get("having") is not None and not self.negated[id(s)]:
                self.qa.note("HAVING condition is not guaranteed by witnesses")
            group = sel.args.get("group")
            if group is not None:
                for e in group.expressions:
                    for col in e.find_all(exp.Column):
                        cell = self.resolve(s, col)
                        if cell:
                            self.use(cell, "group_by")
            for col in s.columns:
                anc = col.find_ancestor(exp.AggFunc, exp.Select)
                if isinstance(anc, exp.AggFunc):
                    cell = self.resolve(s, col)
                    if cell:
                        self.use(cell, "aggregated")
        self.drop_anti_joins(nullable_insts)


_FLATTEN_COLUMNS = ("seq", "key", "path", "index", "value", "this")


@dataclass
class _UnnestSource:
    """An unnested list (or FLATTENed map) in a FROM: its element column and, when the source has
    them, its position, key and path columns. `pos` counts from `base`."""

    expr: exp.Expression
    alias: str
    elem: str | None
    pos: str | None = None
    base: int = 0
    key: str | None = None
    path: str | None = None
    flatten: bool = False
    target: tuple | None = None
    bound: tuple | None = None
    pinned: bool = False


_QUANTIFIERS = {  # name: (kind, list argument position)
    "any_match": ("exists", 0),
    "arrayexists": ("exists", 1),
    "forall": ("all", 0),
    "all_match": ("all", 0),
    "arrayall": ("all", 1),
    "none_match": ("none", 0),
}


def _quantifier(c: exp.Expression) -> tuple[str, exp.Expression, exp.Lambda] | None:
    """(exists | all | none, list, lambda) of exists(x, e -> ...), forall / all_match / arrayAll,
    any_match / arrayExists and none_match; None for anything else."""
    if isinstance(c, exp.Exists) and isinstance(c.args.get("expression"), exp.Lambda):
        return ("exists", c.this, c.expression)
    if isinstance(c, exp.Anonymous) and len(c.expressions) == 2:
        q = _QUANTIFIERS.get(c.name.lower())
        if q is not None:
            lst, lam = c.expressions[q[1]], c.expressions[1 - q[1]]
            if isinstance(lam, exp.Lambda):
                return (q[0], lst, lam)
    return None


def _map_contains_key(c: exp.Expression) -> tuple[exp.Expression, exp.Expression] | None:
    """(map, key) of map_contains_key(m, k) and DuckDB's map_contains(m, k)."""
    if isinstance(c, exp.MapContainsKey):
        return (c.this, c.args["key"])
    if isinstance(c, exp.Anonymous) and c.name.lower() == "map_contains" and len(c.expressions) == 2:
        return (c.expressions[0], c.expressions[1])
    return None


def index_offset(dialect: str) -> int:
    """The dialect's first list index (1 in DuckDB, Trino, ClickHouse; 0 in Spark, Snowflake)."""
    return Dialect.get_or_raise(dialect).INDEX_OFFSET


def is_full_scan(stmt: exp.Expression) -> bool:
    """A SELECT that must read every row of exactly one table: no WHERE, join, subquery, LIMIT,
    OFFSET, FETCH, QUALIFY or TABLESAMPLE. Its rows scanned is the table's row count."""
    if not isinstance(stmt, exp.Select) or stmt.args.get("with_"):
        return False
    if any(stmt.args.get(k) for k in ("where", "limit", "offset", "fetch", "qualify", "joins")):
        return False
    tables = list(stmt.find_all(exp.Table))
    if len(tables) != 1 or tables[0].args.get("sample") or any(stmt.find_all(exp.Subquery, exp.TableSample)):
        return False
    return not any(isinstance(s, exp.Select) and s is not stmt for s in stmt.find_all(exp.Select))


MAX_VIEW_DEPTH = 32


def inline_views(
    stmt: exp.Expression, schema: Schema, session: Location, qa: QueryAnalysis, stack: tuple[str, ...] = ()
) -> exp.Expression:
    """Replace every reference to a view with the view's query as a derived table, like a CTE, so
    each reference gets its own table instances and witness rows. Names in a view's query resolve
    where the view lives; its tables are bound here, so later binding leaves them alone. Names
    that fit a table are tables: a view is used only when no table fits."""
    if not schema.views:
        return stmt
    ctes = {c.alias_or_name for c in stmt.find_all(exp.CTE)}
    for t in list(stmt.find_all(exp.Table)):
        if t.meta.get("bound") or not isinstance(t.this, exp.Identifier):
            continue
        if not t.args.get("db") and t.name in ctes:
            continue
        where = (t.catalog or None, t.db or None)
        table, several = schema.resolve(t.name, where[1], where[0], session)
        if table is not None or several:
            continue
        view, views = schema.resolve_view(t.name, where[1], where[0], session)
        if views:
            qa.note(f"ambiguous view {t.sql()}: could be {', '.join(v.name for v in views)}")
            qa.ambiguous = True
            continue
        if view is None:
            continue
        if view.name in stack or len(stack) >= MAX_VIEW_DEPTH:
            raise ValueError(f"view {view.name} refers to itself (through {' -> '.join(stack)})")
        if view.name not in qa.views:
            qa.views.append(view.name)
        body = inline_ctes(view.body.copy())
        body = inline_views(body, schema, (view.catalog, view.schema), qa, (*stack, view.name))
        body = bind_tables(body, schema, (view.catalog, view.schema), qa)
        alias = exp.TableAlias(this=exp.to_identifier(t.alias_or_name))
        if view.columns:
            alias.set("columns", [exp.to_identifier(c) for c in view.columns])
        sub = exp.Subquery(this=body, alias=alias)
        if t is stmt:
            return sub
        t.replace(sub)
    return stmt


def bind_tables(stmt: exp.Expression, schema: Schema, session: Location, qa: QueryAnalysis) -> exp.Expression:
    """Rename every table reference to the key of the table it means, resolved with the session
    catalog and schema; a reference that was renamed keeps its written name as alias. References
    that fit no table, or several, are left as written (and noted)."""
    ctes = {c.alias_or_name for c in stmt.find_all(exp.CTE)}
    renamed = False
    for t in list(stmt.find_all(exp.Table)):
        if t.meta.get("bound"):
            continue
        if not isinstance(t.this, exp.Identifier) or (not t.args.get("db") and t.name in ctes):
            continue
        table, several = schema.resolve(t.name, t.db or None, t.catalog or None, session)
        t.meta["bound"] = True
        if several:
            qa.note(f"ambiguous table {t.sql()}: could be {', '.join(x.name for x in several)}")
            qa.ambiguous = True
            continue
        if table is None or (table.name == t.name and not t.args.get("db") and not t.args.get("catalog")):
            continue
        if not t.alias:
            t.set("alias", exp.TableAlias(this=exp.to_identifier(t.name)))
        t.set("this", exp.to_identifier(table.name, quoted=True))
        t.set("db", None)
        t.set("catalog", None)
        renamed = True
    if renamed:  # columns written as schema.table.column
        for c in stmt.find_all(exp.Column):
            if c.args.get("db"):
                c.set("db", None)
                c.set("catalog", None)
    return stmt


def analyze_workload(
    statements: list[tuple[str, str, exp.Expression]],
    schema: Schema,
    dialect: str,
    diags: Diagnostics,
    sessions: dict[str, Location] | None = None,
) -> list[QueryAnalysis]:
    """`sessions`: the (catalog, schema) a statement's source ran in, used to resolve its tables."""
    mapping = {t.name: {c.name: c.sql_type for c in t.columns} for t in schema.tables.values()}
    sessions = sessions or {}
    out = []
    for qid, source, stmt in statements:
        stmt = normalize_identifiers(stmt, dialect=dialect)
        qa = QueryAnalysis(qid, source, stmt.sql(dialect), template_id(stmt, dialect))
        out.append(qa)
        if not isinstance(stmt, exp.Query):
            qa.ok = False
            qa.note(f"{type(stmt).__name__} statement is not a query")
            continue
        session = sessions.get(source, (None, None))
        try:
            stmt = inline_views(stmt.copy(), schema, session, qa)
        except ValueError as e:
            qa.ok = False
            qa.note(str(e))
            diags.warn("workload.view_cycle", f"{qid}: {e}")
            continue
        qa.full_scan = is_full_scan(stmt)
        qa.row_query = is_row_query(stmt)
        try:
            bound = bind_tables(inline_ctes(stmt).copy(), schema, session, qa)
            if qa.ambiguous:
                diags.warn("workload.ambiguous_table", f"{qid}: a table name fits several tables", notes=qa.notes)
            q = qualify(bound, schema=mapping, dialect=dialect, validate_qualify_columns=False, identify=False)
            scopes = list(traverse_scope(q))
        except Exception as e:  # qualify raises several error types
            qa.ok = False
            qa.note(f"could not resolve columns: {str(e).splitlines()[0][:160]}")
            diags.warn("workload.qualify_failed", f"{qid}: could not resolve columns", error=str(e)[:200])
            continue
        _Analyzer(qa, schema, scopes, index_offset(dialect), dialect in ("duckdb", "clickhouse")).run()
    return out


def is_row_query(stmt: exp.Expression) -> bool:
    """A SELECT whose result rows are the rows of its tables that pass its filters and inner
    joins: no aggregate, window, GROUP BY, HAVING, DISTINCT, LIMIT, OFFSET, FETCH, QUALIFY, outer
    join, subquery, CTE, set operation, sample or row-making function (UNNEST, EXPLODE, LATERAL)."""
    if not isinstance(stmt, exp.Select) or stmt.args.get("with_"):
        return False
    shaping = ("group", "having", "distinct", "limit", "offset", "fetch", "qualify", "laterals")
    if any(stmt.args.get(k) for k in shaping):
        return False
    for j in stmt.args.get("joins") or []:
        if j.args.get("side") or (j.args.get("kind") or "").upper() not in ("", "INNER", "CROSS"):
            return False
        if not isinstance(j.this, exp.Table):
            return False
    if not isinstance(stmt.args.get("from_"), exp.From) or not isinstance(stmt.args["from_"].this, exp.Table):
        return False
    bad = (exp.AggFunc, exp.Window, exp.Subquery, exp.TableSample, exp.Unnest, exp.Explode, exp.Lateral)
    if any(True for _ in stmt.find_all(*bad)):
        return False
    return not any(isinstance(s, exp.Select) and s is not stmt for s in stmt.find_all(exp.Select))
