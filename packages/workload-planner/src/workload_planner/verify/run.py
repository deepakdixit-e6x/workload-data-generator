"""Witness verification (small scale, independent of the planner's own reasoning).

Materializes only the witness rows of plan.json plus every row they reference, with the values the
generators produce for them (the reference generator); loads them into DuckDB and runs the
workload. A query the plan marks `guaranteed` must return at least one row.
"""

from __future__ import annotations

import re
from collections import defaultdict
from typing import Any

import sqlglot
from sqlglot import exp
from sqlglot.dialects.dialect import Dialect

from ..generate.reference import ReferenceGenerator

_DUCK = {
    "int8": "TINYINT",
    "int16": "SMALLINT",
    "int32": "INTEGER",
    "int64": "BIGINT",
    "uint8": "UTINYINT",
    "uint16": "USMALLINT",
    "uint32": "UINTEGER",
    "uint64": "UBIGINT",
    "float32": "REAL",
    "float64": "DOUBLE",
    "bool": "BOOLEAN",
    "date": "DATE",
    "time": "TIME",
    "timestamp": "TIMESTAMP",
    "timestamptz": "TIMESTAMPTZ",
    "uuid": "UUID",
    "string": "VARCHAR",
}


def duck_type(label: str) -> str:
    if label in _DUCK:
        return _DUCK[label]
    if label.startswith("decimal("):
        p, s = label[8:-1].split(",")
        return f"DECIMAL({min(int(p), 38)},{s})"
    if label.startswith(("char(", "varchar(")):
        return "VARCHAR"
    if label.startswith("binary"):
        return "BLOB"
    return "VARCHAR"


NESTED = ("list", "map", "struct")
_FIXED_SIZE = re.compile(r">\[([0-9]+)\]$")


def column_type(c: dict[str, Any], inside: bool = False, binary_text: bool = True) -> str:
    """DuckDB type of a plan column (or nested node): nested types from their generator's nodes.
    Binary values inside nested values stay hex text (VARCHAR) when `binary_text` (as canonical
    JSON has them); typed formats (Parquet) store them as bytes (BLOB)."""
    g = c["generator"]
    k = g["kind"]
    if k == "list":
        m = _FIXED_SIZE.search(c["type"])
        return f"{column_type(g['element'], True, binary_text)}[{m.group(1) if m else ''}]"
    if k == "map":
        return f"MAP({column_type(g['key'], True, binary_text)}, {column_type(g['value'], True, binary_text)})"
    if k == "struct":
        fields = (f"{_q(f['name'])} {column_type(f, True, binary_text)}" for f in g["fields"])
        return "STRUCT(" + ", ".join(fields) + ")"
    if inside and binary_text and c["type"].startswith("binary"):
        return "VARCHAR"
    return duck_type(c["type"])


def is_nested(c: dict[str, Any]) -> bool:
    return c["generator"]["kind"] in NESTED


class Materializer:
    """The witness rows of a plan plus every row they reference, with values from the reference
    generator (docs/design/generator-semantics.md)."""

    def __init__(self, plan: dict[str, Any]):
        self.gen = ReferenceGenerator(plan)
        self.tables = self.gen.tables

    def value(self, t: str, row: int, col: str) -> Any:
        return self.gen.value(t, row, col)

    def materialize(self) -> dict[str, dict[int, dict[str, Any]]]:
        needed: dict[str, set[int]] = defaultdict(set)
        for t, ws in self.gen.witness.items():
            needed[t] |= set(ws)
        out: dict[str, dict[int, dict[str, Any]]] = defaultdict(dict)
        changed = True
        while changed:
            changed = False
            for t in sorted(needed):
                for row in sorted(needed[t]):
                    if row in out[t]:
                        continue
                    out[t][row] = {c: self.gen.value(t, row, c) for c in self.gen.order[t]}
                    changed = True
            for t, rows in self.gen.touched.items():  # rows referenced by keys and witness refs
                if not rows <= needed[t]:
                    needed[t] |= rows
                    changed = True
        return out


def duckdb_sql(stmt: exp.Expression, dialect: str, plan: dict[str, Any]) -> str:
    """The query in DuckDB SQL. Fixes what sqlglot's translation gets wrong for nested values:
    it moves an integer map key like a list subscript (codes[1] is the entry with key 1, not the
    first element), writes map_contains_key with its arguments swapped and size(map) as a list
    length, and keeps ClickHouse's tupleElement, which DuckDB lacks, and ARRAY JOIN and FLATTEN."""
    tree = sqlglot.parse_one(stmt.sql(dialect), read=dialect)
    maps = {c["name"] for t in plan["tables"] for c in t["columns"] if c["type"].startswith("map<")}
    shift = Dialect.get_or_raise(dialect).INDEX_OFFSET - Dialect.get_or_raise("duckdb").INDEX_OFFSET
    for b in list(tree.find_all(exp.Bracket)):
        if not (isinstance(b.this, exp.Column) and b.this.name in maps) or b.args.get("offset") is not None:
            continue
        if len(b.expressions) == 1 and isinstance(b.expressions[0], exp.Literal) and b.expressions[0].is_int:
            b.expressions[0].replace(exp.Literal.number(int(b.expressions[0].this) + shift))
    for z in list(tree.find_all(exp.ArraySize)):
        if isinstance(z.this, exp.Column) and z.this.name in maps:
            z.replace(exp.Anonymous(this="cardinality", expressions=[z.this]))
    for m in list(tree.find_all(exp.MapContainsKey)):
        m.replace(exp.Anonymous(this="map_contains", expressions=[m.this, m.args["key"]]))
    for f in list(tree.find_all(exp.Anonymous)):
        if f.name.lower() == "tupleelement" and len(f.expressions) == 2:
            arg = f.expressions[1]
            name = "struct_extract" if isinstance(arg, exp.Literal) and arg.is_string else "struct_extract_at"
            f.replace(exp.Anonymous(this=name, expressions=list(f.expressions)))
    _unnest_joins(tree)
    return tree.sql("duckdb")


def _unnest_joins(tree: exp.Expression) -> None:
    """ClickHouse ARRAY JOIN x AS s and Snowflake LATERAL FLATTEN(input => x) f as DuckDB
    unnest(x) AS u(s): sqlglot keeps both as they are, which DuckDB cannot parse. FLATTEN becomes
    unnest(x) AS f(value) only when no column other than VALUE is read from it."""
    for j in list(tree.find_all(exp.Join)):
        src = j.this
        if (j.args.get("kind") or "").upper() == "ARRAY":
            if isinstance(src, exp.Alias):
                lst, name = src.this, src.alias
            elif isinstance(src, exp.Column):
                lst, name = src, src.name
            else:
                continue
            alias = exp.TableAlias(this=exp.to_identifier(f"_aj_{name}"), columns=[exp.to_identifier(name)])
            j.replace(exp.Join(this=exp.Unnest(expressions=[lst.copy()], alias=alias)))
        elif isinstance(src, exp.Lateral) and isinstance(src.this, exp.Explode):
            arg, alias = src.this.this, src.args.get("alias")
            if not (isinstance(arg, exp.Kwarg) and arg.this.name.lower() == "input" and alias is not None):
                continue
            f = alias.name.lower()
            used = {c.name.lower() for c in tree.find_all(exp.Column) if c.table.lower() == f}
            if used - {"value"}:
                continue
            ta = exp.TableAlias(this=exp.to_identifier(alias.name), columns=[exp.to_identifier("value")])
            j.replace(exp.Join(this=exp.Unnest(expressions=[arg.expression.copy()], alias=ta)))


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _places(tables: dict[str, dict[str, Any]], con: Any) -> dict[str, str]:
    """Create the catalogs and schemas tables live in (an in-memory database per catalog). Returns
    each table's quoted DuckDB name: its location, or its plain name when the location is unknown."""
    names, attached, made = {}, set(), set()
    default_catalog = con.execute("SELECT current_database()").fetchone()[0]
    for name, t in tables.items():
        loc = t.get("location")
        if loc is None:
            names[name] = _q(name)
            continue
        cat = loc["catalog"] or default_catalog
        if cat != default_catalog and cat not in attached:
            con.execute(f"ATTACH ':memory:' AS {_q(cat)}")
            attached.add(cat)
        sch = loc["schema"] or "main"
        if (cat, sch) not in made:
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {_q(cat)}.{_q(sch)}")
            made.add((cat, sch))
        names[name] = f"{_q(cat)}.{_q(sch)}.{_q(loc['table'])}"
    return names


def _use(con: Any, session: tuple[str | None, str | None], schemas: list[tuple[str, str]]) -> None:
    """Resolve unqualified names as the query's session did: its schema first, then every other."""
    cat, sch = (x.lower() if x else None for x in session)
    first = [(c, s) for c, s in schemas if (cat is None or c.lower() == cat) and (sch is None or s.lower() == sch)]
    if not (cat or sch):
        first = []
    target = first[0] if first else ("memory", "main")
    con.execute(f"USE {_q(target[0])}.{_q(target[1])}")
    path = first + [x for x in schemas if x not in first]
    con.execute("SET search_path = " + "'" + ",".join(f"{_q(c)}.{_q(s)}" for c, s in path).replace("'", "''") + "'")


def _create_views(con: Any, views: list, dialect: str, located: list[tuple[str, str]]) -> dict[str, str]:
    """Create each view where it lives, its names resolved there (DuckDB binds a view's names in
    its own schema). Views may use views defined after them: retry until nothing changes."""
    default_catalog = con.execute("SELECT current_database()").fetchone()[0]
    pending, errors = list(views), {}
    while pending:
        left = []
        for cat, sch, name, cols, body in pending:
            c, s = cat or default_catalog, sch or "main"
            label = ".".join(p for p in (cat, sch, name) if p)
            try:
                if c not in {r[0] for r in con.execute("SELECT database_name FROM duckdb_databases()").fetchall()}:
                    con.execute(f"ATTACH ':memory:' AS {_q(c)}")
                con.execute(f"CREATE SCHEMA IF NOT EXISTS {_q(c)}.{_q(s)}")
                _use(con, (c, s), located or [(c, s)])
                query = sqlglot.transpile(body, read=dialect, write="duckdb")[0]
                columns = f" ({', '.join(_q(x) for x in cols)})" if cols else ""
                con.execute(f"CREATE VIEW {_q(c)}.{_q(s)}.{_q(name)}{columns} AS {query}")
                errors.pop(label, None)
            except Exception as e:  # report any engine error per view
                errors[label] = str(e).splitlines()[0][:200]
                left.append((cat, sch, name, cols, body))
        if len(left) == len(pending):
            break
        pending = left
    if views:
        con.execute(f"USE {_q(default_catalog)}.main")
        con.execute("RESET search_path")
    return errors


def verify(
    plan: dict[str, Any],
    statements: list[tuple[str, str, Any]],
    dialect: str,
    sessions: dict[str, tuple[str | None, str | None]] | None = None,
    views: list[tuple[str | None, str | None, str, list[str] | None, str]] | None = None,
) -> dict[str, Any]:
    """`sessions`: the (catalog, schema) a statement's source ran in, for tables with a location.
    `views`: (catalog, schema, name, column names, query SQL), created over the witness tables."""
    import duckdb

    m = Materializer(plan)
    data = m.materialize()
    con = duckdb.connect()
    places = _places(m.tables, con)
    for name, t in m.tables.items():
        cols = t["columns"]
        where = places[name]
        con.execute(f"CREATE TABLE {where} (" + ", ".join(f"{_q(c['name'])} {column_type(c)}" for c in cols) + ")")
        rows = [tuple(r[c["name"]] for c in cols) for _, r in sorted(data.get(name, {}).items())]
        # nested values are their canonical JSON text
        marks = ", ".join(f"CAST(CAST(? AS JSON) AS {column_type(c)})" if is_nested(c) else "?" for c in cols)
        if rows:
            con.executemany(f"INSERT INTO {where} VALUES ({marks})", rows)
    located = sorted(
        {(loc["catalog"] or "memory", loc["schema"] or "main") for t in m.tables.values() if (loc := t.get("location"))}
    )
    if located:
        located.append(("memory", "main"))
    view_errors = _create_views(con, views or [], dialect, located)
    status = {q["id"]: q["l0"] for q in plan["queries"]["items"]}
    results = []
    for qid, source, stmt in statements:
        try:
            if located:
                _use(con, (sessions or {}).get(source, (None, None)), located)
            duck_sql = duckdb_sql(stmt, dialect, plan)
            n = len(con.execute(duck_sql).fetchall())
            results.append({"id": qid, "l0": status.get(qid), "rows": n})
        except Exception as e:  # report any engine error per query
            results.append({"id": qid, "l0": status.get(qid), "rows": None, "error": str(e).splitlines()[0][:200]})
    failed = [r for r in results if r["l0"] == "guaranteed" and not r["rows"]]
    summary: dict[str, dict[str, int]] = defaultdict(lambda: {"queries": 0, "non_empty": 0, "errors": 0})
    for r in results:
        s = summary[r["l0"] or "unknown"]
        s["queries"] += 1
        s["non_empty"] += 1 if r["rows"] else 0
        s["errors"] += 1 if "error" in r else 0
    return {
        "materialized_rows": {t: len(v) for t, v in data.items()},
        "summary": dict(summary),
        "guaranteed_failures": failed,
        "results": results,
        **({"view_errors": view_errors} if view_errors else {}),
    }
