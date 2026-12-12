"""Witness verification (small scale, independent of the planner's own reasoning).

Materializes only the witness rows of plan.json plus every row they reference, computing keys,
foreign keys, composite keys and calendar values from the plan's constructions; loads them into
DuckDB and runs the workload. A query the plan marks `guaranteed` must return at least one row.
Unconstrained cells get simple deterministic background values.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import uuid
from collections import defaultdict
from decimal import Decimal
from fractions import Fraction
from typing import Any

import sqlglot

from ..plan.keys import IntKey, composite_components, lead_row
from ..plan.witness import calendar_part


def _h(*parts: Any) -> int:
    return int(hashlib.sha256("|".join(map(str, parts)).encode()).hexdigest()[:12], 16)


def _frac(x: Any) -> Fraction:
    return Fraction(str(x))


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


def parse_value(text: Any, label: str) -> Any:
    if text is None:
        return None
    if label.startswith(("int", "uint")):
        return int(text)
    if label.startswith("decimal("):
        return Decimal(str(text))
    if label.startswith("float"):
        return float(text)
    if label == "date":
        return dt.date.fromisoformat(str(text))
    if label.startswith("timestamp"):
        return dt.datetime.fromisoformat(str(text))
    if label == "bool":
        return str(text) == "true" if isinstance(text, str) else bool(text)
    return str(text)


class Materializer:
    def __init__(self, plan: dict[str, Any]):
        self.tables = {t["name"]: t for t in plan["tables"]}
        self.cols = {n: {c["name"]: c for c in t["columns"]} for n, t in self.tables.items()}
        self.rows = {n: t["rows"] for n, t in self.tables.items()}
        self.wit = {t: {w["row"]: w for w in ws} for t, ws in plan["witnesses"].items()}
        self.keys: dict[str, IntKey] = {}
        for n, cols in self.cols.items():
            for c in cols.values():
                if c["generator"]["kind"] == "key_int":
                    self.keys[n] = IntKey(self.rows[n], [int(v) for v in c["generator"]["literals"]])
        self.cache: dict[tuple[str, int, str], Any] = {}
        self.needed: dict[str, set[int]] = defaultdict(set)

    # ---- composite keys -----------------------------------------------------------------
    def _pk(self, t: str) -> list[str]:
        pk = self.tables[t]["primary_key"]
        return pk["columns"] if pk else []

    def _lead_rows(self, t: str) -> int:
        g = self.cols[t][self._pk(t)[0]]["generator"]
        return self.rows[g["parent"]] if "parent" in g else self.rows[t]

    def _later_sizes(self, t: str) -> list[int | None]:
        pk = self._pk(t)
        lead_rel = self.cols[t][pk[0]]["generator"].get("relationship")
        out = []
        for col in pk[1:]:
            g = self.cols[t][col]["generator"]
            if lead_rel and g.get("relationship") == lead_rel:
                out.append(0)
            else:
                out.append(self.rows[g["parent"]] if "parent" in g else None)
        return out

    # ---- values ---------------------------------------------------------------------------
    def parent_value(self, parent: str, prow: int, pcol: str) -> Any:
        self.needed[parent].add(prow)
        return self.value(parent, prow, pcol)

    def value(self, t: str, row: int, col: str) -> Any:
        key = (t, row, col)
        if key in self.cache:
            return self.cache[key]
        c = self.cols[t][col]
        w = self.wit.get(t, {}).get(row)
        cell = w["cells"].get(col) if w else None
        if cell is not None:
            if "null" in cell:
                v = None
            elif "ref" in cell:
                r = cell["ref"]
                v = self.parent_value(r["table"], r["row"], r["column"])
            else:
                v = parse_value(cell["value"], c["type"])
        else:
            v = self._generated(t, row, col, c, w)
        self.cache[key] = v
        return v

    def _generated(self, t: str, row: int, col: str, c: dict, w: dict | None) -> Any:
        g = c["generator"]
        k = g["kind"]
        if k == "key_int":
            return self.keys[t].key(row)
        if k == "key_string":
            return str(row + 1).zfill(g["width"])
        if k == "key_uuid":
            return str(uuid.UUID(int=_h(t, row) << 80 | _h(row, t)))
        if k == "key_from_parent":
            return self.parent_value(g["parent"], row, g["parent_column"])
        if k == "composite_key_component":
            n, nl = self.rows[t], self._lead_rows(t)
            pos = g["position"]
            if pos == 0:
                if "parent" in g:
                    return self.parent_value(g["parent"], lead_row(row, n, nl), g["parent_column"])
                return row + 1
            comp = composite_components(row, n, nl, self._later_sizes(t))[pos - 1]
            if "parent" in g:
                return self.parent_value(g["parent"], comp, g["parent_column"])
            return comp
        if k == "foreign_key":
            rel = g["relationship"]
            prow = (w or {}).get("fk_rows", {}).get(rel)
            if prow is None:
                prow = _h(t, row, rel) % self.rows[g["parent"]]
            return self.parent_value(g["parent"], prow, g["parent_column"])
        if k == "calendar_sequence":
            return dt.date.fromisoformat(g["start"]) + dt.timedelta(days=row)
        if k == "calendar_part":
            d = self.value(t, row, g["source"])
            return calendar_part(d, g["part"])
        if k == "mixture":
            g = g["background"]
            k = g["kind"]
        h = _h(t, row, col)
        if "distinct" in g:  # n values, evenly spaced over the domain
            return self._distinct(g, col, h % g["distinct"])
        if k == "uniform_int":  # bounds beyond 2^53 are strings in plan.json
            return int(g["min"]) + h % (int(g["max"]) - int(g["min"]) + 1)
        if k == "uniform_decimal":
            lo, hi = _frac(g["min"]), _frac(g["max"])
            units = int((hi - lo) * 10 ** g["scale"])
            return Decimal(str(float(lo + Fraction(h % (units + 1), 10 ** g["scale"])))).quantize(
                Decimal(1).scaleb(-g["scale"])
            )
        if k == "uniform_float":
            return float(g["min"] + h % 1000)
        if k == "uniform_date":
            lo, hi = dt.date.fromisoformat(g["min"]), dt.date.fromisoformat(g["max"])
            return lo + dt.timedelta(days=h % ((hi - lo).days + 1))
        if k == "uniform_timestamp":
            lo = dt.datetime.fromisoformat(g["min"])
            return lo + dt.timedelta(seconds=h % 86400)
        if k == "uniform_time":
            return dt.time(h % 24, h % 60, h % 59)
        if k == "bool":
            return h % 2 == 0
        if k == "string":
            n = max(1, min(g["length"]["max"], 12))
            return ("v" + format(h, "x"))[:n]
        if k == "uuid":
            return str(uuid.UUID(int=h << 80 | _h(col, row)))
        return None

    def _distinct(self, g: dict, col: str, i: int) -> Any:
        n = g["distinct"]

        def spread(span: int) -> int:  # position of the i-th of n values in [0, span]
            return i % (span + 1) if n > span else (i * span) // max(1, n - 1)

        k = g["kind"]
        if k == "uniform_int":
            return int(g["min"]) + spread(int(g["max"]) - int(g["min"]))
        if k == "uniform_decimal":
            lo, hi, unit = _frac(g["min"]), _frac(g["max"]), Fraction(1, 10 ** g["scale"])
            v = lo + spread(int((hi - lo) / unit)) * unit
            return Decimal(v.numerator) / Decimal(v.denominator)
        if k == "uniform_date":
            lo, hi = dt.date.fromisoformat(g["min"]), dt.date.fromisoformat(g["max"])
            return lo + dt.timedelta(days=spread((hi - lo).days))
        if k == "uniform_timestamp":
            lo, hi = dt.datetime.fromisoformat(g["min"]), dt.datetime.fromisoformat(g["max"])
            return lo + dt.timedelta(seconds=spread(int((hi - lo).total_seconds())))
        width = max(1, min(g["length"]["max"], 12))
        return ("v" + format(_h(col, i), "x"))[:width]

    def materialize(self) -> dict[str, dict[int, dict[str, Any]]]:
        for t, ws in self.wit.items():
            self.needed[t] |= set(ws)
        out: dict[str, dict[int, dict[str, Any]]] = defaultdict(dict)
        changed = True
        while changed:
            changed = False
            for t in list(self.needed):
                for row in sorted(self.needed[t]):
                    if row in out[t]:
                        continue
                    out[t][row] = {c: self.value(t, row, c) for c in self.cols[t]}
                    changed = True
        return out


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _places(m: Materializer, con: Any) -> dict[str, str]:
    """Create the catalogs and schemas tables live in (an in-memory database per catalog). Returns
    each table's quoted DuckDB name: its location, or its plain name when the location is unknown."""
    names, attached, made = {}, set(), set()
    default_catalog = con.execute("SELECT current_database()").fetchone()[0]
    for name, t in m.tables.items():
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
    places = _places(m, con)
    for name, t in m.tables.items():
        cols = t["columns"]
        where = places[name]
        con.execute(f"CREATE TABLE {where} (" + ", ".join(f'"{c["name"]}" {duck_type(c["type"])}' for c in cols) + ")")
        rows = [tuple(r[c["name"]] for c in cols) for _, r in sorted(data.get(name, {}).items())]
        if rows:
            con.executemany(f"INSERT INTO {where} VALUES (" + ", ".join("?" for _ in cols) + ")", rows)
    located = sorted(
        {(loc["catalog"] or "memory", loc["schema"] or "main") for t in m.tables.values() if (loc := t.get("location"))}
    )
    if located:
        located.append(("memory", "main"))
    view_errors = _create_views(con, views or [], dialect, located)
    status = {q["id"]: q["l0"] for q in plan["queries"]["items"]}
    results = []
    for qid, source, stmt in statements:
        sql = stmt.sql(dialect)
        try:
            if located:
                _use(con, (sessions or {}).get(source, (None, None)), located)
            duck_sql = sqlglot.transpile(sql, read=dialect, write="duckdb")[0]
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
