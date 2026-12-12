"""ClickHouse: system tables for schema and history, metadata and computed aggregates for statistics.

ClickHouse has databases only, no catalogs: a database is the bundle's `schema` and `catalog` is
always NULL. Names are `database.table` (or `table` in the current database); `schemas` are
database names.
"""

from __future__ import annotations

import json
import os
import re
import shlex
from dataclasses import dataclass
from decimal import ROUND_FLOOR, Decimal
from typing import Any
from urllib.parse import unquote, urlsplit

from ..scope import Scope, ScopeError, TableRef, matches
from ..sqlrender import Sql, check_read_only
from ..steps import DEFAULT_HISTORY_DAYS, SPEC_BY_NAME, Options, Step
from .base import Engine

# type classes, matched on the type with its Nullable(...) / LowCardinality(...) wrappers removed
_NESTED = re.compile(
    r"^(Array|Map|Tuple|Nested|Object|JSON|Variant|Dynamic|AggregateFunction|SimpleAggregateFunction|Point|Ring"
    r"|LineString|MultiLineString|Polygon|MultiPolygon|Geometry|Nothing|QBit)\b"
)
_TEXT = re.compile(r"^(String|FixedString)\b")
_ENUM = re.compile(r"^Enum(8|16)?\b")
_NUMBER = re.compile(r"^(U?Int(8|16|32|64|128|256)|Decimal(32|64|128|256)?)\b")
_FLOAT = re.compile(r"^(Float32|Float64|BFloat16)\b")
_TEMPORAL = re.compile(r"^(Date|Date32|DateTime|DateTime64|Time|Time64)\b")
_WRAPPER = re.compile(r"^(Nullable|LowCardinality)\((.*)\)$", re.S)

SAMPLE_MODULUS = 1_000_000  # a row is in a p % sample when hash(row) % modulus < p * modulus / 100
MARKER = "/* workload-extractor */"  # starts every extraction query; history leaves such queries out

# ORDER BY of each step: a total order on the step's output columns, shared by the step's query
# and the script form (which re-reads the step's rows to format them).
ORDER = {
    "list_tables": '"schema", "name"',
    "list_columns": '"schema", "table", toUInt64("ordinal")',
    "ddl": '"schema", "name"',
    "query_history": '"started_at", "query_id"',
    "table_stats": '"schema", "table", "metric"',
    "column_stats": '"schema", "table", "column", "metric"',
}


def base_type(data_type: str) -> str:
    """The type without Nullable(...) and LowCardinality(...) wrappers."""
    t = data_type.strip()
    while m := _WRAPPER.match(t):
        t = m.group(2).strip()
    return t


def glob_regex(pattern: str) -> str:
    """An re2 regular expression that matches exactly what scope.matches(name, pattern, "exact") matches."""
    out, i, n = ["(?s)^"], 0, len(pattern)  # not ^(?s:...)$: ClickHouse 24.8 mismatches that form
    while i < n:
        c = pattern[i]
        i += 1
        if c == "*":
            out.append(".*")
        elif c == "?":
            out.append(".")
        elif c == "[":
            j = i
            if j < n and pattern[j] == "!":
                j += 1
            if j < n and pattern[j] == "]":
                j += 1
            while j < n and pattern[j] != "]":
                j += 1
            if j >= n:
                out.append(r"\[")
                continue
            body, i = pattern[i:j], j + 1
            neg = body.startswith("!")
            if neg:
                body = body[1:]
            # a range a-z stays a range; every other character is literal
            parts, k = [], 0
            while k < len(body):
                if k + 2 < len(body) and body[k + 1] == "-":
                    lo, hi = body[k], body[k + 2]
                    if lo <= hi:
                        parts.append(f"{_class_char(lo)}-{_class_char(hi)}")
                    k += 3
                else:
                    parts.append(_class_char(body[k]))
                    k += 1
            if not parts:  # an empty set ([!] matches any character, [] is not reachable)
                out.append("." if neg else "[^\\x00-\\x{10FFFF}]")
            else:
                out.append("[" + ("^" if neg else "") + "".join(parts) + "]")
        else:
            out.append("\\" + c if c in _SPECIAL else c)
    out.append("$")
    return "".join(out)


_SPECIAL = set("\\.^$|?*+()[]{}")


_IDENT = re.compile(r"[A-Za-z_][0-9A-Za-z_]*")
_BACKQUOTE_ESCAPES = {c: "\\" + e for c, e in zip("\\`\b\f\n\r\t\0", "\\`bfnrt0", strict=True)}
_JSON_ESCAPES = {c: "\\" + e for c, e in zip('\\"\n\r\t\b\f', '\\"nrtbf', strict=True)}


def name_forms(name: str) -> list[str]:
    """How ClickHouse may write a name in query_log.tables / databases: backquoted (escaped as
    ClickHouse escapes it) and, for a plain identifier, also as it is (keywords are quoted)."""
    quoted = "`" + "".join(_BACKQUOTE_ESCAPES.get(c, c) for c in name) + "`"
    return [name, quoted] if _IDENT.fullmatch(name) else [quoted]


def _class_char(c: str) -> str:
    return "\\" + c if c in "\\]^-[" else c


@dataclass(frozen=True)
class _Col:
    name: Sql  # column name as a string literal (output)
    ref: Sql  # quoted identifier
    n: Sql
    d: Sql | None
    length: Sql | None  # byte length expression, for text and enum columns
    lsum: Sql
    lmax: Sql
    ordered: bool
    qfmt: Sql | None  # JSON text of one quantile value `__wdg_x`, for numeric and temporal columns
    mn: Sql
    mx: Sql
    qt: Sql


@dataclass(frozen=True)
class _Row:
    c: _Col
    metric: str


@dataclass(frozen=True)
class _Table:
    sch: Sql
    name: Sql
    ref: Sql
    columns: tuple[_Col, ...]
    rows: tuple[_Row, ...]
    sample_where: Sql  # " WHERE <sample>" or ""
    sample_and: Sql  # " AND <sample>" or ""


class ClickHouse(Engine):
    name = "clickhouse"
    dialect = "clickhouse"
    needs = {**Engine.needs, "ddl": "scope", "query_history": "scope"}  # both come from system tables
    name_case = "exact"  # identifiers are case-sensitive; patterns match case-sensitively
    doc_example = {"schemas": ["my_database"]}
    script_language = "sh"

    # ---- scope -------------------------------------------------------------------------------
    @staticmethod
    def check_scope(scope: Scope) -> None:
        for t in scope.tables:
            if t.catalog is not None:
                raise ScopeError(
                    f"ClickHouse has no catalogs: name tables as database.table, not {t.catalog}.{t.schema}.{t.name}"
                )
        for s in scope.schemas:
            if s.catalog is not None or s.schema is None:
                what = f"{s.catalog}.*" if s.schema is None else f"{s.catalog}.{s.schema}"
                raise ScopeError(f"ClickHouse has no catalogs: give database names as schemas, not {what}")

    def _db(self, schema: str | None) -> str:
        return self.q.lit(schema) if schema is not None else "currentDatabase()"

    def scope_filter(self, scope: Scope, db_col: str, name_col: str) -> Sql:
        q = self.q
        d, n = q.ident(db_col), q.ident(name_col)
        terms = [f"({d} = {self._db(t.schema)} AND {n} = {q.lit(t.name)})" for t in scope.tables]
        terms += [f"({d} = {q.lit(s.schema)})" for s in scope.schemas]
        out = "(" + " OR ".join(terms) + ")"
        if scope.include:
            out += " AND (" + " OR ".join(f"match({n}, {q.lit(glob_regex(p))})" for p in scope.include) + ")"
        if scope.exclude:
            out += " AND NOT (" + " OR ".join(f"match({n}, {q.lit(glob_regex(p))})" for p in scope.exclude) + ")"
        return Sql(out)

    def tables_filter(self, tables: list[TableRef], db_col: str, name_col: str) -> Sql:
        d, n = self.q.ident(db_col), self.q.ident(name_col)
        return Sql(
            "(" + " OR ".join(f"({d} = {self._db(t.schema)} AND {n} = {self.q.lit(t.name)})" for t in tables) + ")"
        )

    def history_filter(self, scope: Scope) -> Sql:
        """Queries that read a table in scope. query_log names a table as database.table, each part
        backquoted when ClickHouse thinks it needs it (not an identifier, or a keyword); both forms
        are matched."""
        q = self.q
        if scope.tables:
            names = []
            for t in scope.tables:
                if t.schema is None:
                    db = "currentDatabase()"
                    bs = "\\"
                    esc = f"replaceAll(replaceAll({db}, {q.lit(bs)}, {q.lit(bs * 2)}), '`', {q.lit(bs + '`')})"
                    dbs = [db, f"concat('`', {esc}, '`')"]
                else:
                    dbs = [q.lit(f) for f in name_forms(t.schema)]
                names += [f"concat({d}, '.', {q.lit(f)})" for d in dbs for f in name_forms(t.name)]
            return Sql(f'hasAny("ql"."tables", [{", ".join(names)}])')
        names = [q.lit(f) for s in scope.schemas for f in name_forms(s.schema or "")]
        return Sql(f'hasAny("ql"."databases", [{", ".join(names)}])')

    def history_window(self, opts: Options) -> Sql:
        """Queries started in the window (UTC; start inclusive, end exclusive). event_date (the
        partition key, in server time) only prunes, with a day of margin for the server's zone."""
        t = '"ql"."query_start_time"'
        if opts.window is None:
            days = int(DEFAULT_HISTORY_DAYS)
            return Sql(f'"ql"."event_date" >= today() - {days + 1} AND {t} >= now() - INTERVAL {days} DAY')
        start, end = opts.window
        if not all(re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", v) for v in (start, end)):
            raise ValueError(f"window values must be UTC 'YYYY-MM-DD HH:MM:SS', got {opts.window!r}")
        s, e = self.q.lit(start), self.q.lit(end)
        return Sql(
            f'"ql"."event_date" >= toDate(toDateTime({s}, \'UTC\')) - 1'
            f" AND {t} >= toDateTime({s}, 'UTC') AND {t} < toDateTime({e}, 'UTC')"
        )

    # ---- steps -------------------------------------------------------------------------------
    def step_sql(self, step, scope, opts, tables, columns):  # signature: see Engine.step_sql
        self.check_scope(scope)
        order = Sql(ORDER.get(step, ""))
        if step == "context":
            return self.render_template("context.sql.j2")
        if step == "list_tables":
            return self.render_template(
                "list_tables.sql.j2", table_filter=self.scope_filter(scope, "database", "name"), order=order
            )
        if step == "list_columns":
            return self.render_template(
                "list_columns.sql.j2", column_filter=self.scope_filter(scope, "database", "table"), order=order
            )
        if step == "ddl":
            return self.render_template(
                "ddl.sql.j2", table_filter=self.scope_filter(scope, "database", "name"), order=order
            )
        if step == "query_history":
            return self.render_template(
                "query_history.sql.j2",
                window=self.history_window(opts),
                history_filter=self.history_filter(scope),
                order=order,
            )
        base = [t for t in tables or [] if t.kind == "table"]
        if step == "table_stats":
            if not base:
                return None
            return self.render_template(
                "table_stats.sql.j2",
                table_filter=self.tables_filter(base, "database", "name"),
                parts_filter=self.tables_filter(base, "database", "table"),
                order=order,
            )
        if step == "column_stats":
            return self._column_stats(base, columns or {}, opts, order)
        raise ValueError(f"unknown step {step}")

    def _column(self, k: int, i: int, name: str, dtype: str) -> _Col:
        q = self.q
        ref = q.ident(name)
        t = base_type(dtype)
        nested = bool(_NESTED.match(t))
        if _TEXT.match(t):
            length = Sql(f"length({ref})")
        elif _ENUM.match(t):
            length = Sql(f"length(toString({ref}))")
        else:
            length = None
        if _NUMBER.match(t):
            qfmt = Sql("toString(__wdg_x)")
        elif _FLOAT.match(t):
            qfmt = Sql("if(isFinite(__wdg_x), toString(__wdg_x), 'null')")
        elif _TEMPORAL.match(t):
            qfmt = Sql("concat('\"', toString(__wdg_x), '\"')")
        else:
            qfmt = None
        a = f"__wdg_t{k}c{i}"
        return _Col(
            name=q.lit(name),
            ref=ref,
            n=q.ident(a + "_n"),
            d=None if nested else q.ident(a + "_d"),
            length=None if nested else length,
            lsum=q.ident(a + "_lsum"),
            lmax=q.ident(a + "_lmax"),
            ordered=not nested,
            qfmt=None if nested else qfmt,
            mn=q.ident(a + "_min"),
            mx=q.ident(a + "_max"),
            qt=q.ident(a + "_q"),
        )

    def _sample(self, all_columns: list[Any], opts: Options) -> Sql | None:
        """Deterministic row sample: a hash of the row's values (every column the table lists, as
        one tuple: cityHash64 of a NULL argument is NULL, of a tuple holding NULL is not). The same
        rows on every run; identical rows are all in or all out."""
        if opts.stats_sample is None:
            return None
        threshold = (opts.stats_sample * SAMPLE_MODULUS / 100).to_integral_value(rounding=ROUND_FLOOR)
        cols = ", ".join(self.q.ident(e.column) for e in all_columns)
        return Sql(f"cityHash64(tuple({cols})) % {SAMPLE_MODULUS} < {self.q.num(Decimal(threshold))}")

    def _column_stats(self, base: list[TableRef], columns: dict, opts: Options, order: Sql) -> Sql | None:
        q = self.q
        tables = []
        for k, t in enumerate(base):
            entries = columns.get(t.key(), [])
            cols = []
            for i, entry in enumerate(entries):
                name = entry.column
                if opts.stats_columns_include and not any(
                    matches(name, p, self.name_case) for p in opts.stats_columns_include
                ):
                    continue
                if any(matches(name, p, self.name_case) for p in opts.stats_columns_exclude):
                    continue
                cols.append(self._column(k, i, name, entry.data_type))
            if not cols:
                continue
            rows = []
            for c in cols:
                metrics = ["rows_examined", "null_count"]
                if c.d is not None:
                    metrics.append("distinct_count")
                if c.length is not None:
                    metrics += ["avg_length", "max_length"]
                if opts.stats_values and c.ordered:
                    metrics += ["min", "max", "top_values"]
                if opts.stats_values and c.qfmt is not None:
                    metrics.append("quantiles")
                rows += [_Row(c, m) for m in metrics]
            sample = self._sample(entries, opts)
            tables.append(
                _Table(
                    sch=q.lit(t.schema),
                    name=q.lit(t.name),
                    ref=q.table(t),
                    columns=tuple(cols),
                    rows=tuple(rows),
                    sample_where=Sql(f" WHERE {sample}") if sample else Sql(""),
                    sample_and=Sql(f" AND {sample}") if sample else Sql(""),
                )
            )
        if not tables:
            return None
        source = q.lit("computed_sample" if opts.stats_sample is not None else "computed")
        return self.render_template(
            "column_stats.sql.j2", tables=tables, values=opts.stats_values, source=source, order=order
        )

    # ---- execution ---------------------------------------------------------------------------
    def connect(self, url: str) -> Any:
        """clickhouse://<user>@<host>[:port][/<database>] (HTTP, port 8123) or clickhouses://...
        (HTTPS, port 8443). The password comes from CLICKHOUSE_PASSWORD. Every query runs with
        readonly=1."""
        p = urlsplit(url)
        if p.scheme not in ("clickhouse", "clickhouses"):
            raise ValueError("ClickHouse URL must look like clickhouse://<user>@<host>:8123/<database>")
        if p.password is not None:
            raise ValueError("do not put the password in the URL; set CLICKHOUSE_PASSWORD instead")
        if p.query or p.fragment or not p.hostname:
            raise ValueError("ClickHouse URL must look like clickhouse://<user>@<host>:8123/<database>")
        secure = p.scheme == "clickhouses"
        import clickhouse_connect

        client = clickhouse_connect.get_client(
            host=p.hostname,
            port=p.port or (8443 if secure else 8123),
            username=unquote(p.username) if p.username else "default",
            password=os.environ.get("CLICKHOUSE_PASSWORD", ""),
            database=unquote(p.path.lstrip("/")) or None,
            secure=secure,
            settings={"readonly": 1},
        )
        return Connection(client)

    def target(self, url: str | None) -> str | None:
        if url is None:
            return None
        p = urlsplit(url)
        secure = p.scheme == "clickhouses"
        return f"{p.hostname}:{p.port or (8443 if secure else 8123)}"

    # ---- script ------------------------------------------------------------------------------
    def script(self, steps: list[Step], out_dir: str, request: dict) -> str:
        """A shell script that runs every step with clickhouse-client and writes the files.

        ClickHouse's own CSV and JSON output differ from the library's in details (NULL as \\N,
        JSON escapes), so each step's rows are formatted into CSV or JSON Lines in SQL, exactly as
        the library writes them, and printed unchanged (TSVRaw)."""
        lines = [
            "#!/bin/sh",
            "# workload-extractor: ClickHouse extraction script",
            "# It only reads (every query runs with readonly=1) and writes the files below. Run it with",
            "# the clickhouse-client connection options you normally use; the password can come from",
            "# CLICKHOUSE_PASSWORD (recent clients) or the client's config file:",
            "#   sh extract_clickhouse.sh --host <host> --secure --user <user>",
            "# request: " + json.dumps(request, sort_keys=True),
            "",
            "set -u",
            f"OUT={shlex.quote(out_dir)}",
            'mkdir -p "$OUT"',
            "",
        ]
        for st in steps:
            target = f"$OUT/{st.output}"
            lines.append(_comment(f"step {st.name} -> {out_dir}/{st.output}"))
            if st.status != "ready" or not st.sql:
                lines += [_comment(f"{st.status}: {st.note}"), ""]
                continue
            if st.per_table:  # not used by this engine: DDL comes from system.tables
                raise ValueError(f"step {st.name}: per-table steps are not supported in the ClickHouse script")
            sql = self.format_rows(st)
            end = "WDG_SQL"
            while end in sql.split("\n"):
                end += "_"
            cols = SPEC_BY_NAME[st.name].model.columns()
            if st.output.endswith(".csv"):
                header = ",".join(f'"{c}"' for c in cols)
                lines.append(f"printf '%s\\n' '{header}' > \"{target}\"")
            else:
                lines.append(f': > "{target}"')
            lines += [
                f'clickhouse-client "$@" --readonly=1 --format=TSVRaw >> "{target}" <<\'{end}\' ||'
                f' {{ rm -f "{target}"; echo "workload-extractor: step {st.name} failed" >&2; }}',
                sql,
                end,
                "",
            ]
        return "\n".join(lines)

    def format_rows(self, st: Step) -> Sql:
        """The step's query, wrapped to return each row as one line of the step's file, formatted
        exactly as bundle_io.write_rows formats it (CSV: every value quoted, NULL empty; JSON
        Lines: compact, the escapes of Python's json.dumps)."""
        cols = SPEC_BY_NAME[st.name].model.columns()
        q = self.q
        values = "[" + ", ".join(q.ident(c) for c in cols) + "]"
        v = "assumeNotNull(__wdg_v)"
        if st.output.endswith(".csv"):
            each = f"if(isNull(__wdg_v), '', concat('\"', replaceAll({v}, '\"', '\"\"'), '\"'))"
            line = f"arrayStringConcat(arrayMap(__wdg_v -> {each}, {values}), ',')"
        else:
            keys = "[" + ", ".join(q.lit(json.dumps(c) + ":") for c in cols) + "]"
            each = f"concat(__wdg_k, if(isNull(__wdg_v), 'null', {self._json_string(v)}))"
            line = (
                f"concat('{{', arrayStringConcat(arrayMap((__wdg_k, __wdg_v) -> {each}, {keys}, {values}), ','), '}}')"
            )
        sql = f'{MARKER}\nSELECT {line} AS "__wdg_line"\nFROM (\n{st.sql}\n)'
        if st.name in ORDER:
            sql += f"\nORDER BY {ORDER[st.name]}"
        check_read_only(sql, self.dialect)
        return Sql(sql)

    def _json_string(self, v: str) -> str:
        """JSON string literal of v, as json.dumps(..., ensure_ascii=False) writes it: backslash,
        quote and the short escapes, other control characters as \\u00xx (lower case), the rest
        unchanged. Strings without control characters take the fast path."""
        q = self.q
        bs = "\\"
        fast = f"replaceAll(replaceAll({v}, {q.lit(bs)}, {q.lit(bs * 2)}), '\"', {q.lit(bs + '"')})"
        cases = ", ".join(f"__wdg_ch = {q.lit(k)}, {q.lit(e)}" for k, e in _JSON_ESCAPES.items())
        each = (
            f"arrayStringConcat(arrayMap(__wdg_ch -> multiIf({cases}, __wdg_ch < ' ',"
            f" concat({q.lit(bs + 'u00')}, lower(hex(__wdg_ch))), __wdg_ch), splitByRegexp('', {v})))"
        )
        control = q.lit("[" + bs + "x00-" + bs + "x1f]")
        return f"concat('\"', if(match({v}, {control}), {each}, {fast}), '\"')"


class _Cursor:
    """The DB-API cursor subset the extractor uses, on a clickhouse-connect client. Queries are
    sent as they are (the driver's DB-API cursor would turn %% into % in them)."""

    def __init__(self, client: Any):
        self._client = client
        self._rows: list[Any] = []
        self._i = 0
        self.description: list[tuple] | None = None

    def execute(self, sql: str) -> None:
        result = self._client.query(sql)
        names = list(result.column_names)
        if not names:  # an empty result carries no column names: ask for the query's columns
            names = [row[0] for row in self._client.query(f"DESCRIBE TABLE (\n{sql}\n)").result_rows]
        self.description = [(n, None, None, None, None, None, None) for n in names]
        self._rows, self._i = list(result.result_rows), 0

    def fetchall(self) -> list[Any]:
        rows, self._i = self._rows[self._i :], len(self._rows)
        return rows

    def fetchone(self) -> Any:
        if self._i >= len(self._rows):
            return None
        self._i += 1
        return self._rows[self._i - 1]

    def close(self) -> None:
        self._rows = []


class Connection:
    """A clickhouse-connect client as the DB-API connection `extract.run(connection=...)` takes:

    client = clickhouse_connect.get_client(host=..., username=..., password=..., settings={"readonly": 1})
    extract.run("clickhouse", connection=Connection(client), ...)
    """

    def __init__(self, client: Any):
        self.client = client

    def cursor(self) -> _Cursor:
        return _Cursor(self.client)

    def close(self) -> None:
        self.client.close()


ENGINE = ClickHouse


def _comment(text: str) -> str:
    """A shell comment on one line: a line break in the text would end the comment."""
    return "# " + " ".join(text.splitlines())
