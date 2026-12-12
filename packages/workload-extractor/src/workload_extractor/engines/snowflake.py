"""Snowflake: INFORMATION_SCHEMA per database for schema, GET_DDL for CREATE statements,
SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY for history, metadata and computed aggregates for statistics.

Names: Snowflake stores unquoted identifiers in upper case, so names the customer types follow
name_case "upper" (unquoted upper-cased, quoted kept; applied by scope parsing). Include/exclude
patterns match ignoring case.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import parse_qsl, unquote, urlsplit

from ..scope import Scope, TableRef, matches
from ..sqlrender import Sql, UnsafeTemplateValue
from ..steps import DEFAULT_HISTORY_DAYS, Options, PerTable, Step
from .base import Engine

# column type classes, from INFORMATION_SCHEMA.COLUMNS types (see list_columns.sql.j2)
_TEXT = re.compile(r"^(TEXT|VARCHAR|STRING|CHAR|CHARACTER|NCHAR|NVARCHAR|NVARCHAR2|CHAR VARYING|NCHAR VARYING)\b", re.I)
_BINARY = re.compile(r"^(BINARY|VARBINARY)\b", re.I)
_NUMBER = re.compile(
    r"^(NUMBER|DECIMAL|DEC|NUMERIC|INT|INTEGER|BIGINT|SMALLINT|TINYINT|BYTEINT"
    r"|FLOAT|FLOAT4|FLOAT8|DOUBLE|DOUBLE PRECISION|REAL)\b",
    re.I,
)
_DATE = re.compile(r"^DATE\b", re.I)
_TIME = re.compile(r"^TIME\b", re.I)
_TS_NTZ = re.compile(r"^(TIMESTAMP_NTZ|TIMESTAMPNTZ|DATETIME|TIMESTAMP WITHOUT TIME ZONE|TIMESTAMP)\b", re.I)
_TS_TZ = re.compile(r"^(TIMESTAMP_LTZ|TIMESTAMP_TZ|TIMESTAMPLTZ|TIMESTAMPTZ|TIMESTAMP WITH (LOCAL )?TIME ZONE)\b", re.I)
_BOOLEAN = re.compile(r"^BOOLEAN\b", re.I)

QUANTILES = ("0", "0.01", "0.05", "0.25", "0.5", "0.75", "0.95", "0.99", "1")  # same points as DuckDB
SAMPLE_SEED = 42  # fixed: the same sample on every run
QUERY_TAG = "workload-extractor"  # set on sessions opened by connect(); such queries are left out of history

_TS_FMT = "YYYY-MM-DD HH24:MI:SS.FF9"
_EPOCH_DATE = "TO_DATE('1970-01-01')"
_ZERO_TIME = "TO_TIME('00:00:00')"

# connect(): URL query keys passed to the driver; secrets never come from the URL
_URL_KEYS = ("warehouse", "role", "schema", "authenticator")
PASSWORD_ENV = "SNOWFLAKE_PASSWORD"
TOKEN_ENV = "SNOWFLAKE_TOKEN"
PRIVATE_KEY_FILE_ENV = "SNOWFLAKE_PRIVATE_KEY_FILE"
PRIVATE_KEY_PWD_ENV = "SNOWFLAKE_PRIVATE_KEY_FILE_PWD"


@dataclass(frozen=True)
class _Source:
    info: Sql  # <db>.INFORMATION_SCHEMA, or the current database's INFORMATION_SCHEMA
    filter: Sql  # schema / table conditions for this database, include / exclude patterns


@dataclass(frozen=True)
class _Col:
    name: Sql  # column name as a string literal (output)
    ref: Sql  # quoted identifier
    n: Sql
    d: Sql | None
    length: Sql | None  # byte length expression, for text and binary columns
    lsum: Sql
    lmax: Sql
    minmax: bool
    top_values: bool
    mn: Sql
    mx: Sql
    mn_expr: Sql | None  # min / max as text
    mx_expr: Sql | None
    text: Sql  # the value as text, for top values
    qt: Sql
    qt_expr: Sql | None  # JSON array of the quantiles
    top: Sql


@dataclass(frozen=True)
class _Table:
    cat: Sql
    sch: Sql
    name: Sql
    ref: Sql
    cte: Sql
    columns: tuple[_Col, ...]


@dataclass(frozen=True)
class _Row:
    t: _Table
    c: _Col
    metric: str


@dataclass(frozen=True)
class _Ddl:
    cat: Sql
    sch: Sql
    name: Sql
    kind: Sql
    object_type: Sql  # 'TABLE' or 'VIEW' (VIEW covers materialized views)
    object_name: Sql  # the quoted name as a string literal


def glob_to_like(pattern: str) -> str:
    """A `*` / `?` name pattern as a LIKE pattern with escape character `!`. Character classes
    (`[...]`) have no LIKE equivalent and are refused."""
    if "[" in pattern:
        raise ValueError(f"pattern {pattern!r}: character classes ([...]) are not supported for Snowflake")
    out = []
    for ch in pattern:
        if ch == "*":
            out.append("%")
        elif ch == "?":
            out.append("_")
        elif ch in "%_!":
            out.append("!" + ch)
        else:
            out.append(ch)
    return "".join(out)


class SnowflakeEngine(Engine):
    name = "snowflake"
    dialect = "snowflake"
    name_case = "upper"  # unquoted names are stored upper case; patterns match ignoring case
    # history (filtered by database) and table metadata (filtered like list_tables) need only the request
    needs = {**Engine.needs, "query_history": "scope", "table_stats": "scope"}
    doc_example = {"schemas": ["MY_DB.MY_SCHEMA"]}

    # ---- scope -------------------------------------------------------------------------------
    def _catalogs(self, scope: Scope) -> list[str | None]:
        """Databases in scope, sorted; None is the session's current database."""
        found = {t.catalog for t in scope.tables} | {s.catalog for s in scope.schemas}
        return sorted(found, key=lambda c: (c is not None, c or ""))

    def _sources(self, scope: Scope) -> list[_Source]:
        """One INFORMATION_SCHEMA per database in scope (INFORMATION_SCHEMA is per database)."""
        q = self.q
        s, n = Sql("TABLE_SCHEMA"), Sql("TABLE_NAME")
        out = []
        for cat in self._catalogs(scope):
            terms = []
            for t in scope.tables:
                if t.catalog == cat:
                    terms.append(
                        f"({s} = {q.lit(t.schema) if t.schema else 'CURRENT_SCHEMA()'} AND {n} = {q.lit(t.name)})"
                    )
            for sc in scope.schemas:
                if sc.catalog == cat:
                    terms.append("TRUE" if sc.schema is None else f"({s} = {q.lit(sc.schema)})")
            cond = f"{s} <> 'INFORMATION_SCHEMA' AND (" + " OR ".join(terms) + ")"
            if scope.include:
                cond += " AND (" + " OR ".join(self._like(n, p) for p in scope.include) + ")"
            if scope.exclude:
                cond += " AND NOT (" + " OR ".join(self._like(n, p) for p in scope.exclude) + ")"
            info = Sql(f"{q.ident(cat)}.INFORMATION_SCHEMA" if cat is not None else "INFORMATION_SCHEMA")
            out.append(_Source(info, Sql(cond)))
        return out

    def _like(self, col: str, pattern: str) -> str:
        return f"{col} ILIKE {self.q.lit(glob_to_like(pattern))} ESCAPE '!'"

    def _db_filter(self, scope: Scope) -> Sql:
        """History: queries whose session database is in scope."""
        dbs = [self.q.lit(c) if c is not None else Sql("CURRENT_DATABASE()") for c in self._catalogs(scope)]
        return Sql("DATABASE_NAME IN (" + ", ".join(dbs) + ")")

    def _window(self, opts: Options) -> tuple[Sql, Sql]:
        if opts.window is None:
            return (
                Sql(f"DATEADD(day, -{self.q.num(DEFAULT_HISTORY_DAYS)}, CURRENT_TIMESTAMP())"),
                Sql("CURRENT_TIMESTAMP()"),
            )
        start, end = (
            Sql(f"TO_TIMESTAMP_TZ({self.q.lit(v + ' +00:00')}, 'YYYY-MM-DD HH24:MI:SS TZH:TZM')") for v in opts.window
        )
        return start, end

    # ---- steps -------------------------------------------------------------------------------
    def step_sql(self, step, scope, opts, tables, columns):  # signature: see Engine.step_sql
        if step == "context":
            return self.render_template("context.sql.j2")
        if step in ("list_tables", "list_columns", "table_stats"):
            return self.render_template(f"{step}.sql.j2", sources=self._sources(scope))
        if step == "ddl":
            return self._ddl_per_table(tables or [])
        if step == "query_history":
            start, end = self._window(opts)
            return self.render_template(
                "query_history.sql.j2",
                start=start,
                end=end,
                db_filter=self._db_filter(scope),
                query_tag=self.q.lit(QUERY_TAG),
            )
        if step == "column_stats":
            return self._column_stats([t for t in tables or [] if t.kind == "table"], columns or {}, opts)
        raise ValueError(f"unknown step {step}")

    def _ddl_item(self, t: TableRef) -> _Ddl:
        q = self.q
        return _Ddl(
            q.lit(t.catalog),
            q.lit(t.schema),
            q.lit(t.name),
            q.lit(t.kind),
            q.lit("TABLE" if t.kind == "table" else "VIEW"),
            q.lit(q.table(t)),  # GET_DDL takes the quoted name as a string constant
        )

    def _ddl_per_table(self, tables: list[TableRef]) -> PerTable:
        """One GET_DDL query per table, so one table that cannot be read (no privilege, dropped since
        listing, secure view) is counted in the step note instead of failing every table."""
        return PerTable(tuple((t, self.render_template("ddl_table.sql.j2", t=self._ddl_item(t))) for t in tables))

    def _column_stats(self, base: list[TableRef], columns: dict, opts: Options) -> Sql | None:
        q = self.q
        tables, rows = [], []
        for k, t in enumerate(base):
            cols = []
            for i, entry in enumerate(columns.get(t.key(), [])):
                name, dtype = entry.column, entry.data_type
                if opts.stats_columns_include and not any(
                    matches(name, p, self.name_case) for p in opts.stats_columns_include
                ):
                    continue
                if any(matches(name, p, self.name_case) for p in opts.stats_columns_exclude):
                    continue
                cols.append(self._col(name, dtype, f"t{k}c{i}"))
            if not cols:
                continue
            tab = _Table(q.lit(t.catalog), q.lit(t.schema), q.lit(t.name), q.table(t), q.ident(f"t{k}"), tuple(cols))
            tables.append(tab)
            for c in cols:
                metrics = ["rows_examined", "null_count"]
                if c.d is not None:
                    metrics.append("distinct_count")
                if c.length is not None:
                    metrics += ["avg_length", "max_length"]
                if opts.stats_values and c.minmax:
                    metrics += ["min", "max"]
                if opts.stats_values and c.top_values:
                    metrics.append("top_values")
                if opts.stats_values and c.qt_expr is not None:
                    metrics.append("quantiles")
                rows += [_Row(tab, c, m) for m in metrics]
        if not rows:
            return None
        sample = Sql("")
        if opts.stats_sample is not None:
            sample = Sql(f" SAMPLE BERNOULLI ({q.num(opts.stats_sample)}) SEED ({SAMPLE_SEED})")
        source = q.lit("computed_sample" if opts.stats_sample is not None else "computed")
        return self.render_template(
            "column_stats.sql.j2", tables=tables, rows=rows, values=opts.stats_values, sample=sample, source=source
        )

    def _col(self, name: str, dtype: str, alias: str) -> _Col:
        """Statistics expressions for one column, by its type class."""
        q = self.q
        ref = q.ident(name)
        kind = _type_class(dtype)
        scalar = kind != "other"
        length = Sql(f"OCTET_LENGTH({ref})") if kind in ("text", "binary") else None
        minmax = kind in ("text", "binary", "number", "date", "time", "ts_ntz", "ts_tz")
        return _Col(
            name=q.lit(name),
            ref=ref,
            n=q.ident(alias + "_n"),
            d=q.ident(alias + "_d") if scalar else None,
            length=length,
            lsum=q.ident(alias + "_lsum"),
            lmax=q.ident(alias + "_lmax"),
            minmax=minmax,
            top_values=scalar,
            mn=q.ident(alias + "_min"),
            mx=q.ident(alias + "_max"),
            mn_expr=_as_text(f"MIN({ref})", kind) if minmax else None,
            mx_expr=_as_text(f"MAX({ref})", kind) if minmax else None,
            text=_as_text(ref, kind),
            qt=q.ident(alias + "_q"),
            qt_expr=_quantiles(ref, kind),
            top=q.ident(alias + "_top"),
        )

    # ---- execution ---------------------------------------------------------------------------
    def connect(self, url: str) -> Any:
        """`snowflake://<user>@<account>/<database>?warehouse=..&role=..&schema=..&authenticator=..`.

        The password comes from SNOWFLAKE_PASSWORD, an OAuth token (authenticator=oauth) from
        SNOWFLAKE_TOKEN, or a key pair from SNOWFLAKE_PRIVATE_KEY_FILE (+ SNOWFLAKE_PRIVATE_KEY_FILE_PWD);
        authenticator=externalbrowser opens a browser for SSO. The URL never carries a secret.
        For anything else, open the connection yourself and pass connection=."""
        import snowflake.connector

        return snowflake.connector.connect(**connect_args(url, os.environ))

    def target(self, url: str | None) -> str | None:
        if url is None:
            return None
        u = urlsplit(url)
        return f"snowflake://{u.hostname}{u.path}" if u.hostname else None

    # ---- script ------------------------------------------------------------------------------
    def per_table_lines(self, st: Step, out_dir: str) -> list[str]:
        """Script form of the DDL step: one query for all tables (saved as ddl.jsonl), easier to run
        by hand than one result file per table. If a table cannot be read, delete its line."""
        if st.name != "ddl":
            return super().per_table_lines(st, out_dir)
        sql = self.render_template("ddl.sql.j2", tables=[self._ddl_item(t) for t, _ in st.per_table])
        return [f"-- step {st.name}: save as {out_dir}/{st.output}", sql + ";", ""]

    def script(self, steps: list[Step], out_dir: str, request: dict) -> str:
        """The generic form, with Snowflake instructions in its header."""
        text = super().script(steps, out_dir, request)
        head, rest = text.split("\n", 1)
        note = [
            "-- Run each query in a Snowsight worksheet (or SnowSQL / Snowflake CLI) with a role that has the",
            "-- privileges listed on the Snowflake page of the extraction guide. Every query only reads metadata,",
            "-- query history or aggregates; none returns table rows.",
        ]
        return "\n".join([head, *note, rest])


def connect_args(url: str, env: Any) -> dict[str, Any]:
    """Driver arguments for a snowflake:// URL; secrets come only from `env`."""
    u = urlsplit(url)
    if u.scheme != "snowflake" or not u.hostname:
        raise ValueError("Snowflake URL must look like snowflake://<user>@<account>/<database>?warehouse=<wh>")
    if u.password is not None:
        raise ValueError(f"do not put a password in the URL; set {PASSWORD_ENV} instead")
    if not u.username:
        raise ValueError("Snowflake URL needs a user: snowflake://<user>@<account>/...")
    args: dict[str, Any] = {"account": u.hostname, "user": unquote(u.username)}
    db = unquote(u.path.strip("/"))
    if db:
        args["database"] = db
    for key, value in parse_qsl(u.query, keep_blank_values=True):
        if key not in _URL_KEYS:
            raise ValueError(f"unsupported Snowflake URL option {key!r}; supported: {', '.join(_URL_KEYS)}")
        args[key] = value
    auth = args.get("authenticator", "").lower()
    if auth == "oauth":
        if not env.get(TOKEN_ENV):
            raise ValueError(f"authenticator=oauth needs the token in {TOKEN_ENV}")
        args["token"] = env[TOKEN_ENV]
    elif auth == "externalbrowser":
        pass
    elif auth:
        raise ValueError("authenticator must be externalbrowser or oauth; for others pass connection=")
    elif env.get(PRIVATE_KEY_FILE_ENV):
        args["private_key_file"] = env[PRIVATE_KEY_FILE_ENV]
        if env.get(PRIVATE_KEY_PWD_ENV):
            args["private_key_file_pwd"] = env[PRIVATE_KEY_PWD_ENV]
    elif env.get(PASSWORD_ENV):
        args["password"] = env[PASSWORD_ENV]
    else:
        raise ValueError(
            f"no credentials: set {PASSWORD_ENV} or {PRIVATE_KEY_FILE_ENV}, use authenticator=externalbrowser,"
            " or pass connection="
        )
    args["session_parameters"] = {"QUERY_TAG": QUERY_TAG}
    return args


def _type_class(dtype: str) -> str:
    for kind, pat in (
        ("text", _TEXT),
        ("binary", _BINARY),
        ("number", _NUMBER),
        ("date", _DATE),
        ("ts_tz", _TS_TZ),
        ("ts_ntz", _TS_NTZ),
        ("time", _TIME),
        ("boolean", _BOOLEAN),
    ):
        if pat.match(dtype.strip()):
            return kind
    return "other"  # VARIANT, OBJECT, ARRAY, MAP, GEOGRAPHY, GEOMETRY, VECTOR, ...: row and null counts only


def _as_text(expr: str, kind: str) -> Sql:
    """A value as text, independent of session output formats. Time zone types are shown in UTC."""
    if kind == "date":
        return Sql(f"TO_VARCHAR({expr}, 'YYYY-MM-DD')")
    if kind == "time":
        return Sql(f"TO_VARCHAR({expr}, 'HH24:MI:SS.FF9')")
    if kind == "ts_ntz":
        return Sql(f"TO_VARCHAR({expr}, '{_TS_FMT}')")
    if kind == "ts_tz":
        return Sql(f"TO_VARCHAR(CONVERT_TIMEZONE('UTC', {expr}), '{_TS_FMT} TZH:TZM')")
    if kind == "binary":
        return Sql(f"TO_VARCHAR({expr}, 'HEX')")
    return Sql(f"CAST({expr} AS VARCHAR)")


def _quantiles(ref: str, kind: str) -> Sql | None:
    """JSON array of discrete quantiles. Dates and timestamps go through a number (days, epoch
    nanoseconds) so PERCENTILE_DISC only ever orders numbers; the result is turned back into text."""

    def disc(p: str, key: str) -> str:
        if p not in QUANTILES:
            raise UnsafeTemplateValue(p)
        return f"PERCENTILE_DISC({p}) WITHIN GROUP (ORDER BY {key})"

    if kind == "number":
        parts = [disc(p, ref) for p in QUANTILES]
    elif kind == "date":
        key = f"DATEDIFF(day, {_EPOCH_DATE}, {ref})"
        parts = [f"TO_VARCHAR(DATEADD(day, {disc(p, key)}, {_EPOCH_DATE}), 'YYYY-MM-DD')" for p in QUANTILES]
    elif kind == "ts_ntz":
        key = f"DATE_PART(epoch_nanosecond, {ref})"
        parts = [f"TO_VARCHAR(TO_TIMESTAMP_NTZ({disc(p, key)}, 9), '{_TS_FMT}')" for p in QUANTILES]
    elif kind == "ts_tz":
        key = f"DATE_PART(epoch_nanosecond, {ref})"
        parts = [f"TO_VARCHAR(TO_TIMESTAMP_NTZ({disc(p, key)}, 9), '{_TS_FMT}') || ' +00:00'" for p in QUANTILES]
    elif kind == "time":
        key = f"DATEDIFF(nanosecond, {_ZERO_TIME}, {ref})"
        parts = [f"TO_VARCHAR(TIMEADD(nanosecond, {disc(p, key)}, {_ZERO_TIME}), 'HH24:MI:SS.FF9')" for p in QUANTILES]
    else:
        return None
    return Sql(f"CASE WHEN COUNT({ref}) > 0 THEN TO_JSON(ARRAY_CONSTRUCT(" + ", ".join(parts) + ")) END")


ENGINE = SnowflakeEngine
