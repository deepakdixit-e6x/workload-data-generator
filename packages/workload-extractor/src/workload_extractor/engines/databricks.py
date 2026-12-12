"""Databricks (Unity Catalog): information_schema for schema, SHOW CREATE TABLE for DDL,
system.query.history for history, computed aggregates for statistics."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import unquote, urlsplit

from ..scope import Scope, TableRef, matches
from ..sqlrender import Sql, check_show_create
from ..steps import DEFAULT_HISTORY_DAYS, Options, PerTable
from .base import Engine

# information_schema.columns.full_data_type, e.g. "string", "decimal(12,2)", "array<int>"
_NESTED = re.compile(r"^(array|map|struct|variant|object|geography|geometry)\b", re.I)
_TEXT = re.compile(r"^(string|varchar|char)\b", re.I)
_BYTES = re.compile(r"^binary\b", re.I)
_QUANTILE = re.compile(
    r"^(tinyint|byte|smallint|short|int|integer|bigint|long|float|real|double|decimal|dec|numeric|date|timestamp"
    r"|timestamp_ntz|timestamp_ltz)\b",
    re.I,
)
_ORDERED = re.compile(r"^(boolean|interval)\b", re.I)  # comparable, but no quantiles
_INSTANT = re.compile(r"^(timestamp|timestamp_ltz)$", re.I)  # shown in the session time zone

SAMPLE_SEED = 42  # fixed: the same sample on every run
UTC_ISO = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"
TOKEN_ENV = "DATABRICKS_TOKEN"
# information_schema.tables.table_type -> bundle kind. FOREIGN (federated) tables are left out:
# extract them from the system that holds them.
TABLE_TYPES = {
    "MANAGED": "table",
    "EXTERNAL": "table",
    "MANAGED_SHALLOW_CLONE": "table",
    "EXTERNAL_SHALLOW_CLONE": "table",
    "STREAMING_TABLE": "table",
    "VIEW": "view",
    "MATERIALIZED_VIEW": "materialized_view",
}


@dataclass(frozen=True)
class _Col:
    name: Sql  # column name as a string literal (output)
    ref: Sql  # quoted identifier
    v: Sql  # the column for value metrics: timestamps as UTC wall-clock time
    n: Sql
    d: Sql | None
    length: Sql | None  # byte length expression, for text and binary columns
    lsum: Sql
    lmax: Sql
    ordered: bool
    quantiles: bool
    mn: Sql
    mx: Sql
    qt: Sql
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


def like_pattern(glob: str) -> str:
    """A name pattern (* any text, ? one character) as a LIKE pattern with backslash escapes."""
    if "[" in glob:
        raise ValueError(f"Databricks name patterns support * and ? only, not [...]: {glob!r}")
    out = []
    for ch in glob:
        if ch in "\\%_":
            out.append("\\" + ch)
        elif ch == "*":
            out.append("%")
        elif ch == "?":
            out.append("_")
        else:
            out.append(ch)
    return "".join(out)


class Databricks(Engine):
    name = "databricks"
    dialect = "databricks"
    name_case = "lower"  # Unity Catalog names are case-insensitive and stored in lower case
    # system.query.history records no table list or session schema: history is filtered by time
    # only, so it needs nothing but the request
    needs = {**Engine.needs, "query_history": "scope"}
    doc_example = {"schemas": ["my_catalog.my_schema"]}

    # ---- scope -------------------------------------------------------------------------------
    def scope_filter(self, scope: Scope, prefix: str = "") -> Sql:
        """WHERE condition on an information_schema view (table_catalog, table_schema, table_name).
        Names in `scope` are already lower case (name_case "lower"); patterns match ignoring case."""
        q = self.q
        c, s, n = (Sql(prefix + q.ident(x)) for x in ("table_catalog", "table_schema", "table_name"))
        cur_c, cur_s = "current_catalog()", "current_schema()"
        terms = []
        for t in scope.tables:
            terms.append(
                f"({c} = {q.lit(t.catalog) if t.catalog else cur_c}"
                f" AND {s} = {q.lit(t.schema) if t.schema else cur_s}"
                f" AND {n} = {q.lit(t.name)})"
            )
        for sc in scope.schemas:
            parts = [f"{c} = {q.lit(sc.catalog) if sc.catalog else cur_c}"]
            if sc.schema is not None:
                parts.append(f"{s} = {q.lit(sc.schema)}")
            else:  # a whole catalog: not its information_schema
                parts.append(f"{s} <> 'information_schema'")
            terms.append("(" + " AND ".join(parts) + ")")
        out = "(" + " OR ".join(terms) + ")"
        if scope.include:
            out += (
                " AND (" + " OR ".join(f"lower({n}) LIKE lower({q.lit(like_pattern(p))})" for p in scope.include) + ")"
            )
        if scope.exclude:
            out += (
                " AND NOT ("
                + " OR ".join(f"lower({n}) LIKE lower({q.lit(like_pattern(p))})" for p in scope.exclude)
                + ")"
            )
        return Sql(out)

    def kind_case(self, col: str) -> Sql:
        q = self.q
        whens = " ".join(f"WHEN {q.lit(k)} THEN {q.lit(v)}" for k, v in TABLE_TYPES.items())
        return Sql(f"CASE {col} {whens} END")

    def type_filter(self, col: str) -> Sql:
        return Sql(f"{col} IN ({', '.join(self.q.lit(k) for k in TABLE_TYPES)})")

    # ---- steps -------------------------------------------------------------------------------
    def step_sql(self, step, scope, opts, tables, columns):  # signature: see Engine.step_sql
        q = self.q
        if step == "context":
            return self.render_template("context.sql.j2", utc_iso=q.lit(UTC_ISO))
        if step == "list_tables":
            return self.render_template(
                "list_tables.sql.j2",
                scope_filter=self.scope_filter(scope),
                kind=self.kind_case(q.ident("table_type")),
                type_filter=self.type_filter(q.ident("table_type")),
            )
        if step == "list_columns":
            return self.render_template(
                "list_columns.sql.j2",
                scope_filter=self.scope_filter(scope, "c."),
                type_filter=self.type_filter("t." + q.ident("table_type")),
            )
        if step == "query_history":
            return self.render_template("query_history.sql.j2", window=self._window(opts), utc_iso=q.lit(UTC_ISO))
        if step == "ddl":
            return PerTable(tuple((t, self.show_create(t)) for t in tables or []))
        base = [t for t in tables or [] if t.kind == "table"]
        if step == "table_stats":
            if not base:
                return None
            return self.render_template(
                "table_stats.sql.j2", tables=[self._table(t, k, []) for k, t in enumerate(base)]
            )
        if step == "column_stats":
            return self._column_stats(base, columns or {}, opts)
        raise ValueError(f"unknown step {step}")

    def show_create(self, ref: TableRef) -> Sql:
        """Databricks has only SHOW CREATE TABLE; it covers views, materialized views and
        streaming tables too."""
        sql = f"SHOW CREATE TABLE {self.q.table(ref)}"
        check_show_create(sql, self.dialect)
        return Sql(sql)

    def _window(self, opts: Options) -> Sql:
        """start_time condition. start_time is a TIMESTAMP (an instant); the bounds carry an
        explicit UTC zone, so the session time zone does not matter."""
        q, col = self.q, self.q.ident("start_time")
        if opts.window is None:
            return Sql(f"{col} >= current_timestamp() - INTERVAL {q.num(DEFAULT_HISTORY_DAYS)} DAYS")
        start, end = (q.lit(v.replace(" ", "T") + "Z") for v in opts.window)
        return Sql(f"{col} >= CAST({start} AS TIMESTAMP) AND {col} < CAST({end} AS TIMESTAMP)")

    def _table(self, t: TableRef, k: int, cols: list[_Col]) -> _Table:
        q = self.q
        return _Table(q.lit(t.catalog), q.lit(t.schema), q.lit(t.name), q.table(t), q.ident(f"t{k}"), tuple(cols))

    def _column_stats(self, base: list[TableRef], columns: dict, opts: Options) -> Sql | None:
        q = self.q
        tables, rows = [], []
        for k, t in enumerate(base):
            cols = []
            for i, entry in enumerate(columns.get(t.key(), [])):
                name, dtype = entry.column, entry.data_type.strip()
                if opts.stats_columns_include and not any(
                    matches(name, p, self.name_case) for p in opts.stats_columns_include
                ):
                    continue
                if any(matches(name, p, self.name_case) for p in opts.stats_columns_exclude):
                    continue
                ref = q.ident(name)
                quantiles = bool(_QUANTILE.match(dtype))
                text = bool(_TEXT.match(dtype) or _BYTES.match(dtype))
                # unknown and nested types get only rows_examined and null_count
                atomic = not _NESTED.match(dtype) and (quantiles or text or bool(_ORDERED.match(dtype)))
                a = f"t{k}c{i}"
                cols.append(
                    _Col(
                        name=q.lit(name),
                        ref=ref,
                        v=Sql(f"CAST(to_utc_timestamp({ref}, current_timezone()) AS TIMESTAMP_NTZ)")
                        if _INSTANT.match(dtype)
                        else ref,
                        n=q.ident(a + "_n"),
                        d=q.ident(a + "_d") if atomic else None,
                        length=Sql(f"octet_length({ref})") if text else None,
                        lsum=q.ident(a + "_lsum"),
                        lmax=q.ident(a + "_lmax"),
                        ordered=atomic,
                        quantiles=quantiles,
                        mn=q.ident(a + "_min"),
                        mx=q.ident(a + "_max"),
                        qt=q.ident(a + "_q"),
                        top=q.ident(a + "_top"),
                    )
                )
            if not cols:
                continue
            tab = self._table(t, k, cols)
            tables.append(tab)
            for c in cols:
                metrics = ["rows_examined", "null_count"]
                if c.d is not None:
                    metrics.append("distinct_count")
                if c.length is not None:
                    metrics += ["avg_length", "max_length"]
                if opts.stats_values and c.ordered:
                    metrics += ["min", "max", "top_values"]
                if opts.stats_values and c.quantiles:
                    metrics.append("quantiles")
                rows += [_Row(tab, c, m) for m in metrics]
        if not rows:
            return None
        sample = Sql("")
        if opts.stats_sample is not None:
            sample = Sql(f" TABLESAMPLE ({q.num(opts.stats_sample)} PERCENT) REPEATABLE ({SAMPLE_SEED})")
        source = q.lit("computed_sample" if opts.stats_sample is not None else "computed")
        return self.render_template(
            "column_stats.sql.j2", tables=tables, rows=rows, values=opts.stats_values, sample=sample, source=source
        )

    # ---- execution ---------------------------------------------------------------------------
    @staticmethod
    def parse_url(url: str) -> tuple[str, str]:
        """databricks://<server_hostname>/<http_path> -> (server_hostname, http_path)."""
        u = urlsplit(url)
        if u.scheme != "databricks" or not u.hostname or not u.path.strip("/"):
            raise ValueError("Databricks URL must look like databricks://<server hostname>/<http path>")
        if u.username or u.password or u.query or u.fragment:
            raise ValueError(
                f"Databricks URL must not carry a user, password or options; the token comes from {TOKEN_ENV}"
            )
        return u.hostname, unquote(u.path)

    def connect(self, url: str) -> Any:
        host, http_path = self.parse_url(url)
        token = os.environ.get(TOKEN_ENV)
        if not token:
            raise ValueError(
                f"set {TOKEN_ENV}, or pass connection= made with databricks.sql.connect(...) for other logins"
            )
        from databricks import sql as dbsql

        return dbsql.connect(server_hostname=host, http_path=http_path, access_token=token)

    def target(self, url: str | None) -> str | None:
        return None if url is None else self.parse_url(url)[0]


ENGINE = Databricks
