"""DuckDB: catalog functions for schema, computed aggregates for statistics, no query history."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any

from ..scope import Scope, TableRef, matches
from ..sqlrender import Sql
from ..steps import Options, Step
from .base import Engine

_NESTED = re.compile(r"\[|^(STRUCT|MAP|UNION|LIST)\b", re.I)
_TEXT = re.compile(r"^(VARCHAR|JSON|TEXT|STRING)\b", re.I)
_BYTES = re.compile(r"^(BLOB|BYTEA|BIT|BITSTRING)\b", re.I)
_ENUM = re.compile(r"^ENUM\b", re.I)
_QUANTILE = re.compile(
    r"^(TINYINT|SMALLINT|INTEGER|INT|BIGINT|HUGEINT|UTINYINT|USMALLINT|UINTEGER|UBIGINT|UHUGEINT|DECIMAL|NUMERIC"
    r"|FLOAT|REAL|DOUBLE|DATE|TIME|TIMESTAMP)\b",
    re.I,
)

SAMPLE_SEED = 42  # fixed: the same sample on every run


@dataclass(frozen=True)
class _Col:
    name: Sql  # column name as a string literal (output)
    ref: Sql  # quoted identifier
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


class DuckDB(Engine):
    name = "duckdb"
    dialect = "duckdb"
    name_case = "ignore"  # DuckDB resolves names ignoring case and keeps the case they were created with
    needs = {**Engine.needs, "ddl": "scope"}  # CREATE statements come from the catalog functions
    unavailable = {
        "query_history": "DuckDB keeps no query history. Send your queries as .sql files instead "
        "(one or more statements per file).",
    }

    # ---- scope -------------------------------------------------------------------------------
    def scope_filter(self, scope: Scope, name_col: str) -> Sql:
        q = self.q
        # names and patterns compare in lower case (name_case "ignore")
        c, s, n = (f"lower({q.ident(x)})" for x in ("database_name", "schema_name", name_col))
        cur_c, cur_s = "lower(current_database())", "lower(current_schema())"

        def lit(v: str) -> str:
            return q.lit(v.lower())

        terms = []
        for t in scope.tables:
            terms.append(
                f"({c} = {lit(t.catalog) if t.catalog else cur_c}"
                f" AND {s} = {lit(t.schema) if t.schema else cur_s}"
                f" AND {n} = {lit(t.name)})"
            )
        for sc in scope.schemas:
            parts = [f"{c} = {lit(sc.catalog) if sc.catalog else cur_c}"]
            if sc.schema is not None:
                parts.append(f"{s} = {lit(sc.schema)}")
            terms.append("(" + " AND ".join(parts) + ")")
        out = "(" + " OR ".join(terms) + ")"
        if scope.include:
            out += " AND (" + " OR ".join(f"{n} GLOB {lit(p)}" for p in scope.include) + ")"
        if scope.exclude:
            out += " AND NOT (" + " OR ".join(f"{n} GLOB {lit(p)}" for p in scope.exclude) + ")"
        return Sql(out)

    # ---- steps -------------------------------------------------------------------------------
    def step_sql(self, step, scope, opts, tables, columns):  # signature: see Engine.step_sql
        if step == "context":
            return self.render_template("context.sql.j2")
        if step == "list_tables":
            return self.render_template(
                "list_tables.sql.j2",
                table_filter=self.scope_filter(scope, "table_name"),
                view_filter=self.scope_filter(scope, "view_name"),
            )
        if step == "list_columns":
            return self.render_template("list_columns.sql.j2", column_filter=self.scope_filter(scope, "table_name"))
        if step == "ddl":
            return self.render_template(
                "ddl.sql.j2",
                table_filter=self.scope_filter(scope, "table_name"),
                view_filter=self.scope_filter(scope, "view_name"),
            )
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

    def _table(self, t: TableRef, k: int, cols: list[_Col]) -> _Table:
        q = self.q
        return _Table(q.lit(t.catalog), q.lit(t.schema), q.lit(t.name), q.table(t), q.ident(f"t{k}"), tuple(cols))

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
                ref = q.ident(name)
                nested = bool(_NESTED.search(dtype))
                if _TEXT.match(dtype):
                    length = Sql(f"strlen({ref})")
                elif _BYTES.match(dtype):
                    length = Sql(f"octet_length({ref})")
                elif _ENUM.match(dtype):
                    length = Sql(f"strlen(CAST({ref} AS VARCHAR))")
                else:
                    length = None
                a = f"t{k}c{i}"
                cols.append(
                    _Col(
                        name=q.lit(name),
                        ref=ref,
                        n=q.ident(a + "_n"),
                        d=None if nested else q.ident(a + "_d"),
                        length=None if nested else length,
                        lsum=q.ident(a + "_lsum"),
                        lmax=q.ident(a + "_lmax"),
                        ordered=not nested,
                        quantiles=not nested and bool(_QUANTILE.match(dtype)),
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
            sample = Sql(f" TABLESAMPLE bernoulli({q.num(opts.stats_sample)} PERCENT) REPEATABLE ({SAMPLE_SEED})")
        source = q.lit("computed_sample" if opts.stats_sample is not None else "computed")
        return self.render_template(
            "column_stats.sql.j2", tables=tables, rows=rows, values=opts.stats_values, sample=sample, source=source
        )

    # ---- execution ---------------------------------------------------------------------------
    def connect(self, url: str) -> Any:
        import duckdb

        if not url.startswith("duckdb:///"):
            raise ValueError("DuckDB URL must look like duckdb:///path/to/file.duckdb")
        path = url[len("duckdb:///") :]
        if not path or path == ":memory:":
            raise ValueError("DuckDB extraction needs a database file")
        return duckdb.connect(path, read_only=True)

    def target(self, url: str | None) -> str | None:
        return url

    # ---- script ------------------------------------------------------------------------------
    def script(self, steps: list[Step], out_dir: str, request: dict) -> str:
        """A DuckDB script that writes every output file itself."""
        q = self.q
        lines = [
            "-- workload-extractor: DuckDB extraction script",
            "-- Run it from a shell; it only reads the database and writes the files below:",
            f"--   mkdir -p {out_dir} && duckdb -readonly <database file> -f <this script>",
            "-- request: " + json.dumps(request, sort_keys=True),
            "",
        ]
        for st in steps:
            if st.status == "ready" and st.per_table:
                lines += self.per_table_lines(st, out_dir)
                continue
            lines.append(f"-- step {st.name} -> {out_dir}/{st.output}")
            if st.status == "ready" and st.sql:
                fmt = "(FORMAT JSON)" if st.output.endswith((".json", ".jsonl")) else "(HEADER, FORCE_QUOTE *)"
                lines += [f"COPY (\n{st.sql}\n) TO {q.lit(f'{out_dir}/{st.output}')} {fmt};", ""]
            else:
                lines += [f"-- {st.status}: {st.note}", ""]
        return "\n".join(lines)


ENGINE = DuckDB
