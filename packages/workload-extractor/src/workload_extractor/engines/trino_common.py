"""Trino SQL shared by every Trino-based engine (Starburst Galaxy now, plain Trino later).

Not named `trino.py`: that module name would register the `trino` engine. Its templates are in
sql/trino/; an engine lists its own folder first in template_dirs for anything it does differently.

- Tables and columns come from `<catalog>.information_schema`, one query part per catalog in
  scope; materialized views are told apart with `system.metadata.materialized_views`.
- CREATE statements come from SHOW CREATE TABLE | VIEW | MATERIALIZED VIEW, one per table.
- Statistics are computed aggregates: one scan per table for the value-free metrics (and
  min/max, quantiles), one grouped scan per column for its top values.
- Trino stores names in lower case (even quoted ones, in most connectors): name_case "lower", so
  scope parsing lower-cases typed names, and include/exclude patterns match ignoring case.
"""

from __future__ import annotations

import json
import re
import shlex
from dataclasses import dataclass, replace
from typing import Any

from ..scope import Scope, TableRef, matches
from ..sqlrender import Sql
from ..steps import Options, PerTable, Step
from .base import Engine

# type classes, from information_schema.columns.data_type (always lower case in Trino)
_TEXT = re.compile(r"^(varchar|char)\b")
_BYTES = re.compile(r"^varbinary\b")
_INT = re.compile(r"^(tinyint|smallint|integer|bigint)$")
_NUM = re.compile(r"^(decimal|real|double)\b")
_TIME = re.compile(r"^(date|time|timestamp)\b")
_BOOL = re.compile(r"^boolean$")

QUANTILE_POINTS = "ARRAY[0, 0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99, 1]"  # same points as DuckDB


@dataclass(frozen=True)
class _Source:
    """One catalog's part of a metadata query."""

    info: Sql  # the catalog's information_schema
    cat: Sql  # the catalog name as a literal, or current_catalog
    where: Sql  # the scope filter inside that catalog


@dataclass(frozen=True)
class _Col:
    name: Sql  # column name as a string literal (output)
    ref: Sql  # quoted identifier
    n: Sql
    d: Sql | None
    length: Sql | None  # byte length expression, for text and binary columns
    lsum: Sql
    lmax: Sql
    ordered: bool  # min, max and top values (with stats_values)
    quantile_arg: Sql | None  # argument of approx_percentile (with stats_values)
    mn: Sql
    mx: Sql
    qt: Sql
    top: Sql


@dataclass(frozen=True)
class _Metric:
    column: Sql
    metric: Sql
    value: Sql


@dataclass(frozen=True)
class _Table:
    cat: Sql
    sch: Sql
    name: Sql
    ref: Sql
    columns: tuple[_Col, ...]
    metrics: tuple[_Metric, ...] = ()


def like_pattern(pattern: str) -> str:
    """A glob pattern (`*`, `?`) as a LIKE pattern with `\\` as escape character."""
    if "[" in pattern:
        raise ValueError(f"name pattern {pattern!r}: only * and ? are supported for this engine")
    out = []
    for ch in pattern:
        if ch in "\\%_":
            out.append("\\" + ch)
        elif ch == "*":
            out.append("%")
        elif ch == "?":
            out.append("_")
        else:
            out.append(ch)
    return "".join(out)


class TrinoBase(Engine):
    """Everything that is plain Trino SQL. Subclasses set name, history and connection."""

    dialect = "trino"
    name_case = "lower"  # Trino stores names in lower case, even quoted ones (most connectors)
    doc_example = {"schemas": ["my_catalog.my_schema"]}

    # ---- scope -------------------------------------------------------------------------------
    def sources(self, scope: Scope) -> list[_Source]:
        """One part per catalog: its information_schema and the filter on table_schema and
        table_name (the same column names in information_schema.tables and .columns)."""
        q = self.q
        s, n = q.ident("table_schema"), q.ident("table_name")
        cur_s = "current_schema"
        terms: dict[str | None, list[str]] = {}
        for t in scope.tables:
            terms.setdefault(t.catalog, []).append(
                f"({s} = {q.lit(t.schema) if t.schema else cur_s} AND {n} = {q.lit(t.name)})"
            )
        for sc in scope.schemas:
            terms.setdefault(sc.catalog, []).append(f"({s} = {q.lit(sc.schema)})" if sc.schema is not None else "TRUE")
        names = ""
        if scope.include:
            names += " AND (" + " OR ".join(
                f"lower({n}) LIKE lower({q.lit(like_pattern(p))}) ESCAPE '\\'" for p in scope.include
            )
            names += ")"
        if scope.exclude:
            names += (
                " AND NOT ("
                + " OR ".join(f"lower({n}) LIKE lower({q.lit(like_pattern(p))}) ESCAPE '\\'" for p in scope.exclude)
                + ")"
            )
        out = []
        for cat in sorted(terms, key=lambda c: c or ""):
            info = q.ident("information_schema")
            if cat is not None:
                info = Sql(f"{q.ident(cat)}.{info}")
            where = f"{s} <> 'information_schema' AND (" + " OR ".join(terms[cat]) + ")" + names
            out.append(_Source(info=info, cat=q.lit(cat) if cat else Sql("current_catalog"), where=Sql(where)))
        return out

    # ---- steps -------------------------------------------------------------------------------
    def step_sql(self, step, scope, opts, tables, columns):  # signature: see Engine.step_sql
        if step == "context":
            return self.render_template("context.sql.j2")
        if step == "list_tables":
            return self.render_template("list_tables.sql.j2", sources=self.sources(scope))
        if step == "list_columns":
            return self.render_template("list_columns.sql.j2", sources=self.sources(scope))
        if step == "ddl":
            return PerTable(tuple((t, self.show_create(t)) for t in tables or []))
        if step == "query_history":
            return self.history_sql(scope, opts, tables or [])
        base = [t for t in tables or [] if t.kind == "table"]  # views are not scanned
        if step == "table_stats":
            if not base:
                return None
            return self.render_template("table_stats.sql.j2", tables=[self._table(t, ()) for t in base])
        if step == "column_stats":
            return self._column_stats(base, columns or {}, opts)
        raise ValueError(f"unknown step {step}")

    def history_sql(self, scope: Scope, opts: Options, tables: list[TableRef]) -> Sql | None:
        raise NotImplementedError(f"{self.name}: no query history source")

    # ---- statistics --------------------------------------------------------------------------
    def _table(self, t: TableRef, cols: tuple[_Col, ...]) -> _Table:
        q = self.q
        return _Table(q.lit(t.catalog), q.lit(t.schema), q.lit(t.name), q.table(t), cols)

    def _col(self, k: int, i: int, name: str, dtype: str) -> _Col:
        q = self.q
        ref = q.ident(name)
        dtype = dtype.strip().lower()
        text, binary = bool(_TEXT.match(dtype)), bool(_BYTES.match(dtype))
        integer, number = bool(_INT.match(dtype)), bool(_NUM.match(dtype))
        scalar = text or binary or integer or number or bool(_TIME.match(dtype)) or bool(_BOOL.match(dtype))
        length = None
        if text:
            length = Sql(f"length(to_utf8(CAST({ref} AS VARCHAR)))")
        elif binary:
            length = Sql(f"length({ref})")
        quantile_arg = None  # approx_percentile takes bigint, real and double only
        if integer:
            quantile_arg = Sql(f"CAST({ref} AS BIGINT)")
        elif number:
            quantile_arg = Sql(f"CAST({ref} AS DOUBLE)")
        a = f"t{k}c{i}"
        return _Col(
            name=q.lit(name),
            ref=ref,
            n=q.ident(a + "_n"),
            d=q.ident(a + "_d") if scalar else None,
            length=length,
            lsum=q.ident(a + "_lsum"),
            lmax=q.ident(a + "_lmax"),
            ordered=scalar and not binary,
            quantile_arg=quantile_arg,
            mn=q.ident(a + "_min"),
            mx=q.ident(a + "_max"),
            qt=q.ident(a + "_q"),
            top=q.ident(a + "_top"),
        )

    def _metrics(self, c: _Col, values: bool) -> list[_Metric]:
        q = self.q
        out = [
            ("rows_examined", 'CAST("rows" AS VARCHAR)'),
            ("null_count", f'CAST("rows" - {c.n} AS VARCHAR)'),
        ]
        if c.d is not None:
            out.append(("distinct_count", f"CAST({c.d} AS VARCHAR)"))
        if c.length is not None:
            out += [
                (
                    "avg_length",
                    f"CASE WHEN {c.n} > 0 THEN CAST({c.lsum} AS VARCHAR) || '/' || CAST({c.n} AS VARCHAR) END",
                ),
                ("max_length", f"CAST({c.lmax} AS VARCHAR)"),
            ]
        if values and c.ordered:
            out += [("min", str(c.mn)), ("max", str(c.mx)), ("top_values", f'{c.top}."top"')]
        if values and c.quantile_arg is not None:
            out.append(("quantiles", str(c.qt)))
        return [_Metric(c.name, q.lit(m), Sql(v)) for m, v in out]

    def _column_stats(self, base: list[TableRef], columns: dict, opts: Options) -> Sql | None:
        q = self.q
        include, exclude = opts.stats_columns_include, opts.stats_columns_exclude
        tables = []
        for k, t in enumerate(base):
            cols = []
            for i, entry in enumerate(columns.get(t.key(), [])):
                name = entry.column
                if include and not any(matches(name, p, self.name_case) for p in include):
                    continue
                if any(matches(name, p, self.name_case) for p in exclude):
                    continue
                cols.append(self._col(k, i, name, entry.data_type))
            if not cols:
                continue
            tab = self._table(t, tuple(cols))
            metrics = tuple(m for c in cols for m in self._metrics(c, opts.stats_values))
            tables.append(replace(tab, metrics=metrics))
        if not tables:
            return None
        sample = Sql("")
        if opts.stats_sample is not None:
            # Trino has no seed for TABLESAMPLE: the sample, and so the statistics, change per run
            sample = Sql(f" TABLESAMPLE BERNOULLI ({q.num(opts.stats_sample)})")
        source = q.lit("computed_sample" if opts.stats_sample is not None else "computed")
        return self.render_template(
            "column_stats.sql.j2",
            tables=tables,
            values=opts.stats_values,
            sample=sample,
            source=source,
            points=Sql(QUANTILE_POINTS),
        )

    # ---- execution ---------------------------------------------------------------------------
    def connect(self, url: str) -> Any:
        raise NotImplementedError

    # ---- script ------------------------------------------------------------------------------
    script_language = "sh"
    # how the script reaches the server: comment lines explaining the settings, and the Trino CLI
    # command line (without --output-format)
    cli_setup: tuple[str, ...] = ()
    cli_command = 'trino --server "$TRINO_SERVER" --user "$TRINO_USER"'

    def script(self, steps: list[Step], out_dir: str, request: dict) -> str:
        """A shell script that runs every step with the Trino CLI and writes the output files:
        CSV with a header (every value is quoted; no CSV step has NULL values), JSON Lines, and
        one plain-text file per table for SHOW CREATE. A step that fails leaves no file and the
        script goes on; finalize() reports it as missing.

        Shell safety: table, schema and column names appear only inside SQL, and SQL only inside
        here-documents with a quoted delimiter (no $, backtick or backslash expansion); a
        statement with a line equal to the delimiter is refused. Output file names are built from
        step names and numbers only; out_dir is shell-quoted; comments are single lines (the
        request is JSON, which escapes line breaks)."""
        lines = [
            "#!/bin/sh",
            f"# workload-extractor: {self.name} extraction script",
            "# Needs the Trino command line client: https://trino.io/docs/current/client/cli.html",
            *self.cli_setup,
            "# It only reads; it writes the files below. Run it with:  sh <this script>",
            "# request: " + json.dumps(request, sort_keys=True),
            "set -u",
            f"OUT={shlex.quote(out_dir)}",
            'mkdir -p "$OUT" || exit 1',
            f'run() {{ {self.cli_command} --output-format "$1"; }}',
            "",
        ]
        for st in steps:
            if st.status == "ready" and st.per_table:
                d = st.per_table_dir
                lines += [
                    f"# step {st.name}: one statement per table, each result saved as {d}/0001.sql, ...",
                    f'mkdir -p "$OUT/{d}"',
                ]
                for i, (_, sql) in enumerate(st.per_table, 1):
                    f = f'"$OUT/{d}/{i:04d}.sql"'
                    lines += [
                        _run_line("CSV_UNQUOTED", f, f"{d}/{i:04d}.sql"),
                        *_heredoc(sql),
                    ]
                lines.append("")
                continue
            lines.append(_comment(f"step {st.name} -> {out_dir}/{st.output}"))
            if st.status == "ready" and st.sql:
                fmt = "JSON" if st.output.endswith((".json", ".jsonl")) else "CSV_HEADER"
                lines += [_run_line(fmt, f'"$OUT/{st.output}"', st.output), *_heredoc(st.sql), ""]
            else:
                lines += [_comment(f"{st.status}: {st.note}"), ""]
        return "\n".join(lines)


_EOF = "WDG_SQL_END"


def _comment(text: str) -> str:
    """A shell comment on one line: a line break would end the comment."""
    return "# " + " ".join(text.splitlines())


def _run_line(fmt: str, path: str, label: str) -> str:
    """Run the here-document's statement into `path`; on failure remove the file and go on, so
    one failing step (or table) does not stop the others."""
    return f"run {fmt} > {path} <<'{_EOF}' || {{ rm -f {path}; echo 'failed: {label}' >&2; }}"


def _heredoc(sql: str) -> list[str]:
    """The statement as here-document lines. A line equal to the delimiter would end the document
    early (a hostile table name can contain line breaks), so it is refused."""
    body = (sql + ";").split("\n")
    if _EOF in body:
        raise ValueError(f"statement contains a line {_EOF!r}")
    return [*body, _EOF]


__all__ = ["TrinoBase", "like_pattern"]
