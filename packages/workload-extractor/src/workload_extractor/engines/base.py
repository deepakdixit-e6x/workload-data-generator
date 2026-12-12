"""What every engine provides: SQL per step from its templates, a connection, and a script form."""

from __future__ import annotations

import json
from typing import Any

from ..scope import NameCase, Scope, TableRef
from ..sqlrender import Quoter, Sql, check_read_only, check_show_create, environment
from ..steps import Options, PerTable, Step


class Engine:
    name: str
    dialect: str
    # what a step needs before its SQL can be rendered: "scope" (the request alone), "tables"
    # (the resolved table list) or "columns" (resolved tables with their columns)
    needs: dict[str, str] = {
        "context": "scope",
        "list_tables": "scope",
        "list_columns": "scope",
        "ddl": "tables",
        "query_history": "tables",
        "table_stats": "tables",
        "column_stats": "columns",
    }
    # steps this engine cannot provide, with the reason shown to the customer
    unavailable: dict[str, str] = {}
    # how names the customer types are matched (see scope.NameCase)
    name_case: NameCase = "exact"
    # template folders under sql/, searched in order; default: the engine's own folder. An engine
    # sharing SQL with another (Starburst Galaxy and Trino) lists its own folder first.
    template_dirs: tuple[str, ...] = ()
    # the example request shown on the customer docs page (docs/ext/query-engines/<engine>.md)
    doc_example: dict[str, Any] = {"schemas": ["my_schema"]}
    script_language = "sql"  # code fence language of the script form in the docs

    def __init__(self) -> None:
        self.q = Quoter(self.dialect)
        self.env = environment(self.templates())

    def templates(self) -> tuple[str, ...]:
        return self.template_dirs or (self.name,)

    # ---- SQL ---------------------------------------------------------------------------------
    def render_template(self, template: str, **ctx: Any) -> Sql:
        sql = self.env.get_template(template).render(q=self.q, **ctx).strip()
        check_read_only(sql, self.dialect)
        return Sql(sql)

    def show_create(self, ref: TableRef) -> Sql:
        """SHOW CREATE TABLE|VIEW|MATERIALIZED VIEW for one table, checked like a template."""
        kind = {"table": "TABLE", "view": "VIEW", "materialized_view": "MATERIALIZED VIEW"}[ref.kind]
        sql = f"SHOW CREATE {kind} {self.q.table(ref)}"
        check_show_create(sql, self.dialect)
        return Sql(sql)

    def step_sql(
        self,
        step: str,
        scope: Scope,
        opts: Options,
        tables: list[TableRef] | None,
        columns: dict[tuple[str, str, str], list[Any]] | None,
    ) -> Sql | PerTable | None:
        """SQL for one step (one query, or one statement per table), or None when there is
        nothing to run (for example no tables)."""
        raise NotImplementedError

    def per_table_row(self, step: str, ref: TableRef, value: str) -> list[str | None]:
        """The output row for one table of a per-table step, from the first cell of its result."""
        if step != "ddl":
            raise ValueError(f"no per-table row format for step {step}")
        return [ref.catalog, ref.schema, ref.name, ref.kind, value]

    # ---- execution (option 3) ----------------------------------------------------------------
    def connect(self, url: str) -> Any:
        """A DB-API connection, read-only where the driver allows it."""
        raise NotImplementedError

    def target(self, url: str | None) -> str | None:
        """What was extracted from (database, account, host), never credentials."""
        return None

    # ---- script (option 2) -------------------------------------------------------------------
    def per_table_lines(self, st: Step, out_dir: str) -> list[str]:
        """Script lines for a per-table step: each statement with the numbered file to save its
        result text as; finalize() builds the step file from them."""
        lines = [
            f"-- step {st.name}: one statement per table. Save the text of each result as the file"
            f" named above it ({out_dir}/{st.per_table_dir}/0001.sql, ...)"
        ]
        for i, (_, sql) in enumerate(st.per_table, 1):
            lines += [f"-- save as {out_dir}/{st.per_table_dir}/{i:04d}.sql", sql + ";"]
        return [*lines, ""]

    def script(self, steps: list[Step], out_dir: str, request: dict) -> str:
        """Generic form: every query with the file to save its result as."""
        lines = [
            f"-- workload-extractor: {self.name} extraction queries",
            "-- Run each query and save its full result under the file name given above it,",
            "-- as CSV with a header row (.csv) or one JSON object per line (.json, .jsonl).",
            "-- request: " + json.dumps(request, sort_keys=True),
            "",
        ]
        for st in steps:
            if st.status == "ready" and st.per_table:
                lines += self.per_table_lines(st, out_dir)
                continue
            lines.append(f"-- step {st.name}: save as {out_dir}/{st.output}")
            if st.status == "ready" and st.sql:
                lines += [st.sql + ";", ""]
            else:
                lines += [f"-- {st.status}: {st.note}", ""]
        return "\n".join(lines)
