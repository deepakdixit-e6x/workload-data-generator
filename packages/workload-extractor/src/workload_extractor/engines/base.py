"""What every engine provides: SQL per step from its templates, a connection, and a script form."""

from __future__ import annotations

import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from ..scope import NameCase, SchemaRef, Scope, TableRef
from ..sqlrender import Quoter, Sql, check_read_only, check_show_create, environment
from ..steps import External, Options, PerTable, Step

Row = Sequence[str | None]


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
    # engine-specific options run() accepts in engine_options=, name -> what it is (for example
    # Spark's history server URL). Never secrets: those come from environment variables.
    options: dict[str, str] = {}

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
    ) -> Sql | PerTable | External | None:
        """SQL for one step (one query, or one statement per table or schema), External for a step
        done without SQL, or None when there is nothing to run (for example no tables)."""
        raise NotImplementedError

    def per_table_row(self, step: str, ref: TableRef, value: str) -> list[str | None]:
        """The output row for one table of a per-table step, from the first cell of its result."""
        if step != "ddl":
            raise ValueError(f"no per-table row format for step {step}")
        return [ref.catalog, ref.schema, ref.name, ref.kind, value]

    def per_table_rows(
        self, step: str, scope: Scope, results: list[tuple[TableRef | SchemaRef, list[dict[str, Any]]]]
    ) -> list[Row]:
        """The step's rows from a per-table step with result "rows": every item that succeeded (or
        whose file the customer saved), in item order, with its result rows as {column: value}.
        Values are as the driver returned them (from a saved file: as JSON decoded them)."""
        raise NotImplementedError(f"{self.name}: no row conversion for step {step}")

    def run_external(self, step: str, scope: Scope, opts: Options, options: dict[str, str], out: Path) -> list[Row]:
        """The rows of an External step (option 3). `options` are the engine_options given to run();
        `out` is the bundle folder, holding the files of the steps before this one. Raise
        steps.SkipStep when the step cannot run with what was given."""
        raise NotImplementedError(f"{self.name}: no external step {step}")

    def assemble_external(self, step: str, scope: Scope, opts: Options, folder: Path, out: Path) -> list[Row] | None:
        """Script form: the rows of an External step from what the customer saved in `folder`
        (the step's folder in the bundle `out`), or None if nothing usable was saved."""
        raise NotImplementedError(f"{self.name}: no external step {step}")

    # ---- execution (option 3) ----------------------------------------------------------------
    def connect(self, url: str) -> Any:
        """A DB-API connection, read-only where the driver allows it."""
        raise NotImplementedError

    def adapt_connection(self, connection: Any) -> Any:
        """The connection given to run(connection=...) as a DB-API connection; an engine whose
        callers may pass something else (Spark: a SparkSession) wraps it here."""
        return connection

    def target(self, url: str | None) -> str | None:
        """What was extracted from (database, account, host), never credentials."""
        return None

    # ---- script (option 2) -------------------------------------------------------------------
    def per_table_lines(self, st: Step, out_dir: str) -> list[str]:
        """Script lines for a per-table step: each statement with the numbered file to save its
        result text as; finalize() builds the step file from them."""
        if st.per_table_result == "text":
            how = "Save the text of each result as the file named above it"
        else:
            how = "Save the rows of each result as JSON Lines (one object per row, keys: the result's column names)"
        lines = [
            f"-- step {st.name}: one statement per {'table' if st.per_table_result == 'text' else 'item'}."
            f" {how} ({out_dir}/{st.per_table_file(1)}, ...)"
        ]
        for i, (_, sql) in enumerate(st.per_table, 1):
            lines += [f"-- save as {out_dir}/{st.per_table_file(i)}", sql + ";"]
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
