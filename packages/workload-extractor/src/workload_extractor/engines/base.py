"""What every engine provides: SQL per step from its templates, a connection, and a script form."""

from __future__ import annotations

import json
from typing import Any

from ..scope import Scope, TableRef
from ..sqlrender import Quoter, Sql, check_read_only, environment
from ..steps import Options, Step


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

    def __init__(self) -> None:
        self.q = Quoter(self.dialect)
        self.env = environment(self.name)

    # ---- SQL ---------------------------------------------------------------------------------
    def render_template(self, template: str, **ctx: Any) -> Sql:
        sql = self.env.get_template(template).render(q=self.q, **ctx).strip()
        check_read_only(sql, self.dialect)
        return Sql(sql)

    def step_sql(
        self,
        step: str,
        scope: Scope,
        opts: Options,
        tables: list[TableRef] | None,
        columns: dict[tuple[str, str, str], list[Any]] | None,
    ) -> Sql | None:
        """SQL for one step, or None when there is nothing to run (for example no tables)."""
        raise NotImplementedError

    # ---- execution (option 3) ----------------------------------------------------------------
    def connect(self, url: str) -> Any:
        """A DB-API connection, read-only where the driver allows it."""
        raise NotImplementedError

    def target(self, url: str | None) -> str | None:
        """What was extracted from (database, account, host), never credentials."""
        return None

    # ---- script (option 2) -------------------------------------------------------------------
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
            lines.append(f"-- step {st.name}: save as {out_dir}/{st.output}")
            if st.status == "ready" and st.sql:
                lines += [st.sql + ";", ""]
            else:
                lines += [f"-- {st.status}: {st.note}", ""]
        return "\n".join(lines)
