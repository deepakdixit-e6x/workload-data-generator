"""Starburst Galaxy (managed Trino): Trino metadata and statistics, query history from the
`galaxy_telemetry` catalog."""

from __future__ import annotations

import os
import re
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from ..scope import Scope, TableRef
from ..sqlrender import Sql
from ..steps import DEFAULT_HISTORY_DAYS, Options
from .trino_common import TrinoBase

PASSWORD_ENV = "STARBURST_PASSWORD"
_WINDOW_VALUE = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}")


class StarburstGalaxy(TrinoBase):
    name = "starburst-galaxy"
    template_dirs = ("starburst-galaxy", "trino")  # own query_history; the rest is plain Trino SQL
    needs = {**TrinoBase.needs, "query_history": "scope"}  # history is filtered by time, not by table
    # Galaxy's query history table: catalog, schema, table
    history_table: tuple[str, str, str] = ("galaxy_telemetry", "public", "query_history")
    cli_setup = (
        "# Set these first (the password is read from the environment, never stored):",
        "#   export GALAXY_HOST=<account>-<cluster>.trino.galaxy.starburst.io",
        "#   export GALAXY_USER=<email>/<role>        for example me@example.com/reader",
        "#   export TRINO_PASSWORD=<your password>",
    )
    cli_command = 'trino --server "https://$GALAXY_HOST:443" --user "$GALAXY_USER" --password'

    def history_sql(self, scope: Scope, opts: Options, tables: list[TableRef]) -> Sql:
        """The account's query history in the window. Galaxy records which tables a query read
        (column `tables`), but its row field names are not documented precisely enough to filter
        on, so history is filtered by time only; the planner drops queries on other tables."""
        q = self.q
        cat, sch, tab = self.history_table
        source = Sql(q.table(TableRef(cat, sch, tab)))
        if opts.window is None:
            start = Sql(
                f"CAST(at_timezone(current_timestamp, 'UTC') AS TIMESTAMP(3))"
                f" - INTERVAL {q.lit(str(DEFAULT_HISTORY_DAYS))} DAY"
            )
            end = None
        else:
            for v in opts.window:
                if not _WINDOW_VALUE.fullmatch(v):
                    raise ValueError(f"window value {v!r} is not 'YYYY-MM-DD HH:MM:SS'")
            start, end = (Sql(f"TIMESTAMP {q.lit(v)}") for v in opts.window)
        return self.render_template("query_history.sql.j2", source=source, start=start, end=end)

    # ---- execution ---------------------------------------------------------------------------
    def connect(self, url: str) -> Any:
        """`trino://<user>@<host>[:443][/<catalog>[/<schema>]]`, password from STARBURST_PASSWORD.

        The Galaxy user is `<email>/<role>` (for example `me@example.com/reader`); write `@` in
        it as `%40` and `/` as `%2F`. For OAuth, SSO or other logins, pass your own `trino.dbapi.connect(...)`
        connection as `connection=` instead."""
        parts = urlsplit(url)
        if parts.scheme != "trino" or not parts.hostname:
            raise ValueError("Starburst Galaxy URL must look like trino://<user>@<host>:443/<catalog>")
        if parts.password is not None:
            raise ValueError(f"do not put the password in the URL; set the {PASSWORD_ENV} environment variable")
        if parse_qs(parts.query):
            raise ValueError("Starburst Galaxy URL takes no query parameters")
        if not parts.username:
            raise ValueError("Starburst Galaxy URL needs a user: trino://<email>%40<domain>%2F<role>@<host>")
        password = os.environ.get(PASSWORD_ENV)
        if not password:
            raise ValueError(f"set the {PASSWORD_ENV} environment variable, or pass connection=")
        user = unquote(parts.username)
        path = [unquote(p) for p in parts.path.split("/") if p]
        if len(path) > 2:
            raise ValueError("Starburst Galaxy URL path is /<catalog> or /<catalog>/<schema>")
        from trino import auth, dbapi  # the [starburst-galaxy] extra

        return dbapi.connect(
            host=parts.hostname,
            port=parts.port or 443,
            user=user,
            http_scheme="https",
            auth=auth.BasicAuthentication(user, password),
            catalog=path[0] if path else None,
            schema=path[1] if len(path) > 1 else None,
            source="workload-extractor",
        )

    def target(self, url: str | None) -> str | None:
        """The host only: no user, password or path."""
        if url is None:
            return None
        return urlsplit(url).hostname


ENGINE = StarburstGalaxy
