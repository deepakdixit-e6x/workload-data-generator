"""Open-source Trino (self-managed): Trino metadata and statistics (trino_common), query history
from `system.runtime.queries`.

`system.runtime.queries` holds only the queries the coordinator still keeps in memory (by default
the last 100 finished queries, each for at least 15 minutes; see query.max-history and
query.min-expire-age), and loses them on restart. A longer history needs an event listener; the
customer docs explain that route.

This module is named `trino`, like the driver package. Imports here are absolute (Python 3), so
`from trino import dbapi` inside a function still imports the PyPI package `trino`, not this module.
"""

from __future__ import annotations

import os
import re
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from ..scope import Scope, TableRef
from ..sqlrender import Sql, check_read_only
from ..steps import DEFAULT_HISTORY_DAYS, Options
from .trino_common import TrinoBase

PASSWORD_ENV = "TRINO_PASSWORD"
# starts every extraction query; query history leaves such queries out (Trino keeps the comment in
# the query text, from the Python client and the CLI alike)
MARKER = "/* workload-extractor */"
# statements that do not read data, by their first keyword: left out of the history. A statement
# starting with a comment is kept (it may be a query).
NOT_READ = (
    r"(?i)^\s*(insert|update|delete|merge|create|drop|alter|truncate|comment|grant|revoke|deny|set|reset"
    r"|use|show|describe|desc|explain|call|prepare|execute|deallocate|start|commit|rollback|analyze|refresh)\b"
)
_WINDOW_VALUE = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}")
_SCHEMES = {"trino": ("http", 8080), "trinos": ("https", 443)}


class Trino(TrinoBase):
    name = "trino"
    template_dirs = ("trino",)
    needs = {**TrinoBase.needs, "query_history": "scope"}  # history is filtered by time, not by table
    cli_setup = (
        "# Set these first (a password, if your server needs one, is read from the environment):",
        "#   export TRINO_SERVER=https://trino.example.com:443    (or http://<host>:8080)",
        "#   export TRINO_USER=<user>",
        "#   export TRINO_PASSWORD=<your password>                 (only for password logins, over https)",
    )
    cli_command = 'trino --server "$TRINO_SERVER" --user "$TRINO_USER" ${TRINO_PASSWORD:+--password}'

    def render_template(self, template: str, **ctx: Any) -> Sql:
        """Every query starts with the marker comment, so query history can leave it out."""
        sql = str(super().render_template(template, marker=self.q.lit(MARKER), **ctx))
        if not sql.startswith(MARKER):
            sql = f"{MARKER}\n{sql}"
        check_read_only(sql, self.dialect)
        return Sql(sql)

    def history_sql(self, scope: Scope, opts: Options, tables: list[TableRef]) -> Sql:
        """The queries the coordinator still holds, in the window. There is no record of the
        tables a query read, so history is filtered by time only; the planner drops queries on
        other tables."""
        q = self.q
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
        return self.render_template("query_history.sql.j2", start=start, end=end, not_read=q.lit(NOT_READ))

    # ---- execution ---------------------------------------------------------------------------
    def connect(self, url: str) -> Any:
        """`trino://<user>@<host>[:8080][/<catalog>[/<schema>]]` (HTTP) or `trinos://...` (HTTPS,
        port 443 by default). With HTTPS, a password is read from TRINO_PASSWORD if it is set;
        Trino accepts passwords over HTTPS only. For OAuth, Kerberos, certificates or other
        logins, pass your own `trino.dbapi.connect(...)` connection as `connection=` instead."""
        parts = urlsplit(url)
        if parts.scheme not in _SCHEMES or not parts.hostname:
            raise ValueError("Trino URL must look like trino://<user>@<host>:8080/<catalog> (trinos:// for HTTPS)")
        if parts.password is not None:
            raise ValueError(f"do not put the password in the URL; set the {PASSWORD_ENV} environment variable")
        if parse_qs(parts.query, keep_blank_values=True) or parts.fragment:
            raise ValueError("Trino URL takes no query parameters")
        if not parts.username:
            raise ValueError("Trino URL needs a user: trino://<user>@<host>:8080")
        http_scheme, default_port = _SCHEMES[parts.scheme]
        password = os.environ.get(PASSWORD_ENV) or None
        if password and http_scheme != "https":
            raise ValueError(f"Trino takes passwords over HTTPS only: use trinos://, or unset {PASSWORD_ENV}")
        user = unquote(parts.username)
        path = [unquote(p) for p in parts.path.split("/") if p]
        if len(path) > 2:
            raise ValueError("Trino URL path is /<catalog> or /<catalog>/<schema>")
        from trino import auth, dbapi  # the PyPI package (the [trino] extra), not this module

        return dbapi.connect(
            host=parts.hostname,
            port=parts.port or default_port,
            user=user,
            http_scheme=http_scheme,
            auth=auth.BasicAuthentication(user, password) if password else None,
            catalog=path[0] if path else None,
            schema=path[1] if len(path) > 1 else None,
            source="workload-extractor",
        )

    def target(self, url: str | None) -> str | None:
        """host:port only: no user, password or path."""
        if url is None:
            return None
        parts = urlsplit(url)
        if not parts.hostname:
            return None
        port = parts.port or _SCHEMES.get(parts.scheme, ("", 8080))[1]
        return f"{parts.hostname}:{port}"


ENGINE = Trino
