"""Spark SQL (Hive metastore or Spark's built-in catalog; EMR, Dataproc, on-premises).

Spark has no information_schema: tables are listed with SHOW TABLES / SHOW VIEWS per schema,
columns with DESCRIBE TABLE per table, DDL with SHOW CREATE TABLE per table. Those are commands, not
queries; they pass sqlrender.check_metadata_command / check_show_create instead of the read-only
query check, and their results become contract rows here (per_table_rows).

Query history is not in SQL: it comes from the Spark History Server REST API
(/api/v1/applications/<app>[/<attempt>]/sql), fetched with urllib in run() and by the generated
script, and filtered by submission time here. Statistics are built as for Databricks (same Spark SQL);
the column statistics template unpivots one aggregate row per table instead of a UNION ALL per metric.
"""

from __future__ import annotations

import ast
import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

from workload_models.bundle import Context
from workload_models.bundle_io import read_rows

from ..scope import SchemaRef, Scope, ScopeError, matches
from ..sqlrender import Sql, check_metadata_command
from ..steps import DEFAULT_HISTORY_DAYS, External, Options, PerTable, SkipStep, Step
from .base import Row
from .databricks import UTC_ISO, Databricks

PASSWORD_ENV = "SPARK_THRIFT_PASSWORD"
HISTORY_OPTION = "history_url"
HISTORY_PAGE = 500  # SQL executions per History Server request
HISTORY_TIMEOUT = 60  # seconds per History Server request
# application and attempt ids as Spark makes them (local-1700000000000, application_1700000000000_0001, 1)
_APP_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.\-]*")
_GMT = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?)GMT")
# a description that is SQL text and a query: what the Thrift Server and spark-sql record. DataFrame
# jobs (pyspark spark.sql(...).collect()) record a call site such as "collect at job.py:3" instead.
_COMMENTS = re.compile(r"\A(?:\s+|--[^\n]*(?:\n|\Z)|/\*.*?\*/)*", re.S)
_QUERY_START = re.compile(r"(SELECT|WITH|FROM|VALUES|TABLE)\b|\(", re.I)
_STATUS = {"COMPLETED": "succeeded", "FAILED": "failed"}


def is_query(description: str | None) -> bool:
    """Whether a SQL execution's description is the text of a query (SELECT, WITH, FROM, ...)."""
    if not description:
        return False
    rest = description[_COMMENTS.match(description).end() :]
    return bool(_QUERY_START.match(rest))


def _instant(value: Any) -> datetime | None:
    """A History Server date ("2026-12-01T10:00:00.123GMT") as an aware UTC datetime."""
    m = _GMT.fullmatch(value) if isinstance(value, str) else None
    return datetime.fromisoformat(m.group(1)).replace(tzinfo=UTC) if m else None


def _iso(t: datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{t.microsecond // 1000:03d}Z"


def history_window(opts: Options, out: Path, now: datetime | None) -> tuple[datetime, datetime] | None:
    """The window queries are kept in: the request's, or the 30 days before the engine's own clock
    (context.json), else before `now`. None (no window, keep every saved execution) when there is
    neither: a saved bundle without context.json."""
    if opts.window is not None:
        start, end = (datetime.fromisoformat(v).replace(tzinfo=UTC) for v in opts.window)
        return start, end
    ctx = read_rows(out / "context.json", Context)
    if ctx:
        now = datetime.fromisoformat(ctx[0].server_time.replace("Z", "+00:00")).astimezone(UTC)
    if now is None:
        return None
    return now - timedelta(days=DEFAULT_HISTORY_DAYS), now


def attempts(apps: Any, window: tuple[datetime, datetime] | None) -> list[tuple[str, str | None]]:
    """(application id, attempt id or None) for every attempt that ran during the window, in
    application list order. Ids that do not look like Spark's are refused."""
    if not isinstance(apps, list):
        raise ValueError("applications: expected a JSON array")
    out = []
    for app in apps:
        app_id = app.get("id") if isinstance(app, dict) else None
        if not isinstance(app_id, str) or not _APP_ID.fullmatch(app_id):
            raise ValueError(f"applications: unexpected application id {app_id!r}")
        for att in app.get("attempts") or [{}]:
            att_id = att.get("attemptId")
            if att_id is not None and (not isinstance(att_id, str) or not _APP_ID.fullmatch(att_id)):
                raise ValueError(f"applications: unexpected attempt id {att_id!r}")
            if window is not None:
                start, end = _instant(att.get("startTime")), _instant(att.get("endTime"))
                if start is not None and start >= window[1]:
                    continue  # started after the window
                if att.get("completed") and end is not None and end < window[0]:
                    continue  # ended before the window
            out.append((app_id, att_id))
    return out


def saved_name(app_id: str, attempt: str | None) -> str:
    """File name of one attempt's SQL executions in the bundle's query_history/ folder."""
    return f"{app_id}.json" if attempt is None else f"{app_id}_attempt{attempt}.json"


def history_rows(executions: list[tuple[str, str | None, Any]], window: tuple[datetime, datetime] | None) -> list[Row]:
    """query_history rows from SQL executions (/sql responses) per (application, attempt): queries
    only (see is_query), submitted in the window, top-level executions only."""
    rows: list[tuple[datetime, str, Row]] = []
    for app_id, attempt, execs in executions:
        if not isinstance(execs, list):
            raise ValueError(f"{saved_name(app_id, attempt)}: expected a JSON array")
        for e in execs:
            if not isinstance(e, dict) or not isinstance(e.get("id"), int):
                raise ValueError(f"{saved_name(app_id, attempt)}: unexpected execution {str(e)[:80]!r}")
            root = e.get("rootExecutionId")
            if isinstance(root, int) and root not in (-1, e["id"]):
                continue  # part of another execution
            text = e.get("description")
            if not isinstance(text, str) or not is_query(text):
                continue
            at = _instant(e.get("submissionTime"))
            if window is not None and (at is None or not window[0] <= at < window[1]):
                continue
            status = _STATUS.get(e.get("status"), "unknown")
            duration = e.get("duration")
            done = status != "unknown" and isinstance(duration, int) and duration >= 0
            qid = "/".join(p for p in (app_id, attempt, str(e["id"])) if p is not None)
            # no session catalog/schema, result rows or scan sizes without plan details
            row = [qid, text, None, None, status, _iso(at) if at else None, str(duration) if done else None]
            rows.append((at or datetime.min.replace(tzinfo=UTC), qid, [*row, None, None, None]))
    rows.sort(key=lambda r: (r[0], r[1]))
    return [r[2] for r in rows]


class Spark(Databricks):
    name = "spark"
    dialect = "spark"
    name_case = "lower"  # the Hive metastore stores names in lower case; Spark compares them ignoring case
    # statistics are built as for Databricks (same Spark SQL, Spark 3.4 or later), from sql/spark/
    needs = {**Databricks.needs, "list_columns": "tables", "query_history": "scope"}
    doc_example = {"schemas": ["my_database"]}
    script_language = "python"
    options = {HISTORY_OPTION: "Spark History Server URL, for example http://history-host:18080"}

    # ---- scope -------------------------------------------------------------------------------
    def namespaces(self, scope: Scope) -> list[SchemaRef]:
        """The schemas to list: those requested, or those of the requested tables."""
        if any(s.schema is None for s in scope.schemas):
            raise ScopeError(
                "Spark: give schemas by name (schema or catalog.schema), not catalog.*; SHOW SCHEMAS lists them"
            )
        if any(t.schema is None for t in scope.tables):
            raise ScopeError("Spark: give tables as schema.table or catalog.schema.table")
        found = set(scope.schemas) | {SchemaRef(t.catalog, t.schema) for t in scope.tables}
        return sorted(found, key=lambda s: (s.catalog or "", s.schema or ""))

    def _ns(self, s: SchemaRef) -> Sql:
        return Sql(".".join(self.q.ident(p) for p in (s.catalog, s.schema) if p is not None))

    def command(self, sql: str) -> Sql:
        check_metadata_command(sql, self.dialect)
        return Sql(sql)

    # ---- steps -------------------------------------------------------------------------------
    def step_sql(self, step, scope, opts, tables, columns):  # signature: see Engine.step_sql
        if step == "context":
            return self.render_template("context.sql.j2", utc_iso=self.q.lit(UTC_ISO))
        if step == "list_tables":
            items = []
            for s in self.namespaces(scope):
                items.append((s, self.command(f"SHOW TABLES IN {self._ns(s)}")))
                items.append((s, self.command(f"SHOW VIEWS IN {self._ns(s)}")))
            return PerTable(tuple(items), result="rows")
        if step == "list_columns":
            return PerTable(
                tuple((t, self.command(f"DESCRIBE TABLE {self.q.table(t)}")) for t in tables or []), result="rows"
            )
        if step == "query_history":
            return External(
                "from the Spark History Server REST API, not SQL: save GET /api/v1/applications as"
                " query_history/applications.json and, for each application (and attempt) that ran in the"
                " period, GET /api/v1/applications/<app-id>[/<attempt-id>]/sql?details=false&planDescription=false"
                "&length=100000 as query_history/<app-id>.json (query_history/<app-id>_attempt<attempt-id>.json)"
            )
        return super().step_sql(step, scope, opts, tables, columns)

    def per_table_rows(self, step: str, scope: Scope, results: list[tuple[Any, list[dict[str, Any]]]]) -> list[Row]:
        if step == "list_tables":
            return self._tables(scope, results)
        if step == "list_columns":
            return self._columns(results)
        raise ValueError(f"no row conversion for step {step}")

    def _tables(self, scope: Scope, results: list[tuple[Any, list[dict[str, Any]]]]) -> list[Row]:
        """SHOW TABLES IN (namespace, tableName, isTemporary) and SHOW VIEWS IN (namespace,
        viewName, isTemporary): every non-temporary name; a name in SHOW VIEWS is a view."""
        wanted = {(t.catalog, t.schema, t.name) for t in scope.tables}
        kinds: dict[tuple[str | None, str, str], str] = {}
        for item, rows in results:
            for r in rows:
                if _flag(r.get("isTemporary")):
                    continue
                view = "viewName" in r
                name = r.get("viewName") if view else r.get("tableName")
                ns = r.get("namespace") or item.schema
                if not isinstance(name, str) or not name or not isinstance(ns, str):
                    raise ValueError(f"unexpected SHOW TABLES/VIEWS row {r!r}")
                if scope.tables and (item.catalog, ns.lower(), name.lower()) not in wanted:
                    continue
                if scope.include and not any(matches(name, p, self.name_case) for p in scope.include):
                    continue
                if any(matches(name, p, self.name_case) for p in scope.exclude):
                    continue
                key = (item.catalog, ns, name)
                if view or key not in kinds:
                    kinds[key] = "view" if view else "table"
        return [[c, s, n, kinds[(c, s, n)]] for c, s, n in sorted(kinds, key=lambda k: (k[0] or "", k[1], k[2]))]

    @staticmethod
    def _columns(results: list[tuple[Any, list[dict[str, Any]]]]) -> list[Row]:
        """DESCRIBE TABLE (col_name, data_type, comment): the columns come first; the first row
        with no data type starts the extra sections (# Partition Information, ...). Spark does
        not keep NOT NULL in the metastore, so every column is nullable."""
        out: list[Row] = []
        for ref, rows in results:
            for i, r in enumerate(rows):
                dtype = r.get("data_type")
                if not dtype:
                    break
                out.append([ref.catalog, ref.schema, ref.name, str(r.get("col_name")), str(i + 1), str(dtype), "true"])
        return out

    # ---- query history -----------------------------------------------------------------------
    def run_external(self, step: str, scope: Scope, opts: Options, options: dict[str, str], out: Path) -> list[Row]:
        if step != "query_history":
            raise ValueError(f"no external step {step}")
        base = options.get(HISTORY_OPTION)
        if not base:
            raise SkipStep(
                f'no Spark History Server given: pass engine_options={{"{HISTORY_OPTION}": "http://host:18080"}}'
            )
        api = history_api(base)
        window = history_window(opts, out, datetime.now(UTC))
        apps = _get(f"{api}/applications")
        execs = [(a, t, fetch_sql(api, a, t)) for a, t in attempts(apps, window)]
        return history_rows(execs, window)

    def assemble_external(self, step: str, scope: Scope, opts: Options, folder: Path, out: Path) -> list[Row] | None:
        if step != "query_history":
            raise ValueError(f"no external step {step}")
        listing = folder / "applications.json"
        if not listing.exists():
            return None
        window = history_window(opts, out, None)
        execs = []
        for app_id, attempt in attempts(json.loads(listing.read_text(encoding="utf-8")), window):
            f = folder / saved_name(app_id, attempt)
            if f.exists():
                execs.append((app_id, attempt, json.loads(f.read_text(encoding="utf-8"))))
        return history_rows(execs, window)

    # ---- execution ---------------------------------------------------------------------------
    @staticmethod
    def parse_url(url: str) -> tuple[str, int, str | None, str | None]:
        """spark://[user@]host[:port][/database] (Spark Thrift Server) -> (host, port, user, database)."""
        u = urlsplit(url)
        if u.scheme != "spark" or not u.hostname:
            raise ValueError("Spark URL must look like spark://[user@]host[:port][/database] (Spark Thrift Server)")
        if u.password or u.query or u.fragment:
            raise ValueError(f"Spark URL must not carry a password or options; the password comes from {PASSWORD_ENV}")
        try:
            port = u.port or 10000
        except ValueError as e:
            raise ValueError("Spark URL has an invalid port") from e
        db = unquote(u.path.strip("/")) or None
        return u.hostname, port, unquote(u.username) if u.username else None, db

    def connect(self, url: str) -> Any:
        host, port, user, db = self.parse_url(url)
        from pyhive import hive

        password = os.environ.get(PASSWORD_ENV)
        kw: dict[str, Any] = {"host": host, "port": port, "username": user, "database": db or "default"}
        if password:
            kw.update(password=password, auth="LDAP")
        return hive.connect(**kw)

    def target(self, url: str | None) -> str | None:
        if url is None:
            return None
        host, port, _, _ = self.parse_url(url)
        return f"{host}:{port}"

    def adapt_connection(self, connection: Any) -> Any:
        """A SparkSession (it has .sql, no .cursor) runs through a small DB-API adapter."""
        if hasattr(connection, "sql") and not hasattr(connection, "cursor"):
            return SessionConnection(connection)
        return connection

    # ---- script ------------------------------------------------------------------------------
    def script(self, steps: list[Step], out_dir: str, request: dict) -> str:
        """A PySpark script that runs every statement and writes the files itself; finalize()
        builds the step files of per-table steps and history from what it saved."""
        lines = [
            "# workload-extractor: Spark extraction script (PySpark)",
            "# Run it where Spark SQL reaches your metastore: spark-submit <this file>, or paste it into pyspark.",
            "# It reads metadata (and, for statistics, aggregates only) and writes the files under OUT.",
            "# request: " + json.dumps(request, sort_keys=True),
            "",
            _SCRIPT_HEAD.replace("@OUT@", repr(out_dir)).strip(),
            "",
        ]
        for st in steps:
            if st.status == "ready" and st.per_table:
                fn = "save_text" if st.per_table_result == "text" else "save_rows"
                per = "database" if st.name == "list_tables" else "table"
                lines.append(f"# step {st.name}: one statement per {per}, each result saved in its own file")
                for i, (_, sql) in enumerate(st.per_table, 1):
                    lines.append(f"{fn}({_py(sql)}, {st.per_table_file(i)!r})")
                lines.append("")
            elif st.status == "ready" and st.sql:
                lines += [f"# step {st.name}", f"save_query({_py(st.sql)}, {st.output!r})", ""]
            elif st.status == "external" and st.name == "query_history":
                start = end = None
                if request.get("history_window"):
                    start, end = request["history_window"]
                lines += [
                    f"# step {st.name}: from the Spark History Server (set HISTORY_URL above)",
                    f"fetch_history({start!r}, {end!r})",
                    "",
                ]
            elif st.status == "needs_discovery":
                lines += [f"# step {st.name}: in the next script, made from the tables and columns this one finds", ""]
            else:
                lines += [f"# step {st.name}: {st.status}: {st.note}", ""]
        lines.append('print("done: files are in", OUT)')
        return "\n".join(lines) + "\n"


def _flag(v: Any) -> bool:
    return v is True or (isinstance(v, str) and v.strip().lower() == "true")


def _py(sql: str) -> str:
    """`sql` as a Python string literal: raw triple-quoted when that keeps it exact, else repr."""
    lit = f'r"""{sql}"""'
    if '"""' not in sql and not sql.endswith(('"', "\\")):
        try:
            if ast.literal_eval(lit) == sql:
                return lit
        except (SyntaxError, ValueError):
            pass  # not representable as a raw literal: repr below
    return repr(sql)


# ---- History Server REST API --------------------------------------------------------------------
def history_api(base: str) -> str:
    """http(s)://host[:port][/prefix] -> its /api/v1. No credentials in the URL."""
    u = urlsplit(base)
    if u.scheme not in ("http", "https") or not u.hostname:
        raise ValueError("history_url must look like http://host:18080")
    if u.username or u.password or u.query or u.fragment:
        raise ValueError("history_url must not carry a user, password or options")
    return base.rstrip("/") + "/api/v1"


def _get(url: str) -> Any:
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=HISTORY_TIMEOUT) as r:  # http(s) only: see history_api
        return json.loads(r.read().decode("utf-8"))


def fetch_sql(api: str, app_id: str, attempt: str | None) -> list[Any]:
    """Every SQL execution of one application attempt, page by page."""
    path = "/".join(urllib.parse.quote(p, safe="") for p in (app_id, attempt) if p is not None)
    out: list[Any] = []
    while True:
        query = f"details=false&planDescription=false&offset={len(out)}&length={HISTORY_PAGE}"
        try:
            page = _get(f"{api}/applications/{path}/sql?{query}")
        except urllib.error.HTTPError as e:
            if e.code == 404:  # an application with no SQL executions (or already cleaned up)
                return out
            raise
        if not isinstance(page, list):
            raise ValueError(f"{app_id}: expected a JSON array of SQL executions")
        out += page
        if len(page) < HISTORY_PAGE:
            return out


class SessionConnection:
    """A SparkSession as much of a DB-API connection as extract.run uses."""

    def __init__(self, spark: Any):
        self.spark = spark

    def cursor(self) -> _SessionCursor:
        return _SessionCursor(self.spark)

    def close(self) -> None:
        """The session belongs to the caller: left open."""


class _SessionCursor:
    def __init__(self, spark: Any):
        self.spark = spark
        self.description: list[tuple] | None = None
        self._rows: list[tuple] = []

    def execute(self, sql: str) -> None:
        df = self.spark.sql(sql)
        self.description = [(f.name, f.dataType.simpleString(), None, None, None, None, f.nullable) for f in df.schema]
        self._rows = [tuple(r) for r in df.collect()]

    def fetchall(self) -> list[tuple]:
        return self._rows

    def fetchone(self) -> tuple | None:
        return self._rows[0] if self._rows else None

    def close(self) -> None:
        pass


# The generated script's helpers. Plain Python 3.8+ and pyspark; writes step files byte-identical
# to bundle_io.write_rows (CSV: header, every non-null value quoted; JSON Lines: compact, UTF-8).
_SCRIPT_HEAD = r'''
import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession

OUT = @OUT@
HISTORY_URL = ""  # your Spark History Server, for example "http://history-host:18080"; empty: no query history

spark = SparkSession.builder.getOrCreate()


def _write(name, lines):
    path = os.path.join(OUT, name)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="") as f:
        f.writelines(lines)


def _csv(values):
    return ",".join("" if v is None else '"' + v.replace('"', '""') + '"' for v in values) + "\n"


def _run(sql, name, write):
    try:
        write(spark.sql(sql))
    except Exception as e:  # keep going: a missing file is reported when the bundle is finalized
        print("failed:", name, "-", str(e).splitlines()[0] if str(e) else type(e).__name__)


def save_query(sql, name):
    """A query's full result as a step file: CSV with a header row, or JSON Lines."""

    def write(df):
        cols = df.columns
        rows = [[None if v is None else str(v) for v in r] for r in df.collect()]
        if name.endswith(".csv"):
            _write(name, [_csv(cols)] + [_csv(r) for r in rows])
        else:
            dump = [json.dumps(dict(zip(cols, r)), ensure_ascii=False, separators=(",", ":")) + "\n" for r in rows]
            _write(name, dump)

    _run(sql, name, write)


def save_rows(sql, name):
    """A command's result rows as JSON Lines, one object per row (keys: the result's column names)."""

    def write(df):
        _write(name, [json.dumps(r.asDict(), ensure_ascii=False, default=str) + "\n" for r in df.collect()])

    _run(sql, name, write)


def save_text(sql, name):
    """The first cell of a command's result as text."""

    def write(df):
        first = df.collect()
        if first and first[0][0] is not None:
            _write(name, [str(first[0][0])])

    _run(sql, name, write)


def _get(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"Accept": "application/json"}), timeout=60) as r:
        return json.loads(r.read().decode("utf-8"))


def _when(text):
    return datetime.strptime(text[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc) if text else None


def fetch_history(start, end):
    """Save the History Server's application list, and the SQL executions of every application
    attempt that ran in [start, end) (default: the last 30 days), under OUT/query_history/."""
    if not HISTORY_URL:
        print("HISTORY_URL is empty: query history skipped")
        return
    api = HISTORY_URL.rstrip("/") + "/api/v1"
    # a little wider than the window: finalize keeps exactly the executions in it
    now = datetime.now(timezone.utc)
    lo = (_when(start) or now - timedelta(days=30)) - timedelta(days=1)
    hi = (_when(end) or now) + timedelta(days=1)
    apps = _get(api + "/applications")
    _write("query_history/applications.json", [json.dumps(apps)])
    for app in apps:
        for att in app.get("attempts") or [{}]:
            began, ended = _when(att.get("startTime")), _when(att.get("endTime"))
            if (began and began >= hi) or (att.get("completed") and ended and ended < lo):
                continue
            ids = [app["id"]] + ([att["attemptId"]] if att.get("attemptId") else [])
            if not all(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.\-]*", i) for i in ids):
                raise ValueError("unexpected application id: %r" % (ids,))
            path = "/".join(urllib.parse.quote(p, safe="") for p in ids)
            execs = []
            while True:
                url = api + "/applications/" + path + "/sql?details=false&planDescription=false"
                try:
                    page = _get(url + "&offset=%d&length=500" % len(execs))
                except urllib.error.HTTPError as e:
                    if e.code != 404:
                        raise
                    page = []
                execs += page
                if len(page) < 500:
                    break
            name = ids[0] + ("_attempt" + ids[1] if len(ids) > 1 else "")
            _write("query_history/" + name + ".json", [json.dumps(execs)])
'''

ENGINE = Spark
