"""Public API: render the extraction SQL (options 1 and 2) or run it (option 3).

steps = render("duckdb", tables=["main.orders"])          # SQL per step
text = script("duckdb", steps)                             # a script the customer runs
manifest = finalize("duckdb", "bundle/", request)          # after they send the files back

manifest = run("duckdb", url="duckdb:///shop.duckdb", schemas=["main"], out_dir="bundle/")
"""

from __future__ import annotations

import json
import time
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from workload_models.bundle import (
    BundleManifest,
    ColumnEntry,
    Context,
    Request,
    StepResult,
    TableEntry,
)
from workload_models.bundle_io import check_columns, count_rows, read_rows, sha256, write_rows

from . import __version__
from .engines import get_engine
from .engines.base import Engine
from .scope import SchemaRef, Scope, TableRef, make_scope
from .sqlrender import template_version
from .steps import SPEC_BY_NAME, STEP_SPECS, External, Options, PerTable, SkipStep, Step

Columns = dict[tuple[str, str, str], list[ColumnEntry]]


# ---- request ----------------------------------------------------------------------------------
def _options(
    stats: bool,
    stats_values: bool,
    stats_sample: float | int | str | Decimal | None,
    stats_columns: dict[str, list[str]] | None,
    window: tuple[str, str] | None,
) -> Options:
    sample = None
    if stats_sample is not None:
        sample = Decimal(str(stats_sample))
        if not (0 < sample <= 100):
            raise ValueError("stats_sample is a percentage in (0, 100]")
    cols = stats_columns or {}
    unknown = set(cols) - {"include", "exclude"}
    if unknown:
        raise ValueError(f"stats_columns takes include/exclude, not {sorted(unknown)}")
    if stats_values and not stats:
        raise ValueError("stats_values=True needs stats=True")
    if window is not None:
        window = _window(window)
    return Options(
        stats=stats,
        stats_values=stats_values,
        stats_sample=sample,
        stats_columns_include=tuple(cols.get("include", ())),
        stats_columns_exclude=tuple(cols.get("exclude", ())),
        window=window,
    )


def _window(window: tuple[str, str]) -> tuple[str, str]:
    """(start, end) as ISO 8601 date/times, normalized to UTC 'YYYY-MM-DD HH:MM:SS'.
    A time without an offset is taken as UTC. Start inclusive, end exclusive."""
    if len(window) != 2:
        raise ValueError("window is (start, end)")
    out = []
    for v in window:
        try:
            t = datetime.fromisoformat(str(v))
        except ValueError as e:
            raise ValueError(f"window value {v!r} is not an ISO 8601 date or date/time") from e
        t = t.replace(tzinfo=UTC) if t.tzinfo is None else t.astimezone(UTC)
        out.append(t)
    if out[0] >= out[1]:
        raise ValueError("window start must be before its end")
    if out[1] - out[0] > timedelta(days=366):
        raise ValueError("window is limited to 366 days; extract longer periods in parts")
    return (out[0].strftime("%Y-%m-%d %H:%M:%S"), out[1].strftime("%Y-%m-%d %H:%M:%S"))


def _request(tables, schemas, include, exclude, opts: Options) -> Request:
    return Request(
        tables=list(tables or []),
        schemas=list(schemas or []),
        include=list(include),
        exclude=list(exclude),
        history_window=None
        if opts.window is None
        else tuple(datetime.fromisoformat(v).replace(tzinfo=UTC) for v in opts.window),
        stats=opts.stats,
        stats_values=opts.stats_values,
        stats_sample_percent=None if opts.stats_sample is None else str(opts.stats_sample),
        stats_columns_include=list(opts.stats_columns_include),
        stats_columns_exclude=list(opts.stats_columns_exclude),
    )


# ---- steps ------------------------------------------------------------------------------------
def _plan(
    eng: Engine, scope: Scope, opts: Options, tables: list[TableRef] | None, columns: Columns | None
) -> list[Step]:
    out = []
    for spec in STEP_SPECS:
        if spec.stats and not opts.stats:
            out.append(Step(spec.name, spec.output, "skipped", note="statistics are off (stats=True enables them)"))
            continue
        if spec.name in eng.unavailable:
            out.append(Step(spec.name, spec.output, "unavailable", note=eng.unavailable[spec.name]))
            continue
        need = eng.needs.get(spec.name, "scope")
        if (need == "tables" and tables is None) or (need == "columns" and (tables is None or columns is None)):
            out.append(
                Step(
                    spec.name,
                    spec.output,
                    "needs_discovery",
                    note="run list_tables and list_columns first, then render again with discovered=<their folder>",
                )
            )
            continue
        sql = eng.step_sql(spec.name, scope, opts, tables, columns)
        if sql is None or (isinstance(sql, PerTable) and not sql.items):
            out.append(Step(spec.name, spec.output, "skipped", note="nothing to extract for this step"))
        elif isinstance(sql, PerTable):
            out.append(Step(spec.name, spec.output, "ready", per_table=sql.items, per_table_result=sql.result))
        elif isinstance(sql, External):
            out.append(Step(spec.name, spec.output, "external", note=sql.note))
        else:
            out.append(Step(spec.name, spec.output, "ready", sql=sql))
    return out


def _discovered(folder: Path) -> tuple[list[TableRef] | None, Columns | None]:
    """The table list and the columns from tables.csv and columns.csv; None for a missing file."""
    tables = None
    if (folder / "tables.csv").exists():
        tables = [
            TableRef(e.catalog, e.schema_name, e.name, e.kind) for e in read_rows(folder / "tables.csv", TableEntry)
        ]
    if not (folder / "columns.csv").exists():
        return tables, None
    columns: Columns = defaultdict(list)
    for e in read_rows(folder / "columns.csv", ColumnEntry):
        columns[(e.catalog or "", e.schema_name or "", e.table)].append(e)
    return tables, dict(columns)


def render(
    engine: str,
    *,
    tables: list[str] | None = None,
    schemas: list[str] | None = None,
    include: list[str] | tuple[str, ...] = (),
    exclude: list[str] | tuple[str, ...] = (),
    window: tuple[str, str] | None = None,
    discovered: str | Path | None = None,
    stats: bool = False,
    stats_values: bool = False,
    stats_sample: float | int | str | Decimal | None = None,
    stats_columns: dict[str, list[str]] | None = None,
) -> list[Step]:
    """The extraction steps with their SQL, for the customer to run (options 1 and 2).

    Steps that need the table or column list are `needs_discovery` until `discovered` points at a
    folder holding the customer's tables.csv and columns.csv from a first run. An engine that lists
    columns per table (Spark) needs one more round: tables.csv first, then columns.csv; run
    finalize() on the customer's folder to build those files from the per-table results.
    """
    eng = get_engine(engine)
    scope = make_scope(eng.dialect, tables, schemas, include, exclude, eng.name_case)
    opts = _options(stats, stats_values, stats_sample, stats_columns, window)
    if discovered is not None:
        found, cols = _discovered(Path(discovered))
        return _plan(eng, scope, opts, found, cols)
    # explicit table names are not enough for steps that need the table list: the list also
    # gives each table's kind (table or view) and its stored name, so those steps wait for it
    return _plan(eng, scope, opts, None, None)


def script(engine: str, steps: list[Step], out_dir: str = "bundle", request: Request | None = None) -> str:
    """The steps as one script in the engine's own form (option 2)."""
    req = request.model_dump(mode="json") if request is not None else {}
    return get_engine(engine).script(steps, out_dir, req)


def request_for(
    *,
    tables: list[str] | None = None,
    schemas: list[str] | None = None,
    include: list[str] | tuple[str, ...] = (),
    exclude: list[str] | tuple[str, ...] = (),
    window: tuple[str, str] | None = None,
    stats: bool = False,
    stats_values: bool = False,
    stats_sample: float | int | str | Decimal | None = None,
    stats_columns: dict[str, list[str]] | None = None,
) -> Request:
    """The Request record for these arguments (as stored in the manifest)."""
    return _request(
        tables, schemas, include, exclude, _options(stats, stats_values, stats_sample, stats_columns, window)
    )


# ---- run (option 3) ---------------------------------------------------------------------------
def run(
    engine: str,
    *,
    out_dir: str | Path,
    url: str | None = None,
    connection: Any = None,
    tables: list[str] | None = None,
    schemas: list[str] | None = None,
    include: list[str] | tuple[str, ...] = (),
    exclude: list[str] | tuple[str, ...] = (),
    window: tuple[str, str] | None = None,
    stats: bool = False,
    stats_values: bool = False,
    stats_sample: float | int | str | Decimal | None = None,
    stats_columns: dict[str, list[str]] | None = None,
    engine_options: dict[str, str] | None = None,
) -> BundleManifest:
    """Connect, run every step, write the bundle and its manifest into `out_dir`.

    `engine_options` are options only some engines take (Engine.options), for example Spark's
    {"history_url": ...}; an option the engine does not know is an error."""
    eng = get_engine(engine)
    scope = make_scope(eng.dialect, tables, schemas, include, exclude, eng.name_case)
    opts = _options(stats, stats_values, stats_sample, stats_columns, window)
    request = _request(tables, schemas, include, exclude, opts)
    options = dict(engine_options or {})
    unknown = sorted(set(options) - set(eng.options))
    if unknown:
        known = ", ".join(sorted(eng.options)) or "none"
        raise ValueError(f"engine {eng.name} does not take engine_options {unknown}; it takes: {known}")
    if (url is None) == (connection is None):
        raise ValueError("give either url or connection")
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    started = datetime.now(UTC)
    con = eng.adapt_connection(connection) if connection is not None else eng.connect(url)
    results: dict[str, StepResult] = {}
    tabs: list[TableRef] | None = None
    cols: Columns | None = None
    try:
        # discovery rounds: steps that need the table list wait for list_tables, steps that need
        # the columns wait for list_columns (which itself may need the table list)
        for _ in range(3):
            for st in _plan(eng, scope, opts, tabs, cols):
                if st.name in results or st.status == "needs_discovery":
                    continue
                if st.status == "ready":
                    results[st.name] = _execute(eng, con, st, out, scope)
                elif st.status == "external":
                    results[st.name] = _run_external(eng, st, scope, opts, options, out)
                else:
                    results[st.name] = StepResult(name=st.name, output=st.output, status=st.status, note=st.note)
            found, found_cols = _discovered(out)
            new_tabs = found if tabs is None and _ok(results, "list_tables") else tabs
            new_cols = found_cols if cols is None and _ok(results, "list_columns") else cols
            if (new_tabs, new_cols) == (tabs, cols):
                break
            tabs, cols = new_tabs, new_cols
        for spec in STEP_SPECS:
            if spec.name not in results:  # still waiting for a discovery step that failed
                results[spec.name] = StepResult(
                    name=spec.name, output=spec.output, status="failed", note="table or column discovery failed"
                )
    finally:
        if connection is None:
            con.close()
    return _write_manifest(eng, out, request, "connection", started, results, eng.target(url))


def _ok(results: dict[str, StepResult], step: str) -> bool:
    r = results.get(step)
    return r is not None and r.status == "ok"


def _error(e: Exception) -> str:
    first = str(e).splitlines()[0] if str(e) else ""
    return f"{type(e).__name__}: {first[:300]}"


def _execute(eng: Engine, con: Any, st: Step, out: Path, scope: Scope) -> StepResult:
    if st.per_table:
        return _execute_per_table(eng, con, st, out, scope)
    spec = SPEC_BY_NAME[st.name]
    t0 = time.monotonic()
    path = out / st.output
    cur = con.cursor()
    try:
        cur.execute(st.sql)
        names = [d[0] for d in cur.description]
        check_columns(spec.model, names, st.name)
        rows = write_rows(path, spec.model, cur.fetchall())
    except Exception as e:  # driver errors differ per engine: record the step as failed
        path.unlink(missing_ok=True)
        return StepResult(name=st.name, output=st.output, status="failed", note=_error(e))
    finally:
        cur.close()
    ms = int((time.monotonic() - t0) * 1000)
    return StepResult(name=st.name, output=st.output, status="ok", rows=rows, duration_ms=ms)


def _label(item: TableRef | SchemaRef) -> str:
    if isinstance(item, SchemaRef):
        return f"{item.catalog}.{item.schema}"
    return f"{item.catalog}.{item.schema}.{item.name}"


def _items(st: Step) -> str:
    return "schemas" if st.per_table and isinstance(st.per_table[0][0], SchemaRef) else "tables"


def _execute_per_table(eng: Engine, con: Any, st: Step, out: Path, scope: Scope) -> StepResult:
    """One statement per table (or schema). An item that fails (no privilege, dropped meanwhile) is
    left out and counted in the note; the step fails only if every item fails."""
    spec = SPEC_BY_NAME[st.name]
    t0 = time.monotonic()
    rows, results, errors = [], [], []
    for ref, sql in st.per_table:
        cur = con.cursor()
        try:
            cur.execute(sql)
            if st.per_table_result == "rows":
                names = [d[0] for d in cur.description]
                results.append((ref, [dict(zip(names, r, strict=True)) for r in cur.fetchall()]))
                continue
            first = cur.fetchone()
            if first is None or first[0] is None or not str(first[0]).strip():
                raise ValueError("empty result")
            # stripped, as finalize() reads a saved result: the same text either way
            rows.append(eng.per_table_row(st.name, ref, str(first[0]).strip()))
        except Exception as e:  # driver errors differ per engine: record the item as failed
            errors.append(f"{_label(ref)}: {_error(e)}")
        finally:
            cur.close()
    ms = int((time.monotonic() - t0) * 1000)
    if len(errors) == len(st.per_table):
        return StepResult(name=st.name, output=st.output, status="failed", duration_ms=ms, note=errors[0])
    try:
        if st.per_table_result == "rows":
            rows = eng.per_table_rows(st.name, scope, results)
        n = write_rows(out / st.output, spec.model, rows)
    except Exception as e:  # a result the engine cannot convert, or a row outside the contract
        (out / st.output).unlink(missing_ok=True)
        return StepResult(name=st.name, output=st.output, status="failed", duration_ms=ms, note=_error(e))
    note = f"{len(errors)} of {len(st.per_table)} {_items(st)} failed; first: {errors[0]}" if errors else ""
    return StepResult(name=st.name, output=st.output, status="ok", rows=n, duration_ms=ms, note=note[:500])


def _run_external(eng: Engine, st: Step, scope: Scope, opts: Options, options: dict[str, str], out: Path) -> StepResult:
    """A step done without SQL (Engine.run_external)."""
    spec = SPEC_BY_NAME[st.name]
    t0 = time.monotonic()
    try:
        rows = eng.run_external(st.name, scope, opts, options, out)
        n = write_rows(out / st.output, spec.model, rows)
    except SkipStep as e:
        return StepResult(name=st.name, output=st.output, status="skipped", note=str(e))
    except Exception as e:  # network and server errors differ: record the step as failed
        (out / st.output).unlink(missing_ok=True)
        return StepResult(name=st.name, output=st.output, status="failed", note=_error(e))
    ms = int((time.monotonic() - t0) * 1000)
    return StepResult(name=st.name, output=st.output, status="ok", rows=n, duration_ms=ms)


# ---- manifest ---------------------------------------------------------------------------------
def finalize(engine: str, out_dir: str | Path, request: Request) -> BundleManifest:
    """Manifest for a bundle the customer made with a generated script (option 2)."""
    eng = get_engine(engine)
    out = Path(out_dir)
    window = None
    if request.history_window is not None:
        window = tuple(t.isoformat() for t in request.history_window)
    opts = _options(
        request.stats,
        request.stats_values,
        request.stats_sample_percent,
        {"include": request.stats_columns_include, "exclude": request.stats_columns_exclude},
        window,
    )
    scope = make_scope(
        eng.dialect, request.tables or None, request.schemas or None, request.include, request.exclude, eng.name_case
    )
    results: dict[str, StepResult] = {}
    # build step files from per-table results and external saves; a built tables.csv or
    # columns.csv can make further steps ready, hence the rounds
    for _ in range(3):
        tabs, cols = _discovered(out)
        built = False
        for st in _plan(eng, scope, opts, tabs, cols):
            # the saved per-table files (or external saves) are the source: rebuilt on every call
            folder = out / st.per_table_dir
            if st.name in results or not folder.is_dir():
                continue
            if st.status == "ready" and st.per_table:
                results[st.name] = _assemble_per_table(eng, st, out, scope)
                built = True
            elif st.status == "external":
                results[st.name] = _assemble_external(eng, st, scope, opts, out)
                built = True
        if not built:
            break
    tabs, cols = _discovered(out)
    for st in _plan(eng, scope, opts, tabs, cols):
        path = out / st.output
        if st.name in results:
            continue
        if path.exists():
            results[st.name] = StepResult(name=st.name, output=st.output, status="ok", rows=count_rows(path))
        elif st.status in ("skipped", "unavailable"):
            results[st.name] = StepResult(name=st.name, output=st.output, status=st.status, note=st.note)
        else:
            results[st.name] = StepResult(name=st.name, output=st.output, status="missing", note="file not found")
    return _write_manifest(eng, out, request, "script", None, results, None)


def _assemble_per_table(eng: Engine, st: Step, out: Path, scope: Scope) -> StepResult:
    """Script form: the customer saved each per-table result as <dir>/0001.sql (its text) or
    <dir>/0001.jsonl (its rows), ... in the order of the script. Build the step file from them."""
    spec = SPEC_BY_NAME[st.name]
    rows, results, missing = [], [], 0
    try:
        for i, (ref, _) in enumerate(st.per_table, 1):
            f = out / st.per_table_file(i)
            if not f.exists():
                missing += 1
            elif st.per_table_result == "rows":
                results.append((ref, _json_lines(f)))
            elif f.read_text(encoding="utf-8").strip():
                rows.append(eng.per_table_row(st.name, ref, f.read_text(encoding="utf-8").strip()))
            else:
                missing += 1
        if missing == len(st.per_table):
            return StepResult(name=st.name, output=st.output, status="missing", note=f"no files in {st.per_table_dir}/")
        if st.per_table_result == "rows":
            rows = eng.per_table_rows(st.name, scope, results)
        n = write_rows(out / st.output, spec.model, rows)
    except (ValueError, TypeError) as e:  # a saved file that is not what the script writes
        (out / st.output).unlink(missing_ok=True)
        return StepResult(name=st.name, output=st.output, status="failed", note=_error(e))
    note = f"{missing} of {len(st.per_table)} {_items(st)[:-1]} files missing" if missing else ""
    return StepResult(name=st.name, output=st.output, status="ok", rows=n, note=note)


def _json_lines(path: Path) -> list[dict[str, Any]]:
    """A saved command result: one JSON object per line."""
    rows = []
    with path.open(encoding="utf-8") as f:
        for k, line in enumerate(f, 1):
            if not line.strip():
                continue
            row = json.loads(line)
            if not isinstance(row, dict):
                raise ValueError(f"{path.name} line {k}: not a JSON object")
            rows.append(row)
    return rows


def _assemble_external(eng: Engine, st: Step, scope: Scope, opts: Options, out: Path) -> StepResult:
    """Script form: build an External step's file from what the customer saved in its folder."""
    spec = SPEC_BY_NAME[st.name]
    try:
        rows = eng.assemble_external(st.name, scope, opts, out / st.per_table_dir, out)
        if rows is None:
            return StepResult(
                name=st.name, output=st.output, status="missing", note=f"nothing usable in {st.per_table_dir}/"
            )
        n = write_rows(out / st.output, spec.model, rows)
    except (ValueError, TypeError, KeyError) as e:  # saved files that are not what the steps describe
        (out / st.output).unlink(missing_ok=True)
        return StepResult(name=st.name, output=st.output, status="failed", note=_error(e))
    return StepResult(name=st.name, output=st.output, status="ok", rows=n)


def _write_manifest(
    eng: Engine,
    out: Path,
    request: Request,
    option: str,
    started: datetime | None,
    results: dict[str, StepResult],
    target: str | None,
) -> BundleManifest:
    ctx = read_rows(out / "context.json", Context)
    c = ctx[0] if ctx else None
    entries = read_rows(out / "tables.csv", TableEntry)
    files = {
        r.output: sha256(out / r.output) for r in results.values() if r.status == "ok" and (out / r.output).exists()
    }
    manifest = BundleManifest(
        option=option,
        engine=eng.name,
        engine_version=c.engine_version if c else None,
        extractor_version=__version__,
        template_version=template_version(eng.templates()),
        extraction_started_at=started,
        extraction_finished_at=datetime.now(UTC),
        target=target or (c.current_catalog if c else None),
        user=c.current_user if c else None,
        role=c.current_role if c else None,
        request=request,
        resolved_tables=sum(1 for e in entries if e.kind == "table"),
        resolved_views=sum(1 for e in entries if e.kind != "table"),
        steps=[results[s.name] for s in STEP_SPECS if s.name in results],
        literal_policy="values" if request.stats and request.stats_values else "no_values",
        files=dict(sorted(files.items())),
    )
    (out / "manifest.json").write_text(manifest.model_dump_json(indent=2, by_alias=True) + "\n", encoding="utf-8")
    return manifest
