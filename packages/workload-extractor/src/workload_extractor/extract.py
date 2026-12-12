"""Public API: render the extraction SQL (options 1 and 2) or run it (option 3).

steps = render("duckdb", tables=["main.orders"])          # SQL per step
text = script("duckdb", steps)                             # a script the customer runs
manifest = finalize("duckdb", "bundle/", request)          # after they send the files back

manifest = run("duckdb", url="duckdb:///shop.duckdb", schemas=["main"], out_dir="bundle/")
"""

from __future__ import annotations

import time
from collections import defaultdict
from datetime import UTC, datetime
from decimal import Decimal
from fnmatch import fnmatchcase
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

from . import __version__
from .bundle_io import check_columns, count_rows, read_rows, sha256, write_rows
from .engines import get_engine
from .engines.base import Engine
from .scope import Scope, TableRef, make_scope
from .sqlrender import template_version
from .steps import SPEC_BY_NAME, STEP_SPECS, Options, Step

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
    return Options(
        stats=stats,
        stats_values=stats_values,
        stats_sample=sample,
        stats_columns_include=tuple(cols.get("include", ())),
        stats_columns_exclude=tuple(cols.get("exclude", ())),
        window=window,
    )


def _request(tables, schemas, include, exclude, opts: Options) -> Request:
    return Request(
        tables=list(tables or []),
        schemas=list(schemas or []),
        include=list(include),
        exclude=list(exclude),
        history_window=opts.window,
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
        if sql is None:
            out.append(Step(spec.name, spec.output, "skipped", note="nothing to extract for this step"))
        else:
            out.append(Step(spec.name, spec.output, "ready", sql=sql))
    return out


def _discovered(folder: Path) -> tuple[list[TableRef], Columns]:
    tables = [TableRef(e.catalog, e.schema_name, e.name, e.kind) for e in read_rows(folder / "tables.csv", TableEntry)]
    columns: Columns = defaultdict(list)
    for e in read_rows(folder / "columns.csv", ColumnEntry):
        columns[(e.catalog or "", e.schema_name or "", e.table)].append(e)
    return tables, dict(columns)


def _explicit_tables(scope: Scope) -> list[TableRef] | None:
    if not scope.tables:
        return None
    return [
        t
        for t in scope.tables
        if (not scope.include or any(fnmatchcase(t.name, p) for p in scope.include))
        and not any(fnmatchcase(t.name, p) for p in scope.exclude)
    ]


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
    folder holding the customer's tables.csv and columns.csv from a first run.
    """
    eng = get_engine(engine)
    scope = make_scope(eng.dialect, tables, schemas, include, exclude)
    opts = _options(stats, stats_values, stats_sample, stats_columns, window)
    if discovered is not None:
        found, cols = _discovered(Path(discovered))
        return _plan(eng, scope, opts, found, cols)
    return _plan(eng, scope, opts, _explicit_tables(scope), None)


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
) -> BundleManifest:
    """Connect, run every step, write the bundle and its manifest into `out_dir`."""
    eng = get_engine(engine)
    scope = make_scope(eng.dialect, tables, schemas, include, exclude)
    opts = _options(stats, stats_values, stats_sample, stats_columns, window)
    request = _request(tables, schemas, include, exclude, opts)
    if (url is None) == (connection is None):
        raise ValueError("give either url or connection")
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    started = datetime.now(UTC)
    con = connection if connection is not None else eng.connect(url)
    results: dict[str, StepResult] = {}
    try:
        for st in _plan(eng, scope, opts, None, None):
            if st.status == "ready":
                results[st.name] = _execute(con, st, out)
        discovered = None
        if results.get("list_tables", _FAILED).status == "ok" and results.get("list_columns", _FAILED).status == "ok":
            discovered = _discovered(out)
        tabs, cols = discovered if discovered else (None, None)
        for st in _plan(eng, scope, opts, tabs, cols):
            if st.name in results:
                continue
            if st.status == "ready":
                results[st.name] = _execute(con, st, out)
            elif st.status == "needs_discovery":
                results[st.name] = StepResult(
                    name=st.name, output=st.output, status="failed", note="table or column discovery failed"
                )
            else:
                results[st.name] = StepResult(name=st.name, output=st.output, status=st.status, note=st.note)
    finally:
        if connection is None:
            con.close()
    return _write_manifest(eng, out, request, "connection", started, results, eng.target(url))


_FAILED = StepResult(name="", output="", status="failed")


def _execute(con: Any, st: Step, out: Path) -> StepResult:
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
        return StepResult(
            name=st.name, output=st.output, status="failed", note=f"{type(e).__name__}: {str(e).splitlines()[0][:300]}"
        )
    finally:
        cur.close()
    ms = int((time.monotonic() - t0) * 1000)
    return StepResult(name=st.name, output=st.output, status="ok", rows=rows, duration_ms=ms)


# ---- manifest ---------------------------------------------------------------------------------
def finalize(engine: str, out_dir: str | Path, request: Request) -> BundleManifest:
    """Manifest for a bundle the customer made with a generated script (option 2)."""
    eng = get_engine(engine)
    out = Path(out_dir)
    opts = _options(
        request.stats,
        request.stats_values,
        request.stats_sample_percent,
        {"include": request.stats_columns_include, "exclude": request.stats_columns_exclude},
        None,
    )
    scope = make_scope(eng.dialect, request.tables or None, request.schemas or None, request.include, request.exclude)
    tabs, cols = _discovered(out)
    results = {}
    for st in _plan(eng, scope, opts, tabs, cols):
        path = out / st.output
        if path.exists():
            results[st.name] = StepResult(name=st.name, output=st.output, status="ok", rows=count_rows(path))
        elif st.status in ("skipped", "unavailable"):
            results[st.name] = StepResult(name=st.name, output=st.output, status=st.status, note=st.note)
        else:
            results[st.name] = StepResult(name=st.name, output=st.output, status="missing", note="file not found")
    return _write_manifest(eng, out, request, "script", None, results, None)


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
        template_version=template_version(eng.name),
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
