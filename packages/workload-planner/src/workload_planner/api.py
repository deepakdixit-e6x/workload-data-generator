"""Planner API: plan(workload, ...) -> PlanResult, verify(result, workload) -> VerifyResult.

    from workload_planner import Workload, plan, verify

    w = Workload.from_sql("duckdb", ddl=["tpch/dss.ddl"], queries=["tpch/queries"])
    p = plan(w, seed=42, size="10GB")
    Path("plan.json").write_text(p.to_json())
    r = verify(p, w)

Nothing here writes files or prints: results are values, problems are exceptions.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from fractions import Fraction
from functools import cached_property
from pathlib import Path
from typing import Any

from workload_models.plan import Plan, dump_plan, load_plan

from .adapters.plain_sql import split_workload
from .analyze.ddl import load_schema
from .analyze.model import Diagnostics
from .plan.build import (
    DEFAULT_CHUNK_BYTES,
    DEFAULT_WITNESS_VARIANTS,
    PlanInputs,
    PlanningError,
    build_plan,
    history_queries_only,
    jsonable,
)
from .plan.domains import FK_SKEW_MODES, check_tiers
from .plan.report import render_report
from .workload import Workload

__all__ = [
    "DataVerifyResult",
    "PlanResult",
    "PlanningError",
    "VerifyResult",
    "parse_scale_factor",
    "parse_size",
    "plan",
    "verify",
    "verify_data",
]

_UNITS = {
    "": 1,
    "B": 1,
    "KB": 10**3,
    "MB": 10**6,
    "GB": 10**9,
    "TB": 10**12,
    "PB": 10**15,
    "KIB": 2**10,
    "MIB": 2**20,
    "GIB": 2**30,
    "TIB": 2**40,
    "PIB": 2**50,
}
SF_MIN, SF_MAX = Fraction(1, 10), Fraction(100000)


def parse_size(size: int | str) -> int:
    """Bytes from an int or a text such as "10GB", "1.5TB", "512MiB" (decimal and binary units)."""
    if isinstance(size, bool):
        raise ValueError(f"invalid size {size!r}")
    if isinstance(size, int):
        value = Fraction(size)
    else:
        m = re.fullmatch(r"\s*([0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]*)\s*", size)
        if not m or m.group(2).upper() not in _UNITS:
            raise ValueError(f"invalid size {size!r} (examples: 10GB, 1.5TB, 512MiB)")
        value = Fraction(m.group(1)) * _UNITS[m.group(2).upper()]
    if value.denominator != 1 or value <= 0:
        raise ValueError(f"size {size!r} must be a positive whole number of bytes")
    return int(value)


def parse_scale_factor(sf: int | str | Fraction) -> Fraction:
    """Scale factor (1 = 1 GB canonical CSV), between 0.1 and 100000, as an exact fraction."""
    if isinstance(sf, (bool, float)):
        raise ValueError(f"invalid scale factor {sf!r}: give an int, a decimal text or a Fraction")
    try:
        value = Fraction(sf.strip() if isinstance(sf, str) else sf)
    except ValueError as e:
        raise ValueError(f"invalid scale factor {sf!r}") from e
    if not SF_MIN <= value <= SF_MAX:
        raise ValueError("scale factor must be between 0.1 and 100000")
    if (value * 10**9).denominator != 1:
        raise ValueError("scale factor implies a fractional byte count")
    return value


def _row_counts(row_counts: Mapping[str, int | Mapping[str, Any]]) -> tuple[dict[str, int], set[str]]:
    """{"table": rows} or {"table": {"rows": n, "mode": "fixed" | "reference"}}."""
    counts, fixed = {}, set()
    for t, v in row_counts.items():
        if isinstance(v, Mapping):
            mode = v.get("mode", "reference")
            if mode not in ("fixed", "reference"):
                raise ValueError(f"row count mode for {t} must be fixed or reference, not {mode!r}")
            n = v["rows"]
            if mode == "fixed":
                fixed.add(t)
        else:
            n = v
        if isinstance(n, bool) or not isinstance(n, int) or n < 1:
            raise ValueError(f"row count for {t} must be a positive integer")
        counts[t] = n
    return counts, fixed


_OVERRIDE_CLASSES = ("fact", "dimension", "fixed", "calendar")


def _overrides(overrides: Mapping[str, Mapping[str, Any]]) -> dict[str, dict[str, Any]]:
    """{"table": {"class": ..., "alpha": "1/2"}}, with alpha as an exact number."""
    out: dict[str, dict[str, Any]] = {}
    for t, o in overrides.items():
        unknown = sorted(set(o) - {"class", "alpha"})
        if unknown:
            raise ValueError(f"unknown override for {t}: {', '.join(unknown)} (known: class, alpha)")
        entry: dict[str, Any] = {}
        if "class" in o:
            if o["class"] not in _OVERRIDE_CLASSES:
                raise ValueError(f"class override for {t} must be one of {', '.join(_OVERRIDE_CLASSES)}")
            entry["class"] = o["class"]
        if "alpha" in o:
            a = o["alpha"]
            try:
                if isinstance(a, (bool, float)):
                    raise TypeError
                alpha = Fraction(a)
            except (TypeError, ValueError, ZeroDivisionError) as e:
                raise ValueError(f"alpha override for {t} must be an exact number such as 1/2, not {a!r}") from e
            if not 0 <= alpha <= 1:
                raise ValueError(f"alpha override for {t} must be between 0 and 1")
            entry["alpha"] = alpha
        out[t] = entry
    return out


@dataclass(frozen=True)
class PlanResult:
    plan: dict[str, Any]  # JSON-ready: exact numbers are "p/q" strings
    diagnostics: list[dict[str, Any]]

    @cached_property
    def contract(self) -> Plan:
        """The plan as the validated workload_models.plan.Plan contract."""
        return Plan.model_validate(self.plan)

    def to_json(self) -> str:
        """plan.json text. Same inputs, seed and version give the same bytes."""
        return dump_plan(self.contract)

    def report(self) -> str:
        """Planning report as Markdown."""
        return render_report(self.plan)


def plan(
    workload: Workload,
    *,
    seed: int,
    size: int | str | None = None,
    scale_factor: int | str | Fraction | None = None,
    row_counts: Mapping[str, int | Mapping[str, Any]] | None = None,
    overrides: Mapping[str, Mapping[str, Any]] | None = None,
    name_rules: bool = True,
    chunk_size: int | str = DEFAULT_CHUNK_BYTES,
    witness_variants: int = DEFAULT_WITNESS_VARIANTS,
    fk_skew: str | Mapping[str, Any] = "default",
) -> PlanResult:
    """Plan synthetic data for the workload.

    Give the target as `size` (bytes of canonical CSV, e.g. "10GB") or `scale_factor` (1 = 1 GB),
    or give `row_counts` alone for exact counts. `overrides`: {"table": {"class": "fact" |
    "dimension" | "fixed" | "calendar", "alpha": "1/2"}}. `name_rules=False` turns off meaning
    inferred from column and table names. History queries of the same shape (template) with other
    literals are grouped: the `witness_variants` most-run ones get witness rows. Raises ValueError
    for bad arguments and PlanningError (with `.diags`) when no plan can be made.

    `fk_skew` sets how generated foreign keys spread over their parents: "default" skews foreign
    keys from fact to dimension tables (the hottest 1% of parents get 1/5 of the rows, the next 9%
    get 3/10) unless column statistics or history say otherwise, and keeps others uniform;
    "uniform" spreads every foreign key evenly (the data of plans before skew). A mapping
    {relationship id: "default" | "uniform" | [(parents, share), ...]} sets single relationships;
    tiers are exact fractions (int, Fraction or "p/q"), hottest first, each column summing to 1.
    """
    if isinstance(seed, bool) or not isinstance(seed, int) or not 0 <= seed < 2**64:
        raise ValueError("seed must be an unsigned 64-bit integer")
    if size is not None and scale_factor is not None:
        raise ValueError("give size or scale_factor, not both")
    if isinstance(witness_variants, bool) or not isinstance(witness_variants, int) or witness_variants < 1:
        raise ValueError("witness_variants must be a positive integer")
    if isinstance(fk_skew, str):
        if fk_skew not in FK_SKEW_MODES:
            raise ValueError(f"fk_skew must be one of {', '.join(FK_SKEW_MODES)}, or a mapping")
    elif isinstance(fk_skew, Mapping):
        for k, v in fk_skew.items():
            if isinstance(v, str):
                if v not in FK_SKEW_MODES:
                    raise ValueError(f"fk_skew[{k!r}] must be one of {', '.join(FK_SKEW_MODES)}, or tiers")
            else:
                check_tiers(v, f"fk_skew[{k!r}]")
        fk_skew = dict(fk_skew)
    else:
        raise ValueError("fk_skew must be 'default', 'uniform' or a mapping")
    counts, fixed = _row_counts(row_counts or {})
    if size is None and scale_factor is None and not counts:
        raise ValueError("give size or scale_factor, or row_counts for exact counts")
    sf = parse_scale_factor(scale_factor) if scale_factor is not None else None
    target = parse_size(size) if size is not None else (int(sf * 10**9) if sf is not None else None)
    inputs = PlanInputs(
        dialect=workload.dialect,
        ddl_files=list(workload.ddl),
        workload_files=[(q.id, q.sql) for q in workload.queries],
        seed=seed,
        target_bytes=target,
        scale_factor=sf,
        counts=counts,
        fixed_tables=fixed,
        overrides=_overrides(overrides or {}),
        name_rules=name_rules,
        chunk_bytes=parse_size(chunk_size),
        history=frozenset(q.id for q in workload.queries if q.from_history),
        notes=workload.notes,
        ddl_locations={src: (cat, sch) for src, cat, sch in workload.ddl_locations},
        sessions=workload.sessions(),
        runs={q.id: q.runs for q in workload.queries if q.from_history},
        observed={
            q.id: {o.metric: (o.count, o.min, o.max, o.total) for o in q.observed}
            for q in workload.queries
            if q.observed
        },
        witness_variants=witness_variants,
        table_counts=[(c.catalog, c.schema, c.table, c.rows) for c in workload.table_counts],
        column_stats=list(workload.column_stats),
        stats_values=workload.stats_values,
        fk_skew=fk_skew,
    )
    result, diags, _ = build_plan(inputs)
    out = PlanResult(jsonable(result), diags.items)
    _ = out.contract  # every plan is checked against the contract (a failure here is a planner bug)
    return out


@dataclass(frozen=True)
class VerifyResult:
    materialized_rows: dict[str, int]
    summary: dict[str, dict[str, int]]  # per plan status: queries, non_empty, errors
    guaranteed_failures: list[dict[str, Any]]  # guaranteed queries that returned no rows
    results: list[dict[str, Any]]  # per query: id, l0 status, rows, error

    @property
    def ok(self) -> bool:
        return not self.guaranteed_failures

    def to_json(self) -> str:
        return json.dumps(self.__dict__, indent=1, default=str) + "\n"


def _plan_json(result: PlanResult | Mapping[str, Any]) -> dict[str, Any]:
    if isinstance(result, PlanResult):
        return result.plan
    # read back from plan.json: refuse another format version or anything not a plan
    return json.loads(dump_plan(load_plan(json.dumps(dict(result)))))


def _run_inputs(p: dict[str, Any], workload: Workload) -> tuple[list, list]:
    """The statements verification runs (history queries the plan left out are not run) and the
    views of the DDL as (catalog, schema, name, columns, query SQL)."""
    history = frozenset(q.id for q in workload.queries if q.from_history)
    planned = {q["id"] for q in p["queries"]["items"]}
    diags = Diagnostics()
    statements = split_workload([(q.id, q.sql) for q in workload.queries], workload.dialect, diags)
    statements = [s for s in history_queries_only(statements, history, diags) if s[1] not in history or s[0] in planned]
    schema, _ = load_schema(
        list(workload.ddl),
        workload.dialect,
        Diagnostics(),
        {src: (cat, sch) for src, cat, sch in workload.ddl_locations},
    )
    views = [(v.catalog, v.schema, v.bare, v.columns, v.body.sql(workload.dialect)) for v in schema.views]
    return statements, views


def verify(result: PlanResult | Mapping[str, Any], workload: Workload) -> VerifyResult:
    """Materialize the plan's witness rows in DuckDB and run the workload's queries on them.

    `result` is a PlanResult or a plan read back from plan.json. History queries the plan left out
    are not run. Needs the `verify` extra (duckdb).
    """
    from .verify.run import verify as run_verify

    p = _plan_json(result)
    statements, views = _run_inputs(p, workload)
    res = run_verify(p, statements, workload.dialect, workload.sessions(), views)
    return VerifyResult(res["materialized_rows"], res["summary"], res["guaranteed_failures"], res["results"])


@dataclass(frozen=True)
class DataVerifyResult:
    sizing: dict[str, int]  # planned_bytes, bytes, difference_bytes (all tables)
    tables: list[dict[str, Any]]  # per table: rows planned and loaded, planned bytes and bytes
    primary_keys: list[dict[str, Any]]  # per table with a primary key: duplicates, nulls
    foreign_keys: list[dict[str, Any]]  # per generated relationship: orphans
    summary: dict[str, dict[str, int]]  # per plan status: queries, non_empty, errors
    guaranteed_failures: list[dict[str, Any]]
    results: list[dict[str, Any]]  # per query: id, l0 status, rows, error
    # history result sizes (L1): per template target, estimate, actual and |ln((actual+1)/(target+1))|,
    # and the median of that error; reported, not part of `ok`
    cardinality: dict[str, Any] = field(default_factory=dict)
    # format of the files verified ("csv", "parquet"); sizing.planned_bytes are canonical CSV bytes
    # whatever the format, sizing.bytes what was written
    data_format: str = "csv"

    @property
    def ok(self) -> bool:
        """Every guaranteed query returns rows, every row was loaded, keys are unique and
        foreign keys resolve."""
        return (
            not self.guaranteed_failures
            and all(t["rows_loaded"] == t["rows_planned"] for t in self.tables)
            and all(k["duplicates"] == 0 and k["nulls"] == 0 for k in self.primary_keys)
            and all(f["orphans"] == 0 for f in self.foreign_keys)
        )

    def to_json(self) -> str:
        return json.dumps(self.__dict__, indent=1, default=str) + "\n"


def verify_data(
    result: PlanResult | Mapping[str, Any],
    workload: Workload,
    data_dir: str | Path,
    *,
    check_files: bool = True,
) -> DataVerifyResult:
    """Load the generated data in `data_dir` (CSV or Parquet, written by workload_engine.generate
    for this plan) into DuckDB and run the workload on the full data. Reports planned against actual bytes, primary key
    duplicates and nulls, foreign keys without a parent, and the rows each query returns.

    `check_files` compares every file's SHA-256 with manifest.json (sizes are always compared).
    Raises DataError when the folder belongs to another plan or files are missing or changed.
    Needs the `verify` extra (duckdb).
    """
    from .verify.data import verify_data as run_verify_data

    p = _plan_json(result)
    statements, views = _run_inputs(p, workload)
    res = run_verify_data(
        p, statements, workload.dialect, Path(data_dir), workload.sessions(), views, check_files=check_files
    )
    return DataVerifyResult(
        res["sizing"],
        res["tables"],
        res["primary_keys"],
        res["foreign_keys"],
        res["summary"],
        res["guaranteed_failures"],
        res["results"],
        res["cardinality"],
        res["data_format"],
    )
