"""Orchestrates the planner stages and assembles plan.json."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from fractions import Fraction
from typing import Any

import sqlglot

from workload_models.plan import JSON_INT_LIMIT, PLAN_FORMAT

from ..adapters.plain_sql import split_workload
from ..analyze.classify import classify_tables
from ..analyze.ddl import load_schema
from ..analyze.model import Diagnostics
from ..analyze.namerules import NAME_RULES_VERSION
from ..analyze.relationships import build_relationships, topo_order
from ..analyze.workload import analyze_workload
from ..normalize.datatypes import type_label
from .canonical import CANONICAL_CSV, frac_str
from .domains import DEFAULTS, LiteralRegistry, build_column_plans, render_literal
from .keys import IntKey, composite_capacity
from .sizing import SF_UNIT, Sizer, default_reference_rows, solve_growth
from .solver import CUSTOMER_COUNT_SOURCES, MET, SolverResult, solve
from .witness import WitnessPlanner

GENERATOR_VERSION = "0.1.0-proto"
# 0.2: tables[].location; 0.3: queries runs, observed, templates; 0.4: null_fraction applies to
# joined and IS NOT NULL columns too, never to witness rows; 0.5: tables[].reference_rows_source;
# 0.6: columns[].stats_sources, generator "distinct"; 0.7: queries[].views; 1.0: frozen as the
# workload_models.plan contract (integers beyond 2^53 as strings, value texts without CSV quoting)
DEFAULT_CHUNK_BYTES = 128 * 2**20
DEFAULT_WITNESS_VARIANTS = 3


@dataclass
class PlanInputs:
    dialect: str
    ddl_files: list[tuple[str, str]]
    workload_files: list[tuple[str, str]] = field(default_factory=list)
    seed: int = 0
    target_bytes: int | None = None
    scale_factor: Fraction | None = None
    counts: dict[str, int] = field(default_factory=dict)
    fixed_tables: set[str] = field(default_factory=set)
    overrides: dict[str, dict] = field(default_factory=dict)
    name_rules: bool = True
    chunk_bytes: int = DEFAULT_CHUNK_BYTES
    # workload_files entries that come from a query history: their statements that are not queries,
    # or read no table of the schema, are left out (counted in the diagnostics)
    history: frozenset[str] = frozenset()
    notes: tuple[tuple[str, str], ...] = ()  # (code, message) from reading the sources
    # (catalog, schema) per ddl_files entry whose tables' location is known apart from the text
    ddl_locations: dict[str, tuple[str | None, str | None]] = field(default_factory=dict)
    # (catalog, schema) a workload_files entry ran in (query history session), to resolve its tables
    sessions: dict[str, tuple[str | None, str | None]] = field(default_factory=dict)
    # history entries: how often each ran, and what the engine reported for those runs:
    # {metric: (runs reporting it, min, max, total)}
    runs: dict[str, int] = field(default_factory=dict)
    observed: dict[str, dict[str, tuple[int, int, int, int]]] = field(default_factory=dict)
    witness_variants: int = DEFAULT_WITNESS_VARIANTS  # history queries given witness rows per template
    # (catalog, schema, table, rows) from the engine's table statistics, resolved against the DDL
    table_counts: list[tuple[str | None, str | None, str, int]] = field(default_factory=list)
    # (catalog, schema, table, column, metric, value text) from the engine's column statistics
    column_stats: list[tuple[str | None, str | None, str, str, str, str]] = field(default_factory=list)
    stats_values: bool = False  # value-bearing statistics (min, max, top_values) may be used
    # parent skew of generated foreign keys: "default" (fact to dimension skewed unless statistics or
    # history say otherwise), "uniform", or {relationship id: "default" | "uniform" | tiers}
    fk_skew: Any = "default"


class PlanningError(Exception):
    def __init__(self, diags: Diagnostics):
        self.diags = diags
        super().__init__("; ".join(i["message"] for i in diags.items if i["level"] == "error"))


def jsonable(o: Any) -> Any:
    if isinstance(o, bool):
        return o
    if isinstance(o, int) and abs(o) > JSON_INT_LIMIT:
        return str(o)  # beyond 2^53 a JSON number loses precision in many readers
    if isinstance(o, Fraction):
        return frac_str(o)
    if isinstance(o, dt.datetime):
        return o.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(o, dt.date):
        return o.isoformat()
    if isinstance(o, dict):
        return {str(k): jsonable(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [jsonable(v) for v in o]
    if isinstance(o, set):
        return sorted(jsonable(v) for v in o)
    return o


def canonical_json(o: Any) -> str:
    return json.dumps(jsonable(o), sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _generator_json(gen: dict[str, Any], ctype: dict[str, Any]) -> dict[str, Any]:
    out = {}
    for k, v in gen.items():
        if k == "entries":
            out[k] = [
                {
                    **({"value": render_literal(e["value"], ctype)} if "value" in e else {"pattern": e["pattern"]}),
                    "weight": e["weight"],
                }
                for e in v
            ]
        elif k == "background":
            out[k] = _generator_json(v, ctype)
        else:
            out[k] = v
    return out


def history_queries_only(
    statements: list[tuple[str, str, Any]], history: frozenset[str], diags: Diagnostics
) -> list[tuple[str, str, Any]]:
    """Leave out history statements that are not queries (SHOW, DESCRIBE, INSERT, CREATE, ...)."""
    kept, dropped = [], 0
    for st in statements:
        if st[1] in history and not isinstance(st[2], sqlglot.exp.Query):
            dropped += 1
        else:
            kept.append(st)
    if dropped:
        diags.info("workload.history_not_query", f"{dropped} statements in the history are not queries, left out")
    return kept


def _history_reading_schema(analyses: list, history: frozenset[str], diags: Diagnostics) -> list:
    """Leave out history queries that read no table of the schema (system catalogs, SELECT 1). A query
    whose analysis failed, or whose table names fit several tables, stays, marked, so the problem is
    visible in the plan."""
    kept = [qa for qa in analyses if qa.source not in history or qa.instances or not qa.ok or qa.ambiguous]
    if len(kept) < len(analyses):
        diags.info(
            "workload.history_no_table",
            f"{len(analyses) - len(kept)} queries in the history read no table of the schema, left out",
        )
    return kept


def _observed_json(obs: dict[str, tuple[int, int, int, int]]) -> dict[str, Any]:
    return {m: {"runs": n, "min": lo, "max": hi, "mean": Fraction(total, n)} for m, (n, lo, hi, total) in obs.items()}


def _merge_observed(items: list[dict[str, tuple[int, int, int, int]]]) -> dict[str, tuple[int, int, int, int]]:
    out: dict[str, tuple[int, int, int, int]] = {}
    for obs in items:
        for m, (n, lo, hi, total) in obs.items():
            if m in out:
                n0, lo0, hi0, t0 = out[m]
                out[m] = (n0 + n, min(lo0, lo), max(hi0, hi), t0 + total)
            else:
                out[m] = (n, lo, hi, total)
    return {m: out[m] for m in sorted(out)}


def _observed_result_rows(inp: PlanInputs) -> dict[str, list[int]]:
    return {src: list(obs["result_rows"]) for src, obs in sorted(inp.observed.items()) if "result_rows" in obs}


def _cardinality(
    solved: SolverResult,
    ti: int,
    variants: list,
    inp: PlanInputs,
    rows: dict[str, int],
    counts: dict[str, int],
    count_sources: dict[str, str],
) -> dict[str, Any]:
    """Per template: result rows (L1) target and estimate at the planned size, and rows scanned (L2)
    as reported. Targets are the customer's numbers scaled by planned / customer rows."""
    out: dict[str, Any] = {}
    entry = solved.templates.get(ti)
    if entry is not None:
        cons = entry["constraints"]
        obs = [
            inp.observed[qa.source]["result_rows"]
            for qa in variants
            if "result_rows" in inp.observed.get(qa.source, {})
        ]
        customer = Fraction(sum(o[3] for o in obs), sum(o[0] for o in obs))
        if not cons:
            out["result_rows"] = {"status": "not_modeled", "reason": entry["reason"], "customer_rows": customer}
        else:
            n = sum(c.runs for c in cons)
            root = cons[0].root
            target = sum((c.target * c.runs for c in cons), Fraction(0)) / n
            est = sum((solved.selectivity[c.query] * c.runs for c in cons), Fraction(0)) / n
            met = target == est or (target > 0 and abs(est / target - 1) <= MET)
            out["result_rows"] = {
                "status": "solved" if met else "compromise",
                **({"reason": entry["reason"]} if entry["reason"] else {}),
                "root": root,
                "customer_rows": customer,
                "target_selectivity": target,
                "target_rows": target * rows[root],
                "estimate_rows": est * rows[root],
                "queries": [c.query for c in cons],
            }
    scanned = [
        inp.observed[qa.source]["rows_scanned"] for qa in variants if "rows_scanned" in inp.observed.get(qa.source, {})
    ]
    tables = sorted({t for qa in variants for t in qa.tables})
    if scanned and tables and all(count_sources.get(t) in CUSTOMER_COUNT_SOURCES for t in tables):
        customer = Fraction(sum(o[3] for o in scanned), sum(o[0] for o in scanned))
        planned = sum(rows[t] for t in tables)
        out["rows_scanned"] = {
            "status": "report_only",
            "customer_rows": customer,
            "target_rows": customer * planned / sum(counts[t] for t in tables),
            "estimate_rows": Fraction(planned),
        }
    return out


def _template_groups(analyses: list, inp: PlanInputs) -> list[tuple[str, tuple[str | None, str | None], list]]:
    """History queries grouped by template and session (the same query shape with other literals),
    in plan.json order: most runs first."""
    groups: dict[tuple[str, tuple[str | None, str | None]], list] = {}
    for qa in analyses:
        if qa.source in inp.history:
            groups.setdefault((qa.template, inp.sessions.get(qa.source, (None, None))), []).append(qa)
    out = [(t, sess, vs) for (t, sess), vs in groups.items()]
    out.sort(key=lambda x: (-sum(qa.runs for qa in x[2]), x[0], json.dumps(_session_json(x[1]), sort_keys=True)))
    return out


def _session_json(session: tuple[str | None, str | None]) -> dict[str, Any] | None:
    cat, sch = session
    return {"catalog": cat, "schema": sch} if cat or sch else None


def _templates(analyses: list, inp: PlanInputs, diags: Diagnostics) -> tuple[list, list[dict[str, Any]], int]:
    """Group history queries by template and session: the same query shape with other literals.

    Returns the queries that get witness rows (every plain SQL query; per history template, the
    `witness_variants` most-run variants), the template list for plan.json, and how many history
    queries get no witness rows."""
    groups = _template_groups(analyses, inp)
    chosen: set[str] = set()
    out = []
    for template, (cat, sch), variants in groups:
        ranked = sorted(variants, key=lambda qa: (-qa.runs, qa.id))
        picked = ranked[: inp.witness_variants]
        chosen |= {qa.id for qa in picked}
        observed = _merge_observed([inp.observed.get(qa.source, {}) for qa in variants])
        out.append(
            {
                "template": template,
                **({"session": {"catalog": cat, "schema": sch}} if cat or sch else {}),
                "tables": ranked[0].tables,
                "queries": len(variants),
                "runs": sum(qa.runs for qa in variants),
                "witnessed": sorted(qa.id for qa in picked),
                **({"observed": _observed_json(observed)} if observed else {}),
            }
        )
    witnessed = [qa for qa in analyses if qa.source not in inp.history or qa.id in chosen]
    skipped = len(analyses) - len(witnessed)
    if groups:
        diags.info(
            "workload.history_templates",
            f"{sum(len(v) for _, _, v in groups)} history queries have {len(groups)} templates; "
            f"{skipped} less-run variants get no witness rows (at most {inp.witness_variants} per template)",
        )
    return witnessed, out, skipped


def _reference_counts(
    schema, analyses: list, inp: PlanInputs, diags: Diagnostics
) -> tuple[dict[str, int], dict[str, str]]:
    """Reference row counts and where each came from, by precedence: given row_counts, then table
    statistics, then estimates from the history (the most rows a full scan of the table read).
    Tables in none of them are left to the sizing defaults."""
    counts = dict(inp.counts)
    sources = {t: "given" for t in counts}
    for cat, sch, name, rows in sorted(inp.table_counts, key=lambda x: (x[0] or "", x[1] or "", x[2], x[3])):
        table, several = schema.resolve(name, sch, cat)
        label = ".".join(p for p in (cat, sch, name) if p)
        if table is None:
            why = f"could mean {', '.join(t.name for t in several)}" if several else "is not in the DDL"
            diags.info("sizing.table_stats_skipped", f"row count for {label} {why}; not used")
            continue
        if table.name in sources:
            continue
        if rows < 1:
            diags.info("sizing.table_stats_empty", f"{table.name}: table statistics report {rows} rows; using 1")
        counts[table.name], sources[table.name] = max(1, rows), "table_stats"
    estimates: dict[str, int] = {}
    for qa in analyses:
        scanned = inp.observed.get(qa.source, {}).get("rows_scanned")
        if qa.full_scan and len(qa.instances) == 1 and scanned is not None:
            t = qa.instances[0].table
            estimates[t] = max(estimates.get(t, 0), scanned[2])
    for t, n in sorted(estimates.items()):
        if t not in sources and n >= 1:
            counts[t], sources[t] = n, "history_estimate"
    for t in schema.tables:
        sources.setdefault(t, "default")
    by_source = {
        s: sorted(t for t in schema.tables if sources[t] == s)
        for s in ("given", "table_stats", "history_estimate", "default")
    }
    if inp.table_counts or estimates:
        diags.info(
            "sizing.reference_sources",
            "reference rows: " + ", ".join(f"{len(v)} {k}" for k, v in by_source.items() if v),
        )
    if by_source["default"] and len(by_source["default"]) < len(schema.tables):
        diags.warn(
            "sizing.default_reference_rows",
            "some tables have real row counts and these use default sizes, so their ratios are guesses",
            tables=by_source["default"],
        )
    return counts, sources


def _column_stats(schema, inp: PlanInputs, diags: Diagnostics) -> dict[tuple[str, str], dict[str, str]]:
    """Column statistics by (table key, column): tables resolved like query names, columns by
    exact name, then without case."""
    out: dict[tuple[str, str], dict[str, str]] = {}
    skipped: set[str] = set()
    for cat, sch, name, column, metric, value in sorted(inp.column_stats):
        table, _ = schema.resolve(name, sch, cat)
        col = None
        if table is not None:
            col = table.column(column) or next((c for c in table.columns if c.name.lower() == column.lower()), None)
        if col is None:
            skipped.add(".".join(p for p in (cat, sch, name, column) if p))
            continue
        out.setdefault((table.name, col.name), {})[metric] = value
    if skipped:
        diags.info(
            "stats.column_skipped",
            f"statistics for {len(skipped)} columns not in the DDL (or in several tables) not used",
            columns=sorted(skipped)[:20],
        )
    return out


def _fk_skew_json(opt: Any) -> Any:
    if isinstance(opt, str):
        return opt
    return {
        k: v if isinstance(v, str) else [[str(Fraction(f)), str(Fraction(s_))] for f, s_ in v]
        for k, v in sorted(opt.items())
    }


def build_plan(inp: PlanInputs) -> tuple[dict[str, Any], Diagnostics, dict[str, Any]]:
    diags = Diagnostics()
    for code, message in inp.notes:
        diags.info(code, message)
    schema, ddl_norm = load_schema(inp.ddl_files, inp.dialect, diags, inp.ddl_locations)
    if not schema.tables:
        diags.error("ddl.empty", "no tables found in the DDL")
    if diags.has_errors:
        raise PlanningError(diags)
    for t in list(inp.counts) + list(inp.overrides):
        if t not in schema.tables:
            diags.error("input.unknown_table", f"row count or override for unknown table {t}")
    if diags.has_errors:
        raise PlanningError(diags)

    statements = history_queries_only(split_workload(inp.workload_files, inp.dialect, diags), inp.history, diags)
    analyses = analyze_workload(statements, schema, inp.dialect, diags, inp.sessions)
    analyses = _history_reading_schema(analyses, inp.history, diags)
    for qa in analyses:
        qa.runs = inp.runs.get(qa.source, 1)
    counts, count_sources = _reference_counts(schema, analyses, inp, diags)
    rels, groups = build_relationships(schema, analyses, inp.name_rules, diags, counts)
    usage = set().union(*(qa.usage for qa in analyses)) if analyses else set()
    classes = classify_tables(schema, rels, usage, counts, inp.fixed_tables, inp.overrides, inp.name_rules)
    reg = LiteralRegistry.build(analyses)
    if isinstance(inp.fk_skew, Mapping):
        ids = {r.id for r in rels if r.generator}
        unknown = sorted(k for k in inp.fk_skew if k not in ids)
        if unknown:
            diags.error("input.unknown_relationship", f"fk_skew names unknown relationships: {', '.join(unknown)}")
            raise PlanningError(diags)
    customer_rows = {t: n for t, n in counts.items() if count_sources.get(t) in CUSTOMER_COUNT_SOURCES}
    plans, info = build_column_plans(
        schema,
        rels,
        classes,
        reg,
        usage,
        groups,
        inp.name_rules,
        _column_stats(schema, inp, diags),
        inp.stats_values,
        inp.fk_skew,
        customer_rows,
    )
    history_groups = _template_groups(analyses, inp)
    solved = None
    if any("result_rows" in inp.observed.get(qa.source, {}) for _, _, vs in history_groups for qa in vs):
        solved = solve([vs for _, _, vs in history_groups], inp.observed, schema, rels, plans, counts, count_sources)
    sizer = Sizer(schema, plans)
    R = default_reference_rows(schema, classes, counts, info, sizer, diags)
    alpha = {t: (Fraction(0) if t in inp.fixed_tables else c.alpha) for t, c in classes.items()}

    if inp.target_bytes is not None:
        g, rows, planned = solve_growth(sizer, R, alpha, inp.target_bytes, diags)
    else:
        g, rows = Fraction(1), dict(R)
        planned = sizer.total(rows)

    # key constructions and capacity checks
    keys: dict[str, IntKey] = {}
    group_sizes: dict[str, int] = {}
    for t, ps in plans.items():
        for p in ps:
            gk = p.generator.get("kind")
            if gk == "key_int":
                lits = p.generator["literals"]
                if len(lits) > rows[t]:
                    diags.warn(
                        "keys.literals_exceed_rows",
                        f"{t}.{p.name}: {len(lits)} queried keys but only {rows[t]} rows; extra keys are dropped",
                    )
                keys[t] = IntKey(rows[t], lits)
            elif gk == "key_string" and 10 ** p.generator["width"] < rows[t]:
                diags.error(
                    "keys.capacity", f"{t}.{p.name}: key width {p.generator['width']} cannot hold {rows[t]} rows"
                )
            elif gk == "composite_key_component" and p.generator["position"] == 0:
                group_sizes[t] = sizer.group_size(t, rows)
        later = sorted(
            (p for p in ps if p.generator.get("kind") == "composite_key_component" and p.generator["position"] > 0),
            key=lambda p: p.generator["position"],
        )
        if later:
            lead_rel = next(
                (
                    p.generator.get("relationship")
                    for p in ps
                    if p.generator.get("kind") == "composite_key_component" and p.generator["position"] == 0
                ),
                None,
            )
            cap = composite_capacity(
                [
                    0
                    if (lead_rel and p.generator.get("relationship") == lead_rel)
                    else rows[p.generator["parent"]]
                    if "parent" in p.generator
                    else None
                    for p in later
                ]
            )
            f = group_sizes.get(t, 1)
            if cap is not None and f > cap:
                diags.error(
                    "keys.composite_capacity",
                    f"{t}: {f} rows per leading key exceed the {cap} combinations of "
                    f"{', '.join(p.generator['parent'] for p in later)}; the composite key cannot stay unique",
                )
    if diags.has_errors:
        raise PlanningError(diags)

    topo = topo_order(schema, rels)
    witness_planner = WitnessPlanner(schema, plans, rels, rows, keys, group_sizes, topo)
    witnessed, templates_json, not_witnessed = _templates(analyses, inp, diags)
    if solved is not None:
        for ti, t in enumerate(templates_json):
            card = _cardinality(solved, ti, history_groups[ti][2], inp, rows, counts, count_sources)
            if card:
                t["cardinality"] = card
    statuses = witness_planner.run(witnessed)

    fingerprint_input = {
        "generator_version": GENERATOR_VERSION,
        "name_rules_version": NAME_RULES_VERSION if inp.name_rules else None,
        "dialect": inp.dialect,
        "ddl": ddl_norm,
        "workload": [qa.sql for qa in analyses],
        "row_counts": {
            t: {"rows": n, "mode": "fixed" if t in inp.fixed_tables else "reference"} for t, n in sorted(counts.items())
        },
        "overrides": inp.overrides,
        "options": {"name_rules": inp.name_rules},
        # the size target and chunking change row counts and files (the seed is recorded apart)
        "target": {
            "bytes": inp.target_bytes,
            "scale_factor": inp.scale_factor,
        },
        "chunk_bytes": inp.chunk_bytes,
        # where tables live and where history queries ran change resolution; absent for plain SQL
        **({"ddl_locations": dict(sorted(inp.ddl_locations.items()))} if inp.ddl_locations else {}),
        **({"sessions": dict(sorted(inp.sessions.items()))} if inp.sessions else {}),
        **({"runs": dict(sorted(inp.runs.items()))} if inp.runs else {}),
        **({"witness_variants": inp.witness_variants} if inp.history else {}),
        **({"column_stats": sorted(inp.column_stats), "stats_values": inp.stats_values} if inp.column_stats else {}),
        # foreign key skew changes the data; "uniform" generates what plans before skew did
        **({"fk_skew": _fk_skew_json(inp.fk_skew)} if inp.fk_skew != "uniform" else {}),
        # observed result rows set literal weights and domains (result-size solver)
        **({"observed_result_rows": _observed_result_rows(inp)} if solved is not None else {}),
    }
    config_fp = hashlib.sha256(canonical_json(fingerprint_input).encode()).hexdigest()

    sizer_memo: dict = {}
    tables_json = []
    for t, table in schema.tables.items():
        width = sizer.row_width(t, rows, sizer_memo)
        chunk_rows = max(1, int(inp.chunk_bytes // max(1, -(-width.numerator // width.denominator))))
        c = classes[t]
        pk_json = None
        if table.primary_key:
            lead = next(p for p in plans[t] if p.name == table.primary_key[0])
            pk_json = {
                "columns": table.primary_key,
                "source": table.primary_key_source,
                "construction": "composite" if len(table.primary_key) > 1 else lead.generator["kind"],
            }
            if len(table.primary_key) > 1:
                pk_json["group_size"] = group_sizes.get(t, 1)
        cols = []
        for p in plans[t]:
            cols.append(
                {
                    "name": p.name,
                    "type": type_label(p.type),
                    "nullable": p.nullable,
                    "null_fraction": p.null_fraction,
                    "generator": _generator_json(p.generator, p.type),
                    "expected_width": sizer.col_width(p, rows, sizer_memo),
                    **({"usage": p.usage} if p.usage else {}),
                    **({"rules": p.rules} if p.rules else {}),
                    **({"width_estimated": True} if (t, p.name) in sizer.estimated else {}),
                    **({"stats_sources": p.stats_sources} if p.stats_sources else {}),
                }
            )
        location = {"catalog": table.catalog, "schema": table.schema, "table": table.bare or t}
        tables_json.append(
            {
                "name": t,
                **({"location": location} if table.catalog or table.schema else {}),
                "class": c.cls,
                "alpha": alpha[t],
                "classification": {"reasons": c.reasons, "ambiguous": c.ambiguous},
                "reference_rows": R[t],
                "reference_rows_source": count_sources[t],
                "rows": rows[t],
                "row_width": width,
                "planned_bytes": int(rows[t] * width),
                "primary_key": pk_json,
                "partitioned_by": table.partitioned_by,
                "chunks": {"rows_per_chunk": chunk_rows, "count": -(-rows[t] // chunk_rows)},
                "columns": cols,
            }
        )

    count_key = "runs" if reg.by_runs else "queries"  # weighted by query runs, or one per query
    literal_json = {}
    for t, c in sorted(reg.values):
        ctype = schema.tables[t].column(c).type
        literal_json[f"{t}.{c}"] = [
            {"value": render_literal(v, ctype), count_key: n, "ops": sorted(reg.ops[(t, c)][v])}
            for v, n in reg.literal_list((t, c))
        ]
    pattern_json = {
        f"{t}.{c}": [{"pattern": p, count_key: n} for p, n in sorted(cnt.items(), key=lambda kv: (-kv[1], kv[0]))]
        for (t, c), cnt in sorted(reg.patterns.items())
    }

    witness_json = {
        t: [witness_planner.witness[t][r] for r in sorted(witness_planner.witness[t])]
        for t in schema.tables
        if witness_planner.witness.get(t)
    }

    status_counts: dict[str, int] = {}
    for s in statuses:
        status_counts[s.status] = status_counts.get(s.status, 0) + 1
    if not_witnessed:
        status_counts["not_witnessed"] = not_witnessed

    target = inp.target_bytes
    views_of = {qa.id: qa.views for qa in analyses}
    plan: dict[str, Any] = {
        "plan_format": PLAN_FORMAT,
        "generator_version": GENERATOR_VERSION,
        "planner": {
            "sqlglot_version": sqlglot.__version__,
            "name_rules": NAME_RULES_VERSION if inp.name_rules else None,
        },
        "config_fingerprint": config_fp,
        "seed": str(inp.seed),
        "inputs": {
            "dialect": inp.dialect,
            "ddl_files": [{"name": n, "sha256": hashlib.sha256(x.encode()).hexdigest()} for n, x in inp.ddl_files],
            "workload_files": [
                {"name": n, "sha256": hashlib.sha256(x.encode()).hexdigest()} for n, x in inp.workload_files
            ],
            "row_counts": fingerprint_input["row_counts"],
            "overrides": inp.overrides,
            "name_rules": inp.name_rules,
        },
        "sizing": {
            "unit": "canonical CSV bytes",
            "canonical_csv": CANONICAL_CSV,
            "target_bytes": target,
            "scale_factor": inp.scale_factor
            if inp.scale_factor is not None
            else (Fraction(target, SF_UNIT) if target else None),
            "planned_bytes": int(planned),
            "planned_bytes_exact": planned,
            "difference_bytes": (int(planned) - target) if target is not None else None,
            "growth_factor": g,
            "row_formula": "rows = R for fixed/calendar tables, else max(1, floor(R * g ** alpha))",
            "date_domain": info["date_domain"],
            "defaults": DEFAULTS,
            "chunk_target_bytes": inp.chunk_bytes,
        },
        "tables": tables_json,
        "relationships": [
            {
                "id": r.id,
                "child": r.child,
                "child_columns": r.child_cols,
                "parent": r.parent,
                "parent_columns": r.parent_cols,
                "source": r.source,
                "generator": r.generator,
                "queries": len(r.queries),
                **({"note": r.note} if r.note else {}),
                **({"fan_out": info["fan_out"][r.id]} if r.id in info["fan_out"] else {}),
            }
            for r in rels
        ],
        "domain_groups": [{"id": i, "columns": [f"{t}.{c}" for t, c in g_]} for i, g_ in enumerate(groups)],
        "literal_registry": {"values": literal_json, "patterns": pattern_json},
        "queries": {
            "summary": status_counts,
            "items": [
                {
                    "id": s.id,
                    "template": s.template,
                    "tables": s.tables,
                    "l0": s.status,
                    "witness_rows": s.witness_rows,
                    **({"risks": s.risks} if s.risks else {}),
                    **({"notes": s.notes} if s.notes else {}),
                    **({"views": views_of[s.id]} if views_of.get(s.id) else {}),
                    **({"runs": inp.runs.get(s.source, 1)} if s.source in inp.history else {}),
                    **({"observed": _observed_json(inp.observed[s.source])} if inp.observed.get(s.source) else {}),
                }
                for s in statuses
            ],
            **({"templates": templates_json} if templates_json else {}),
            **({"solver": solved.summary} if solved is not None else {}),
        },
        "witnesses": witness_json,
        "diagnostics": diags.items,
    }
    return plan, diags, {"statuses": statuses, "classes": classes, "rels": rels}
