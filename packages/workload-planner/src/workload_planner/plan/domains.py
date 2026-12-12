"""Column generators: what each column draws from, by precedence
(keys/relationships, calendar rules, workload literals, constraints, name rules, type defaults)."""

from __future__ import annotations

import datetime as dt
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from fractions import Fraction
from typing import Any

from ..analyze import namerules
from ..analyze.classify import Classification
from ..analyze.model import Schema, Table
from ..analyze.relationships import Relationship
from .canonical import render

# Frozen defaults of this planner version (all recorded in the plan).
DEFAULTS = {
    "int_domain": {8: [0, 100], 16: [0, 10000], 32: [0, 1000000], 64: [0, 1000000]},
    "decimal_integer_digits_max": 6,
    "numeric_literal_domain": "[0 or -B, B], B = smallest power of ten >= 2 * max |literal|",
    "float_domain": [0, 1000000],
    "date_domain": ["1960-01-01", "2040-12-31"],
    "string_length": [0, 64],
    "char_length": "uniform [ceil(n/2), n] for CHAR(n)",
    "varchar_length": "uniform [1, min(n, 64)] for VARCHAR(n)",
    "list_length": [0, 8],
    "null_fraction_nullable": "1/20",
    "null_fraction_witness_rows": "0: witness rows are never nulled, except cells a witness pins to null",
    "literal_weight_total": "1/2",
    "dimension_reference_rows": 10000,
    "fixed_reference_rows": 100,
    "time_calendar_rows": 86400,
}
LITERAL_WEIGHT = Fraction(1, 2)
NULL_FRACTION = Fraction(1, 20)


@dataclass
class ColumnPlan:
    table: str
    name: str
    type: dict[str, Any]
    nullable: bool
    null_fraction: Fraction
    generator: dict[str, Any]
    usage: list[str] = field(default_factory=list)
    rules: list[str] = field(default_factory=list)


@dataclass
class LiteralRegistry:
    """Per column: literal value -> number of queries using it, plus patterns and ranges."""

    values: dict[tuple[str, str], Counter] = field(default_factory=lambda: defaultdict(Counter))
    ops: dict[tuple[str, str], dict[Any, set[str]]] = field(
        default_factory=lambda: defaultdict(lambda: defaultdict(set))
    )
    patterns: dict[tuple[str, str], Counter] = field(default_factory=lambda: defaultdict(Counter))
    bounds: dict[tuple[str, str], list[Any]] = field(default_factory=lambda: defaultdict(list))
    years: dict[tuple[str, str], set[int]] = field(default_factory=lambda: defaultdict(set))

    by_runs: bool = False  # counts are weighted by how often each query ran

    @classmethod
    def build(cls, analyses) -> LiteralRegistry:
        """Count each literal once per query, times the query's runs."""
        reg = cls()
        reg.by_runs = any(qa.runs != 1 for qa in analyses)
        for qa in analyses:
            seen_values: set = set()
            seen_patterns: set = set()
            for t, c, op, v in qa.literals:
                key = (t, c)
                if op in ("eq", "in", "ne"):
                    reg.ops[key][v].add(op)
                    if (key, v) not in seen_values:
                        reg.values[key][v] += qa.runs
                        seen_values.add((key, v))
                elif op in ("like", "not_like", "prefix"):
                    p = v if op != "prefix" else v + "%"
                    if (key, p) not in seen_patterns and op != "not_like":
                        reg.patterns[key][p] += qa.runs
                        seen_patterns.add((key, p))
                elif op == "year":
                    reg.years[key].add(v)
                if op in ("eq", "in", "ne", "lt", "le", "gt", "ge"):
                    reg.bounds[key].append(v)
        return reg

    def literal_list(self, key: tuple[str, str]) -> list[tuple[Any, int]]:
        """Values sorted by descending use, then by canonical text."""
        return sorted(self.values.get(key, {}).items(), key=lambda kv: (-kv[1], str(kv[0])))


def _year_bounds(values: list[Any], years: set[int]) -> tuple[dt.date, dt.date] | None:
    ds = [v.date() if isinstance(v, dt.datetime) else v for v in values if isinstance(v, dt.date)]
    ys = [d.year for d in ds] + list(years)
    if not ys:
        return None
    return dt.date(min(ys), 1, 1), dt.date(max(ys), 12, 31)


def global_date_domain(reg: LiteralRegistry) -> tuple[dt.date, dt.date, str]:
    allv: list[Any] = []
    years: set[int] = set()
    for vals in reg.bounds.values():
        allv.extend(vals)
    for ys in reg.years.values():
        years |= ys
    b = _year_bounds(allv, years)
    if b is None:
        lo, hi = DEFAULTS["date_domain"]
        return dt.date.fromisoformat(lo), dt.date.fromisoformat(hi), "default"
    return b[0], b[1], "workload date literals, widened to whole years"


def _literal_span(nums: list) -> tuple[Fraction, Fraction] | None:
    """[0 or -B, B] with B the smallest power of ten >= 2 * max |literal|: the workload's literals
    show the column's magnitude (l_discount BETWEEN 0.05 AND 0.07 -> [0, 1])."""
    if not nums:
        return None
    m = max(abs(Fraction(x)) for x in nums)
    if m == 0:
        return None
    b = Fraction(1)
    while b < 2 * m:
        b *= 10
    while b / 10 >= 2 * m:
        b /= 10
    return (Fraction(0) if min(nums) >= 0 else -b), b


def _string_length(t: dict[str, Any], col: str, name_rules: bool, rules: list[str]) -> tuple[int, int, str | None]:
    n = t.get("max_length")
    semantic = None
    if t.get("fixed") and n:
        lo, hi = -(-n // 2), n
    elif n:
        lo, hi = 1, min(n, 64)
    else:
        lo, hi = DEFAULTS["string_length"]
    if name_rules:
        s = namerules.string_semantic(col)
        if s:
            semantic, slo, shi = s
            cap = n if n else shi
            lo, hi = min(slo, cap), min(shi, cap)
            rules.append(f"name rule: {semantic}")
    return lo, hi, semantic


def _base_generator(
    table: Table, col, reg: LiteralRegistry, gdom: tuple[dt.date, dt.date], name_rules: bool, rules: list[str]
) -> dict[str, Any]:
    t = col.type
    k = t["kind"]
    key = (table.name, col.name)
    bounds = reg.bounds.get(key, [])
    if k == "int":
        lo, hi = DEFAULTS["int_domain"][t["bits"]]
        nums = [int(v) for v in bounds if isinstance(v, int)]
        span = _literal_span(nums)
        if span:
            lo, hi = span[0], span[1]
            tmax = 2 ** (t["bits"] - 1) - 1 if t["signed"] else 2 ** t["bits"] - 1
            lo, hi = max(lo, -tmax - 1 if t["signed"] else 0), min(hi, tmax)
            rules.append("domain sized from workload literal magnitudes")
        return {"kind": "uniform_int", "min": int(lo), "max": int(hi)}
    if k == "decimal":
        unit = Fraction(1, 10 ** t["scale"])
        cap = Fraction(10 ** (t["precision"] - t["scale"])) - unit
        digits = min(t["precision"] - t["scale"], DEFAULTS["decimal_integer_digits_max"])
        lo, hi = Fraction(0), Fraction(10**digits) - unit
        nums = [Fraction(v) for v in bounds if isinstance(v, (int, Fraction))]
        span = _literal_span(nums)
        if span:
            lo, hi = max(span[0], -cap), min(span[1] - unit, cap)
            rules.append("domain sized from workload literal magnitudes")
        return {"kind": "uniform_decimal", "min": lo, "max": hi, "scale": t["scale"]}
    if k == "float":
        lo, hi = DEFAULTS["float_domain"]
        return {"kind": "uniform_float", "min": lo, "max": hi}
    if k in ("date", "timestamp"):
        own = _year_bounds(bounds, reg.years.get(key, set()))
        lo, hi = gdom
        if own:
            lo, hi = min(lo, own[0]), max(hi, own[1])
        if k == "date":
            return {"kind": "uniform_date", "min": lo, "max": hi}
        return {
            "kind": "uniform_timestamp",
            "min": dt.datetime(lo.year, lo.month, lo.day),
            "max": dt.datetime(hi.year, hi.month, hi.day, 23, 59, 59),
            "unit": "second",
        }
    if k == "time":
        return {"kind": "uniform_time", "min": "00:00:00", "max": "23:59:59"}
    if k == "bool":
        return {"kind": "bool", "p_true": Fraction(1, 2)}
    if k == "string":
        lo, hi, semantic = _string_length(t, col.name, name_rules, rules)
        g = {"kind": "string", "length": {"min": lo, "max": hi}, "alphabet": "alnum"}
        if semantic:
            g["semantic"] = semantic
        return g
    if k == "binary":
        n = t.get("max_length")
        return {"kind": "binary", "length": {"min": 0, "max": min(n, 64) if n else 64}}
    if k == "uuid":
        return {"kind": "uuid"}
    return {"kind": "default_complex", "type": k, "list_length": DEFAULTS["list_length"]}


def build_column_plans(
    schema: Schema,
    rels: list[Relationship],
    classes: dict[str, Classification],
    reg: LiteralRegistry,
    usage: set[tuple[str, str, str]],
    shared_groups: list,
    name_rules: bool,
) -> tuple[dict[str, list[ColumnPlan]], dict[str, Any]]:
    gdom_lo, gdom_hi, gdom_reason = global_date_domain(reg)
    use = defaultdict(set)
    for t, c, u in usage:
        use[(t, c)].add(u)
    fk_of: dict[tuple[str, str], tuple[Relationship, int]] = {}
    for r in rels:
        if r.generator:
            for i, c in enumerate(r.child_cols):
                fk_of[(r.child, c)] = (r, i)
    group_of: dict[tuple[str, str], int] = {}
    for gi, members in enumerate(shared_groups):
        for m in members:
            group_of[tuple(m)] = gi

    plans: dict[str, list[ColumnPlan]] = {}
    for table in schema.tables.values():
        cls = classes[table.name].cls
        pk = table.primary_key or []
        cal_date = None
        if cls == "calendar":
            cal_date = next((c.name for c in table.columns if c.type["kind"] == "date" and c.name not in pk), None)
        out: list[ColumnPlan] = []
        for col in table.columns:
            key = (table.name, col.name)
            rules: list[str] = []
            u = sorted(use.get(key, set()))
            nullable = col.nullable
            # nullable columns keep nulls, joined or IS NOT NULL filtered ones too: witness rows,
            # which are never nulled, give each query the non-null values it needs
            nf = NULL_FRACTION if nullable else Fraction(0)
            if len(pk) == 1 and col.name == pk[0]:
                gen = _key_generator(col, reg.literal_list(key), fk_of.get(key))
                nf = Fraction(0)
            elif col.name in pk:
                gen = {"kind": "composite_key_component", "position": pk.index(col.name)}
                if key in fk_of:
                    r, i = fk_of[key]
                    gen.update({"relationship": r.id, "parent": r.parent, "parent_column": r.parent_cols[i]})
                nf = Fraction(0)
            elif key in fk_of:
                r, i = fk_of[key]
                gen = {
                    "kind": "foreign_key",
                    "relationship": r.id,
                    "parent": r.parent,
                    "parent_column": r.parent_cols[i],
                    "component": i,
                    "distribution": "uniform",
                    "orphan_rate": Fraction(0),
                }
            elif cal_date and col.name == cal_date:
                lo, hi = _calendar_range(table, reg, gdom_lo, gdom_hi, name_rules)
                gen = {"kind": "calendar_sequence", "start": lo, "end": hi, "step": "1 day"}
                rules.append("calendar table: one row per day; range covers workload dates and calendar literals")
            elif cal_date and name_rules and col.type["kind"] == "int" and namerules.calendar_part(col.name):
                gen = {"kind": "calendar_part", "source": cal_date, "part": namerules.calendar_part(col.name)}
                rules.append(f"name rule: calendar {gen['part']}")
            else:
                gen = _base_generator(table, col, reg, (gdom_lo, gdom_hi), name_rules, rules)
                lits = [(v, n) for v, n in reg.literal_list(key)]
                pats = sorted(reg.patterns.get(key, {}).items(), key=lambda kv: (-kv[1], kv[0]))
                if col.type["kind"] != "string":
                    pats = []
                if lits or pats:
                    total = sum(n for _, n in lits) + sum(n for _, n in pats)
                    entries = [{"value": v, "weight": LITERAL_WEIGHT * n / total} for v, n in lits]
                    entries += [{"pattern": p, "weight": LITERAL_WEIGHT * n / total} for p, n in pats]
                    gen = {"kind": "mixture", "entries": entries, "background": gen}
                    by = "by query runs" if reg.by_runs else "by query count"
                    rules.append(f"workload literals mixed in (total weight 1/2, {by})")
            if key in group_of:
                gen = dict(gen)
                gen["domain_group"] = group_of[key]
            out.append(ColumnPlan(table.name, col.name, col.type, nullable, nf, gen, u, rules))
        plans[table.name] = out
    _unify_groups(plans, shared_groups)
    info = {"date_domain": {"min": gdom_lo, "max": gdom_hi, "source": gdom_reason}}
    return plans, info


def _calendar_range(
    table: Table, reg: LiteralRegistry, lo: dt.date, hi: dt.date, name_rules: bool
) -> tuple[dt.date, dt.date]:
    """Global date domain widened by literals on the calendar's own part columns
    (d_year = 1998, d_month_seq BETWEEN 1200 AND 1211)."""
    years: list[int] = []
    per_year = {"month_seq": 12, "quarter_seq": 4, "week_seq": 52}
    for col in table.columns:
        part = namerules.calendar_part(col.name) if name_rules and col.type["kind"] == "int" else None
        if not part:
            continue
        nums = [v for v in reg.bounds.get((table.name, col.name), []) if isinstance(v, int)]
        if part == "year":
            years += nums
        elif part in per_year:
            years += [1900 + v // per_year[part] for v in nums]
    if years:
        lo = min(lo, dt.date(min(years), 1, 1))
        hi = max(hi, dt.date(max(years), 12, 31))
    return lo, hi


def _key_generator(col, literals: list[tuple[Any, int]], fk) -> dict[str, Any]:
    k = col.type["kind"]
    if fk is not None:
        r, i = fk
        return {
            "kind": "key_from_parent",
            "relationship": r.id,
            "parent": r.parent,
            "parent_column": r.parent_cols[i],
            "note": "primary key is also a foreign key: row i maps to parent row i",
        }
    if k == "int":
        return {"kind": "key_int", "literals": sorted(int(v) for v, _ in literals)}
    if k == "string":
        n = col.type.get("max_length")
        width = min(n, 16) if n else 16
        return {
            "kind": "key_string",
            "width": width,
            "format": "zero-padded decimal row key",
            "literals": sorted(str(v) for v, _ in literals),
        }
    if k == "uuid":
        return {"kind": "key_uuid"}
    if k == "decimal":
        return {"kind": "key_int", "literals": sorted(int(v) for v, _ in literals if Fraction(v).denominator == 1)}
    return {"kind": "key_unsupported", "type": k}


def _unify_groups(plans: dict[str, list[ColumnPlan]], groups: list) -> None:
    """Columns joined by value (not by key) share one background domain so joins can match."""
    index = {(p.table, p.name): p for ps in plans.values() for p in ps}
    for members in groups:
        cols = [index[tuple(m)] for m in members if tuple(m) in index]
        bases = []
        for c in cols:
            g = c.generator["background"] if c.generator["kind"] == "mixture" else c.generator
            if g["kind"].startswith("uniform_") or g["kind"] == "string":
                bases.append(g)
        kinds = {g["kind"] for g in bases}
        if len(kinds) != 1 or len(bases) < 2:
            continue
        kind = kinds.pop()
        if kind == "string":
            lo = min(g["length"]["min"] for g in bases)
            hi = max(g["length"]["max"] for g in bases)
            for g in bases:
                g["length"] = {"min": lo, "max": hi}
                g["pool"] = "domain_group"
        elif "min" in bases[0]:
            lo = min(g["min"] for g in bases)
            hi = max(g["max"] for g in bases)
            for g in bases:
                g["min"], g["max"] = lo, hi


def render_literal(v: Any, t: dict[str, Any]) -> Any:
    if t["kind"] == "int" and isinstance(v, int):
        return v
    return render(v, t)
