"""Column generators: what each column draws from, by precedence
(keys/relationships, calendar rules, workload literals, constraints, name rules, type defaults)."""

from __future__ import annotations

import datetime as dt
import json
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from fractions import Fraction
from typing import Any

from ..analyze import namerules
from ..analyze.classify import Classification
from ..analyze.model import Schema, Table
from ..analyze.relationships import Relationship
from ..normalize.datatypes import is_nested, type_label
from .canonical import text as value_text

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
_KEYS = ("key_int", "key_string", "key_uuid", "key_from_parent", "composite_key_component")
NULL_FRACTION = Fraction(1, 20)
_NEVER_NULL = (*_KEYS, "calendar_sequence", "calendar_part")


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
    stats_sources: dict[str, str] = field(default_factory=dict)  # what came from column statistics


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
    # inside nested columns, per (table, column, node path): values and LIKE patterns
    nested_values: dict[tuple[str, str, tuple[str, ...]], Counter] = field(default_factory=lambda: defaultdict(Counter))
    nested_patterns: dict[tuple[str, str, tuple[str, ...]], Counter] = field(
        default_factory=lambda: defaultdict(Counter)
    )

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
            seen_nested: set = set()
            for t, c, path, op, v in qa.nested_literals:
                key = (t, c, path)
                if op in ("like", "prefix"):
                    p = v if op == "like" else v + "%"
                    if (key, "p", p) not in seen_nested:
                        reg.nested_patterns[key][p] += qa.runs
                        seen_nested.add((key, "p", p))
                elif (key, "v", v) not in seen_nested:
                    reg.nested_values[key][v] += qa.runs
                    seen_nested.add((key, "v", v))
        return reg

    def nested_literals(
        self, table: str, column: str, path: tuple[str, ...]
    ) -> tuple[list[tuple[Any, int]], list[tuple[str, int]]]:
        """Values and patterns used inside a nested column at a node, by descending use, then text."""
        key = (table, column, path)
        vals = sorted(self.nested_values.get(key, {}).items(), key=lambda kv: (-kv[1], str(kv[0])))
        pats = sorted(self.nested_patterns.get(key, {}).items(), key=lambda kv: (-kv[1], kv[0]))
        return vals, pats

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
    key = (table.name, col.name)
    if is_nested(col.type):

        def lits(path: tuple[str, ...]):
            return reg.nested_literals(table.name, col.name, path)

        gen = _nested_generator(col.type, gdom, lits)
        if any(k[:2] == key for k in (*reg.nested_values, *reg.nested_patterns)):
            by = "by query runs" if reg.by_runs else "by query count"
            rules.append(f"workload literals of nested filters mixed into their fields, elements and keys ({by})")
        return gen
    return _type_generator(
        col.type, col.name, reg.bounds.get(key, []), reg.years.get(key, set()), gdom, name_rules, rules
    )


NodeLiterals = Callable[[tuple[str, ...]], tuple[list[tuple[Any, int]], list[tuple[str, int]]]]


def _no_literals(path: tuple[str, ...]) -> tuple[list[tuple[Any, int]], list[tuple[str, int]]]:
    return [], []


def _node(
    t: dict[str, Any],
    null_fraction: Fraction,
    gdom: tuple[dt.date, dt.date],
    path: tuple[str, ...] = (),
    lits: NodeLiterals = _no_literals,
) -> dict[str, Any]:
    """A value inside a nested value: its type label, null fraction and generator. Literals that
    filters compare this node with are mixed in like a flat column's (total weight 1/2)."""
    if is_nested(t):
        gen = _nested_generator(t, gdom, lits, path)
    else:
        gen = _type_generator(t, "", [], set(), gdom, False, [])
        vals, pats = lits(path)
        if t["kind"] != "string":
            pats = []
        if vals or pats:
            total = sum(n for _, n in vals) + sum(n for _, n in pats)
            entries = [{"value": render_literal(v, t), "weight": LITERAL_WEIGHT * n / total} for v, n in vals]
            entries += [{"pattern": p, "weight": LITERAL_WEIGHT * n / total} for p, n in pats]
            gen = {"kind": "mixture", "entries": entries, "background": gen}
    return {"type": type_label(t), "null_fraction": null_fraction, "generator": gen}


def _nested_generator(
    t: dict[str, Any],
    gdom: tuple[dt.date, dt.date],
    lits: NodeLiterals = _no_literals,
    path: tuple[str, ...] = (),
) -> dict[str, Any]:
    """Lists and maps of DEFAULTS["list_length"] entries (a fixed-size array: its size); elements,
    map values and nullable struct fields null at the nullable rate; map keys never null. `path`
    is the node path of `t` inside its column; `lits` gives the filter literals at a node path."""
    k = t["kind"]
    lo, hi = DEFAULTS["list_length"]
    if k == "list":
        if "size" in t:
            lo = hi = t["size"]
        element = _node(t["element"], NULL_FRACTION, gdom, (*path, "element"), lits)
        return {"kind": "list", "length": {"min": lo, "max": hi}, "element": element}
    if k == "map":
        return {
            "kind": "map",
            "length": {"min": lo, "max": hi},
            "key": _node(t["key"], Fraction(0), gdom, (*path, "map_key"), lits),
            "value": _node(t["value"], NULL_FRACTION, gdom, (*path, "map_value"), lits),
        }
    fields = []
    for f in t["fields"]:
        nf = NULL_FRACTION if f.get("nullable", True) else Fraction(0)
        fields.append({"name": f["name"], **_node(f["type"], nf, gdom, (*path, "field", f["name"]), lits)})
    return {"kind": "struct", "fields": fields}


def _type_generator(
    t: dict[str, Any],
    name: str,
    bounds: list[Any],
    years: set[int],
    gdom: tuple[dt.date, dt.date],
    name_rules: bool,
    rules: list[str],
) -> dict[str, Any]:
    """Generator of a value of a non-nested type, from the workload's literal bounds and years."""
    k = t["kind"]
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
        own = _year_bounds(bounds, years)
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
        lo, hi, semantic = _string_length(t, name, name_rules, rules)
        g = {"kind": "string", "length": {"min": lo, "max": hi}, "alphabet": "alnum"}
        if semantic:
            g["semantic"] = semantic
        return g
    if k == "binary":
        n = t.get("max_length")
        return {"kind": "binary", "length": {"min": 0, "max": min(n, 64) if n else 64}}
    if k == "uuid":
        return {"kind": "uuid"}
    raise ValueError(f"no generator for type {k}")


def _stat_value(text: str, t: dict[str, Any]) -> Any:
    """A value-bearing statistic as a typed value of the column, or None if it does not parse."""
    try:
        k = t["kind"]
        if k == "int":
            return int(text)
        if k == "decimal":
            return Fraction(text)
        if k == "date":
            return dt.date.fromisoformat(text[:10])
        if k == "timestamp":
            return dt.datetime.fromisoformat(text.replace("Z", "+00:00")).replace(tzinfo=None)
        if k == "string":
            return text
    except (ValueError, TypeError, ZeroDivisionError):
        return None
    return None


def _ratio(text: str | None) -> Fraction | None:
    try:
        return Fraction(text) if text is not None else None
    except (ValueError, ZeroDivisionError):
        return None


def _apply_column_stats(
    col,
    gen: dict[str, Any],
    st: dict[str, str],
    allow_values: bool,
    use_frequent: bool,
    rules: list[str],
    src: dict[str, str],
) -> dict[str, Any]:
    """Shape a column's generated values by its statistics: string lengths, number of distinct
    values and, with value-bearing statistics allowed, the value range and frequent values. The
    workload's literals keep their place: frequent values are used only for columns without any."""
    t = col.type
    examined = _ratio(st.get("rows_examined"))
    if gen["kind"] == "string":
        avg, mx = _ratio(st.get("avg_length")), _ratio(st.get("max_length"))
        if mx is not None and mx >= 0 and mx.denominator == 1:
            hi = int(mx) if not t.get("max_length") else min(int(mx), t["max_length"])
            lo = hi
            if avg is not None and 0 <= avg <= hi:
                lo = max(0, -(-(2 * avg - hi).numerator // (2 * avg - hi).denominator))
            gen["length"] = {"min": min(lo, hi), "max": hi}
            rules.append("string lengths from column statistics (average and maximum)")
            src["length"] = "column_stats"
    if allow_values and gen["kind"] in ("uniform_int", "uniform_decimal", "uniform_date", "uniform_timestamp"):
        lo, hi = _stat_value(st.get("min", ""), t), _stat_value(st.get("max", ""), t)
        if lo is not None and hi is not None and lo <= hi:
            if gen["kind"] == "uniform_decimal":
                unit = Fraction(1, 10 ** t["scale"])
                lo, hi = Fraction(lo) - Fraction(lo) % unit, Fraction(hi) - Fraction(hi) % unit
            gen["min"], gen["max"] = lo, hi
            rules.append("value range from column statistics (min, max)")
            src["range"] = "column_stats"
    ndv = _ratio(st.get("distinct_count"))
    if (
        ndv is not None
        and examined
        and 1 <= ndv
        and 2 * ndv <= examined
        and gen["kind"] in ("uniform_int", "uniform_decimal", "uniform_date", "uniform_timestamp", "string")
    ):
        gen["distinct"] = int(ndv)
        rules.append(f"{int(ndv)} distinct values, from column statistics")
        src["distinct"] = "column_stats"
    if allow_values and use_frequent and examined and st.get("top_values"):
        try:
            top = json.loads(st["top_values"])
        except ValueError:
            top = []
        entries = []
        for e in top if isinstance(top, list) else []:
            v = _stat_value(str(e.get("value", "")), t) if isinstance(e, dict) else None
            n = e.get("count") if isinstance(e, dict) else None
            if v is not None and isinstance(n, int) and n > 0:
                entries.append({"value": v, "weight": Fraction(n) / examined})
        if entries and sum(e["weight"] for e in entries) <= 1:
            gen = {"kind": "mixture", "entries": entries, "background": gen}
            rules.append("frequent values from column statistics, at their observed share")
            src["frequent_values"] = "column_stats"
    return gen


# Default parent skew of a foreign key from a fact table to a dimension table (no statistics or
# history say otherwise): the hottest 1% of parents get 1/5 of the child rows (20x the average),
# the next 9% get 3/10 (about 3.3x), the other 90% get 1/2 (about 0.56x). Milder than the 80/20
# rule (the top 10% hold half the rows), so result sizes move less than real data often would.
DEFAULT_FK_TIERS: tuple[tuple[Fraction, Fraction], ...] = (
    (Fraction(1, 100), Fraction(1, 5)),
    (Fraction(9, 100), Fraction(3, 10)),
    (Fraction(9, 10), Fraction(1, 2)),
)
FK_SKEW_MODES = ("default", "uniform")


def _tiers_json(tiers) -> dict[str, Any] | str:
    tiers = [(f, s) for f, s in tiers if f > 0]
    if len(tiers) == 1:
        return "uniform"
    return {"kind": "tiers", "tiers": [{"parents": f, "share": s} for f, s in tiers]}


def check_tiers(tiers, what: str) -> list[tuple[Fraction, Fraction]]:
    """Validate (parents, share) pairs given by a caller: exact, each in [0, 1], each summing to 1."""
    out = []
    for t in tiers:
        if not isinstance(t, (tuple, list)) or len(t) != 2:
            raise ValueError(f"{what}: tiers are (parents, share) pairs")
        f, s = (Fraction(x) if not isinstance(x, float) else None for x in t)
        if f is None or s is None:
            raise ValueError(f"{what}: tier fractions must be exact (int, Fraction or 'p/q'), not float")
        if not (0 < f <= 1 and 0 <= s <= 1):
            raise ValueError(f"{what}: tier parents must be in (0, 1] and shares in [0, 1]")
        out.append((f, s))
    if not out or sum(f for f, _ in out) != 1 or sum(s for _, s in out) != 1:
        raise ValueError(f"{what}: tier parents and shares must each sum to 1")
    return out


def _stats_tiers(st, parent_rows: int | None, base, allow_values: bool) -> tuple[list, list[str]]:
    """Fold a foreign key column's statistics into its tiers: the distinct count is the share of
    parents referenced at all; with value-bearing statistics, the frequent values are the hottest
    parents at their observed share."""
    why: list[str] = []
    if not st or not parent_rows:
        return list(base), why
    examined, ndv = _ratio(st.get("rows_examined")), _ratio(st.get("distinct_count"))
    nulls = _ratio(st.get("null_count")) or Fraction(0)
    referenced = Fraction(1)
    if ndv is not None and 1 <= ndv < parent_rows:
        referenced = Fraction(ndv) / parent_rows
        why.append(f"{int(ndv)} of {parent_rows} parents referenced (column statistics)")
    tiers = list(base)
    if allow_values and examined and examined > nulls and st.get("top_values"):
        try:
            top = json.loads(st["top_values"])
        except ValueError:
            top = []
        counts = [e["count"] for e in top if isinstance(e, dict) and isinstance(e.get("count"), int) and e["count"] > 0]
        share = Fraction(sum(counts)) / (examined - nulls) if counts else Fraction(0)
        hot = Fraction(len(counts)) / parent_rows / referenced
        if counts and 0 < share <= 1 and hot < 1:
            tiers = [(hot, share), (1 - hot, 1 - share)]
            why.append(f"{len(counts)} most frequent parents hold {share} of the rows (column statistics)")
    if referenced < 1:
        tiers = [(f * referenced, s) for f, s in tiers] + [(1 - referenced, Fraction(0))]
    return tiers, why


def fk_distribution(
    rel, classes, st: dict[str, str] | None, parent_rows: int | None, option, allow_values: bool
) -> tuple[dict[str, Any] | str, dict[str, str]]:
    """The parent distribution of a generated foreign key, and where it came from."""
    child_cls, parent_cls = classes[rel.child].cls, classes[rel.parent].cls
    given = option.get(rel.id) if isinstance(option, Mapping) else None
    mode = option if isinstance(option, str) else "default"
    if given is not None and not isinstance(given, str):
        tiers = check_tiers(given, f"fk_skew[{rel.id!r}]")
        return _tiers_json(tiers), {"source": "given", "reason": "tiers given to plan()"}
    if given is not None:
        mode = given
    if mode == "uniform":
        return "uniform", {"source": "uniform", "reason": "fk_skew 'uniform'"}
    default = child_cls == "fact" and parent_cls == "dimension"
    base = DEFAULT_FK_TIERS if default else ((Fraction(1), Fraction(1)),)
    tiers, why = _stats_tiers(st if len(rel.child_cols) == 1 else None, parent_rows, base, allow_values)
    if why:
        return _tiers_json(tiers), {"source": "column_stats", "reason": "; ".join(why)}
    if default:
        return _tiers_json(tiers), {
            "source": "default",
            "reason": "fact to dimension: the hottest 1% of parents get 1/5 of the rows, the next 9% get 3/10",
        }
    return "uniform", {"source": "default", "reason": f"{child_cls} to {parent_cls}: uniform"}


def build_column_plans(
    schema: Schema,
    rels: list[Relationship],
    classes: dict[str, Classification],
    reg: LiteralRegistry,
    usage: set[tuple[str, str, str]],
    shared_groups: list,
    name_rules: bool,
    column_stats: dict[tuple[str, str], dict[str, str]] | None = None,
    stats_values: bool = False,
    fk_skew: str | Mapping[str, Any] = "default",
    customer_rows: dict[str, int] | None = None,
) -> tuple[dict[str, list[ColumnPlan]], dict[str, Any]]:
    """`column_stats`: metric -> value text per (table key, column), from the bundle. Value-bearing
    metrics (min, max, top_values) are used only with `stats_values`."""
    column_stats = column_stats or {}
    gdom_lo, gdom_hi, gdom_reason = global_date_domain(reg)
    use = defaultdict(set)
    for t, c, u in usage:
        use[(t, c)].add(u)
    fk_of: dict[tuple[str, str], tuple[Relationship, int]] = {}
    fan_out: dict[str, tuple[dict[str, Any] | str, dict[str, str]]] = {}
    for r in rels:
        if r.generator:
            for i, c in enumerate(r.child_cols):
                fk_of[(r.child, c)] = (r, i)
            st = column_stats.get((r.child, r.child_cols[0]))
            fan_out[r.id] = fk_distribution(r, classes, st, (customer_rows or {}).get(r.parent), fk_skew, stats_values)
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
            st = column_stats.get(key, {})
            src: dict[str, str] = {}
            examined, nulls = _ratio(st.get("rows_examined")), _ratio(st.get("null_count"))
            if nullable and examined and nulls is not None and 0 <= nulls <= examined:
                nf = nulls / examined
                rules.append("null fraction from column statistics")
                src["null_fraction"] = "column_stats"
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
                    "distribution": fan_out[r.id][0],
                    "orphan_rate": Fraction(0),
                }
            elif cal_date and col.name == cal_date:
                lo, hi = _calendar_range(table, reg, gdom_lo, gdom_hi, name_rules)
                gen = {"kind": "calendar_sequence", "start": lo, "end": hi, "step": "1 day"}
                rules.append("calendar table: one row per day; range covers workload dates and calendar literals")
                nf = Fraction(0)  # every day exists once; a null day would break lookups on it
            elif cal_date and name_rules and col.type["kind"] == "int" and namerules.calendar_part(col.name):
                gen = {"kind": "calendar_part", "source": cal_date, "part": namerules.calendar_part(col.name)}
                rules.append(f"name rule: calendar {gen['part']}")
                nf = Fraction(0)  # a null part would add a NULL to "SELECT DISTINCT d_month_seq ... WHERE ..."
            else:
                gen = _base_generator(table, col, reg, (gdom_lo, gdom_hi), name_rules, rules)
                # nested columns: no literal values or value statistics (a struct field's literal
                # is not a value of the column)
                lits = [] if is_nested(col.type) else [(v, n) for v, n in reg.literal_list(key)]
                pats = reg.patterns.get(key, {}) if col.type["kind"] == "string" else {}
                if st and key not in group_of and not is_nested(col.type):
                    gen = _apply_column_stats(col, gen, st, stats_values, not lits and not pats, rules, src)
                    if gen["kind"] == "mixture":  # frequent values: no workload literals to add
                        lits = []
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
            if src.get("null_fraction") and not (nullable and (gen["kind"] not in _NEVER_NULL)):
                nf, src = Fraction(0), {k: v for k, v in src.items() if k != "null_fraction"}
                rules.remove("null fraction from column statistics")
            out.append(ColumnPlan(table.name, col.name, col.type, nullable, nf, gen, u, rules, src))
        plans[table.name] = out
    _unify_groups(plans, shared_groups)
    info = {"date_domain": {"min": gdom_lo, "max": gdom_hi, "source": gdom_reason}}
    used = {
        r.id
        for r in rels
        for c in r.child_cols
        if r.generator
        and (r.child, c) in fk_of
        and any(p.name == c and p.generator["kind"] == "foreign_key" for p in plans[r.child])
    }
    info["fan_out"] = {
        rid: {"distribution": "uniform" if d == "uniform" else "tiers", **src}
        for rid, (d, src) in sorted(fan_out.items())
        if rid in used
    }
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
    return value_text(v, t)
