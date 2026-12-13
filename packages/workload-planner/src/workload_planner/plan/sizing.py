"""Sizing: exact expected canonical-CSV row widths and row counts for a byte budget.

rows[t](g) = R[t]                                   for fixed and calendar tables
rows[t](g) = max(1, floor(R[t] * g ** alpha[t]))    otherwise (alpha = a/b, exact integer root)

The growth factor g is the largest value on a 2**-20 grid whose planned size fits the
target. With reference counts and no size target, g = 1 and counts are exact.
"""

from __future__ import annotations

from fractions import Fraction
from typing import Any

from ..analyze.classify import Classification
from ..analyze.model import Diagnostics, Schema
from .canonical import FIXED_WIDTH, FLOAT_WIDTH_ESTIMATE, avg_int_width, render
from .domains import ColumnPlan
from .keys import max_group

G_DENOM = 2**20
SF_UNIT = 10**9  # SF1 = 1 GB of canonical CSV
_CAL_PART_WIDTH = {
    "year": Fraction(4),
    "month": Fraction(15, 12),
    "day": Fraction(53, 31),
    "quarter": Fraction(1),
    "day_of_week": Fraction(1),
    # sequences from 1900: 4 digits for dates in 1984..2733 (month), 1919..2091 (week)
    "month_seq": Fraction(4),
    "week_seq": Fraction(4),
    "quarter_seq": Fraction(3),
}


_Json = tuple[Fraction, Fraction, Fraction]


def _json_number(label: str) -> bool:
    """Values of this type are JSON numbers or booleans in a nested value; others are strings."""
    return label == "bool" or label.startswith(("int", "uint", "decimal(", "float"))


def _json_string(s: str) -> str:
    out = []
    for ch in s:
        out.append("\\" + ch if ch in '"\\' else f"\\u{ord(ch):04x}" if ord(ch) < 0x20 else ch)
    return '"' + "".join(out) + '"'


class Sizer:
    def __init__(self, schema: Schema, plans: dict[str, list[ColumnPlan]]):
        self.schema = schema
        self.plans = plans
        self.index = {(p.table, p.name): p for ps in plans.values() for p in ps}
        self.estimated: set[tuple[str, str]] = set()

    def group_size(self, table: str, rows: dict[str, int]) -> int:
        """Largest number of rows sharing one leading-parent row of a composite key."""
        lead = next(
            (
                p
                for p in self.plans[table]
                if p.generator.get("kind") == "composite_key_component" and p.generator.get("position") == 0
            ),
            None,
        )
        if lead is None or "parent" not in lead.generator:
            return 1
        return max_group(rows[table], rows[lead.generator["parent"]])

    def col_width(self, p: ColumnPlan, rows: dict[str, int], memo: dict) -> Fraction:
        key = (p.table, p.name)
        if key in memo:
            return memo[key]
        w = self._gen_width(p, p.generator, rows, memo)
        w = (1 - p.null_fraction) * w
        memo[key] = w
        return w

    def _parent_width(self, g: dict[str, Any], rows: dict[str, int], memo: dict) -> Fraction:
        parent = self.index[(g["parent"], g["parent_column"])]
        return self._gen_width(parent, parent.generator, rows, memo)  # key values are never null

    def _gen_width(self, p: ColumnPlan, g: dict[str, Any], rows: dict[str, int], memo: dict) -> Fraction:
        k = g["kind"]
        if k == "key_int":
            return avg_int_width(1, max(1, rows[p.table]))
        if k == "key_string":
            return Fraction(g["width"])
        if k in ("key_uuid", "uuid"):
            return FIXED_WIDTH["uuid"]
        if k in ("key_from_parent", "foreign_key"):
            return self._parent_width(g, rows, memo)
        if k == "composite_key_component":
            if "parent" in g:
                return self._parent_width(g, rows, memo)
            f = self.group_size(p.table, rows)
            if g["position"] == 0:
                return avg_int_width(1, max(1, rows[p.table]))
            return avg_int_width(1, max(1, f))
        if k == "calendar_sequence":
            return FIXED_WIDTH["date"]
        if k == "calendar_part":
            return _CAL_PART_WIDTH[g["part"]]
        if k == "uniform_int":
            return avg_int_width(g["min"], g["max"])
        if k == "uniform_decimal":
            lo, hi = int(g["min"] // 1), int(g["max"] // 1)
            return avg_int_width(lo, hi) + (1 + g["scale"] if g["scale"] else 0)
        if k == "uniform_float":
            self.estimated.add((p.table, p.name))
            return FLOAT_WIDTH_ESTIMATE
        if k == "uniform_date":
            return FIXED_WIDTH["date"]
        if k == "uniform_timestamp":
            return FIXED_WIDTH["timestamp"]
        if k == "uniform_time":
            return FIXED_WIDTH["time"]
        if k == "bool":
            return FIXED_WIDTH["bool"]
        if k in ("string", "binary"):
            lo, hi = g["length"]["min"], g["length"]["max"]
            mean = Fraction(lo + hi, 2) * (2 if k == "binary" else 1)  # binary: two hex digits a byte
            return mean + (Fraction(2, hi - lo + 1) if lo == 0 else 0)  # an empty value is written as ""
        if k == "mixture":
            bg = self._gen_width(p, g["background"], rows, memo)
            total_w = Fraction(0)
            acc = Fraction(0)
            for e in g["entries"]:
                total_w += e["weight"]
                if "value" in e:
                    acc += e["weight"] * len(render(e["value"], p.type).encode())
                else:
                    pat = e["pattern"]
                    fixed = len(pat.replace("%", "").encode())
                    acc += e["weight"] * (fixed + (bg if "%" in pat else 0))
            return acc + (1 - total_w) * bg
        if k in ("list", "map", "struct"):
            length, quotes, quoted = self._json_width(p, g, rows, memo)
            return length + quotes + 2 * quoted  # CSV quoting doubles every '"' and adds two
        self.estimated.add((p.table, p.name))
        return Fraction(32)  # unknown kinds: estimate

    def _json_width(self, p: ColumnPlan, g: dict[str, Any], rows: dict[str, int], memo: dict) -> _Json:
        """Expected (length, number of '"', chance of any '"') of a nested value's JSON text."""
        k = g["kind"]
        if k == "struct":
            length, quotes = Fraction(len(g["fields"]) + 1), Fraction(0)  # braces and commas
            for f in g["fields"]:
                name = _json_string(f["name"])
                fl, fq, _ = self._node_width(p, f, rows, memo)
                length += len(name.encode()) + 1 + fl
                quotes += name.count('"') + fq
            return length, quotes, Fraction(1)
        lo, hi = g["length"]["min"], g["length"]["max"]
        sizes = range(lo, hi + 1)
        mean = Fraction(lo + hi, 2)
        commas = Fraction(sum(max(n - 1, 0) for n in sizes), len(sizes))
        if k == "list":
            el, eq, ep = self._node_width(p, g["element"], rows, memo)
            none_quoted = Fraction(sum((1 - ep) ** n for n in sizes), len(sizes))
            return 2 + commas + mean * el, mean * eq, 1 - none_quoted
        # map: keys are written as JSON strings; entries with a repeated key are left out, which
        # this expectation ignores
        self.estimated.add((p.table, p.name))
        key_text = self._leaf_text_width(p, g["key"]["generator"], rows, memo)
        vl, vq, _ = self._node_width(p, g["value"], rows, memo)
        empty = Fraction(1 if lo == 0 else 0, len(sizes))
        return 2 + commas + mean * (key_text + 3 + vl), mean * (2 + vq), 1 - empty

    def _node_width(self, p: ColumnPlan, node: dict[str, Any], rows: dict[str, int], memo: dict) -> _Json:
        g, nf = node["generator"], Fraction(node["null_fraction"])
        if g["kind"] in ("list", "map", "struct"):
            length, quotes, quoted = self._json_width(p, g, rows, memo)
        else:
            length = self._leaf_text_width(p, g, rows, memo)
            quotes = quoted = Fraction(0 if _json_number(node["type"]) else 1)
            length += 2 * quoted
            quotes *= 2
        return nf * 4 + (1 - nf) * length, (1 - nf) * quotes, (1 - nf) * quoted  # null is written null

    def _leaf_text_width(self, p: ColumnPlan, g: dict[str, Any], rows: dict[str, int], memo: dict) -> Fraction:
        """Expected canonical text length of a non-nested value inside a nested one (no CSV quoting)."""
        if g["kind"] == "mixture":  # entry values are already canonical text (or JSON integers)
            bg = self._leaf_text_width(p, g["background"], rows, memo)
            acc, total_w = Fraction(0), Fraction(0)
            for e in g["entries"]:
                total_w += e["weight"]
                if "value" in e:
                    acc += e["weight"] * len(str(e["value"]).encode())
                else:
                    pat = e["pattern"]
                    acc += e["weight"] * (len(pat.replace("%", "").encode()) + (bg if "%" in pat else 0))
            return acc + (1 - total_w) * bg
        if g["kind"] in ("string", "binary"):
            lo, hi = g["length"]["min"], g["length"]["max"]
            return Fraction(lo + hi, 2) * (2 if g["kind"] == "binary" else 1)
        return self._gen_width(p, g, rows, memo)

    def row_width(self, table: str, rows: dict[str, int], memo: dict | None = None) -> Fraction:
        memo = {} if memo is None else memo
        cols = self.plans[table]
        return sum((self.col_width(p, rows, memo) for p in cols), Fraction(0)) + len(cols)

    def total(self, rows: dict[str, int]) -> Fraction:
        memo: dict = {}
        return sum((rows[t] * self.row_width(t, rows, memo) for t in self.plans), Fraction(0))


def rows_at(R: dict[str, int], alpha: dict[str, Fraction], n: int) -> dict[str, int]:
    """Row counts at growth factor g = n / G_DENOM."""
    from .canonical import iroot

    out = {}
    for t, r in R.items():
        a = alpha[t]
        if a == 0:
            out[t] = r
            continue
        num, den = a.numerator, a.denominator
        value = (r**den * n**num) // (G_DENOM**num)
        out[t] = max(1, iroot(value, den))
    return out


def default_reference_rows(
    schema: Schema,
    classes: dict[str, Classification],
    counts: dict[str, int],
    plans_info: dict[str, Any],
    sizer: Sizer,
    diags: Diagnostics,
) -> dict[str, int]:
    """Reference rows at g = 1. Missing fact counts are solved so the reference is ~SF1."""
    from .domains import DEFAULTS

    R: dict[str, int] = {}
    facts_missing = []
    for t, c in classes.items():
        if t in counts:
            R[t] = counts[t]
        elif c.cls == "dimension":
            R[t] = DEFAULTS["dimension_reference_rows"]
        elif c.cls == "fixed":
            R[t] = DEFAULTS["fixed_reference_rows"]
        elif c.cls == "calendar":
            seq = next((p.generator for p in sizer.plans[t] if p.generator.get("kind") == "calendar_sequence"), None)
            R[t] = (seq["end"] - seq["start"]).days + 1 if seq else DEFAULTS["time_calendar_rows"]
        else:
            facts_missing.append(t)
            R[t] = 1
    if facts_missing:

        def size_k(k: int) -> Fraction:
            trial = dict(R)
            for t in facts_missing:
                trial[t] = k
            return sizer.total(trial)

        lo, hi = 1, 1
        while size_k(hi) <= SF_UNIT and hi < 2**50:
            lo, hi = hi, hi * 2
        while hi - lo > 1:
            mid = (lo + hi) // 2
            if size_k(mid) <= SF_UNIT:
                lo = mid
            else:
                hi = mid
        for t in facts_missing:
            R[t] = lo
        diags.info(
            "sizing.fact_reference",
            f"fact tables without counts start at {lo} rows each at the SF1 reference",
            tables=facts_missing,
        )
    return R


def solve_growth(
    sizer: Sizer, R: dict[str, int], alpha: dict[str, Fraction], target: int, diags: Diagnostics
) -> tuple[Fraction, dict[str, int], Fraction]:
    size = lambda n: sizer.total(rows_at(R, alpha, n))  # noqa: E731
    if size(0) > target:
        rows = rows_at(R, alpha, 0)
        diags.warn(
            "sizing.below_minimum",
            "target is below the minimum plan (fixed and calendar tables, one row per scaled table); "
            "size is honored as closely as possible and the plan exceeds the target",
            minimum_bytes=int(size(0)),
            target_bytes=target,
        )
        return Fraction(0), rows, size(0)
    lo, hi = 0, G_DENOM
    while size(hi) <= target:
        lo, hi = hi, hi * 2
        if hi > G_DENOM * 2**60:
            raise ValueError("target too large for this plan")
    while hi - lo > 1:
        mid = (lo + hi) // 2
        if size(mid) <= target:
            lo = mid
        else:
            hi = mid
    rows = rows_at(R, alpha, lo)
    return Fraction(lo, G_DENOM), rows, size(lo)
