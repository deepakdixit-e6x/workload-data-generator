"""Result-size solver (spec-v2, "Cardinality targeting (L1, L2)").

History templates carry what the engine observed: result rows (L1) and rows scanned (L2), at the
customer's scale. For every history query whose result is its qualifying rows (`row_query`), the
solver models the result as

    rows(root) * product of the selectivities of its predicates

where `root` is the table every inner join reaches through generated foreign keys (each root row
joins exactly one row of every other table: foreign keys are uniform and never orphaned), and
predicates are independent. Targets become selectivities with the customer's row count of the
root, so they hold at any size.

Variables: the weight of each workload literal in its column's mixture (literal weights) and the
upper bound of a uniform column's domain (range coverage).

Joins through a skewed foreign key (tiers, generator-semantics.md 4.2): a filter on the parent's
column, in a query rooted at the child, sees the column's values weighted by how many children each
parent has. When the parent column is a mixture, each of its literals gets a second variable, its
child-weighted share `v`, next to its parent share `w`; the generator then gives the literal a
weight per tier (mixture `by_tier`, 4.6) with `sum p_i x_i = w` (p_i: the tier's share of parents)
and `sum s_i x_i = v` (s_i: its share of children). The per-tier weights are a mix of two extreme
allocations of `w` (hottest tiers first, coldest first) within the tiers' remaining room, so any
`v` between the two is reached exactly and one outside is clamped (a compromise). A column is
correlated with one relationship: the first by id among those its filters are joined through.

Method: `SWEEPS` sweeps in a fixed order. In each, every constraint asks its free factors for an
equal share (k-th root) of its correction target / estimate; each variable then takes the
run-weighted lower median of what its constraints asked for. Everything is exact: roots are
integer roots on a 2^-32 grid, weights are kept on that grid, and domain bounds are integers found
by bisection. Columns whose values come from statistics, value-joined columns (domain groups),
keys and calendar columns keep their values; calendar predicates are counted exactly.

Rows scanned (L2) are reported, not solved: generated files have no pruning layout, so a scan
reads every row of its tables.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field
from fractions import Fraction
from typing import Any

from ..analyze.workload import OR_NOTE
from .canonical import iroot

SWEEPS = 32
GRID = 2**32  # literal weights are multiples of 1/GRID, at least 1/GRID
MET = Fraction(1, 10)  # a template is "solved" when its estimate is within 10% of its target
_EPOCH = dt.date(1970, 1, 1)
_RANGE_OPS = ("lt", "le", "gt", "ge", "year_in")
_UNIFORM = ("uniform_int", "uniform_decimal", "uniform_date", "uniform_timestamp")
CUSTOMER_COUNT_SOURCES = ("given", "table_stats", "history_estimate")
ALNUM = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"  # byte order (4.4)


class NotModeled(Exception):
    """A query the solver cannot express as root rows times independent selectivities."""


@dataclass
class Factor:
    """The predicates of one query on one column of one table instance."""

    table: str
    column: str
    kind: str  # literal | literal_not | range | string_range | or | fixed
    null_keep: Fraction  # 1 - null fraction of the column
    entries: list[int] = field(default_factory=list)  # literal: mixture entries the predicate matches
    lo: int | None = None  # range: inclusive bounds in the column's units (None: unbounded)
    hi: int | None = None
    fixed: Fraction = Fraction(1)  # fixed: the selectivity
    free: bool = True
    values: list[Any] = field(default_factory=list)  # literal_not: the values the column must differ from
    bounds: list[tuple[str, Any]] = field(default_factory=list)  # string_range: (op, value) comparisons
    branches: list[list[Factor]] = field(default_factory=list)  # or: each branch's factors (a conjunction)
    inst: int | None = None  # the table instance of the query the predicates are on
    via: str | None = None  # literal: correlated through this skewed relationship (child-weighted share)
    w_free: bool = False  # via: whether the parent share itself may change (no statistics, ...)

    def leaves(self) -> list[Factor]:
        """This factor, or the factors of an OR's branches."""
        return [x for b in self.branches for f in b for x in f.leaves()] if self.kind == "or" else [self]


@dataclass
class Constraint:
    template: int
    query: str
    runs: int
    root: str
    target: Fraction  # selectivity on the root table
    factors: list[Factor]
    root_inst: int = 0
    parent_rel: dict[int, tuple[int, Any]] = field(default_factory=dict)  # parent inst -> (child inst, rel)


# ---- units of uniform domains ----------------------------------------------------------------------
def _units(g: dict[str, Any], v: Any) -> Fraction:
    """A value of a uniform generator's column in its draw units (integers, 10^-s, days, seconds)."""
    k = g["kind"]
    if k == "uniform_int":
        return Fraction(v)
    if k == "uniform_decimal":
        return Fraction(v) * 10 ** g["scale"]
    if k == "uniform_date":
        d = v.date() if isinstance(v, dt.datetime) else v
        return Fraction((d - _EPOCH).days)
    if isinstance(v, dt.datetime):
        return Fraction((v - dt.datetime(1970, 1, 1)) // dt.timedelta(seconds=1))
    return Fraction((v - _EPOCH).days * 86400)


def _bounds(g: dict[str, Any]) -> tuple[int, int]:
    return int(_units(g, g["min"])), int(_units(g, g["max"]))


def _from_units(g: dict[str, Any], u: int) -> Any:
    k = g["kind"]
    if k == "uniform_int":
        return u
    if k == "uniform_decimal":
        return Fraction(u, 10 ** g["scale"])
    if k == "uniform_date":
        return _EPOCH + dt.timedelta(days=u)
    return dt.datetime(1970, 1, 1) + dt.timedelta(seconds=u)


def _cap(g: dict[str, Any], t: dict[str, Any]) -> int:
    """Largest upper bound the column's type allows, in units."""
    k = g["kind"]
    if k == "uniform_int":
        return 2 ** (t["bits"] - 1) - 1 if t["signed"] else 2 ** t["bits"] - 1
    if k == "uniform_decimal":
        return 10 ** t["precision"] - 1
    if k == "uniform_date":
        return (dt.date(9999, 12, 31) - _EPOCH).days
    return (dt.date(9999, 12, 31) - _EPOCH).days * 86400 + 86399


def _interval(g: dict[str, Any], preds: list) -> tuple[int | None, int | None]:
    lo: int | None = None
    hi: int | None = None

    def lower(x: int) -> None:
        nonlocal lo
        lo = x if lo is None else max(lo, x)

    def upper(x: int) -> None:
        nonlocal hi
        hi = x if hi is None else min(hi, x)

    for p in preds:
        if p.op == "year_in":
            if len(p.value) != 1 or g["kind"] not in ("uniform_date", "uniform_timestamp"):
                raise NotModeled("YEAR() over several years")
            y = int(p.value[0])
            lower(int(_units(g, dt.date(y, 1, 1))))
            upper(int(_units(g, dt.date(y + 1, 1, 1))) - 1)
            continue
        u = _units(g, p.value)
        if p.op == "ge":
            lower(-((-u.numerator) // u.denominator))  # ceil
        elif p.op == "gt":
            lower(u.numerator // u.denominator + 1)
        elif p.op == "le":
            upper(u.numerator // u.denominator)
        else:  # lt
            upper(-((-u.numerator) // u.denominator) - 1)
    return lo, hi


def coverage(lo: int, hi: int, a: int | None, b: int | None) -> Fraction:
    """Share of the integers lo..hi inside a..b."""
    x, y = max(lo, a) if a is not None else lo, min(hi, b) if b is not None else hi
    return Fraction(max(0, y - x + 1), hi - lo + 1)


def solve_upper(lo: int, cap: int, a: int | None, b: int | None, want: Fraction) -> int:
    """The domain upper bound (lo..cap) whose coverage of a..b is closest to `want`, by bisection on
    the side where coverage is monotone: increasing for a lower bound only, else decreasing."""
    if a is not None and b is None:
        x, y = max(lo, a), cap  # coverage grows with the upper bound
        grows = True
    else:
        x, y = max(lo, b if b is not None else lo), cap  # coverage shrinks as the domain grows
        grows = False
    if x > y:
        return cap
    start = x
    for _ in range(128):  # more than enough steps for any 2^128 range
        if x >= y:
            break
        m = (x + y) // 2
        c = coverage(lo, m, a, b)
        if (c < want) == grows:
            x = m + 1
        else:
            y = m
    best = x
    for h in (x - 1, x):
        if start <= h <= cap and abs(coverage(lo, h, a, b) - want) < abs(coverage(lo, best, a, b) - want):
            best = h
    return best


def root(r: Fraction, k: int) -> Fraction:
    """r^(1/k) on a 2^-32 grid (floor), exact and deterministic."""
    if k == 1:
        return r
    scale = 32 * k
    return Fraction(iroot((r.numerator << scale) // r.denominator, k), 1 << 32)


def _grid(w: Fraction) -> Fraction:
    return max(Fraction(1, GRID), Fraction(int(w * GRID), GRID))


def _median(xs: list[tuple[Fraction, int]]) -> Fraction:
    """Lower weighted median of (value, weight)."""
    xs = sorted(xs)
    half = sum(w for _, w in xs)
    acc = 0
    for v, w in xs:
        acc += w
        if 2 * acc >= half:
            return v
    return xs[-1][0]


# ---- the model ---------------------------------------------------------------------------------------
class Model:
    def __init__(self, schema, rels, plans, counts: dict[str, int], count_sources: dict[str, str]):
        self.schema = schema
        self.rels = [r for r in rels if r.generator]
        self.col = {(p.table, p.name): p for ps in plans.values() for p in ps}
        self.counts = counts
        self.sources = count_sources
        self._calendar_memo: dict[tuple, Fraction] = {}
        self.childw: dict[tuple[str, str, int], Fraction] = {}  # child-weighted literal shares (v)
        self.w_targeted: set = set()  # parent shares asked for by parent-side (unweighted) filters
        self.w_follow: set = set()  # parent shares only joined filters ask for: they move with v

    def root_and_edges(self, qa) -> tuple[str, list[tuple[str, list[str]]]]:
        """The root table, and per join (child table, child columns) for null foreign keys.
        `self.parents` keeps, per parent instance, (child instance, relationship); `self.root_inst`
        the root instance."""
        if not qa.instances:
            raise NotModeled("no table")
        if any(i.scope != 0 or i.negated for i in qa.instances):
            raise NotModeled("subquery or negated table")
        pairs: dict[tuple[int, int], list[tuple[str, str]]] = {}
        for a, b in qa.equalities:
            if a.inst == b.inst:
                raise NotModeled("column equality within one table")
            key = (min(a.inst, b.inst), max(a.inst, b.inst))
            x, y = (a, b) if a.inst == key[0] else (b, a)
            pairs.setdefault(key, []).append((x.col, y.col))
        parent_of: dict[int, int] = {}
        rel_of: dict[int, tuple[int, Any]] = {}
        edges = []
        for (i, j), cols in sorted(pairs.items()):
            ti, tj = qa.instances[i].table, qa.instances[j].table
            found = None
            for child, parent, cc in ((i, j, cols), (j, i, [(y, x) for x, y in cols])):
                tc, tp = qa.instances[child].table, qa.instances[parent].table
                for r in self.rels:
                    if (
                        r.child == tc
                        and r.parent == tp
                        and sorted(cc) == sorted(zip(r.child_cols, r.parent_cols, strict=True))
                    ):
                        found = (child, parent, r)
                        break
                if found:
                    break
            if found is None:
                raise NotModeled(f"join {ti} - {tj} is not a generated foreign key")
            child, parent, r = found
            if parent in parent_of:
                raise NotModeled("a table joined as parent twice")
            parent_of[parent] = child
            rel_of[parent] = (child, r)
            edges.append((r.child, r.child_cols))
        roots = [i.id for i in qa.instances if i.id not in parent_of]
        if len(roots) != 1 or len(edges) != len(qa.instances) - 1:
            raise NotModeled("joins do not form a tree from one table")
        self.parents, self.root_inst = rel_of, roots[0]
        return qa.instances[roots[0]].table, edges

    def factors(self, qa) -> list[Factor]:
        if qa.col_cmps:
            raise NotModeled("comparison between columns")
        plain = [p for i, p in enumerate(qa.preds) if i not in qa.or_first]
        out = self._conjunction(qa, plain)
        for group in qa.or_groups:
            if group is None:
                raise NotModeled("OR with a branch that is not filters on single columns")
            out.append(self.or_factor(qa, group))
        return out

    def _conjunction(self, qa, preds: list) -> list[Factor]:
        if any(p.op == "or_inside_or" for p in preds):
            raise NotModeled("OR inside an OR branch")
        if any(p.path or p.op == "size" for p in preds):
            raise NotModeled("predicate inside a nested value")
        groups: dict[tuple[int, str], list] = {}
        for p in preds:
            groups.setdefault((p.cell.inst, p.cell.col), []).append(p)
        out = []
        for (inst, col), ps in sorted(groups.items()):
            f = self.factor(qa.instances[inst].table, col, ps)
            f.inst = inst
            out.append(f)
        return out

    def or_factor(self, qa, group: list[list]) -> Factor:
        """An OR of conjunctions: 1 - product over branches of (1 - the branch's selectivity),
        branches independent. Branches that are each one literal filter on the same column are
        one literal factor (their mixture entries are disjoint): exact, and solved."""
        branches = [self._conjunction(qa, b) for b in group]
        if any(not b for b in branches):
            raise NotModeled("OR branch without a filter")
        one = [b[0] for b in branches if len(b) == 1 and b[0].kind == "literal"]
        if len(one) == len(branches) and len({(f.table, f.column, f.null_keep) for f in one}) == 1:
            f0 = one[0]
            entries = sorted({i for f in one for i in f.entries})
            inst = f0.inst if len({f.inst for f in one}) == 1 else None
            return Factor(
                f0.table, f0.column, "literal", f0.null_keep, entries=entries, free=all(f.free for f in one), inst=inst
            )
        f0 = branches[0][0]
        free = any(x.free and x.kind != "fixed" for b in branches for x in b)
        return Factor(f0.table, f0.column, "or", Fraction(1), branches=branches, free=free)

    def factor(self, table: str, column: str, preds: list) -> Factor:
        p = self.col[(table, column)]
        g, keep = p.generator, 1 - p.null_fraction
        ops = {x.op for x in preds}
        if ops == {"not_null"}:
            return Factor(table, column, "fixed", keep, fixed=keep, free=False)
        if ops == {"is_null"}:
            return Factor(table, column, "fixed", Fraction(1), fixed=p.null_fraction, free=False)
        preds = [x for x in preds if x.op != "not_null"]
        ops.discard("not_null")
        if "is_null" in ops:
            raise NotModeled(f"{table}.{column}: IS NULL with other conditions")
        k = g["kind"]
        if k in ("calendar_sequence", "calendar_part"):
            return Factor(table, column, "fixed", Fraction(1), fixed=self.calendar(table, column, preds), free=False)
        free = "domain_group" not in g
        if len(preds) == 1 and ops <= {"eq", "in", "like"}:
            if k != "mixture":
                raise NotModeled(f"{table}.{column}: literal without a mixture entry")
            x = preds[0]
            wanted = {"eq": [x.value], "in": list(x.value or []), "like": [x.value]}[x.op]
            key = "pattern" if x.op == "like" else "value"
            idx = [i for i, e in enumerate(g["entries"]) if key in e and e[key] in wanted]
            if not idx:
                raise NotModeled(f"{table}.{column}: literal not in the column's mixture")
            free = free and "frequent_values" not in p.stats_sources
            return Factor(table, column, "literal", keep, entries=idx, free=free)
        if ops <= {"ne", "not_like"}:
            values = [x.value for x in preds if x.op == "ne"]
            pats = [x.value for x in preds if x.op == "not_like"]
            entries = g["entries"] if k == "mixture" else []
            idx = [
                i
                for i, e in enumerate(entries)
                if ("value" in e and e["value"] in values) or ("pattern" in e and e["pattern"] in pats)
            ]
            free = free and bool(idx) and "frequent_values" not in p.stats_sources
            return Factor(table, column, "literal_not", keep, entries=idx, free=free, values=values)
        bg0 = g["background"] if k == "mixture" else g
        if ops <= {"lt", "le", "gt", "ge"} and bg0["kind"] == "string" and "distinct" not in bg0:
            if any("pattern" in e for e in (g["entries"] if k == "mixture" else [])):
                raise NotModeled(f"{table}.{column}: range on a string column with LIKE pattern entries")
            return Factor(table, column, "string_range", keep, bounds=[(x.op, x.value) for x in preds], free=False)
        if ops <= set(_RANGE_OPS):
            bg = g["background"] if k == "mixture" else g
            if bg["kind"] not in _UNIFORM or "distinct" in bg:
                raise NotModeled(f"{table}.{column}: range on a {bg['kind']} column")
            a, b = _interval(bg, preds)
            free = free and "range" not in p.stats_sources
            return Factor(table, column, "range", keep, lo=a, hi=b, free=free)
        raise NotModeled(f"{table}.{column}: predicates {', '.join(sorted(ops))}")

    def calendar(self, table: str, column: str, preds: list) -> Fraction:
        """Share of calendar rows (days) whose value of the column passes the predicates."""
        key = (table, column, tuple((x.op, repr(x.value)) for x in preds))
        if key in self._calendar_memo:
            return self._calendar_memo[key]
        p = self.col[(table, column)]
        g = p.generator
        src = g if g["kind"] == "calendar_sequence" else self.col[(table, g["source"])].generator
        start, end = src["start"], src["end"]
        n = hits = 0
        d = start
        while d <= end:
            v = _calendar_value(g, d)
            n += 1
            hits += all(_passes(x, v) for x in preds)
            d += dt.timedelta(days=1)
        out = Fraction(hits, max(1, n))
        self._calendar_memo[key] = out
        return out

    def selectivity(self, f: Factor, weights: dict, uppers: dict) -> Fraction:
        if f.kind == "fixed":
            return f.fixed
        if f.kind == "or":
            miss = Fraction(1)
            for b in f.branches:
                hit = Fraction(1)
                for x in b:
                    hit *= self.selectivity(x, weights, uppers)
                miss *= 1 - hit
            return 1 - miss
        g = self.col[(f.table, f.column)].generator
        if f.kind == "literal":
            ws = self.childw if f.via else weights
            return f.null_keep * sum((ws[(f.table, f.column, i)] for i in f.entries), Fraction(0))
        if f.kind == "literal_not":
            out = 1 - sum((weights[(f.table, f.column, i)] for i in f.entries), Fraction(0))
            return f.null_keep * max(Fraction(0), out - self.background_hits(f, weights, uppers))
        bg = g["background"] if g["kind"] == "mixture" else g
        if f.kind == "string_range":
            inside, total = Fraction(0), Fraction(0)
            for i, e in enumerate(g.get("entries", []) if g["kind"] == "mixture" else []):
                w = weights.get((f.table, f.column, i), e["weight"])
                total += w
                if "value" in e and all(_compare(str(e["value"]).encode(), op, str(v).encode()) for op, v in f.bounds):
                    inside += w
            lo_len, hi_len = int(bg["length"]["min"]), int(bg["length"]["max"])
            return f.null_keep * (inside + (1 - total) * string_share(lo_len, hi_len, f.bounds))
        lo, _ = _bounds(bg)
        hi = uppers.get((f.table, f.column), _bounds(bg)[1])
        inside, total = Fraction(0), Fraction(0)
        for i, e in enumerate(g.get("entries", []) if g["kind"] == "mixture" else []):
            w = weights.get((f.table, f.column, i), e["weight"])
            total += w
            if "value" in e and _in(_units(bg, e["value"]), f.lo, f.hi):
                inside += w
        return f.null_keep * (inside + (1 - total) * coverage(lo, hi, f.lo, f.hi))

    def background_hits(self, f: Factor, weights: dict, uppers: dict) -> Fraction:
        """Share of rows whose background value equals one of `f.values` (literal_not)."""
        g = self.col[(f.table, f.column)].generator
        bg = g["background"] if g["kind"] == "mixture" else g
        total = sum(
            (weights.get((f.table, f.column, i), e["weight"]) for i, e in enumerate(g.get("entries", []))),
            Fraction(0),
        )
        if g["kind"] != "mixture":
            total = Fraction(0)
        p = sum((background_chance(bg, v, uppers.get((f.table, f.column))) for v in set(f.values)), Fraction(0))
        return (1 - total) * p


def background_chance(bg: dict[str, Any], v: Any, upper: int | None = None) -> Fraction:
    """Chance that a background generator's value is v (exact for uniform values and strings;
    0 where it is not modeled: distinct, floats, binary)."""
    k = bg["kind"]
    if "distinct" in bg:
        return Fraction(0)
    if k in _UNIFORM:
        lo, hi = _bounds(bg)
        hi = hi if upper is None else upper
        u = _units(bg, v)
        return Fraction(1, hi - lo + 1) if u.denominator == 1 and lo <= u <= hi else Fraction(0)
    if k == "string" and isinstance(v, str):
        b = v.encode()
        lo, hi = int(bg["length"]["min"]), int(bg["length"]["max"])
        if not lo <= len(b) <= hi or any(c not in ALNUM for c in b):
            return Fraction(0)
        return Fraction(1, (hi - lo + 1) * 62 ** len(b))
    if k == "bool" and isinstance(v, bool):
        pt = Fraction(bg["p_true"])
        return pt if v else 1 - pt
    return Fraction(0)


def _compare(a: bytes, op: str, b: bytes) -> bool:
    return {"lt": a < b, "le": a <= b, "gt": a > b, "ge": a >= b}[op]


def _below(L: int, x: bytes, strict: bool) -> Fraction:
    """P(s < x) (strict) or P(s <= x) for s a string of L uniform ALNUM characters, byte order."""
    out, eq = Fraction(0), Fraction(1)
    for i in range(min(L, len(x))):
        out += eq * Fraction(sum(1 for c in ALNUM if c < x[i]), 62)
        if x[i] not in ALNUM:
            return out
        eq /= 62
    if L < len(x):
        return out + eq  # s is a proper prefix of x
    if L == len(x) and not strict:
        return out + eq  # s == x
    return out


def string_share(lo_len: int, hi_len: int, bounds: list[tuple[str, Any]]) -> Fraction:
    """Share of background strings (length uniform in lo_len..hi_len, ALNUM characters) inside the
    comparisons `bounds` ((op, value), all to hold), compared byte by byte like DuckDB's VARCHAR."""
    lower = upper = None  # (bytes, strict)
    for op, v in bounds:
        b = str(v).encode()
        if op in ("gt", "ge"):
            cand = (b, op == "gt")
            if lower is None or b > lower[0] or (b == lower[0] and cand[1]):
                lower = cand
        else:
            cand = (b, op == "lt")
            if upper is None or b < upper[0] or (b == upper[0] and cand[1]):
                upper = cand
    total = Fraction(0)
    for L in range(lo_len, hi_len + 1):
        below_upper = Fraction(1) if upper is None else _below(L, upper[0], upper[1])
        # rows failing the lower bound: s < a for ">= a", s <= a for "> a"
        below_lower = Fraction(0) if lower is None else _below(L, lower[0], not lower[1])
        total += max(Fraction(0), below_upper - below_lower)
    return total / (hi_len - lo_len + 1)


def _calendar_value(g: dict[str, Any], d: dt.date) -> Any:
    """Value of a calendar column on day d (generator-semantics.md 4.3)."""
    if g["kind"] == "calendar_sequence":
        return d
    part = g["part"]
    if part == "year":
        return d.year
    if part == "month":
        return d.month
    if part == "day":
        return d.day
    if part == "quarter":
        return (d.month - 1) // 3 + 1
    if part == "day_of_week":
        return d.isoweekday() % 7
    if part == "month_seq":
        return (d.year - 1900) * 12 + d.month - 1
    if part == "quarter_seq":
        return (d.year - 1900) * 4 + (d.month - 1) // 3
    return (d - dt.date(1900, 1, 1)).days // 7 + 1  # week_seq


def _in(u: Fraction, a: int | None, b: int | None) -> bool:
    return (a is None or u >= a) and (b is None or u <= b)


def _passes(p, v: Any) -> bool:
    if p.op == "eq":
        return v == p.value
    if p.op == "in":
        return v in p.value
    if p.op == "year_in":
        return getattr(v, "year", None) in p.value
    if p.op in ("lt", "le", "gt", "ge"):
        try:
            return {"lt": v < p.value, "le": v <= p.value, "gt": v > p.value, "ge": v >= p.value}[p.op]
        except TypeError:
            return False
    raise NotModeled(f"calendar predicate {p.op}")


# ---- solving -------------------------------------------------------------------------------------------
@dataclass
class SolverResult:
    templates: dict[int, dict[str, Any]]  # template index -> result_rows / rows_scanned entries
    summary: dict[str, Any]
    selectivity: dict[str, Fraction]  # query id -> modeled selectivity after solving
    roots: dict[str, str]  # query id -> root table


def solve(analyses_by_template: list[list], observed: dict[str, dict], schema, rels, plans, counts, count_sources):
    """`analyses_by_template`: per plan.json template (same order), its history queries.
    Changes the mixture weights and uniform domain bounds of `plans` in place."""
    m = Model(schema, rels, plans, counts, count_sources)
    constraints: list[Constraint] = []
    templates: dict[int, dict[str, Any]] = {}
    for ti, variants in enumerate(analyses_by_template):
        results = [observed.get(qa.source, {}).get("result_rows") for qa in variants]
        if not any(results):
            continue
        reason = None
        cons = []
        for qa, obs in zip(variants, results, strict=True):
            if obs is None:
                continue
            try:
                if not qa.ok or not qa.row_query:
                    raise NotModeled("result rows are not the qualifying rows (aggregate, DISTINCT, LIMIT, ...)")
                notes = [n for n in qa.notes if n != OR_NOTE]  # ORs are modeled by their branches
                if notes:
                    raise NotModeled(notes[0])
                root_table, edges = m.root_and_edges(qa)
                if count_sources.get(root_table) not in CUSTOMER_COUNT_SOURCES:
                    raise NotModeled(f"no customer row count for {root_table}")
                fs = m.factors(qa)
                for child, cols in edges:  # null foreign keys join nothing
                    keep = min((1 - m.col[(child, c)].null_fraction for c in cols), default=Fraction(1))
                    fs.append(Factor(child, cols[0], "fixed", Fraction(1), fixed=keep, free=False))
            except NotModeled as e:
                reason = reason or str(e)
                continue
            n, _, _, total = obs
            target = min(Fraction(1), Fraction(total, n) / counts[root_table])
            cons.append(Constraint(ti, qa.id, n, root_table, target, fs, m.root_inst, dict(m.parents)))
        templates[ti] = {"reason": reason, "constraints": cons}
        constraints += cons

    weights: dict[tuple[str, str, int], Fraction] = {}
    uppers: dict[tuple[str, str], int] = {}
    for c in constraints:
        for f in (leaf for top in c.factors for leaf in top.leaves()):
            if f.kind == "fixed":
                continue
            g = m.col[(f.table, f.column)].generator
            if g["kind"] == "mixture":
                for i, e in enumerate(g["entries"]):
                    weights.setdefault((f.table, f.column, i), e["weight"])
    corr = _correlations(m, constraints)  # (parent table, column) -> (relationship, tier profile)
    for (t, col), _ in sorted(corr.items()):
        for i, _e in enumerate(m.col[(t, col)].generator["entries"]):
            m.childw[(t, col, i)] = weights.get((t, col, i), _e["weight"])
            weights.setdefault((t, col, i), _e["weight"])
    free_vars: set = set()
    for c in constraints:
        for f in (leaf for top in c.factors for leaf in top.leaves()):
            if f.via:
                free_vars |= {("v", f.table, f.column, i) for i in f.entries}
    for c in constraints:
        for f in (leaf for top in c.factors for leaf in top.leaves()):
            if f.via:
                continue
            if f.free and f.kind in ("literal", "literal_not"):
                m.w_targeted |= {(f.table, f.column, i) for i in f.entries}
                free_vars |= {(f.table, f.column, i) for i in f.entries}
            elif f.free and f.kind == "range":
                free_vars.add((f.table, f.column))
    for c in constraints:  # a joined filter moves a parent share no parent-only query constrains
        for f in (leaf for top in c.factors for leaf in top.leaves()):
            if f.via and f.w_free:
                m.w_follow |= {(f.table, f.column, i) for i in f.entries if (f.table, f.column, i) not in m.w_targeted}
    free_vars |= m.w_follow

    for _ in range(SWEEPS if free_vars else 0):
        asks: dict[Any, list[tuple[Fraction, int]]] = {}
        for c in constraints:
            sels = [m.selectivity(f, weights, uppers) for f in c.factors]
            est = Fraction(1)
            for s in sels:
                est *= s
            free = [(f, s) for f, s in zip(c.factors, sels, strict=True) if f.free and f.kind != "fixed"]
            if not free or est == c.target:
                continue
            if est == 0:
                continue  # a fixed factor is 0: nothing to scale
            share = root(c.target / est, len(free))
            for f, s in free:
                _ask(m, f, s, min(Fraction(1), s * share), c.runs, weights, uppers, asks)
        if not asks:
            break
        for var in sorted(asks, key=repr):
            v = _median(asks[var])
            if var[0] == "v":
                m.childw[var[1:]] = _grid(v)
            elif len(var) == 3:
                weights[var] = _grid(v)
            else:
                uppers[var] = int(v)
        _cap_columns(m, weights, free_vars)
        for (t, col), (_, prof) in sorted(corr.items()):  # clamp v to what the tiers can give
            _, got = allocate_column(prof, *_column_shares(m, weights, t, col, free_vars))
            for i, v in enumerate(got):
                m.childw[(t, col, i)] = v

    # write the solution into the column generators
    changed: set[tuple[str, str]] = set()
    for (t, c, i), w in sorted(weights.items(), key=repr):
        if (t, c, i) not in free_vars:
            continue
        e = m.col[(t, c)].generator["entries"][i]
        if e["weight"] != w:
            e["weight"] = w
            changed.add((t, c))
    for (t, c), u in sorted(uppers.items()):
        g = m.col[(t, c)].generator
        bg = g["background"] if g["kind"] == "mixture" else g
        if _bounds(bg)[1] != u:
            bg["max"] = _from_units(bg, u)
            changed.add((t, c))
    for t, c in sorted(changed):
        p = m.col[(t, c)]
        p.rules.append("literal weights and range coverage set by the result-size solver")
    correlated = []
    for (t, col), (rel, prof) in sorted(corr.items()):
        ws, vs, targeted = _column_shares(m, weights, t, col, free_vars)
        if not targeted:
            continue
        per_tier, _ = allocate_column(prof, ws, vs, targeted)
        rows = [[Fraction(int(x * GRID), GRID) for x in row] for row in per_tier]
        if all(row == rows[0] for row in rows):
            continue  # no lean: the entries' own weights do
        g = m.col[(t, col)].generator
        g["by_tier"] = {"table": rel.child, "relationship": rel.id, "weights": rows}
        m.col[(t, col)].rules.append(
            f"literal weights per tier of {rel.id} set by the result-size solver: "
            "joined filters see busier or quieter parents"
        )
        correlated.append(f"{t}.{col}")

    sel_of: dict[str, Fraction] = {}
    for c in constraints:
        s = Fraction(1)
        for f in c.factors:
            s *= m.selectivity(f, weights, uppers)
        sel_of[c.query] = s
    return SolverResult(
        templates=templates,
        summary={
            "method": "independent predicates; run-weighted median of k-th root corrections",
            "sweeps": SWEEPS,
            "constraints": len(constraints),
            "variables": len(free_vars),
            "columns_changed": [f"{t}.{c}" for t, c in sorted(changed)],
            **({"columns_correlated": correlated} if correlated else {}),
        },
        selectivity=sel_of,
        roots={c.query: c.root for c in constraints},
    )


def _ask(m: Model, f: Factor, s: Fraction, want: Fraction, runs: int, weights, uppers, asks) -> None:
    """Record what a free factor's variables should be for the factor to have selectivity `want`
    (it has `s`). An OR shares its correction among its branches: each keeps the same factor r of
    its miss chance, (1 - want) = product of (1 - s_b) * r; a branch then shares its own correction
    among its free factors like a constraint."""
    if f.kind == "or":
        sels = [[m.selectivity(x, weights, uppers) for x in b] for b in f.branches]
        hits = []
        for bs in sels:
            h = Fraction(1)
            for x in bs:
                h *= x
            hits.append(h)
        miss = Fraction(1)
        for h in hits:
            miss *= 1 - h
        if miss == 0 or want >= 1:
            return
        r = root((1 - want) / miss, len(f.branches))
        for b, bs, h in zip(f.branches, sels, hits, strict=True):
            free = [(x, xs) for x, xs in zip(b, bs, strict=True) if x.free and x.kind != "fixed"]
            if not free or h == 0:
                continue
            want_b = min(Fraction(1), max(Fraction(0), 1 - (1 - h) * r))
            share = root(want_b / h, len(free))
            for x, xs in free:
                _ask(m, x, xs, min(Fraction(1), xs * share), runs, weights, uppers, asks)
        return
    if f.via:  # child-weighted shares of a column correlated with a skewed foreign key
        cur = sum((m.childw[(f.table, f.column, i)] for i in f.entries), Fraction(0))
        want_sum = want / f.null_keep if f.null_keep else Fraction(0)
        if cur == 0:
            return
        for i in f.entries:
            w = m.childw[(f.table, f.column, i)]
            asks.setdefault(("v", f.table, f.column, i), []).append((w * want_sum / cur, runs))
            if (f.table, f.column, i) in m.w_follow:
                pw = weights[(f.table, f.column, i)]
                asks.setdefault((f.table, f.column, i), []).append((pw * want_sum / cur, runs))
        return
    if f.kind in ("literal", "literal_not"):
        cur = sum((weights[(f.table, f.column, i)] for i in f.entries), Fraction(0))
        want_sum = want / f.null_keep if f.null_keep else Fraction(0)
        if f.kind == "literal_not":  # rows avoid the entries: their weights take the rest
            want_sum = max(Fraction(0), 1 - m.background_hits(f, weights, uppers) - want_sum)
        if cur == 0:
            return
        for i in f.entries:
            w = weights[(f.table, f.column, i)]
            asks.setdefault((f.table, f.column, i), []).append((w * want_sum / cur, runs))
        return
    asks.setdefault((f.table, f.column), []).append((m_upper(m, f, weights, want), runs))


def m_upper(m: Model, f: Factor, weights: dict, want: Fraction) -> int:
    """The domain upper bound that gives a range factor the selectivity `want`."""
    p = m.col[(f.table, f.column)]
    g = p.generator
    bg = g["background"] if g["kind"] == "mixture" else g
    lo, _ = _bounds(bg)
    inside, total = Fraction(0), Fraction(0)
    for i, e in enumerate(g["entries"] if g["kind"] == "mixture" else []):
        w = weights.get((f.table, f.column, i), e["weight"])
        total += w
        if "value" in e and _in(_units(bg, e["value"]), f.lo, f.hi):
            inside += w
    if total >= 1 or f.null_keep == 0:
        return _bounds(bg)[1]
    cov = (want / f.null_keep - inside) / (1 - total)
    cov = min(Fraction(1), max(Fraction(0), cov))
    return solve_upper(lo, _cap(bg, p.type), f.lo, f.hi, cov)


def _cap_columns(m: Model, weights: dict, free_vars: set) -> None:
    """A column's literal weights sum to at most 1: scale its free weights down when over."""
    by_col: dict[tuple[str, str], list] = {}
    for t, c, i in weights:
        by_col.setdefault((t, c), []).append(i)
    for (t, c), idx in sorted(by_col.items()):
        total = sum((weights[(t, c, i)] for i in idx), Fraction(0))
        if total <= 1:
            continue
        fixed = sum((weights[(t, c, i)] for i in idx if (t, c, i) not in free_vars), Fraction(0))
        free = total - fixed
        room = max(Fraction(0), 1 - fixed)
        for i in idx:
            if (t, c, i) in free_vars:
                weights[(t, c, i)] = _grid(weights[(t, c, i)] * room / free)


# ---- correlation with skewed foreign keys ----------------------------------------------------------
def _correlations(m: Model, constraints: list[Constraint]) -> dict[tuple[str, str], tuple[Any, tuple]]:
    """Parent columns whose literal filters are joined from the root through a skewed foreign key:
    (table, column) -> (relationship, (parent shares p_i, child shares s_i)). Marks those factors
    `via`. A column joined through several such relationships takes the first by id."""
    cand: dict[tuple[str, str], list] = {}
    for c in constraints:
        for f in (leaf for top in c.factors for leaf in top.leaves()):
            if f.kind != "literal" or f.inst is None or f.inst not in c.parent_rel:
                continue
            child_inst, r = c.parent_rel[f.inst]
            if child_inst != c.root_inst:
                continue  # only a parent joined directly from the root
            g = m.col[(f.table, f.column)].generator
            fk = m.col.get((r.child, r.child_cols[0]))
            dist = fk.generator.get("distribution") if fk and fk.generator.get("kind") == "foreign_key" else None
            if g["kind"] != "mixture" or "domain_group" in g or not isinstance(dist, dict):
                continue
            cand.setdefault((f.table, f.column), []).append((r.id, r, f))
    out = {}
    for key, xs in sorted(cand.items()):
        rid = min(x[0] for x in xs)
        r = next(x[1] for x in xs if x[0] == rid)
        for x in xs:
            if x[0] == rid:
                x[2].via, x[2].w_free, x[2].free = rid, x[2].free, True  # v moves even when w is fixed
        dist = m.col[(r.child, r.child_cols[0])].generator["distribution"]
        prof = ([Fraction(t["parents"]) for t in dist["tiers"]], [Fraction(t["share"]) for t in dist["tiers"]])
        out[key] = (r, prof)
    return out


def _column_shares(m: Model, weights: dict, t: str, col: str, free_vars: set) -> tuple[list, list, list]:
    """Per entry of a correlated column: parent share w, child-weighted share v, and whether a
    joined filter targets it (its v is a variable)."""
    entries = m.col[(t, col)].generator["entries"]
    ws = [weights.get((t, col, i), Fraction(e["weight"])) for i, e in enumerate(entries)]
    vs = [m.childw.get((t, col, i), ws[i]) for i in range(len(entries))]
    targeted = [("v", t, col, i) in free_vars for i in range(len(entries))]
    return ws, vs, targeted


def _extreme(p: list, s: list, w: Fraction, room: list, hot_first: bool) -> list[Fraction]:
    """Allocate parent share `w` to the tiers, busiest (child share per parent) first or last."""
    order = sorted(range(len(p)), key=lambda i: (-(s[i] / p[i]) if hot_first else s[i] / p[i], i))
    x = [Fraction(0)] * len(p)
    left = w
    for i in order:
        if left <= 0:
            break
        x[i] = min(room[i], left / p[i])
        left -= p[i] * x[i]
    return x


def allocate_column(prof: tuple, ws: list, vs: list, targeted: list) -> tuple[list[list[Fraction]], list[Fraction]]:
    """Per-tier weights of a correlated column (4.6 by_tier), as [tier][entry], and the child-weighted
    share each entry gets. Targeted entries first (by index), then the others at their parent share
    spread evenly where room allows; each is a mix of its hottest-first and coldest-first
    allocations that gives its v exactly, or the nearer end when v is out of reach."""
    p, s = prof
    k = len(p)
    room = [Fraction(1)] * k
    per = [[Fraction(0)] * len(ws) for _ in range(k)]
    got = [Fraction(0)] * len(ws)
    order = [j for j in range(len(ws)) if targeted[j]] + [j for j in range(len(ws)) if not targeted[j]]
    for j in order:
        hot = _extreme(p, s, ws[j], room, True)
        cold = _extreme(p, s, ws[j], room, False)
        vh = sum((si * x for si, x in zip(s, hot, strict=True)), Fraction(0))
        vc = sum((si * x for si, x in zip(s, cold, strict=True)), Fraction(0))
        want = vs[j] if targeted[j] else ws[j]
        lam = Fraction(0) if vh == vc else min(Fraction(1), max(Fraction(0), (want - vc) / (vh - vc)))
        x = [lam * a + (1 - lam) * b for a, b in zip(hot, cold, strict=True)]
        for i in range(k):
            per[i][j] = x[i]
            room[i] -= x[i]
        got[j] = lam * vh + (1 - lam) * vc
    return per, got
