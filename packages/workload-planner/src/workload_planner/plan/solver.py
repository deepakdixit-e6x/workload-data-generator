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
upper bound of a uniform column's domain (range coverage). Join fan-out is not a variable: uniform
foreign keys give each child row one parent at every size.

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

from .canonical import iroot

SWEEPS = 32
GRID = 2**32  # literal weights are multiples of 1/GRID, at least 1/GRID
MET = Fraction(1, 10)  # a template is "solved" when its estimate is within 10% of its target
_EPOCH = dt.date(1970, 1, 1)
_RANGE_OPS = ("lt", "le", "gt", "ge", "year_in")
_UNIFORM = ("uniform_int", "uniform_decimal", "uniform_date", "uniform_timestamp")
CUSTOMER_COUNT_SOURCES = ("given", "table_stats", "history_estimate")


class NotModeled(Exception):
    """A query the solver cannot express as root rows times independent selectivities."""


@dataclass
class Factor:
    """The predicates of one query on one column of one table instance."""

    table: str
    column: str
    kind: str  # literal | range | fixed
    null_keep: Fraction  # 1 - null fraction of the column
    entries: list[int] = field(default_factory=list)  # literal: mixture entries the predicate matches
    lo: int | None = None  # range: inclusive bounds in the column's units (None: unbounded)
    hi: int | None = None
    fixed: Fraction = Fraction(1)  # fixed: the selectivity
    free: bool = True


@dataclass
class Constraint:
    template: int
    query: str
    runs: int
    root: str
    target: Fraction  # selectivity on the root table
    factors: list[Factor]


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

    def root_and_edges(self, qa) -> tuple[str, list[tuple[str, list[str]]]]:
        """The root table, and per join (child table, child columns) for null foreign keys."""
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
            edges.append((r.child, r.child_cols))
        roots = [i.id for i in qa.instances if i.id not in parent_of]
        if len(roots) != 1 or len(edges) != len(qa.instances) - 1:
            raise NotModeled("joins do not form a tree from one table")
        return qa.instances[roots[0]].table, edges

    def factors(self, qa) -> list[Factor]:
        if qa.col_cmps:
            raise NotModeled("comparison between columns")
        groups: dict[tuple[int, str], list] = {}
        if any(p.path or p.op == "size" for p in qa.preds):
            raise NotModeled("predicate inside a nested value")
        for p in qa.preds:
            groups.setdefault((p.cell.inst, p.cell.col), []).append(p)
        out = []
        for (inst, col), preds in sorted(groups.items()):
            out.append(self.factor(qa.instances[inst].table, col, preds))
        return out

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
        g = self.col[(f.table, f.column)].generator
        if f.kind == "literal":
            return f.null_keep * sum((weights[(f.table, f.column, i)] for i in f.entries), Fraction(0))
        bg = g["background"] if g["kind"] == "mixture" else g
        lo, _ = _bounds(bg)
        hi = uppers.get((f.table, f.column), _bounds(bg)[1])
        inside, total = Fraction(0), Fraction(0)
        for i, e in enumerate(g.get("entries", []) if g["kind"] == "mixture" else []):
            w = weights.get((f.table, f.column, i), e["weight"])
            total += w
            if "value" in e and _in(_units(bg, e["value"]), f.lo, f.hi):
                inside += w
        return f.null_keep * (inside + (1 - total) * coverage(lo, hi, f.lo, f.hi))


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
                if qa.notes:
                    raise NotModeled(qa.notes[0])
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
            cons.append(Constraint(ti, qa.id, n, root_table, target, fs))
        templates[ti] = {"reason": reason, "constraints": cons}
        constraints += cons

    weights: dict[tuple[str, str, int], Fraction] = {}
    uppers: dict[tuple[str, str], int] = {}
    for c in constraints:
        for f in c.factors:
            g = m.col[(f.table, f.column)].generator
            if g["kind"] == "mixture":
                for i, e in enumerate(g["entries"]):
                    weights.setdefault((f.table, f.column, i), e["weight"])
    free_vars: set = set()
    for c in constraints:
        for f in c.factors:
            if f.free and f.kind == "literal":
                free_vars |= {(f.table, f.column, i) for i in f.entries}
            elif f.free and f.kind == "range":
                free_vars.add((f.table, f.column))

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
                want = min(Fraction(1), s * share)
                if f.kind == "literal":
                    cur = sum((weights[(f.table, f.column, i)] for i in f.entries), Fraction(0))
                    want_sum = want / f.null_keep if f.null_keep else Fraction(0)
                    for i in f.entries:
                        w = weights[(f.table, f.column, i)]
                        asks.setdefault((f.table, f.column, i), []).append((w * want_sum / cur, c.runs))
                else:
                    asks.setdefault((f.table, f.column), []).append((m_upper(m, f, weights, want), c.runs))
        if not asks:
            break
        for var in sorted(asks, key=repr):
            v = _median(asks[var])
            if len(var) == 3:
                weights[var] = _grid(v)
            else:
                uppers[var] = int(v)
        _cap_columns(m, weights, free_vars)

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
        },
        selectivity=sel_of,
        roots={c.query: c.root for c in constraints},
    )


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
