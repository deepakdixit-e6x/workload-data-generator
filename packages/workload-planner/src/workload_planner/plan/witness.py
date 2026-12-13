"""Witness rows: designated rows whose values jointly satisfy a query's predicates and
whose keys connect along its join path, so every supported query returns >= 1 row.

Witness cells override generated values at that row:
- {"value": v}                         a pinned value (canonical text, ints as JSON ints)
- {"null": true}                       a pinned null
- {"ref": {"table", "row", "column"}}  the generated value of another table's cell
- fk_rows {relationship id: row}        the parent row this child row references
"""

from __future__ import annotations

import datetime as dt
import hashlib
import re
from collections import defaultdict
from dataclasses import dataclass, field
from fractions import Fraction
from typing import Any

from ..analyze.model import Schema
from ..analyze.relationships import Relationship
from ..analyze.workload import Cell, Pred, QueryAnalysis
from ..generate.reference import calendar_part
from ..normalize.constfold import NotConst, coerce
from .canonical import text as value_text
from .domains import ColumnPlan
from .keys import IntKey, composite_components, first_child, lead_row, max_group
from .nested import NestedUnsat, build_value

_MAX_GROUP_SEARCH = 4096
_ROW_DETERMINED = {
    "key_int",
    "key_string",
    "key_uuid",
    "key_from_parent",
    "composite_key_component",
    "calendar_sequence",
}


_EPOCH_1900 = dt.date(1900, 1, 1)


def _num_ok(x: int, op: str, v: Any) -> bool:
    try:
        if op == "in":
            return x in v
        if op == "eq":
            return x == v
        if op == "ne":
            return x != v
        if op == "lt":
            return x < v
        if op == "le":
            return x <= v
        if op == "gt":
            return x > v
        if op == "ge":
            return x >= v
        return op == "not_null"
    except TypeError:
        return False


@dataclass
class QueryStatus:
    id: str
    source: str
    template: str
    tables: list[str]
    status: str = "guaranteed"  # guaranteed | approximate | at_risk | unsupported
    notes: list[str] = field(default_factory=list)
    risks: list[str] = field(default_factory=list)
    witness_rows: int = 0


def _hash(*parts: Any) -> int:
    return int(hashlib.sha256("|".join(map(str, parts)).encode()).hexdigest()[:12], 16)


def _like_regex(pattern: str) -> re.Pattern[str]:
    out = []
    for ch in pattern:
        out.append(".*" if ch == "%" else "." if ch == "_" else re.escape(ch))
    return re.compile("^" + "".join(out) + "$", re.S)


def _like_build(pattern: str) -> str:
    return pattern.replace("%", "").replace("_", "x")


class _UF:
    def __init__(self) -> None:
        self.p: dict[Cell, Cell] = {}

    def find(self, x: Cell) -> Cell:
        self.p.setdefault(x, x)
        while self.p[x] != x:
            self.p[x] = self.p[self.p[x]]
            x = self.p[x]
        return x

    def union(self, a: Cell, b: Cell) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self.p[rb] = ra


def _step(t: dict[str, Any]) -> Any:
    k = t["kind"]
    if k == "int":
        return 1
    if k == "decimal":
        return Fraction(1, 10 ** t["scale"])
    if k == "float":
        return Fraction(1, 1000)
    if k == "date":
        return dt.timedelta(days=1)
    if k == "timestamp":
        return dt.timedelta(seconds=1)
    return None


def _background(gen: dict[str, Any], t: dict[str, Any], h: int) -> Any:
    g = gen["background"] if gen.get("kind") == "mixture" else gen
    k = g.get("kind")
    try:
        if k == "uniform_int":
            return g["min"] + h % (g["max"] - g["min"] + 1)
        if k == "uniform_decimal":
            s = g["scale"]
            lo, hi = int(g["min"] * 10**s), int(g["max"] * 10**s)
            return Fraction(lo + h % (hi - lo + 1), 10**s)
        if k == "uniform_float":
            return Fraction(g["min"] + h % (int(g["max"]) - int(g["min"]) + 1))
        if k == "uniform_date":
            return g["min"] + dt.timedelta(days=h % ((g["max"] - g["min"]).days + 1))
        if k == "uniform_timestamp":
            return g["min"] + dt.timedelta(seconds=h % int((g["max"] - g["min"]).total_seconds() + 1))
        if k == "string":
            hi = max(1, g["length"]["max"])
            s = ("w" + format(h, "x"))[: min(hi, 12)]
            return s + "x" * max(0, g["length"]["min"] - len(s))
        if k == "bool":
            return True
    except (TypeError, ValueError, ZeroDivisionError):
        return None
    return None


class _Chooser:
    """Pick a value satisfying a set of single-column predicates."""

    def __init__(self, t: dict[str, Any], nullable: bool, gen: dict[str, Any], h: int):
        self.t, self.nullable, self.gen, self.h = t, nullable, gen, h

    def sat(self, v: Any, preds: list[Pred]) -> bool:
        t = self.t
        if v is None:
            return self.nullable and all(p.op == "is_null" for p in preds)
        if t["kind"] == "string" and t.get("max_length") and len(str(v)) > t["max_length"]:
            return False
        if t["kind"] == "decimal" and abs(Fraction(v)) >= 10 ** (t["precision"] - t["scale"]):
            return False
        try:
            for p in preds:
                op, x = p.op, p.value
                if op == "is_null":
                    return False
                if op == "not_null":
                    continue
                if op == "eq" and not v == x:
                    return False
                if op == "ne" and v == x:
                    return False
                if op == "lt" and not v < x:
                    return False
                if op == "le" and not v <= x:
                    return False
                if op == "gt" and not v > x:
                    return False
                if op == "ge" and not v >= x:
                    return False
                if op == "in" and v not in x:
                    return False
                if op == "like" and not _like_regex(x).match(str(v)):
                    return False
                if op == "not_like" and _like_regex(x).match(str(v)):
                    return False
                if op == "prefix" and not str(v).startswith(x):
                    return False
                if op == "prefix_in" and not any(str(v).startswith(s) for s in x):
                    return False
                if op == "year_in" and not (isinstance(v, dt.date) and v.year in x):
                    return False
        except TypeError:
            return False
        return True

    def candidates(self, preds: list[Pred]) -> list[Any]:
        ops = defaultdict(list)
        for p in preds:
            ops[p.op].append(p.value)
        if "is_null" in ops:
            return [None]
        c: list[Any] = []
        c += ops["eq"]
        for vs in ops["in"]:
            c += list(vs)
        k = self.t["kind"]
        step = _step(self.t)
        lo = hi = None
        for x in ops["ge"]:
            lo = x if lo is None or x > lo else lo
        for x in ops["gt"]:
            nx = x + step if step is not None else x
            lo = nx if lo is None or nx > lo else lo
        for x in ops["le"]:
            hi = x if hi is None or x < hi else hi
        for x in ops["lt"]:
            nx = x - step if step is not None else x
            hi = nx if hi is None or nx < hi else hi
        if k == "string":
            for p in ops["prefix"]:
                c.append(p + "x")
            for ps in ops["prefix_in"]:
                c += [p + "x" for p in ps]
            likes = ops["like"]
            c += [_like_build(p) for p in likes]
            if len(likes) > 1:
                c.append("".join(_like_build(p) for p in likes))
            if "gt" in ops:
                c += [x + "a" for x in ops["gt"]]
        for ys in ops["year_in"]:
            for y in ys:
                base = dt.date(y, 1, 1) if k == "date" else dt.datetime(y, 1, 1)
                if lo is not None:
                    try:
                        base = max(base, lo)
                    except TypeError:
                        pass
                c.append(base)
        if lo is not None:
            c.append(lo)
        if hi is not None:
            c.append(hi)
        bg = _background(self.gen, self.t, self.h)
        if bg is not None:
            if lo is not None and k != "string":
                try:
                    bg = max(bg, lo)
                except TypeError:
                    pass
            c.append(bg)
        if k == "bool":
            c += [True, False]
        if k == "string":
            c.append("w")
        return c

    def choose(self, preds: list[Pred]) -> tuple[Any, bool]:
        cands = self.candidates(preds)
        step = _step(self.t)
        for v in cands:
            if self.sat(v, preds):
                return v, True
        nes = [p for p in preds if p.op == "ne"]
        if nes:
            others = [p for p in preds if p.op != "ne"]
            for v in cands:
                if v is None or not self.sat(v, others):
                    continue
                for i in range(1, 64):
                    if step is not None:
                        nv = v + step * i
                    elif isinstance(v, str):
                        nv = v + str(i)
                    else:
                        break
                    if self.sat(nv, preds):
                        return nv, True
        return (cands[0] if cands else None), False


def _choose(t: dict[str, Any], nullable: bool, gen: dict[str, Any], preds: list[Pred], h: int) -> tuple[Any, bool]:
    return _Chooser(t, nullable, gen, h).choose(preds)


class WitnessPlanner:
    def __init__(
        self,
        schema: Schema,
        plans: dict[str, list[ColumnPlan]],
        rels: list[Relationship],
        rows: dict[str, int],
        keys: dict[str, IntKey],
        group_sizes: dict[str, int],
        topo: list[str],
    ):
        self.schema = schema
        self.cols = {(p.table, p.name): p for ps in plans.values() for p in ps}
        self.plans = plans
        self.gen_rels = [r for r in rels if r.generator]
        self.rel_by_id = {r.id: r for r in rels}
        self.fk_of = {(r.child, c): (r, i) for r in self.gen_rels for i, c in enumerate(r.child_cols)}
        self.rows = rows
        self.keys = keys
        self.group_sizes = group_sizes
        self.topo = topo
        self.witness: dict[str, dict[int, dict[str, Any]]] = defaultdict(dict)
        self.cal_seq = {p.table: p.name for p in self.cols.values() if p.generator.get("kind") == "calendar_sequence"}
        self.cal_start = {
            p.table: p.generator["start"] for p in self.cols.values() if p.generator.get("kind") == "calendar_sequence"
        }
        self.cal_part = {
            (p.table, p.name): p.generator["part"]
            for p in self.cols.values()
            if p.generator.get("kind") == "calendar_part"
        }

    # ------------------------------------------------------------------ per query
    def _analyze(self, qa: QueryAnalysis, st: QueryStatus):
        uf = _UF()
        members: dict[Cell, list[Cell]] = defaultdict(list)
        cons: dict[Cell, list[Pred]] = defaultdict(list)
        cells: set[Cell] = set()
        # predicates inside nested columns pin the whole value (below), apart from the classes
        plain = [p for p in qa.preds if not p.path and p.op != "size"]
        inside = [p for p in qa.preds if p.path or p.op == "size"]
        for a, b in qa.equalities:
            uf.union(a, b)
            cells |= {a, b}
        for p in qa.preds:
            cells.add(p.cell)
        for c in sorted(cells, key=lambda c: (c.inst, c.col)):
            members[uf.find(c)].append(c)
        for p in plain:
            cons[uf.find(p.cell)].append(p)
        inst_of = {i.id: i for i in qa.instances}
        used_insts = sorted({c.inst for c in cells})

        # links through generator relationships
        links: dict[int, dict[str, int]] = defaultdict(dict)
        covered: dict[int, set[str]] = defaultdict(set)
        for r in self.gen_rels:
            for ic in used_insts:
                if inst_of[ic].table != r.child:
                    continue
                for ip in used_insts:
                    if ip == ic or inst_of[ip].table != r.parent or r.id in links[ic]:
                        continue
                    if all(
                        Cell(ic, cc) in cells
                        and Cell(ip, pc) in cells
                        and uf.find(Cell(ic, cc)) == uf.find(Cell(ip, pc))
                        for cc, pc in zip(r.child_cols, r.parent_cols, strict=True)
                    ):
                        links[ic][r.id] = ip
                        covered[ic] |= set(r.child_cols)

        # anchors: classes holding a single-column primary key
        anchors: dict[Cell, list[Cell]] = defaultdict(list)
        for root, ms in members.items():
            for c in ms:
                t = inst_of[c.inst].table
                pk = self.schema.tables[t].primary_key
                if (
                    (pk and len(pk) == 1 and pk[0] == c.col)
                    or self.cal_seq.get(t) == c.col
                    or (t, c.col) in self.cal_part
                ):
                    anchors[root].append(c)

        # instances of the same table anchored in the same class share a row (transitively)
        alias: dict[int, int] = {}

        def canon(i: int) -> int:
            while alias.get(i, i) != i:
                i = alias[i]
            return i

        for an in anchors.values():
            by_table: dict[str, int] = {}
            for c in an:
                t = inst_of[c.inst].table
                if t in by_table:
                    a, b = canon(by_table[t]), canon(c.inst)
                    if a != b:
                        alias[max(a, b)] = min(a, b)
                else:
                    by_table[t] = c.inst
            keyed = {inst_of[c.inst].table for c in an if (inst_of[c.inst].table, c.col) not in self.cal_part}
            if len(keyed) > 1 and not all(t in self.cal_seq for t in keyed):
                st.risks.append(
                    f"primary key to primary key join across tables ({', '.join(sorted(keyed))}) is not guaranteed"
                )

        modes: dict[int, tuple] = {}
        specs: dict[int, dict[str, tuple]] = defaultdict(dict)
        for i in used_insts:
            ci = canon(i)
            if ci in modes:
                continue
            table = self.schema.tables[inst_of[i].table]
            pk = table.primary_key or []
            mode: tuple = ("free",)
            if len(pk) == 1:
                root = uf.find(Cell(i, pk[0]))
                if Cell(i, pk[0]) in cells and any(p.op != "not_null" for p in cons.get(root, [])):
                    col = table.column(pk[0])
                    chooser = _Chooser(col.type, False, self.cols[(table.name, pk[0])].generator, _hash(qa.id, i))
                    v, ok = chooser.choose([p for p in cons[root] if p.op != "not_null"])
                    if not ok or v is None:
                        st.risks.append(f"no key value of {table.name} satisfies its predicates")
                    else:
                        mode = ("key", v)
            elif len(pk) > 1:
                lead = self.cols.get((table.name, pk[0]))
                rel_id = lead.generator.get("relationship") if lead else None
                if rel_id and rel_id in links[i]:
                    mode = ("group", canon(links[i][rel_id]))
            if mode == ("free",) and table.name in self.cal_seq:
                group = [j for j in used_insts if canon(j) == ci]
                cal_row = self._calendar_row(group, table.name, cells, uf, cons, st)
                if cal_row is not None:
                    mode = ("row", cal_row)
                    for j in group:
                        covered[j] |= {self.cal_seq[table.name]} | {c for (tt, c) in self.cal_part if tt == table.name}
            modes[ci] = mode
            for rel_id, ip in links[i].items():
                specs[ci]["__fk__" + rel_id] = ("fk", rel_id, canon(ip))

        # a free parent referenced by a later composite-key component takes the row the key
        # construction gives it (bridge tables such as partsupp -> supplier)
        for i in used_insts:
            pk = self.schema.tables[inst_of[i].table].primary_key or []
            if len(pk) < 2:
                continue
            lead_parent = modes.get(canon(i), ("free",))
            for col in pk[1:]:
                rel_id = self.cols[(inst_of[i].table, col)].generator.get("relationship")
                pi = links[i].get(rel_id) if rel_id else None
                if pi is None:
                    continue
                cp = canon(pi)
                if modes.get(cp) == ("free",) and not (lead_parent[0] == "group" and lead_parent[1] == cp):
                    modes[cp] = ("from_child", canon(i), pk.index(col))

        # composite foreign keys whose parent table is not in the query but whose columns join
        # anchored keys (lineitem(l_partkey, l_suppkey) joined to supplier): reference a parent
        # row whose generated key components equal those anchors instead of pinning columns
        for i in used_insts:
            t = inst_of[i].table
            for r in self.gen_rels:
                if r.child != t or len(r.child_cols) < 2 or r.id in links[i]:
                    continue
                ppk = self.schema.tables[r.parent].primary_key or []
                reqs = {}
                for cc, pc in zip(r.child_cols, r.parent_cols, strict=True):
                    cell = Cell(i, cc)
                    if cell not in cells or pc not in ppk:
                        continue
                    comp_parent = self.cols[(r.parent, pc)].generator.get("parent")
                    a = next((x for x in anchors.get(uf.find(cell), []) if inst_of[x.inst].table == comp_parent), None)
                    if a is not None:
                        reqs[ppk.index(pc)] = canon(a.inst)
                if reqs and self._is_lead_relationship(t, r):
                    # the columns are this table's own key components: its row decides them (they
                    # are not foreign key columns that fk_rows could set), so the row must sit in
                    # the key group of a parent row that references the anchors
                    covered[i] |= set(r.child_cols)
                    ci = canon(i)
                    if modes.get(ci) != ("free",):
                        continue
                    if list(reqs) == [0] and modes.get(reqs[0]) == ("free",):
                        modes[reqs[0]] = ("from_vchild", ci, r.parent)  # the anchor follows this row
                    else:
                        modes[ci] = ("vgroup", r.parent, sorted(reqs.items()))
                    continue
                if reqs:
                    specs[canon(i)]["__fk__" + r.id] = ("vfk", r.id, r.parent, sorted(reqs.items()))
                    covered[i] |= set(r.child_cols)
                    if 0 in reqs:  # unconstrained anchors of later components follow the leading row
                        for pos, a in reqs.items():
                            if pos > 0 and modes.get(a) == ("free",):
                                modes[a] = ("from_lead", reqs[0], r.parent, pos)

        # cell values per class
        for root, ms in members.items():
            an = anchors.get(root, [])
            active = [c for c in ms if c.col not in covered[c.inst]]
            if an:
                a = an[0]
                for c in active:
                    if c in an:
                        continue
                    specs[canon(c.inst)][c.col] = ("ref", canon(a.inst), a.col)
                continue
            if not active:
                continue
            # IS NOT NULL alone needs no pin: such columns are generated without nulls
            preds = [p for p in cons.get(root, []) if p.op != "not_null"]
            if preds:
                p0 = preds[0].cell
                tcol = self.schema.tables[inst_of[p0.inst].table].column(p0.col)
                gen = self.cols[(inst_of[p0.inst].table, p0.col)].generator
                nullable = all(self.schema.tables[inst_of[c.inst].table].column(c.col).nullable for c in ms)
                v, ok = _Chooser(tcol.type, nullable, gen, _hash(qa.id, root)).choose(preds)
                if not ok:
                    st.risks.append(f"predicates on {inst_of[p0.inst].table}.{p0.col} could not be satisfied together")
                    continue
                for c in active:
                    ctab = inst_of[c.inst].table
                    ctype = self.schema.tables[ctab].column(c.col).type
                    if v is None:
                        specs[canon(c.inst)][c.col] = ("null",)
                        continue
                    try:
                        cv = coerce(v, ctype)
                    except NotConst:
                        st.risks.append(f"value {v!r} does not fit {ctab}.{c.col}")
                        continue
                    specs[canon(c.inst)][c.col] = ("value", cv)
                    fk = self.fk_of.get((ctab, c.col))
                    if fk and len(fk[0].child_cols) == 1 and fk[0].parent in self.keys and isinstance(cv, int):
                        if self.keys[fk[0].parent].row_for_key(cv) is None:
                            st.risks.append(f"pinned {ctab}.{c.col} = {cv} is not a key of {fk[0].parent} at this size")
            elif len(active) > 1:
                # pure equality without predicates: every member takes the generated value of one
                # source member (a row-determined key column if present, else the first member)
                src = next(
                    (
                        c
                        for c in active
                        if self.cols[(inst_of[c.inst].table, c.col)].generator.get("kind") in _ROW_DETERMINED
                    ),
                    active[0],
                )
                for c in active:
                    if c == src:
                        continue
                    specs[canon(c.inst)][c.col] = ("ref", canon(src.inst), src.col)
                    if self.cols[(inst_of[c.inst].table, c.col)].generator.get("kind") in _ROW_DETERMINED:
                        msg = (
                            f"{inst_of[c.inst].table}.{c.col} is pinned to match "
                            f"{inst_of[src.inst].table}.{src.col}; key uniqueness not verified"
                        )
                        if msg not in st.notes:
                            st.notes.append(msg)
        self._nested_values(qa, st, inside, specs, canon, inst_of, uf, members, cons)
        self._column_comparisons(qa, st, specs, canon, inst_of)
        tables = {canon(i): inst_of[i].table for i in used_insts}
        # a table the query reads without any condition on it (SELECT a FROM t, a cross join)
        # still needs a row: any row of the table will do
        for inst in qa.instances:
            if not inst.negated and canon(inst.id) not in modes:
                modes[inst.id] = ("any",)
                tables[inst.id] = inst.table
        return modes, specs, tables

    def _nested_values(self, qa, st, inside: list[Pred], specs, canon, inst_of, uf, members, cons) -> None:
        """Pin a whole nested value satisfying the predicates on paths inside the column."""
        groups: dict[tuple[int, str], list[Pred]] = defaultdict(list)
        for p in inside:
            groups[(canon(p.cell.inst), p.cell.col)].append(p)
        for (i, col), preds in sorted(groups.items()):
            t = inst_of[i].table
            cells = sorted({p.cell for p in preds}, key=lambda c: (c.inst, c.col))
            roots = {uf.find(c) for c in cells}
            if any(len(members[r]) > 1 or any(p.op != "not_null" for p in cons.get(r, [])) for r in roots):
                st.risks.append(f"conditions on {t}.{col} and inside it are not guaranteed together")
                continue
            column = self.schema.tables[t].column(col)
            gen = self.cols[(t, col)].generator
            try:
                v = build_value(column.type, gen, False, preds, _choose, _hash(qa.id, i, col), f"{t}.{col}")
            except NestedUnsat as e:
                st.risks.append(f"nested predicates on {e}")
                continue
            specs[i][col] = ("value", v)

    def _column_comparisons(self, qa: QueryAnalysis, st: QueryStatus, specs, canon, inst_of) -> None:
        """a < b style predicates between columns: pin one side, then set the other relative to it.
        Comparisons are processed in order; when neither side is pinned yet, the left side gets a
        background value first."""

        def where(c: Cell) -> str:
            return f"{inst_of[c.inst].table}.{c.col}"

        def ctype(c: Cell) -> dict:
            return self.schema.tables[inst_of[c.inst].table].column(c.col).type

        def cur(c: Cell) -> tuple[bool, Any]:
            """(usable, value): usable is False if the cell is null or a reference."""
            spec = specs[canon(c.inst)].get(c.col)
            if spec is None:
                return True, None
            return (True, spec[1]) if spec[0] == "value" else (False, None)

        delta_of = {"lt": 1, "le": 0, "gt": -1, "ge": 0, "ne": 1}
        holds = {
            "lt": lambda x, y: x < y,
            "le": lambda x, y: x <= y,
            "gt": lambda x, y: x > y,
            "ge": lambda x, y: x >= y,
            "ne": lambda x, y: x != y,
        }
        for a, op, b in qa.col_cmps:
            ta, tb = ctype(a), ctype(b)
            step = _step(ta)
            (ok_a, va), (ok_b, vb) = cur(a), cur(b)
            if step is None or _step(tb) is None or not (ok_a and ok_b):
                st.notes.append(f"column comparison {where(a)} {op} {where(b)} is not guaranteed")
                continue
            try:
                if va is None and vb is None:
                    va = _background(self.cols[(inst_of[a.inst].table, a.col)].generator, ta, _hash(qa.id, a))
                    if va is None:
                        raise NotConst
                    specs[canon(a.inst)][a.col] = ("value", va)
                delta = step * delta_of[op]
                if vb is None:
                    specs[canon(b.inst)][b.col] = ("value", coerce(va + delta, tb))
                elif va is None:
                    specs[canon(a.inst)][a.col] = ("value", coerce(vb - delta, ta))
                elif not holds[op](va, vb):
                    st.risks.append(f"pinned values violate {where(a)} {op} {where(b)}")
            except (TypeError, NotConst):
                st.notes.append(f"column comparison {where(a)} {op} {where(b)} is not guaranteed")

    def run(self, analyses: list[QueryAnalysis]) -> list[QueryStatus]:
        statuses: list[QueryStatus] = []
        per_query = []
        free_count: dict[str, int] = defaultdict(int)
        for qa in analyses:
            st = QueryStatus(qa.id, qa.source, qa.template, qa.tables, notes=list(qa.notes))
            statuses.append(st)
            if not qa.ok:
                st.status = "unsupported"
                continue
            modes, specs, tables = self._analyze(qa, st)
            for i, m in modes.items():
                if m[0] == "free":
                    free_count[tables[i]] += 1
            per_query.append((qa, st, modes, specs, tables))

        assigned: dict[tuple[str, int], int] = {}
        used: dict[str, set[int]] = defaultdict(set)
        slot: dict[str, int] = defaultdict(int)

        def free_row(t: str) -> int:
            n = self.rows[t]
            w = max(1, free_count[t])
            k = slot[t]
            slot[t] += 1
            base = ((2 * (k % w) + 1) * n) // (2 * w)
            for d in range(min(n, 4096)):
                r = (base + d) % n
                if r not in used[t]:
                    return r
            return base % n

        for qa, st, modes, specs, tables in per_query:
            needs_child = {m[1]: tables[j] for j, m in modes.items() if m[0] == "group"}
            for i in self._dependency_order(modes):
                t = tables[i]
                m = modes[i]
                if m[0] == "any":
                    continue  # placed once every other row is (below)
                row = None
                if m[0] == "row":
                    row = m[1]
                elif m[0] == "key":
                    key = self.keys.get(t)
                    if key is not None and isinstance(m[1], int):
                        row = key.row_for_key(m[1])
                    if row is None:
                        st.risks.append(f"key {m[1]!r} of {t} cannot be placed at this size")
                elif m[0] == "group":
                    row = self._group_row(t, qa.id, assigned.get((qa.id, m[1])), i, specs, assigned, used, st)
                elif m[0] == "from_lead":
                    _, lead_inst, ptable, pos = m
                    n, nl = self.rows[ptable], self._lead_rows(ptable)
                    prow = first_child(assigned[(qa.id, lead_inst)], n, nl)
                    if prow < n:
                        row = self._component_row(ptable, prow, pos)
                elif m[0] == "from_child":
                    child, pos = m[1], m[2]
                    row = self._component_row(tables[child], assigned[(qa.id, child)], pos)
                elif m[0] == "from_vchild":
                    child, ptable = m[1], m[2]
                    crow = assigned[(qa.id, child)]
                    prow = lead_row(crow, self.rows[tables[child]], self.rows[ptable])
                    row = lead_row(prow, self.rows[ptable], self._lead_rows(ptable))
                elif m[0] == "vgroup":
                    reqs = {pos: assigned[(qa.id, a)] for pos, a in m[2]}
                    row = self._child_row_via(t, m[1], reqs, used[t], st)
                if row is None:
                    row = free_row(t)
                if i in needs_child and m[0] in ("free", "group"):
                    row = self._row_with_children(t, row, needs_child[i], m, assigned, qa.id, used[t], st)
                assigned[(qa.id, i)] = row
                used[t].add(row)

        # unconstrained tables take a row placed for another reason (the least one), else a free row
        for qa, _, modes, _, tables in per_query:
            for i in sorted(modes):
                if modes[i][0] == "any":
                    t = tables[i]
                    row = min(used[t]) if used[t] else free_row(t)
                    assigned[(qa.id, i)] = row
                    used[t].add(row)

        for qa, st, modes, specs, tables in per_query:
            for i in sorted(modes):
                t = tables[i]
                row = assigned[(qa.id, i)]
                entry = self.witness[t].setdefault(row, {"row": row, "queries": [], "cells": {}, "fk_rows": {}})
                if qa.id not in entry["queries"]:
                    entry["queries"].append(qa.id)
                st.witness_rows += 1
                for col, spec in sorted(specs.get(i, {}).items()):
                    if spec[0] == "fk":
                        prow = assigned.get((qa.id, spec[2]))
                        self._merge(entry, "fk_rows", spec[1], prow, st, t)
                        continue
                    if spec[0] == "vfk":
                        reqs = {pos: assigned[(qa.id, a)] for pos, a in spec[3]}
                        prow = self._composite_row_for(spec[2], reqs, st)
                        self._merge(entry, "fk_rows", spec[1], prow, st, t)
                        continue
                    ctype = self.schema.tables[t].column(col).type
                    if spec[0] == "value":
                        v = spec[1]
                        val = {"value": v if isinstance(v, int) and ctype["kind"] == "int" else value_text(v, ctype)}
                    elif spec[0] == "null":
                        val = {"null": True}
                    else:  # ref
                        val = {"ref": {"table": tables[spec[1]], "row": assigned[(qa.id, spec[1])], "column": spec[2]}}
                    self._merge(entry, "cells", col, val, st, t)
        self._repair_composite_keys({st.id: st for st in statuses})
        for st in statuses:
            if st.status == "unsupported":
                continue
            st.status = "at_risk" if st.risks else ("approximate" if st.notes else "guaranteed")
        return statuses

    def _row_with_children(
        self, t: str, row: int, child_table: str, mode: tuple, assigned, qid: str, used_rows: set[int], st: QueryStatus
    ) -> int:
        """Move a parent witness row to one that has rows in child_table's key groups
        (only some sales rows have returns)."""
        nc, n = self.rows[child_table], self.rows[t]
        if self._lead_rows(child_table) != n:
            return row

        def has_child(r: int) -> bool:
            return first_child(r + 1, nc, n) > first_child(r, nc, n) and first_child(r, nc, n) < nc

        if has_child(row) and row not in used_rows:
            return row
        lo, hi = 0, n
        if mode[0] == "group":  # stay inside this row's own key group
            pn, pnl = self.rows[t], self._lead_rows(t)
            p = assigned.get((qid, mode[1]))
            if p is not None:
                lo, hi = first_child(p, pn, pnl), min(pn, first_child(p + 1, pn, pnl))
        span = hi - lo
        fallback = row if has_child(row) else None
        for d in range(min(span, 1 << 16)):
            r = lo + (row - lo + d) % span
            if has_child(r):
                if r not in used_rows:
                    return r
                fallback = r if fallback is None else fallback
        if fallback is not None:
            return fallback
        st.risks.append(f"no {t} row with {child_table} rows near the witness at this size")
        return row

    def _calendar_row(self, insts: list[int], t: str, cells: set, uf: _UF, cons: dict, st: QueryStatus) -> int | None:
        """Pick the calendar row (one per day) whose date and derived parts satisfy the predicates
        of every instance sharing that row."""
        seq = self.cal_seq[t]
        date_preds: list[Pred] = []
        part_preds: list[tuple[str, str, Any]] = []
        seen_roots: set = set()
        for i in insts:
            for col in [seq] + sorted(c for (tt, c) in self.cal_part if tt == t):
                cell = Cell(i, col)
                if cell not in cells or (uf.find(cell), col) in seen_roots:
                    continue
                seen_roots.add((uf.find(cell), col))
                for p in cons.get(uf.find(cell), []):
                    if p.op == "not_null":
                        continue
                    if col == seq:
                        date_preds.append(p)
                    else:
                        part_preds.append((self.cal_part[(t, col)], p.op, p.value))
        if not date_preds and not part_preds:
            return None
        start, n = self.cal_start[t], self.rows[t]
        end = start + dt.timedelta(days=n - 1)
        chooser = _Chooser({"kind": "date"}, False, {}, 0)

        def ok(d: dt.date) -> bool:
            return (
                start <= d <= end
                and chooser.sat(d, date_preds)
                and all(_num_ok(calendar_part(d, part), op, v) for part, op, v in part_preds)
            )

        def allowed(part: str, full: list[int]) -> list[int]:
            return [x for x in full if all(_num_ok(x, op, v) for pp, op, v in part_preds if pp == part)]

        bounds = [
            p.value for p in date_preds if p.op in ("eq", "ge", "gt", "le", "lt") and isinstance(p.value, dt.date)
        ]
        bounds += [v for p in date_preds if p.op == "in" for v in p.value if isinstance(v, dt.date)]
        for b in sorted(bounds):
            for d in (b, b + dt.timedelta(days=1), b - dt.timedelta(days=1)):
                if ok(d):
                    return (d - start).days
        lo_y, hi_y = start.year, end.year
        for b in bounds:
            lo_y, hi_y = (max(lo_y, b.year), hi_y) if b >= start else (lo_y, hi_y)
        seq_years = set()
        per_year = {"month_seq": 12, "quarter_seq": 4, "week_seq": 52}
        for part, op, v in part_preds:
            if part in per_year and op in ("eq", "ge", "gt", "le", "lt", "in"):
                for x in v if isinstance(v, list) else [v]:
                    if isinstance(x, int):
                        y = (
                            1900 + x // per_year[part]
                            if part != "week_seq"
                            else (_EPOCH_1900 + dt.timedelta(weeks=x)).year
                        )
                        seq_years |= {y - 1, y, y + 1}
        if seq_years:
            lo_y = max(lo_y, min(seq_years))
        years = allowed("year", list(range(lo_y, min(hi_y, lo_y + 400) + 1))) or allowed(
            "year", list(range(start.year, end.year + 1))
        )
        months = [
            m
            for m in allowed("month", list(range(1, 13)))
            if all(_num_ok((m - 1) // 3 + 1, op, v) for pp, op, v in part_preds if pp == "quarter")
        ]
        days = allowed("day", list(range(1, 32)))
        for y in years:
            for m in months:
                for d in days:
                    try:
                        cand = dt.date(y, m, d)
                    except ValueError:
                        continue
                    if ok(cand):
                        return (cand - start).days
        st.notes.append(f"no {t} date satisfies its calendar predicates; values pinned instead")
        return None

    @staticmethod
    def _dependency_order(modes: dict[int, tuple]) -> list[int]:
        deps: dict[int, set[int]] = {}
        for i, m in modes.items():
            if m[0] in ("group", "from_child", "from_lead", "from_vchild"):
                deps[i] = {m[1]} & set(modes)
            elif m[0] == "vgroup":
                deps[i] = {a for _, a in m[2]} & set(modes)
            else:
                deps[i] = set()
        order: list[int] = []
        done: set[int] = set()
        while len(order) < len(modes):
            ready = [i for i in sorted(modes) if i not in done and deps[i] <= done]
            if not ready:  # defensive: break a dependency loop deterministically
                ready = [min(i for i in modes if i not in done)]
            for i in ready:
                order.append(i)
                done.add(i)
        return order

    def _later_sizes(self, t: str) -> list[int | None]:
        pk = self.schema.tables[t].primary_key or []
        lead_rel = self.cols[(t, pk[0])].generator.get("relationship") if pk else None
        out = []
        for col in pk[1:]:
            g = self.cols[(t, col)].generator
            if lead_rel and g.get("relationship") == lead_rel:
                out.append(0)
            else:
                out.append(self.rows[g["parent"]] if "parent" in g else None)
        return out

    def _component_row(self, t: str, row: int, pos: int) -> int:
        """Generated parent row of key component `pos` (>= 1) of row `row` of composite table t."""
        comps = composite_components(row, self.rows[t], self._lead_rows(t), self._later_sizes(t))
        return comps[pos - 1]

    def _lead_rows(self, t: str) -> int:
        """Row count of the table the leading key column references (the table itself if none)."""
        pk = self.schema.tables[t].primary_key or []
        g = self.cols[(t, pk[0])].generator if pk else {}
        return self.rows[g["parent"]] if "parent" in g else self.rows[t]

    def _group_row(
        self, t: str, qid: str, prow: int | None, inst: int, specs, assigned, used, st: QueryStatus
    ) -> int | None:
        """Row of a composite-key table inside the group of its leading parent row, also matching
        any other already-placed parent rows of the key when the construction allows it."""
        if prow is None:
            return None
        n, nl = self.rows[t], self._lead_rows(t)
        lo, hi = first_child(prow, n, nl), min(n, first_child(prow + 1, n, nl))
        if lo >= hi:
            st.risks.append(f"{t} has no rows for parent row {prow} at this size")
            return None
        spread = []  # (key position, required parent row)
        for pos, col in enumerate(self.schema.tables[t].primary_key or []):
            if pos == 0:
                continue
            rel_id = self.cols[(t, col)].generator.get("relationship")
            fk_spec = specs[inst].get("__fk__" + rel_id) if rel_id else None
            if fk_spec is not None and assigned.get((qid, fk_spec[2])) is not None:
                spread.append((pos, assigned[(qid, fk_spec[2])]))
        shared = None
        for row in range(lo, min(hi, lo + _MAX_GROUP_SEARCH)):
            if all(self._component_row(t, row, pos) == need for pos, need in spread):
                if row not in used[t]:
                    return row
                shared = row if shared is None else shared
        if shared is not None:
            return shared
        if spread:
            st.risks.append(f"composite key of {t} cannot reference all joined rows; key uniqueness at risk")
        return lo

    def _is_lead_relationship(self, t: str, r: Relationship) -> bool:
        """True if r's child columns are key components of t and the leading one comes from r."""
        pk = self.schema.tables[t].primary_key or []
        if len(pk) < 2 or not set(r.child_cols) <= set(pk):
            return False
        return self.cols[(t, pk[0])].generator.get("relationship") == r.id

    def _child_row_via(self, t: str, parent: str, reqs: dict[int, int], used_rows: set[int], st: QueryStatus) -> int:
        """A row of t (whose leading key component comes from composite table `parent`) whose
        parent row's key components reference the required rows (position -> parent row)."""
        n, nl = self.rows[t], self.rows[parent]
        pn, pnl = self.rows[parent], self._lead_rows(parent)
        p = reqs.get(0)
        if p is None or not 0 <= p < pnl:
            st.risks.append(f"no {parent} row with {t} rows references the joined rows at this size")
            return 0
        lo, hi = first_child(p, pn, pnl), min(pn, first_child(p + 1, pn, pnl))
        fallback = None
        for prow in range(lo, min(hi, lo + _MAX_GROUP_SEARCH)):
            if not all(self._component_row(parent, prow, pos) == need for pos, need in reqs.items() if pos > 0):
                continue
            for row in range(first_child(prow, n, nl), min(n, first_child(prow + 1, n, nl))):
                if row not in used_rows:
                    return row
                fallback = row if fallback is None else fallback
        if fallback is not None:
            return fallback
        st.risks.append(f"no {parent} row with {t} rows references the joined rows at this size")
        return min(first_child(lo, n, nl), n - 1)

    def _composite_row_for(self, parent: str, reqs: dict[int, int], st: QueryStatus) -> int:
        """A row of a composite-key table whose key components reference the required rows
        (position -> row of that component's parent table)."""
        n, nl = self.rows[parent], self._lead_rows(parent)
        if 0 in reqs:
            p = reqs[0]
        else:
            pos, need = min(reqs.items())
            p = need if need < nl else None  # ordinal 0 of group p references row p of that component
        if p is None or p >= nl:
            st.risks.append(f"no {parent} row references the joined rows at this size")
            return 0
        lo, hi = first_child(p, n, nl), min(n, first_child(p + 1, n, nl))
        for row in range(lo, min(hi, lo + _MAX_GROUP_SEARCH)):
            if all(self._component_row(parent, row, pos) == need for pos, need in reqs.items() if pos > 0):
                return row
        st.risks.append(f"no {parent} row references all joined rows; composite reference approximated")
        return min(lo, n - 1)

    def _repair_composite_keys(self, status_of: dict[str, QueryStatus]) -> None:
        """Keep composite primary keys unique when witness cells pin some of their components.

        A pinned component moves the row's key away from its construction, so it can repeat the
        key of another row. Each composite table has an escape component: its last component that
        is not a foreign key (an integer). Its generated values stay within [1, bound] (bound = the
        largest key group, or the row count for the leading component), so a row whose escape
        component takes bound + 1 + j (j counting up per table) has a key no other row has:
        - a witness row that pins other components but not the escape one gets an escape value;
        - a witness row that pins the escape component itself keeps its value; the generated row
          that has the same key (same group and position) gets an escape value instead.
        Anything this cannot settle is a risk for the queries that use the row."""
        for t in sorted(self.witness):
            self._repair_table_keys(t, status_of)

    def _repair_table_keys(self, t: str, status_of: dict[str, QueryStatus]) -> None:
        pk = self.schema.tables[t].primary_key or []
        rows = self.witness[t]
        pinned = [r for r in sorted(rows) if any(c in rows[r]["cells"] for c in pk)]
        if len(pk) < 2 or not pinned:
            return
        n, nl = self.rows[t], self._lead_rows(t)
        esc_col = next(
            (
                c
                for c in reversed(pk)
                if "parent" not in self.cols[(t, c)].generator and self.schema.tables[t].column(c).type["kind"] == "int"
            ),
            None,
        )
        next_escape = 1 + (n if esc_col == pk[0] else max_group(n, nl))

        def escape(row: int) -> None:
            nonlocal next_escape
            entry = rows.setdefault(row, {"row": row, "queries": [], "cells": {}, "fk_rows": {}})
            entry["cells"][esc_col] = {"value": next_escape}
            next_escape += 1

        def risk(row: int, why: str) -> None:
            msg = f"composite key of {t} at witness row {row} {why}; key uniqueness at risk"
            for q in rows[row]["queries"]:
                if q in status_of and msg not in status_of[q].risks:
                    status_of[q].risks.append(msg)

        keep = []
        for r in pinned:
            if esc_col is not None and esc_col not in rows[r]["cells"]:
                escape(r)
            else:
                keep.append(r)
        for r in keep:
            key = self._key_coords(t, r)
            if key is None:
                risk(r, "has a pinned component whose value is not known")
                continue
            other = self._row_with_key(t, key, r)
            if other is None:
                continue
            if esc_col is not None and esc_col not in rows.get(other, {}).get("cells", {}):
                escape(other)
            else:
                risk(r, f"repeats the key of row {other}")
        seen: dict[tuple, int] = {}
        for r in sorted(rows):
            key = self._key_coords(t, r)
            if key is None:
                continue
            if key in seen:
                risk(r, f"repeats the key of witness row {seen[key]}")
            else:
                seen[key] = r

    def _key_coords(self, t: str, row: int) -> tuple | None:
        pk = self.schema.tables[t].primary_key or []
        out = tuple(self._component_value(t, row, c) for c in pk)
        return None if any(x is None for x in out) else out

    def _component_value(self, t: str, row: int, col: str, depth: int = 0) -> tuple | None:
        """Final value of a key component as far as the planner knows it: ("v", value) for a
        component that is not a foreign key, ("p", parent table, parent row) for one that is,
        None if unknown (pinned values of foreign keys, other generators, nulls)."""
        cell = self.witness.get(t, {}).get(row, {}).get("cells", {}).get(col)
        if cell is not None:
            if "ref" in cell and depth < 64:
                ref = cell["ref"]
                return self._component_value(ref["table"], ref["row"], ref["column"], depth + 1)
            g = self.cols[(t, col)].generator
            v = cell.get("value")
            return ("v", v) if isinstance(v, int) and "parent" not in g else None
        g = self.cols[(t, col)].generator
        if g.get("kind") != "composite_key_component":
            return None
        n, nl = self.rows[t], self._lead_rows(t)
        pos = g["position"]
        if pos == 0:
            return ("p", g["parent"], lead_row(row, n, nl)) if "parent" in g else ("v", row + 1)
        v = composite_components(row, n, nl, self._later_sizes(t))[pos - 1]
        if "parent" in g:
            return ("p", g["parent"], v)
        pk = self.schema.tables[t].primary_key or []
        lead = self.cols[(t, pk[0])].generator
        return ("p", lead["parent"], v) if self._later_sizes(t)[pos - 1] == 0 else ("v", v)

    def _row_with_key(self, t: str, key: tuple, not_row: int) -> int | None:
        """Another row whose key is `key`, searched where the construction would put it."""
        n, nl = self.rows[t], self._lead_rows(t)
        if key[0][0] == "p":
            p = key[0][2]
            if not 0 <= p < nl:
                return None
            lo, hi = first_child(p, n, nl), min(n, first_child(p + 1, n, nl))
        else:
            lo = key[0][1] - 1
            hi = lo + 1
            if not 0 <= lo < n:
                return None
        for c in range(lo, min(hi, lo + _MAX_GROUP_SEARCH)):
            if c != not_row and self._key_coords(t, c) == key:
                return c
        return None

    def _closes_cycle(self, t: str, row: int, col: str, ref: dict) -> bool:
        """True if following refs from `ref` comes back to (t, row, col). Dropping such a ref keeps
        the equality: the cell keeps its generated value, which the other side already follows."""
        cur = (ref["table"], ref["row"], ref["column"])
        for _ in range(64):
            if cur == (t, row, col):
                return True
            nxt = self.witness.get(cur[0], {}).get(cur[1], {}).get("cells", {}).get(cur[2])
            if not nxt or "ref" not in nxt:
                return False
            cur = (nxt["ref"]["table"], nxt["ref"]["row"], nxt["ref"]["column"])
        return True

    def _merge(self, entry: dict, section: str, key: str, val: Any, st: QueryStatus, t: str) -> None:
        if section == "cells" and "ref" in val and self._closes_cycle(t, entry["row"], key, val["ref"]):
            return
        cur = entry[section].get(key)
        if cur is None:
            entry[section][key] = val
        elif cur != val:
            st.risks.append(f"witness conflict on {t} row {entry['row']} {key}")
