"""Relationship inference: DDL foreign keys, then workload joins, then name rules."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field

from . import namerules
from .model import Diagnostics, Schema
from .workload import QueryAnalysis

_PRIORITY = {"ddl": 0, "workload": 1, "name_rule": 2}


@dataclass
class Relationship:
    child: str
    child_cols: list[str]
    parent: str
    parent_cols: list[str]
    source: str  # ddl | workload | name_rule
    queries: set[str] = field(default_factory=set)
    generator: bool = True  # drives foreign-key value generation for child_cols
    note: str | None = None

    @property
    def id(self) -> str:
        return f"{self.child}({','.join(self.child_cols)})->{self.parent}({','.join(self.parent_cols)})"

    def key(self) -> tuple:
        return (self.child, tuple(self.child_cols), self.parent, tuple(self.parent_cols))


class _UnionFind:
    def __init__(self) -> None:
        self.parent: dict = {}

    def find(self, x):
        self.parent.setdefault(x, x)
        while self.parent[x] != x:
            self.parent[x] = self.parent[self.parent[x]]
            x = self.parent[x]
        return x

    def union(self, a, b) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            if rb < ra:
                ra, rb = rb, ra
            self.parent[rb] = ra

    def groups(self) -> list[list]:
        out = defaultdict(list)
        for x in self.parent:
            out[self.find(x)].append(x)
        return [sorted(v) for v in out.values() if len(v) > 1]


def _orient(
    schema: Schema, child: str, parent: str, pairs: list[tuple[str, str]]
) -> tuple[list[str], list[str]] | None:
    """If the parent-side columns cover one of the parent's keys, return (child cols, parent cols)."""
    p = schema.tables[parent]
    mapping: dict[str, str] = {}
    for c_col, p_col in pairs:
        mapping.setdefault(p_col, c_col)
    for key in p.keys():
        if all(k in mapping for k in key):
            return [mapping[k] for k in key], list(key)
    return None


def build_relationships(
    schema: Schema,
    analyses: list[QueryAnalysis],
    name_rules: bool,
    diags: Diagnostics,
    counts: dict[str, int] | None = None,
) -> tuple[list[Relationship], list[list[tuple[str, str]]]]:
    counts = counts or {}
    rels: dict[tuple, Relationship] = {}

    def add(rel: Relationship, qid: str | None = None) -> Relationship:
        existing = rels.get(rel.key())
        if existing is None:
            rels[rel.key()] = existing = rel
        if qid:
            existing.queries.add(qid)
        return existing

    # 1. declared foreign keys
    for t in schema.tables.values():
        for fk in t.foreign_keys:
            if fk.ref_table in schema.tables and fk.ref_columns and len(fk.ref_columns) == len(fk.columns):
                add(Relationship(t.name, list(fk.columns), fk.ref_table, list(fk.ref_columns), "ddl"))

    # 2. workload equi-joins
    shared = _UnionFind()
    for qa in analyses:
        by_pair: dict[tuple[str, str], list[tuple[str, str]]] = defaultdict(list)
        for ta, ca, tb, cb in qa.join_pairs:
            if (ta, ca) == (tb, cb):
                continue
            if (ta, ca) <= (tb, cb):
                by_pair[(ta, tb)].append((ca, cb))
            else:
                by_pair[(tb, ta)].append((cb, ca))
        for (ta, tb), pairs in sorted(by_pair.items()):
            pairs = sorted(set(pairs))
            fwd = _orient(schema, ta, tb, pairs)  # ta child of tb
            rev = _orient(schema, tb, ta, [(b, a) for a, b in pairs])  # tb child of ta
            chosen = None
            if fwd and rev:
                fwd_pk = schema.tables[tb].primary_key == fwd[1]
                rev_pk = schema.tables[ta].primary_key == rev[1]
                if fwd_pk and not rev_pk:
                    chosen = (ta, fwd[0], tb, fwd[1])
                elif rev_pk and not fwd_pk:
                    chosen = (tb, rev[0], ta, rev[1])
                elif ta in counts and tb in counts and counts[ta] != counts[tb]:
                    # both sides' keys are covered (returns <-> sales): the larger table is the parent
                    chosen = (ta, fwd[0], tb, fwd[1]) if counts[tb] > counts[ta] else (tb, rev[0], ta, rev[1])
            elif fwd:
                chosen = (ta, fwd[0], tb, fwd[1])
            elif rev:
                chosen = (tb, rev[0], ta, rev[1])
            if chosen is None and name_rules:
                chosen = _name_rule_join(schema, ta, tb, pairs, diags)
            if chosen is not None:
                child, ccols, parent, pcols = chosen
                if child == parent and ccols == pcols:
                    continue
                add(Relationship(child, ccols, parent, pcols, "workload"), qa.id)
                # pairs are (ta column, tb column); anything the relationship does not explain
                # is a value-sharing join
                covered = set(zip(ccols, pcols, strict=True)) if child == ta else set(zip(pcols, ccols, strict=True))
                for a, b in pairs:
                    if (a, b) not in covered:
                        shared.union((ta, a), (tb, b))
            else:
                for a, b in pairs:
                    shared.union((ta, a), (tb, b))

    # 3. name rules for remaining key-like columns
    if name_rules:
        assigned = {(r.child, c) for r in rels.values() for c in r.child_cols}
        for t in schema.tables.values():
            for col in t.columns:
                if (t.name, col.name) in assigned or t.primary_key == [col.name]:
                    continue
                if col.type["kind"] not in ("int", "string"):
                    continue
                base = namerules.key_base(col.name)
                if not base:
                    continue
                # a parent in the child's own schema comes first
                for p in sorted(schema.tables.values(), key=lambda p: p.location != t.location):
                    if p.name == t.name or not p.primary_key or len(p.primary_key) != 1:
                        continue
                    pk_col = p.column(p.primary_key[0])
                    if pk_col.type["kind"] != col.type["kind"]:
                        continue
                    if namerules.table_matches_entity(p.bare or p.name, base):
                        add(Relationship(t.name, [col.name], p.name, [pk_col.name], "name_rule"))
                        break

    ordered = sorted(rels.values(), key=lambda r: (_PRIORITY[r.source], -len(r.child_cols), -len(r.queries), r.id))
    _select_generators(ordered)
    _break_cycles(ordered, diags)
    groups = shared.groups()
    return ordered, groups


def _name_rule_join(schema: Schema, ta: str, tb: str, pairs: list[tuple[str, str]], diags: Diagnostics):
    """Join on columns that are not declared keys: accept a side whose column names its table."""
    if len(pairs) != 1:
        return None
    ca, cb = pairs[0]
    for child, ccol, parent, pcol in ((ta, ca, tb, cb), (tb, cb, ta, ca)):
        p = schema.tables[parent]
        base = namerules.key_base(pcol)
        name_says_key = pcol.lower() == "id" or (base is not None and namerules.table_matches_entity(parent, base))
        if name_says_key and not p.primary_key:
            p.primary_key, p.primary_key_source = [pcol], "inferred"
            p.column(pcol).nullable = False
            diags.info(
                "relationships.inferred_pk",
                f"{parent}.{pcol} inferred as primary key from workload join with {child}.{ccol}",
            )
            return child, [ccol], parent, [pcol]
    return None


def _select_generators(ordered: list[Relationship]) -> None:
    # A single-column relationship is implied by a multi-column one when the matching parent
    # column itself references the same table: lineitem(l_partkey) -> part is implied by
    # lineitem(l_partkey, l_suppkey) -> partsupp because partsupp(ps_partkey) -> part.
    for r1 in ordered:
        if len(r1.child_cols) < 2:
            continue
        for cc, pc in zip(r1.child_cols, r1.parent_cols, strict=True):
            for r3 in ordered:
                if r3.child != r1.parent or r3.child_cols != [pc]:
                    continue
                for r2 in ordered:
                    if (
                        r2 is not r1
                        and r2.child == r1.child
                        and r2.child_cols == [cc]
                        and r2.parent == r3.parent
                        and r2.parent_cols == r3.parent_cols
                    ):
                        r2.generator = False
                        r2.note = f"implied by {r1.id}"
    taken: dict[tuple[str, str], Relationship] = {}
    for r in ordered:
        if not r.generator:
            continue
        clash = [taken[(r.child, c)] for c in r.child_cols if (r.child, c) in taken]
        if clash:
            r.generator = False
            r.note = f"values implied by {clash[0].id}"
            continue
        for c in r.child_cols:
            taken[(r.child, c)] = r


def _break_cycles(ordered: list[Relationship], diags: Diagnostics) -> None:
    while True:
        edges: dict[str, list[Relationship]] = defaultdict(list)
        for r in ordered:
            if r.generator and r.child != r.parent:
                edges[r.child].append(r)
        cycle = _find_cycle(edges)
        if not cycle:
            return
        weakest = max(cycle, key=lambda r: (_PRIORITY[r.source], -len(r.queries), r.id))
        weakest.generator = False
        weakest.note = "disabled to break a relationship cycle"
        diags.warn("relationships.cycle", f"cycle broken by disabling {weakest.id}", cycle=[r.id for r in cycle])


def _find_cycle(edges: dict[str, list[Relationship]]) -> list[Relationship] | None:
    state: dict[str, int] = {}
    stack: list[Relationship] = []

    def dfs(node: str) -> list[Relationship] | None:
        state[node] = 1
        for r in edges.get(node, []):
            nxt = r.parent
            if state.get(nxt) == 1:
                idx = next((i for i, s in enumerate(stack) if s.child == nxt), 0)
                return stack[idx:] + [r]
            if state.get(nxt) is None:
                stack.append(r)
                found = dfs(nxt)
                if found:
                    return found
                stack.pop()
        state[node] = 2
        return None

    for n in sorted(edges):
        if state.get(n) is None:
            found = dfs(n)
            if found:
                return found
    return None


def topo_order(schema: Schema, rels: list[Relationship]) -> list[str]:
    """Tables with parents before children (generator relationships only), DDL order as tiebreak."""
    parents: dict[str, set[str]] = {t: set() for t in schema.tables}
    for r in rels:
        if r.generator and r.child != r.parent:
            parents[r.child].add(r.parent)
    order: list[str] = []
    done: set[str] = set()
    names = list(schema.tables)
    while len(order) < len(names):
        progressed = False
        for t in names:
            if t not in done and parents[t] <= done:
                order.append(t)
                done.add(t)
                progressed = True
        if not progressed:  # should not happen after cycle breaking
            order.extend(t for t in names if t not in done)
            break
    return order
