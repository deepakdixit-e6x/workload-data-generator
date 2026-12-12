"""Table classification: fact, dimension, fixed or calendar, with the reasons recorded."""

from __future__ import annotations

from dataclasses import dataclass, field
from fractions import Fraction

from . import namerules
from .model import Schema
from .relationships import Relationship

ALPHA = {"fact": Fraction(1), "dimension": Fraction(1, 2), "fixed": Fraction(0), "calendar": Fraction(0)}
FIXED_ROW_THRESHOLD = 1000
FACT_SHARE_THRESHOLD = Fraction(1, 10)  # a middle table this large relative to the biggest is a fact


@dataclass
class Classification:
    cls: str
    alpha: Fraction
    reasons: list[str] = field(default_factory=list)
    ambiguous: bool = False


def classify_tables(
    schema: Schema,
    rels: list[Relationship],
    usage: set[tuple[str, str, str]],
    counts: dict[str, int],
    fixed_counts: set[str],
    overrides: dict[str, dict],
    name_rules: bool,
) -> dict[str, Classification]:
    parents: dict[str, set[str]] = {t: set() for t in schema.tables}
    children: dict[str, set[str]] = {t: set() for t in schema.tables}
    identifying: dict[str, set[str]] = {t: set() for t in schema.tables}  # parent -> children whose PK holds the FK
    extending: dict[str, set[str]] = {t: set() for t in schema.tables}  # parent -> children keyed by the FK
    fk_cols: dict[str, set[str]] = {t: set() for t in schema.tables}
    for r in rels:
        fk_cols[r.child] |= set(r.child_cols)
    for r in rels:
        if r.child == r.parent:
            continue
        parents[r.child].add(r.parent)
        children[r.parent].add(r.child)
        pk = schema.tables[r.child].primary_key or []
        rest = set(pk) - set(r.child_cols)
        # header/line-item pattern: the FK leads the child's key and the rest of the key is not
        # itself a foreign key (a bridge table such as partsupp is not a line-item table)
        if (
            set(r.child_cols) <= set(pk)
            and rest
            and pk[: len(r.child_cols)] == r.child_cols
            and not any(c in fk_cols[r.child] for c in rest)
        ):
            identifying[r.parent].add(r.child)
        if pk and set(pk) == set(r.child_cols):
            extending[r.parent].add(r.child)  # child row extends one parent row (returns -> sales)
    measures = {t for t, _, u in usage if u == "aggregated"}
    max_count = max(counts.values()) if counts else 0

    out: dict[str, Classification] = {}

    def decide(t: str) -> Classification | None:
        bare = schema.tables[t].bare or t  # name rules read the table's own name, not its schema
        o = overrides.get(t, {})
        if "class" in o:
            cls = o["class"]
            return Classification(cls, Fraction(o.get("alpha", ALPHA[cls])), ["override"])
        if t in fixed_counts:
            return Classification("fixed", ALPHA["fixed"], [f"fixed row count {counts[t]} supplied"])
        if name_rules and namerules.CALENDAR_TABLE.match(bare):
            return Classification("calendar", ALPHA["calendar"], ["name rule: calendar table"])
        if t in counts and counts[t] < FIXED_ROW_THRESHOLD:
            return Classification("fixed", ALPHA["fixed"], [f"reference row count {counts[t]} < {FIXED_ROW_THRESHOLD}"])
        p, c = parents[t], children[t]
        if not p and not c:
            if len(schema.tables) == 1:
                return Classification("fact", ALPHA["fact"], ["only table in the schema"])
            if name_rules and namerules.FACT_TABLE.search(bare):
                return Classification("fact", ALPHA["fact"], ["no relationships; name rule: fact table"])
            if t in measures:
                return Classification(
                    "fact", ALPHA["fact"], ["no relationships; workload aggregates its columns"], True
                )
            if t in counts and max_count and Fraction(counts[t], max_count) >= FACT_SHARE_THRESHOLD:
                return Classification("fact", ALPHA["fact"], ["no relationships; large reference row count"], True)
            return Classification(
                "dimension", ALPHA["dimension"], ["no relationships and no aggregated measures"], True
            )
        if p and not c:
            return Classification("fact", ALPHA["fact"], [f"references {len(p)} table(s), referenced by none"])
        if c and not p:
            if name_rules and namerules.FIXED_TABLE.match(bare) and t not in counts:
                return Classification("fixed", ALPHA["fixed"], ["referenced only; name rule: fixed lookup table"])
            return Classification(
                "dimension", ALPHA["dimension"], [f"referenced by {len(c)} table(s), references none"]
            )
        return None  # middle table: depends on children

    pending = []
    for t in schema.tables:
        d = decide(t)
        if d is None:
            pending.append(t)
        else:
            out[t] = d
    # middle tables: resolve children first; iterate to a fixpoint in DDL order
    for _ in range(len(pending) + 1):
        still = []
        for t in pending:
            kids = children[t]
            if any(k not in out for k in kids):
                still.append(t)
                continue
            fact_kids = sorted(k for k in identifying[t] if out[k].cls == "fact")
            if fact_kids:
                out[t] = Classification(
                    "fact",
                    ALPHA["fact"],
                    [f"header of fact {fact_kids[0]} (its key is part of {fact_kids[0]}'s primary key)"],
                )
            elif t in counts and max_count and Fraction(counts[t], max_count) >= FACT_SHARE_THRESHOLD:
                out[t] = Classification(
                    "fact",
                    ALPHA["fact"],
                    [f"reference rows {counts[t]} >= {FACT_SHARE_THRESHOLD} of the largest table"],
                )
            elif ext := sorted(k for k in extending[t] if out[k].cls == "fact"):
                # each row of the fact extends one row of t (web_returns keyed by its web_sales row)
                out[t] = Classification(
                    "fact", ALPHA["fact"], [f"fact {ext[0]} is keyed by its foreign key to this table"]
                )
            else:
                out[t] = Classification(
                    "dimension",
                    ALPHA["dimension"],
                    [f"references {len(parents[t])} and is referenced by {len(kids)} table(s)"],
                )
        if len(still) == len(pending):
            for t in still:  # remaining cycles through middle tables
                out[t] = Classification("dimension", ALPHA["dimension"], ["middle table in a cycle"], True)
            break
        pending = still
        if not pending:
            break
    for t, o in overrides.items():
        if t in out and "alpha" in o and "class" not in o:
            out[t].alpha = Fraction(o["alpha"])
            out[t].reasons.append("alpha override")
    return {t: out[t] for t in schema.tables}
