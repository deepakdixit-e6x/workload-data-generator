"""Witness values of nested columns: a whole list, map or struct value that satisfies every
predicate a query puts on paths inside the column (info.age > 30, tags[0] = 'a',
array_contains(scores, 5), attrs['k'] = 3, size(tags) >= 2).

The value is pinned as the column's canonical JSON text, so both generators write it as it is.
Parts of the value no predicate constrains take a value of their node's generator domain (lists
and maps their shortest length), never null: a predicate elsewhere in the row may read them.
"""

from __future__ import annotations

import datetime as dt
import hashlib
from collections.abc import Callable
from dataclasses import replace
from fractions import Fraction
from typing import Any

from ..analyze.workload import Pred
from ..normalize.constfold import NULL, NotConst, coerce
from .canonical import text as value_text

# choose(type, nullable, generator, predicates, hash) -> (value, satisfied): picks a non-nested value
Choose = Callable[[dict[str, Any], bool, dict[str, Any], list[Pred], int], tuple[Any, bool]]

_NESTED = ("list", "map", "struct")
_SIZE_SEARCH = 64  # list and map lengths tried above the least length the predicates need
_KEY_SEARCH = 256  # attempts at a new map key


class NestedUnsat(Exception):
    """No value of the column satisfies its nested predicates (or they are not modeled)."""


def _h(h: int, *parts: Any) -> int:
    return int(hashlib.sha256("|".join(map(str, (h, *parts))).encode()).hexdigest()[:12], 16)


def _size_ok(n: int, preds: list[tuple[str, int]]) -> bool:
    cmp = {
        "eq": lambda a, b: a == b,
        "ne": lambda a, b: a != b,
        "lt": lambda a, b: a < b,
        "le": lambda a, b: a <= b,
        "gt": lambda a, b: a > b,
        "ge": lambda a, b: a >= b,
    }
    return all(cmp[op](n, x) for op, x in preds)


def _default(t: dict[str, Any]) -> Any:
    """A value of a non-nested type for kinds the chooser has no background value for."""
    k = t["kind"]
    if k in ("int", "decimal", "float"):
        return 0
    if k == "bool":
        return False
    if k == "date":
        return dt.date(2000, 1, 1)
    if k == "timestamp":
        return dt.datetime(2000, 1, 1)
    if k == "time":
        return dt.time(0, 0)
    if k == "uuid":
        return "00000000-0000-4000-8000-000000000000"
    if k == "binary":
        return b""
    return "w"


def _length(node_gen: dict[str, Any], t: dict[str, Any], need: int, sizes: list[tuple[str, int]], what: str) -> int:
    """Length of a list or map: at least `need`, satisfying the size predicates."""
    if "size" in t:  # fixed-size array
        n = t["size"]
        if n < need or not _size_ok(n, sizes):
            raise NestedUnsat(f"{what}: fixed size {n} does not fit the predicates")
        return n
    start = need if (need or sizes) else node_gen["length"]["min"]
    for n in range(start, start + _SIZE_SEARCH + 1):
        if _size_ok(n, sizes):
            return n
    raise NestedUnsat(f"{what}: no length satisfies {sizes}")


def _node_nullable(node: dict[str, Any]) -> bool:
    return Fraction(node.get("null_fraction", 0)) > 0


def _strip(p: Pred) -> Pred:
    return replace(p, path=p.path[1:])


def build_value(
    t: dict[str, Any], gen: dict[str, Any], nullable: bool, preds: list[Pred], choose: Choose, h: int, what: str = ""
) -> Any:
    """A value of type `t` (generator `gen`) satisfying `preds`, whose paths start at this value.
    Lists are Python lists, maps lists of (key, value) pairs, structs lists in field order."""
    here = [p for p in preds if not p.path and p.op != "present"]
    deeper = [p for p in preds if p.path]
    if t["kind"] not in _NESTED:
        if deeper:
            raise NestedUnsat(f"{what}: path into a value that is not nested")
        g = gen["background"] if gen.get("kind") == "mixture" else gen
        v, ok = choose(t, nullable, g, here, h)
        if not ok:
            raise NestedUnsat(f"{what}: predicates cannot be satisfied together")
        if v is None:
            if any(p.op == "is_null" for p in here):
                return None
            v = _default(t)
        try:
            cv = coerce(v, t) if t["kind"] not in ("time", "uuid", "binary") else v
        except NotConst as e:
            raise NestedUnsat(f"{what}: {e}") from e
        if cv is NULL:
            raise NestedUnsat(f"{what}: no value")
        return cv
    ops = {p.op for p in here}
    if "is_null" in ops:
        if deeper or ops != {"is_null"} or not nullable:
            raise NestedUnsat(f"{what}: IS NULL with other conditions")
        return None
    if ops - {"not_null", "size"}:
        raise NestedUnsat(f"{what}: {', '.join(sorted(ops - {'not_null', 'size'}))} on a whole nested value")
    sizes = [p.value for p in here if p.op == "size"]
    k = t["kind"]
    if k == "struct":
        if sizes:
            raise NestedUnsat(f"{what}: size of a struct")
        names = {f["name"] for f in t["fields"]}
        stray = sorted({str(p.path[0]) for p in deeper if p.path[0][0] != "field" or p.path[0][1] not in names})
        if stray:
            raise NestedUnsat(f"{what}: unknown steps {stray}")
        out = []
        for f, node in zip(t["fields"], gen["fields"], strict=True):
            sub = [_strip(p) for p in deeper if p.path[0] == ("field", f["name"])]
            fw = f"{what}.{f['name']}"
            out.append(
                build_value(f["type"], node["generator"], _node_nullable(node), sub, choose, _h(h, f["name"]), fw)
            )
        return out
    if k == "list":
        elem, enode = t["element"], gen["element"]
        idx: dict[int, list[Pred]] = {}
        ends: dict[int, list[Pred]] = {}  # k: the k-th element from the end
        anys: dict[Any, list[Pred]] = {}
        every: list[Pred] = []  # every element (NOT array_contains, forall, NOT exists)
        for p in deeper:
            s = p.path[0]
            if s[0] == "index":
                idx.setdefault(s[1], []).append(_strip(p))
            elif s[0] == "index_end":
                ends.setdefault(s[1], []).append(_strip(p))
            elif s[0] == "any":
                anys.setdefault(s[1], []).append(_strip(p))
            elif s[0] in ("every", "all"):
                every.append(_strip(p))
            else:
                raise NestedUnsat(f"{what}: step {s} into a list")
        need = max(max(idx) + 1 if idx else 0, max(ends) if ends else 0, len(idx) + len(anys))
        if idx and ends:  # positions from the end after the fixed ones: they are other elements
            need = max(need, max(idx) + 1 + max(ends))
        while True:  # the least length whose positions leave a free element for each "any" group
            n = _length(gen, t, need, sizes, what)
            slots: dict[int, list[Pred]] = {i: list(ps) for i, ps in idx.items()}
            for k, ps in ends.items():
                slots.setdefault(n - k, []).extend(ps)
            free = [i for i in range(n) if i not in slots]
            if len(free) >= len(anys):
                break
            if "size" in t or need > n + _SIZE_SEARCH:
                raise NestedUnsat(f"{what}: no length leaves room for every element condition")
            need = n + 1
        for i, g in zip(free, sorted(anys, key=str), strict=False):
            slots[i] = anys[g]
        en = _node_nullable(enode)
        return [
            build_value(
                elem, enode["generator"], en, slots.get(i, []) + every, choose, _h(h, "element", i), f"{what}[{i}]"
            )
            for i in range(n)
        ]
    # map
    kt, knode, vt, vnode = t["key"], gen["key"], t["value"], gen["value"]
    keyed: dict[str, tuple[Any, list[Pred]]] = {}
    absent: set[str] = set()  # keys the map must not have (NOT map_contains_key)
    anys: dict[Any, list[Pred]] = {}  # some entry's value (map_contains_value, FLATTEN of a map)
    for p in deeper:
        s = p.path[0]
        if s[0] == "absent":
            absent.add(value_text(s[1], kt))
            continue
        if s[0] == "any":
            anys.setdefault(s[1], []).append(_strip(p))
            continue
        if s[0] != "key":
            raise NestedUnsat(f"{what}: step {s} into a map")
        kt_text = value_text(s[1], kt)
        keyed.setdefault(kt_text, (s[1], []))[1].append(_strip(p))
    if absent & set(keyed):
        raise NestedUnsat(f"{what}: a key that must be both present and absent")
    n = _length(gen, t, len(keyed) + len(anys), sizes, what)
    keys = [v for v, _ in keyed.values()]
    seen = set(keyed) | absent
    attempt = 0
    while len(keys) < n:
        if attempt >= _KEY_SEARCH:
            raise NestedUnsat(f"{what}: not enough distinct map keys")
        kv = build_value(kt, knode["generator"], False, [], choose, _h(h, "key", attempt), f"{what} key")
        attempt += 1
        kt_text = value_text(kv, kt)
        if kt_text not in seen:
            seen.add(kt_text)
            keys.append(kv)
    vn = _node_nullable(vnode)
    fresh = dict(zip(range(len(keyed), n), sorted(anys, key=str), strict=False))  # new keys for "any" groups
    out = []
    for i, kv in enumerate(keys):
        sub = anys[fresh[i]] if i in fresh else keyed.get(value_text(kv, kt), (kv, []))[1]
        out.append((kv, build_value(vt, vnode["generator"], vn, sub, choose, _h(h, "value", i), f"{what}[{kv!r}]")))
    return out
