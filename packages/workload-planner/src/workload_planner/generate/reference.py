"""Reference generator: docs/design/generator-semantics.md in plain Python.

The one Python implementation of the generation semantics. Verification uses it for the witness
rows; the Rust engine is checked against it. It favors clarity over speed: use it for single
cells, row ranges and small tables.

    g = ReferenceGenerator(plan)          # a Plan, or plan.json as a dict
    g.value("orders", 17, "o_orderdate")  # typed value, or None for null
    g.text("orders", 17, "o_orderdate")   # canonical text, or None
    g.rows("orders", 1000, 1010)          # tuples of typed values
    g.csv("orders", 1000, 1010)           # canonical CSV bytes of those rows
    g.chunk_csv("orders", 3)              # canonical CSV bytes of chunk 3
"""

from __future__ import annotations

import datetime as dt
import hashlib
import math
import re
import struct
import uuid
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction
from typing import Any

from workload_models.plan import Plan

from ..plan.keys import IntKey, composite_components, lead_row

M64 = (1 << 64) - 1
GAMMA = 0x9E3779B97F4A7C15
ALNUM = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
_EPOCH_1900 = dt.date(1900, 1, 1)


class GenerationError(ValueError):
    """The plan asks for something generation cannot do (e.g. a key_unsupported column)."""


# ---- primitives (section 2) ---------------------------------------------------------------------
def mix(z: int) -> int:
    z &= M64
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & M64
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & M64
    return z ^ (z >> 31)


def sm(z: int) -> int:
    return mix(z + GAMMA)


def _enc(s: str) -> bytes:
    b = s.encode("utf-8")
    return len(b).to_bytes(8, "little") + b


def stream_key(*parts: str) -> int:
    h = hashlib.sha256(_enc("wdg-gen/1") + b"".join(_enc(p) for p in parts)).digest()
    return int.from_bytes(h[:8], "little")


def draw(k: int, row: int, i: int) -> int:
    return sm(sm(k ^ sm(row)) + i)


def bounded(n: int, k: int, row: int, i: int) -> int:
    """An integer in [0, n), 1 <= n <= 2^128 (two draws when n > 2^64)."""
    if n <= 0 or n > 1 << 128:
        raise GenerationError(f"cannot draw from {n} values")
    if n <= 1 << 64:
        return (draw(k, row, i) * n) >> 64
    x = (draw(k, row, i) << 64) | draw(k, row, i + 1)
    return (x * n) >> 128


def chance(p: Fraction, k: int, row: int, i: int) -> bool:
    if p <= 0:
        return False
    return bounded(p.denominator, k, row, i) < p.numerator


class FkChoice:
    """Parent row choice of one foreign key relationship (section 4.2): uniform, or tiers of a
    seeded rank permutation."""

    def __init__(self, k_parent: int, k_hot: int, n: int, distribution: Any):
        self.k, self.n = k_parent, n
        self.live: list[tuple[int, int]] = []  # (B_(i-1), B_i) of the live tiers
        self.thresholds: list[int] = []
        self.d = 1
        if distribution == "uniform" or distribution is None:
            return
        if n > 2**63:
            raise GenerationError(f"skewed foreign key with {n} parent rows (at most 2^63)")
        bounds, cum, lo = [], Fraction(0), 0
        tiers = distribution["tiers"]
        for i, t in enumerate(tiers):
            cum += Fraction(t["parents"])
            hi = n if i == len(tiers) - 1 else min(n, -((-cum.numerator * n) // cum.denominator))
            bounds.append((lo, hi, Fraction(t["share"])))
            lo = hi
        live = [(a, b, sh) for a, b, sh in bounds if b > a and sh > 0]
        if not live:
            return
        total = sum(sh for _, _, sh in live)
        ws = [sh / total for _, _, sh in live]
        self.d = math.lcm(*(w.denominator for w in ws))
        acc = Fraction(0)
        for (a, b, _), w in zip(live, ws, strict=True):
            acc += w
            self.live.append((a, b))
            self.thresholds.append(int(acc * self.d))
        self.a, self.b = rank_permutation(k_hot, n)

    def parent_row(self, row: int) -> int:
        if not self.live:
            return bounded(self.n, self.k, row, 0)
        u = bounded(self.d, self.k, row, 0)
        j = next(j for j, t in enumerate(self.thresholds) if u < t)
        lo, hi = self.live[j]
        rank = lo + bounded(hi - lo, self.k, row, 2)  # draws 0 and 1 may go to the tier choice
        return (self.a * rank + self.b) % self.n


def rank_permutation(k_hot: int, n: int) -> tuple[int, int]:
    """The affine permutation rank -> (a * rank + b) mod n of a skewed foreign key (4.2)."""
    if n <= 1:
        return 1, 0
    a = 1 + draw(k_hot, 0, 0) % (n - 1)
    while math.gcd(a, n) != 1:
        a = 1 if a == n - 1 else a + 1
    return a, draw(k_hot, 0, 1) % n


def tier_bounds(n: int, parents: list[Fraction]) -> list[int]:
    """B_1 .. B_k of 4.2: tier i holds the ranks B_(i-1) .. B_i - 1."""
    out, cum = [], Fraction(0)
    for i, f in enumerate(parents):
        cum += f
        out.append(n if i == len(parents) - 1 else min(n, -((-cum.numerator * n) // cum.denominator)))
    return out


class TierOf:
    """The tier of a parent row under a skewed foreign key (4.6, by_tier): its hot rank's tier."""

    def __init__(self, k_hot: int, n: int, parents: list[Fraction]):
        a, self.b = rank_permutation(k_hot, n)
        self.n = n
        self.a_inv = pow(a, -1, n) if n > 1 else 0
        self.bounds = tier_bounds(n, parents)

    def tier(self, row: int) -> int:
        rank = ((row - self.b) % self.n) * self.a_inv % self.n if self.n > 1 else 0
        return next(i for i, hi in enumerate(self.bounds) if rank < hi)


def string_at(kl: int, kv: int, row: int, lo: int, hi: int) -> str:
    n = lo + bounded(hi - lo + 1, kl, row, 0)
    out: list[str] = []
    j = 0
    while len(out) < n:
        x = draw(kv, row, j)
        for _ in range(10):
            if len(out) >= n:
                break
            y = x * 62
            out.append(ALNUM[y >> 64])
            x = y & M64
        j += 1
    return "".join(out)


# ---- column types and canonical text (section 6) ------------------------------------------------
@dataclass(frozen=True)
class ColType:
    kind: str  # int, decimal, float, bool, date, time, timestamp, uuid, binary, string, complex
    bits: int = 64
    scale: int = 0


def col_type(label: str) -> ColType:
    m = re.fullmatch(r"(u?)int(8|16|32|64)", label)
    if m:
        return ColType("int", int(m.group(2)))
    if label in ("float32", "float64"):
        return ColType("float", int(label[5:]))
    m = re.fullmatch(r"decimal\((\d+),(\d+)\)", label)
    if m:
        return ColType("decimal", scale=int(m.group(2)))
    if label in ("bool", "date", "time", "uuid"):
        return ColType(label)
    if label in ("timestamp", "timestamptz"):
        return ColType("timestamp")
    if label.startswith("binary"):
        return ColType("binary")
    if label == "string" or label.startswith(("char(", "varchar(")):
        return ColType("string")
    return ColType("complex")


def _f32(v: float) -> float:
    return struct.unpack("<f", struct.pack("<f", v))[0]


def _from_parts(neg: bool, ds: str, e: int) -> str:
    """Python repr layout of the digits ds of d.ddd x 10^e."""
    ds = ds.rstrip("0") or "0"
    sign = "-" if neg else ""
    if -4 <= e < 16:
        if e >= 0:
            ip, fp = ds[: e + 1].ljust(e + 1, "0"), ds[e + 1 :]
        else:
            ip, fp = "0", "0" * (-e - 1) + ds
        return f"{sign}{ip}.{fp or '0'}"
    m = ds[0] + ("." + ds[1:] if len(ds) > 1 else "")
    return f"{sign}{m}e{'-' if e < 0 else '+'}{abs(e):02d}"


def _f32_bits(v: float) -> int:
    return struct.unpack("<I", struct.pack("<f", v))[0]


def _f32_from_bits(b: int) -> float:
    return struct.unpack("<f", struct.pack("<I", b))[0]


def float32_text(v: float) -> str:
    """Shortest decimal that reads back as the same binary32 (the closest one if several, the one
    with an even last digit on a tie), in the layout of Python's repr."""
    v = _f32(v)
    if v == 0:
        return "-0.0" if math.copysign(1, v) < 0 else "0.0"
    neg, a = v < 0, abs(v)
    b = _f32_bits(a)
    x = Fraction(a)
    up = Fraction(_f32_from_bits(b + 1)) if b + 1 < 0x7F800000 else x + (x - Fraction(_f32_from_bits(b - 1)))
    down = Fraction(_f32_from_bits(b - 1)) if b > 0 else Fraction(0)
    lo_mid, hi_mid = (x + down) / 2, (x + up) / 2
    even = b % 2 == 0

    def reads_back(y: Fraction) -> bool:
        return lo_mid < y < hi_mid or (even and (y == lo_mid or y == hi_mid))

    e = len(str(x.numerator // x.denominator)) - 1 if x >= 1 else -1
    while Fraction(10) ** e > x:
        e -= 1
    while Fraction(10) ** (e + 1) <= x:
        e += 1
    for p in range(1, 18):
        unit = Fraction(10) ** (e - p + 1)
        q = math.floor(x / unit)
        cands = [c for c in (q, q + 1) if c > 0 and reads_back(c * unit)]
        if cands:
            c = min(cands, key=lambda c: (abs(c * unit - x), c % 2))  # closest; on a tie the even one
            cs = str(c)
            return _from_parts(neg, cs, e - p + len(cs))
    return repr(v)


def text_of(v: Any, t: ColType) -> str:
    """Canonical text of a non-null typed value."""
    k = t.kind
    if k == "int":
        return str(v)
    if k == "decimal":
        unscaled = round(Fraction(v) * 10**t.scale)
        q, r = divmod(abs(unscaled), 10**t.scale)
        return ("-" if unscaled < 0 else "") + str(q) + ("." + str(r).zfill(t.scale) if t.scale else "")
    if k == "float":
        return float32_text(v) if t.bits == 32 else repr(float(v))
    if k == "bool":
        return "true" if v else "false"
    if k == "date":
        return f"{v.year:04d}-{v.month:02d}-{v.day:02d}"
    if k == "timestamp":
        out = f"{v.year:04d}-{v.month:02d}-{v.day:02d} {v.hour:02d}:{v.minute:02d}:{v.second:02d}"
        return out + (f".{v.microsecond:06d}" if v.microsecond else "")
    if k == "time":
        return f"{v.hour:02d}:{v.minute:02d}:{v.second:02d}" + (f".{v.microsecond:06d}" if v.microsecond else "")
    if k == "uuid":
        return str(v)
    if k == "binary":
        return bytes(v).hex()
    return str(v)


def csv_field(s: str | None) -> str:
    if s is None:
        return ""
    if s == "" or any(ch in s for ch in '|"\r\n'):
        return '"' + s.replace('"', '""') + '"'
    return s


def json_string(s: str) -> str:
    """A JSON string: '"' and '\\' escaped with a backslash, U+0000..U+001F as \\u00xx, nothing else."""
    out = ['"']
    for ch in s:
        if ch in '"\\':
            out.append("\\" + ch)
        elif ord(ch) < 0x20:
            out.append(f"\\u{ord(ch):04x}")
        else:
            out.append(ch)
    out.append('"')
    return "".join(out)


_JSON_NUMBER = ("int", "decimal", "float", "bool")


def parse_text(v: Any, t: ColType) -> Any:
    """A value as plan.json writes it (witness cells, mixture entries) as a typed value."""
    k = t.kind
    if k == "int":
        return int(v)
    s = str(v)
    if k == "decimal":
        return Decimal(s)
    if k == "float":
        return _f32(float(s)) if t.bits == 32 else float(s)
    if k == "bool":
        return s == "true"
    if k == "date":
        return dt.date.fromisoformat(s)
    if k == "timestamp":
        return dt.datetime.fromisoformat(s)
    if k == "time":
        return dt.time.fromisoformat(s)
    if k == "uuid":
        return uuid.UUID(s)
    if k == "binary":
        return bytes.fromhex(s)
    return s


def _decimal(units: int, scale: int) -> Decimal:
    return Decimal(units).scaleb(-scale)


def calendar_part(d: dt.date, part: str) -> int:
    if part == "year":
        return d.year
    if part == "month":
        return d.month
    if part == "day":
        return d.day
    if part == "quarter":
        return (d.month - 1) // 3 + 1
    if part == "day_of_week":
        return d.isoweekday() % 7  # 0 = Sunday
    if part == "month_seq":
        return (d.year - 1900) * 12 + d.month - 1
    if part == "quarter_seq":
        return (d.year - 1900) * 4 + (d.month - 1) // 3
    if part == "week_seq":
        return (d - _EPOCH_1900).days // 7 + 1
    raise GenerationError(f"unknown calendar part {part}")


# ---- nested values (section 4.7) -----------------------------------------------------------------
NESTED = ("list", "map", "struct")


class _Node:
    """A node of a nested value: the column itself (empty path), a list element, a map key or
    value, a struct field. Its streams are key(seed, table, column, *path, purpose)."""

    def __init__(self, seed: str, table: str, column: str, path: tuple[str, ...], node: dict[str, Any]):
        self.name = column
        self.type = col_type(node["type"])
        self.null_fraction = Fraction(node.get("null_fraction", 0))
        self.gen = g = node["generator"]

        def k(purpose: str) -> int:
            return stream_key(seed, table, column, *path, purpose)

        self.k_null, self.k_len, self.k_val = k("null"), k("length"), k("value")
        self.k_dlen, self.k_dval = k("distinct_length"), k("distinct_value")
        self.k_choice, self.k_fill = k("choice"), k("fill")
        if g["kind"] == "mixture":
            _mixture_setup(self)
        self.children: list[_Node] = []
        self.field_names: list[str] = []
        if g["kind"] == "list":
            self.children = [_Node(seed, table, column, (*path, "element"), g["element"])]
        elif g["kind"] == "map":
            self.children = [
                _Node(seed, table, column, (*path, "map_key"), g["key"]),
                _Node(seed, table, column, (*path, "map_value"), g["value"]),
            ]
        elif g["kind"] == "struct":
            self.field_names = [f["name"] for f in g["fields"]]
            self.children = [_Node(seed, table, column, (*path, "field", f["name"]), f) for f in g["fields"]]


def _cumulative(ws: list[Fraction]) -> tuple[int, list[int]]:
    """Weights as running sums over their least common denominator (4.6)."""
    d = math.lcm(*(w.denominator for w in ws)) if ws else 1
    acc, cum = Fraction(0), []
    for w in ws:
        acc += w
        cum.append(int(acc * d))
    return d, cum


def _mixture_setup(c: _Col | _Node) -> None:
    """Cumulative weights over their least common denominator, and the entries' typed values."""
    c.mix_d, c.mix_cum = _cumulative([Fraction(e["weight"]) for e in c.gen["entries"]])
    c.tier_of, c.tier_mix = None, []
    c.entry_values = [parse_text(e["value"], c.type) if "value" in e else None for e in c.gen["entries"]]


def child_position(p: int, j: int) -> int:
    """Position of the j-th element (or map entry) of a list or map at position p."""
    return (sm(p) + j) & M64


# ---- the generator ------------------------------------------------------------------------------
class _Col:
    def __init__(self, seed: str, table: str, c: dict[str, Any]):
        self.name = c["name"]
        self.type = col_type(c["type"])
        self.null_fraction = Fraction(c["null_fraction"])
        self.gen = c["generator"]
        self.k_null = stream_key(seed, table, self.name, "null")
        self.k_choice = stream_key(seed, table, self.name, "choice")
        self.k_len = stream_key(seed, table, self.name, "length")
        self.k_val = stream_key(seed, table, self.name, "value")
        self.k_fill = stream_key(seed, table, self.name, "fill")
        self.k_dlen = stream_key(seed, table, self.name, "distinct_length")
        self.k_dval = stream_key(seed, table, self.name, "distinct_value")
        if self.gen["kind"] == "mixture":
            _mixture_setup(self)
        if self.gen["kind"] in NESTED:
            self.node = _Node(seed, table, self.name, (), {"type": c["type"], "generator": self.gen})
        if self.gen["kind"] == "key_unsupported":
            raise GenerationError(f"{table}.{self.name}: no key construction for type {self.gen['type']}")


class ReferenceGenerator:
    def __init__(self, plan: Plan | Mapping[str, Any]):
        p = plan.model_dump(mode="json", by_alias=True, exclude_unset=True) if isinstance(plan, Plan) else plan
        seed = str(p["seed"])
        self.plan = p
        self.tables = {t["name"]: t for t in p["tables"]}
        self.n_rows = {n: int(t["rows"]) for n, t in self.tables.items()}
        self.cols = {n: {c["name"]: _Col(seed, n, c) for c in t["columns"]} for n, t in self.tables.items()}
        self.order = {n: [c["name"] for c in t["columns"]] for n, t in self.tables.items()}
        self.witness = {t: {int(w["row"]): w for w in ws} for t, ws in p["witnesses"].items()}
        self.int_keys: dict[str, IntKey] = {}
        self.fk: dict[tuple[str, str], FkChoice] = {}
        self.fk_dist: dict[tuple[str, str], Any] = {}
        for n, cols in self.cols.items():
            for c in cols.values():
                g = c.gen
                if g["kind"] == "key_int":
                    self.int_keys[n] = IntKey(self.n_rows[n], [int(v) for v in g["literals"]])
                if g["kind"] == "foreign_key":
                    rel = g["relationship"]
                    choice = FkChoice(
                        stream_key(seed, n, rel, "parent"),
                        stream_key(seed, n, rel, "hot"),
                        self.n_rows[g["parent"]],
                        g.get("distribution", "uniform"),
                    )
                    if (n, rel) in self.fk and self.fk_dist[(n, rel)] != g.get("distribution", "uniform"):
                        raise GenerationError(f"columns of relationship {rel} have different distributions")
                    self.fk[(n, rel)], self.fk_dist[(n, rel)] = choice, g.get("distribution", "uniform")
        for n, cols in self.cols.items():  # by_tier mixtures (4.6): the tiers of a child's foreign key
            for c in cols.values():
                bt = c.gen.get("by_tier") if c.gen["kind"] == "mixture" else None
                if bt is None:
                    continue
                dist = self.fk_dist.get((bt["table"], bt["relationship"]))
                if not isinstance(dist, Mapping) or dist.get("kind") != "tiers":
                    raise GenerationError(f"{n}.{c.name}: by_tier needs a skewed foreign key {bt['relationship']}")
                parents = [Fraction(t["parents"]) for t in dist["tiers"]]
                c.tier_of = TierOf(stream_key(seed, bt["table"], bt["relationship"], "hot"), self.n_rows[n], parents)
                c.tier_mix = [_cumulative([Fraction(w) for w in row]) for row in bt["weights"]]
        self._cache: dict[tuple[str, int, str], Any] = {}
        self.touched: dict[str, set[int]] = {}  # rows of other tables read while computing values

    # ---- public API ----
    def value(self, table: str, row: int, column: str) -> Any:
        """Final value of a cell (section 3): typed, or None for null."""
        if not 0 <= row < self.n_rows[table]:
            raise IndexError(f"{table} has {self.n_rows[table]} rows, not row {row}")
        key = (table, row, column)
        if key in self._cache:
            return self._cache[key]
        c = self.cols[table][column]
        w = self.witness.get(table, {}).get(row)
        cell = w["cells"].get(column) if w else None
        if cell is not None:
            v = self._pinned(cell, c)
        elif w is None and c.null_fraction > 0 and chance(c.null_fraction, c.k_null, row, 0):
            v = None
        else:
            v = self._generated(table, row, c, c.gen, w)
        if len(self._cache) > 1 << 20:
            self._cache.clear()
        self._cache[key] = v
        return v

    def text(self, table: str, row: int, column: str) -> str | None:
        v = self.value(table, row, column)
        return None if v is None else text_of(v, self.cols[table][column].type)

    def rows(self, table: str, start: int, end: int) -> Iterator[tuple[Any, ...]]:
        """Rows [start, end) as tuples in column order; earlier rows are not generated."""
        cols = self.order[table]
        for r in range(start, min(end, self.n_rows[table])):
            yield tuple(self.value(table, r, c) for c in cols)

    def csv(self, table: str, start: int, end: int) -> bytes:
        cols = self.order[table]
        lines = []
        for r in range(start, min(end, self.n_rows[table])):
            lines.append("|".join(csv_field(self.text(table, r, c)) for c in cols) + "\n")
        return "".join(lines).encode("utf-8")

    def chunk_range(self, table: str, k: int) -> tuple[int, int]:
        per = int(self.tables[table]["chunks"]["rows_per_chunk"])
        return k * per, min(self.n_rows[table], (k + 1) * per)

    def chunk_csv(self, table: str, k: int) -> bytes:
        return self.csv(table, *self.chunk_range(table, k))

    # ---- internals ----
    def _final(self, table: str, row: int, column: str) -> Any:
        self.touched.setdefault(table, set()).add(row)
        return self.value(table, row, column)

    def _pinned(self, cell: dict[str, Any], c: _Col) -> Any:
        if "null" in cell:
            return None
        if "ref" in cell:
            r = cell["ref"]
            return self._final(r["table"], int(r["row"]), r["column"])
        return parse_text(cell["value"], c.type)

    def _generated(self, t: str, row: int, c: _Col, g: dict[str, Any], w: dict | None) -> Any:
        k = g["kind"]
        if k == "key_int":
            return self.int_keys[t].key(row)
        if k == "key_string":
            return str(row + 1).zfill(int(g["width"]))
        if k == "key_uuid":
            lo = sm(c.k_val ^ sm(row))
            return uuid.UUID(int=(sm(lo ^ c.k_val) << 64) | lo)
        if k == "key_from_parent":
            return self._final(g["parent"], row, g["parent_column"])
        if k == "composite_key_component":
            return self._composite(t, row, g)
        if k == "foreign_key":
            rel = g["relationship"]
            prow = (w or {}).get("fk_rows", {}).get(rel)
            if prow is None:
                prow = self.fk[(t, rel)].parent_row(row)
            return self._final(g["parent"], int(prow), g["parent_column"])
        if k == "calendar_sequence":
            return dt.date.fromisoformat(g["start"]) + dt.timedelta(days=row)
        if k == "calendar_part":
            d = self._calendar_source(t, row, g["source"])
            return None if d is None else calendar_part(d, g["part"])
        if k in NESTED:
            return self._json(c.node, self._nested(c.node, row))
        if k == "mixture":
            return self._mixture(row, c, g)
        return self._base(row, c, g)

    def _mixture(self, row: int, c: _Col | _Node, g: dict[str, Any]) -> Any:
        """4.6: an entry by its cumulative weight, else the background (row: a row or a position).
        With by_tier, the weights of the row's tier."""
        d, cum = (c.mix_d, c.mix_cum) if getattr(c, "tier_of", None) is None else c.tier_mix[c.tier_of.tier(row)]
        u = bounded(d, c.k_choice, row, 0)
        for j, cut in enumerate(cum):
            if u < cut:
                e = g["entries"][j]
                if "value" in e:
                    return c.entry_values[j]
                return self._pattern(e["pattern"], row, c, g["background"])
        return self._base(row, c, g["background"])

    def _calendar_source(self, t: str, row: int, source: str) -> dt.date | None:
        w = self.witness.get(t, {}).get(row)
        cell = w["cells"].get(source) if w else None
        if cell is not None:
            return self._pinned(cell, self.cols[t][source])
        sc = self.cols[t][source]
        return self._generated(t, row, sc, sc.gen, w)

    def _pattern(self, pattern: str, row: int, c: _Col | _Node, bg: dict[str, Any]) -> str:
        out, used_pct, j = [], False, 0
        for ch in pattern:
            if ch == "%":
                if not used_pct:
                    v = self._base(row, c, bg)
                    out.append(text_of(v, c.type) if v is not None else "")
                    used_pct = True
            elif ch == "_":
                out.append(ALNUM[bounded(62, c.k_fill, row, j)])
                j += 1
            else:
                out.append(ch)
        return "".join(out)

    def _composite(self, t: str, row: int, g: dict[str, Any]) -> Any:
        pk = self.tables[t]["primary_key"]["columns"]
        lead = self.cols[t][pk[0]].gen
        n = self.n_rows[t]
        n_lead = self.n_rows[lead["parent"]] if "parent" in lead else n
        pos = int(g["position"])
        if pos == 0:
            if "parent" in g:
                return self._final(g["parent"], lead_row(row, n, n_lead), g["parent_column"])
            return row + 1
        sizes: list[int | None] = []
        for col in pk[1:]:
            cg = self.cols[t][col].gen
            if lead.get("relationship") and cg.get("relationship") == lead["relationship"]:
                sizes.append(0)
            else:
                sizes.append(self.n_rows[cg["parent"]] if "parent" in cg else None)
        v = composite_components(row, n, n_lead, sizes)[pos - 1]
        if "parent" in g:
            return self._final(g["parent"], v, g["parent_column"])
        return v

    def _base(self, row: int, c: _Col | _Node, g: dict[str, Any]) -> Any:
        k = g["kind"]
        kv = c.k_val
        if "distinct" in g:
            return self._distinct(row, c, g)
        if k == "uniform_int":
            lo, hi = int(g["min"]), int(g["max"])
            return lo + bounded(hi - lo + 1, kv, row, 0)
        if k == "uniform_decimal":
            s = int(g["scale"])
            lo, hi = Fraction(g["min"]), Fraction(g["max"])
            units = int((hi - lo) * 10**s)
            return _decimal(int(lo * 10**s) + bounded(units + 1, kv, row, 0), s)
        if k == "uniform_float":
            t = (draw(kv, row, 0) >> 11) * 2.0**-53
            lo, hi = float(int(g["min"])), float(int(g["max"]))
            v = (hi - lo) * t + lo
            return _f32(v) if c.type.kind == "float" and c.type.bits == 32 else v
        if k == "uniform_date":
            lo, hi = dt.date.fromisoformat(g["min"]), dt.date.fromisoformat(g["max"])
            return lo + dt.timedelta(days=bounded((hi - lo).days + 1, kv, row, 0))
        if k == "uniform_timestamp":
            lo, hi = dt.datetime.fromisoformat(g["min"]), dt.datetime.fromisoformat(g["max"])
            span = (hi - lo) // dt.timedelta(seconds=1)
            return lo + dt.timedelta(seconds=bounded(span + 1, kv, row, 0))
        if k == "uniform_time":
            lo, hi = _secs(g["min"]), _secs(g["max"])
            s = lo + bounded(hi - lo + 1, kv, row, 0)
            return dt.time(s // 3600, s // 60 % 60, s % 60)
        if k == "bool":
            return chance(Fraction(g["p_true"]), kv, row, 0)
        if k == "uuid":
            return uuid.UUID(int=(draw(kv, row, 0) << 64) | draw(kv, row, 1))
        if k == "string":
            return string_at(c.k_len, kv, row, int(g["length"]["min"]), int(g["length"]["max"]))
        if k == "binary":
            lo, hi = int(g["length"]["min"]), int(g["length"]["max"])
            n = lo + bounded(hi - lo + 1, c.k_len, row, 0)
            raw = b"".join(draw(kv, row, j).to_bytes(8, "little") for j in range((n + 7) // 8))
            return raw[:n]
        if k == "default_complex":
            return "[]" if g["type"] == "list" else "{}"
        raise GenerationError(f"{c.name}: generator {k} has no value construction")

    def _node_value(self, n: _Node, p: int) -> Any:
        """A node's value at position p: None for null (its own null decision), else as _nested."""
        if n.null_fraction > 0 and chance(n.null_fraction, n.k_null, p, 0):
            return None
        if n.gen["kind"] in NESTED:
            return self._nested(n, p)
        return self._mixture(p, n, n.gen) if n.gen["kind"] == "mixture" else self._base(p, n, n.gen)

    def _nested(self, n: _Node, p: int) -> Any:
        """A list as a list of values, a map as (key, value) pairs, a struct as its fields' values."""
        g = n.gen
        k = g["kind"]
        if k == "struct":
            return [self._node_value(f, p) for f in n.children]
        lo, hi = int(g["length"]["min"]), int(g["length"]["max"])
        size = lo + bounded(hi - lo + 1, n.k_len, p, 0)
        if k == "list":
            return [self._node_value(n.children[0], child_position(p, j)) for j in range(size)]
        kn, vn = n.children
        entries, seen = [], set()
        for j in range(size):
            q = child_position(p, j)
            key = self._node_value(kn, q)
            text = text_of(key, kn.type)  # map keys are never nested and never null
            if text in seen:
                continue
            seen.add(text)
            entries.append((key, self._node_value(vn, q)))
        return entries

    def _json(self, n: _Node, v: Any) -> str:
        """Canonical JSON text of a node's value (section 6)."""
        if v is None:
            return "null"
        k = n.gen["kind"]
        if k == "list":
            return "[" + ",".join(self._json(n.children[0], e) for e in v) + "]"
        if k == "map":
            kn, vn = n.children
            return "{" + ",".join(json_string(text_of(a, kn.type)) + ":" + self._json(vn, b) for a, b in v) + "}"
        if k == "struct":
            parts = (
                json_string(name) + ":" + self._json(f, x)
                for name, f, x in zip(n.field_names, n.children, v, strict=True)
            )
            return "{" + ",".join(parts) + "}"
        text = text_of(v, n.type)
        return text if n.type.kind in _JSON_NUMBER else json_string(text)

    def _distinct(self, row: int, c: _Col | _Node, g: dict[str, Any]) -> Any:
        n = int(g["distinct"])
        i = bounded(n, c.k_val, row, 0)
        k = g["kind"]
        if k == "string":
            return string_at(c.k_dlen, c.k_dval, i, int(g["length"]["min"]), int(g["length"]["max"]))

        def step(span: int) -> int:
            return i % (span + 1) if n > span else (i * span) // max(1, n - 1)

        if k == "uniform_int":
            lo, hi = int(g["min"]), int(g["max"])
            return lo + step(hi - lo)
        if k == "uniform_decimal":
            s = int(g["scale"])
            lo, hi = Fraction(g["min"]), Fraction(g["max"])
            return _decimal(int(lo * 10**s) + step(int((hi - lo) * 10**s)), s)
        if k == "uniform_date":
            lo, hi = dt.date.fromisoformat(g["min"]), dt.date.fromisoformat(g["max"])
            return lo + dt.timedelta(days=step((hi - lo).days))
        if k == "uniform_timestamp":
            lo, hi = dt.datetime.fromisoformat(g["min"]), dt.datetime.fromisoformat(g["max"])
            return lo + dt.timedelta(seconds=step((hi - lo) // dt.timedelta(seconds=1)))
        raise GenerationError(f"{c.name}: distinct is not defined for {k}")


def _secs(hms: str) -> int:
    h, m, s = (int(x) for x in hms.split(":"))
    return h * 3600 + m * 60 + s
