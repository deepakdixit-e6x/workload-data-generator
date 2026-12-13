"""Canonical CSV rendering (the sizing unit) and exact width arithmetic.

Every value's size is the byte length of its canonical rendering. These rules are
part of the generation version: changing them changes planned row counts.
"""

from __future__ import annotations

import datetime as dt
import math
from fractions import Fraction
from typing import Any

from ..generate.reference import json_string

CANONICAL_CSV = {
    "delimiter": "|",
    "line_terminator": "\\n",
    "header": False,
    "null": "",
    "quote": '"',
    "quote_when": "field is empty (an empty string, not null) or contains delimiter, quote, CR or LF",
    "integer": "base-10, leading '-' for negatives",
    "decimal": "plain notation with exactly `scale` fractional digits",
    "float": "shortest round-trip representation",
    "boolean": "true|false",
    "date": "YYYY-MM-DD",
    "timestamp": "YYYY-MM-DD HH:MM:SS[.ffffff], UTC for zoned types",
    "time": "HH:MM:SS[.ffffff]",
    "binary": "lowercase hex",
    "uuid": "8-4-4-4-12 lowercase hex",
    "complex": "compact JSON",
}

# Fixed expected widths for kinds whose rendering width does not depend on the domain.
FIXED_WIDTH = {
    "date": Fraction(10),
    "timestamp": Fraction(19),  # default generators emit whole seconds
    "time": Fraction(8),
    "uuid": Fraction(36),
    "bool": Fraction(9, 2),  # true/false equally likely by default
}
# Estimated (not exact) widths; the spec calls for a deterministic pilot instead.
FLOAT_WIDTH_ESTIMATE = Fraction(12)


def _digits_total(a: int, b: int) -> int:
    """Sum of decimal digit counts of all integers in [a, b], 0 <= a <= b."""
    total = 0
    d = 1
    lo = 0
    while lo <= b:
        hi = 10**d - 1
        s, e = max(a, lo), min(b, hi)
        if s <= e:
            total += (e - s + 1) * d
        lo = hi + 1
        d += 1
    return total


def avg_int_width(lo: int, hi: int) -> Fraction:
    """Exact mean rendered width of integers uniform on [lo, hi]."""
    if lo > hi:
        raise ValueError("empty range")
    n = hi - lo + 1
    total = 0
    if hi >= 0:
        total += _digits_total(max(lo, 0), hi)
    if lo < 0:
        a, b = max(1, -min(hi, -1)), -lo  # magnitudes of negatives
        total += _digits_total(a, b) + (b - a + 1)  # '-' sign
    return Fraction(total, n)


def int_width(v: int) -> int:
    return len(str(v))


def json_text(value: Any, t: dict[str, Any]) -> str:
    """Canonical JSON text of a value (generator semantics 6.1). Lists are Python lists, maps
    lists of (key, value) pairs, structs lists of field values in declaration order."""
    if value is None:
        return "null"
    k = t["kind"]
    if k == "list":
        return "[" + ",".join(json_text(e, t["element"]) for e in value) + "]"
    if k == "map":
        return "{" + ",".join(json_string(text(a, t["key"])) + ":" + json_text(b, t["value"]) for a, b in value) + "}"
    if k == "struct":
        parts = (
            json_string(f["name"]) + ":" + json_text(x, f["type"]) for f, x in zip(t["fields"], value, strict=True)
        )
        return "{" + ",".join(parts) + "}"
    s = text(value, t)
    return s if k in ("int", "decimal", "float", "bool") else json_string(s)


def text(value: Any, t: dict[str, Any]) -> str:
    """Canonical text of a non-null value, before CSV quoting (what plan.json stores for values)."""
    k = t["kind"]
    if k in ("list", "map", "struct") and not isinstance(value, str):
        return json_text(value, t)
    if k == "int":
        return str(int(value))
    if k == "decimal":
        scale = t["scale"]
        unscaled = round(Fraction(value) * 10**scale)
        q, r = divmod(abs(unscaled), 10**scale)
        sign = "-" if unscaled < 0 else ""
        return sign + str(q) + ("." + str(r).zfill(scale) if scale else "")
    if k == "float":
        return repr(float(value))
    if k == "bool":
        return "true" if value else "false"
    if k == "date":
        return value.isoformat()
    if k == "timestamp":
        if isinstance(value, dt.datetime):
            out = value.strftime("%Y-%m-%d %H:%M:%S")
            return out + (f".{value.microsecond:06d}" if value.microsecond else "")
        return value.isoformat() + " 00:00:00"
    if k == "time":
        return value.isoformat()
    if k == "binary":
        return bytes(value).hex()
    return str(value)


def csv_field(s: str) -> str:
    """A canonical text as a CSV field: quoted when empty (an empty field is null) or when it
    contains the delimiter, a quote, CR or LF; quotes inside are doubled."""
    if s == "" or any(ch in s for ch in '|"\r\n'):
        return '"' + s.replace('"', '""') + '"'
    return s


def render(value: Any, t: dict[str, Any]) -> str:
    """CSV field of a value. None renders as the empty field."""
    if value is None:
        return ""
    return csv_field(text(value, t))


def width(value: Any, t: dict[str, Any]) -> int:
    return len(render(value, t).encode("utf-8"))


def ceil_div(a: int, b: int) -> int:
    return -(-a // b)


def iroot(n: int, k: int) -> int:
    """floor(n ** (1/k)) for n >= 0, exact."""
    if n < 0:
        raise ValueError("negative")
    if k == 1 or n < 2:
        return n
    if k == 2:
        return math.isqrt(n)
    x = 1 << ((n.bit_length() + k - 1) // k)  # upper bound
    while True:
        y = ((k - 1) * x + n // x ** (k - 1)) // k
        if y >= x:
            break
        x = y
    while x**k > n:
        x -= 1
    while (x + 1) ** k <= n:
        x += 1
    return x


def frac_str(f: Fraction | int) -> str:
    f = Fraction(f)
    return str(f.numerator) if f.denominator == 1 else f"{f.numerator}/{f.denominator}"
