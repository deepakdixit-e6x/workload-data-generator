"""Evaluate constant SQL expressions (literals, casts, date +/- interval, arithmetic)."""

from __future__ import annotations

import calendar
import datetime as dt
import re
from fractions import Fraction
from typing import Any

from sqlglot import exp


class NotConst(Exception):
    pass


class _Null:
    def __repr__(self) -> str:
        return "NULL"


NULL = _Null()

_UNITS = {
    "DAY": "day",
    "DAYS": "day",
    "D": "day",
    "WEEK": "week",
    "WEEKS": "week",
    "MONTH": "month",
    "MONTHS": "month",
    "MON": "month",
    "YEAR": "year",
    "YEARS": "year",
    "QUARTER": "quarter",
    "QUARTERS": "quarter",
    "HOUR": "hour",
    "HOURS": "hour",
    "MINUTE": "minute",
    "MINUTES": "minute",
    "SECOND": "second",
    "SECONDS": "second",
}


def _number(text: str) -> int | Fraction:
    f = Fraction(text)
    if f.denominator == 1 and not re.search(r"[.eE]", text):
        return int(f)
    return f


def parse_date(v: Any) -> dt.date:
    if isinstance(v, dt.datetime):
        return v.date()
    if isinstance(v, dt.date):
        return v
    if isinstance(v, str):
        return dt.date.fromisoformat(v.strip()[:10])
    raise NotConst(f"not a date: {v!r}")


def parse_timestamp(v: Any) -> dt.datetime:
    if isinstance(v, dt.datetime):
        return v.replace(tzinfo=None)
    if isinstance(v, dt.date):
        return dt.datetime(v.year, v.month, v.day)
    if isinstance(v, str):
        return dt.datetime.fromisoformat(v.strip().replace("T", " ")).replace(tzinfo=None)
    raise NotConst(f"not a timestamp: {v!r}")


def _interval(e: exp.Interval) -> tuple[int, str]:
    raw = evaluate(e.this)
    unit = e.args.get("unit")
    unit_name = unit.name.upper() if unit is not None else None
    if unit_name is None and isinstance(raw, str):
        parts = raw.split()
        if len(parts) == 2:
            raw, unit_name = parts[0], parts[1].upper()
    try:
        n = int(Fraction(str(raw)))
    except (ValueError, ZeroDivisionError) as err:
        raise NotConst(f"interval amount {raw!r}") from err
    if unit_name not in _UNITS:
        raise NotConst(f"interval unit {unit_name}")
    return n, _UNITS[unit_name]


def _add_months(d: dt.date, months: int) -> dt.date:
    y, m = divmod(d.month - 1 + months, 12)
    year, month = d.year + y, m + 1
    day = min(d.day, calendar.monthrange(year, month)[1])
    if isinstance(d, dt.datetime):
        return d.replace(year=year, month=month, day=day)
    return dt.date(year, month, day)


def shift(d: dt.date, n: int, unit: str) -> dt.date:
    if unit == "day":
        return d + dt.timedelta(days=n)
    if unit == "week":
        return d + dt.timedelta(weeks=n)
    if unit == "month":
        return _add_months(d, n)
    if unit == "quarter":
        return _add_months(d, 3 * n)
    if unit == "year":
        return _add_months(d, 12 * n)
    if isinstance(d, dt.datetime):
        return d + dt.timedelta(**{unit + "s": n})
    raise NotConst(f"cannot add {unit} to a date")


def evaluate(e: exp.Expression) -> Any:
    """Return a Python value for a constant expression or raise NotConst."""
    if isinstance(e, exp.Paren):
        return evaluate(e.this)
    if isinstance(e, exp.Literal):
        return e.this if e.is_string else _number(e.this)
    if isinstance(e, exp.Boolean):
        return bool(e.this)
    if isinstance(e, exp.Null):
        return NULL
    if isinstance(e, exp.Neg):
        v = evaluate(e.this)
        if isinstance(v, (int, Fraction)):
            return -v
        raise NotConst("negation of non-number")
    if isinstance(e, (exp.Cast, exp.TryCast)):
        v = evaluate(e.this)
        to = e.to.this.name
        try:
            if to in ("DATE", "DATE32"):
                return parse_date(v)
            if to.startswith("TIMESTAMP") or to.startswith("DATETIME"):
                return parse_timestamp(v)
            if to in ("INT", "BIGINT", "SMALLINT", "TINYINT", "UINT", "UBIGINT"):
                return int(Fraction(str(v)))
            if to in ("DECIMAL", "NUMERIC", "DOUBLE", "FLOAT", "REAL", "NUMBER"):
                return Fraction(str(v))
            if to in ("VARCHAR", "CHAR", "TEXT", "NVARCHAR", "STRING"):
                return v if isinstance(v, str) else str(v)
        except (ValueError, ZeroDivisionError) as err:
            raise NotConst(str(err)) from err
        raise NotConst(f"cast to {to}")
    if isinstance(e, (exp.Add, exp.Sub)):
        sign = 1 if isinstance(e, exp.Add) else -1
        left, right = e.this, e.expression
        if isinstance(right, exp.Interval):
            n, unit = _interval(right)
            return shift(_dateish(evaluate(left)), sign * n, unit)
        if isinstance(left, exp.Interval) and sign == 1:
            n, unit = _interval(left)
            return shift(_dateish(evaluate(right)), n, unit)
        lv, rv = evaluate(left), evaluate(right)
        if isinstance(lv, dt.date) and isinstance(rv, int):
            return lv + dt.timedelta(days=sign * rv)
        if isinstance(lv, (int, Fraction)) and isinstance(rv, (int, Fraction)):
            return lv + sign * rv
        raise NotConst("unsupported addition")
    if isinstance(e, (exp.DateAdd, exp.DateSub)):
        sign = 1 if isinstance(e, exp.DateAdd) else -1
        base = _dateish(evaluate(e.this))
        n = int(Fraction(str(evaluate(e.expression))))
        unit = e.args.get("unit")
        unit_name = _UNITS.get(unit.name.upper() if unit is not None else "DAY")
        if unit_name is None:
            raise NotConst("date_add unit")
        return shift(base, sign * n, unit_name)
    if isinstance(e, (exp.Mul, exp.Div)):
        lv, rv = evaluate(e.this), evaluate(e.expression)
        if not all(isinstance(v, (int, Fraction)) for v in (lv, rv)):
            raise NotConst("arithmetic on non-numbers")
        if isinstance(e, exp.Mul):
            return lv * rv
        if rv == 0:
            raise NotConst("division by zero")
        q = Fraction(lv) / Fraction(rv)
        return int(q) if q.denominator == 1 else q
    raise NotConst(type(e).__name__)


def _dateish(v: Any) -> dt.date:
    if isinstance(v, dt.date):
        return v
    if isinstance(v, str):
        return parse_timestamp(v) if len(v.strip()) > 10 else parse_date(v)
    raise NotConst(f"not a date: {v!r}")


def coerce(value: Any, t: dict[str, Any]) -> Any:
    """Convert a literal to the column's canonical type; raise NotConst if impossible."""
    if value is NULL:
        return NULL
    k = t["kind"]
    try:
        if k == "int":
            if isinstance(value, bool):
                return int(value)
            f = Fraction(str(value)) if isinstance(value, str) else Fraction(value)
            if f.denominator != 1:
                raise NotConst(f"non-integer literal {value!r} for integer column")
            return int(f)
        if k in ("decimal", "float"):
            if isinstance(value, (dt.date,)):
                raise NotConst("date literal for numeric column")
            return Fraction(str(value)) if isinstance(value, str) else Fraction(value)
        if k == "date":
            return parse_date(value)
        if k == "timestamp":
            return parse_timestamp(value)
        if k == "bool":
            if isinstance(value, str):
                return value.strip().lower() in ("true", "t", "1", "yes")
            return bool(value)
        if k == "string":
            if isinstance(value, Fraction):
                return str(float(value))
            return value if isinstance(value, str) else str(value)
    except (ValueError, TypeError, ZeroDivisionError) as err:
        raise NotConst(str(err)) from err
    raise NotConst(f"literals for {k} columns are not supported")
