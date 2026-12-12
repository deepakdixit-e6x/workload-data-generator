"""Opt-in, versioned rules that read meaning from table and column names.

Used only when enabled (default on). Every rule that fires is recorded in the plan.
"""

from __future__ import annotations

import re

NAME_RULES_VERSION = "names/0.1"

CALENDAR_TABLE = re.compile(r"^(dim_?)?(date|time|calendar|day)s?(_?dim|_d)?$")
FIXED_TABLE = re.compile(r"^(dim_?)?(region|nation|country|countrie|currenc(y|ie)|continent)s?(_?dim)?$")
FACT_TABLE = re.compile(r"^(fct|fact)_|_(fact|facts|fct)$")
KEY_SUFFIX = re.compile(r"^(?P<base>.+?)_?(key|id|sk|code)$")

# (pattern on column name, semantic, min length, max length) for string columns
STRING_SEMANTICS: list[tuple[re.Pattern[str], str, int, int]] = [
    (re.compile(r"e_?mail"), "email", 12, 32),
    (re.compile(r"phone|mobile|fax"), "phone", 10, 15),
    (re.compile(r"url|uri$|referer|referrer|href"), "url", 20, 100),
    (re.compile(r"zip|postal|postcode"), "postal_code", 5, 10),
    (re.compile(r"(^|_)ip(_|$)|ip_?addr"), "ipv4", 7, 15),
    (re.compile(r"(first|last|full|user|customer|cust)_?name"), "person_name", 4, 20),
    (re.compile(r"city"), "city", 4, 16),
    (re.compile(r"street|address"), "street_address", 10, 40),
    (re.compile(r"comment|desc|note|remark|title"), "text", 10, 120),
    (re.compile(r"name$"), "name", 4, 25),
]

# Calendar date-part columns: (pattern, derived function). Sequences count from 1900-01-01.
CALENDAR_PARTS: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"(^|_)month_seq$"), "month_seq"),
    (re.compile(r"(^|_)week_seq$"), "week_seq"),
    (re.compile(r"(^|_)quarter_seq$"), "quarter_seq"),
    (re.compile(r"(^|_)(year|yr)$"), "year"),
    (re.compile(r"(^|_)(moy|month|mon)$"), "month"),
    (re.compile(r"(^|_)(dom|dayofmonth|day_of_month)$"), "day"),
    (re.compile(r"(^|_)(qoy|quarter)$"), "quarter"),
    (re.compile(r"(^|_)(dow|weekday|day_of_week)$"), "day_of_week"),
]


def string_semantic(column: str) -> tuple[str, int, int] | None:
    name = column.lower()
    for pattern, semantic, lo, hi in STRING_SEMANTICS:
        if pattern.search(name):
            return semantic, lo, hi
    return None


def calendar_part(column: str) -> str | None:
    name = column.lower()
    for pattern, fn in CALENDAR_PARTS:
        if pattern.search(name):
            return fn
    return None


def strip_table_prefix(column: str) -> str:
    """'c_nationkey' -> 'nationkey', 'ss_item_sk' -> 'item_sk'; leaves other names alone."""
    m = re.match(r"^[a-z]{1,4}_(.+)$", column.lower())
    return m.group(1) if m else column.lower()


def key_base(column: str) -> str | None:
    """Entity named by a key-like column: 'customer_id' -> 'customer', 'c_nationkey' -> 'nation'."""
    for candidate in (column.lower(), strip_table_prefix(column)):
        m = KEY_SUFFIX.match(candidate)
        if m and m.group("base") and m.group("base") not in ("", "_"):
            return m.group("base").rstrip("_")
    return None


def table_matches_entity(table: str, entity: str) -> bool:
    t = table.lower()
    for prefix in ("dim_", "d_", "tbl_"):
        if t.startswith(prefix):
            t = t[len(prefix) :]
    for suffix in ("_dim", "_d"):
        if t.endswith(suffix):
            t = t[: -len(suffix)]
    return t in (entity, entity + "s", entity + "es") or (entity.endswith("y") and t == entity[:-1] + "ies")
