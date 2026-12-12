"""Supported engines. Each module implements engines.base.Engine."""

from __future__ import annotations

from importlib import import_module

from .base import Engine

ENGINES = ("duckdb", "snowflake", "databricks", "starburst-galaxy", "trino", "spark", "clickhouse")
_IMPLEMENTED = {"duckdb": ("duckdb", "DuckDB")}


def get_engine(name: str) -> Engine:
    if name not in ENGINES:
        raise ValueError(f"unknown engine {name!r}; supported: {', '.join(ENGINES)}")
    if name not in _IMPLEMENTED:
        raise NotImplementedError(f"engine {name!r} is not implemented yet")
    module, cls = _IMPLEMENTED[name]
    return getattr(import_module(f".{module}", __name__), cls)()
