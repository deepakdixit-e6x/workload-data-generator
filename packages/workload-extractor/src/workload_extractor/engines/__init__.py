"""Supported engines. Engine `my-engine` lives in module `my_engine`, which sets ENGINE to its
engines.base.Engine subclass; an engine without a module is not implemented yet."""

from __future__ import annotations

from importlib import import_module

from .base import Engine

ENGINES = ("duckdb", "snowflake", "databricks", "starburst-galaxy", "trino", "spark", "clickhouse")


def _module(name: str) -> str:
    return f"{__name__}.{name.replace('-', '_')}"


def get_engine(name: str) -> Engine:
    if name not in ENGINES:
        raise ValueError(f"unknown engine {name!r}; supported: {', '.join(ENGINES)}")
    try:
        module = import_module(_module(name))
    except ModuleNotFoundError as e:
        if e.name == _module(name):
            raise NotImplementedError(f"engine {name!r} is not implemented yet") from None
        raise
    return module.ENGINE()


def implemented() -> list[str]:
    """Engines that have a module, in ENGINES order."""
    out = []
    for name in ENGINES:
        try:
            get_engine(name)
        except NotImplementedError:
            continue
        out.append(name)
    return out
