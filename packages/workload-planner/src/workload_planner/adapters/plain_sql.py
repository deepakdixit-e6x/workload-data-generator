"""Plain SQL input: .sql files or directories of them, no execution metrics.

The simplest adapter: every statement becomes one query with a single run.
"""

from __future__ import annotations

from pathlib import Path

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError

from ..analyze.model import Diagnostics


def read_sql_paths(paths: list[str]) -> list[tuple[str, str]]:
    out = []
    for p in paths:
        path = Path(p)
        files = sorted(path.glob("*.sql")) if path.is_dir() else [path]
        for f in files:
            out.append((f.name, f.read_text()))
    return out


def split_workload(
    files: list[tuple[str, str]], dialect: str, diags: Diagnostics
) -> list[tuple[str, str, exp.Expression]]:
    """Return (query id, source, statement) for every statement in every file."""
    out = []
    for source, text in files:
        try:
            stmts = [s for s in sqlglot.parse(text, read=dialect) if s is not None]
        except ParseError as e:
            diags.warn("workload.parse_error", f"{source}: not parsed", error=str(e).splitlines()[0][:200])
            continue
        for i, stmt in enumerate(stmts):
            qid = source if len(stmts) == 1 else f"{source}#{i + 1}"
            out.append((qid, source, stmt))
    return out
