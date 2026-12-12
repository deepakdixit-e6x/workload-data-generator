"""workload-planner plan: DDL + workload -> plan.json (+ optional Markdown report)."""

from __future__ import annotations

import argparse
import json
import re
import sys
from fractions import Fraction
from pathlib import Path

from .adapters.plain_sql import read_sql_paths
from .plan.build import DEFAULT_CHUNK_BYTES, PlanInputs, PlanningError, build_plan, jsonable
from .plan.report import render_report

_UNITS = {
    "": 1,
    "B": 1,
    "KB": 10**3,
    "MB": 10**6,
    "GB": 10**9,
    "TB": 10**12,
    "PB": 10**15,
    "KIB": 2**10,
    "MIB": 2**20,
    "GIB": 2**30,
    "TIB": 2**40,
    "PIB": 2**50,
}
SF_MIN, SF_MAX = Fraction(1, 10), Fraction(100000)


def parse_size(text: str) -> int:
    m = re.fullmatch(r"\s*([0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]*)\s*", text)
    if not m or m.group(2).upper() not in _UNITS:
        raise argparse.ArgumentTypeError(f"invalid size {text!r} (examples: 10GB, 1.5TB, 512MiB)")
    value = Fraction(m.group(1)) * _UNITS[m.group(2).upper()]
    if value.denominator != 1 or value <= 0:
        raise argparse.ArgumentTypeError(f"size {text!r} must be a positive whole number of bytes")
    return int(value)


def parse_scale_factor(text: str) -> Fraction:
    try:
        sf = Fraction(text.strip())
    except ValueError as e:
        raise argparse.ArgumentTypeError(f"invalid scale factor {text!r}") from e
    if not SF_MIN <= sf <= SF_MAX:
        raise argparse.ArgumentTypeError("scale factor must be between 0.1 and 100000")
    if (sf * 10**9).denominator != 1:
        raise argparse.ArgumentTypeError("scale factor implies a fractional byte count")
    return sf


def _read_counts(path: str | None) -> tuple[dict[str, int], set[str]]:
    if not path:
        return {}, set()
    raw = json.loads(Path(path).read_text())
    counts, fixed = {}, set()
    for t, v in raw.items():
        if isinstance(v, dict):
            counts[t] = int(v["rows"])
            if v.get("mode", "reference") == "fixed":
                fixed.add(t)
        else:
            counts[t] = int(v)
        if counts[t] < 1:
            raise SystemExit(f"row count for {t} must be positive")
    return counts, fixed


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="workload-planner", description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("plan", help="build plan.json from DDL and an optional workload")
    p.add_argument(
        "--dialect", required=True, help="sqlglot dialect of the DDL and queries (e.g. databricks, snowflake, trino)"
    )
    p.add_argument("--ddl", action="append", required=True, help="DDL file or directory of .sql files (repeatable)")
    p.add_argument("--workload", action="append", default=[], help="query file or directory of .sql files (repeatable)")
    p.add_argument("--seed", required=True, type=int, help="unsigned 64-bit seed")
    size = p.add_mutually_exclusive_group()
    size.add_argument("--size", type=parse_size, help="target canonical CSV size, e.g. 10GB")
    size.add_argument("--scale-factor", type=parse_scale_factor, help="SF, 1 = 1 GB canonical CSV (0.1 .. 100000)")
    p.add_argument("--row-counts", help='JSON: {"table": rows} or {"table": {"rows": n, "mode": "fixed|reference"}}')
    p.add_argument("--overrides", help='JSON: {"table": {"class": "fact|dimension|fixed|calendar", "alpha": "1/2"}}')
    p.add_argument("--no-name-rules", action="store_true", help="disable meaning inferred from names")
    p.add_argument(
        "--chunk-size", type=parse_size, default=DEFAULT_CHUNK_BYTES, help="target canonical bytes per chunk"
    )
    p.add_argument("--out", required=True, help="plan.json path")
    p.add_argument("--report", help="Markdown planning report path")
    v = sub.add_parser("verify", help="materialize witness rows into DuckDB and run the workload")
    v.add_argument("--plan", required=True)
    v.add_argument("--dialect", required=True)
    v.add_argument("--workload", action="append", required=True)
    v.add_argument("--out", help="JSON results path")
    a = ap.parse_args(argv)
    if a.cmd == "verify":
        return _verify(a)

    if not 0 <= a.seed < 2**64:
        ap.error("seed must be an unsigned 64-bit integer")
    counts, fixed = _read_counts(a.row_counts)
    if a.size is None and a.scale_factor is None and not counts:
        ap.error("give --size or --scale-factor, or --row-counts for exact counts")
    target = a.size if a.size is not None else (int(a.scale_factor * 10**9) if a.scale_factor is not None else None)
    inputs = PlanInputs(
        dialect=a.dialect,
        ddl_files=read_sql_paths(a.ddl),
        workload_files=read_sql_paths(a.workload),
        seed=a.seed,
        target_bytes=target,
        scale_factor=a.scale_factor,
        counts=counts,
        fixed_tables=fixed,
        overrides=json.loads(Path(a.overrides).read_text()) if a.overrides else {},
        name_rules=not a.no_name_rules,
        chunk_bytes=a.chunk_size,
    )
    try:
        plan, diags, _ = build_plan(inputs)
    except PlanningError as e:
        for d in e.diags.items:
            if d["level"] == "error":
                print(f"error [{d['code']}] {d['message']}", file=sys.stderr)
        return 2
    Path(a.out).write_text(json.dumps(jsonable(plan), indent=1, ensure_ascii=False) + "\n")
    if a.report:
        Path(a.report).write_text(render_report(jsonable(plan)))
    s = plan["queries"]["summary"]
    print(
        f"plan written to {a.out}: {len(plan['tables'])} tables, planned {plan['sizing']['planned_bytes']:,} bytes, "
        f"queries {dict(sorted(s.items()))}"
    )
    return 0


def _verify(a: argparse.Namespace) -> int:
    from .adapters.plain_sql import split_workload
    from .analyze.model import Diagnostics
    from .verify.run import verify

    plan = json.loads(Path(a.plan).read_text())
    statements = split_workload(read_sql_paths(a.workload), a.dialect, Diagnostics())
    res = verify(plan, statements, a.dialect)
    if a.out:
        Path(a.out).write_text(json.dumps(res, indent=1, default=str) + "\n")
    print("materialized rows:", sum(res["materialized_rows"].values()))
    for status, s in sorted(res["summary"].items()):
        print(f"  {status:12s} {s['non_empty']:3d}/{s['queries']:3d} non-empty, {s['errors']} engine errors")
    for f in res["guaranteed_failures"]:
        print(f"  FAILED {f['id']}: {f.get('error', 'no rows')}")
    for r in res["results"]:
        if "error" in r and r["l0"] != "guaranteed":
            print(f"  error  {r['id']} ({r['l0']}): {r['error']}")
    return 1 if res["guaranteed_failures"] else 0


if __name__ == "__main__":
    sys.exit(main())
