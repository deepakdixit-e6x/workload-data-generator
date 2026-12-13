"""Plan and verify the public benchmarks (TPC-H 10GB, TPC-DS SF100, ClickBench 10GB) into out/benchmarks/.

    uv run python scripts/run_benchmarks.py                 # plans + witness verification
    uv run python scripts/run_benchmarks.py --data-sf 1     # also generate and verify full data at SF1
    uv run python scripts/run_benchmarks.py --data-sf 1 --data-format parquet   # the same as Parquet

Writes <name>.json (plan), <name>.md (report) and <name>.verify.json per benchmark. Exits 1 if a
guaranteed query returns no rows or any query hits an engine error.

With --data-sf (0.1 to 10), each benchmark is also planned at that scale factor, generated (as CSV,
or as --data-format parquet) into a temporary folder under out/benchmarks/ (after checking free
disk space), verified on the full data (<name>.data[.parquet].json) and deleted, also on failure.
Exits 1 if that verification is not ok.
Times are informal: generation includes encoding (CSV or Parquet) and writing the files.
"""

from __future__ import annotations

import json
import shutil
import sys
import tempfile
import time
from fractions import Fraction
from pathlib import Path

from workload_planner import Workload, parse_scale_factor, plan, verify, verify_data

ROOT = Path(__file__).resolve().parents[1]
B = ROOT / "benchmarks"
OUT = ROOT / "out" / "benchmarks"

RUNS = [
    (
        "tpch_10gb",
        Workload.from_sql(
            "duckdb", ddl=[B / "tpch/dss.ddl", B / "tpch/constraints_ansi.sql"], queries=[B / "tpch/queries"]
        ),
        {"size": "10GB", "row_counts": json.loads((B / "tpch/row_counts_sf1.json").read_text())},
    ),
    (
        "tpcds_sf100",
        Workload.from_sql(
            "duckdb", ddl=[B / "tpcds/tpcds.sql", B / "tpcds/tpcds_ri.sql"], queries=[B / "tpcds/queries"]
        ),
        {"scale_factor": 100, "row_counts": json.loads((B / "tpcds/row_counts_sf1.json").read_text())},
    ),
    (
        "clickbench_10gb",
        Workload.from_sql("postgres", ddl=[B / "clickbench/create.sql"], queries=[B / "clickbench/queries.sql"]),
        {"size": "10GB"},
    ),
]


MAX_DATA_SF = Fraction(10)  # never generate more than SF10 here
DISK_MARGIN = 2 * 10**9


def full_data(name: str, workload: Workload, target: dict, sf: Fraction, data_format: str = "csv") -> bool:
    """Plan at `sf`, generate `data_format` files into a temporary folder, verify on them, delete
    them. True if ok."""
    from workload_engine import generate

    opts = {k: v for k, v in target.items() if k not in ("size", "scale_factor")}
    p = plan(workload, seed=42, scale_factor=sf, **opts)
    need = int(p.plan["sizing"]["planned_bytes"] * 3 // 2) + DISK_MARGIN
    free = shutil.disk_usage(OUT).free
    if free < need:
        print(f"  data SF{sf}: skipped, needs {need:,} bytes free, has {free:,}")
        return True
    tmp = Path(tempfile.mkdtemp(prefix=f"data-{name}-", dir=OUT))
    try:
        t0 = time.perf_counter()
        m = generate(p, tmp, format=data_format)
        t1 = time.perf_counter()
        r = verify_data(p, workload, tmp)
        t2 = time.perf_counter()
    finally:
        shutil.rmtree(tmp, ignore_errors=False)
    (OUT / f"{name}.data{'' if data_format == 'csv' else '.' + data_format}.json").write_text(r.to_json())
    written = sum(t.bytes for t in m.tables)
    print(
        f"  data SF{sf}: {written:,} bytes written (planned {r.sizing['planned_bytes']:,}, "
        f"difference {r.sizing['difference_bytes']:+,}); "
        f"generate {t1 - t0:.2f}s incl. {data_format} encoding and write, "
        f"verify {t2 - t1:.2f}s"
    )
    for status, c in sorted(r.summary.items()):
        print(f"    {status:12s} {c['non_empty']:3d}/{c['queries']:3d} non-empty, {c['errors']} engine errors")
    for k in r.primary_keys:
        if k["duplicates"] or k["nulls"]:
            print(
                f"    PRIMARY KEY {k['table']}({', '.join(k['columns'])}): "
                f"{k['duplicates']} duplicates, {k['nulls']} nulls"
            )
    for f in r.foreign_keys:
        if f["orphans"]:
            print(f"    FOREIGN KEY {f['relationship']}: {f['orphans']} rows without a parent")
    for f in r.guaranteed_failures:
        print(f"    FAILED {f['id']}: {f.get('error', 'no rows')}")
    return r.ok


def main(argv: list[str]) -> int:
    data_sf = None
    data_format = "csv"
    if argv[2:3] == ["--data-format"] and len(argv) == 4 and argv[3] in ("csv", "parquet"):
        data_format = argv[3]
        argv = argv[:2]
    if argv[:1] == ["--data-sf"] and len(argv) == 2:
        data_sf = parse_scale_factor(argv[1])
        if data_sf > MAX_DATA_SF:
            print(f"--data-sf is at most {MAX_DATA_SF} here")
            return 2
    elif argv:
        print(__doc__)
        return 2
    OUT.mkdir(parents=True, exist_ok=True)
    bad = False
    for name, workload, target in RUNS:
        p = plan(workload, seed=42, **target)
        (OUT / f"{name}.json").write_text(p.to_json())
        (OUT / f"{name}.md").write_text(p.report())
        s = p.plan["queries"]["summary"]
        print(
            f"{name}: {len(p.plan['tables'])} tables, planned {p.plan['sizing']['planned_bytes']:,} bytes, "
            f"queries {dict(sorted(s.items()))}"
        )
        r = verify(p, workload)
        (OUT / f"{name}.verify.json").write_text(r.to_json())
        print("  materialized rows:", sum(r.materialized_rows.values()))
        for status, c in sorted(r.summary.items()):
            print(f"  {status:12s} {c['non_empty']:3d}/{c['queries']:3d} non-empty, {c['errors']} engine errors")
            bad |= c["errors"] > 0
        for f in r.guaranteed_failures:
            print(f"  FAILED {f['id']}: {f.get('error', 'no rows')}")
        bad |= not r.ok
        if data_sf is not None:
            bad |= not full_data(name, workload, target, data_sf, data_format)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
