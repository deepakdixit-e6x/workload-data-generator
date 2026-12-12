"""Plan and verify the public benchmarks (TPC-H 10GB, TPC-DS SF100, ClickBench 10GB) into out/benchmarks/.

    uv run python scripts/run_benchmarks.py

Writes <name>.json (plan), <name>.md (report) and <name>.verify.json per benchmark. Exits 1 if a
guaranteed query returns no rows or any query hits an engine error.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from workload_planner import Workload, plan, verify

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


def main() -> int:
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
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
