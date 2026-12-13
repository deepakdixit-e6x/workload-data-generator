"""The nested-filter follow-ups (quantifiers, positions of unnested elements, FLATTEN of maps,
DuckDB map functions) return rows on full generated data, with and without the witness rows:
their literals feed the nested columns' generators."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from workload_engine import generate
from workload_planner import Query, Workload, plan, verify_data

pytest.importorskip("duckdb")
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "workload-planner" / "tests"))
from test_nested_filter_leftovers import LEFTOVERS  # noqa: E402
from test_nested_filters import CASES  # noqa: E402


@pytest.mark.parametrize("dialect", sorted(LEFTOVERS))
@pytest.mark.parametrize("witnesses", [True, False])
def test_leftover_forms_return_rows_on_full_data(tmp_path, dialect, witnesses):
    ddl, _ = CASES[dialect]
    qs = LEFTOVERS[dialect]
    w = Workload(dialect, ddl=(("events.sql", ddl),), queries=tuple(Query(k, q) for k, q in qs.items()))
    d = json.loads(plan(w, seed=5, size="1MB", chunk_size="256KB").to_json())
    if not witnesses:
        d["witnesses"] = {}
    generate(d, tmp_path, threads=2)
    r = verify_data(d, w, tmp_path)
    assert not [x for x in r.results if x.get("error")], r.results
    rows = {x["id"]: x["rows"] for x in r.results}
    assert rows.keys() == qs.keys() and all(n > 0 for n in rows.values()), rows
