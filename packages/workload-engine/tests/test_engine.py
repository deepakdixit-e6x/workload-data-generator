"""The Rust engine against the Python reference generator and the frozen vectors: same bytes for
every chunk, any thread count, any row range."""

from __future__ import annotations

import hashlib
import json
from functools import cache
from pathlib import Path

import pytest

from workload_engine import chunk_path, csv_rows, generate
from workload_models.manifest import load_manifest
from workload_models.plan import PlanFormatError
from workload_planner.generate import ReferenceGenerator

VECTORS = Path(__file__).resolve().parents[2] / "workload-planner" / "tests" / "vectors"


@cache
def _vectors(name: str) -> dict:
    return json.loads((VECTORS / name).read_text())


@pytest.mark.parametrize("name", ["small_plan.json", "tpch_2mb.json"])
def test_files_match_the_vectors(tmp_path, name):
    v = _vectors(name)
    m = generate(v["plan"], tmp_path, threads=4)
    assert [t.name for t in m.tables] == [t["name"] for t in v["plan"]["tables"]]
    for t in m.tables:
        want = v["tables"][t.name]
        assert [f.sha256 for f in t.files] == [c["sha256"] for c in want["chunks"]]
        assert [[f.start_row, f.end_row] for f in t.files] == [c["rows"] for c in want["chunks"]]
        assert t.bytes == want["bytes"] and t.rows == want["rows"]
        for f in t.files:
            data = (tmp_path / f.path).read_bytes()
            assert hashlib.sha256(data).hexdigest() == f.sha256 and len(data) == f.bytes
        if "csv" in want:
            assert b"".join((tmp_path / f.path).read_bytes() for f in t.files).decode() == want["csv"]
    assert load_manifest((tmp_path / "manifest.json").read_text()) == m


def test_one_thread_equals_many(tmp_path):
    v = _vectors("tpch_2mb.json")
    one = generate(v["plan"], tmp_path / "one", threads=1)
    many = generate(v["plan"], tmp_path / "many", threads=8)
    assert one == many
    assert (tmp_path / "one" / "manifest.json").read_bytes() == (tmp_path / "many" / "manifest.json").read_bytes()


def test_row_ranges_are_independent():
    v = _vectors("small_plan.json")
    for t in ["item", "date_dim", "sales", "sales_ext"]:
        full = v["tables"][t]["csv"].splitlines(keepends=True)
        for start, end in [(0, 1), (7, 19), (len(full) - 3, len(full)), (5, 5)]:
            assert csv_rows(v["plan"], t, start, end).decode() == "".join(full[start:end])


def test_bigger_tables_equal_the_reference():
    """5 000 rows of every column kind (floats, decimals, strings, nulls, mixtures, keys)."""
    plan = json.loads(json.dumps(_vectors("small_plan.json")["plan"]))
    for t in plan["tables"]:
        if t["name"] in ("item", "date_dim"):
            t["rows"] = 5000
            t["chunks"] = {"rows_per_chunk": 700, "count": 8}
    plan["tables"] = [t for t in plan["tables"] if t["name"] not in ("sales", "sales_ext")]
    plan["witnesses"] = {t: ws for t, ws in plan["witnesses"].items() if t not in ("sales", "sales_ext")}
    ref = ReferenceGenerator(plan)
    for t in ["item", "date_dim"]:
        for k in range(8):
            start, end = ref.chunk_range(t, k)
            assert csv_rows(plan, t, start, end) == ref.chunk_csv(t, k), (t, k)


def test_selected_tables_and_paths(tmp_path):
    v = _vectors("small_plan.json")
    m = generate(v["plan"], tmp_path, tables=["region", "code"])
    assert [t.name for t in m.tables] == ["region", "code"]
    assert sorted(p.name for p in tmp_path.iterdir()) == ["code", "manifest.json", "region"]
    assert chunk_path("a b/c", 3) == "a%20b%2Fc/part-00003.csv"
    with pytest.raises(ValueError, match="unknown tables"):
        generate(v["plan"], tmp_path, tables=["nope"])


def test_refuses_bad_plans(tmp_path):
    v = json.loads(json.dumps(_vectors("small_plan.json")["plan"]))
    v["plan_format"] = "workload-data-generator.plan/2.0"
    with pytest.raises(PlanFormatError):
        generate(v, tmp_path)
    with pytest.raises(ValueError, match="threads"):
        generate(_vectors("small_plan.json")["plan"], tmp_path, threads=0)


def _tree(d: Path) -> dict[str, bytes]:
    return {str(p.relative_to(d)): p.read_bytes() for p in sorted(d.rglob("*")) if p.is_file()}


def test_shards_merge_into_the_unsharded_run(tmp_path):
    from workload_engine import merge_shards, shard_chunks

    v = _vectors("tpch_2mb.json")
    whole = generate(v["plan"], tmp_path / "whole", threads=2)
    parts = [shard_chunks(v["plan"], (k, 3)) for k in range(3)]
    assert sorted(w for p in parts for w in p) == sorted(shard_chunks(v["plan"]))
    assert all(parts)
    for k in range(3):
        m = generate(v["plan"], tmp_path / "sharded", threads=1, shard=(k, 3))
        assert m.shard is not None and (m.shard.index, m.shard.count) == (k, 3)
        assert sorted((t.name, f.chunk) for t in m.tables for f in t.files) == sorted(parts[k])
    with pytest.raises(ValueError, match="no manifest"):
        merge_shards(v["plan"], tmp_path / "sharded", 4)
    merged = merge_shards(v["plan"], tmp_path / "sharded", 3)
    assert merged == whole
    shard_files = {f"manifest.shard-{k:05d}-of-00003.json" for k in range(3)}
    got = {k: b for k, b in _tree(tmp_path / "sharded").items() if k not in shard_files}
    assert got == _tree(tmp_path / "whole")


def test_shard_arguments_are_checked(tmp_path):
    v = _vectors("small_plan.json")
    for bad in [(3, 3), (-1, 2), (0, 0), (1,), "0/2", (True, 2)]:
        with pytest.raises(ValueError, match="shard"):
            generate(v["plan"], tmp_path, shard=bad)


def test_resume_after_a_failed_run_equals_an_uninterrupted_one(tmp_path):
    v = _vectors("tpch_2mb.json")
    generate(v["plan"], tmp_path / "whole", threads=2)
    run = tmp_path / "run"
    chunks = [(t["name"], k) for t in v["plan"]["tables"] for k in range(t["chunks"]["count"])]
    blocked = run / chunk_path(*chunks[len(chunks) // 2])
    blocked.mkdir(parents=True)  # a folder where a chunk file goes: renaming onto it fails
    with pytest.raises(OSError):
        generate(v["plan"], run, threads=2)
    assert not (run / "manifest.json").exists()
    assert not list(run.rglob("*.tmp"))
    finished = {p: p.stat().st_mtime_ns for p in run.rglob("part-*.csv") if p.is_file()}
    assert finished
    victim = sorted(finished)[0]
    victim.write_bytes(victim.read_bytes()[:-1])  # a damaged file is written again
    blocked.rmdir()
    m = generate(v["plan"], run, threads=2, resume=True)
    assert _tree(run) == _tree(tmp_path / "whole")
    assert m == load_manifest((tmp_path / "whole" / "manifest.json").read_text())
    kept = [p for p in finished if p != victim and p.stat().st_mtime_ns == finished[p]]
    assert len(kept) == len(finished) - 1  # the rest was not written again
    # a finished run resumes to the same result without writing anything
    before = {p: p.stat().st_mtime_ns for p in run.rglob("part-*.csv")}
    assert generate(v["plan"], run, resume=True) == m
    assert {p: p.stat().st_mtime_ns for p in run.rglob("part-*.csv")} == before


def test_package_and_engine_versions_agree():
    """One version for the wheel, the Python package and the Rust crates (recorded in manifests)."""
    import importlib.metadata
    import tomllib

    import workload_engine

    root = Path(__file__).resolve().parents[3]
    py = tomllib.loads((root / "packages/workload-engine/pyproject.toml").read_text())["project"]["version"]
    rust = tomllib.loads((root / "engine/Cargo.toml").read_text())["workspace"]["package"]["version"]
    assert rust == workload_engine.ENGINE_VERSION
    assert py == workload_engine.__version__  # PEP 440 spelling of the Cargo version
    assert py == rust.replace("-rc.", "rc").replace("-a.", "a").replace("-b.", "b")
    assert importlib.metadata.version("workload-engine") == py
