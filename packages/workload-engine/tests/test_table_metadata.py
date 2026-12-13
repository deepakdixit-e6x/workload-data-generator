"""add_table_metadata: Iceberg and Delta metadata over Parquet output written once. The same data
files read as plain Parquet (DuckDB), as Iceberg (pyiceberg through the SQLite catalog) and as Delta
(DuckDB delta_scan) give the Python reference's values, and adding metadata never touches them."""

from __future__ import annotations

import hashlib
import json

import duckdb
import pytest
from test_arrow_avro import _plan, _text
from test_iceberg import TPCH_LAYOUT
from test_verify_data import _tpch

from workload_engine import add_table_metadata, generate, merge_shards
from workload_engine.register import register_statements
from workload_engine.tables import DELTA_LOG, ICEBERG_METADATA
from workload_models.manifest import load_manifest
from workload_planner import verify_data
from workload_planner.generate import ReferenceGenerator

SqlCatalog = pytest.importorskip("pyiceberg.catalog.sql").SqlCatalog
pytest.importorskip("pyarrow")


def _want(plan: dict, t: dict) -> list[list[str | None]]:
    ref = ReferenceGenerator(plan)
    names = [c["name"] for c in t["columns"]]
    return sorted(([ref.text(t["name"], r, c) for c in names] for r in range(t["rows"])), key=str)


def _texts(arrow, columns: list[dict]) -> list[list[str | None]]:
    vals = [arrow.column(c["name"]).to_pylist() for c in columns]
    return sorted(
        ([_text(v, c["type"], False) for v, c in zip(r, columns, strict=True)] for r in zip(*vals, strict=True)),
        key=str,
    )


def _con():
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    return con


def _delta(con) -> bool:
    try:
        con.execute("LOAD delta")
    except duckdb.Error:
        return False
    return True


def _data_hashes(root) -> dict[str, str]:
    """Hash of every Parquet data file under root."""
    return {p.relative_to(root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest() for p in root.rglob("*.parquet")}


def _flat(plan: dict, t: dict) -> tuple[list[dict], list[list[str | None]]]:
    """Columns and reference rows without nested lists or maps (pyiceberg reads null ones inside
    nested values as empty)."""
    keep = [i for i, c in enumerate(t["columns"]) if "<" not in c["type"]]
    want = sorted(([r[i] for i in keep] for r in _want(plan, t)), key=str)
    return [t["columns"][i] for i in keep], want


@pytest.mark.parametrize("name", ["small_plan.json", "nested_plan.json", "tpch_2mb.json"])
def test_one_set_of_files_reads_as_parquet_iceberg_and_delta(tmp_path, name):
    plan = _plan(name)
    layout = TPCH_LAYOUT if name == "tpch_2mb.json" else None
    m = generate(plan, tmp_path, format="parquet", layout=layout, row_group_rows=7)
    assert m.formats() == [] and all(f.iceberg_stats and f.delta_stats for t in m.tables for f in t.files)
    before = _data_hashes(tmp_path)
    add_table_metadata(plan, tmp_path, "iceberg")
    m = add_table_metadata(plan, tmp_path, "delta")
    assert _data_hashes(tmp_path) == before  # metadata only: no data file written again
    assert m.formats() == ["delta", "iceberg"] and m == load_manifest((tmp_path / "manifest.json").read_text())
    con = _con()
    cat = SqlCatalog("wdg", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=tmp_path.resolve().as_uri())
    delta = _delta(con)
    for t in plan["tables"]:
        out = next(o for o in m.tables if o.name == t["name"])
        folder = tmp_path / out.iceberg.folder
        want = _want(plan, t)
        # plain Parquet: the files hold the other columns; partition values are in the folder names
        part = out.partition_by or []
        glob = f"{folder}/{'*/' * len(part)}*.parquet"
        arrow = con.sql(f"SELECT * FROM read_parquet('{glob}', hive_partitioning = false)").to_arrow_table()
        keep = [i for i, c in enumerate(t["columns"]) if c["name"] not in part]
        assert arrow.column_names == [t["columns"][i]["name"] for i in keep]
        assert _texts(arrow, [t["columns"][i] for i in keep]) == sorted(([r[i] for i in keep] for r in want), key=str)
        if part:  # with Hive partitioning, every value
            idx = [i for i, c in enumerate(t["columns"]) if c["name"] in part]
            names = ", ".join(f"CAST({t['columns'][i]['name']} AS VARCHAR)" for i in idx)
            got = con.execute(f"SELECT {names} FROM read_parquet('{glob}', hive_partitioning = true)").fetchall()
            assert sorted(map(list, got), key=str) == sorted(([r[i] for i in idx] for r in want), key=str)
        # Iceberg, through the catalog
        cols, flat = _flat(plan, t) if name == "nested_plan.json" else (t["columns"], want)
        table = cat.load_table((*out.iceberg.namespace, out.iceberg.name))
        assert _texts(table.scan().to_arrow(), cols) == flat, t["name"]
        # Delta
        if delta:
            arrow = con.sql(f"SELECT * FROM delta_scan('{folder}')").to_arrow_table()
            assert _texts(arrow, t["columns"]) == want, t["name"]


def test_same_as_generate_with_a_table_format(tmp_path):
    plan = _plan("tpch_2mb.json")
    for tf in ("iceberg", "delta"):
        one = generate(plan, tmp_path / f"one-{tf}", format="parquet", layout=TPCH_LAYOUT, table_format=tf)
        generate(plan, tmp_path / f"two-{tf}", format="parquet", layout=TPCH_LAYOUT)
        two = add_table_metadata(plan, tmp_path / f"two-{tf}", tf)
        # Iceberg metadata holds absolute paths, so its hashes follow the folder; the rest is equal
        assert two.model_copy(update={"metadata_files": None}) == one.model_copy(update={"metadata_files": None})
        assert [f.path for f in two.metadata_files] == [f.path for f in one.metadata_files]
        if tf == "delta":  # relative paths: byte-identical
            assert two == one


def test_idempotent_and_deterministic(tmp_path):
    plan = _plan("tpch_2mb.json")
    generate(plan, tmp_path, format="parquet", layout=TPCH_LAYOUT)
    first = add_table_metadata(plan, tmp_path, "iceberg")
    files = {p: p.read_bytes() for p in sorted(tmp_path.rglob("*")) if p.is_file()}
    assert add_table_metadata(plan, tmp_path, "iceberg") == first
    assert {p: p.read_bytes() for p in sorted(tmp_path.rglob("*")) if p.is_file()} == files
    both = add_table_metadata(plan, tmp_path, "delta")
    again = add_table_metadata(plan, tmp_path, "iceberg")  # the Delta files are kept
    assert again == both and [f.path for f in both.metadata_files] == sorted(f.path for f in both.metadata_files)
    paths = {f.path for f in both.metadata_files}
    assert "catalog.db" in paths and "nation/" + ICEBERG_METADATA in paths and "nation/" + DELTA_LOG in paths
    # a renamed catalog replaces the old one in the manifest
    named = add_table_metadata(plan, tmp_path, "iceberg", catalog_name="lake", catalog_file="lake.db")
    assert named.iceberg_catalog.name == "lake" and "catalog.db" not in {f.path for f in named.metadata_files}


def test_partition_columns_are_optional_in_the_iceberg_schema(tmp_path):
    plan = _plan("tpch_2mb.json")
    generate(plan, tmp_path, format="parquet", layout=TPCH_LAYOUT)
    add_table_metadata(plan, tmp_path, "iceberg")
    meta = json.loads((tmp_path / "nation" / ICEBERG_METADATA).read_text())
    required = {f["name"]: f["required"] for f in meta["schemas"][0]["fields"]}
    assert required["n_regionkey"] is False and required["n_name"] is False  # filled from partition values
    assert required["n_nationkey"] is True


def test_shards_then_merge_then_add(tmp_path):
    plan = _plan("tpch_2mb.json")
    one = generate(plan, tmp_path / "one", format="parquet", layout=TPCH_LAYOUT)
    for k in range(2):
        generate(plan, tmp_path / "sh", format="parquet", layout=TPCH_LAYOUT, shard=(k, 2))
    merged = merge_shards(plan, tmp_path / "sh", 2)
    assert merged == one and _data_hashes(tmp_path / "sh") == _data_hashes(tmp_path / "one")
    add_table_metadata(plan, tmp_path / "one", "delta")
    assert add_table_metadata(plan, tmp_path / "sh", "delta") == load_manifest(
        (tmp_path / "one" / "manifest.json").read_text()
    )
    # shards that ask for a format: merge_shards adds its metadata, as generate does
    for k in range(2):
        generate(plan, tmp_path / "sh2", format="parquet", layout=TPCH_LAYOUT, shard=(k, 2), table_format="delta")
    assert merge_shards(plan, tmp_path / "sh2", 2) == load_manifest((tmp_path / "one" / "manifest.json").read_text())


def test_resume_keeps_data_and_metadata_can_follow(tmp_path):
    plan = _plan("tpch_2mb.json")
    first = generate(plan, tmp_path, format="parquet", table_format="delta")
    before = _data_hashes(tmp_path)
    # the data files do not depend on the table format: resuming with another one keeps them
    again = generate(plan, tmp_path, format="parquet", table_format="iceberg", resume=True)
    assert again.formats() == ["iceberg"] and _data_hashes(tmp_path) == before
    assert [t.files for t in again.tables] == [t.files for t in first.tables]


def test_verify_data_after_adding(tmp_path):
    w, p = _tpch()
    c = verify_data(p, w, _gen(p, tmp_path / "csv", None))
    _gen(p, tmp_path / "pq", "parquet")
    add_table_metadata(p, tmp_path / "pq", "iceberg")
    add_table_metadata(p, tmp_path / "pq", "delta")
    r = verify_data(p, w, tmp_path / "pq")
    assert r.ok and r.results == c.results and r.summary == c.summary


def _gen(p, out, fmt):
    generate(p, out, layout=TPCH_LAYOUT, **({"format": fmt} if fmt else {}))
    return out


@pytest.mark.parametrize(
    ("kwargs", "match"),
    [
        ({"table_format": "hudi"}, "table_format"),
        ({"table_format": "iceberg", "iceberg_catalog": "glue"}, "catalog"),
    ],
)
def test_bad_options(tmp_path, kwargs, match):
    plan = _plan("small_plan.json")
    generate(plan, tmp_path, format="parquet")
    with pytest.raises(ValueError, match=match):
        add_table_metadata(plan, tmp_path, **kwargs)


def test_refuses_csv_other_plans_and_unfinished_runs(tmp_path):
    plan = _plan("small_plan.json")
    generate(plan, tmp_path / "csv")
    with pytest.raises(ValueError, match="parquet"):
        add_table_metadata(plan, tmp_path / "csv", "delta")
    generate(plan, tmp_path / "pq", format="parquet")
    with pytest.raises(ValueError, match="another plan"):
        add_table_metadata(_plan("tpch_2mb.json"), tmp_path / "pq", "delta")
    with pytest.raises(ValueError, match="manifest.json"):
        add_table_metadata(plan, tmp_path / "missing", "delta")


def test_register_chooses_a_format_when_both_exist(tmp_path):
    plan = _plan("small_plan.json")
    generate(plan, tmp_path, format="parquet", table_format="iceberg")
    add_table_metadata(plan, tmp_path, "delta")
    with pytest.raises(ValueError, match="pass table_format"):
        register_statements(tmp_path, "spark")
    delta = register_statements(tmp_path, "spark", table_format="delta", location="s3://b/out")
    iceberg = register_statements(tmp_path, "trino", catalog="c", table_format="iceberg", location="s3://b/out")
    assert any("USING DELTA" in s for s in delta) and any("register_table" in s for s in iceberg)
