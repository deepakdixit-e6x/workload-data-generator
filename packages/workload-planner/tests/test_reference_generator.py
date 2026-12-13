"""Reference generator: frozen known-answer vectors (tests/vectors, written by
scripts/build_vectors.py), row-range independence, keys, witness cells and canonical CSV."""

from __future__ import annotations

import hashlib
import json
import uuid
from fractions import Fraction
from functools import cache
from pathlib import Path

import pytest

from workload_planner.generate.reference import (
    ReferenceGenerator,
    bounded,
    chance,
    col_type,
    draw,
    float32_text,
    mix,
    sm,
    stream_key,
    string_at,
    text_of,
)

VECTORS = Path(__file__).parent / "vectors"


@cache
def _vectors(name: str) -> dict:
    return json.loads((VECTORS / name).read_text())


def test_primitives_match_vectors():
    v = _vectors("primitives.json")
    assert all(mix(z) == out for z, out in v["mix"])
    assert all(sm(z) == out for z, out in v["sm"])
    assert all(stream_key(*parts) == out for parts, out in v["stream_key"])
    assert all(draw(k, r, i) == out for k, r, i, out in v["draw"])
    assert all(bounded(int(n), k, r, i) == int(out) for n, k, r, i, out in v["bounded"])
    assert all(chance(Fraction(p), k, r, 0) == out for p, k, r, out in v["chance"])
    assert all(string_at(kl, kv, r, lo, hi) == out for kl, kv, r, lo, hi, out in v["string_at"])
    assert all(float32_text(x) == out for x, out in v["float32_text"])
    assert all(text_of(x, col_type("float64")) == out for x, out in v["float64_text"])
    assert all(text_of(Fraction(x), col_type(f"decimal(38,{s})")) == out for x, s, out in v["decimal_text"])


def test_float_ties_take_the_even_digit():
    assert float32_text(141744.375) == "141744.38"  # 141744.37 and .38 read back and are equally close
    assert float32_text(402196.125) == "402196.12"


def test_known_values_of_the_mixing_function():
    # SplitMix64 reference outputs (seed 0, first two outputs), independent of the vector files
    assert sm(0) == 0xE220A8397B1DCDAF
    assert sm(0x9E3779B97F4A7C15) == 0x6E789E6AA1B965F4


@pytest.mark.parametrize(
    "name",
    [
        "small_plan.json",
        "tpch_2mb.json",
        "nested_plan.json",
        "nested_literals_plan.json",
        "fk_skew_plan.json",
        "fk_corr_plan.json",
    ],
)
def test_plan_vectors_chunk_by_chunk(name):
    v = _vectors(name)
    g = ReferenceGenerator(v["plan"])
    for t, want in v["tables"].items():
        whole = b""
        for k, ch in enumerate(want["chunks"]):
            assert list(g.chunk_range(t, k)) == ch["rows"]
            data = g.chunk_csv(t, k)
            assert hashlib.sha256(data).hexdigest() == ch["sha256"], (t, k)
            whole += data
        assert hashlib.sha256(whole).hexdigest() == want["sha256"]
        assert len(whole) == want["bytes"]
        if "csv" in want:
            assert whole.decode() == want["csv"]


def test_row_ranges_are_independent():
    v = _vectors("small_plan.json")
    for t in ["item", "date_dim", "sales", "sales_ext"]:
        full = v["tables"][t]["csv"].splitlines(keepends=True)
        for start, end in [(0, 1), (7, 19), (len(full) - 3, len(full))]:
            g = ReferenceGenerator(v["plan"])  # fresh: no cached rows
            assert g.csv(t, start, end).decode() == "".join(full[start:end])


def _small() -> tuple[ReferenceGenerator, dict]:
    v = _vectors("small_plan.json")
    return ReferenceGenerator(v["plan"]), v["plan"]


def test_keys_are_unique_and_foreign_keys_resolve():
    g, p = _small()
    n = {t["name"]: t["rows"] for t in p["tables"]}
    for t, cols in [
        ("item", ["i_item_sk"]),
        ("token", ["t_id"]),
        ("code", ["c_code"]),
        ("sales", ["s_item", "s_ticket"]),
    ]:
        # a witness may pin a key component (sales.s_item = 3): the planner does not keep such keys
        # unique (an open planner issue); every other row's key is unique
        pinned = {w["row"] for w in p["witnesses"].get(t, []) if set(w["cells"]) & set(cols)}
        keys = [tuple(g.value(t, r, c) for c in cols) for r in range(n[t]) if r not in pinned]
        assert len(set(keys)) == len(keys), t
    assert all(isinstance(g.value("token", r, "t_id"), uuid.UUID) for r in range(n["token"]))
    items = {g.value("item", r, "i_item_sk") for r in range(n["item"])}
    regions = {g.value("region", r, "r_regionkey") for r in range(n["region"])}
    sales = {(g.value("sales", r, "s_item"), g.value("sales", r, "s_ticket")) for r in range(n["sales"])}
    assert all(g.value("sales", r, "s_item") in items for r in range(n["sales"]))
    assert all(g.value("item", r, "i_region") in regions | {None} for r in range(n["item"]))
    assert all((g.value("sales_ext", r, "se_item"), g.value("sales_ext", r, "se_ticket")) in sales for r in range(50))


def test_witness_cells_are_applied_and_witness_rows_never_null():
    g, p = _small()
    for t, ws in p["witnesses"].items():
        cols = {c["name"]: c["type"] for tt in p["tables"] if tt["name"] == t for c in tt["columns"]}
        for w in ws:
            for c in cols:
                v = g.value(t, w["row"], c)
                cell = w["cells"].get(c)
                if cell is None:
                    assert v is not None, (t, w["row"], c)
                elif "value" in cell:
                    assert text_of(v, col_type(cols[c])) == str(cell["value"])
            assert all(isinstance(prow, int) for prow in w["fk_rows"].values())


def test_calendar_parts_follow_the_sequence():
    g, _ = _small()
    for r in range(400):
        d = g.value("date_dim", r, "d_date")
        y = g.value("date_dim", r, "d_year")
        if d is not None and y is not None:
            assert d.year == y


def test_null_fraction_and_mixture_weights_are_close_to_the_plan():
    # 20 000 rows of one column: nulls at 1/3, a literal at weight 1/2 of the rest, pattern at 1/4
    plan = json.loads(json.dumps(_vectors("small_plan.json")["plan"]))
    t = next(t for t in plan["tables"] if t["name"] == "region")
    t["rows"] = 20000
    t["chunks"] = {"rows_per_chunk": 20000, "count": 1}
    g = ReferenceGenerator(plan)
    vals = [g.value("region", r, "r_comment") for r in range(20000)]
    nulls = sum(v is None for v in vals) / 20000
    assert abs(nulls - 1 / 3) < 0.02
    names = [g.value("region", r, "r_name") for r in range(20000)]
    asia = sum(v == "ASIA" for v in names) / 20000
    assert abs(asia - 1 / 2) < 0.02


def test_csv_quotes_empty_strings_and_specials():
    csv_text = _vectors("small_plan.json")["tables"]["sales_ext"]["csv"]
    assert '|"q|""x"\n' in csv_text
    item = _vectors("small_plan.json")["tables"]["item"]["csv"]
    assert '|""|' in item  # empty i_note or i_blob, quoted: not null


def test_csv_loads_into_duckdb_with_nulls_and_empty_strings_apart(tmp_path):
    duckdb = pytest.importorskip("duckdb")
    v = _vectors("small_plan.json")
    (tmp_path / "item.csv").write_text(v["tables"]["item"]["csv"])
    g = ReferenceGenerator(v["plan"])
    want_null = sum(g.value("item", r, "i_note") is None for r in range(40))
    want_empty = sum(g.value("item", r, "i_note") == "" for r in range(40))
    assert want_null and want_empty
    from workload_planner.verify.run import duck_type

    item = next(t for t in v["plan"]["tables"] if t["name"] == "item")
    cols = {c["name"]: ("VARCHAR" if c["type"] == "binary" else duck_type(c["type"])) for c in item["columns"]}
    con = duckdb.connect()
    got = con.execute(
        f"SELECT count(*) FILTER (WHERE i_note IS NULL), count(*) FILTER (WHERE i_note = '') "
        f"FROM read_csv('{tmp_path / 'item.csv'}', delim='|', header=false, quote='\"', escape='\"', "
        f"allow_quoted_nulls=false, columns={cols!r})"
    ).fetchone()
    assert got == (want_null, want_empty)
    total = con.execute(
        f"SELECT sum(i_price), count(i_guid) FROM read_csv('{tmp_path / 'item.csv'}', delim='|', header=false, "
        f"quote='\"', escape='\"', allow_quoted_nulls=false, columns={cols!r})"
    ).fetchone()
    want_sum = sum(x for r in range(40) if (x := g.value("item", r, "i_price")) is not None)
    assert total[0] == want_sum


def test_verify_materializes_the_generated_values():
    from workload_planner.verify.run import Materializer

    v = _vectors("small_plan.json")
    data = Materializer(v["plan"]).materialize()
    lines = {t: e["csv"].splitlines() for t, e in v["tables"].items()}
    g = ReferenceGenerator(v["plan"])
    assert set(data["item"]) >= {w["row"] for w in v["plan"]["witnesses"]["item"]}
    for t, rows in data.items():
        cols = g.order[t]
        for r, vals in rows.items():
            assert vals == dict(zip(cols, next(g.rows(t, r, r + 1)), strict=True))
            assert g.csv(t, r, r + 1).decode().rstrip("\n") == lines[t][r]
