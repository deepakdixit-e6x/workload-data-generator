"""Write the known-answer vectors of the generation semantics (docs/design/generator-semantics.md).

usage: uv run python scripts/build_vectors.py

Vectors are frozen: tests check that the reference generator (and the Rust engine) reproduce them.
Rewrite them only with a deliberate change of the semantics, which needs a new generator version.
"""

from __future__ import annotations

import hashlib
import json
import sys
from fractions import Fraction
from pathlib import Path

from workload_models.plan import dump_plan, load_plan
from workload_planner import Workload, plan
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
from workload_planner.workload import Query

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "packages" / "workload-planner" / "tests" / "vectors"
BENCH = ROOT / "benchmarks"

SMALL_DDL = """
CREATE TABLE region (r_regionkey INTEGER PRIMARY KEY, r_name VARCHAR(25) NOT NULL, r_comment VARCHAR(152));
CREATE TABLE item (i_item_sk INTEGER PRIMARY KEY, i_item_id CHAR(16), i_price DECIMAL(7,2), i_weight DOUBLE,
  i_ratio REAL, i_flag BOOLEAN, i_added DATE, i_ts TIMESTAMP, i_t TIME, i_guid UUID, i_blob BLOB, i_tags VARCHAR[],
  i_note TEXT, i_big BIGINT, i_ubig UBIGINT, i_small SMALLINT, i_region INTEGER REFERENCES region(r_regionkey));
CREATE TABLE code (c_code VARCHAR(10) PRIMARY KEY, c_desc VARCHAR(20));
CREATE TABLE token (t_id UUID PRIMARY KEY, t_v INTEGER);
CREATE TABLE date_dim (d_date_sk INTEGER PRIMARY KEY, d_date DATE, d_year INTEGER, d_moy INTEGER, d_dow INTEGER,
  d_month_seq INTEGER, d_week_seq INTEGER, d_qoy INTEGER);
CREATE TABLE sales (s_item INTEGER REFERENCES item(i_item_sk), s_ticket INTEGER,
  s_date INTEGER REFERENCES date_dim(d_date_sk), s_qty INTEGER, PRIMARY KEY (s_item, s_ticket));
CREATE TABLE sales_ext (se_item INTEGER, se_ticket INTEGER, se_extra VARCHAR(5), PRIMARY KEY (se_item, se_ticket),
  FOREIGN KEY (se_item, se_ticket) REFERENCES sales(s_item, s_ticket));
"""
SMALL_QUERIES = """
SELECT * FROM item JOIN region ON i_region = r_regionkey
  WHERE r_name = 'ASIA' AND i_note LIKE 'ab_%z' AND i_price > 10.5;
SELECT count(*) FROM sales JOIN date_dim ON s_date = d_date_sk WHERE d_year = 1999 AND d_moy = 3 AND s_item IN (3, 7);
SELECT * FROM code WHERE c_code = 'X1';
SELECT * FROM item WHERE i_item_sk = 5 AND i_big = 9007199254740993;
SELECT * FROM sales_ext JOIN sales ON se_item = s_item AND se_ticket = s_ticket WHERE se_extra = 'q|"x';
SELECT * FROM item WHERE i_note = '' AND i_added = DATE '2001-02-03';
SELECT * FROM token WHERE t_v > 5;
"""
SMALL_COUNTS = {"region": 5, "item": 40, "code": 12, "token": 10, "date_dim": 400, "sales": 120, "sales_ext": 50}

# hand edits that reach generator options no planner input here produces
SMALL_EDITS = {
    ("token", "t_v"): {"distinct": 3},
    ("code", "c_desc"): {"distinct": 4},
    ("item", "i_ts"): {"distinct": 3},
    ("item", "i_small"): {"distinct": 2},
    ("item", "i_flag"): {"p_true": "1/3"},
    ("item", "i_blob"): {"length": {"min": 0, "max": 9}},
}
SMALL_NULLS = {("region", "r_comment"): "1/3", ("item", "i_note"): "1/7"}


def small_plan() -> dict:
    w = Workload("duckdb", (("vectors.sql", SMALL_DDL),), (Query("q.sql", SMALL_QUERIES),))
    counts = {t: {"rows": n, "mode": "reference" if t == "date_dim" else "fixed"} for t, n in SMALL_COUNTS.items()}
    d = json.loads(plan(w, seed=7, row_counts=counts, chunk_size=2000).to_json())
    for t in d["tables"]:
        for c in t["columns"]:
            c["generator"].update(SMALL_EDITS.get((t["name"], c["name"]), {}))
            c["null_fraction"] = SMALL_NULLS.get((t["name"], c["name"]), c["null_fraction"])
    return json.loads(dump_plan(load_plan(json.dumps(d))))


def tpch_plan() -> dict:
    w = Workload.from_sql(
        "duckdb", ddl=[BENCH / "tpch/dss.ddl", BENCH / "tpch/constraints_ansi.sql"], queries=[BENCH / "tpch/queries"]
    )
    counts = json.loads((BENCH / "tpch/row_counts_sf1.json").read_text())
    return json.loads(plan(w, seed=42, size="2MB", row_counts=counts, chunk_size="256KB").to_json())


def plan_vectors(p: dict, full_text: bool) -> dict:
    g = ReferenceGenerator(p)
    tables = {}
    for t in p["tables"]:
        name = t["name"]
        chunks = [g.chunk_csv(name, k) for k in range(t["chunks"]["count"])]
        whole = b"".join(chunks)
        entry = {
            "rows": t["rows"],
            "sha256": hashlib.sha256(whole).hexdigest(),
            "bytes": len(whole),
            "chunks": [
                {"rows": list(g.chunk_range(name, k)), "sha256": hashlib.sha256(c).hexdigest()}
                for k, c in enumerate(chunks)
            ],
        }
        if full_text:
            entry["csv"] = whole.decode()
        else:
            entry["head"] = whole.decode().splitlines()[:3]
        tables[name] = entry
    return {"plan": p, "tables": tables}


def primitives() -> dict:
    k = stream_key("7", "item", "i_note", "value")
    keys = [
        ["0", "t", "c", "value"],
        ["7", "item", "i_note", "value"],
        ["18446744073709551615", "Ünïcode tâble", "列", "null"],
        [],
    ]
    bounds = [1, 2, 62, 1000, 2**63, 2**64, 2**64 + 1, 10**30, 2**128]
    return {
        "mix": [[z, mix(z)] for z in [0, 1, 2**64 - 1, 0x9E3779B97F4A7C15, 12345678901234567890]],
        "sm": [[z, sm(z)] for z in [0, 1, 2**64 - 1, 42]],
        "stream_key": [[parts, stream_key(*parts)] for parts in keys],
        "draw": [[k, r, i, draw(k, r, i)] for r in [0, 1, 2**63] for i in [0, 1, 7]],
        "bounded": [[str(n), k, r, 0, str(bounded(n, k, r, 0))] for n in bounds for r in [0, 5]],
        "chance": [
            [str(p), k, r, chance(p, k, r, 0)]
            for p in [Fraction(0), Fraction(1, 20), Fraction(1, 2), Fraction(2, 3), Fraction(1)]
            for r in range(4)
        ],
        "string_at": [
            [k, stream_key("s"), r, lo, hi, string_at(k, stream_key("s"), r, lo, hi)]
            for r in range(3)
            for lo, hi in [(0, 0), (1, 25), (30, 30)]
        ],
        "float32_text": [
            [v, float32_text(v)]
            for v in [0.1, 1.0, 3.4028234663852886e38, 1e-45, 16777217.0, 0.3, 123456.789, -2.5, 1e16, 1e-5]
        ],
        "float64_text": [
            [v, text_of(v, col_type("float64"))] for v in [0.1, 1.0, 1e16, 1e-5, 0.0001, 123456789.125, -0.0, 5e-324]
        ],
        "decimal_text": [
            [v, s, text_of(Fraction(v), col_type(f"decimal(38,{s})"))]
            for v, s in [("0", 2), ("-1/2", 2), ("12345/100", 2), ("7", 0), ("-3/1000", 3)]
        ],
    }


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    files = {
        "primitives.json": primitives(),
        "small_plan.json": plan_vectors(small_plan(), full_text=True),
        "tpch_2mb.json": plan_vectors(tpch_plan(), full_text=False),
    }
    for name, data in files.items():
        (OUT / name).write_text(json.dumps(data, indent=1, ensure_ascii=False) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
