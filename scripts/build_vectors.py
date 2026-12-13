"""Write the known-answer vectors of the generation semantics (docs/design/generator-semantics.md).

usage: uv run python scripts/build_vectors.py [file.json ...]   (default: the files not written yet)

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
    json_string,
    mix,
    sm,
    stream_key,
    string_at,
    text_of,
)
from workload_planner.workload import Observed, Query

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


NESTED_DDL = """
CREATE TABLE doc (
  d_id INTEGER PRIMARY KEY,
  d_tags VARCHAR[],
  d_fixed SMALLINT[3],
  d_nums STRUCT(i BIGINT, u UBIGINT, dec DECIMAL(9,3), f REAL, g DOUBLE, b BOOLEAN)[],
  d_when STRUCT(d DATE, ts TIMESTAMP, t TIME, id UUID, raw BLOB, "we""ird\\name" VARCHAR),
  d_attrs MAP(VARCHAR, INTEGER),
  d_codes MAP(INTEGER, DOUBLE[]),
  d_flags MAP(BOOLEAN, VARCHAR),
  d_deep STRUCT(a STRUCT(b INTEGER[][], c MAP(DATE, STRUCT(x INTEGER))), n INTEGER)
);
"""
NESTED_QUERIES = "SELECT d_tags FROM doc WHERE d_id = 3;\nSELECT d_when FROM doc WHERE d_id = 5 AND d_attrs IS NULL;\n"


def _nodes(g: dict):
    """Every node of a nested generator, depth first."""
    for child in [g.get("element"), g.get("key"), g.get("value"), *g.get("fields", [])]:
        if child:
            yield child
            yield from _nodes(child["generator"])


def nested_plan() -> dict:
    """Nested values of every kind: short lists, element and field nulls, repeated map keys
    (small key domains), a pinned JSON value."""
    w = Workload("duckdb", (("nested.sql", NESTED_DDL),), (Query("q.sql", NESTED_QUERIES),))
    d = json.loads(plan(w, seed=11, row_counts={"doc": {"rows": 30, "mode": "fixed"}}, chunk_size=1500).to_json())
    for c in d["tables"][0]["columns"]:
        g = c["generator"]
        if "length" in g and g["kind"] != "string":
            g["length"] = {"min": 0, "max": 3} if c["name"] != "d_fixed" else g["length"]
        for n in _nodes(g):
            ng = n["generator"]
            if ng["kind"] in ("list", "map"):
                ng["length"] = {"min": 0, "max": 2}
            if ng["kind"] == "string":
                ng["length"] = {"min": 0, "max": 6}
            if ng["kind"] == "binary":
                ng["length"] = {"min": 0, "max": 4}
            if n["null_fraction"] != "0":
                n["null_fraction"] = "1/4"
        if c["name"] == "d_codes":
            g["key"]["generator"].update({"min": 1, "max": 3})
            g["length"] = {"min": 2, "max": 5}
        if c["name"] == "d_tags":
            g["element"]["generator"]["distinct"] = 3
        if c["name"] != "d_id":
            c["null_fraction"] = "1/5"
    d["witnesses"]["doc"][0]["cells"]["d_tags"] = {"value": '["x|y","say \\"hi\\""]'}
    return json.loads(dump_plan(load_plan(json.dumps(d))))


NESTED_LITERALS_DDL = """
CREATE TABLE lit (
  l_id INTEGER PRIMARY KEY,
  l_info STRUCT(city VARCHAR, zip INTEGER, price DECIMAL(7,2), ok BOOLEAN, day DATE),
  l_tags VARCHAR[],
  l_attrs MAP(VARCHAR, INTEGER),
  l_items STRUCT(sku VARCHAR, qty SMALLINT)[]
);
"""
NESTED_LITERALS_QUERIES = """SELECT l_id FROM lit WHERE l_info.city = 'Paris';
SELECT l_id FROM lit WHERE l_info.city LIKE 'B_r%' AND l_info.zip IN (10115, 75001);
SELECT l_id FROM lit WHERE l_info.price = 12.50 AND l_info.ok = true AND l_info.day = DATE '2024-02-29';
SELECT l_id FROM lit WHERE list_contains(l_tags, 'red') OR list_contains(l_tags, 'q"uote');
SELECT l_id FROM lit WHERE l_attrs['size'] = 3;
SELECT l_id FROM lit, UNNEST(l_items) AS u(it) WHERE it.sku = 'A-1' AND it.qty = 2;
"""


def nested_literals_plan() -> dict:
    """Mixtures inside nested values (plan format 1.3): value and pattern entries on struct
    fields of every scalar kind, list elements, map keys and values, fields of list elements."""
    w = Workload("duckdb", (("lit.sql", NESTED_LITERALS_DDL),), (Query("q.sql", NESTED_LITERALS_QUERIES),))
    d = json.loads(plan(w, seed=13, row_counts={"lit": {"rows": 40, "mode": "fixed"}}, chunk_size=1500).to_json())
    for c in d["tables"][0]["columns"]:
        g = c["generator"]
        if g["kind"] in ("list", "map"):
            g["length"] = {"min": 0, "max": 3}
        for n in _nodes(g):
            ng = n["generator"]
            bg = ng.get("background", ng)
            if bg["kind"] == "string":
                bg["length"] = {"min": 0, "max": 5}
            if ng["kind"] in ("list", "map"):
                ng["length"] = {"min": 0, "max": 2}
    return json.loads(dump_plan(load_plan(json.dumps(d))))


FK_SKEW_DDL = """
CREATE TABLE cust (c_id INTEGER PRIMARY KEY, c_name VARCHAR);
CREATE TABLE item (i_id INTEGER PRIMARY KEY, i_name VARCHAR);
CREATE TABLE solo (o_id INTEGER PRIMARY KEY);
CREATE TABLE pair (p_a INTEGER, p_b INTEGER, p_note VARCHAR, PRIMARY KEY (p_a, p_b));
CREATE TABLE sale (
  s_no INTEGER PRIMARY KEY,
  s_cust INTEGER REFERENCES cust (c_id),
  s_item INTEGER REFERENCES item (i_id),
  s_solo INTEGER REFERENCES solo (o_id),
  s_pa INTEGER, s_pb INTEGER, s_amt INTEGER,
  FOREIGN KEY (s_pa, s_pb) REFERENCES pair (p_a, p_b)
);
"""
FK_SKEW_QUERIES = """
SELECT count(*) FROM sale JOIN cust ON s_cust = c_id WHERE c_name = 'Ann';
SELECT s_amt FROM sale JOIN pair ON s_pa = p_a AND s_pb = p_b WHERE p_note = 'x';
SELECT i_name, sum(s_amt) FROM sale JOIN item ON s_item = i_id GROUP BY i_name;
"""


def fk_skew_plan() -> dict:
    """Skewed foreign keys (plan format 1.4): the default tiers on a 300-row parent, a 7-row parent
    (its first tier still gets one parent), a one-row parent, a two-column foreign key, given tiers
    with a share-0 tier, and witness rows pinning parents."""
    w = Workload("duckdb", (("fk.sql", FK_SKEW_DDL),), (Query("q.sql", FK_SKEW_QUERIES),))
    counts = {"cust": 300, "item": 7, "solo": 1, "pair": 20, "sale": 400}
    classes = {t: {"class": "fact" if t == "sale" else "dimension"} for t in counts}
    skew = {"sale(s_item)->item(i_id)": [("1/2", 1), ("1/2", 0)]}
    d = json.loads(plan(w, seed=11, row_counts=counts, overrides=classes, chunk_size=3000, fk_skew=skew).to_json())
    for t in d["tables"]:
        for c in t["columns"]:
            if c["generator"]["kind"] == "string":
                c["generator"]["length"] = {"min": 1, "max": 4}
    return json.loads(dump_plan(load_plan(json.dumps(d))))


FK_CORR_DDL = """
CREATE TABLE cust (c_id INTEGER PRIMARY KEY, c_seg VARCHAR(8), c_code VARCHAR(6));
CREATE TABLE sale (s_no INTEGER PRIMARY KEY, s_cust INTEGER REFERENCES cust (c_id), s_amt INTEGER);
"""
FK_CORR_QUERIES = {  # id: (query, result rows at the customer: 1000 customers, 5000 sales)
    "seg": ("SELECT c_id FROM cust WHERE c_seg = 'ENT'", 50),
    "seg_sales": ("SELECT s_no FROM sale JOIN cust ON s_cust = c_id WHERE c_seg = 'ENT'", 1500),
    "code_sales": ("SELECT s_no FROM sale JOIN cust ON s_cust = c_id WHERE c_code LIKE 'Z%'", 100),
}


def fk_corr_plan() -> dict:
    """Parent literals correlated with a skewed foreign key (plan format 1.5, mixture by_tier): the
    solver's weights for busier (c_seg = 'ENT') and quieter (c_code LIKE 'Z%') parents, on a parent
    whose rows (562) do not divide the tiers evenly; c_seg's first tier row edited to a weight of 1
    and its last to zeros."""
    qs = tuple(
        Query(i, q, from_history=True, observed=(Observed("result_rows", 1, n, n, n),))
        for i, (q, n) in FK_CORR_QUERIES.items()
    )
    w = Workload("duckdb", (("fk.sql", FK_CORR_DDL),), qs)
    counts = {"cust": 1000, "sale": 5000}
    classes = {"cust": {"class": "dimension"}, "sale": {"class": "fact"}}
    d = json.loads(plan(w, seed=13, row_counts=counts, overrides=classes, size="60KB", chunk_size=3000).to_json())
    for t in d["tables"]:
        for c in t["columns"]:
            g = c["generator"]
            if g["kind"] == "string":
                g["length"] = {"min": 1, "max": 4}
            if g["kind"] == "mixture" and g["background"]["kind"] == "string":
                g["background"]["length"] = {"min": 1, "max": 4}
            if c["name"] == "c_seg":
                assert g["by_tier"]["weights"], "the solver did not correlate c_seg"
                n = len(g["entries"])
                g["by_tier"]["weights"][0] = ["1"] + ["0"] * (n - 1)
                g["by_tier"]["weights"][-1] = ["0"] * n
    return json.loads(dump_plan(load_plan(json.dumps(d))))


JSON_STRINGS = ["", "plain", 'q"uote', "back\\slash", "tab\there", "nl\n", "\x00\x1f\x7f", "Ünï列"]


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


def nested_vectors() -> dict:
    return {**plan_vectors(nested_plan(), full_text=True), "json_string": [[t, json_string(t)] for t in JSON_STRINGS]}


FILES = {
    "primitives.json": primitives,
    "small_plan.json": lambda: plan_vectors(small_plan(), full_text=True),
    "tpch_2mb.json": lambda: plan_vectors(tpch_plan(), full_text=False),
    "nested_plan.json": nested_vectors,  # plan format 1.1
    "nested_literals_plan.json": lambda: plan_vectors(nested_literals_plan(), full_text=True),  # 1.3
    "fk_skew_plan.json": lambda: plan_vectors(fk_skew_plan(), full_text=True),  # 1.4
    "fk_corr_plan.json": lambda: plan_vectors(fk_corr_plan(), full_text=True),  # 1.5
}


def main(argv: list[str]) -> int:
    """Write the named vector files, or every one that does not exist yet: frozen vectors are
    rewritten only on purpose (planners change; the plans in them must not)."""
    OUT.mkdir(parents=True, exist_ok=True)
    unknown = sorted(set(argv) - set(FILES))
    if unknown:
        sys.stderr.write(f"unknown vector files: {', '.join(unknown)}; known: {', '.join(FILES)}\n")
        return 2
    for name in argv or [n for n in FILES if not (OUT / n).exists()]:
        data = FILES[name]()
        (OUT / name).write_text(json.dumps(data, indent=1, ensure_ascii=False) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
