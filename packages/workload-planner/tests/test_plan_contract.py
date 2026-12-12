"""plan.json against the workload_models.plan contract: round trip of the benchmark plans, refusal
of unknown versions and fields, integers beyond 2^53 as strings, CSV quoting of empty strings."""

from __future__ import annotations

import json
from fractions import Fraction
from functools import cache
from pathlib import Path

import pytest
from pydantic import ValidationError

from workload_models.plan import PLAN_FORMAT, Plan, PlanFormatError, dump_plan, load_plan
from workload_planner import Workload, plan, verify
from workload_planner.plan.canonical import render, text
from workload_planner.plan.sizing import Sizer

BENCH = Path(__file__).resolve().parents[3] / "benchmarks"


def _counts(name: str) -> dict:
    return json.loads((BENCH / name).read_text())


BENCHMARKS = {
    "tpch": (
        lambda: Workload.from_sql(
            "duckdb",
            ddl=[BENCH / "tpch/dss.ddl", BENCH / "tpch/constraints_ansi.sql"],
            queries=[BENCH / "tpch/queries"],
        ),
        {"size": "10GB", "row_counts": _counts("tpch/row_counts_sf1.json")},
    ),
    "tpcds": (
        lambda: Workload.from_sql(
            "duckdb", ddl=[BENCH / "tpcds/tpcds.sql", BENCH / "tpcds/tpcds_ri.sql"], queries=[BENCH / "tpcds/queries"]
        ),
        {"scale_factor": 100, "row_counts": _counts("tpcds/row_counts_sf1.json")},
    ),
    "clickbench": (
        lambda: Workload.from_sql(
            "postgres", ddl=[BENCH / "clickbench/create.sql"], queries=[BENCH / "clickbench/queries.sql"]
        ),
        {"size": "10GB"},
    ),
}


@cache
def _plan_text(name: str) -> str:
    make, target = BENCHMARKS[name]
    return plan(make(), seed=42, **target).to_json()


@pytest.mark.parametrize("name", sorted(BENCHMARKS))
def test_benchmark_plans_round_trip_through_the_contract(name):
    text_ = _plan_text(name)
    p = load_plan(text_)
    assert p.plan_format == PLAN_FORMAT == "workload-data-generator.plan/1.2"
    assert dump_plan(p) == text_
    assert dump_plan(Plan.model_validate_json(dump_plan(p))) == text_


def _tpch() -> dict:
    return json.loads(_plan_text("tpch"))


@pytest.mark.parametrize("fmt", ["workload-data-generator.plan/2.0", "workload-data-generator.plan/0.7"])
def test_unknown_major_is_refused(fmt):
    d = _tpch()
    d["plan_format"] = fmt
    with pytest.raises(PlanFormatError, match="major"):
        load_plan(json.dumps(d))
    with pytest.raises(ValidationError):
        Plan.model_validate(d)


def test_newer_minor_is_refused_and_older_text_is_not_a_plan():
    d = _tpch()
    d["plan_format"] = "workload-data-generator.plan/1.3"
    with pytest.raises(PlanFormatError, match="newer"):
        load_plan(json.dumps(d))
    d["plan_format"] = "workload-data-generator.plan/1.0"  # an older minor is read
    load_plan(json.dumps(d))
    d["plan_format"] = "something-else/1.0"
    with pytest.raises(PlanFormatError):
        load_plan(json.dumps(d))


@pytest.mark.parametrize(
    "path",
    [
        [],
        ["sizing"],
        ["tables", 0],
        ["tables", 0, "columns", 0],
        ["tables", 0, "columns", 0, "generator"],
        ["tables", 0, "chunks"],
        ["queries", "items", 0],
    ],
    ids=lambda p: "/".join(map(str, p)) or "top",
)
def test_extra_fields_are_refused(path):
    d = _tpch()
    node = d
    for k in path:
        node = node[k]
    node["surprise"] = 1
    with pytest.raises(ValidationError, match="surprise"):
        Plan.model_validate(d)


def test_exact_numbers_must_be_canonical_strings():
    d = _tpch()
    col = d["tables"][0]["columns"][0]
    for bad in [0.05, "1/20.0", "2/40", "0x1"]:
        col["null_fraction"] = bad
        with pytest.raises(ValidationError):
            Plan.model_validate(d)


def test_unknown_generator_kind_is_refused():
    d = _tpch()
    d["tables"][0]["columns"][0]["generator"] = {"kind": "zipf", "s": "1"}
    with pytest.raises(ValidationError):
        Plan.model_validate(d)


def test_integers_beyond_2_53_are_strings():
    d = json.loads(_plan_text("clickbench"))
    gens = {c["name"]: c["generator"] for c in d["tables"][0]["columns"]}
    assert gens["userid"]["entries"][0]["value"] == "435090932899640449"
    assert gens["refererhash"]["background"]["max"] == "9223372036854775807"
    p = load_plan(json.dumps(d))
    g = p.table("hits").columns[[c.name for c in p.table("hits").columns].index("refererhash")].generator
    assert g.background.max == 2**63 - 1  # read back as an integer
    # a big integer as a JSON number, or a small one as a string, is not canonical
    g_json = gens["refererhash"]["background"]
    g_json["max"] = 2**63 - 1
    with pytest.raises(ValidationError, match="exceeds 2"):
        load_plan(json.dumps(d))
    g_json["max"] = "1000"
    with pytest.raises(ValidationError, match="must be a JSON number"):
        load_plan(json.dumps(d))


def test_verify_refuses_a_plan_of_another_major():
    make, _ = BENCHMARKS["tpch"]
    d = _tpch()
    d["plan_format"] = "workload-data-generator.plan/2.0"
    with pytest.raises(PlanFormatError):
        verify(d, make())


def test_bad_overrides_are_refused():
    make, target = BENCHMARKS["tpch"]
    with pytest.raises(ValueError, match="unknown override"):
        plan(make(), seed=1, **target, overrides={"nation": {"rows": 5}})
    with pytest.raises(ValueError, match="exact number"):
        plan(make(), seed=1, **target, overrides={"nation": {"alpha": 0.5}})
    p = plan(make(), seed=1, **target, overrides={"orders": {"alpha": 1}})
    assert p.plan["inputs"]["overrides"] == {"orders": {"alpha": "1"}}


def test_empty_strings_are_quoted_and_sized():
    t = {"kind": "string", "max_length": None, "fixed": False}
    assert render("", t) == '""' and render(None, t) == ""
    assert render('a"b', t) == '"a""b"' and render("a|b", t) == '"a|b"' and render("ab", t) == "ab"
    assert text("a|b", t) == "a|b"  # plan.json keeps texts unquoted
    # expected width of lengths uniform on [0, 3] equals the brute-force mean of the CSV fields
    sizer = Sizer.__new__(Sizer)
    sizer.estimated = set()
    g = {"kind": "string", "length": {"min": 0, "max": 3}, "alphabet": "alnum"}
    brute = Fraction(sum(len(render("x" * n, t)) for n in range(4)), 4)
    assert sizer._gen_width(None, g, {}, {}) == brute
