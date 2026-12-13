"""Verification on the full generated data: load a generator's CSV output into DuckDB, check sizes,
files, primary keys and foreign keys, and run the workload on it.

The output folder is what workload_engine.generate writes: <table>/part-<chunk:05>.csv per chunk
and manifest.json (workload_models.manifest).
"""

from __future__ import annotations

import hashlib
import math
from collections import defaultdict
from fractions import Fraction
from pathlib import Path
from typing import Any

from workload_models.manifest import load_manifest
from workload_models.plan import Plan, dump_plan, json_exact

from ..errors import DataError
from .run import _create_views, _places, _q, _use, column_type, duck_type, duckdb_sql, is_nested


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while block := f.read(1 << 22):
            h.update(block)
    return h.hexdigest()


def _sql_text(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def _count(con: Any, sql: str) -> int:
    """Rows a query returns, without holding them: count over the query, or count batches."""
    try:
        return con.execute(f"SELECT count(*) FROM ({sql}) AS q").fetchone()[0]
    except Exception:  # some statements cannot be a subquery; run them as they are
        cur = con.execute(sql)
        n = 0
        while batch := cur.fetchmany(100_000):
            n += len(batch)
        return n


def _load_expr(c: dict[str, Any], part_cols: set[str], values: dict[str, str | None], fmt: str = "csv") -> str:
    """SELECT expression of column c when loading a file: the CSV field (or the Parquet column), or
    for a partition column the file's partition value."""
    if c["name"] in part_cols:
        v = values.get(c["name"])
        if v is None:
            return "NULL"
        if c["type"].startswith("binary"):
            return f"unhex({_sql_text(v)})"
        return f"CAST({_sql_text(v)} AS {duck_type(c['type'])})"
    if fmt == "parquet":  # typed already; fixed-size lists are lists in Parquet
        return f"CAST({_q(c['name'])} AS {column_type(c, binary_text=False)})"
    if is_nested(c):  # nested values are their canonical JSON text
        return f"CAST(CAST({_q(c['name'])} AS JSON) AS {column_type(c)})"
    return f"unhex({_q(c['name'])})" if c["type"].startswith("binary") else _q(c["name"])


def load_data(con: Any, plan: dict[str, Any], manifest: Any, data_dir: Path) -> tuple[dict[str, str], list[dict]]:
    """Create every table of the plan in DuckDB connection `con` and load the generated files of
    `manifest` (CSV or Parquet) from data_dir. Returns each table's place (qualified name) and a
    row per table: rows planned and loaded, planned (canonical CSV) and written bytes."""
    fmt = manifest.data_format
    tables = {t["name"]: t for t in plan["tables"]}
    outputs = {t.name: t for t in manifest.tables}
    places = _places(tables, con)
    table_rows = []
    for name, t in tables.items():
        cols = t["columns"]
        where = places[name]
        binary_text = fmt == "csv"
        con.execute(
            f"CREATE TABLE {where} ("
            + ", ".join(f"{_q(c['name'])} {column_type(c, binary_text=binary_text)}" for c in cols)
            + ")"
        )
        # partitioned tables: the files leave out the partition columns, whose values are in the
        # manifest (and folder names); files are loaded per partition value
        # Iceberg data files keep their partition columns; other layouts hold them in folder names
        part_cols = set(outputs[name].partition_by or []) if manifest.table_format != "iceberg" else set()
        groups: dict[tuple, list[str]] = defaultdict(list)
        for f in outputs[name].files:
            key = tuple(sorted((f.partition or {}).items()))
            groups[key].append(_sql_text(str(data_dir / f.path)))
        in_file = [c for c in cols if c["name"] not in part_cols]
        # binary columns are hex text in the CSV, nested ones JSON text; others are read as their type
        read_types = {
            c["name"]: ("VARCHAR" if c["type"].startswith("binary") or is_nested(c) else duck_type(c["type"]))
            for c in in_file
        }
        col_spec = "{" + ", ".join(f"{_sql_text(k)}: {_sql_text(v)}" for k, v in read_types.items()) + "}"
        for key, paths in sorted(groups.items()):
            values = dict(key)

            select = ", ".join(_load_expr(c, part_cols, values, fmt) for c in cols)
            if fmt == "parquet":
                con.execute(f"INSERT INTO {where} SELECT {select} FROM read_parquet([{', '.join(paths)}])")
                continue
            con.execute(
                f"INSERT INTO {where} SELECT {select} FROM read_csv([{', '.join(paths)}], delim = '|', "
                f"header = false, quote = '\"', escape = '\"', allow_quoted_nulls = false, auto_detect = false, "
                f"columns = {col_spec})"
            )
        loaded = con.execute(f"SELECT count(*) FROM {where}").fetchone()[0]
        out = outputs[name]
        table_rows.append(
            {
                "table": name,
                "rows_planned": t["rows"],
                "rows_loaded": loaded,
                "planned_bytes": t["planned_bytes"],
                "bytes": out.bytes,
                "difference_bytes": out.bytes - t["planned_bytes"],
            }
        )

    return places, table_rows


def verify_data(
    plan: dict[str, Any],
    statements: list[tuple[str, str, Any]],
    dialect: str,
    data_dir: Path,
    sessions: dict[str, tuple[str | None, str | None]] | None = None,
    views: list[tuple[str | None, str | None, str, list[str] | None, str]] | None = None,
    check_files: bool = True,
) -> dict[str, Any]:
    import duckdb

    manifest = load_manifest((data_dir / "manifest.json").read_text())
    fmt = manifest.data_format
    if fmt not in ("csv", "parquet"):
        raise DataError(f"{data_dir} holds {fmt} files; verify_data reads CSV and Parquet output")
    plan_sha = hashlib.sha256(dump_plan(Plan.model_validate(plan)).encode()).hexdigest()
    if manifest.plan_sha256 is not None and manifest.plan_sha256 != plan_sha:
        raise DataError(f"{data_dir} was generated from another plan (plan SHA-256 differs)")
    if manifest.config_fingerprint != plan["config_fingerprint"] or manifest.seed != str(plan["seed"]):
        raise DataError(f"{data_dir} was generated from another plan (config fingerprint or seed differ)")
    tables = {t["name"]: t for t in plan["tables"]}
    outputs = {t.name: t for t in manifest.tables}
    missing = sorted(set(tables) - set(outputs))
    if missing:
        raise DataError(f"{data_dir} has no data for {', '.join(missing)}")
    file_problems = []
    # data files, then table-format files (Iceberg metadata, catalog file, Delta logs)
    for f in [f for t in manifest.tables for f in t.files] + list(manifest.metadata_files or []):
        path = data_dir / f.path
        if not path.is_file():
            file_problems.append({"path": f.path, "problem": "missing"})
        elif path.stat().st_size != f.bytes:
            file_problems.append({"path": f.path, "problem": "size differs from the manifest"})
        elif check_files and _sha256(path) != f.sha256:
            file_problems.append({"path": f.path, "problem": "SHA-256 differs from the manifest"})
    if file_problems:
        raise DataError(f"{len(file_problems)} files are missing or changed, e.g. {file_problems[0]}")

    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute("SET preserve_insertion_order = false")
    places, table_rows = load_data(con, plan, manifest, data_dir)

    # primary keys: unique and never null
    pk_rows = []
    for name, t in tables.items():
        pk = (t.get("primary_key") or {}).get("columns")
        if not pk:
            continue
        cols = ", ".join(_q(c) for c in pk)
        dup, nulls = con.execute(
            f"SELECT count(*) - (SELECT count(*) FROM (SELECT DISTINCT {cols} FROM {places[name]})), "
            f"count(*) FILTER (WHERE " + " OR ".join(f"{_q(c)} IS NULL" for c in pk) + f") FROM {places[name]}"
        ).fetchone()
        pk_rows.append({"table": name, "columns": pk, "duplicates": dup, "nulls": nulls})

    # foreign keys the generator makes: every non-null child key exists in the parent
    fk_rows = []
    for r in plan["relationships"]:
        if not r["generator"]:
            continue
        child, parent = places[r["child"]], places[r["parent"]]
        on = " AND ".join(
            f"p.{_q(pc)} = c.{_q(cc)}" for cc, pc in zip(r["child_columns"], r["parent_columns"], strict=True)
        )
        not_null = " AND ".join(f"c.{_q(cc)} IS NOT NULL" for cc in r["child_columns"])
        orphans = con.execute(
            f"SELECT count(*) FROM {child} AS c WHERE {not_null} "
            f"AND NOT EXISTS (SELECT 1 FROM {parent} AS p WHERE {on})"
        ).fetchone()[0]
        row = {"relationship": r["id"], "orphans": orphans}
        if r.get("fan_out"):
            row["spread"] = _spread(con, plan, r, child)
        fk_rows.append(row)

    located = sorted(
        {(loc["catalog"] or "memory", loc["schema"] or "main") for t in tables.values() if (loc := t.get("location"))}
    )
    if located:
        located.append(("memory", "main"))
    view_errors = _create_views(con, views or [], dialect, located)
    status = {q["id"]: q["l0"] for q in plan["queries"]["items"]}
    results = []
    for qid, source, stmt in statements:
        try:
            if located:
                _use(con, (sessions or {}).get(source, (None, None)), located)
            duck_sql = duckdb_sql(stmt, dialect, plan)
            results.append({"id": qid, "l0": status.get(qid), "rows": _count(con, duck_sql)})
        except Exception as e:  # report any engine error per query
            results.append({"id": qid, "l0": status.get(qid), "rows": None, "error": str(e).splitlines()[0][:200]})
    failed = [r for r in results if r["l0"] == "guaranteed" and not r["rows"]]
    summary: dict[str, dict[str, int]] = defaultdict(lambda: {"queries": 0, "non_empty": 0, "errors": 0})
    for r in results:
        s = summary[r["l0"] or "unknown"]
        s["queries"] += 1
        s["non_empty"] += 1 if r["rows"] else 0
        s["errors"] += 1 if "error" in r else 0
    cardinality = result_sizes(plan, results)
    planned = int(plan["sizing"]["planned_bytes"])  # the plan's total (tables' sizes are each rounded down)
    actual = sum(o.bytes for o in manifest.tables if o.name in tables)
    return {
        "data_format": fmt,
        # planned bytes are canonical CSV bytes (the size target) for every format; bytes are as written
        "sizing": {"planned_bytes": planned, "bytes": actual, "difference_bytes": actual - planned},
        "tables": table_rows,
        "primary_keys": pk_rows,
        "foreign_keys": fk_rows,
        "summary": dict(summary),
        "guaranteed_failures": failed,
        "results": results,
        "cardinality": cardinality,
        **({"view_errors": view_errors} if view_errors else {}),
    }


# Acceptance of result sizes (ADR 0002): a template passes when |ln((actual + 1) / (target + 1))|
# is at most ln 2 (actual within a factor of two of the target); the run passes when the median
# over the targeted templates does. Reported as pass / warn: it never changes `ok`.
ACCEPT_ABS_LOG_RATIO = round(math.log(2), 6)


def _distribution(plan: dict[str, Any], r: dict[str, Any]) -> Any:
    t = next(t for t in plan["tables"] if t["name"] == r["child"])
    c = next(c for c in t["columns"] if c["name"] == r["child_columns"][0])
    return c["generator"].get("distribution", "uniform") if c["generator"]["kind"] == "foreign_key" else "uniform"


def planned_spread(dist: Any, parents: int, children: int) -> tuple[Fraction, float]:
    """Expected share of the children held by the hottest 1% of parents (exact, by rank), and the
    expected share of parents without children (rounded), under a foreign key's distribution."""
    top = -(-parents // 100)
    tiers = (
        [(Fraction(1), Fraction(1))]
        if dist == "uniform"
        else [(Fraction(t["parents"]), Fraction(t["share"])) for t in dist["tiers"]]
    )
    bounds, cum, lo = [], Fraction(0), 0
    for i, (f, sh) in enumerate(tiers):
        cum += f
        hi = parents if i == len(tiers) - 1 else min(parents, -((-cum.numerator * parents) // cum.denominator))
        bounds.append((lo, hi, sh))
        lo = hi
    live = [(a, b, sh) for a, b, sh in bounds if b > a and sh > 0] or [(0, parents, Fraction(1))]
    total = sum(sh for _, _, sh in live)
    top_share = sum((sh / total) * Fraction(max(0, min(b, top) - a), b - a) for a, b, sh in live)
    empty = 0.0
    for a, b, sh in bounds:
        per = children * float(sh / total) / (b - a) if (a, b, sh) in live else 0.0
        empty += (b - a) * math.exp(-per) if b > a else 0.0
    return top_share, empty / parents if parents else 0.0


def _spread(con: Any, plan: dict[str, Any], r: dict[str, Any], child: str) -> dict[str, Any]:
    """How the generated children spread over parents: the share held by the hottest 1% of
    parents and the share of parents without children, observed and planned."""
    parents = next(t["rows"] for t in plan["tables"] if t["name"] == r["parent"])
    cols = ", ".join(_q(c) for c in r["child_columns"])
    not_null = " AND ".join(f"{_q(c)} IS NOT NULL" for c in r["child_columns"])
    counts = [
        n
        for (n,) in con.execute(
            f"SELECT count(*) AS n FROM {child} WHERE {not_null} GROUP BY {cols} ORDER BY n DESC"
        ).fetchall()
    ]
    children, top = sum(counts), -(-parents // 100)
    planned_top, planned_empty = planned_spread(_distribution(plan, r), parents, children)
    return {
        "distribution": r["fan_out"]["distribution"],
        "source": r["fan_out"]["source"],
        "parents": parents,
        "children": children,
        "top_1pct_share": _dec(Fraction(sum(counts[:top]), children or 1)),
        "planned_top_1pct_share": _dec(planned_top),
        "childless_share": _dec(Fraction(parents - len(counts), parents or 1)),
        "planned_childless_share": f"{planned_empty:.4f}",
    }


def _dec(f: Fraction) -> str:
    return f"{float(f):.4f}"


def log_ratio(actual: Fraction, target: Fraction) -> float:
    """|ln((actual + 1) / (target + 1))|: 0 when equal, defined for empty results (a report number)."""
    return abs(math.log((actual + 1) / (target + 1)))


def result_sizes(plan: dict[str, Any], results: list[dict[str, Any]]) -> dict[str, Any]:
    """Result rows (L1) of the history templates the solver targeted: the target and estimate from
    plan.json against the rows the template's queries returned (their mean)."""
    rows = {r["id"]: r["rows"] for r in results}
    out = []
    for t in (plan.get("queries") or {}).get("templates") or []:
        rr = (t.get("cardinality") or {}).get("result_rows")
        if not rr or rr["status"] == "not_modeled":
            continue
        got = [rows[q] for q in rr["queries"] if rows.get(q) is not None]
        if not got:
            continue
        actual = Fraction(sum(got), len(got))
        target = Fraction(rr["target_rows"])
        out.append(
            {
                "template": t["template"],
                "status": rr["status"],
                "target_rows": json_exact(target),
                "estimate_rows": json_exact(Fraction(rr["estimate_rows"])),
                "actual_rows": json_exact(actual),
                "abs_log_ratio": round(log_ratio(actual, target), 6),
            }
        )
        out[-1]["acceptance"] = "pass" if out[-1]["abs_log_ratio"] <= ACCEPT_ABS_LOG_RATIO else "warn"
    errors = sorted(x["abs_log_ratio"] for x in out)
    median = None
    if errors:
        mid = len(errors) // 2
        median = errors[mid] if len(errors) % 2 else round((errors[mid - 1] + errors[mid]) / 2, 6)
    return {
        "templates": out,
        "median_abs_log_ratio": median,
        "threshold_abs_log_ratio": ACCEPT_ABS_LOG_RATIO,
        "acceptance": None if median is None else ("pass" if median <= ACCEPT_ABS_LOG_RATIO else "warn"),
    }
