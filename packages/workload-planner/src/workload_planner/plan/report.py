"""Human-readable planning report (Markdown) derived from plan.json."""

from __future__ import annotations

from typing import Any


def _bytes(n: int | None) -> str:
    if n is None:
        return "-"
    for unit, size in (("TB", 10**12), ("GB", 10**9), ("MB", 10**6), ("KB", 10**3)):
        if abs(n) >= size:
            return f"{n / size:,.2f} {unit}"
    return f"{n:,} B"


def _f(x: Any) -> float:
    if isinstance(x, str) and "/" in x:
        a, b = x.split("/")
        return int(a) / int(b)
    return float(x)


def render_report(plan: dict[str, Any]) -> str:
    s = plan["sizing"]
    out: list[str] = []
    out.append("# Planning report\n")
    out.append(
        f"- Config fingerprint: `{plan['config_fingerprint'][:16]}`, seed `{plan['seed']}`, "
        f"generator {plan['generator_version']}, sqlglot {plan['planner']['sqlglot_version']}"
    )
    out.append(f"- Dialect: {plan['inputs']['dialect']}; name rules: {'on' if plan['inputs']['name_rules'] else 'off'}")
    target = s["target_bytes"]
    diff = s["difference_bytes"]
    out.append(
        f"- Target: {_bytes(target)}"
        + (f" (SF {_f(s['scale_factor']):g})" if s["scale_factor"] else "")
        + f"; planned: {_bytes(s['planned_bytes'])}"
        + (f"; difference: {_bytes(diff)} ({diff / target:+.4%})" if target else " (row counts only)")
    )
    out.append(
        f"- Growth factor g = {_f(s['growth_factor']):.6f}; date domain {s['date_domain']['min']} .. "
        f"{s['date_domain']['max']} ({s['date_domain']['source']})\n"
    )

    q = plan["queries"]
    total = sum(q["summary"].values())
    if total:
        out.append("## Queries (L0: non-empty results)\n")
        out.append("| Status | Queries |\n| --- | ---: |")
        for k in ("guaranteed", "approximate", "at_risk", "unsupported"):
            if q["summary"].get(k):
                out.append(f"| {k} | {q['summary'][k]} |")
        out.append(
            "\n*guaranteed*: witness rows satisfy every predicate. *approximate*: witnesses cover the "
            "supported predicates; others (OR branches, scalar subqueries, HAVING, anti-joins) are noted. "
            "*at_risk*: a conflict or size limit was found.\n"
        )
        risky = [i for i in q["items"] if i["l0"] in ("at_risk", "unsupported")]
        if risky:
            out.append("### At risk or unsupported\n")
            for i in risky:
                reasons = i.get("risks") or i.get("notes") or []
                out.append(f"- `{i['id']}`: " + "; ".join(reasons[:3]))
            out.append("")

    templates = [t for t in (plan["queries"].get("templates") or []) if (t.get("cardinality") or {}).get("result_rows")]
    if templates:
        out.append("## Result sizes from history (L1)\n")
        out.append("Targets are the customer's result rows scaled to the planned rows of the template's root table.\n")
        out.append("| Template | Status | Root | Customer rows | Target rows | Estimate rows | Why not modeled |")
        out.append("| --- | --- | --- | ---: | ---: | ---: | --- |")
        for t in templates:
            r = t["cardinality"]["result_rows"]
            tgt = f"{_f(r['target_rows']):,.1f}" if "target_rows" in r else ""
            est = f"{_f(r['estimate_rows']):,.1f}" if "estimate_rows" in r else ""
            out.append(
                f"| `{t['template']}` | {r['status']} | {r.get('root') or ''} | {_f(r['customer_rows']):,.1f} | "
                f"{tgt} | {est} | {(r.get('reason') or '').replace('|', '/')} |"
            )
        out.append("")
    out.append("## Tables\n")
    out.append("| Table | Class | α | Reference rows | Rows | Row width (B) | Planned | Why |")
    out.append("| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |")
    for t in plan["tables"]:
        why = "; ".join(t["classification"]["reasons"]) + (" (ambiguous)" if t["classification"]["ambiguous"] else "")
        out.append(
            f"| {t['name']} | {t['class']} | {t['alpha']} | {t['reference_rows']:,} | {t['rows']:,} | "
            f"{_f(t['row_width']):.1f} | {_bytes(t['planned_bytes'])} | {why} |"
        )
    out.append("")
    src: dict[str, int] = {}
    for t in plan["tables"]:
        k = t.get("reference_rows_source", "default")
        src[k] = src.get(k, 0) + 1
    names = {"given": "given", "table_stats": "table statistics", "history_estimate": "history estimates"}
    out.append(
        "Reference rows from: "
        + ", ".join(
            f"{src[k]} {names.get(k, 'defaults')}"
            for k in ("given", "table_stats", "history_estimate", "default")
            if k in src
        )
        + "\n"
    )

    rels = plan["relationships"]
    if rels:
        out.append("## Relationships\n")
        out.append("| Child | Parent | Source | Queries | Generates values | Spread over parents |")
        out.append("| --- | --- | --- | ---: | --- | --- |")
        for r in rels:
            gen = "yes" if r["generator"] else f"no ({r.get('note', '')})"
            fo = r.get("fan_out")
            spread = f"{'skewed' if fo['distribution'] == 'tiers' else 'uniform'} ({fo['source']})" if fo else ""
            out.append(
                f"| {r['child']}({', '.join(r['child_columns'])}) | {r['parent']}({', '.join(r['parent_columns'])}) | "
                f"{r['source']} | {r['queries']} | {gen} | {spread} |"
            )
        out.append("")
    if plan["domain_groups"]:
        out.append("## Value-sharing joins (shared domains)\n")
        for g in plan["domain_groups"]:
            out.append(f"- {', '.join(g['columns'])}")
        out.append("")
    lits = plan["literal_registry"]["values"]
    if lits:
        out.append("## Literal registry (top columns)\n")
        ranked = sorted(lits.items(), key=lambda kv: (-len(kv[1]), kv[0]))[:15]
        for col, vals in ranked:
            shown = ", ".join(str(v["value"]) for v in vals[:6])
            out.append(f"- `{col}`: {len(vals)} values ({shown}{', ...' if len(vals) > 6 else ''})")
        out.append("")
    diags = [d for d in plan["diagnostics"] if d["level"] != "info"]
    out.append("## Diagnostics\n")
    if not diags:
        out.append("No warnings or errors.")
    for d in diags:
        out.append(f"- **{d['level']}** `{d['code']}`: {d['message']}")
    return "\n".join(out) + "\n"
