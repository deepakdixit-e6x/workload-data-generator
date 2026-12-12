"""Fill the generated blocks of docs/ext/query-engines/<engine>.md from the extractor templates.

usage: uv run python scripts/build_engine_docs.py [--check]

A page marks the generated part with
    <!-- generated:script -->
    ...
    <!-- /generated:script -->
--check fails if a page is out of date (for CI).
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

from workload_extractor import extract

ROOT = Path(__file__).resolve().parents[1]
PAGES = ROOT / "docs" / "ext" / "query-engines"

# per engine: the example request shown to customers
EXAMPLES = {
    "duckdb": {"schemas": ["my_schema"]},
}


def block(engine: str) -> str:
    kw = EXAMPLES[engine]
    steps = extract.render(engine, **kw)
    text = extract.script(engine, steps, out_dir="bundle", request=extract.request_for(**kw))
    return f"```sql\n{text.rstrip()}\n```"


def main() -> int:
    check = "--check" in sys.argv[1:]
    stale = []
    for engine in EXAMPLES:
        page = PAGES / f"{engine}.md"
        text = page.read_text(encoding="utf-8")
        pat = re.compile(r"(<!-- generated:script -->\n)(?:.*?\n)?(<!-- /generated:script -->)", re.S)
        if not pat.search(text):
            raise SystemExit(f"{page}: no generated:script block")
        new = pat.sub(lambda m: m.group(1) + block(engine) + "\n" + m.group(2), text)
        if new != text:
            stale.append(page)
            if not check:
                page.write_text(new, encoding="utf-8")
    if check and stale:
        print("out of date:", *map(str, stale), "- run scripts/build_engine_docs.py", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
