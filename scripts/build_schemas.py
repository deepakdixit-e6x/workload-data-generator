"""Write the JSON Schemas of the workload-models contracts into packages/workload-models/schemas/.

usage: uv run python scripts/build_schemas.py [--check]

--check fails if a checked-in schema differs from the models (run by scripts/check.sh).
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from workload_models.manifest import MANIFEST_FORMAT, GenerationManifest
from workload_models.plan import PLAN_FORMAT, Plan

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "packages" / "workload-models" / "schemas"

SCHEMAS = {
    "plan.schema.json": (Plan, PLAN_FORMAT),
    "manifest.schema.json": (GenerationManifest, MANIFEST_FORMAT),
}


def schema_text(model: type, version: str) -> str:
    s = model.model_json_schema(by_alias=True, mode="validation")
    s = {"$schema": "https://json-schema.org/draft/2020-12/schema", "$comment": version, **s}
    return json.dumps(s, indent=1, sort_keys=True, ensure_ascii=False) + "\n"


def main(argv: list[str]) -> int:
    check = "--check" in argv
    stale = []
    for name, (model, version) in SCHEMAS.items():
        path = OUT / name
        want = schema_text(model, version)
        if check:
            if not path.exists() or path.read_text() != want:
                stale.append(name)
        else:
            OUT.mkdir(parents=True, exist_ok=True)
            path.write_text(want)
    if stale:
        sys.stderr.write(f"out of date: {', '.join(stale)}; run uv run python scripts/build_schemas.py\n")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
